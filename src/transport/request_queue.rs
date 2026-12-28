// Project:   scalo
// File:      src/transport/request_queue.rs
// Purpose:   Requests queued whole for recv, and the answers held for them
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What an HTTP-served receiver keeps between a request and `recv`: the
//! decoders for its body, and a queue that takes a request's records whole or
//! not at all.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::{TryRecvError, TrySendError};

use super::error::{TransportError, TransportResult};
use super::finalizer::DeliveryStatus;
use super::in_flight::InFlight;
use super::pending::{Held, PendingRegistry};
use super::traits::{CommitToken, RecvLimits};
use super::types::Message;
use crate::compression::Codec;
use crate::compression::limited::read_limited;
#[cfg(feature = "compression")]
use crate::compression::{Compression, CompressorPool};

/// What decodes a request's body: gzip always, zstd with the `compression`
/// feature.
pub(crate) struct BodyDecoders {
    #[cfg(feature = "compression")]
    zstd: CompressorPool,
}

impl BodyDecoders {
    #[cfg_attr(
        not(feature = "compression"),
        allow(clippy::unnecessary_wraps, reason = "gzip needs nothing kept")
    )]
    pub(crate) fn new() -> TransportResult<Self> {
        Ok(Self {
            #[cfg(feature = "compression")]
            zstd: CompressorPool::new(Compression::new(Codec::Zstd))
                .map_err(|e| TransportError::Config(e.to_string()))?,
        })
    }

    /// `body` decoded, held to `limit` bytes. Its buffer can be larger than the
    /// text, though never by more than a byte over `limit`. Call it on the
    /// blocking pool.
    #[cfg_attr(
        not(feature = "compression"),
        allow(clippy::unused_self, reason = "gzip needs nothing kept")
    )]
    pub(crate) fn decode(&self, codec: Codec, body: &[u8], limit: usize) -> io::Result<Vec<u8>> {
        let mut decoded = Vec::new();
        match codec {
            Codec::Gzip => {
                // A gzip body ends with its size, and a false one costs copies.
                let named = body.last_chunk().map_or(0, |size| {
                    usize::try_from(u32::from_le_bytes(*size)).unwrap_or(limit)
                });
                decoded.try_reserve_exact(named.min(limit).saturating_add(1))?;
                let gzip = flate2::read::MultiGzDecoder::new(body);
                read_limited(gzip, &mut decoded, limit)?;
            }
            #[cfg(feature = "compression")]
            Codec::Zstd => self.zstd.decompress_into(body, &mut decoded, limit)?,
            other => return Err(io::Error::other(format!("no decoder for {other}"))),
        }
        Ok(decoded)
    }
}

/// The codec that the header `name` gives a request's body: none when absent
/// or `identity`, gzip, or zstd with the `compression` feature. `None` for
/// anything else, a list of codings included.
pub(crate) fn body_codec(headers: &http::HeaderMap, name: &http::HeaderName) -> Option<Codec> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Some(Codec::None);
    };
    if values.next().is_some() {
        return None;
    }
    match value.to_str().ok()?.trim().to_ascii_lowercase().as_str() {
        "" | "identity" => Some(Codec::None),
        "gzip" | "x-gzip" => Some(Codec::Gzip),
        "zstd" if cfg!(feature = "compression") => Some(Codec::Zstd),
        _ => None,
    }
}

/// Why a request was not queued. Each is answered for a retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NotQueued {
    /// The held responses are at their byte ceiling.
    Ceiling,
    /// The queue has no room.
    Full,
    /// The receiver is closed.
    Closed,
}

/// One request's records, queued as one so a request is taken whole or not at
/// all.
struct Queued<T: CommitToken> {
    messages: std::vec::IntoIter<Message<T>>,
    /// Goes back once `recv` has taken the last record.
    _in_flight: InFlight,
}

/// The end of the queue that request handlers hold.
pub(crate) struct RequestIntake<T: CommitToken> {
    sender: mpsc::Sender<Queued<T>>,
    sequence: Arc<AtomicU64>,
    /// Responses held until their records are released.
    pending: Option<Arc<PendingRegistry>>,
}

impl<T: CommitToken> Clone for RequestIntake<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            sequence: Arc::clone(&self.sequence),
            pending: self.pending.clone(),
        }
    }
}

/// The end of the queue `recv` takes from.
pub(crate) struct RequestInbox<T: CommitToken> {
    queue: mpsc::Receiver<Queued<T>>,
    /// The rest of the request `recv` last took part of.
    partial: Option<Queued<T>>,
}

/// A queue for `capacity` requests, whose answers `pending` holds.
pub(crate) fn channel<T: CommitToken>(
    capacity: usize,
    pending: Option<Arc<PendingRegistry>>,
) -> (RequestIntake<T>, RequestInbox<T>) {
    let (sender, queue) = mpsc::channel(capacity);
    let intake = RequestIntake {
        sender,
        sequence: Arc::new(AtomicU64::new(0)),
        pending,
    };
    let inbox = RequestInbox {
        queue,
        partial: None,
    };
    (intake, inbox)
}

impl<T: CommitToken> RequestIntake<T> {
    fn holding(&self) -> Option<&Arc<PendingRegistry>> {
        self.pending.as_ref().filter(|p| p.holding())
    }

    /// Count a request refused before it was held, while responses are held.
    pub(crate) fn note_refusal(&self, reason: &'static str) {
        if let Some(pending) = self.holding() {
            pending.count_refused(reason);
        }
    }

    /// Queue a request of `records` records carrying `bytes`, which `messages`
    /// makes from the first of their sequence numbers. One contiguous range per
    /// request lets any of its tokens find the held answer.
    ///
    /// `Ok(None)` is answered now, and `Ok(Some(held))` once its records are
    /// released, within the registry's longest hold.
    #[cfg(feature = "transport-http")]
    pub(crate) fn queue(
        &self,
        records: usize,
        bytes: u64,
        in_flight: InFlight,
        messages: impl FnOnce(u64) -> Vec<Message<T>>,
    ) -> Result<Option<Held>, NotQueued> {
        self.queue_for(records, bytes, Duration::MAX, in_flight, messages)
    }

    /// [`queue`](Self::queue), held for `longest` at most.
    pub(crate) fn queue_for(
        &self,
        records: usize,
        bytes: u64,
        longest: Duration,
        in_flight: InFlight,
        messages: impl FnOnce(u64) -> Vec<Message<T>>,
    ) -> Result<Option<Held>, NotQueued> {
        // Room first, so a full queue costs no hold and no messages.
        let slot = match self.sender.try_reserve() {
            Ok(slot) => slot,
            Err(TrySendError::Full(())) => {
                self.note_refusal("full");
                return Err(NotQueued::Full);
            }
            Err(TrySendError::Closed(())) => {
                self.note_refusal("closed");
                return Err(NotQueued::Closed);
            }
        };
        let len = records as u64;
        let (first, held) = match self.holding() {
            None => (self.sequence.fetch_add(len, Ordering::Relaxed), None),
            Some(pending) => {
                let Some(reservation) = pending.reserve(bytes) else {
                    pending.count_refused("ceiling");
                    return Err(NotQueued::Ceiling);
                };
                let first = self.sequence.fetch_add(len, Ordering::Relaxed);
                let budget = pending.budget(None).min(longest);
                let held = reservation.hold(first, len, budget, DeliveryStatus::Delivered);
                (first, Some(held))
            }
        };
        slot.send(Queued {
            messages: messages(first).into_iter(),
            _in_flight: in_flight,
        });
        Ok(held.map(|mut held| {
            held.queued();
            held
        }))
    }
}

impl<T: CommitToken> RequestInbox<T> {
    /// Records up to `limits`, the last being the one that takes the payloads to
    /// `max_bytes`. Only the first is waited for, for `wait`, and the rest are
    /// what is queued already. `Closed` once the queue is closed and empty.
    ///
    /// Cancel-safe: the one wait runs before any record is taken.
    pub(crate) async fn take(
        &mut self,
        limits: RecvLimits,
        wait: Duration,
    ) -> TransportResult<Vec<Message<T>>> {
        let mut messages = Vec::new();
        let mut bytes = 0_u64;
        let has_room = |taken: usize, bytes: u64| {
            taken < limits.max_records && (taken == 0 || bytes < limits.max_bytes)
        };
        while has_room(messages.len(), bytes) {
            let mut queued = match self.partial.take() {
                Some(queued) => queued,
                None if wait.is_zero() || !messages.is_empty() => match self.queue.try_recv() {
                    Ok(queued) => queued,
                    Err(TryRecvError::Disconnected) if messages.is_empty() => {
                        return Err(TransportError::Closed);
                    }
                    Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
                },
                None => match tokio::time::timeout(wait, self.queue.recv()).await {
                    Ok(Some(queued)) => queued,
                    Ok(None) => return Err(TransportError::Closed),
                    Err(_elapsed) => break,
                },
            };
            let left = limits.max_records - messages.len();
            messages.reserve(left.min(queued.messages.len()));
            while has_room(messages.len(), bytes)
                && let Some(message) = queued.messages.next()
            {
                bytes = bytes.saturating_add(message.payload.len() as u64);
                messages.push(message);
            }
            if !queued.messages.as_slice().is_empty() {
                self.partial = Some(queued);
            }
        }
        Ok(messages)
    }

    /// Refuse requests from now on. What is queued stays for [`take`](Self::take).
    pub(crate) fn close(&mut self) {
        self.queue.close();
    }
}
