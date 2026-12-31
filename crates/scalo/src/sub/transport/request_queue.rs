// Project:   scalo
// File:      crates/scalo/src/sub/transport/request_queue.rs
// Purpose:   Requests queued whole for recv, and the answers held for them
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What an HTTP-served receiver keeps between a request and `recv`: a queue
//! that takes a request's records whole or not at all.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;

use super::finalizer::DeliveryStatus;
use super::in_flight::InFlight;
use super::inbox::{Inbox, Queued};
use super::pending::{Held, PendingRegistry};
use super::traits::CommitToken;
use super::types::Message;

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

/// The end of the queue that request handlers hold.
pub(crate) struct RequestIntake<T: CommitToken> {
    sender: mpsc::Sender<Queued<T, InFlight>>,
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

/// The end of that queue `recv` takes from.
pub(crate) type RequestInbox<T> = Inbox<T, InFlight>;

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
    (intake, Inbox::new(queue))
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

    /// Whether the queue has no room, counting the request it turns away. A
    /// request is spared the work of making its messages.
    #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
    pub(crate) fn is_full(&self) -> bool {
        let is_full = self.sender.capacity() == 0 && !self.sender.is_closed();
        if is_full {
            self.note_refusal("full");
        }
        is_full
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
        slot.send(Queued::new(messages(first), in_flight));
        Ok(held.map(|mut held| {
            held.queued();
            held
        }))
    }
}
