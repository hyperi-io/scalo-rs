// Project:   scalo
// File:      crates/scalo/src/sub/transport/inbox.rs
// Purpose:   Records queued in groups for recv, each group holding its room until taken
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::time::Duration;

use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TryRecvError;

use super::error::{TransportError, TransportResult};
use super::traits::{CommitToken, RecvLimits};
use super::types::Message;

/// The records that came together, queued as one.
pub(crate) struct Queued<T: CommitToken, R> {
    messages: std::vec::IntoIter<Message<T>>,
    /// Goes back once `recv` has taken the last record.
    _room: R,
}

impl<T: CommitToken, R> Queued<T, R> {
    pub(crate) fn new(messages: Vec<Message<T>>, room: R) -> Self {
        Self {
            messages: messages.into_iter(),
            _room: room,
        }
    }
}

/// The end of the queue `recv` takes from.
pub(crate) struct Inbox<T: CommitToken, R> {
    queue: mpsc::Receiver<Queued<T, R>>,
    /// The rest of the group `recv` last took part of.
    partial: Option<Queued<T, R>>,
}

impl<T: CommitToken, R> Inbox<T, R> {
    pub(crate) const fn new(queue: mpsc::Receiver<Queued<T, R>>) -> Self {
        Self {
            queue,
            partial: None,
        }
    }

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

    /// Take nothing more in from now on. What is queued stays for [`take`](Self::take).
    pub(crate) fn close(&mut self) {
        self.queue.close();
    }
}
