// Project:   scalo
// File:      crates/scalo/src/sub/dlq/room.rs
// Purpose:   The byte limit on entries waiting in the DLQ's queue
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The byte limit on entries waiting in the DLQ's queue.

use std::sync::Arc;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use super::entry::DlqEntry;

/// Bytes one permit stands for: a semaphore hands out at most `u32::MAX` at once.
pub(super) const STEP: usize = 1024;

/// An entry on the queue, with the room it takes until it's dropped.
pub(super) struct Queued {
    pub(super) entry: DlqEntry,
    pub(super) room: Option<OwnedSemaphorePermit>,
}

impl Queued {
    /// The bytes of room it takes.
    pub(super) fn bytes(&self) -> usize {
        self.room
            .as_ref()
            .map_or(0, |room| room.num_permits() * STEP)
    }
}

/// The queue's room. An entry larger than all of it takes all of it, so it
/// waits for an empty queue rather than for ever.
#[derive(Clone)]
pub(super) struct Room {
    free: Arc<Semaphore>,
    all: u32,
}

impl Room {
    /// Room for `max_bytes`, or `None` for 0, which is no limit.
    pub(super) fn new(max_bytes: usize) -> Option<Self> {
        let all = u32::try_from((max_bytes / STEP).max(1)).unwrap_or(u32::MAX);
        (max_bytes > 0).then(|| Self {
            free: Arc::new(Semaphore::new(all as usize)),
            all,
        })
    }

    fn needed(&self, bytes: usize) -> u32 {
        let steps = u32::try_from(bytes.div_ceil(STEP)).unwrap_or(u32::MAX);
        steps.min(self.all)
    }

    /// Room for `bytes`, or `None` when there isn't any now or another caller
    /// is waiting for some.
    pub(super) fn try_take(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let free = Arc::clone(&self.free);
        free.try_acquire_many_owned(self.needed(bytes)).ok()
    }

    /// Room for `bytes`, waiting its turn for it.
    pub(super) async fn take(&self, bytes: usize) -> Option<OwnedSemaphorePermit> {
        let free = Arc::clone(&self.free);
        // An error is a closed semaphore, and nothing closes this one.
        free.acquire_many_owned(self.needed(bytes)).await.ok()
    }
}
