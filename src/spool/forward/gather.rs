// Project:   scalo
// File:      src/spool/forward/gather.rs
// Purpose:   When a store and forward block has waited long enough to fill
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::time::Duration;

use tokio::time::Instant;

use super::StoreForwardConfig;
use crate::spool::SpoolError;

/// The most a gathered block can hold.
const LARGEST_GATHER: u64 = 64 * 1024 * 1024;

/// Loads made without waiting after the queue is opened or read again: one for
/// what it holds, and one for entries behind a damaged one, which it can't count.
const LOADS_AT_ONCE: u8 = 2;

/// How long a block waits to fill, for a sender that does better with a few
/// large ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Gather {
    /// Once this many encoded bytes are synced a block goes, with as many of the
    /// records as fit in them. From `max_block_bytes` to 64 MiB, all in memory
    /// while they're sent.
    pub bytes: u64,
    /// The longest the oldest records wait for that many, once synced.
    pub wait: Duration,
}

impl Gather {
    /// A block goes at `bytes`, or after `wait`.
    #[must_use]
    pub const fn new(bytes: u64, wait: Duration) -> Self {
        Self { bytes, wait }
    }

    pub(super) fn validate(&self, config: &StoreForwardConfig) -> Result<(), SpoolError> {
        let fail = |what: &str| Err(SpoolError::Queue(format!("store and forward: {what}")));
        if !(config.max_block_bytes..=LARGEST_GATHER).contains(&self.bytes) {
            return fail("the bytes to gather must be from max_block_bytes to 67108864");
        }
        if config
            .max_size_bytes
            .is_some_and(|max| max / 2 < self.bytes)
        {
            return fail("max_size_bytes must be at least twice the bytes to gather");
        }
        Ok(())
    }
}

/// What is synced and waiting for a block to fill.
pub(super) struct Gathering {
    /// None sends whatever is synced.
    gather: Option<Gather>,
    /// Loads still to make without waiting.
    at_once: u8,
    /// Encoded bytes written since the last sync.
    unsynced: u64,
    /// Encoded bytes synced and not loaded.
    synced: u64,
    /// Since when the oldest of those has waited.
    since: Option<Instant>,
}

impl Gathering {
    pub(super) fn new(gather: Option<Gather>) -> Self {
        Self {
            gather,
            at_once: LOADS_AT_ONCE,
            unsynced: 0,
            synced: 0,
            since: None,
        }
    }

    pub(super) fn wrote(&mut self, bytes: usize) {
        self.unsynced += bytes as u64;
    }

    pub(super) fn note_synced(&mut self) {
        self.synced += std::mem::take(&mut self.unsynced);
        if self.synced > 0 {
            self.since.get_or_insert_with(Instant::now);
        }
    }

    /// A load took `bytes`, and `is_all` when none were left.
    pub(super) fn loaded(&mut self, bytes: u64, is_all: bool) {
        self.synced = if is_all {
            self.at_once = self.at_once.saturating_sub(1);
            0
        } else {
            self.synced.saturating_sub(bytes)
        };
        self.since = (self.synced > 0).then(Instant::now);
    }

    /// The queue was found empty.
    pub(super) fn drained(&mut self) {
        self.at_once = 0;
    }

    /// The front of the queue is read again, or is past a damaged entry.
    pub(super) fn restart(&mut self) {
        self.at_once = LOADS_AT_ONCE;
    }

    /// Whether the next block goes now.
    pub(super) fn is_due(&self) -> bool {
        self.gather.is_none_or(|gather| {
            self.at_once > 0
                || self.synced >= gather.bytes
                || self.due_at().is_some_and(|at| at <= Instant::now())
        })
    }

    /// When it goes if no more comes.
    pub(super) fn due_at(&self) -> Option<Instant> {
        Some(self.since? + self.gather?.wait)
    }
}
