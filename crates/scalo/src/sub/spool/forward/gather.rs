// Project:   scalo
// File:      crates/scalo/src/sub/spool/forward/gather.rs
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
    /// Whether blocks go without waiting, from an open or a restart until the
    /// queue has only what came since. What it held before isn't in `synced`.
    is_at_once: bool,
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
            is_at_once: true,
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
        if is_all && bytes <= self.synced {
            self.is_at_once = false;
        }
        self.synced = if is_all {
            0
        } else {
            self.synced.saturating_sub(bytes)
        };
        // Those left have waited no longer than the ones that went.
        self.since = self.since.filter(|_| self.synced > 0);
    }

    /// The queue was found empty.
    pub(super) fn drained(&mut self) {
        self.is_at_once = false;
        // A damaged entry was counted and never loaded.
        self.synced = 0;
        self.since = None;
    }

    /// The front of the queue is read again, or is past a damaged entry.
    pub(super) fn restart(&mut self) {
        self.is_at_once = true;
    }

    /// Whether the next block goes at `now`.
    pub(super) fn is_due(&self, now: Instant) -> bool {
        self.gather.is_none_or(|gather| {
            self.is_at_once
                || self.synced >= gather.bytes
                || self.due_at().is_some_and(|at| at <= now)
        })
    }

    /// When it goes if no more comes, `None` for a wait past the clock's end.
    pub(super) fn due_at(&self) -> Option<Instant> {
        self.since?.checked_add(self.gather?.wait)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const WAIT: Duration = Duration::from_secs(60);

    fn gathering(wait: Duration) -> Gathering {
        Gathering::new(Some(Gather::new(100, wait)))
    }

    #[test]
    fn blocks_go_at_once_until_the_queue_is_empty() {
        let mut gathering = gathering(WAIT);
        let now = Instant::now();
        for _ in 0..5 {
            assert!(gathering.is_due(now), "the queue may hold more");
            gathering.loaded(10, true);
        }
        gathering.drained();
        assert!(!gathering.is_due(now));
        gathering.restart();
        assert!(gathering.is_due(now));
        assert!(Gathering::new(None).is_due(now));
        // Records that keep coming don't keep it from gathering again.
        for (bytes, is_due) in [(30, true), (10, false)] {
            gathering.wrote(10);
            gathering.note_synced();
            gathering.loaded(bytes, true);
            assert_eq!(gathering.is_due(now), is_due, "{bytes} of 10 since");
        }
    }

    #[test]
    fn what_a_block_leaves_keeps_its_wait() {
        let mut gathering = gathering(WAIT);
        gathering.drained();
        gathering.wrote(150);
        gathering.note_synced();
        let due_at = gathering.due_at().unwrap();
        assert!(gathering.is_due(Instant::now()), "over the bytes");
        gathering.loaded(100, false);
        assert_eq!(gathering.due_at(), Some(due_at), "waited since then");
        assert!(!gathering.is_due(due_at - Duration::from_millis(1)));
        assert!(gathering.is_due(due_at));
        gathering.loaded(50, true);
        assert_eq!(gathering.due_at(), None);
        assert!(!gathering.is_due(due_at));
    }

    /// An entry set aside is never loaded, and no longer counts once it's gone.
    #[test]
    fn an_empty_queue_has_nothing_waiting() {
        let mut gathering = gathering(WAIT);
        gathering.drained();
        gathering.wrote(99);
        gathering.note_synced();
        gathering.drained();
        assert_eq!(gathering.due_at(), None);
        gathering.wrote(1);
        gathering.note_synced();
        let since = gathering.due_at().unwrap() - WAIT;
        assert!(!gathering.is_due(since), "1 byte of 100");
    }

    #[test]
    fn a_wait_past_the_clocks_end_never_comes() {
        let mut gathering = gathering(Duration::MAX);
        gathering.drained();
        gathering.wrote(99);
        gathering.note_synced();
        assert_eq!(gathering.due_at(), None);
        assert!(!gathering.is_due(Instant::now()));
        gathering.wrote(1);
        gathering.note_synced();
        assert!(gathering.is_due(Instant::now()), "full");
    }
}
