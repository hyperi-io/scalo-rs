// Project:   scalo
// File:      crates/scalo/src/sub/spool/forward/status.rs
// Purpose:   How far behind a store and forward queue is
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::time::{Duration, SystemTime};

use crate::spool_codec::age;

/// Between updates of the oldest block's age while blocks wait.
pub(super) const AGE_EVERY: Duration = Duration::from_secs(5);

/// How far behind a [`StoreForward`](super::StoreForward) is. The bytes, blocks
/// and age outlive a restart, and the rest is since it was opened.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StoreForwardStatus {
    /// Bytes on disk still to be stored at the far end.
    pub waiting_bytes: u64,
    /// The blocks they are in: one for each `store`, and an empty one for each
    /// sync tried again after one that failed.
    pub waiting_blocks: usize,
    /// How long ago the oldest of them was written, by the host's clock. `None`
    /// with none waiting, or while it can't be read.
    pub oldest_waiting: Option<Duration>,
    /// When the far end last stored a block.
    pub last_stored: Option<SystemTime>,
    /// Records kept aside, or entries for damaged ones.
    pub set_aside: u64,
    /// False from a block that wasn't stored until one is.
    pub is_link_up: bool,
}

/// What the task last knew.
#[derive(Debug, Clone, Default)]
pub(super) struct Progress {
    pub(super) bytes: u64,
    pub(super) blocks: usize,
    /// When the oldest was written, in Unix milliseconds.
    pub(super) oldest_ms: Option<u64>,
    pub(super) last_stored: Option<SystemTime>,
    pub(super) set_aside: u64,
    pub(super) is_link_down: bool,
}

impl Progress {
    pub(super) fn status(&self) -> StoreForwardStatus {
        StoreForwardStatus {
            waiting_bytes: self.bytes,
            waiting_blocks: self.blocks,
            oldest_waiting: self.age(),
            last_stored: self.last_stored,
            set_aside: self.set_aside,
            is_link_up: !self.is_link_down,
        }
    }

    pub(super) fn age(&self) -> Option<Duration> {
        self.oldest_ms.and_then(age)
    }
}
