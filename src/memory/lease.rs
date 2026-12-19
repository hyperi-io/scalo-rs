// Project:   scalo
// File:      src/memory/lease.rs
// Purpose:   RAII lease on bytes reserved from a memory guard
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A [`MemoryLease`]: bytes taken from a [`MemoryGuard`] and given back on drop.

use std::sync::Arc;

use super::guard::MemoryGuard;
use super::usage::Window;

/// What a lease took from the guard, so dropping it gives back the same.
#[derive(Debug, Default)]
pub(super) struct Charge {
    /// The reading window the usage ledger was charged in, kept so the
    /// bytes leave that window and no other.
    pub(super) window: Option<Arc<Window>>,
    /// Whether the guard's reservation counter was charged too.
    pub(super) counted: bool,
}

/// Bytes reserved from a [`MemoryGuard`], given back when the lease drops.
///
/// Made by [`MemoryGuard::lease`] or [`MemoryGuard::lease_unchecked`]. The
/// lease keeps the usage reading window it was charged in, so its drop
/// discharges exactly its own bytes, where [`MemoryGuard::release`] names no
/// lease and spends a newer lease's bytes on an older one first.
#[must_use = "a lease held for nothing gives its bytes back at once"]
pub struct MemoryLease {
    guard: Arc<MemoryGuard>,
    bytes: u64,
    charge: Charge,
}

impl MemoryLease {
    pub(super) fn new(guard: Arc<MemoryGuard>, bytes: u64, charge: Charge) -> Self {
        Self {
            guard,
            bytes,
            charge,
        }
    }

    /// The bytes this lease holds.
    #[must_use]
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Tie the lease to `data`: the returned [`Bytes`](bytes::Bytes), its
    /// clones and its slices share one owner, and the lease drops with the
    /// last of them.
    #[cfg(feature = "bytes")]
    #[cfg_attr(docsrs, doc(cfg(feature = "bytes")))]
    pub fn carry(self, data: bytes::Bytes) -> bytes::Bytes {
        bytes::Bytes::from_owner(Leased { data, _lease: self })
    }
}

impl Drop for MemoryLease {
    fn drop(&mut self) {
        self.guard.give_back(self.bytes, &self.charge);
    }
}

impl std::fmt::Debug for MemoryLease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryLease")
            .field("bytes", &self.bytes)
            .finish_non_exhaustive()
    }
}

/// A block and the lease on it, as the owner a `Bytes` keeps alive.
#[cfg(feature = "bytes")]
struct Leased {
    data: bytes::Bytes,
    _lease: MemoryLease,
}

#[cfg(feature = "bytes")]
impl AsRef<[u8]> for Leased {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}
