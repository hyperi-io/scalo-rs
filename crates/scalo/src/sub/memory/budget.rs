// Project:   scalo
// File:      crates/scalo/src/sub/memory/budget.rs
// Purpose:   A producer's own in-flight byte cap under the process memory guard
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A producer's own cap on the bytes it holds, under the process-wide
//! [`MemoryGuard`].
//!
//! The guard is one limit for the whole process, so one source that fills it
//! stops every source. A [`MemoryBudget`] gives each producer its own cap: a
//! reservation must fit the producer's cap and pass the guard, so a noisy
//! source stops at its own cap while the others carry on.
//!
//! ```rust,no_run
//! use std::sync::Arc;
//! use scalo::memory::{MemoryBudget, MemoryGuard, MemoryGuardConfig};
//!
//! let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
//! let source = MemoryBudget::new(Arc::clone(&guard), 64 * 1024 * 1024);
//! if source.try_reserve(4096) {
//!     // ... hold the batch, then:
//!     source.release(4096);
//! }
//! ```

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::MemoryGuard;

/// One producer's cap on the bytes it holds, checked before the process guard.
pub struct MemoryBudget {
    guard: Arc<MemoryGuard>,
    cap_bytes: u64,
    held_bytes: AtomicU64,
}

impl std::fmt::Debug for MemoryBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryBudget")
            .field("cap_bytes", &self.cap_bytes)
            .field("held_bytes", &self.held_bytes())
            .finish_non_exhaustive()
    }
}

impl MemoryBudget {
    /// A budget of `cap_bytes` under `guard`. A cap of 0 holds nothing.
    #[must_use]
    pub fn new(guard: Arc<MemoryGuard>, cap_bytes: u64) -> Self {
        Self {
            guard,
            cap_bytes,
            held_bytes: AtomicU64::new(0),
        }
    }

    /// Reserve `bytes` if they fit this budget's cap and the guard admits
    /// them. `false` charges nothing to either.
    pub fn try_reserve(&self, bytes: u64) -> bool {
        let cap = self.cap_bytes;
        let fits = self
            .held_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                held.checked_add(bytes).filter(|&total| total <= cap)
            })
            .is_ok();
        if !fits {
            return false;
        }
        if self.guard.try_reserve(bytes) {
            return true;
        }
        self.held_bytes.fetch_sub(bytes, Ordering::AcqRel);
        false
    }

    /// Release `bytes` reserved through this budget, from it and the guard.
    /// The budget's count stops at zero.
    pub fn release(&self, bytes: u64) {
        self.guard.release(bytes);
        let _ = self
            .held_bytes
            .try_update(Ordering::AcqRel, Ordering::Acquire, |held| {
                Some(held.saturating_sub(bytes))
            });
    }

    /// Bytes this budget holds now.
    #[must_use]
    pub fn held_bytes(&self) -> u64 {
        self.held_bytes.load(Ordering::Acquire)
    }

    /// The cap set at construction.
    #[must_use]
    pub fn cap_bytes(&self) -> u64 {
        self.cap_bytes
    }

    /// Whether this producer should stop pulling: its own cap is full, or the
    /// process is under pressure.
    #[must_use]
    pub fn under_pressure(&self) -> bool {
        self.held_bytes() >= self.cap_bytes || self.guard.under_pressure()
    }

    /// The process guard this budget sits under.
    #[must_use]
    pub fn guard(&self) -> &Arc<MemoryGuard> {
        &self.guard
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::{MemoryGuardConfig, UsageSource};

    /// A guard that reads only what callers reserve, at `limit` bytes.
    fn guard(limit: u64) -> Arc<MemoryGuard> {
        let config = MemoryGuardConfig {
            limit_bytes: limit,
            ..MemoryGuardConfig::default()
        };
        Arc::new(MemoryGuard::with_usage_source(
            config,
            UsageSource::Reservations,
        ))
    }

    /// Each producer stops at its own cap, the others keep reserving, and a
    /// refusal from either the cap or the guard charges nothing.
    #[test]
    fn a_full_budget_stops_its_producer_alone() {
        let guard = guard(1000);
        let noisy = MemoryBudget::new(Arc::clone(&guard), 300);
        let quiet = MemoryBudget::new(Arc::clone(&guard), 300);
        // (budget, bytes, admitted, its held after, guard reserved after)
        let steps: [(&MemoryBudget, u64, bool, u64, u64); 7] = [
            (&noisy, 200, true, 200, 200),
            (&noisy, 200, false, 200, 200),
            (&noisy, 100, true, 300, 300),
            (&quiet, 250, true, 250, 550),
            (&quiet, 100, false, 250, 550),
            (&noisy, 0, true, 300, 550),
            (&quiet, u64::MAX, false, 250, 550),
        ];
        for (n, (budget, bytes, admitted, held, reserved)) in steps.into_iter().enumerate() {
            assert_eq!(budget.try_reserve(bytes), admitted, "step {n}");
            assert_eq!(budget.held_bytes(), held, "step {n}");
            assert_eq!(guard.reserved_bytes(), reserved, "step {n}");
        }
        assert!(noisy.under_pressure(), "the noisy source is at its cap");
        assert!(!quiet.under_pressure(), "the quiet source has room");
        noisy.release(300);
        assert_eq!((noisy.held_bytes(), guard.reserved_bytes()), (0, 250));
        noisy.release(10);
        assert_eq!(noisy.held_bytes(), 0, "the count stops at zero");
    }

    /// The guard's limit still binds when every budget has room.
    #[test]
    fn the_process_limit_binds_under_the_caps() {
        let guard = guard(500);
        let a = MemoryBudget::new(Arc::clone(&guard), 400);
        let b = MemoryBudget::new(Arc::clone(&guard), 400);
        assert!(a.try_reserve(400));
        assert!(!b.try_reserve(200), "the process has 100 bytes left");
        assert_eq!((b.held_bytes(), guard.reserved_bytes()), (0, 400));
        assert!(b.try_reserve(100));
    }
}
