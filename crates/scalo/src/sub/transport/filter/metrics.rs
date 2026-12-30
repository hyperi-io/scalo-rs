// Project:   scalo
// File:      crates/scalo/src/sub/transport/filter/metrics.rs
// Purpose:   Metrics for transport-level message filtering
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Filter metrics -- matches per direction and action, rule evaluations per
//! direction and tier.
//!
//! Uses the `metrics` crate (no-op if no recorder installed).

use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;

use super::config::{FilterAction, FilterDirection};

/// Rules run against records, by tier: index 0 is Tier 1.
pub(super) type Tally = [u64; 3];

/// Metrics for transport filter operations.
pub struct FilterMetrics {
    /// Evaluation counters by direction then tier, registered at first use so
    /// a recorder installed after the engine is built still receives them.
    /// Asserted unwind-safe so the engine stays `UnwindSafe` as it was: a
    /// counter is an atomic add, and a panicked init leaves the cell empty.
    evaluations: AssertUnwindSafe<OnceLock<[[metrics::Counter; 3]; 2]>>,
    /// Match counters by direction then action, registered the same way.
    matches: AssertUnwindSafe<OnceLock<[[metrics::Counter; 2]; 2]>>,
}

impl FilterMetrics {
    /// Create new filter metrics (registers counters on first use via metrics macros).
    #[must_use]
    pub fn new() -> Self {
        Self {
            evaluations: AssertUnwindSafe(OnceLock::new()),
            matches: AssertUnwindSafe(OnceLock::new()),
        }
    }

    /// Record a filter match event.
    pub fn record(&self, direction: FilterDirection, action: FilterAction) {
        let counters = self.matches.get_or_init(|| {
            ["in", "out"].map(|dir| {
                ["drop", "dlq"].map(|act| {
                    metrics::counter!("transport_filtered_total", "direction" => dir, "action" => act)
                })
            })
        });
        let by_action = match direction {
            FilterDirection::In => &counters[0],
            FilterDirection::Out => &counters[1],
        };
        let counter = match action {
            FilterAction::Drop => &by_action[0],
            FilterAction::Dlq => &by_action[1],
        };
        counter.increment(1);
    }

    /// Add `tally`'s rule evaluations to `direction`'s counters.
    pub(super) fn count_evaluations(&self, direction: FilterDirection, tally: &Tally) {
        if tally.iter().all(|&n| n == 0) {
            return;
        }
        let counters = self.evaluations.get_or_init(|| {
            ["in", "out"].map(|dir| {
                ["1", "2", "3"].map(|tier| {
                    metrics::counter!("transport_filter_evaluations_total", "direction" => dir, "tier" => tier)
                })
            })
        });
        let by_tier = match direction {
            FilterDirection::In => &counters[0],
            FilterDirection::Out => &counters[1],
        };
        for (counter, &n) in by_tier.iter().zip(tally) {
            if n > 0 {
                counter.increment(n);
            }
        }
    }
}

impl Default for FilterMetrics {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_record_does_not_panic() {
        let metrics = FilterMetrics::new();
        metrics.record(FilterDirection::In, FilterAction::Drop);
        metrics.record(FilterDirection::Out, FilterAction::Dlq);
        metrics.record(FilterDirection::In, FilterAction::Dlq);
        metrics.record(FilterDirection::Out, FilterAction::Drop);
    }

    #[test]
    fn metrics_default_does_not_panic() {
        let _metrics = FilterMetrics::default();
    }

    /// The filter engine stays usable inside `catch_unwind`, as do the
    /// transports that hold it.
    #[test]
    fn the_filter_engine_is_unwind_safe() {
        fn assert_unwind_safe<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
        assert_unwind_safe::<FilterMetrics>();
        assert_unwind_safe::<super::super::TransportFilterEngine>();
    }
}
