// Project:   scalo
// File:      crates/scalo/src/sub/metrics/groups/backpressure.rs
// Purpose:   Backpressure metrics group
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Backpressure metrics.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use metrics::Counter;

use super::super::MetricsManager;

/// Backpressure event tracking.
///
/// Counts backpressure activations and cumulative pause duration.
#[derive(Clone)]
pub struct BackpressureMetrics {
    pub events: Counter,
    pub duration: Counter,
    /// Microseconds paused that don't yet make a whole second of `duration`.
    rest: Arc<AtomicU64>,
}

/// Microseconds in a second.
const SECOND: u64 = 1_000_000;

impl BackpressureMetrics {
    #[must_use]
    pub fn new(manager: &MetricsManager) -> Self {
        Self {
            events: manager.counter_with_labels(
                "backpressure_events_total",
                "Backpressure activation events",
                &[],
                "backpressure",
            ),
            duration: manager.counter_with_labels(
                "backpressure_duration_seconds_total",
                "Cumulative time paused by backpressure",
                &[],
                "backpressure",
            ),
            rest: Arc::default(),
        }
    }

    #[inline]
    pub fn record_event(&self) {
        self.events.increment(1);
    }

    /// Record backpressure pause duration in seconds. The counter holds whole
    /// seconds, and what is left over counts with the next pause.
    #[inline]
    pub fn record_duration(&self, seconds: f64) {
        #[expect(
            clippy::cast_sign_loss,
            clippy::cast_possible_truncation,
            reason = "the cast saturates: a negative pause is 0"
        )]
        let paused = (seconds * SECOND as f64) as u64;
        let mut whole = 0;
        self.rest
            .update(Ordering::Relaxed, Ordering::Relaxed, |rest| {
                let total = rest.saturating_add(paused);
                whole = total / SECOND;
                total % SECOND
            });
        self.duration.increment(whole);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pauses under a second add up in place of counting as 0.
    #[test]
    fn short_pauses_add_up() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        metrics::with_local_recorder(&recorder, || {
            let paused = BackpressureMetrics {
                events: metrics::counter!("events"),
                duration: metrics::counter!("paused"),
                rest: Arc::default(),
            };
            for (seconds, total) in [(0.4, 0), (0.4, 0), (0.4, 1), (2.5, 3), (0.3, 4), (-1.0, 4)] {
                paused.record_duration(seconds);
                let text = handle.render();
                assert!(
                    text.contains(&format!("paused {total}\n")),
                    "{seconds}: {text}"
                );
            }
        });
    }

    #[test]
    fn pauses_from_many_threads_all_count() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let paused = metrics::with_local_recorder(&recorder, || BackpressureMetrics {
            events: metrics::counter!("events"),
            duration: metrics::counter!("paused"),
            rest: Arc::default(),
        });
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let paused = paused.clone();
                scope.spawn(move || {
                    for _ in 0..10_000 {
                        paused.record_duration(0.000_5);
                    }
                });
            }
        });
        let text = recorder.handle().render();
        assert!(text.contains("paused 40\n"), "{text}");
    }
}
