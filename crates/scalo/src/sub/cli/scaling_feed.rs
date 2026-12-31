// Project:   scalo
// File:      crates/scalo/src/sub/cli/scaling_feed.rs
// Purpose:   Periodic feeds from the process into ScalingPressure
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The tasks `ServiceRuntime` runs when `scaling.runtime_feed` is on: process
//! memory into the memory gate, and the app's own signals into components.

#[cfg(feature = "tiered-sink")]
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::concurrency::{PeriodicTask, PeriodicWorker, TickError};
use crate::memory::MemoryGuard;
use crate::scaling::ScalingPressure;

/// How often a feed reads its source.
pub(crate) const FEED_INTERVAL: Duration = Duration::from_secs(1);

/// Copies the memory guard's reading into the pressure's memory gate. Under
/// `service-metrics` it sets the `scaling_memory_pressure` gauge, and
/// `scaling_circuit_open` for an outage the batch engine reports.
struct MemoryFeed {
    pressure: Arc<ScalingPressure>,
    guard: Arc<MemoryGuard>,
    #[cfg(feature = "service-metrics")]
    gauge: Arc<crate::metrics::ServiceMetrics>,
}

impl PeriodicTask for MemoryFeed {
    async fn tick(&mut self) -> Result<(), TickError> {
        let (used, limit) = (self.guard.current_bytes(), self.guard.limit_bytes());
        self.pressure.set_memory(used, limit);
        #[cfg(feature = "service-metrics")]
        {
            if limit > 0 {
                self.gauge
                    .scaling_memory_pressure(used as f64 / limit as f64);
            }
            self.gauge
                .scaling_circuit_open(self.pressure.is_sink_down());
        }
        Ok(())
    }
}

/// Sets one component from `source` on each tick, leaving it alone while the
/// source has no reading.
struct ComponentFeed<F> {
    pressure: Arc<ScalingPressure>,
    name: String,
    source: F,
}

impl<F: Fn() -> Option<f64> + Send + 'static> PeriodicTask for ComponentFeed<F> {
    async fn tick(&mut self) -> Result<(), TickError> {
        if let Some(value) = (self.source)() {
            self.pressure.set_component(&self.name, value);
        }
        Ok(())
    }
}

/// Reports an outage of its own while `open` says so, read on each tick, so
/// one sink's closed circuit can't clear another's. Sets the
/// `scaling_circuit_open` gauge under `service-metrics`.
#[cfg(feature = "tiered-sink")]
struct CircuitFeed<F> {
    pressure: Arc<ScalingPressure>,
    open: F,
    outage: Option<crate::scaling::SinkOutage>,
    #[cfg(feature = "service-metrics")]
    gauge: Arc<crate::metrics::ServiceMetrics>,
}

#[cfg(feature = "tiered-sink")]
impl<F, Fut> PeriodicTask for CircuitFeed<F>
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = bool> + Send,
{
    async fn tick(&mut self) -> Result<(), TickError> {
        if (self.open)().await {
            self.outage
                .get_or_insert_with(|| self.pressure.report_outage());
        } else {
            self.outage = None;
        }
        #[cfg(feature = "service-metrics")]
        self.gauge
            .scaling_circuit_open(self.pressure.is_sink_down());
        Ok(())
    }
}

/// Start the memory feed, its first reading at once.
pub(crate) fn spawn_memory_feed(
    pressure: Arc<ScalingPressure>,
    guard: Arc<MemoryGuard>,
    #[cfg(feature = "service-metrics")] gauge: Arc<crate::metrics::ServiceMetrics>,
    shutdown: CancellationToken,
) -> PeriodicWorker {
    let feed = MemoryFeed {
        pressure,
        guard,
        #[cfg(feature = "service-metrics")]
        gauge,
    };
    PeriodicWorker::spawn_immediate(feed, FEED_INTERVAL, shutdown)
}

/// Start a feed of component `name` from `source`, its first reading at once.
pub(crate) fn spawn_component_feed<F>(
    pressure: Arc<ScalingPressure>,
    name: String,
    source: F,
    shutdown: CancellationToken,
) -> PeriodicWorker
where
    F: Fn() -> Option<f64> + Send + 'static,
{
    let feed = ComponentFeed {
        pressure,
        name,
        source,
    };
    PeriodicWorker::spawn_immediate(feed, FEED_INTERVAL, shutdown)
}

/// Start a feed of the circuit gate from `open`, its first reading at once.
#[cfg(feature = "tiered-sink")]
pub(crate) fn spawn_circuit_feed<F, Fut>(
    pressure: Arc<ScalingPressure>,
    open: F,
    #[cfg(feature = "service-metrics")] gauge: Arc<crate::metrics::ServiceMetrics>,
    shutdown: CancellationToken,
) -> PeriodicWorker
where
    F: Fn() -> Fut + Send + 'static,
    Fut: Future<Output = bool> + Send,
{
    let feed = CircuitFeed {
        pressure,
        open,
        outage: None,
        #[cfg(feature = "service-metrics")]
        gauge,
    };
    PeriodicWorker::spawn_immediate(feed, FEED_INTERVAL, shutdown)
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "tiered-sink")]
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::scaling::{ScalingComponent, ScalingPressureConfig};

    fn pressure() -> Arc<ScalingPressure> {
        Arc::new(ScalingPressure::new(
            ScalingPressureConfig::default(),
            vec![ScalingComponent::new("probe", 1.0, 100.0)],
        ))
    }

    /// Long enough for the task to take any tick that is due.
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    /// A reading is taken at once, then each second, and a source with no
    /// reading leaves the last value in place.
    #[tokio::test(start_paused = true)]
    async fn a_component_follows_its_source_and_keeps_the_last_reading() {
        let pressure = pressure();
        let reading = Arc::new(AtomicU64::new(40));
        let source = {
            let reading = Arc::clone(&reading);
            move || match reading.load(Ordering::Relaxed) {
                u64::MAX => None,
                value => Some(value as f64),
            }
        };
        let shutdown = CancellationToken::new();
        let _worker = spawn_component_feed(
            Arc::clone(&pressure),
            "probe".into(),
            source,
            shutdown.clone(),
        );

        settle().await;
        assert!((pressure.calculate() - 40.0).abs() < 1e-9, "the first tick");

        reading.store(70, Ordering::Relaxed);
        tokio::time::sleep(FEED_INTERVAL).await;
        assert!((pressure.calculate() - 70.0).abs() < 1e-9, "the next tick");

        reading.store(u64::MAX, Ordering::Relaxed);
        tokio::time::sleep(FEED_INTERVAL * 2).await;
        assert!((pressure.calculate() - 70.0).abs() < 1e-9, "no reading");
        shutdown.cancel();
    }

    /// The gate is open while any circuit feed's source says so, whichever feed
    /// ticks last.
    #[cfg(feature = "tiered-sink")]
    #[tokio::test(start_paused = true)]
    async fn the_circuit_gate_follows_every_source() {
        let pressure = pressure();
        pressure.set_component("probe", 50.0);
        let shutdown = CancellationToken::new();
        let sinks = [true, false].map(|open| Arc::new(AtomicBool::new(open)));
        let _workers = sinks.clone().map(|open| {
            spawn_circuit_feed(
                Arc::clone(&pressure),
                move || {
                    let open = open.load(Ordering::Relaxed);
                    async move { open }
                },
                #[cfg(feature = "service-metrics")]
                Arc::new(crate::metrics::ServiceMetrics::register(
                    &crate::metrics::MetricsManager::new_for_test(""),
                )),
                shutdown.clone(),
            )
        });

        settle().await;
        for (open, want) in [
            ([true, false], 0.0),
            ([true, true], 0.0),
            ([false, true], 0.0),
            ([false, false], 50.0),
            ([true, false], 0.0),
        ] {
            for (sink, open) in sinks.iter().zip(open) {
                sink.store(open, Ordering::Relaxed);
            }
            tokio::time::sleep(FEED_INTERVAL).await;
            let got = pressure.calculate();
            assert!((got - want).abs() < 1e-9, "{open:?}: {got}");
        }
        shutdown.cancel();
    }
}
