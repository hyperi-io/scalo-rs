// Project:   scalo
// File:      crates/scalo/src/sub/metrics/groups/mod.rs
// Purpose:   Composable metric groups
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Composable metric groups.
//!
//! Opt-in metric structs for data-plane pipeline applications. Each group registers
//! standardised metrics with BARE names (e.g. `buffer_bytes`). When the
//! [`MetricsManager`](super::MetricsManager) has a non-empty namespace, the
//! prefix layer on the global recorder and the manifest registry add a single
//! `{namespace}_` prefix uniformly (e.g. `app_buffer_bytes`).
//!
//! Feature-gated behind `service-metrics`. Apps outside this pipeline shape are unaffected.
//!
//! ## Usage
//!
//! ```rust,no_run
//! use scalo::metrics::{FlushTrigger, MetricsManager, ServiceMetrics};
//! use scalo::metrics::groups::*;
//!
//! let mgr = MetricsManager::new("loader");
//! let svc = ServiceMetrics::register(&mgr);
//! let app = AppMetrics::new(&mgr, env!("CARGO_PKG_VERSION"), "abc123");
//! let buffer = BufferMetrics::new(&mgr);
//! let consumer = ConsumerMetrics::new(&mgr);
//! let sink = SinkMetrics::new(&mgr);
//! let cb = CircuitBreakerMetrics::new(&mgr);
//! let bp = BackpressureMetrics::new(&mgr);
//!
//! // records_received_total is one series; ServiceMetrics counts it.
//! svc.records_received(100);
//! app.record_processed(100);
//! buffer.record_flush(0.042, FlushTrigger::Size);
//! consumer.record_poll_duration(0.002);
//! sink.record_duration("clickhouse", 0.015);
//! cb.record_transition("db.events", "open");
//! bp.record_event();
//! UsageMetrics.record("acme", 100);
//! ```

mod app;
mod backpressure;
mod buffer;
mod circuit_breaker;
mod consumer;
mod enrichment;
mod schema_cache;
mod sink;
mod usage;

pub use app::AppMetrics;
pub use backpressure::BackpressureMetrics;
pub use buffer::BufferMetrics;
pub use circuit_breaker::CircuitBreakerMetrics;
pub use consumer::ConsumerMetrics;
#[cfg(feature = "transport-kafka")]
pub(crate) use consumer::series as consumer_series;
pub use enrichment::{EnrichmentMetrics, EnrichmentTable};
pub use schema_cache::SchemaCacheMetrics;
pub use sink::SinkMetrics;
pub use usage::UsageMetrics;
