// Project:   scalo
// File:      src/metrics/groups/enrichment.rs
// Purpose:   Enrichment cache metrics group
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Enrichment cache metrics (GeoIP, reputation, lookup tables).

use super::super::MetricsManager;
use super::super::Series;

/// Enrichment cache metrics.
///
/// Tracks cache hit/miss rates, cache size, and lookup latency.
/// The `type` label distinguishes enrichment sources (e.g., `geoip`, `reputation`).
#[derive(Clone)]
pub struct EnrichmentMetrics {
    _private: (),
}

impl EnrichmentMetrics {
    #[must_use]
    pub fn new(manager: &MetricsManager) -> Self {
        // BARE names -- the recorder prefix layer and registry apply the namespace.

        let by_type = ["type"];
        manager.registry().describe(
            "enrichment",
            &[
                Series::counter("enrichment_cache_hits_total", "Enrichment cache hits")
                    .labels(&by_type),
                Series::counter("enrichment_cache_misses_total", "Enrichment cache misses")
                    .labels(&by_type),
                Series::gauge("enrichment_cache_size", "Current enrichment cache entries")
                    .labels(&by_type),
                Series::histogram("enrichment_duration_seconds", "Enrichment lookup latency")
                    .labels(&by_type),
            ],
        );

        Self { _private: () }
    }

    #[inline]
    pub fn record_hit(&self, enrichment_type: &str) {
        metrics::counter!("enrichment_cache_hits_total", "type" => enrichment_type.to_string())
            .increment(1);
    }

    #[inline]
    pub fn record_miss(&self, enrichment_type: &str) {
        metrics::counter!("enrichment_cache_misses_total", "type" => enrichment_type.to_string())
            .increment(1);
    }

    #[inline]
    pub fn set_cache_size(&self, enrichment_type: &str, size: usize) {
        metrics::gauge!("enrichment_cache_size", "type" => enrichment_type.to_string())
            .set(size as f64);
    }

    #[inline]
    pub fn record_duration(&self, enrichment_type: &str, seconds: f64) {
        metrics::histogram!("enrichment_duration_seconds", "type" => enrichment_type.to_string())
            .record(seconds);
    }

    /// The series of one enrichment type, resolved once, so each record costs
    /// an atomic add rather than a label build and a lookup.
    #[must_use]
    pub fn table(&self, enrichment_type: &str) -> EnrichmentTable {
        let label = enrichment_type.to_string();
        EnrichmentTable {
            hits: metrics::counter!("enrichment_cache_hits_total", "type" => label.clone()),
            misses: metrics::counter!("enrichment_cache_misses_total", "type" => label.clone()),
            size: metrics::gauge!("enrichment_cache_size", "type" => label.clone()),
            duration: metrics::histogram!("enrichment_duration_seconds", "type" => label),
        }
    }
}

/// One enrichment type's series, from [`EnrichmentMetrics::table`].
#[derive(Clone)]
pub struct EnrichmentTable {
    hits: metrics::Counter,
    misses: metrics::Counter,
    size: metrics::Gauge,
    duration: metrics::Histogram,
}

impl EnrichmentTable {
    /// Count a cache hit.
    #[inline]
    pub fn record_hit(&self) {
        self.hits.increment(1);
    }

    /// Count a cache miss.
    #[inline]
    pub fn record_miss(&self) {
        self.misses.increment(1);
    }

    /// Set the cache's entry count.
    #[inline]
    #[allow(
        clippy::cast_precision_loss,
        reason = "a cache size fits an f64 gauge exactly to 2^53"
    )]
    pub fn set_cache_size(&self, size: usize) {
        self.size.set(size as f64);
    }

    /// Record one lookup's latency.
    #[inline]
    pub fn record_duration(&self, seconds: f64) {
        self.duration.record(seconds);
    }
}

#[cfg(test)]
mod tests {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    /// A table handle and the per-call methods count into the same series.
    #[test]
    fn a_table_handle_counts_into_the_labelled_series() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            let metrics = super::EnrichmentMetrics { _private: () };
            let table = metrics.table("geoip");
            table.record_hit();
            table.record_hit();
            table.record_miss();
            metrics.record_hit("geoip");
        });
        let counts: Vec<(String, String, u64)> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(key, _, _, value)| match value {
                DebugValue::Counter(n) => {
                    let label = key.key().labels().next()?.value().to_string();
                    Some((key.key().name().to_string(), label, n))
                }
                _ => None,
            })
            .collect();
        assert!(
            counts.contains(&("enrichment_cache_hits_total".into(), "geoip".into(), 3)),
            "{counts:?}"
        );
        assert!(
            counts.contains(&("enrichment_cache_misses_total".into(), "geoip".into(), 1)),
            "{counts:?}"
        );
    }
}
