// Project:   scalo
// File:      crates/scalo/src/sub/tiered_sink/config.rs
// Purpose:   TieredSink configuration
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! TieredSink configuration.

use crate::compression::{Accepts, Codec, Compression};
use crate::spool_codec::CorruptionPolicy;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::time::Duration;

/// Configuration for TieredSink.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct TieredSinkConfig {
    /// Path to the spool file for disk fallback.
    pub spool_path: PathBuf,

    /// Time limit for one send to the primary sink, on the hot path and the drain alike.
    ///
    /// A hot-path send past it spools its record to disk. A drain send past it
    /// leaves its record uncommitted at the head of the spool for the next pass,
    /// so `shutdown()` waits at most this long for a drain in flight. Either way
    /// the timeout counts as a circuit failure.
    #[serde(default = "default_send_timeout_ms")]
    pub send_timeout_ms: u64,

    /// Codec for spilled records: `none`, `zstd`, `lz4`, or `snappy` with the
    /// `compression-snappy` feature. Default zstd at level 3. Each record names
    /// the codec it was written with, so a change applies to new records and
    /// the ones already spilled still drain.
    #[serde(default = "default_compression")]
    #[cfg_attr(
        feature = "config-schema",
        schemars(schema_with = "compression_schema")
    )]
    pub compression: Compression,

    /// Strategy for draining spooled messages back to primary.
    #[serde(default)]
    pub drain_strategy: DrainStrategy,

    /// Ordering mode for message delivery.
    #[serde(default)]
    pub ordering: OrderingMode,

    /// Most bytes the spool's files take on disk, one segment of read records included. A spill past it is handled by [`when_full`](Self::when_full).
    #[serde(default)]
    pub max_spool_bytes: Option<u64>,

    /// Maximum messages in spool.
    #[serde(default)]
    pub max_spool_items: Option<usize>,

    /// Policy applied when the spool is full (see [`WhenFull`]).
    /// Default `Block`, which loses no record.
    #[serde(default)]
    pub when_full: WhenFull,

    /// Milliseconds a `send` the full spool blocks waits for the drain to make
    /// room before it returns `SpoolFull`. 0 returns at once. Default 1000.
    /// Room comes back a segment at a time, so set it above the time the
    /// drain takes to deliver one [`segment_bytes`](Self::segment_bytes).
    #[serde(default = "default_when_full_wait_ms")]
    pub when_full_wait_ms: u64,

    /// Circuit breaker: failures before opening circuit.
    #[serde(default = "default_circuit_failure_threshold")]
    pub circuit_failure_threshold: u32,

    /// Circuit breaker: how long to wait before probing.
    #[serde(default = "default_circuit_reset_timeout_ms")]
    pub circuit_reset_timeout_ms: u64,

    /// Interval for drain task to check spool.
    #[serde(default = "default_drain_interval_ms")]
    pub drain_interval_ms: u64,

    /// Most spooled records one drain pass sends in a single `send_batch`.
    /// Default 500. A pass also takes no more than a second's worth at the
    /// drain strategy's current rate.
    #[serde(default = "default_drain_batch_max_records")]
    pub drain_batch_max_records: usize,

    /// Most spooled bytes, as stored (after compression and framing), one
    /// drain pass takes. Default 4 MiB. A single record over it is still sent
    /// on its own.
    #[serde(default = "default_drain_batch_max_bytes")]
    pub drain_batch_max_bytes: u64,

    /// Most records one spilled entry holds. Spills waiting on the spill
    /// lock, from one `send_batch` or concurrent sends, are written as one
    /// entry up to this. Default 500, held to `drain_batch_max_records`.
    #[serde(default = "default_spill_batch_max_records")]
    pub spill_batch_max_records: usize,

    /// Most encoded bytes, before compression, one spilled entry holds.
    /// Default 256 KiB, held to `drain_batch_max_bytes`. Larger entries
    /// compress small records better, for more memory per write, a larger
    /// loss when one fails its CRC, and more to replay after a kill.
    #[serde(default = "default_spill_batch_max_bytes")]
    pub spill_batch_max_bytes: u64,

    /// Milliseconds the spill lock's holder waits for more spills before it
    /// writes. Default 0: a spill waits for nothing it does not have to, and
    /// each `send` waits out its linger.
    #[serde(default)]
    pub spill_batch_linger_ms: u64,

    /// Disk-aware capacity management. When configured, a background poller
    /// checks available disk space and stops spooling if the filesystem
    /// exceeds the configured usage threshold.
    #[serde(default)]
    pub disk_aware: Option<DiskAwareConfig>,

    /// Write a CRC32C over each spilled record's codec tag, write time and body,
    /// and check it on drain. A record that fails it is dropped, logged and
    /// counted in `spool_damaged_entries_total`, never sent. Default true. Off,
    /// the field is still written, as zeros, and only the length is checked.
    #[serde(default = "default_true")]
    pub crc: bool,

    /// What to do when the spill cache cannot be opened (corrupt segments /
    /// metadata). Default [`CorruptionPolicy::Quarantine`]: move the corrupt
    /// queue's files into a timestamped `corrupt-*` subdirectory of
    /// `spool_path` and start fresh. A cache another live sink holds, one
    /// written in another spool format, or one whose queued records can't be
    /// counted is refused, never quarantined.
    #[serde(default)]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "corruption_schema"))]
    pub on_corruption: CorruptionPolicy,

    /// Sync the spill cache to disk before `send` returns for a spilled record,
    /// so a record `send` accepted survives the host losing power as well as the
    /// process being killed. Default false: a spill is then flushed to the
    /// operating system, which survives a kill, and
    /// [`TieredSink::sync`](crate::tiered_sink::TieredSink::sync) makes a
    /// batch of spills durable with one sync. Costs one disk sync per spilled
    /// record, about a millisecond on network storage, on the path that runs
    /// when the sink is down.
    #[serde(default)]
    pub sync_on_spill: bool,

    /// Milliseconds between timed syncs of the spill to disk. 0 turns them
    /// off. Default 500. Each sync releases the acknowledged spills it
    /// covers, so this is also the longest a spilled piece waits, plus the
    /// flush. With 0 and `sync_on_spill` false, `send_acked` reports Errored.
    #[serde(default = "default_sync_interval_ms")]
    pub sync_interval_ms: u64,

    /// Bytes a segment file holds before the next record starts a new one. Default 16 MiB.
    #[serde(default = "default_segment_bytes")]
    pub segment_bytes: u64,

    /// The drain's read-ahead buffer in bytes. Default 64 KiB.
    #[serde(default = "default_read_buffer_bytes")]
    pub read_buffer_bytes: usize,
}

/// The codecs a spill takes.
pub(crate) const ACCEPTS: Accepts = Accepts::new(
    "tiered_sink.compression",
    &[Codec::None, Codec::Zstd, Codec::Lz4, Codec::Snappy],
);

fn default_compression() -> Compression {
    Compression::new(Codec::Zstd)
}

#[cfg(feature = "config-schema")]
fn compression_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    ACCEPTS.schema()
}

/// The policies a tiered sink takes. It rejects `hold`.
#[cfg(feature = "config-schema")]
fn corruption_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({"type": "string", "enum": ["quarantine", "fail"]})
}

fn default_true() -> bool {
    true
}

fn default_send_timeout_ms() -> u64 {
    1000
}

fn default_when_full_wait_ms() -> u64 {
    1000
}

fn default_circuit_failure_threshold() -> u32 {
    5
}

fn default_circuit_reset_timeout_ms() -> u64 {
    30_000 // 30 seconds
}

fn default_drain_interval_ms() -> u64 {
    100
}

fn default_drain_batch_max_records() -> usize {
    500
}

fn default_drain_batch_max_bytes() -> u64 {
    4 * 1024 * 1024
}

fn default_spill_batch_max_records() -> usize {
    500
}

fn default_spill_batch_max_bytes() -> u64 {
    256 * 1024
}

fn default_sync_interval_ms() -> u64 {
    crate::spool_codec::DEFAULT_SYNC_INTERVAL_MS
}

fn default_segment_bytes() -> u64 {
    crate::spool_codec::DEFAULT_SEGMENT_BYTES
}

fn default_read_buffer_bytes() -> usize {
    crate::spool_codec::DEFAULT_READ_BUFFER_BYTES
}

impl TieredSinkConfig {
    /// Create a new config with the given spool path.
    #[must_use]
    pub fn new(spool_path: impl Into<PathBuf>) -> Self {
        Self {
            spool_path: spool_path.into(),
            send_timeout_ms: default_send_timeout_ms(),
            compression: default_compression(),
            drain_strategy: DrainStrategy::default(),
            ordering: OrderingMode::default(),
            max_spool_bytes: None,
            max_spool_items: None,
            when_full: WhenFull::default(),
            when_full_wait_ms: default_when_full_wait_ms(),
            circuit_failure_threshold: default_circuit_failure_threshold(),
            circuit_reset_timeout_ms: default_circuit_reset_timeout_ms(),
            drain_interval_ms: default_drain_interval_ms(),
            drain_batch_max_records: default_drain_batch_max_records(),
            drain_batch_max_bytes: default_drain_batch_max_bytes(),
            spill_batch_max_records: default_spill_batch_max_records(),
            spill_batch_max_bytes: default_spill_batch_max_bytes(),
            spill_batch_linger_ms: 0,
            disk_aware: None,
            crc: true,
            on_corruption: CorruptionPolicy::Quarantine,
            sync_on_spill: false,
            sync_interval_ms: default_sync_interval_ms(),
            segment_bytes: default_segment_bytes(),
            read_buffer_bytes: default_read_buffer_bytes(),
        }
    }

    /// Enable per-record CRC32C integrity on the spill (see [`crc`](Self::crc)).
    #[must_use]
    pub fn crc(mut self, enabled: bool) -> Self {
        self.crc = enabled;
        self
    }

    /// Set the corrupt-cache recovery policy (see [`on_corruption`](Self::on_corruption)).
    ///
    /// ```
    /// use std::assert_matches;
    ///
    /// use scalo::tiered_sink::{CorruptionPolicy, TieredSinkConfig};
    ///
    /// let config = TieredSinkConfig::new("/var/spool/app").on_corruption(CorruptionPolicy::Quarantine);
    /// assert_matches!(config.on_corruption, CorruptionPolicy::Quarantine);
    /// ```
    #[must_use]
    pub fn on_corruption(mut self, policy: CorruptionPolicy) -> Self {
        self.on_corruption = policy;
        self
    }

    /// Set send timeout.
    #[must_use]
    pub fn send_timeout(mut self, timeout: Duration) -> Self {
        self.send_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
        self
    }

    /// Set the spill codec.
    #[must_use]
    pub fn compression(mut self, compression: Compression) -> Self {
        self.compression = compression;
        self
    }

    /// Set drain strategy.
    #[must_use]
    pub fn drain_strategy(mut self, strategy: DrainStrategy) -> Self {
        self.drain_strategy = strategy;
        self
    }

    /// Set ordering mode.
    #[must_use]
    pub fn ordering(mut self, mode: OrderingMode) -> Self {
        self.ordering = mode;
        self
    }

    /// Set maximum spool size.
    #[must_use]
    pub fn max_spool_bytes(mut self, max: u64) -> Self {
        self.max_spool_bytes = Some(max);
        self
    }

    /// Sync to disk before a spilled record is accepted (see
    /// [`sync_on_spill`](Self::sync_on_spill)).
    #[must_use]
    pub fn sync_on_spill(mut self, enabled: bool) -> Self {
        self.sync_on_spill = enabled;
        self
    }

    /// Set the spool-full overflow policy.
    #[must_use]
    pub fn when_full(mut self, policy: WhenFull) -> Self {
        self.when_full = policy;
        self
    }

    /// Set how long a blocked `send` waits for room (see
    /// [`when_full_wait_ms`](Self::when_full_wait_ms)).
    #[must_use]
    pub fn when_full_wait(mut self, wait: Duration) -> Self {
        self.when_full_wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX);
        self
    }

    /// Enable disk-aware capacity management with default settings.
    #[must_use]
    pub fn disk_aware(mut self, config: DiskAwareConfig) -> Self {
        self.disk_aware = Some(config);
        self
    }

    /// Get send timeout as Duration.
    #[must_use]
    pub fn send_timeout_duration(&self) -> Duration {
        Duration::from_millis(self.send_timeout_ms)
    }

    /// Get circuit reset timeout as Duration.
    #[must_use]
    pub fn circuit_reset_timeout(&self) -> Duration {
        Duration::from_millis(self.circuit_reset_timeout_ms)
    }

    /// Get drain interval as Duration.
    #[must_use]
    pub fn drain_interval(&self) -> Duration {
        Duration::from_millis(self.drain_interval_ms)
    }

    /// The byte cap a spool on a size-limited volume gets when none is set:
    /// nine tenths of the `sizeLimit` [`WRITABLE_PATH_LIMITS_ENV`] gives for
    /// the deepest writable path holding `spool_path`, leaving room for
    /// quarantined segments and the queue's own files.
    #[must_use]
    pub fn volume_spool_cap(&self, limits: &str) -> Option<u64> {
        limits
            .split(',')
            .filter_map(|pair| pair.split_once('='))
            .filter(|(path, _)| self.spool_path.starts_with(path.trim()))
            .max_by_key(|(path, _)| path.trim().len())
            .and_then(|(_, quantity)| parse_quantity(quantity.trim()))
            .map(|limit| limit / 10 * 9)
    }
}

/// The env var the scalo-service chart sets to each emptyDir writable path
/// with a `sizeLimit`, as `path=quantity` pairs joined by commas.
pub const WRITABLE_PATH_LIMITS_ENV: &str = "SCALO_WRITABLE_PATH_LIMITS";

/// Bytes in a Kubernetes quantity (`2Gi`, `500M`, `1.5Ti`, `1048576`), or
/// `None` for one that is not a size in bytes.
fn parse_quantity(quantity: &str) -> Option<u64> {
    const SUFFIXES: [(&str, f64); 12] = [
        ("Ki", 1024.0),
        ("Mi", 1_048_576.0),
        ("Gi", 1_073_741_824.0),
        ("Ti", 1_099_511_627_776.0),
        ("Pi", 1_125_899_906_842_624.0),
        ("Ei", 1_152_921_504_606_846_976.0),
        ("k", 1e3),
        ("M", 1e6),
        ("G", 1e9),
        ("T", 1e12),
        ("P", 1e15),
        ("E", 1e18),
    ];
    let (number, scale) = SUFFIXES
        .iter()
        .find_map(|(suffix, scale)| quantity.strip_suffix(suffix).map(|n| (n, *scale)))
        .unwrap_or((quantity, 1.0));
    let value: f64 = number.parse().ok()?;
    let bytes = value * scale;
    #[expect(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "checked finite, positive and under u64::MAX"
    )]
    (bytes.is_finite() && bytes >= 1.0 && bytes < u64::MAX as f64).then_some(bytes as u64)
}

/// Configuration for disk-aware capacity management.
///
/// When enabled, a background poller checks filesystem usage and pauses
/// spool writes when the disk exceeds the configured threshold. Writes
/// resume automatically when space is recovered.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct DiskAwareConfig {
    /// Maximum filesystem usage percentage (0.0 - 1.0) before pausing spool writes.
    /// Default: 0.8 (80%).
    #[serde(default = "default_max_usage_percent")]
    pub max_usage_percent: f64,

    /// How often to check disk usage, in seconds. 0 reads as 1.
    /// Default: 5 seconds.
    #[serde(default = "default_poll_interval_secs")]
    pub poll_interval_secs: u64,
}

fn default_max_usage_percent() -> f64 {
    0.8
}

fn default_poll_interval_secs() -> u64 {
    5
}

impl Default for DiskAwareConfig {
    fn default() -> Self {
        Self {
            max_usage_percent: default_max_usage_percent(),
            poll_interval_secs: default_poll_interval_secs(),
        }
    }
}

/// Strategy for draining spooled messages back to the primary sink.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DrainStrategy {
    /// Adaptive rate: starts slow, speeds up based on success rate.
    /// This is the default and recommended strategy.
    Adaptive {
        /// Initial drain rate (messages per second).
        #[serde(default = "default_initial_rate")]
        initial_rate: usize,
        /// Maximum drain rate (messages per second).
        #[serde(default = "default_max_rate")]
        max_rate: usize,
    },

    /// Fixed rate limit (messages per second).
    RateLimited {
        /// Messages per second.
        msgs_per_sec: usize,
    },

    /// Drain as fast as possible.
    /// Use with caution - may overwhelm a recovering sink.
    Greedy,
}

fn default_initial_rate() -> usize {
    100
}

fn default_max_rate() -> usize {
    10_000
}

impl Default for DrainStrategy {
    fn default() -> Self {
        Self::Adaptive {
            initial_rate: default_initial_rate(),
            max_rate: default_max_rate(),
        }
    }
}

impl DrainStrategy {
    /// Create adaptive strategy with custom rates.
    #[must_use]
    pub fn adaptive(initial_rate: usize, max_rate: usize) -> Self {
        Self::Adaptive {
            initial_rate,
            max_rate,
        }
    }

    /// Create rate-limited strategy.
    #[must_use]
    pub fn rate_limited(msgs_per_sec: usize) -> Self {
        Self::RateLimited { msgs_per_sec }
    }
}

/// Policy applied when the spool (disk fallback) is full -- a write that would
/// exceed `max_spool_bytes` / `max_spool_items`.
///
/// `Block` (default) preserves scalo's lossless contract: the write errors so
/// the caller backpressures the inbound source (doctrine: gate the source,
/// never silently drop the drain). `DropNewest` is explicit opt-in loss, and
/// each record it sheds counts in `tiered_sink_overflow_total{policy}` and
/// `tiered_sink_dropped_total{policy}` so the loss is alertable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum WhenFull {
    /// Backpressure: `send` waits up to `when_full_wait_ms` for the drain to
    /// make room, then fails so the caller slows the inbound source. Lossless.
    /// Default.
    #[default]
    Block,
    /// Write the overflowing record to the DLQ set with `TieredSink::with_dlq`,
    /// counted in `tiered_sink_overflow_total{policy="dlq"}`. With no DLQ, or
    /// a write the DLQ does not confirm, behaves as `Block`.
    Dlq,
    /// Drop the incoming (newest) record. Explicit opt-in loss. Keeps the
    /// older, lower-latency records already spooled.
    DropNewest,
}

/// Ordering mode for message delivery during drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum OrderingMode {
    /// New messages go hot path, spool drains in background (default).
    /// Maximizes throughput with slight ordering relaxation.
    /// New messages may arrive before older spooled messages.
    #[default]
    Interleaved,

    /// Drain spool completely before new messages use hot path, so every
    /// spooled record reaches the sink before any record sent after it.
    /// New records spool behind the backlog while it drains.
    StrictFifo,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kubernetes_quantities_read_as_bytes_or_refuse() {
        let cases: [(&str, Option<u64>); 10] = [
            ("2Gi", Some(2_147_483_648)),
            ("512Mi", Some(536_870_912)),
            ("1.5Ki", Some(1536)),
            ("10G", Some(10_000_000_000)),
            ("500k", Some(500_000)),
            ("1048576", Some(1_048_576)),
            ("", None),
            ("500m", None),
            ("-1Gi", None),
            ("lots", None),
        ];
        for (quantity, want) in cases {
            assert_eq!(parse_quantity(quantity), want, "{quantity:?}");
        }
    }

    /// The schema offers the policies a tiered sink takes, and `hold` isn't one.
    #[cfg(feature = "config-schema")]
    #[test]
    fn the_schema_leaves_out_hold() {
        let schema = serde_json::to_value(schemars::schema_for!(TieredSinkConfig)).unwrap();
        let policy = &schema["properties"]["on_corruption"];
        assert_eq!(policy["enum"], serde_json::json!(["quarantine", "fail"]));
        assert_eq!(policy["default"], "quarantine");
    }

    /// Every `when_full` value parses, and one that does not exist fails the
    /// load naming the values that do.
    #[test]
    fn when_full_refuses_a_policy_that_does_not_exist() {
        let read = |policy: &str| {
            serde_json::from_value::<TieredSinkConfig>(serde_json::json!({
                "spool_path": "/var/spool/test",
                "when_full": policy,
            }))
        };
        for (policy, want) in [
            ("block", WhenFull::Block),
            ("dlq", WhenFull::Dlq),
            ("drop_newest", WhenFull::DropNewest),
        ] {
            assert_eq!(read(policy).expect(policy).when_full, want);
        }
        let refused = read("drop_oldest").expect_err("drop_oldest is not a policy");
        let message = refused.to_string();
        for named in ["block", "dlq", "drop_newest"] {
            assert!(message.contains(named), "{message}");
        }
    }

    /// `compression` reads the shared shape, and the sink refuses gzip.
    #[test]
    fn compression_reads_the_shared_shape() {
        let read = |compression: serde_json::Value| {
            let mut doc = serde_json::json!({"spool_path": "/var/spool/test"});
            if !compression.is_null() {
                doc["compression"] = compression;
            }
            serde_json::from_value::<TieredSinkConfig>(doc).map(|c| c.compression)
        };
        assert_eq!(
            read(serde_json::Value::Null).unwrap(),
            Compression::new(Codec::Zstd)
        );
        let lz4 = read(serde_json::json!({"codec": "lz4"})).unwrap();
        assert_eq!(ACCEPTS.check(lz4), Ok(Compression::new(Codec::Lz4)));
        let gzip = read(serde_json::json!({"codec": "gzip"})).unwrap();
        assert!(ACCEPTS.check(gzip).is_err());
        assert!(read(serde_json::json!({"zstd": {"level": 1}})).is_err());
    }

    #[test]
    fn test_default_config() {
        let config = TieredSinkConfig::new("/tmp/test.queue");
        assert_eq!(config.send_timeout_ms, 1000);
        assert_eq!(config.compression, Compression::new(Codec::Zstd));
        assert_eq!(config.compression.effective_level(), Some(3));
        std::assert_matches!(config.drain_strategy, DrainStrategy::Adaptive { .. });
        assert_eq!(config.ordering, OrderingMode::Interleaved);
        assert_eq!(config.circuit_failure_threshold, 5);
        assert!(config.disk_aware.is_none());
    }

    #[test]
    fn test_builder_pattern() {
        let config = TieredSinkConfig::new("/tmp/test.queue")
            .send_timeout(Duration::from_secs(5))
            .compression(Compression::new(Codec::Lz4))
            .drain_strategy(DrainStrategy::Greedy)
            .ordering(OrderingMode::StrictFifo)
            .max_spool_bytes(1024 * 1024 * 100);

        assert_eq!(config.send_timeout_ms, 5000);
        assert_eq!(config.compression, Compression::new(Codec::Lz4));
        std::assert_matches!(config.drain_strategy, DrainStrategy::Greedy);
        assert_eq!(config.ordering, OrderingMode::StrictFifo);
        assert_eq!(config.max_spool_bytes, Some(100 * 1024 * 1024));
    }

    #[test]
    fn test_drain_strategy_constructors() {
        let adaptive = DrainStrategy::adaptive(50, 5000);
        std::assert_matches!(
            adaptive,
            DrainStrategy::Adaptive {
                initial_rate: 50,
                max_rate: 5000
            }
        );

        let rate_limited = DrainStrategy::rate_limited(1000);
        std::assert_matches!(
            rate_limited,
            DrainStrategy::RateLimited { msgs_per_sec: 1000 }
        );
    }

    #[test]
    fn test_duration_conversions() {
        let config = TieredSinkConfig::new("/tmp/test.queue");
        assert_eq!(config.send_timeout_duration(), Duration::from_secs(1));
        assert_eq!(config.circuit_reset_timeout(), Duration::from_secs(30));
        assert_eq!(config.drain_interval(), Duration::from_millis(100));
    }
}
