// Project:   scalo
// File:      src/transport/kafka/config.rs
// Purpose:   Kafka transport configuration with profiles and config-driven overrides
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka configuration with profile-based defaults and config-driven overrides.
//!
//! ## Profile System
//!
//! Kafka uses a profile-based configuration system where:
//! 1. A **profile** provides opinionated librdkafka defaults for a use case
//! 2. The **sizing surface** ([`KafkaSizingConfig`]) sets batching, codec and
//!    delivery settings over it
//! 3. **User config** can override any librdkafka setting via `librdkafka_overrides`
//! 4. Overrides always win: every producer and consumer path applies
//!    `librdkafka_overrides` after the profile and the sizing surface
//!
//! ## Available Profiles
//!
//! - **`production`** ([`PRODUCTION_PROFILE`]): cooperative rebalancing, 1 MiB
//!   fetches, offsets committed by the service.
//! - **`devtest`** ([`DEVTEST_PROFILE`]): smaller queues, fast reconnects and
//!   connection-close logging.
//!
//! Both are defined in [`crate::kafka_config`], with the producer profiles.
//!
//! ## Example YAML Config
//!
//! ```yaml
//! kafka:
//!   profile: production
//!   brokers:
//!     - kafka1:9092
//!     - kafka2:9092
//!   group: my-consumer-group
//!   topics:
//!     - events
//!   # Override specific librdkafka settings
//!   librdkafka_overrides:
//!     fetch.min.bytes: "2097152"  # 2MB instead of profile's 1MB
//!     statistics.interval.ms: "5000"
//! ```

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};

use super::tls_settings::TLS_LIST_KEYS;
use crate::compression::{Accepts, Codec, Compression};
#[cfg(feature = "config")]
use crate::config::flat_env::{ApplyFlatEnv, EnvVarDoc};
#[cfg(feature = "config")]
use crate::config::flat_vars::{
    FlatVar, apply_flat_vars, flat_env_lookup, flat_var_docs, put, put_some,
};
use std::fmt;
use std::str::FromStr;

// ============================================================================
// Message-size ceiling (one number across the three layers)
// ============================================================================

/// The largest single record the pipeline carries, in bytes (16 MiB).
///
/// This is ONE number shared by three layers that must agree: the broker's
/// `message.max.bytes` (and `replica.fetch.max.bytes`), the topic's
/// `max.message.bytes`, and the producer's own `message.max.bytes` set here.
/// Raise one without the others and the odd layer rejects or stalls -- the
/// producer refuses locally with `MSG_SIZE_TOO_LARGE`, or the consumer never
/// fetches the record.
///
/// 16 MiB is derived from filebeat's own `message_max_bytes` ceiling of 10 MiB
/// (it truncates past that, so no input can deliver more) plus headroom for the
/// ~1.5x growth an enrichment pass adds when it re-enters Kafka. It is a
/// CEILING, not a tuning dial: the sizing profiles vary batching and latency,
/// never the largest record the pipeline accepts.
pub const MESSAGE_MAX_BYTES: i32 = 16_777_216;

/// The per-partition fetch size every sizing profile sets (1 MiB).
///
/// librdkafka's `max.partition.fetch.bytes` is the INITIAL size of a
/// partition's fetch: a record larger than it grows the fetch until the whole
/// record arrives, so a record up to [`MESSAGE_MAX_BYTES`] still comes through.
/// What the value bounds is memory: each fetch reply carries up to this many
/// compressed bytes per partition, and librdkafka decompresses all of it into
/// its own buffers before the application reads a record.
pub const PARTITION_FETCH_BYTES: i32 = 1_048_576;

// ============================================================================
// Producer codec
// ============================================================================

/// The codec every sizing profile produces with, at its default level 3.
///
/// Every app image has to link a librdkafka built with zstd: without it,
/// producer creation fails on this default, and a consumer cannot read the
/// batches it writes.
pub(crate) const DEFAULT_PRODUCER_COMPRESSION: Compression = Compression::new(Codec::Zstd);

/// The codecs `sizing.producer.compression` takes. librdkafka applies them, so
/// snappy needs no scalo feature.
pub const KAFKA_ACCEPTS: Accepts =
    Accepts::new("kafka.sizing.producer.compression", &Codec::ALL).external();

#[cfg(feature = "config-schema")]
fn producer_compression_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    KAFKA_ACCEPTS.schema()
}

// ============================================================================
// Consumer group protocol (KIP-848)
// ============================================================================

/// Which consumer-group rebalance protocol the consumer joins with.
///
/// `classic` is the default. A KIP-848 member is refused outright by a group
/// still holding classic members, and librdkafka reports no join for a KIP-848
/// member that holds no partitions, so the transport cannot tell a working
/// KIP-848 consumer from a stuck one. KIP-848 is therefore opt-in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum ConsumerProtocol {
    /// KIP-848: the broker's group coordinator computes the assignment and
    /// pushes it on the heartbeat, so adding or removing a member costs no
    /// stop-the-world rebalance -- the difference a KEDA scale event feels.
    /// Requires a Kafka 4.0+ broker. A consumer the broker refuses is rebuilt
    /// as [`Classic`](Self::Classic).
    Consumer,

    /// The pre-4.0 protocol: the group leader computes the assignment and
    /// every member stops consuming while it does. Every broker speaks it.
    #[default]
    Classic,
}

impl ConsumerProtocol {
    /// The librdkafka `group.protocol` value.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Consumer => "consumer",
            Self::Classic => "classic",
        }
    }
}

impl FromStr for ConsumerProtocol {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "consumer" => Ok(Self::Consumer),
            "classic" => Ok(Self::Classic),
            _ => Err(format!(
                "unknown kafka consumer protocol {s:?}; expected one of: consumer, classic"
            )),
        }
    }
}

impl std::fmt::Display for ConsumerProtocol {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Consumer properties librdkafka refuses alongside `group.protocol=consumer`.
///
/// `rd_kafka_conf_finalize` rejects the whole client if any of these was set at
/// all -- the value is irrelevant, only that it was touched -- so they are
/// stripped after every config layer has run rather than skipped in one of
/// them. Their KIP-848 replacements are broker-side
/// (`group.consumer.session.timeout.ms`,
/// `group.consumer.heartbeat.interval.ms`) or renamed
/// (`partition.assignment.strategy` becomes `group.remote.assignor`).
pub const CLASSIC_ONLY_CONSUMER_KEYS: &[&str] = &[
    "partition.assignment.strategy",
    "session.timeout.ms",
    "heartbeat.interval.ms",
    "group.protocol.type",
];

// ============================================================================
// Self-Regulation Profile (Kafka sizing surface)
// ============================================================================

/// Opinionated sizing profile for the Kafka GET/SEND surface.
///
/// The profile sets default values for all named knobs below. An explicit
/// per-knob value in [`KafkaSizingConfig`] always wins over the profile
/// default. The raw librdkafka maps win over both, and
/// [`KafkaConfig::librdkafka_overrides`] is applied after all of them.
///
/// Profiles target the BYTE-level throughput budget and latency envelope.
/// They differ in batching and latency only: every profile produces with
/// `zstd` at `compression.level` 3.
///
/// | Profile | Use case |
/// |---|---|
/// | `throughput` (default) | PB/day batch ingest, large fanout topics |
/// | `balanced` | Mixed OLTP + analytics, moderate batch size |
/// | `low_latency` | Near-real-time, event-driven, small messages |
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum SelfRegulationProfile {
    /// Maximum throughput: generous byte budgets, tolerates batching delay.
    ///
    /// Consumer: 1 MiB fetch.min.bytes, 50 ms wait, 1 MiB per-partition,
    /// 50 MiB total, 2000 poll-safety cap.
    /// Producer: 128 KiB batch, 20 ms linger, zstd level 3, 64 MiB buffer,
    /// 5 in-flight, 16 MiB record ceiling.
    #[default]
    Throughput,

    /// Balanced: moderate batching, 5 ms linger, smaller per-partition budget.
    ///
    /// Consumer: 256 KiB fetch.min.bytes, 25 ms wait, 1 MiB per-partition,
    /// 50 MiB total, 1000 poll-safety cap.
    /// Producer: 64 KiB batch, 5 ms linger, zstd level 3, 32 MiB buffer,
    /// 5 in-flight, 16 MiB record ceiling.
    Balanced,

    /// Low latency: minimal batching delay, smaller buffers.
    ///
    /// Consumer: 1 byte fetch.min.bytes, 5 ms wait, 1 MiB per-partition,
    /// 16 MiB total, 500 poll-safety cap.
    /// Producer: 16 KiB batch, 0 ms linger, zstd level 3, 16 MiB buffer,
    /// 5 in-flight, 16 MiB record ceiling.
    LowLatency,
}

impl SelfRegulationProfile {
    /// Return the consumer knob defaults for this profile.
    #[must_use]
    pub fn consumer_defaults(self) -> ConsumerKnobs {
        match self {
            Self::Throughput => ConsumerKnobs {
                // 1 MiB -- forces broker to batch at least one full record page.
                fetch_min_bytes: Some(1_048_576),
                // 50 ms -- gives broker time to fill the 1 MiB budget.
                fetch_max_wait_ms: Some(50),
                // Bounds what one fetch decompresses per partition. A larger record grows the fetch.
                max_partition_fetch_bytes: Some(PARTITION_FETCH_BYTES),
                // 50 MiB -- caps total network fetch per round-trip, and stays
                // under the 55 MiB the broker holds read-only on MSK Express.
                fetch_max_bytes: Some(52_428_800),
                // 2000 -- poll-safety cap enforced by the recv() loop.
                max_poll_records: Some(2000),
            },
            Self::Balanced => ConsumerKnobs {
                fetch_min_bytes: Some(262_144), // 256 KiB
                fetch_max_wait_ms: Some(25),
                max_partition_fetch_bytes: Some(PARTITION_FETCH_BYTES),
                fetch_max_bytes: Some(52_428_800), // 50 MiB
                max_poll_records: Some(1000),
            },
            Self::LowLatency => ConsumerKnobs {
                fetch_min_bytes: Some(1),   // no batching threshold
                fetch_max_wait_ms: Some(5), // return fast
                max_partition_fetch_bytes: Some(PARTITION_FETCH_BYTES),
                fetch_max_bytes: Some(16_777_216), // 16 MiB
                max_poll_records: Some(500),
            },
        }
    }

    /// Return the producer knob defaults for this profile.
    #[must_use]
    pub fn producer_defaults(self) -> ProducerKnobs {
        match self {
            Self::Throughput => ProducerKnobs {
                // 128 KiB per MessageSet -- batches up fast but not excessive.
                batch_size_bytes: Some(131_072),
                // 20 ms -- enough time to fill the 128 KiB batch.
                linger_ms: Some(20),
                // The same codec on every profile. The level follows it.
                compression: Some(DEFAULT_PRODUCER_COMPRESSION),
                // 64 MiB total producer queue (queue.buffering.max.kbytes in KiB).
                buffer_memory_bytes: Some(67_108_864),
                // 5 in-flight per connection -- matches exactly-once safe limit.
                max_in_flight: Some(5),
                // Profiles leave idempotence unset. The default (on) is applied
                // in resolved_producer_map, independent of profile.
                idempotence: None,
                // The pipeline-wide record ceiling -- identical on every
                // profile, see MESSAGE_MAX_BYTES.
                message_max_bytes: Some(MESSAGE_MAX_BYTES),
            },
            Self::Balanced => ProducerKnobs {
                batch_size_bytes: Some(65_536), // 64 KiB
                linger_ms: Some(5),
                compression: Some(DEFAULT_PRODUCER_COMPRESSION),
                buffer_memory_bytes: Some(33_554_432), // 32 MiB
                max_in_flight: Some(5),
                idempotence: None,
                message_max_bytes: Some(MESSAGE_MAX_BYTES),
            },
            Self::LowLatency => ProducerKnobs {
                batch_size_bytes: Some(16_384), // 16 KiB
                linger_ms: Some(0),             // send immediately
                compression: Some(DEFAULT_PRODUCER_COMPRESSION),
                buffer_memory_bytes: Some(16_777_216), // 16 MiB
                max_in_flight: Some(5),
                idempotence: None,
                message_max_bytes: Some(MESSAGE_MAX_BYTES),
            },
        }
    }
}

/// Named consumer sizing knobs.
///
/// All fields are `Option<T>`: `None` means "use the profile default".
/// An explicit `Some(v)` wins over the profile default.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct ConsumerKnobs {
    /// Minimum bytes the broker must have ready before responding to a Fetch.
    ///
    /// librdkafka: `fetch.min.bytes` (default 1 byte).
    /// Raising this batches more data per round-trip but adds latency when
    /// topic traffic is low.
    #[serde(default)]
    pub fetch_min_bytes: Option<i32>,

    /// Maximum milliseconds the broker may wait to fill `fetch.min.bytes`.
    ///
    /// librdkafka: `fetch.wait.max.ms` (default 500 ms).
    /// Works in tandem with `fetch_min_bytes` -- the broker returns whatever
    /// it has when this timer fires even if `fetch.min.bytes` is not met.
    #[serde(default)]
    pub fetch_max_wait_ms: Option<u32>,

    /// Bytes requested per partition per Fetch request.
    ///
    /// librdkafka: `max.partition.fetch.bytes` (alias `fetch.message.max.bytes`,
    /// default 1 MiB). It bounds memory, not record size: librdkafka grows the
    /// fetch for a record larger than it until the whole record arrives, and
    /// decompresses everything a fetch returns before the application reads it.
    /// Every profile sets [`PARTITION_FETCH_BYTES`].
    #[serde(default)]
    pub max_partition_fetch_bytes: Option<i32>,

    /// Maximum total bytes returned by the broker for a single Fetch request
    /// across all partitions.
    ///
    /// librdkafka: `fetch.max.bytes` (default 50 MiB). A first batch larger
    /// than it is still returned whole. Keep it at or under 50 MiB: MSK
    /// Express holds the broker's own 55 MiB fetch ceiling read-only, so
    /// asking for more is a number that can never be honoured.
    #[serde(default)]
    pub fetch_max_bytes: Option<i32>,

    /// Maximum number of messages one `KafkaTransport::recv()` or `recv_limited()`
    /// call returns, whatever `max` the caller passes. At least 1: a receiving
    /// transport refuses 0 when it is built, because a receive always takes its
    /// first record.
    ///
    /// `max.poll.records` does NOT exist in librdkafka, so this is a CLIENT-SIDE
    /// cap, read through `KafkaSizingConfig::effective_poll_cap()` when the
    /// transport is built. It bounds the batch size delivered to the WorkBatch
    /// layer, not the network fetch size (which is byte-governed by the knobs
    /// above).
    #[serde(default)]
    pub max_poll_records: Option<usize>,
}

/// Named producer sizing knobs.
///
/// All fields are `Option<T>`: `None` means "use the profile default".
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct ProducerKnobs {
    /// Maximum bytes per MessageSet (librdkafka `batch.size`, default 1 MiB).
    ///
    /// This is the PER-BATCH ceiling, not the total queue size. Raise this for
    /// fewer, larger network writes. Note: `batch.size` in librdkafka is in
    /// bytes (matches the Java Kafka client name and unit).
    #[serde(default)]
    pub batch_size_bytes: Option<i32>,

    /// Accumulation delay before transmitting a MessageSet.
    ///
    /// librdkafka: `linger.ms` (alias for `queue.buffering.max.ms`, default 5 ms).
    /// Higher values fill larger batches; 0 sends immediately.
    #[serde(default)]
    pub linger_ms: Option<u32>,

    /// Codec and level for MessageSets: librdkafka's `compression.type` and
    /// `compression.level`. Codec `none`, `gzip`, `snappy`, `lz4` or `zstd`.
    /// Default (all profiles): zstd at level 3.
    ///
    /// An unset level is the codec's default (zstd 3, gzip 6), and lz4, snappy
    /// and none set no level, so lz4 never drops into its slow high-compression
    /// mode. A raw map that names a codec takes that codec's default level, or
    /// keeps this level when it names this codec.
    #[serde(default)]
    #[cfg_attr(
        feature = "config-schema",
        schemars(schema_with = "producer_compression_schema")
    )]
    pub compression: Option<Compression>,

    /// Total byte budget for the producer's in-memory queue.
    ///
    /// librdkafka: `queue.buffering.max.kbytes` (in KiB, default 1 GiB).
    /// This is the TOTAL queue, not per-batch. Set lower to bound memory
    /// usage in containers. Stored as bytes in this struct. Divided by 1024
    /// when applied to librdkafka.
    #[serde(default)]
    pub buffer_memory_bytes: Option<u64>,

    /// Maximum concurrent in-flight requests per broker connection.
    ///
    /// librdkafka: `max.in.flight.requests.per.connection` (default 1,000,000).
    /// Set to 5 to match the exactly-once safe limit (KIP-98) and to bound
    /// memory/reorder window. Matches the Java Kafka producer default for
    /// idempotent producers.
    #[serde(default)]
    pub max_in_flight: Option<u32>,

    /// Enable the Kafka idempotent producer (`enable.idempotence`).
    ///
    /// `None` (default) -> ON: scalo enables idempotence by default (v2.10) as
    /// the cheap "effectively-once" step -- it dedups producer-retry writes in
    /// the broker at near-zero cost. Idempotence REQUIRES `acks=all`,
    /// `max.in.flight<=5` and `retries>0`, so when on
    /// [`resolved_producer_map`](KafkaSizingConfig::resolved_producer_map)
    /// forces `acks=all` and clamps `max.in.flight` to 5. Set `Some(false)` to
    /// opt out (e.g. a latency-bound topic that wants `acks=1`). The raw
    /// `producer_librdkafka` escape hatch still wins over this.
    #[serde(default)]
    pub idempotence: Option<bool>,

    /// Largest single record the producer will put on the wire, in bytes.
    ///
    /// librdkafka: `message.max.bytes`, whose default of 1,000,000 rejects an
    /// oversize record LOCALLY with `MSG_SIZE_TOO_LARGE` -- the broker never
    /// sees it, so raising the broker's ceiling alone changes nothing. Three
    /// layers have to agree: the broker's `message.max.bytes`, the topic's
    /// `max.message.bytes`, and this. Default on every profile:
    /// [`MESSAGE_MAX_BYTES`] (16 MiB). `batch.size` is unrelated -- it is a
    /// soft target and a larger record still ships as its own batch.
    #[serde(default)]
    pub message_max_bytes: Option<i32>,
}

/// Kafka sizing surface: profile + named per-knob overrides + raw escape hatch.
///
/// Resolution precedence (lowest to highest), the same on every producer and
/// consumer path:
/// 1. `SelfRegulationProfile` defaults
/// 2. Named knobs in `consumer` / `producer` (explicit `Some(v)` wins)
/// 3. Raw librdkafka maps `consumer_librdkafka` / `producer_librdkafka`
/// 4. [`KafkaConfig::librdkafka_overrides`], which the transport applies after
///    this whole surface
///
/// The raw maps are logged (one line per key) when they override a property
/// that the sizing surface depends on (the fetch byte sizes and
/// `enable.auto.commit`).
#[derive(Clone, Default, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct KafkaSizingConfig {
    /// Sizing profile (throughput / balanced / low_latency).
    #[serde(default)]
    pub profile: SelfRegulationProfile,

    /// Per-knob consumer overrides (any `Some(v)` beats the profile default).
    #[serde(default)]
    pub consumer: ConsumerKnobs,

    /// Per-knob producer overrides (any `Some(v)` beats the profile default).
    #[serde(default)]
    pub producer: ProducerKnobs,

    /// Raw librdkafka consumer properties, winning over the profile and the
    /// named knobs. [`KafkaConfig::librdkafka_overrides`] is applied after
    /// them.
    ///
    /// Keys must be valid librdkafka property names (e.g. `fetch.wait.max.ms`).
    /// An invalid key silently no-ops in librdkafka -- double-check spelling.
    /// A key replaces the other librdkafka name for its property from the
    /// layers below it (`fetch.message.max.bytes` for
    /// `max.partition.fetch.bytes`).
    #[serde(default)]
    pub consumer_librdkafka: BTreeMap<String, String>,

    /// Raw librdkafka producer properties, winning over the profile and the
    /// named knobs. Only [`KafkaConfig::librdkafka_overrides`] is applied after
    /// them.
    ///
    /// Keys must be valid librdkafka property names (e.g. `linger.ms`). A key
    /// replaces the other librdkafka name for its property from the layers
    /// below it (`compression.codec` for `compression.type`,
    /// `request.required.acks` for `acks`).
    #[serde(default)]
    pub producer_librdkafka: BTreeMap<String, String>,
}

impl fmt::Debug for KafkaSizingConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaSizingConfig")
            .field("profile", &self.profile)
            .field("consumer", &self.consumer)
            .field("producer", &self.producer)
            .field(
                "consumer_librdkafka",
                &RedactedRawMap(raw_layer(&self.consumer_librdkafka)),
            )
            .field(
                "producer_librdkafka",
                &RedactedRawMap(raw_layer(&self.producer_librdkafka)),
            )
            .finish()
    }
}

// ============================================================================
// Keys the sizing governor depends on -- logged when raw-overridden.
// ============================================================================

/// Consumer property names whose values the sizing governor reads to compute
/// byte budgets. When the raw escape hatch overrides one of these, we log a
/// warning so the operator knows the governor's assumptions have changed.
const GOVERNOR_CONSUMER_KEYS: &[&str] = &[
    "fetch.min.bytes",
    "fetch.max.bytes",
    "fetch.wait.max.ms",
    "max.partition.fetch.bytes",
    "fetch.message.max.bytes",
    "enable.auto.commit",
];

/// Producer property names the sizing governor sets.
const GOVERNOR_PRODUCER_KEYS: &[&str] = &[
    "batch.size",
    "linger.ms",
    "queue.buffering.max.ms",
    "compression.type",
    "compression.codec",
    "compression.level",
    "queue.buffering.max.kbytes",
    "max.in.flight.requests.per.connection",
    "message.max.bytes",
    "partitioner",
    "sticky.partitioning.linger.ms",
    // Effectively-once invariants (v2.10): the sizing surface sets these when
    // idempotence is on. A raw override changes the delivery guarantee.
    "enable.idempotence",
    "acks",
    "retries",
];

impl KafkaSizingConfig {
    /// Resolve the effective consumer librdkafka key/value map.
    ///
    /// Precedence: profile defaults < named knobs < raw `consumer_librdkafka`.
    /// A raw key replaces its librdkafka alias from the layers below it, so
    /// `fetch.message.max.bytes` there removes the named
    /// `max.partition.fetch.bytes`.
    ///
    /// This is a PURE function -- suitable for unit testing without a live
    /// broker. The caller feeds the returned map into `ClientConfig::set`.
    #[must_use]
    pub fn resolved_consumer_map(&self) -> BTreeMap<String, String> {
        let profile_knobs = self.profile.consumer_defaults();

        // Merge: explicit `Some` wins over profile default.
        let fetch_min_bytes = self
            .consumer
            .fetch_min_bytes
            .or(profile_knobs.fetch_min_bytes)
            .unwrap_or(1);
        let fetch_max_wait_ms = self
            .consumer
            .fetch_max_wait_ms
            .or(profile_knobs.fetch_max_wait_ms)
            .unwrap_or(500);
        let max_partition_fetch_bytes = self
            .consumer
            .max_partition_fetch_bytes
            .or(profile_knobs.max_partition_fetch_bytes)
            .unwrap_or(1_048_576);
        let fetch_max_bytes = self
            .consumer
            .fetch_max_bytes
            .or(profile_knobs.fetch_max_bytes)
            .unwrap_or(52_428_800);

        let mut map = BTreeMap::new();
        map.insert("fetch.min.bytes".to_string(), fetch_min_bytes.to_string());
        map.insert(
            "fetch.wait.max.ms".to_string(),
            fetch_max_wait_ms.to_string(),
        );
        map.insert(
            "max.partition.fetch.bytes".to_string(),
            max_partition_fetch_bytes.to_string(),
        );
        map.insert("fetch.max.bytes".to_string(), fetch_max_bytes.to_string());

        for (k, v) in &self.consumer_librdkafka {
            if GOVERNOR_CONSUMER_KEYS.contains(&k.as_str()) {
                tracing::warn!(
                    key = k.as_str(),
                    value = v.as_str(),
                    "kafka sizing: raw consumer_librdkafka overrides a governor key"
                );
            }
        }
        overlay_raw_layers(&mut map, &[raw_layer(&self.consumer_librdkafka)]);
        map
    }

    /// Resolve the effective producer librdkafka key/value map.
    ///
    /// Precedence: profile defaults < named knobs < raw `producer_librdkafka`.
    /// The transport applies [`KafkaConfig::librdkafka_overrides`] after this
    /// map on every producer path.
    ///
    /// `compression.level` follows the codec: the named compression's level,
    /// or the default level of a codec a raw map names, unless a raw map names
    /// a level. A raw key also replaces its librdkafka alias from the layers
    /// below it.
    ///
    /// KIP-794 note: librdkafka does not support `partitioner.ignore.keys` (a
    /// Java-client-only property). The librdkafka equivalent for uniform sticky
    /// null-key distribution is `sticky.partitioning.linger.ms` (default 10 ms,
    /// works with the `consistent_random` default partitioner). We set this to
    /// `linger_ms` so null-key batches accumulate for one full linger window
    /// before rotation, which is the closest functional match to KIP-794's
    /// intent for the librdkafka client.
    ///
    /// This is a PURE function -- suitable for unit testing without a live broker.
    #[must_use]
    pub fn resolved_producer_map(&self) -> BTreeMap<String, String> {
        self.producer_map_under(Vec::new())
    }

    /// The producer map with `outer`, a raw layer applied after
    /// `producer_librdkafka`, laid over it.
    pub(crate) fn producer_map_under(&self, outer: RawLayer<'_>) -> BTreeMap<String, String> {
        let mut map = self.named_producer_map();
        for (k, v) in &self.producer_librdkafka {
            if GOVERNOR_PRODUCER_KEYS.contains(&k.as_str()) {
                tracing::warn!(
                    key = k.as_str(),
                    value = v.as_str(),
                    "kafka sizing: raw producer_librdkafka overrides a governor key"
                );
            }
        }
        let layers = [raw_layer(&self.producer_librdkafka), outer];
        overlay_raw_layers(&mut map, &layers);
        settle_compression_level(&mut map, &layers, self.producer_compression());
        map
    }

    /// The named producer compression: the knob, else the profile's.
    fn producer_compression(&self) -> Compression {
        self.producer
            .compression
            .or(self.profile.producer_defaults().compression)
            .unwrap_or(Compression::NONE)
    }

    /// The producer map from the profile and the named knobs alone.
    fn named_producer_map(&self) -> BTreeMap<String, String> {
        let profile_knobs = self.profile.producer_defaults();

        let batch_size_bytes = self
            .producer
            .batch_size_bytes
            .or(profile_knobs.batch_size_bytes)
            .unwrap_or(1_000_000);
        let linger_ms = self
            .producer
            .linger_ms
            .or(profile_knobs.linger_ms)
            .unwrap_or(5);
        let compression = self.producer_compression();
        let buffer_memory_bytes = self
            .producer
            .buffer_memory_bytes
            .or(profile_knobs.buffer_memory_bytes)
            .unwrap_or(1_073_741_824); // 1 GiB (librdkafka default)
        let message_max_bytes = self
            .producer
            .message_max_bytes
            .or(profile_knobs.message_max_bytes)
            .unwrap_or(MESSAGE_MAX_BYTES);
        // Effectively-once (v2.10): idempotence ON by default. It REQUIRES
        // max.in.flight<=5, so when on we clamp the resolved value to 5 (a
        // higher value would make librdkafka reject the producer at init).
        let idempotence = self.producer.idempotence.unwrap_or(true);
        let mut max_in_flight = self
            .producer
            .max_in_flight
            .or(profile_knobs.max_in_flight)
            .unwrap_or(1_000_000);
        if idempotence && max_in_flight > 5 {
            tracing::warn!(
                requested = max_in_flight,
                "kafka sizing: idempotence requires max.in.flight<=5; clamping to 5"
            );
            max_in_flight = 5;
        }

        // queue.buffering.max.kbytes is in KiB -- convert from bytes.
        let buffer_kib = (buffer_memory_bytes / 1024).max(1);

        let mut map = BTreeMap::new();
        map.insert("batch.size".to_string(), batch_size_bytes.to_string());
        map.insert("linger.ms".to_string(), linger_ms.to_string());
        map.insert(
            "compression.type".to_string(),
            compression.codec.name().to_string(),
        );
        if let Some(level) = compression.effective_level() {
            map.insert("compression.level".to_string(), level.to_string());
        }
        map.insert(
            "queue.buffering.max.kbytes".to_string(),
            buffer_kib.to_string(),
        );
        map.insert(
            "max.in.flight.requests.per.connection".to_string(),
            max_in_flight.to_string(),
        );
        // The client-side record ceiling. Without it librdkafka rejects
        // anything over 1,000,000 bytes before the broker is consulted.
        map.insert(
            "message.max.bytes".to_string(),
            message_max_bytes.to_string(),
        );

        // Effectively-once (v2.10): enable the idempotent producer by default.
        // Dedups producer-retry writes in the broker at near-zero cost. It
        // REQUIRES acks=all (forced here) and retries>0 (librdkafka default is
        // high, left alone). Opt out with producer.idempotence=Some(false), or
        // override either key via a raw map, which is laid over this one and
        // wins. Disabling restores the prior leader-/profile-ack behaviour.
        if idempotence {
            map.insert("enable.idempotence".to_string(), "true".to_string());
            map.insert("acks".to_string(), "all".to_string());
        } else {
            map.insert("enable.idempotence".to_string(), "false".to_string());
        }

        // KIP-794 / uniform sticky for null-keyed messages.
        // `partitioner.ignore.keys` is a Java-client-only property and does
        // NOT exist in librdkafka. The librdkafka equivalent is to keep the
        // default `consistent_random` partitioner (null keys -> random
        // partition) and set `sticky.partitioning.linger.ms` equal to the
        // linger window so null-key batches stick to one partition until the
        // batch is full, then rotate. This is the closest functional match to
        // KIP-794 available in librdkafka.
        //
        // We do NOT set `partitioner` here to avoid overriding any caller-
        // supplied value (keyed RoutedSender paths set their own partitioner).
        map.insert(
            "sticky.partitioning.linger.ms".to_string(),
            linger_ms.to_string(),
        );

        map
    }

    /// Return the effective poll-safety cap (max messages per recv() call).
    ///
    /// This is a CLIENT-SIDE cap only -- there is no librdkafka property for
    /// `max.poll.records`. `KafkaTransport` reads it once, when it is built,
    /// and holds every `recv()` and `recv_limited()` to it.
    #[must_use]
    pub fn effective_poll_cap(&self) -> usize {
        self.consumer
            .max_poll_records
            .or(self.profile.consumer_defaults().max_poll_records)
            .unwrap_or(10_000)
    }
}

// ============================================================================
// Raw override layers
// ============================================================================

/// One raw librdkafka override layer, as key/value pairs.
pub(crate) type RawLayer<'a> = Vec<(&'a str, &'a str)>;

/// A raw override map as a [`RawLayer`].
pub(crate) fn raw_layer<'a>(
    map: impl IntoIterator<Item = (&'a String, &'a String)>,
) -> RawLayer<'a> {
    map.into_iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect()
}

/// librdkafka's aliases, each as (alias, property), for the pairs that
/// resolve to one property when set on a client config.
///
/// rdkafka hands its settings to librdkafka in hash order, so a property left
/// under both names runs whichever came last by chance. `enable.auto.commit`
/// is absent: set on a client config it is the global property, and its
/// alias `auto.commit.enable` is a different, topic-level one.
pub(crate) const LIBRDKAFKA_ALIASES: &[(&str, &str)] = &[
    ("bootstrap.servers", "metadata.broker.list"),
    ("max.in.flight", "max.in.flight.requests.per.connection"),
    ("sasl.mechanism", "sasl.mechanisms"),
    (
        "sasl.oauthbearer.client.credentials.client.id",
        "sasl.oauthbearer.client.id",
    ),
    (
        "sasl.oauthbearer.client.credentials.client.secret",
        "sasl.oauthbearer.client.secret",
    ),
    ("max.partition.fetch.bytes", "fetch.message.max.bytes"),
    ("linger.ms", "queue.buffering.max.ms"),
    ("retries", "message.send.max.retries"),
    ("compression.type", "compression.codec"),
    ("acks", "request.required.acks"),
    ("delivery.timeout.ms", "message.timeout.ms"),
];

/// The other librdkafka name for `key`, when it has one.
pub(crate) fn librdkafka_alias(key: &str) -> Option<&'static str> {
    LIBRDKAFKA_ALIASES.iter().find_map(|&(alias, property)| {
        if key == alias {
            Some(property)
        } else if key == property {
            Some(alias)
        } else {
            None
        }
    })
}

/// Merge raw librdkafka maps, lowest first, so the last layer to name a
/// property wins.
///
/// A key a layer names drops its other librdkafka name from the layers below
/// it, so the result holds both names only where one layer set both. Keys
/// outside the alias table pass through.
#[must_use]
pub fn merge_librdkafka_layers(layers: &[BTreeMap<String, String>]) -> BTreeMap<String, String> {
    let raw: Vec<RawLayer<'_>> = layers.iter().map(raw_layer).collect();
    let mut map = BTreeMap::new();
    overlay_raw_layers(&mut map, &raw);
    map
}

/// Lay raw override layers over a resolved map, lowest first.
///
/// A key a layer names drops its alias from the layers below it. A layer that
/// names both itself is left as it stands.
fn overlay_raw_layers(map: &mut BTreeMap<String, String>, layers: &[RawLayer<'_>]) {
    for layer in layers {
        for &(key, value) in layer {
            if let Some(alias) = librdkafka_alias(key)
                && !layer.iter().any(|&(k, _)| k == alias)
            {
                map.remove(alias);
            }
            map.insert(key.to_string(), value.to_string());
        }
    }
}

/// Match `compression.level` to a codec a raw layer chose, unless a raw layer
/// named a level: `named`'s level when it is the same codec, else that codec's
/// default, else no level. librdkafka reads a level against whichever codec is
/// set, so a level never outlives the codec it was for.
fn settle_compression_level(
    map: &mut BTreeMap<String, String>,
    layers: &[RawLayer<'_>],
    named: Compression,
) {
    let raw_named = |key: &str| layers.iter().flatten().any(|&(k, _)| k == key);
    if raw_named("compression.level")
        || !(raw_named("compression.type") || raw_named("compression.codec"))
    {
        return;
    }
    let codec: Option<Codec> = map
        .get("compression.type")
        .or_else(|| map.get("compression.codec"))
        .and_then(|c| c.parse().ok());
    let level = match codec {
        Some(codec) if codec == named.codec => named.effective_level(),
        Some(codec) => codec.default_level(),
        None => None,
    };
    match level {
        Some(level) => map.insert("compression.level".to_string(), level.to_string()),
        None => map.remove("compression.level"),
    };
}

// ============================================================================
// Security settings judged by `KafkaConfig::validate`
// ============================================================================

/// librdkafka's name for the transport protocol.
const SECURITY_PROTOCOL_KEYS: &[&str] = &["security.protocol"];

/// librdkafka's two names for the broker list.
const BOOTSTRAP_KEYS: &[&str] = &["bootstrap.servers", "metadata.broker.list"];

/// librdkafka's two names for the SASL mechanism.
const SASL_MECHANISM_KEYS: &[&str] = &["sasl.mechanism", "sasl.mechanisms"];

/// librdkafka's certificate check, off when set to `false`.
const CERTIFICATE_VERIFICATION_KEYS: &[&str] = &["enable.ssl.certificate.verification"];

/// librdkafka's broker hostname check, off when set to `none`.
const HOSTNAME_VERIFICATION_KEYS: &[&str] = &["ssl.endpoint.identification.algorithm"];

/// The OIDC token endpoint librdkafka posts the OAUTHBEARER client secret to.
const TOKEN_ENDPOINT_KEYS: &[&str] = &["sasl.oauthbearer.token.endpoint.url"];

/// Where a value a client may run a security setting with was set.
#[derive(Debug, Clone, Copy)]
enum SettingOrigin<'a> {
    /// The typed field of this name.
    Field(&'static str),
    /// `key` in the raw librdkafka map at config path `map`.
    Raw { map: &'static str, key: &'a str },
}

impl std::fmt::Display for SettingOrigin<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Field(name) => f.write_str(name),
            Self::Raw { map, key } => write!(f, "{map} key '{key}'"),
        }
    }
}

/// One value a client may run a security setting with, and where it was set.
///
/// The value is trimmed, since librdkafka skips leading whitespace in an enum
/// value such as `security.protocol`.
#[derive(Debug, Clone, Copy)]
struct SecuritySetting<'a> {
    value: &'a str,
    origin: SettingOrigin<'a>,
}

impl<'a> SecuritySetting<'a> {
    fn field(name: &'static str, value: &'a str) -> Self {
        Self {
            value: value.trim(),
            origin: SettingOrigin::Field(name),
        }
    }

    fn is(&self, expected: &str) -> bool {
        self.value.eq_ignore_ascii_case(expected)
    }

    /// Whether the value names a SASL protocol (`sasl_plaintext`, `sasl_ssl`).
    fn is_sasl_protocol(&self) -> bool {
        self.value
            .get(..5)
            .is_some_and(|head| head.eq_ignore_ascii_case("sasl_"))
    }

    /// Whether librdkafka reads the value as boolean false: `false` or `f` in
    /// any case, or `0`.
    fn is_false(&self) -> bool {
        self.is("false") || self.is("f") || self.value == "0"
    }

    /// Whether the value is a URL whose scheme, the text before the first
    /// `:`, is anything but `https` in any case. A URL with no scheme counts,
    /// since the HTTP client reads it as `http`. An empty value is unset.
    fn is_not_https_url(&self) -> bool {
        !self.value.is_empty()
            && !self
                .value
                .split_once(':')
                .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("https"))
    }
}

impl std::fmt::Display for SecuritySetting<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}='{}'", self.origin, self.value)
    }
}

/// The values `maps` give any of `keys`, a key matching in any letter case.
fn raw_settings<'a>(
    maps: &'a [(&'static str, RawLayer<'a>)],
    keys: &'static [&'static str],
) -> impl Iterator<Item = SecuritySetting<'a>> {
    maps.iter().flat_map(move |&(map, ref layer)| {
        layer
            .iter()
            .filter(|(key, _)| keys.iter().any(|k| key.eq_ignore_ascii_case(k)))
            .map(move |&(key, value)| SecuritySetting {
                value: value.trim(),
                origin: SettingOrigin::Raw { map, key },
            })
    })
}

// ============================================================================
// Topic Resolution Types
// ============================================================================

/// Topic suppression rule for auto-discovery.
///
/// When auto-discovering topics, if a topic with `preferred_suffix` exists
/// for a base name, the topic with `suppressed_suffix` for that same base
/// is removed. Default: `_load` suppresses `_land`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct SuppressionRule {
    /// The suffix of the preferred (kept) topic.
    pub preferred_suffix: String,
    /// The suffix of the suppressed (removed) topic.
    pub suppressed_suffix: String,
}

// ============================================================================
// Profile System
// ============================================================================

/// Kafka configuration profile.
///
/// Profiles provide opinionated librdkafka defaults for specific use cases.
/// Users can override any setting via `librdkafka_overrides`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum KafkaProfile {
    /// Production profile: lean baseline for all data-plane services.
    ///
    /// Only sets values that differ from librdkafka defaults.
    /// Services add overrides via `librdkafka_overrides`.
    #[default]
    Production,

    /// Development/test profile: fast iteration, low memory.
    ///
    /// Cooperative rebalancing, fast reconnects, debug logging.
    DevTest,
}

impl FromStr for KafkaProfile {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "production" | "prod" => Ok(Self::Production),
            "devtest" | "dev" | "test" | "development" => Ok(Self::DevTest),
            _ => Err(format!(
                "Unknown Kafka profile: {s}. Valid: production, devtest"
            )),
        }
    }
}

impl std::fmt::Display for KafkaProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Production => write!(f, "production"),
            Self::DevTest => write!(f, "devtest"),
        }
    }
}

// ============================================================================
// Profile Defaults
// ============================================================================

pub use crate::kafka_config::{
    CONSUMER_DEVTEST as DEVTEST_PROFILE, CONSUMER_LOW_LATENCY as LOW_LATENCY_CONSUMER_DEFAULTS,
    CONSUMER_PRODUCTION as PRODUCTION_PROFILE, PRODUCER_DEVTEST, PRODUCER_EXACTLY_ONCE,
    PRODUCER_LOW_LATENCY, PRODUCER_PRODUCTION as PRODUCER_HIGH_THROUGHPUT, merge_with_overrides,
};

/// Legacy producer defaults -- now aliases `PRODUCER_HIGH_THROUGHPUT`.
#[deprecated(since = "2.0.0", note = "Use PRODUCER_HIGH_THROUGHPUT instead")]
pub const PRODUCER_DEFAULTS: &[(&str, &str)] = PRODUCER_HIGH_THROUGHPUT;

/// Alias for `PRODUCTION_PROFILE` (backward compatibility).
#[deprecated(since = "2.0.0", note = "Use PRODUCTION_PROFILE instead")]
pub const HIGH_THROUGHPUT_CONSUMER_DEFAULTS: &[(&str, &str)] = PRODUCTION_PROFILE;

// ============================================================================
// Configuration Struct
// ============================================================================

/// Kafka transport configuration.
///
/// Uses a profile-based system where profiles provide opinionated defaults,
/// and `librdkafka_overrides` allows overriding any setting.
#[derive(Clone, Serialize, Deserialize, PartialEq)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is a separate setting"
)]
pub struct KafkaConfig {
    /// Configuration profile (production, devtest).
    ///
    /// The profile provides baseline librdkafka settings optimized for the use case.
    /// Use `librdkafka_overrides` to customize specific settings.
    #[serde(default)]
    pub profile: KafkaProfile,

    /// Kafka broker addresses.
    #[serde(default = "default_brokers")]
    pub brokers: Vec<String>,

    /// Consumer group ID.
    ///
    /// Empty means `KafkaTransport::new` (`transport-kafka` feature) builds no
    /// consumer, and `KafkaTransport::receiver` refuses the config. The admin's
    /// offset-query consumer takes a group id derived from this field, or from
    /// `client_id` when it is empty, so a broker granting groups by prefix
    /// covers it too.
    #[serde(default = "default_group")]
    pub group: String,

    /// Client ID for identification in broker logs.
    #[serde(default = "default_client_id")]
    pub client_id: String,

    /// Rack (availability zone) this client runs in, for fetch-from-follower.
    ///
    /// librdkafka: `client.rack` (KIP-392). When it matches a replica's
    /// `broker.rack` the consumer fetches from that replica instead of the
    /// partition leader, which halves cross-AZ traffic on a three-AZ MSK or
    /// Strimzi cluster and removes its inter-AZ charge. `None` (the default)
    /// leaves the property unset and every fetch goes to the leader.
    ///
    /// Wire it from the platform's own zone label -- the K8s
    /// `topology.kubernetes.io/zone` node label via the downward API, or the
    /// EC2 instance's availability zone -- into `KAFKA_CLIENT_RACK`. The
    /// broker side has to be configured for it too: replicas need `broker.rack`
    /// set and the topic needs `min.insync.replicas` satisfied in-zone.
    #[serde(default)]
    pub client_rack: Option<String>,

    /// Static group membership id (`group.instance.id`). Opt-in: `None` (the
    /// default) uses dynamic membership.
    ///
    /// Set this to a STABLE, UNIQUE-per-replica value (the K8s pod name is the
    /// canonical choice -- e.g. from `$HOSTNAME` / the downward API) to take
    /// static membership (KIP-345). A static member that restarts rejoins with
    /// its prior partitions WITHOUT triggering a group-wide rebalance, which
    /// turns a rolling restart of a large consumer fleet from dozens of
    /// stop-the-world rebalances into zero. Two replicas sharing one value get
    /// fenced -- the value MUST be unique per replica.
    #[serde(default)]
    pub group_instance_id: Option<String>,

    /// Consumer-group rebalance protocol to join with (default: `classic`).
    ///
    /// `consumer` opts in to KIP-848. The resolved value is
    /// [`effective_consumer_protocol`](Self::effective_consumer_protocol) --
    /// a provider known not to implement KIP-848 is forced to `classic` -- and
    /// a KIP-848 consumer the broker refuses is rebuilt as `classic` by the
    /// receive that meets the refusal, with a warning.
    #[serde(default)]
    pub consumer_protocol: ConsumerProtocol,

    /// No longer read: nothing waits on a KIP-848 join, because librdkafka
    /// reports no join for a member that holds no partitions.
    ///
    /// Kept so configs that set it still parse. It has no effect.
    #[serde(default = "default_consumer_protocol_probe_ms")]
    pub consumer_protocol_probe_ms: u64,

    /// Topics to subscribe to. Ignored when `group` is empty.
    #[serde(default)]
    pub topics: Vec<String>,

    /// Enable auto-discovery when `topics` is empty.
    /// When false (default), empty `topics` means no subscription (producer-only).
    /// When true, empty `topics` triggers broker auto-discovery with
    /// `topic_include`/`topic_exclude` filters and suppression rules.
    #[serde(default)]
    pub auto_discover: bool,

    /// Regex patterns for topic include filtering (empty = accept all).
    /// Topics must match at least one pattern (OR logic).
    #[serde(default)]
    pub topic_include: Vec<String>,

    /// Regex patterns for topic exclude filtering.
    /// Topics matching any pattern are excluded. Exclude wins over include.
    /// Default: Kafka internal topics (`^__`), the internal topics of Strimzi,
    /// Confluent, Redpanda, Schema Registry and Kafka Connect, and a downstream
    /// dead-letter-topic convention (`_dlq$`, a DLQ consumer sets its own include).
    #[serde(default = "default_topic_exclude")]
    pub topic_exclude: Vec<String>,

    /// Topics always subscribed, on top of `topics` or what auto-discovery
    /// finds. A pin skips `topic_include`, `topic_exclude` and the suppression
    /// rules, and stays subscribed while the broker has no such topic.
    /// Ignored when `group` is empty.
    #[serde(default)]
    pub topic_pins: Vec<String>,

    /// Periodic topic refresh interval in seconds (0 = disabled).
    /// Only applies when `topics` is empty (auto-discovery mode).
    /// Above 0, a broker that cannot list its topics at construction is not
    /// fatal: the transport starts subscribed to nothing and a later refresh
    /// subscribes. At 0, construction fails instead.
    #[serde(default = "default_topic_refresh_secs")]
    pub topic_refresh_secs: u64,

    /// Suppression rules: if a topic with preferred_suffix exists,
    /// suppress the topic with suppressed_suffix for the same base name.
    /// Default: _load suppresses _land (the convention).
    #[serde(default = "default_topic_suppression_rules")]
    pub topic_suppression_rules: Vec<SuppressionRule>,

    /// Security protocol (plaintext, ssl, sasl_plaintext, sasl_ssl).
    #[serde(default = "default_security_protocol")]
    pub security_protocol: String,

    /// Optional managed-Kafka provider name (strimzi / redpanda / confluent-cloud /
    /// redpanda-cloud / msk / plaintext). When set, DERIVES security_protocol +
    /// sasl_mechanism from the opt-in provider presets -- the caller does NOT
    /// hand-set them. Applied by [`apply_provider`](KafkaConfig::apply_provider)
    /// before validate(). See [`providers`](super::providers).
    #[serde(default)]
    pub provider: Option<String>,

    /// SASL mechanism (PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER).
    #[serde(default)]
    pub sasl_mechanism: Option<String>,

    /// SASL username.
    #[serde(default)]
    pub sasl_username: Option<String>,

    /// SASL password.
    #[serde(default)]
    pub sasl_password: Option<crate::SensitiveString>,

    /// Client TLS for `ssl` and `sasl_ssl`: the
    /// [`ClientTlsConfig`](crate::tls_config::ClientTlsConfig) every transport
    /// reads, mapped onto librdkafka's properties, which owns the TLS stack.
    ///
    /// `profile` sets the TLS 1.2 cipher list, the groups and the signature
    /// schemes, which need librdkafka on OpenSSL 3.5 or later, and
    /// `exception` widens all three. The version floor goes through the file
    /// `OPENSSL_CONF` names, one per process (`docs/tls-kafka.md`).
    /// `trust: native` with CA files trusts the OS store and the files,
    /// `bundle` the files alone, and `platform` is the Windows certificate
    /// store, taken on Windows only. Pins, `server_name` and a classical
    /// `key_share` are refused: librdkafka checks the broker's chain and name
    /// itself.
    #[serde(default)]
    pub tls: crate::tls_config::ClientTlsConfig,

    /// Removed: `tls.ca_paths` with `tls.trust: bundle`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_ssl_ca_location"
    )]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ssl_ca_location: crate::tls_config::Removed,

    /// Removed: `tls.client_cert_path`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_ssl_certificate_location"
    )]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ssl_certificate_location: crate::tls_config::Removed,

    /// Removed: `tls.client_key_path`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_ssl_key_location"
    )]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ssl_key_location: crate::tls_config::Removed,

    /// Removed: trust the broker's CA with `tls.ca_paths`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_ssl_skip_verify"
    )]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ssl_skip_verify: crate::tls_config::Removed,

    /// Deliberately permit an unencrypted transport (`plaintext` /
    /// `sasl_plaintext`) in production. Default `false`: production
    /// [`validate`](KafkaConfig::validate) rejects unencrypted transports so a
    /// misconfiguration cannot ship data/credentials in the clear. Set `true`
    /// only for an audited case (e.g. mesh-encrypted in-cluster traffic).
    #[serde(default)]
    pub allow_insecure_transport: bool,

    /// Let scalo's producers ask the broker to create a topic they write to
    /// (librdkafka `allow.auto.create.topics`, default `false`).
    ///
    /// Applies to every producer scalo builds: the transport's, `KafkaProducer`
    /// and the Kafka DLQ's. Never to a consumer or an admin client. Off, a send
    /// to a missing topic backpressures until the topic exists, and a producer
    /// that once wrote to a topic does not bring it back after a delete. On,
    /// a broker with `auto.create.topics.enable` creates it. A raw
    /// `librdkafka_overrides` or `sizing.producer_librdkafka` value wins.
    #[serde(default)]
    pub allow_auto_create_topics: bool,

    /// Seconds a client a broker has accepted may go on failing authentication
    /// or TLS, with no success between, before it counts as refused again
    /// (default 120).
    ///
    /// Inside it a failure is a restarting broker and changes nothing. Past it
    /// readiness fails and the clients are rebuilt to read a rotated CA bundle,
    /// certificate or password. Raising it rides out a longer broker restart
    /// at the cost of that many seconds of a ready pod delivering nothing after
    /// a rotation. No record is lost either way: a refused client backpressures.
    #[serde(default = "default_auth_refusal_grace_secs")]
    pub auth_refusal_grace_secs: u64,

    // --- Consumer Settings (explicit fields for common options) ---
    /// Enable auto-commit (default: false for manual commit).
    #[serde(default)]
    pub enable_auto_commit: bool,

    /// Auto-commit interval in milliseconds.
    #[serde(default = "default_auto_commit_interval")]
    pub auto_commit_interval_ms: u32,

    /// Session timeout in milliseconds.
    #[serde(default = "default_session_timeout")]
    pub session_timeout_ms: u32,

    /// Heartbeat interval in milliseconds.
    #[serde(default = "default_heartbeat_interval")]
    pub heartbeat_interval_ms: u32,

    /// Maximum poll interval in milliseconds.
    #[serde(default = "default_max_poll_interval")]
    pub max_poll_interval_ms: u32,

    /// Auto offset reset (earliest, latest, none).
    #[serde(default = "default_auto_offset_reset")]
    pub auto_offset_reset: String,

    /// Enable partition EOF events.
    #[serde(default)]
    pub enable_partition_eof: bool,

    /// Kafka sizing surface: profile + named knobs + raw librdkafka escape hatch.
    ///
    /// Controls the byte-budget and latency envelope for GET (consumer) and
    /// SEND (producer) paths. See [`KafkaSizingConfig`] for full documentation.
    ///
    /// Example YAML:
    /// ```yaml
    /// kafka:
    ///   sizing:
    ///     profile: throughput
    ///     consumer:
    ///       fetch_min_bytes: 2097152  # 2 MiB, overrides profile default
    ///     producer:
    ///       compression: {codec: lz4} # the default is zstd at level 3
    ///     consumer_librdkafka:
    ///       fetch.wait.max.ms: "75"   # raw override wins over the knobs
    ///     producer_librdkafka:
    ///       linger.ms: "50"
    /// ```
    #[serde(default)]
    pub sizing: KafkaSizingConfig,

    /// Librdkafka configuration overrides.
    ///
    /// These settings override the profile defaults, the explicit config
    /// fields and the whole sizing surface: every producer and consumer path
    /// applies them after all three, except that the consumer sets its
    /// security, TLS, `client_id` and `client_rack` fields after them. Use this
    /// to customize any librdkafka setting not exposed as an explicit field.
    /// [`validate`](Self::validate) judges the security keys set here.
    ///
    /// Example:
    /// ```yaml
    /// librdkafka_overrides:
    ///   statistics.interval.ms: "5000"
    ///   fetch.min.bytes: "2097152"
    /// ```
    #[serde(default)]
    pub librdkafka_overrides: HashMap<String, String>,

    /// Legacy field - use `librdkafka_overrides` instead.
    #[serde(default)]
    #[deprecated(since = "1.3.0", note = "Use `librdkafka_overrides` instead")]
    pub extra_config: HashMap<String, String>,

    /// Inbound message filters (applied on recv before caller sees messages).
    #[serde(default)]
    pub filters_in: Vec<crate::transport::filter::FilterRule>,

    /// Outbound message filters (applied on send before transport dispatches).
    #[serde(default)]
    pub filters_out: Vec<crate::transport::filter::FilterRule>,
}

/// librdkafka credential properties whose names contain neither `password`
/// nor `secret`.
const RAW_CREDENTIAL_KEYS: &[&str] = &[
    "ssl.key.pem",
    "sasl.oauthbearer.config",
    "sasl.oauthbearer.assertion.private.key.pem",
    "sasl.oauthbearer.assertion.private.key.passphrase",
];

/// Whether a raw librdkafka key holds a credential, in any letter case.
fn is_raw_credential_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.contains("password")
        || lower.contains("secret")
        || RAW_CREDENTIAL_KEYS.contains(&lower.as_str())
}

/// Whether raw `key` names a TLS file and `value` is PEM text or has a line
/// break. librdkafka's error for a file it can't open quotes the path.
pub(crate) fn is_pasted_location(key: &str, value: &str) -> bool {
    let key = key.to_ascii_lowercase();
    key.starts_with("ssl.")
        && key.ends_with(".location")
        && crate::sensitive::is_pasted_text(value.as_bytes())
}

/// A raw librdkafka map for `Debug`, with every credential value redacted.
struct RedactedRawMap<'a>(RawLayer<'a>);

impl fmt::Debug for RedactedRawMap<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        struct Redacted;
        impl fmt::Debug for Redacted {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(crate::sensitive::REDACTED)
            }
        }
        f.debug_map()
            .entries(self.0.iter().map(|(key, value)| {
                let is_pasted = crate::sensitive::is_pasted_text(value.as_bytes());
                let shown: &dyn fmt::Debug = if is_raw_credential_key(key) || is_pasted {
                    &Redacted
                } else {
                    value
                };
                (key, shown)
            }))
            .finish()
    }
}

impl fmt::Debug for KafkaConfig {
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("profile", &self.profile)
            .field("brokers", &self.brokers)
            .field("group", &self.group)
            .field("client_id", &self.client_id)
            .field("client_rack", &self.client_rack)
            .field("group_instance_id", &self.group_instance_id)
            .field("consumer_protocol", &self.consumer_protocol)
            .field(
                "consumer_protocol_probe_ms",
                &self.consumer_protocol_probe_ms,
            )
            .field("topics", &self.topics)
            .field("auto_discover", &self.auto_discover)
            .field("topic_include", &self.topic_include)
            .field("topic_exclude", &self.topic_exclude)
            .field("topic_pins", &self.topic_pins)
            .field("topic_refresh_secs", &self.topic_refresh_secs)
            .field("topic_suppression_rules", &self.topic_suppression_rules)
            .field("security_protocol", &self.security_protocol)
            .field("provider", &self.provider)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field("sasl_password", &self.sasl_password)
            .field("tls", &self.tls)
            .field("allow_insecure_transport", &self.allow_insecure_transport)
            .field("allow_auto_create_topics", &self.allow_auto_create_topics)
            .field("auth_refusal_grace_secs", &self.auth_refusal_grace_secs)
            .field("enable_auto_commit", &self.enable_auto_commit)
            .field("auto_commit_interval_ms", &self.auto_commit_interval_ms)
            .field("session_timeout_ms", &self.session_timeout_ms)
            .field("heartbeat_interval_ms", &self.heartbeat_interval_ms)
            .field("max_poll_interval_ms", &self.max_poll_interval_ms)
            .field("auto_offset_reset", &self.auto_offset_reset)
            .field("enable_partition_eof", &self.enable_partition_eof)
            .field("sizing", &self.sizing)
            .field(
                "librdkafka_overrides",
                &RedactedRawMap(raw_layer(&self.librdkafka_overrides)),
            )
            .field(
                "extra_config",
                &RedactedRawMap(raw_layer(&self.extra_config)),
            )
            .field("filters_in", &self.filters_in)
            .field("filters_out", &self.filters_out)
            .finish_non_exhaustive()
    }
}

fn default_topic_exclude() -> Vec<String> {
    // `_dlq$`: a downstream DLQ convention pre-creates per-app dead-letter topics;
    // auto-discovery must never feed dead letters back into a data path.
    [
        "^__",
        r"^strimzi\.",
        "^_confluent",
        "^_redpanda",
        "^_schemas$",
        "^connect-(configs|offsets|status)$",
        "_dlq$",
    ]
    .into_iter()
    .map(String::from)
    .collect()
}

fn default_topic_refresh_secs() -> u64 {
    60
}

fn default_topic_suppression_rules() -> Vec<SuppressionRule> {
    vec![SuppressionRule {
        preferred_suffix: "_load".into(),
        suppressed_suffix: "_land".into(),
    }]
}

fn default_brokers() -> Vec<String> {
    vec!["localhost:9092".to_string()]
}

fn default_group() -> String {
    "scalo-consumer".to_string()
}

fn default_client_id() -> String {
    "scalo".to_string()
}

fn default_security_protocol() -> String {
    "plaintext".to_string()
}

fn default_auto_commit_interval() -> u32 {
    5000
}

fn default_session_timeout() -> u32 {
    45000
}

fn default_heartbeat_interval() -> u32 {
    3000
}

fn default_max_poll_interval() -> u32 {
    300_000
}

fn default_auto_offset_reset() -> String {
    "earliest".to_string()
}

fn default_consumer_protocol_probe_ms() -> u64 {
    5000
}

fn default_auth_refusal_grace_secs() -> u64 {
    120
}

crate::tls_config::removed_keys! {
    removed_ssl_ca_location: "ssl_ca_location" => "tls.ca_paths with tls.trust: bundle";
    removed_ssl_certificate_location: "ssl_certificate_location" => "tls.client_cert_path";
    removed_ssl_key_location: "ssl_key_location" => "tls.client_key_path";
    removed_ssl_skip_verify: "ssl_skip_verify" => "tls.ca_paths to trust the broker's CA";
}

impl Default for KafkaConfig {
    fn default() -> Self {
        #[allow(deprecated, reason = "a deprecated name is still accepted")]
        Self {
            profile: KafkaProfile::default(),
            brokers: default_brokers(),
            group: default_group(),
            client_id: default_client_id(),
            client_rack: None,
            group_instance_id: None,
            consumer_protocol: ConsumerProtocol::default(),
            consumer_protocol_probe_ms: default_consumer_protocol_probe_ms(),
            topics: Vec::new(),
            auto_discover: false,
            topic_include: Vec::new(),
            topic_exclude: default_topic_exclude(),
            topic_pins: Vec::new(),
            topic_refresh_secs: default_topic_refresh_secs(),
            topic_suppression_rules: default_topic_suppression_rules(),
            security_protocol: default_security_protocol(),
            provider: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            tls: crate::tls_config::ClientTlsConfig::default(),
            ssl_ca_location: crate::tls_config::Removed,
            ssl_certificate_location: crate::tls_config::Removed,
            ssl_key_location: crate::tls_config::Removed,
            ssl_skip_verify: crate::tls_config::Removed,
            allow_insecure_transport: false,
            allow_auto_create_topics: false,
            auth_refusal_grace_secs: default_auth_refusal_grace_secs(),
            enable_auto_commit: false,
            auto_commit_interval_ms: default_auto_commit_interval(),
            session_timeout_ms: default_session_timeout(),
            heartbeat_interval_ms: default_heartbeat_interval(),
            max_poll_interval_ms: default_max_poll_interval(),
            auto_offset_reset: default_auto_offset_reset(),
            enable_partition_eof: false,
            sizing: KafkaSizingConfig::default(),
            librdkafka_overrides: HashMap::new(),
            extra_config: HashMap::new(),
            filters_in: Vec::new(),
            filters_out: Vec::new(),
        }
    }
}

impl KafkaConfig {
    /// Create a config with the production profile.
    #[must_use]
    pub fn production() -> Self {
        Self {
            profile: KafkaProfile::Production,
            ..Default::default()
        }
    }

    /// Create a config with the devtest profile.
    #[must_use]
    pub fn devtest() -> Self {
        Self {
            profile: KafkaProfile::DevTest,
            ..Default::default()
        }
    }

    /// Create a config for a sender: the given `brokers`, no consumer group
    /// and no topics. [`validate`](Self::validate) refuses it when `brokers`
    /// is empty, where [`Default`] would dial `localhost:9092`.
    #[must_use]
    pub fn producer_only(brokers: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            brokers: brokers.into_iter().map(Into::into).collect(),
            group: String::new(),
            ..Default::default()
        }
    }

    /// Create a minimal config for testing.
    #[must_use]
    pub fn for_testing(brokers: &str, group: &str, topics: Vec<String>) -> Self {
        Self {
            profile: KafkaProfile::DevTest,
            brokers: vec![brokers.to_string()],
            group: group.to_string(),
            topics,
            ..Default::default()
        }
    }

    /// Set the configuration profile.
    #[must_use]
    pub fn with_profile(mut self, profile: KafkaProfile) -> Self {
        self.profile = profile;
        self
    }

    /// Get the profile's librdkafka defaults.
    #[must_use]
    pub fn profile_defaults(&self) -> &'static [(&'static str, &'static str)] {
        match self.profile {
            KafkaProfile::Production => PRODUCTION_PROFILE,
            KafkaProfile::DevTest => DEVTEST_PROFILE,
        }
    }

    /// Build the final librdkafka config map.
    ///
    /// Order of precedence (lowest to highest):
    /// 1. Profile defaults
    /// 2. Explicit config fields (`session_timeout_ms`, etc.)
    /// 3. `extra_config` (legacy, deprecated)
    /// 4. `librdkafka_overrides` (highest priority)
    #[must_use]
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    pub fn build_librdkafka_config(&self) -> HashMap<String, String> {
        let mut config = HashMap::new();

        // 1. Profile defaults.
        for (key, value) in self.profile_defaults() {
            config.insert((*key).to_string(), (*value).to_string());
        }

        // 2. Explicit config fields are applied directly by the transport layer.

        // 3. Legacy extra_config.
        for (key, value) in &self.extra_config {
            config.insert(key.clone(), value.clone());
        }

        // 4. librdkafka_overrides (highest priority).
        for (key, value) in &self.librdkafka_overrides {
            config.insert(key.clone(), value.clone());
        }

        config
    }

    /// The producer settings every producer path applies after its profile
    /// constants: the sizing surface, then `librdkafka_overrides`, which wins.
    pub(crate) fn resolved_producer_settings(&self) -> BTreeMap<String, String> {
        self.sizing
            .producer_map_under(raw_layer(&self.librdkafka_overrides))
    }

    /// The consumer settings every consumer path applies after its connection
    /// and group: profile defaults, the explicit consumer fields,
    /// `extra_config`, the sizing surface, then `librdkafka_overrides`, which
    /// wins. A key replaces its other librdkafka name from the layers below it.
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    pub(crate) fn resolved_consumer_settings(&self) -> BTreeMap<String, String> {
        let fields = [
            ("enable.auto.commit", self.enable_auto_commit.to_string()),
            (
                "auto.commit.interval.ms",
                self.auto_commit_interval_ms.to_string(),
            ),
            ("session.timeout.ms", self.session_timeout_ms.to_string()),
            (
                "heartbeat.interval.ms",
                self.heartbeat_interval_ms.to_string(),
            ),
            (
                "max.poll.interval.ms",
                self.max_poll_interval_ms.to_string(),
            ),
            ("auto.offset.reset", self.auto_offset_reset.clone()),
            (
                "enable.partition.eof",
                self.enable_partition_eof.to_string(),
            ),
        ];
        let fields: RawLayer<'_> = fields.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let sizing = self.sizing.resolved_consumer_map();
        let mut map = BTreeMap::new();
        overlay_raw_layers(
            &mut map,
            &[
                self.profile_defaults().to_vec(),
                fields,
                raw_layer(&self.extra_config),
                raw_layer(&sizing),
                raw_layer(&self.librdkafka_overrides),
            ],
        );
        map
    }

    /// Add a librdkafka override.
    ///
    /// This has the highest priority and will override profile defaults.
    #[must_use]
    pub fn with_override(mut self, key: &str, value: &str) -> Self {
        self.librdkafka_overrides
            .insert(key.to_string(), value.to_string());
        self
    }

    /// Add multiple librdkafka overrides.
    #[must_use]
    pub fn with_overrides(mut self, overrides: &[(&str, &str)]) -> Self {
        for (key, value) in overrides {
            self.librdkafka_overrides
                .insert((*key).to_string(), (*value).to_string());
        }
        self
    }

    // ========================================================================
    // Authentication Methods
    // ========================================================================

    /// Create a config with SASL/SCRAM authentication.
    #[must_use]
    pub fn with_scram(mut self, mechanism: &str, username: &str, password: &str) -> Self {
        self.security_protocol = "sasl_plaintext".to_string();
        self.sasl_mechanism = Some(mechanism.to_string());
        self.sasl_username = Some(username.to_string());
        self.sasl_password = Some(crate::SensitiveString::new(password));
        self
    }

    /// Create a config with SASL/SSL authentication.
    #[must_use]
    pub fn with_scram_ssl(mut self, mechanism: &str, username: &str, password: &str) -> Self {
        self.security_protocol = "sasl_ssl".to_string();
        self.sasl_mechanism = Some(mechanism.to_string());
        self.sasl_username = Some(username.to_string());
        self.sasl_password = Some(crate::SensitiveString::new(password));
        self
    }

    /// Turn TLS on, trusting only the CA file at `ca_location` when one is
    /// given, and the OS store otherwise.
    #[must_use]
    pub fn with_tls(mut self, ca_location: Option<&str>) -> Self {
        if self.security_protocol == "plaintext" {
            self.security_protocol = "ssl".to_string();
        } else if self.security_protocol == "sasl_plaintext" {
            self.security_protocol = "sasl_ssl".to_string();
        }
        if let Some(ca) = ca_location {
            self.tls.trust = crate::tls_config::TrustChoice::Bundle;
            self.tls.ca_paths = vec![ca.into()];
        } else {
            self.tls.trust = crate::tls_config::TrustChoice::Native;
            self.tls.ca_paths.clear();
        }
        self
    }

    /// Add client certificate for mutual TLS.
    #[must_use]
    pub fn with_client_cert(mut self, cert_location: &str, key_location: &str) -> Self {
        self.tls.client_cert_path = Some(cert_location.into());
        self.tls.client_key_path = Some(key_location.into());
        self
    }

    /// Refuse a `tls` section librdkafka cannot honour.
    ///
    /// # Errors
    ///
    /// A pin, a `server_name`, a classical `key_share`, a TLS exception that
    /// doesn't resolve or adds a TLS 1.3 suite, `platform` trust off Windows
    /// or beside CA files, `bundle` with no CA file, or half a client
    /// identity.
    fn validate_tls(&self) -> Result<(), String> {
        use crate::crypto::KeyShare;
        use crate::tls_config::TrustChoice;

        let tls = &self.tls;
        let refuse = |what: &str| Err(format!("kafka: tls.{what}"));
        if !tls.pin_sha256.is_empty() {
            return refuse(
                "pin_sha256 is not taken: librdkafka checks the broker's chain and name, \
                 not a key pin",
            );
        }
        if tls.server_name.is_some() {
            return refuse("server_name is not taken: librdkafka checks each broker's own name");
        }
        super::tls_settings::KafkaLists::resolve(tls.profile, tls.exception.as_ref())
            .map_err(|e| format!("kafka: tls: {e}"))?;
        if tls.key_share == KeyShare::Classical {
            return refuse(
                "key_share classical is not taken: librdkafka sends its OpenSSL's own key share",
            );
        }
        let paths = [
            ("client_cert_path", &tls.client_cert_path),
            ("client_key_path", &tls.client_key_path),
        ];
        let paths = paths
            .into_iter()
            .filter_map(|(field, p)| Some((field, p.as_ref()?)));
        // librdkafka's error for a file it can't open quotes the path.
        for (field, path) in paths.chain(tls.ca_paths.iter().map(|p| ("ca_paths", p))) {
            if crate::tls_config::is_pasted_text(path) {
                return Err(format!(
                    "kafka: tls.{field}: {}",
                    crate::tls_config::NOT_A_PATH
                ));
            }
        }
        match (tls.trust, tls.ca_paths.is_empty()) {
            (TrustChoice::Platform, _) if !cfg!(windows) => {
                return refuse(
                    "trust platform is Windows only for Kafka: use native, which reads the OS \
                     store, or bundle",
                );
            }
            (TrustChoice::Platform, false) => {
                return refuse(
                    "trust platform reads the Windows certificate store alone and takes no \
                     ca_paths: use native for the store and the files",
                );
            }
            (TrustChoice::Bundle, true) => {
                return refuse("trust bundle needs a CA file in ca_paths");
            }
            _ => {}
        }
        if let Some(crate::tls_config::ClientIdentitySource::Pem(pem)) =
            tls.identity().map_err(|e| format!("kafka: tls: {e}"))?
            && (std::str::from_utf8(pem.cert_pem()).is_err()
                || std::str::from_utf8(pem.key_pem()).is_err())
        {
            return refuse("client_identity_pem must be PEM text, which librdkafka takes as UTF-8");
        }
        crate::crypto::check_tls_section().map_err(|e| format!("kafka: {e}"))?;
        Ok(())
    }

    /// Resolve the provider preset: if [`provider`](Self::provider) is set, derive
    /// `security_protocol` + `sasl_mechanism` from it (never hand-set). No-op when
    /// `provider` is `None`. Call BEFORE [`validate`](Self::validate).
    ///
    /// # Errors
    /// Returns `Err` if `provider` names an unknown provider, or `msk_iam`,
    /// whose AWS IAM token neither librdkafka nor scalo can produce.
    pub fn apply_provider(&mut self) -> Result<(), String> {
        use super::providers::{KafkaProvider, KnownProvider};
        let Some(name) = self.provider.clone() else {
            return Ok(());
        };
        let provider = KnownProvider::parse(&name)?;
        if provider == KnownProvider::MskIam {
            return Err(
                "kafka provider msk_iam needs an AWS IAM (SigV4) OAUTHBEARER token, \
                        which scalo's Kafka client cannot generate; use provider msk with \
                        SCRAM on a provisioned MSK cluster"
                    .to_string(),
            );
        }
        provider.apply_auth(self);
        Ok(())
    }

    /// The consumer-group protocol this config will actually join with.
    ///
    /// A KIP-848 opt-in on a provider whose brokers do not implement it is
    /// forced to [`ConsumerProtocol::Classic`] here, so the broker never has to
    /// refuse it. An unrecognised provider name is left alone --
    /// [`apply_provider`](Self::apply_provider) is what rejects it.
    #[must_use]
    pub fn effective_consumer_protocol(&self) -> ConsumerProtocol {
        use super::providers::{KafkaProvider, KnownProvider};

        if self.consumer_protocol == ConsumerProtocol::Classic {
            return ConsumerProtocol::Classic;
        }
        match self.provider.as_deref().map(KnownProvider::parse) {
            Some(Ok(provider)) if !provider.supports_consumer_group_protocol() => {
                ConsumerProtocol::Classic
            }
            _ => ConsumerProtocol::Consumer,
        }
    }

    /// Every raw librdkafka map a client builder lays over the typed fields,
    /// by its config path.
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    fn raw_librdkafka_maps(&self) -> [(&'static str, RawLayer<'_>); 4] {
        [
            ("extra_config", raw_layer(&self.extra_config)),
            (
                "sizing.consumer_librdkafka",
                raw_layer(&self.sizing.consumer_librdkafka),
            ),
            (
                "sizing.producer_librdkafka",
                raw_layer(&self.sizing.producer_librdkafka),
            ),
            (
                "librdkafka_overrides",
                raw_layer(&self.librdkafka_overrides),
            ),
        ]
    }

    /// Validate the Kafka config against the deployment profile.
    ///
    /// Every constructor that builds an rdkafka client from a config runs this with [`crate::env::is_production`], after
    /// [`apply_provider`](Self::apply_provider). Call it directly to check a
    /// config without building a client.
    ///
    /// Each rule is judged on every value a client can run with: the typed
    /// field, and each value `librdkafka_overrides`, `sizing.producer_librdkafka`,
    /// `sizing.consumer_librdkafka` or `extra_config` gives `security.protocol`,
    /// `sasl.mechanism` (or `sasl.mechanisms`), `enable.ssl.certificate.verification`,
    /// `ssl.endpoint.identification.algorithm` or
    /// `sasl.oauthbearer.token.endpoint.url`. The consumer sets the typed security fields
    /// after those maps and the producer and admin clients set them before, so
    /// one config can run both values and the weaker one decides. Keys and
    /// values match in any letter case, and values are trimmed.
    ///
    /// # Errors
    ///
    /// Returns `Err` (in ANY environment) when no broker is set (`brokers` is
    /// empty or blank and no raw map gives `bootstrap.servers`), when the SASL mechanism is `PLAIN`
    /// but the transport is not `sasl_ssl` -- a PLAIN password must never cross
    /// a plaintext transport, the `tls` section holds a key librdkafka
    /// cannot honour (a pin, `server_name`, a classical `key_share`,
    /// `platform` off Windows, `bundle` with no CA file, half an identity) or
    /// an exception that doesn't resolve for Kafka, or a raw map sets
    /// `ssl.cipher.suites`, `ssl.curves.list` or `ssl.sigalgs.list`, which
    /// `tls.profile` and `tls.exception` own.
    /// Additionally, when `is_production`, returns `Err`
    /// if a raw map turns certificate or hostname
    /// verification off, an unencrypted transport (`plaintext`/`sasl_plaintext`) is
    /// configured without the explicit `allow_insecure_transport` opt-in, a raw
    /// map gives `sasl.oauthbearer.token.endpoint.url` a URL that is not
    /// `https` (one with no scheme included). A refusal a raw map caused names
    /// the map and the key.
    pub fn validate(&self, is_production: bool) -> Result<(), String> {
        let raw_maps = self.raw_librdkafka_maps();
        for (map, layer) in &raw_maps {
            let pasted = layer
                .iter()
                .find(|(key, value)| is_pasted_location(key, value));
            if let Some((key, _)) = pasted {
                let why = crate::sensitive::NOT_A_PATH;
                return Err(format!("kafka: {map} key '{key}': {why}"));
            }
        }
        if self.brokers.iter().all(|broker| broker.trim().is_empty())
            && raw_settings(&raw_maps, BOOTSTRAP_KEYS).all(|setting| setting.value.is_empty())
        {
            return Err(
                "kafka: brokers are required: set `brokers` or a raw `bootstrap.servers`"
                    .to_string(),
            );
        }
        let protocols: Vec<SecuritySetting<'_>> = std::iter::once(SecuritySetting::field(
            "security_protocol",
            &self.security_protocol,
        ))
        .chain(raw_settings(&raw_maps, SECURITY_PROTOCOL_KEYS))
        .collect();

        let mechanisms: Vec<SecuritySetting<'_>> = self
            .sasl_mechanism
            .as_deref()
            .map(|mechanism| SecuritySetting::field("sasl_mechanism", mechanism))
            .into_iter()
            .chain(raw_settings(&raw_maps, SASL_MECHANISM_KEYS))
            .filter(|mechanism| !mechanism.value.is_empty())
            .collect();

        // Universal floor (dev AND prod): PLAIN sends the password in cleartext,
        // so it MUST ride an encrypted transport (sasl_ssl). SCRAM challenges are
        // safe over a plaintext transport, so only PLAIN and OAUTHBEARER are gated
        // to sasl_ssl. The same rules as scalo-py's `kafka.providers.validate`.
        if let Some(plain) = mechanisms.iter().find(|mechanism| mechanism.is("PLAIN"))
            && let Some(protocol) = protocols.iter().find(|protocol| !protocol.is("sasl_ssl"))
        {
            return Err(format!(
                "kafka: SASL PLAIN requires security_protocol=sasl_ssl (got {protocol}, with \
                 {plain}) -- never send a PLAIN password over a plaintext transport"
            ));
        }
        if let Some(needs_tls) = mechanisms
            .iter()
            .find(|mechanism| mechanism.is("OAUTHBEARER"))
            && let Some(protocol) = protocols.iter().find(|protocol| !protocol.is("sasl_ssl"))
        {
            return Err(format!(
                "kafka: OAUTHBEARER (from {}) requires security_protocol=sasl_ssl, which {} \
                 does not set -- never send a token over plaintext",
                needs_tls.origin, protocol.origin
            ));
        }
        if let Some(mechanism) = mechanisms.first()
            && let Some(protocol) = protocols
                .iter()
                .find(|protocol| !protocol.is_sasl_protocol())
        {
            return Err(format!(
                "kafka: the SASL mechanism in {} needs a SASL security_protocol (sasl_plaintext \
                 or sasl_ssl), which {} does not set",
                mechanism.origin, protocol.origin
            ));
        }
        if let Some(compression) = self.sizing.producer.compression {
            KAFKA_ACCEPTS
                .check(compression)
                .map_err(|e| format!("kafka: {e}"))?;
        }
        self.validate_tls()?;
        if let Some((setting, axis)) = TLS_LIST_KEYS.iter().find_map(|(key, axis)| {
            raw_maps.iter().find_map(|&(map, ref layer)| {
                layer
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(key))
                    .map(|&(key, value)| {
                        let origin = SettingOrigin::Raw { map, key };
                        (
                            SecuritySetting {
                                value: value.trim(),
                                origin,
                            },
                            *axis,
                        )
                    })
            })
        }) {
            return Err(format!(
                "kafka: {setting} sets a TLS list scalo derives from tls.profile: widen the \
                 profile with tls.exception `{axis}` instead"
            ));
        }
        if !is_production {
            return Ok(());
        }
        if let Some(unverified) =
            raw_settings(&raw_maps, CERTIFICATE_VERIFICATION_KEYS).find(SecuritySetting::is_false)
        {
            return Err(format!(
                "kafka: {unverified} disables TLS certificate verification, which is not \
                 permitted in production -- configure tls.ca_paths for private-CA trust \
                 instead"
            ));
        }
        if let Some(unchecked) =
            raw_settings(&raw_maps, HOSTNAME_VERIFICATION_KEYS).find(|setting| setting.is("none"))
        {
            return Err(format!(
                "kafka: {unchecked} disables broker hostname verification, which is not \
                 permitted in production -- issue the broker a certificate for the name \
                 clients use instead"
            ));
        }
        // An unencrypted transport ships data (and SASL/PLAIN credentials) in
        // the clear. Reject in prod unless deliberately opted into.
        if !self.allow_insecure_transport
            && let Some(unencrypted) = protocols
                .iter()
                .find(|protocol| protocol.is("plaintext") || protocol.is("sasl_plaintext"))
        {
            return Err(format!(
                "kafka: {unencrypted} sends data/credentials unencrypted and is not \
                 permitted in production -- use 'ssl'/'sasl_ssl', or set \
                 allow_insecure_transport=true to deliberately opt in (e.g. mesh-encrypted \
                 in-cluster traffic)"
            ));
        }
        // The value is left out of the refusal: a URL can carry credentials.
        if let Some(endpoint) =
            raw_settings(&raw_maps, TOKEN_ENDPOINT_KEYS).find(SecuritySetting::is_not_https_url)
        {
            return Err(format!(
                "kafka: {} is not an https:// token endpoint, so it would send the \
                 OAUTHBEARER client secret unencrypted, which is not permitted in \
                 production -- use an https:// token endpoint",
                endpoint.origin
            ));
        }
        Ok(())
    }

    // ========================================================================
    // Convenience Methods (apply common patterns as overrides)
    // ========================================================================

    /// Apply producer defaults.
    #[must_use]
    #[deprecated(since = "2.0.0", note = "Use producer profile constants directly")]
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    pub fn with_producer_defaults(mut self) -> Self {
        for (key, value) in PRODUCER_HIGH_THROUGHPUT {
            self.extra_config
                .entry((*key).to_string())
                .or_insert_with(|| (*value).to_string());
        }
        self
    }

    /// Apply high-throughput consumer defaults.
    #[must_use]
    #[deprecated(since = "2.0.0", note = "Use KafkaConfig::production() instead")]
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    pub fn with_high_throughput(mut self) -> Self {
        for (key, value) in PRODUCTION_PROFILE {
            self.extra_config
                .entry((*key).to_string())
                .or_insert_with(|| (*value).to_string());
        }
        self
    }

    /// Apply low-latency consumer defaults.
    #[must_use]
    #[deprecated(since = "2.0.0", note = "Use LOW_LATENCY_CONSUMER_DEFAULTS directly")]
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    pub fn with_low_latency(mut self) -> Self {
        for (key, value) in LOW_LATENCY_CONSUMER_DEFAULTS {
            self.extra_config
                .entry((*key).to_string())
                .or_insert_with(|| (*value).to_string());
        }
        self
    }

    /// Enable statistics collection at the specified interval.
    #[must_use]
    pub fn with_statistics(mut self, interval_ms: u32) -> Self {
        self.librdkafka_overrides.insert(
            "statistics.interval.ms".to_string(),
            interval_ms.to_string(),
        );
        self
    }

    /// Apply cloud-optimized connection settings.
    #[must_use]
    pub fn with_cloud_connection_tuning(mut self) -> Self {
        let cloud_settings = [
            ("socket.keepalive.enable", "true"),
            ("metadata.max.age.ms", "180000"),
            ("socket.connection.setup.timeout.ms", "30000"),
            ("connections.max.idle.ms", "540000"),
        ];
        for (key, value) in cloud_settings {
            self.librdkafka_overrides
                .entry(key.to_string())
                .or_insert_with(|| value.to_string());
        }
        self
    }

    // ========================================================================
    // Environment Loading
    // ========================================================================

    /// A default config with the flat env names applied.
    ///
    /// It is [`Default`] followed by [`apply_flat_env`](ApplyFlatEnv::apply_flat_env),
    /// which reads these environment variables with the given prefix:
    /// - `{PREFIX}_PROFILE` -> profile (production, devtest)
    /// - `{PREFIX}_BOOTSTRAP_SERVERS` -> brokers (legacy: `{PREFIX}_BROKERS`)
    /// - `{PREFIX}_GROUP_ID` -> group
    /// - `{PREFIX}_CLIENT_ID` -> client_id
    /// - `{PREFIX}_CLIENT_RACK` -> client_rack (legacy: `{PREFIX}_AVAILABILITY_ZONE`)
    /// - `{PREFIX}_GROUP_INSTANCE_ID` -> group_instance_id
    /// - `{PREFIX}_CONSUMER_PROTOCOL` -> consumer_protocol (classic, consumer)
    /// - `{PREFIX}_CONSUMER_PROTOCOL_PROBE_MS` -> consumer_protocol_probe_ms (no effect)
    /// - `{PREFIX}_PROVIDER` -> provider (derives security_protocol + sasl_mechanism)
    /// - `{PREFIX}_SECURITY_PROTOCOL` -> security_protocol
    /// - `{PREFIX}_SASL_MECHANISM` -> sasl_mechanism
    /// - `{PREFIX}_SASL_USERNAME` -> sasl_username (legacy: `{PREFIX}_SASL_USER`)
    /// - `{PREFIX}_SASL_PASSWORD` -> sasl_password
    /// - `{PREFIX}_SSL_CA_LOCATION` -> tls.ca_paths, trusted alone
    /// - `{PREFIX}_SSL_SKIP_VERIFY` -> removed: warned of and ignored
    /// - `{PREFIX}_TOPICS` -> topics (comma-separated)
    ///
    /// A variable that is unset or empty leaves its field alone. Also supports
    /// standard `KAFKA_*` environment variables as fallback when using a custom
    /// prefix.
    #[cfg(feature = "config")]
    #[must_use]
    pub fn from_env(prefix: &str) -> Self {
        let mut config = Self::default();
        config.apply_flat_env(prefix);
        config
    }

    /// Load configuration from standard `KAFKA_*` environment variables.
    ///
    /// This is a convenience method that uses the standard Kafka prefix.
    /// Supports legacy aliases with deprecation warnings.
    ///
    /// Standard variables:
    /// - `KAFKA_BOOTSTRAP_SERVERS` (legacy: `KAFKA_BROKERS`)
    /// - `KAFKA_SASL_USERNAME` (legacy: `KAFKA_SASL_USER`)
    /// - `KAFKA_SECURITY_PROTOCOL`
    /// - `KAFKA_SASL_MECHANISM`
    /// - `KAFKA_SASL_PASSWORD`
    /// - `KAFKA_TOPICS`
    /// - `KAFKA_GROUP_ID`
    /// - `KAFKA_CLIENT_ID`
    /// - `KAFKA_CLIENT_RACK`
    /// - `KAFKA_CONSUMER_PROTOCOL`
    /// - `KAFKA_PROFILE`
    #[cfg(feature = "config")]
    #[must_use]
    pub fn from_env_standard() -> Self {
        Self::from_env("KAFKA")
    }
}

/// The flat env vars of [`KafkaConfig`], in the order they are applied.
#[cfg(feature = "config")]
const FLAT_ENV: &[FlatVar<KafkaConfig>] = &[
    FlatVar::new("PROFILE", &[], "profile", "string", |c, v| {
        put(&mut c.profile, v.parse().ok())
    }),
    FlatVar::new(
        "BOOTSTRAP_SERVERS",
        &["BROKERS"],
        "brokers",
        "list",
        |c, v| put(&mut c.brokers, Some(comma_list(v))),
    ),
    FlatVar::new(
        "GROUP_ID",
        &["GROUP", "CONSUMER_GROUP"],
        "group",
        "string",
        |c, v| put(&mut c.group, Some(v.to_string())),
    ),
    FlatVar::new("CLIENT_ID", &[], "client_id", "string", |c, v| {
        put(&mut c.client_id, Some(v.to_string()))
    }),
    FlatVar::new(
        "CLIENT_RACK",
        &["AVAILABILITY_ZONE"],
        "client_rack",
        "string",
        |c, v| put_some(&mut c.client_rack, Some(v.to_string())),
    ),
    FlatVar::new(
        "GROUP_INSTANCE_ID",
        &[],
        "group_instance_id",
        "string",
        |c, v| put_some(&mut c.group_instance_id, Some(v.to_string())),
    ),
    FlatVar::new(
        "CONSUMER_PROTOCOL",
        &[],
        "consumer_protocol",
        "string",
        |c, v| put(&mut c.consumer_protocol, v.parse().ok()),
    ),
    FlatVar::new(
        "CONSUMER_PROTOCOL_PROBE_MS",
        &[],
        "consumer_protocol_probe_ms",
        "u64",
        |c, v| put(&mut c.consumer_protocol_probe_ms, v.parse().ok()),
    ),
    FlatVar::new("PROVIDER", &[], "provider", "string", |c, v| {
        put_some(&mut c.provider, Some(v.to_string()))
    }),
    FlatVar::new(
        "SECURITY_PROTOCOL",
        &[],
        "security_protocol",
        "string",
        |c, v| put(&mut c.security_protocol, Some(v.to_string())),
    ),
    FlatVar::new("SASL_MECHANISM", &[], "sasl_mechanism", "string", |c, v| {
        put_some(&mut c.sasl_mechanism, Some(v.to_string()))
    }),
    FlatVar::new(
        "SASL_USERNAME",
        &["SASL_USER"],
        "sasl_username",
        "string",
        |c, v| put_some(&mut c.sasl_username, Some(v.to_string())),
    ),
    FlatVar::secret("SASL_PASSWORD", &[], "sasl_password", |c, v| {
        put_some(&mut c.sasl_password, Some(crate::SensitiveString::from(v)))
    }),
    // One CA file, trusted alone, as librdkafka's ssl.ca.location does.
    FlatVar::new(
        "SSL_CA_LOCATION",
        &["CA_CERT", "SSL_CA"],
        "tls.ca_paths",
        "path",
        |c, v| {
            c.tls.trust = crate::tls_config::TrustChoice::Bundle;
            c.tls.ca_paths = vec![v.into()];
            true
        },
    ),
    FlatVar::new("TOPICS", &["TOPIC"], "topics", "list", |c, v| {
        put(&mut c.topics, Some(comma_list(v)))
    }),
];

/// Split a comma-separated value, trimming each element.
#[cfg(feature = "config")]
fn comma_list(text: &str) -> Vec<String> {
    text.split(',').map(|s| s.trim().to_string()).collect()
}

#[cfg(feature = "config")]
impl ApplyFlatEnv for KafkaConfig {
    /// Apply the flat env names under `prefix`. An app holding a `KafkaConfig`
    /// calls `self.kafka.apply_flat_env("APP_KAFKA")` from its `ApplyFlatEnv`
    /// impl. [`from_env`](KafkaConfig::from_env) lists the names.
    fn apply_flat_env(&mut self, prefix: &str) {
        apply_flat_vars(self, prefix, Some("KAFKA"), FLAT_ENV);

        let skip_verify = ["SSL_INSECURE", "INSECURE"];
        if flat_env_lookup(prefix, "SSL_SKIP_VERIFY", &skip_verify, Some("KAFKA")).is_some() {
            tracing::warn!(
                "{prefix}_SSL_SKIP_VERIFY is removed and ignored, so certificates are verified: \
                 trust the broker's CA with {prefix}_SSL_CA_LOCATION or tls.ca_paths"
            );
        }
    }

    fn env_var_docs(prefix: &str) -> Vec<EnvVarDoc> {
        flat_var_docs(prefix, FLAT_ENV)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A removed TLS key fails the load, naming its replacement, where the
    /// client would connect with the key dropped.
    #[cfg(all(feature = "yaml", feature = "figment"))]
    #[test]
    fn a_removed_tls_key_fails_the_load() {
        crate::tls_config::assert_removed::<KafkaConfig>(&[
            (r#"{"ssl_ca_location": "/ca.pem"}"#, "tls.ca_paths"),
            (
                r#"{"ssl_certificate_location": "/c.pem"}"#,
                "tls.client_cert_path",
            ),
            (r#"{"ssl_key_location": "/k.pem"}"#, "tls.client_key_path"),
        ]);
    }

    /// The `tls` section reaches the config through the cascade, from YAML
    /// and from the environment, which wins.
    #[cfg(all(feature = "config", feature = "yaml", feature = "figment"))]
    #[test]
    fn the_tls_section_reaches_the_config_through_the_cascade() {
        use crate::crypto::CryptoProfile;
        use crate::tls_config::{ClientTlsConfig, TrustChoice};

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "kafka:\n  brokers: [broker:9093]\n  security_protocol: ssl\n  tls:\n    \
             profile: cnsa2-strict\n    trust: bundle\n    ca_paths: /etc/tls/ca.pem\n    \
             client_cert_path: /etc/tls/client.crt\n    client_key_path: /etc/tls/client.key\n",
        )
        .unwrap();
        temp_env::with_var("KAFKATLS__KAFKA__TLS__PROFILE", Some("cnsa2"), || {
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "KAFKATLS".to_string(),
                config_paths: vec![dir.path().to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap();
        });
        let config: KafkaConfig = crate::cascade::section("kafka").unwrap();
        assert_eq!(
            config.tls,
            ClientTlsConfig {
                profile: CryptoProfile::Cnsa2,
                trust: TrustChoice::Bundle,
                ca_paths: vec!["/etc/tls/ca.pem".into()],
                client_cert_path: Some("/etc/tls/client.crt".into()),
                client_key_path: Some("/etc/tls/client.key".into()),
                ..ClientTlsConfig::default()
            }
        );
    }

    /// `ssl_skip_verify` fails the load in every environment, naming
    /// `tls.ca_paths`, and a TLS-verifying config validates in production.
    #[test]
    fn ssl_skip_verify_fails_the_load_and_verified_tls_validates() {
        for value in ["true", "false"] {
            let error =
                serde_json::from_str::<KafkaConfig>(&format!(r#"{{"ssl_skip_verify": {value}}}"#))
                    .expect_err("a removed key");
            assert!(error.to_string().contains("tls.ca_paths"), "{error}");
        }
        let prod = KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..Default::default()
        };
        assert!(prod.validate(true).is_ok());
    }

    /// PEM text in a path field is refused by the field's name and never quoted.
    #[test]
    fn pasted_key_text_never_reaches_a_kafka_error() {
        use std::path::PathBuf;

        use crate::tls_config::ClientTlsConfig;

        let pasted = || PathBuf::from("-----BEGIN PRIVATE KEY-----\nc2VjcmV0");
        let set: [(&str, fn(&mut ClientTlsConfig, PathBuf)); 3] = [
            ("tls.ca_paths", |tls, path| tls.ca_paths = vec![path]),
            ("tls.client_cert_path", |tls, path| {
                tls.client_cert_path = Some(path);
            }),
            ("tls.client_key_path", |tls, path| {
                tls.client_key_path = Some(path);
            }),
        ];
        for (field, set) in set {
            let mut config = KafkaConfig {
                security_protocol: "ssl".to_string(),
                ..Default::default()
            };
            set(&mut config.tls, pasted());
            let error = config.validate(false).unwrap_err();
            assert!(error.contains(field), "{error}");
            assert!(!error.contains("c2VjcmV0"), "{error}");
        }
        let raw = KafkaConfig::default()
            .with_override("SSL.key.location", "-----BEGIN PRIVATE KEY-----c2VjcmV0");
        let error = raw.validate(false).unwrap_err();
        assert!(
            error.contains("librdkafka_overrides key 'SSL.key.location'"),
            "{error}"
        );
        assert!(!format!("{error} {raw:?}").contains("c2VjcmV0"), "{raw:?}");
    }

    /// `producer_only` names no group and no topics and guesses no broker,
    /// `validate` refuses a config with no broker from any source, and
    /// `default()` still dials `localhost:9092` under the stock group.
    #[test]
    fn producer_only_sets_no_group_and_refuses_no_brokers() {
        let defaults = KafkaConfig::default();
        assert_eq!(defaults.brokers, ["localhost:9092"]);
        assert_eq!(defaults.group, "scalo-consumer");
        assert!(defaults.validate(false).is_ok());

        let raw_brokers = |key: &str, value: &str| {
            let mut config = KafkaConfig::producer_only(Vec::<String>::new());
            config
                .librdkafka_overrides
                .insert(key.to_string(), value.to_string());
            config
        };
        let cases: [(&str, KafkaConfig, Option<&str>); 8] = [
            ("one broker", KafkaConfig::producer_only(["a:9092"]), None),
            (
                "two brokers",
                KafkaConfig::producer_only(["a:9092", "b:9092"]),
                None,
            ),
            (
                "no brokers",
                KafkaConfig::producer_only(Vec::<String>::new()),
                Some("brokers are required"),
            ),
            (
                "a blank broker",
                KafkaConfig::producer_only(["  "]),
                Some("brokers are required"),
            ),
            (
                "no brokers, a raw bootstrap.servers",
                raw_brokers("bootstrap.servers", "a:9092"),
                None,
            ),
            (
                "no brokers, a raw metadata.broker.list in any case",
                raw_brokers("Metadata.Broker.List", "a:9092"),
                None,
            ),
            (
                "no brokers, a blank raw bootstrap.servers",
                raw_brokers("bootstrap.servers", " "),
                Some("brokers are required"),
            ),
            (
                "no brokers, an unrelated raw key",
                raw_brokers("linger.ms", "5"),
                Some("brokers are required"),
            ),
        ];
        for (case, config, refusal) in cases {
            assert!(config.group.is_empty(), "{case}: no group");
            assert!(config.topics.is_empty(), "{case}: no topics");
            match (config.validate(false), refusal) {
                (Ok(()), None) => {}
                (Err(error), Some(expected)) => {
                    assert!(error.contains(expected), "{case}: {error}");
                }
                (result, _) => panic!("{case}: got {result:?}"),
            }
        }
    }

    #[test]
    fn validate_rejects_unencrypted_transport_in_production() {
        // Default is plaintext -> rejected in prod, allowed in dev.
        let cfg = KafkaConfig::default();
        assert_eq!(cfg.security_protocol, "plaintext");
        assert!(cfg.validate(false).is_ok(), "dev allows plaintext");
        assert!(
            cfg.validate(true).is_err(),
            "production must reject plaintext transport"
        );

        // sasl_plaintext is likewise rejected in prod.
        let sasl = KafkaConfig {
            security_protocol: "sasl_plaintext".to_string(),
            ..Default::default()
        };
        assert!(sasl.validate(true).is_err());

        // The explicit, auditable override permits it (e.g. mesh-encrypted).
        let opted_in = KafkaConfig {
            security_protocol: "plaintext".to_string(),
            allow_insecure_transport: true,
            ..Default::default()
        };
        assert!(
            opted_in.validate(true).is_ok(),
            "allow_insecure_transport opts into plaintext in prod"
        );
    }

    /// A mechanism needs a SASL protocol, and OAUTHBEARER needs sasl_ssl, in
    /// any environment. PLAIN keeps its own message first.
    #[test]
    fn validate_refuses_a_mechanism_off_its_protocol() {
        let cases = [
            ("sasl_plaintext", "OAUTHBEARER", Some("OAUTHBEARER (from")),
            ("ssl", "OAUTHBEARER", Some("OAUTHBEARER (from")),
            (
                "plaintext",
                "SCRAM-SHA-512",
                Some("needs a SASL security_protocol"),
            ),
            (
                "ssl",
                "SCRAM-SHA-256",
                Some("needs a SASL security_protocol"),
            ),
            ("plaintext", "PLAIN", Some("SASL PLAIN requires")),
            ("sasl_ssl", "OAUTHBEARER", None),
            ("sasl_plaintext", "SCRAM-SHA-512", None),
            ("ssl", "", None),
        ];
        for (protocol, mechanism, refused) in cases {
            let config = KafkaConfig {
                security_protocol: protocol.to_string(),
                sasl_mechanism: Some(mechanism.to_string()),
                allow_insecure_transport: true,
                ..Default::default()
            };
            for production in [false, true] {
                let result = config.validate(production);
                match refused {
                    Some(message) => assert!(
                        result.as_ref().is_err_and(|e| e.contains(message)),
                        "{protocol} + {mechanism:?} (production {production}): {result:?}"
                    ),
                    None => assert!(
                        result.is_ok(),
                        "{protocol} + {mechanism:?} (production {production}): {result:?}"
                    ),
                }
            }
        }
    }

    #[test]
    fn validate_refuses_plain_over_plaintext_in_any_env() {
        // The universal floor: PLAIN sends the password in cleartext, so it must
        // ride sasl_ssl -- rejected even in dev (is_production=false).
        let plain_plaintext = KafkaConfig {
            security_protocol: "sasl_plaintext".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        };
        assert!(
            plain_plaintext.validate(false).is_err(),
            "dev must still reject PLAIN over plaintext"
        );
        assert!(plain_plaintext.validate(true).is_err());

        // The floor matches the mechanism in any case.
        for mechanism in ["plain", "Plain"] {
            let lowercase = KafkaConfig {
                security_protocol: "sasl_plaintext".to_string(),
                sasl_mechanism: Some(mechanism.to_string()),
                ..Default::default()
            };
            assert!(
                lowercase.validate(false).is_err(),
                "sasl_mechanism={mechanism} over plaintext must be refused"
            );
        }

        // PLAIN over sasl_ssl is fine (the Confluent Cloud shape).
        let plain_tls = KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        };
        assert!(plain_tls.validate(false).is_ok());
        assert!(plain_tls.validate(true).is_ok());

        // SCRAM over sasl_plaintext stays allowed in dev (challenge-based, no
        // cleartext password on the wire).
        let scram_plaintext = KafkaConfig {
            security_protocol: "sasl_plaintext".to_string(),
            sasl_mechanism: Some("SCRAM-SHA-512".to_string()),
            ..Default::default()
        };
        assert!(
            scram_plaintext.validate(false).is_ok(),
            "SCRAM over plaintext is ok in dev"
        );
    }

    /// The refusal `validate` gives `config`, failing the test when it passes.
    fn refusal(config: &KafkaConfig, is_production: bool) -> String {
        config
            .validate(is_production)
            .expect_err("validate passed a config a client would run insecurely")
    }

    #[test]
    fn validate_refuses_an_override_that_sends_plain_over_plaintext() {
        // The typed fields pass. The producer and admin clients apply the
        // override after them and would run PLAIN over sasl_plaintext.
        let protocol_override = KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        }
        .with_override("security.protocol", "sasl_plaintext");
        for is_production in [false, true] {
            let why = refusal(&protocol_override, is_production);
            assert!(
                why.contains("librdkafka_overrides key 'security.protocol'='sasl_plaintext'"),
                "the refusal does not name the override: {why}"
            );
        }

        // An override that makes the mechanism PLAIN, under either librdkafka name.
        for key in ["sasl.mechanism", "sasl.mechanisms"] {
            let mechanism_override = KafkaConfig {
                security_protocol: "sasl_plaintext".to_string(),
                sasl_mechanism: Some("SCRAM-SHA-512".to_string()),
                ..Default::default()
            }
            .with_override(key, "PLAIN");
            let why = refusal(&mechanism_override, false);
            assert!(
                why.contains(&format!("librdkafka_overrides key '{key}'='PLAIN'")),
                "the refusal does not name {key}: {why}"
            );
        }
    }

    #[test]
    fn validate_refuses_an_override_that_turns_verification_off_in_production() {
        for off in ["false", "FALSE", "f", "0"] {
            let config = KafkaConfig {
                security_protocol: "ssl".to_string(),
                ..Default::default()
            }
            .with_override("enable.ssl.certificate.verification", off);
            assert!(config.validate(false).is_ok(), "dev allows {off}");
            let why = refusal(&config, true);
            assert!(
                why.contains("librdkafka_overrides key 'enable.ssl.certificate.verification'"),
                "the refusal of {off} does not name the override: {why}"
            );
        }
    }

    #[test]
    fn validate_refuses_an_override_that_turns_hostname_checks_off_in_production() {
        for off in ["none", "NONE", " none"] {
            let config = KafkaConfig {
                security_protocol: "ssl".to_string(),
                ..Default::default()
            }
            .with_override("ssl.endpoint.identification.algorithm", off);
            assert!(config.validate(false).is_ok(), "dev allows {off:?}");
            let why = refusal(&config, true);
            assert!(
                why.contains("librdkafka_overrides key 'ssl.endpoint.identification.algorithm'"),
                "the refusal of {off:?} does not name the override: {why}"
            );
        }
        let checked = KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..Default::default()
        }
        .with_override("ssl.endpoint.identification.algorithm", "https");
        assert!(
            checked.validate(true).is_ok(),
            "https keeps the hostname check"
        );
    }

    #[test]
    fn validate_refuses_an_override_to_an_unencrypted_transport_in_production() {
        for protocol in ["plaintext", "SASL_PLAINTEXT"] {
            let config = KafkaConfig {
                security_protocol: "ssl".to_string(),
                ..Default::default()
            }
            .with_override("security.protocol", protocol);
            assert!(config.validate(false).is_ok(), "dev allows {protocol}");
            let why = refusal(&config, true);
            assert!(
                why.contains(&format!(
                    "librdkafka_overrides key 'security.protocol'='{protocol}'"
                )),
                "the refusal does not name the override: {why}"
            );

            let opted_in = KafkaConfig {
                allow_insecure_transport: true,
                ..config
            };
            assert!(
                opted_in.validate(true).is_ok(),
                "allow_insecure_transport opts into {protocol} set by an override"
            );
        }
    }

    /// The consumer sets the typed protocol after the overrides, so an
    /// override to TLS leaves the consumer on the typed plaintext.
    #[test]
    fn validate_judges_the_typed_protocol_an_override_does_not_reach() {
        let config = KafkaConfig::default().with_override("security.protocol", "ssl");
        let why = refusal(&config, true);
        assert!(
            why.contains("security_protocol='plaintext'"),
            "the refusal does not name the typed field: {why}"
        );
    }

    #[test]
    fn validate_matches_override_keys_and_values_in_any_case() {
        let plain_over_tls = KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        };
        let scram_over_plaintext = KafkaConfig {
            security_protocol: "sasl_plaintext".to_string(),
            sasl_mechanism: Some("SCRAM-SHA-512".to_string()),
            ..Default::default()
        };
        let verified = KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..Default::default()
        };
        let cases = [
            (
                plain_over_tls.with_override("Security.Protocol", " SASL_PLAINTEXT "),
                false,
                "librdkafka_overrides key 'Security.Protocol'='SASL_PLAINTEXT'",
            ),
            (
                scram_over_plaintext.with_override("SASL.MECHANISMS", "plain"),
                false,
                "librdkafka_overrides key 'SASL.MECHANISMS'='plain'",
            ),
            (
                verified.with_override("Enable.SSL.Certificate.Verification", "False"),
                true,
                "librdkafka_overrides key 'Enable.SSL.Certificate.Verification'='False'",
            ),
        ];
        for (config, is_production, names) in cases {
            let why = refusal(&config, is_production);
            assert!(
                why.contains(names),
                "the refusal does not name {names}: {why}"
            );
        }
    }

    #[test]
    fn validate_judges_every_raw_librdkafka_map() {
        let secure = || KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..Default::default()
        };
        let mut producer = secure();
        producer
            .sizing
            .producer_librdkafka
            .insert("security.protocol".to_string(), "plaintext".to_string());
        let mut consumer = secure();
        consumer.sizing.consumer_librdkafka.insert(
            "enable.ssl.certificate.verification".to_string(),
            "false".to_string(),
        );
        #[allow(deprecated, reason = "a deprecated name is still accepted")]
        let legacy = {
            let mut legacy = secure();
            legacy.extra_config.insert(
                "enable.ssl.certificate.verification".to_string(),
                "false".to_string(),
            );
            legacy
        };
        for (config, map) in [
            (producer, "sizing.producer_librdkafka"),
            (consumer, "sizing.consumer_librdkafka"),
            (legacy, "extra_config"),
        ] {
            assert!(config.validate(false).is_ok(), "dev allows {map}");
            let why = refusal(&config, true);
            assert!(
                why.contains(&format!("{map} key")),
                "the refusal does not name {map}: {why}"
            );
        }
    }

    /// Secure overrides pass, and `Debug` hides every credential value in
    /// every raw map `raw_librdkafka_maps` returns.
    #[test]
    fn validate_passes_overrides_that_keep_the_client_secure() {
        let mut config = KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        }
        .with_override("security.protocol", "SASL_SSL")
        .with_override("sasl.mechanism", "SCRAM-SHA-512")
        .with_override("enable.ssl.certificate.verification", "true")
        .with_override("statistics.interval.ms", "0");
        // (map, credential key, value)
        let credentials = [
            ("librdkafka_overrides", "sasl.password", "override-pw"),
            (
                "librdkafka_overrides",
                "SSL.Keystore.Password",
                "keystore-pw",
            ),
            (
                "librdkafka_overrides",
                "sasl.oauthbearer.client.secret",
                "oauth-secret",
            ),
            ("extra_config", "ssl.key.password", "legacy-pw"),
            ("sizing.producer_librdkafka", "ssl.key.pem", "producer-pem"),
            (
                "sizing.consumer_librdkafka",
                "sasl.oauthbearer.config",
                "consumer-oauth",
            ),
            (
                "librdkafka_overrides",
                "sasl.oauthbearer.assertion.private.key.pem",
                "assertion-pem",
            ),
            (
                "extra_config",
                "Sasl.OAuthBearer.Assertion.Private.Key.Passphrase",
                "assertion-phrase",
            ),
        ];
        for (map, key, value) in credentials {
            let (key, value) = (key.to_string(), value.to_string());
            #[allow(deprecated, reason = "a deprecated name is still accepted")]
            match map {
                "librdkafka_overrides" => {
                    config.librdkafka_overrides.insert(key, value);
                }
                "extra_config" => {
                    config.extra_config.insert(key, value);
                }
                "sizing.producer_librdkafka" => {
                    config.sizing.producer_librdkafka.insert(key, value);
                }
                "sizing.consumer_librdkafka" => {
                    config.sizing.consumer_librdkafka.insert(key, value);
                }
                other => panic!("no raw map {other}"),
            }
        }
        for (map, layer) in config.raw_librdkafka_maps() {
            assert!(
                layer.iter().any(|(key, _)| is_raw_credential_key(key)),
                "{map} is a raw map this test does not fill"
            );
        }
        assert!(config.validate(false).is_ok());
        assert!(config.validate(true).is_ok());
        let debug = format!("{config:?}");
        for (_, _, value) in credentials {
            assert!(!debug.contains(value), "Debug shows {value}: {debug}");
        }
        assert!(debug.contains("\"sasl.password\""), "Debug keeps key names");
        assert!(debug.contains("SCRAM-SHA-512"), "Debug keeps other values");
    }

    /// librdkafka skips leading whitespace in an enum value, so ` plaintext`
    /// runs as plaintext.
    #[test]
    fn validate_reads_a_padded_typed_protocol_as_librdkafka_does() {
        let config = KafkaConfig {
            security_protocol: " plaintext".to_string(),
            ..Default::default()
        };
        assert!(config.validate(false).is_ok());
        let why = refusal(&config, true);
        assert!(
            why.contains("security_protocol='plaintext'"),
            "the refusal does not name the typed field: {why}"
        );
    }

    /// A TLS client authenticating with OAUTHBEARER, which passes every other
    /// production rule.
    fn oauthbearer_over_tls() -> KafkaConfig {
        KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("OAUTHBEARER".to_string()),
            ..Default::default()
        }
    }

    /// librdkafka posts the client secret to this endpoint, so over plain
    /// HTTP anyone on the path reads it.
    #[test]
    fn validate_refuses_a_non_https_token_endpoint_in_production() {
        const KEY: &str = "sasl.oauthbearer.token.endpoint.url";
        for (key, url) in [
            (KEY, "http://idp.example.com/oauth2/token"),
            (KEY, "HTTP://idp.example.com/oauth2/token"),
            (KEY, " http://idp.example.com/oauth2/token\n"),
            (KEY, "http://client:hunter2@idp.example.com/oauth2/token"),
            (KEY, "idp.example.com/oauth2/token"),
            (KEY, "ftp://idp.example.com/oauth2/token"),
            (
                "SASL.OAuthBearer.Token.Endpoint.URL",
                "http://idp.example.com/oauth2/token",
            ),
        ] {
            let config = oauthbearer_over_tls().with_override(key, url);
            assert!(config.validate(false).is_ok(), "dev allows {url:?}");
            let why = refusal(&config, true);
            assert!(
                why.contains(&format!("librdkafka_overrides key '{key}'")),
                "the refusal of {url:?} does not name the override: {why}"
            );
            assert!(
                !why.contains("idp.example.com") && !why.contains("hunter2"),
                "the refusal repeats the URL: {why}"
            );
        }

        let mut consumer = oauthbearer_over_tls();
        consumer.sizing.consumer_librdkafka.insert(
            KEY.to_string(),
            "http://idp.example.com/oauth2/token".to_string(),
        );
        let why = refusal(&consumer, true);
        assert!(
            why.contains(&format!("sizing.consumer_librdkafka key '{KEY}'")),
            "the refusal does not name the map: {why}"
        );

        for url in [
            "https://idp.example.com/oauth2/token",
            "HTTPS://idp.example.com/oauth2/token",
            "",
        ] {
            let secure = oauthbearer_over_tls().with_override(KEY, url);
            assert!(
                secure.validate(true).is_ok(),
                "{url} keeps the secret on TLS"
            );
        }
    }

    /// A raw map that sets a TLS list fails the load in any environment,
    /// naming the map, the key and the exception axis that widens it.
    #[test]
    fn validate_refuses_a_raw_tls_list() {
        let verified = || KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..Default::default()
        };
        let mut consumer_sized = verified();
        consumer_sized.sizing.consumer_librdkafka.insert(
            "SSL.Sigalgs.List".to_string(),
            "rsa_pss_rsae_sha256".to_string(),
        );
        let mut sized = KafkaConfig::default();
        sized
            .sizing
            .producer_librdkafka
            .insert("ssl.cipher.suites".to_string(), "eNULL".to_string());
        // (case, config, what the refusal names, or "" when it loads)
        let cases = [
            ("no TLS list", verified(), ""),
            (
                "another ssl key",
                verified().with_override("ssl.endpoint.identification.algorithm", "https"),
                "",
            ),
            (
                "an override's cipher list",
                verified().with_override("ssl.cipher.suites", "HIGH:!aNULL"),
                "librdkafka_overrides key 'ssl.cipher.suites'='HIGH:!aNULL' sets a TLS list \
                 scalo derives from tls.profile: widen the profile with tls.exception `ciphers`",
            ),
            (
                "an override's groups",
                verified().with_override("ssl.curves.list", "X25519"),
                "librdkafka_overrides key 'ssl.curves.list'='X25519' sets a TLS list scalo \
                 derives from tls.profile: widen the profile with tls.exception `groups`",
            ),
            (
                "a consumer sizing map's signatures, in any case",
                consumer_sized,
                "sizing.consumer_librdkafka key 'SSL.Sigalgs.List'='rsa_pss_rsae_sha256' sets a \
                 TLS list scalo derives from tls.profile: widen the profile with tls.exception \
                 `signatures`",
            ),
            (
                "a sizing map on plaintext",
                sized,
                "sizing.producer_librdkafka key 'ssl.cipher.suites'='eNULL'",
            ),
        ];
        for (case, config, names) in cases {
            for production in [false, true] {
                match config.validate(production) {
                    Ok(()) => assert!(names.is_empty(), "{case}, production {production}: loaded"),
                    Err(why) => assert!(
                        !names.is_empty() && why.contains(names),
                        "{case}, production {production}: {why}"
                    ),
                }
            }
        }
    }

    #[test]
    fn apply_provider_derives_from_preset() {
        let mut cfg = KafkaConfig {
            provider: Some("confluent-cloud".to_string()),
            ..Default::default()
        };
        cfg.apply_provider().unwrap();
        assert_eq!(cfg.security_protocol, "sasl_ssl");
        assert_eq!(cfg.sasl_mechanism.as_deref(), Some("PLAIN"));
    }

    /// A TLS-off provider runs SCRAM over `sasl_plaintext`: allowed in dev, and
    /// in production only with `allow_insecure_transport`.
    #[test]
    fn a_tls_off_provider_runs_scram_without_tls() {
        for key in ["strimzi-no-tls", "redpanda-no-tls"] {
            let mut cfg = KafkaConfig {
                provider: Some(key.to_string()),
                ..Default::default()
            };
            cfg.apply_provider().unwrap();
            assert_eq!(cfg.security_protocol, "sasl_plaintext", "{key}");
            assert_eq!(
                cfg.sasl_mechanism.as_deref(),
                Some("SCRAM-SHA-512"),
                "{key}"
            );
            assert!(cfg.validate(false).is_ok(), "{key} in dev");
            assert!(cfg.validate(true).is_err(), "{key} in production");
            cfg.allow_insecure_transport = true;
            assert!(cfg.validate(true).is_ok(), "{key} opted in");
        }
    }

    /// librdkafka cannot sign the AWS IAM token MSK IAM auth needs and scalo
    /// installs no token source, so `msk_iam` is refused rather than building
    /// a client that can never authenticate.
    #[test]
    fn apply_provider_refuses_msk_iam() {
        let mut cfg = KafkaConfig {
            provider: Some("msk_iam".to_string()),
            ..Default::default()
        };
        let err = cfg.apply_provider().unwrap_err();
        assert!(err.contains("msk_iam") && err.contains("IAM"), "{err}");
    }

    #[test]
    fn apply_provider_is_a_noop_without_a_provider() {
        let mut cfg = KafkaConfig::default();
        cfg.apply_provider().unwrap();
        assert_eq!(cfg.security_protocol, "plaintext");
        assert_eq!(cfg.sasl_mechanism, None);
    }

    #[test]
    fn apply_provider_rejects_an_unknown_provider() {
        let mut cfg = KafkaConfig {
            provider: Some("kinesis".to_string()),
            ..Default::default()
        };
        assert!(cfg.apply_provider().is_err());
    }

    /// `client.rack` is opt-in: unset means every fetch goes to the leader,
    /// which is what a single-AZ or unlabelled deployment wants.
    #[cfg(feature = "config")]
    #[test]
    fn client_rack_is_unset_unless_the_environment_names_one() {
        assert_eq!(KafkaConfig::default().client_rack, None);

        temp_env::with_var("KAFKA_CLIENT_RACK", Some("ap-southeast-2a"), || {
            assert_eq!(
                KafkaConfig::from_env("KAFKA").client_rack.as_deref(),
                Some("ap-southeast-2a")
            );
        });

        // An unpopulated downward-API variable must not pin every fetch to a
        // rack named "".
        temp_env::with_var("KAFKA_CLIENT_RACK", Some(""), || {
            assert_eq!(KafkaConfig::from_env("KAFKA").client_rack, None);
        });
    }

    /// Each flat env var sets its field, in the order `env_var_docs` lists them.
    #[cfg(feature = "config")]
    #[test]
    fn kafka_flat_env_sets_each_documented_field() {
        type Check = fn(&KafkaConfig) -> bool;
        // (suffix, value, whether the field now holds it)
        let cases: [(&str, &str, Check); 15] = [
            ("PROFILE", "devtest", |c| c.profile == KafkaProfile::DevTest),
            ("BOOTSTRAP_SERVERS", "a:9092, b:9092", |c| {
                c.brokers == ["a:9092", "b:9092"]
            }),
            ("GROUP_ID", "g", |c| c.group == "g"),
            ("CLIENT_ID", "id", |c| c.client_id == "id"),
            ("CLIENT_RACK", "az1", |c| {
                c.client_rack.as_deref() == Some("az1")
            }),
            ("GROUP_INSTANCE_ID", "pod-1", |c| {
                c.group_instance_id.as_deref() == Some("pod-1")
            }),
            ("CONSUMER_PROTOCOL", "consumer", |c| {
                c.consumer_protocol == ConsumerProtocol::Consumer
            }),
            ("CONSUMER_PROTOCOL_PROBE_MS", "1234", |c| {
                c.consumer_protocol_probe_ms == 1234
            }),
            ("PROVIDER", "strimzi", |c| {
                c.provider.as_deref() == Some("strimzi")
            }),
            ("SECURITY_PROTOCOL", "sasl_ssl", |c| {
                c.security_protocol == "sasl_ssl"
            }),
            ("SASL_MECHANISM", "SCRAM-SHA-512", |c| {
                c.sasl_mechanism.as_deref() == Some("SCRAM-SHA-512")
            }),
            ("SASL_USERNAME", "user", |c| {
                c.sasl_username.as_deref() == Some("user")
            }),
            ("SASL_PASSWORD", "pw", |c| {
                c.sasl_password.as_ref().map(crate::SensitiveString::expose) == Some("pw")
            }),
            ("SSL_CA_LOCATION", "/ca.pem", |c| {
                c.tls.trust == crate::tls_config::TrustChoice::Bundle
                    && c.tls.ca_paths == [std::path::PathBuf::from("/ca.pem")]
            }),
            ("TOPICS", "t1,t2", |c| c.topics == ["t1", "t2"]),
        ];
        for (suffix, value, holds) in cases {
            let name = format!("FLATKAFKA_{suffix}");
            temp_env::with_var(&name, Some(value), || {
                let mut config = KafkaConfig::default();
                config.apply_flat_env("FLATKAFKA");
                assert!(holds(&config), "{name}={value}");
            });
        }

        let documented: Vec<String> = KafkaConfig::env_var_docs("FLATKAFKA")
            .into_iter()
            .map(|doc| doc.name)
            .collect();
        let tested: Vec<String> = cases
            .iter()
            .map(|(suffix, _, _)| format!("FLATKAFKA_{suffix}"))
            .collect();
        assert_eq!(
            documented, tested,
            "a var is documented or tested but not both"
        );
    }

    /// A var that is unset, empty or doesn't parse leaves what the cascade loaded.
    #[cfg(feature = "config")]
    #[test]
    fn kafka_flat_env_leaves_the_cascade_value() {
        let loaded = KafkaConfig {
            profile: KafkaProfile::DevTest,
            brokers: vec!["cascade:9092".to_string()],
            group: "from-cascade".to_string(),
            client_rack: Some("az9".to_string()),
            sasl_password: Some("from-cascade-pw".into()),
            ..KafkaConfig::default()
        };
        let all: Vec<String> = KafkaConfig::env_var_docs("FLATKAFKA")
            .into_iter()
            .map(|doc| doc.name)
            .collect();
        let parsed: Vec<String> = [
            "FLATKAFKA_PROFILE",
            "FLATKAFKA_CONSUMER_PROTOCOL",
            "FLATKAFKA_CONSUMER_PROTOCOL_PROBE_MS",
        ]
        .map(String::from)
        .to_vec();
        // (case, the vars it sets, their value)
        let cases = [
            ("unset", &all, None),
            ("empty", &all, Some("")),
            ("unparseable", &parsed, Some("not-a-value")),
        ];
        for (case, names, value) in cases {
            let vars: Vec<(&String, Option<&str>)> =
                names.iter().map(|name| (name, value)).collect();
            temp_env::with_vars(vars, || {
                let mut config = loaded.clone();
                config.apply_flat_env("FLATKAFKA");
                assert_eq!(
                    serde_json::to_value(&config).unwrap(),
                    serde_json::to_value(&loaded).unwrap(),
                    "{case}"
                );
                let password = config
                    .sasl_password
                    .as_ref()
                    .map(crate::SensitiveString::expose);
                assert_eq!(password, Some("from-cascade-pw"), "{case}");
            });
        }
    }

    /// A custom prefix falls back to the standard `KAFKA_` name and to older
    /// spellings of its name, and the current spelling under the prefix wins.
    #[cfg(feature = "config")]
    #[test]
    fn kafka_flat_env_falls_back_to_the_older_names() {
        // (case, env, group)
        let cases: [(&str, &[(&str, &str)], &str); 4] = [
            ("standard KAFKA_ name", &[("KAFKA_GROUP_ID", "std")], "std"),
            (
                "older spelling",
                &[("FLATFALL_CONSUMER_GROUP", "old")],
                "old",
            ),
            (
                "prefixed name beats the standard one",
                &[("KAFKA_GROUP_ID", "std"), ("FLATFALL_GROUP_ID", "current")],
                "current",
            ),
            (
                "current spelling beats the older one",
                &[("FLATFALL_GROUP", "old"), ("FLATFALL_GROUP_ID", "current")],
                "current",
            ),
        ];
        for (case, env, group) in cases {
            let vars: Vec<(&str, Option<&str>)> = env
                .iter()
                .map(|&(name, value)| (name, Some(value)))
                .collect();
            temp_env::with_vars(vars, || {
                let mut config = KafkaConfig::default();
                config.apply_flat_env("FLATFALL");
                assert_eq!(config.group, group, "{case}");
            });
        }
    }

    /// The password is the one sensitive doc entry, and it stays out of `Debug`.
    #[cfg(feature = "config")]
    #[test]
    fn kafka_flat_env_keeps_the_password_out_of_docs_and_debug() {
        let sensitive: Vec<String> = KafkaConfig::env_var_docs("FLATKAFKA")
            .into_iter()
            .filter(|doc| doc.sensitive)
            .map(|doc| doc.name)
            .collect();
        assert_eq!(sensitive, ["FLATKAFKA_SASL_PASSWORD"]);

        temp_env::with_var("FLATKAFKA_SASL_PASSWORD", Some("hunter2-flat"), || {
            let mut config = KafkaConfig::default();
            config.apply_flat_env("FLATKAFKA");
            assert!(!format!("{config:?}").contains("hunter2-flat"));
        });
    }

    // =========================================================================
    // Consumer group protocol (KIP-848)
    // =========================================================================

    /// Classic is the default: a KIP-848 member cannot be told apart from a
    /// stuck one, so it is opt-in.
    #[test]
    fn consumer_protocol_defaults_to_classic() {
        let cfg = KafkaConfig::default();
        assert_eq!(cfg.consumer_protocol, ConsumerProtocol::Classic);
        assert_eq!(cfg.effective_consumer_protocol(), ConsumerProtocol::Classic);
        assert_eq!(ConsumerProtocol::Consumer.as_str(), "consumer");
        assert_eq!(ConsumerProtocol::Classic.as_str(), "classic");
    }

    /// Redpanda implements neither KIP-848 nor KIP-932, so a KIP-848 opt-in
    /// naming it as the provider resolves to classic.
    #[test]
    fn redpanda_resolves_to_classic() {
        for provider in ["redpanda", "redpanda-cloud"] {
            let cfg = KafkaConfig {
                provider: Some(provider.to_string()),
                consumer_protocol: ConsumerProtocol::Consumer,
                ..Default::default()
            };
            assert_eq!(
                cfg.effective_consumer_protocol(),
                ConsumerProtocol::Classic,
                "{provider} answers no ConsumerGroupHeartbeat"
            );
        }
        for provider in ["strimzi", "msk", "confluent-cloud", "plaintext"] {
            let cfg = KafkaConfig {
                provider: Some(provider.to_string()),
                consumer_protocol: ConsumerProtocol::Consumer,
                ..Default::default()
            };
            assert_eq!(
                cfg.effective_consumer_protocol(),
                ConsumerProtocol::Consumer,
                "{provider} is Kafka-protocol"
            );
        }
    }

    /// An explicit `classic` wins over the provider gate: it is the opt-out.
    #[test]
    fn explicit_classic_is_never_upgraded() {
        let cfg = KafkaConfig {
            consumer_protocol: ConsumerProtocol::Classic,
            provider: Some("strimzi".to_string()),
            ..Default::default()
        };
        assert_eq!(cfg.effective_consumer_protocol(), ConsumerProtocol::Classic);
    }

    /// An unknown provider is `apply_provider`'s error to raise, not a reason
    /// to silently downgrade the protocol here.
    #[test]
    fn unknown_provider_does_not_downgrade_the_protocol() {
        let cfg = KafkaConfig {
            provider: Some("kinesis".to_string()),
            consumer_protocol: ConsumerProtocol::Consumer,
            ..Default::default()
        };
        assert_eq!(
            cfg.effective_consumer_protocol(),
            ConsumerProtocol::Consumer
        );
    }

    #[test]
    fn consumer_protocol_parses_and_serialises_snake_case() {
        assert_eq!(
            "classic".parse::<ConsumerProtocol>().unwrap(),
            ConsumerProtocol::Classic
        );
        assert_eq!(
            "CONSUMER".parse::<ConsumerProtocol>().unwrap(),
            ConsumerProtocol::Consumer
        );
        assert!("eager".parse::<ConsumerProtocol>().is_err());
        assert_eq!(
            serde_json::to_string(&ConsumerProtocol::Classic).unwrap(),
            "\"classic\""
        );
    }

    #[test]
    fn kafka_config_topic_resolution_defaults() {
        let config = KafkaConfig::default();
        assert_eq!(config.topic_include, [] as [std::string::String; 0]);
        for pattern in ["^__", "_dlq$"] {
            assert!(
                config.topic_exclude.iter().any(|p| p == pattern),
                "{pattern} missing from the default excludes"
            );
        }
        assert!(!config.auto_discover);
        assert_eq!(config.topic_pins, [] as [std::string::String; 0]);
        let pinned: KafkaConfig =
            serde_json::from_str(r#"{"topic_pins": ["keep"]}"#).expect("a config with pins");
        assert_eq!(pinned.topic_pins, ["keep"]);
        let bare: KafkaConfig = serde_json::from_str("{}").expect("an empty config");
        assert!(bare.topic_pins.is_empty(), "pins default to none");
        assert_eq!(config.topic_refresh_secs, 60);
        assert_eq!(config.topic_suppression_rules.len(), 1);
        assert_eq!(config.topic_suppression_rules[0].preferred_suffix, "_load");
        assert_eq!(config.topic_suppression_rules[0].suppressed_suffix, "_land");
    }

    // =========================================================================
    // SelfRegulationProfile + KafkaSizingConfig tests
    // =========================================================================

    /// Helper: build a KafkaSizingConfig with the given profile and no
    /// per-knob overrides or raw maps. Tests the pure profile -> resolved map
    /// path.
    fn sizing_for_profile(profile: SelfRegulationProfile) -> KafkaSizingConfig {
        KafkaSizingConfig {
            profile,
            ..Default::default()
        }
    }

    // --- Consumer knob defaults by profile ---

    #[test]
    fn throughput_profile_consumer_knobs() {
        let s = sizing_for_profile(SelfRegulationProfile::Throughput);
        let map = s.resolved_consumer_map();
        assert_eq!(map["fetch.min.bytes"], "1048576", "1 MiB fetch.min.bytes");
        assert_eq!(map["fetch.wait.max.ms"], "50");
        assert_eq!(
            map["max.partition.fetch.bytes"], "1048576",
            "1 MiB per partition"
        );
        assert_eq!(
            map["fetch.max.bytes"], "52428800",
            "50 MiB total -- MSK Express holds the broker's 55 MiB fetch \
             ceiling read-only, so a larger ask can never be honoured"
        );
        assert_eq!(
            s.effective_poll_cap(),
            2000,
            "throughput poll-safety cap = 2000"
        );
    }

    #[test]
    fn low_latency_profile_consumer_knobs() {
        let s = sizing_for_profile(SelfRegulationProfile::LowLatency);
        let map = s.resolved_consumer_map();
        assert_eq!(map["fetch.min.bytes"], "1", "no batching threshold");
        assert_eq!(map["fetch.wait.max.ms"], "5", "return fast");
        assert_eq!(
            map["max.partition.fetch.bytes"], "1048576",
            "1 MiB per partition"
        );
        assert_eq!(map["fetch.max.bytes"], "16777216", "16 MiB total");
        assert_eq!(s.effective_poll_cap(), 500);
    }

    #[test]
    fn balanced_profile_consumer_knobs() {
        let s = sizing_for_profile(SelfRegulationProfile::Balanced);
        let map = s.resolved_consumer_map();
        // Balanced sits between throughput and low_latency.
        let fmb: i32 = map["fetch.min.bytes"].parse().unwrap();
        let ll_min: i32 = 1;
        let tp_min: i32 = 1_048_576;
        assert!(
            fmb > ll_min && fmb < tp_min,
            "balanced fetch.min.bytes={fmb} should be between low_latency({ll_min}) and throughput({tp_min})"
        );
        assert_eq!(s.effective_poll_cap(), 1000);
    }

    /// A partition's fetch is decompressed whole before the application reads
    /// it, so its size is a memory bound on every profile. A record larger
    /// than it still arrives: librdkafka grows the fetch until it does.
    #[test]
    fn every_profile_bounds_the_partition_fetch_at_1_mib() {
        for profile in [
            SelfRegulationProfile::Throughput,
            SelfRegulationProfile::Balanced,
            SelfRegulationProfile::LowLatency,
        ] {
            let map = sizing_for_profile(profile).resolved_consumer_map();
            let partition: i32 = map["max.partition.fetch.bytes"].parse().unwrap();
            assert!(
                partition <= 1_048_576,
                "profile {profile:?} max.partition.fetch.bytes={partition} is over 1 MiB"
            );
            let total: i32 = map["fetch.max.bytes"].parse().unwrap();
            assert!(
                total <= 52_428_800,
                "profile {profile:?} fetch.max.bytes={total} exceeds 50 MiB, \
                 over the broker's read-only 55 MiB ceiling on MSK Express"
            );
        }
    }

    /// Throughput and low_latency must differ on every key consumer knob.
    #[test]
    fn throughput_vs_low_latency_consumer_differ() {
        let tp = sizing_for_profile(SelfRegulationProfile::Throughput).resolved_consumer_map();
        let ll = sizing_for_profile(SelfRegulationProfile::LowLatency).resolved_consumer_map();
        for key in &["fetch.min.bytes", "fetch.wait.max.ms", "fetch.max.bytes"] {
            assert_ne!(
                tp[*key], ll[*key],
                "throughput and low_latency must differ on {key}"
            );
        }
    }

    // --- Producer knob defaults by profile ---

    #[test]
    fn throughput_profile_producer_knobs() {
        let s = sizing_for_profile(SelfRegulationProfile::Throughput);
        let map = s.resolved_producer_map();
        assert_eq!(map["batch.size"], "131072", "128 KiB batch");
        assert_eq!(map["linger.ms"], "20");
        assert_eq!(map["compression.type"], "zstd");
        assert_eq!(map["compression.level"], "3");
        // 64 MiB -> 65536 KiB
        assert_eq!(map["queue.buffering.max.kbytes"], "65536");
        assert_eq!(map["max.in.flight.requests.per.connection"], "5");
    }

    #[test]
    fn low_latency_profile_producer_knobs() {
        let s = sizing_for_profile(SelfRegulationProfile::LowLatency);
        let map = s.resolved_producer_map();
        assert_eq!(map["linger.ms"], "0", "send immediately");
        assert_eq!(map["compression.type"], "zstd");
        assert_eq!(map["compression.level"], "3");
        let batch: i32 = map["batch.size"].parse().unwrap();
        assert!(batch < 131_072, "low_latency batch should be < throughput");
    }

    /// The record ceiling is a chain-wide constant, so every profile carries
    /// the same value -- a profile that batches differently still has to accept
    /// the same largest record the broker and topic do.
    #[test]
    fn every_profile_sets_the_same_message_max_bytes() {
        for profile in [
            SelfRegulationProfile::Throughput,
            SelfRegulationProfile::Balanced,
            SelfRegulationProfile::LowLatency,
        ] {
            let map = sizing_for_profile(profile).resolved_producer_map();
            assert_eq!(
                map["message.max.bytes"],
                MESSAGE_MAX_BYTES.to_string(),
                "profile {profile:?} must set the 16 MiB record ceiling; \
                 librdkafka's 1,000,000-byte default rejects locally with \
                 MSG_SIZE_TOO_LARGE before the broker is consulted"
            );
        }
    }

    /// The ceiling is a dial, not a hard-coded value.
    #[test]
    fn explicit_message_max_bytes_beats_the_profile() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                message_max_bytes: Some(4_194_304), // 4 MiB
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(s.resolved_producer_map()["message.max.bytes"], "4194304");
    }

    /// Throughput and low_latency must differ on every key producer knob.
    #[test]
    fn throughput_vs_low_latency_producer_differ() {
        let tp = sizing_for_profile(SelfRegulationProfile::Throughput).resolved_producer_map();
        let ll = sizing_for_profile(SelfRegulationProfile::LowLatency).resolved_producer_map();
        for key in &["batch.size", "linger.ms", "queue.buffering.max.kbytes"] {
            assert_ne!(
                tp[*key], ll[*key],
                "throughput and low_latency must differ on {key}"
            );
        }
    }

    // --- Effectively-once: idempotent producer default (v2.10) ---

    /// Idempotence is ON by default and forces acks=all on every profile.
    #[test]
    fn idempotence_on_by_default_forces_acks_all() {
        for profile in [
            SelfRegulationProfile::Throughput,
            SelfRegulationProfile::Balanced,
            SelfRegulationProfile::LowLatency,
        ] {
            let map = sizing_for_profile(profile).resolved_producer_map();
            assert_eq!(
                map["enable.idempotence"], "true",
                "idempotence must default on for {profile:?}"
            );
            assert_eq!(
                map["acks"], "all",
                "idempotence requires acks=all for {profile:?}"
            );
        }
    }

    /// Opting out (idempotence=Some(false)) disables it and does NOT force acks.
    #[test]
    fn idempotence_opt_out_disables_and_leaves_acks() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                idempotence: Some(false),
                ..Default::default()
            },
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(map["enable.idempotence"], "false");
        assert!(
            !map.contains_key("acks"),
            "opt-out must not force acks (leaves librdkafka/profile default)"
        );
    }

    /// Idempotence clamps an over-large max.in.flight to the safe limit of 5.
    #[test]
    fn idempotence_clamps_max_in_flight_to_five() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                max_in_flight: Some(100), // illegal under idempotence
                ..Default::default()
            },
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(
            map["max.in.flight.requests.per.connection"], "5",
            "idempotence must clamp max.in.flight to 5"
        );
    }

    /// The raw escape hatch still wins -- an operator can override acks even
    /// with idempotence on (at their own risk).
    #[test]
    fn raw_override_beats_idempotence_acks() {
        let mut producer_librdkafka = BTreeMap::new();
        producer_librdkafka.insert("acks".to_string(), "1".to_string());
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer_librdkafka,
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(
            map["acks"], "1",
            "raw producer_librdkafka must win over forced acks=all"
        );
    }

    // --- Named knob overrides beat the profile ---

    #[test]
    fn explicit_consumer_knob_beats_profile() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            consumer: ConsumerKnobs {
                fetch_min_bytes: Some(2_097_152), // 2 MiB, not the 1 MiB profile default
                ..Default::default()
            },
            ..Default::default()
        };
        let map = s.resolved_consumer_map();
        assert_eq!(
            map["fetch.min.bytes"], "2097152",
            "explicit override must win over profile default"
        );
        // Other knobs still come from the throughput profile.
        assert_eq!(map["fetch.wait.max.ms"], "50");
    }

    #[test]
    fn explicit_producer_knob_beats_profile() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                linger_ms: Some(99), // override the 20 ms throughput default
                compression: Some(Compression::new(Codec::Lz4)),
                ..Default::default()
            },
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(map["linger.ms"], "99");
        assert_eq!(map["compression.type"], "lz4");
        assert!(
            !map.contains_key("compression.level"),
            "the zstd level must not follow the codec to lz4"
        );
        // sticky linger tracks the overridden linger_ms.
        assert_eq!(map["sticky.partitioning.linger.ms"], "99");
        // batch.size still comes from the throughput profile.
        assert_eq!(map["batch.size"], "131072");
    }

    // --- Raw escape hatch wins over named knob ---

    #[test]
    fn raw_consumer_librdkafka_wins_over_named_knob() {
        let mut consumer_raw = BTreeMap::new();
        consumer_raw.insert("fetch.min.bytes".to_string(), "9999".to_string());

        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            consumer: ConsumerKnobs {
                fetch_min_bytes: Some(2_097_152), // named knob
                ..Default::default()
            },
            consumer_librdkafka: consumer_raw,
            ..Default::default()
        };
        let map = s.resolved_consumer_map();
        // Raw map must win over both profile AND named knob.
        assert_eq!(
            map["fetch.min.bytes"], "9999",
            "raw consumer_librdkafka must win over named knob"
        );
    }

    #[test]
    fn raw_producer_librdkafka_wins_over_named_knob() {
        let mut producer_raw = BTreeMap::new();
        producer_raw.insert("linger.ms".to_string(), "777".to_string());
        producer_raw.insert("compression.type".to_string(), "gzip".to_string());

        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                linger_ms: Some(20),                             // named knob
                compression: Some(Compression::new(Codec::Lz4)), // named knob
                ..Default::default()
            },
            producer_librdkafka: producer_raw,
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(
            map["linger.ms"], "777",
            "raw producer_librdkafka linger must win"
        );
        assert_eq!(
            map["compression.type"], "gzip",
            "raw producer_librdkafka compression must win"
        );
        assert_eq!(map["compression.level"], "6", "gzip's default level");
    }

    // --- KIP-794 / sticky partitioner ---

    #[test]
    fn producer_map_sets_sticky_partitioning_linger() {
        let s = sizing_for_profile(SelfRegulationProfile::Throughput);
        let map = s.resolved_producer_map();
        // sticky.partitioning.linger.ms should be set (not absent).
        assert!(
            map.contains_key("sticky.partitioning.linger.ms"),
            "sticky.partitioning.linger.ms must be present"
        );
        // Its value must match the resolved linger.ms.
        assert_eq!(
            map["sticky.partitioning.linger.ms"], map["linger.ms"],
            "sticky linger must track linger.ms"
        );
        // partitioner must NOT be set by default (we don't override the caller).
        assert!(
            !map.contains_key("partitioner"),
            "producer map must NOT set partitioner to preserve caller's choice"
        );
    }

    // --- the producer codec and its level ---

    /// The codec and level each layer gives, and the level that follows a raw
    /// codec. Profiles differ in batching, never codec. lz4 turns to its slow
    /// high-compression mode at 3, so it never inherits a level.
    #[test]
    fn the_producer_codec_and_level_follow_each_layer() {
        use SelfRegulationProfile::{Balanced, LowLatency, Throughput};
        type Raw = &'static [(&'static str, &'static str)];
        let zstd_9 = Some(Compression::new(Codec::Zstd).with_level(9));
        let lz4 = Some(Compression::new(Codec::Lz4));
        // (case, profile, named knob, raw producer map, want type, want level)
        let rows: [(&str, _, Option<Compression>, Raw, &str, Option<&str>); 13] = [
            ("throughput", Throughput, None, &[], "zstd", Some("3")),
            ("balanced", Balanced, None, &[], "zstd", Some("3")),
            ("low_latency", LowLatency, None, &[], "zstd", Some("3")),
            ("named lz4", Throughput, lz4, &[], "lz4", None),
            (
                "named snappy",
                Throughput,
                Some(Compression::new(Codec::Snappy)),
                &[],
                "snappy",
                None,
            ),
            (
                "named none",
                Throughput,
                Some(Compression::NONE),
                &[],
                "none",
                None,
            ),
            (
                "named gzip",
                Throughput,
                Some(Compression::new(Codec::Gzip)),
                &[],
                "gzip",
                Some("6"),
            ),
            ("named zstd 9", Throughput, zstd_9, &[], "zstd", Some("9")),
            (
                "raw lz4 drops the level",
                Throughput,
                None,
                &[("compression.type", "lz4")],
                "lz4",
                None,
            ),
            (
                "raw zstd over named lz4",
                Throughput,
                lz4,
                &[("compression.type", "zstd")],
                "zstd",
                Some("3"),
            ),
            (
                "raw zstd keeps named zstd 9",
                Throughput,
                zstd_9,
                &[("compression.type", "zstd")],
                "zstd",
                Some("9"),
            ),
            (
                "raw level kept",
                Throughput,
                None,
                &[("compression.level", "6")],
                "zstd",
                Some("6"),
            ),
            (
                "raw lz4 and level",
                Throughput,
                None,
                &[("compression.type", "lz4"), ("compression.level", "1")],
                "lz4",
                Some("1"),
            ),
        ];
        for (case, profile, named, raw, want_type, want_level) in rows {
            let s = KafkaSizingConfig {
                profile,
                producer: ProducerKnobs {
                    compression: named,
                    ..Default::default()
                },
                producer_librdkafka: raw
                    .iter()
                    .map(|&(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                ..Default::default()
            };
            let map = s.resolved_producer_map();
            assert_eq!(map["compression.type"], want_type, "{case}");
            assert_eq!(
                map.get("compression.level").map(String::as_str),
                want_level,
                "{case}"
            );
        }
    }

    /// `validate` takes every codec librdkafka has and refuses a bad level.
    #[test]
    fn validate_checks_the_producer_compression() {
        let with = |compression| {
            let mut config = KafkaConfig::default();
            config.sizing.producer.compression = Some(compression);
            config.validate(false)
        };
        assert!(with(Compression::new(Codec::Snappy)).is_ok());
        let refused = with(Compression::new(Codec::Zstd).with_level(30)).unwrap_err();
        assert!(
            refused.contains("kafka.sizing.producer.compression"),
            "{refused}"
        );
        assert!(with(Compression::new(Codec::Lz4).with_level(1)).is_err());
    }

    /// rdkafka hands its settings to librdkafka in hash order, so a raw key
    /// left beside its alias from a lower layer wins only by chance.
    #[test]
    fn a_raw_alias_replaces_the_lower_layer_name() {
        let s = KafkaSizingConfig {
            producer_librdkafka: BTreeMap::from([
                ("compression.codec".to_string(), "lz4".to_string()),
                ("queue.buffering.max.ms".to_string(), "50".to_string()),
            ]),
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(map["compression.codec"], "lz4");
        assert!(!map.contains_key("compression.type"));
        assert!(!map.contains_key("compression.level"));
        assert_eq!(map["queue.buffering.max.ms"], "50");
        assert!(!map.contains_key("linger.ms"));
    }

    /// The idempotent producer's `acks=all` sits under its librdkafka name, so
    /// a raw `request.required.acks` replaces it rather than racing it.
    #[test]
    fn a_raw_acks_alias_replaces_the_idempotence_acks() {
        let s = KafkaSizingConfig {
            producer: ProducerKnobs {
                idempotence: Some(false),
                ..Default::default()
            },
            producer_librdkafka: BTreeMap::from([(
                "request.required.acks".to_string(),
                "1".to_string(),
            )]),
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(map["request.required.acks"], "1");
        assert!(!map.contains_key("acks"));
    }

    /// A raw fetch ceiling by the other librdkafka name replaces the named
    /// knob's rather than racing it.
    #[test]
    fn a_raw_consumer_alias_replaces_the_named_fetch_ceiling() {
        let s = KafkaSizingConfig {
            consumer_librdkafka: BTreeMap::from([(
                "fetch.message.max.bytes".to_string(),
                "4194304".to_string(),
            )]),
            ..Default::default()
        };
        let map = s.resolved_consumer_map();
        assert_eq!(map["fetch.message.max.bytes"], "4194304");
        assert!(!map.contains_key("max.partition.fetch.bytes"));
    }

    /// Every pair in the alias table resolves in both directions.
    #[test]
    fn the_alias_table_maps_each_name_to_the_other() {
        for &(alias, property) in LIBRDKAFKA_ALIASES {
            assert_eq!(librdkafka_alias(alias), Some(property));
            assert_eq!(librdkafka_alias(property), Some(alias));
        }
        assert_eq!(librdkafka_alias("fetch.min.bytes"), None);
    }

    /// The public merge keeps the last layer's value, drops the alias a lower
    /// layer set, and leaves what it has no rule for as it stands.
    #[test]
    fn merge_librdkafka_layers_applies_aliases_and_precedence() {
        type Layer = &'static [(&'static str, &'static str)];
        let cases: &[(&str, &[Layer], Layer)] = &[
            ("no layers", &[], &[]),
            ("one empty layer", &[&[]], &[]),
            (
                "an empty layer above changes nothing",
                &[&[("a", "1")], &[]],
                &[("a", "1")],
            ),
            (
                "the last layer wins a key",
                &[&[("a", "1")], &[("a", "2")]],
                &[("a", "2")],
            ),
            (
                "keys outside the table merge",
                &[&[("a", "1")], &[("b", "2")]],
                &[("a", "1"), ("b", "2")],
            ),
            (
                "the property name replaces the alias below it",
                &[&[("linger.ms", "5")], &[("queue.buffering.max.ms", "50")]],
                &[("queue.buffering.max.ms", "50")],
            ),
            (
                "the alias name replaces the property below it",
                &[&[("queue.buffering.max.ms", "50")], &[("linger.ms", "5")]],
                &[("linger.ms", "5")],
            ),
            (
                "a layer naming both keeps both",
                &[
                    &[("linger.ms", "5")],
                    &[("linger.ms", "7"), ("queue.buffering.max.ms", "9")],
                ],
                &[("linger.ms", "7"), ("queue.buffering.max.ms", "9")],
            ),
            (
                "the alias replaces the lower property and keeps unrelated keys",
                &[
                    &[("acks", "all"), ("a", "1")],
                    &[("request.required.acks", "1")],
                ],
                &[("a", "1"), ("request.required.acks", "1")],
            ),
            (
                "a middle layer's alias survives an unrelated top layer",
                &[
                    &[("acks", "all")],
                    &[("request.required.acks", "1")],
                    &[("a", "1")],
                ],
                &[("a", "1"), ("request.required.acks", "1")],
            ),
            (
                "the top of three layers wins across names",
                &[
                    &[("acks", "all")],
                    &[("request.required.acks", "1")],
                    &[("acks", "0")],
                ],
                &[("acks", "0")],
            ),
            (
                "a blank value is a value",
                &[&[("a", "1")], &[("a", "")]],
                &[("a", "")],
            ),
        ];
        for &(name, layers, expected) in cases {
            let layers: Vec<BTreeMap<String, String>> = layers
                .iter()
                .map(|layer| {
                    layer
                        .iter()
                        .map(|&(k, v)| (k.to_string(), v.to_string()))
                        .collect()
                })
                .collect();
            let expected: BTreeMap<String, String> = expected
                .iter()
                .map(|&(k, v)| (k.to_string(), v.to_string()))
                .collect();
            assert_eq!(merge_librdkafka_layers(&layers), expected, "{name}");
        }

        for &(alias, property) in LIBRDKAFKA_ALIASES {
            for (low, high) in [(alias, property), (property, alias)] {
                let layers = [
                    BTreeMap::from([(low.to_string(), "low".to_string())]),
                    BTreeMap::from([(high.to_string(), "high".to_string())]),
                ];
                assert_eq!(
                    merge_librdkafka_layers(&layers),
                    BTreeMap::from([(high.to_string(), "high".to_string())]),
                    "{low} then {high}"
                );
            }
        }
    }

    /// `librdkafka_overrides` is laid over the sizing raw map, so it wins a
    /// key both set, and it takes the codec level with it.
    #[test]
    fn librdkafka_overrides_win_over_producer_librdkafka() {
        let mut config = KafkaConfig::default();
        config
            .sizing
            .producer_librdkafka
            .insert("compression.type".to_string(), "gzip".to_string());
        config
            .librdkafka_overrides
            .insert("compression.type".to_string(), "lz4".to_string());
        let settings = config.resolved_producer_settings();
        assert_eq!(settings["compression.type"], "lz4");
        assert!(!settings.contains_key("compression.level"));

        // An override by the alias name clears the sizing name below it.
        let mut by_alias = KafkaConfig::default();
        by_alias
            .librdkafka_overrides
            .insert("compression.codec".to_string(), "snappy".to_string());
        let settings = by_alias.resolved_producer_settings();
        assert_eq!(settings["compression.codec"], "snappy");
        assert!(!settings.contains_key("compression.type"));
        assert!(!settings.contains_key("compression.level"));
    }

    /// With no overrides the settings are the sizing surface's own.
    #[test]
    fn resolved_producer_settings_without_overrides_is_the_sizing_map() {
        let config = KafkaConfig::default();
        assert_eq!(
            config.resolved_producer_settings(),
            config.sizing.resolved_producer_map()
        );
    }

    type Pairs = &'static [(&'static str, &'static str)];

    /// `PRODUCTION_PROFILE`'s keys.
    const PRODUCTION: Pairs = &[
        ("partition.assignment.strategy", "cooperative-sticky"),
        ("fetch.min.bytes", "1048576"),
        ("fetch.wait.max.ms", "100"),
        ("queued.min.messages", "20000"),
        ("fetch.queue.backoff.ms", "50"),
        ("enable.auto.commit", "false"),
        ("statistics.interval.ms", "1000"),
    ];

    /// `DEVTEST_PROFILE`'s keys.
    const DEVTEST: Pairs = &[
        ("partition.assignment.strategy", "cooperative-sticky"),
        ("queued.min.messages", "1000"),
        ("fetch.queue.backoff.ms", "50"),
        ("enable.auto.commit", "false"),
        ("reconnect.backoff.ms", "10"),
        ("reconnect.backoff.max.ms", "100"),
        ("log.connection.close", "true"),
        ("statistics.interval.ms", "1000"),
    ];

    /// The explicit consumer fields' defaults.
    const CONSUMER_FIELDS: Pairs = &[
        ("auto.commit.interval.ms", "5000"),
        ("auto.offset.reset", "earliest"),
        ("enable.auto.commit", "false"),
        ("enable.partition.eof", "false"),
        ("heartbeat.interval.ms", "3000"),
        ("max.poll.interval.ms", "300000"),
        ("session.timeout.ms", "45000"),
    ];

    const AUTO_COMMIT: Pairs = &[("enable.auto.commit", "true")];

    /// The default sizing surface's producer map.
    const PRODUCER_SIZING: Pairs = &[
        ("acks", "all"),
        ("batch.size", "131072"),
        ("compression.level", "3"),
        ("compression.type", "zstd"),
        ("enable.idempotence", "true"),
        ("linger.ms", "20"),
        ("max.in.flight.requests.per.connection", "5"),
        ("message.max.bytes", "16777216"),
        ("queue.buffering.max.kbytes", "65536"),
        ("sticky.partitioning.linger.ms", "20"),
    ];

    /// The default sizing surface's consumer map.
    const CONSUMER_SIZING: Pairs = &[
        ("fetch.max.bytes", "52428800"),
        ("fetch.min.bytes", "1048576"),
        ("fetch.wait.max.ms", "50"),
        ("max.partition.fetch.bytes", "1048576"),
    ];

    /// Each profile's own keys, and the map it resolves to as every scalo
    /// client lays it: a consumer profile under the explicit consumer fields
    /// and the sizing surface, a producer profile under the sizing surface. A
    /// producer profile names no batching or codec key, since the sizing
    /// surface sets them all.
    #[test]
    fn every_profile_resolves_under_the_sizing_surface() {
        let map = |pairs: Pairs| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|&(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let consumer = |profile: KafkaProfile, enable_auto_commit: bool| {
            KafkaConfig {
                profile,
                enable_auto_commit,
                ..Default::default()
            }
            .resolved_consumer_settings()
        };
        let producer = |profile: Pairs| {
            let mut resolved = map(profile);
            resolved.extend(KafkaConfig::default().resolved_producer_settings());
            resolved
        };
        let mut low_latency = map(LOW_LATENCY_CONSUMER_DEFAULTS);
        low_latency.extend(KafkaSizingConfig::default().resolved_consumer_map());

        let cases: [(&str, Pairs, Pairs, BTreeMap<String, String>, &[Pairs]); 9] = [
            (
                "PRODUCTION_PROFILE",
                PRODUCTION_PROFILE,
                PRODUCTION,
                consumer(KafkaProfile::Production, false),
                &[CONSUMER_FIELDS, CONSUMER_SIZING],
            ),
            (
                "PRODUCTION_PROFILE under enable_auto_commit",
                PRODUCTION_PROFILE,
                PRODUCTION,
                consumer(KafkaProfile::Production, true),
                &[CONSUMER_FIELDS, AUTO_COMMIT, CONSUMER_SIZING],
            ),
            (
                "DEVTEST_PROFILE",
                DEVTEST_PROFILE,
                DEVTEST,
                consumer(KafkaProfile::DevTest, false),
                &[CONSUMER_FIELDS, CONSUMER_SIZING],
            ),
            (
                "DEVTEST_PROFILE under enable_auto_commit",
                DEVTEST_PROFILE,
                DEVTEST,
                consumer(KafkaProfile::DevTest, true),
                &[CONSUMER_FIELDS, AUTO_COMMIT, CONSUMER_SIZING],
            ),
            (
                "LOW_LATENCY_CONSUMER_DEFAULTS",
                LOW_LATENCY_CONSUMER_DEFAULTS,
                &[
                    ("partition.assignment.strategy", "cooperative-sticky"),
                    ("fetch.wait.max.ms", "10"),
                    ("queued.min.messages", "1000"),
                    ("fetch.queue.backoff.ms", "50"),
                    ("enable.auto.commit", "false"),
                    ("reconnect.backoff.ms", "10"),
                    ("reconnect.backoff.max.ms", "100"),
                    ("statistics.interval.ms", "1000"),
                ],
                low_latency,
                &[CONSUMER_SIZING],
            ),
            (
                "PRODUCER_HIGH_THROUGHPUT",
                PRODUCER_HIGH_THROUGHPUT,
                &[
                    ("socket.nagle.disable", "true"),
                    ("statistics.interval.ms", "1000"),
                ],
                producer(PRODUCER_HIGH_THROUGHPUT),
                &[PRODUCER_SIZING],
            ),
            (
                "PRODUCER_EXACTLY_ONCE",
                PRODUCER_EXACTLY_ONCE,
                &[
                    ("enable.idempotence", "true"),
                    ("acks", "all"),
                    ("max.in.flight.requests.per.connection", "5"),
                    ("socket.nagle.disable", "true"),
                    ("statistics.interval.ms", "1000"),
                ],
                producer(PRODUCER_EXACTLY_ONCE),
                &[PRODUCER_SIZING],
            ),
            (
                "PRODUCER_LOW_LATENCY",
                PRODUCER_LOW_LATENCY,
                &[
                    ("acks", "1"),
                    ("socket.nagle.disable", "true"),
                    ("statistics.interval.ms", "1000"),
                ],
                producer(PRODUCER_LOW_LATENCY),
                &[PRODUCER_SIZING],
            ),
            (
                "PRODUCER_DEVTEST",
                PRODUCER_DEVTEST,
                &[
                    ("acks", "1"),
                    ("socket.nagle.disable", "true"),
                    ("statistics.interval.ms", "1000"),
                ],
                producer(PRODUCER_DEVTEST),
                &[PRODUCER_SIZING],
            ),
        ];

        for (name, profile, own, resolved, layers) in cases {
            assert_eq!(profile.len(), own.len(), "{name} names a key twice");
            assert_eq!(map(profile), map(own), "{name}");

            let mut expected = map(own);
            for &layer in layers {
                expected.extend(map(layer));
            }
            assert_eq!(resolved, expected, "{name} resolved");
        }
    }

    // --- poll cap (max.poll.records is client-side only) ---

    #[test]
    fn poll_cap_override_beats_profile() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            consumer: ConsumerKnobs {
                max_poll_records: Some(500), // override throughput's 2000
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(s.effective_poll_cap(), 500);
    }

    #[test]
    fn poll_cap_absent_falls_back_to_profile() {
        let s = sizing_for_profile(SelfRegulationProfile::Throughput);
        assert_eq!(s.effective_poll_cap(), 2000);
    }

    // --- buffer_memory_bytes KiB conversion ---

    #[test]
    fn buffer_memory_converts_to_kib() {
        let s = KafkaSizingConfig {
            profile: SelfRegulationProfile::Throughput,
            producer: ProducerKnobs {
                buffer_memory_bytes: Some(1_048_576), // exactly 1 MiB
                ..Default::default()
            },
            ..Default::default()
        };
        let map = s.resolved_producer_map();
        assert_eq!(
            map["queue.buffering.max.kbytes"], "1024",
            "1 MiB = 1024 KiB"
        );
    }

    // --- KafkaConfig.sizing field is default-initialised ---

    #[test]
    fn kafka_config_default_has_sizing_field() {
        let cfg = KafkaConfig::default();
        // Default profile is Throughput.
        assert_eq!(cfg.sizing.profile, SelfRegulationProfile::Throughput);
        // Raw maps are empty.
        assert!(cfg.sizing.consumer_librdkafka.is_empty());
        assert!(cfg.sizing.producer_librdkafka.is_empty());
    }

    /// The Kafka sizing profile must serialise as snake_case so the
    /// `self_regulation.profile` cascade key reads identically to the governor
    /// profile (scalo-rs<->scalo-py config-consistency rule). The doc table at the
    /// enum definition uses `low_latency`. This asserts the wire form matches.
    #[test]
    fn sizing_profile_serialises_snake_case() {
        let j = serde_json::to_string(&SelfRegulationProfile::LowLatency).unwrap();
        assert_eq!(j, "\"low_latency\"");
        let j = serde_json::to_string(&SelfRegulationProfile::Throughput).unwrap();
        assert_eq!(j, "\"throughput\"");
        let j = serde_json::to_string(&SelfRegulationProfile::Balanced).unwrap();
        assert_eq!(j, "\"balanced\"");
    }
}
