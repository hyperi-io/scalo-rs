// Project:   scalo
// File:      crates/scalo/src/sub/dlq/config.rs
// Purpose:   DLQ configuration types
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Configuration for the DLQ module.
//!
//! Supports file-based and Kafka-based backends with cascade or fan-out modes.
//!
//! ## Config Cascade Example
//!
//! ```yaml
//! dlq:
//!   mode: cascade
//!   file:
//!     enabled: true
//!     path: /var/spool/scalo/dlq
//!     rotation: hourly
//!     max_age_days: 30               # unset: 30, or none under naming: numbered
//!     compress_rotated: {codec: gzip}
//!   kafka:
//!     enabled: true
//!     routing: per_table
//!     topic_suffix: .dlq
//!     common_topic: errors.dlq     # unset: <service>.dlq
//! ```

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::error::DlqError;

use crate::compression::{Codec, Compression};
#[cfg(feature = "config")]
use crate::config::flat_env::{ApplyFlatEnv, EnvVarDoc, parse_flag};
#[cfg(feature = "config")]
use crate::config::flat_vars::{
    FlatVar, apply_flat_vars, flat_var_docs, parse_named, put, put_some,
};
pub use crate::io::RotationPeriod;
use crate::io::{DEFAULT_SPOOL_ROOT, FileWriteOptions, FileWriterConfig};

/// How backends are used when multiple are enabled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DlqMode {
    /// Try backends in order. Stop on first success.
    /// Default order: Kafka first, file fallback.
    #[default]
    Cascade,

    /// Write every batch to all enabled backends. The write succeeds once each
    /// entry of the batch is in at least one of them.
    FanOut,

    /// File backend only (no Kafka dependency).
    FileOnly,

    /// Kafka backend only.
    KafkaOnly,
}

/// The most Kafka is given of a payload while
/// [`DlqConfig::max_payload_bytes`] is unset, 512 KiB. Base64 grows it to 699,052 bytes, under Kafka's and librdkafka's default `message.max.bytes`
/// (1,048,588 and 1,000,000) with room for the envelope.
pub const DEFAULT_MAX_PAYLOAD_BYTES: usize = 512 * 1024;

/// The default [`DlqConfig::max_queued_bytes`], 64 MiB.
pub const DEFAULT_MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;

/// Top-level DLQ configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct DlqConfig {
    /// Whether DLQ is enabled.
    pub enabled: bool,

    /// Backend routing mode.
    pub mode: DlqMode,

    /// Bounded mpsc capacity. When the queue is full, `try_send` returns
    /// `QueueFull` (overflow=Drop). Sized for failure-burst tolerance.
    /// Default 10_000. 0 counts as 1.
    pub queue_capacity: usize,

    /// Bytes of entries that wait in the queue or in a write, each rounded up
    /// to 1 KiB. Past it the queue is full, as at `queue_capacity`. An entry
    /// larger than the limit waits for an empty queue. 0 is no limit. Default
    /// [`DEFAULT_MAX_QUEUED_BYTES`].
    pub max_queued_bytes: usize,

    /// Drain coalesces up to this many entries into one backend write.
    /// Default 256.
    pub batch_size: usize,

    /// Flush a partial batch after this duration, even if not full.
    /// Default 100 ms. 0 counts as 1.
    pub flush_interval_ms: u64,

    /// Bytes an entry's payload and copied header values keep together, on
    /// every backend: a longer payload is cut and the entry marked `truncated`
    /// with its original length, and a header value that does not fit is left
    /// out. Unset, the default, cuts only what Kafka is given, to
    /// [`DEFAULT_MAX_PAYLOAD_BYTES`] or to fit a lower `message.max.bytes`, and
    /// a file or HTTP backend gets the whole entry. `null` in a config file
    /// cuts nothing, as `Some(usize::MAX)` does.
    #[serde(
        deserialize_with = "null_is_no_cap",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_payload_bytes: Option<usize>,

    /// File backend configuration.
    pub file: FileDlqConfig,

    /// Kafka backend configuration.
    #[cfg(feature = "dlq-kafka")]
    pub kafka: KafkaDlqConfig,

    /// HTTP backend configuration.
    #[cfg(feature = "dlq-http")]
    pub http: super::http::HttpDlqConfig,
}

fn null_is_no_cap<'de, D>(from: D) -> Result<Option<usize>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let max: Option<usize> = Option::deserialize(from)?;
    Ok(Some(max.unwrap_or(usize::MAX)))
}

impl Default for DlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            mode: DlqMode::default(),
            queue_capacity: 10_000,
            max_queued_bytes: DEFAULT_MAX_QUEUED_BYTES,
            batch_size: 256,
            flush_interval_ms: 100,
            max_payload_bytes: None,
            file: FileDlqConfig::default(),
            #[cfg(feature = "dlq-kafka")]
            kafka: KafkaDlqConfig::default(),
            #[cfg(feature = "dlq-http")]
            http: super::http::HttpDlqConfig::default(),
        }
    }
}

impl DlqConfig {
    /// Check that an enabled DLQ has a backend to write to: one this build
    /// compiles in, that the mode uses, that is switched on and whose own
    /// settings let it start. Call it once env overrides are applied, so
    /// `config-check` reports it.
    ///
    /// A backend that passes here can still fail to start, on a missing broker
    /// config or a read-only path.
    ///
    /// # Errors
    ///
    /// [`DlqError::NoBackend`], naming the mode and what leaves it with none.
    pub fn validate(&self) -> Result<(), DlqError> {
        // HTTP serves every mode.
        let backends = [
            self.uses_file().then(|| {
                let file = self.file.to_writer_config().check();
                file.map_err(|e| format!("file: {e}"))
            }),
            #[cfg(feature = "dlq-kafka")]
            self.uses_kafka().then_some(Ok(())),
            #[cfg(feature = "dlq-http")]
            self.http.enabled.then(|| self.http.check()),
        ];
        let used: Vec<Result<(), String>> = backends.into_iter().flatten().collect();
        if !self.enabled || used.iter().any(Result::is_ok) {
            return Ok(());
        }
        let has_kafka = cfg!(feature = "dlq-kafka");
        let (mode, none_on) = match self.mode {
            DlqMode::KafkaOnly if has_kafka => ("kafka_only", "`kafka.enabled` is false"),
            DlqMode::KafkaOnly => ("kafka_only", NO_KAFKA),
            DlqMode::FileOnly => ("file_only", "`file.enabled` is false"),
            DlqMode::Cascade => ("cascade", ALL_OFF),
            DlqMode::FanOut => ("fan_out", ALL_OFF),
        };
        let refused: Vec<String> = used.into_iter().filter_map(Result::err).collect();
        let reason = if refused.is_empty() {
            none_on.to_string()
        } else {
            refused.join(", and ")
        };
        Err(DlqError::NoBackend { mode, reason })
    }

    /// Whether files are the only backend this config can start.
    pub(super) fn uses_files_alone(&self) -> bool {
        #[cfg(feature = "dlq-kafka")]
        if self.uses_kafka() {
            return false;
        }
        #[cfg(feature = "dlq-http")]
        if self.http.enabled {
            return false;
        }
        self.uses_file()
    }

    /// Whether the mode uses the Kafka backend and it is switched on.
    #[cfg(feature = "dlq-kafka")]
    pub(super) fn uses_kafka(&self) -> bool {
        self.kafka.enabled && self.mode != DlqMode::FileOnly
    }

    /// Whether the mode uses the file backend and it is switched on.
    pub(super) fn uses_file(&self) -> bool {
        self.file.enabled && self.mode != DlqMode::KafkaOnly
    }
}

const NO_KAFKA: &str = "this build has no Kafka backend (cargo feature `dlq-kafka`)";

const ALL_OFF: &str = if cfg!(feature = "dlq-kafka") {
    "`file.enabled` and `kafka.enabled` are false"
} else {
    "`file.enabled` is false, and this build has no Kafka backend (cargo feature `dlq-kafka`)"
};

/// The flat env vars of [`DlqConfig`], each named after its field path with
/// the dots as underscores. The file's `compress_rotated`, `file_mode` and
/// `dir_mode` and the HTTP backend's `tls` are not here: set them in the
/// cascade.
#[cfg(feature = "config")]
const FLAT_ENV: &[FlatVar<DlqConfig>] = &[
    FlatVar::new("ENABLED", &[], "enabled", "bool", |c, v| {
        put(&mut c.enabled, parse_flag(v))
    }),
    FlatVar::new("MODE", &[], "mode", "string", |c, v| {
        put(&mut c.mode, parse_named(v))
    }),
    FlatVar::new("QUEUE_CAPACITY", &[], "queue_capacity", "usize", |c, v| {
        put(&mut c.queue_capacity, v.parse().ok())
    }),
    FlatVar::new(
        "MAX_QUEUED_BYTES",
        &[],
        "max_queued_bytes",
        "usize",
        |c, v| put(&mut c.max_queued_bytes, v.parse().ok()),
    ),
    FlatVar::new("BATCH_SIZE", &[], "batch_size", "usize", |c, v| {
        put(&mut c.batch_size, v.parse().ok())
    }),
    FlatVar::new(
        "FLUSH_INTERVAL_MS",
        &[],
        "flush_interval_ms",
        "u64",
        |c, v| put(&mut c.flush_interval_ms, v.parse().ok()),
    ),
    FlatVar::new(
        "MAX_PAYLOAD_BYTES",
        &[],
        "max_payload_bytes",
        "usize",
        |c, v| put_some(&mut c.max_payload_bytes, v.parse().ok()),
    ),
    FlatVar::new("FILE_ENABLED", &[], "file.enabled", "bool", |c, v| {
        put(&mut c.file.enabled, parse_flag(v))
    }),
    FlatVar::new("FILE_PATH", &[], "file.path", "path", |c, v| {
        put(&mut c.file.path, Some(PathBuf::from(v)))
    }),
    FlatVar::new("FILE_ROTATION", &[], "file.rotation", "string", |c, v| {
        put(&mut c.file.rotation, parse_named(v))
    }),
    FlatVar::new(
        "FILE_MAX_AGE_DAYS",
        &[],
        "file.max_age_days",
        "u32",
        |c, v| put_some(&mut c.file.max_age_days, v.parse().ok()),
    ),
    FlatVar::new("FILE_MAX_BYTES", &[], "file.max_bytes", "u64", |c, v| {
        put_some(&mut c.file.write.max_bytes, v.parse().ok())
    }),
    FlatVar::new("FILE_MAX_FILES", &[], "file.max_files", "u32", |c, v| {
        put_some(&mut c.file.write.max_files, v.parse().ok())
    }),
    FlatVar::new(
        "FILE_MAX_TOTAL_BYTES",
        &[],
        "file.max_total_bytes",
        "u64",
        |c, v| put_some(&mut c.file.write.max_total_bytes, v.parse().ok()),
    ),
    FlatVar::new("FILE_NAMING", &[], "file.naming", "string", |c, v| {
        put(&mut c.file.write.naming, parse_named(v))
    }),
    FlatVar::new("FILE_DURABLE", &[], "file.durable", "bool", |c, v| {
        put(&mut c.file.write.durable, parse_flag(v))
    }),
    #[cfg(feature = "dlq-kafka")]
    FlatVar::new("KAFKA_ENABLED", &[], "kafka.enabled", "bool", |c, v| {
        put(&mut c.kafka.enabled, parse_flag(v))
    }),
    #[cfg(feature = "dlq-kafka")]
    FlatVar::new("KAFKA_ROUTING", &[], "kafka.routing", "string", |c, v| {
        put(&mut c.kafka.routing, parse_named(v))
    }),
    #[cfg(feature = "dlq-kafka")]
    FlatVar::new(
        "KAFKA_TOPIC_SUFFIX",
        &[],
        "kafka.topic_suffix",
        "string",
        |c, v| put(&mut c.kafka.topic_suffix, Some(v.to_string())),
    ),
    #[cfg(feature = "dlq-kafka")]
    FlatVar::new(
        "KAFKA_COMMON_TOPIC",
        &[],
        "kafka.common_topic",
        "string",
        |c, v| put_some(&mut c.kafka.common_topic, Some(v.to_string())),
    ),
    #[cfg(feature = "dlq-kafka")]
    FlatVar::new(
        "KAFKA_SEND_TIMEOUT_MS",
        &[],
        "kafka.send_timeout_ms",
        "u64",
        |c, v| put(&mut c.kafka.send_timeout_ms, v.parse().ok()),
    ),
    #[cfg(feature = "dlq-http")]
    FlatVar::new("HTTP_ENABLED", &[], "http.enabled", "bool", |c, v| {
        put(&mut c.http.enabled, parse_flag(v))
    }),
    #[cfg(feature = "dlq-http")]
    FlatVar::new("HTTP_ENDPOINT", &[], "http.endpoint", "string", |c, v| {
        put(&mut c.http.endpoint, Some(v.to_string()))
    }),
    #[cfg(feature = "dlq-http")]
    FlatVar::new(
        "HTTP_TIMEOUT_SECS",
        &[],
        "http.timeout_secs",
        "u64",
        |c, v| put(&mut c.http.timeout_secs, v.parse().ok()),
    ),
];

/// Layer flat env vars over a loaded config: an app calls
/// `self.dlq.apply_flat_env("APP_DLQ")` from its `ApplyFlatEnv` impl. A var
/// that is unset or empty leaves its field alone. An enum takes its snake-case
/// name, such as `fan_out`.
#[cfg(feature = "config")]
impl ApplyFlatEnv for DlqConfig {
    fn apply_flat_env(&mut self, prefix: &str) {
        apply_flat_vars(self, prefix, None, FLAT_ENV);
    }

    fn env_var_docs(prefix: &str) -> Vec<EnvVarDoc> {
        flat_var_docs(prefix, FLAT_ENV)
    }
}

/// File-based DLQ configuration.
///
/// Writes NDJSON files with automatic rotation and cleanup.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct FileDlqConfig {
    /// Enable the file backend.
    pub enabled: bool,

    /// Base directory for DLQ files.
    /// Service name is appended as a subdirectory. Default `/var/spool/scalo/dlq`.
    pub path: PathBuf,

    /// File rotation period.
    pub rotation: RotationPeriod,

    /// Delete rotated files older than this many days, at each rotation.
    /// Unset: 30, or no age limit under `naming: numbered`, which refuses a
    /// set value since its names carry no date.
    pub max_age_days: Option<u32>,

    /// Codec for rotated files past the six newest: `none`, `gzip` or `zstd`.
    /// Default gzip.
    #[cfg_attr(
        feature = "config-schema",
        schemars(schema_with = "crate::io::compress_rotated_schema")
    )]
    pub compress_rotated: Compression,

    /// Size rotation, retention by count and by size, `durable` and file modes.
    /// With `max_total_bytes` unset the files take 1 GiB in all, or twice
    /// `max_bytes` where that is more. Set both `max_bytes` and `max_files` and
    /// those are the limit.
    #[serde(flatten)]
    pub write: FileWriteOptions,
}

impl Default for FileDlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            path: PathBuf::from(DEFAULT_SPOOL_ROOT).join("dlq"),
            rotation: RotationPeriod::default(),
            max_age_days: None,
            compress_rotated: Compression::new(Codec::Gzip),
            write: FileWriteOptions::default(),
        }
    }
}

/// The age limit of a stamped file DLQ with `max_age_days` unset.
const DEFAULT_MAX_AGE_DAYS: u32 = 30;

/// What a file DLQ's files take together when no limit bounds them.
const DEFAULT_MAX_TOTAL_BYTES: u64 = 1024 * 1024 * 1024;

impl FileDlqConfig {
    /// Convert to the shared `FileWriterConfig` for use with `NdjsonWriter`.
    #[must_use]
    pub fn to_writer_config(&self) -> FileWriterConfig {
        let mut write = self.write.private_by_default();
        let is_bounded = write.max_bytes.is_some() && write.max_files.is_some();
        if write.max_total_bytes.is_none() && !is_bounded {
            let twice = write.max_bytes.unwrap_or(0).checked_mul(2);
            write.max_total_bytes = twice.map(|twice| DEFAULT_MAX_TOTAL_BYTES.max(twice));
        }
        FileWriterConfig {
            path: self.path.clone(),
            rotation: self.rotation,
            max_age_days: crate::io::age_limit(
                self.max_age_days,
                DEFAULT_MAX_AGE_DAYS,
                self.write.naming,
            ),
            compress_rotated: self.compress_rotated,
            write,
        }
    }
}

/// Kafka-based DLQ configuration.
#[cfg(feature = "dlq-kafka")]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct KafkaDlqConfig {
    /// Enable the Kafka backend.
    pub enabled: bool,

    /// Topic routing strategy.
    pub routing: DlqRouting,

    /// Suffix appended to destination for per-table routing.
    pub topic_suffix: String,

    /// Common topic when routing is `Common` or destination is unknown. Unset
    /// by default, which names it after the service the DLQ is spawned for:
    /// `<service>.dlq`, like the per-table `<destination>.dlq`, or `dlq` when
    /// the service has no name. A value that is set is used as it is.
    pub common_topic: Option<String>,

    /// How long a `flush` or the shutdown waits for the broker to ack the
    /// entries queued to Kafka, in milliseconds. Entries still unacked then
    /// are purged and counted as dropped. The purge adds a wait of up to 5 s
    /// for the purged entries' delivery reports, so `0` skips the ack wait
    /// but not that one. Entries rejected in a shared batch are sent again
    /// with a second wait as long. Default 5000.
    pub send_timeout_ms: u64,
}

#[cfg(feature = "dlq-kafka")]
impl Default for KafkaDlqConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            routing: DlqRouting::default(),
            topic_suffix: ".dlq".to_string(),
            common_topic: None,
            send_timeout_ms: 5000,
        }
    }
}

#[cfg(feature = "dlq-kafka")]
impl KafkaDlqConfig {
    /// The common topic in force for a DLQ spawned for `service_name`: the
    /// configured [`common_topic`](Self::common_topic) when it is set, else
    /// `<service_name>.dlq`, else `dlq` when the service has no name.
    #[must_use]
    pub fn resolved_common_topic(&self, service_name: &str) -> String {
        if let Some(topic) = &self.common_topic {
            return topic.clone();
        }
        let service_name = service_name.trim();
        if service_name.is_empty() {
            "dlq".to_string()
        } else {
            format!("{service_name}.dlq")
        }
    }
}

/// Kafka DLQ topic routing strategy.
#[cfg(feature = "dlq-kafka")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "snake_case")]
pub enum DlqRouting {
    /// Route to topic matching destination with suffix.
    /// e.g. "acme.auth" -> "acme.auth.dlq"
    #[default]
    PerTable,

    /// Route all failures to a single common topic.
    Common,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_config_defaults() {
        let config = DlqConfig::default();
        assert!(config.enabled);
        assert_eq!(config.mode, DlqMode::Cascade);
        assert!(config.file.enabled);
        assert_eq!(config.file.path, PathBuf::from("/var/spool/scalo/dlq"));
        assert_eq!(config.file.max_age_days, None);
        assert_eq!(config.file.to_writer_config().max_age_days, 30);
        assert_eq!(config.file.compress_rotated, Compression::new(Codec::Gzip));
        assert_eq!(config.file.rotation, RotationPeriod::Hourly);
    }

    /// An enabled DLQ needs a backend this build has, and the error says why the
    /// mode has none.
    #[test]
    fn an_enabled_dlq_with_no_backend_is_rejected() {
        let kafka = cfg!(feature = "dlq-kafka");
        let needs_kafka = if kafka { None } else { Some("`dlq-kafka`") };
        let kafka_off = needs_kafka.or(Some("`kafka.enabled`"));
        // (enabled, mode, file on, kafka on, what the error names)
        let rows = [
            (true, "cascade", true, true, None),
            (true, "cascade", false, true, needs_kafka),
            (true, "cascade", false, false, Some("`file.enabled`")),
            (true, "fan_out", false, false, Some("`file.enabled`")),
            (true, "file_only", true, false, None),
            (true, "file_only", false, true, Some("`file.enabled`")),
            (true, "kafka_only", true, true, needs_kafka),
            (true, "kafka_only", true, false, kafka_off),
            (false, "kafka_only", false, false, None),
        ];
        for (enabled, mode, file_on, kafka_on, want) in rows {
            let written = serde_json::json!({
                "enabled": enabled,
                "mode": mode,
                "file": { "enabled": file_on },
                "kafka": { "enabled": kafka_on },
            });
            let config: DlqConfig = serde_json::from_value(written.clone()).expect("load");
            let found = config.validate().err().map(|e| e.to_string());
            match want {
                None => assert_eq!(found, None, "{written}"),
                Some(part) => {
                    let found = found.unwrap_or_else(|| panic!("accepted {written}"));
                    assert!(found.contains(mode) && found.contains(part), "{found}");
                }
            }
        }
    }

    /// A file backend whose settings refuse to start is no backend, unless
    /// Kafka stands beside it.
    #[test]
    fn a_backend_its_own_settings_stop_does_not_count() {
        let mut config = DlqConfig {
            mode: DlqMode::FileOnly,
            ..DlqConfig::default()
        };
        config.file.write.naming = crate::io::RotatedNaming::Numbered;
        let refused = config.validate().expect_err("numbered with gzip");
        assert!(
            refused.to_string().contains("compress_rotated"),
            "{refused}"
        );
        config.mode = DlqMode::Cascade;
        assert_eq!(config.validate().is_ok(), cfg!(feature = "dlq-kafka"));
        config.file.compress_rotated = Compression::NONE;
        config.mode = DlqMode::FileOnly;
        assert!(config.validate().is_ok());
    }

    #[cfg(feature = "dlq-http")]
    #[test]
    fn an_http_backend_with_an_endpoint_serves_every_mode() {
        let mut config = DlqConfig {
            mode: DlqMode::FileOnly,
            ..DlqConfig::default()
        };
        config.file.enabled = false;
        assert!(config.validate().is_err());
        config.http.enabled = true;
        let refused = config.validate().expect_err("no endpoint");
        assert!(
            refused.to_string().contains("endpoint is empty"),
            "{refused}"
        );
        config.http.endpoint = "http://localhost:1/dlq".into();
        assert!(config.validate().is_ok());
    }

    #[cfg(feature = "dlq-kafka")]
    #[test]
    fn test_kafka_common_topic_defaults_to_the_service_name() {
        let config = KafkaDlqConfig::default();
        assert_eq!(config.common_topic, None);
        assert_eq!(config.topic_suffix, ".dlq");
        assert_eq!(config.resolved_common_topic("loader"), "loader.dlq");
        assert_eq!(config.resolved_common_topic(" loader "), "loader.dlq");
        assert_eq!(config.resolved_common_topic(""), "dlq");
    }

    /// A set topic is used as it is -- the empty string included, which a
    /// caller that routes per destination passes through unchanged.
    #[cfg(feature = "dlq-kafka")]
    #[test]
    fn test_kafka_common_topic_set_is_taken_as_is() {
        for set in ["acme_loader_dlq", ""] {
            let config = KafkaDlqConfig {
                common_topic: Some(set.into()),
                ..KafkaDlqConfig::default()
            };
            assert_eq!(config.resolved_common_topic("loader"), set);
            assert_eq!(config.resolved_common_topic(""), set);
        }
    }

    /// A config that names a topic loads it, and one that leaves it out loads unset.
    #[cfg(feature = "dlq-kafka")]
    #[test]
    fn test_kafka_common_topic_serde() {
        let set: KafkaDlqConfig =
            serde_json::from_str(r#"{ "common_topic": "acme.dlq" }"#).expect("deserialise");
        assert_eq!(set.common_topic.as_deref(), Some("acme.dlq"));
        let unset: KafkaDlqConfig = serde_json::from_str("{}").expect("deserialise");
        assert_eq!(unset.common_topic, None);
    }

    #[test]
    fn test_config_serde_roundtrip() {
        let config = DlqConfig {
            mode: DlqMode::FanOut,
            file: FileDlqConfig {
                enabled: true,
                path: "/tmp/test-dlq".into(),
                rotation: RotationPeriod::Daily,
                max_age_days: Some(7),
                compress_rotated: crate::compression::Compression::NONE,
                write: crate::io::FileWriteOptions {
                    max_bytes: Some(1 << 20),
                    max_files: Some(4),
                    durable: true,
                    ..crate::io::FileWriteOptions::default()
                },
            },
            queue_capacity: 50_000,
            batch_size: 128,
            flush_interval_ms: 250,
            ..DlqConfig::default()
        };
        let json = serde_json::to_string(&config).expect("serialise");
        let parsed: DlqConfig = serde_json::from_str(&json).expect("deserialise");
        assert_eq!(parsed.mode, DlqMode::FanOut);
        assert_eq!(parsed.file.rotation, RotationPeriod::Daily);
        assert_eq!(parsed.file.max_age_days, Some(7));
        assert_eq!(parsed.file.write, config.file.write);
        assert!(
            json.contains(r#""max_files":4"#),
            "the write keys sit in `file`: {json}"
        );
        assert_eq!(parsed.queue_capacity, 50_000);
        assert_eq!(parsed.batch_size, 128);
        assert_eq!(parsed.flush_interval_ms, 250);
    }

    /// Unset, `max_age_days` is 30 under `stamped` and no limit under
    /// `numbered`, so a numbered DLQ opens. A set value is kept, and numbered
    /// refuses it. A config that sets the key still loads.
    #[test]
    fn numbered_naming_opens_with_no_age_limit() {
        use crate::io::NdjsonWriter;
        use crate::io::RotatedNaming::{Numbered, Stamped};

        let dir = tempfile::tempdir().expect("tempdir");
        let file = |naming, max_age_days| FileDlqConfig {
            path: dir.path().to_path_buf(),
            max_age_days,
            compress_rotated: Compression::NONE,
            write: FileWriteOptions {
                naming,
                ..FileWriteOptions::default()
            },
            ..FileDlqConfig::default()
        };
        // (case, config, the writer's age limit with u32::MAX for none, opens)
        let cases = [
            ("stamped-unset", file(Stamped, None), 30, true),
            ("stamped-set", file(Stamped, Some(5)), 5, true),
            ("numbered-unset", file(Numbered, None), u32::MAX, true),
            ("numbered-set", file(Numbered, Some(5)), 5, false),
        ];
        for (case, config, age, opens) in cases {
            let writer = config.to_writer_config();
            assert_eq!(writer.max_age_days, age, "{case}");
            let opened = NdjsonWriter::new(&writer, case, "dlq.ndjson", "dlq");
            assert_eq!(opened.is_ok(), opens, "{case}");
        }
        for (json, want) in [
            (r#"{"max_age_days":30}"#, Some(30)),
            ("{}", None),
            (r#"{"max_age_days":null}"#, None),
        ] {
            let parsed: FileDlqConfig = serde_json::from_str(json).expect("deserialise");
            assert_eq!(parsed.max_age_days, want, "{json}");
        }
    }

    /// The files take 1 GiB in all unless the operator bounds them otherwise,
    /// and a `max_bytes` of theirs always fits.
    #[test]
    fn the_file_dlq_is_bounded_by_default() {
        const GIB: u64 = 1 << 30;
        // (max_bytes, max_files, max_total_bytes, the writer's total and size)
        for (max_bytes, max_files, total, want) in [
            (None, None, None, (Some(GIB), Some(GIB / 8))),
            (None, Some(5), None, (Some(GIB), Some(GIB / 8))),
            (Some(10), None, None, (Some(GIB), Some(10))),
            (Some(GIB), None, None, (Some(2 * GIB), Some(GIB))),
            (Some(10), Some(5), None, (None, Some(10))),
            (None, None, Some(800), (Some(800), Some(100))),
            (None, None, Some(0), (None, None)),
        ] {
            let config = FileDlqConfig {
                write: FileWriteOptions {
                    max_bytes,
                    max_files,
                    max_total_bytes: total,
                    ..FileWriteOptions::default()
                },
                ..FileDlqConfig::default()
            };
            let writer = config.to_writer_config();
            assert_eq!(writer.check(), Ok(()));
            let got = (writer.write.total(), writer.write.rotates_at());
            assert_eq!(got, want, "{max_bytes:?} {max_files:?} {total:?}");
        }
    }

    /// `docs/pipeline/dlq.md` documents this default in its config example.
    #[cfg(feature = "dlq-kafka")]
    #[test]
    fn test_kafka_send_timeout_defaults_to_the_documented_5000_ms() {
        assert_eq!(KafkaDlqConfig::default().send_timeout_ms, 5000);
    }

    #[test]
    fn test_dlq_mode_serde() {
        let json = r#""cascade""#;
        let mode: DlqMode = serde_json::from_str(json).expect("deserialise");
        assert_eq!(mode, DlqMode::Cascade);

        let json = r#""fan_out""#;
        let mode: DlqMode = serde_json::from_str(json).expect("deserialise");
        assert_eq!(mode, DlqMode::FanOut);
    }

    /// An unset `max_payload_bytes` stays unset through a round trip, and `null`
    /// is no cap.
    #[test]
    fn a_null_payload_cap_is_no_cap() {
        let unset = serde_json::to_string(&DlqConfig::default()).expect("serialise");
        for (json, want) in [
            (unset.as_str(), None),
            (r#"{"max_payload_bytes":null}"#, Some(usize::MAX)),
            (r#"{"max_payload_bytes":9}"#, Some(9)),
        ] {
            let config: DlqConfig = serde_json::from_str(json).expect("a config");
            assert_eq!(config.max_payload_bytes, want, "{json}");
        }
    }

    /// Each flat env var sets its field, in the order `env_var_docs` lists them.
    #[cfg(feature = "config")]
    #[test]
    fn dlq_flat_env_sets_each_documented_field() {
        type Check = fn(&DlqConfig) -> bool;
        // (suffix, value, whether the field now holds it)
        let cases: &[(&str, &str, Check)] = &[
            ("ENABLED", "false", |c| !c.enabled),
            ("MODE", "fan_out", |c| c.mode == DlqMode::FanOut),
            ("QUEUE_CAPACITY", "7", |c| c.queue_capacity == 7),
            ("MAX_QUEUED_BYTES", "0", |c| c.max_queued_bytes == 0),
            ("BATCH_SIZE", "8", |c| c.batch_size == 8),
            ("FLUSH_INTERVAL_MS", "9", |c| c.flush_interval_ms == 9),
            ("MAX_PAYLOAD_BYTES", "1024", |c| {
                c.max_payload_bytes == Some(1024)
            }),
            ("FILE_ENABLED", "no", |c| !c.file.enabled),
            ("FILE_PATH", "/var/dlq", |c| {
                c.file.path.to_str() == Some("/var/dlq")
            }),
            ("FILE_ROTATION", "Daily", |c| {
                c.file.rotation == RotationPeriod::Daily
            }),
            ("FILE_MAX_AGE_DAYS", "3", |c| c.file.max_age_days == Some(3)),
            ("FILE_MAX_BYTES", "1048576", |c| {
                c.file.write.max_bytes == Some(1_048_576)
            }),
            ("FILE_MAX_FILES", "4", |c| c.file.write.max_files == Some(4)),
            ("FILE_MAX_TOTAL_BYTES", "0", |c| {
                c.file.write.max_total_bytes == Some(0)
            }),
            ("FILE_NAMING", "numbered", |c| {
                c.file.write.naming == crate::io::RotatedNaming::Numbered
            }),
            ("FILE_DURABLE", "true", |c| c.file.write.durable),
            #[cfg(feature = "dlq-kafka")]
            ("KAFKA_ENABLED", "0", |c| !c.kafka.enabled),
            #[cfg(feature = "dlq-kafka")]
            ("KAFKA_ROUTING", "common", |c| {
                c.kafka.routing == DlqRouting::Common
            }),
            #[cfg(feature = "dlq-kafka")]
            ("KAFKA_TOPIC_SUFFIX", "-dead", |c| {
                c.kafka.topic_suffix == "-dead"
            }),
            #[cfg(feature = "dlq-kafka")]
            ("KAFKA_COMMON_TOPIC", "errors.dlq", |c| {
                c.kafka.common_topic.as_deref() == Some("errors.dlq")
            }),
            #[cfg(feature = "dlq-kafka")]
            ("KAFKA_SEND_TIMEOUT_MS", "250", |c| {
                c.kafka.send_timeout_ms == 250
            }),
            #[cfg(feature = "dlq-http")]
            ("HTTP_ENABLED", "yes", |c| c.http.enabled),
            #[cfg(feature = "dlq-http")]
            ("HTTP_ENDPOINT", "https://dlq.example/in", |c| {
                c.http.endpoint == "https://dlq.example/in"
            }),
            #[cfg(feature = "dlq-http")]
            ("HTTP_TIMEOUT_SECS", "12", |c| c.http.timeout_secs == 12),
        ];
        for &(suffix, value, holds) in cases {
            let name = format!("FLATDLQ_{suffix}");
            temp_env::with_var(&name, Some(value), || {
                let mut config = DlqConfig::default();
                config.apply_flat_env("FLATDLQ");
                assert!(holds(&config), "{name}={value}");
            });
        }

        let documented: Vec<String> = DlqConfig::env_var_docs("FLATDLQ")
            .into_iter()
            .map(|doc| doc.name)
            .collect();
        let tested: Vec<String> = cases
            .iter()
            .map(|(suffix, _, _)| format!("FLATDLQ_{suffix}"))
            .collect();
        assert_eq!(
            documented, tested,
            "a var is documented or tested but not both"
        );
    }

    /// A var that is unset, empty or doesn't parse leaves what the cascade loaded.
    #[cfg(feature = "config")]
    #[test]
    fn dlq_flat_env_leaves_the_cascade_value() {
        let loaded = DlqConfig {
            enabled: false,
            mode: DlqMode::FileOnly,
            queue_capacity: 11,
            max_payload_bytes: Some(7),
            file: FileDlqConfig {
                path: "/from/cascade".into(),
                max_age_days: Some(5),
                ..FileDlqConfig::default()
            },
            ..DlqConfig::default()
        };
        let all: Vec<String> = DlqConfig::env_var_docs("FLATDLQ")
            .into_iter()
            .map(|doc| doc.name)
            .collect();
        let parsed: Vec<String> = [
            "FLATDLQ_ENABLED",
            "FLATDLQ_MODE",
            "FLATDLQ_QUEUE_CAPACITY",
            "FLATDLQ_MAX_QUEUED_BYTES",
            "FLATDLQ_MAX_PAYLOAD_BYTES",
            "FLATDLQ_FILE_ROTATION",
            "FLATDLQ_FILE_MAX_AGE_DAYS",
            "FLATDLQ_FILE_NAMING",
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
                config.apply_flat_env("FLATDLQ");
                assert_eq!(
                    serde_json::to_value(&config).unwrap(),
                    serde_json::to_value(&loaded).unwrap(),
                    "{case}"
                );
            });
        }
    }
}
