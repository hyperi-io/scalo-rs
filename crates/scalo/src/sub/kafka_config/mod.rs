// Project:   scalo
// File:      crates/scalo/src/sub/kafka_config/mod.rs
// Purpose:   Shared Kafka librdkafka defaults, profiles, and file config loader
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Shared Kafka librdkafka configuration profiles, merge helper, and file loader.
//!
//! This module is always available (no feature gate). The core profile constants
//! and merge helper have zero external dependencies. File loading supports
//! `.properties` without any feature gate. YAML needs the `yaml` feature (on
//! with `config`, `directory-config` or `deployment`) and JSON the `config`
//! feature.
//!
//! The profiles are defined here only. `transport::kafka` re-exports them,
//! with `CONSUMER_PRODUCTION`, `CONSUMER_DEVTEST`, `CONSUMER_LOW_LATENCY` and
//! `PRODUCER_PRODUCTION` named `PRODUCTION_PROFILE`, `DEVTEST_PROFILE`,
//! `LOW_LATENCY_CONSUMER_DEFAULTS` and `PRODUCER_HIGH_THROUGHPUT` there.
//!
//! ## Loading from Config Git Directory
//!
//! Services store librdkafka settings in their config git directory and load
//! them with [`config_from_file`]:
//!
//! ```rust,ignore
//! use scalo::kafka_config::{config_from_file, merge_with_overrides, CONSUMER_PRODUCTION};
//!
//! let overrides = config_from_file("/config/kafka.properties")?;
//! let rdkafka_config = merge_with_overrides(CONSUMER_PRODUCTION, &overrides);
//! ```

use std::collections::HashMap;
use std::path::Path;

use thiserror::Error;

// ============================================================================
// Error Type
// ============================================================================

/// Error loading librdkafka configuration from a file.
#[derive(Debug, Error)]
pub enum KafkaConfigError {
    /// File does not exist.
    #[error("kafka config file not found: {path}")]
    FileNotFound { path: std::path::PathBuf },

    /// File extension is not supported (or feature is not enabled).
    #[error("unsupported kafka config format: {ext}. Supported: .properties, .yaml, .yml, .json")]
    UnsupportedFormat { ext: String },

    /// File content could not be parsed.
    #[error("parse error in {path}: {message}")]
    ParseError { path: String, message: String },

    /// I/O error reading the file.
    #[error("io error reading kafka config: {0}")]
    Io(#[from] std::io::Error),
}

/// Result type for kafka config file operations.
pub type KafkaConfigResult<T> = Result<T, KafkaConfigError>;

// ============================================================================
// File Loading
// ============================================================================

/// Load librdkafka configuration from a file in the config git directory.
///
/// Detects format from file extension:
///
/// | Extension | Format | Requires |
/// |-----------|--------|---------|
/// | `.properties` | Java-style `key=value` | nothing (always available) |
/// | `.yaml`, `.yml` | YAML flat mapping | `yaml` feature |
/// | `.json` | JSON object | `config` feature |
///
/// Every YAML value reads as its text, numbers and booleans included. A null
/// value (`retries:`) is an error.
///
/// The returned map passes directly to [`merge_with_overrides`] or as
/// `librdkafka_overrides` in `KafkaConfig`.
///
/// # Errors
///
/// Returns [`KafkaConfigError`] if the file is missing, the format is
/// unsupported, or parsing fails.
pub fn config_from_file(path: impl AsRef<Path>) -> KafkaConfigResult<HashMap<String, String>> {
    let path = path.as_ref();

    let content = std::fs::read_to_string(path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            KafkaConfigError::FileNotFound {
                path: path.to_path_buf(),
            }
        } else {
            KafkaConfigError::Io(e)
        }
    })?;

    let ext = path
        .extension()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_lowercase();

    let path_str = path.display().to_string();

    match ext.as_str() {
        "properties" => Ok(config_from_properties_str(&content)),
        "yaml" | "yml" => parse_yaml(&content, path_str),
        "json" => parse_json(&content, path_str),
        other => Err(KafkaConfigError::UnsupportedFormat {
            ext: other.to_string(),
        }),
    }
}

/// Parse Java-style `.properties` content into a librdkafka config map.
///
/// Handles:
/// - `key=value` pairs (splits on first `=` only, so values may contain `=`)
/// - `#` and `!` comments
/// - Empty lines and surrounding whitespace
///
/// Always available with no feature gate.
#[must_use]
pub fn config_from_properties_str(content: &str) -> HashMap<String, String> {
    let mut config = HashMap::new();

    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with('!') {
            continue;
        }
        if let Some((key, value)) = line.split_once('=') {
            config.insert(key.trim().to_string(), value.trim().to_string());
        }
    }

    config
}

fn parse_yaml(content: &str, path: String) -> KafkaConfigResult<HashMap<String, String>> {
    #[cfg(feature = "yaml")]
    {
        crate::yaml::from_str(content, &path, crate::yaml::Profile::Config).map_err(|e| {
            KafkaConfigError::ParseError {
                path,
                message: e.message().to_string(),
            }
        })
    }
    #[cfg(not(feature = "yaml"))]
    {
        let _ = (content, path);
        Err(KafkaConfigError::UnsupportedFormat {
            ext: "yaml -- enable the `yaml` feature".to_string(),
        })
    }
}

fn parse_json(content: &str, path: String) -> KafkaConfigResult<HashMap<String, String>> {
    #[cfg(feature = "config")]
    {
        serde_json::from_str(content).map_err(|e| KafkaConfigError::ParseError {
            path,
            message: e.to_string(),
        })
    }
    #[cfg(not(feature = "config"))]
    {
        let _ = (content, path);
        Err(KafkaConfigError::UnsupportedFormat {
            ext: "json -- enable the `config` feature".to_string(),
        })
    }
}

// ============================================================================
// Merge Helper
// ============================================================================

/// Merge profile defaults with user overrides.
///
/// Starts with `profile` defaults, then applies `overrides` on top.
/// User overrides always win.
#[must_use]
pub fn merge_with_overrides<S: std::hash::BuildHasher>(
    profile: &[(&str, &str)],
    overrides: &HashMap<String, String, S>,
) -> HashMap<String, String> {
    let mut config = HashMap::with_capacity(profile.len() + overrides.len());

    for (key, value) in profile {
        config.insert((*key).to_string(), (*value).to_string());
    }
    for (key, value) in overrides {
        config.insert(key.clone(), value.clone());
    }

    config
}

// ============================================================================
// Consumer Profiles
// ============================================================================

/// Production consumer baseline -- lean, only non-defaults.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `partition.assignment.strategy` | `cooperative-sticky` | `range,roundrobin` | KIP-429: avoids stop-the-world rebalances |
/// | `fetch.min.bytes` | 1 MiB | 1 byte | Batch fetches for throughput |
/// | `fetch.wait.max.ms` | 100 ms | 500 ms | Bound latency when fetch.min.bytes not met |
/// | `queued.min.messages` | 20000 | 100000 | 10-20K batches are most efficient |
/// | `fetch.queue.backoff.ms` | 50 ms | 1000 ms | Fetch again soon after the local queue fills |
/// | `enable.auto.commit` | false | true | data-plane services manage offset commits |
/// | `statistics.interval.ms` | 1000 ms | 0 (disabled) | Enable Prometheus metrics |
pub const CONSUMER_PRODUCTION: &[(&str, &str)] = &[
    ("partition.assignment.strategy", "cooperative-sticky"),
    ("fetch.min.bytes", "1048576"),
    ("fetch.wait.max.ms", "100"),
    ("queued.min.messages", "20000"),
    ("fetch.queue.backoff.ms", "50"),
    ("enable.auto.commit", "false"),
    ("statistics.interval.ms", "1000"),
];

/// Development/test consumer baseline -- fast iteration, low memory.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `partition.assignment.strategy` | `cooperative-sticky` | `range,roundrobin` | Consistent across environments |
/// | `queued.min.messages` | 1000 | 100000 | Lower memory for dev machines |
/// | `fetch.queue.backoff.ms` | 50 ms | 1000 ms | Fetch again soon after the local queue fills |
/// | `enable.auto.commit` | false | true | data-plane services manage commits |
/// | `reconnect.backoff.ms` | 10 ms | 100 ms | Fast reconnect for quick iteration |
/// | `reconnect.backoff.max.ms` | 100 ms | 10000 ms | Cap quickly |
/// | `log.connection.close` | true | false | Debug-friendly |
/// | `statistics.interval.ms` | 1000 ms | 0 (disabled) | Enable metrics even in dev |
pub const CONSUMER_DEVTEST: &[(&str, &str)] = &[
    ("partition.assignment.strategy", "cooperative-sticky"),
    ("queued.min.messages", "1000"),
    ("fetch.queue.backoff.ms", "50"),
    ("enable.auto.commit", "false"),
    ("reconnect.backoff.ms", "10"),
    ("reconnect.backoff.max.ms", "100"),
    ("log.connection.close", "true"),
    ("statistics.interval.ms", "1000"),
];

/// Low-latency consumer -- minimal fetch delay.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `partition.assignment.strategy` | `cooperative-sticky` | `range,roundrobin` | Consistent across envs |
/// | `fetch.wait.max.ms` | 10 ms | 500 ms | Return quickly |
/// | `queued.min.messages` | 1000 | 100000 | Smaller pre-fetch queue |
/// | `fetch.queue.backoff.ms` | 50 ms | 1000 ms | Fetch again soon after the local queue fills |
/// | `enable.auto.commit` | false | true | the data plane manages commits |
/// | `reconnect.backoff.ms` | 10 ms | 100 ms | Fast reconnect |
/// | `reconnect.backoff.max.ms` | 100 ms | 10000 ms | Cap quickly |
/// | `statistics.interval.ms` | 1000 ms | 0 | Enable metrics |
pub const CONSUMER_LOW_LATENCY: &[(&str, &str)] = &[
    ("partition.assignment.strategy", "cooperative-sticky"),
    ("fetch.wait.max.ms", "10"),
    ("queued.min.messages", "1000"),
    ("fetch.queue.backoff.ms", "50"),
    ("enable.auto.commit", "false"),
    ("reconnect.backoff.ms", "10"),
    ("reconnect.backoff.max.ms", "100"),
    ("statistics.interval.ms", "1000"),
];

// ============================================================================
// Producer Profiles
// ============================================================================

/// Production producer baseline, `PRODUCER_HIGH_THROUGHPUT` in
/// `transport::kafka`.
///
/// No producer profile names a batching or codec key: the sizing surface
/// (`transport::kafka::KafkaSizingConfig`) sets those on every scalo producer
/// path, after the profile. A client scalo doesn't build gets librdkafka's
/// own `linger.ms` and codec unless it lays
/// `KafkaSizingConfig::default().resolved_producer_map()` over this, which
/// gives `throughput`'s 20 ms and zstd at level 3.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `socket.nagle.disable` | true | false | Kafka batches at app level |
/// | `statistics.interval.ms` | 1000 ms | 0 (disabled) | Enable Prometheus metrics |
pub const PRODUCER_PRODUCTION: &[(&str, &str)] = &[
    ("socket.nagle.disable", "true"),
    ("statistics.interval.ms", "1000"),
];

/// Exactly-once producer -- idempotence + ordering.
///
/// The sizing surface, applied after this, also sets `enable.idempotence`,
/// `max.in.flight.requests.per.connection` and, while idempotence is on,
/// `acks`. With `sizing.producer.idempotence: false` the producer is not
/// idempotent whatever this profile says.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `enable.idempotence` | true | false | Exactly-once within partition |
/// | `acks` | all | all (-1) | Invariant for EOS (explicit) |
/// | `max.in.flight.requests.per.connection` | 5 | 1000000 | Max for idempotent producer |
/// | `socket.nagle.disable` | true | false | Kafka batches at app level |
/// | `statistics.interval.ms` | 1000 ms | 0 | Enable metrics |
pub const PRODUCER_EXACTLY_ONCE: &[(&str, &str)] = &[
    ("enable.idempotence", "true"),
    ("acks", "all"),
    ("max.in.flight.requests.per.connection", "5"),
    ("socket.nagle.disable", "true"),
    ("statistics.interval.ms", "1000"),
];

/// Low-latency producer -- leader-ack only.
///
/// `acks=1` takes effect only with `sizing.producer.idempotence: false`: the
/// idempotent producer, on by default, requires `acks=all`, and the sizing
/// surface sets it after this. The `low_latency` sizing profile lingers 0 ms.
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `acks` | 1 | all (-1) | Leader ack only for speed |
/// | `socket.nagle.disable` | true | false | No TCP coalescing |
/// | `statistics.interval.ms` | 1000 ms | 0 | Enable metrics |
pub const PRODUCER_LOW_LATENCY: &[(&str, &str)] = &[
    ("acks", "1"),
    ("socket.nagle.disable", "true"),
    ("statistics.interval.ms", "1000"),
];

/// DevTest producer -- fast acks, as [`PRODUCER_LOW_LATENCY`].
///
/// | Setting | Value | librdkafka Default | Why |
/// |---|---|---|---|
/// | `acks` | 1 | all (-1) | Faster for dev |
/// | `socket.nagle.disable` | true | false | No TCP coalescing |
/// | `statistics.interval.ms` | 1000 ms | 0 | Enable metrics in dev |
pub const PRODUCER_DEVTEST: &[(&str, &str)] = &[
    ("acks", "1"),
    ("socket.nagle.disable", "true"),
    ("statistics.interval.ms", "1000"),
];

// ============================================================================
// Source Convention
// ============================================================================

/// Default topic suffix for landing zone (raw ingest).
pub const TOPIC_SUFFIX_LAND: &str = "_land";

/// Default topic suffix for load-ready data (post-transform).
pub const TOPIC_SUFFIX_LOAD: &str = "_load";

/// Service role -- determines consumer group naming convention.
///
/// Every pattern below is preceded by the source's group prefix
/// ([`KafkaSource::with_group_prefix`]), which is empty by default.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ServiceRole {
    /// Transform services (middleware): CG = `{prefix}{service}-{source}`.
    ///
    /// Transforms sit between `_land` and `_load` topics. Each source gets
    /// its own consumer group so multiple transform pipelines don't compete.
    Transform,

    /// Universal consumers (loader, archiver): CG = `{prefix}{service}`.
    ///
    /// Universal services consume from whatever topics are configured or
    /// auto-discovered. The source name is not part of the consumer group.
    Universal,
}

/// Source-aware topic naming for transform services.
///
/// All data flows follow the same topology:
///
/// ```text
/// receiver -> {source}_land -> transform -> {source}_load -> loader -> ClickHouse
/// ```
///
/// `KafkaSource` is for **transform services** (middleware) that sit between
/// `_land` and `_load`. It derives input/output topic names and source-scoped
/// consumer group IDs from a source name.
///
/// Terminal consumers (loader, archiver) do not use `KafkaSource` -- they
/// consume from whatever topics are configured or auto-discovered, and their
/// consumer group is simply `{prefix}{service}` without a source component.
///
/// Consumer groups carry no prefix unless one is set with
/// [`with_group_prefix`](Self::with_group_prefix). A deployment whose broker
/// grants groups by prefix sets that prefix here, so every derived group falls
/// under it.
///
/// # Examples
///
/// ```
/// use scalo::kafka_config::{KafkaSource, ServiceRole};
///
/// let source = KafkaSource::new("syslog");
/// assert_eq!(source.input_topic(), "syslog_land");
/// assert_eq!(source.output_topic(), "syslog_load");
///
/// // Transform: CG includes source name
/// assert_eq!(
///     source.consumer_group("transform-vector", ServiceRole::Transform, None, None)?,
///     "transform-vector-syslog"
/// );
///
/// // Terminal: CG is just the service name
/// assert_eq!(
///     source.consumer_group("loader", ServiceRole::Universal, None, None)?,
///     "loader"
/// );
///
/// // A group prefix leads every derived group
/// let prefixed = KafkaSource::new("syslog").with_group_prefix("acme-");
/// assert_eq!(
///     prefixed.consumer_group("transform-vector", ServiceRole::Transform, None, None)?,
///     "acme-transform-vector-syslog"
/// );
///
/// // Override always wins
/// assert_eq!(
///     source.consumer_group("transform-vector", ServiceRole::Transform, None, Some("custom"))?,
///     "custom"
/// );
///
/// // Transform without source is an error
/// let empty = KafkaSource::new("");
/// assert!(empty.consumer_group("transform-vector", ServiceRole::Transform, None, None).is_err());
/// # Ok::<(), scalo::kafka_config::KafkaConfigError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KafkaSource {
    name: String,
    land_suffix: String,
    load_suffix: String,
    group_prefix: String,
}

impl KafkaSource {
    /// Create a new source with default suffixes (`_land`, `_load`).
    #[must_use]
    pub fn new(name: impl Into<String>) -> Self {
        Self::with_suffixes(name, TOPIC_SUFFIX_LAND, TOPIC_SUFFIX_LOAD)
    }

    /// Create a source with custom suffixes.
    #[must_use]
    pub fn with_suffixes(
        name: impl Into<String>,
        land_suffix: impl Into<String>,
        load_suffix: impl Into<String>,
    ) -> Self {
        Self {
            name: name.into(),
            land_suffix: land_suffix.into(),
            load_suffix: load_suffix.into(),
            group_prefix: String::new(),
        }
    }

    /// Lead every derived consumer group with `prefix`, written as given --
    /// include any separator, e.g. `"acme-"`. An override passed to
    /// [`consumer_group`](Self::consumer_group) is taken as is, without it.
    #[must_use]
    pub fn with_group_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.group_prefix = prefix.into();
        self
    }

    /// Source name (e.g. `"syslog"`, `"netflow"`).
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The prefix leading every derived consumer group, empty unless set with
    /// [`with_group_prefix`](Self::with_group_prefix).
    #[must_use]
    pub fn group_prefix(&self) -> &str {
        &self.group_prefix
    }

    /// Landing zone topic: `{source}_land`.
    #[must_use]
    pub fn input_topic(&self) -> String {
        format!("{}{}", self.name, self.land_suffix)
    }

    /// Load-ready topic: `{source}_load`.
    #[must_use]
    pub fn output_topic(&self) -> String {
        format!("{}{}", self.name, self.load_suffix)
    }

    /// Consumer group ID following the naming conventions.
    ///
    /// The `cg_override` takes precedence when set -- use it when the operator
    /// explicitly configures a consumer group in YAML/env.
    ///
    /// When `cg_override` is `None`, the default pattern depends on the
    /// service role, led by the [group prefix](Self::with_group_prefix):
    ///
    /// | Role | Pattern | Example, no prefix | Example, prefix `acme-` |
    /// |------|---------|--------------------|-------------------------|
    /// | Transform | `{prefix}{service}-{source}` | `transform-vector-syslog` | `acme-transform-vector-syslog` |
    /// | Universal (loader, archiver) | `{prefix}{service}` | `loader` | `acme-loader` |
    ///
    /// For transforms, `pipeline` overrides the source component in the CG
    /// (e.g. `syslog-enriched` instead of `syslog`). Either the `KafkaSource`
    /// name or `pipeline` must be non-empty -- a bare service name is never
    /// valid for transforms because multiple pipelines would compete.
    ///
    /// # Errors
    ///
    /// Returns `Err` if the role is `Transform` and neither the source name
    /// nor `pipeline` provides a non-empty suffix.
    pub fn consumer_group(
        &self,
        service: &str,
        role: ServiceRole,
        pipeline: Option<&str>,
        cg_override: Option<&str>,
    ) -> Result<String, KafkaConfigError> {
        if let Some(cg) = cg_override {
            return Ok(cg.to_string());
        }

        let prefix = &self.group_prefix;
        match role {
            ServiceRole::Transform => {
                let suffix = pipeline.unwrap_or(&self.name);
                if suffix.is_empty() {
                    return Err(KafkaConfigError::ParseError {
                        path: String::new(),
                        message: format!(
                            "transform service '{service}' requires a source or pipeline \
                             name for its consumer group -- a bare '{prefix}{service}' CG would \
                             cause multiple pipelines to compete for messages"
                        ),
                    });
                }
                Ok(format!("{prefix}{service}-{suffix}"))
            }
            ServiceRole::Universal => Ok(format!("{prefix}{service}")),
        }
    }

    /// Derive the source name from a topic by stripping known suffixes.
    ///
    /// Returns `None` if the topic doesn't end with a known suffix.
    ///
    /// ```
    /// use scalo::kafka_config::KafkaSource;
    ///
    /// assert_eq!(KafkaSource::source_from_topic("syslog_land"), Some("syslog"));
    /// assert_eq!(KafkaSource::source_from_topic("netflow_load"), Some("netflow"));
    /// assert_eq!(KafkaSource::source_from_topic("unknown"), None);
    /// ```
    #[must_use]
    pub fn source_from_topic(topic: &str) -> Option<&str> {
        topic
            .strip_suffix(TOPIC_SUFFIX_LAND)
            .or_else(|| topic.strip_suffix(TOPIC_SUFFIX_LOAD))
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_user_overrides_win() {
        let mut overrides = HashMap::new();
        overrides.insert("fetch.min.bytes".to_string(), "2097152".to_string());
        overrides.insert("custom.setting".to_string(), "value".to_string());

        let merged = merge_with_overrides(CONSUMER_PRODUCTION, &overrides);

        assert_eq!(merged["fetch.min.bytes"], "2097152");
        assert_eq!(merged["custom.setting"], "value");
        assert_eq!(
            merged["partition.assignment.strategy"],
            "cooperative-sticky"
        );
    }

    #[test]
    fn merge_empty_overrides_returns_profile() {
        let overrides = HashMap::new();
        let merged = merge_with_overrides(CONSUMER_PRODUCTION, &overrides);
        assert_eq!(merged.len(), CONSUMER_PRODUCTION.len());
    }

    #[test]
    fn merge_empty_profile_returns_overrides() {
        let mut overrides = HashMap::new();
        overrides.insert("key".to_string(), "value".to_string());
        let merged = merge_with_overrides(&[], &overrides);
        assert_eq!(merged.len(), 1);
        assert_eq!(merged["key"], "value");
    }

    #[test]
    fn properties_str_basic() {
        let content = "\
# This is a comment
bootstrap.servers=kafka1:9092,kafka2:9092
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
! Another comment style
";
        let config = config_from_properties_str(content);
        assert_eq!(config.len(), 3);
        assert_eq!(config["bootstrap.servers"], "kafka1:9092,kafka2:9092");
        assert_eq!(config["security.protocol"], "SASL_SSL");
        assert_eq!(config["sasl.mechanism"], "SCRAM-SHA-512");
    }

    #[test]
    fn properties_str_value_with_equals() {
        let content = "ssl.certificate.pem=MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMI==\n";
        let config = config_from_properties_str(content);
        assert_eq!(
            config["ssl.certificate.pem"],
            "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMI=="
        );
    }

    #[test]
    fn properties_str_empty_and_whitespace() {
        let config = config_from_properties_str("   \n# comment\n\n");
        assert!(config.is_empty());
    }

    #[test]
    fn config_from_file_properties() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kafka.properties");
        std::fs::write(
            &path,
            "bootstrap.servers=kafka:9092\ncompression.type=zstd\n",
        )
        .unwrap();

        let config = config_from_file(&path).unwrap();
        assert_eq!(config["bootstrap.servers"], "kafka:9092");
        assert_eq!(config["compression.type"], "zstd");
    }

    #[cfg(feature = "yaml")]
    #[test]
    fn config_from_file_yaml_reads_every_value_as_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kafka.yaml");
        std::fs::write(
            &path,
            "bootstrap.servers: kafka:9092\nretries: 3\nenable.idempotence: true\nlinger.ms: 0100\n",
        )
        .unwrap();

        let config = config_from_file(&path).unwrap();
        assert_eq!(config["bootstrap.servers"], "kafka:9092");
        assert_eq!(config["retries"], "3");
        assert_eq!(config["enable.idempotence"], "true");
        assert_eq!(
            config["linger.ms"], "0100",
            "a typed string keeps the leading zero"
        );
    }

    /// A null value is refused with its line, rather than read as `"~"`.
    #[cfg(feature = "yaml")]
    #[test]
    fn config_from_file_yaml_refuses_a_null_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kafka.yaml");
        std::fs::write(&path, "bootstrap.servers: kafka:9092\nretries:\n").unwrap();

        match config_from_file(&path) {
            Err(KafkaConfigError::ParseError { message, .. }) => {
                assert!(message.contains("line 2"), "{message}");
            }
            other => panic!("expected a parse error, got {other:?}"),
        }
    }

    #[test]
    fn config_from_file_not_found() {
        let result = config_from_file("/nonexistent/kafka.properties");
        std::assert_matches!(result, Err(KafkaConfigError::FileNotFound { .. }));
    }

    // ===================================================================
    // KafkaSource tests
    // ===================================================================

    #[test]
    fn source_default_topics() {
        let source = KafkaSource::new("syslog");
        assert_eq!(source.name(), "syslog");
        assert_eq!(source.input_topic(), "syslog_land");
        assert_eq!(source.output_topic(), "syslog_load");
    }

    #[test]
    fn source_custom_suffixes() {
        let source = KafkaSource::with_suffixes("auth", "_raw", "_enriched");
        assert_eq!(source.input_topic(), "auth_raw");
        assert_eq!(source.output_topic(), "auth_enriched");
    }

    #[test]
    fn source_cg_transform_default() {
        let source = KafkaSource::new("syslog");
        assert_eq!(
            source
                .consumer_group("transform-vector", ServiceRole::Transform, None, None)
                .unwrap(),
            "transform-vector-syslog"
        );
    }

    #[test]
    fn source_cg_transform_with_pipeline() {
        let source = KafkaSource::new("syslog");
        assert_eq!(
            source
                .consumer_group(
                    "transform-vector",
                    ServiceRole::Transform,
                    Some("syslog-enriched"),
                    None
                )
                .unwrap(),
            "transform-vector-syslog-enriched"
        );
    }

    #[test]
    fn source_cg_transform_empty_source_errors() {
        let source = KafkaSource::new("");
        assert!(
            source
                .consumer_group("transform-vector", ServiceRole::Transform, None, None)
                .is_err()
        );
    }

    #[test]
    fn source_cg_transform_empty_source_pipeline_rescues() {
        let source = KafkaSource::new("");
        assert_eq!(
            source
                .consumer_group(
                    "transform-vector",
                    ServiceRole::Transform,
                    Some("syslog"),
                    None
                )
                .unwrap(),
            "transform-vector-syslog"
        );
    }

    #[test]
    fn source_cg_universal() {
        let source = KafkaSource::new("netflow");
        assert_eq!(
            source
                .consumer_group("loader", ServiceRole::Universal, None, None)
                .unwrap(),
            "loader"
        );
    }

    #[test]
    fn source_cg_universal_ignores_pipeline() {
        let source = KafkaSource::new("syslog");
        assert_eq!(
            source
                .consumer_group("archiver", ServiceRole::Universal, Some("ignored"), None)
                .unwrap(),
            "archiver"
        );
    }

    #[test]
    fn source_cg_override_wins() {
        let source = KafkaSource::new("syslog");
        assert_eq!(
            source
                .consumer_group(
                    "transform-vector",
                    ServiceRole::Transform,
                    None,
                    Some("my-custom-cg")
                )
                .unwrap(),
            "my-custom-cg"
        );
    }

    #[test]
    fn source_cg_override_wins_universal() {
        let source = KafkaSource::new("syslog");
        assert_eq!(
            source
                .consumer_group(
                    "loader",
                    ServiceRole::Universal,
                    None,
                    Some("custom-loader-cg")
                )
                .unwrap(),
            "custom-loader-cg"
        );
    }

    #[test]
    fn kafka_source_has_no_group_prefix_by_default() {
        assert_eq!(KafkaSource::new("syslog").group_prefix(), "");
        assert_eq!(
            KafkaSource::with_suffixes("auth", "_raw", "_enriched").group_prefix(),
            ""
        );
    }

    /// The prefix leads every derived group, for both roles and with a
    /// pipeline, exactly as written -- no separator is added.
    #[test]
    fn kafka_source_group_prefix_leads_every_derived_group() {
        let source = KafkaSource::new("syslog").with_group_prefix("acme-");
        assert_eq!(source.group_prefix(), "acme-");
        let cg = |service, role, pipeline| {
            source
                .consumer_group(service, role, pipeline, None)
                .unwrap()
        };
        assert_eq!(
            cg("transform-vector", ServiceRole::Transform, None),
            "acme-transform-vector-syslog"
        );
        assert_eq!(
            cg(
                "transform-vector",
                ServiceRole::Transform,
                Some("syslog-enriched")
            ),
            "acme-transform-vector-syslog-enriched"
        );
        assert_eq!(cg("loader", ServiceRole::Universal, None), "acme-loader");
        assert_eq!(
            cg("archiver", ServiceRole::Universal, Some("ignored")),
            "acme-archiver"
        );
        let unseparated = KafkaSource::new("syslog").with_group_prefix("acme");
        assert_eq!(
            unseparated
                .consumer_group("loader", ServiceRole::Universal, None, None)
                .unwrap(),
            "acmeloader"
        );
    }

    /// An override is the whole group id, with no prefix added to it.
    #[test]
    fn kafka_source_group_prefix_skips_an_override() {
        let source = KafkaSource::new("syslog").with_group_prefix("acme-");
        assert_eq!(
            source
                .consumer_group("loader", ServiceRole::Universal, None, Some("custom-cg"))
                .unwrap(),
            "custom-cg"
        );
    }

    /// A transform with no source still refuses, and the refusal names the
    /// group it would have made, prefix included.
    #[test]
    fn kafka_source_group_prefix_shows_in_the_refusal() {
        let err = KafkaSource::new("")
            .with_group_prefix("acme-")
            .consumer_group("transform-vector", ServiceRole::Transform, None, None)
            .unwrap_err();
        assert!(err.to_string().contains("'acme-transform-vector'"), "{err}");
    }

    #[test]
    fn source_from_topic_land() {
        assert_eq!(
            KafkaSource::source_from_topic("syslog_land"),
            Some("syslog")
        );
        assert_eq!(KafkaSource::source_from_topic("auth_land"), Some("auth"));
    }

    #[test]
    fn source_from_topic_load() {
        assert_eq!(
            KafkaSource::source_from_topic("syslog_load"),
            Some("syslog")
        );
        assert_eq!(
            KafkaSource::source_from_topic("netflow_load"),
            Some("netflow")
        );
    }

    #[test]
    fn source_from_topic_unknown() {
        assert_eq!(KafkaSource::source_from_topic("unknown"), None);
        assert_eq!(KafkaSource::source_from_topic("events"), None);
        assert_eq!(KafkaSource::source_from_topic(""), None);
    }

    #[test]
    fn source_from_topic_edge_cases() {
        assert_eq!(KafkaSource::source_from_topic("_land"), Some(""));
        assert_eq!(KafkaSource::source_from_topic("a_load"), Some("a"));
    }

    #[test]
    fn config_from_file_unsupported_extension() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("kafka.toml");
        std::fs::write(&path, "key = value\n").unwrap();

        let result = config_from_file(&path);
        std::assert_matches!(result, Err(KafkaConfigError::UnsupportedFormat { .. }));
    }
}
