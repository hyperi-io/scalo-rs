// Project:   scalo
// File:      crates/scalo/src/lib.rs
// Purpose:   Main library entry point and public API exports
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # scalo
//!
//! Rust DevOps in a crate
//!
//! Opinionated, drop-in, working out of the box. The patterns from blog posts, watercooler chats and beers with your Google mates as actual library -- not a framework you assemble from twenty crates and 8 weeks of munging.
//!
//! scalo is opinionated about correctness (backpressure, memory safety and the probe
//! trinity on by default), unopinionated about your domain -- no web framework,
//! no ORM, no enforced transport. Built as the foundation for PB/hr data
//! services.
//!
//! scalo-rs (this crate) is the **data plane** -- the Rust hot path where
//! every microsecond and byte counts. Its Python sibling **scalo-py** is the
//! **control plane** (orchestration, APIs, integration), sharing the same
//! config cascade, logging, metrics and resilience conventions.
//!
// The docs links name the repository, where the docs are published.
//! Full reference docs live under [`docs/`](https://github.com/hyperi-io/scalo-rs/tree/main/docs).
//! Start at [`docs/README.md`](https://github.com/hyperi-io/scalo-rs/blob/main/docs/README.md)
//! for the entry-point index.
//!
//! ## Quick Start
//!
//! ```rust,no_run
//! use scalo::{env, config, logger, metrics};
//!
//! fn main() -> Result<(), Box<dyn std::error::Error>> {
//!     // Detect runtime environment
//!     let environment = env::Environment::detect();
//!     println!("Running in: {:?}", environment);
//!
//!     // Initialise logger (respects LOG_LEVEL env var)
//!     logger::setup_default()?;
//!
//!     // Load configuration with 7-layer cascade
//!     config::setup(config::ConfigOptions {
//!         env_prefix: "MYAPP".into(),
//!         ..Default::default()
//!     })?;
//!
//!     // Access config
//!     let cfg = config::get();
//!     let db_host = cfg.get_string("database.host").unwrap_or_default();
//!
//!     // Create metrics
//!     let metrics_mgr = metrics::MetricsManager::new("myapp");
//!     let _counter = metrics_mgr.counter("requests_total", "Total requests processed");
//!
//!     tracing::info!(db_host = %db_host, "Application started");
//!     Ok(())
//! }
//! ```
//!
//! See `docs/auto-wiring.md` in the repository for the auto-wiring architecture,
//! and `docs/core-pillars/` for the pillars themselves.

#![deny(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]
#![warn(clippy::pedantic)]
// Crate-wide hard-deny for the most pernicious async footgun. Holding a
// sync `Mutex`/`RwLock` guard across `.await` is the canonical way to
// deadlock a tokio runtime under contention. The lint catches this at
// compile time. Integration tests that legitimately serialise via a
// sync mutex opt out for the file with `#![expect(.., reason = "..")]`.
#![deny(clippy::await_holding_lock)]
// These warn levels outrank a command-line `-D rustdoc::<lint>`, so `-D warnings` gates them.
#![warn(rustdoc::broken_intra_doc_links)]
#![warn(rustdoc::private_intra_doc_links)]
#![warn(rustdoc::invalid_codeblock_attributes)]
#![warn(rustdoc::invalid_rust_codeblocks)]
#![warn(rustdoc::bare_urls)]
#![allow(
    clippy::module_name_repetitions,
    reason = "a type is often imported without its module"
)]
#![allow(clippy::doc_markdown, reason = "product names take no backticks")]
#![allow(
    clippy::cast_precision_loss,
    reason = "a metric or a ratio needs no digits past the 52 bits an f64 keeps"
)]
#![allow(
    clippy::missing_panics_doc,
    reason = "a panic here is a bug in scalo, not part of the contract"
)]
#![allow(clippy::missing_errors_doc, reason = "the error type lists the cases")]
#![allow(
    clippy::double_must_use,
    reason = "the attribute stays when the return type gains one"
)]
#![allow(
    clippy::unused_async,
    reason = "some await only with a feature on, and some are async for their callers"
)]
#![allow(
    clippy::unused_async_trait_impl,
    reason = "the trait's method is async or returns a future"
)]
#![allow(
    clippy::redundant_closure_for_method_calls,
    reason = "a closure names what it is given"
)]
#![allow(clippy::result_large_err, reason = "`figment::Error` is large")]
#![allow(
    clippy::needless_pass_by_value,
    reason = "callers hand configs over by value"
)]
#![cfg_attr(
    test,
    allow(
        clippy::field_reassign_with_default,
        reason = "a test names only the fields it sets"
    )
)]

// Core modules (always available)
#[path = "sub/cgroup/mod.rs"]
mod cgroup;
#[path = "sub/cpu_floor/mod.rs"]
pub mod cpu_floor;
#[path = "sub/crypto/mod.rs"]
pub mod crypto;
#[path = "sub/env/mod.rs"]
pub mod env;
#[cfg(any(
    feature = "wasm",
    feature = "http-server",
    all(feature = "transport-signed-files", unix)
))]
#[path = "sub/hex/mod.rs"]
mod hex;
#[path = "sub/kafka_config/mod.rs"]
pub mod kafka_config;
#[path = "sub/sensitive/mod.rs"]
pub mod sensitive;

// Parse-path depth guard, shared by the transport codec (JSON/MsgPack), the
// worker engine parse stage, the DLQ entry and any consumer that parses
// untrusted JSON itself.
#[cfg(feature = "json-depth")]
#[cfg_attr(docsrs, doc(cfg(feature = "json-depth")))]
#[path = "sub/parse_guard/mod.rs"]
pub mod parse_guard;

// Retry backoff with jitter and Retry-After hints, std only.
#[path = "sub/backoff/mod.rs"]
pub mod backoff;

#[cfg(any(
    feature = "dlq",
    feature = "transport-memory",
    feature = "transport-pipe",
    feature = "transport-file",
    feature = "transport-syslog",
    all(feature = "transport-signed-files", unix),
    feature = "http-server"
))]
#[path = "sub/clock/mod.rs"]
pub(crate) mod clock;

// Constructors registered by config type name.
#[path = "sub/registry/mod.rs"]
pub mod registry;

// Many encoded records in one unit, and back: NDJSON, JSON arrays, RFC 6587.
#[path = "sub/framing/mod.rs"]
pub mod framing;

// One codec setting for every surface. The engines need `compression`.
#[path = "sub/compression/mod.rs"]
pub mod compression;

#[cfg(feature = "runtime")]
#[cfg_attr(docsrs, doc(cfg(feature = "runtime")))]
#[path = "sub/runtime/mod.rs"]
pub mod runtime;

#[cfg(feature = "shutdown")]
#[cfg_attr(docsrs, doc(cfg(feature = "shutdown")))]
#[path = "sub/shutdown/mod.rs"]
pub mod shutdown;

#[cfg(feature = "health")]
#[cfg_attr(docsrs, doc(cfg(feature = "health")))]
#[path = "sub/health/mod.rs"]
pub mod health;

// Section reads every module's `from_cascade()` shares, with or without `config`.
#[path = "sub/cascade/mod.rs"]
pub mod cascade;

#[cfg(feature = "config")]
#[cfg_attr(docsrs, doc(cfg(feature = "config")))]
#[path = "sub/config/mod.rs"]
pub mod config;

#[cfg(feature = "yaml")]
#[cfg_attr(docsrs, doc(cfg(feature = "yaml")))]
#[path = "sub/yaml/mod.rs"]
pub mod yaml;

#[cfg(feature = "lifecycle")]
#[cfg_attr(docsrs, doc(cfg(feature = "lifecycle")))]
#[path = "sub/lifecycle/mod.rs"]
pub mod lifecycle;

#[cfg(feature = "logger")]
#[cfg_attr(docsrs, doc(cfg(feature = "logger")))]
#[path = "sub/logger/mod.rs"]
pub mod logger;

#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "metrics", feature = "otel-metrics"))))]
#[path = "sub/metrics/mod.rs"]
pub mod metrics;

#[cfg(any(
    feature = "metrics",
    feature = "http-server",
    feature = "transport-grpc",
    feature = "transport-syslog"
))]
#[path = "sub/accept/mod.rs"]
mod accept;

#[cfg(any(feature = "logger", feature = "rules"))]
#[path = "sub/spare/mod.rs"]
mod spare;

#[cfg(any(
    feature = "http",
    feature = "auth",
    feature = "deployment-test-support",
    feature = "transport"
))]
#[path = "sub/loopback/mod.rs"]
mod loopback;

#[cfg(any(
    feature = "wasm",
    feature = "yaml",
    feature = "secrets",
    feature = "directory-config",
    all(feature = "transport-signed-files", unix)
))]
#[path = "sub/capped_read/mod.rs"]
mod capped_read;

#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
#[path = "sub/otel_backoff/mod.rs"]
mod otel_backoff;

#[cfg(any(
    feature = "otel-metrics",
    feature = "otel-tracing",
    feature = "transport-otlp"
))]
#[path = "sub/otel_endpoint/mod.rs"]
mod otel_endpoint;

#[cfg(any(
    feature = "otel-metrics",
    feature = "otel-tracing",
    feature = "transport-otlp"
))]
#[path = "sub/otel_resource/mod.rs"]
mod otel_resource;

#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
#[path = "sub/otel_tls/mod.rs"]
mod otel_tls;

#[cfg(any(
    feature = "transport-grpc",
    feature = "transport-otlp",
    all(
        feature = "tls",
        any(feature = "otel-metrics", feature = "otel-tracing")
    )
))]
#[path = "sub/tonic_tls/mod.rs"]
mod tonic_tls;

#[cfg(feature = "otel-tracing")]
#[cfg_attr(docsrs, doc(cfg(feature = "otel-tracing")))]
#[path = "sub/otel_tracing/mod.rs"]
pub mod otel_tracing;

#[cfg(feature = "transport")]
#[cfg_attr(docsrs, doc(cfg(feature = "transport")))]
#[path = "sub/transport/mod.rs"]
pub mod transport;

#[cfg(feature = "http")]
#[cfg_attr(docsrs, doc(cfg(feature = "http")))]
#[path = "sub/http_client/mod.rs"]
pub mod http_client;

#[cfg(any(
    feature = "http",
    feature = "auth",
    feature = "transport-otlp",
    feature = "version-check"
))]
#[cfg_attr(docsrs, doc(cfg(feature = "http")))]
#[path = "sub/response_body/mod.rs"]
pub mod response_body;

#[cfg(feature = "auth")]
#[cfg_attr(docsrs, doc(cfg(feature = "auth")))]
#[path = "sub/auth/mod.rs"]
pub mod auth;

#[cfg(feature = "http-server")]
#[cfg_attr(docsrs, doc(cfg(feature = "http-server")))]
#[path = "sub/http_server/mod.rs"]
pub mod http_server;

#[cfg(any(feature = "metrics", feature = "otel-metrics", feature = "http-server"))]
#[path = "sub/probe/mod.rs"]
mod probe;

// Shared on-disk spool helpers (CRC framing + corrupt-cache quarantine) used by
// both the standalone Spool and the TieredSink cold path.
#[cfg(any(feature = "spool", feature = "tiered-sink"))]
#[path = "sub/spool_codec/mod.rs"]
pub(crate) mod spool_codec;

// The disk queue under both, copied in from yaque 0.6.6 (Apache-2.0, see NOTICE).
#[cfg(any(feature = "spool", feature = "tiered-sink"))]
#[path = "sub/yaque/mod.rs"]
mod yaque;

#[cfg(feature = "spool")]
#[cfg_attr(docsrs, doc(cfg(feature = "spool")))]
#[path = "sub/spool/mod.rs"]
pub mod spool;

#[cfg(feature = "tiered-sink")]
#[cfg_attr(docsrs, doc(cfg(feature = "tiered-sink")))]
#[path = "sub/tiered_sink/mod.rs"]
pub mod tiered_sink;

#[cfg(feature = "sink-stack")]
#[cfg_attr(docsrs, doc(cfg(feature = "sink-stack")))]
#[path = "sub/sink_stack/mod.rs"]
pub mod sink_stack;

#[cfg(feature = "secrets")]
#[cfg_attr(docsrs, doc(cfg(feature = "secrets")))]
#[path = "sub/secrets/mod.rs"]
pub mod secrets;

#[cfg(feature = "directory-config")]
#[cfg_attr(docsrs, doc(cfg(feature = "directory-config")))]
#[path = "sub/directory_config/mod.rs"]
pub mod directory_config;

#[cfg(feature = "memory")]
#[cfg_attr(docsrs, doc(cfg(feature = "memory")))]
#[path = "sub/memory/mod.rs"]
pub mod memory;

#[cfg(feature = "tls")]
#[cfg_attr(docsrs, doc(cfg(feature = "tls")))]
#[path = "sub/tls/mod.rs"]
pub mod tls;

#[cfg(any(
    feature = "tls",
    feature = "http-server",
    feature = "transport-kafka-config"
))]
#[cfg_attr(
    docsrs,
    doc(cfg(any(
        feature = "tls",
        feature = "http-server",
        feature = "transport-kafka-config"
    )))
)]
#[path = "sub/tls_config/mod.rs"]
pub mod tls_config;

#[cfg(feature = "scaling")]
#[cfg_attr(docsrs, doc(cfg(feature = "scaling")))]
#[path = "sub/scaling/mod.rs"]
pub mod scaling;

#[cfg(feature = "governor")]
#[cfg_attr(docsrs, doc(cfg(feature = "governor")))]
#[path = "sub/governor/mod.rs"]
pub mod governor;

#[cfg(any(feature = "worker-pool", feature = "worker-batch", feature = "worker"))]
#[cfg_attr(
    docsrs,
    doc(cfg(any(feature = "worker-pool", feature = "worker-batch", feature = "worker")))
)]
#[path = "sub/worker/mod.rs"]
pub mod worker;

#[cfg(feature = "cli")]
#[cfg_attr(docsrs, doc(cfg(feature = "cli")))]
#[path = "sub/cli/mod.rs"]
pub mod cli;

#[cfg(feature = "top")]
#[cfg_attr(docsrs, doc(cfg(feature = "top")))]
#[path = "sub/top/mod.rs"]
pub mod top;

#[cfg(feature = "io")]
#[cfg_attr(docsrs, doc(cfg(feature = "io")))]
#[path = "sub/io/mod.rs"]
pub mod io;

#[cfg(feature = "dlq")]
#[cfg_attr(docsrs, doc(cfg(feature = "dlq")))]
#[path = "sub/dlq/mod.rs"]
pub mod dlq;

#[cfg(feature = "output-file")]
#[cfg_attr(docsrs, doc(cfg(feature = "output-file")))]
#[path = "sub/output/mod.rs"]
pub mod output;

#[cfg(any(feature = "expression", feature = "transport"))]
#[path = "sub/cel_restricted/mod.rs"]
mod cel_restricted;

#[cfg(feature = "expression")]
#[cfg_attr(docsrs, doc(cfg(feature = "expression")))]
#[path = "sub/expression/mod.rs"]
pub mod expression;

#[cfg(feature = "wasm")]
#[cfg_attr(docsrs, doc(cfg(feature = "wasm")))]
#[path = "sub/wasm/mod.rs"]
pub mod wasm;

// Only the wasm tests parse WAT, so a non-test build marks the crate used.
#[cfg(all(feature = "wasm-test-support", not(test)))]
use wat as _;

#[cfg(feature = "rules")]
#[cfg_attr(docsrs, doc(cfg(feature = "rules")))]
#[path = "sub/rules/mod.rs"]
pub mod rules;

#[cfg(feature = "deployment")]
#[cfg_attr(docsrs, doc(cfg(feature = "deployment")))]
#[path = "sub/deployment/mod.rs"]
pub mod deployment;

#[cfg(feature = "version-check")]
#[cfg_attr(docsrs, doc(cfg(feature = "version-check")))]
#[path = "sub/version_check/mod.rs"]
pub mod version_check;

#[cfg(feature = "concurrency")]
#[cfg_attr(docsrs, doc(cfg(feature = "concurrency")))]
#[path = "sub/concurrency/mod.rs"]
pub mod concurrency;

#[cfg(feature = "strmatch")]
#[cfg_attr(docsrs, doc(cfg(feature = "strmatch")))]
pub use grippo::strmatch;

/// The grippo crate scalo builds on, so an app reaches it through its scalo
/// pin. Each `grippo-<name>` feature turns on grippo's feature of that name.
pub use grippo;

#[cfg(feature = "parse")]
#[cfg_attr(docsrs, doc(cfg(feature = "parse")))]
#[path = "sub/parse/mod.rs"]
pub mod parse;

#[cfg(feature = "geoip")]
#[cfg_attr(docsrs, doc(cfg(feature = "geoip")))]
#[path = "sub/geoip/mod.rs"]
pub mod geoip;

#[cfg(feature = "geoip-download")]
#[cfg_attr(docsrs, doc(cfg(feature = "geoip-download")))]
#[path = "sub/geoip_download/mod.rs"]
pub mod geoip_download;

#[cfg(any(feature = "geoip", feature = "geoip-download"))]
#[path = "sub/mmdb/mod.rs"]
mod mmdb;

// Re-export common types at crate root
pub use env::{Environment, RuntimeContext, runtime_context};
pub use kafka_config::{
    KafkaConfigError, KafkaConfigResult, KafkaSource, ServiceRole, TOPIC_SUFFIX_LAND,
    TOPIC_SUFFIX_LOAD, config_from_file, config_from_properties_str,
};
pub use sensitive::{SensitiveString, expose_during};

#[cfg(feature = "runtime")]
#[cfg_attr(docsrs, doc(cfg(feature = "runtime")))]
pub use runtime::RuntimePaths;

#[cfg(feature = "health")]
#[cfg_attr(docsrs, doc(cfg(feature = "health")))]
pub use health::{HealthRegistry, HealthStatus};

#[cfg(feature = "config")]
#[cfg_attr(docsrs, doc(cfg(feature = "config")))]
pub use config::{Config, ConfigError, ConfigOptions};

#[cfg(feature = "config")]
#[cfg_attr(docsrs, doc(cfg(feature = "config")))]
pub use config::flat_env::{ApplyFlatEnv, EnvVarDoc, Normalize};

#[cfg(feature = "config-reload")]
#[cfg_attr(docsrs, doc(cfg(feature = "config-reload")))]
pub use config::reloader::{ConfigReloader, ReloaderConfig};

#[cfg(feature = "config-reload")]
#[cfg_attr(docsrs, doc(cfg(feature = "config-reload")))]
pub use config::shared::SharedConfig;

#[cfg(feature = "logger")]
#[cfg_attr(docsrs, doc(cfg(feature = "logger")))]
pub use logger::{
    LogFormat, LoggerError, LoggerOptions, SecurityEvent, SecurityOutcome, ThrottleConfig,
};

#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
#[cfg_attr(docsrs, doc(cfg(any(feature = "metrics", feature = "otel-metrics"))))]
pub use metrics::{MetricsConfig, MetricsError, MetricsManager, ServiceMetrics};

#[cfg(feature = "otel-metrics")]
#[cfg_attr(docsrs, doc(cfg(feature = "otel-metrics")))]
pub use metrics::{OtelMetricsConfig, OtelProtocol};

#[cfg(feature = "transport")]
#[cfg_attr(docsrs, doc(cfg(feature = "transport")))]
pub use transport::{
    CommitToken, Message, PayloadFormat, Record, RecordMeta, SendResult, Transport,
    TransportConfig, TransportError, TransportResult, TransportType, WorkBatch,
};

#[cfg(feature = "http-server")]
#[cfg_attr(docsrs, doc(cfg(feature = "http-server")))]
pub use http_server::{HttpServer, HttpServerConfig, HttpServerError};

#[cfg(feature = "spool")]
#[cfg_attr(docsrs, doc(cfg(feature = "spool")))]
pub use spool::{Spool, SpoolConfig, SpoolError};

#[cfg(feature = "tiered-sink")]
#[cfg_attr(docsrs, doc(cfg(feature = "tiered-sink")))]
pub use tiered_sink::{
    CircuitBreaker, CircuitState, DrainStrategy, OrderingMode, TieredSink, TieredSinkConfig,
    TieredSinkError,
};

#[cfg(feature = "secrets")]
#[cfg_attr(docsrs, doc(cfg(feature = "secrets")))]
pub use secrets::{
    CacheConfig, FileProvider, RotationEvent, SecretMetadata, SecretProvider, SecretSource,
    SecretValue, SecretsConfig, SecretsError, SecretsManager, SecretsResult,
};

#[cfg(feature = "secrets-vault")]
#[cfg_attr(docsrs, doc(cfg(feature = "secrets-vault")))]
pub use secrets::{OpenBaoAuth, OpenBaoConfig, OpenBaoProvider};

#[cfg(feature = "secrets-aws")]
#[cfg_attr(docsrs, doc(cfg(feature = "secrets-aws")))]
pub use secrets::{AwsConfig, AwsProvider};

#[cfg(feature = "directory-config")]
#[cfg_attr(docsrs, doc(cfg(feature = "directory-config")))]
pub use directory_config::{
    ChangeEvent, ChangeOperation, DirectoryConfigError, DirectoryConfigResult,
    DirectoryConfigStore, DirectoryConfigStoreConfig, WriteMode, WriteResult,
};

#[cfg(feature = "memory")]
#[cfg_attr(docsrs, doc(cfg(feature = "memory")))]
pub use memory::{
    MemoryGuard, MemoryGuardConfig, MemoryLease, MemoryPressure, detect_memory_limit,
};

#[cfg(feature = "scaling")]
#[cfg_attr(docsrs, doc(cfg(feature = "scaling")))]
pub use scaling::{
    ComponentSnapshot, GateType, PressureSnapshot, RateWindow, ScalingComponent, ScalingPressure,
    ScalingPressureConfig, SinkOutage,
};

#[cfg(feature = "governor")]
#[cfg_attr(docsrs, doc(cfg(feature = "governor")))]
pub use governor::{
    AckHeldSource, Admit, ByteBudgetConfig, ByteBudgetController, GateActuator, Hysteresis,
    InboundGate, MemoryPressureSource, NoopActuator, ObservingActuator, Pressure, PressureSource,
    RateLimitConfig, RateLimiter, SelfRegulationConfig, SelfRegulationGovernor,
    SelfRegulationProfile, UnifiedPressure, UnifiedPressureSnapshot,
};

#[cfg(any(feature = "worker-pool", feature = "worker-batch", feature = "worker"))]
#[cfg_attr(
    docsrs,
    doc(cfg(any(feature = "worker-pool", feature = "worker-batch", feature = "worker")))
)]
pub use worker::{
    AccumulatorClosed, AccumulatorConfig, AccumulatorFull, AdaptiveWorkerPool, BatchAccumulator,
    BatchDrainer, BatchPipeline, BatchProcessor, PipelineStats, PipelineStatsSnapshot,
    ScalingDecision, ScalingInput, WorkerPoolConfig,
};

#[cfg(feature = "cli")]
#[cfg_attr(docsrs, doc(cfg(feature = "cli")))]
pub use cli::{CliError, CommonArgs, StandardCommand, VersionInfo};

#[cfg(feature = "cli-service")]
#[cfg_attr(docsrs, doc(cfg(feature = "cli-service")))]
pub use cli::{ServiceApp, ServiceRuntime};

#[cfg(feature = "io")]
#[cfg_attr(docsrs, doc(cfg(feature = "io")))]
pub use io::{AsyncNdjsonWriter, FileWriterConfig, NdjsonWriter, RotationPeriod};

#[cfg(feature = "dlq")]
#[cfg_attr(docsrs, doc(cfg(feature = "dlq")))]
pub use dlq::{Dlq, DlqBackend, DlqConfig, DlqEntry, DlqError, DlqMode, DlqSource, FileDlqConfig};

#[cfg(feature = "dlq-kafka")]
#[cfg_attr(docsrs, doc(cfg(feature = "dlq-kafka")))]
pub use dlq::{DlqRouting, KafkaDlqConfig};

#[cfg(feature = "dlq-http")]
#[cfg_attr(docsrs, doc(cfg(feature = "dlq-http")))]
pub use dlq::HttpDlqConfig;

#[cfg(feature = "output-file")]
#[cfg_attr(docsrs, doc(cfg(feature = "output-file")))]
pub use output::{FileOutput, FileOutputConfig, OutputError};

#[cfg(feature = "expression")]
#[cfg_attr(docsrs, doc(cfg(feature = "expression")))]
pub use expression::{
    ALLOWED_FUNCTIONS, DISALLOWED_FUNCTIONS, Expression, ExpressionError, ExpressionResult,
    compile, evaluate, evaluate_condition, validate,
};

#[cfg(feature = "deployment")]
#[cfg_attr(docsrs, doc(cfg(feature = "deployment")))]
pub use deployment::{
    Capability, ContractMismatch, DeploymentContract, DeploymentError, FieldSpec, FieldType,
    HealthContract, KedaConfig, KedaContract, emit_config_artifacts,
};

/// Re-export of the `schemars` crate (JSON Schema derivation) so downstream
/// apps derive `JsonSchema` against scalo's exact version -- one schemars in the
/// graph, so a `SensitiveString` field's `x-scalo-secret` marker resolves against
/// the same trait. Apps enable the `config-schema` feature and either add a
/// matching `schemars` dep or reference this re-export. See scalo-rs#6.
#[cfg(feature = "config-schema")]
#[cfg_attr(docsrs, doc(cfg(feature = "config-schema")))]
pub use schemars;

#[cfg(feature = "version-check")]
#[cfg_attr(docsrs, doc(cfg(feature = "version-check")))]
pub use version_check::{VersionCheck, VersionCheckConfig, VersionCheckResponse};

#[cfg(feature = "geoip-download")]
#[cfg_attr(docsrs, doc(cfg(feature = "geoip-download")))]
pub use geoip_download::{
    AutoDownloadConfig, DatabasePaths, GeoIpConfig, GeoIpDownloadError, GeoIpProvider,
    ensure_databases,
};

#[cfg(feature = "concurrency")]
#[cfg_attr(docsrs, doc(cfg(feature = "concurrency")))]
pub use concurrency::{
    Actor, ActorConfig, ActorError, ActorHandle, ActorJoinHandle, BackgroundSink,
    BackgroundSinkConfig, BackgroundSinkHandle, DrainError, Overflow, PeriodicTask, PeriodicWorker,
    SinkDrain, TickError,
};

/// Library version
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Initialise all library components with default settings.
///
/// This is a convenience function that:
/// 1. Detects the runtime environment
/// 2. Sets up the logger with auto-detection
/// 3. Loads configuration with the given env prefix
///
/// # Errors
///
/// Returns an error if logger or config initialisation fails.
#[cfg(all(feature = "config", feature = "logger"))]
pub fn init(env_prefix: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    logger::setup_default()?;
    config::setup(config::ConfigOptions {
        env_prefix: env_prefix.to_string(),
        ..Default::default()
    })?;
    Ok(())
}

#[cfg(test)]
#[path = "sub/source_census/mod.rs"]
mod source_census;

#[cfg(test)]
mod runner {
    /// The suite shares process-global state, so plain `cargo test` fails
    /// tests for that reason alone. This one says so by name.
    #[test]
    fn the_suite_runs_one_test_per_process_under_cargo_nextest() {
        assert_eq!(
            std::env::var("NEXTEST_EXECUTION_MODE").as_deref(),
            Ok("process-per-test"),
            "scalo's tests share process-global state (the config cascade, the metrics \
             recorder, the health registry, the heap-source hook, the environment), so they \
             run one test per process: use `cargo nextest run`, as CI does. Under plain \
             `cargo test` other tests fail for that reason rather than their own."
        );
    }
}

/// Stands in for `format!` in the Kani proofs, which can't finish through the
/// code that writes numbers as text.
#[cfg(kani)]
pub(crate) fn no_text(_: std::fmt::Arguments<'_>) -> String {
    String::new()
}
