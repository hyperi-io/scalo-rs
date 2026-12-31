// Project:   scalo
// File:      crates/scalo/src/sub/metrics/mod.rs
// Purpose:   Prometheus metrics with process and container awareness
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Metrics with Prometheus and/or OpenTelemetry backends.
//!
//! - **`metrics` only:** Prometheus scrape endpoint via `/metrics`
//! - **`otel-metrics` only:** OTLP push to OTel-compatible backends
//! - **Both:** Fanout recorder sends to both Prometheus AND OTel
//!
//! OTLP push runs with or without the `/metrics` server, through its own
//! exporter or, with `transport-otlp`, through an `OtlpTransport`
//! (`MetricsManager::with_otlp_transport`, `metrics.otel.via_transport`).
//!
//! Counter/Gauge/Histogram types, automatic process + cgroup container metrics,
//! built-in HTTP server, liveness/readiness probes, optional scaling-pressure and
//! memory-guard endpoints, custom routes via `start_server_with_routes` on
//! [`MetricsManager`] (`metrics` + `http-server` features).
//!
//! ## Basic Example
//!
//! ```rust,no_run
//! use scalo::metrics::{MetricsManager, MetricsConfig};
//!
//! #[tokio::main]
//! async fn main() {
//!     let mut manager = MetricsManager::new("myapp");
//!
//!     // Create metrics
//!     let requests = manager.counter("requests_total", "Total requests");
//!     let active = manager.gauge("active_connections", "Active connections");
//!     let latency = manager.histogram("request_duration_seconds", "Request latency");
//!
//!     // Start metrics server (simple -- built-in endpoints only)
//!     manager.start_server("0.0.0.0:9090").await.unwrap();
//!
//!     // Record metrics
//!     requests.increment(1);
//!     active.set(42.0);
//!     latency.record(0.123);
//! }
//! ```
//!
//! ## Advanced Example (with custom routes, scaling, memory)
//!
//! Requires features: `metrics`, `http-server`, `scaling`, `memory`.
//!
//! ```rust,ignore
//! use std::sync::Arc;
//! use scalo::metrics::MetricsManager;
//! use scalo::scaling::{ScalingPressure, ScalingPressureConfig};
//! use scalo::memory::{MemoryGuard, MemoryGuardConfig};
//! use axum::{Router, routing::post};
//!
//! let mut mgr = MetricsManager::new("myapp");
//!
//! // Readiness callback
//! mgr.set_readiness_check(|| true);
//!
//! // Attach scaling pressure (/scaling/pressure starts serving it)
//! let scaling = Arc::new(ScalingPressure::new(ScalingPressureConfig::default(), vec![]));
//! mgr.set_scaling_pressure(scaling);
//!
//! // Attach memory guard (/memory/pressure starts serving it)
//! let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
//! mgr.set_memory_guard(guard);
//!
//! // Service-specific routes
//! let custom = Router::new()
//!     .route("/test", post(|| async { "ok" }));
//!
//! // Start with everything merged into one server
//! mgr.start_server_with_routes("0.0.0.0:9090", custom).await.unwrap();
//! ```

mod catalogue;
mod container;
pub mod labels;
pub mod manifest;
mod on_first_write;
#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
mod prefix;
mod process;
#[cfg(feature = "metrics")]
mod reresolve;
pub mod service;

pub use labels::{AuthFailureReason, FlushTrigger, TransportKind, ValidationFailureReason};

#[cfg(feature = "otel-metrics")]
pub(crate) mod otel;
#[cfg(feature = "otel-metrics")]
pub mod otel_types;

#[cfg(feature = "metrics")]
use std::net::SocketAddr;
#[cfg(all(feature = "metrics", any(feature = "scaling", feature = "memory")))]
use std::sync::RwLock;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// The `metrics` crate items an app and its tests name, so it needs no `metrics`
/// dependency of its own.
pub use metrics::{
    Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn, Key, KeyName, Label,
    LocalRecorderGuard, Metadata, Recorder, SharedString, Unit, counter, describe_counter,
    describe_gauge, describe_histogram, gauge, histogram, set_default_local_recorder,
    with_local_recorder,
};
use thiserror::Error;
#[cfg(feature = "metrics")]
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio_util::sync::{CancellationToken, DropGuard};

use crate::concurrency::{PeriodicTask, PeriodicWorker, TickError};

/// Readiness check callback type.
pub type ReadinessFn = Arc<dyn Fn() -> bool + Send + Sync>;

#[cfg_attr(
    not(feature = "metrics"),
    allow(dead_code, reason = "only the metrics listener answers /readyz")
)]
mod readiness;
#[cfg(all(test, feature = "metrics", feature = "transport"))]
pub(crate) mod test_recorder;
use readiness::ReadinessSlot;
#[cfg(test)]
use readiness::ReadyAnswer;
#[cfg(feature = "cli-service")]
pub(crate) use readiness::ServicePhase;

/// Shared slot the running server reads on every `/scaling/pressure`.
///
/// Same reason as [`ReadinessSlot`]: the route reads the slot per request
/// rather than capturing the value when the router is built, so
/// [`MetricsManager::set_scaling_pressure`] takes effect after the listener
/// has started.
#[cfg(all(feature = "metrics", feature = "scaling"))]
pub(crate) type ScalingPressureSlot = Arc<RwLock<Option<Arc<crate::scaling::ScalingPressure>>>>;

/// Shared slot the running server reads on every `/memory/pressure`.
///
/// Late-binding for the same reason as [`ScalingPressureSlot`].
#[cfg(all(feature = "metrics", feature = "memory"))]
type MemoryGuardSlot = Arc<RwLock<Option<Arc<crate::memory::MemoryGuard>>>>;

#[cfg(feature = "metrics")]
use metrics_exporter_prometheus::PrometheusHandle;

pub use container::ContainerMetrics;
pub use service::ServiceMetrics;
#[cfg(feature = "service-metrics")]
pub mod groups;
pub(crate) use manifest::Series;
pub use manifest::{ManifestResponse, MetricDescriptor, MetricRegistry, MetricType};
pub use process::ProcessMetrics;

#[cfg(feature = "otel-metrics")]
pub use otel_types::{OtelMetricsConfig, OtelProtocol};

/// Cloneable handle for rendering Prometheus metrics text.
///
/// Obtained via [`MetricsManager::render_handle`]. Safe to clone into
/// `axum` route handlers or share across tasks.
#[cfg(feature = "metrics")]
#[derive(Clone)]
pub struct RenderHandle(PrometheusHandle);

#[cfg(feature = "metrics")]
impl RenderHandle {
    /// Render current metrics in Prometheus text format.
    #[must_use]
    pub fn render(&self) -> String {
        render(&self.0)
    }
}

/// Metrics errors.
#[derive(Debug, Error)]
pub enum MetricsError {
    /// Failed to build metrics exporter.
    #[error("failed to build metrics exporter: {0}")]
    BuildError(String),

    /// Failed to start metrics server.
    #[error("failed to start metrics server: {0}")]
    ServerError(String),

    /// Server already running.
    #[error("metrics server already running")]
    AlreadyRunning,

    /// Server not running.
    #[error("metrics server not running")]
    NotRunning,
}

/// Metrics configuration.
#[derive(Debug, Clone)]
pub struct MetricsConfig {
    /// Metric namespace prefix.
    pub namespace: String,
    /// Enable process metrics collection.
    pub enable_process_metrics: bool,
    /// Enable container metrics collection.
    pub enable_container_metrics: bool,
    /// Update interval for auto-collected metrics.
    pub update_interval: Duration,
    /// How long a counter or histogram may go without an update before it
    /// leaves the Prometheus render. `None` keeps every series. Gauges never
    /// expire, because many are set once at startup.
    pub idle_timeout: Option<Duration>,
    /// OTel-specific configuration (only used when `otel-metrics` feature is enabled).
    #[cfg(feature = "otel-metrics")]
    pub otel: OtelMetricsConfig,
}

impl MetricsConfig {
    /// Configuration for one-shot CLI work that only needs the registry.
    ///
    /// Export is off: a `metrics-manifest` or `generate-artefacts` run has no
    /// telemetry to send and no collector to send it to.
    #[must_use]
    pub fn offline(namespace: &str) -> Self {
        Self {
            namespace: namespace.to_string(),
            enable_process_metrics: false,
            enable_container_metrics: false,
            #[cfg(feature = "otel-metrics")]
            otel: OtelMetricsConfig {
                enabled: false,
                ..OtelMetricsConfig::default()
            },
            ..Self::default()
        }
    }
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            namespace: String::new(),
            enable_process_metrics: true,
            enable_container_metrics: true,
            update_interval: Duration::from_secs(15),
            idle_timeout: None,
            #[cfg(feature = "otel-metrics")]
            otel: OtelMetricsConfig::default(),
        }
    }
}

/// Cascade-loadable metrics settings -- the consumer-facing subset of
/// [`MetricsConfig`].
///
/// Kept as a separate serde struct because `MetricsConfig` holds non-serde
/// fields (a `Duration`, cfg-gated OTel config). Loaded from the `metrics`
/// config section, mirroring the `from_cascade` pattern used by
/// `ScalingPressureConfig` / `SelfRegulationConfig`.
///
/// This type DECOUPLES the metric namespace from the app name: metric names
/// are BARE by default and a `{namespace}_` prefix is OPT-IN -- a consumer sets
/// `metrics.namespace` independently (commonly, but not necessarily, to their
/// app name). Differentiation between services is done via platform LABELS
/// (Prometheus job/instance, OTel `service.name`), not the metric name.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct MetricsSettings {
    /// Metric namespace prefix. Empty (the default) = bare metric names. Set it
    /// to opt into a `{namespace}_` prefix.
    #[serde(default)]
    pub namespace: String,

    /// Metrics server bind address, under `metrics.address`.
    ///
    /// Consumed by the CLI's `effective_metrics_addr()` fall-through when no
    /// `--metrics-addr`/`METRICS_ADDR` is given. `None` falls to the
    /// hard-coded default.
    #[serde(default)]
    pub address: Option<String>,

    /// OTLP push settings, under `metrics.otel`.
    #[cfg(feature = "otel-metrics")]
    #[serde(default)]
    pub otel: OtelMetricsConfig,

    /// Seconds between refreshes of the process and container gauges, under
    /// `metrics.update_interval_secs`. Unset, 15. 0 does not parse.
    #[serde(default)]
    pub update_interval_secs: Option<std::num::NonZeroU64>,

    /// Seconds a counter or histogram may go without an update before it
    /// leaves `/metrics`, under `metrics.idle_timeout_secs`. Unset, series
    /// never expire. 0 does not parse.
    #[serde(default)]
    pub idle_timeout_secs: Option<std::num::NonZeroU64>,
}

impl MetricsSettings {
    /// Load from the config cascade under the `metrics` key.
    ///
    /// Falls back to [`MetricsSettings::default()`] (bare namespace) if config
    /// is not initialised or the key is absent -- so an app that sets nothing
    /// gets bare metrics, never an `{app_name}_` prefix.
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the `metrics` section
    /// is present but does not parse.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        crate::cascade::section("metrics")
    }

    /// Convert cascade settings into a full [`MetricsConfig`].
    ///
    /// `service_name` supplies the OTel `service.name` resource attribute when
    /// config does not set one. Without it every service reports the same
    /// name and the telemetry cannot be told apart at the collector.
    #[must_use]
    pub fn into_config(
        self,
        #[cfg_attr(
            not(feature = "otel-metrics"),
            allow(unused_variables, reason = "read only with the `otel-metrics` feature")
        )]
        service_name: &str,
    ) -> MetricsConfig {
        #[cfg(feature = "otel-metrics")]
        let otel = {
            let mut otel = self.otel;
            if otel.service_name.is_empty() {
                otel.service_name = service_name.to_string();
            }
            otel
        };

        let defaults = MetricsConfig::default();
        MetricsConfig {
            namespace: self.namespace,
            update_interval: self
                .update_interval_secs
                .map_or(defaults.update_interval, |secs| {
                    Duration::from_secs(secs.get())
                }),
            idle_timeout: self
                .idle_timeout_secs
                .map(|secs| Duration::from_secs(secs.get())),
            #[cfg(feature = "otel-metrics")]
            otel,
            ..defaults
        }
    }
}

/// Meter provider retained for the flush on shutdown.
#[cfg(feature = "otel-metrics")]
static OTEL_METER_PROVIDER: std::sync::OnceLock<opentelemetry_sdk::metrics::SdkMeterProvider> =
    std::sync::OnceLock::new();

/// Flush and stop OTLP metric push, if it was wired up.
///
/// Bounded at two seconds so an unreachable collector cannot hold up a
/// shutdown. Pending measurements are dropped instead.
#[cfg(feature = "otel-metrics")]
pub fn shutdown_otel_export() {
    publish_held();
    if let Some(provider) = OTEL_METER_PROVIDER.get()
        && let Err(e) = provider.shutdown_with_timeout(std::time::Duration::from_secs(2))
    {
        tracing::debug!(error = %e, "OTel meter provider shutdown");
    }
}

/// The Prometheus handle of the recorder a manager installed globally. A
/// recorder installs once per process, so a later manager renders this one,
/// which every metric reaches, rather than an empty registry of its own.
#[cfg(feature = "metrics")]
static INSTALLED_PROM: std::sync::OnceLock<PrometheusHandle> = std::sync::OnceLock::new();

/// The namespace and idle timeout of the first manager to install.
#[cfg(feature = "metrics")]
static INSTALLED_SHAPE: std::sync::OnceLock<(String, Option<Duration>)> =
    std::sync::OnceLock::new();

/// Whether `config` asks for another namespace or idle timeout than the
/// installed recorder has.
#[cfg(feature = "metrics")]
fn unlike_installed(
    installed: Option<&(String, Option<Duration>)>,
    config: &MetricsConfig,
) -> bool {
    installed.is_some_and(|(namespace, idle)| {
        *namespace != config.namespace || *idle != config.idle_timeout
    })
}

/// Warn once when a later manager asks for settings the installed recorder
/// doesn't have.
#[cfg(feature = "metrics")]
fn warn_if_unlike_installed(config: &MetricsConfig) {
    static WARNED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
    if unlike_installed(INSTALLED_SHAPE.get(), config)
        && !WARNED.swap(true, std::sync::atomic::Ordering::Relaxed)
    {
        tracing::warn!(
            namespace = %config.namespace,
            "a second metrics manager renders the first one's recorder, whose namespace or \
             idle_timeout differs: its own settings and OTLP push are not used"
        );
    }
}

/// Install `recorder` globally and return the handle a manager renders: its
/// own `handle` when the install took, the installed one when an earlier
/// manager's did.
#[cfg(feature = "metrics")]
fn install_global<R>(recorder: R, handle: PrometheusHandle) -> PrometheusHandle
where
    R: metrics::Recorder + Sync + 'static,
{
    if metrics::set_global_recorder(recorder).is_ok() {
        // Only the first install succeeds, so this set does too.
        let _ = INSTALLED_PROM.set(handle.clone());
        return handle;
    }
    if let Some(installed) = INSTALLED_PROM.get() {
        tracing::debug!("global metrics recorder already installed; rendering the installed one");
        return installed.clone();
    }
    tracing::warn!(
        "a global metrics recorder from outside scalo is installed, so this manager's render() is empty"
    );
    handle
}

/// Install `recorder` under `namespace`'s prefix, or bare for an empty one.
#[cfg(feature = "metrics")]
fn install_prefixed<R>(namespace: &str, recorder: R, handle: PrometheusHandle) -> PrometheusHandle
where
    R: metrics::Recorder + Sync + 'static,
{
    if namespace.is_empty() {
        install_global(recorder, handle)
    } else {
        install_global(
            prefix::PrefixRecorder::new(namespace.to_string(), recorder),
            handle,
        )
    }
}

/// Scrape-only install, used when OTLP is switched off or its exporter cannot
/// be built. Losing the push path must never cost the `/metrics` endpoint.
#[cfg(all(feature = "metrics", feature = "otel-metrics"))]
fn install_prom_only(
    namespace: &str,
    recorder: PromRecorder,
    handle: PrometheusHandle,
) -> PrometheusHandle {
    install_prefixed(namespace, recorder, handle)
}

/// The Prometheus recorder to install as scrape backend.
#[cfg(feature = "metrics")]
type PromRecorder = reresolve::ReResolveRecorder<metrics_exporter_prometheus::PrometheusRecorder>;

/// A Prometheus recorder that drops counters and histograms idle past
/// `idle_timeout` from the render, and its handle. Gauges are exempt: build
/// info and config values are set once at startup and never touched again.
/// With a timeout, counter and histogram handles look their series up on
/// each write, so a handle held across an expiry brings its series back.
#[cfg(feature = "metrics")]
fn prometheus_recorder(idle_timeout: Option<Duration>) -> (PromRecorder, PrometheusHandle) {
    use metrics_util::MetricKindMask;
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new()
        .idle_timeout(
            MetricKindMask::COUNTER | MetricKindMask::HISTOGRAM,
            idle_timeout,
        )
        .build_recorder();
    let handle = recorder.handle();
    (
        reresolve::ReResolveRecorder::new(recorder, idle_timeout.is_some()),
        handle,
    )
}

/// Intermediate struct to pass recorder setup results across cfg boundaries.
struct RecorderSetup {
    #[cfg(feature = "metrics")]
    prom_handle: Option<PrometheusHandle>,
    #[cfg(feature = "otel-metrics")]
    otel_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
}

/// Install the metrics recorder(s) for the enabled features. When both
/// `metrics` and `otel-metrics` are on, composes both into one global
/// recorder via `metrics-util` `FanoutBuilder`. OTLP push goes through
/// `transport` when one is given.
fn install_recorders(
    config: &MetricsConfig,
    #[cfg(feature = "transport-otlp")] transport: Option<Arc<crate::transport::OtlpTransport>>,
) -> RecorderSetup {
    // A recorder installs once per process, so a later manager renders it and
    // builds no OTLP push or meter provider of its own.
    #[cfg(feature = "metrics")]
    if let Some(installed) = INSTALLED_PROM.get() {
        warn_if_unlike_installed(config);
        return RecorderSetup {
            prom_handle: Some(installed.clone()),
            #[cfg(feature = "otel-metrics")]
            otel_provider: None,
        };
    }
    #[cfg(feature = "metrics")]
    let _ = INSTALLED_SHAPE.set((config.namespace.clone(), config.idle_timeout));
    // --- Prometheus only (no OTel) ---
    #[cfg(all(feature = "metrics", not(feature = "otel-metrics")))]
    {
        // The handle shares the inner Prometheus registry, so it renders the
        // (prefixed) names too.
        let (recorder, handle) = prometheus_recorder(config.idle_timeout);
        // Namespace prefixing happens in ONE place -- the prefix layer on the
        // global recorder. Empty namespace -> install bare.
        RecorderSetup {
            prom_handle: Some(install_prefixed(&config.namespace, recorder, handle)),
        }
    }

    // --- OTel only (no Prometheus) ---
    #[cfg(all(feature = "otel-metrics", not(feature = "metrics")))]
    {
        if !config.otel.is_active() {
            otel_types::log_inactive(&config.otel);
            return RecorderSetup {
                otel_provider: None,
            };
        }
        // `build_otel_recorder`'s first arg is the OTel instrumentation SCOPE
        // name (the meter name), NOT an instrument-name prefix. Pass the real
        // namespace so scope identity is preserved. Instrument-name prefixing
        // is done uniformly by the prefix layer below, so there is no
        // double-prefix on instrument names.
        match otel::build_otel_recorder(
            &config.namespace,
            &config.otel,
            #[cfg(feature = "transport-otlp")]
            transport,
        ) {
            Ok((otel_recorder, provider)) => {
                opentelemetry::global::set_meter_provider(provider.clone());
                let _ = OTEL_METER_PROVIDER.set(provider.clone());
                if config.namespace.is_empty() {
                    if let Err(e) = metrics::set_global_recorder(otel_recorder) {
                        tracing::warn!(error = %e, "global metrics recorder already installed; keeping existing");
                    }
                } else {
                    let prefixed =
                        prefix::PrefixRecorder::new(config.namespace.clone(), otel_recorder);
                    if let Err(e) = metrics::set_global_recorder(prefixed) {
                        tracing::warn!(error = %e, "global metrics recorder already installed; keeping existing");
                    }
                }
                RecorderSetup {
                    otel_provider: Some(provider),
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "Failed to build OTel metrics recorder");
                RecorderSetup {
                    otel_provider: None,
                }
            }
        }
    }

    // --- Both Prometheus + OTel (Fanout) ---
    #[cfg(all(feature = "metrics", feature = "otel-metrics"))]
    {
        // Build Prometheus recorder (without installing globally)
        let (prom_recorder, prom_handle) = prometheus_recorder(config.idle_timeout);

        if !config.otel.is_active() {
            otel_types::log_inactive(&config.otel);
            return RecorderSetup {
                prom_handle: Some(install_prom_only(
                    &config.namespace,
                    prom_recorder,
                    prom_handle,
                )),
                otel_provider: None,
            };
        }

        // Build OTel recorder. Scope name = real namespace (see OTel-only path);
        // instrument-name prefixing is done once by the prefix layer that wraps
        // the composed recorder, so there is no double-prefix.
        match otel::build_otel_recorder(
            &config.namespace,
            &config.otel,
            #[cfg(feature = "transport-otlp")]
            transport,
        ) {
            Ok((otel_recorder, provider)) => {
                opentelemetry::global::set_meter_provider(provider.clone());
                let _ = OTEL_METER_PROVIDER.set(provider.clone());

                // Compose via Fanout: both recorders receive every measurement.
                // The prom handle was taken from the inner prom recorder above,
                // so it renders the (prefixed) names too.
                let fanout = metrics_util::layers::FanoutBuilder::default()
                    .add_recorder(prom_recorder)
                    .add_recorder(otel_recorder)
                    .build();

                RecorderSetup {
                    prom_handle: Some(install_prefixed(&config.namespace, fanout, prom_handle)),
                    otel_provider: Some(provider),
                }
            }
            Err(e) => {
                // Fallback: just Prometheus if OTel fails
                tracing::warn!(error = %e, "Failed to build OTel recorder, falling back to Prometheus only");
                RecorderSetup {
                    prom_handle: Some(install_prom_only(
                        &config.namespace,
                        prom_recorder,
                        prom_handle,
                    )),
                    otel_provider: None,
                }
            }
        }
    }
}

/// How long [`MetricsManager::stop_server`] waits for open connections.
pub const SERVER_STOP_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

/// What stops when its last holder drops it: the listener, the histogram
/// upkeep, the gauge refresh and OTLP push.
#[derive(Default)]
struct Background {
    shutdown_tx: Option<oneshot::Sender<()>>,
    /// The listener task, awaited on stop so the port is closed when `stop_server` returns.
    server_task: Option<tokio::task::JoinHandle<()>>,
    #[cfg(feature = "otel-metrics")]
    otel_provider: Option<opentelemetry_sdk::metrics::SdkMeterProvider>,
    /// Stops the process and container gauge refresh when dropped. It runs
    /// while OTLP push or the server does, whichever started it.
    gauge_refresh: Option<DropGuard>,
    /// Stops the histogram [`Upkeep`] when dropped.
    #[cfg(feature = "metrics")]
    upkeep: Option<DropGuard>,
}

/// Keeps a manager's listener, gauge refresh and OTLP push running after the
/// manager is dropped.
#[cfg(feature = "cli-service")]
pub(crate) struct BackgroundHold(
    #[allow(dead_code, reason = "held for its drop")] Arc<Mutex<Background>>,
);

/// Metrics manager handling Prometheus and/or OTel exposition.
pub struct MetricsManager {
    #[cfg(feature = "metrics")]
    handle: Option<PrometheusHandle>,
    config: MetricsConfig,
    background: Arc<Mutex<Background>>,
    process_metrics: Option<ProcessMetrics>,
    container_metrics: Option<ContainerMetrics>,
    readiness_fn: ReadinessSlot,
    registry: MetricRegistry,
    #[cfg(all(feature = "metrics", feature = "scaling"))]
    scaling_pressure: ScalingPressureSlot,
    #[cfg(all(feature = "metrics", feature = "memory"))]
    memory_guard: MemoryGuardSlot,
}

impl MetricsManager {
    /// Create a new metrics manager with the given namespace.
    #[must_use]
    pub fn new(namespace: &str) -> Self {
        Self::with_config(MetricsConfig {
            namespace: namespace.to_string(),
            ..Default::default()
        })
    }

    /// Test constructor that skips the global recorder install.
    ///
    /// The global recorder installs once per process. Parallel `new()` calls
    /// race and all but the first panic with `SetRecorderError`. Skipping it
    /// makes `metrics!` macros no-ops (documented behaviour with no recorder)
    /// while registry tracking, descriptor push, and namespace logic -- what
    /// tests actually verify -- still work.
    #[cfg(test)]
    pub(crate) fn new_for_test(namespace: &str) -> Self {
        let config = MetricsConfig {
            namespace: namespace.to_string(),
            enable_process_metrics: false,
            enable_container_metrics: false,
            ..Default::default()
        };

        let registry = MetricRegistry::new(&config.namespace);

        Self {
            #[cfg(feature = "metrics")]
            handle: None,
            registry,
            config,
            background: Arc::default(),
            process_metrics: None,
            container_metrics: None,
            readiness_fn: ReadinessSlot::default(),
            #[cfg(all(feature = "metrics", feature = "scaling"))]
            scaling_pressure: ScalingPressureSlot::default(),
            #[cfg(all(feature = "metrics", feature = "memory"))]
            memory_guard: MemoryGuardSlot::default(),
        }
    }

    /// Create a metrics manager with custom configuration.
    ///
    /// Installs the appropriate recorder(s) based on enabled features:
    /// - `metrics` only: Prometheus recorder
    /// - `otel-metrics` only: OTel recorder (OTLP push)
    /// - Both: Fanout recorder (Prometheus scrape + OTel OTLP push)
    ///
    /// With OTLP push on, the process and container gauges refresh every
    /// `update_interval` from here on, with no server needed.
    #[must_use]
    pub fn with_config(config: MetricsConfig) -> Self {
        let setup = install_recorders(
            &config,
            #[cfg(feature = "transport-otlp")]
            None,
        );
        Self::assemble(config, setup)
    }

    /// Create a metrics manager that pushes OTLP metrics through `transport`,
    /// on its connection, TLS, proxy and headers, instead of
    /// `config.otel.endpoint`, `protocol` and `headers`.
    ///
    /// Sets `config.otel.via_transport`. Push still follows
    /// `config.otel.enabled`, needs a Tokio runtime, and runs with no
    /// `/metrics` server, refreshing the process and container gauges itself.
    /// The transport's logs are unaffected.
    #[cfg(all(feature = "otel-metrics", feature = "transport-otlp"))]
    #[must_use]
    pub fn with_otlp_transport(
        mut config: MetricsConfig,
        transport: Arc<crate::transport::OtlpTransport>,
    ) -> Self {
        config.otel.via_transport = true;
        let setup = install_recorders(&config, Some(transport));
        Self::assemble(config, setup)
    }

    /// The manager around the installed recorders, its gauge refresh started
    /// when OTLP push runs.
    fn assemble(config: MetricsConfig, setup: RecorderSetup) -> Self {
        let process_metrics = if config.enable_process_metrics {
            Some(ProcessMetrics::new(&config.namespace))
        } else {
            None
        };

        let container_metrics = if config.enable_container_metrics {
            Some(ContainerMetrics::new(&config.namespace))
        } else {
            None
        };

        let registry = MetricRegistry::new(&config.namespace);

        let mut manager = Self {
            #[cfg(feature = "metrics")]
            handle: setup.prom_handle,
            registry,
            config,
            background: Arc::default(),
            process_metrics,
            container_metrics,
            readiness_fn: ReadinessSlot::default(),
            #[cfg(all(feature = "metrics", feature = "scaling"))]
            scaling_pressure: ScalingPressureSlot::default(),
            #[cfg(all(feature = "metrics", feature = "memory"))]
            memory_guard: MemoryGuardSlot::default(),
        };
        catalogue::describe_library(&manager.registry);
        #[cfg(feature = "otel-metrics")]
        {
            manager.background().otel_provider = setup.otel_provider;
        }
        if manager.exporting() {
            manager.start_gauge_refresh();
        }
        #[cfg(feature = "metrics")]
        if let Some(handle) = &manager.handle {
            manager.start_upkeep(handle.clone());
        }
        manager
    }

    /// Run the histogram [`Upkeep`] on the current Tokio runtime, in place of
    /// one started earlier, whose runtime may be gone. With no runtime none
    /// starts until a listener does.
    #[cfg(feature = "metrics")]
    fn start_upkeep(&self, handle: PrometheusHandle) {
        if tokio::runtime::Handle::try_current().is_ok() {
            self.background().upkeep = Some(spawn_upkeep(handle));
        }
    }

    /// Whether this manager's OTLP push is running.
    fn exporting(&self) -> bool {
        #[cfg(feature = "otel-metrics")]
        let exporting = self.background().otel_provider.is_some();
        #[cfg(not(feature = "otel-metrics"))]
        let exporting = false;
        exporting
    }

    fn background(&self) -> MutexGuard<'_, Background> {
        self.background
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Keep the listener, gauge refresh and OTLP push running until the hold
    /// is dropped, whatever becomes of this manager.
    #[cfg(feature = "cli-service")]
    pub(crate) fn hold_background(&self) -> BackgroundHold {
        BackgroundHold(Arc::clone(&self.background))
    }

    /// Refresh the process and container gauges, and what sources hold
    /// unacknowledged, every `update_interval`. The first is at once. Nothing
    /// starts when it already runs, there is nothing to refresh or no Tokio
    /// runtime to run it on.
    fn start_gauge_refresh(&mut self) {
        let nothing_to_refresh = !cfg!(all(feature = "transport", feature = "metrics"))
            && self.process_metrics.is_none()
            && self.container_metrics.is_none();
        if self.background().gauge_refresh.is_some()
            || nothing_to_refresh
            || tokio::runtime::Handle::try_current().is_err()
        {
            return;
        }
        // A zero period panics the timer.
        if self.config.update_interval.is_zero() {
            tracing::warn!(
                "metrics update_interval is 0; the process and container gauges are not refreshed, \
                 and an OTLP push has no held acknowledgements"
            );
            return;
        }
        let stop = CancellationToken::new();
        let gauges = GaugeRefresh {
            process_metrics: self.process_metrics.clone(),
            container_metrics: self.container_metrics.clone(),
        };
        PeriodicWorker::spawn_immediate(gauges, self.config.update_interval, stop.clone());
        self.background().gauge_refresh = Some(stop.drop_guard());
    }

    /// Create a counter metric.
    ///
    /// Automatically registers a [`MetricDescriptor`] in the manifest registry
    /// with empty labels and `group = "custom"`.
    #[must_use]
    pub fn counter(&self, name: &str, description: &str) -> Counter {
        self.counter_with_labels(name, description, &[], "custom")
    }

    /// Create a counter with label keys and group metadata for the manifest.
    ///
    /// The `labels` parameter declares label **key names** for the manifest.
    /// The returned `Counter` is label-free, and with `labels` its series starts at
    /// its first write -- apply label values at recording time via
    /// `metrics::counter!(key, "label" => value)`.
    #[must_use]
    pub fn counter_with_labels(
        &self,
        name: &str,
        description: &str,
        labels: &[&str],
        group: &str,
    ) -> Counter {
        // The BARE name throughout: the prefix layer on the global recorder
        // and the registry each apply the namespace once, so they match.
        let series = Series::counter(name, description).labels(labels);
        self.registry.describe(group, &[series]);
        if labels.is_empty() {
            metrics::counter!(name.to_string())
        } else {
            on_first_write::counter(name)
        }
    }

    /// Create a gauge metric.
    ///
    /// Automatically registers a [`MetricDescriptor`] in the manifest registry
    /// with empty labels and `group = "custom"`.
    #[must_use]
    pub fn gauge(&self, name: &str, description: &str) -> Gauge {
        self.gauge_with_labels(name, description, &[], "custom")
    }

    /// Create a gauge with label keys and group metadata for the manifest. With
    /// `labels`, the label-free series of the handle starts at its first write.
    #[must_use]
    pub fn gauge_with_labels(
        &self,
        name: &str,
        description: &str,
        labels: &[&str],
        group: &str,
    ) -> Gauge {
        let series = Series::gauge(name, description).labels(labels);
        self.registry.describe(group, &[series]);
        if labels.is_empty() {
            metrics::gauge!(name.to_string())
        } else {
            on_first_write::gauge(name)
        }
    }

    /// Create a histogram metric with default buckets.
    ///
    /// Automatically registers a [`MetricDescriptor`] in the manifest registry
    /// with empty labels and `group = "custom"`.
    #[must_use]
    pub fn histogram(&self, name: &str, description: &str) -> Histogram {
        self.histogram_with_labels(name, description, &[], "custom", None)
    }

    /// Create a histogram with label keys, group, and optional buckets for the
    /// manifest. With `labels`, the label-free series of the handle starts at its
    /// first write.
    #[must_use]
    pub fn histogram_with_labels(
        &self,
        name: &str,
        description: &str,
        labels: &[&str],
        group: &str,
        buckets: Option<&[f64]>,
    ) -> Histogram {
        let series = Series::histogram(name, description)
            .labels(labels)
            .buckets(buckets);
        self.registry.describe(group, &[series]);
        if labels.is_empty() {
            metrics::histogram!(name.to_string())
        } else {
            on_first_write::histogram(name)
        }
    }

    /// Create a histogram metric with custom buckets.
    ///
    /// **Note:** The `buckets` parameter is captured in the manifest registry
    /// but ignored by the `metrics` crate at runtime (buckets are set
    /// globally at recorder installation time).
    #[must_use]
    pub fn histogram_with_buckets(
        &self,
        name: &str,
        description: &str,
        buckets: &[f64],
    ) -> Histogram {
        self.histogram_with_labels(name, description, &[], "custom", Some(buckets))
    }

    /// Get the Prometheus metrics output.
    ///
    /// Returns the rendered Prometheus text format. Only available when
    /// the `metrics` feature is enabled.
    #[cfg(feature = "metrics")]
    #[must_use]
    pub fn render(&self) -> String {
        self.handle.as_ref().map_or_else(String::new, render)
    }

    /// Cloneable render handle for route handlers. `Send + Sync + Clone` --
    /// safe to move into `axum` handlers or share across tasks.
    ///
    /// Returns `None` if no Prometheus recorder is installed.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// let mut mgr = MetricsManager::new("myapp");
    /// let render = mgr.render_handle().expect("recorder installed");
    ///
    /// // Use in axum route
    /// let route = axum::Router::new().route("/metrics", axum::routing::get(move || {
    ///     let r = render.clone();
    ///     async move { r() }
    /// }));
    ///
    /// mgr.start_server_with_routes("0.0.0.0:9090", route).await?;
    /// ```
    #[cfg(feature = "metrics")]
    #[must_use]
    pub fn render_handle(&self) -> Option<RenderHandle> {
        self.handle.clone().map(RenderHandle)
    }

    /// Set a readiness check callback.
    ///
    /// When set, `/readyz` calls this function and returns 503 Service
    /// Unavailable if it returns `false`. Without a callback, the endpoint
    /// returns 200 once the service is running.
    ///
    /// Takes effect immediately whether or not the server is already running,
    /// because the callback lives in a slot the request handler reads rather
    /// than a value the server task captured at start.
    pub fn set_readiness_check(&mut self, f: impl Fn() -> bool + Send + Sync + 'static) {
        self.readiness_fn.set_check(Arc::new(f));
    }

    /// Install a readiness check that is already shared.
    #[cfg(feature = "cli-service")]
    pub(crate) fn set_readiness_fn(&self, check: ReadinessFn) {
        self.readiness_fn.set_check(check);
    }

    /// Move the service to `phase`, which `/readyz` reads before the check.
    #[cfg(feature = "cli-service")]
    pub(crate) fn set_service_phase(&self, phase: ServicePhase) {
        self.readiness_fn.set_phase(phase);
    }

    /// Attach a `ScalingPressure` instance.
    ///
    /// Once set, `/scaling/pressure` on the metrics listener returns the
    /// current pressure value as plain text, whichever of
    /// [`start_server`](Self::start_server) or `start_server_with_routes`
    /// started it. Until then it returns 404.
    ///
    /// Takes effect immediately whether or not the server is already running,
    /// because the route reads a slot rather than a value captured at start.
    /// An app that builds its pressure after the runtime is up -- the only
    /// order most apps can achieve -- still gets served.
    #[cfg(all(feature = "metrics", feature = "scaling"))]
    pub fn set_scaling_pressure(&mut self, sp: Arc<crate::scaling::ScalingPressure>) {
        *self
            .scaling_pressure
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(sp);
    }

    /// The slot `/scaling/pressure` answers from, shared rather than copied, so
    /// a reader sees whichever pressure was attached last.
    #[cfg(all(feature = "cli-service", feature = "service-metrics"))]
    pub(crate) fn scaling_pressure_slot(&self) -> ScalingPressureSlot {
        Arc::clone(&self.scaling_pressure)
    }

    /// Attach a `MemoryGuard` instance.
    ///
    /// When set and using `start_server_with_routes`, `/memory/pressure`
    /// returns the current memory status. Until then it returns 404.
    ///
    /// Late-binds the same way [`set_scaling_pressure`](Self::set_scaling_pressure)
    /// does.
    #[cfg(all(feature = "metrics", feature = "memory"))]
    pub fn set_memory_guard(&mut self, mg: Arc<crate::memory::MemoryGuard>) {
        *self
            .memory_guard
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(mg);
    }

    /// Update the process and container gauges, and those of what sources hold
    /// unacknowledged.
    pub fn update(&self) {
        publish_held();
        if let Some(ref pm) = self.process_metrics {
            pm.update();
        }
        if let Some(ref cm) = self.container_metrics {
            cm.update();
        }
    }

    /// Start the metrics HTTP server.
    ///
    /// This is the OBSERVABILITY port -- the one the deployment contract
    /// advertises and Prometheus scrapes. It serves `/metrics`,
    /// `/metrics/manifest`, `/livez` and `/readyz` -- no aliases, and no
    /// startup route (a `startupProbe` targets `/livez`). With the `scaling`
    /// feature it also serves `/scaling/pressure`, 404 until
    /// `set_scaling_pressure` attaches one.
    ///
    #[cfg_attr(
        feature = "http-server",
        doc = "Not to be confused with [`HttpServer`](crate::http_server::HttpServer), \
               which is an optional extra listener for the app's own routes and does not \
               serve `/metrics`."
    )]
    ///
    /// Only available when the `metrics` feature is enabled (for scraping).
    ///
    /// # Errors
    ///
    /// Returns an error if the server fails to start.
    #[cfg(feature = "metrics")]
    pub async fn start_server(&mut self, addr: &str) -> Result<(), MetricsError> {
        if self.background().shutdown_tx.is_some() {
            return Err(MetricsError::AlreadyRunning);
        }

        let addr: SocketAddr = addr
            .parse()
            .map_err(|e| MetricsError::ServerError(format!("invalid address: {e}")))?;

        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| MetricsError::ServerError(e.to_string()))?;

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        self.background().shutdown_tx = Some(shutdown_tx);

        let handle = self
            .handle
            .as_ref()
            .ok_or_else(|| {
                MetricsError::ServerError(
                    "Prometheus handle not configured -- MetricsManager was created without a recorder".into(),
                )
            })?
            .clone();
        self.start_gauge_refresh();
        self.start_upkeep(handle.clone());
        let readiness_fn = self.readiness_fn.clone();
        #[cfg(feature = "scaling")]
        let scaling_pressure = self.scaling_pressure.clone();

        let registry = self.registry();

        let task = tokio::spawn(async move {
            run_server(
                listener,
                handle,
                registry,
                shutdown_rx,
                readiness_fn,
                #[cfg(feature = "scaling")]
                scaling_pressure,
            )
            .await;
        });
        self.background().server_task = Some(task);

        Ok(())
    }

    /// Start the metrics HTTP server with additional custom routes.
    ///
    /// Serves the same built-in endpoints as [`start_server`](Self::start_server),
    /// with the same answers: `/metrics`, `/metrics/manifest`, `/livez`,
    /// `/readyz`, and `/scaling/pressure` with the `scaling` feature.
    ///
    /// Additionally:
    /// - `/memory/pressure` returns memory status JSON once
    ///   [`set_memory_guard`](Self::set_memory_guard) has been called, and 404
    ///   until then.
    /// - Any routes in `extra_routes` are merged (service-specific endpoints).
    ///
    /// Requires both `metrics` and `http-server` features.
    ///
    /// # Errors
    ///
    /// Returns an error if the server fails to start.
    #[cfg(all(feature = "metrics", feature = "http-server"))]
    pub async fn start_server_with_routes(
        &mut self,
        addr: &str,
        extra_routes: axum::Router,
    ) -> Result<(), MetricsError> {
        if self.background().shutdown_tx.is_some() {
            return Err(MetricsError::AlreadyRunning);
        }

        let addr: SocketAddr = addr
            .parse()
            .map_err(|e| MetricsError::ServerError(format!("invalid address: {e}")))?;

        let listener = TcpListener::bind(addr)
            .await
            .map_err(|e| MetricsError::ServerError(e.to_string()))?;

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        self.background().shutdown_tx = Some(shutdown_tx);

        let handle = self
            .handle
            .as_ref()
            .ok_or_else(|| {
                MetricsError::ServerError(
                    "Prometheus handle not configured -- MetricsManager was created without a recorder".into(),
                )
            })?
            .clone();
        self.start_gauge_refresh();
        self.start_upkeep(handle.clone());

        let app = self.build_router(handle, extra_routes);

        let task = tokio::spawn(async move {
            run_axum_server(listener, app, shutdown_rx).await;
        });
        self.background().server_task = Some(task);

        Ok(())
    }

    /// Build the router `start_server_with_routes` serves: the built-in
    /// endpoints, the pressure endpoints, then the caller's own routes.
    #[cfg(all(feature = "metrics", feature = "http-server"))]
    fn build_router(&self, handle: PrometheusHandle, extra_routes: axum::Router) -> axum::Router {
        let readiness_fn = self.readiness_fn.clone();
        let registry_handle = self.registry();

        let app = axum::Router::new()
            .route(
                "/metrics/manifest",
                axum::routing::get(move || {
                    let reg = registry_handle.clone();
                    async move {
                        (
                            [(axum::http::header::CONTENT_TYPE, "application/json")],
                            serde_json::to_string(&reg.manifest()).unwrap_or_default(),
                        )
                    }
                }),
            )
            .route(
                "/metrics",
                axum::routing::get(move || {
                    let h = handle.clone();
                    async move { render(&h) }
                }),
            )
            // /livez and /readyz are the whole probe surface. No aliases, and
            // no startup route -- a startupProbe targets /livez, since
            // Kubernetes suspends liveness until the startup probe passes.
            .route(
                "/livez",
                axum::routing::get(|| async {
                    (
                        [(axum::http::header::CONTENT_TYPE, "application/json")],
                        crate::probe::ALIVE,
                    )
                }),
            )
            .route(
                "/readyz",
                axum::routing::get(move || {
                    let rf = readiness_fn.clone();
                    async move { readiness_response(&rf) }
                }),
            );

        // The pressure endpoints are mounted unconditionally and read their
        // slot per request. Mounting them only for what was attached before
        // the listener started is what made a post-start attach unreachable.
        #[cfg(feature = "scaling")]
        let app = {
            let slot = self.scaling_pressure.clone();
            app.route(
                "/scaling/pressure",
                axum::routing::get(move || {
                    let slot = slot.clone();
                    async move { scaling_pressure_response(&slot) }
                }),
            )
        };

        #[cfg(feature = "memory")]
        let app = {
            let slot = self.memory_guard.clone();
            app.route(
                "/memory/pressure",
                axum::routing::get(move || {
                    let slot = slot.clone();
                    async move { memory_pressure_response(&slot) }
                }),
            )
        };

        app.merge(extra_routes)
    }

    /// Stop the metrics server, and the gauge refresh unless OTLP push runs.
    ///
    /// Returns once the listener is closed, waiting up to
    /// [`SERVER_STOP_WAIT`] for open connections to finish before aborting them.
    ///
    /// # Errors
    ///
    /// Returns an error if the server is not running.
    pub async fn stop_server(&mut self) -> Result<(), MetricsError> {
        let (tx, task) = {
            let mut background = self.background();
            (background.shutdown_tx.take(), background.server_task.take())
        };
        if let Some(tx) = tx {
            let _ = tx.send(());
            if let Some(mut task) = task
                && tokio::time::timeout(SERVER_STOP_WAIT, &mut task)
                    .await
                    .is_err()
            {
                task.abort();
                let _ = task.await;
            }
            if !self.exporting() {
                self.background().gauge_refresh = None;
            }
            Ok(())
        } else {
            Err(MetricsError::NotRunning)
        }
    }

    /// Gracefully shut down the OTel provider (flushes pending exports), and
    /// the gauge refresh unless the server runs.
    ///
    /// Call this before application exit to ensure all metrics are exported.
    #[cfg(feature = "otel-metrics")]
    pub fn shutdown_otel(&mut self) {
        publish_held();
        let provider = self.background().otel_provider.take();
        if let Some(provider) = provider
            && let Err(e) = provider.shutdown()
        {
            tracing::warn!(error = %e, "OTel provider shutdown error");
        }
        let mut background = self.background();
        if background.shutdown_tx.is_none() {
            background.gauge_refresh = None;
        }
    }

    /// Set application version and git commit for the manifest.
    ///
    /// Uses interior mutability (writes through the registry's `Arc<RwLock>`),
    /// so only `&self` is needed. The first `groups::AppMetrics::new()` on this
    /// manager records it too (`service-metrics` feature). This call overrides
    /// the manifest's copy only, not the `info` gauge.
    pub fn set_build_info(&self, version: &str, commit: &str) {
        self.registry.set_build_info(version, commit);
    }

    /// Set operational use cases for a metric (by BARE name).
    ///
    /// Pass the bare metric name (no namespace prefix). The registry applies
    /// the namespace internally. No-op if the metric is not found.
    pub fn set_use_cases(&self, metric_name: &str, use_cases: &[&str]) {
        self.registry.set_use_cases(metric_name, use_cases);
    }

    /// Set the suggested Grafana panel type for a metric (by BARE name).
    ///
    /// Pass the bare metric name (no namespace prefix). The registry applies
    /// the namespace internally. No-op if the metric is not found.
    pub fn set_dashboard_hint(&self, metric_name: &str, hint: &str) {
        self.registry.set_dashboard_hint(metric_name, hint);
    }

    /// Get a cloneable handle to the metric registry.
    ///
    /// Use this to pass into route handlers. The handle is `Clone + Send + Sync`.
    /// Call before starting the server, consistent with the `render_handle()` pattern.
    #[must_use]
    pub fn registry(&self) -> MetricRegistry {
        self.registry.clone()
    }

    /// Get the configured namespace (e.g. `myapp`), or empty for bare names.
    ///
    /// Metric names are bare by default. When this namespace is non-empty,
    /// the prefix layer on the global recorder prepends `{namespace}_` to
    /// every emitted metric name, and the manifest registry mirrors it. Callers
    /// must NOT pre-prefix names themselves -- that would double-prefix.
    #[must_use]
    pub fn namespace(&self) -> &str {
        &self.config.namespace
    }
}

/// Run the metrics HTTP server.
#[cfg(feature = "metrics")]
async fn run_server(
    listener: TcpListener,
    handle: PrometheusHandle,
    registry: MetricRegistry,
    mut shutdown_rx: oneshot::Receiver<()>,
    readiness_fn: ReadinessSlot,
    #[cfg(feature = "scaling")] scaling_pressure: ScalingPressureSlot,
) {
    let connections = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
    // Owned, so connections still open at shutdown are aborted with the loop.
    let mut tasks = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                break;
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
            result = listener.accept() => {
                let stream = match result {
                    Ok((stream, _)) => stream,
                    Err(e) => {
                        crate::accept::pause_after_error("metrics", &e).await;
                        continue;
                    }
                };
                // Over the cap the connection is closed unanswered.
                let Ok(permit) = Arc::clone(&connections).try_acquire_owned() else {
                    metrics::counter!("metrics_server_connections_refused_total").increment(1);
                    continue;
                };
                let handle = handle.clone();
                let registry = registry.clone();
                let readiness_fn = readiness_fn.clone();
                #[cfg(feature = "scaling")]
                let scaling_pressure = scaling_pressure.clone();
                tasks.spawn(async move {
                    let _permit = permit;
                    handle_connection(
                        stream,
                        handle,
                        registry,
                        readiness_fn,
                        #[cfg(feature = "scaling")]
                        scaling_pressure,
                    )
                    .await;
                });
            }
        }
    }
}

/// How often a manager drains recorded histogram samples into their buckets. A
/// recorder built with `build_recorder` keeps every sample until a render or
/// an upkeep runs, so an unscraped service would hold them all.
#[cfg(feature = "metrics")]
const PROMETHEUS_UPKEEP_INTERVAL: Duration = Duration::from_secs(5);

/// Run the histogram [`Upkeep`] every [`PROMETHEUS_UPKEEP_INTERVAL`], the
/// first at once, until the returned guard drops.
#[cfg(feature = "metrics")]
fn spawn_upkeep(handle: PrometheusHandle) -> DropGuard {
    let stop = CancellationToken::new();
    PeriodicWorker::spawn_immediate(Upkeep(handle), PROMETHEUS_UPKEEP_INTERVAL, stop.clone());
    stop.drop_guard()
}

/// `handle`'s metrics as Prometheus text, with the held gauges read now.
#[cfg(feature = "metrics")]
fn render(handle: &PrometheusHandle) -> String {
    publish_held();
    handle.render()
}

/// Set the gauges of what sources hold unacknowledged.
fn publish_held() {
    #[cfg(all(feature = "transport", feature = "metrics"))]
    crate::transport::ack::publish_held();
}

/// Sets the process and container gauges from the host on each tick, and those
/// of what sources hold unacknowledged.
struct GaugeRefresh {
    process_metrics: Option<ProcessMetrics>,
    container_metrics: Option<ContainerMetrics>,
}

impl PeriodicTask for GaugeRefresh {
    async fn tick(&mut self) -> Result<(), TickError> {
        publish_held();
        // The sysinfo refresh and cgroup reads are blocking file I/O.
        grippo::tokio::off_worker(|| {
            if let Some(pm) = &self.process_metrics {
                pm.update();
            }
            if let Some(cm) = &self.container_metrics {
                cm.update();
            }
        });
        Ok(())
    }
}

/// Drains recorded histogram samples into their series and frees the drained
/// blocks.
///
/// The recorder hands drained blocks to crossbeam's epoch collector, which
/// frees them once its epoch has moved on twice. A flush moves it on once and
/// frees 8 bags at most, and an idle service does no other work that would, so
/// each tick flushes [`UPKEEP_FLUSHES`] times.
#[cfg(feature = "metrics")]
struct Upkeep(PrometheusHandle);

/// Enough to free about 13 million drained samples a tick.
#[cfg(feature = "metrics")]
const UPKEEP_FLUSHES: usize = 16;

#[cfg(feature = "metrics")]
impl PeriodicTask for Upkeep {
    async fn tick(&mut self) -> Result<(), TickError> {
        grippo::tokio::off_worker(|| {
            self.0.run_upkeep();
            for _ in 0..UPKEEP_FLUSHES {
                crossbeam_epoch::pin().flush();
            }
        });
        Ok(())
    }
}

/// Longest request line we will read before giving up.
///
/// A probe or a scrape sends a short line. Anything past this is either broken
/// or hostile. Without the cap, `read_line` appends until it sees a newline, so
/// a client that opens a socket and streams bytes without one grows the buffer
/// until the process dies.
#[cfg(feature = "metrics")]
const MAX_REQUEST_LINE: u64 = 8 * 1024;

/// How long a single connection gets to send its request line.
///
/// Bounds the idle-connection task pile-up: this listener is on the operator
/// port of a data-plane binary, so it must not be a way to exhaust it.
#[cfg(feature = "metrics")]
const REQUEST_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// Connections the listener serves at once. One past it is closed unanswered,
/// so idle or stalled clients cannot pile up tasks and response buffers.
#[cfg(feature = "metrics")]
const MAX_CONNECTIONS: usize = 64;

/// How long a response gets to reach the client, so one that stops reading
/// releases its socket and its rendered body.
#[cfg(feature = "metrics")]
const RESPONSE_WRITE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

/// Handle a single HTTP connection.
///
/// **Path ordering:** `/metrics/manifest` MUST be checked BEFORE `/metrics`
/// because `"GET /metrics/manifest"` also matches `starts_with("GET /metrics")`.
#[cfg(feature = "metrics")]
async fn handle_connection(
    mut stream: tokio::net::TcpStream,
    handle: PrometheusHandle,
    registry: MetricRegistry,
    readiness_fn: ReadinessSlot,
    #[cfg(feature = "scaling")] scaling_pressure: ScalingPressureSlot,
) {
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};

    let mut reader = BufReader::new(&mut stream);
    let mut request_line = String::new();

    // Bounded and time-limited: see MAX_REQUEST_LINE / REQUEST_READ_TIMEOUT.
    let read = tokio::time::timeout(
        REQUEST_READ_TIMEOUT,
        (&mut reader)
            .take(MAX_REQUEST_LINE)
            .read_line(&mut request_line),
    )
    .await;
    match read {
        Ok(Ok(_)) => {}
        // Timed out, or the peer went away mid-line. Either way there is
        // nothing to answer.
        _ => return,
    }

    // Same status, content type and body as the axum route, so KEDA reads one answer.
    #[cfg(feature = "scaling")]
    let scaling_answer = request_line.starts_with("GET /scaling/pressure").then(|| {
        match scaling_pressure_body(&scaling_pressure) {
            Some(body) => ("200 OK", Some("text/plain; charset=utf-8"), body),
            None => ("404 Not Found", None, String::new()),
        }
    });
    // Without the scaling feature the path falls through to the unknown-path 404.
    #[cfg(not(feature = "scaling"))]
    let scaling_answer: Option<(&str, Option<&str>, String)> = None;

    // IMPORTANT: /metrics/manifest MUST come before /metrics (prefix match ordering)
    let (status, content_type, body) = if request_line.starts_with("GET /metrics/manifest") {
        (
            "200 OK",
            Some("application/json"),
            serde_json::to_string(&registry.manifest()).unwrap_or_default(),
        )
    } else if request_line.starts_with("GET /metrics") {
        ("200 OK", Some("text/plain; charset=utf-8"), render(&handle))
    } else if request_line.starts_with("GET /livez") {
        (
            "200 OK",
            Some("application/json"),
            crate::probe::ALIVE.to_string(),
        )
    } else if request_line.starts_with("GET /readyz") {
        let (ready, body) = readiness_fn.answer().wire();
        let status = if ready {
            "200 OK"
        } else {
            "503 Service Unavailable"
        };
        (status, Some("application/json"), body.to_string())
    } else if let Some(answer) = scaling_answer {
        answer
    } else {
        (
            "404 Not Found",
            Some("text/plain; charset=utf-8"),
            "Not Found".to_string(),
        )
    };

    let content_type =
        content_type.map_or_else(String::new, |ct| format!("Content-Type: {ct}\r\n"));
    let response = format!(
        "HTTP/1.1 {status}\r\n{content_type}Content-Length: {}\r\n\r\n{body}",
        body.len()
    );

    let _ = tokio::time::timeout(
        RESPONSE_WRITE_TIMEOUT,
        stream.write_all(response.as_bytes()),
    )
    .await;
}

/// Build the readiness response from the shared [`Readiness`](readiness::Readiness) answer.
#[cfg(all(feature = "metrics", feature = "http-server"))]
fn readiness_response(rf: &ReadinessSlot) -> axum::response::Response {
    use axum::response::IntoResponse;

    let (ready, body) = rf.answer().wire();
    let status = if ready {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::SERVICE_UNAVAILABLE
    };
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// The `/scaling/pressure` body, or `None` when nothing is attached.
///
/// Both metrics listeners answer from this, so the value KEDA reads does not
/// depend on which one the app started. Reads the slot per request, so a
/// pressure attached after the listener started is served.
#[cfg(all(feature = "metrics", feature = "scaling"))]
fn scaling_pressure_body(slot: &ScalingPressureSlot) -> Option<String> {
    served_scaling_pressure(slot).map(|value| format!("{value:.2}"))
}

/// The pressure `/scaling/pressure` serves, or `None` when nothing is attached.
///
/// The route and the runtime's `scaling_pressure` gauge both read this, so the
/// value KEDA polls and the value the metrics carry cannot differ.
#[cfg(all(feature = "metrics", feature = "scaling"))]
#[must_use]
pub(crate) fn served_scaling_pressure(slot: &ScalingPressureSlot) -> Option<f64> {
    let attached = slot
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();

    attached.map(|sp| sp.calculate())
}

/// Build the `/scaling/pressure` response, or 404 when nothing is attached.
#[cfg(all(feature = "metrics", feature = "http-server", feature = "scaling"))]
fn scaling_pressure_response(slot: &ScalingPressureSlot) -> axum::response::Response {
    use axum::response::IntoResponse;

    match scaling_pressure_body(slot) {
        Some(body) => body.into_response(),
        None => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
}

/// Build the `/memory/pressure` response, or 404 when nothing is attached.
///
/// Reads the slot per request, for the same reason as
/// [`scaling_pressure_response`].
#[cfg(all(feature = "metrics", feature = "http-server", feature = "memory"))]
fn memory_pressure_response(slot: &MemoryGuardSlot) -> axum::response::Response {
    use axum::response::IntoResponse;

    let attached = slot
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();

    match attached {
        Some(mg) => (
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            format!(
                r#"{{"under_pressure":{},"ratio":{:.3},"current_bytes":{},"limit_bytes":{}}}"#,
                mg.under_pressure(),
                mg.pressure_ratio(),
                mg.current_bytes(),
                mg.limit_bytes()
            ),
        )
            .into_response(),
        None => axum::http::StatusCode::NOT_FOUND.into_response(),
    }
}

/// Run the axum-based metrics HTTP server with custom routes.
#[cfg(all(feature = "metrics", feature = "http-server"))]
async fn run_axum_server(
    listener: TcpListener,
    app: axum::Router,
    shutdown_rx: oneshot::Receiver<()>,
) {
    let server = crate::http_server::listen::Bound {
        listener,
        #[cfg(feature = "tls")]
        tls: None,
        connections: crate::http_server::Connections::new(
            MAX_CONNECTIONS,
            Some(REQUEST_READ_TIMEOUT),
        ),
        server: "metrics",
    };
    let shutdown = async move {
        let _ = shutdown_rx.await;
    };
    server.accept(app, shutdown).await.finished().await;
}

/// Standard latency histogram buckets.
#[must_use]
pub fn latency_buckets() -> Vec<f64> {
    vec![
        0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
    ]
}

/// Standard size histogram buckets.
#[must_use]
pub fn size_buckets() -> Vec<f64> {
    vec![
        100.0,
        1_000.0,
        10_000.0,
        100_000.0,
        1_000_000.0,
        10_000_000.0,
    ]
}

#[cfg(test)]
mod tests {

    /// The listener serves at most `MAX_CONNECTIONS` at once: with that many
    /// idle clients connected, the next is closed at once rather than given a
    /// task that waits out its read timeout.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_metrics_listener_bounds_its_connections() {
        use tokio::io::AsyncReadExt;

        /// The cap in force, as the server's own constant sets it.
        const CAP: usize = 64;

        let manager = MetricsManager::with_config(MetricsConfig::offline("conn_cap"));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (_shutdown_tx, shutdown_rx) = oneshot::channel();
        tokio::spawn(run_server(
            listener,
            manager.handle.clone().expect("recorder handle"),
            manager.registry(),
            shutdown_rx,
            manager.readiness_fn.clone(),
            #[cfg(feature = "scaling")]
            manager.scaling_pressure.clone(),
        ));

        let mut idle = Vec::with_capacity(CAP);
        for _ in 0..CAP {
            idle.push(tokio::net::TcpStream::connect(addr).await.unwrap());
        }
        // A served connection is held open for the read timeout (5 s). One over
        // the cap is closed straight away, so the read below sees EOF.
        let mut over = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut buf = [0_u8; 16];
        let read = tokio::time::timeout(Duration::from_secs(3), over.read(&mut buf)).await;
        std::assert_matches!(
            read,
            Ok(Ok(0) | Err(_)),
            "connection {} past the cap was held open: {read:?}",
            CAP + 1
        );
        drop(idle);
    }
    use super::*;

    /// A recorder installs once per process, and a second manager renders the
    /// installed one instead of an empty registry.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_second_manager_in_one_process_renders_what_the_process_records() {
        let first = MetricsManager::with_config(MetricsConfig::offline(""));
        let second = MetricsManager::with_config(MetricsConfig::offline(""));
        ::metrics::counter!("second_manager_probe_total").increment(1);
        for (name, manager) in [("first", &first), ("second", &second)] {
            let rendered = manager.render();
            assert!(
                rendered.contains("second_manager_probe_total"),
                "{name} rendered: {rendered:?}"
            );
        }
    }

    /// A later manager's settings are unlike the installed ones when its
    /// namespace or idle timeout differs, and never when nothing is installed.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_second_manager_is_unlike_the_installed_one_only_when_its_settings_differ() {
        let installed = (String::from("app"), None);
        let config = |namespace: &str, idle: Option<Duration>| MetricsConfig {
            idle_timeout: idle,
            ..MetricsConfig::offline(namespace)
        };
        let cases = [
            ("same", Some(&installed), config("app", None), false),
            ("namespace", Some(&installed), config("other", None), true),
            (
                "idle",
                Some(&installed),
                config("app", Some(Duration::from_secs(5))),
                true,
            ),
            ("nothing installed", None, config("other", None), false),
        ];
        for (case, installed, config, want) in cases {
            assert_eq!(unlike_installed(installed, &config), want, "{case}");
        }
    }

    #[test]
    fn readiness_set_after_the_server_started_is_honoured() {
        // ServiceRuntime::build starts the listener before an app can know what
        // ready means, so a callback registered later must still be read.
        let manager = MetricsManager::new("");
        let slot = manager.readiness_fn.clone();
        assert_eq!(slot.answer(), ReadyAnswer::Ready, "no callback means ready");

        let mut manager = manager;
        manager.set_readiness_check(|| false);
        assert_eq!(
            slot.answer(),
            ReadyAnswer::NotReady,
            "the handle the server holds must see a callback set after start"
        );

        manager.set_readiness_check(|| true);
        assert_eq!(
            slot.answer(),
            ReadyAnswer::Ready,
            "a later callback replaces it"
        );
    }

    /// A Prometheus handle without installing a global recorder.
    #[cfg(all(
        feature = "metrics",
        feature = "http-server",
        any(feature = "scaling", feature = "memory")
    ))]
    fn test_prometheus_handle() -> PrometheusHandle {
        metrics_exporter_prometheus::PrometheusBuilder::new()
            .build_recorder()
            .handle()
    }

    #[cfg(all(
        feature = "metrics",
        feature = "http-server",
        any(feature = "scaling", feature = "memory")
    ))]
    async fn probe(app: &axum::Router, path: &str) -> axum::http::StatusCode {
        use tower::ServiceExt;

        app.clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(path)
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap()
            .status()
    }

    /// A pressure attached after the router was built must still be served.
    ///
    /// `ServiceRuntime::build` starts the listener before an app can build its
    /// own `ScalingPressure`, so the route has to read the slot per request
    /// rather than capture what was attached at build time.
    #[cfg(all(feature = "metrics", feature = "http-server", feature = "scaling"))]
    #[tokio::test]
    async fn scaling_pressure_attached_after_the_router_was_built_is_served() {
        let mut manager = MetricsManager::new_for_test("");
        let app = manager.build_router(test_prometheus_handle(), axum::Router::new());

        assert_eq!(
            probe(&app, "/scaling/pressure").await,
            axum::http::StatusCode::NOT_FOUND,
            "nothing attached yet"
        );

        manager.set_scaling_pressure(Arc::new(crate::scaling::ScalingPressure::new(
            crate::scaling::ScalingPressureConfig::default(),
            vec![],
        )));

        assert_eq!(
            probe(&app, "/scaling/pressure").await,
            axum::http::StatusCode::OK,
            "a post-build attach must reach the endpoint"
        );
    }

    /// Same defect, same file: `set_memory_guard` is the adjacent line the
    /// scaling issue describes.
    #[cfg(all(feature = "metrics", feature = "http-server", feature = "memory"))]
    #[tokio::test]
    async fn memory_guard_attached_after_the_router_was_built_is_served() {
        let mut manager = MetricsManager::new_for_test("");
        let app = manager.build_router(test_prometheus_handle(), axum::Router::new());

        assert_eq!(
            probe(&app, "/memory/pressure").await,
            axum::http::StatusCode::NOT_FOUND,
            "nothing attached yet"
        );

        manager.set_memory_guard(Arc::new(crate::memory::MemoryGuard::new(
            crate::memory::MemoryGuardConfig::default(),
        )));

        assert_eq!(
            probe(&app, "/memory/pressure").await,
            axum::http::StatusCode::OK,
            "a post-build attach must reach the endpoint"
        );
    }

    #[test]
    fn test_metrics_config_default() {
        let config = MetricsConfig::default();
        assert_eq!(config.namespace, "");
        assert!(config.enable_process_metrics);
        assert!(config.enable_container_metrics);
        assert_eq!(config.update_interval, Duration::from_secs(15));
    }

    #[test]
    fn metrics_settings_default_is_bare_namespace() {
        // The decouple from app_name: with nothing configured, the namespace is
        // empty (bare metric names), NOT the app name.
        let settings = MetricsSettings::default();
        assert!(
            settings.namespace.is_empty(),
            "default metrics namespace must be bare, not derived from app_name"
        );
        // from_cascade with no cascade initialised must also fall back to bare.
        assert_eq!(MetricsSettings::from_cascade().unwrap().namespace, "");
    }

    #[test]
    fn metrics_settings_deserialises_namespace() {
        // A consumer opts into a prefix by setting metrics.namespace.
        let settings: MetricsSettings =
            serde_json::from_str(r#"{"namespace":"myapp"}"#).expect("valid settings");
        assert_eq!(settings.namespace, "myapp");
        // Empty object -> bare (serde default).
        let bare: MetricsSettings = serde_json::from_str("{}").expect("valid empty");
        assert_eq!(bare.namespace, "");

        // The refresh interval: 15 s unset, the value given, and 0 refused.
        let bare = bare.into_config("app");
        assert_eq!(bare.update_interval, Duration::from_secs(15));
        let every_five: MetricsSettings =
            serde_json::from_str(r#"{"update_interval_secs":5}"#).expect("valid interval");
        assert_eq!(
            every_five.into_config("app").update_interval,
            Duration::from_secs(5)
        );
        assert!(serde_json::from_str::<MetricsSettings>(r#"{"update_interval_secs":0}"#).is_err());

        // The idle timeout: off unset, the value given, and 0 refused.
        assert_eq!(bare.idle_timeout, None);
        let idle: MetricsSettings =
            serde_json::from_str(r#"{"idle_timeout_secs":300}"#).expect("valid timeout");
        assert_eq!(
            idle.into_config("app").idle_timeout,
            Some(Duration::from_secs(300))
        );
        assert!(serde_json::from_str::<MetricsSettings>(r#"{"idle_timeout_secs":0}"#).is_err());
    }

    /// A metric declared with labels serves no series without them until its handle
    /// is written, and one declared without any is there from the start.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_labelled_metric_serves_nothing_before_a_write() {
        let (recorder, handle) = prometheus_recorder(None);
        let manager = MetricsManager::new_for_test("");
        metrics::with_local_recorder(&recorder, || {
            let _plain = manager.gauge("plain", "No labels");
            let labels = &["table"];
            let count = manager.counter_with_labels("rows_total", "Rows", labels, "app");
            let rows = manager.gauge_with_labels("table_rows", "Rows", labels, "app");
            let wait = manager.histogram_with_labels("wait_seconds", "Wait", labels, "app", None);
            metrics::gauge!("table_rows", "table" => "geo").set(3.0);
            let series = |text: &str| -> Vec<String> {
                let lines = text.lines().filter(|line| !line.starts_with('#'));
                lines
                    .filter(|line| !line.is_empty())
                    .map(str::to_owned)
                    .collect()
            };
            let mut served = series(&handle.render());
            served.sort();
            assert_eq!(served, ["plain 0", "table_rows{table=\"geo\"} 3"]);
            count.clone().increment(0);
            assert!(series(&handle.render()).contains(&"rows_total 0".to_owned()));
            count.absolute(5);
            rows.set(4.0);
            rows.increment(3.0);
            rows.decrement(1.0);
            wait.record(0.5);
            wait.record_many(0.5, 2);
            let served = series(&handle.render());
            for want in ["rows_total 5", "table_rows 6", "wait_seconds_sum 1.5"] {
                assert!(served.iter().any(|line| line == want), "{want}: {served:?}");
            }
        });
    }

    /// Render after `idle` with the given timeout: what a once-touched
    /// counter, histogram and gauge leave behind, plus a counter re-emitted
    /// by name and a counter and histogram written through handles held
    /// across the expiry, as the metric groups hold them.
    #[cfg(feature = "metrics")]
    fn render_after_idle(timeout: Option<Duration>, idle: Duration) -> String {
        let (recorder, handle) = prometheus_recorder(timeout);
        let (held, held_latency) = metrics::with_local_recorder(&recorder, || {
            metrics::gauge!("idle_startup_info").set(1.0);
            metrics::counter!("idle_renamed_total").increment(1);
            metrics::counter!("idle_reemitted_total").increment(1);
            metrics::histogram!("idle_latency_seconds").record(0.1);
            (
                metrics::counter!("idle_held_total", "kind" => "error"),
                metrics::histogram!("idle_held_seconds"),
            )
        });
        held.increment(1);
        held_latency.record(0.1);
        // The first render starts each series' idle clock.
        handle.render();
        std::thread::sleep(idle);
        handle.render();
        metrics::with_local_recorder(&recorder, || {
            metrics::counter!("idle_reemitted_total").increment(1);
        });
        held.increment(1);
        held_latency.record(0.2);
        handle.render()
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn idle_timeout_drops_idle_counters_and_histograms_and_keeps_gauges() {
        let short = Some(Duration::from_millis(50));
        let wait = Duration::from_millis(200);
        // (timeout, series, present after the idle wait)
        let cases = [
            (None, "idle_startup_info", true),
            (None, "idle_renamed_total", true),
            (None, "idle_latency_seconds", true),
            (None, "idle_held_total{kind=\"error\"} 2", true),
            (None, "idle_held_seconds_count 2", true),
            (short, "idle_startup_info 1", true),
            (short, "idle_renamed_total", false),
            (short, "idle_latency_seconds", false),
            (short, "idle_reemitted_total 1", true),
            // A handle held across the expiry brings its series back from zero.
            (short, "idle_held_total{kind=\"error\"} 1", true),
            (short, "idle_held_seconds_count 1", true),
        ];
        let off = render_after_idle(None, wait);
        let on = render_after_idle(short, wait);
        for (timeout, series, present) in cases {
            let render = if timeout.is_some() { &on } else { &off };
            assert_eq!(
                render.contains(series),
                present,
                "{series} with timeout {timeout:?}:\n{render}"
            );
        }
    }

    #[test]
    fn test_latency_buckets() {
        let buckets = latency_buckets();
        assert_eq!(buckets.len(), 12);
        assert!(buckets[0] < buckets[11]);
    }

    #[test]
    fn test_size_buckets() {
        let buckets = size_buckets();
        assert_eq!(buckets.len(), 6);
        assert!(buckets[0] < buckets[5]);
    }
}
