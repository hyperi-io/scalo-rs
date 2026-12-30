// Project:   scalo
// File:      crates/scalo/src/sub/cli/runtime.rs
// Purpose:   ServiceRuntime -- pre-built infrastructure for data-plane service apps
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Pre-built service infrastructure for data-plane pipeline applications.
//!
//! [`ServiceRuntime`] is created by [`super::run_app`] before calling
//! [`ServiceApp::run_service`](super::ServiceApp::run_service). Apps receive it
//! fully wired, so no consumer service repeats that boilerplate.
//!
//! ## What's included (always)
//!
//! - [`MetricsManager`] -- started, serving `/metrics`, `/livez`, `/readyz`
//!   and the runtime's `/scaling/pressure`
//! - [`ServiceMetrics`](crate::metrics::ServiceMetrics) -- the platform
//!   data-plane metrics, registered under bare names or the `metrics.namespace`
//!   prefix
//! - [`MemoryGuard`] -- cgroup-aware, auto-detected from env prefix
//! - [`CancellationToken`] -- signal handler installed with K8s pre-stop delay
//! - [`RuntimeContext`] -- K8s/Docker/BareMetal metadata
//!
//! ## What's included (when features enabled)
//!
//! - `AdaptiveWorkerPool` -- rayon + tokio hybrid (`worker-pool` feature,
//!   which `worker-batch` includes)
//! - [`ScalingPressure`](crate::scaling::ScalingPressure) -- KEDA signals
//!   (`scaling` feature)
//! - The `scaling_pressure` gauge, written once a second from the value
//!   `/scaling/pressure` serves (`scaling` + `service-metrics` features)
//!
//! ## What stays app-specific
//!
//! - Readiness check criteria (each app defines "ready" differently)
//! - Config hot-reload (optional, app-specific reload logic)
//! - Pipeline creation (100% domain-specific)
//! - DLQ setup (varies per app)
//! - App-specific metric groups (ConsumerMetrics, BufferMetrics, etc.)

use std::sync::Arc;

use tokio_util::sync::CancellationToken;

use crate::env::{RuntimeContext, runtime_context};
#[cfg(feature = "memory")]
use crate::memory::{MemoryGuard, MemoryGuardConfig};
use crate::metrics::{MetricsManager, ServicePhase};

use super::error::CliError;

/// Pre-built service infrastructure. Created by `run_app()` before `run_service()`.
///
/// Apps receive this fully wired -- they just use the fields. No boilerplate needed.
///
/// On bare metal, K8s-specific features (pre-stop delay, pod metadata in logs)
/// are automatically disabled. On K8s, they're automatically enabled.
pub struct ServiceRuntime {
    /// Metrics manager -- already started, serving endpoints.
    /// Use for registering app-specific metrics and metric groups.
    pub metrics: MetricsManager,

    /// Platform data-plane metrics (transport, pipeline, records, scaling,
    /// spool), under bare names or the `metrics.namespace` prefix. Already
    /// registered.
    pub service_metrics: Arc<crate::metrics::ServiceMetrics>,

    /// Cgroup-aware memory guard. Tracks memory usage for backpressure.
    /// Auto-detected from env prefix + cgroup limits.
    #[cfg(feature = "memory")]
    pub memory_guard: Arc<MemoryGuard>,

    /// Shutdown token. Cancelled on SIGTERM/SIGINT (with K8s pre-stop delay).
    /// Clone and pass to your pipeline loops. A drain still running at
    /// `shutdown.drain_deadline_secs`, or at a second signal, exits the process.
    pub shutdown: CancellationToken,

    /// Runtime context -- K8s/Docker/BareMetal metadata (pod_name, namespace, etc.).
    pub context: &'static RuntimeContext,

    /// Adaptive worker pool for parallel batch processing (`worker-pool`
    /// feature, which `worker-batch` includes). `None` if the pool could not be
    /// built from its config.
    #[cfg(feature = "worker-pool")]
    pub worker_pool: Option<Arc<crate::worker::AdaptiveWorkerPool>>,

    /// Batch processing engine with SIMD parsing and pre-route filtering
    /// (`worker-batch` feature). `None` if `worker-batch` is not enabled
    /// or worker pool creation failed. Install its dead-letter routing with
    /// `set_dlq` and `set_filter_dlq_policy` before the first run.
    #[cfg(feature = "worker-batch")]
    pub batch_engine: Option<Arc<crate::worker::BatchEngine>>,

    /// Scaling pressure calculator for KEDA autoscaling (`scaling` feature).
    /// `None` if the `scaling` feature is not enabled.
    #[cfg(feature = "scaling")]
    pub scaling: Option<Arc<crate::ScalingPressure>>,

    /// Whether `scaling.runtime_feed` is on, which the `feed_*` methods read.
    #[cfg(feature = "scaling")]
    scaling_feed: bool,

    /// Self-regulation governor (`governor` feature). Default-ON, opt-out via
    /// `self_regulation.enabled = false`. `None` when disabled, and then
    /// nothing is constructed and a receive is capped by `max_chunk_size` and
    /// the transport's own limits alone.
    ///
    /// Thread [`pressure`](crate::SelfRegulationGovernor::pressure) into your
    /// receive transports' inbound gate / `with_pressure` hooks. The
    /// [`budget`](crate::SelfRegulationGovernor::budget) is already wired into
    /// the `batch_engine` governed run path (`worker-batch` feature).
    #[cfg(feature = "governor")]
    pub governor: Option<crate::SelfRegulationGovernor>,
}

impl ServiceRuntime {
    /// Build the service runtime from app configuration.
    ///
    /// This is called by `run_app()` -- apps don't call it directly.
    /// `termination_grace` is the pod's, which sets the default drain deadline.
    ///
    /// # Errors
    ///
    /// Returns `CliError` if the metrics server fails to start, or
    /// `CliError::Config` if the `batch_processing` section is invalid.
    #[allow(
        clippy::too_many_arguments,
        reason = "each is an input run_app takes from the app, and run_app is the one caller"
    )]
    pub(crate) async fn build(
        app_name: &str,
        env_prefix: &str,
        metrics_addr: &str,
        version: &str,
        commit: &str,
        termination_grace: std::time::Duration,
        #[cfg(feature = "scaling")] scaling_components: Vec<crate::ScalingComponent>,
        #[cfg(feature = "version-check")] version_check_defaults: crate::VersionCheckConfig,
    ) -> Result<Self, CliError> {
        let ctx = runtime_context();
        super::OpenFilesConfig::from_cascade()?.apply();

        // --- Metrics ---
        // Namespace is DECOUPLED from app_name: sourced from the `metrics`
        // config section (bare by default), NOT forced to the app name. Metric
        // names are bare unless the consumer opts into a `{namespace}_` prefix
        // via `metrics.namespace`. Services are differentiated by platform
        // labels (Prometheus job/instance, OTel service.name), not the name.
        //
        // The whole `metrics` section is carried through, not just the
        // namespace: `metrics.otel.*` configures the OTLP push, and the app
        // name supplies `service.name` when config leaves it unset.
        #[cfg(feature = "health")]
        crate::health::HealthConfig::from_cascade()?.apply();

        let metrics_config = crate::metrics::MetricsSettings::from_cascade()?.into_config(app_name);
        let mut metrics = MetricsManager::with_config(metrics_config);
        metrics.registry().set_app_name(app_name);
        // /readyz answers 503 from the moment the listener binds until run_app
        // hands control to the app.
        metrics.set_service_phase(ServicePhase::Starting);
        let service_metrics = Arc::new(register_runtime_metrics(&metrics, version, commit));

        // --- Memory guard ---
        #[cfg(feature = "memory")]
        let memory_guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::from_cascade_and_env(
            env_prefix,
        )?));

        // --- Self-regulation governor (default-ON, opt-out) ---
        //
        // Constructed HERE -- before the worker pool, batch engine, and the
        // transports the app builds in run_service() -- so the shared pressure
        // and byte budget can be threaded into all of them. When
        // `self_regulation.enabled = false`, `build` returns None and nothing
        // is constructed and every downstream Option stays None.
        #[cfg(feature = "governor")]
        let governor =
            crate::SelfRegulationConfig::from_cascade()?.build(Arc::clone(&memory_guard));

        // --- Scaling pressure ---
        #[cfg(feature = "scaling")]
        let scaling_config = crate::ScalingPressureConfig::from_cascade()?;
        #[cfg(feature = "scaling")]
        let scaling_feed = scaling_config.enabled && scaling_config.runtime_feed;
        #[cfg(feature = "scaling")]
        let scaling = {
            let config = scaling_config;
            let pressure = Arc::new(crate::ScalingPressure::new(config, scaling_components));
            metrics.set_scaling_pressure(Arc::clone(&pressure));
            Some(pressure)
        };

        // --- Worker pool ---
        #[cfg(feature = "worker-pool")]
        let worker_pool = {
            match crate::worker::AdaptiveWorkerPool::from_cascade("worker_pool") {
                Ok(pool) => {
                    let pool = Arc::new(pool);
                    pool.register_metrics(&metrics);
                    #[cfg(feature = "memory")]
                    pool.set_memory_guard(Arc::clone(&memory_guard));
                    #[cfg(feature = "scaling")]
                    if let Some(ref sp) = scaling {
                        pool.set_scaling_pressure(Arc::clone(sp));
                    }
                    tracing::info!(
                        max_threads = pool.max_threads(),
                        "Adaptive worker pool enabled"
                    );
                    Some(pool)
                }
                Err(e) => {
                    tracing::warn!(
                        error = %e,
                        "Worker pool not configured, falling back to sequential"
                    );
                    None
                }
            }
        };

        // --- Batch engine (worker-batch tier only) ---
        #[cfg(feature = "worker-batch")]
        let batch_engine = {
            if let Some(ref pool) = worker_pool {
                let config =
                    crate::worker::engine::BatchProcessingConfig::from_cascade("batch_processing")
                        .map_err(|e| CliError::Config(e.to_string()))?;
                let mut engine = crate::worker::BatchEngine::with_pool(Arc::clone(pool), config);
                engine.auto_wire(
                    &metrics,
                    #[cfg(feature = "memory")]
                    Some(&memory_guard),
                );
                // Wire the governor's byte-budget lever so the engine's governed
                // run path streams in budget-sized sub-blocks. None (governor
                // off) leaves the engine on the whole-batch loop.
                #[cfg(feature = "governor")]
                if let Some(ref gov) = governor {
                    engine.set_byte_budget(gov.budget());
                }
                #[cfg(feature = "scaling")]
                if let (true, Some(pressure)) = (scaling_feed, &scaling) {
                    engine.set_scaling_pressure(Arc::clone(pressure));
                }
                Some(Arc::new(engine))
            } else {
                None
            }
        };

        // --- Shutdown ---
        let shutdown = crate::shutdown::install_signal_handler_with_grace(termination_grace);

        // Start worker pool scaling loop after shutdown token exists
        #[cfg(feature = "worker-pool")]
        if let Some(ref pool) = worker_pool {
            pool.start_scaling_loop(shutdown.clone());
        }

        // An OTLP push carries the gauge and never the route, so the served value is copied into it.
        #[cfg(all(feature = "scaling", feature = "service-metrics"))]
        spawn_scaling_pressure_gauge(
            metrics.scaling_pressure_slot(),
            Arc::clone(&service_metrics),
            SCALING_PRESSURE_GAUGE_INTERVAL,
            shutdown.clone(),
        );

        // Opt-in (`scaling.runtime_feed`): the memory gate reads the guard, so a
        // service near its limit asks KEDA for replicas before the OOM-kill.
        #[cfg(feature = "scaling")]
        if let (true, Some(pressure)) = (scaling_feed, &scaling) {
            super::scaling_feed::spawn_memory_feed(
                Arc::clone(pressure),
                Arc::clone(&memory_guard),
                #[cfg(feature = "service-metrics")]
                Arc::clone(&service_metrics),
                shutdown.clone(),
            );
        }

        // --- Start metrics server ---
        // Fatal: a service with no listener has no probes and no scrape, and
        // would run on looking healthy to everything but its own log.
        if let Err(e) = metrics.start_server(metrics_addr).await {
            shutdown.cancel();
            return Err(CliError::Metrics(format!(
                "metrics server could not start on {metrics_addr}: {e}"
            )));
        }

        // --- Version check (fire-and-forget) ---
        // The app's defaults (its releases endpoint) sit UNDER the cascade,
        // so a deployment's explicit version_check.* keys always win.
        #[cfg(feature = "version-check")]
        {
            crate::VersionCheck::new(crate::VersionCheckConfig::from_cascade_or(
                app_name,
                version,
                version_check_defaults,
            ))
            .check_on_startup();
        }

        // Log runtime context
        tracing::info!(
            environment = %ctx.environment,
            pod_name = ?ctx.pod_name,
            namespace = ?ctx.namespace,
            "Service runtime initialised"
        );

        Ok(Self {
            metrics,
            service_metrics,
            #[cfg(feature = "memory")]
            memory_guard,
            shutdown,
            context: ctx,
            #[cfg(feature = "worker-pool")]
            worker_pool,
            #[cfg(feature = "worker-batch")]
            batch_engine,
            #[cfg(feature = "scaling")]
            scaling,
            #[cfg(feature = "scaling")]
            scaling_feed,
            #[cfg(feature = "governor")]
            governor,
        })
    }

    /// The pressure the `feed_*` methods write to, or `None` when
    /// `scaling.runtime_feed` is off.
    #[cfg(feature = "scaling")]
    fn feed_target(&self) -> Option<Arc<crate::ScalingPressure>> {
        if !self.scaling_feed {
            tracing::debug!("scaling.runtime_feed is off, so a scaling feed is not started");
            return None;
        }
        self.scaling.clone()
    }

    /// Set component `name` of [`scaling`](Self::scaling) from `source` once a
    /// second, until shutdown. A `source` with no reading leaves the last
    /// value in place.
    ///
    /// Returns whether the feed started: `false` when `scaling.runtime_feed`
    /// is off, which leaves the component to the app.
    #[cfg(feature = "scaling")]
    pub fn feed_component(
        &self,
        name: impl Into<String>,
        source: impl Fn() -> Option<f64> + Send + 'static,
    ) -> bool {
        let Some(pressure) = self.feed_target() else {
            return false;
        };
        super::scaling_feed::spawn_component_feed(
            pressure,
            name.into(),
            source,
            self.shutdown.clone(),
        );
        true
    }

    /// Feed the [`KAFKA_LAG_COMPONENT`](crate::scaling::KAFKA_LAG_COMPONENT) from `receiver`'s position lag once a
    /// second. A receiver with no partitions gives no reading.
    ///
    /// The app registers it as a [`ScalingComponent`](crate::ScalingComponent),
    /// with the weight and saturation its service wants. Returns whether the
    /// feed started, as [`feed_component`](Self::feed_component).
    #[cfg(all(feature = "scaling", feature = "transport"))]
    pub fn feed_kafka_lag(&self, receiver: Arc<crate::transport::factory::AnyReceiver>) -> bool {
        self.feed_component(crate::scaling::KAFKA_LAG_COMPONENT, move || {
            receiver.position_lag().map(|lag| lag as f64)
        })
    }

    /// Feed the circuit gate from `sink`'s circuit breaker once a second: open
    /// gives a pressure of 0.0 (more replicas can't help a sink that is down),
    /// and half-open or closed lets the composite through. Under
    /// `service-metrics` the `scaling_circuit_open` gauge follows.
    ///
    /// Returns whether the feed started, as [`feed_component`](Self::feed_component).
    #[cfg(all(feature = "scaling", feature = "tiered-sink"))]
    pub fn feed_sink_circuit<S>(&self, sink: Arc<crate::tiered_sink::TieredSink<S>>) -> bool
    where
        S: crate::transport::TransportSender + 'static,
    {
        let Some(pressure) = self.feed_target() else {
            return false;
        };
        super::scaling_feed::spawn_circuit_feed(
            pressure,
            move || {
                let sink = Arc::clone(&sink);
                async move { sink.circuit_state().await == crate::tiered_sink::CircuitState::Open }
            },
            #[cfg(feature = "service-metrics")]
            Arc::clone(&self.service_metrics),
            self.shutdown.clone(),
        );
        true
    }

    /// Set the readiness check callback.
    ///
    /// Each app defines its own readiness criteria. Prefer
    /// [`ServiceApp::readiness_check`](super::ServiceApp::readiness_check),
    /// which is in place before `run_service()` starts. A check set here
    /// replaces it, and until one is set `/readyz` answers ready.
    pub fn set_readiness_check<F: Fn() -> bool + Send + Sync + 'static>(&mut self, check: F) {
        self.metrics.set_readiness_check(check);
    }

    /// Return the batch processing engine, if the `worker-batch` feature is
    /// enabled and the worker pool was successfully created.
    #[cfg(feature = "worker-batch")]
    #[must_use]
    pub fn batch_engine(&self) -> Option<&Arc<crate::worker::BatchEngine>> {
        self.batch_engine.as_ref()
    }

    /// Build a governed receive transport from config in ONE call
    /// (`governor` + `transport` features).
    ///
    /// Reads the transport config at `key` and threads the runtime's
    /// [`governor`](Self::governor) pressure into the receiver's inbound brake
    /// (Kafka pause-partitions gate, HTTP/gRPC 503/`unavailable` shed) so apps
    /// skip the `gate_actuator -> InboundGate -> with_inbound_gate` dance.
    ///
    /// When the governor is disabled (`self_regulation.enabled = false`,
    /// [`governor`](Self::governor) is `None`) this falls back to the plain
    /// [`AnyReceiver::from_config`](crate::transport::factory::AnyReceiver::from_config).
    ///
    /// # Errors
    ///
    /// Returns the underlying transport error if the config is missing/invalid
    /// or the backend fails to construct.
    #[cfg(all(feature = "governor", feature = "transport"))]
    pub async fn governed_receiver(
        &self,
        key: &str,
    ) -> Result<crate::transport::factory::AnyReceiver, crate::transport::TransportError> {
        use crate::transport::factory::AnyReceiver;
        match self.governor {
            Some(ref gov) => AnyReceiver::from_config_with_governor(key, gov).await,
            None => AnyReceiver::from_config(key).await,
        }
    }

    /// Build the OUTBOUND sender wrapped in a [`SinkStack`](crate::sink_stack::SinkStack)
    /// -- the symmetric, default-on companion to [`governed_receiver`](Self::governed_receiver).
    ///
    /// This is how an app gets retry/backoff + per-attempt timeout (and,
    /// opt-in via config, adaptive concurrency + rate-limit) on its outbound send
    /// for free, instead of hand-rolling them. The
    /// [`SinkStackConfig`](crate::sink_stack::SinkStackConfig) is read
    /// from the cascade at `cfg_key` (e.g. `"sink_stack"`). The stack's defaults
    /// preserve at-least-once (whole-batch retry on a transient failure, never an
    /// ack before the sink confirms). Use the returned stack as the driver's sink
    /// via [`SinkStack::send_workbatch`](crate::sink_stack::SinkStack::send_workbatch).
    ///
    /// To opt OUT, build a bare [`AnySender::from_config`](crate::transport::factory::AnySender::from_config)
    /// directly, or set `max_retries = 0` (one attempt, no controls).
    ///
    /// # Errors
    /// Returns the transport error if the sender config is missing/invalid or the
    /// backend fails to construct.
    #[cfg(all(feature = "sink-stack", feature = "transport"))]
    pub async fn outbound_sink_stack(
        &self,
        sender_key: &str,
        cfg_key: &str,
    ) -> Result<crate::sink_stack::SinkStack, crate::transport::TransportError> {
        use crate::sink_stack::{SinkStack, SinkStackConfig};
        use crate::transport::factory::AnySender;
        let sender = std::sync::Arc::new(AnySender::from_config(sender_key).await?);
        let cfg = <SinkStackConfig as crate::transport::FromCascade>::from_cascade_key(cfg_key)?;
        Ok(SinkStack::new(sender, &cfg))
    }
}

/// How often the runtime writes the served scaling pressure into the
/// `scaling_pressure` gauge.
#[cfg(all(feature = "scaling", feature = "service-metrics"))]
const SCALING_PRESSURE_GAUGE_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Write the pressure `/scaling/pressure` serves into the `scaling_pressure`
/// gauge on every `interval` tick, the first at once, until `shutdown` is
/// cancelled.
///
/// Reads the metrics listener's slot rather than the runtime's own pressure, so
/// an app that attaches a different pressure with
/// [`MetricsManager::set_scaling_pressure`] gets that value in the gauge too.
/// Only `scaling_pressure` is written: the circuit and memory gauges are the
/// app's, measured its own way.
#[cfg(all(feature = "scaling", feature = "service-metrics"))]
fn spawn_scaling_pressure_gauge(
    served: crate::metrics::ScalingPressureSlot,
    service_metrics: Arc<crate::metrics::ServiceMetrics>,
    interval: std::time::Duration,
    shutdown: CancellationToken,
) -> crate::concurrency::PeriodicWorker {
    let gauge = ScalingPressureGauge {
        served,
        service_metrics,
    };
    crate::concurrency::PeriodicWorker::spawn_immediate(gauge, interval, shutdown)
}

#[cfg(all(feature = "scaling", feature = "service-metrics"))]
struct ScalingPressureGauge {
    served: crate::metrics::ScalingPressureSlot,
    service_metrics: Arc<crate::metrics::ServiceMetrics>,
}

#[cfg(all(feature = "scaling", feature = "service-metrics"))]
impl crate::concurrency::PeriodicTask for ScalingPressureGauge {
    async fn tick(&mut self) -> Result<(), crate::concurrency::TickError> {
        if let Some(pressure) = crate::metrics::served_scaling_pressure(&self.served) {
            self.service_metrics.scaling_pressure(pressure);
        }
        Ok(())
    }
}

/// Describe every metric the scalo runtime emits into `manager`: the service
/// set, the app info set, and the worker pool and batch engine sets when their
/// features are compiled in.
///
/// The one list the running service and the `metrics-manifest` and
/// `generate-artefacts` subcommands all describe, so a manifest lists the
/// runtime set whether or not the app describes anything of its own. The
/// process, container, HTTP client and memory guard gauges are served but not
/// described here, so they are not in the manifest (scalo-rs#137).
#[cfg_attr(
    not(feature = "service-metrics"),
    allow(
        unused_variables,
        reason = "`version` and `commit` are read only with the `service-metrics` feature"
    )
)]
#[must_use]
pub(crate) fn register_runtime_metrics(
    manager: &MetricsManager,
    version: &str,
    commit: &str,
) -> crate::metrics::ServiceMetrics {
    let service = crate::metrics::ServiceMetrics::register(manager);

    #[cfg(feature = "service-metrics")]
    {
        let _app_metrics = crate::metrics::groups::AppMetrics::new(manager, version, commit);
    }

    #[cfg(feature = "worker-pool")]
    crate::worker::metrics::describe(manager);

    #[cfg(feature = "worker-batch")]
    crate::worker::engine::metrics::describe(manager);

    service
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::test_http::{free_local_addr, get};

    /// The runtime builds under whichever pool features are compiled in, and
    /// its pool metrics are described exactly when those features are on.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn service_runtime_builds_under_current_features() {
        let runtime = ServiceRuntime::build(
            "runtime-build-probe",
            "RUNTIME_BUILD_PROBE",
            "127.0.0.1:0",
            "1.2.3",
            "probe",
            crate::shutdown::default_termination_grace(),
            #[cfg(feature = "scaling")]
            Vec::new(),
            #[cfg(feature = "version-check")]
            crate::VersionCheckConfig::default(),
        )
        .await
        .expect("the runtime builds");

        let manifest = runtime.metrics.registry().manifest();
        let names: Vec<&str> = manifest.metrics.iter().map(|m| m.name.as_str()).collect();
        assert!(names.contains(&"transport_sent_total"), "{names:?}");
        assert_eq!(
            names.contains(&"worker_pool_active_threads"),
            cfg!(feature = "worker-pool"),
            "pool metrics follow the worker-pool feature: {names:?}"
        );
        assert_eq!(
            names.contains(&"batch_engine_messages_received_total"),
            cfg!(feature = "worker-batch"),
            "engine metrics follow the worker-batch feature: {names:?}"
        );
        #[cfg(feature = "worker-pool")]
        assert!(
            runtime.worker_pool.is_some(),
            "default config builds a pool"
        );
        #[cfg(feature = "worker-batch")]
        assert!(runtime.batch_engine.is_some(), "and an engine on it");

        runtime.shutdown.cancel();
    }

    /// `/readyz` answers 503 `starting` from the moment `build` binds the
    /// listener, until `run_app` hands control to the app.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readyz_is_starting_from_bind_until_the_handoff() {
        let addr = free_local_addr();
        let runtime = probe_runtime_at("starting-probe", &addr).await;

        let (status, body) = get(&addr, "/readyz").await;
        assert_eq!(
            (status, body.as_str()),
            (503, "{\"status\":\"starting\"}\n")
        );

        runtime.metrics.set_service_phase(ServicePhase::Running);
        let (status, body) = get(&addr, "/readyz").await;
        assert_eq!((status, body.as_str()), (200, "{\"status\":\"ready\"}\n"));

        runtime.shutdown.cancel();
    }

    /// The guard every runtime consumer shares takes the `memory` section of
    /// the config, and a flat `{PREFIX}_MEMORY_*` variable still wins over it.
    #[cfg(feature = "memory")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_memory_guard_reads_the_config_section_and_the_env_over_it() {
        let dir = tempfile::tempdir().expect("config dir");
        std::fs::write(
            dir.path().join("settings.yaml"),
            "memory:\n  limit_bytes: 268435456\n  pressure_threshold: 0.5\n",
        )
        .expect("write settings.yaml");
        crate::config::setup(crate::config::ConfigOptions {
            env_prefix: "GUARD_PROBE".into(),
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .expect("config setup");

        let runtime = probe_runtime_at("guard-probe", "127.0.0.1:0").await;
        assert_eq!(
            runtime.memory_guard.limit_bytes(),
            268_435_456,
            "from config"
        );
        let config = MemoryGuardConfig::from_cascade_and_env("GUARD_PROBE").unwrap();
        assert!(
            (config.pressure_threshold - 0.5).abs() < f64::EPSILON,
            "config, env unset"
        );
        temp_env::with_var("GUARD_PROBE_MEMORY_PRESSURE_THRESHOLD", Some("0.9"), || {
            let config = MemoryGuardConfig::from_cascade_and_env("GUARD_PROBE").unwrap();
            assert!(
                (config.pressure_threshold - 0.9).abs() < f64::EPSILON,
                "env wins"
            );
        });
        runtime.shutdown.cancel();
    }

    /// `max_chunk_size: 0` caps every receive at no records, so the pipeline
    /// would spin on empty batches: the build refuses it.
    #[cfg(feature = "worker-batch")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_zero_max_chunk_size_fails_the_build() {
        let dir = tempfile::tempdir().expect("config dir");
        std::fs::write(
            dir.path().join("settings.yaml"),
            "batch_processing:\n  max_chunk_size: 0\n",
        )
        .expect("write settings.yaml");
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .expect("config setup");

        let built = build_at("chunk-probe", "127.0.0.1:0").await;
        match built {
            Err(CliError::Config(message)) => {
                assert!(message.contains("max_chunk_size"), "{message}");
            }
            Err(other) => panic!("expected a config refusal, got {other}"),
            Ok(runtime) => {
                runtime.shutdown.cancel();
                panic!("the runtime built with max_chunk_size 0");
            }
        }
    }

    /// A listener that cannot bind fails the build instead of leaving a
    /// service with no probes and no scrape.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_metrics_bind_failure_fails_the_build() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold a port");
        let addr = held.local_addr().expect("the held address").to_string();
        let cases = [
            ("port already in use", addr.as_str()),
            ("not an address", "nowhere"),
        ];
        for (name, addr) in cases {
            let built = build_at("bind-failure-probe", addr).await;
            assert!(
                matches!(built, Err(CliError::Metrics(_))),
                "{name}: got {:?}",
                built.as_ref().map(|_| "a runtime")
            );
        }
    }

    /// KEDA reads `/scaling/pressure` from the metrics listener `build` starts,
    /// so the runtime's own pressure has to answer a real request on it.
    #[cfg(feature = "scaling")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn metrics_listener_serves_the_runtime_scaling_pressure() {
        let addr = free_local_addr();
        let runtime = ServiceRuntime::build(
            "scaling-route-probe",
            "SCALING_ROUTE_PROBE",
            &addr,
            "1.2.3",
            "probe",
            crate::shutdown::default_termination_grace(),
            vec![crate::ScalingComponent::new("probe", 1.0, 100.0)],
            #[cfg(feature = "version-check")]
            crate::VersionCheckConfig::default(),
        )
        .await
        .expect("the runtime builds");

        runtime
            .scaling
            .as_ref()
            .expect("the scaling feature builds a pressure")
            .set_component("probe", 42.0);

        let (status, body) = get(&addr, "/scaling/pressure").await;
        assert_eq!(
            status, 200,
            "KEDA's signal must be reachable, got body {body:?}"
        );
        assert_eq!(body, "42.00");

        runtime.shutdown.cancel();
    }

    /// OTLP push carries the gauge and not the route, so the runtime keeps the
    /// gauge current with no app code and no traffic.
    #[cfg(all(feature = "scaling", feature = "service-metrics"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_writes_the_scaling_pressure_gauge_with_no_traffic() {
        let runtime = probe_runtime("gauge-probe").await;

        assert_eq!(
            await_rendered_pressure(&runtime, 0.0).await,
            Some(0.0),
            "the gauge is written after build, before the app does anything"
        );

        runtime
            .scaling
            .as_ref()
            .expect("the scaling feature builds a pressure")
            .set_component("probe", 42.0);
        assert_eq!(
            await_rendered_pressure(&runtime, 42.0).await,
            Some(42.0),
            "the gauge follows the pressure within an interval"
        );

        runtime.shutdown.cancel();
    }

    /// An app that writes the gauge itself from `runtime.scaling` writes the
    /// same value the runtime does, so the two writers never disagree.
    #[cfg(all(feature = "scaling", feature = "service-metrics"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_app_writing_the_gauge_from_the_runtime_engine_agrees_with_the_runtime() {
        let runtime = probe_runtime("second-writer-probe").await;
        let engine = runtime
            .scaling
            .clone()
            .expect("the scaling feature builds a pressure");

        let attached = runtime
            .metrics
            .scaling_pressure_slot()
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
            .expect("build attaches the runtime's pressure");
        assert!(
            Arc::ptr_eq(&attached, &engine),
            "the gauge ticker reads the engine the app reads from runtime.scaling"
        );

        engine.set_component("probe", 42.0);
        runtime.service_metrics.scaling_pressure(engine.calculate());
        assert_eq!(await_rendered_pressure(&runtime, 42.0).await, Some(42.0));

        // Several more runtime ticks land on the value the app wrote.
        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(rendered_pressure(&runtime), Some(42.0));

        runtime.shutdown.cancel();
    }

    /// The ticker on its own, under a paused clock and a thread-local recorder:
    /// the current-thread runtime polls the spawned task on the test thread.
    #[cfg(all(feature = "scaling", feature = "service-metrics"))]
    mod gauge_ticker {
        use std::sync::{Arc, RwLock};
        use std::time::Duration;

        use tokio_util::sync::CancellationToken;

        use super::super::{SCALING_PRESSURE_GAUGE_INTERVAL, spawn_scaling_pressure_gauge};
        use super::pressure_sample;
        use crate::metrics::{MetricsManager, ScalingPressureSlot, ServiceMetrics};
        use crate::scaling::{ScalingComponent, ScalingPressure, ScalingPressureConfig};

        /// A pressure whose `probe` component reads straight through.
        fn probe_pressure() -> Arc<ScalingPressure> {
            Arc::new(ScalingPressure::new(
                ScalingPressureConfig::default(),
                vec![ScalingComponent::new("probe", 1.0, 100.0)],
            ))
        }

        fn slot(pressure: Option<Arc<ScalingPressure>>) -> ScalingPressureSlot {
            Arc::new(RwLock::new(pressure))
        }

        fn service_metrics() -> Arc<ServiceMetrics> {
            Arc::new(ServiceMetrics::register(&MetricsManager::new_for_test("")))
        }

        fn gauge(handle: &metrics_exporter_prometheus::PrometheusHandle) -> Option<f64> {
            pressure_sample(&handle.render())
        }

        /// Long enough for the task to take any tick that is due.
        async fn settle() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        #[tokio::test(start_paused = true)]
        async fn the_first_tick_writes_the_gauge_at_once() {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = ::metrics::set_default_local_recorder(&recorder);

            let shutdown = CancellationToken::new();
            let _task = spawn_scaling_pressure_gauge(
                slot(Some(probe_pressure())),
                service_metrics(),
                SCALING_PRESSURE_GAUGE_INTERVAL,
                shutdown.clone(),
            );
            settle().await;

            assert_eq!(
                gauge(&handle),
                Some(0.0),
                "written before any interval passes"
            );
            shutdown.cancel();
        }

        #[tokio::test(start_paused = true)]
        async fn each_tick_writes_whichever_pressure_is_attached_now() {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = ::metrics::set_default_local_recorder(&recorder);

            let runtime_pressure = probe_pressure();
            let served = slot(Some(Arc::clone(&runtime_pressure)));
            let shutdown = CancellationToken::new();
            let _task = spawn_scaling_pressure_gauge(
                Arc::clone(&served),
                service_metrics(),
                SCALING_PRESSURE_GAUGE_INTERVAL,
                shutdown.clone(),
            );
            settle().await;

            runtime_pressure.set_component("probe", 42.0);
            tokio::time::sleep(SCALING_PRESSURE_GAUGE_INTERVAL).await;
            assert_eq!(
                gauge(&handle),
                Some(42.0),
                "the next tick carries the change"
            );

            // An app that attaches its own pressure, as set_scaling_pressure does.
            let app_pressure = probe_pressure();
            app_pressure.set_component("probe", 77.0);
            *served.write().unwrap() = Some(app_pressure);
            tokio::time::sleep(SCALING_PRESSURE_GAUGE_INTERVAL).await;
            assert_eq!(
                gauge(&handle),
                Some(77.0),
                "the gauge follows what the route serves"
            );

            shutdown.cancel();
        }

        #[tokio::test(start_paused = true)]
        async fn the_task_ends_on_shutdown_and_writes_nothing_after() {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = ::metrics::set_default_local_recorder(&recorder);

            let pressure = probe_pressure();
            pressure.set_component("probe", 10.0);
            let shutdown = CancellationToken::new();
            let task = spawn_scaling_pressure_gauge(
                slot(Some(Arc::clone(&pressure))),
                service_metrics(),
                SCALING_PRESSURE_GAUGE_INTERVAL,
                shutdown.clone(),
            );
            settle().await;
            assert_eq!(gauge(&handle), Some(10.0));

            shutdown.cancel();
            tokio::time::timeout(SCALING_PRESSURE_GAUGE_INTERVAL, task.join())
                .await
                .expect("the task ends within one interval of the cancel")
                .expect("the task does not panic");

            pressure.set_component("probe", 90.0);
            tokio::time::sleep(5 * SCALING_PRESSURE_GAUGE_INTERVAL).await;
            assert_eq!(gauge(&handle), Some(10.0), "no write after shutdown");
        }

        #[tokio::test(start_paused = true)]
        async fn nothing_is_written_until_a_pressure_is_attached() {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let handle = recorder.handle();
            let _local = ::metrics::set_default_local_recorder(&recorder);

            let served = slot(None);
            let shutdown = CancellationToken::new();
            let _task = spawn_scaling_pressure_gauge(
                Arc::clone(&served),
                service_metrics(),
                SCALING_PRESSURE_GAUGE_INTERVAL,
                shutdown.clone(),
            );
            tokio::time::sleep(3 * SCALING_PRESSURE_GAUGE_INTERVAL).await;
            assert_eq!(gauge(&handle), None, "an empty slot is not a zero");

            let pressure = probe_pressure();
            pressure.set_component("probe", 5.0);
            *served.write().unwrap() = Some(pressure);
            tokio::time::sleep(SCALING_PRESSURE_GAUGE_INTERVAL).await;
            assert_eq!(gauge(&handle), Some(5.0));

            shutdown.cancel();
        }
    }

    /// Without `service-metrics` the runtime starts no ticker and writes no gauge.
    #[cfg(all(feature = "scaling", not(feature = "service-metrics")))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn runtime_writes_no_scaling_pressure_gauge_without_service_metrics() {
        let runtime = probe_runtime("no-gauge-probe").await;
        runtime
            .scaling
            .as_ref()
            .expect("the scaling feature builds a pressure")
            .set_component("probe", 42.0);

        tokio::time::sleep(std::time::Duration::from_secs(3)).await;
        assert_eq!(
            rendered_pressure(&runtime),
            None,
            "nothing writes the gauge"
        );

        runtime.shutdown.cancel();
    }

    /// Point the cascade at a settings file holding `yaml`.
    #[cfg(feature = "scaling")]
    fn configure(yaml: &str) {
        let dir = tempfile::tempdir().expect("config dir");
        std::fs::write(dir.path().join("settings.yaml"), yaml).expect("write settings.yaml");
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .expect("config setup");
    }

    /// What `/scaling/pressure` serves once it reads `want`, or the last body
    /// seen after three seconds.
    #[cfg(feature = "scaling")]
    async fn served_pressure(addr: &str, want: &str) -> String {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let (_, body) = get(addr, "/scaling/pressure").await;
            if body == want || tokio::time::Instant::now() >= deadline {
                return body;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    /// A 1 MiB limit is far below this process's own use, so the guard reads
    /// past the memory gate.
    #[cfg(feature = "scaling")]
    const OVER_LIMIT: &str = "memory:\n  limit_bytes: 1048576\n";

    /// A limit no test process nears.
    #[cfg(feature = "scaling")]
    const FAR_FROM_LIMIT: &str = "memory:\n  limit_bytes: 68719476736\n";

    /// With `scaling.runtime_feed` on, a guard at its limit makes the served
    /// pressure 100 with no app code, and the memory gauge follows.
    #[cfg(feature = "scaling")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_feed_turns_a_guard_over_its_limit_into_pressure_100() {
        configure(&format!("{OVER_LIMIT}scaling:\n  runtime_feed: true\n"));
        let addr = free_local_addr();
        let runtime = probe_runtime_at("feed-on-probe", &addr).await;

        assert_eq!(served_pressure(&addr, "100.00").await, "100.00");
        #[cfg(feature = "worker-batch")]
        assert!(format!("{:?}", runtime.batch_engine).contains("scaling: true"));
        #[cfg(feature = "service-metrics")]
        {
            let gauge = runtime.metrics.render().lines().find_map(|line| {
                line.strip_prefix("scaling_memory_pressure ")?
                    .parse::<f64>()
                    .ok()
            });
            assert!(gauge.is_some_and(|ratio| ratio >= 0.8), "{gauge:?}");
        }
        runtime.shutdown.cancel();
    }

    /// Off is the default, and then the same guard changes nothing: the served
    /// pressure is what the app's components say, and no feed starts.
    #[cfg(feature = "scaling")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn without_the_key_a_guard_over_its_limit_leaves_the_pressure_alone() {
        configure(OVER_LIMIT);
        let addr = free_local_addr();
        let runtime = probe_runtime_at("feed-off-probe", &addr).await;

        assert!(!runtime.feed_component("probe", || Some(90.0)));
        #[cfg(feature = "worker-batch")]
        assert!(format!("{:?}", runtime.batch_engine).contains("scaling: false"));
        tokio::time::sleep(std::time::Duration::from_millis(2500)).await;
        let (_, body) = get(&addr, "/scaling/pressure").await;
        assert_eq!(body, "0.00");
        #[cfg(feature = "service-metrics")]
        assert!(
            !runtime
                .metrics
                .render()
                .contains("scaling_memory_pressure ")
        );
        runtime.shutdown.cancel();
    }

    /// With the key on and memory far from its limit, the gate stays shut and
    /// an app component reaches the served pressure through `feed_component`.
    #[cfg(feature = "scaling")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn feed_component_sets_a_component_and_the_gate_stays_shut() {
        configure(&format!("{FAR_FROM_LIMIT}scaling:\n  runtime_feed: true\n"));
        let addr = free_local_addr();
        let runtime = probe_runtime_at("feed-component-probe", &addr).await;

        assert!(runtime.feed_component("probe", || Some(42.0)));
        assert_eq!(served_pressure(&addr, "42.00").await, "42.00");
        runtime.shutdown.cancel();
    }

    /// A runtime with one `probe` component (weight 1, saturating at 100), so a
    /// component value reads straight through as the pressure.
    async fn probe_runtime(name: &str) -> ServiceRuntime {
        probe_runtime_at(name, "127.0.0.1:0").await
    }

    /// [`probe_runtime`] with its metrics listener on `addr`.
    async fn probe_runtime_at(name: &str, addr: &str) -> ServiceRuntime {
        build_at(name, addr).await.expect("the runtime builds")
    }

    /// Build the probe runtime with its metrics listener on `addr`.
    async fn build_at(name: &str, addr: &str) -> Result<ServiceRuntime, CliError> {
        ServiceRuntime::build(
            name,
            "PROBE",
            addr,
            "1.2.3",
            "probe",
            crate::shutdown::default_termination_grace(),
            vec![crate::ScalingComponent::new("probe", 1.0, 100.0)],
            #[cfg(feature = "version-check")]
            crate::VersionCheckConfig::default(),
        )
        .await
    }

    /// The bare `scaling_pressure` sample in the runtime's Prometheus output.
    #[cfg(feature = "scaling")]
    fn rendered_pressure(runtime: &ServiceRuntime) -> Option<f64> {
        pressure_sample(&runtime.metrics.render())
    }

    /// The bare `scaling_pressure` sample in Prometheus text, or `None` when the
    /// gauge was never set.
    #[cfg(feature = "scaling")]
    fn pressure_sample(rendered: &str) -> Option<f64> {
        rendered.lines().find_map(|line| {
            line.strip_prefix("scaling_pressure ")?
                .trim()
                .parse::<f64>()
                .ok()
        })
    }

    /// The rendered gauge once it reads `want`, or the last value seen when
    /// three seconds pass without it.
    #[cfg(all(feature = "scaling", feature = "service-metrics"))]
    async fn await_rendered_pressure(runtime: &ServiceRuntime, want: f64) -> Option<f64> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let seen = rendered_pressure(runtime);
            if seen.is_some_and(|v| (v - want).abs() < 1e-9)
                || tokio::time::Instant::now() >= deadline
            {
                return seen;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }
}
