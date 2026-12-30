// Project:   scalo
// File:      crates/scalo/src/sub/cli/app.rs
// Purpose:   ServiceApp trait and standard lifecycle runner
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Application trait and lifecycle runner for data-plane services.
//!
//! Provides the standard startup sequence: parse -> log -> config -> dispatch.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::cli::{CommonArgs, ServiceApp, CliError, VersionInfo, run_app};
//!
//! struct MyApp { common: CommonArgs }
//!
//! impl ServiceApp for MyApp {
//!     type Config = MyConfig;
//!
//!     fn name(&self) -> &str { "my-service" }
//!     fn env_prefix(&self) -> &str { "MY_SERVICE" }
//!     fn version_info(&self) -> VersionInfo {
//!         VersionInfo::new("my-service", env!("CARGO_PKG_VERSION"))
//!     }
//!     fn common_args(&self) -> &CommonArgs { &self.common }
//!     fn load_config(&self, path: Option<&str>) -> Result<MyConfig, CliError> { todo!() }
//!     async fn run_service(&self, config: MyConfig) -> Result<(), CliError> { todo!() }
//! }
//! ```

use std::fmt::Debug;

use serde::de::DeserializeOwned;

use super::error::CliError;
use super::version::VersionInfo;
use super::{CommonArgs, StandardCommand, output};

/// The build's `GIT_COMMIT`, for a service whose `VersionInfo` names none.
const BUILD_COMMIT: &str = match option_env!("GIT_COMMIT") {
    Some(commit) => commit,
    None => "unknown",
};

/// The commit the service reports in its app info and manifest.
fn build_commit(version_info: &VersionInfo) -> &str {
    version_info.commit.as_deref().unwrap_or(BUILD_COMMIT)
}

/// Trait for data-plane service applications.
///
/// Implement this trait to get the standard CLI lifecycle for free.
/// The 80% common behaviour (logging, config, metrics, version) is handled
/// by `run_app()`. Your app provides the 20% (config type, service logic).
pub trait ServiceApp: Sized {
    /// Application-specific configuration type.
    type Config: DeserializeOwned + Debug + Send + Sync;

    /// Service name (e.g. "my-service").
    fn name(&self) -> &str;

    /// Environment variable prefix for config cascade (e.g. "MY_SERVICE").
    fn env_prefix(&self) -> &str;

    /// Version information for this service.
    fn version_info(&self) -> VersionInfo;

    /// Access the common CLI arguments.
    fn common_args(&self) -> &CommonArgs;

    /// Resolve the active subcommand.
    ///
    /// Returns `None` to default to `StandardCommand::Run`.
    fn command(&self) -> Option<&StandardCommand> {
        None
    }

    /// Load application configuration from the given path (or defaults).
    ///
    /// # Errors
    ///
    /// Returns `CliError` if configuration cannot be loaded or parsed.
    fn load_config(&self, path: Option<&str>) -> Result<Self::Config, CliError>;

    /// Run the main service loop.
    ///
    /// Called after logging, config, and [`ServiceRuntime`](super::ServiceRuntime)
    /// are initialised. The runtime contains all common infrastructure (metrics,
    /// memory guard, shutdown token, scaling pressure, and the worker pool when
    /// `worker-pool` is on). Apps just use it -- no boilerplate needed.
    ///
    /// # Errors
    ///
    /// Returns `CliError` if the service encounters a fatal error.
    fn run_service(
        &self,
        config: Self::Config,
        runtime: super::ServiceRuntime,
    ) -> impl std::future::Future<Output = Result<(), CliError>> + Send;

    /// Report on a configuration the service has just loaded: what it
    /// accepted but will not apply, a setting that is inert, a deprecated
    /// spelling.
    ///
    /// [`run_app`] calls it once per loaded config, after the logger is up
    /// and before the idle gate, and again for each config the gate reloads.
    /// So an app idling with no work has already said what is wrong with its
    /// config. The default does nothing.
    fn on_config_loaded(&self, _config: &Self::Config) {}

    /// The addresses this app will receive OTLP on, given its config.
    ///
    /// scalo exports its metrics and traces to `http://localhost` by default.
    /// An app that listens there would take in its own telemetry for ever. So
    /// an exporter whose endpoint is one of these stays off and logs a warning.
    /// An endpoint on another host with the same port still exports. It is read
    /// once, before the first exporter starts.
    fn otlp_listeners(&self, _config: &Self::Config) -> Vec<std::net::SocketAddr> {
        Vec::new()
    }

    /// The Group Policy or MDM store an administrator manages this service
    /// through. [`run_app`] merges it into the cascade after the config files
    /// and before env vars, and `load_config` reads it into `Self::Config` with
    /// [`load_typed_managed`](crate::config::load_typed_managed). The default
    /// is `None`, so nothing is read.
    #[cfg(feature = "config")]
    fn managed_source(&self) -> Option<crate::config::ManagedSource> {
        None
    }

    /// Does this configuration give the service work to do?
    ///
    /// The app's EMPTINESS PREDICATE, and nothing else: `load_config` still
    /// refuses a structurally invalid config loudly, but a config that is valid
    /// and simply empty of work -- no enabled sources, no topics, no
    /// destination -- returns [`WorkState::Idle`](crate::lifecycle::WorkState::Idle)
    /// with the operator-facing reason.
    ///
    /// [`run_app`] then keeps the service Ready with no transports open until a
    /// config change gives it work. See [`crate::lifecycle`] for what idle looks
    /// like from outside. The default is
    /// [`Active`](crate::lifecycle::WorkState::Active), so an app that does not
    /// override this never idles.
    ///
    /// ```rust,ignore
    /// fn work_state(&self, config: &Self::Config) -> WorkState {
    ///     WorkState::idle_if(config.sources.enabled().next().is_none(), "no enabled sources")
    /// }
    /// ```
    #[cfg(feature = "lifecycle")]
    fn work_state(&self, _config: &Self::Config) -> crate::lifecycle::WorkState {
        crate::lifecycle::WorkState::Active
    }

    /// The check `/readyz` consults once the service is running.
    ///
    /// [`run_app`] installs it before handing control to `run_service`, so
    /// there is no window where the service reads ready before the app has
    /// said what ready means. `/readyz` answers 503 from the moment the
    /// metrics listener binds until that handoff, then this check decides,
    /// together with the health registry. Build it over state the app flips
    /// once its listeners and transports are up:
    ///
    /// ```rust,ignore
    /// fn readiness_check(&self, _config: &Self::Config) -> Option<ReadinessFn> {
    ///     let bound = Arc::clone(&self.listeners_bound);
    ///     Some(Arc::new(move || bound.load(Ordering::Acquire)))
    /// }
    /// ```
    ///
    /// The default is `None`: the service reads ready from the handoff until
    /// `run_service` sets a check of its own.
    fn readiness_check(&self, _config: &Self::Config) -> Option<crate::metrics::ReadinessFn> {
        None
    }

    /// Provide scaling pressure components for KEDA autoscaling.
    ///
    /// Override to register app-specific scaling signals (buffer depth,
    /// consumer lag, error rate, etc.). The default returns an empty vec.
    #[cfg(feature = "scaling")]
    fn scaling_components(&self, _config: &Self::Config) -> Vec<crate::ScalingComponent> {
        vec![]
    }

    /// Describe this service's own metrics: its metric groups and anything
    /// else it emits itself.
    ///
    /// Called by the `metrics-manifest` and `generate-artefacts` subcommands to
    /// capture the full metric catalogue without starting the service. The
    /// scalo runtime set (`ServiceMetrics`, app info, and the worker pool and
    /// batch engine sets when compiled in) is always included, so an override
    /// describes only what the app adds. The default is a no-op.
    #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
    fn register_metrics(&self, _manager: &crate::metrics::MetricsManager) {}

    /// Build the deployment contract for this service.
    ///
    /// Called by `generate-artefacts` to produce container specs, health
    /// endpoints, KEDA config, and metrics manifest, after the app's config
    /// has loaded, so a contract may read the cascade
    /// ([`base_image_from_cascade`](crate::deployment::base_image_from_cascade)).
    /// The default returns `None`. Override to provide a contract.
    #[cfg(feature = "deployment")]
    fn deployment_contract(&self) -> Option<crate::deployment::DeploymentContract> {
        None
    }

    /// The service's own pipeline for `bench-memory`, reading from
    /// `bench.source` and sending to `bench.sink` until `runtime.shutdown` is
    /// cancelled.
    ///
    /// `bench-memory` builds the runtime as `run` does, feeds the source the
    /// standard load, samples the process's memory over the window, then
    /// cancels the shutdown token and waits for the future. Build the same
    /// stages `run_service` builds, with these two transports in place of the
    /// configured ones. The default is `None`, and `bench-memory` then exits
    /// non-zero.
    #[cfg(feature = "bench-memory")]
    fn bench_pipeline(
        &self,
        _config: Self::Config,
        _runtime: super::ServiceRuntime,
        _bench: super::BenchPipeline,
    ) -> Option<impl std::future::Future<Output = Result<(), CliError>> + Send> {
        None::<std::future::Ready<Result<(), CliError>>>
    }

    /// Default version-check configuration for this service.
    ///
    /// The runtime overlays the `version_check` config cascade on this, so
    /// any key a deployment sets -- an explicit `enabled: false` included
    /// -- wins. Override to supply the service's releases endpoint. The
    /// default has none, which leaves the check inert.
    #[cfg(feature = "version-check")]
    fn version_check_defaults(&self) -> crate::VersionCheckConfig {
        crate::VersionCheckConfig::default()
    }
}

/// Drive the standard data-plane service lifecycle.
///
/// Every command but `version` first sets up scalo's config cascade from
/// the file `--config` names, else the one `{PREFIX}_CONFIG` names
/// ([`CommonArgs::config_path`]), with the prefix
/// [`env_prefix`](ServiceApp::env_prefix). So each cascade reader
/// (`version_check`, `scaling`, `logger` and the rest) sees the app's config
/// however `load_config` reads it, and `load_config` is given the same path.
/// A cascade the app set up already is kept.
///
/// Handles subcommand dispatch:
/// - `run` (default): load config -> init logger -> run service
/// - `version`: print version info and exit
/// - `config-check`: load config, validate, print summary
///
/// The logger is flushed before it returns, on success or error.
///
/// # Errors
///
/// Returns `CliError` if any lifecycle step fails.
pub async fn run_app<A: ServiceApp>(app: A) -> Result<(), CliError> {
    let result = run_command(app).await;
    #[cfg(feature = "logger")]
    crate::logger::flush();
    result
}

/// [`run_app`] short of the closing logger flush.
async fn run_command<A: ServiceApp>(app: A) -> Result<(), CliError> {
    let command = app.command().cloned().unwrap_or(StandardCommand::Run);
    let args = app.common_args();
    let config_file = args.config_path(app.env_prefix());
    if let Some(path) = &config_file {
        crate::config::watch::note_load(std::path::Path::new(path));
    }
    if !is_standalone(&command) {
        setup_cascade(&app, &command)?;
    }

    match command {
        StandardCommand::Version => {
            let info = app.version_info();
            println!("{info}");
            Ok(())
        }

        StandardCommand::ConfigCheck => {
            // Same order as `run`: the level this command REPORTS is resolved
            // partly from config, so a logger built first would report the
            // default rather than what the cascade actually yields.
            let config_path = config_file.as_deref();
            let loaded = app.load_config(config_path);
            #[cfg(feature = "config")]
            let loaded = loaded.and_then(|config| no_ignored_env().map(|()| config));
            #[cfg(feature = "logger")]
            init_logger(args)?;

            match loaded {
                Ok(config) => {
                    output::print_success("configuration is valid");
                    if !args.quiet {
                        eprintln!();
                        output::print_kv("service", &app.name());
                        output::print_kv("config", &config_path.unwrap_or("(defaults)"));
                        output::print_kv("log_level", &args.effective_log_level());
                        output::print_kv("log_format", &args.effective_log_format());
                        output::print_kv("metrics_addr", &args.effective_metrics_addr());
                        eprintln!();
                        // Mask the Debug dump before printing: configs hold
                        // ENV-sourced secrets in plain `String` fields, so
                        // `{config:#?}` would print them in clear text.
                        // Without the `logger` feature the consumer has opted
                        // out of every sensitive-field defence anyway, so an
                        // unmasked print here is consistent.
                        let raw = format!("{config:#?}");
                        #[cfg(feature = "logger")]
                        let masked = {
                            let default_fields = crate::logger::default_sensitive_fields();
                            let patterns: Vec<&str> =
                                default_fields.iter().map(String::as_str).collect();
                            crate::logger::mask_sensitive_string(&raw, &patterns)
                        };
                        #[cfg(not(feature = "logger"))]
                        let masked = raw;
                        eprintln!("  config: {masked}");
                    }
                    Ok(())
                }
                Err(e) => {
                    output::print_error(&format!("configuration invalid: {e}"));
                    Err(e)
                }
            }
        }

        #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
        StandardCommand::MetricsManifest => {
            load_config_for_artefacts(&app);
            let manifest = build_metrics_manifest(&app, &manifest_manager());
            print!("{}", artefact_json(&manifest, "metrics manifest")?);
            Ok(())
        }
        #[cfg(not(any(feature = "metrics", feature = "otel-metrics")))]
        StandardCommand::MetricsManifest => {
            output::print_error("metrics feature not enabled -- no manifest available");
            Err(CliError::Service("metrics feature not enabled".into()))
        }

        StandardCommand::GenerateArtefacts(ref artefact_args) => {
            generate_artefacts(&app, artefact_args)?;
            Ok(())
        }

        StandardCommand::EmitDockerfile => emit(&app, Emit::Dockerfile),
        StandardCommand::EmitCompose => emit(&app, Emit::Compose),
        StandardCommand::EmitContract => emit(&app, Emit::Contract),

        StandardCommand::ConfigSchema(ref cfg_args) => {
            #[cfg(feature = "deployment")]
            {
                emit_config_schema(&app, &cfg_args.dir)?;
                Ok(())
            }
            #[cfg(not(feature = "deployment"))]
            {
                let _ = cfg_args;
                output::print_error(
                    "deployment feature not enabled -- no config artefacts available",
                );
                Err(CliError::Service("deployment feature not enabled".into()))
            }
        }

        StandardCommand::BenchMemory(ref bench_args) => {
            #[cfg(feature = "bench-memory")]
            {
                let result = super::bench::run(&app, bench_args, config_file.as_deref()).await;
                crate::shutdown::flush_telemetry();
                result
            }
            #[cfg(not(feature = "bench-memory"))]
            {
                let _ = bench_args;
                output::print_error("bench-memory feature not enabled -- no bench available");
                Err(CliError::Service("bench-memory feature not enabled".into()))
            }
        }

        StandardCommand::Run => {
            let config_path = config_file.as_deref();
            let (config, runtime) = start_service(&app, config_path).await?;

            // Idle until configured. Evaluated HERE -- after the runtime, so
            // /livez and /readyz are already serving -- and not before, or an
            // app with nothing to do would crash-loop with no probe surface.
            #[cfg(feature = "lifecycle")]
            let result = match wait_for_work(&app, config, config_path, &runtime.metrics).await {
                Some(config) => hand_over(&app, config, runtime).await,
                None => Ok(()),
            };
            #[cfg(not(feature = "lifecycle"))]
            let result = hand_over(&app, config, runtime).await;

            crate::shutdown::flush_telemetry();

            result
        }

        #[cfg(feature = "top")]
        StandardCommand::Top(ref top_args) => {
            let top_config = crate::top::TopConfig::from_args(top_args);
            crate::top::run_top(&top_config).map_err(|e| CliError::Service(e.to_string()))
        }

        #[cfg(feature = "tls")]
        StandardCommand::Tls(super::commands::TlsCommand::Names) => {
            print!("{}", crate::tls::names_report());
            Ok(())
        }
    }
}

/// Whether `command` reads no config, so runs without the cascade.
fn is_standalone(command: &StandardCommand) -> bool {
    match command {
        StandardCommand::Version => true,
        #[cfg(feature = "tls")]
        StandardCommand::Tls(_) => true,
        _ => false,
    }
}

/// Whether `command` runs the service, or reports whether it would run.
#[cfg(feature = "config")]
const fn runs_service(command: &StandardCommand) -> bool {
    matches!(
        command,
        StandardCommand::Run | StandardCommand::BenchMemory(_) | StandardCommand::ConfigCheck
    )
}

/// The termination grace the app's deployment contract gives its pod, which
/// sets the default drain deadline, else the contract default.
fn termination_grace<A: ServiceApp>(app: &A) -> std::time::Duration {
    #[cfg(feature = "deployment")]
    if let Some(contract) = app.deployment_contract() {
        return std::time::Duration::from_secs(u64::from(contract.termination_grace_seconds));
    }
    #[cfg(not(feature = "deployment"))]
    let _ = app;
    crate::shutdown::default_termination_grace()
}

/// Load the config, start the logger, and build the runtime the way `run`
/// does before it hands over to the app.
pub(super) async fn start_service<A: ServiceApp>(
    app: &A,
    config_path: Option<&str>,
) -> Result<(A::Config, super::ServiceRuntime), CliError> {
    let args = app.common_args();
    let version_info = app.version_info();

    // Config loads first because the logger's OTLP span exporter reads the cascade.
    let loaded = app.load_config(config_path);
    #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
    if let Ok(config) = &loaded {
        crate::otel_endpoint::set_own_listeners(app.otlp_listeners(config));
    }
    #[cfg(feature = "logger")]
    init_logger_for_service(args, app.name(), &version_info.version)?;
    let config = loaded?;

    tracing::info!(
        service = app.name(),
        version = version_info.version,
        config = config_path.unwrap_or("(defaults)"),
        "starting service"
    );

    tracing::debug!(?config, "configuration loaded");
    app.on_config_loaded(&config);

    let runtime = super::ServiceRuntime::build(
        app.name(),
        app.env_prefix(),
        &args.effective_metrics_addr(),
        &version_info.version,
        build_commit(&version_info),
        termination_grace(app),
        #[cfg(feature = "scaling")]
        app.scaling_components(&config),
        #[cfg(feature = "version-check")]
        app.version_check_defaults(),
    )
    .await?;
    #[cfg(feature = "config")]
    crate::config::flat_env::warn_single_underscore_env(app.env_prefix());
    Ok((config, runtime))
}

/// Hand control to the app: install its readiness check, then let `/readyz`
/// consult it, then run the service.
async fn hand_over<A: ServiceApp>(
    app: &A,
    config: A::Config,
    runtime: super::ServiceRuntime,
) -> Result<(), CliError> {
    if let Some(check) = app.readiness_check(&config) {
        runtime.metrics.set_readiness_fn(check);
    }
    runtime
        .metrics
        .set_service_phase(crate::metrics::ServicePhase::Running);
    // An `async` block that uses one field of the runtime drops the rest when
    // `run_service` returns it, so the listener is held here.
    let _serving = runtime.metrics.hold_background();
    app.run_service(config, runtime).await
}

/// Hold the service at the idle gate until its configuration gives it work.
///
/// Returns the config to run with, or `None` when shutdown arrived while the
/// service was still idle (exit cleanly -- never start work on the way out).
/// Every wake re-reads the config through the app's own `load_config`, so the
/// predicate sees exactly what a fresh start would see. A load that fails while
/// idle is logged and the previous config kept, matching the reloader.
#[cfg(feature = "lifecycle")]
async fn wait_for_work<A: ServiceApp>(
    app: &A,
    mut config: A::Config,
    config_path: Option<&str>,
    metrics: &crate::metrics::MetricsManager,
) -> Option<A::Config> {
    use crate::lifecycle::{GateWake, IdleGate, WorkState, idle_watch, wait_on};

    let mut gate = IdleGate::new();
    // One watch from the load on, so an edit between two waits still fires.
    let mut watch = idle_watch(config_path.map(std::path::Path::new));
    watch.prime_from_load().await;
    loop {
        match app.work_state(&config) {
            WorkState::Active => {
                gate.leave_idle();
                return Some(config);
            }
            WorkState::Idle(reason) => {
                if !gate.is_idle() {
                    watch = watch.with_sighup(true);
                }
                gate.enter_idle(&reason);
                metrics.set_service_phase(crate::metrics::ServicePhase::Idle);
            }
        }

        if wait_on(&mut watch).await == GateWake::ShuttingDown {
            tracing::info!("shutting down while idle -- no work was ever configured");
            return None;
        }

        match app.load_config(config_path) {
            Ok(reloaded) => {
                watch.applied();
                app.on_config_loaded(&reloaded);
                config = reloaded;
            }
            Err(e) => {
                tracing::warn!(error = %e, "config reload while idle failed, keeping the current config");
            }
        }
    }
}

/// Initialise the logger from CLI arguments.
#[cfg(feature = "logger")]
fn init_logger(args: &CommonArgs) -> Result<(), CliError> {
    let opts = args.to_logger_options()?;
    crate::logger::setup(opts)?;
    Ok(())
}

/// Initialise the logger with service name and version injected into JSON output.
#[cfg(feature = "logger")]
fn init_logger_for_service(
    args: &CommonArgs,
    service_name: &str,
    service_version: &str,
) -> Result<(), CliError> {
    let opts = args.to_logger_options()?;
    crate::logger::setup(crate::logger::LoggerOptions {
        service_name: Some(service_name.to_string()),
        service_version: Some(service_version.to_string()),
        ..opts
    })?;
    Ok(())
}

/// Refuse a config whose env vars hold a value that can't be read. `run` warns
/// and keeps the value it had, so only `config-check` calls this.
#[cfg(feature = "config")]
fn no_ignored_env() -> Result<(), CliError> {
    let names = crate::config::ignored_env();
    if names.is_empty() {
        return Ok(());
    }
    Err(CliError::Config(format!(
        "the value of {} can't be read, so it is ignored",
        names.join(", ")
    )))
}

/// Set up the config cascade from the app's config file and env prefix.
#[cfg(feature = "config")]
fn setup_cascade<A: ServiceApp>(app: &A, command: &StandardCommand) -> Result<(), CliError> {
    let mut options = app.common_args().to_config_options(app.env_prefix());
    options.managed = app.managed_source();
    let installed = if runs_service(command) {
        crate::config::setup_for_service(options)
    } else {
        crate::config::setup_for_output(options)
    };
    match installed {
        Ok(()) | Err(crate::config::ConfigError::AlreadyInitialised) => {}
        Err(e) => return Err(CliError::Config(e.to_string())),
    }
    // Sections the logger and the CLI read where no error can be returned.
    let bad = crate::cascade::check_runtime_sections();
    if bad.is_empty() {
        Ok(())
    } else {
        let listed: Vec<String> = bad.iter().map(ToString::to_string).collect();
        Err(CliError::Config(listed.join("; ")))
    }
}

/// Without the `config` feature there is no cascade to set up.
#[cfg(not(feature = "config"))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the same signature as the config-feature build"
)]
const fn setup_cascade<A: ServiceApp>(
    _app: &A,
    _command: &StandardCommand,
) -> Result<(), CliError> {
    Ok(())
}

/// Load the app's config for a subcommand that generates artefacts, once and
/// before anything reads the cascade.
///
/// Best-effort: a load that fails is reported on stderr, so stdout stays pure
/// output, and the artefacts take the defaults.
fn load_config_for_artefacts<A: ServiceApp>(app: &A) {
    let config_file = app.common_args().config_path(app.env_prefix());
    if let Err(e) = app.load_config(config_file.as_deref()) {
        output::print_warn(&format!(
            "config did not load, so the artefacts take the defaults rather than the config \
             cascade: {e}"
        ));
    }
}

/// The manager a manifest subcommand describes into: offline, under the
/// namespace the running service takes from the same config, with no
/// registration time, because nothing was registered by a running service.
///
/// Reads the cascade [`load_config_for_artefacts`] has already loaded.
#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
fn manifest_manager() -> crate::metrics::MetricsManager {
    // `setup_cascade` has already refused a `metrics` section that does not parse.
    let namespace = crate::metrics::MetricsSettings::from_cascade()
        .unwrap_or_default()
        .namespace;
    let manager = crate::metrics::MetricsManager::with_config(
        crate::metrics::MetricsConfig::offline(&namespace),
    );
    manager.registry().clear_registered_at();
    manager
}

/// The manifest a service's subcommands publish: the scalo runtime set, then
/// whatever the app's [`ServiceApp::register_metrics`] adds.
///
/// An app that adds nothing is warned on stderr and the command still
/// succeeds, because the runtime set alone is a true manifest.
#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
fn build_metrics_manifest<A: ServiceApp>(
    app: &A,
    mgr: &crate::metrics::MetricsManager,
) -> crate::metrics::ManifestResponse {
    let registry = mgr.registry();
    registry.set_app_name(app.name());
    let version_info = app.version_info();
    let _service = super::runtime::register_runtime_metrics(
        mgr,
        &version_info.version,
        build_commit(&version_info),
    );
    let scalo_owned = registry.manifest().metrics.len();

    app.register_metrics(mgr);

    let manifest = registry.manifest();
    if manifest.metrics.len() == scalo_owned {
        output::print_warn(&format!(
            "`{}` describes no metrics of its own -- the manifest lists the scalo runtime set \
             only. Override ServiceApp::register_metrics to add the app's.",
            app.name()
        ));
    }
    manifest
}

/// Pretty JSON ending in one newline, the form every artefact scalo writes
/// takes, so `metrics-manifest` on stdout and the file `generate-artefacts`
/// writes are the same bytes.
pub(super) fn artefact_json<T: serde::Serialize>(
    value: &T,
    what: &str,
) -> Result<String, CliError> {
    serde_json::to_string_pretty(value)
        .map(ending_in_newline)
        .map_err(|e| CliError::Service(format!("{what} JSON failed: {e}")))
}

/// `text` with one trailing newline, added only when it lacks one.
fn ending_in_newline(mut text: String) -> String {
    if !text.ends_with('\n') {
        text.push('\n');
    }
    text
}

/// Refuse a contract whose `default_config` binds a listener that no port
/// declares, or declares with another number, because the artefacts would
/// ship a pod whose listener nothing routes to.
#[cfg(feature = "deployment")]
fn refuse_undeclared_listeners(
    contract: &crate::deployment::DeploymentContract,
) -> Result<(), CliError> {
    let findings = contract.undeclared_listeners();
    if findings.is_empty() {
        return Ok(());
    }
    let lines: Vec<String> = findings.iter().map(|m| format!("  {m}")).collect();
    Err(CliError::Service(format!(
        "{app}: listeners and declared ports disagree, so no artefacts were written -- \
         declare a port with `bound_from` naming the listen path (with the port it binds), \
         or add a send-only path to `unbound_listen_paths`:\n{lines}",
        app = contract.app_name,
        lines = lines.join("\n"),
    )))
}

/// The app's contract with the `memory` block read from `profile_path`.
///
/// The profile file is the only source of the block, so a contract that sets
/// `memory` itself is rejected, and so is a profile with no contract to go in.
#[cfg(feature = "deployment")]
fn with_memory_profile(
    contract: Option<crate::deployment::DeploymentContract>,
    profile_path: Option<&str>,
) -> Result<Option<crate::deployment::DeploymentContract>, CliError> {
    let Some(mut contract) = contract else {
        return match profile_path {
            Some(path) => Err(CliError::InvalidArgument(format!(
                "--memory-profile {path}: the app builds no deployment contract to carry it"
            ))),
            None => Ok(None),
        };
    };
    if contract.memory.is_some() {
        return Err(CliError::Service(format!(
            "{app}: the contract sets `memory` in code, so no artefacts were written -- the \
             figures come only from a `bench-memory` profile passed as --memory-profile",
            app = contract.app_name,
        )));
    }
    if let Some(path) = profile_path {
        let text = std::fs::read_to_string(path)
            .map_err(|e| CliError::InvalidArgument(format!("--memory-profile {path}: {e}")))?;
        let profile: crate::deployment::MemoryProfile =
            serde_json::from_str(&text).map_err(|e| {
                CliError::InvalidArgument(format!(
                    "--memory-profile {path}: not a bench-memory profile: {e}"
                ))
            })?;
        contract.memory = Some(profile);
    }
    Ok(Some(contract))
}

/// Generate all CI artefacts for this service.
///
/// Loads the app's config once, best-effort, before the contract is built, so
/// the contract and the manifest follow the config cascade, and a dev box and
/// CI with different config can differ. Writes the metrics manifest,
/// deployment contract, container manifest, runtime stage and config
/// artefacts into the output directory. The same build and config give
/// the same bytes on every run: nothing is stamped per run. A contract that
/// fails [`DeploymentContract::validate`](crate::deployment::DeploymentContract::validate),
/// or has an undeclared listener, is refused before anything is written.
fn generate_artefacts<A: ServiceApp>(
    app: &A,
    args: &super::commands::GenerateArtefactsArgs,
) -> Result<(), CliError> {
    load_config_for_artefacts(app);

    #[cfg(feature = "deployment")]
    let deployment_contract =
        with_memory_profile(app.deployment_contract(), args.memory_profile.as_deref())?;
    #[cfg(not(feature = "deployment"))]
    if let Some(path) = &args.memory_profile {
        return Err(CliError::InvalidArgument(format!(
            "--memory-profile {path}: the deployment feature is off, so there is no contract to carry it"
        )));
    }
    #[cfg(feature = "deployment")]
    if let Some(contract) = &deployment_contract {
        contract.validate().map_err(|e| {
            CliError::Service(format!(
                "{app}: the deployment contract is not one every generator can render, so no \
                 artefacts were written -- {e}",
                app = contract.app_name,
            ))
        })?;
        refuse_undeclared_listeners(contract)?;
    }

    let output_dir = std::path::Path::new(&args.output_dir);
    std::fs::create_dir_all(output_dir)
        .map_err(|e| CliError::Service(format!("failed to create output dir: {e}")))?;

    let mut generated: Vec<String> = Vec::new();

    // Metrics manifest
    #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
    {
        let manifest = build_metrics_manifest(app, &manifest_manager());
        let path = output_dir.join("metrics-manifest.json");
        let json = artefact_json(&manifest, "metrics manifest")?;
        std::fs::write(&path, &json)
            .map_err(|e| CliError::Service(format!("failed to write {}: {e}", path.display())))?;
        generated.push(format!(
            "metrics-manifest.json ({} metrics)",
            manifest.metrics.len()
        ));
    }

    // Deployment contract + container manifest
    #[cfg(feature = "deployment")]
    if deployment_contract.is_none() {
        output::print_warn(&format!(
            "ServiceApp::deployment_contract() returned None for `{}` -- \
             only metrics-manifest.json will be generated. \
             Implement the trait hook to emit deployment-contract.json, \
             container-manifest.json, and Dockerfile.runtime.",
            app.name()
        ));
    }
    #[cfg(feature = "deployment")]
    if let Some(contract) = deployment_contract {
        // Full deployment contract, the input the scalo-service chart renders
        let path = output_dir.join("deployment-contract.json");
        let json = artefact_json(&contract, "deployment contract")?;
        std::fs::write(&path, &json)
            .map_err(|e| CliError::Service(format!("failed to write {}: {e}", path.display())))?;
        generated.push("deployment-contract.json".to_string());

        // Container manifest (minimal subset for CI image builds)
        let cm_path = output_dir.join("container-manifest.json");
        let cm_json = crate::deployment::generate::generate_container_manifest(&contract)
            .map(ending_in_newline)
            .map_err(|e| CliError::Service(format!("container manifest failed: {e}")))?;
        std::fs::write(&cm_path, &cm_json).map_err(|e| {
            CliError::Service(format!("failed to write {}: {e}", cm_path.display()))
        })?;
        generated.push("container-manifest.json".to_string());

        // Runtime stage Dockerfile fragment (for CI composition)
        let rt_path = output_dir.join("Dockerfile.runtime");
        let rt_content = crate::deployment::generate::generate_runtime_stage(&contract)
            .map_err(|e| CliError::Service(format!("runtime stage failed: {e}")))?;
        std::fs::write(&rt_path, &rt_content).map_err(|e| {
            CliError::Service(format!("failed to write {}: {e}", rt_path.display()))
        })?;
        generated.push("Dockerfile.runtime".to_string());

        // Reflectable config artefacts (config-schema.{json,yaml} +
        // capability-catalog.{json,yaml}). Emitted only when the contract carries a
        // config_schema and/or capabilities (scalo-rs#6). Same output as the
        // standalone `config-schema` subcommand, so the drift test is stable
        // whichever produced the committed copy.
        let cfg_written = crate::deployment::emit_config_artifacts(&contract, output_dir)
            .map_err(|e| CliError::Service(format!("config artefacts failed: {e}")))?;
        for p in &cfg_written {
            let name = p
                .file_name()
                .and_then(std::ffi::OsStr::to_str)
                .unwrap_or("config-artefact");
            generated.push(name.to_string());
        }
    }

    if generated.is_empty() {
        output::print_warn("no artefacts generated (no metrics or deployment features enabled)");
    } else {
        output::print_success(&format!(
            "generated {} artefact(s) in {}",
            generated.len(),
            output_dir.display()
        ));
        for name in &generated {
            output::print_kv("  wrote", name);
        }
    }

    Ok(())
}

/// What an `emit-*` command prints.
#[derive(Debug, Clone, Copy)]
enum Emit {
    Dockerfile,
    Compose,
    Contract,
}

/// Print one rendering of the app's deployment contract to stdout, which
/// carries nothing else: warnings go to stderr.
fn emit<A: ServiceApp>(app: &A, what: Emit) -> Result<(), CliError> {
    #[cfg(feature = "deployment")]
    {
        print!("{}", render_emit(app, what)?);
        Ok(())
    }
    #[cfg(not(feature = "deployment"))]
    {
        let _ = (app, what);
        output::print_error("deployment feature not enabled -- no contract to emit");
        Err(CliError::Service("deployment feature not enabled".into()))
    }
}

/// The text `emit` prints. Loads the config best-effort first, as
/// `generate-artefacts` does, so a contract that reads the cascade renders
/// the same here.
#[cfg(feature = "deployment")]
fn render_emit<A: ServiceApp>(app: &A, what: Emit) -> Result<String, CliError> {
    use crate::deployment::generate::{generate_compose_fragment, generate_dockerfile};

    load_config_for_artefacts(app);
    let contract = app.deployment_contract().ok_or_else(|| {
        CliError::Service(format!(
            "ServiceApp::deployment_contract() returned None for `{}`, so there is nothing to emit",
            app.name()
        ))
    })?;
    let refused = |e: crate::deployment::DeploymentError| {
        CliError::Service(format!(
            "{app}: the deployment contract is not one every generator can render -- {e}",
            app = contract.app_name,
        ))
    };
    let text = match what {
        Emit::Dockerfile => generate_dockerfile(&contract, None).map_err(refused)?,
        Emit::Compose => generate_compose_fragment(&contract).map_err(refused)?,
        Emit::Contract => {
            contract.validate().map_err(refused)?;
            artefact_json(&contract, "deployment contract")?
        }
    };
    Ok(ending_in_newline(text))
}

/// Emit just the reflectable config artefacts (`config-schema.*`,
/// `capability-catalog.*`) for the `config-schema` subcommand.
///
/// Loads the app's config first, best-effort, as `generate-artefacts` does, so
/// a contract that reads the cascade sees the service's config, and a config
/// that does not load is warned about without stopping the artefacts.
#[cfg(feature = "deployment")]
fn emit_config_schema<A: ServiceApp>(app: &A, dir: &str) -> Result<(), CliError> {
    load_config_for_artefacts(app);
    let Some(contract) = app.deployment_contract() else {
        output::print_warn(&format!(
            "ServiceApp::deployment_contract() returned None for `{}` -- no config artefacts",
            app.name()
        ));
        return Ok(());
    };
    let written = crate::deployment::emit_config_artifacts(&contract, dir)
        .map_err(|e| CliError::Service(format!("config artefacts failed: {e}")))?;
    if written.is_empty() {
        output::print_warn(&format!(
            "contract for `{}` carries no config_schema or capabilities -- nothing emitted. \
             Populate `config_schema` + `capabilities` in the app's deployment_contract().",
            app.name()
        ));
    } else {
        output::print_success(&format!(
            "wrote {} config artefact(s) to {dir}",
            written.len()
        ));
        for p in &written {
            output::print_kv("  wrote", &p.display().to_string());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cli::ServiceRuntime;
    use crate::metrics::{ManifestResponse, MetricsManager, ServiceMetrics};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn test_standard_command_default_is_run() {
        // When command() returns None, run_app defaults to Run
        let cmd = StandardCommand::Run;
        std::assert_matches!(cmd, StandardCommand::Run);
    }

    /// A service whose `load_config` reports the path it is given and the
    /// cascade's `probe` key, as an app reading its config from the cascade
    /// would see it.
    #[cfg(feature = "config")]
    struct CascadeApp {
        common: CommonArgs,
        command: StandardCommand,
        seen: Arc<std::sync::Mutex<Vec<(Option<String>, Option<i64>)>>>,
    }

    #[cfg(feature = "config")]
    impl ServiceApp for CascadeApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "cascade-app"
        }
        fn env_prefix(&self) -> &'static str {
            "CASCADE_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("cascade-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn command(&self) -> Option<&StandardCommand> {
            Some(&self.command)
        }
        /// Every address, on the port scalo's gRPC exporters take by default.
        fn otlp_listeners(&self, _config: &()) -> Vec<std::net::SocketAddr> {
            vec![([0, 0, 0, 0], 4317).into()]
        }

        fn load_config(&self, path: Option<&str>) -> Result<(), CliError> {
            self.seen.lock().expect("lock").push((
                path.map(String::from),
                crate::config::try_get().and_then(|c| c.get_int("probe")),
            ));
            let _ = crate::config::flat_env::flat_env_parsed::<u16>("CASCADE_APP", "PORT");
            Ok(())
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            std::future::ready(Ok(()))
        }
    }

    /// Neither exporter starts when its endpoint is a listener the app names,
    /// and both do for the same port on another host.
    #[cfg(all(feature = "otel-metrics", feature = "otel-tracing"))]
    #[tokio::test]
    async fn an_app_does_not_export_to_its_own_otlp_listener() {
        use crate::metrics::otel_types::OtelMetricsConfig;
        use crate::otel_tracing::OtelTracingConfig;

        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() != Ok("process-per-test") {
            eprintln!("skipped: starts the process-global logger and metrics recorder");
            return;
        }
        assert!(OtelMetricsConfig::default().is_active());
        assert!(OtelTracingConfig::default().is_active());

        let mut args = common();
        args.metrics_addr = Some("127.0.0.1:0".to_string());
        let app = CascadeApp {
            common: args,
            command: StandardCommand::Run,
            seen: Arc::default(),
        };
        start_service(&app, None).await.expect("the service starts");
        assert!(!OtelMetricsConfig::default().is_active());
        assert!(!OtelTracingConfig::default().is_active());
        #[cfg(feature = "transport-otlp")]
        for (endpoint, connect_to, proxy, pushes) in [
            ("http://127.0.0.1:4317/key", None, None, false),
            (
                "http://127.0.0.1:4317/key",
                None,
                Some("http://192.0.2.1:3128"),
                true,
            ),
            ("http://192.0.2.1:4317/key", None, None, true),
            (
                "http://collector.example:4317/key",
                Some("127.0.0.1"),
                None,
                false,
            ),
            ("http://localhost:4317/key", Some("192.0.2.1"), None, true),
        ] {
            let transport = crate::transport::OtlpTransport::new(&crate::transport::OtlpConfig {
                endpoint: endpoint.into(),
                connect_to: connect_to.map(Into::into),
                proxy: proxy.map_or_default(|url| {
                    crate::transport::ProxyConfig::Url(crate::SensitiveString::new(url))
                }),
                ..Default::default()
            });
            let built = crate::metrics::otel::build_otel_recorder(
                "",
                &OtelMetricsConfig {
                    via_transport: true,
                    ..OtelMetricsConfig::default()
                },
                Some(Arc::new(transport.expect("a transport"))),
            );
            assert_eq!(built.is_ok(), pushes, "{endpoint} {connect_to:?} {proxy:?}");
            if let Err(e) = built {
                assert!(e.to_string().contains("127.0.0.1:4317"), "{e}");
                assert!(!e.to_string().contains("key"), "{e}");
            }
        }

        let endpoint = "http://192.0.2.1:4317".to_string();
        let metrics = OtelMetricsConfig {
            endpoint: endpoint.clone(),
            ..OtelMetricsConfig::default()
        };
        let traces = OtelTracingConfig {
            endpoint,
            ..OtelTracingConfig::default()
        };
        assert!(metrics.is_active() && traces.is_active());
    }

    /// `run_app` sets the cascade up from `--config` before `load_config`,
    /// `version` leaves it alone, and a `.env` in the working directory does
    /// not reach a service that names its file.
    #[cfg(feature = "config")]
    #[tokio::test]
    async fn run_app_sets_up_the_cascade_from_the_config_file() {
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() != Ok("process-per-test") {
            eprintln!(
                "skipped: sets up the process-global config cascade and changes the working \
                 directory, so it runs only under cargo nextest's process-per-test mode"
            );
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("app.yaml");
        std::fs::write(&file, "probe: 7\n").expect("write config");
        std::fs::write(dir.path().join(".env"), "CASCADE_APP_PROBE=9\n").expect("write .env");
        std::env::set_current_dir(dir.path()).expect("chdir");
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let app = |command| CascadeApp {
            common: CommonArgs {
                config: Some(file.to_string_lossy().into_owned()),
                ..common()
            },
            command,
            seen: Arc::clone(&seen),
        };

        run_app(app(StandardCommand::Version))
            .await
            .expect("version");
        assert!(
            crate::config::try_get().is_none(),
            "version sets nothing up"
        );
        #[cfg(feature = "tls")]
        {
            run_app(app(StandardCommand::Tls(
                super::super::commands::TlsCommand::Names,
            )))
            .await
            .expect("tls names");
            assert!(
                crate::config::try_get().is_none(),
                "tls names sets nothing up"
            );
        }

        run_app(app(StandardCommand::ConfigCheck))
            .await
            .expect("config-check");
        assert_eq!(
            *seen.lock().expect("lock"),
            [(Some(file.to_string_lossy().into_owned()), Some(7))],
            "load_config ran once and saw the cascade from --config, not the .env"
        );
    }

    /// [`CascadeApp`] running `command` on a free port, or `None` outside
    /// nextest, since it sets up the process-global cascade and logger.
    #[cfg(feature = "config")]
    fn cascade_app(command: StandardCommand) -> Option<CascadeApp> {
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() != Ok("process-per-test") {
            eprintln!("skipped: sets up the process-global config cascade and logger");
            return None;
        }
        let mut args = common();
        args.metrics_addr = Some("127.0.0.1:0".to_string());
        Some(CascadeApp {
            common: args,
            command,
            seen: Arc::default(),
        })
    }

    #[cfg(feature = "config")]
    #[tokio::test]
    async fn config_check_fails_on_an_env_var_it_cannot_read() {
        let Some(app) = cascade_app(StandardCommand::ConfigCheck) else {
            return;
        };
        let checked =
            temp_env::async_with_vars([("CASCADE_APP_PORT", Some("nonsense"))], run_app(app)).await;
        let refused = checked.expect_err("config-check").to_string();
        assert!(refused.contains("CASCADE_APP_PORT"), "{refused}");
        assert!(!refused.contains("nonsense"), "{refused}");
    }

    #[cfg(feature = "config")]
    #[tokio::test]
    async fn run_starts_with_an_env_var_it_cannot_read() {
        let Some(app) = cascade_app(StandardCommand::Run) else {
            return;
        };
        temp_env::async_with_vars(
            [("CASCADE_APP_PORT", Some("nonsense"))],
            start_service(&app, None),
        )
        .await
        .expect("run starts");
        assert_eq!(crate::config::ignored_env(), ["CASCADE_APP_PORT"]);
    }

    /// Without `--config`, `run_app` reads the file `{PREFIX}_CONFIG` names
    /// into the cascade and hands `load_config` its path, and a `.env` in the
    /// working directory does not reach it.
    #[cfg(feature = "config")]
    #[tokio::test]
    async fn run_app_sets_up_the_cascade_from_the_file_its_env_var_names() {
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() != Ok("process-per-test") {
            eprintln!(
                "skipped: sets up the process-global config cascade, changes the working \
                 directory and sets an env var, so it runs only under cargo nextest's \
                 process-per-test mode"
            );
            return;
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("app.yaml");
        std::fs::write(&file, "probe: 5\n").expect("write config");
        std::fs::write(dir.path().join(".env"), "CASCADE_APP_PROBE=9\n").expect("write .env");
        std::env::set_current_dir(dir.path()).expect("chdir");
        let named = file.to_string_lossy().into_owned();
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));

        temp_env::async_with_vars(
            [("CASCADE_APP_CONFIG", Some(named.as_str()))],
            run_app(CascadeApp {
                common: common(),
                command: StandardCommand::ConfigCheck,
                seen: Arc::clone(&seen),
            }),
        )
        .await
        .expect("config-check");
        assert_eq!(
            *seen.lock().expect("lock"),
            [(Some(named), Some(5))],
            "the cascade and load_config both read the file CASCADE_APP_CONFIG names"
        );
    }

    fn common() -> CommonArgs {
        CommonArgs {
            config: None,
            log_level: None,
            log_format: None,
            metrics_addr: None,
            verbose: false,
            quiet: false,
        }
    }

    /// A service that describes nothing of its own.
    struct BareApp {
        common: CommonArgs,
    }

    impl ServiceApp for BareApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "bare-app"
        }
        fn env_prefix(&self) -> &'static str {
            "BARE_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("bare-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            std::future::ready(Ok(()))
        }
    }

    /// A service that describes a counter of its own and, as some consumers
    /// do, the service set a second time.
    struct ExtraApp {
        common: CommonArgs,
    }

    impl ServiceApp for ExtraApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "extra-app"
        }
        fn env_prefix(&self) -> &'static str {
            "EXTRA_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("extra-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            std::future::ready(Ok(()))
        }
        fn register_metrics(&self, manager: &MetricsManager) {
            let _ = manager.counter("extra_widgets_total", "Widgets the app made");
            let _ = ServiceMetrics::register(manager);
        }
    }

    /// A service that names the commit it was built from.
    #[cfg(feature = "service-metrics")]
    struct CommittedApp {
        common: CommonArgs,
    }

    #[cfg(feature = "service-metrics")]
    impl ServiceApp for CommittedApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "committed-app"
        }
        fn env_prefix(&self) -> &'static str {
            "COMMITTED_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("committed-app", "1.2.3").with_commit("abc1234")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            std::future::ready(Ok(()))
        }
    }

    /// The app info the runtime publishes carries the commit the app names.
    #[cfg(feature = "service-metrics")]
    #[test]
    fn the_manifest_carries_the_commit_the_app_names() {
        let mgr = MetricsManager::new_for_test("");
        let manifest = build_metrics_manifest(&CommittedApp { common: common() }, &mgr);
        assert_eq!(manifest.commit, "abc1234");
    }

    fn names(manifest: &ManifestResponse) -> Vec<&str> {
        manifest.metrics.iter().map(|m| m.name.as_str()).collect()
    }

    #[test]
    fn a_manifest_carries_the_runtime_set_when_the_app_adds_nothing() {
        let mgr = MetricsManager::new_for_test("");
        let manifest = build_metrics_manifest(&BareApp { common: common() }, &mgr);
        let names = names(&manifest);

        for expected in [
            "transport_sent_total",
            "pipeline_ready",
            "records_dlq_total",
        ] {
            assert!(names.contains(&expected), "{expected} missing: {names:?}");
        }
        #[cfg(feature = "worker-pool")]
        assert!(
            names.contains(&"worker_pool_active_threads"),
            "the pool set: {names:?}"
        );
        #[cfg(feature = "worker-batch")]
        assert!(
            names.contains(&"batch_engine_messages_received_total"),
            "the engine set: {names:?}"
        );
        assert_eq!(manifest.app, "bare-app");
        #[cfg(feature = "service-metrics")]
        assert_eq!(manifest.version, "1.2.3", "the app info set carries it");
    }

    #[test]
    fn a_manifest_lists_the_apps_own_metrics_and_every_name_once() {
        let mgr = MetricsManager::new_for_test("");
        let manifest = build_metrics_manifest(&ExtraApp { common: common() }, &mgr);
        let names = names(&manifest);

        assert!(names.contains(&"extra_widgets_total"), "{names:?}");
        assert!(names.contains(&"transport_sent_total"), "{names:?}");
        let mut once = names.clone();
        once.sort_unstable();
        once.dedup();
        assert_eq!(
            once.len(),
            names.len(),
            "a name described twice is listed once: {names:?}"
        );
    }

    #[test]
    fn every_artefact_ends_in_one_newline() {
        let json = artefact_json(&serde_json::json!({"a": 1}), "probe").unwrap();
        assert!(json.ends_with("}\n") && !json.ends_with("\n\n"), "{json:?}");
        assert_eq!(ending_in_newline("x\n".to_owned()), "x\n");
    }

    /// A service whose deployment contract is fixed when it is built.
    #[cfg(feature = "deployment")]
    struct ContractApp {
        common: CommonArgs,
        contract: crate::deployment::DeploymentContract,
    }

    #[cfg(feature = "deployment")]
    impl ServiceApp for ContractApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "contract-app"
        }
        fn env_prefix(&self) -> &'static str {
            "CONTRACT_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("contract-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            std::future::ready(Ok(()))
        }
        fn deployment_contract(&self) -> Option<crate::deployment::DeploymentContract> {
            Some(self.contract.clone())
        }
    }

    /// A service with a push listener that binds only on the grpc transport,
    /// with a null default address, and `extra_ports` beside metrics.
    #[cfg(feature = "deployment")]
    fn push_gated_app(extra_ports: Vec<crate::deployment::PortContract>) -> ContractApp {
        use crate::deployment::{
            DeploymentContract, HealthContract, ImageProfile, NativeDepsContract, OciLabels,
        };
        ContractApp {
            common: common(),
            contract: DeploymentContract {
                schema_version: 3,
                app_name: "contract-app".into(),
                binary_name: String::new(),
                description: String::new(),
                metrics_port: 9090,
                health: HealthContract::default(),
                env_prefix: "CONTRACT_APP".into(),
                metric_prefix: "contract_app".into(),
                config_mount_path: "/etc/contract-app/config.yaml".into(),
                image_registry: "ghcr.io/example".into(),
                extra_ports,
                unbound_listen_paths: vec![],
                entrypoint_args: vec![],
                secrets: vec![],
                default_config: Some(serde_json::json!({
                    "transport": "kafka",
                    "grpc": { "listen": null },
                })),
                depends_on: vec![],
                keda: None,
                base_image: "debian:trixie-slim".into(),
                native_deps: NativeDepsContract::default(),
                image_profile: ImageProfile::Production,
                oci_labels: OciLabels::default(),
                config_schema: None,
                capabilities: vec![],
                writable_paths: vec![],
                termination_grace_seconds: 45,
                resources: crate::deployment::ResourcesContract::default(),
                security: crate::deployment::SecurityContract::default(),
                singleton: false,
                service_account: crate::deployment::ServiceAccount::Own,
                hot_paths: vec![],
                openssl_conf: crate::deployment::DEFAULT_OPENSSL_CONF.to_string(),
                addons: Vec::new(),
                memory: None,
            },
        }
    }

    #[cfg(feature = "deployment")]
    fn generate_into(app: &ContractApp, dir: &std::path::Path) -> Result<(), CliError> {
        generate_with_profile(app, dir, None)
    }

    #[cfg(feature = "deployment")]
    fn generate_with_profile<A: ServiceApp>(
        app: &A,
        dir: &std::path::Path,
        memory_profile: Option<&std::path::Path>,
    ) -> Result<(), CliError> {
        let utf8 = |path: &std::path::Path| path.to_str().expect("a UTF-8 tempdir").to_owned();
        let args = crate::cli::commands::GenerateArtefactsArgs {
            output_dir: utf8(dir),
            memory_profile: memory_profile.map(utf8),
        };
        generate_artefacts(app, &args)
    }

    /// A bench profile lands in the contract as `memory`. A file that is not
    /// one, a profile that does not add up, a contract that sets `memory` in
    /// code, and an app with no contract are each rejected before anything is
    /// written.
    #[cfg(feature = "deployment")]
    #[test]
    fn generate_artefacts_takes_memory_only_from_a_bench_profile() {
        let push = crate::deployment::PortContract::tcp("push", 50051)
            .when_equals("config.transport", "grpc")
            .bound_from("grpc.listen");
        let profile = serde_json::json!({
            "min_bytes": 100, "avg_bytes": 200, "max_bytes": 300,
            "load": { "records_per_second": 5000, "record_bytes": 1024, "sources": 1 },
            "warmup_seconds": 30, "window_seconds": 120, "samples": 120,
            "reading": "proc-status",
        });
        let mut falling = profile.clone();
        falling["max_bytes"] = 150.into();
        let cases = [
            (profile.to_string(), false, None),
            (falling.to_string(), false, Some("memory.avg_bytes")),
            ("{}".to_string(), false, Some("not a bench-memory profile")),
            (profile.to_string(), true, Some("sets `memory` in code")),
        ];
        for (text, set_in_code, refusal) in cases {
            let dir = tempfile::tempdir().unwrap();
            let (out, file) = (dir.path().join("out"), dir.path().join("profile.json"));
            std::fs::write(&file, &text).unwrap();
            let mut app = push_gated_app(vec![push.clone()]);
            if set_in_code {
                app.contract.memory = Some(serde_json::from_value(profile.clone()).unwrap());
            }
            let result = generate_with_profile(&app, &out, Some(&file));
            if let Some(part) = refusal {
                let err = result.expect_err(part);
                assert!(
                    err.to_string().contains(part),
                    "{part:?} missing from: {err}"
                );
                assert!(!out.exists(), "{part}: written before the refusal");
            } else {
                result.expect("a bench profile passes");
                let json = std::fs::read_to_string(out.join("deployment-contract.json")).unwrap();
                let written: serde_json::Value = serde_json::from_str(&json).unwrap();
                assert_eq!(written["memory"], profile);
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("profile.json");
        std::fs::write(&file, profile.to_string()).unwrap();
        let err = generate_with_profile(&BareApp { common: common() }, dir.path(), Some(&file))
            .expect_err("no contract to carry the profile");
        assert!(err.to_string().contains("no deployment contract"), "{err}");
    }

    #[cfg(feature = "deployment")]
    #[test]
    fn generate_artefacts_refuses_an_undeclared_listener_before_writing() {
        let out = tempfile::tempdir().unwrap();
        let err = generate_into(&push_gated_app(vec![]), out.path())
            .expect_err("an undeclared listener is refused");

        std::assert_matches!(err, CliError::Service(_), "{err:?}");
        let message = err.to_string();
        for part in [
            "listener grpc.listen",
            "a port whose bound_from names it",
            "no port declared for null",
            "unbound_listen_paths",
        ] {
            assert!(message.contains(part), "{part:?} missing from: {message}");
        }
        let written: Vec<_> = std::fs::read_dir(out.path()).unwrap().collect();
        assert!(
            written.is_empty(),
            "written before the refusal: {written:?}"
        );
    }

    #[cfg(feature = "deployment")]
    #[test]
    fn generate_artefacts_refuses_a_contract_the_generators_refuse() {
        let port = crate::deployment::PortContract::tcp("Push_Port", 50051)
            .when_equals("config.transport", "grpc")
            .bound_from("grpc.listen");
        let out = tempfile::tempdir().unwrap();
        let err = generate_into(&push_gated_app(vec![port]), out.path())
            .expect_err("a port name Kubernetes refuses is refused here first");

        assert!(err.to_string().contains("extra_ports[0].name"), "{err}");
        let written: Vec<_> = std::fs::read_dir(out.path()).unwrap().collect();
        assert!(
            written.is_empty(),
            "written before the refusal: {written:?}"
        );
    }

    #[cfg(feature = "deployment")]
    #[test]
    fn generate_artefacts_writes_once_the_listener_is_declared() {
        let push = crate::deployment::PortContract::tcp("push", 50051)
            .when_equals("config.transport", "grpc")
            .bound_from("grpc.listen");
        let out = tempfile::tempdir().unwrap();
        generate_into(&push_gated_app(vec![push]), out.path()).expect("a declared listener passes");
        assert!(out.path().join("deployment-contract.json").is_file());
    }

    /// Each `emit-*` command prints what its generator renders, the contract
    /// as the file `generate-artefacts` writes, and a contract that fails
    /// validation prints nothing.
    #[cfg(feature = "deployment")]
    #[test]
    fn emit_renders_each_generator_for_the_apps_contract() {
        use crate::deployment::generate::{generate_compose_fragment, generate_dockerfile};

        let push = crate::deployment::PortContract::tcp("push", 50051)
            .when_equals("config.transport", "grpc")
            .bound_from("grpc.listen");
        let app = push_gated_app(vec![push]);
        let contract = app.contract.clone();

        let out = tempfile::tempdir().unwrap();
        generate_into(&app, out.path()).expect("a declared listener passes");
        let written = std::fs::read_to_string(out.path().join("deployment-contract.json")).unwrap();

        let cases = [
            (
                "dockerfile",
                Emit::Dockerfile,
                ending_in_newline(generate_dockerfile(&contract, None).unwrap()),
            ),
            (
                "compose",
                Emit::Compose,
                ending_in_newline(generate_compose_fragment(&contract).unwrap()),
            ),
            ("contract", Emit::Contract, written),
        ];
        for (name, what, want) in cases {
            let got = render_emit(&app, what).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(got, want, "{name}");
        }

        let mut bad = push_gated_app(vec![]);
        bad.contract.app_name = String::new();
        for what in [Emit::Dockerfile, Emit::Compose, Emit::Contract] {
            let err = render_emit(&bad, what).expect_err("an invalid contract renders nothing");
            assert!(
                err.to_string().contains("not one every generator"),
                "{what:?}: {err}"
            );
        }
    }

    /// An app with no contract has nothing to emit and says so.
    #[cfg(feature = "deployment")]
    #[test]
    fn emit_without_a_contract_is_an_error() {
        let app = ReadyApp {
            common: common(),
            listeners_bound: Arc::new(AtomicBool::new(false)),
        };
        for what in [Emit::Dockerfile, Emit::Compose, Emit::Contract] {
            let err = render_emit(&app, what).expect_err("no contract, nothing to emit");
            assert!(err.to_string().contains("returned None"), "{what:?}: {err}");
        }
    }

    /// A service whose readiness check reads a flag it flips once running.
    struct ReadyApp {
        common: CommonArgs,
        listeners_bound: Arc<AtomicBool>,
    }

    impl ServiceApp for ReadyApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "ready-app"
        }
        fn env_prefix(&self) -> &'static str {
            "READY_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("ready-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        fn readiness_check(&self, _config: &()) -> Option<crate::metrics::ReadinessFn> {
            let bound = Arc::clone(&self.listeners_bound);
            Some(Arc::new(move || bound.load(Ordering::Acquire)))
        }
        async fn run_service(&self, _config: (), runtime: ServiceRuntime) -> Result<(), CliError> {
            use crate::cli::test_http::get;

            let addr = self.common.effective_metrics_addr();
            let (status, body) = get(&addr, "/readyz").await;
            assert_eq!(
                (status, body.as_str()),
                (503, "{\"status\":\"not_ready\"}\n"),
                "the app's own check is in place before run_service starts"
            );

            self.listeners_bound.store(true, Ordering::Release);
            let (status, body) = get(&addr, "/readyz").await;
            assert_eq!((status, body.as_str()), (200, "{\"status\":\"ready\"}\n"));

            runtime.shutdown.cancel();
            Ok(())
        }
    }

    /// The app's builder check decides `/readyz` from the handoff on, so the
    /// service never reads ready before the app says it is.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_builder_readiness_check_decides_from_the_handoff() {
        let mut args = common();
        args.metrics_addr = Some(crate::cli::test_http::free_local_addr());
        let app = ReadyApp {
            common: args,
            listeners_bound: Arc::new(AtomicBool::new(false)),
        };
        run_app(app)
            .await
            .expect("the service runs and exits cleanly");
    }

    /// A service whose future captures the shutdown token and nothing else of
    /// the runtime.
    struct TokenOnlyApp {
        common: CommonArgs,
    }

    impl ServiceApp for TokenOnlyApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "token-only-app"
        }
        fn env_prefix(&self) -> &'static str {
            "TOKEN_ONLY_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("token-only-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            Ok(())
        }
        // An async fn would hold the whole runtime, and this future must not.
        fn run_service(
            &self,
            _config: (),
            runtime: ServiceRuntime,
        ) -> impl Future<Output = Result<(), CliError>> + Send {
            let addr = self.common.effective_metrics_addr();
            async move {
                for path in ["/livez", "/readyz", "/metrics"] {
                    let (status, _) = crate::cli::test_http::get(&addr, path).await;
                    assert_eq!(status, 200, "{path}");
                }
                runtime.shutdown.cancel();
                Ok(())
            }
        }
    }

    /// The probes answer until `run_service` ends, whatever its future keeps of
    /// the runtime, and the port is released after it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_probes_answer_a_service_that_keeps_only_the_shutdown_token() {
        let addr = crate::cli::test_http::free_local_addr();
        let mut args = common();
        args.metrics_addr = Some(addr.clone());
        run_app(TokenOnlyApp { common: args })
            .await
            .expect("the service runs and exits cleanly");

        let released = async {
            while tokio::net::TcpStream::connect(&addr).await.is_ok() {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), released)
            .await
            .expect("the listener closes once the service ends");
    }

    /// A service that records the order `run_app` calls it in.
    struct OrderApp {
        common: CommonArgs,
        calls: Arc<std::sync::Mutex<Vec<&'static str>>>,
    }

    impl OrderApp {
        fn record(&self, call: &'static str) {
            self.calls.lock().expect("lock").push(call);
        }
    }

    impl ServiceApp for OrderApp {
        type Config = ();

        fn name(&self) -> &'static str {
            "order-app"
        }
        fn env_prefix(&self) -> &'static str {
            "ORDER_APP"
        }
        fn version_info(&self) -> VersionInfo {
            VersionInfo::new("order-app", "1.2.3")
        }
        fn common_args(&self) -> &CommonArgs {
            &self.common
        }
        fn load_config(&self, _path: Option<&str>) -> Result<(), CliError> {
            self.record("load_config");
            Ok(())
        }
        fn on_config_loaded(&self, _config: &()) {
            self.record("on_config_loaded");
        }
        #[cfg(feature = "lifecycle")]
        fn work_state(&self, _config: &()) -> crate::lifecycle::WorkState {
            self.record("work_state");
            crate::lifecycle::WorkState::Active
        }
        fn run_service(
            &self,
            _config: (),
            _runtime: ServiceRuntime,
        ) -> impl std::future::Future<Output = Result<(), CliError>> + Send {
            self.record("run_service");
            std::future::ready(Ok(()))
        }
    }

    /// The config hook runs once the config is loaded, before the idle gate
    /// judges it and before the service runs.
    #[tokio::test]
    async fn the_config_hook_runs_before_the_idle_gate() {
        let mut args = common();
        args.metrics_addr = Some(crate::cli::test_http::free_local_addr());
        let calls = Arc::new(std::sync::Mutex::new(Vec::new()));
        run_app(OrderApp {
            common: args,
            calls: Arc::clone(&calls),
        })
        .await
        .expect("the service runs and exits cleanly");
        let mut want = vec!["load_config", "on_config_loaded"];
        if cfg!(feature = "lifecycle") {
            want.push("work_state");
        }
        want.push("run_service");
        assert_eq!(*calls.lock().expect("lock"), want);
    }
}
