# ServiceRuntime

`ServiceRuntime` is the pre-wired infrastructure object that every
data-plane service receives from `run_app` before its `run_service` method
is called. It collapses the identical startup boilerplate every
service would otherwise hand-write into a single typed struct.

A service author writes `ServiceApp::run_service(config, runtime)` and
uses the runtime's fields directly -- metrics manager, memory guard,
shutdown token, worker pool, batch engine, scaling pressure,
self-regulation governor, K8s context. Nothing to plumb, nothing to
remember to register.

---

## What's in the runtime

| Field | Type | Feature gate | Always present? |
| ------- | ------ | -------------- | ----------------- |
| `metrics` | `MetricsManager` | always (with `metrics`) | yes |
| `service_metrics` | `Arc<ServiceMetrics>` | always (with `metrics`) | yes |
| `memory_guard` | `Arc<MemoryGuard>` | `memory` | yes |
| `shutdown` | `CancellationToken` | always | yes |
| `context` | `&'static RuntimeContext` | always | yes |
| `worker_pool` | `Option<Arc<AdaptiveWorkerPool>>` | `worker-pool` | optional |
| `batch_engine` | `Option<Arc<BatchEngine>>` | `worker-batch` | optional |
| `scaling` | `Option<Arc<ScalingPressure>>` | `scaling` | optional |
| `governor` | `Option<SelfRegulationGovernor>` | `governor` | optional (default-on) |

The pillars (`metrics`, `service_metrics`, `shutdown`, `context`) are always
present. The optional fields are `Some(...)` when their feature is
on and configuration succeeds -- `None` if construction fails (logged
as a warning, not fatal).

`governor` is the exception: its feature is on by default. It is
`None` only when opted out via `self_regulation.enabled = false`, in
which case nothing is constructed and the data path is byte-identical
to pre-governor. See [self-regulation.md](../self-regulation.md).

The bundle is enabled via the `cli-service` feature, which pulls in
`health + metrics + memory + scaling + shutdown + governor + lifecycle`,
so `/readyz` reads the health registry. It pulls no transport: a service that moves data adds its `transport-*` backends,
and `sink-stack` for `outbound_sink_stack`. The worker pool is opt-in: add `worker-pool` for
`worker_pool`, or `worker-batch` for it and `batch_engine`, and the
runtime builds and wires them. Without either, neither field exists and
rayon is not compiled.

---

## Lifecycle

`run_app` loads the config before the logger, builds the runtime so the probes serve, holds an idle service at the gate, then installs the readiness check and runs the service.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Service lifecycle
    accDescr: run_app sets up the config cascade and loads the app config, sets up the logger and calls on_config_loaded, builds the ServiceRuntime, passes the idle gate, then installs the readiness check and calls run_service, which runs until the app's tasks see the shutdown token.

    load["Cascade,<br/>load_config"]
    logger["Logger,<br/>on_config_loaded"]
    build["ServiceRuntime<br/>::build"]
    gate[["Idle gate"]]
    run["Readiness check,<br/>run_service"]

    load --> logger
    logger --> build
    build --> gate
    gate --> run

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 1. L4 Detail -- Service lifecycle. The double-bordered box has its own diagram.* Up: [L3 Components -- scalo](../architecture.md). Down: [L4 Detail -- Idle gate](../core-pillars/lifecycle.md).

Step by step inside `run_app` for the default `run` subcommand:

1. Resolve the subcommand from `app.command()` -- defaults to `Run` --
   and, for every command but `version`, set up the config cascade from
   `app.env_prefix()` and the file `--config` names, else the one
   `{PREFIX}_CONFIG` names (`CommonArgs::config_path`). A cascade the app
   set up first is kept.
2. Call `app.load_config` with that file's path -- apps own this
   step so they can deserialise into their typed config.
3. Install the logger with the service name and version injected for
   JSON output. It comes after the config because the OTLP span exporter
   reads its settings from the cascade. Then call `app.on_config_loaded`.
4. Build `ServiceRuntime`:
   - Construct `MetricsManager` under `metrics.namespace`, describe the
     scalo runtime set (`ServiceMetrics`, app info, worker pool and batch
     engine metrics when compiled in) -- the same set the manifest lists.
   - Construct `MemoryGuard` from the `memory` config section with the
     `{PREFIX}_MEMORY_*` env vars over it (cgroup auto-detect).
   - Construct the self-regulation governor from the same guard if
     `governor` is on and not opted out. Built before the worker pool,
     batch engine, and transports so its pressure and byte budget can
     thread into all of them.
   - Construct `ScalingPressure` from cascade if `scaling` is on,
     wire it into the metrics manager.
   - Construct `AdaptiveWorkerPool` from cascade if `worker-pool`
     is on, register its metrics, hand it the memory guard and
     scaling pressure.
   - Construct `BatchEngine` if `worker-batch` is on, auto-wire it
     to the metrics manager and memory guard, wire the governor's
     byte budget into its governed run path.

   Then it starts what runs:

   - Install signal handler -- returns `CancellationToken`, with the
     [drain deadline](../core-pillars/shutdown.md#drain-deadline-and-a-second-signal)
     taken from the app's contract.
   - Start the worker pool scaling loop.
   - With `service-metrics`, start a task that writes the value
     `/scaling/pressure` serves into the `scaling_pressure` gauge once a
     second until the token is cancelled.
   - Start the metrics server on `args.metrics_addr`. A bind failure fails
     the build with `CliError::Metrics`: a service with no listener has no
     probes and no scrape. From the bind until step 6, `/readyz` answers 503
     `{"status":"starting"}`.
   - Fire-and-forget version check if `version-check` is on: enabled by
     default, inert until `version_check_defaults()` or config supplies an
     `api_url`, and `version_check.enabled: false` in any config layer
     turns it off.
5. Evaluate `app.work_state(&config)`. Idle parks the service, Ready and
   with nothing open, until a config change gives it work -- see
   [../core-pillars/lifecycle.md](../core-pillars/lifecycle.md).
6. Install `app.readiness_check(&config)` if it returns one, mark the
   service running, and call `app.run_service(config, runtime)`.

Apart from `load_config` and `work_state`, the service author's code
starts at step 6 -- everything before that is the framework.

### TLS servers install the rustls crypto provider in `main`

`run_app` installs no rustls crypto provider, and nothing else in scalo does.
A binary that links both aws-lc-rs and ring and has no process default panics
in `rustls::ServerConfig::builder()`, which tonic's server TLS calls too.
scalo itself enables aws-lc-rs only, so ring comes from the app's
dependencies (tonic's `tls-ring` feature, for one).

A service that builds any server TLS config, or calls
`ClientConfig::builder()` itself, installs the provider first thing in
`main`, before `run_app`:

```rust
scalo::tls::install_default_provider(); // `tls` feature
```

It installs aws-lc-rs, the provider scalo's client TLS uses, and keeps one
installed before it. Without the `tls` feature the equivalent line is
`let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();`.

---

## ServiceApp trait

```rust
pub trait ServiceApp: Sized {
    type Config: DeserializeOwned + Debug + Send + Sync;

    fn name(&self) -> &str;
    fn env_prefix(&self) -> &str;
    fn version_info(&self) -> VersionInfo;
    fn common_args(&self) -> &CommonArgs;
    fn load_config(&self, path: Option<&str>) -> Result<Self::Config, CliError>;
    fn run_service(
        &self,
        config: Self::Config,
        runtime: ServiceRuntime,
    ) -> impl Future<Output = Result<(), CliError>> + Send;

    // Optional -- defaults provided.
    fn command(&self) -> Option<&StandardCommand> { None }
    fn on_config_loaded(&self, _: &Self::Config) {}
    fn work_state(&self, _: &Self::Config) -> WorkState { WorkState::Active }           // cfg: lifecycle
    fn readiness_check(&self, _: &Self::Config) -> Option<ReadinessFn> { None }
    fn scaling_components(&self, _: &Self::Config) -> Vec<ScalingComponent> { vec![] }  // cfg: scaling
    fn register_metrics(&self, _: &MetricsManager) {}                                   // cfg: metrics | otel-metrics
    fn deployment_contract(&self) -> Option<DeploymentContract> { None }                // cfg: deployment
    fn bench_pipeline(&self, _: Self::Config, _: ServiceRuntime, _: BenchPipeline)
        -> Option<impl Future<Output = Result<(), CliError>> + Send> { None }            // cfg: bench-memory
    fn version_check_defaults(&self) -> VersionCheckConfig { Default::default() }       // cfg: version-check
}
```

| Method | Required? | Purpose |
| -------- | ----------- | --------- |
| `name` | yes | Service name -- log tags, OTel `service.name`, the manifest's `app`. The metric prefix is `metrics.namespace`, bare by default |
| `env_prefix` | yes | Prefix for env-var config overrides (`MY_APP_*`) |
| `version_info` | yes | Version + commit + build timestamp |
| `common_args` | yes | Returns the embedded `CommonArgs` clap struct |
| `load_config` | yes | App-specific config load (typically one `config::load_typed` call) |
| `run_service` | yes | The actual service loop -- gets a fully wired runtime |
| `command` | no | Override to expose app-specific subcommands |
| `on_config_loaded` | no | Report on each loaded config before the idle gate: what it accepted but will not apply |
| `work_state` | no (cfg `lifecycle`) | The emptiness predicate: a valid but workless config idles instead of refusing |
| `readiness_check` | no | The app's readiness criterion, installed before `run_service` starts (see [Readiness check](#readiness-check)) |
| `scaling_components` | no (cfg `scaling`) | Register app-specific KEDA signals (lag, queue depth) |
| `register_metrics` | no (cfg `metrics`) | Describe the app's metrics for `metrics-manifest` / `generate-artefacts`. The scalo runtime set is always in the manifest, so an override adds only what the app emits itself |
| `deployment_contract` | no (cfg `deployment`) | Build the contract for `generate-artefacts` |
| `bench_pipeline` | no (cfg `bench-memory`) | Run the app's pipeline between `BenchPipeline`'s source and sink until `runtime.shutdown`, for `bench-memory` |
| `version_check_defaults` | no (cfg `version-check`) | Supply the service's releases endpoint. The cascade overlays it, and `version_check.enabled: false` always wins |

Apps that don't override the optional methods get sensible no-op
defaults. The cfg-marked ones only exist when their feature is compiled
in.

---

## Standard subcommands

`run_app` dispatches on `StandardCommand` before reaching the
service loop. Every service gets the same subcommands without
writing any extra code:

| Subcommand | Behaviour |
| ------------ | ----------- |
| `run` | Default -- full lifecycle, ends in `run_service` |
| `version` | Print `version_info()` and exit |
| `config-check` | Load logger + config, print summary, exit non-zero on failure |
| `metrics-manifest` | Load config (best-effort, for `metrics.namespace`), describe the scalo runtime set, call `register_metrics`, print manifest JSON to stdout, exit. Warnings go to stderr |
| `generate-artefacts --output-dir <dir> [--memory-profile <file>]` | Load config once (best-effort, a failure warned on stderr), then emit `metrics-manifest.json`, `deployment-contract.json`, `container-manifest.json`, `Dockerfile.runtime`, and `config-schema.*` / `capability-catalog.*` when the contract has them. `--memory-profile` puts a `bench-memory` profile in the contract's `memory`. Rejects, writing nothing, a contract whose `default_config` binds a listener no port declares, or that sets `memory` in code |
| `bench-memory [--output <file>]` | Build the runtime as `run` does, run `bench_pipeline` under the standard load, and write the memory profile (needs `bench-memory`, see [contract.md](../deployment/contract.md#memory)). Exits non-zero for an app with no `bench_pipeline` |
| `config-schema --dir <dir>` | Write `config-schema.{json,yaml}` and `capability-catalog.{json,yaml}` from the app's config and capability catalogue (needs `deployment`) |
| `top` | Live metrics TUI (when `top` feature is on) |

`config-check` exists so CI can validate config without booting the
service. `metrics-manifest` and `generate-artefacts` exist so CI can
generate deployment artefacts deterministically -- same build and
config, same output, no timestamps. The artefacts follow the config
cascade, so different settings or env vars give different artefacts.

---

## Readiness check

`/readyz` follows the service through three phases:

| Phase | From | `/readyz` |
| --- | --- | --- |
| Starting | the metrics listener binds | 503 `{"status":"starting"}` |
| Idle | `work_state` returns `Idle` | 200 while no health component is `Unhealthy`. The app's check is not consulted |
| Running | `run_app` hands control to `run_service` | the app's check AND the health registry |

An app supplies its check up front with `ServiceApp::readiness_check`.
`run_app` installs it before the handoff, so the service never reads
ready before the app has said what ready means:

```rust
fn readiness_check(&self, _config: &Self::Config) -> Option<ReadinessFn> {
    let bound = Arc::clone(&self.listeners_bound);
    Some(Arc::new(move || bound.load(Ordering::Acquire)))
}
```

Without one, the service reads ready from the handoff until `run_service`
calls `runtime.set_readiness_check`, which replaces any check in place.
Both take a `Fn() -> bool + Send + Sync + 'static` closure that the
metrics server's `/readyz` handler calls on every probe.

---

## What stays app-specific

The runtime deliberately stops short of full automation. These
remain in app code because they're domain-specific:

- Readiness criteria -- each service defines "I can serve traffic" for itself.
- Config hot-reload -- optional, and the reload semantics differ per app.
- Pipeline construction -- what the service is for.
- DLQ wiring -- varies by transport backend and policy.
- App-specific metric groups (`ConsumerMetrics`, `BufferMetrics`).

---

## API surface

| Item | Purpose |
| ------ | --------- |
| `ServiceApp` trait | Service contract -- implement to get the standard lifecycle |
| `run_app::<A>(app)` | Drives the lifecycle: matches subcommand, builds runtime, calls `run_service` |
| `ServiceRuntime` | Pre-wired infrastructure bundle -- built by `run_app`, passed to `run_service` |
| `ServiceApp::readiness_check(&config)` | The app's readiness criterion, installed before `run_service` starts |
| `ServiceRuntime::set_readiness_check(fn)` | Replace the readiness criterion from inside `run_service` |
| `ServiceRuntime::batch_engine()` | Borrow the batch engine if `worker-batch` is on |
| `ServiceRuntime::governed_receiver(key)` | Build a receive transport with the governor's inbound brake wired in (cfg `governor` + `transport`). Falls back to a plain receiver when the governor is off |
| `StandardCommand` | Subcommand enum -- apps embed it as `#[command(subcommand)]` |
| `CommonArgs` | Standard CLI flags (`--config`, `--log-level`, `--metrics-addr`, ...) -- apps embed it via `#[command(flatten)]` |
| `VersionInfo` | Service version + commit + build timestamp |
| `CliError` | Lifecycle error type -- service errors wrap into `Service(String)` |

---

## Testing

`ServiceRuntime::build` is `pub(crate)` -- tests don't construct it
directly. For unit tests of `run_service`, build only the bits you
need (a `MetricsManager`, one per test process under `cargo nextest`, a
`CancellationToken::new`, an explicit `MemoryGuard`) and skip the framework. Integration tests
that boot the full runtime go through `run_app` with a fake config
fixture.

---

## Related

- [../auto-wiring.md](../auto-wiring.md) -- singleton pattern across pillars
- [../integration.md](../integration.md) -- service skeleton recipe
- [runtime-context.md](runtime-context.md) -- `RuntimeContext` detection, and [memory.md](memory.md) -- `MemoryGuard`
- [self-regulation.md](../self-regulation.md) -- governor, inbound brake, AIMD budget
- [../core-pillars/shutdown.md](../core-pillars/shutdown.md) -- signal handler, K8s pre-stop
- [../core-pillars/config.md](../core-pillars/config.md) -- cascade
- [../feature-flags.md](../feature-flags.md) -- `cli`, `cli-service`, `governor`
- Source: [../../src/cli/runtime.rs](../../src/cli/runtime.rs),
  [../../src/cli/app.rs](../../src/cli/app.rs),
  [../../src/cli/commands.rs](../../src/cli/commands.rs)
