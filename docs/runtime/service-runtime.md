# ServiceRuntime

`ServiceRuntime` is the pre-wired object every data-plane service gets from `run_app` before its `run_service` is called. It holds the metrics manager, memory guard, shutdown token, worker pool, batch engine, scaling pressure, self-regulation governor and Kubernetes context, so a service author plumbs and registers none of them.

| Fact | Value |
| --- | --- |
| Built by | `run_app`, before `run_service` |
| Feature | `cli-service` |
| Pulls in | `cli`, the pillars, `governor`, `lifecycle` |
| Pulls in no | transport, sink stack or worker pool |
| Service loop starts | at `run_service`, config hooks earlier |

`cli-service` pulls in `health`, `metrics`, `memory`, `scaling`, `shutdown`, `governor` and `lifecycle`.

`run_app` loads the config before the logger, builds the runtime so the probes serve, holds an idle service at the gate, then installs the readiness check and runs the service.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Service lifecycle
    accDescr: run_app sets up the config cascade and loads the app config, sets up the logger and calls on_config_loaded, builds the ServiceRuntime, passes the idle gate, then installs the readiness check and calls run_service, which runs until the app's tasks see the shutdown token.

    load["Cascade,<br/>load_config"]
    logger["Logger,<br/>on_config_loaded"]
    build["ServiceRuntime<br/>::build"]
    gate[["Idle gate"]]
    run["Readiness,<br/>run_service"]

    load --> logger
    logger --> build
    build --> gate
    gate --> run

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 1. L4 Detail -- Service lifecycle. The double-bordered box has its own diagram.* Up: [L3 Components -- scalo](../architecture.md). Down: [L4 Detail -- Idle gate](../core-pillars/lifecycle.md).

## What's in the runtime

Each field, its type and the feature it needs:

| Field | Type | Feature | Present |
| --- | --- | --- | --- |
| `metrics` | `MetricsManager` | always (with `metrics`) | yes |
| `service_metrics` | `Arc<ServiceMetrics>` | always (with `metrics`) | yes |
| `memory_guard` | `Arc<MemoryGuard>` | `memory` | yes |
| `shutdown` | `CancellationToken` | always | yes |
| `context` | `&'static RuntimeContext` | always | yes |
| `worker_pool` | `Option<Arc<AdaptiveWorkerPool>>` | `worker-pool` | optional |
| `batch_engine` | `Option<Arc<BatchEngine>>` | `worker-batch` | optional |
| `scaling` | `Option<Arc<ScalingPressure>>` | `scaling` | optional |
| `governor` | `Option<SelfRegulationGovernor>` | `governor` | optional, on in config |

The pillars (`metrics`, `service_metrics`, `shutdown`, `context`) are always present. A worker pool that fails to build logs a warning and leaves `worker_pool` `None`, which leaves `batch_engine` `None` too. Invalid `scaling`, `self_regulation` or `batch_processing` config fails `ServiceRuntime::build` with `CliError`.

`cli-service` pulls in the `governor` feature, and `self_regulation.enabled` defaults to `true`. With it `false`, `governor` is `None`, nothing is constructed and the data path is the original whole-batch loop. See [self-regulation.md](../self-regulation.md).

The bundle is enabled via the `cli-service` feature, which pulls in
`health + metrics + memory + scaling + shutdown + governor + lifecycle`,
so `/readyz` reads the health registry. It pulls no transport: a service that moves data adds its `transport-*` backends,
and `sink-stack` for `outbound_sink_stack`. The worker pool is opt-in: add `worker-pool` for
`worker_pool`, or `worker-batch` for it and `batch_engine`, and the
runtime builds and wires them. Without either, neither field exists and
rayon is not compiled.

---

## Lifecycle

For the default `run` subcommand, `run_app`:

1. Resolve the subcommand from `app.command()` -- defaults to `Run` --
   and, for every command but `version` and `tls`, set up the config cascade from
   `app.env_prefix()` and the file `--config` names, else the one
   `{PREFIX}_CONFIG` names (`CommonArgs::config_path`). A cascade the app
   set up first is kept.
2. Call `app.load_config` with that file's path -- apps own this
   step so they can deserialise into their typed config.
3. Install the logger with the service name and version injected for
   JSON output. It comes after the config because the OTLP span exporter
   reads its settings from the cascade. Then call `app.on_config_loaded`.
4. Build `ServiceRuntime`:
   - Raise the [open-file limit](open-files.md).
   - Construct `MetricsManager` under `metrics.namespace`, describe the
     scalo runtime set (`ServiceMetrics`, app info, worker pool and batch
     engine metrics when compiled in) -- the same set the manifest lists.
   - Construct `MemoryGuard` from the `memory` config section with the
     `{PREFIX}_MEMORY_*` env vars over it (cgroup auto-detect).
   - Construct the self-regulation governor from the same guard if
     `governor` is on and not opted out. Built before the
     batch engine, which takes its byte budget, and the receivers
     from `governed_receiver`, which take its pressure.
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
   - Start the metrics server on `args.effective_metrics_addr()`: `--metrics-addr` or `METRICS_ADDR`, then `metrics.address`, then `0.0.0.0:9090`. A bind failure fails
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

Apart from `load_config` and `work_state`, app code starts at step 6.

## TLS servers install the rustls crypto provider in `main`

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
    // An app that receives OTLP names its listeners, so scalo doesn't export to them.
    fn otlp_listeners(&self, _: &Self::Config) -> Vec<SocketAddr> { vec![] }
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

Six methods are required:

- `name` is the service name, used in log tags, OTel `service.name` and the manifest's `app`. The metric prefix is `metrics.namespace`, bare by default.
- `env_prefix` is the prefix for env-var config overrides (`MY_APP_*`).
- `version_info` returns the version, commit and build timestamp.
- `common_args` returns the embedded `CommonArgs` clap struct.
- `load_config` is the app's own config load, usually one `config::load_typed` call.
- `run_service` is the service loop, given a fully wired runtime. `run_app` keeps the metrics listener, the gauge refresh and OTLP push running until it ends, even where its future captures one field of the runtime and drops the rest.

The rest are optional, and a method marked with a feature exists only when that feature is compiled in. These act on the running service:

- `command` exposes app-specific subcommands.
- `on_config_loaded` reports on each loaded config before the idle gate: what it accepted but won't apply.
- `work_state` (`lifecycle`) is the emptiness predicate, so a valid but workless config idles rather than being rejected.
- `readiness_check` is the app's readiness criterion, installed before `run_service` starts ([Readiness check](#readiness-check)).
- `managed_source` (`config`) names the Group Policy or MDM store the cascade merges after the config files and before env vars.
- `scaling_components` (`scaling`) registers app-specific KEDA signals such as lag and queue depth.
- `version_check_defaults` (`version-check`) supplies the service's releases endpoint. The cascade overlays it, and `version_check.enabled: false` always wins.

These feed CI and the build:

- `register_metrics` (`metrics` or `otel-metrics`) describes the app's own metrics for `metrics-manifest` and `generate-artefacts`. The scalo runtime set is always in the manifest.
- `deployment_contract` (`deployment`) builds the contract for `generate-artefacts`.
- `bench_pipeline` (`bench-memory`) runs the app's pipeline between `BenchPipeline`'s source and sink until `runtime.shutdown`, for `bench-memory`.

An optional method an app doesn't override takes its default: `command` runs `run`, `work_state` returns `Active`, `readiness_check` returns `None` so the service reads ready from the handoff, `bench_pipeline` returns `None` so `bench-memory` fails, and the rest do nothing.

---

## Standard subcommands

`run_app` dispatches on `StandardCommand` before reaching the
service loop. Every service gets the same subcommands without
writing any extra code:

- `run` is the default: the full lifecycle, ending in `run_service`.
- `version` prints `version_info()` and exits.
- `config-check` loads the logger and config, prints a summary, and exits non-zero on failure. An env var whose value can't be parsed, such as a mistyped mode, is a failure here and a WARN under `run`.
- `metrics-manifest` loads config (best-effort, for `metrics.namespace`), describes the scalo runtime set, calls `register_metrics` and prints the manifest JSON to stdout. Warnings go to stderr.
- `generate-artefacts --output-dir <dir> [--memory-profile <file>]` loads config once, best-effort, and writes `metrics-manifest.json`, `deployment-contract.json`, `container-manifest.json`, `Dockerfile.runtime`, and `config-schema.*` and `capability-catalog.*` when the contract has them. `--memory-profile` puts a `bench-memory` profile in the contract's `memory`. It writes nothing for a contract whose `default_config` binds a listener no port declares, or that sets `memory` in code.
- `emit-dockerfile`, `emit-compose` and `emit-contract` print the full Dockerfile, the Docker Compose service fragment and the deployment contract JSON to stdout, from `deployment_contract`, with the `deployment` feature. Config loads best-effort as for `generate-artefacts`, and an app with no contract or an invalid one exits non-zero with an empty stdout.
- `bench-memory [--output <file>]` builds the runtime as `run` does, runs `bench_pipeline` under the standard load and writes the memory profile ([resources.md](../deployment/resources.md#memory)). It needs the `bench-memory` feature, and exits non-zero for an app with no `bench_pipeline`.
- `config-schema --dir <dir>` writes `config-schema.{json,yaml}` and `capability-catalog.{json,yaml}` from the app's config and capability catalogue, with the `deployment` feature.

With the `top` feature `top` is the live metrics TUI, and with `tls`, `tls names` prints each TLS profile's lists, the exception names it accepts and the presets.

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
| Idle | `work_state` returns `Idle` | 200 unless a health component is `Unhealthy` |
| Running | `run_app` hands control to `run_service` | the app's check AND the health registry |

While idle, the app's check isn't consulted.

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

The public items, each with its job:

| Item | Purpose |
| --- | --- |
| `ServiceApp` trait | the service contract |
| `run_app::<A>(app)` | drives the lifecycle |
| `ServiceRuntime` | the pre-wired bundle passed to `run_service` |
| `ServiceApp::readiness_check(&config)` | the readiness criterion, before `run_service` |
| `ServiceRuntime::set_readiness_check(fn)` | replace it from inside `run_service` |
| `ServiceRuntime::batch_engine()` | borrow the batch engine, with `worker-batch` |
| `ServiceRuntime::governed_receiver(key)` | a receiver with the inbound brake wired in |
| `StandardCommand` | the subcommand enum |
| `CommonArgs` | the standard CLI flags |
| `VersionInfo` | version, commit and build timestamp |
| `CliError` | the lifecycle error, `Service(String)` for app errors |

`governed_receiver` needs `governor` and `transport`, and falls back to a plain receiver when the governor is off. Apps embed `StandardCommand` with `#[command(subcommand)]` and `CommonArgs`, which carries `--config`, `--log-level`, `--log-format`, `--metrics-addr`, `--verbose` and `--quiet`, with `#[command(flatten)]`.

`ServiceRuntime::build` is `pub(crate)` -- tests don't construct it
directly. For unit tests of `run_service`, build only the bits you
need (a `MetricsManager`, one per test process under `cargo nextest`, a
`CancellationToken::new`, an explicit `MemoryGuard`) and skip the framework. Integration tests
that boot the full runtime go through `run_app` with a fake config
fixture.

The singleton pattern is in [auto-wiring.md](../auto-wiring.md) and a service skeleton in [integration.md](../integration.md). `RuntimeContext` detection is in [runtime-context.md](runtime-context.md), `MemoryGuard` in [memory.md](memory.md) and the governor in [self-regulation.md](../self-regulation.md). The signal handler is in [shutdown.md](../core-pillars/shutdown.md), the cascade in [config.md](../core-pillars/config.md) and the `cli`, `cli-service` and `governor` features in [feature-flags.md](../feature-flags.md). The source is [crates/scalo/src/sub/cli/runtime.rs](../../crates/scalo/src/sub/cli/runtime.rs), [crates/scalo/src/sub/cli/app.rs](../../crates/scalo/src/sub/cli/app.rs) and [crates/scalo/src/sub/cli/commands.rs](../../crates/scalo/src/sub/cli/commands.rs).
