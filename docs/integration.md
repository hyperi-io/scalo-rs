# Integration

This walks through wiring `scalo` into a new data-plane service from
empty `Cargo.toml` to running binary. The goal is a self-contained recipe,
and the details for each line live in the subsystem docs.

For a small one to copy, [examples/greeter](../examples/greeter/README.md) is a whole HTTP service with a generated Dockerfile and a Kubernetes manifest.

If you know what a `ServiceApp` is and just want the trait signature,
jump to [cli/app.rs](../crates/scalo/src/sub/cli/app.rs).

---

## 1. Pick your feature set

Two questions:

- **Is this a service** (long-running, pipelines data) or a **tool**
  (one-shot CLI)?
- **What transports** does it touch -- Kafka, gRPC, file, none?

For a typical data-plane service that talks to Kafka, ingests gRPC, scales under
KEDA, and ships container artefacts, the scalo dependency reads:

```toml
[dependencies.scalo]
version = "<version>"
features = [
    "cli-service",          # ServiceApp trait, run_app, ServiceRuntime
    "config-reload",        # Hot-reload of the config cascade
    "logger",               # Always
    "service-metrics",      # data-plane metric groups
    "transport-kafka",      # Kafka producer + consumer
    "transport-grpc",       # gRPC server + client
    "transport-trace",      # traceparent on each send made in a span
    "tiered-sink",          # Resilient delivery with disk spillover
    "dlq-kafka",            # DLQ to a Kafka topic
    "spool",                # Disk-backed FIFO
    "memory",               # Cgroup-aware OOM prevention
    "scaling",              # KEDA pressure signal
    "worker-batch",         # BatchEngine (SIMD parse + parallel transform)
    "http-server",          # HttpServer: /livez, /readyz, /config
    "deployment",           # DeploymentContract + generators
    "version-check",        # Startup probe to version API
    "expression",           # CEL for transport filters
]
```

`cli-service` is doing most of the work -- see
[feature-flags.md](feature-flags.md#cli) for what it pulls in
transitively. The code below needs `clap` (derive), `serde` (derive)
and `tokio` (macros and the multi-thread runtime) in the app's own
dependencies.

A tooling-style CLI that doesn't need a metrics server or worker pool
takes `cli` instead, no `-service`:

```toml
features = ["cli", "config", "logger"]
```

For light apps that just need config + logs, the defaults (`config`,
`logger`) are enough -- list nothing else.

---

## 2. Define your config

The cascade does the heavy lifting, and you write a plain `serde` struct.

```rust
use scalo::config::flat_env::{ApplyFlatEnv, Normalize, flat_env_list};
use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize, Serialize)]
pub struct LoaderConfig {
    pub kafka: KafkaConfig,
    pub clickhouse: ClickHouseConfig,
    pub batch_size: usize,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct KafkaConfig {
    // Without the default a file that leaves it out fails before the env var is read.
    #[serde(default)]
    pub brokers: Vec<String>,
    pub topic: String,
    #[serde(default)]
    pub username: Option<scalo::SensitiveString>,
    #[serde(default)]
    pub password: Option<scalo::SensitiveString>,
}

// Flat K8s spellings (`MY_APP_KAFKA_BROKERS`) the struct accepts.
impl ApplyFlatEnv for LoaderConfig {
    fn apply_flat_env(&mut self, prefix: &str) {
        if let Some(brokers) = flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = brokers;
        }
    }
}

// Settings implied by other settings. The default does nothing.
impl Normalize for LoaderConfig {}
```

`Serialize` is there for the env merge, which round-trips the struct.

Use `SensitiveString` for anything that should never appear in logs or in
the `/config` admin endpoint. See
[core-pillars/config.md](core-pillars/config.md#sensitive-fields).

YAML config files (`defaults.yaml`, `settings.yaml`,
`settings.{env}.yaml`), or the one file `--config` names, populate these
structs. ENV vars override (`MY_APP__KAFKA__BROKERS=...`, double
underscore for nesting). YAML follows scalo's rules -- `yes` is text, a
repeated key is an error, a null into a `String` field is an error -- see
[core-pillars/config.md](core-pillars/config.md#yaml-parsing-rules).

---

## 3. Implement `ServiceApp`

<details><summary>The full ServiceApp implementation</summary>

```rust
use scalo::cli::{
    CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand,
    VersionInfo, run_app,
};
use scalo::ScalingComponent;
use scalo::metrics::MetricsManager;
use scalo::deployment::DeploymentContract;

#[derive(clap::Parser)]
pub struct LoaderCli {
    #[command(flatten)]
    common: CommonArgs,
    #[command(subcommand)]
    command: Option<StandardCommand>,
}

impl ServiceApp for LoaderCli {
    type Config = LoaderConfig;

    fn name(&self) -> &str { "my-loader" }
    fn env_prefix(&self) -> &str { "MY_APP" }
    fn version_info(&self) -> VersionInfo {
        VersionInfo::new("my-loader", env!("CARGO_PKG_VERSION"))
    }
    fn common_args(&self) -> &CommonArgs { &self.common }
    fn command(&self) -> Option<&StandardCommand> { self.command.as_ref() }

    fn load_config(&self, path: Option<&str>) -> Result<LoaderConfig, CliError> {
        // The cascade does the work; you just call it.
        scalo::config::load_typed(path, self.env_prefix())
            .map_err(CliError::from)
    }

    async fn run_service(
        &self,
        config: LoaderConfig,
        runtime: ServiceRuntime,
    ) -> Result<(), CliError> {
        // runtime gives you metrics, memory guard, scaling pressure,
        // shutdown token, runtime context -- already wired -- and the
        // worker pool when the `worker-pool` feature is on.
        let shutdown = runtime.shutdown.clone();
        let workers = runtime
            .worker_pool
            .clone()
            .expect("worker-pool is enabled and its config loaded");

        // Build your pipeline using the runtime's primitives.
        let pipeline = LoaderPipeline::new(config, workers);
        pipeline.run_until(shutdown).await.map_err(CliError::from)
    }

    fn scaling_components(&self, config: &LoaderConfig) -> Vec<ScalingComponent> {
        // KEDA reads ScalingPressure; you register the signals.
        // name, weight, and the value at which it contributes its full weight
        vec![
            ScalingComponent::new("buffer_depth", 0.40, 10_000.0),
            ScalingComponent::new("consumer_lag", 0.40, 100_000.0),
            ScalingComponent::new("error_rate", 0.20, 100.0),
        ]
    }

    fn register_metrics(&self, mgr: &MetricsManager) {
        // App-specific metrics only: scalo's runtime set (ServiceMetrics,
        // app info, worker pool, batch engine) is always in the manifest.
        let _ = BufferMetrics::new(mgr);
    }

    fn deployment_contract(&self) -> Option<DeploymentContract> {
        Some(crate::deployment::contract())
    }
}
```

</details>

Notes on the trait surface:

- `load_config` is yours to define -- typically one call into
  `config::load_typed`, which reads the `--config` file (or the cascade
  without one), logs the keys `LoaderConfig` does not take, and applies the
  env overrides. `run_app` has set up the cascade from `--config`, so
  `load_config` needs no `config::setup` of its own. A `load_config` that
  calls it and treats `ConfigError::AlreadyInitialised` as an error fails.
- `run_service` is where the actual work lives. Everything else is
  scaffolding.
- `scaling_components`, `register_metrics`, `deployment_contract` all
  have default no-op impls. Override only what you need.
- The `ServiceRuntime` parameter is the gift: see
  [runtime/service-runtime.md](runtime/service-runtime.md) for what's
  inside it.

---

## 4. `main.rs`

```rust
use clap::Parser;
use scalo::cli::{CliError, run_app};

#[tokio::main]
async fn main() -> Result<(), CliError> {
    let app = LoaderCli::parse();
    run_app(app).await
}
```

That's the whole `main.rs`. `run_app` handles the subcommand dispatch
(`run`, `version`, `config-check`, `metrics-manifest`,
`generate-artefacts`, `bench-memory`), initialises the logger, loads config, builds the
runtime, and calls your `run_service`.

---

## 5. Wire the YAML config files

In your app repo:

```text
config/
|-- defaults.yaml          # Lowest-priority YAML baseline
|-- settings.yaml          # Team defaults (committed)
`-- settings.production.yaml   # Per-env overrides (committed)
.env                       # Local-dev secrets (gitignored)
```

The cascade searches `./`, `./config/`, `/config/`,
`~/.config/my-loader/` for each file in turn, the last when `APP_NAME=my-loader` is set. See
[core-pillars/config.md](core-pillars/config.md#cascade-order-highest-priority-first) for the full
priority order.

---

## 6. Verify

```bash
# Validate config without running
my-loader --config config/settings.yaml config-check

# Print the metric catalogue
my-loader metrics-manifest > metrics-manifest.json

# Generate deployment artefacts (contract, container manifest, Dockerfile.runtime)
my-loader generate-artefacts --output-dir ci/

# Run it
my-loader --config config/settings.yaml run
```

`config-check` walks the cascade and prints what got loaded, with each
credential value masked. Use it in CI to catch config-file mistakes before
container build.

`generate-artefacts` writes the full `ci/` directory deployment side
needs. See [deployment/artefacts.md](deployment/artefacts.md) for what
ends up there.

---

## 7. What you didn't have to write

For the loader app above, the code you actually write is:

- a `Cargo.toml` dependency block
- your config struct definitions
- the `ServiceApp` impl
- a near-trivial `main.rs`
- the `deployment_contract()` builder
- your actual pipeline business logic in `run_service` -- the bulk of it

What you skipped:

| Skipped | Source |
| --- | --- |
| `tracing-subscriber` setup, JSON/text autodetect | `logger::setup_default` |
| `figment` cascade, env nesting, `.env`, sensitive masking | `config::load_typed` |
| Prometheus exporter, OTLP push, process metrics | `MetricsManager` |
| HTTP server for the probes and `/metrics` | the `MetricsManager` server |
| OTel SDK setup, OTLP exporter, traceparent propagation | `otel-tracing` + `transport-trace` |
| `HealthRegistry`, `/livez` / `/readyz` | `health` + the metrics server |
| SIGTERM/SIGINT, K8s pre-stop delay, cancellation propagation | `shutdown` |
| `MemoryGuard`, cgroup-aware OOM prevention, `MemoryBudget` | `memory` |
| Rayon pool sizing, pressure-based scaling | `worker_pool` |
| Disk-spillover spool, circuit breaker, drain on recovery | `tiered_sink` |
| Dockerfile, container manifest, Compose fragment | `deployment_contract()` + `generate_*` |
| Kubernetes Deployment, Services, KEDA ScaledObject | `deployment_contract()` + `KedaContract` |

`ServiceRuntime` starts the `MetricsManager` server. `/config` needs an `HttpServer` the app starts. `ServiceRuntime` also wires `shutdown`, `memory` and `worker_pool`. `run_service` composes `tiered_sink`. `MemoryBudget` is a per-producer byte cap under the `MemoryGuard`. The scalo-service chart renders the Kubernetes objects, with a KEDA TriggerAuthentication beside the ScaledObject.

See [auto-wiring.md](auto-wiring.md) for the full
"if-you-call-X-you-get-Y" model.

---

## Reference apps

Each app below is a public DFE service built on scalo. Read whichever is
closest to what you're building:

- [dfe-loader](https://github.com/hyperi-io/dfe-loader) -- Kafka or gRPC in, ClickHouse out. The most complete `cli-service` integration.
- [dfe-receiver](https://github.com/hyperi-io/dfe-receiver) -- Multi-protocol push ingress, handing events on as JSON.
- [dfe-fetcher](https://github.com/hyperi-io/dfe-fetcher) -- Pull-mode ingress from cloud and SaaS APIs, databases and files.
- [dfe-archiver](https://github.com/hyperi-io/dfe-archiver) -- Compressed files in a local path or object store.
- [dfe-transform-vrl](https://github.com/hyperi-io/dfe-transform-vrl) -- VRL transforms run in-process.
- [dfe-transform-vector](https://github.com/hyperi-io/dfe-transform-vector) -- A Vector pipeline run as a supervised transform stage.
- [dfe-transform-elastic](https://github.com/hyperi-io/dfe-transform-elastic) -- Beats and Elastic Agent events turned into DFE-normalised events.
