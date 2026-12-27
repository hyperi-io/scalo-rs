# Feature flags

The defaults are the minimum (`config`, `logger`) so the "I-just-want-config" use case avoids most transitive deps. Every other feature is opt-in.

What a feature does is in the subsystem doc each row links. This page says which features to enable and what each costs.

---

## Defaults

```toml
[dependencies]
scalo = "<version>"   # default features: config, logger
```

To build against an unreleased commit, depend on it by git and `rev`, with the same `default-features` and `features`: `scalo = { git = "https://github.com/hyperi-io/scalo-rs", rev = "<sha>" }`. A `[patch.crates-io]` entry does not apply: the repository's `Cargo.toml` says `0.0.0`, and the release stamps the real version, so Cargo reports the patch as unused.

Every feature builds on Linux, macOS and Windows, given the C libraries the native ones need ([deployment/native-deps.md](deployment/native-deps.md)). Linux is the core platform. [platforms.md](platforms.md) lists what behaves differently off it: the memory guard's usage source, shutdown signals, SIGHUP reload, spool directory flushes, container metrics and default paths.

That's it. The default set covers:

- 7-layer config cascade, with YAML parsed through `scalo::yaml`
- Structured logging via `tracing-subscriber`

If those two are all you need, stop here.

---

## Tier-split features (the not-so-obvious ones)

Three features ship in tiers, and each tier includes the one before it, so a caller pays for the tier it picks.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Feature tiers
    accDescr: metrics-core is included by metrics-process, which is included by metrics. worker-pool is included by worker-batch, which is included by worker. cli is included by cli-service, which is included by top.

    metrics_core["metrics-core"] --> metrics_process["metrics-process"] --> metrics["metrics"]
    worker_pool["worker-pool"] --> worker_batch["worker-batch"] --> worker["worker"]
    cli["cli"] --> cli_service["cli-service"] --> top["top"]

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 1. L4 Detail -- Feature tiers. An arrow points at the feature that includes the one before it.* Up: [L3 Components -- scalo](architecture.md).

### Metrics

- `metrics-core` -- scalo's dependency on the `metrics` crate. No exporter and no `scalo::metrics` API.
- `metrics-process` -- Above + `sysinfo`, which the cgroup-aware process gauges (RSS, CPU, FDs) use. Exposes no API on its own: the gauges come with `metrics` or `otel-metrics`.
- `metrics` -- Above + Prometheus exporter, `/metrics` HTTP endpoint, manifest dump and `otel-metrics` and `otel-tracing` for OTLP metric push and span export.

Pick `metrics` for service binaries. scalo's series, the tiered sink's and the transports' among them, are compiled only when `metrics` is on somewhere in the build. A library that emits series of its own depends on the `metrics` crate directly and leaves the exporter to the service. See [core-pillars/metrics.md](core-pillars/metrics.md#feature-tiers).

### Worker pool

- `worker-pool` -- `AdaptiveWorkerPool` (rayon + tokio) with pressure-based scaling.
- `worker-batch` -- Above + `BatchEngine` (SIMD JSON via `sonic-rs`, field interning via `dashmap`), pre-route field reads (grippo `record`) and the `parse_guard` JSON depth pre-check (grippo `json`).
- `worker` -- Alias for `worker-batch`, kept for back-compat.

### CLI

- `cli` -- `clap`-based `CommonArgs`, `StandardCommand`, `VersionInfo`, output helpers.
- `cli-service` -- Above + `ServiceApp` trait, `run_app`, `ServiceRuntime` (pulls `health + metrics + memory + scaling + shutdown + governor + lifecycle`). `health` is what lets a transport, a circuit or a paused gate fail `/readyz`. No transport comes with it: add the `transport-*` backends and `sink-stack` for `outbound_sink_stack`. The worker pool is opt-in: add `worker-pool`, or `worker-batch` for the pool plus `BatchEngine`.
- `lifecycle` -- Idle-until-configured gate (`WorkState`, `IdleGate`, `pipeline_idle`), folded into `cli-service`.
- `bench-memory` -- `cli-service` + the `bench-memory` subcommand and `ServiceApp::bench_pipeline`, which measure the contract's `memory` block (pulls `deployment` and `transport-memory`). See [deployment/resources.md](deployment/resources.md#memory).
- `top` -- Pulls `cli-service`, `grippo/format-prometheus` (reads the scrape) and `grippo/strmatch` (the filter), for the `ratatui` TUI metrics dashboard.

---

## The `full` umbrella

```toml
features = ["full"]
```

Pulls in everything except the features listed in [Features outside full](feature-flags-not-in-full.md). Useful for poking around. Not what you ship.

---

## Native dependencies

Some features pull in `*-sys` crates that link C libraries. The hyperi-ci release build links them statically, so only libgit2 needs a runtime package. A local `cargo build --release` links through pkg-config.

Per feature, the `-sys` crate and the packages a build and a run need:

| Feature | `-sys` crate | Build package | Runtime package |
| --- | --- | --- | --- |
| `transport-kafka` | `rdkafka-sys` | see below | statically linked |
| `transport-kafka-config` | - | - | - |
| `directory-config-git` | `libgit2-sys`, `libz-sys` | `libgit2-dev`, `zlib1g-dev` | `libgit2-1.9` (release-specific) |
| `spool` / `compression` | `zstd-sys` | bundled source | statically linked |
| `tls`, `secrets-aws` | `aws-lc-sys` | compiled from source | statically linked |

`http`, `transport-grpc`, `transport-http`, `transport-syslog`, `transport-otlp`, `secrets-vault`, `dlq-http` and `version-check` pull `tls`. So each compiles `aws-lc-sys` too.

For `transport-kafka` the build also uses `rustls-native-certs` (pure Rust) to read the OS store for `trust: native` beside CA files. A release build uses hyperi-ci's static librdkafka and OpenSSL prefix. A dev build uses `librdkafka-dev`, no older than the librdkafka in the resolved `rdkafka-sys` version's `+` suffix. On macOS it needs `cmake` (bundled source).

The libgit2 package name has the library version in it. So it differs per base release - the value above is for the default base. The build variables, the full table and the `NativeDepsContract` that wires this into generated artefacts are in [deployment/native-deps.md](deployment/native-deps.md).

---

## Recommended bundles

Pick the smallest bundle that covers the app. The last one adds tracing to any of them.

- Tiny library or CLI tool -- `config`, `logger` (the defaults). No metrics endpoint, no transport, no worker pool.
- Tooling-style CLI -- `cli`, `config`, `logger`. `clap` types, no service scaffolding.
- Light service (HTTP only) -- `cli-service`, `http-server`, `transport-http`. `cli-service` brings `health`, `metrics`, `memory`, `scaling`, `shutdown`, `governor` and `lifecycle`. Add `sink-stack` if the sender sits in the outbound control stack and `worker-pool` or `worker-batch` if the service processes batches on the pool the runtime builds.
- Full data-plane service -- `cli-service`, `config-reload`, `transport-kafka`, `transport-grpc`, `tiered-sink`, `dlq-kafka`, `spool`, `http-server`, `service-metrics`, `deployment`, `version-check`, `expression`. A receiver-style service: Kafka and gRPC transports, a tiered sink that spills to disk, a Kafka DLQ and an HTTP server. [integration.md](integration.md) walks through it.
- Plus distributed tracing -- add `transport-trace` and `otel-tracing` where `metrics` is off. `otel-tracing`, which `metrics` and so `cli-service` pull, exports spans. `transport-trace` propagates `traceparent` on the wire.

---

## Verifying your feature set

```bash
# What does my feature set pull in?
cargo tree --features "cli-service,transport-kafka,deployment"

# Which transitive crates does each feature add?
cargo hack --each-feature --no-dev-deps check --lib

# Build with only defaults -- should compile clean
cargo check --no-default-features --features "config,logger"
```

The third command is the regression: if your patch breaks the defaults-only build, the trim-the-defaults discipline is broken.

---

## Moved sections

<a name="transport"></a>

The transport features are in [feature-flags-families.md](feature-flags-families.md#transport).

<a name="dlq"></a>

The DLQ features are in [feature-flags-families.md](feature-flags-families.md#dlq).

<a name="secrets"></a>

The secrets features are in [feature-flags-families.md](feature-flags-families.md#secrets).

<a name="opentelemetry"></a>

The OpenTelemetry features are in [feature-flags-families.md](feature-flags-families.md#opentelemetry).

<a name="directory-config"></a>

The directory-config features are in [feature-flags-families.md](feature-flags-families.md#directory-config).

<a name="standalone-features"></a>

The standalone features are in [feature-flags-standalone.md](feature-flags-standalone.md).

<a name="whats-not-in-full"></a>

The features outside `full` are in [feature-flags-not-in-full.md](feature-flags-not-in-full.md).

<a name="feature-edges-you-should-know-about"></a>

The dependencies a feature name doesn't show are in [feature-flags-families.md](feature-flags-families.md#hidden-dependencies).
