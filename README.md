# scalo

<!-- BADGES:START -->
[![Build Status](https://github.com/hyperi-io/scalo-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/hyperi-io/scalo-rs/actions)
[![Crates.io](https://img.shields.io/crates/v/scalo?logo=rust)](https://crates.io/crates/scalo)
[![Rust Version](https://img.shields.io/crates/msrv/scalo?logo=rust)](Cargo.toml)
[![License](https://img.shields.io/badge/license-Apache--2.0-green)](https://www.apache.org/licenses/LICENSE-2.0)
<!-- BADGES:END -->

scalo is one Rust crate that takes a data service from config file to container image. It generates the Dockerfile and the deployment contract a Helm chart renders from. Services get layered config, redacted logs, Prometheus and OpenTelemetry metrics, health probes, secrets, a memory guard and Kafka, gRPC and HTTP transports.

It all comes wired together, secrets included. In a DFE deployment every Rust service is built on it, so they all read config, log, report and shed load the same way.

![scalo for Rust showing structured logs, layered config, built-in metrics, deployment artefacts from code and redacted secrets](https://hyperi.io/wp-content/uploads/capture/scalo-rs.b55a712a.gif)

More at <https://hyperi.io/open-source/scalo-rs/>.

## What it gives you

- A seven-layer config cascade, from CLI args and env vars down to YAML files and defaults, read the same way in a laptop shell and a Kubernetes pod.
- Structured logs, JSON in a container and readable text at a terminal, with passwords, tokens, keys, gitleaks-detected secrets and named personal-data fields written as a redaction token such as `[CREDENTIAL_FIELD_REDACTED]`.
- Prometheus and OpenTelemetry metrics, with `/livez` and `/readyz` on the same listener as `/metrics`.
- A cgroup-aware memory guard, so a service stops taking work before the kernel OOM-kills it.
- Kafka, gRPC, HTTP, file, pipe and in-memory transports behind one sender and receiver interface.
- A tiered sink that spills to a disk spool when the downstream is slow or gone, and a dead letter queue to a file, Kafka or HTTP.
- Secrets from files, OpenBao or Vault, and AWS Secrets Manager, cached with a TTL and re-read when you call `refresh_all`.
- A deployment contract: fill in one struct and scalo writes the Dockerfile and the JSON the scalo-service Helm chart renders from.

## Quick Start

```sh
cargo add scalo anyhow tracing
```

Default features are `config` and `logger`. Add the rest explicitly -- pick the
slice you need and pay for what you use.

```rust
use scalo::{config, logger, env};

fn main() -> anyhow::Result<()> {
    let environment = env::Environment::detect();
    logger::setup_default()?;
    config::setup(config::ConfigOptions {
        env_prefix: "MYAPP".into(),
        ..Default::default()
    })?;

    tracing::info!("Running in {environment:?}");
    Ok(())
}
```

Every feature flag, what each pulls in and which combinations matter are in
[docs/feature-flags.md](docs/feature-flags.md). The ones most people reach for:
`metrics` (Prometheus, OTLP and the health probes), `transport-kafka`, `worker`
(adaptive pool plus SIMD batching), `memory` (the cgroup-aware guard),
`secrets-vault`.

**A release build links librdkafka and OpenSSL statically**, from a static-only
prefix hyperi-ci builds once per library release, so the image needs no C
runtime packages beyond libgit2 for `directory-config-git`. A local dev build
links the system `librdkafka-dev` instead. The prefix, the build variables and
a worked Dockerfile are in
[docs/deployment/native-deps.md](docs/deployment/native-deps.md). The `deployment`
feature derives the image's packages from the contract, so a generated
Dockerfile has the right names.

## What it is for

The at-scale data plane -- the Rust hot path where every microsecond and byte counts.
Built as the foundation for PB/hr data services.

[scalo-py](https://github.com/hyperi-io/scalo-py) is the control plane half:
orchestration, APIs and integration glue in Python. Same conventions, DIFFERENT
API, separate repo. Never assume parity.

Opinionated about correctness -- backpressure, the memory guard and the health
probes are built in and come on with their features. Unopinionated about your domain -- no web framework, no
ORM, no enforced transport.

This module exists because of this --
<https://www.youtube.com/watch?v=xE9W9Ghe4Jk> -- but for the backend. And of
course, no microservices.

## Wired together

Which is the bit you would have to build:

- config, logging and metrics are global singletons, so there is no init dance
- the cascade feeds the CLI, so `run`, `version` and `config-check` work without
  you parsing an argument
- metrics and health feed the Kubernetes probes
- the deployment contract, built from the config the app declares, writes
  your Dockerfile and drives the scalo-service chart that renders your Kubernetes objects

## Documentation

[docs/README.md](docs/README.md) is the index. The ones you want first:

| Topic | Doc |
| --- | --- |
| Config cascade and hot reload | [core-pillars/config.md](docs/core-pillars/config.md) |
| Logging and masking | [core-pillars/logging.md](docs/core-pillars/logging.md) |
| Metrics | [core-pillars/metrics.md](docs/core-pillars/metrics.md) |
| Health probes, and which router serves what | [core-pillars/health.md](docs/core-pillars/health.md) |
| Graceful shutdown | [core-pillars/shutdown.md](docs/core-pillars/shutdown.md) |
| Self-regulation and vertical scaling | [self-regulation.md](docs/self-regulation.md) |
| Backpressure | [backpressure.md](docs/backpressure.md) |
| The cgroup-aware memory guard | [runtime/memory.md](docs/runtime/memory.md) |
| Transports | [transport/backends.md](docs/transport/backends.md) |
| Spool, DLQ, tiered sink, worker pool | [pipeline/](docs/pipeline/) |
| Secrets backends | [api/secrets.md](docs/api/secrets.md) |
| Deployment contract | [deployment/contract.md](docs/deployment/contract.md) |
| Feature flags | [feature-flags.md](docs/feature-flags.md) |
| Layering and the crate graph | [architecture.md](docs/architecture.md) |
| Rust memory tier list | [dts-rust-memory-tier-list.md](docs/dts-rust-memory-tier-list.md) |

Read [health.md](docs/core-pillars/health.md) before you point a probe at a port:
two routers can serve the health paths and they do NOT serve the same set.

## Related

- **[scalo-py](https://github.com/hyperi-io/scalo-py)** -- sister library for
  Python control-plane services. Same opinions, same patterns, Python idiom.

## Help and contributing

How to work in this repo, the commands that prove a change and what tends to bite are in [CONTRIBUTING.md](CONTRIBUTING.md). A question that is not a bug goes in a new issue.

Open bugs: [this repo](https://github.com/hyperi-io/scalo-rs/issues?q=is%3Aopen+is%3Aissue+type%3ABug+-label%3Abacklog+-label%3Anext-minor) | [whole DFE suite](https://github.com/search?type=issues&q=is%3Aopen+is%3Aissue+type%3ABug+-label%3Abacklog+-label%3Anext-minor+repo%3Ahyperi-io%2Fdfe-infra+repo%3Ahyperi-io%2Fdfe-docker+repo%3Ahyperi-io%2Fdfe-deploy+repo%3Ahyperi-io%2Fdfe-engine+repo%3Ahyperi-io%2Fdfe-loader+repo%3Ahyperi-io%2Fdfe-receiver+repo%3Ahyperi-io%2Fdfe-fetcher+repo%3Ahyperi-io%2Fdfe-archiver+repo%3Ahyperi-io%2Fdfe-transform-vrl+repo%3Ahyperi-io%2Fdfe-transform-vector+repo%3Ahyperi-io%2Fdfe-transform-elastic+repo%3Ahyperi-io%2Fdfe-ui+repo%3Ahyperi-io%2Fdfe-hyperdx+repo%3Ahyperi-io%2Fscalo-rs+repo%3Ahyperi-io%2Fscalo-py+repo%3Ahyperi-io%2Flogreducer+repo%3Ahyperi-io%2Fdfe-schemas+repo%3Ahyperi-io%2Fvector-vrl+repo%3Ahyperi-io%2Fculvert+repo%3Ahyperi-io%2Fdfe-clickhouse-rs+repo%3Ahyperi-io%2Ffactbook-rs)

## License

[Apache-2.0](LICENSE). Third-party attributions are recorded in [NOTICE](NOTICE).
