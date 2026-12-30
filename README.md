# scalo

Rust DevOps in a crate

scalo pre-integrates what an enterprise app or service at scale needs into a single crate: auto-configuration, best-practice logging, telemetry, CNSA 2.0 post-quantum TLS as standard and generated deployment artefacts, all integrated and opinionated. Focus on what your app needs to do, then attach scalo for the enterprise requirements you'll be asked to meet. It still falls back to local for simple use cases and testing.

<!-- BADGES:START -->
[![Build Status](https://github.com/hyperi-io/scalo-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/hyperi-io/scalo-rs/actions)
[![Crates.io](https://img.shields.io/crates/v/scalo?logo=rust)](https://crates.io/crates/scalo)
[![Licence](https://img.shields.io/github/license/hyperi-io/scalo-rs)](https://github.com/hyperi-io/scalo-rs/blob/main/LICENSE)
[![Rust Version](https://img.shields.io/crates/msrv/scalo?logo=rust)](Cargo.toml)
<!-- BADGES:END -->

![scalo for Rust showing structured logs, layered config, built-in metrics, deployment artefacts from code and redacted secrets](https://hyperi.io/wp-content/uploads/capture/scalo-rs.b55a712a.gif)

## What scalo does

Config and logging are on by default, and each feature you add [wires itself in](docs/auto-wiring.md).

- Reads [config](docs/core-pillars/config.md) in seven layers, and [secrets](docs/api/secrets.md) from files, OpenBao, Vault or AWS.
- Writes [logs](docs/core-pillars/logging.md) that mask the secrets it recognises, and gives [metrics](docs/core-pillars/metrics.md) to both Prometheus and OpenTelemetry out of the box, with OTLP [traces](docs/core-pillars/tracing.md).
- Gives a service [`run`, `config-check` and `generate-artefacts` commands](docs/runtime/service-runtime.md), their flags layered over the config cascade.
- Applies CNSA 2.0 post-quantum [TLS](docs/tls-profiles.md) as standard to every client and server it builds.
- Generates the Dockerfile, Helm chart input and [KEDA](docs/deployment/keda.md) scaling from a [deployment contract](docs/deployment/contract.md) you declare.
- For transport use -- applies [backpressure](docs/backpressure.md) as memory fills, and a [tiered sink](docs/pipeline/tiered-sink.md) spills to disk when downstream stalls.
- Moves records over Kafka, gRPC, OTLP, HTTP, syslog, one-way UDP, file, signed files, pipe or memory through [one interface](docs/transport/backends.md).
- Use only what you need with [Cargo features](docs/feature-flags.md).

## Quick start

```sh
cargo add scalo tracing
```

```rust
use scalo::{config, env, logger};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = env::Environment::detect();
    config::setup(config::ConfigOptions {
        env_prefix: "MYAPP".into(),
        ..Default::default()
    })?;
    logger::setup_default()?;

    let db_host = config::get().get_string("database.host").unwrap_or_default();
    tracing::info!(?environment, %db_host, "started");
    logger::flush();
    Ok(())
}
```

`MYAPP_DATABASE__HOST=db.local cargo run` logs `started` with `db_host=db.local`. A `database.host` in `settings.yaml` is the fallback, and the env var overrides it. By default it logs JSON when piped or in a container, and readable text at a terminal.

```json
{"timestamp":"2026-12-18T19:46:39.629228684Z","level":"INFO","fields":{"message":"started","environment":"BareMetal","db_host":"db.local"},"target":"quickstart","filename":"src/main.rs","line_number":12}
```

Saved you some time and integration? [Star it on GitHub](https://github.com/hyperi-io/scalo-rs).

Every feature is listed in [docs/feature-flags.md](docs/feature-flags.md). A build with `transport-kafka` links librdkafka, and the native libraries a container needs are covered in [docs/deployment/native-deps.md](docs/deployment/native-deps.md).

## Wired together

That's the bit you'd otherwise build yourself. Config, logging and the metrics recorder are global, so nothing gets passed around. With the `cli-service` feature, a `ServiceApp` gets `run`, `version` and `config-check` subcommands, and you parse no arguments. The deployment contract you declare beside the config writes your Dockerfile and drives the scalo-service chart that renders your Kubernetes objects. [examples/service.rs](examples/service.rs) is a whole service with both.

scalo is the data plane, the Rust hot path where every microsecond and byte counts. [scalo-py](https://github.com/hyperi-io/scalo-py) is the control plane half in Python, with the same conventions and a different API.

Opinionated about correctness -- backpressure, the memory brake and the health probes are built in, and `cli-service` wires them together. Unopinionated about your domain -- no web framework, no ORM, no enforced transport.

This module exists because of this -- <https://www.youtube.com/watch?v=xE9W9Ghe4Jk> -- but for the backend. And of course, no microservices.

## Docs

The index is [docs/README.md](docs/README.md). The groups most people want first:

- Config, logging, metrics, health and shutdown are in [docs/core-pillars/](docs/core-pillars/).
- [Self-regulation](docs/self-regulation.md), [backpressure](docs/backpressure.md) and the [memory guard](docs/runtime/memory.md) cover load.
- Transports, the spool, dead letters and the worker pool are in [docs/transport/](docs/transport/) and [docs/pipeline/](docs/pipeline/).
- More on the build in the [deployment contract](docs/deployment/contract.md) and [feature flags](docs/feature-flags.md) pages.
- The [architecture](docs/architecture.md) page shows how the modules layer.

## Help and contributing

How to work in this repo, the commands that prove a change and what tends to bite are in [CONTRIBUTING.md](CONTRIBUTING.md). A question that is not a bug goes in a new issue.

Open bugs are listed for [this repo](https://github.com/hyperi-io/scalo-rs/issues?q=is%3Aopen+is%3Aissue+type%3ABug+-label%3Abacklog+-label%3Anext-minor) and for [every repo in the suite built on scalo](https://github.com/search?type=issues&q=is%3Aopen+is%3Aissue+type%3ABug+-label%3Abacklog+-label%3Anext-minor+repo%3Ahyperi-io%2Fdfe-infra+repo%3Ahyperi-io%2Fdfe-docker+repo%3Ahyperi-io%2Fdfe-deploy+repo%3Ahyperi-io%2Fdfe-engine+repo%3Ahyperi-io%2Fdfe-loader+repo%3Ahyperi-io%2Fdfe-receiver+repo%3Ahyperi-io%2Fdfe-fetcher+repo%3Ahyperi-io%2Fdfe-archiver+repo%3Ahyperi-io%2Fdfe-transform-vrl+repo%3Ahyperi-io%2Fdfe-transform-vector+repo%3Ahyperi-io%2Fdfe-transform-elastic+repo%3Ahyperi-io%2Fdfe-ui+repo%3Ahyperi-io%2Fdfe-hyperdx+repo%3Ahyperi-io%2Fscalo-rs+repo%3Ahyperi-io%2Fscalo-py+repo%3Ahyperi-io%2Flogreducer+repo%3Ahyperi-io%2Fdfe-schemas+repo%3Ahyperi-io%2Fvector-vrl+repo%3Ahyperi-io%2Fculvert+repo%3Ahyperi-io%2Fdfe-clickhouse-rs+repo%3Ahyperi-io%2Ffactbook-rs).

Licensed under [Apache-2.0](LICENSE). Third-party attributions are in [NOTICE](NOTICE).
