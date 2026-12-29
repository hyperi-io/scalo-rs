# scalo

Rust DevOps in a crate

scalo pre-integrates what an enterprise app or service at scale needs into a single crate: auto-configuration, best-practice logging, telemetry, CNSA 2.0 post-quantum TLS as standard and generated deployment artefacts, all integrated and opinionated. Focus on what your app needs to do, then attach scalo for the enterprise requirements you'll be asked to meet. It still falls back to local for simple use cases and testing.

scalo is built for the hot path. For APIs, orchestrators and integration glue there is a Python sister library, [scalo-py](https://github.com/hyperi-io/scalo-py), with the same conventions and a different API.

## What scalo does

Config and logging are on by default, and each feature you add [wires itself in](https://github.com/hyperi-io/scalo-rs/blob/main/docs/auto-wiring.md).

- Reads [config](https://github.com/hyperi-io/scalo-rs/blob/main/docs/core-pillars/config.md) in seven layers, and [secrets](https://github.com/hyperi-io/scalo-rs/blob/main/docs/api/secrets.md) from files, OpenBao, Vault or AWS.
- Writes [logs](https://github.com/hyperi-io/scalo-rs/blob/main/docs/core-pillars/logging.md) that mask the secrets it recognises, and gives [metrics](https://github.com/hyperi-io/scalo-rs/blob/main/docs/core-pillars/metrics.md) to both Prometheus and OpenTelemetry out of the box, with OTLP [traces](https://github.com/hyperi-io/scalo-rs/blob/main/docs/core-pillars/tracing.md).
- Gives a service [`run`, `config-check` and `generate-artefacts` commands](https://github.com/hyperi-io/scalo-rs/blob/main/docs/runtime/service-runtime.md), their flags layered over the config cascade.
- Applies CNSA 2.0 post-quantum [TLS](https://github.com/hyperi-io/scalo-rs/blob/main/docs/tls-profiles.md) as standard to every client and server it builds.
- Generates the Dockerfile, Helm chart input and [KEDA](https://github.com/hyperi-io/scalo-rs/blob/main/docs/deployment/keda.md) scaling from a [deployment contract](https://github.com/hyperi-io/scalo-rs/blob/main/docs/deployment/contract.md) you declare.
- For transport use -- applies [backpressure](https://github.com/hyperi-io/scalo-rs/blob/main/docs/backpressure.md) as memory fills, and a [tiered sink](https://github.com/hyperi-io/scalo-rs/blob/main/docs/pipeline/tiered-sink.md) spills to disk when downstream stalls.
- Moves records over Kafka, gRPC, OTLP, HTTP, syslog, one-way UDP, file, signed files, pipe or memory through [one interface](https://github.com/hyperi-io/scalo-rs/blob/main/docs/transport/backends.md).
- Use only what you need with [Cargo features](https://github.com/hyperi-io/scalo-rs/blob/main/docs/feature-flags.md).

## Example

```console
cargo add scalo
cargo add tracing
```

```rust,no_run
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

`MYAPP_DATABASE__HOST=db.local cargo run` logs `started` with `db_host=db.local`. A `database.host` in `settings.yaml` is the fallback, and the env var overrides it. For a whole service, implement `ServiceApp` (`cli-service` feature) and get `run`, `version` and `config-check`, with config, logging, metrics and the memory guard started for you.

## Features

The default is `config` and `logger`. Everything else is opt-in, so you pay only for what you use.

| Feature | Adds |
| --- | --- |
| `config`, `logger` | The cascade and the logger (default) |
| `metrics` | Prometheus and OpenTelemetry out of the box, health probes |
| `memory` | The cgroup-aware memory guard |
| `cli-service` | `ServiceApp`, its CLI and the service runtime |
| `transport-<name>` | one transport each: kafka, grpc, otlp, http, syslog, udp, file, signed-files, pipe, memory |
| `tiered-sink`, `spool`, `dlq` | Resilient delivery, the disk spool, the dead letter queue |
| `worker` | The adaptive worker pool and the SIMD batch engine |
| `secrets-vault`, `secrets-aws` | One secrets backend each |
| `deployment` | the contract and its Dockerfile generators |
| `full` | All of the above and more |

The full list, what each pulls in and which combinations matter are at <https://github.com/hyperi-io/scalo-rs/blob/main/docs/feature-flags.md>. `transport-kafka` links librdkafka, so the build host needs it, and so does the image unless the build links it statically: <https://github.com/hyperi-io/scalo-rs/blob/main/docs/deployment/native-deps.md>.

API docs are at <https://docs.rs/scalo>, the source and the guides at <https://github.com/hyperi-io/scalo-rs>. It needs the Rust version `rust-version` names in `Cargo.toml`. Licensed Apache-2.0: <https://github.com/hyperi-io/scalo-rs/blob/main/LICENSE>.
