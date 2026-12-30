# scalo architecture

scalo is the runtime a Rust data service is built on: the app hands itself to `run_app`, and scalo wires config, logging, metrics, self-regulation and shutdown around it. The app builds its own pipeline over scalo's transports, and a deployment contract it declares writes the artefacts the scalo-service chart deploys.

```mermaid
flowchart LR
    accTitle: L3 Components -- scalo
    accDescr: An app hands itself to run_app, which builds the ServiceRuntime, builds its own pipeline, and fills in a deployment contract. The runtime wires the core pillars, self-regulation and the worker pool and batch engine. The pipeline sends through the transports. The contract writes the Dockerfile and contract JSON that the scalo-service chart renders.

    app["Your ServiceApp"]
    runtime[["ServiceRuntime"]]
    pipeline[["Pipeline"]]
    contract[["Deployment<br/>contract"]]
    pillars["Core pillars"]
    regulation[["Self-regulation"]]
    workers["Worker pool,<br/>batch engine"]
    transports[["Transports"]]
    artefacts[("Dockerfile and<br/>contract JSON")]
    chart["scalo-service<br/>chart"]

    app --> runtime
    app --> pipeline
    app --> contract
    runtime --> pillars
    runtime --> regulation
    runtime --> workers
    pipeline --> transports
    contract --> artefacts
    artefacts --> chart

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef store fill:#DDF3EC,stroke:#00785A,stroke-width:1px,color:#0B3327
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    class app ext
    class artefacts store
```

*Figure 1. L3 Components -- scalo. Your ServiceApp is the app built on scalo, outside the library.* Up: top of scalo-rs. Down: [L4 Detail -- Module layers](#module-layers), [L4 Detail -- Service lifecycle](runtime/service-runtime.md), [L4 Detail -- Self-regulation loop](self-regulation.md), [L4 Detail -- Pipeline stages](pipeline/README.md), [L4 Detail -- Transport traits](transport/README.md), [L4 Detail -- Contract to chart](deployment/contract.md).

## How data flows

1. The app implements `ServiceApp` and calls `run_app`, which builds the ServiceRuntime.
2. The runtime wires the core pillars, self-regulation and shutdown, and the worker pool and batch engine when `worker-pool` or `worker-batch` is on. It hands itself to the app's `run_service`.
3. In `run_service` the app builds its pipeline: transports, a tiered sink or sink stack, and the DLQ. Records move from a receiving transport through the app's processing to a sending one.
4. Self-regulation watches memory and pressure and gates the inbound receive, so a slow downstream slows the source.
5. Separately, at build time, `generate-artefacts` writes `Dockerfile.runtime` and `deployment-contract.json` from the app's contract, and `generate_dockerfile()` writes a full Dockerfile. The JSON is copied into the app's chart as `files/contract.json`, and the scalo-service chart renders the Kubernetes objects from it.

## Components

Each part links to its page.

| Part | Role |
| --- | --- |
| [ServiceRuntime](runtime/service-runtime.md) | built by `run_app`, holds the shared services and workers |
| [Core pillars](core-pillars/README.md) | config, logging, metrics, tracing, health, shutdown |
| [Self-regulation](self-regulation.md) | memory guard, scaling pressure and the inbound gate |
| [Worker pool, batch engine](pipeline/worker-pool.md) | the pool (`worker-pool`), the engine (`worker-batch`) |
| [Pipeline](pipeline/README.md) | tiered sink, sink stack, spool and DLQ |
| [Transports](transport/README.md) | Kafka, gRPC, HTTP, file, pipe, memory, syslog, OTLP |
| [Deployment contract](deployment/contract.md) | the image, ports, probes and scaling a service needs |
| [Dockerfile and contract JSON](deployment/artefacts.md) | generated from the contract |
| [scalo-service chart](../charts/scalo-service/README.md) | renders the Kubernetes objects |

### Module layers

The crate's modules sit in five layers, and a layer mostly builds on the layers to its right. The exceptions are known: `config` and the logger read `env`, `shutdown` reads the runtime context, `metrics` holds the memory guard and scaling pressure handles, and the governor pauses Kafka partitions.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Module layers
    accDescr: App scaffolding builds on the pipeline, the pipeline on transport and I/O, transport on the runtime and self-regulation layer, and that layer on the core pillars.

    l5["Layer 5<br/>App scaffolding"]
    l4["Layer 4<br/>Pipeline"]
    l3["Layer 3<br/>Transport, I/O"]
    l2["Layer 2<br/>Runtime"]
    l1["Layer 1<br/>Core pillars"]

    l5 --> l4
    l4 --> l3
    l3 --> l2
    l2 --> l1

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 2. L4 Detail -- Module layers. An arrow points at the layer a layer builds on, and every layer may use any layer to its right.* Up: [L3 Components -- scalo](architecture.md).

Two modules change how calls cross layer 3: `transport::filter` runs inside every transport backend, and `sink_stack` wraps a transport sender. Each module's feature, and what it pulls in, is in [feature-flags.md](feature-flags.md).

- 1 Core pillars: `config`, `logger`, `metrics`, `otel_tracing`, `health`, `shutdown`.
- 2 Runtime: `env`, `runtime`, `memory`, `scaling`, `governor`, `concurrency`.
- 2 Matching: `strmatch`, `parse`, `expression`.
- 3 Transport: `transport`, `transport::filter`, `compression`, `output` (`output-file`).
- 3 I/O: `http_server`, `http_client`, `secrets`, `directory_config`.
- 4 Pipeline: `spool`, `tiered_sink`, `sink_stack`, `worker`, `dlq`.
- 5 Scaffolding: `cli`, `top`, `deployment`, `version_check`.

## External dependencies

- A Kafka broker for `transport-kafka`, through librdkafka. How a release image links it and OpenSSL is in [deployment/native-deps.md](deployment/native-deps.md).
- An OTLP collector for metric push and spans, pointed at localhost by default. A blank endpoint, `metrics.otel.enabled: false` or `otel_tracing.enabled: false` turns that path off.
- Prometheus, or anything that scrapes `/metrics` on the metrics listener.
- A secrets backend: files, OpenBao or Vault, or AWS Secrets Manager. Each sits behind the `SecretProvider` trait, so a backend swaps without touching the caller.
- [grippo](pipeline/grippo.md) for pattern matching, parsing and scrubbing.
- Local disk for the spool and the file DLQ.

## Deployment variants

- Features decide what compiles, and config decides which transport runs. A service compiles every transport it may be pointed at and picks one at start.
- `env` detects Kubernetes, Docker, another container or bare metal, and fills the pod metadata in the runtime context. The logger picks JSON or text from the terminal, CI and the OTLP endpoint, and the memory guard reads its limit from the cgroup.
- Linux is the target. What differs on macOS and Windows is in [platforms.md](platforms.md).

## Design considerations

- Reliability: backpressure gates the inbound receive, never the outbound drain. A tiered sink spills to disk on backpressure and retry-after, dead-letters a permanent rejection, and passes a fatal error up. The sink stack keeps at-least-once delivery through retries and timeouts.
- Operations: `/livez` and `/readyz` are served on the metrics listener, and shutdown waits out the Kubernetes pre-stop delay before it drains.
- Security: the logger masks the secret and personal-data fields it recognises, and the `/config` endpoint is opt-in and redacted.
- Performance: a transport with no filters set pays one check per receive and one per send for the filter engine.

## Why it's built this way

- `metrics` reads its section through `cascade::section`, which returns the defaults when `config` is off.
- Config, logging and metrics are global singletons. Higher layers reach them through macros (`tracing::info!`, `metrics::counter!`) and getters (`config::get`), so no handle gets passed down the stack.
- Default features are `config` and `logger` and nothing else, so a service that only wants config doesn't compile the transport tree.
- A module depends on a layer above it only in the exceptions listed under [Module layers](#module-layers), and in test support. A module compiled without the one above can't name it, so the feature graph enforces most of this.
- Transport is config-driven, so one binary can move from Kafka to gRPC with a config change rather than a rebuild.
- The `metrics` feature turns on Prometheus, OTLP metric push and OTLP span export together. Opting out is config, because a service serving `/metrics` alone has no telemetry path out of a cluster without a scraper.

Some feature edges aren't visible from the layer names:

- `worker-batch` depends on `worker-pool`, which depends on `metrics` and `config`.
- `tiered-sink` doesn't enable `spool`. It runs its own queue from `crates/scalo/src/sub/yaque` through the crate-private `spool_codec` it shares with `spool`.
- `dlq` needs `concurrency` for the `BackgroundSink` actor that drains queued entries.
- `transport-trace` and `transport-otlp` are the transport features that pull in OpenTelemetry. `transport-trace` takes the `opentelemetry` API crate alone, and `transport-otlp` the SDK and protos too.
- `cli-service` pulls `cli`, `health`, `metrics`, `memory`, `scaling`, `shutdown`, `governor` and `lifecycle`, because the ServiceRuntime wires all of them. It pulls no transport, `sink-stack` or `worker-pool`, and an app that moves data declares the ones it uses.

## Diagram map

- Figure 1, L3 Components -- scalo (this page)
  - Figure 2, L4 Detail -- Module layers (this page)
  - [L4 Detail -- Service lifecycle](runtime/service-runtime.md)
  - [L4 Detail -- Self-regulation loop](self-regulation.md)
  - [L4 Detail -- Pipeline stages](pipeline/README.md)
  - [L4 Detail -- Transport traits](transport/README.md)
  - [L4 Detail -- Contract to chart](deployment/contract.md)

## What's next

The full feature tree is in [feature-flags.md](feature-flags.md), building a service step by step is in [integration.md](integration.md), and what's wired for you is in [auto-wiring.md](auto-wiring.md). The config reference is [core-pillars/config.md](core-pillars/config.md), and how to work in this repo is in the Context section of [CONTRIBUTING.md](../CONTRIBUTING.md#context). scalo-py is the Python control-plane sibling. Edition 2024, and the MSRV is `rust-version` in `Cargo.toml`.
