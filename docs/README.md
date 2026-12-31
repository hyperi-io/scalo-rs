# scalo docs

Shared Rust library for data-plane services. A service built on `run_app` gets the config cascade, structured logs, Prometheus and OpenTelemetry metrics, OTLP traces, health probes, graceful shutdown and the K8s pre-stop delay from one call, and the `deployment` feature generates its deployment artefacts. Add a `Transport`, a `TieredSink`, a `BatchEngine` and the same deal extends: counters, span propagation, DLQ routing, backpressure, scaling signals.

Read [architecture.md](architecture.md) for the
10,000-foot view of how the modules fit together, [integration.md](integration.md)
for a recipe walkthrough on building a data-plane service, [auto-wiring.md](auto-wiring.md)
for what is wired in for you, [feature-flags.md](feature-flags.md)
for how features cascade into one another, and [platforms.md](platforms.md)
for what differs on macOS and Windows.

---

## What you get for free

Wire one thing at startup and the rest comes along.

- `config::setup(opts)` brings 7-layer cascade, env-var nesting, `.env`, sensitive masking, section registry. Hot reload comes with `config-reload`, the `/config` endpoint with `HttpServer`. No need to wire figment, write a settings loader, build a reload watcher.
- `logger::setup_default()` brings structured tracing, JSON or text picked from the OTEL endpoint, CI and the terminal, colour only on a terminal, RFC 3339 timestamps, sensitive-field masking, flooding helpers. No need to install a tracing subscriber, format JSON, pick a logger crate.
- `MetricsManager::new("app")` brings a Prometheus exporter and OTLP push side by side, the `/metrics` endpoint once `start_server` runs, process metrics, bounded label values, `/metrics/manifest` catalogue. No need to stand up an exporter, wire a process collector, hand-roll a manifest.
- `run_app(app)` brings all of the above + memory guard + scaling pressure + shutdown token + K8s pre-stop delay + runtime context, and the worker pool and batch engine when `worker-pool` or `worker-batch` is on. It builds the `ServiceRuntime` and hands it to `run_service`. No need to glue them together manually.
- Any `Transport` impl brings 3-tier filter engine, DLQ routing, per-direction/action metrics, W3C traceparent propagation with `transport-trace`. No need to add filters, wire DLQ, instrument send/recv.
- `TieredSink::new(...)` brings transport + disk-spillover spool + circuit breaker + background drain + backpressure signal (`SpoolFull` for the caller to route, usually to the DLQ). No need to compose those primitives by hand.
- `BatchEngine::process_mid_tier()` brings SIMD JSON parse, pre-route filter, field interning, parallel transform on the worker pool. No need to write a parse loop and a thread pool.
- `DeploymentContract { ... }` brings the Dockerfile, container manifest, OCI labels, and the contract JSON the scalo-service chart renders the Kubernetes objects from. No need to hand-write a Dockerfile and chart values.

`HealthRegistry::register("module", ...)` brings the module's status in the aggregate `/readyz` decision. The answer body is status only. No need to aggregate readiness by hand.

---

## 10,000-foot view

`run_app` builds a `ServiceRuntime` that wires the core pillars, self-regulation and the worker pool, the app builds its pipeline, and the deployment contract writes the artefacts the scalo-service chart renders. Figure 1 in [architecture.md](architecture.md) draws it.

---

## Start here and the data plane

Start here:

- [architecture.md](architecture.md): module map, dependency graph, layering.
- [integration.md](integration.md): "I'm building a data-plane app" walkthrough.
- [auto-wiring.md](auto-wiring.md): what's wired into what, and why.
- [feature-flags.md](feature-flags.md): feature tiers, native deps, recommended bundles.
- [feature-flags-families.md](feature-flags-families.md): transport, DLQ, secrets, OpenTelemetry and directory-config features.
- [feature-flags-standalone.md](feature-flags-standalone.md): the standalone features.
- [feature-flags-not-in-full.md](feature-flags-not-in-full.md): features left out of `full`.
- [crate.md](crate.md): the crates.io landing page.

Data plane:

- [self-regulation.md](self-regulation.md): on by default. The three brains (MemoryGuard / ScalingPressure / UnifiedPressure), observe and tune.
- [backpressure.md](backpressure.md): gate the source, never the sink. The per-stage brake/commit-token table, streaming sub-blocks.
- [kafka-path.md](kafka-path.md): the three batch sizes, sizing profiles and librdkafka names, how the byte budget moves, wire compression.
- [kafka-consumer.md](kafka-consumer.md): rebalance protocol, static membership, fatal-client rebuild, consumer group ACLs, the partition-limited diagnostic.
- [kafka-clients.md](kafka-clients.md): which clients a transport builds, topic auto-discovery, the raw librdkafka overrides.

## Core pillars and runtime

Core pillars:

- [core-pillars/README.md](core-pillars/README.md): section landing.
- [core-pillars/config.md](core-pillars/config.md): 7-layer cascade, YAML rules, registry, flat-env bridge.
- [core-pillars/config-reload.md](core-pillars/config-reload.md): hot reload and the `/config` endpoint.
- [core-pillars/managed-config.md](core-pillars/managed-config.md): opt-in Group Policy and MDM layer, after the files and before env vars.
- [core-pillars/logging.md](core-pillars/logging.md): tracing setup, JSON/text autodetect, writer queue, flood control.
- [core-pillars/masking.md](core-pillars/masking.md): field-name and text masking, hashed tokens, credentials in text.
- [core-pillars/metrics.md](core-pillars/metrics.md): Prometheus, endpoints, OTel mode.
- [core-pillars/metrics-manifest.md](core-pillars/metrics-manifest.md): the manifest catalogue and counting each series once.
- [core-pillars/transport-metrics.md](core-pillars/transport-metrics.md): transport throughput, outage and acknowledgement series.
- [core-pillars/tracing.md](core-pillars/tracing.md): OTel, W3C traceparent, transport propagation.
- [core-pillars/health.md](core-pillars/health.md): `HealthRegistry`, `/livez` / `/readyz`.
- [core-pillars/shutdown.md](core-pillars/shutdown.md): `CancellationToken`, K8s pre-stop delay.
- [core-pillars/lifecycle.md](core-pillars/lifecycle.md): idle until configured, `WorkState`, `pipeline_idle`.

Runtime:

- [runtime/README.md](runtime/README.md): section landing.
- [runtime/service-runtime.md](runtime/service-runtime.md): `ServiceRuntime`, `ServiceApp` trait, `run_app`.
- [runtime/runtime-context.md](runtime/runtime-context.md): Kubernetes, Docker, container and bare-metal detection, pod metadata.
- [runtime/app-env.md](runtime/app-env.md): `get_app_env()`, `is_production()`, the production refusals.
- [runtime/memory.md](runtime/memory.md): `MemoryGuard`, cgroup-aware backpressure.
- [runtime/open-files.md](runtime/open-files.md): the open-file limit, raised at start.
- [runtime/allocator.md](runtime/allocator.md): the allocator is the binary's pick, `set_heap_source`, the jemalloc crates.

## Transport

<details>
<summary>The transport pages</summary>

- [transport/README.md](transport/README.md): trait architecture, factory, `AnySender`, commit tokens.
- [transport/backends.md](transport/backends.md): the backends compared, with Memory and Pipe.
- [transport/backends-kafka.md](transport/backends-kafka.md): Kafka setup, providers, TLS and the security floor.
- [transport/backends-kafka-sending.md](transport/backends-kafka-sending.md): Kafka `send_batch`, header caps, topic creation.
- [transport/backends-kafka-receiving.md](transport/backends-kafka-receiving.md): Kafka `recv`, `commit`, acknowledgements, partition leases.
- [transport/backends-kafka-lag.md](transport/backends-kafka-lag.md): Kafka lag and statistics series.
- [transport/backends-kafka-outages.md](transport/backends-kafka-outages.md): broker outages, refused credentials, testing against a broker.
- [transport/backends-grpc.md](transport/backends-grpc.md): gRPC setup, sending, failures, the connect resolver.
- [transport/backends-grpc-receiving.md](transport/backends-grpc-receiving.md): the gRPC server: TLS, limits, batches, shutdown.
- [transport/backends-grpc-holds.md](transport/backends-grpc-holds.md): held responses and the hold ladder.
- [transport/backends-grpc-vector-compat.md](transport/backends-grpc-vector-compat.md): the Vector-compat shim.
- [transport/backends-file.md](transport/backends-file.md): the file backend, rotation, durability.
- [transport/backends-http.md](transport/backends-http.md): the HTTP backend, receive limits, acknowledgement.
- [transport/syslog.md](transport/syslog.md): RFC 5424 and 3164 over TCP, TLS, UDP and RELP, the message format and config.
- [transport/syslog-failures.md](transport/syslog-failures.md): how each syslog connection failure answers, RELP, the connect resolver.
- [transport/listener-buffers.md](transport/listener-buffers.md): the receive buffer of the TCP receivers and binding your own.
- [transport/syslog-receiving.md](transport/syslog-receiving.md): the syslog listeners, who they let in, UDP loss.
- [transport/grpc.md](transport/grpc.md): gRPC `send_batch` blocks joined into one call.
- [transport/http.md](transport/http.md): HTTP sending: credentials, body framing, compression, failover, proxy, redirects, status answers.
- [transport/http-counted-answer.md](transport/http-counted-answer.md): an HTTP answer that counts the records it stored.
- [transport/otlp.md](transport/otlp.md): OTLP log records and metrics to a collector over gRPC or HTTP, and how each answer maps.
- [transport/otlp-receiving.md](transport/otlp-receiving.md): OTLP received on one port, as a transport or as a service an app mounts.
- [transport/udp.md](transport/udp.md): records sent one way over UDP, for a network with no path back.
- [transport/signed-files.md](transport/signed-files.md): records in signed files, for a link that takes only files one way.
- [transport/filter-engine.md](transport/filter-engine.md): 3-tier filter (SIMD / compiled [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) / complex CEL).
- [transport/filter-config.md](transport/filter-config.md): filter rules, tier gates, the budget, reload.
- [transport/filter-engine-api.md](transport/filter-engine-api.md): the filter API, where each backend embeds it, tests.
- [transport/routing.md](transport/routing.md): `RoutedSender`, the named sink set: routes, defaults, backpressure.
- [transport/routing-sends.md](transport/routing-sends.md): named destinations, fan-out and batches.
- [transport/delivery-path.md](transport/delivery-path.md): inline delivery, the gRPC fan-in buffer, the benched alternatives and their numbers.
- [transport/parallel-fanout.md](transport/parallel-fanout.md): the parked parallel fan-out design and its numbers.
- [transport/custom.md](transport/custom.md): writing a custom sender, registering it by type name, the delivery guarantee.
- [compression.md](compression.md): the `compression` key every surface reads, the codecs each takes, the block and stream engines.
- [transport/framing.md](transport/framing.md): NDJSON, JSON array, RFC 6587 and the other batch framings, decode limits, streams, your own framing.

</details>

## Deployment and pipeline

Deployment:

- [deployment/README.md](deployment/README.md): section landing.
- [deployment/contract.md](deployment/contract.md): `DeploymentContract` struct, schema versioning.
- [deployment/ports.md](deployment/ports.md): ports and their conditions, dials, hot paths.
- [deployment/resources.md](deployment/resources.md): writable paths, resources, security, the memory profile.
- [deployment/artefacts.md](deployment/artefacts.md): generated Dockerfile, container manifest, contract JSON.
- [deployment/native-deps.md](deployment/native-deps.md): `NativeDepsContract`, the image's APT packages and repos.
- [deployment/keda.md](deployment/keda.md): `KedaContract`, scaler triggers, fallback HPA.
- [deployment/conformance.md](deployment/conformance.md): the at-least-once delivery conformance harness.

Pipeline:

- [pipeline/README.md](pipeline/README.md): section landing.
- [pipeline/acknowledgements.md](pipeline/acknowledgements.md): when a source's acknowledgement is released.
- [pipeline/acknowledgements-dlq.md](pipeline/acknowledgements-dlq.md): dead letters and a block answered `FilteredDlq`.
- [pipeline/batch-engine.md](pipeline/batch-engine.md): SIMD parse, pre-route filter, field interning.
- [pipeline/batch-engine-run-loops.md](pipeline/batch-engine-run-loops.md): the async run loops, shutdown, the pipeline builder.
- [pipeline/worker-pool.md](pipeline/worker-pool.md): `AdaptiveWorkerPool`, pressure-based scaling.
- [pipeline/tiered-sink.md](pipeline/tiered-sink.md): resilient delivery, disk spillover, circuit breaker.
- [pipeline/tiered-sink-drain.md](pipeline/tiered-sink-drain.md): the background drain, its dead letters, a codec change.
- [pipeline/tiered-sink-spill.md](pipeline/tiered-sink-spill.md): spool sizing, `when_full`, sync, batching, acks.
- [pipeline/tiered-sink-metrics.md](pipeline/tiered-sink-metrics.md): the tiered sink's series and alerts.
- [pipeline/sink-stack.md](pipeline/sink-stack.md): outbound control stack: timeout / load-shed / concurrency / retry / rate-limit.
- [pipeline/dlq.md](pipeline/dlq.md): file, Kafka, HTTP backends.
- [pipeline/dlq-delivery.md](pipeline/dlq-delivery.md): queue admission, `flush`, confirmed writes, shutdown.
- [pipeline/dlq-kafka.md](pipeline/dlq-kafka.md): the Kafka backend's acknowledgement barrier.
- [pipeline/dlq-entry.md](pipeline/dlq-entry.md): the entry format and the payload cap.
- [pipeline/spool.md](pipeline/spool.md): disk-backed async FIFO.
- [pipeline/spool-durability.md](pipeline/spool-durability.md): recovery, locks, quarantine, full disk, format upgrades.
- [pipeline/store-and-forward.md](pipeline/store-and-forward.md): records synced to disk before the caller is answered, then sent on.
- [pipeline/spool-hold.md](pipeline/spool-hold.md): hold a record that can't be read until the caller sets it aside.
- [pipeline/spool-compression.md](pipeline/spool-compression.md): codecs and how to choose one.
- [pipeline/strmatch.md](pipeline/strmatch.md): grippo's regex->fast-path matcher (Byte / Literal / LiteralSet / Regex), re-exported.
- [pipeline/parse.md](pipeline/parse.md): grippo's layered parse driver: the `parse` cascade keys and parsers by name.
- [pipeline/rules.md](pipeline/rules.md): ordered first-match rules that set target fields: native tests or CEL Fast, clamp, hit counters, hot reload.
- [pipeline/scaling.md](pipeline/scaling.md): `ScalingPressure`, KEDA external scaler signal.

## Other subsystems and reference

Other subsystems:

- [api/README.md](api/README.md): section landing.
- [api/auth.md](api/auth.md): credential acquisition and placement.
- [api/auth-renewal.md](api/auth-renewal.md): `Cached` renewal, single-flight and the `AuthError` variants.
- [api/wasm.md](api/wasm.md): WebAssembly component plugins under limits, loaded only when a trusted signer signed them.
- [api/secrets.md](api/secrets.md): OpenBao/Vault, AWS Secrets Manager.
- [api/secrets-runtime.md](api/secrets-runtime.md): secret caching, refresh, rotation events and health checks.
- [api/secrets-backends.md](api/secrets-backends.md): OpenBao and AWS options, auth methods, TLS and environment.
- [api/http-server.md](api/http-server.md): axum server, probe wiring, route extensions.
- [api/tls.md](api/tls.md): the one client and server TLS section, certificate reload from file or secret, handshake helper.
- [tls-profiles.md](tls-profiles.md): the `cnsa2`, `cnsa2-strict` and `public-web` profiles, FIPS and failure messages.
- [tls-exceptions.md](tls-exceptions.md): widening a profile for one connection.
- [tls-profiles-peers.md](tls-profiles-peers.md): which peers connect to each profile.
- [tls-profiles-cost.md](tls-profiles-cost.md): what each profile costs in CPU and bytes.
- [tls-kafka.md](tls-kafka.md): the profile and its exception on librdkafka's OpenSSL and the `OPENSSL_CONF` floor.
- [tls-kafka-managed.md](tls-kafka-managed.md): Amazon MSK, Confluent Cloud and Redpanda Cloud.
- [api/http-client.md](api/http-client.md): `reqwest` + retry + request signing.
- [api/directory-config.md](api/directory-config.md): YAML directory store with optional `git2`.
- [api/concurrency.md](api/concurrency.md): `BackgroundSink`, `PeriodicWorker`, `ActorHandle`.
- [api/geoip-download.md](api/geoip-download.md): GeoIP database provisioning.
- [api/geoip.md](api/geoip.md): GeoIP lookups.
- [api/geoip-download-migrating.md](api/geoip-download-migrating.md): moving an app's own GeoIP download module to scalo's.
- [version-check.md](version-check.md): opt-out startup version check.

Reference:

- [reflectable-config-shape.md](reflectable-config-shape.md): the schema and capability catalogue scalo and scalo-py both emit. <!-- doclint-disable-line DOC-REG-1 -->
- [migrations.md](migrations.md), [migrations/](migrations/): API and behaviour changes by scalo version.
- [migrating.md](migrating.md): moving from hyperi-rustlib to scalo.
- [dependency-duplication.md](dependency-duplication.md): duplicate crate versions in the dependency tree.
- [vector-baselining.md](vector-baselining.md): the `baseline` benches.
- [performance.md](performance.md): instruction counts for the transport hot paths: the `instr` bench, how to run it on the bench host, its workloads and tables.

---

## Project facts

- Crate: [scalo](https://crates.io/crates/scalo) on crates.io. Edition, MSRV and the sibling lib are in [architecture.md](architecture.md#whats-next).
- Used by several downstream data-plane services: Kafka-to-ClickHouse loaders, push and pull ingress, long-term archivers, VRL, Vector and Elastic transform apps.
