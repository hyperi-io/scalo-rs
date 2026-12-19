# Feature families

The transport, DLQ, secrets, OpenTelemetry and directory-config features, and the dependencies a feature name doesn't show. The feature tree and defaults are in [feature-flags.md](feature-flags.md).

## Transport

The list names each transport feature and what it adds.

- `transport` -- Base trait architecture, factory, `AnySender`, and the `parse_guard` JSON depth pre-check (grippo `json`).
- `transport-trace` -- Above + W3C traceparent propagation (pulls `opentelemetry`).
- `transport-memory` / `-kafka` / `-grpc` / `-file` / `-pipe` / `-http` -- Individual backends, each pulling its deps and no others. `-grpc` and `-http` pull `tls` for their client TLS.
- `transport-kafka-config` -- `transport::kafka`'s config and token types with no client: `KafkaConfig` and `validate`, the provider presets, `KafkaToken`, `PartitionLease` and the profile constants. Builds and links no librdkafka. `transport-kafka` includes it.
- `transport-grpc-vector-compat` -- Vector.dev wire-compat for a transform consumer.
- `transport-syslog` -- Syslog sent over TCP, TLS, UDP and RELP, and received over TCP, TLS and UDP ([transport/syslog.md](transport/syslog.md)). Pulls `tls`, `jiff`, `sysinfo`, `tokio-util`, `concurrency`, `socket2`, `quinn-udp` and `grippo/field` (the listener IP filter).
- `transport-otlp` -- OTLP log records and metrics to a collector over gRPC or HTTP/protobuf, send only ([transport/otlp.md](transport/otlp.md)). Pulls `tls`, `reqwest`, `tonic`, `opentelemetry-proto` and `opentelemetry-resource-detectors`, and needs no `protoc`.
- `transport-all` -- All eight backends.

Pick backends explicitly. `transport-all` is a convenience for tests. In production apps list what you use.

## DLQ

The DLQ features stack, each including the one before.

- `dlq` -- File backend (always available), and the `parse_guard` depth check (grippo `json`) that keeps a deep original out of `_json`.
- `dlq-kafka` -- Above + Kafka backend (pulls `transport-kafka`).
- `dlq-http` -- Above + HTTP backend (pulls `reqwest`).

## Secrets

The secrets features add one backend each.

- `secrets` -- `SecretsManager`, the `SecretProvider` trait and the file backend.
- `secrets-vault` -- Above + OpenBao/Vault backend (`vaultrs`), on the TLS profile through `reqwest` and `tls`.
- `secrets-aws` -- Above + AWS Secrets Manager backend (`aws-sdk-secretsmanager`).
- `secrets-all` -- Vault + AWS.

## OpenTelemetry

The OpenTelemetry features stack, each including the one before.

- `otel` -- Umbrella for the SDK, OTLP exporter, and `opentelemetry-resource-detectors` for the host attributes. With `tls` too, an export to an `https://` collector runs on scalo's client TLS. Without it an `https://` endpoint or a `tls` section is refused.
- `otel-metrics` -- Above + bridge `metrics` crate -> OTLP, with `dashmap` holding one handle per metric key, and `concurrency` for the gauge refresh push runs without a server.
- `otel-tracing` -- Above + bridge `tracing` crate -> OTLP (closes the W3C distributed-tracing chain when paired with `transport-trace`).

For full distributed tracing through Kafka/gRPC, enable `otel-tracing` + `transport-trace`. `transport-trace` alone writes a `traceparent` only while an OpenTelemetry span is active, which takes `otel-tracing` or a tracer the app installs, and it exports no spans.

## Directory config

The directory-config features add a YAML store and then git.

- `directory-config` -- YAML directory store with file locking (pulls `yaml`).
- `directory-config-git` -- Above + `git2` for commit/push of config changes.

## Hidden dependencies

A handful of dependencies aren't visible from the feature name alone.

YAML and config:

- `config`, `directory-config` and `deployment` each pull `yaml`, so every YAML scalo reads or writes goes through `scalo::yaml`. No feature pulls `serde_yaml`, `serde_yaml_ng` or `unsafe-libyaml`, and figment is built without its `yaml` feature.
- `directory-config` turns on serde_json's `preserve_order`, so a table written back keeps its key order. Cargo unifies features, so every `serde_json::Map` in a build with `directory-config` keeps insertion order. `config-schema` does the same through schemars.

Workers, parsing and rules:

- `worker-batch` pulls `worker-pool` and `metrics`. `BatchEngine` is metric-aware.
- `parse_guard` -- `json_depth_within` and `MAX_PARSE_DEPTH`, the nesting-depth check to run before parsing untrusted JSON -- compiles with `transport`, `worker-batch`, `rules` or `dlq`, and each pulls the internal `json-depth` feature, grippo's `json` scan.
- `rules` pulls `strmatch`, so its regex crates come along even when no row uses the `regex` test, and `expression`, so `cel` comes too.

Queues and sinks:

- `tiered-sink` pulls `tokio`, `tokio-util` (its shutdown token), `compression` for its spill codec, `libc` for `disk_aware`'s `statvfs` and `windows` for `GetDiskFreeSpaceExW` on Windows, and the spill cache's crates (`futures-util`, `semver`, `parking_lot`), not the `spool` feature. Its `snappy` codec needs `compression-snappy` as well: `TieredSink` keeps a separate cache, and the standalone `Spool` type needs `spool`.
- `spool` and `tiered-sink` both compile `src/yaque`, the queue copied from yaque, whose version `src/yaque/mod.rs` records. It pulls `futures-util` for the in-process wake, `parking_lot` and `tracing`. No file watcher and no process table: the OS holds the queue's locks.
- `spool` pulls `compression` for its zstd codec, `concurrency` for its timed sync, `semver`, which checks a queue's version file, and `tokio`: `Spool::open` opens the queue on tokio's blocking pool, so it needs a tokio runtime.
- With `memory`, `Spool::with_memory_guard` and `TieredSink::with_memory_guard` reserve each record before the read that loads it.
- `dlq` needs `concurrency` (for the `BackgroundSink` actor that drains queued entries). `metrics`, `worker-pool`, `tiered-sink` and `transport-kafka` pull it for their `PeriodicWorker` timers, and it adds no crate any of them lacked.

## Service stack

Across the service stack:

- `cli-service` reaches across the stack -- `health + metrics + memory + scaling + shutdown + governor + lifecycle`. It pulls no transport, so a control or admin service built on it compiles none, and `ServiceRuntime::outbound_sink_stack` needs `sink-stack` declared. It does not pull `worker-pool` either, so rayon is compiled only by a service that asks for `worker-pool` or `worker-batch`.
- `top` pulls `cli-service` (and through that, the full L2 runtime).
- `expression` pulls grippo's `expr-cel`, which brings the `cel` crate as its fallback engine. A transport filter needs it for Tier 2 or Tier 3 CEL (see [transport/filter-engine.md](transport/filter-engine.md)), and `rules` pulls it for its CEL conditions.
- `auth` pulls `http`, and turns on reqwest's `form` and `query` encoders. reqwest gates both behind features, so a build with `http` alone has neither -- `geoip-download` turns on `query` for the same reason.
