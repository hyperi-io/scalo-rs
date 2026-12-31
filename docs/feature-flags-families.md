# Feature families

The transport, DLQ, secrets, OpenTelemetry and directory-config features and the dependencies a feature name doesn't show. The feature tree and defaults are in [feature-flags.md](feature-flags.md).

## Transport

Each backend is its own feature and `transport-all` turns them all on.

- `transport` -- Base trait architecture, factory, `AnySender` and the `parse_guard` JSON depth pre-check (grippo `json`).
- `transport-trace` -- `transport` + W3C traceparent propagation (pulls `opentelemetry`).
- `transport-memory` / `-kafka` / `-grpc` / `-file` / `-pipe` / `-http` -- Individual backends, each pulling its deps and no others. `-grpc` and `-http` pull `tls` for their client TLS.
- `transport-kafka-config` -- `transport::kafka`'s config and token types with no client: `KafkaConfig` and `validate`, the provider presets, `KafkaToken`, `PartitionLease` and the profile constants. Builds and links no librdkafka. `transport-kafka` includes it.
- `transport-grpc-vector-compat` -- Vector.dev wire-compat for a transform consumer.
- `transport-syslog` -- Syslog sent over TCP, TLS, UDP and RELP and received over TCP, TLS and UDP ([transport/syslog.md](transport/syslog.md)). Pulls `tls`, `jiff`, `sysinfo`, `tokio-util`, `concurrency`, `socket2`, `quinn-udp` and `grippo/field` (the listener IP filter).
- `transport-otlp` -- OTLP log records and metrics to a collector over gRPC or HTTP/protobuf ([transport/otlp.md](transport/otlp.md)). It receives OTLP too ([transport/otlp-receiving.md](transport/otlp-receiving.md)), in gzip, and zstd with `compression`. Pulls `tls`, `reqwest`, `tonic`, `opentelemetry-proto`, `opentelemetry-resource-detectors`, `base64` and `jiff` and needs no `protoc`. It maps a received log request to ClickHouse exporter table rows.
- `transport-udp` -- Records sent one way over UDP, with repair packets for those lost, and received ([transport/udp.md](transport/udp.md)). Pulls `reed-solomon-simd`, `crc32c`, `uuid`, `sysinfo`, `tokio-util`, `concurrency`, `socket2`, `quinn-udp`, `libc` and `grippo/field`.
- `transport-signed-files` -- Records in signed, numbered files for a one-way link, and read back on the other side ([transport/signed-files.md](transport/signed-files.md)). Builds on Linux and macOS and adds nothing on Windows. Pulls `io`, `tokio-util`, `rustix`, `aws-lc-rs`, `rustls-pki-types`, `sha2`, `uuid`, `zeroize`, `base64` and `tempfile`.
- `transport-all` -- Every backend above.

`transport-grpc`, `transport-http` and `transport-otlp` pull `http-server`, which their receive sides listen with.

`transport-grpc`, `transport-http`, `transport-syslog` and `transport-otlp` pull `transport-proxy`, the `proxy` setting (`none`, `system` or an `http://` URL) they share ([transport/http.md](transport/http.md#proxy-redirects-and-logs)). It adds `system-configuration` on macOS and `windows` on Windows.

Config picks the transport at runtime so an app builds every backend its config may name. `transport-all` does that.

## DLQ

`dlq` is the file backend and `dlq-kafka` and `dlq-http` each add one backend to it.

- `dlq` -- File backend (always available) and the `parse_guard` depth check (grippo `json`) that keeps a deep original out of `_json`.
- `dlq-kafka` -- `dlq` + Kafka backend (pulls `transport-kafka`).
- `dlq-http` -- `dlq` + HTTP backend (pulls `reqwest` and `tls`).

## Secrets

The secrets features add one backend each.

- `secrets` -- `SecretsManager`, the `SecretProvider` trait and the file backend.
- `secrets-vault` -- Above + OpenBao/Vault backend (`vaultrs`), on the TLS profile through `reqwest` and `tls`.
- `secrets-aws` -- `secrets` + AWS Secrets Manager backend (`aws-sdk-secretsmanager`).
- `secrets-all` -- Vault + AWS.

## OpenTelemetry

`otel` is the base and `otel-metrics` and `otel-tracing` each add one bridge to it.

- `otel` -- Umbrella for the SDK, OTLP exporter and `opentelemetry-resource-detectors` for the host attributes. With `tls` too, an export to an `https://` collector runs on scalo's client TLS. Without it an `https://` endpoint or a `tls` section is refused.
- `otel-metrics` -- `otel` + bridge `metrics` crate -> OTLP, with `dashmap` holding one handle per metric key and `concurrency` for the gauge refresh push runs without a server.
- `otel-tracing` -- `otel` + `logger`, whose masking every exported span goes through + bridge `tracing` crate -> OTLP (closes the W3C distributed-tracing chain when paired with `transport-trace`).

For full distributed tracing through Kafka/gRPC, enable `otel-tracing` + `transport-trace`. `transport-trace` alone writes a `traceparent` only while an OpenTelemetry span is active, which takes `otel-tracing` or a tracer the app installs. It exports no spans.

## Directory config

The directory-config features add a YAML store and then git.

- `directory-config` -- YAML directory store with file locking (pulls `yaml`).
- `directory-config-git` -- `directory-config` + `git2` for commit/push of config changes.

## Hidden dependencies

A handful of dependencies aren't visible from the feature name alone.

YAML and config:

- `config`, `directory-config` and `deployment` each pull `yaml`. So every YAML scalo reads or writes goes through `scalo::yaml`. No feature pulls `serde_yaml`, `serde_yaml_ng` or `unsafe-libyaml`. figment is built without its `yaml` feature.
- `directory-config` turns on serde_json's `preserve_order`. So a table written back keeps its key order. Cargo unifies features, which means every `serde_json::Map` in a build with `directory-config` keeps insertion order. `config-schema` does the same through schemars.

Workers, parsing and rules:

- `worker-batch` pulls `worker-pool` and `metrics`. `BatchEngine` is metric-aware.
- `parse_guard` is the nesting-depth check (`json_depth_within` and `MAX_PARSE_DEPTH`) to run before parsing untrusted JSON. It compiles with `transport`, `worker-batch`, `rules` or `dlq`. Each pulls the internal `json-depth` feature, which is grippo's `json` scan.
- `rules` pulls `strmatch` and `expression`. Its regex crates come along even when no row uses the `regex` test. `cel` comes with `expression`.

Queues and sinks:

- `tiered-sink` pulls `transport`, `concurrency`, `tokio`, `tokio-util` (its shutdown token), `compression` for its spill codec and `io` for `write_durable`. It also pulls `libc` for `disk_aware`'s `statvfs`, `windows` for `GetDiskFreeSpaceExW` on Windows and the spill cache's crates (`futures-util`, `semver`, `parking_lot`) but not the `spool` feature. Its `snappy` codec needs `compression-snappy` as well: `TieredSink` keeps a separate cache and the standalone `Spool` type needs `spool`.
- `spool` and `tiered-sink` both compile `crates/scalo/src/sub/yaque`, the queue copied from yaque, whose version `crates/scalo/src/sub/yaque/mod.rs` records. It pulls `futures-util` for the in-process wake, `parking_lot` and `tracing`. No file watcher and no process table: the OS holds the queue's locks.
- `spool` pulls `compression` for its zstd codec, `io` for `write_durable` (the queue's saved position and format stamp), `concurrency` for its timed sync, `semver` to check a queue's version file and `tokio`. `Spool::open` opens the queue on tokio's blocking pool and needs a tokio runtime.
- With `memory`, `Spool::with_memory_guard` and `TieredSink::with_memory_guard` reserve each record before the read that loads it.
- `dlq` needs `concurrency` (for the `BackgroundSink` actor that drains queued entries). `metrics`, `worker-pool`, `tiered-sink` and `transport-kafka` pull it for their `PeriodicWorker` timers. It adds no crate any of them lacked.

## Service stack

`cli-service` and `top` add no transport. `expression` and `auth` bring in the CEL engine and the HTTP client.

- `cli-service` reaches across the stack -- `health + metrics + memory + scaling + shutdown + governor + lifecycle`. It pulls no transport. A control or admin service built on it compiles none. `ServiceRuntime::outbound_sink_stack` needs `sink-stack` declared. It does not pull `worker-pool` either. So rayon is compiled only by a service that asks for `worker-pool` or `worker-batch`.
- `top` pulls `cli-service` (and through that, the `ServiceApp` runtime), `ratatui`, `grippo/format-prometheus` and `grippo/strmatch`.
- `expression` pulls grippo's `expr-cel`, which brings the `cel` crate as its fallback engine. A transport filter needs it for Tier 2 or Tier 3 CEL (see [transport/filter-engine.md](transport/filter-engine.md)). `rules` pulls it for its CEL conditions.
- `auth` pulls `http` and turns on reqwest's `form` and `query` encoders. reqwest gates both behind features. A build with `http` alone has neither. `geoip-download` turns on `query` for the same reason.
