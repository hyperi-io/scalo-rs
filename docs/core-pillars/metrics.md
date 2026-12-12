# Metrics

`MetricsManager::new("dfe_loader")` installs a global `metrics` recorder and builds a
Prometheus exporter, and its `start_server` serves `/metrics`. Any module then calls
`metrics::counter!` / `gauge!` / `histogram!` -- the macros are no-ops with no
recorder, so library code compiles without the metrics feature.

Every counter / gauge / histogram built through `MetricsManager` pushes a
`MetricDescriptor` into a `MetricRegistry`, rendered as JSON at `/metrics/manifest`
and to `docs/metrics-manifest.json` via the `metrics-manifest` CLI subcommand.
That manifest is the only source of metric metadata for downstream tools (Grafana
provisioning, alert validators, the data-plane docs site).

Process and container metrics (RSS, CPU, open descriptors, cgroup limits) refresh every `update_interval` via [sysinfo](https://crates.io/crates/sysinfo) while the `/metrics` server or OTLP push runs, and container metrics read cgroup v1 and v2 transparently. `update_interval` is 15 s, and `metrics.update_interval_secs` sets it from the cascade (0 does not parse). Each refresh reads this process's CPU time and memory alone.

`metrics.idle_timeout_secs` drops a counter or histogram from `/metrics` once it has gone that many seconds without an update, so series for a renamed or removed component don't pile up across config reloads. Unset (the default), nothing expires, and 0 does not parse. Gauges never expire, because build info and config values are set once at startup. The check runs on each render, so a series leaves on the first scrape after the timeout. A dropped series comes back from zero on its next write, through `counter!` or through a `Counter` or `Histogram` handle held across the expiry. With the timeout on, those handles look their series up on each write, which costs one registry lookup per write.

| Gauge | Unit | Where |
| --- | --- | --- |
| `process_cpu_seconds_total` | `s` | everywhere sysinfo reads the process |
| `process_resident_memory_bytes`, `process_virtual_memory_bytes` | `By` | everywhere sysinfo reads the process |
| `process_start_time_seconds` | `s` | everywhere |
| `process_open_fds` | `1` | Linux |
| `process_open_handles` | `1` | Windows |
| `container_memory_limit_bytes`, `container_memory_usage_bytes` | `By` | Linux, from cgroup v1 or v2 |
| `container_cpu_limit_cores` | `1` | Linux, from cgroup v1 or v2 |

---

## Feature tiers

| Feature | Adds | Use |
| --- | --- | --- |
| `metrics-core` | scalo's own dependency on the `metrics` crate. No `MetricsManager` or `MetricRegistry`: the `scalo::metrics` module needs `metrics` or `otel-metrics` | The base the tiers below build on |
| `metrics-process` | `metrics-core` + sysinfo. Exposes no API on its own | The shared base of `metrics` and `otel-metrics` |
| `metrics` | `metrics-process` + Prometheus exporter + `/metrics` server + OTLP metric push and span export | Services |

scalo gates the series it emits itself, the tiered sink's, the transports' and the spool's among them, on the `metrics` feature. A build where nothing enables `metrics` compiles them out, `otel-metrics` on its own included. The syslog transport's series are the exception: `metrics-core` alone sends them to a recorder the app installs. Cargo unifies features across the build, so a library that depends on scalo without `metrics` still gets them once the service binary enables it.

A library crate that records its own series depends on the `metrics` crate directly, on the semver-compatible release scalo depends on so both share one global recorder, and leaves scalo's metrics feature to the service binary. scalo does not re-export the `metrics` crate, so `metrics-core` gives a dependent crate no macros.

---

## Setup

```rust
use scalo::metrics::MetricsManager;

let mut mgr = MetricsManager::new("dfe_loader");

// Construct metrics -- each call also registers a descriptor
let flushed = mgr.counter("batches_flushed_total", "Batches flushed");
let lag = mgr.histogram("send_latency_seconds", "Send latency");

// Declare label keys + group at construction:
mgr.counter_with_labels("events_routed_total", "Events routed",
    &["route", "topic"], "routing");
// Apply label values at recording time, under the bare name:
scalo::metrics::counter!("events_routed_total",
    "route" => "default", "topic" => "events").increment(1);

mgr.start_server("0.0.0.0:9090").await?;
```

Names are namespace-prefixed automatically -- `counter("foo")` records as
`dfe_loader_foo`. The `metrics::counter!` / `gauge!` / `histogram!` macros take the bare name too: the recorder prefixes every key, so `counter!("dfe_loader_foo")` records as `dfe_loader_dfe_loader_foo`. Use `*_with_labels` so the label keys and group land in the
manifest (nearly always: unlabelled metrics are rare in data-plane pipelines).

Single-binary services use `ServiceRuntime` from `cli`, which constructs the manager, attaches its `ScalingPressure` so `/scaling/pressure` serves it, and starts the listener with `start_server`. The app sets its own readiness callback. `/memory/pressure` is served by `start_server_with_routes` only, so a service on `ServiceRuntime` does not answer it. See [../runtime/service-runtime.md](../runtime/service-runtime.md).

---

## The manifest

The registry tracks: name, type, description, unit, label keys, group, bucket
spec, use cases, dashboard hint, app version, git commit, registration timestamp.

`GET /metrics/manifest` returns the full catalogue:

```json
{
  "schema_version": 1,
  "app": "my-app",
  "namespace": "",
  "version": "x.y.z",
  "commit": "<git-sha>",
  "registered_at": "<rfc3339-timestamp>",
  "metrics": [
    {
      "name": "transport_sent_total",
      "type": "counter",
      "description": "Messages successfully sent to transport",
      "labels": ["transport", "path"],
      "group": "platform"
    }
  ]
}
```

`app` is the service name. `namespace` is the `metrics.namespace` prefix every
name has, empty (bare names) by default. A name is listed once, and the first
descriptor stands: the runtime describes its own metrics before the app does, so
an app describing a platform metric again cannot strip its labels, group, use
cases or dashboard hint. `registered_at` is when the running service's registry
was created.

The manifest holds the series scalo writes as well as the app's. `MetricsManager`
describes the process, container, TLS, governor, secrets, HTTP client, Kafka,
syslog, DLQ, worker pool and other library series when it is built, each under
the feature of the code that writes it, so a build lists what it can serve.
`src/metrics/catalogue.rs` has the entries. A test reads the source and fails on
a series scalo writes that no manifest describes, and on a described one nothing
writes.

Two CLI subcommands produce the same JSON without running the service, reading
`metrics.namespace` from the same config cascade the service loads.
`metrics-manifest` prints it to stdout, `generate-artefacts` writes
`metrics-manifest.json` into its output directory, and the two are
byte-identical. Neither stamps a time: `registered_at` is empty, so two runs
over the same build and config give the same bytes. `version` and `commit`
change with the build, and anything read from the cascade changes with the
config and environment the command runs under, so a dev box and CI can differ:

```bash
my-app metrics-manifest > docs/metrics-manifest.json
my-app generate-artefacts --output-dir docs/
```

Add metadata after registration:

```rust
// Bare names: the registry adds the namespace, and a prefixed name matches nothing.
mgr.set_use_cases("send_latency_seconds",
    &["SLO p99 < 500ms", "Page on sustained > 1s"]);
mgr.set_dashboard_hint("send_latency_seconds", "heatmap");
mgr.set_build_info(env!("CARGO_PKG_VERSION"), env!("GIT_COMMIT"));
```

`ServiceMetrics::register(&mgr)` describes the canonical data-plane metric set --
transport, pipeline, records, scaling, spool, security -- in one call so every
consumer service exports the same metrics with matching labels. The service runtime
and both manifest subcommands describe it for you, with app info (feature
`service-metrics`) and the worker pool and batch engine sets when those features are
compiled in, so a service's `register_metrics` override describes only its own.

`ServiceMetrics::register` describes the tiered sink's series when `tiered-sink` is compiled in, and the standalone spool's when `spool` is. The tiered sink's are listed in [../pipeline/tiered-sink.md](../pipeline/tiered-sink.md#metrics).

### Count each thing once

A name with no labels is one series, whichever handle writes it, so two call sites
for one event double the count:

| Series | Counted by | Not by |
| --- | --- | --- |
| `records_received_total` | `ServiceMetrics::records_received`, once per record | `AppMetrics::record_received`, or an `increment` on `AppMetrics::records_received`. That field is the same series, for an app that sets the total with `absolute` |
| `transport_*` for a scalo transport | the transport itself, under its own `transport` label | the matching `ServiceMetrics::transport_*` method |
| `transport_*` for a sink or source scalo does not provide | the `ServiceMetrics::transport_*` methods | -- |
| `transport_sent_*` for a record a `RoutedSender` sends | the transport it routes to, once the record has landed | the `RoutedSender`, which adds no series |
| `info` | the first `AppMetrics::new` on a `MetricsManager`, which in a service is the runtime's | a later `AppMetrics::new`, which leaves it alone |

A counter emitted both with and without labels is two series under one name, and a
`sum()` across labels adds them. Emit it one way.

---

## Transport throughput

The transport layer counts both events AND bytes, in both directions. All carry the `transport` label (backend kind: `kafka` / `grpc` / `http` / `file` / `pipe` / `syslog` / `otlp`), and the memory transport counts none. A record sent through a `RoutedSender` counts once, under the transport that sent it, and only once it has landed. Bytes are payload bytes, summed `payload.len()`.

| Metric | Direction | Meaning |
| --- | --- | --- |
| `transport_sent_total` | egress | events written to the wire |
| `transport_sent_bytes_total` | egress | raw bytes written to the wire |
| `transport_received_events_total` | ingress | events read off the wire |
| `transport_received_bytes_total` | ingress | raw bytes read off the wire |
| `transport_coalesced_calls_total` | egress | gRPC `RouteBatch` calls that joined `send_batch` blocks ([../transport/grpc.md](../transport/grpc.md)) |
| `transport_coalesced_blocks_total` | egress | `send_batch` blocks those calls carried. Over the calls, the blocks joined per call |
| `transport_coalesced_records_total` | egress | records those calls carried. Over the calls, the records per call |
| `transport_coalesced_timeouts_total` | egress | `send_batch` blocks answered `Backpressured` at `send_timeout_ms` before their joined call answered. A failed call counts once in `transport_backpressured_total` or `transport_send_errors_total`, however many blocks it carried |

Transport-level ingress counts raw wire receipt (post-filter, pre-decode) and is
distinct from the pipeline-level `records_received_total` (post-decode records).
scalo's transports record these series themselves, so an app using one does not
call the matching `ServiceMetrics::transport_*` method as well.
Graph volume with a rate query, e.g. egress bytes/sec by backend:

```promql
sum by (transport) (rate(transport_sent_bytes_total[1m]))
```

### Outages

A source or sink that goes away is waited out rather than ending the app, and these count what that cost:

| Metric | Labels | Meaning |
| --- | --- | --- |
| `transport_recv_errors_total` | `transport`, `class` | receive failures: `class="transient"` were retried, `class="missing_topic"` waited for a subscribed topic to appear, `class="refused"` waited while a broker refused the client's credentials or TLS setup, `class="permanent"` were returned. Kafka emits it |
| `transport_auth_refused_total` | `transport` | refusals of the client's credentials or TLS setup, one per reconnect librdkafka reports while refused: before any broker accepted them, or after a run of failures outlasted `auth_refusal_grace_secs`. Kafka emits it |
| `transport_refusal_rebuilds_total` | `transport` | rounds in which a refused transport rebuilt its clients to read a fixed CA bundle, certificate or password. Kafka emits it |
| `transport_proxy_refused_total` | `transport` | CONNECT requests the egress proxy refused, which hold the records as `Backpressured` and fail readiness until a send goes through. gRPC, HTTP, OTLP and syslog emit it |
| `transport_send_missing_topic_total` | `transport` | sends that found the destination topic missing and returned `Backpressured`, so the caller retried them. Kafka emits it |
| `transport_consumer_rebuilds_total` | `transport`, `protocol` | consumers replaced after librdkafka flagged them fatal or a broker refused them, by the group protocol the new client joins with. Kafka emits it |
| `transport_revoke_discarded_total` | `transport`, `stage` | records a revoke kept from a write, since the partition's next owner reads them again: `stage="receive"` for those `recv` left out, read before a revoke of their partition in the same poll, `stage="buffer"` for those a caller discarded from its own buffer and counted with `KafkaTransport::discarded_after_revoke`. Kafka emits it |
| `transport_commit_errors_total` | `transport` | source commits that failed after the block was delivered. The `BatchEngine` driver counts them and carries on |
| `transport_connections_closed_total` | `transport`, `reason` | connections a listener closed: `reason="ip_filter"` for a sender its IP filter does not take and `reason="over_limit"` past its connection cap, both as accepted, `reason="no_first_byte"` when nothing arrived within the first-byte timeout, `reason="idle"` after no frame for its idle timeout, `reason="frame_timeout"` when a frame begun did not end in time. The syslog receiver emits it, and the gRPC receiver emits `reason="over_limit"` past `max_connections` |
| `http_server_connections_closed_total` | `server`, `reason` | HTTP connections closed at accept: `reason="over_limit"` past the open-connection cap, `reason="handshakes_over_limit"` past the TLS handshake cap. `server` is `http` for `HttpServer`, `transport` for the HTTP transport receiver, `metrics` for the metrics server |
| `transport_dropped_total` | `transport`, `reason` | records received and dropped: `reason="queue_full"` for a datagram the full `recv` queue could not take, `reason="empty"` for an empty datagram, `reason="ip_filter"` for a datagram from a sender the IP filter does not take, `reason="kernel"` for datagrams the kernel dropped on a full socket buffer before any read, from `/proc/net/udp` every 10 s on Linux. The syslog receiver emits it, and Kafka emits `reason="headers_over_cap"`, one count per record header left off past 64 headers or 64 KiB, sent or received, and `reason="header_key_not_utf8"` for a received header whose key is not UTF-8. The record itself goes on |
| `pipeline_retries_total` | `stage` | `BatchEngine` run-loop steps retried after a transient failure, `stage` being `recv`, `sink`, or `dlq` for the pipeline's DLQ writes |
| `transport_redelivered_total` | `transport`, `reason` | sends retried after an outcome the receiver may still deliver, so possible duplicates: `reason="hold_expired"` when a held response ran out of budget, `reason="deadline"` when the send's deadline passed. gRPC emits it |

A rising `transport_recv_errors_total{class="transient"}` or `pipeline_retries_total` with flat throughput is an outage being ridden out. Behaviour per backend: [../transport/backends.md](../transport/backends.md).

### Acknowledgements

What a source holds until delivery, and the guarantee the pipeline gives ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md)):

| Metric | Labels | Meaning |
| --- | --- | --- |
| `pipeline_delivery_guarantee` | `guarantee`, `reason`, optional `listener` | 1 for the guarantee the pipeline gives: `at_least_once`, `at_least_once_local` or `best_effort`, and why. `listener` names the listener when an app publishes one series per listener: a pipeline built with `.listener(name)`, or `EffectiveGuarantee::publish_for` |
| `pipeline_dead_letters_dropped_total` | `reason` | dead letters dropped with nowhere to go: the pipeline has no DLQ or a disabled one, a gRPC `send_batch` left a record over its size ceiling out of a block, or an app dropped a record a downstream peer refused for good. `reason` is `too_large`, `outbound_filter`, `dead_letter` for one an inbound filter or `process` produced, or `rejected` (`transport::DEAD_LETTER_REJECTED`) for one a downstream peer refused for good, such as a Vector-compat source answering `DataLoss`, `InvalidArgument` or `OutOfRange` |
| `batch_engine_messages_received_total` / `_parsed_total` / `_filtered_total` | none | records a `BatchEngine` took in, parsed, and dropped at a pre-route filter, counted once per chunk. The raw path parses nothing and leaves `_parsed_total` alone |
| `batch_engine_max_chunk_size` | none | gauge, the configured `batch_processing.max_chunk_size` |
| `engine_filter_dlq_discarded_total` | none | dead letters a `BatchEngine` run loop discarded under `FilterDlqPolicy::DiscardWithMetric` |
| `tiered_sink_dead_letters_total` | `reason`, `outcome` | records a tiered sink's drain or full spool could not deliver: `outcome="dlq"` once its DLQ confirmed one, `dropped` otherwise. See [tiered-sink.md](../pipeline/tiered-sink.md#metrics) |
| `tiered_sink_drain_held` | none | gauge, `1` while a tiered sink's drain holds at a spilled entry it cannot read. See [tiered-sink.md](../pipeline/tiered-sink.md#changing-the-codec) |
| `spool_damaged_entries_total` | `store` | spooled records dropped because they failed their CRC. See [spool.md](../pipeline/spool.md#damaged-records) |
| `spool_oldest_age_seconds` | `store` | gauge, age of the oldest record a tiered sink's spill holds, `0` with none |
| `transport_message_too_large_total` | `transport` | records over a sender's size ceiling. gRPC counts a record over `max_message_size` that `send` rejects before sending or the receiver rejects with `OutOfRange`, and one `send_batch` leaves out of a block, which answers the block `FilteredDlq` and counts in `pipeline_dead_letters_dropped_total{reason="too_large"}`. Kafka counts a record librdkafka rejects as over `message.max.bytes`. Syslog counts a message over `max_message_bytes` on TCP, TLS or RELP, and the syslog receiver a TCP or TLS message over `listen.max_message_bytes`, which it skips. A `send` of such a record answers `FilteredDlq` |
| `transport_truncated_total` | `transport` | messages cut to a sender's size ceiling and sent. Syslog over UDP counts a message over `max_message_bytes` |
| `transport_ack_held` / `transport_ack_held_bytes` | `transport` | records and payload bytes whose acknowledgement is held |
| `transport_ack_withheld` | `transport` | Kafka offsets released `Errored` and still held. Each pins its partition's commit until a restart or a revoke, so alert on it staying above 0 |
| `transport_ack_released_total` | `transport`, `outcome` | releases, by merged status: records for Kafka, requests for gRPC and `Tickets` |
| `transport_ack_latency_seconds` | `transport`, `outcome` | receipt to release |
| `transport_ack_refused_total` | `transport`, `reason` | requests refused before their acknowledgement was held |
| `transport_redelivered_total` | `transport`, `reason` | sends retried after the receiver may have taken them |

Kafka emits the `transport_ack_*` series once armed. An armed gRPC server emits them with `transport="grpc"`, one count per request, from admission to answer. Its outcomes and refusal reasons are in [../transport/backends.md](../transport/backends.md#held-responses). `Tickets` emits them for an app's own listener, under the name it was given.

---

## Endpoints

| Path | Body |
| --- | --- |
| `/metrics` | Prometheus text |
| `/metrics/manifest` | JSON catalogue |
| `/livez` | `{"status":"alive"}` -- process alive |
| `/readyz` | 200 if the service has started and the readiness callback + [`HealthRegistry`](health.md) both pass, else 503 |
| `/scaling/pressure` | Float `0.00-100.00` (feature `scaling` + `set_scaling_pressure`) |
| `/memory/pressure` | JSON ratio + bytes (feature `memory` + `set_memory_guard`, `start_server_with_routes` only) |

`/metrics/manifest` is matched before `/metrics` in the prefix-match handler --
don't reorder.

The listener drains recorded histogram samples into their series every 5 s, scrape or no scrape, and frees the drained blocks, so a service nobody scrapes does not hold every sample it ever recorded.

`start_server` serves at most 64 connections at once and closes one past that unanswered, counted in `metrics_server_connections_refused_total`. Each gets 5 s to send a request line of at most 8 KiB, and the server gives itself 10 s to write the response, so a client that stops reading releases its socket and the rendered body.

---

## OTel mode

With `otel-metrics`, `MetricsManager` installs an OTel SDK meter provider and
pushes via OTLP. With **both** `metrics` and `otel-metrics`, a `metrics-util`
`FanoutBuilder` composes the two recorders so every macro records to both --
`/metrics` for scrape, OTLP for push. Call `mgr.shutdown_otel()` before exit to
flush the batch exporter, or lose the last interval's data. See
[`OtelMetricsConfig`](../../src/metrics/otel_types.rs) for endpoint / protocol /
batching config.

The endpoint (`metrics.otel.endpoint`, or `OTEL_EXPORTER_OTLP_ENDPOINT`) is `http://localhost` by default. `http://` naming no port takes 4317 under `grpc` and 4318 under `http`, `https://` naming none keeps 443, and a named port is used as given. On `http`, `/v1/metrics` is appended unless the endpoint ends in it.

An `https://` endpoint exports on scalo's client TLS, from the `metrics.otel.tls` section every scalo client reads, or its defaults when there is none, so a collector on a private CA needs only `trust` and `ca_paths` ([../api/tls.md](../api/tls.md)). A `tls` section beside an `http://` endpoint fails the exporter's build, and `server_name` is taken under `grpc` only. An `http://` endpoint exports in plaintext. TLS needs scalo's `tls` feature: without it a `tls` section fails the load and an `https://` endpoint fails the exporter's build.

`metrics.otel.via_transport: true` pushes through the OTLP transport `transport.otlp` configures, and `MetricsManager::with_otlp_transport(config, transport)` through the app's own. Its TLS, proxy, `connect_to`, headers and `timeout_ms` replace `endpoint`, `protocol`, `headers`, `tls` and `export_timeout_secs`. Without the `transport-otlp` feature the key leaves push off ([../transport/otlp.md](../transport/otlp.md#metrics)).

Push needs no `/metrics` server: the manager refreshes the process and container gauges every `update_interval` while either runs. Dropping the manager stops the refresh.

Each metric name exports as one OTel metric, with one stream per label set, however often a macro registers it. scalo keeps one handle per key and gives every instrument of a name the unit and description of its first `describe_*`, because OTel splits instruments that differ in either. A describe after the name's first use is ignored. A gauge's increments, decrements and sets run one at a time, so the value it exports is its running value.

Units export as the UCUM codes the semantic conventions use: `Bytes` as `By`, `Seconds` as `s`, `Microseconds` as `us`, and `Count` or no unit as `1`. With no facade unit, a description opening with an annotation such as `{packet}` exports that as the unit. A gauge exports as a gauge, so an up-down counter such as `system.memory.usage` does too. `Counter::absolute` exports the value set.

The OTLP resource names the replica, so each pod of a service writes its own series. `service.instance.id` comes from the first of `OTEL_RESOURCE_ATTRIBUTES`, `POD_NAME`, `HOSTNAME` (the pod name in Kubernetes) and an id generated once per process. `k8s.pod.name` is added from `POD_NAME`, or from `HOSTNAME` when running in Kubernetes. `service.version` (from `SERVICE_VERSION`) and `host.*` and `os.type` are added. A key `OTEL_RESOURCE_ATTRIBUTES` sets is never overwritten, and `metrics.otel.resource_attributes` wins over all of them. Spans and the OTLP transport carry the same identity.

---

## API surface

| Item | Purpose |
| --- | --- |
| `MetricsManager::new(namespace)` | Construct + install recorder |
| `MetricsManager::with_config(MetricsConfig)` | Custom namespace, intervals, OTel config |
| `MetricsManager::with_otlp_transport(MetricsConfig, Arc<OtlpTransport>)` | OTLP push through the app's OTLP transport (feature `transport-otlp`) |
| `MetricsManager::new_for_test(namespace)` *(crate-private, scalo's own tests)* | No global install -- safe for parallel tests |
| `counter` / `gauge` / `histogram` | Construct + auto-register |
| `*_with_labels(name, desc, labels, group)` | Same, with manifest label keys + group |
| `histogram_with_buckets` | Custom bucket spec (captured in manifest) |
| `set_readiness_check(fn)` | Wire the `/readyz` gate |
| `set_scaling_pressure(Arc<ScalingPressure>)` / `set_memory_guard(Arc<MemoryGuard>)` | Add `/scaling/pressure` / `/memory/pressure` |
| `set_build_info` / `set_use_cases` / `set_dashboard_hint` | Manifest metadata |
| `registry() -> MetricRegistry` | Cloneable handle for embedding `/metrics/manifest` in custom routers |
| `render_handle() -> Option<RenderHandle>` | Cloneable Prometheus text renderer for axum routes |
| `start_server(addr)` / `start_server_with_routes(addr, extra)` | Built-in router / merge service routes |
| `shutdown_otel()` | Flush OTLP push, and stop the gauge refresh when no server runs |
| `ServiceMetrics::register(&mgr)` | Canonical data-plane metric set (feature `metrics` or `otel-metrics`) |
| `groups::UsageMetrics::record(org, bytes)` | `usage_ingested_bytes_total{org_id}`, once per org per settled batch (feature `service-metrics`, group `usage`) |
| `latency_buckets()` / `size_buckets()` | Standard histogram bucket presets |
| `Counter`, `Gauge`, `Histogram`, `Key`, `Label`, `SharedString`, `Unit`, `counter!`, `gauge!`, `histogram!` | Re-exported from the `metrics` crate, so an app needs no `metrics` dependency |

---

## Testing

The global recorder installs once per process. The first `MetricsManager` installs it, and every later one renders that installed recorder, which every metric in the process reaches, so two managers in one test process both render what was recorded. They share one namespace prefix, the first manager's. A recorder installed from outside scalo leaves a manager's `render()` empty, with a warning. scalo's own tests use the crate-private `new_for_test()`, which skips the install but keeps the registry, descriptor push and namespacing.

---

## Related

- [config.md](config.md) -- `MetricsConfig` sources from the cascade
- [logging.md](logging.md) -- sampled log + counter is the standard pair
- [health.md](health.md) -- `/readyz` consults `HealthRegistry`
- [tracing.md](tracing.md) -- OTel-metrics is configured separately from OTel-tracing
- [../runtime/service-runtime.md](../runtime/service-runtime.md) -- `ServiceRuntime` wires the manager
- [../auto-wiring.md](../auto-wiring.md), [../feature-flags.md](../feature-flags.md)
- Source: [`src/metrics/mod.rs`](../../src/metrics/mod.rs), [`src/metrics/manifest.rs`](../../src/metrics/manifest.rs), [`src/metrics/service.rs`](../../src/metrics/service.rs)
