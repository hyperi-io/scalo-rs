# Metrics

`MetricsManager::new("loader")` installs one global `metrics` recorder that feeds Prometheus
and OpenTelemetry together. `start_server` serves `/metrics` to scrape, and the same series are
pushed over OTLP to a collector on localhost, or the one `OTEL_EXPORTER_OTLP_ENDPOINT` names. A `ServiceApp` reads the `metrics` config section as well. Any module then calls
`metrics::counter!` / `gauge!` / `histogram!` -- the macros are no-ops with no
recorder, so library code compiles without the metrics feature. A process keeps the
first recorder installed, so a second manager's metrics go under the first one's namespace.

Every counter / gauge / histogram built through `MetricsManager` pushes a
`MetricDescriptor` into a `MetricRegistry`, rendered as JSON at `/metrics/manifest`
and to `docs/metrics-manifest.json` via the `metrics-manifest` CLI subcommand.
That manifest is the only source of metric metadata for downstream tools (Grafana
provisioning, alert validators, the data-plane docs site), and [metrics-manifest.md](metrics-manifest.md) covers it. The transport series are in [transport-metrics.md](transport-metrics.md).

Process and container metrics (RSS, CPU, open descriptors, cgroup limits) refresh every `update_interval` via [sysinfo](https://crates.io/crates/sysinfo) while the `/metrics` server or OTLP push runs, and container metrics read cgroup v1 and v2 transparently. `update_interval` is 15 s, and `metrics.update_interval_secs` sets it from the cascade (0 does not parse). Each refresh reads this process's CPU time and memory alone.

`metrics.idle_timeout_secs` drops a counter or histogram from `/metrics` once it has gone that many seconds without an update, so series for a renamed or removed component don't pile up across config reloads. Unset (the default), nothing expires, and 0 does not parse. Gauges never expire, because build info and config values are set once at startup. The check runs on each render, so a series leaves on the first scrape after the timeout. A dropped series comes back from zero on its next write, through `counter!` or through a `Counter` or `Histogram` handle held across the expiry. With the timeout on, those handles look their series up on each write, which costs one registry lookup per write.

The table lists the gauges the refresh sets and where each is read.

| Gauge | Unit | Where |
| --- | --- | --- |
| `process_cpu_seconds_total` | `s` | everywhere sysinfo reads the process |
| `process_resident_memory_bytes` | `By` | everywhere sysinfo reads the process |
| `process_virtual_memory_bytes` | `By` | everywhere sysinfo reads the process |
| `process_start_time_seconds` | `s` | everywhere sysinfo reads the process |
| `process_open_fds` | `{count}` | Linux |
| `process_max_fds` | `{count}` | Linux, when the soft limit is a number |
| `process_open_handles` | `{count}` | Windows |
| `container_memory_limit_bytes` | `By` | Linux, cgroup v1 or v2 |
| `container_memory_usage_bytes` | `By` | Linux, cgroup v1 or v2 |
| `container_cpu_limit_cores` | none | Linux, cgroup v1 or v2 |

---

## Feature tiers

The table lists the three tiers and what each adds.

| Feature | Adds | Use |
| --- | --- | --- |
| `metrics-core` | scalo's dependency on the `metrics` crate | The base the tiers below build on |
| `metrics-process` | `metrics-core` + sysinfo | The shared base of `metrics` and `otel-metrics` |
| `metrics` | `metrics-process` + Prometheus + OTLP push and spans | Services |

- `metrics-core` is scalo's own dependency on the `metrics` crate. It has no `MetricsManager` or `MetricRegistry`: the `scalo::metrics` module needs `metrics` or `otel-metrics`.
- `metrics-process` exposes no API on its own.
- `metrics` adds the Prometheus exporter, the `/metrics` server, and OTLP metric push and span export.

scalo gates most of the series it emits itself, the tiered sink's, the transports' and the spool's among them, on the `metrics` feature. A build where nothing enables `metrics` compiles them out, `otel-metrics` on its own included. A few are compiled in under `metrics-core` alone and go to a recorder the app installs: the syslog transport's (bar `header_not_printable_ascii`), `tls_*`, `dlq_dropped_total`, `http_server_connections_closed_total`, `transport_filtered_total`, gRPC's `transport_connections_closed_total` and `wasm_*`. `pod_eviction_received_total` is compiled in under `metrics` or `otel-metrics`. Cargo unifies features across the build, so a library that depends on scalo without `metrics` still gets them once the service binary enables it.

A library crate that records its own series depends on the `metrics` crate directly, on the semver-compatible release scalo depends on so both share one global recorder, and leaves scalo's metrics feature to the service binary. `metrics-core` on its own gives it no macros: scalo's re-exports of the crate come with `metrics` or `otel-metrics`.

---

## Setup

```rust
use scalo::metrics::MetricsManager;

let mut mgr = MetricsManager::new("loader");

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
`loader_foo`. The `metrics::counter!` / `gauge!` / `histogram!` macros take the bare name too: the recorder prefixes every key, so `counter!("loader_foo")` records as `loader_loader_foo`. Use `*_with_labels` so the label keys and group land in the
manifest (nearly always: unlabelled metrics are rare in data-plane pipelines). One with label keys serves nothing until something is recorded.

Single-binary services use `ServiceRuntime` from `cli`, which constructs the manager, attaches its `ScalingPressure` so `/scaling/pressure` serves it, and starts the listener with `start_server`. The app sets its own readiness callback. `/memory/pressure` is served by `start_server_with_routes` only, so a service on `ServiceRuntime` does not answer it. See [../runtime/service-runtime.md](../runtime/service-runtime.md).

---

## Endpoints

The table lists each path the server answers and what it returns.

| Path | Body |
| --- | --- |
| `/metrics` | Prometheus text |
| `/metrics/manifest` | JSON catalogue |
| `/livez` | `{"status":"alive"}` -- process alive |
| `/readyz` | 200 once the service is ready, else 503 |
| `/scaling/pressure` | Float `0.00-100.00` |
| `/memory/pressure` | JSON ratio + bytes |

- `/readyz` returns 200 if the service has started and the readiness callback + [`HealthRegistry`](health.md) both pass.
- `/scaling/pressure` needs feature `scaling` + `set_scaling_pressure`.
- `/memory/pressure` needs feature `memory` + `set_memory_guard`, and `start_server_with_routes` only.

`/metrics/manifest` is matched before `/metrics` in the prefix-match handler --
don't reorder.

A `MetricsManager` drains recorded histogram samples into their series every 5 s and frees the drained blocks, with or without a listener. A service that only pushes OTLP doesn't hold every sample it ever recorded. The drain needs a Tokio runtime, so a manager built outside one starts it with its listener.

`start_server` serves at most 64 connections at once and closes one past that unanswered, counted in `metrics_server_connections_refused_total`. Each gets 5 s to send a request line of at most 8 KiB, and the server gives itself 10 s to write the response, so a client that stops reading releases its socket and the rendered body.

---

## OTel mode

With `otel-metrics`, `MetricsManager` installs an OTel SDK meter provider and
pushes via OTLP. With **both** `metrics` and `otel-metrics`, a `metrics-util`
`FanoutBuilder` composes the two recorders so every macro records to both --
`/metrics` for scrape, OTLP for push. Call `mgr.shutdown_otel()` before exit to
flush the batch exporter, or lose the last interval's data. See
[`OtelMetricsConfig`](../../crates/scalo/src/sub/metrics/otel_types.rs) for endpoint / protocol /
batching config.

The endpoint (`OTEL_EXPORTER_OTLP_METRICS_ENDPOINT`, then `OTEL_EXPORTER_OTLP_ENDPOINT`, then `metrics.otel.endpoint`) is `http://localhost` by default. `http://` naming no port takes 4317 under `grpc` and 4318 under `http`, `https://` naming none keeps 443, and a named port is used as given. On `http`, `/v1/metrics` is appended unless the endpoint ends in it.

An exporter stays off and logs a warning when its endpoint is one of the app's own `ServiceApp::otlp_listeners`, so an app that receives OTLP doesn't take in its own telemetry. A push with `metrics.otel.via_transport` is checked by the address the transport dials. Through a proxy there is no check, so point `transport.otlp.endpoint` away from the app's own listener.

An `https://` endpoint exports on scalo's client TLS, from the `metrics.otel.tls` section every scalo client reads, or its defaults when there is none, so a collector on a private CA needs only `trust` and `ca_paths` ([../api/tls.md](../api/tls.md)). A `tls` section beside an `http://` endpoint fails the exporter's build, and `server_name` is taken under `grpc` only. An `http://` endpoint exports in plaintext. TLS needs scalo's `tls` feature: without it a `tls` section fails the load and an `https://` endpoint fails the exporter's build.

`metrics.otel.via_transport: true` pushes through the OTLP transport `transport.otlp` configures, and `MetricsManager::with_otlp_transport(config, transport)` through the app's own. Its TLS, proxy, `connect_to`, headers and `timeout_ms` replace `endpoint`, `protocol`, `headers`, `tls` and `export_timeout_secs`. Without the `transport-otlp` feature the key leaves push off ([../transport/otlp.md](../transport/otlp.md#metrics)).

Push needs no `/metrics` server: the manager refreshes the process and container gauges every `update_interval` while either runs. Dropping the manager stops the refresh.

---

## OTel units and resource

The export side of OTel mode: how names, units and the replica identity reach the collector.

Each metric name exports as one OTel metric, with one stream per label set, however often a macro registers it. scalo keeps one handle per key and gives every instrument of a name the unit and description of its first `describe_*`, because OTel splits instruments that differ in either. A describe after the name's first use is ignored. A gauge's increments, decrements and sets run one at a time, so the value it exports is its running value.

Units export as the UCUM codes the semantic conventions use: `Bytes` as `By`, `Seconds` as `s`, `Microseconds` as `us`, and `Count` as `{count}`. A metric with no unit exports none, because `1` marks a ratio and Prometheus would name such a gauge `<name>_ratio`. With no facade unit, a description opening with an annotation such as `{packet}` exports that as the unit. A gauge exports as a gauge, so an up-down counter such as `system.memory.usage` does too. `Counter::absolute` exports the value set.

The OTLP resource names the replica, so each pod of a service writes its own series. `service.instance.id` comes from the first of `OTEL_RESOURCE_ATTRIBUTES`, `POD_NAME`, `HOSTNAME` (the pod name in Kubernetes) and an id generated once per process. `k8s.pod.name` is added from `POD_NAME`, or from `HOSTNAME` when running in Kubernetes. `service.version` (from `SERVICE_VERSION`) and `host.*` and `os.type` are added. A key `OTEL_RESOURCE_ATTRIBUTES` sets is never overwritten, and `metrics.otel.resource_attributes` wins over all of them. Spans and the OTLP transport carry the same identity.

---

## API surface

The table lists the public items of the metrics module, with the detail behind the long ones after it.

<details>
<summary>Metrics API table</summary>

| Item | Purpose |
| --- | --- |
| `MetricsManager::new(namespace)` | Construct + install recorder |
| `MetricsManager::with_config(MetricsConfig)` | Custom namespace, intervals, OTel config |
| `MetricsManager::with_otlp_transport(config, transport)` | OTLP push through the app's OTLP transport |
| `counter` / `gauge` / `histogram` | Construct + auto-register |
| `counter_with_labels` / `gauge_with_labels` | Same, with manifest label keys + group |
| `histogram_with_labels` | Same, plus the bucket spec |
| `histogram_with_buckets` | Custom bucket spec (captured in manifest) |
| `set_readiness_check(fn)` | Wire the `/readyz` gate |
| `set_scaling_pressure` / `set_memory_guard` | Add `/scaling/pressure` / `/memory/pressure` |
| `set_build_info` / `set_use_cases` / `set_dashboard_hint` | Manifest metadata |
| `registry() -> MetricRegistry` | Cloneable handle for custom routers |
| `render_handle() -> Option<RenderHandle>` | Cloneable Prometheus text renderer |
| `start_server(addr)` | Built-in router |
| `start_server_with_routes(addr, extra)` | Built-in router plus service routes |
| `shutdown_otel()` | Flush OTLP push |
| `ServiceMetrics::register(&mgr)` | Canonical data-plane metric set |
| `groups::UsageMetrics::record(&self, org, bytes)` | `usage_ingested_bytes_total{org_id}` |
| `latency_buckets()` / `size_buckets()` | Standard histogram bucket presets |
| `Counter`, `Gauge`, `Histogram`, `counter!` and the rest | Re-exported from the `metrics` crate |

</details>

### Constructors and metadata

- `with_otlp_transport` takes `MetricsConfig` and `Arc<OtlpTransport>`. It needs features `otel-metrics` and `transport-otlp`.
- The `*_with_labels` constructors take `name`, `description`, `labels` and `group`, and `histogram_with_labels` also takes `buckets: Option<&[f64]>`.
- `set_scaling_pressure` takes `Arc<ScalingPressure>` and `set_memory_guard` takes `Arc<MemoryGuard>`.

### Registry, server and the rest

- `registry()` is for embedding `/metrics/manifest` in custom routers, and `render_handle()` is for axum routes.
- `start_server_with_routes` merges the service routes and needs features `metrics` and `http-server`.
- `shutdown_otel()` also stops the gauge refresh when no server runs.
- `ServiceMetrics::register(&mgr)` needs feature `metrics` or `otel-metrics`.
- `groups::UsageMetrics::record` writes once per org per settled batch (feature `service-metrics`, group `usage`).
- The re-exports are what an app and its tests name from the `metrics` crate, so an app needs no `metrics` dependency:
  - handles and keys: `Counter`, `Gauge`, `Histogram`, `Key`, `KeyName`, `Label`, `SharedString`, `Unit`
  - macros: `counter!`, `gauge!`, `histogram!`, `describe_counter!`, `describe_gauge!`, `describe_histogram!`
  - a test's own recorder: `Recorder`, `Metadata`, `CounterFn`, `GaugeFn`, `HistogramFn`, `with_local_recorder`, `set_default_local_recorder`, `LocalRecorderGuard`

---

## Testing

The global recorder installs once per process. The first `MetricsManager` installs it, and every later one renders that installed recorder, which every metric in the process reaches, so two managers in one test process both render what was recorded. They share one namespace prefix, the first manager's. A recorder installed from outside scalo leaves a manager's `render()` empty, with a warning. scalo's own tests use the crate-private `new_for_test()`, which skips the install but keeps the registry, descriptor push and namespacing.

---

## Related

- [config.md](config.md) -- `MetricsConfig` sourced from the cascade
- [logging.md](logging.md) -- the sampled log and counter pair
- [health.md](health.md) -- the `HealthRegistry` that `/readyz` consults
- [tracing.md](tracing.md) -- OTel tracing, which is configured apart from OTel metrics
- [../runtime/service-runtime.md](../runtime/service-runtime.md) -- `ServiceRuntime` wiring the manager
- [../auto-wiring.md](../auto-wiring.md), [../feature-flags.md](../feature-flags.md)
- Source: [`crates/scalo/src/sub/metrics/mod.rs`](../../crates/scalo/src/sub/metrics/mod.rs), [`crates/scalo/src/sub/metrics/manifest.rs`](../../crates/scalo/src/sub/metrics/manifest.rs) and [`crates/scalo/src/sub/metrics/service.rs`](../../crates/scalo/src/sub/metrics/service.rs)
