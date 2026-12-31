# Tracing

With `otel-tracing` on, which `metrics` turns on, `logger::setup_default()` and `run_app` export spans over OTLP to a collector on localhost. `otel_tracing` in the config sets the endpoint. The export needs a tokio runtime at setup.

- 5% of the traces the app starts are exported. `otel_tracing.sample_ratio` or `OTEL_TRACES_SAMPLER_ARG` changes that.
- `run_app` sends the last spans at exit. An app on `setup_default()` alone calls `otel_tracing::shutdown()` before `main` returns.

An app with a subscriber of its own builds the layer itself. `otel_tracing::build_tracer_layer(&cfg)?` builds an OpenTelemetry tracer with an
OTLP batch exporter and returns a `tracing-subscriber` layer with its
`SdkTracerProvider`. Add the layer to your
subscriber and `tracing::span!` / `#[instrument]` calls become OTel spans that
ship to a collector (Tempo, Jaeger, Honeycomb, Grafana Cloud) with no further
wiring.

It installs the resulting `SdkTracerProvider` as the **global** OTel tracer
provider. This matters: the transport propagation layer
([`transport::propagation`](../../crates/scalo/src/sub/transport/propagation.rs)) reads
`opentelemetry::Context::current()` to format outgoing `traceparent` headers.
Without a global provider there is no current context to read, and the
distributed trace breaks at every transport hop.

Four features cover OTel and trace propagation. Turning on `otel` alone doesn't give you W3C wire
propagation, and the metrics bridge is a different module from the tracing bridge.

---

## Feature breakdown

The table lists the four OTel features, what each provides and what to pair it with.

| Feature | Provides | Pair with |
| --- | --- | --- |
| `otel` | OTel SDK + OTLP exporter crates for other modules | umbrella, rarely useful alone |
| `otel-metrics` | `metrics`-crate bridge to OTel meters | [metrics.md](metrics.md) |
| `otel-tracing` | `tracing-opentelemetry` layer bridging spans to OTel spans | this doc |
| `transport-trace` | `traceparent` formatting + injection at transport boundaries | [../transport/README.md](../transport/README.md) |

Full distributed tracing needs `otel-tracing` **and** `transport-trace`: the first
turns internal spans into exportable OTel spans, the second writes the current
context as a `traceparent` header on outgoing Kafka / gRPC / HTTP. Inbound Kafka, HTTP and
gRPC record the header they receive as the span's `traceparent` field.

---

## Setup without scalo's logger

```rust
use scalo::otel_tracing::{OtelTracingConfig, build_tracer_layer};
use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

let cfg = OtelTracingConfig {
    service_name: "my-service".into(),
    endpoint: "http://otel-collector:4317".into(),
    ..Default::default()
};
let (otel_layer, provider) = build_tracer_layer(&cfg)?;

tracing_subscriber::registry()
    .with(tracing_subscriber::fmt::layer())   // stdout/stderr formatter
    .with(otel_layer)                          // OTLP export
    .init();

// On graceful shutdown -- flush the batch exporter or lose pending spans:
provider.shutdown()?;
```

Env-var overrides resolve at build time, so one config covers dev and prod:

| Var | Overrides |
| --- | --- |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `endpoint`, ahead of `OTEL_EXPORTER_OTLP_ENDPOINT` |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `endpoint` |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` | `protocol`, ahead of `OTEL_EXPORTER_OTLP_PROTOCOL` |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `protocol` (`grpc`, `http`, `http/protobuf`, `http/json`) |
| `OTEL_SERVICE_NAME` | `service_name` |
| `OTEL_TRACES_SAMPLER_ARG` | `sample_ratio` |

`run_app`'s logger setup wires all of this from the `otel_tracing` config section
when `otel-tracing` is enabled -- apps don't build the layer manually.

---

## Span flow

```rust
use tracing::{info_span, instrument, Instrument};

// Macro form -- span scope is the closure body
info_span!("process_batch", batch_size = items.len()).in_scope(|| {
    for item in items { process(item); }   // child spans nest automatically
});

// Attribute form -- span covers the whole fn
#[instrument(skip(payload), fields(payload_bytes = payload.len()))]
async fn handle(payload: Vec<u8>) -> Result<()> {
    fetch_metadata().await?;   // span context flows through
    Ok(())
}
```

`#[instrument]` and `.instrument(span)` are the only correct ways to attach a span
across `.await`. **Do not** hold `_guard = span.enter()` across `.await`:

```rust
// WRONG -- guard leaks into other tasks via the runtime's task-locals,
// span context attaches to whatever future the runtime polls next.
let _guard = span.enter();
fetch_data().await;

// RIGHT
let response = handle(req).instrument(span).await;
```

`clippy::await_holding_lock` checks lock guards only, so no lint catches this.

---

## W3C propagation

With `transport-trace`, `transport::propagation::current_traceparent()` returns the
current OTel context as a W3C `traceparent` header:

```text
00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
```

Transports inject it on outbound (Kafka headers, gRPC metadata, HTTP header).
Inbound Kafka, HTTP and gRPC validate a received header and record it as the current
span's `traceparent` field, and Kafka reads the first message of a batch. They do not restore the OTel context from it, so an
inbound span doesn't join the upstream trace. The injection lives in each
transport backend -- no per-app wiring.

`current_traceparent()` is gated behind `transport-trace`, **not** `otel`. Without
`transport-trace` it doesn't compile and transports silently skip propagation.

---

## Exporter

OTLP gRPC over `tonic` by default, OTLP HTTP/protobuf optional. The endpoint is `http://localhost` by default. An `http://` endpoint naming no port takes 4317, or 4318 once `protocol: Http` in config (the variants are `Grpc` and `Http`) or `OTEL_EXPORTER_OTLP_PROTOCOL` picks HTTP. A named port, or `https://` naming none (443), is used as given. On the `http` protocol `endpoint` is a base URL, the
way the OTel spec defines `OTEL_EXPORTER_OTLP_ENDPOINT`, and `/v1/traces` is
appended to it. An endpoint that ends in `/v1/traces` is used as given.
An `https://` endpoint exports on scalo's client TLS from `otel_tracing.tls`, as
metrics do ([metrics.md](metrics.md#otel-mode)).
The batch processor coalesces spans every 5 seconds
(`batch_scheduled_delay_ms`) with a 2 048-span queue (`batch_max_queue_size`).
Tune both for high-volume services.

An exporter stays off and logs a warning when its endpoint is one of the app's own `ServiceApp::otlp_listeners`, so an app that receives OTLP doesn't take in its own telemetry.

The span resource has the replica's identity, the same as the metrics
resource: see [metrics.md](metrics.md#otel-units-and-resource).

If the collector is unreachable a backoff gate around the exporter suppresses
export attempts, doubling the wait after each failure with jitter, and warns once
per outage. Batches it suppresses are dropped, and so is anything past the full
queue, while the process keeps running. There is no retry of a failed batch and
no fallback metric. Treat the OTLP path as best-effort and rely on collector-side
monitoring for export loss.

### Masking

Every span is masked before it leaves the process, by the rules a JSON log line is masked by: field names, URL passwords, `key=value` pairs, secret rules and personal data ([masking.md](masking.md)). That covers the span's name, its error status, and the attributes of the span, its events and its links. A masked number becomes the mask text. The resource attributes aren't masked.

The scrub reads `logger.max_line_bytes` (16,000) of text in one span: its name and error status first, then its attributes, its events and its links. The string that passes the limit is cut as a [log line's](logging.md) is, or becomes `<elided>` when under 128 bytes are left. Later strings over 8 bytes become `<elided>`. JSON text past the limit is `<elided>`. A list with one string over the limit has every string `<elided>`. Attribute names aren't counted.

`logger.scrub` and `logger.hash_redaction` apply to spans too. An `except_fields` path is `span.<name>` for a span attribute and `fields.<name>` for an event attribute, as in a log line. A service that turns masking off in `LoggerOptions` sends its spans unmasked. `build_tracer_layer` always masks, with the default field names.

---

## API surface

- `OtelTracingConfig` has the fields `enabled`, `endpoint`, `protocol`, `service_name`, `sample_ratio`, `batch_scheduled_delay_ms`, `batch_max_queue_size`, `batch_max_export_batch_size`, `export_timeout_ms` and `tls`.
- `OtelTracingProtocol::{Grpc, Http}` is the OTLP transport choice.
- `build_tracer_layer(&cfg)` returns `(layer, provider)` and installs the provider as global.
- `provider.shutdown()` flushes and stops the batch exporter (call on graceful exit).
- `transport::propagation::current_traceparent()` (feature `transport-trace`) formats the current context for header injection.
- `transport::propagation::format_traceparent_raw(trace_id, span_id, flags)` builds a header from raw IDs (test / non-OTel use).
- `transport::propagation::is_valid_traceparent(value)` checks the structure of an incoming header.
- `transport::propagation::TRACEPARENT_HEADER` is the header name constant.

---

## Related

- [metrics.md](metrics.md) -- OTel-metrics is a separate bridge with its own config
- [logging.md](logging.md) -- `tracing::info!` inside a span attaches the log to the span
- [../transport/README.md](../transport/README.md) -- per-transport propagation
- [../auto-wiring.md](../auto-wiring.md), [../feature-flags.md](../feature-flags.md)
- Source: [`crates/scalo/src/sub/otel_tracing/mod.rs`](../../crates/scalo/src/sub/otel_tracing/mod.rs), [`crates/scalo/src/sub/transport/propagation.rs`](../../crates/scalo/src/sub/transport/propagation.rs)
