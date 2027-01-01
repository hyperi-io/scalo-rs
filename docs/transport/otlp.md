# OTLP -- log records and metrics to a collector

`transport-otlp` sends records to an OpenTelemetry collector as OTLP log records, over gRPC (`LogsService/Export`) or HTTP/protobuf (`POST /v1/logs`). A `listen` section receives OTLP as well: see [otlp-receiving.md](otlp-receiving.md). A block goes out as one export request, or several when it is over the collector's [size limit](#size). `Ok` means the collector answered that it took every record sent, or, without `stored_count`, gave an HTTP 2xx whose body is [too long or isn't an OTLP answer](#collector-answers). Its delivery guarantee is `Acknowledged`. A record an outbound `drop` filter matches is never sent. The same transport carries metrics on the same connection ([Metrics](#metrics)). The protobuf types come from `opentelemetry-proto`, so it needs no `protoc` to build.

```yaml
transport:
  output:
    type: otlp
    otlp:
      endpoint: "https://collector:4317"
      protocol: grpc              # or http
      headers:
        x-tenant: blue
      header_files:               # values read from files
        authorization: {path: /run/secrets/token, prefix: "Bearer "}
      reload_interval_secs: 30    # 0 reads the files again only when they are turned down
      # stored_count:             # for a receiver that answers with its count, see A counted answer
      #   sent_header: x-records-sent
      #   stored_header: x-records-stored
      timeout_ms: 10000
      compression: {codec: gzip}  # default none. No level
      max_retry_delay_ms: 300000
      service_name: my-app
      resource_attributes:
        deployment.environment.name: prod
      tls:
        profile: cnsa2            # cnsa2 (default) or cnsa2-strict
        trust: bundle             # native (default), platform or bundle
        ca_paths: [/etc/tls/ca.pem]
        client_cert_path: /etc/tls/client.pem
        client_key_path: /etc/tls/client.key
      proxy: system               # none (default), system or a proxy URL
      # connect_to: 10.0.0.5:4317 # unset by default. Not with a proxy
```

## Settings

- Endpoint: a base URL, `http://localhost` by default. Its port follows four rules:
  - an `http://` endpoint naming no port, the default included, takes 4317 under `grpc` and 4318 under `http`
  - an `https://` endpoint naming no port keeps 443, where hosted collectors behind a TLS gateway listen
  - a named port is used as given, so `http://localhost:4317` under `http` stays on 4317
  - under `http`, `/v1/logs` and `/v1/metrics` are appended, and an endpoint ending in either is read as the base before it, so `https://collector:4318/v1/logs` sends metrics to `https://collector:4318/v1/metrics`
- TLS: an `https://` endpoint with no `tls` section takes the defaults (`cnsa2`, the OS root store), and a `tls` section beside an `http://` endpoint is rejected at build. The section is the `ClientTlsConfig` every transport reads ([../api/tls.md](../api/tls.md#client-trust)), and both protocols take every key, but `server_name` under `grpc` only: under `http` the endpoint's host is the name checked.
- Headers: gRPC metadata or HTTP headers on every request, commonly an API key. They are never logged or serialised back out, and a name or value the protocol can't carry fails the build, naming the header and not its value.
- Header files: `header_files` takes a header's value from a file, trimmed, after an optional `prefix`. A header in both maps, whatever its case, or an empty or unreadable file, fails the build. `OtlpTransport::builder(&config).header_reader(read)` reads them with the app's own function, for a check on who may read the file or text that isn't UTF-8.
- Rotation: a send reads the token and TLS files again every `reload_interval_secs` (default 30) and rebuilds the client when one changed. It also reads them when the collector turns the credential down, and a changed file makes that send `Backpressured`, so it goes again on the new one. A changed file no client can be built from is logged once for each change or new reason, the last client stays in use, and each check tries again. A gRPC collector that turns a client certificate away ends the connection without saying why, so a rotated certificate needs an interval above 0.
- Resolver: `OtlpTransport::builder(&config).resolver(..)` dials where a `ConnectResolver` says, over a connection for each export, as the HTTP and gRPC transports do. It is rejected beside a `proxy` or `connect_to`.
- Deadline: `timeout_ms` (default 10 s, 0 rejected) bounds each request, connect and TLS handshake included. A block sent in halves has that long for each. `send_batch_by` answers by its deadline when that comes first. Either one running out is `Backpressured`: the records may have arrived, so the retry can duplicate them. gRPC sends the limit as `grpc-timeout` too.
- Proxy: `proxy` is `none`, `system` or an `http://` proxy URL, as for the HTTP transport ([http.md](http.md#proxy-redirects-and-logs)). gRPC and an `https` collector go through an HTTP CONNECT tunnel. A rejected CONNECT is `Backpressured`, so the records are held and sent again. It is counted in `transport_proxy_refused_total`, logged once per run with the proxy's status and the collector's port, and fails `is_healthy()` and the `transport:otlp` health check until the collector answers an export. A sender with `stored_count` stays healthy, so alert on `link_fault()` or the counter there.
- Connect-to: `connect_to` is an IP address, or `IP:port` (`[v6]:port`), dialled in place of the endpoint's host and port. TLS still checks the endpoint's host name, and requests carry the endpoint's host and port as `Host` (HTTP) or `:authority` (gRPC). The endpoint must name its host, and `connect_to` beside a `proxy` is rejected at build, since the proxy looks the name up itself. Only the OTLP transport takes it.
- Redirects: not followed.
- Filters: `filters_out` runs on each payload before the request is built. A `dlq` match makes the block's result `FilteredDlq`, and `dead_letter_reason` names the record.

## Records

Each part of a record goes into the OTLP log record like this:

- The payload becomes `body`: a string when it is UTF-8, bytes otherwise.
- The `time_unix_nano` header becomes `time_unix_nano`, decimal nanoseconds since the epoch.
- The `trace_id` and `span_id` headers become those fields, from 32 and 16 hex digits. So a record an `OtlpReceiver` took keeps its ids when it is sent on.
- `metadata.timestamp_ms` becomes `time_unix_nano` when there is no `time_unix_nano` header, and 0 (unknown) when unset. `observed_time_unix_nano` is the send time.
- The `severity` header becomes `severity_text` as given, and `severity_number`: trace 1, debug 5, info 9, notice 10, warn 13, error 17, crit 18, alert 19, fatal or emerg 21, or a number from 1 to 24 as given. A `severity_number` header, 1 to 24, wins over the text's number.
- Every other header becomes an attribute, a string when it is UTF-8, bytes otherwise. So does one of the five above whose value can't be read, and every later header of that name.
- `key`, and `send`'s destination, are not sent.

The header names are `TIME_UNIX_NANO_HEADER`, `SEVERITY_HEADER`, `SEVERITY_NUMBER_HEADER`, `TRACE_ID_HEADER` and `SPAN_ID_HEADER` in `scalo::transport::otlp`, the first also as `scalo::transport::TIME_UNIX_NANO_HEADER`. A source with the time in nanoseconds sets the header, and the syslog sender reads it too ([syslog.md](syslog.md#messages)). The millisecond timestamp stays for every other transport.

The resource carries `service.name` (`service_name`, else `OTEL_SERVICE_NAME`, else `unknown_service`), `deployment.environment.name` from the resolved app env as the metrics resource has it ([../runtime/app-env.md](../runtime/app-env.md)), the replica identity metrics and spans carry (`service.instance.id`, `k8s.pod.name`), `service.version` from `SERVICE_VERSION`, the host's `host.name`, `host.id` (the machine id on Linux and macOS, left off when empty) and `host.arch`, `os.type`, `OTEL_RESOURCE_ATTRIBUTES`, and `resource_attributes`, which win over the rest. A key `OTEL_RESOURCE_ATTRIBUTES` sets is never replaced by a detected one. An app that needs another mapping registers its own sender ([custom.md](custom.md)).

## Collector answers

A collector answer maps to a `SendResult` like this:

- Accepted: `Ok`, or `Reject` carrying the collector's message when `rejected_log_records` is above 0. An HTTP 2xx with a body over 1 MiB, or one that isn't an OTLP answer, is `Ok`. Any records it says were rejected are lost, and `transport_sent_total` counts them as sent. The first such answer for a signal logs a warning, and the next warning comes only after an answer that can be read. With `stored_count` set it's `RetryAfter` when the answer named a wait and `Backpressured` when not. Without it, a 2xx whose body breaks off is `Backpressured`.
- HTTP 429, 502, 503, 504, gRPC `UNAVAILABLE`: `RetryAfter(wait)` from `Retry-After` or `RetryInfo`, else `Backpressured`.
- gRPC `RESOURCE_EXHAUSTED` with `RetryInfo`: `RetryAfter(wait)`, even when the message names a size.
- HTTP 413, a proxy's 413 under gRPC (`UNKNOWN` or `INTERNAL`), and gRPC `OUT_OF_RANGE` or `RESOURCE_EXHAUSTED` whose message names a size: `Reject(MessageTooLarge)`, once the block is down to one record ([Size](#size)).
- gRPC `RESOURCE_EXHAUSTED` otherwise: `Reject`.
- gRPC `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `DATA_LOSS`, or no answer (refused, reset, timed out): `Backpressured`.
- HTTP 401, 403, 404, 405, 407, 410, 421, 1xx and 3xx, gRPC `UNAUTHENTICATED`, `PERMISSION_DENIED`, `NOT_FOUND`, `UNIMPLEMENTED`: `Fatal(Config)`. The credential or endpoint is wrong, which says nothing about the records.
- A failed TLS handshake (the collector's certificate, name or key, no version, suite or group in common, and over `http` the client certificate turned away): `Fatal(Config)`, naming the `TlsFailure`.
- Any other HTTP 4xx or 5xx, any other gRPC code: `Reject`.

The split is the OTLP specification's. `Backpressured` and `RetryAfter` hold the records and send them again. `Reject` goes to the caller's dead-letter path and is never retried, because the same request gets the same answer: that includes HTTP 500, gRPC `INTERNAL`, `UNKNOWN` and `INVALID_ARGUMENT`, and `RESOURCE_EXHAUSTED` without `RetryInfo`. `Fatal(Config)` stops until the config or the collector is fixed.

- Waits: a `Retry-After` or `RetryInfo` wait is capped at `max_retry_delay_ms` (default 5 min), so a collector can't hold the sender indefinitely. `Retry-After` is read in seconds or as an HTTP date, a past date being a zero wait. A zero wait is `Backpressured`.
- A `Reject` from `send_batch` names no record. `send_batch_each` sends a rejected block again in halves until it finds the records at fault, so the collector can take a good record twice. A partial success names no record either, and OTLP forbids sending one again, so each record of that request has the same `Reject`.
- Logs: the build at info, with the endpoint (user name and password left out), `connect_to`, protocol, trust and header count. Each export at debug, a retry or `Reject` at warn, `Fatal` at error. During a link fault a retry is at debug, so alert on `transport_backpressured_total`.
- Counters: `transport_sent_total` and `transport_sent_bytes_total` (payload bytes) for each record taken, `transport_backpressured_total` and `transport_send_errors_total` for each failed export, and `transport_send_duration_seconds`, all with `transport="otlp"`.
- `is_healthy()`: `false` after `close()`, which rejects further sends with `Fatal(Closed)`, and while a proxy rejects the tunnel, unless `stored_count` is set. A link fault leaves it alone, because only another send can end one. It doesn't probe the collector.

### Size

A block over the collector's size limit goes again in halves, down to single records. For ten minutes the transport remembers the smallest block that was too big (headers included), and halves any that size or larger without asking. Each request has `timeout_ms`, and `send_batch_by`'s deadline bounds the whole block.

### A counted answer

A collector's success often means "in memory", and a proxy can answer success by itself. `stored_count` names two headers. The request says how many log records or metric data points it has in `sent_header`, and only an answer with the same number in `stored_header` is a delivery. Over HTTP that answer has to be a 200, the one success OTLP has. The two names must differ and can't end in `-bin`. Neither can be in `headers` or `header_files`, or be one the protocol sets, such as `content-length`. With it set:

- every other answer is `Backpressured`, or `RetryAfter` when an HTTP success, a 429, a 502 to 504 or a gRPC `UNAVAILABLE` or `RESOURCE_EXHAUSTED` named a wait, so the records are held and sent again: a missing or different number, any refusal, a credential turned down, a failed TLS handshake, or an HTTP success whose body can't be read
- a size still halves a block of logs, and a record too big by itself is the one `Reject`. A metric export over the size fails, as one without a count does
- an outbound `drop` filter is rejected at build, because it answers `Ok` for a record that was never sent. A `dlq` filter is allowed

`link_fault()` says why nothing is taken, until an export is. It's `Unconfirmed`, `StatusNotStored` with any 2xx but 200, `Refused`, `Misconfigured`, or `ProxyRefused` for the tunnel. Any answer from the collector ends `ProxyRefused`, and a busy one leaves the others as they were. Each start and end is logged once. Logs and metrics have a fault each, and `link_fault()` gives the logs' first. A collector that refuses one block for good holds everything behind it, so alert on it.

## Metrics

`OtlpMetricExporter` is an OpenTelemetry SDK push exporter over an `OtlpTransport`. Each export is one `MetricsService/Export` call or `POST /v1/metrics` on the transport's connection, with its TLS, client certificate, proxy, `connect_to`, headers, compression and `timeout_ms`. A rejected proxy CONNECT fails readiness for a metric export as it does for logs, and any answer from the collector clears it.

```rust
let transport = Arc::new(OtlpTransport::new(&OtlpConfig::from_cascade()?)?);
let exporter = OtlpMetricExporter::new(Arc::clone(&transport))?; // inside a Tokio runtime
let provider = SdkMeterProvider::builder()
    .with_reader(PeriodicReader::builder(exporter).build())
    .build();
```

- Resource: the meter provider's, not the transport's, so a `MetricsManager` keeps its own `service.name` and `metrics.otel.resource_attributes`. Both carry the same replica and host identity.
- Units: the meter provider's. `MetricsManager` exports the facade's as UCUM codes, `By` for bytes ([../core-pillars/metrics.md](../core-pillars/metrics.md#otel-units-and-resource)).
- Temporality: cumulative. A failed export is not retried: the next one that lands carries the totals.
- Results: a collector answer maps as for logs, and anything but `Ok` is an export error the SDK reports, `rejected_data_points` included. A metric export moves no `transport_*` counter, runs no filter and is logged at debug.
- An app's own requests: `transport.export_metrics(request)` sends an `ExportMetricsServiceRequest` (exported from `scalo::transport::otlp`) and returns a `SendResult`. It is for metrics the app gathers itself, such as a host's.
- Shutdown: the exporter's stops it exporting and leaves the transport open for its logs. A closed transport fails every metric export.

`MetricsManager` pushes through the transport with `metrics.otel.via_transport: true`, which builds one from `transport.otlp`, or with `MetricsManager::with_otlp_transport(config, transport)`, which shares the app's own. Push then needs no `/metrics` server, and the process and container gauges refresh with it ([../core-pillars/metrics.md](../core-pillars/metrics.md#otel-mode)).

## Log rows

`log_rows` turns a received `ExportLogsServiceRequest`, decoded from protobuf or OTLP/JSON, into one `LogRow` per log record. A row has the columns of the OpenTelemetry Collector's ClickHouse exporter logs table, in its order, with the values the exporter writes. `serde_json::to_writer(&mut body, &row)` gives one `JSONEachRow` row, each map column a JSON object. Push a `\n` after each. `iter_log_rows` gives the same rows built one at a time, for an app that writes each and drops it. Both take `transport::otlp::ExportLogsServiceRequest`, which scalo re-exports. Its JSON decoder takes `bytesValue` as padded standard base64 and `doubleValue` as a number, so it rejects a request with the string `"NaN"` there.

- `Timestamp`: `time_unix_nano`, else `observed_time_unix_nano` when it's zero, as `YYYY-MM-DD hh:mm:ss.fffffffff` in UTC. Zero in both is the epoch. A count past `i64::MAX` nanoseconds (2262-04-11) stays at the column's last instant.
- `TraceId` and `SpanId`: lowercase hex, empty when absent, all zero or not 16 and 8 bytes. `TraceFlags` and `SeverityNumber` are the low 8 bits of `flags` and of the number.
- `ServiceName`: the resource's `service.name` of any type, else empty.
- Text values: a string as sent, a bool, int or float as its text (`NaN`, `Infinity`, `1e+21`), bytes as base64, a missing value empty. A map or array is JSON with sorted keys, the last of a repeated key kept, bytes as base64 strings and no HTML escaping. A NaN or an infinity inside one is `null`, where the exporter writes an empty value and loses the rest.
- `ResourceAttributes`, `ScopeAttributes` and `LogAttributes`: the pairs in request order, each value text as above. A repeated key is written once with its last value, which `ServiceName` follows, because ClickHouse can reject a row that repeats one.
- `ResourceSchemaUrl`, `ScopeSchemaUrl`, `ScopeName`, `ScopeVersion` and `EventName`: as sent, empty when the resource or scope is missing.

The rows of a resource share its text and attribute list, and the rows of a scope share theirs, so a long one is held once. Each row still writes them in full. Cap the bytes you write if requests come from outside.

A row has no `ObservedTimestamp` and keeps `SeverityText` as sent. An app that departs from the exporter, such as a severity name derived from the number or hex for bytes, changes the row before it serialises it.

Source: [../../crates/scalo/src/sub/transport/otlp/](../../crates/scalo/src/sub/transport/otlp/), [../../crates/scalo/src/sub/transport/connect_to.rs](../../crates/scalo/src/sub/transport/connect_to.rs).
