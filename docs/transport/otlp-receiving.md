# OTLP receiving

One port takes OTLP over gRPC and over HTTP, in protobuf or JSON, with gzip or zstd. It needs `transport-otlp` and `http-server`. Sending is in [otlp.md](otlp.md).

- `OtlpReceiver` is a transport: each log record is one record for `recv`.
- `OtlpService` hands an app whole requests of logs, metrics or traces, on a server of the app's own.

---

## As a transport

`type: otlp` builds an `OtlpReceiver` when the `otlp` section has a `listen` section:

```yaml
transport:
  input:
    type: otlp
    otlp:
      acknowledgements: {enabled: true}   # the default
      listen:
        address: 0.0.0.0:4317
        tls:
          cert_file: /etc/tls/otlp.pem
          key_file: /etc/tls/otlp.key
        tokens:
          - {id: site-a, path: /run/secrets/site-a}
        stored_count:                     # unset by default
          sent_header: x-records-sent
          stored_header: x-records-stored
```

Built armed (`from_config_armed`, or a `BatchEngine` pipeline), it answers a request once every record in it is released, so the sender's success means the app has delivered them. A record released `Errored`, or none released within the hold, answers 503 or `UNAVAILABLE`, and the sender sends the request again. Not armed, it answers once the records are queued in memory.

It takes logs alone. A sender's metrics or traces meet a path that isn't there.

### Each record

The payload is the log body: a string or bytes as they came, anything else as JSON. The rest goes the other way round from [what the sender does](otlp.md#records):

- Each attribute is a header, and so is each attribute of the resource whose name the record doesn't use.
- `severity_text`, else `severity_number`, is the `severity` header.
- The time, else the observed time, is `timestamp_ms`. A time with a part below a millisecond is in the `time_unix_nano` header as well.
- `trace_id` and `span_id` are headers in hex, when they are set.
- The scope, the flags and the dropped counts are left out.

---

## On an app's own server

An app implements `OtlpHandler` and mounts the service's router, beside its other routes or gRPC services:

```rust,ignore
impl OtlpHandler for Relay {
    async fn receive(&self, request: OtlpRequest) -> OtlpAnswer {
        match self.store(request.export).await {
            Ok(()) => OtlpAnswer::stored(),
            Err(_) => OtlpAnswer::busy(None),
        }
    }
}

let otlp = OtlpService::new(&OtlpListenConfig::from_cascade()?, Relay::new())?;
let routes = tonic::service::Routes::from(otlp.router()).add_service(other);
tonic::transport::Server::builder().accept_http1(true).add_routes(routes);
```

The answer goes out when `receive` ends, so return `stored` once the records are where a crash can't lose them.

| Answer | gRPC | HTTP | The sender |
| --- | --- | ---: | --- |
| `stored()` | OK | 200 | is done |
| `partial(n, why)` | OK | 200 | drops `n` records |
| `busy(wait)` | `UNAVAILABLE` | 503 | sends the request again |
| `too_large(why)` | `OUT_OF_RANGE` | 413 | sends fewer records at a time |
| `refused(why)` | `INVALID_ARGUMENT` | 400 | gives the records up |

- `header(name, value)` adds a response header, or gRPC metadata, to any answer.
- `signals([OtlpSignal::Logs])` on the builder takes those signals alone. `budget(..)` shares one `InFlightBudget` with the app's other handlers, and `pressure(..)` sheds while a governor holds intake.
- `request.deadline` is when the sender is told to try again. `receive` is dropped then, so records stored later come twice.
- `log_records(request)` gives the records an `OtlpReceiver` would. `log_rows` gives [rows for ClickHouse](otlp.md#log-rows). `OtlpExport::decode` reads a request that came another way.

### Who sent it

`request.token_id` is the `id` of the token the request came with. `request.peer` has the sender's address and the certificate it proved, which the app's server puts there: an `OtlpPeer` in the request's extensions, or as tonic's or axum's connect info. `PeerCertificate::of(connection)` reads the certificate from a rustls connection, with its DNS and URI names.

---

## A counted answer

With `stored_count`, a request that has `sent_header` is answered with the number of records stored in `stored_header`. A sender with the [same setting](otlp.md#a-counted-answer) counts nothing else as delivered. An `OtlpReceiver` that isn't armed sends no count, because its records are only in memory.

---

## Limits

A request reserves its bytes before it takes memory: as the body arrives, before it's decompressed, and 256 bytes for each entry before it's decoded.

| Key | Default | Meaning |
| --- | --- | --- |
| `max_body_bytes` | 16 MiB | largest request, as sent and once decompressed |
| `max_in_flight_bytes` | 256 MiB | bytes of every request being read, decoded or handled |
| `max_entries` | 1000000 | records, attributes, points and spans in a request |
| `body_timeout_ms` | 30000 | time a body has to arrive, 0 for ever |
| `max_hold_ms` | 25000 | longest an answer is held, less for a gRPC deadline |
| `max_held_bytes` | 256 MiB | bytes of requests held, for `OtlpReceiver` |
| `max_connections` | 10000 | connections open at once, 0 for no limit |
| `header_read_timeout_ms` | 30000 | time for headers to arrive, and the longest idle time |
| `tcp_recv_buffer_bytes` | unset | `SO_RCVBUF` ([listener-buffers.md](listener-buffers.md)) |
| `recv_buffer_size` | 1000 | requests queued for `recv` |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record |

- A request with no room now is told to try again in 1 s, and counted in `transport_backpressured_total{transport="otlp"}`.
- One that needs more than all of `max_in_flight_bytes` is answered as too large, so the sender splits it.
- A body that nests more than 100 messages in protobuf, or past the [JSON limit](../../src/parse_guard.rs), is rejected.

---

## Tokens and TLS

- `tokens` is a list of `{id, value}` or `{id, path}`. A file has one token a line, and is read again every `reload_interval_secs` (default 30). Two tokens with one `id` both work, for a change with no gap. An empty or weak token fails the build, and a file that turns bad later leaves the last ones in use.
- `tls` is the `ServerTlsConfig` every listener reads ([../api/tls.md](../api/tls.md)). A production listener off loopback without it fails the build, unless `allow_insecure_transport` is set.
- An app that receives OTLP returns its address from `ServiceApp::otlp_listeners`, so it doesn't take in its own telemetry.

Source: [../../src/transport/otlp/receive/](../../src/transport/otlp/receive/), [../../src/transport/in_flight.rs](../../src/transport/in_flight.rs).
