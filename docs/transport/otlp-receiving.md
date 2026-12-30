# OTLP receiving

One port takes OTLP over gRPC and over HTTP, in protobuf or JSON, with gzip, or zstd with the `compression` feature. It needs `transport-otlp` and `http-server`. Sending is in [otlp.md](otlp.md).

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

Built armed (`AnyReceiver::from_config_armed`), it answers a request once every record in it is released, so the sender's success means the app has finished with them. A `BatchEngine` pipeline arms a receiver when it starts to run, so build that one with `from_config_armed` too, or a request that comes first is answered while its records are only in memory. When any record is released `Errored`, or isn't released within the hold, the answer is 503 or `UNAVAILABLE`, and the sender sends the request again. Not armed, it answers once the records are queued in memory.

A record the app releases as `Dropped` or `Rejected` is finished with, so it counts as taken. Send one that must not be lost to a dead-letter queue first.

It takes logs alone. A sender's metrics or traces meet a path that isn't there. Inbound filters go in `listen.filters_in`, beside the address.

### Each record

The payload is the log body: a string or bytes as they came, anything else as JSON. The rest goes the other way round from [what the sender does](otlp.md#records):

- Each attribute is a header, after the record's own fields below, and so is each attribute of the resource whose name the record doesn't use. `Record::header` finds the first of a name.
- `severity_text`, else `severity_number`, is the `severity` header. A number the text doesn't stand for is in the `severity_number` header as well.
- The time, else the observed time, is `timestamp_ms`. A time with a part below a millisecond is in the `time_unix_nano` header as well, and so is any time on a record with an attribute of that name.
- `trace_id` and `span_id` are headers in hex, when they are set.
- The scope, the flags and the dropped counts are left out.
- An `OtlpTransport` that sends the record on puts its own resource on it, so the origin's `service.name` arrives as an attribute.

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

`OtlpListenConfig::from_cascade` reads `transport.otlp.listen`, not the transport's key above. It needs the `config` feature, and `config::setup` to have run. Without either, or with no section there, it gives the defaults, which ask for no token. An app that needs one checks that `tokens` isn't empty. The app's server owns the address and TLS:

```yaml
transport:
  otlp:
    listen:
      tokens:
        - {id: site-a, path: /run/secrets/site-a}
      stored_count: {sent_header: x-records-sent, stored_header: x-records-stored}
```

The answer goes out when `receive` ends, so return `stored` once the records are where a crash can't lose them.

| Answer | gRPC | HTTP | The sender |
| --- | --- | ---: | --- |
| `stored()` | OK | 200 | is done |
| `partial(n, why)` | OK | 200 | must not send the request again |
| `busy(wait)` | `UNAVAILABLE` | 503 | sends the request again |
| `too_large(why)` | `RESOURCE_EXHAUSTED` | 413 | sends fewer records at a time, or gives them up |
| `refused(why)` | `INVALID_ARGUMENT` | 400 | gives the records up |

`partial` says how many records were lost and never which, so a scalo sender answers `Reject` for the whole block. One with `stored_count` set holds the block instead, on `partial` or `refused`, and sends it again. The records already stored then come twice.

- `header(name, value)` adds a response header, or gRPC metadata, to any answer. One the protocol sets, such as `grpc-status`, is left out.
- `signals([OtlpSignal::Logs])` on the builder takes those signals alone. `budget(..)` shares one `InFlightBudget` with the app's other handlers, and `pressure(..)` sheds while a governor holds intake.
- `InFlightBudget::from_source(..)` draws on a total the app keeps itself, through a `ByteSource`. The source opens a `ByteHold` for each request, which sees it grow and answers `NoRoom::Now` (try again) or `NoRoom::Never` (too large) in the words the sender reads. A request over the source's `max_bytes` is answered as too large without asking it.
- `otlp::proto` has the message types of the requests, so an app needs no version of `opentelemetry-proto` to match.
- `request.deadline` is when the sender is told to try again. `receive` is dropped then, so records stored later come twice.
- `log_records(logs)` takes the `ExportLogsServiceRequest` in `OtlpExport::Logs` and gives the records an `OtlpReceiver` would, each with its own list of the resource's attributes. Take an estimate of the memory that needs with `request.reserve(bytes)` first. `log_rows` gives [rows for ClickHouse](otlp.md#log-rows). `OtlpExport::decode` reads a request that came another way.

### Who sent it

`request.token_id` is the `id` of the token the request came with. `request.peer` has the sender's address and the certificate it proved, which the app's server puts there: an `OtlpPeer` in the request's extensions, or as tonic's or axum's connect info. `PeerCertificate::of(connection)` reads the certificate from a rustls connection, with its DNS and URI names.

An app that authenticates in its own layer finds what the layer left in `request.extensions`. `receive` runs in the request's own task, inside the app's layers, so a task-local one of them set can be read there and in `ByteSource::open`. A `ByteHold` can grow on another thread, where it isn't set.

---

## A counted answer

With `stored_count`, a request that has `sent_header` is answered with the number of records stored in `stored_header`. A sender with the [same setting](otlp.md#a-counted-answer) counts nothing else as delivered. An `OtlpReceiver` that isn't armed sends no count, because its records are only in memory. Such a sender then sends them again for ever, so build it armed. `stored_count` with `acknowledgements.enabled: false` fails the build.

---

## Limits

A request reserves its bytes before it takes memory: as the body arrives, before it's decompressed, and before it's decoded. Decompressing takes up to half as much again as the size it is held to, since its buffer doubles, and the decoder on top, which for zstd is mostly its window. Decoding takes its size again, with the room each of its lists grows to and the largest buffer that is copied on the way. That last part goes back once it's decoded, and JSON reserves more than protobuf does. A body in many parts takes 128 bytes more for each, and its size again while they're joined. An `OtlpReceiver` reserves what the records take as well: their headers, and the JSON of any list or map.

A compressed body that could need more than all of `max_in_flight_bytes` is decompressed only with no other request in flight. It can go over by its decoder: zstd's window, or up to 336 KiB for gzip.

| Key | Default | Meaning |
| --- | --- | --- |
| `max_body_bytes` | 16 MiB | largest request, as sent and once decompressed |
| `max_in_flight_bytes` | 256 MiB | bytes of every request read, decoded or handled |
| `max_entries` | 1000000 | entries of every list, counted as below before it's decoded |
| `body_timeout_ms` | 30000 | time a body has to arrive, 0 for ever |
| `max_hold_ms` | 25000 | longest an answer is held |
| `max_held_bytes` | 256 MiB | bytes of requests held, for `OtlpReceiver` |
| `max_connections` | 10000 | connections open at once, 0 for no limit |
| `header_read_timeout_ms` | 30000 | time for headers, and the longest idle time, 0 for no limit |
| `tcp_recv_buffer_bytes` | unset | `SO_RCVBUF` ([listener-buffers.md](listener-buffers.md)) |
| `recv_buffer_size` | 1000 | requests queued for `recv` |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record |

A gRPC sender's deadline shortens the hold, and `self_regulation.hop_depth` sets it for a governed receiver.

- An `OtlpService` on an app's own server reads `max_body_bytes`, `max_in_flight_bytes`, `max_entries`, `body_timeout_ms` and `max_hold_ms` of these. The app's server sets the connection limits, and the other three do nothing there.
- `max_in_flight_bytes` is at least twice `max_body_bytes`, or the build fails.
- For `max_entries`, each 32 bytes of packed varints or part of that count as one entry and packed 8-byte numbers as none. In JSON each object and each list counts, and so does each 8 commas or part of that.
- A request with no room now is told to try again in 1 s, or after the wait a `ByteHold` names, and counted in `transport_backpressured_total{transport="otlp"}`. One that needs more than all of `max_in_flight_bytes` to arrive or to be decoded is answered as too large, so the sender splits it. So is a compressed body whose text turns out longer than it says, once that passes two thirds of what the budget has left beside it. A zstd body whose text is over 64 times its size has the same limit, which only an app's own budget of under one and a half times `max_body_bytes` reaches.
- `transport_message_too_large_total{transport="otlp"}` counts requests over a limit. Its `reason` is `body_bytes`, `entries` or `in_flight_bytes`.
- A body cut off part way is answered to be sent again. One that ends cleanly with half a gRPC message in it is rejected.
- JSON with a metric that has no data is rejected, and so is an exemplar with no value or a point with none, unless its flags say none was recorded. That is how `"asDouble": "NaN"` reads.
- A body that nests more than 100 messages in protobuf, or past the [JSON limit](../../crates/scalo/src/sub/parse_guard/mod.rs), is rejected.

---

## Tokens and TLS

- `tokens` is a list of `{id, value}` or `{id, path}`. With none, anyone who can reach the port can send. A file has one token a line, and is read again every `reload_interval_secs` (default 30, 0 for never). Two tokens with one `id` both work, for a change with no gap. An empty or weak token fails the build, and so does one token under two ids. A file that turns bad later is logged, leaves its own last tokens in use, and is tried again at every check.
- `tls` is the `ServerTlsConfig` every listener reads ([../api/tls.md](../api/tls.md)). A production listener off loopback without it fails the build, unless `allow_insecure_transport` is set.
- An app that receives OTLP returns its address from `ServiceApp::otlp_listeners`, so it doesn't take in its own telemetry.

Source: [../../crates/scalo/src/sub/transport/otlp/receive/](../../crates/scalo/src/sub/transport/otlp/receive/), [../../crates/scalo/src/sub/transport/in_flight.rs](../../crates/scalo/src/sub/transport/in_flight.rs).
