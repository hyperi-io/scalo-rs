# HTTP backend

The HTTP backend sends by POST and receives through an embedded server. Sending is covered in more depth in [http.md](http.md), and the other backends are compared in [backends.md](backends.md).

---

## Setup

Two halves, independent: `endpoint` enables send (POST to URL), `listen` enables receive (embedded axum on `recv_path`, default `/ingest`). `HttpTransport::builder(&config).start_sender()` builds the send half alone. An app whose HTTP transports are all built that way, or by `AnySender`, doesn't link the receive server. Bounded recv-buffer with backpressure.

```yaml
transport:
  output:
    type: http
    http:
      endpoint: "http://collector:8080/ingest"
  input:
    type: http
    http:
      listen: "0.0.0.0:8080"
      recv_path: "/ingest"
      recv_buffer_size: 10000       # requests queued, each with all its records
      max_body_bytes: 16777216      # one request's body, 413 above it
      max_in_flight_bytes: 67108864 # bodies read and queued at once
      body_timeout_ms: 30000        # a body slower than this is a 503 and frees its bytes
      max_hold_ms: 25000            # longest a held response waits, then 503
      max_held_bytes: 268435456     # bodies held for their answer at once
      max_connections: 10000        # open sockets, excess closed at accept, 0 none
      tcp_recv_buffer_bytes: 131072 # SO_RCVBUF per connection, unset 128 KiB under a governor
      header_read_timeout_ms: 30000 # time to send a request's headers, or to sit idle, 0 none
      acknowledgements:             # absent: off, answered at enqueue
        enabled: true               # hold each answer until delivery, once armed
```

---

## Receive limits

- Connections: one past `max_connections` is closed at accept and counted in `http_server_connections_closed_total{server="transport", reason="over_limit"}`. A client that hasn't sent a request's headers within `header_read_timeout_ms` is closed. So is an HTTP/2 connection with no request open for that long, or for twice that and the second its GOAWAY is given at most. `tcp_recv_buffer_bytes` sizes each connection's receive buffer: 128 KiB by default with a pressure governor attached, else the kernel's sizing ([Receive buffer](listener-buffers.md)).
- Admission: a POST is checked before its body is read. A held governor answers 503, then the request reserves its declared `Content-Length` (or `max_body_bytes` without one) from `max_in_flight_bytes`, and answers 503 with `Retry-After: 1` when that does not fit. The bytes stay reserved while the body's records are queued and come back as `recv` takes the last one, so bodies read and queued never exceed `max_in_flight_bytes`.
- Body framing: `framing` splits each body into records, and `json` takes an array or NDJSON on one path, see [http.md](http.md#receiving-body-framing). A declared length over `max_body_bytes` is 413 at once. `max_in_flight_bytes` below `max_body_bytes` is refused at construction.
- Content-Encoding: none or `identity` queues the body as it came. `gzip` and `zstd` are decoded through [`scalo::compression`](../compression.md) before the record is queued, to at most `max_body_bytes`: past that is 413, and bytes that don't decode are 400. Decoding reserves `max_body_bytes` more from `max_in_flight_bytes` for its output, or what the budget has beside the body when that is less. It answers 503 when other requests hold that room, and 413 when the text needs more. A budget of twice `max_body_bytes` always has room to decode a body within `max_body_bytes`. A framed one is still 413 when its records need more than the whole budget. The record then holds its decoded size. Any other coding, or a list of codings, is 415 before the body is read. A rejected body is never queued.

---

## Receive credentials and path captures

- `recv_auth` is `none` (default), `bearer` with a list of `tokens`, or `signed_request` with a `secret`. A token or secret must be at least 16 bytes and not the `***REDACTED***` placeholder, and a token printable ASCII or tabs with no space at an end, or the transport is rejected at construction. A rejected POST is answered 401, counted in `auth_failures_total{reason}` and logged as an `auth.failure` event, the first of each reason in 10 s. Only bearer mode sends `WWW-Authenticate`.
- A bearer token, and a signed request's two headers and its timestamp window, are checked before the body is read or any budget is reserved. A signature needs the body, so a forged one costs the read. Checks compare in constant time (see [`http_server::inbound`](../../crates/scalo/src/sub/http_server/inbound.rs)).
- `signed_request` is an HMAC-SHA256 over `<timestamp>.<METHOD> <path>.<body>`, with the path as received (not percent-decoded, no query) and the body as sent. The tag is in `X-Signature` as 64 hex digits or as base64 (standard or URL-safe, padded or not), `sha256=` optional, and Unix seconds are in `X-Timestamp` within `tolerance_secs` (default 300) of now. Both header names are keys.
- A signed request can be sent again until its timestamp leaves `tolerance_secs`, because no signature is remembered. A sink that must refuse a repeat needs the sender's idempotency key.
- `recv_tls` puts the listener behind TLS, with the keys of the `tls` section of [`HttpServer`](../api/http-server.md). With `recv_auth` set and no `recv_tls`, startup logs a warning: either the credential crosses the network in clear, or TLS ends in front of the listener.
- `recv_path` starts with a `/`, or the build fails. `/ingest/{tenant}` captures that segment. Each capture is a record header named after it, and `recv_key_param: tenant` makes it the record's routing key. A path that matches no route is 404. In bearer mode the caller asserts the capture, so a capture must not separate tenants. Under `signed_request` the signature covers the path, so a request signed for one path is rejected on another.

---

## Sending and TLS

- Client TLS: the `tls` section ([../api/tls.md](../api/tls.md#client-trust)), with `pin_sha256` for key pins. Unset, it is `cnsa2` with `native` trust. `server_name` is refused: the endpoint's host is the name checked.
- Cancellation safety: send is `reqwest`'s async path -- drop cancels the in-flight request. Receive drains from an internal mpsc, drop-safe.
- Sending: credentials, headers, body framing, compression, failover, proxy, redirects and what each status answers are in [http.md](http.md). A refused, reset or timed-out connection, 408, 429 and every 5xx are retried. 400, 413 and 422 are `Reject`. Any other 3xx or 4xx is `Fatal(Config)`, which a tiered sink's drain keeps spooled until the sink is fixed.

---

## Acknowledgement and shutdown

- Acknowledgement: off unless a `<key>.http.acknowledgements` section is present (`HttpTransport::builder(..).acknowledgements(..)`), unlike Kafka and gRPC. On and armed (`AnyReceiver::from_config_armed`, `.armed(true)`), a POST is answered 200 only once every record of its body is delivered, dropped by policy or dead-lettered. A record released `Errored`, a hold past `max_hold_ms` (0 is rejected, and `self_regulation.hop_depth` sets it for a governed receiver the factory builds), and a POST that would take the bytes already held past `max_held_bytes` get 503 with `Retry-After: 1`, and the sender resends the whole body. Held bytes feed the governor's `ack_held` source.
- Unarmed or off, 200 comes once the records are queued, so a crash loses what was answered. A full queue, a held inbound gate and a closed receiver answer 503 either way.
- Governed build: `AnyReceiver::from_transport_config_governed(&config, &governor, &options)` builds the same server from a `ReceiverOptions`, where `armed(true)` holds once `acknowledgements` is enabled too, and the default options leave both off.
- `close()`: answers new POSTs with 503, which senders retry, and keeps every queued record: `recv` returns them, then `TransportError::Closed`. A held answer is given as its records are released, or 503 at `max_hold_ms`. Open connections finish their in-flight requests on their own, the listener is free when `close()` returns, and a client that never finishes its request does not hold it open. Dropping the transport stops the server and answers every held POST 503.
- Shutdown order: `close()`, then `recv` until `Closed`, then flush. The `BatchEngine` run loops do this at shutdown ([../pipeline/batch-engine-run-loops.md](../pipeline/batch-engine-run-loops.md#shutdown)). Flushing first loses the records still queued.
- Counters: receipts count in `transport_received_*`, never in `transport_sent_total`.
- `is_healthy()`: false once closed, and while a proxy rejects the tunnel to an endpoint, until that endpoint answers or a send is stored. A [link fault](http.md#answers-failover-and-the-deadline) leaves it alone, and it doesn't probe the endpoint.

---

Source: [../../crates/scalo/src/sub/transport/http.rs](../../crates/scalo/src/sub/transport/http.rs).
