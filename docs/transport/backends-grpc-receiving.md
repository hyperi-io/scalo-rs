# Receiving over gRPC

How the gRPC server takes pushes, what it limits and how it closes. Setup is in [backends-grpc.md](backends-grpc.md) and held responses are in [backends-grpc-holds.md](backends-grpc-holds.md). An app that wants each request in a handler of its own, or gRPC beside HTTP on one port, uses `RecordService` ([../api/services.md](../api/services.md)).

---

## TLS and listen

- TLS: `listen_tls` serves TLS on `listen` with the server section every listener reads ([../api/tls.md](../api/tls.md)): `profile`, `cert_file` or `cert_secret`, `key_file` or `key_secret`, `ca_files`, `client_auth`, `reload_interval_secs` and `handshake_timeout_ms`. The listener offers ALPN `h2`, the one protocol the client accepts. With `client_auth: required`, a client with no certificate from the CA sees a closed connection, so it is `Backpressured`. Unset, `listen` serves plaintext, which the build rejects with `APP_ENV=production` unless `allow_insecure_transport: true` opts in, for an audited case such as mesh-encrypted in-cluster traffic ([app-env.md](../runtime/app-env.md)). A loopback `listen` (127.0.0.0/8 or `::1`) needs neither, because its traffic never leaves the host or pod. `listen_tls` without `listen` is rejected at build.

```yaml
transport:
  input:
    type: grpc
    grpc:
      listen: 0.0.0.0:6000
      listen_tls:
        cert_file: /etc/tls/push.pem
        key_file: /etc/tls/push.key
```

---

## Acknowledgement and limits

- Acknowledgement: unarmed, or with acknowledgements disabled, the server answers once the records are queued for `recv`, not once the consumer reads them. Armed, it answers once they are released: see [Held responses](backends-grpc-holds.md#held-responses). A full queue (`recv_buffer_size`) answers `ResourceExhausted`.
- Limits: the queue also holds at most `max_queued_bytes` of payloads, keys and headers (default 64 MiB, `0` off), with 48 bytes more for each header. A push past it answers `ResourceExhausted`, or `Unavailable` for a Vector push, and a push into an empty queue is always taken. A connection may open `max_concurrent_streams` streams (64), and the server works on `max_requests_per_connection` requests at once on it (64). Each open stream can reserve up to `max_message_size` before its body arrives, so these bound a connection's memory.

  The server holds at most `max_connections` connections (10,000, `0` off) and closes one past it as it is accepted. `tcp_recv_buffer_bytes` sizes each connection's receive buffer: 128 KiB by default with a pressure governor or memory guard attached, else the kernel's sizing ([Receive buffer](listener-buffers.md)).

  A `RouteBatch` or `Push` holding more than `max_batch_records` records and headers, or metadata entries for a `Push` (1,000,000, `0` off), is rejected with `OutOfRange` before it is decoded. A Vector `PushEvents` counts its events, log fields, map entries, list items and metric tags against the same limit, at any depth, and one over it gets `ResourceExhausted`, because a Vector client drops the whole push after `OutOfRange`. A record of 2 bytes on the wire decodes to about 100, and to about 300 with one empty header, so a `RouteBatch` at the limit can take about 200 MiB decoded. A Vector event takes more, so set a lower limit where `vector_compat` is on. Each receiver has its own limit.

  A connection has `http2_keepalive_timeout_ms` (20 s, `0` off) to send the HTTP/2 preface, and is closed after it. The server PINGs an idle connection every `http2_keepalive_interval_ms` (60 s) and closes it when a PING goes unanswered for `http2_keepalive_timeout_ms`, or 20 s when that is `0`. An interval of `0` sends no PINGs. `request_timeout_ms` (off by default) answers `Cancelled` past it. Keep it above the builder's `max_hold` (default 25 s) on an armed receiver, as [Hold budget and limits](backends-grpc-holds.md#hold-budget-and-limits) sets out.

---

## Batches and shutdown

- `RouteBatch`: each record's headers, the dedup key among them, reach `recv` on its `Record`. A batch is queued whole or not at all. One with more records than `recv_buffer_size` never fits the queue, so it is held whole in a slot of its own, one batch at a time: it lands in one step, or is answered `ResourceExhausted` with nothing queued while an earlier one is still waiting. `recv` hands that batch over before the queue, so the receiver holds at most `recv_buffer_size` records plus one such batch. Each request takes one contiguous range of token sequence numbers.
- `close()`: rejects new pushes with `Unavailable`, which senders retry, and keeps every acknowledged record: `recv` returns them, then `TransportError::Closed`. Held responses are answered as their records are released, and those still held at the drain deadline (`drain_deadline`, default 20 s, kept under the pod's termination grace period) are answered `Unavailable`. Open connections finish their in-flight RPCs on their own, the listener is free when `close()` returns, and a client that never finishes its RPC doesn't hold it open. Dropping the transport stops the server too, and answers every held response `Unavailable` at once.
- Shutdown order: `close()`, then `recv` until `Closed`, releasing each block as it completes, then flush. A service that stops calling `recv` before it returns `Closed` loses the records still queued, whenever it closes.
- Counters: receipts count in `transport_received_*`, never in `transport_sent_total`.
- `is_healthy()`: false once closed, and after a proxy refuses its `CONNECT` until a send succeeds. Sets the `transport_healthy{transport="grpc"}` gauge on every read.
- `commit()`: no-op -- gRPC has no persistence to advance. `release` answers held responses.

---

Source: [../../crates/scalo/src/sub/transport/grpc/](../../crates/scalo/src/sub/transport/grpc/).
