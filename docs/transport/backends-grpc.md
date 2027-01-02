# gRPC backend

The gRPC backend's setup and how it sends. Receiving, held responses and the Vector-compat shim have their own pages: [receiving](backends-grpc-receiving.md), [held responses and the hold ladder](backends-grpc-holds.md) and [Vector-compat](backends-grpc-vector-compat.md). The other backends are compared in [backends.md](backends.md).

---

## Setup

`tonic`, pure Rust. Each gRPC backend can be client-only (`endpoint` set), server-only (`listen` set), or both. `GrpcTransport::builder(&config).start_sender()` builds the client alone. An app whose gRPC transports are all built that way, or by `AnySender`, doesn't link the gRPC server. Default recv-buffer 10k, max-message 16 MiB, no compression. The [transport filter engine](filter-engine.md) is wired in the same as every other backend.

```yaml
transport:
  output:
    type: grpc
    grpc:
      endpoint: "http://my-app:6000"
      max_message_size: 16777216
      compression: {codec: none}   # or gzip, or zstd with the compression feature. No level: tonic fixes it
```

`compression` is the codec the client sends with ([../compression.md](../compression.md)). A server reads gzip from any client, and zstd as well when the build has `compression`, whatever its own setting.

An `https://` endpoint runs TLS with the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)), or its defaults when there is none: profile, trust, CA files, `server_name` in place of the endpoint's host, client certificate and pins. A section beside an `http://` endpoint is refused. The channel runs scalo's rustls client over each stream it dials, through the proxy when one is set, and needs ALPN `h2`.

---

## Sending over gRPC

- Cancellation safety: `recv` reads from an internal mpsc, safe to drop. `send` is a single unary RPC -- drop cancels cleanly.
- Joined calls: `send_batch` joins small blocks for one endpoint into one call by default ([grpc.md](grpc.md)).
- Send deadline: `send_timeout_ms` (default 30 s, `0` for none) bounds the whole of each `send`, and of each request of a `send_batch`, DNS, connect and TLS handshake included, and a send past it is `Backpressured`. A dial whose DNS lookup, TCP connect or TLS handshake has not finished by nine tenths of the limit is abandoned, so the send that started it reports the failure and the next send dials afresh.
- Dead connections: the client sends an HTTP/2 PING once a connection has read nothing for `send_timeout_ms` (30 s when it is `0`), and closes the connection when the PING goes unanswered for as long again. A receiver that stays connected but stops answering is dropped that way, and the next send dials afresh.

---

## Send failures and size limits

- Send failures: `Unavailable`, `ResourceExhausted` for anything but size, `DeadlineExceeded` (`send_timeout_ms`), `Cancelled` (a server cutting the RPC at its deadline), and a connection that fails before the server answers are `Backpressured`, so an absent, restarting or overrun receiver is waited out. A failed TLS handshake (the server's certificate, name or key, or no version, suite or group in common) is `Fatal(Config)` naming the `TlsFailure`. On a sender that has already delivered it is `Backpressured` for the first 2 minutes, so a certificate rotation is waited out. A server turning our client certificate away under TLS 1.3 reaches the client as a closed connection, so it stays `Backpressured`. `InvalidArgument`, `OutOfRange` and a `ResourceExhausted` for size are `Reject` from `send_batch`, because the same records get them every time, and `send_batch_each` then sends the block one record at a time to find which. A size refusal of a record by itself is `FilteredDlq` (below). `Unauthenticated`, `PermissionDenied` and `Unimplemented` are `Fatal(Config)`, so a tiered sink keeps the records it has spooled. A direct send gets the error and spools none. `Internal` and `Unknown`, which a restarting proxy can answer, are `Backpressured` for the first 30 s and then `Fatal`. Any other status the server returns is `Fatal`.

  - The 30 s are counted for each block, known by its first record, so a record the receiver always fails gets its `Fatal` while others go through. They start again after a send, of any block, that finds the receiver down, busy or silent. The count ends when the block is taken, or after 10 minutes with no failure. A block that has failed for 10 minutes gets its `Fatal` whatever the receiver does. A sender counts 256 blocks at once, and with more failing the newest starts again.
  - The 2 minutes are counted once for the sender. Any answer from the receiver, or finding it down, ends the count.

  A send answered `Unavailable` with the `scalo-hold-expired` trailer, or ended by `DeadlineExceeded` or `Cancelled`, may still be delivered by the receiver, so the retry can duplicate it: it counts in `transport_redelivered_total{reason="hold_expired"|"deadline"}`.
- Message-size ceiling: `max_message_size` bounds the encoded request, measured uncompressed, as the receiver's decoder measures it. `send` returns `FilteredDlq` for a record over it without making the RPC, and for a record the receiver rejects as too large (`OutOfRange`, or tonic's `ResourceExhausted` for one past the limit once decompressed, or the one an older receiver answers for a request over its `max_batch_records`). `send_batch` sends a block over it, or over `max_batch_records` records and headers, as several `RouteBatch` requests, in order, each within both limits. Set a sender's `max_batch_records` no higher than its receiver's. A request after the first that finds the receiver full (`ResourceExhausted`) or holding intake (`Unavailable`) goes again by itself for up to 2 s, or `send_timeout_ms` when that is shorter. Any other failure after the first leaves the earlier ones accepted, and a retry of the whole block sends them again.

  `send_batch_each` sends the same requests and names the record: one left out is `FilteredDlq` at its place, and nothing is counted as dropped. The records of the requests accepted before a failure are `Ok`, so a retry of the rest doesn't send them again. The request that failed can still be delivered twice, after a deadline or an expired hold. Where the receiver rejected a request for good, or answered `ResourceExhausted`, the rest go again one record at a time. `send_record` is a `RouteBatch` of one, so it keeps the record's headers, which `send` can't carry.

  A record over the limit on its own is left out and counted in `transport_message_too_large_total`. The rest of the block is sent and the result is `FilteredDlq`, never `Ok`, and it names no record. An outbound `dlq` filter match in the block answers the same way. The record left out is DROPPED: it is counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`, once the rest of the block is sent when there is a rest. To dead-letter it instead, take out every record `dead_letter_reason` names before the call, as the pipeline's `.sender(&sender)` does.

---

## Connect resolver

`GrpcTransport::builder(&config).resolver(Arc::new(routes))` dials the endpoint where a `ConnectResolver` says, under the port rule in [http.md](http.md#connect-resolver), with TLS and `:authority` on the endpoint's host. Each RPC then goes out on a connection of its own, closed once it is answered, so a changed answer takes the next call. A host the resolver has no answer for is `Backpressured`, and a `proxy` other than `none` beside a resolver fails the build.

---

Source: [../../crates/scalo/src/sub/transport/grpc/](../../crates/scalo/src/sub/transport/grpc/).
