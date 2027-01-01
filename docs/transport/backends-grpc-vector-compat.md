# Vector-compat shim

`transport-grpc-vector-compat` adds Vector's `PushEvents` RPC to the gRPC server's listener. Setup of the gRPC backend is in [backends-grpc.md](backends-grpc.md).

---

## The shim

Wire-compat shim for `vector.Vector/PushEvents`. Only used by a Vector-compat transform consumer so legacy Vector sinks can target a native gRPC endpoint without recompile. Enable with `vector_compat: true` in the gRPC config -- the server then accepts both native and Vector RPCs on the same listener. Not for any other app.

From Vector 0.61 a `vector` sink address with no scheme means `https`, so a sink pointed at a plaintext listener needs an explicit `http://` address, or its TLS handshake fails and it retries without end.

---

## PushEvents intake

A `PushEvents` request is queued whole or not at all: every event is converted first, then room for all of them is reserved in the receive queue, waiting while it is full. A receiver closed under the request rejects it with `Unavailable` (`receiver closed`), which Vector retries, and none of its events were queued. A request with more events than `recv_buffer_size` cannot be reserved at once, so it is queued one event at a time. If the receiver closes part-way, the events queued arrive again when Vector retries the request.

A `PushEvents` goes through the same intake as a native push: refused with `Unavailable` while the pressure governor holds intake (`GrpcTransport::with_pressure`), and counted in `transport_received_events_total` and `transport_received_bytes_total` (the JSON queued for `recv`) once queued. A refusal because the receiver closed counts in `transport_refused_total`.

Metric events and events with nothing in them are skipped rather than queued, and a push of those alone is answered `OK` while intake is open. `transport_dropped_total{transport="grpc"}` counts them as `reason="metric_event"` and `reason="empty_event"` once their push is answered `OK`.

Armed, a `PushEvents` is held like a native push, over the same registry, ceiling and hold budget, one entry per request: `OK` once its events are released, `Unavailable`, which Vector retries, when any was not delivered or the hold ran out. A request that skipped an event is released no better than `Dropped`. A request larger than `recv_buffer_size` that the receiver closes part-way is answered `Unavailable`, and the events queued still release.

---

## The client

`VectorCompatClient` (the sending side) connects in plaintext through `connect_lazy` and `connect_lazy_within`, which refuse an `https` endpoint when built. `connect_lazy_tls(endpoint, send_timeout_ms, &ClientTlsConfig)` connects over TLS instead, with the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)): profile, trust, CA files, `server_name`, client certificate and pins. The endpoint must be `https://`, and each file is read when the client is built, so a missing file, a file that is not PEM, no trusted root or a certificate without its key fails the call and not the first RPC. The channel runs scalo's rustls client over each stream, as `GrpcTransport` does.

`with_resolver(Arc::new(routes))` dials the endpoint where a `ConnectResolver` says, under the port rule in [http.md](http.md#connect-resolver). TLS and `:authority` keep the endpoint's host. Each send then goes out on a connection of its own, so a changed answer takes the next send.

A dial whose DNS lookup or TCP connect is unfinished at nine tenths of the gRPC transport's default `send_timeout_ms` (30 s) is abandoned, so the call that started it returns an error and the next call dials afresh. `health_check`, a short probe, gives up at the full 30 s. `send_events` has no limit once connected: a Vector source with acknowledgements on holds `PushEvents` open until its own sink has delivered, and cutting that off to retry would push the same events twice.

The client sends an HTTP/2 PING once a connection has read nothing for 30 s and closes the connection when the PING goes unanswered for 30 s more, so a send to a peer that stays connected but stops answering returns an error, and the next call dials afresh. A peer that holds the RPC and still answers the PING is waited on. `VectorCompatClient::connect_lazy_within(endpoint, send_timeout_ms)` sets that limit instead of 30 s, for the dial, the health check and the PING alike (0 = none, with the PING, and a resolver's dial, at 30 s).

`send_records(&[Record])` sends records as events: a JSON object as it is, any other payload as `{"message": <the payload as text>}`. A payload nested past `MAX_PARSE_DEPTH`, or too deeply for a source to decode as an event, isn't sent and comes back in the returned vector, with any record the source refuses for good. A protobuf decoder follows 100 levels, which is 32 nested objects or 48 nested arrays, fewer of each where they mix.

A block goes in requests of at most 4 MB of encoded events, in order, and `with_max_request_bytes(bytes)` changes that. Keep it 1% under the source's message limit, because gzip can add a little. An event over it goes alone. A failure that can clear stops the requests after it, and the source holds the events of those before it, so a resend of the block can duplicate them. Before it fails, a source that took the start of a block and then answers `Unavailable` or `ResourceExhausted` is tried again for up to 2 s.

A permanent refusal of one request is returned once the rest were sent.

A request the source finds too large goes again in halves until it fits, gzipped or not. An event too large by itself is a permanent refusal.

A transform that holds its own source's answer sets it below that hold, so a stalled dial fails while the source can still answer its sender.

---

## Permanent refusals

`send_events_rejected` returns the places in the block each rejected request held, with its status, so a caller dead-letters those events and no others. A request rejected for anything but its size can hold events the source would take. It fails with the gRPC status of a failure that can clear.

`send_events` fails with `TransportError::Send`, which does not say whether a resend can succeed. `send_events_status` fails with the gRPC status instead, and `VectorCompatClient::is_permanent_rejection(&status)` names the refusals no resend clears:

| Code | Permanent | Why |
| --- | --- | --- |
| `DataLoss` | yes | Vector's `vector` source answers it when a sink it feeds rejected the events |
| `InvalidArgument` | yes | the source cannot use the request |
| `OutOfRange` | yes | the request is over the source's message-size limit |
| `ResourceExhausted` for size | yes | the event is over the source's limit once decompressed, holds too many entries, or needs more than the source's whole memory budget. `is_permanent_rejection` reads the message, because the code is shared |
| `Unavailable`, any other `ResourceExhausted` | no | the source is down, busy or shutting down |
| `DeadlineExceeded`, `Cancelled` | no | the send ran out of time, and the source may still take it |
| any other, `Unimplemented`, `PermissionDenied`, `Unauthenticated` included | no | a configuration fault, not these events: dropping them would lose them |

A status carrying a source error is the client's own connection failing, and is never permanent. A caller holding its source releases a permanent refusal `Rejected` (dead-lettered) or `Dropped`, and holds and resends everything else. One it drops counts in `pipeline_dead_letters_dropped_total{reason="rejected"}`, the `transport::DEAD_LETTER_REJECTED` label.

---

Source: [../../crates/scalo/src/sub/transport/vector_compat/](../../crates/scalo/src/sub/transport/vector_compat/).
