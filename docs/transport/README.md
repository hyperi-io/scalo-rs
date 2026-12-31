# Transports

The transport layer is the boundary between an app and any message-carrying backend. Apps depend on the traits, and config picks the concrete backend at start, so a binary compiles every transport it may be pointed at. Every backend embeds the [filter engine](filter-engine.md). Every backend but memory emits transport metrics, and Kafka, gRPC and HTTP propagate W3C trace context with the `transport-trace` feature. Each backend is described in [backends.md](backends.md).

| Fact | Value |
| --- | --- |
| Backends | Kafka, gRPC, HTTP, file, pipe, memory, syslog, OTLP, one-way UDP, signed files |
| Picked by | config, at start |
| Features | `transport-<name>`, one per backend |
| Dispatch | `AnySender` and `AnyReceiver` enums |
| Delivery | `delivery_guarantee()` on each backend |

Four traits stack: sender and receiver each extend `TransportBase`, and `Transport` is the blanket impl for a type that is both.

```mermaid
classDiagram
    direction LR
    accTitle: L4 Detail -- Transport traits
    accDescr: TransportSender and TransportReceiver each extend TransportBase, which carries close, is_healthy, name, healthcheck and delivery_guarantee. Transport extends both through a blanket impl.
    class TransportBase {
        <<trait>>
        +close()
        +is_healthy()
        +name()
        +healthcheck()
        +delivery_guarantee()
    }
    class TransportSender {
        <<trait>>
        +send(destination, payload)
        +send_batch(records)
        +send_batch_each(records)
        +send_batch_by(records, deadline)
    }
    class TransportReceiver {
        <<trait>>
        +recv(max) WorkBatch
        +commit(tokens)
    }
    class Transport {
        <<trait>>
    }
    TransportBase <|-- TransportSender
    TransportBase <|-- TransportReceiver
    TransportSender <|-- Transport : blanket impl
    TransportReceiver <|-- Transport : blanket impl
```

*Figure 1. L4 Detail -- Transport traits. An arrow points at the trait a trait extends.* Up: [L3 Components -- scalo](../architecture.md).

## Trait architecture

Each trait adds one job to the one it extends.

| Trait | Adds | Object-safe |
| --- | --- | --- |
| `TransportBase` | `close()`, `is_healthy()`, `name()`, `healthcheck()` | no |
| `TransportSender` | `send(destination, payload)` and `send_batch` | not through `dyn` |
| `TransportReceiver` | `recv` and `commit`, with `type Token: CommitToken` | no |
| `Transport` | nothing, a blanket impl for sender plus receiver | - |

`TransportBase` isn't object-safe because `close()` and `healthcheck()` return `impl Future`. `TransportReceiver` adds an associated `Token` type that differs per backend.

`TransportSender::send` returns `impl Future<Output = SendResult> + Send`, a native async fn in a trait, and receivers do the same on `recv` and `commit`. A native async fn in a trait isn't object-safe, because the opaque return type means `Box<dyn TransportSender>` won't compile.

The fix is **enum dispatch**, not `dyn`. A sender the app writes itself goes behind `DynTransportSender`, the boxed-future form every `TransportSender` gets through a blanket impl, as `AnySender::Custom` ([custom.md](custom.md)).

---

## `AnySender` and `AnyReceiver` -- the factory return types

```rust
use scalo::transport::{AnySender, TransportSender};

let sender = AnySender::from_config("transport.output").await?;
let sent = sender.send("events.land", payload).await;
```

`AnySender` is an enum, one variant per backend, gated by feature
flag. It implements `TransportSender` by matching on the variant
and delegating. Static dispatch, no vtable, no `Box`.

`from_config(key).await` reads the `TransportConfig` at the given
cascade key, picks the backend from `transport_type`, and constructs
it. The call is **async** -- backends like Kafka and gRPC do socket
work during construction. Forgetting the `.await` is a compile error.

`from_transport_config(&cfg).await` is the non-cascade variant for
tests or apps that build the config struct by hand.

```rust
use scalo::transport::{AnyReceiver, TransportReceiver};

let receiver = AnyReceiver::from_config("transport.input").await?;
let batch = receiver.recv(100).await?;
// process batch.records and route batch.dlq_entries before committing
receiver.commit(&batch.commit_tokens).await?;
```

`AnyReceiver` is the receive-side mirror, with the same `from_config` and `from_transport_config` constructors. `recv` wraps each backend token in the matching `AnyToken` variant, and `commit` routes those tokens back to the backend that issued them. `AnyToken` is `#[non_exhaustive]`, so a `match` on it needs a wildcard arm.

With the `governor` feature, `AnyReceiver::from_config_with_governor(key, &governor)` and `from_transport_config_with_governor(&cfg, &governor)` wire the inbound brake: Kafka pauses assigned partitions, HTTP sheds with 503, gRPC with `unavailable`, OTLP with the one of those its protocol has, syslog stops its TCP and TLS reads and drops datagrams, and UDP rejects new messages.

An input stage that needs the backend's own token type takes a concrete `KafkaTransport` / `GrpcTransport` / etc. directly.

---

## Commit tokens

```rust
pub trait CommitToken: Clone + Send + Sync + Debug + Display + 'static {
    fn as_str(&self) -> String { format!("{self}") }
}
```

Every backend defines its own token (`KafkaToken`, `GrpcToken`,
`FileToken`, etc.). `Display` prints it
(e.g. `kafka:events.land:0:12345`, `file:8192`) for logs and DLQ
provenance.

**Commit semantics**: the caller drives commit. Receive a batch, process it, and once every record in it has been delivered or dead-lettered, call `commit(&tokens)` with all of the batch's tokens. Commit no subset while any record of the batch is still undelivered: Kafka commits the highest offset each partition's tokens carry, so a subset commits past an earlier record of that partition the sink has not taken. Tokens go back to the transport they came from. A source that holds its acknowledgement is answered by [`release`](#releasing-and-closing), never by `commit`:

| Backend | `commit()` effect |
| --- | --- |
| Kafka | Commits consumer offsets |
| gRPC | No-op, nothing is kept -- `release` answers a held push |
| File | Persists read position to `.pos` sidecar |
| Memory | Advances internal sequence |
| HTTP | No-op -- `release` answers a held POST |
| OTLP | No-op -- `release` answers a held request |
| Pipe | No-op -- stdin cannot be read again |
| UDP | No-op -- nothing goes back to the sender |
| Signed files | Finishes a file once all its records are committed |

### Releasing and closing

`release(&tokens, status)` is `commit` with the merged delivery status of every piece built from the tokens' records. `Delivered`, `Dropped` and `Rejected` release the source, and `Errored` withholds it so the records are delivered again. The default commits when the status allows it.

A source that can hold its acknowledgement exposes `ack_control()` (`AckControl`: `enabled`, `arm`, `held`) and names a `hold_deadline` where a sender waits on it. Kafka armed commits each partition only up to its lowest offset not yet released, so releases may arrive in any order. The `BatchEngine` pipeline builder drives all of this ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md)), and a hand-rolled loop uses `SourceAck`.

Each ack-capable backend reads `acknowledgements.enabled` (default `true`) from `<key>.<section>.acknowledgements`, with `signed_files` as the section of `type: signed-files`. Only Kafka, gRPC, OTLP, HTTP, file and signed files are ack-capable, HTTP and file only with the section present. Signed files don't open with it off. Pipe, memory, syslog and UDP have nothing to hold, so under those four the section has no effect and the factory warns once per backend ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md#which-sources-hold-it)).

After `close()` on a receiver, `recv` returns the records the source had acknowledged to their senders, then `TransportError::Closed`. A receiving service therefore shuts down with `close()`, then `recv` until `Closed`, then its final flush, and the `BatchEngine` run loops do this at shutdown ([../pipeline/batch-engine-run-loops.md](../pipeline/batch-engine-run-loops.md#shutdown)).

The memory transport, and a gRPC, OTLP or HTTP server that is unarmed or has acknowledgements off, hold acknowledged records until `recv` takes them. An armed gRPC, OTLP or HTTP server has acknowledged nothing it still queues: `recv` returns those records too, and each push is answered once its records are released, or rejected for a retry at the drain deadline (gRPC) or `max_hold_ms` (HTTP, OTLP) ([backends-grpc-receiving.md](backends-grpc-receiving.md#batches-and-shutdown)). Kafka, file and signed files report `Closed` at once and re-deliver what was not committed. Pipe acknowledges nothing and reports `Closed` at once too. Syslog and UDP acknowledge nothing either, and `recv` returns what they had queued first.

---

## `WorkBatch<Token>` -- what `recv` returns

```rust
pub struct WorkBatch<T: CommitToken> {
    pub records: Vec<Record>,
    pub commit_tokens: Vec<T>,              // source acks for the whole block
    pub dlq_entries: Vec<FilteredDlqEntry>, // inbound `action: dlq` matches
}

pub struct Record {
    pub payload: Bytes,                     // refcounted, zero-copy
    pub key: Option<Arc<str>>,              // routing destination
    pub headers: Vec<Header>,               // (Arc<str>, Bytes) pairs
    pub metadata: RecordMeta,               // timestamp_ms + format
}
```

Generic over `Token` -- pinned to the receiving transport. Payload is
raw bytes, parsed by the app. `PayloadFormat::detect` reads a payload as MsgPack when its first byte is `0x80..=0x9f` or `0xdc..=0xdf` and it isn't valid UTF-8, and anything else as JSON. See
[../pipeline/dlq.md](../pipeline/dlq.md) for how messages flow
into the DLQ when downstream processing fails.

`commit_tokens.len()` is not tied to `records.len()`: it includes the tokens of records an inbound filter removed, and a fan-out transform can change the record count without touching the acks. Commit `commit_tokens` once the whole block is handled.

A backend collects `Message<Token>` values (`key`, `payload: Bytes`, `token`, `timestamp_ms`, `format`, `headers`) into a `RecvBatch`, which converts into a `WorkBatch` through `From`, headers carried onto each `Record`.

---

## Filter engine -- embedded, not bolted on

Every backend wires the filter engine on construction. Inbound
filters drop or DLQ-stage messages inside `recv()` before the caller
ever sees them, and outbound filters do the same on `send()`. Filters
that match `action: dlq` don't route to a DLQ directly -- they come back
**inline** in `recv()`'s `WorkBatch.dlq_entries`, which the caller routes:

```rust
let batch = transport.recv(100).await?;
for entry in batch.dlq_entries {
    dlq.send(DlqEntry::new("filter", entry.reason, entry.payload)).await?;
}
process(batch.records).await;
```

With no inbound filter configured, `dlq_entries` is empty. Full design and tier model in [filter-engine.md](filter-engine.md).

---

## Routing

`RoutedSender` wraps N `AnySender`s in a `HashMap<String, AnySender>` plus an optional default. `send(destination, payload)` picks the backend by destination. It suits a stage that originates data and routes per record, and a sink stage sends 1:1. See [routing.md](routing.md).

---

## API surface

The public items of the `transport` module, each with its job.

<details><summary>Traits, factories and message types</summary>

| Item | Purpose |
| --- | --- |
| `TransportBase` | `close`, `is_healthy`, `name`, `healthcheck` |
| `TransportBase::delivery_guarantee()` | `Acknowledged`, `Written` or `FireAndForget` |
| `TransportSender::send(destination, payload)` | async send, returns `SendResult` |
| `TransportSender::send_batch_each(&records)` | a block answered with one `SendResult` per record |
| `TransportSender::send_batch_by(&records, deadline)` | a block answered by a deadline |
| `TransportSender::confirms_delivery()` | what an `Ok` proves |
| `TransportSender::dead_letter_reason(&record)` | which records it would dead-letter |
| `TransportSender::has_dead_letter_filter()` | whether it has an outbound `dlq` filter |
| `TransportSender::needs_refresh(&cause)` and `refresh()` | whether a `Fatal` cause is a stale connection or credential, and how to renew it, for the sink stack to refresh once and send again |
| `TransportReceiver::recv(max)` | async batch receive, a `WorkBatch<Token>` |
| `TransportReceiver::commit(&tokens)` | ack tokens through the same transport |
| `TransportReceiver::release(&tokens, status)` | ack with the merged delivery status |
| `TransportReceiver::ack_control()` | the acknowledgement controls |
| `TransportReceiver::hold_deadline(&tokens)` | when a waiting sender must be answered |
| `ack::{AcknowledgementsConfig, SourceAck, Tickets}` | the config key, a hand release, admission |
| `hold::{HoldLadder, hold_budget}` | each hop's hold and deadline by depth |
| `CommitToken` | `Clone + Send + Sync + Debug + Display`, `as_str()` |
| `Transport` | blanket impl for sender plus receiver |
| `AnySender::from_config(key).await` | the async cascade factory |
| `AnySender::from_transport_config(&cfg).await` | the factory from a struct |
| `AnyReceiver::from_config(key).await` | the receive-side factory |
| `AnyToken` | a type-erased token, `#[non_exhaustive]` |
| `RoutedSender::from_route_configs(routes, default)` | the async per-key routing factory |
| `WorkBatch<Token>` and `Record` | records, source acks and inline DLQ entries |
| `Message<Token>` | payload, key, token, timestamp and format |
| `SendResult` | what a send returns, six variants |
| `TransportConfig` | the factory's config struct |

</details>

`send_batch_each` returns one `SendResult` per record in record order, so a caller dead-letters a record answered `Reject` or `FilteredDlq` and sends again the records left unsent. `send_batch_by` returns `Backpressured` once the `tokio::time::Instant` deadline passes, and every transport must report `delivery_guarantee()`. `HoldLadder` is covered in [backends-grpc-holds.md](backends-grpc-holds.md#hold-ladder) and `SendResult`'s `Ok`, `Backpressured`, `RetryAfter`, `Reject`, `FilteredDlq` and `Fatal` in [custom.md](custom.md#what-a-send-answers). `TransportConfig`'s `delivery: ack | flush | none` (default `ack`) rejects a sender below it.

`TransportType` is `Kafka`, `Grpc`, `Memory`, `File`, `Pipe`, `Http`, `Syslog`, `Udp`, `SignedFiles`, `Otlp` or `Custom(name)`. An app's own sender is built from config by type name with `register_sender(name, constructor)`, as `AnySender::Custom` over `DynTransportSender` ([custom.md](custom.md)).

Source: [../../crates/scalo/src/sub/transport/](../../crates/scalo/src/sub/transport/) -- particularly
[mod.rs](../../crates/scalo/src/sub/transport/mod.rs),
[traits.rs](../../crates/scalo/src/sub/transport/traits.rs),
[factory.rs](../../crates/scalo/src/sub/transport/factory.rs),
[routed.rs](../../crates/scalo/src/sub/transport/routed.rs).

---

## Related

<details>
<summary>Related pages</summary>

- [backends.md](backends.md) -- the concrete backends, config and deps
- [backends-kafka.md](backends-kafka.md) -- Kafka setup, providers, TLS and the security floor
- [backends-kafka-sending.md](backends-kafka-sending.md) -- Kafka `send_batch`, header caps, topic creation
- [backends-kafka-receiving.md](backends-kafka-receiving.md) -- Kafka `recv`, `commit`, acknowledgements, partition leases
- [backends-kafka-lag.md](backends-kafka-lag.md) -- Kafka lag and statistics series
- [backends-kafka-outages.md](backends-kafka-outages.md) -- broker outages, refused credentials, testing against a broker
- [backends-grpc.md](backends-grpc.md) -- gRPC setup, sending, failures, connect resolver
- [backends-grpc-receiving.md](backends-grpc-receiving.md) -- the gRPC server: TLS, limits, batches, shutdown
- [backends-grpc-holds.md](backends-grpc-holds.md) -- held responses and the hold ladder
- [backends-grpc-vector-compat.md](backends-grpc-vector-compat.md) -- the Vector-compat shim
- [backends-file.md](backends-file.md) -- the file backend, rotation, durability
- [backends-http.md](backends-http.md) -- the HTTP backend, receive limits, acknowledgement
- [syslog.md](syslog.md) -- syslog sent over TCP, TLS, UDP and RELP, the message format and config
- [syslog-failures.md](syslog-failures.md) -- how each syslog connection failure answers, RELP, the connect resolver
- [listener-buffers.md](listener-buffers.md) -- the receive buffer of the TCP receivers, and binding your own
- [syslog-receiving.md](syslog-receiving.md) -- the syslog listeners, who they let in, UDP loss
- [grpc.md](grpc.md) -- gRPC `send_batch` blocks joined into one call
- [http.md](http.md) -- HTTP sending: credentials, framing, failover, proxy, status answers
- [http-counted-answer.md](http-counted-answer.md) -- HTTP answers that count the records delivered, dropped by a filter or dead-lettered
- [otlp.md](otlp.md) -- OTLP log records and metrics to a collector
- [otlp-receiving.md](otlp-receiving.md) -- OTLP over gRPC and HTTP on one port, as a transport or a service
- [udp.md](udp.md) -- records one way over UDP, what repair covers and what was lost
- [signed-files.md](signed-files.md) -- records in signed files over a one-way link, and what never came
- [filter-engine.md](filter-engine.md) -- tiered [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) filtering
- [filter-config.md](filter-config.md) -- filter rules, tier gates, the budget, reload
- [filter-engine-api.md](filter-engine-api.md) -- the filter API, where each backend embeds it, tests
- [routing.md](routing.md) -- `RoutedSender` for originators
- [routing-sends.md](routing-sends.md) -- named destinations, fan-out and batches
- [custom.md](custom.md) -- writing a custom sender, the delivery guarantee
- [delivery-path.md](delivery-path.md) -- inline delivery, the gRPC fan-in buffer, the benched alternatives
- [parallel-fanout.md](parallel-fanout.md) -- the parked parallel fan-out design and its numbers
- [../auto-wiring.md](../auto-wiring.md) -- factory in the pillar model
- [../integration.md](../integration.md) -- ServiceApp wiring recipe
- [../feature-flags.md](../feature-flags.md) -- per-backend features
- [../pipeline/dlq.md](../pipeline/dlq.md) -- DLQ sinks

</details>
