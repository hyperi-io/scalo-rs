# Transports

The transport layer is the boundary between an app and any message-carrying backend. Apps depend on the traits, and config picks the concrete backend at start, so a binary compiles every transport it may be pointed at. Every backend embeds the [filter engine](filter-engine.md) and its metrics, and W3C trace propagation with the `transport-trace` feature. Each backend is described in [backends.md](backends.md).

| Fact | Value |
| --- | --- |
| Backends | Kafka, gRPC, HTTP, file, pipe, memory, syslog, OTLP |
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

`TransportBase` isn't object-safe because `close()` and `healthcheck()` return `impl Future`, and a receiver's `Token` differs per backend.

`TransportSender::send` returns `impl Future<Output = SendResult> + Send`, a native async fn in a trait, and receivers do the same on `recv` and `commit`. A native async fn in a trait isn't object-safe, because the opaque return type means `Box<dyn TransportSender>` won't compile.

The fix is **enum dispatch**, not `dyn`. A sender the app writes itself goes behind `DynTransportSender`, the boxed-future form every `TransportSender` gets through a blanket impl, as `AnySender::Custom` ([custom.md](custom.md)).

---

## `AnySender` and `AnyReceiver` -- the factory return types

```rust
use scalo::transport::AnySender;

let sender = AnySender::from_config("transport.output").await?;
sender.send("events.land", payload).await;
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

With the `governor` feature, `AnyReceiver::from_config_with_governor(key, &governor)` and `from_transport_config_with_governor(&cfg, &governor)` wire the inbound brake: Kafka pauses assigned partitions, HTTP sheds with 503 and gRPC with `unavailable`.

An input stage that needs the backend's own token type takes a concrete `KafkaTransport` / `GrpcTransport` / etc. directly.

---

## Commit tokens

```rust
pub trait CommitToken: Clone + Send + Sync + Debug + Display + 'static {
    fn as_str(&self) -> String { format!("{self}") }
}
```

Every backend defines its own token (`KafkaToken`, `GrpcToken`,
`FileToken`, etc.). The token has whatever the backend needs to
ack the message -- Kafka offsets, file byte positions, in-memory
sequence numbers. The `Display` impl prints a human-readable form
(e.g. `kafka:events.land:0:12345`, `file:8192`) for logs and DLQ
provenance.

**Commit semantics**: the caller drives commit. Receive a batch, process it, and once every record in it has been delivered or dead-lettered, call `commit(&tokens)` with all of the batch's tokens. Commit no subset while any record of the batch is still undelivered: Kafka commits the highest offset each partition's tokens carry, so a subset commits past an earlier record of that partition the sink has not taken. Token routing back through the same transport is the contract -- commits don't cross transports. Each backend's commit does what's needed:

| Backend | `commit()` effect |
| --- | --- |
| Kafka | Commits consumer offsets |
| gRPC | No-op -- no persistence |
| File | Persists read position to `.pos` sidecar |
| Memory | Advances internal sequence |
| HTTP | No-op -- the server answered when the record was queued |
| Pipe | No-op -- stdin cannot be read again |

## Releasing and closing

`release(&tokens, status)` is `commit` with the merged delivery status of every piece built from the tokens' records. `Delivered`, `Dropped` and `Rejected` release the source, and `Errored` withholds it so the records are delivered again. The default commits when the status allows it.

A source that can hold its acknowledgement exposes `ack_control()` (`AckControl`: `enabled`, `arm`, `held`) and names a `hold_deadline` where a sender waits on it. Kafka armed commits each partition only up to its lowest offset not yet released, so releases may arrive in any order. The `BatchEngine` pipeline builder drives all of this ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md)), and a hand-rolled loop uses `SourceAck`.

Each ack-capable backend reads `acknowledgements.enabled` (default `true`) from `<key>.<type>.acknowledgements`, beside its own section. Only Kafka, gRPC, HTTP and file are ack-capable, HTTP and file only with the section present. Pipe, memory and syslog have nothing to hold, so under those three the section has no effect and the factory warns once per backend ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md#which-sources-hold-it)).

After `close()` on a receiver, `recv` returns the records the source had acknowledged to their senders, then `TransportError::Closed`. A receiving service therefore shuts down with `close()`, then `recv` until `Closed`, then its final flush, and the `BatchEngine` run loops do this at shutdown ([../pipeline/batch-engine-run-loops.md](../pipeline/batch-engine-run-loops.md#shutdown)).

The memory transport, and a gRPC or HTTP server that is unarmed or has acknowledgements off, hold acknowledged records until `recv` takes them. An armed gRPC or HTTP server has acknowledged nothing it still queues: `recv` returns those records too, and each push is answered once its records are released, or refused for a retry at the drain deadline (gRPC) or `max_hold_ms` (HTTP) ([backends.md](backends.md#grpc)). Kafka and file report `Closed` at once and re-deliver what was not committed. Pipe acknowledges nothing, and reports `Closed` at once too.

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
    pub headers: Vec<(String, Vec<u8>)>,
    pub metadata: RecordMeta,               // timestamp_ms + format
}
```

Generic over `Token` -- pinned to the receiving transport. Payload is
raw bytes, parsed by the app. Format auto-detected from the first
byte (`{`/`[` -> JSON, `0x80..0x9f`/`0xdc..0xdf` -> MsgPack). See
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

`RoutedSender` wraps N `AnySender`s in a `HashMap<String, AnySender>` plus an optional default. `send(destination, payload)` picks the backend by destination. It suits a stage that originates data and routes per record, and a sink stage sends 1:1. See [routing.md](routing.md).

---

## API surface

The public items of the `transport` module, each with its job.

<details><summary>All 24 items</summary>

| Item | Purpose |
| --- | --- |
| `TransportBase` | `close`, `is_healthy`, `name`, `healthcheck` |
| `TransportBase::delivery_guarantee()` | `Acknowledged`, `Written` or `FireAndForget` |
| `TransportSender::send(destination, payload)` | async send, returns `SendResult` |
| `TransportSender::send_batch_by(&records, deadline)` | a block answered by a deadline |
| `TransportSender::confirms_delivery()` | what an `Ok` proves |
| `TransportSender::dead_letter_reason(&record)` | which records it would dead-letter |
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

`send_batch_by` returns `Backpressured` once the `tokio::time::Instant` deadline passes, and every transport must report `delivery_guarantee()`. `HoldLadder` is covered in [backends.md](backends.md#hold-ladder) and `SendResult`'s `Ok`, `Backpressured`, `RetryAfter`, `Reject`, `FilteredDlq` and `Fatal` in [custom.md](custom.md#what-a-send-answers). `TransportConfig`'s `delivery: ack | flush | none` (default `ack`) rejects a sender below it.

`TransportType` is `Kafka`, `Grpc`, `Memory`, `File`, `Pipe`, `Http`, `Syslog`, `Otlp` or `Custom(name)`. An app's own sender is built from config by type name with `register_sender(name, constructor)`, as `AnySender::Custom` over `DynTransportSender` ([custom.md](custom.md)).

Source: [../../src/transport/](../../src/transport/) -- particularly
[mod.rs](../../src/transport/mod.rs),
[traits.rs](../../src/transport/traits.rs),
[factory.rs](../../src/transport/factory.rs),
[routed.rs](../../src/transport/routed.rs).

---

## Related

- [backends.md](backends.md) -- seven concrete backends, config and deps
- [syslog.md](syslog.md) -- syslog sent over TCP, TLS, UDP and RELP, received over TCP, TLS and UDP
- [grpc.md](grpc.md) -- gRPC `send_batch` blocks joined into one call
- [http.md](http.md) -- HTTP sending: credentials, framing, failover, proxy, status answers
- [otlp.md](otlp.md) -- OTLP log records to a collector, send only
- [filter-engine.md](filter-engine.md) -- tiered [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) filtering
- [routing.md](routing.md) -- `RoutedSender` for originators
- [custom.md](custom.md) -- writing a custom sender, the delivery guarantee
- [../auto-wiring.md](../auto-wiring.md) -- factory in the pillar model
- [../integration.md](../integration.md) -- ServiceApp wiring recipe
- [../feature-flags.md](../feature-flags.md) -- per-backend features
- [../pipeline/dlq.md](../pipeline/dlq.md) -- DLQ sinks
