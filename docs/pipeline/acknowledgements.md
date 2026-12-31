# Acknowledgements

A source's acknowledgement is what it is told once its records are safe: a Kafka offset commit, a gRPC or HTTP answer. The `BatchEngine` pipeline builder releases it only once every piece built from a block is delivered, dead-lettered with the DLQ's confirmation, or dropped by policy. A failed piece withholds it, so the record is delivered again: duplicates are possible, loss is not.

```rust
engine
    .pipeline(&receiver)
    .shutdown(shutdown)
    .sender(&sender) // what the sink confirms, and what it would refuse
    .run(|batch, _scope| Ok(batch), |out| send(out))
    .await?;
```

Dead letters and the `FilteredDlq` answer are in [acknowledgements-dlq.md](acknowledgements-dlq.md).

---

## Pieces and release

A **piece** is one downstream delivery covering part of a block: each sink call (the whole block, or a sub-block while the governor streams), the block's dead letters, and any piece the sink takes itself. `run_with_pieces` hands the sink a `BlockPieces` for that: a sink that fans out to several destinations, or confirms a write later, takes a piece per destination and reports it when the write lands. A piece dropped without a report counts as `Errored`.

A record the downstream refuses for good only once it is sent goes back through `pieces.refusals()`, an owned handle the sink's future keeps: `refusals.dead_letter(&record, reason)`. When the sink call returns `Ok`, the loop writes them as a dead-letter piece ([Dead letters](acknowledgements-dlq.md#dead-letters)). A failed call discards its refusals, since the retry resends the block, and under `CommitMode::SinkManaged` the sink writes them to the DLQ itself before it releases.

Once every piece has reported, the loop calls `TransportReceiver::release` once with the merged status:

| Merged status | Source |
| --- | --- |
| `Delivered`, `Dropped` or `Rejected` | Released |
| `Errored` | Withheld |

`Rejected` means dead-lettered and the DLQ confirmed it. A release commits Kafka's offset and answers a held push OK. A withheld Kafka source does not commit, so the block is read again after a restart, and the loop stops. A push source answers `UNAVAILABLE` (gRPC) or 503 (HTTP), its sender retries, and the loop goes on.

A push source gives each block a hold deadline (`TransportReceiver::hold_deadline`). A block the sink is still refusing 100 ms before it is released `Errored`, so the sender is answered before its own deadline and retries, and the loop moves to the next block. A pull source has no deadline and keeps the hold-and-retry of the other run loops.

A block the loop stops holding before it is released -- a panic in `process` or the sink, or the run future dropped mid-block by a `select!` or an aborted task -- is released `Errored` as it goes, unless a `SinkManaged` sink took it. A push source answers its sender at once and frees the bytes the request held, rather than keeping them until the transport is dropped. That release runs from a drop, which cannot await, so it is polled once: a custom receiver's `release` does an `Errored` release before its first `.await`, or the block stays unreleased and a WARN says so.

---

## The acknowledgements key

```yaml
kafka:
  acknowledgements:
    enabled: true   # the default
```

The key sits beside the transport's own section: `AnyReceiver::from_config(key)` reads `<key>.kafka.acknowledgements`, `<key>.grpc.acknowledgements`, `<key>.otlp.acknowledgements`, `<key>.http.acknowledgements`, `<key>.file.acknowledgements` or `<key>.signed_files.acknowledgements`, and a transport built from an explicit config takes it with `KafkaTransport::with_acknowledgements`, `GrpcTransport::builder(..).acknowledgements(..)`, `OtlpReceiver::builder(..).acknowledgements(..)`, `HttpTransport::builder(..).acknowledgements(..)`, `FileTransport::with_acknowledgements` or `SignedFileReceiver::open_with`. Only those six sources hold their acknowledgement ([below](#which-sources-hold-it)), and HTTP and file only when their section is present: without one they are off. Under a memory, pipe, syslog or UDP source the key has no effect, and the factory logs one WARN per backend saying so.

- On: the loop arms the source (`AckControl::arm`) before the first `recv`. Kafka then commits each partition only up to its lowest offset not yet released, whatever order releases arrive in, and an `Errored` offset holds the commit below it. Once armed, a push source answers success only on release, and asks for a retry when the hold runs out or it shuts down. Before that it answers at enqueue, so a push that arrives between the server starting and the loop's `arm` is acknowledged with nothing to deliver it. Build a push source armed instead: `armed(true)` on the builder of `GrpcTransport`, `OtlpReceiver` or `HttpTransport` (which needs `acknowledgements(..)` as well), or `AnyReceiver::from_config_armed(key)` and `from_config_with_governor_armed(key, governor)`. The loop's own `arm` then changes nothing.
- Off: the source is released at receipt, before the block is processed. A crash or a failed delivery loses what was released.
- A source with no acknowledgement: released after the pieces, as the other run loops commit.

---

## Which sources hold it

What each source holds, and what the key does under it.

| Source | Holds its acknowledgement | `acknowledgements` under it |
| --- | --- | --- |
| Kafka | Yes, the offset commit | Applied |
| gRPC | Yes, the answer to a push | Applied |
| OTLP | Yes, the answer to an export | Applied |
| HTTP | Yes, when the section is present | Applied, absent is off |
| File, as a source | Yes, when the section is present | Applied, absent saves the highest released |
| Signed files | Yes, each file until all its records are released | Applied, off fails the open |
| Pipe, memory | No | No effect, one WARN |
| Syslog, UDP | No | No effect, one WARN |

An HTTP source holds the answer to a POST: 200 once every record of its body is released, 503 otherwise ([backends-http.md](../transport/backends-http.md#acknowledgement-and-shutdown)). A file source holds the saved read position, moved only past released lines but an `Errored` one, in file order, and following a rotation on Unix ([backends-file.md](../transport/backends-file.md#behaviour)). With no section the highest position released is saved. A pipe or memory source has no acknowledgement to hold, and neither UDP nor a syslog protocol it listens on answers the sender.

A pipeline over a file source with no section reports `best_effort` / `source_cannot_ack`. An app's own HTTP listener that must answer only once its records are delivered uses `Tickets` ([below](#a-hand-rolled-loop)).

---

## The guarantee, as a metric

At start the loop sets `pipeline_delivery_guarantee{guarantee, reason}` to 1:

| `reason` | `guarantee` | When |
| --- | --- | --- |
| `confirmed` | `at_least_once` | The source holds its ack, the sink confirms remotely |
| `sink_confirms_locally` | `at_least_once_local` | The sink confirms a durable local write |
| `sink_cannot_confirm` | `best_effort` | The sink's `Ok` proves nothing more |
| `acks_disabled` | `best_effort` | `acknowledgements.enabled: false` |
| `source_cannot_ack` | `best_effort` | Pipe, memory, syslog or UDP source, or file with no section |
| `unarmed` | `best_effort` | Push source, acks on, loop does not arm it |

A remote confirmation is `SinkConfirmation::Remote`: Kafka, gRPC, OTLP, HTTP with `stored_count`, and a `RoutedSender` whose routes all confirm remotely. `sink_cannot_confirm` includes a pipeline with neither `.sender(&sender)` nor `.sink_confirms(..)`, and `.sink_confirms(..)` declares a custom sink that does confirm. For `unarmed` the source answers at enqueue because its loop does not arm it.

A write to a sink that cannot confirm still counts as delivered: the metric reports the weaker guarantee rather than refusing to run. The other run loops set only the `unarmed` row.

An app with several listeners, each its own source and sink pair, publishes one series per listener with a `listener` label. A pipeline gets one from `.listener(name)` on the builder. An app's own loop calls `EffectiveGuarantee::of(source, sink).publish_for(listener)`. A pipeline with no `.listener` publishes the series without the label, as `publish()` does, so an app that runs several pipelines names each one.

Where one listener's sources go to sinks that confirm differently, `publish_by_source` adds a `source` label:

```rust
EffectiveGuarantee::publish_by_source("grpc", Some(confirmed), [("archived", unconfirmed)]);
```

The series with no `source` covers every record whose source has none of its own. Each call replaces the listener's last set and puts the old series at 0. Call it again after a reload.

---

## A hand-rolled loop

An app with its own receive loop arms the source once before the first `recv`, then releases each block through `SourceAck`:

```rust
use scalo::transport::{DeliveryStatus, SourceAck};

if let Some(control) = receiver.ack_control() {
    control.arm();
}
let batch = receiver.recv(1_000).await?;
let ack = SourceAck::new(&receiver, batch.commit_tokens);
let piece = ack.piece(); // one per table, file or destination
piece.report(DeliveryStatus::Delivered);
ack.release().await?; // seals, awaits the pieces, releases the source
```

A `SourceAck` dropped before its `release` completes -- a panic, or the loop's future dropped mid-block -- releases its block `Errored`, as the pipeline does.

A loop that holds Kafka records across receives before writing them keeps each record's partition lease beside it, taken with `KafkaTransport::lease` when `recv` returns the record. Right before the write it asks `holds`, and discards a record whose lease a revoke has ended: the partition's next owner reads it again from the committed offset, so writing it too duplicates it. The discarded record's share of its block reports `Dropped`. Armed, the transport commits nothing for an offset handed out before its partition's revoke, and the release keeps the copy read again from stalling the partition's commit. See [backends-kafka-receiving.md](../transport/backends-kafka-receiving.md#revokes-and-partition-leases).

An app's own listener, such as an HTTP endpoint that must answer only once its records are delivered, uses `scalo::transport::ack::Tickets`:

- `admit(bytes, deadline)` before queuing a request, refused past the held-byte ceiling unless nothing is held
- `ticket.piece()` for each destination send
- `ticket.outcome().await` for the answer

A `TieredSink` takes a piece with `send_acked(&record, piece)` or `send_batch_acked(&records, piece)`, and reports it once the records are safe: `Delivered` at once on the hot path, and for a spill once a sync covers its entry on disk or the drain delivers it. A full spool under `when_full: block`, a full disk, a failed sync and a quarantine report `Errored`, so the source holds and delivers again. `when_full: drop_newest` reports `Dropped` and `dlq` reports `Rejected`. One piece covers a batch however many entries it spills into. The full table is in [Durable acknowledgements](tiered-sink-spill.md#durable-acknowledgements).

```rust
let ack = SourceAck::new(&receiver, batch.commit_tokens);
tiered.send_batch_acked(&batch.records, ack.piece()).await?;
ack.release().await?; // commits once the spill is synced
```

The release waits up to `sync_interval_ms` (500 ms) plus the flush. Declare the sink with `.sink_confirms(tiered.confirms_delivery())`, which reports `at_least_once_local` when the source holds its acknowledgement and the wrapped sender confirms delivery, and `best_effort` when it doesn't. An `Err` reports `Errored`, a `DeadLetter` included, so screen with `inner().dead_letter_reason` first.

---

## Related

- [acknowledgements-dlq.md](acknowledgements-dlq.md) -- dead letters and a block answered `FilteredDlq`
- [batch-engine-run-loops.md](batch-engine-run-loops.md) -- the run loops
- [dlq-delivery.md](dlq-delivery.md) -- the DLQ's `flush` barrier and confirmed writes
- [../transport/README.md](../transport/README.md) -- `release` and the receive traits
- [`../../crates/scalo/src/sub/worker/engine/pipeline.rs`](../../crates/scalo/src/sub/worker/engine/pipeline.rs)
- [`../../crates/scalo/src/sub/transport/ack.rs`](../../crates/scalo/src/sub/transport/ack.rs)
- [`../../crates/scalo/src/sub/transport/kafka/acks.rs`](../../crates/scalo/src/sub/transport/kafka/acks.rs)

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Dead letters

Dead letters moved to [acknowledgements-dlq.md](acknowledgements-dlq.md#dead-letters).

### A block answered FilteredDlq

A block answered `FilteredDlq` moved to [acknowledgements-dlq.md](acknowledgements-dlq.md#a-block-answered-filtereddlq).

### Source

The source links moved to [Related](#related).
