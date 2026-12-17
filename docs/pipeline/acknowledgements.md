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

---

## Pieces and release

A **piece** is one downstream delivery covering part of a block: each sink call (the whole block, or a sub-block while the governor streams), the block's dead letters, and any piece the sink takes itself. `run_with_pieces` hands the sink a `BlockPieces` for that: a sink that fans out to several destinations, or confirms a write later, takes a piece per destination and reports it when the write lands. A piece dropped without a report counts as `Errored`.

A record the downstream refuses for good only once it is sent goes back through `pieces.refusals()`, an owned handle the sink's future keeps: `refusals.dead_letter(&record, reason)`. When the sink call returns `Ok`, the loop writes them as a dead-letter piece ([below](#dead-letters)). A failed call discards its refusals, since the retry resends the block, and under `CommitMode::SinkManaged` the sink writes them to the DLQ itself before it releases.

Once every piece has reported, the loop calls `TransportReceiver::release` once with the merged status:

| Merged status | Source |
| --------------- | -------- |
| `Delivered`, `Dropped`, `Rejected` (dead-lettered, and the DLQ confirmed it) | Released: Kafka commits, a held push is answered OK |
| `Errored` | Withheld. Kafka does not commit, so the block is read again after a restart, and the loop stops. A push source answers `UNAVAILABLE` (gRPC) or 503 (HTTP), its sender retries, and the loop goes on |

A push source gives each block a hold deadline (`TransportReceiver::hold_deadline`). A block the sink is still refusing 100 ms before it is released `Errored`, so the sender is answered before its own deadline and retries, and the loop moves to the next block. A pull source has no deadline and keeps the hold-and-retry of the other run loops.

A block the loop stops holding before it is released -- a panic in `process` or the sink, or the run future dropped mid-block by a `select!` or an aborted task -- is released `Errored` as it goes. A push source answers its sender at once and frees the bytes the request held, rather than keeping them until the transport is dropped. That release runs from a drop, which cannot await, so it is polled once: a custom receiver's `release` does an `Errored` release before its first `.await`, or the block stays unreleased and a WARN says so.

---

## The acknowledgements key

```yaml
kafka:
  acknowledgements:
    enabled: true   # the default
```

The key sits beside the transport's own section: `AnyReceiver::from_config(key)` reads `<key>.kafka.acknowledgements`, `<key>.grpc.acknowledgements`, `<key>.http.acknowledgements` or `<key>.file.acknowledgements`, and a transport built from an explicit config takes it with `KafkaTransport::with_acknowledgements`, `GrpcTransport::builder(..).acknowledgements(..)`, `HttpTransport::builder(..).acknowledgements(..)` or `FileTransport::with_acknowledgements`. Only those four sources hold their acknowledgement ([below](#which-sources-hold-it)), and HTTP and file only when their section is present: without one they are off. Under a memory, pipe or syslog source the key has no effect, and the factory logs one WARN per backend saying so.

- On: the loop arms the source (`AckControl::arm`) before the first `recv`. Kafka then commits each partition only up to its lowest offset not yet released, whatever order releases arrive in, and an `Errored` offset holds the commit below it. A push source answers its sender only on release, once armed. Before that it answers at enqueue, so a push that arrives between the server starting and the loop's `arm` is acknowledged with nothing to deliver it. Build a push source armed instead: `GrpcTransport::builder(..).armed(true)`, `HttpTransport::builder(..).armed(true)`, or `AnyReceiver::from_config_armed(key)` and `from_config_with_governor_armed(key, governor)`. The loop's own `arm` then changes nothing.
- Off: the source is released at receipt, before the block is processed. A crash or a failed delivery loses what was released.
- A source with no acknowledgement: released after the pieces, as the other run loops commit.

---

## Which sources hold it

| Source | Holds its acknowledgement | `acknowledgements` under it |
| --- | --- | --- |
| Kafka | Yes: the offset commit | Applied |
| gRPC | Yes: the answer to a push | Applied |
| HTTP | Yes, when the section is present: the answer to a POST, 200 once every record of its body is released, 503 otherwise ([backends.md](../transport/backends.md#http)) | Applied. Absent, off |
| File, as a source | Yes, when the section is present: the saved read position, moved only past lines delivered, in file order, and following a rotation on Unix ([backends.md](../transport/backends.md#file)) | Applied. Absent, the highest position released is saved |
| Pipe, memory | No: there is no acknowledgement to hold | No effect, one WARN |
| Syslog | No: no syslog protocol it listens on answers the sender | No effect, one WARN |

A pipeline over a file source with no section reports `best_effort` / `source_cannot_ack`. An app's own HTTP listener that must answer only once its records are delivered uses `Tickets` ([below](#a-hand-rolled-loop)).

---

## Dead letters

With `BatchEngine::with_dlq(Arc<Dlq>)`, a block's dead letters -- inbound filter matches, entries `process` adds, and records the sink would refuse -- are one piece, written with `Dlq::write_confirmed`. It reports `Rejected` once a DLQ backend holds them, so the source is never released for a dead letter the DLQ does not hold. A write that fails is retried with backoff (`pipeline_retries_total{stage="dlq"}`) while the block stays held, until it lands, the hold deadline comes, or the retry window after shutdown closes. It reports `Errored` at once only when the DLQ's drain has exited. The answer covers this block's own write, so a refusal of another writer's entries never reaches it ([dlq.md](dlq.md#queue-admission-semantics)).

An entry no DLQ backend can ever hold -- over a Kafka-only DLQ's `message.max.bytes` as written -- is left out of the write (`Dlq::refusal`), dropped, and counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`, and its piece reports `Dropped`. No retry could land it, and holding it would pin a Kafka partition's commit for good. One its broker refuses for size after the write is dropped and counted the same way (`DlqError::Refused`). A disabled DLQ reports `Dropped` and counts each in `pipeline_dead_letters_dropped_total{reason}`, where `reason` is `dead_letter` for one an inbound filter or `process` produced, `rejected` for one the sink handed back.

A sender names the records it would dead-letter rather than send (`TransportSender::dead_letter_reason`): Kafka names a record over `message.max.bytes` less 128 bytes of framing, gRPC one over `max_message_size` on its own, and every in-tree sender an outbound `dlq` filter match. The sender answers such a record `FilteredDlq` without writing it anywhere, and a gRPC block leaves it out and answers `FilteredDlq` for the block, so `.sender(&sender)` has the loop take them out of the block before the sink is called. Without a DLQ they go through `FilterDlqPolicy::Route` when one is set. Otherwise they are dropped, counted in `pipeline_dead_letters_dropped_total{reason}`, and the block releases `Dropped`, never `Delivered`.

An app whose sink writes to a scalo transport passes that transport with `.sender(&sender)`. Without it nothing screens the block, and `send_batch` answers `FilteredDlq` for a block it dead-lettered a record from ([below](#a-block-answered-filtereddlq)). A sink that is not a transport -- a database writer that rejects a record itself -- has no transport screen to miss, and declares what its `Ok` proves with `.sink_confirms(..)` instead. A pipeline with neither logs one WARN at start and reports `best_effort` / `sink_cannot_confirm` (below).

Without a DLQ, entries from filters and `process` go through the `FilterDlqPolicy` as in the other run loops. `Route` reports `Rejected` once its closure returns `Ok`, which does not prove the entry is durable. `with_dlq` does. An engine already behind an `Arc`, as `ServiceRuntime` hands it out, takes both through `set_dlq` and `set_filter_dlq_policy` before its first run.

---

## A block answered FilteredDlq

`send_batch` answers `FilteredDlq` when it sent every record it could and dead-lettered at least one, written nowhere. Kafka does this for a record a broker or topic ceiling refuses below the producer's own, gRPC for a record over `max_message_size` or an outbound `dlq` filter match, and the trait's per-record default for any record its `send` refuses. The answer says the block holds a dead letter. It does not say which record, so the caller cannot write that record to a DLQ from the answer alone, and the block is never released `Delivered`.

To keep the record:

- Screen first. Every record `dead_letter_reason` names is taken out before the send, which is what `.sender(&sender)` does. That covers the size ceilings a sender knows and every outbound `dlq` filter.
- Send per record when the block comes back `FilteredDlq`. The single record answered `FilteredDlq` is the dead letter: hand it back through `pieces.refusals()`. Resending repeats the records already sent: duplicates, never loss. `SinkStack` and the tiered sink's drain do this themselves.
- Otherwise hold the block and fail the sink call, so the source is not released.

---

## The guarantee, as a metric

At start the loop sets `pipeline_delivery_guarantee{guarantee, reason}` to 1:

| `guarantee` | `reason` | When |
| ------------- | ---------- | ------ |
| `at_least_once` | `confirmed` | The source holds its ack and the sink confirms remotely (`SinkConfirmation::Remote`: Kafka, gRPC) |
| `at_least_once_local` | `sink_confirms_locally` | The sink confirms a durable local write |
| `best_effort` | `sink_cannot_confirm` | The sink's `Ok` proves nothing more, including a pipeline with neither `.sender(&sender)` nor `.sink_confirms(..)`. `.sink_confirms(..)` declares a custom sink that does |
| `best_effort` | `acks_disabled` | `acknowledgements.enabled: false` |
| `best_effort` | `source_cannot_ack` | Pipe, memory or syslog source, or a file source with no section |
| `best_effort` | `unarmed` | A push source with acknowledgements on, run by a loop that does not arm it, so it answers at enqueue |

A write to a sink that cannot confirm still counts as delivered: the metric reports the weaker guarantee rather than refusing to run. The other run loops set only the `unarmed` row.

An app with several listeners, each its own source and sink pair, publishes one series per listener with a `listener` label. A pipeline gets one from `.listener(name)` on the builder. An app's own loop calls `EffectiveGuarantee::of(source, sink).publish_for(listener)`. A pipeline with no `.listener` publishes the series without the label, as `publish()` does, so an app that runs several pipelines names each one.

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

A loop that holds Kafka records across receives before writing them keeps each record's partition lease beside it, taken with `KafkaTransport::lease` when `recv` returns the record. Right before the write it asks `holds`, and discards a record whose lease a revoke has ended: the partition's next owner reads it again from the committed offset, so writing it too duplicates it. The discarded record's share of its block reports `Dropped`. Armed, the transport commits nothing for an offset handed out before its partition's revoke, and the release keeps the copy read again from stalling the partition's commit. See [../transport/backends.md](../transport/backends.md#kafka).

An app's own listener, such as an HTTP endpoint that must answer only once its records are delivered, uses `scalo::transport::ack::Tickets`:

- `admit(bytes, deadline)` before queuing a request, refused past the held-byte ceiling unless nothing is held
- `ticket.piece()` for each destination send
- `ticket.outcome().await` for the answer

A `TieredSink` takes a piece with `send_acked(&record, piece)` or `send_batch_acked(&records, piece)`, and reports it once the records are safe: `Delivered` at once on the hot path, and for a spill once a sync covers its entry on disk or the drain delivers it. A full spool or disk, a failed sync and a quarantine report `Errored`, so the source holds and delivers again. One piece covers a batch however many entries it spills into. [tiered-sink.md](tiered-sink.md#durable-acknowledgements) has the full table.

```rust
let ack = SourceAck::new(&receiver, batch.commit_tokens);
tiered.send_batch_acked(&batch.records, ack.piece()).await?;
ack.release().await?; // commits once the spill is synced
```

The release waits up to `sync_interval_ms` (500 ms) plus the flush. Declare the sink with `.sink_confirms(tiered.confirms_delivery())`, which reports `at_least_once_local`. An `Err` reports `Errored`, a `DeadLetter` included, so screen with `inner().dead_letter_reason` first.

---

## Source

- [`../../src/worker/engine/pipeline.rs`](../../src/worker/engine/pipeline.rs)
- [`../../src/transport/ack.rs`](../../src/transport/ack.rs)
- [`../../src/transport/kafka/acks.rs`](../../src/transport/kafka/acks.rs)

## Related

- [batch-engine.md](batch-engine.md) -- the run loops
- [dlq.md](dlq.md) -- the DLQ and its `flush` barrier
- [../transport/README.md](../transport/README.md) -- `release` and the receive traits
