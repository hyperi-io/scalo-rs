# Batch Engine Run Loops

The async loops that drive a [batch engine](batch-engine.md) from a `TransportReceiver`, how they shut down, and the pipeline builder that holds each block's source acknowledgement until it is delivered.

---

## Run loops

Four async methods drive the engine from a `TransportReceiver`, one `WorkBatch` at a time: `recv`, route inline DLQ entries, `process`, the sink, then the commit. They need the `transport` feature, and `run_governed` also needs `governor`.

| Method | `process` receives | The sink gets | Use |
| --- | --- | --- | --- |
| `run_governed` | `WorkBatch` | Byte-budget sub-blocks, or the whole block | The default for a self-regulating app |
| `run_workbatch` | `WorkBatch` | The whole block | On-demand parse |
| `run_workbatch_parsed` | `ParsedBatch` | The whole block | The driver pre-parses the block |
| `run_workbatch_streaming` | `WorkBatch` | Sub-blocks of a caller-supplied byte size | Peak memory bounded to one sub-block |

`run_governed` sends byte-budget sub-blocks with the governor on, and the whole block with it off. `run_workbatch` is for a transform that calls `codec::parse` when it needs a field. `run_workbatch_parsed` hands `process` a `ParsedBatch` (records, parsed payloads, `FieldInterner`), pre-parsed on the pool.

`process` must keep the block's `commit_tokens` (`WorkBatch::map_records` does). `CommitMode::Auto` has the engine commit them once the sink takes the block, and `CommitMode::SinkManaged` leaves the commit to the sink, which lets it defer until a downstream write lands. A `SinkManaged` sink is also handed a block with every record filtered out, for its tokens. The sub-block paths take `Auto` only. The optional ticker fires inside the loop's `biased` `select!`, after the shutdown arm.

`process` runs in `block_in_place` on multi-thread runtimes, inline otherwise.

A `recv` or sink failure that is `Backpressure` or `Timeout` is retried after a jittered backoff, 100 ms doubling to 2 s. The refused block is held, and nothing later is fetched or committed past it. Any other failure stops the loop with the block uncommitted.

---

## Shutdown

When the shutdown token fires, the loop closes the source and runs every block it still returns through `process`, the sink and the commit until `recv` reports `TransportError::Closed`. A push source such as the gRPC or HTTP server acknowledges a record once it is queued, so a loop that stopped at the token lost what the source had acknowledged.

- Kafka, file and pipe sources report `Closed` as soon as they are closed, so the drain reads nothing more. Kafka re-delivers what was not committed after a restart.
- A block the sink rejects transiently (`Backpressure`, `Timeout`) is retried with the usual backoff for up to 10 s after the loop sees shutdown, whether the sink began refusing before shutdown or during the drain. A sink busy for a moment at shutdown therefore loses nothing.
- A block the sink still rejects when those 10 s are up stays uncommitted, and the drain stops there, so nothing is committed past it. A sink call still in flight at that point is dropped the same way, so a hung sink cannot hold shutdown, and a held push block is released `Errored`. What the source still holds is not delivered. If the sink was refusing it before the drain began, the source is closed without a drain.
- A permanent sink error stops the drain at once and is returned as the run's error, as it is before shutdown.
- A source that returns nothing for 5 s without reporting `Closed` ends the drain.

At shutdown the loop closes the source before it returns, and logs a close that fails, so the app's own final flush comes after it. A loop that ends on an error can leave the source open. Source: [`driver.rs`](../../crates/scalo/src/sub/worker/engine/driver.rs).

---

## Delivery guarantee: the pipeline builder

The run loops above commit a block once its sink returns. A push source (the gRPC server) has answered its sender by then, so what it held in memory is lost on a crash. `BatchEngine::pipeline` is the run loop that holds each block's source acknowledgement until every piece built from the block is delivered, whatever the source.

```rust
engine
    .pipeline(&receiver)
    .shutdown(shutdown)
    .sender(&sender) // what the sink confirms, and what it would refuse
    .run(|batch, _scope| Ok(batch), |out| send(out))
    .await?;
```

Each sink call, the block's dead letters and any piece the sink takes itself are pieces of the block, and the source is released once, with their merged status. `acknowledgements.enabled: false` releases at receipt. Pieces, hold deadlines, `with_dlq`, the `pipeline_delivery_guarantee` metric and the hand-rolled `SourceAck`: [acknowledgements.md](acknowledgements.md).

An app whose sink writes to a scalo transport passes it with `.sender(&sender)`. That is what takes a record the transport would dead-letter -- over its size ceiling, or matched by an outbound `dlq` filter -- out of the block, so it reaches the DLQ. Without it `send_batch` answers `FilteredDlq` for the block and the record reaches no DLQ ([acknowledgements-dlq.md](acknowledgements-dlq.md#a-block-answered-filtereddlq)). A sink that is not a transport declares what its `Ok` proves with `.sink_confirms(..)` instead. A pipeline with neither logs one WARN at start and reports `best_effort` / `sink_cannot_confirm`.

An app that runs several pipelines names each with `.listener(name)`, so each publishes its `pipeline_delivery_guarantee` with a `listener` label instead of all of them writing one unlabelled series.

---

## Related

- [batch-engine.md](batch-engine.md) -- the engine, its phases, configuration and API surface
- [acknowledgements.md](acknowledgements.md) -- pieces, release and the guarantee metric
- [tiered-sink.md](tiered-sink.md) -- common sink target for the run loops
- [`../../crates/scalo/src/sub/worker/engine/driver.rs`](../../crates/scalo/src/sub/worker/engine/driver.rs)
