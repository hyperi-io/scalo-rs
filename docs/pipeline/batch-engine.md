# Batch Engine

SIMD-optimised batch processor for data-plane mid-tier pipelines. Parses JSON via `sonic-rs`, applies pre-route filters before parsing where it can, interns known field names via `dashmap`, and runs the user transform across a rayon pool. Auto-wired by `ServiceRuntime` when the `worker-batch` feature is on.

`BatchEngine` is the ingest-loop primitive for mid-tier and sink stages -- it sits between a `TransportReceiver` and an app-supplied sink. The async loops that drive it from a receiver are in [batch-engine-run-loops.md](batch-engine-run-loops.md).

---

## Two modes

Both modes take a `&[Record]` slice, chunk it at `max_chunk_size` (default 10 000), and call the transform across a rayon pool.

| API | Parsed | Transform receives | Use case |
| --- | --- | --- | --- |
| `process_mid_tier` | Yes (SIMD JSON) | `&mut ParsedMessage` | Loaders and transforms that need field access |
| `process_raw` | No | `&Record` | Forwarding, binary protocols, opaque payloads |

---

## Pipeline phases (mid-tier)

`process_mid_tier` filters, parses and extracts the known fields of each record in turn, then runs the transform across the rayon pool.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Batch engine stages
    accDescr: For each chunk of records the engine runs the pre-route filters when any are listed, parses each payload by its format, JSON with sonic_rs or MsgPack with rmpv under worker-msgpack, extracts the known fields, then runs the transform in parallel. By default a record that fails to parse comes back as an error for the app to dead-letter, and the policy can skip it or stop the batch.

    prefilter["Pre-route<br/>filter"]
    parse["Parse JSON<br/>or MsgPack"]
    extract["Extract known<br/>fields"]
    transform["Parallel<br/>transform"]
    results(["Results"])

    prefilter --> parse
    parse --> extract
    extract --> transform
    transform --> results

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 1. L4 Detail -- Batch engine stages. The pre-route filter runs only when `pre_route_filters` lists one.* Up: [L4 Detail -- Pipeline stages](README.md).

Each pre-route filter reads the field it names, and the first filter that matches decides. `routing_field` does not gate them. Filter-rejected messages are removed from the output. DLQ-routed and parse-error messages become `Err` entries, and `parse_error_action: dlq | skip | fail_batch` sets the action. `skip` leaves a parse error out of the results.

`process_raw` skips the parse and extract phases -- pre-route runs on raw bytes only.

---

## Field interning

`FieldInterner` deduplicates field-name strings via `DashMap<Arc<str>, ()>`. Pre-populated at construction with the configured `known_fields` (`_table`, `_timestamp`, `_source`, `host`, `source_type`, `event_type` by default). An interned name costs an `Arc::clone`, and a first occurrence an `Arc::from` plus an insert.

Once a field is interned, every subsequent batch reuses the same `Arc<str>` -- the slow path runs at most once per unique field per interner. `ParsedMessage::field()` checks the extracted map first (interned fast path) before walking the full JSON tree.

See [`../../crates/scalo/src/sub/worker/engine/intern.rs`](../../crates/scalo/src/sub/worker/engine/intern.rs).

---

## Auto-wiring

`ServiceRuntime` builds the engine when the `worker-batch` feature is on, with `BatchEngine::with_pool` over the runtime's `AdaptiveWorkerPool` so no second rayon pool is created, and hands it over as `runtime.batch_engine` (`Option<Arc<BatchEngine>>`).

`auto_wire(&MetricsManager, Option<&Arc<MemoryGuard>>)` registers metrics and attaches the memory guard, which is an argument only with the `memory` feature. Apps that want a standalone engine outside the runtime use `BatchEngine::new` or `BatchEngine::from_cascade("batch_processing")`.

---

## Configuration

Loaded from the `batch_processing` cascade key. An absent section takes the defaults, and a section that does not parse fails the load with `ConfigError::ExtractError`. `routing_field` is unset and `pre_route_filters` empty by default, and `format` is parsed but never read, because each record's own format decides how it parses:

```yaml
batch_processing:
  max_chunk_size: 10000          # at least 1
  format: auto                    # auto | json | msgpack
  routing_field: _table           # the field the app routes on
  pre_route_filters:
    - type: drop_field_missing
      field: _table
    - type: dlq_field_value
      field: _table
      value: poison
  parse_error_action: dlq         # dlq | skip | fail_batch
  known_fields:
    - _table
    - _timestamp
    - _source
    - host
    - source_type
    - event_type
```

`max_chunk_size` caps the records one pipeline receive takes, so `0` is refused at load with `ConfigError::InvalidValue`, and a service fails to start on it. A Kafka source also holds each receive to its `sizing.consumer.max_poll_records` (2000 on the default profile), so a `max_chunk_size` above that takes the poll cap.

Inbound braking under memory pressure is the self-regulation governor's job (the inbound gate plus the AIMD byte-budget lever), not a per-chunk pause inside the engine. See [self-regulation.md](../self-regulation.md).

---

## API surface

The methods of `BatchEngine`, with the run-loop signatures and longer notes after the table.

<details>
<summary>API surface table</summary>

| Item | Purpose |
| --- | --- |
| `BatchEngine::new(cfg)` | Standalone engine, builds its own worker pool |
| `BatchEngine::with_pool(pool, cfg)` | Reuse an existing pool |
| `BatchEngine::from_cascade(key)` | Load config from the cascade |
| `process_mid_tier(messages, transform)` | Sync, parse JSON, run transform via rayon |
| `process_raw(messages, transform)` | Sync, no parse, run transform via rayon |
| `run_governed(..)` | Async loop, governed sub-blocks |
| `run_workbatch(..)` | Async loop, whole blocks, on-demand parse |
| `run_workbatch_parsed(..)` | Async loop, whole blocks, pre-parsed |
| `run_workbatch_streaming(..)` | Async loop, sub-blocks of a given size |
| `pipeline(&receiver)` | Loop that holds each source acknowledgement |
| `with_dlq(Arc<Dlq>)` / `set_dlq(Arc<Dlq>)` | The DLQ for the `pipeline` loop's dead letters |
| `with_filter_dlq_policy(policy)` | Dead letters when there is no DLQ |
| `set_filter_dlq_policy(policy)` | `with_filter_dlq_policy`, on `&self` |
| `BlockPieces::refusals()` | Hand records back when downstream refuses them |
| `set_byte_budget(budget)` | Wire the governor's byte budget |
| `auto_wire(metrics, memory_guard)` | Called by `ServiceRuntime` |
| `stats() -> &Arc<PipelineStats>` | Atomic counters |
| `pool() -> &Arc<AdaptiveWorkerPool>` | Underlying rayon pool |
| `config() -> &BatchProcessingConfig` | Active config |

</details>

`with_pool` is preferred when `ServiceRuntime` is available. `process_mid_tier` also extracts known fields, and runs the transform on `&mut ParsedMessage`. `process_raw` runs it on `&Record`.

The run loops take these arguments, and are described in [batch-engine-run-loops.md](batch-engine-run-loops.md):

```text
run_governed(receiver, shutdown, process, sink, commit, ticker)
run_workbatch(receiver, shutdown, process, sink, commit, ticker)
run_workbatch_parsed(receiver, shutdown, process_parsed, sink, commit, ticker)
run_workbatch_streaming(receiver, shutdown, process, sink, commit, sub_block_bytes, ticker)
```

`run_governed` sizes sub-blocks by the governor's byte budget, and sends whole blocks with it off. `run_workbatch_parsed` hands `process_parsed` a pre-parsed `ParsedBatch`. `run_workbatch_streaming` sends sub-blocks of `sub_block_bytes`.

`pipeline(&receiver)` ... `.run(process, sink)` / `.run_with_pieces(process, sink)` is the governed loop that holds each block's source acknowledgement until every piece is delivered ([acknowledgements.md](acknowledgements.md)).

`with_dlq(Arc<Dlq>)` and `set_dlq(Arc<Dlq>)` set the DLQ whose confirmation the `pipeline` loop waits for before it releases the source. `set_dlq` takes `&self`, for an engine already behind an `Arc`. `with_filter_dlq_policy(policy)` and `set_filter_dlq_policy(policy)` set what the run loops do with dead letters when there is no DLQ (`FilterDlqPolicy`). `set_filter_dlq_policy` takes `&self`.

`BlockPieces::refusals()` gives an owned `Refusals` handle a `run_with_pieces` sink hands records back through when the downstream refuses them for good. The loop writes them to the DLQ ([acknowledgements.md](acknowledgements.md#pieces-and-release)).

`set_byte_budget(budget)` wires the governor's byte budget, which `ServiceRuntime` does when self-regulation is on. `auto_wire(metrics, memory_guard)` is called by `ServiceRuntime`, and apps never call it directly. `stats()` gives atomic counters (received, processed, errors, dlq, filtered, bytes_received, bytes_written and batches_flushed).

`process` takes the block and a `&BatchScope<'_>`, the per-batch context the driver lends for that call. `scope.dropped(n)` counts `n` records the closure left out on purpose in `records_filtered_total`, and `scope.dead_letter(entry)` hands a record back as a dead letter, routed with the entries on the returned batch. A closure that reports nothing writes `|batch, _scope|`.

The transform closure is `Fn(...) -> Result<O, E>` with `E: Send + From<String>` -- DLQ and parse-error reasons are surfaced as `E::from(reason)` so the app's error type controls how they flow downstream.

---

## Related

- [batch-engine-run-loops.md](batch-engine-run-loops.md) -- the async run loops, shutdown and the pipeline builder
- [worker-pool.md](worker-pool.md) -- the rayon-backed pool that runs the transform phase
- [tiered-sink.md](tiered-sink.md) -- common sink target for the run loops
- [../runtime/service-runtime.md](../runtime/service-runtime.md) -- auto-wiring entry point
- [../runtime/memory.md](../runtime/memory.md) -- memory guard wired in via `auto_wire`
- [../transport/README.md](../transport/README.md) -- `TransportReceiver` consumed by the async run loops
- [../transport/filter-engine.md](../transport/filter-engine.md) -- wire-level filter (runs at the transport, not inside the engine)
- [../feature-flags.md](../feature-flags.md) -- `worker-batch` (pulls `worker-pool`)
- [../auto-wiring.md](../auto-wiring.md)
- [../architecture.md](../architecture.md)
- [`../../crates/scalo/src/sub/worker/engine/mod.rs`](../../crates/scalo/src/sub/worker/engine/mod.rs)
- [`../../crates/scalo/src/sub/worker/engine/driver.rs`](../../crates/scalo/src/sub/worker/engine/driver.rs)
- [`../../crates/scalo/src/sub/worker/engine/intern.rs`](../../crates/scalo/src/sub/worker/engine/intern.rs)
- [`../../crates/scalo/src/sub/worker/engine/parse.rs`](../../crates/scalo/src/sub/worker/engine/parse.rs)
- [`../../crates/scalo/src/sub/worker/engine/pre_route.rs`](../../crates/scalo/src/sub/worker/engine/pre_route.rs)
- [`../../crates/scalo/src/sub/worker/engine/config.rs`](../../crates/scalo/src/sub/worker/engine/config.rs)

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Run loops

The run loops moved to [batch-engine-run-loops.md](batch-engine-run-loops.md#run-loops).

### Shutdown

Shutdown moved to [batch-engine-run-loops.md](batch-engine-run-loops.md#shutdown).

### Delivery guarantee: the pipeline builder

The pipeline builder's delivery guarantee moved to [batch-engine-run-loops.md](batch-engine-run-loops.md#delivery-guarantee-the-pipeline-builder).

### Source

The source links moved to [Related](#related).
