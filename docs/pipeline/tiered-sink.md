# Tiered Sink

`TieredSink<S>` wraps any `TransportSender` (Kafka, gRPC, HTTP, file, pipe, or the factory's `AnySender`) with the resilience primitives every production data-plane pipeline needs -- timeout, circuit breaker, disk spillover, background drain. Apps call `sink.send(&record).await?` and the sink picks the right failure response.

It is the resilient-delivery primitive: put every downstream write in the data plane behind one. The drain, the spill and the metrics have their own pages: [tiered-sink-drain.md](tiered-sink-drain.md), [tiered-sink-spill.md](tiered-sink-spill.md) and [tiered-sink-metrics.md](tiered-sink-metrics.md).

---

## What it composes

A send goes to the sender when the breaker admits it, spills to the spool when the sender cannot take it, and reaches the caller as an `Err` for a fatal send or a spool write that fails.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Tiered sink delivery
    accDescr: A send is one send_batch the breaker admits. Delivered returns Ok. Refused by the breaker, backpressured or timed out spills to the spool. Fatal returns Err Sink, and a record the sender dead-letters or rejects returns Err DeadLetter. A spool write returns Ok when written, Ok with the record dropped under drop_newest, Err SpoolFull when full, or Err DiskUnavailable past the disk threshold.

    hot{"Hot send<br/>result?"}
    delivered(["Ok, delivered"])
    spool{"Spool<br/>write?"}
    fatal(["Err Sink"])
    dead(["Err Dead-<br/>Letter"])
    spooled(["Ok, spooled"])
    shed(["Ok, dropped<br/>and counted"])
    full(["Err SpoolFull"])
    disk(["Err Disk-<br/>Unavailable"])

    hot -->|delivered| delivered
    hot -->|not delivered| spool
    hot -->|Fatal| fatal
    hot -->|FilteredDlq or Reject| dead
    spool -->|written| spooled
    spool -->|drop newest| shed
    spool -->|full| full
    spool -->|disk threshold| disk

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef store fill:#DDF3EC,stroke:#00785A,stroke-width:1px,color:#0B3327
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    classDef error fill:#FBE3D6,stroke:#C2410C,stroke-width:1px,color:#4A1A05
    class hot,spool decision
    class delivered,spooled store
    class fatal,dead,full,disk error
```

*Figure 1. L4 Detail -- Tiered sink delivery. Green ends return `Ok`, orange ends `Err`, and the plain end `Ok` for a record it dropped.* Up: [L4 Detail -- Pipeline stages](README.md).

The hot send is one `send_batch`, bounded by `send_timeout_ms`, made when the breaker admits it and, under `StrictFifo`, the spool is empty. `send` sends one record, `send_batch` a slice of them. Not delivered covers a breaker refusal, `Backpressured`, `RetryAfter` and a timeout. Spills are batched into entries ([Batched spills](tiered-sink-spill.md#batched-spills)), compressed (zstd, LZ4 or snappy) and appended to the spill queue with one write each, and a background drain sends the spool on once the breaker admits.

The figure leaves out two spool exits: `when_full: dlq` returns `Ok` once the DLQ confirms the record, and a spool write that fails returns `Err(Spool)`.

A background disk poller watches the spool filesystem when `disk_aware` is configured ([Spool sizing and disk awareness](tiered-sink-spill.md#spool-sizing-and-disk-awareness)).

Each `send_batch` answer and what the sink does with it:

| `send_batch` result | Disposition | Circuit effect |
| --- | --- | --- |
| `Ok` | `Ok` to the caller | Success recorded, circuit closes |
| `FilteredDlq` | `Err(DeadLetter)` to the caller, not spooled | Success recorded |
| `Reject(e)` | `Err(DeadLetter)` to the caller, not spooled | Success recorded |
| `Backpressured` | Spool to disk | Failure recorded, may open the circuit |
| `RetryAfter(_)` | Spool to disk | Failure recorded, may open the circuit |
| `Fatal(e)` | `Err(Sink)` to the caller, with `e` as the cause | - |
| No answer within `send_timeout_ms` | Spool to disk | Failure recorded, may open the circuit |

The errors are variants of `TieredSinkError`. A success resets the failure count. A `Backpressured` answer, a `RetryAfter` or a timeout is counted in `spool_circuit_trips_total` too. A `Fatal` answer is not spooled.

Before any of that, `send` asks the sender's `dead_letter_reason`, and a record it names comes back as `Err(TieredSinkError::DeadLetter)` without being sent or spooled. The caller holds that record, so it writes it to its DLQ, as it does for `Sink` and `SpoolFull`.

The drain has no caller to hand a record back to, so it writes its dead letters to a DLQ set with `TieredSink::with_dlq(Arc<Dlq>)` ([Dead letters in the drain](tiered-sink-drain.md#dead-letters-in-the-drain)).

---

## Circuit breaker

The breaker opens on consecutive failures and probes once from half-open, evaluated per `send` and per drain pass.

```mermaid
stateDiagram-v2
    direction LR
    accTitle: L4 Detail -- Circuit breaker states
    accDescr: The breaker starts Closed, opens after the threshold of consecutive failures, goes half-open once reset_timeout has elapsed, and from half-open closes on a success or reopens on a failure.
    [*] --> Closed
    Closed --> Open: threshold failures
    Open --> HalfOpen: reset_timeout
    HalfOpen --> Closed: success
    HalfOpen --> Open: failure
```

*Figure 2. L4 Detail -- Circuit breaker states.* Up: [L4 Detail -- Pipeline stages](README.md).

- Closed -- hot path active, failures counted.
- Open -- hot path skipped, every message goes straight to spool.
- Half-open -- one probe allowed, taken by whichever of a `send` or the drain asks first. Success -> Closed, failure -> Open. A probe whose `send` future is dropped, or whose outcome counts as neither, is given back at once and the next caller probes again. A probe still unanswered once `reset_timeout` has passed since it went out is replaced the same way.

Hooks into the global `HealthRegistry` (when `health` feature is on) so `/readyz` reports the sink as Degraded (HalfOpen) or Unhealthy (Open). An open circuit fails `/readyz`, though the sink still takes records to disk. A pod that should stay in its Service through the outage names `circuit_breaker` under [`health.report_only`](../core-pillars/health.md#report-only-components).

See [`../../src/tiered_sink/circuit.rs`](../../src/tiered_sink/circuit.rs).

---

## Ordering modes

The `ordering` key picks whether a send may pass records already in the spool.

| Mode | Hot path policy | Trade-off |
| --- | --- | --- |
| `Interleaved` (default) | Always try hot path when circuit allows | Max throughput, new records may pass spooled ones |
| `StrictFifo` | Hot path only when spool is empty | Strict order, new traffic queues behind drain |

`StrictFifo` is the mode where every spooled record leaves before any record sent after it. While the spool holds a record, `send` spools behind it rather than taking the hot path, and one gate serialises each `send` against each drain pass, so the sink sees records in the order `send` took them. Pick it when downstream ordering matters (transaction log replication, append-only stores). Most pipelines accept the interleave for the throughput win.

---

## Configuration

```yaml
tiered_sink:
  spool_path: /var/spool/myapp/clickhouse
  send_timeout_ms: 1000
  compression: {codec: zstd, level: 3}  # the default. Or none, lz4, snappy (compression-snappy)
  drain_strategy:
    type: adaptive
    initial_rate: 100
    max_rate: 10000
  ordering: interleaved
  max_spool_items: 1000000         # default: unset, no limit
  max_spool_bytes: 10737418240     # 10 GiB. Default: unset, no limit
  when_full: block
  when_full_wait_ms: 1000          # how long a blocked send waits for room. 0 returns at once
  crc: true                        # the default. false writes the CRC as zeros
  on_corruption: quarantine
  sync_on_spill: false             # true syncs to disk before a spilling send returns
  sync_interval_ms: 500            # 0 turns the timed sync off
  segment_bytes: 16777216          # 16 MiB
  read_buffer_bytes: 65536         # 64 KiB
  circuit_failure_threshold: 5
  circuit_reset_timeout_ms: 30000
  drain_interval_ms: 100
  drain_batch_max_records: 500
  drain_batch_max_bytes: 4194304   # 4 MiB, as stored
  spill_batch_max_records: 500     # most records one spilled entry holds
  spill_batch_max_bytes: 262144    # 256 KiB, encoded
  spill_batch_linger_ms: 0         # how long a spill waits for others to join it
  disk_aware:                      # default: unset, no poller
    max_usage_percent: 0.8         # 0.8 when the section is present
    poll_interval_secs: 5          # 5 when the section is present
```

A `circuit_reset_timeout_ms` below `send_timeout_ms` logs a WARN naming both when the sink starts. A half-open probe still sending is then lost before its send can time out, so a second probe can join it.

`TieredSinkConfig::new(path)` plus the builder methods cover the common cases without writing the full struct.

---

## From transport config

Any sender the factory builds takes a `tiered` section beside its own, with the keys above. That covers a route of a [`RoutedSender`](../transport/routing.md), so each destination has its own spool. Give each one its own `spool_path`.

```yaml
transport:
  output:
    type: kafka
    delivery: flush          # a spilled record isn't acknowledged yet
    kafka:
      brokers: ["kafka:9092"]
    tiered:
      spool_path: /var/lib/myapp/spool/kafka
      max_spool_bytes: 1073741824
```

| The sink's answer | `SendResult` |
| --- | --- |
| Sent, or spilled | `Ok` |
| `SpoolFull`, `DiskUnavailable`, or a spool write that fails | `Backpressured` |
| `DeadLetter` | `FilteredDlq` once the rest of the block is sent, or `Reject` with the destination's cause |
| `Sink` | `Fatal` |

The sender's name is `tiered`. The factory rejects the default `delivery: ack`, because its guarantee is `Written` at most. With `when_full: drop_newest` an `Ok` can be a dropped record, so that needs `delivery: none`. It confirms a local write to an acknowledging source only with `sync_on_spill: true`.

It's healthy while its destination is, or while the spool has room. `close()` waits for the sends and the drain in flight, then syncs. What's in the spool replays at the next start.

---

## API surface

The methods and types a caller uses, with the longer notes after the table.

<details>
<summary>API surface table</summary>

| Item | Purpose |
| --- | --- |
| `TieredSink::new(sender, config)` | Open the spool, spawn the drain task |
| `send(&Record) -> Result<()>` | Hot path, else spool |
| `send_batch(&[Record])` | `send` for a batch |
| `send_acked(&Record, PieceFinalizer)` | `send`, reporting the piece once records are safe |
| `send_batch_acked(&[Record], PieceFinalizer)` | `send_batch`, reporting the piece likewise |
| `confirms_delivery()` | The sink's `SinkConfirmation` |
| `with_dlq(Arc<Dlq>)` | Set the DLQ (`dlq` feature) |
| `with_memory_guard(Arc<MemoryGuard>)` | Reserve memory for drain reads (`memory` feature) |
| `sync()` | Sync every spill so far to disk |
| `spool_len() / spool_is_empty() / spool_bytes()` | Spool depth introspection |
| `spool_state() -> SpoolState` | Records, bytes and oldest age, from counters |
| `circuit_state()` | Current `CircuitState` |
| `reset_circuit()` | Manual reset (admin / test) |
| `hot_path_count() / cold_path_count()` | Cumulative path counters |
| `is_disk_available()` | Disk-aware poller flag |
| `is_drain_held()` | Whether the drain holds at an unreadable entry |
| `inner() -> &S` | Borrow the wrapped backend |
| `shutdown()` | Stop the tasks, last sync only if the timed sync runs |
| `TieredSinkError` | The error type of `new` and `send` |
| `CircuitBreaker` / `CircuitState` | Exposed for tests and custom integrations |

</details>

`S` is any `TransportSender`, and the sink calls its `send_batch` with one record and acts on the `SendResult`. `send` errors go back to the caller, which routes the record (usually to the DLQ). `send_batch` does one hot `send_batch`, else one spill, and a record the sender names fails the batch before anything is sent.

The `_acked` variants are described in [Durable acknowledgements](tiered-sink-spill.md#durable-acknowledgements). `confirms_delivery()` gives `SinkConfirmation::Local`, or `None` over a sender that confirms nothing.

`with_dlq` sets the DLQ the drain writes records it cannot deliver to, and `when_full: dlq` the records a full spool cannot take. `with_memory_guard` reserves each spilled record's length before the drain reads it. `sync()` runs on tokio's blocking pool and releases the acked pieces it covers. `spool_state()` gives the records spilled, their bytes as stored, and the oldest's age at the drain's last pass (`None` when empty). It reads counters, never the disk.

`TieredSinkError` has `SpoolLocked` (a live owner holds `spool_path`, with its pid where the lock file can be read), `SpoolOpen` and `Codec` (a `compression` the spill does not take) from `new`. From `send` it has `DeadLetter` (the sender named it or answered `FilteredDlq` or `Reject`), `Sink` (a `Fatal` answer, with its cause), `SpoolFull`, `DiskUnavailable` and `Spool` (the spool write, its compression or a sync failed).

`TieredSinkConfig`, `WhenFull`, `OrderingMode`, `DrainStrategy`, `DiskAwareConfig` and `CorruptionPolicy` carry the configuration, see [Configuration](#configuration).

`shutdown()` stops the drain task, the disk poller and the timed sync, and waits for all three to exit. The timed sync runs one last sync as it stops, so with `sync_interval_ms: 0` there is none and the caller runs `sync().await` first.

A drain pass in flight finishes its send and commit before `shutdown()` returns. The send is cut off at `send_timeout_ms` and so is a dead-letter write after it, so a pass with both can take about twice that plus its commit. `shutdown()` doesn't drain the spill cache to the sink: records still spooled stay on disk and replay on the next open, so shutdown loses nothing `send` accepted.

Drop cancels the same token, so all three background tasks exit even if the consumer forgets to call `shutdown().await`, but drop can't wait for them.

---

## Related

- [tiered-sink-drain.md](tiered-sink-drain.md) -- the background drain, its dead letters and a codec change
- [tiered-sink-spill.md](tiered-sink-spill.md) -- spool sizing, `when_full`, locks, sync, batching and acknowledgements
- [tiered-sink-metrics.md](tiered-sink-metrics.md) -- the series this sink emits and what to alert on
- [spool.md](spool.md) -- the standalone queue. This sink runs a separate one, with the same locks, quarantine, sync and full-disk handling
- [dlq.md](dlq.md) -- where to send `SpoolFull` / `Fatal` errors
- [batch-engine-run-loops.md](batch-engine-run-loops.md) -- the run loops this is a common sink for
- [../transport/README.md](../transport/README.md)
- [../feature-flags.md](../feature-flags.md) -- `tiered-sink`
- [../auto-wiring.md](../auto-wiring.md)
- [../architecture.md](../architecture.md)
- [`../../src/tiered_sink/mod.rs`](../../src/tiered_sink/mod.rs)
- [`../../src/tiered_sink/tiered.rs`](../../src/tiered_sink/tiered.rs)
- [`../../src/tiered_sink/circuit.rs`](../../src/tiered_sink/circuit.rs)
- [`../../src/tiered_sink/error.rs`](../../src/tiered_sink/error.rs)
- [`../../src/tiered_sink/drainer.rs`](../../src/tiered_sink/drainer.rs)
- [`../../src/tiered_sink/acks.rs`](../../src/tiered_sink/acks.rs) -- pieces waiting on a sync or the drain
- [../compression.md](../compression.md) -- the `compression` key and its codecs
- [`../../src/tiered_sink/config.rs`](../../src/tiered_sink/config.rs)

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Drain strategies

Drain strategies moved to [tiered-sink-drain.md](tiered-sink-drain.md#drain-strategies).

### Spool sizing and disk awareness

Spool sizing and disk awareness moved to [tiered-sink-spill.md](tiered-sink-spill.md#spool-sizing-and-disk-awareness).

### Batched spills

Batched spills moved to [tiered-sink-spill.md](tiered-sink-spill.md#batched-spills).

### Durable acknowledgements

Durable acknowledgements moved to [tiered-sink-spill.md](tiered-sink-spill.md#durable-acknowledgements).

### Changing the codec

Changing the codec moved to [tiered-sink-drain.md](tiered-sink-drain.md#changing-the-codec).

### Metrics

The metrics moved to [tiered-sink-metrics.md](tiered-sink-metrics.md).
