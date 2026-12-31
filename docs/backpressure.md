# Backpressure

The one doctrine: **gate the SOURCE, never the SINK.**

When a pipeline falls behind, pause the inbound source so the in-flight buffer
drains. Do NOT slow the outbound drain. Gating the drain DEADLOCKS: the sink
stops accepting, the buffer fills, the source keeps pulling (nothing told it to
stop), the pipeline stops. Backpressure propagates UPSTREAM to the intake.

So the inbound gate (`crates/scalo/src/sub/governor/gate.rs`) is INBOUND-only, and `send` is never
involved. See [self-regulation.md](self-regulation.md) for the governor that
decides WHEN to gate, [kafka-consumer.md](kafka-consumer.md) for the Kafka brake.

---

## InboundGate -- one primitive, reused everywhere

`InboundGate` is the single public backpressure primitive: a shared
`UnifiedPressure` latch + an actuator, driven on pause/resume EDGES. `pause()`
fires once on the rising (false->true) edge, `resume()` once on the falling
edge. While the latch stays held, repeated `evaluate()` calls return
`Admit::Hold` without re-calling `pause()`.

`ObservingActuator::new` and `inbound_gate` take a literal or an owned label. `wait_admit(poll)` awaits the gate from the task that owns the source. `UnifiedPressure::set_band` moves the band on a config reload and calls no actuator.

The same gate and the same `Admit::{Yes, Hold}` decision drive every
transport's intake. Only the actuator differs:

| Stage | Brake | Token | Lossless |
| --- | --- | --- | --- |
| Kafka in | pause assigned partitions, no rebalance | Kafka offset, after send | yes, offsets not advanced |
| HTTP or gRPC in | 503 or `UNAVAILABLE` to the caller | the response | only if the caller retries |
| Poll a source | stop the poll loop | fetch cursor | yes, cursor not advanced |

For HTTP and gRPC the token is the response. A source that holds its acknowledgement answers on `release`, under the `BatchEngine` pipeline builder. Otherwise it answers once the record is queued for `recv` and `commit` is a no-op, so a retrying caller is covered only up to the enqueue.

The hysteresis band (`pause_above` / `resume_below`) stops flapping: once
paused the gate stays paused until pressure drops well below the pause
threshold, not the instant it dips under it, or until the hold reaches
`self_regulation.max_hold_secs` (default 30), unless a [source that doesn't expire](self-regulation.md#a-source-that-doesnt-expire) keeps it. Then every gate on the latch resumes once and stays open until a receive returns records, or 2 s pass, since a resumed Kafka consumer has to fetch before it returns anything. It pauses again after that if pressure is still at `pause_above` -- see [self-regulation.md](self-regulation.md).

A Kafka source gets a short second chance before a pause that follows a resume, and its receives start small ([backends-kafka-receiving.md](transport/backends-kafka-receiving.md#after-a-resume)).

A Kafka rebalance follows the gate. A partition assigned while the gate holds is paused as it arrives, and one assigned after the gate opens fetches. librdkafka keeps a pause on a partition across a revoke and a later assign, so without this a partition lost during a hold and given back afterwards would never fetch again.

### The lossless caveat for the receiver

Kafka and fetcher sources are pull-based: pausing the pull leaves the data at
rest in the broker / source, re-read once the gate reopens. Nothing is lost.

The receiver is push-based. Its 503 / `UNAVAILABLE` is only lossless if the
UPSTREAM caller retries. A well-behaved data-plane sender does. A fire-and-forget
client does not, and its rejected payload is gone. The gate cannot make a push
source lossless on its own -- that contract lives with the caller. Deliberate
limit, not a bug.

---

## Held responses

An armed gRPC receive server answers a push only once its records are released, so a sender told `OK` is never relying on a copy that lives only in this process. What the server holds meanwhile has two brakes, and both are this gate:

- The held-byte ceiling rejects a push that would take held responses over `max_held_bytes` of payloads, keys and headers, with `ResourceExhausted` and a retry pushback. One push is always admitted while nothing is held.
- An `AckHeldSource` reports held bytes, as a fraction of that ceiling, into the same `UnifiedPressure` latch as memory, as a HARD source. Near the ceiling the latch holds: Kafka partitions pause and pushes are refused `Unavailable`.

With the gRPC builder's `memory_guard` option set, held bytes are leased on the memory guard from admission to answer, so the memory source sees records waiting in the receive queue, not only those the engine has taken. Detail: [transport/backends-grpc-holds.md](transport/backends-grpc-holds.md#hold-budget-and-limits).

---

## The brake / commit-token table

The brake is one half of the at-least-once contract, and the commit token is the
other. The driver commits source acks ONLY after the whole out-batch is sent
(`crates/scalo/src/sub/worker/engine/driver.rs`). A brake without matching commit discipline
would lose or double-count data. The two are designed together:

- **Brake** decides whether to pull the next unit of work.
- **Commit token** decides when the source ack fires -- after a successful send. With `acknowledgements.enabled: false` on a source that can hold its ack, the pipeline acks at receipt instead (`AckMode::AtReceipt`), so Kafka offsets and file positions can commit before a failed sink write.

What happens to a block the sink rejects:

- Rejected transiently, it's held and sent again.
- Rejected permanently, or still rejected 10 s after shutdown, it's left uncommitted. A source that re-delivers what wasn't committed (Kafka, file) sends it again after a restart, so the cost is duplicates, never loss.
- A push source (gRPC, HTTP) run by `run_governed` or the other run loops answered each sender when it queued the record, and its commit is a no-op. Nothing re-delivers a block left uncommitted there, so it's lost.
- The `BatchEngine` pipeline builder holds the answer of a push source that can hold it until the block is delivered, and answers `Errored` so the sender retries ([pipeline/acknowledgements.md](pipeline/acknowledgements.md)). gRPC holds by default, and HTTP needs `<key>.http.acknowledgements.enabled: true`.

Commit tokens live on the `WorkBatch`, not on the record, and their count is
decoupled from the record count. A transform that fans `N` records out to
`2N` does not multiply the source acks -- the driver commits EXACTLY the `N`
input tokens after the `2N`-record block is sent. See
[migrations.md](migrations.md) for the `WorkBatch` / `Record` / tokens-on-batch
contract.

### Filter-dropped records still commit

A record an inbound filter DROPS or routes to DLQ produces no passing record,
but it WAS handled -- so its commit token must still fire. The filter has
those tokens (`FilteredBatch.filtered_tokens`, flowed into
`WorkBatch.commit_tokens`) so the block commit advances the source past them.
Drop the token instead and an all-filtered stretch FREEZES the Kafka offset
(replay storm + phantom KEDA lag on restart). Handled == committed, even when
nothing passed.

---

## Streaming in sub-blocks

`BatchEngine::run_workbatch_streaming`, and `run_governed` when the byte budget is wired, processes each received block in consecutive byte-budget-sized sub-blocks.

Each sub-block is leased, processed, sent and released before the next is leased, and the block's source acks commit once after the last.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Streaming sub-blocks
    accDescr: A received block of N records is split into sub-blocks of about the byte budget, at least one record each. Each sub-block leases its bytes, is processed and sent, then releases its lease. After the last sub-block the block's source acks commit once.

    split["Split block<br/>into sub-blocks"]
    lease["Lease the<br/>sub-block bytes"]
    send["Process, send,<br/>release lease"]
    last{"Last<br/>sub-block?"}
    commit(["Commit the<br/>block acks once"])

    split --> lease
    lease --> send
    send --> last
    last -->|yes| commit
    last -.->|no| lease

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    class last decision
```

*Figure 1. L4 Detail -- Streaming sub-blocks.* Up: [L3 Components -- scalo](architecture.md).

Each sub-block's ingress lease is released before the next is leased, so the active ingress lease and the transform work cover one sub-block (`~sub_block_bytes`). The received records stay resident until they're consumed, and only Kafka also limits the bytes a receive takes, because the default `recv_limited` ignores the byte limit. A record larger than the budget is still its own single-record
sub-block, so the loop never stalls.

Commit discipline holds across the split:

- Each sub-block view has EMPTY commit tokens, so a fan-out within a
  sub-block never multiplies the source acks.
- The whole block's source acks commit EXACTLY ONCE, after the FINAL
  sub-block's sink returns `Ok` (under `CommitMode::Auto`).
- A transient sink error (`TransportError::Backpressure` or `Timeout`) holds
  the sub-block and re-sends it with backoff, so nothing later is fetched or
  committed past it. A sink gets this by mapping `SendResult::Backpressured`
  to `Err(TransportError::Backpressure.into())`. An `EngineError::Sink` counts
  as permanent. Any other sink error stops the block and skips the
  commit, so the WHOLE block is re-delivered. At-least-once holds even
  mid-stream.
- A failed commit is logged and counted, and the loop carries on: the block
  was delivered, and the next cumulative commit covers it.

Under low pressure the budget is big: the whole block is a single sub-block, no
per-record overhead -- the streaming path collapses to the whole-batch path.
The byte budget shrinks peak memory only when pressure demands it.

---

## Pressure -> lag -> KEDA

Pausing intake is the LOCAL response on one pod. It buys time for the buffer to
drain, but sustained pressure -- the pod just cannot keep up -- needs more pods,
not a permanently-paused intake.

A paused Kafka source grows consumer-group lag, which the scalo-service chart's
KEDA Kafka trigger reads from the broker to add replicas. Any other signal, such
as `ScalingPressure`, needs a trigger the deployment adds
([pipeline/scaling.md](pipeline/scaling.md#how-keda-reads-it)).

librdkafka learns a partition's log end only from a fetch reply and fetches nothing it has paused, so on its own the lag it reports freezes the moment the gate pauses intake. So while the gate holds, the Kafka transport asks the broker for the assignment's ends: one `ListOffsets` per leader, once per `statistics.interval.ms` and at most once a second.

It does the same, gate or no gate, while the local queue is full. librdkafka stops fetching a partition holding `queued.min.messages`, or once the consumer's queue holds `queued.max.messages.kbytes`, until the app reads it down.

`total_consumer_lag`, `total_position_lag` and the `rdkafka_topic_partition_consumer_lag` gauge keep rising with what producers write, on every partition the consumer holds, as long as the app keeps polling and the offset queries succeed. `statistics.interval.ms: 0` turns this refresh off. The gauge covers the lowest 256 partitions per client, by topic name then partition number. A partition with nothing committed counts from where the consumer reads, so a group that has never committed shows its backlog from its first assignment.

The two levers compose:

- **InboundGate** is the fast, local, per-pod brake -- milliseconds, no new
  capacity.
- **KEDA scaling** is the slow, global, capacity response -- seconds to a new
  pod, driven by the lag the brake helps surface.

See [self-regulation.md](self-regulation.md) (the three brains) and
[pipeline/scaling.md](pipeline/scaling.md) (the KEDA signal).
