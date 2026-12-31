# Self-regulation

A scalo app sized for steady state slows its intake when a burst arrives, an upstream stalls or a transform balloons memory. It lets the in-flight work drain and speeds back up once the pressure clears. `cli-service` builds the governor, and an app applies it by receiving through `runtime.governed_receiver(key)` and running the governed batch driver. Memory, pipe and file receivers have no inbound brake.

| Fact | Value |
| --- | --- |
| Default | on |
| Off switch | `self_regulation.enabled: false` |
| Hard source | memory, from `MemoryGuard` |
| Acts on | the inbound receive and the byte budget |
| Never touches | the outbound drain |
| Code | `crates/scalo/src/sub/governor/` |

The HARD sources feed one latch, and the latch drives the inbound gate and the byte budget.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Self-regulation loop
    accDescr: The memory guard, and the held-answer bytes of a governed gRPC, HTTP or OTLP receive server, feed the UnifiedPressure latch as HARD sources. While the latch holds, the inbound gate pauses the receiver and the byte budget controller shrinks the sub-block size the batch engine uses.

    memory["MemoryGuard"]
    ackheld["Held answers"]
    latch["UnifiedPressure<br/>latch"]
    gate["InboundGate"]
    budget["ByteBudget<br/>Controller"]
    receiver["Inbound<br/>receiver"]
    engine["BatchEngine<br/>run_governed"]

    memory -->|HARD| latch
    ackheld -.->|HARD| latch
    latch -->|hold| gate
    latch -->|hold| budget
    gate --> receiver
    budget --> engine

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    class latch core
```

*Figure 1. L4 Detail -- Self-regulation loop. The held-answers source is attached only by a gRPC, HTTP or OTLP receive server built with a governor.* Up: [L3 Components -- scalo](architecture.md).

While the latch holds, the gate pauses the inbound source and the byte budget shrinks the sub-blocks the batch engine runs. With `enabled: false` the runtime builds no governor, no inbound gate and no byte-budget controller. The data path is then the original whole-batch loop, with no half-on state.

Where the brake applies is in [backpressure.md](backpressure.md), and the Kafka batch sizes that feed the loop in [kafka-path.md](kafka-path.md).

## Vertical scaling inside the pod

Self-regulation is how a scalo app scales vertically: a pod sized for steady state slows or speeds its intake within the pod. Horizontal scaling, where KEDA adds pods, runs from the triggers the deployment sets, and doesn't wait for the vertical headroom to run out.

| | Vertical | Horizontal |
| --- | --- | --- |
| Question | "Should this pod pull more work now?" | "Do we need more pods?" |
| Mechanism | memory guard, inbound gate, AIMD byte budget | KEDA CPU and Kafka lag triggers |
| Lives in | this library, in the pod | this library's signal, acted on by KEDA |
| Scope | one pod's intake | the deployment's replica count |
| Timescale | milliseconds | seconds to minutes (pod start) |
| Cost | none, no new capacity | a new pod |
| Default | on | driven by the same pressure and lag |

The pressure that brakes a pod's intake shows up as consumer lag, which the scalo-service chart's KEDA Kafka trigger reads beside CPU. `ScalingPressure` is a further signal a deployment can add a trigger for. Braking one pod buys time for its in-flight buffer to drain, and pressure the brake can't clear is the condition that should add a replica. The KEDA side is in [pipeline/scaling.md](pipeline/scaling.md) and the `Pressure -> lag -> KEDA` section of [backpressure.md](backpressure.md).

## Three controllers, three questions

Each controller answers its own question.

| Controller | Question | Acts on | Authority |
| --- | --- | --- | --- |
| MemoryGuard | "Are we about to OOM?" | the HARD pressure signal | the HARD signal |
| ScalingPressure | "Do we need more pods?" | the KEDA scaler signal | pool sizing, not the data path |
| UnifiedPressure | "Should I pull more work now?" | the inbound gate and byte budget | derived from the sources |

- `MemoryGuard` (`crates/scalo/src/sub/memory/`) is the authority. Under a cgroup limit its `pressure_ratio()` is the cgroup's memory, less inactive page cache, over `min(cgroup_headroom * memory.max, memory.high)`, and `cgroup_headroom` is 0.85 by default. With `memory.limit_bytes` set it's the container's memory over that, or the process's outside a container. Bytes admitted since the last reading count too, and so does a registered heap figure when it's larger. Where a slice above the service has a limit too, its other services count against that one. How usage is read on each platform is in [runtime/memory.md](runtime/memory.md). The ratio enters the governor as a HARD source, never weighted or masked, so a saturated soft signal can't lower the level below what memory demands.
- `ScalingPressure` (`crates/scalo/src/sub/scaling/`) publishes a 0-100 score a KEDA trigger can read. The scalo-service chart's default triggers read CPU and Kafka lag, not this score, and the score never pauses intake.
- `UnifiedPressure` (`crates/scalo/src/sub/governor/source.rs`) samples every registered source and combines them into one level in `[0.0, 1.0]` under a hysteretic latch. The inbound gate and the byte-budget controller both consult it.

## Memory is HARD, CPU is left out

Out of CPU, the work runs slower. Out of memory, the kernel OOM-kills the pod and in-flight data is lost, so memory is the HARD source and CPU isn't a source at all:

- CFS corrects for it. Under a CPU quota the Linux scheduler throttles the process and a CPU-bound stage takes longer a batch. A busy stage isn't short of memory, and smaller blocks would add per-call overhead.
- CPU saturation shows up as lag, and lag is KEDA's job. A pod that can't keep up grows consumer lag, KEDA adds a replica, and the maxed pod keeps pulling.

`UnifiedPressure::add_source` takes any `PressureSource`, so a CPU source can plug in later as a SOFT, weighted source with no API change. Every caller of `level()` and `should_hold()` stays as it is.

## The memory signal: max, high and PSI

The HARD memory source reads the cgroup v2 files of the container or systemd service, never host `used/total`, which on a shared node says nothing about this pod's limit.

- `memory.max` is the hard ceiling, past which the kernel OOM-kills the pod. The guard's ratio is `(memory.current - inactive_file) / (0.85 * memory.max)`, so the default `pause_above` of 0.80 arms at 68% of `memory.max`.
- `memory.high` is the soft throttle, where the kernel reclaims hard and throttles allocations before any OOM-kill. Below `0.85 * memory.max` it becomes the guard's limit, so the brake arms before the throttle's latency cliff. The worker-pool scaler's `detect_memory_pressure()` takes the worst of that usage over `memory.max` and over `memory.high`, without the headroom.
- `memory.pressure` (PSI `some avg10`) is the earliest signal: the share of the last 10 s a task stalled on memory. It's emitted as the `worker_pool_memory_psi_some` gauge for alerting and kept out of the shed decision, because a useful stall percentage is workload-specific.

## The latch, the gate and the byte budget

The latch (`UnifiedPressure`) arms at `pause_above` and releases at `resume_below`. Memory the process keeps after a free (allocator arenas, retained pages) can hold the level above `resume_below` with no intake, which would pause the source for good. So after `max_hold_secs` (default 30) the latch admits one window and re-arms if the level is still at `pause_above`, unless [a source that doesn't expire](#a-source-that-doesnt-expire) keeps the hold.

For a push source the window is one admission. For each `InboundGate` on the latch it's one resume, open until a receive returns records or 2 s pass, because a resumed Kafka consumer has to fetch before it returns anything. The byte budget never takes the window.

`InboundGate` (`crates/scalo/src/sub/governor/gate.rs`) turns the latch into edges: `pause()` once on the rising edge and `resume()` once on the falling edge. A source that has just been released can get a second chance before the next pause, with Kafka receives that stop at 4 MiB, or at the end of a larger record. It pauses the inbound source and never the outbound drain, because gating the drain deadlocks ([backpressure.md](backpressure.md)).

`ByteBudgetController` (`crates/scalo/src/sub/governor/budget.rs`) is an AIMD lever over the payload bytes one receive keeps and one sub-block holds. Each held block shrinks the budget by `md_factor` toward its floor, and each block after the latch opens grows it by the profile's step toward its ceiling. It starts at `start_bytes`, and a release window's receives get at least the start budget until one returns records. A budget at or above a block's bytes keeps it as one sub-block, as the whole-batch loop does.

The budget ignores how busy a stage is, for the reason in [kafka-path.md](kafka-path.md#the-byte-budget-and-the-time-bound).

`BatchEngine::run_governed` is the run path a self-regulating app calls. With a byte budget wired it streams sub-blocks sized to the budget and folds each block back into it. With the governor off it calls `run_workbatch` unchanged. The governed path needs `CommitMode::Auto`, because sub-blocks carry no source tokens, and it rejects `CommitMode::SinkManaged` with `EngineError::SinkManagedUnsupported`. The sub-block mechanics are in [backpressure.md](backpressure.md).

### A source that doesn't expire

`max_hold_secs` is for memory the process may never give back. A source that counts waiting work, such as uploads queued for a store, falls with no new intake, so letting more in each time a hold expires only adds to it. Its `PressureSource::hold_expires` returns `false`, or `AckHeldSource::without_expiry()` builds it that way:

```rust
pressure.attach_source(Arc::new(
    AckHeldSource::new(uploads_waiting, 2_048).without_expiry(),
));
```

The hold then lasts while that source reads above `resume_below`. A soft source's reading is multiplied by its weight first. Once it's at or below, `max_hold_secs` applies again to what is left, such as memory. Leave the default for a count that needs more records to fall. A batch that flushes only when full would hold intake paused for good.

## Observe

- `self_regulation_inbound_paused` (gauge, 0 or 1) is 1 while the gate holds. Its `source` label names the actuator, and the Kafka attachment always uses `kafka`, so two Kafka receivers share one series unless given owned labels. HTTP, gRPC, OTLP, syslog and UDP check `should_hold()` and register no gate, so the gauges and health component cover gated pull sources.
- `self_regulation_inbound_pauses_total` (counter) counts pause edges, never each evaluation, with the same `source` label.
- `self_regulation_byte_budget` (gauge) is the current AIMD byte budget, written at start and on every change.
- `self_regulation_receive_saturation` (gauge, 0 to 1) is how full the latest governed receive came back: the larger of records over the record limit, and an EMA of bytes over the byte limit (`ema_alpha`, 0.3 by default). `ByteBudgetController::saturation()` returns the same value.
- `self_regulation_recv_block_bytes` (gauge) is the actual bytes of the latest received block, against which the budget is the intent.
- `self_regulation_pressure_ratio` (gauge, 0 to 1) is `UnifiedPressure.level()`, written on any evaluation that moves it by 0.001 or more.
- `self_regulation_max_hold_releases_total` (counter) counts holds ended by `max_hold_secs` above `resume_below`, its `signal` label the source setting the level (`memory`, `ack_held`). A steady rate means memory the brake can't free is holding the level up.
- `self_regulation_kafka_gate_errors_total` (counter) counts Kafka actuator failures, its `op` label `pause` or `resume`. A sustained non-zero rate means the brake is off for the Kafka source, so alert on it.

With the `health` feature each gate registers a `self_regulation:<source>` health component that's `Unhealthy` while the source is paused, so `/readyz` returns 503 with no intake, unless `health.report_only` names it. The gate logs each edge once (`ObservingActuator` in `crates/scalo/src/sub/governor/gate.rs`):

```console
WARN  self-regulation: inbound PAUSED under pressure (memory/back-pressure brake)  source=kafka
INFO  self-regulation: inbound RESUMED  source=kafka
```

A hold that reaches `max_hold_secs` logs `hold reached max_hold` as a WARN, at most once a minute with the `logger` feature, with the `pressure`, `resume_below`, `held_secs` and `signal`. Pause and resume pairs about `max_hold_secs` apart with that warning mean the level isn't falling to `resume_below`, so check the memory guard and consumer lag.

## Tune

All tuning is in the `self_regulation` cascade section ([core-pillars/config.md](core-pillars/config.md)). The runtime reads it once when it builds the governor, so a change takes a restart. Every default gives a working governor. A bad number is sanitised with a warning, but an unknown profile or a mistyped field fails `from_cascade`.

```yaml
self_regulation:
  enabled: true            # master switch (default true)
  profile: throughput      # throughput | balanced | low_latency -- sizes the AIMD envelope
  pause_above: 0.80        # arm the inbound hold when combined pressure reaches this
  resume_below: 0.65       # release the hold when pressure drops to this (must be < pause_above)
  max_hold_secs: 30        # longest one hold lasts above resume_below; 0 = no bound
  md_factor: 0.5           # byte-budget decrease per held block, in (0, 1)
```

- `enabled` is the one key most apps touch, and `false` builds nothing.
- `profile` sizes the byte-budget envelope: start, ceiling, step and record cap. `throughput` starts big with a high ceiling, and `low_latency` starts small so blocks stay small. It's separate from `kafka.sizing.profile`, though the names match.
- `pause_above` and `resume_below` are the hysteresis band, and the gap stops the latch flapping. An inverted or non-finite band falls back to `0.80` and `0.65` with a warning.
- `max_hold_secs` bounds one hold, unless [a source that doesn't expire](#a-source-that-doesnt-expire) keeps it. `0` holds until the level falls to `resume_below`. [`hop_depth`](transport/backends-grpc-holds.md#hold-ladder) takes a rung's hold instead.
- `md_factor` is how hard to brake. `0.5` halves the budget a held block.
- `target_rho` has no effect, because the budget shrinks only while the latch holds. A config that sets it still loads.

The default `throughput` profile starts the byte budget at 16 MiB, so a small or memory-tight pod takes its first block at that size before the latch sees pressure. There's no key for the start budget, so pick `balanced` (8 MiB start) or `low_latency` (1 MiB start) for a small pod.

## What the brake guarantees

The brake stops new intake once the level reaches `pause_above` and shrinks the blocks after it. It doesn't bound memory admitted before the pause or stop an allocation under way: the usage reading can be 50 ms old, and one block can be larger than the headroom above the pause point. On a pod limited to 256-512 MiB a burst can OOM-kill the process within about a second with the brake on. So it's load shedding, not an OOM guarantee, and a pod needs headroom above the pause point for the largest block it takes.

`crates/scalo/tests/operational_memory.rs` checks that against a kernel OOM-killer. It runs `crates/scalo/examples/mem_loadgen.rs` in a container under a `--memory` limit, and asserts the process survives with the guard's `try_reserve` on and fails with it off. The script takes any failure of the second as the kill. It needs Docker, is `#[ignore]` and runs in the full test tier, or by hand with `scripts/operational-mem-test.sh <limit> <secs>`.
