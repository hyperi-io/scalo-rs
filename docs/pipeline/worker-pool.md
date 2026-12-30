# Worker Pool

`AdaptiveWorkerPool` is the shared compute primitive for every data-plane service. Hybrid backend -- rayon for CPU-bound work, tokio JoinSet for async I/O -- and a permit semaphore that the scaler resizes at runtime.

The common pattern: one pool per process, built from the cascade at startup, then handed to every component that needs parallelism (`BatchEngine`, transforms, enrichers).

---

## Two APIs

The two entry points, what each runs on, and when to use it.

| API | Backend | Use for | Avoid for |
| --- | --- | --- | --- |
| `process_batch(items, f)` | rayon `par_iter` | JSON parse, transforms, compression, CEL eval, routing | Anything that needs `.await` |
| `fan_out_async(items, f)` | tokio `spawn`, concurrency cap | Enrichment lookups, external APIs, storage writes | Pure-CPU loops (steals from the runtime) |

CEL is the [Common Expression Language](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md). Both preserve input order. `process_batch` returns `Vec<Result<R, E>>`, and `fan_out_async` returns `Vec<Option<Result<R, E>>>` with `None` for a task that panicked. The async fan-out chunks at `async_concurrency` (default 32) to bound in-flight tasks.

A third method, `install(f)`, exposes the raw rayon pool for callers that need `par_iter_mut` or other rayon primitives not covered by `process_batch`. It takes no permit, so the scaler target doesn't throttle it. `BatchEngine` runs its mutable transform phase through `map_owned` instead, which takes owned items and obeys the target.

---

## Permit-throttling, not pool resize

Rayon pools cannot be resized after creation. The pool is built once at `max_threads` (default = `available_parallelism`, cgroup-aware) and a counting semaphore controls how many threads pick up work. A thread that finds no permit parks on a condition variable until one frees or the target grows.

The scaler moves the permit target -- never the underlying pool size.

A rayon split takes one permit before it runs its items through the processing closure and releases it when the split ends. The scaling controller moves only the number of permits, never the pool size.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Worker pool permits
    accDescr: process_batch hands its items to the rayon pool, fixed at max_threads. Each rayon split acquires a permit from the semaphore, whose target the scaling controller sets, before it calls the processing closure on its items, and releases the permit when its items are done.

    items["process_batch<br/>items"]
    pool["rayon pool<br/>max_threads"]
    controller["Scaling<br/>controller"]
    semaphore["Permit<br/>semaphore"]
    closure["Processing<br/>closure"]

    items --> pool
    pool -->|acquire| semaphore
    controller -->|target| semaphore
    semaphore -->|permit| closure
    items ~~~ controller

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    class semaphore core
```

*Figure 1. L4 Detail -- Worker pool permits. A split releases its permit once its items are done.* Up: [L4 Detail -- Pipeline stages](README.md).

See [`../../crates/scalo/src/sub/worker/pool.rs`](../../crates/scalo/src/sub/worker/pool.rs).

---

## Pressure-based scaling

A background controller (`ScalingController`, started by `start_scaling_loop`) samples CPU and memory every `scale_interval_secs` (default 5 s) and moves the permit target (`Semaphore::set_target`). The signals. The memory cap is checked first and returns before CPU is read:

| Signal | Direction | Step |
| --- | --- | --- |
| `memory_pressure > memory_pressure_cap` (default 0.80) | hard cap | clamp to `min_threads` |
| `cpu < grow_below` (default 0.60) | up | +2 permits |
| `grow_below <= cpu <= shrink_above` (default 0.85) | steady | unchanged |
| `shrink_above < cpu <= emergency_above` (default 0.95) | down | -1 permit |
| `cpu > emergency_above` | emergency down | -2 permits |

Memory pressure overrides everything -- when memory is hot we shrink to the floor and stay there, regardless of CPU. The clamp is to `[min_threads, max_threads]`. Each decision other than steady increments `worker_pool_scale_events_total{direction}`, and every tick sets gauges for active, available and target threads, CPU, memory and saturation.

The memory signal is the first available of the `MemoryGuard`'s pressure (attached with `set_memory_guard`), the highest ratio of usage (less inactive page cache) to `memory.max` or `memory.high` in the process's cgroup and those above it (on cgroup v1, the same usage over its one limit), and host memory used over total. CPU is the host-wide sample from `sysinfo`.

---

## Optional integrations

- `set_memory_guard(Arc<MemoryGuard>)` -- feed cgroup/process memory pressure into scaling decisions.
- `set_scaling_pressure(Arc<ScalingPressure>)` -- feed pool saturation back into the KEDA signal as the `worker_pool_saturation` component. The pool feeds it only when the app registers a `worker_pool_saturation` component, and otherwise the composite never sees it.

Each method exists only with its feature, `memory` or `scaling`. `ServiceRuntime` wires both automatically.

---

## Configuration

Cascade key `worker_pool`:

```yaml
worker_pool:
  min_threads: 2            # floor for scaling
  max_threads: 0            # 0 = auto-detect (cgroup-aware), else capped at available_parallelism
  grow_below: 0.60          # CPU below -> +2 permits
  shrink_above: 0.85        # CPU above -> -1 permit
  emergency_above: 0.95     # CPU above -> -2 permits
  memory_pressure_cap: 0.80 # memory above -> clamp to min_threads
  scale_interval_secs: 5
  async_concurrency: 32     # fan_out_async chunk size
  health_saturation_timeout_secs: 30
```

`validate()` rejects out-of-order thresholds at startup (`grow_below >= shrink_above`, `shrink_above >= emergency_above`, `min_threads > max_threads`) -- fail-fast on config typos. One exception: when `min_threads` is the DERIVED default (not user-set) and the CPU-derived ceiling lands below it (a 1-CPU cgroup resolves `max_threads = 1` under the default `min_threads = 2`), the min clamps down to the ceiling with an INFO log instead of failing -- a user-explicit contradictory pair still errors.

---

## Usage

```rust
use scalo::worker::AdaptiveWorkerPool;

let pool = std::sync::Arc::new(AdaptiveWorkerPool::from_cascade("worker_pool")?);
pool.register_metrics(metrics_manager);
pool.start_scaling_loop(shutdown.clone());

// CPU parallel
let results = pool.process_batch(&batch, |msg| transform(msg));

// Async fan-out
let enriched = pool.fan_out_async(&items, |item| async move {
    lookup_enrichment(item).await
}).await;
```

`ServiceRuntime` does the construction and `start_scaling_loop` plumbing automatically when the `worker-pool` feature is on -- apps just use `runtime.worker_pool`.

---

## API surface

The methods of `AdaptiveWorkerPool`, with the notes on result order after the table.

| Item | Purpose |
| --- | --- |
| `AdaptiveWorkerPool::new(cfg)` | Build pool with explicit config |
| `AdaptiveWorkerPool::from_cascade(key)` | Build pool from `worker_pool` cascade key |
| `process_batch(items, f)` | Rayon `par_iter` with permit throttling |
| `fan_out_async(items, f)` | Tokio fan-out with `async_concurrency` cap |
| `install(f)` | Raw rayon pool access -- no permit throttling |
| `register_metrics(mgr)` | Register operational gauges with `MetricsManager` |
| `start_scaling_loop(cancel)` | Spawn the pressure-based scaling controller |
| `set_memory_guard(guard)` | Attach memory pressure source for the scaler |
| `set_scaling_pressure(p)` | Feed pool saturation back into the KEDA pressure signal |
| `active_threads() -> usize` | Permits in use |
| `max_threads() -> usize` | Pool size (fixed at construction) |

`process_batch` and `fan_out_async` return results in input order. Dropping the `fan_out_async` future aborts the tasks it spawned.

---

## Related

- [batch-engine.md](batch-engine.md) -- primary consumer of the pool
- [scaling.md](scaling.md) -- `ScalingPressure` integration
- [../runtime/memory.md](../runtime/memory.md) -- `MemoryGuard` integration
- [../runtime/service-runtime.md](../runtime/service-runtime.md)
- [../auto-wiring.md](../auto-wiring.md)
- [../feature-flags.md](../feature-flags.md) -- `worker-pool`
- [../architecture.md](../architecture.md)
- [`../../crates/scalo/src/sub/worker/pool.rs`](../../crates/scalo/src/sub/worker/pool.rs) -- `AdaptiveWorkerPool`, `Semaphore`
- [`../../crates/scalo/src/sub/worker/scaler.rs`](../../crates/scalo/src/sub/worker/scaler.rs) -- `ScalingController`, watermark algorithm
- [`../../crates/scalo/src/sub/worker/config.rs`](../../crates/scalo/src/sub/worker/config.rs) -- `WorkerPoolConfig`, validation
- [`../../crates/scalo/src/sub/worker/metrics.rs`](../../crates/scalo/src/sub/worker/metrics.rs)

These sections moved, and each heading below keeps its old anchor.

### Source

The source links are in the list above.
