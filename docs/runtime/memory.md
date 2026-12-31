# Memory

`MemoryGuard` is the cgroup-aware OOM-prevention layer. It tracks process memory against a detected or configured limit, and hot-path code reads its atomic `under_pressure()` check to decide whether to take more work or shed load.

It's a guard, not a limit. scalo never OOM-kills its own process and takes no allocator dependency ([allocator.md](allocator.md)), with `#![deny(unsafe_code)]`. It reports pressure, and the caller decides what to do with it.

The kernel OOM-kills the process when the cgroup limit is hit, the worst outcome: in-flight requests vanish, on-disk state can tear, and Kubernetes restarts the pod with no graceful drain. `MemoryGuard` lets the process refuse new work before the kernel gets there.

Memory pressure brakes inbound intake and never the outbound drain, because gating the drain deadlocks by stopping the thing that frees memory ([backpressure.md](../backpressure.md), [self-regulation.md](../self-regulation.md)). The guard publishes the ratio and owns none of these policies:

| Reader | On `under_pressure()` |
| --- | --- |
| HTTP server | 503 Service Unavailable |
| Kafka receiver | pause its assigned partitions |
| `BatchEngine` | smaller batches, more frequent flushes |
| `ScalingPressure`, fed through `set_memory` | jump the KEDA signal to 100 past its memory gate |
| Spool and tiered-sink drain | reserve each record before it reads it |

A drain whose reservation is refused ends that read after its first record, so it goes on in smaller batches.

## Limit detection

`MemoryGuard::new(config)` reads `config.limit_bytes`. Zero, the default, auto-detects with `detect_memory_limit`:

| Priority | Source | File |
| --- | --- | --- |
| 1 | cgroup v2 | `memory.max`, the lowest from the process's own cgroup up to `/sys/fs/cgroup` |
| 2 | cgroup v1 | `/sys/fs/cgroup/memory/memory.limit_in_bytes` |
| 3 | system memory | `sysinfo::System::total_memory()` |

A container sees its own cgroup at `/sys/fs/cgroup`. A systemd service's is further down, such as `system.slice/app.service`, so `MemoryMax` on the service or on a slice above it is the limit. A cgroup limit above the host's memory gives way to the host's.

The detected limit is scaled by `cgroup_headroom`, 0.85 by default, to leave room for code, stacks, allocator fragmentation and cgroup-charged page cache. Rust has no GC, so no spike headroom is needed. Where cgroup v2 sets `memory.high` below that figure the limit is `memory.high` instead, because the kernel throttles allocations there before `memory.max` OOM-kills (`detect_memory_high`, `effective_auto_limit`).

A 4 GiB cgroup on the defaults gets about 3.4 GiB of effective limit, and backpressure at 80% of that, about 2.72 GiB or 68% of the cgroup limit. That matches the OpenTelemetry Collector's `limit_percentage: 80`.

## Usage detection

Both halves of the pressure ratio come from the kernel. `UsageSource` is picked once per guard, in this order:

| Rung | Source | Reads | Log name |
| ---: | --- | --- | --- |
| 1 | cgroup v2 | `memory.current` less `inactive_file` | `cgroup-v2` |
| 2 | cgroup v1 | `memory.usage_in_bytes` less `total_inactive_file` | `cgroup-v1` |
| 3 | procfs | `/proc/self/status` `VmRSS` | `proc-status` |
| 4 | Windows working set | `GetProcessMemoryInfo` `WorkingSetSize` | `working-set` |
| 5 | macOS task info | `pti_resident_size` | `task-info` |
| 6 | reservations | - | `reservations` |

Rung 1 reads `memory.current` and `inactive_file` from `memory.stat` in every cgroup with a limit. Each has its own limit, and the one with the least room under it decides, so other services that fill a shared slice hold this one back too. Where none has a limit, or the host's memory is lower, a second reading counts too, from the first rung that can be read: `/sys/fs/cgroup` itself in a container, `VmRSS` on a cgroup v2 host. With `limit_bytes` set that one is the only reading. Rung 2 reads v1's under `/sys/fs/cgroup/memory/`.

Both read the working set kubelet evicts on: usage less the inactive page cache, which the kernel reclaims before it OOM-kills. So file writes (a spool, staged uploads) mostly don't count, whatever allocator the binary installed, though a failed read of `memory.stat` leaves the full charge in place.

Rung 3 is for a Linux process where neither cgroup rung can be read. It reads kB, so no page-size constant can be wrong on a 16K or 64K kernel. Rungs 4 and 5 read this process's resident memory on Windows and macOS (`proc_pidinfo(PROC_PIDTASKINFO)` on macOS).

Rung 6 is the last resort, where the OS exposes none of these. The guard then sees only bytes callers reserved by hand, and says so with a warning at init. A binary can add an allocator figure beside any rung with `set_heap_source` ([allocator.md](allocator.md)).

The reading is cached for 50 ms. The guard is sampled per payload on the receive path, and the kernel charges memory in per-CPU batches, so a reading is approximate below that interval anyway.

## The admission ledger

Bytes admitted since the last reading and not yet released are added to it, so a burst inside one window is charged against the limit, not against a reading that came before it. A fresh sample restarts the ledger, marked before the file is read. The reading is a cached estimate, and a reader can briefly see the old sample against an empty ledger.

A release names no lease, so it discharges the oldest charges first. A lease taken before a sample and released after it spends bytes the fresh reading counts, never a charge made since. While an older lease is outstanding, a newer one's release is spent on it, so the ledger over-counts by at most what was outstanding at the sample, until that lease ends or the next sample. A release never discharges more than is outstanding, so a double release leaves no credit behind.

`current_bytes()` is that estimate: what the kernel charges, plus what was admitted against the current reading. `reserved_bytes()` is the outstanding byte leases from `add_bytes`, and from `try_reserve` on rung 6, less `release`. They're different numbers, and both are exposed.

`try_reserve(n)` checks a projected admission (`usage() + n <= limit`), and how it charges depends on the source. With a kernel source (rungs 1 to 5) it charges the ledger and leaves the reservation counter alone, because the kernel uncharges the bytes when they're freed, so callers behind it in the same cache window see the admission. With a heap source it checks the heap figure live and charges nothing. On rung 6 it charges the reservation counter, so each admission needs a `release`.

`lease(n)` and `lease_unchecked(n)` are the same two charges as a `MemoryLease`, which gives its bytes back on drop and discharges the reading window it was charged in, so a newer lease's drop is never spent on an older one. `MemoryLease::carry(bytes)` ties the lease to a `Bytes` block until its last clone or slice drops.

`lease_ahead(n)` is for bytes the caller has yet to allocate. A lease leaves the ledger at the next reading, which can come before the allocation and hold nothing of it. This one stays counted until the first reading after `mark_allocated()` or `carry(..)`, or until it drops. Bytes allocated before that call can count twice.

## Thresholds and the hot path

```yaml
memory:
  limit_bytes: 0           # 0 = auto-detect
  pressure_threshold: 0.80 # backpressure at 80% of effective limit
  cgroup_headroom: 0.85    # use 85% of detected cgroup limit
```

`pressure_threshold` is the one setting `under_pressure()` uses. The self-regulation latch uses `self_regulation.pause_above` and `resume_below` instead, so moving `pressure_threshold` doesn't move it. `under_pressure()` returns a bool, and `pressure()` returns `Low` (ratio under 0.5), `Medium` or `High` (at or over `pressure_threshold`) for log and metric labels. There's no separate warn, soft or hard tier.

The pressure reads are atomics, and the usage file is read at most once per 50 ms. A charge or a release takes the ledger's mutex for a few additions.

```rust
let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::from_env("MYAPP")));

// On data arrival -- checked and charged in one step, refused if it would exceed:
if !guard.try_reserve(payload_len) {
    return Err(BackpressureError::MemoryFull);   // 503 / pause / spill
}

// After data is flushed/sent/dropped (lease accounting; admission reads the kernel):
guard.release(payload_len);

// Cheap hot-path probe:
if guard.under_pressure() {
    return shed_load();
}
```

- `try_reserve(n)` is one cached usage read, then a check and a charge under the ledger's mutex. On rung 6 it uses the reservation counter alone, and rolls that back over the limit.
- `add_bytes(n)` charges the ledger and the reservation counter, with no check.
- `release(n)` takes it off both. The reservation counter floors at zero, and the ledger discharges oldest-first and never past what's outstanding.
- `under_pressure()` is one cached usage read and a compare, with one file read or OS call per 50 ms.
- `pressure_ratio()` is the same read and one division. Over 1.0 is a burst, retained memory or a limit set too low.

## What reads the guard

`ServiceRuntime::build` builds the guard from the `memory` config section with the `{PREFIX}_MEMORY_*` env vars over it, and hands the `Arc<MemoryGuard>` to:

- `AdaptiveWorkerPool`, through `set_memory_guard(...)`, which scales down under pressure.
- `BatchEngine`, through `auto_wire(..., Some(&memory_guard))`, which cuts batch size under pressure.
- The self-regulation governor, built from the same guard.

Apps read `runtime.memory_guard` directly. `{PREFIX}_MEMORY_LIMIT_BYTES` sets the limit, `{PREFIX}_MEMORY_PRESSURE_THRESHOLD` the threshold (0.80 by default) and `{PREFIX}_MEMORY_CGROUP_HEADROOM` the headroom (0.85 by default).

Self-regulation (the `governor` feature) is on by default, and `self_regulation.enabled = false` turns it off. It reads the guard's pressure to drive the inbound brake and an AIMD byte budget, and one hold for memory lasts at most `self_regulation.max_hold_secs` (30 by default, 0 for no limit), unless `hop_depth` sets the hold or [a source that doesn't expire](../self-regulation.md#a-source-that-doesnt-expire) keeps it. Its metrics are `self_regulation_*` ([self-regulation.md](../self-regulation.md)).

`ScalingPressure` takes memory through `set_memory` as a hard gate. Past `memory_gate_threshold`, 0.8 by default, the autoscaler signal jumps straight to its maximum, skipping the weighted composite, to force a scale-up before an OOM-kill. `ServiceRuntime` feeds the gate from the guard when `scaling.runtime_feed` is on ([scaling.md](../pipeline/scaling.md#runtime-feed)).

## API surface

The public items of the `memory` module and their job.

<details><summary>The guard and its config</summary>

| Item | Purpose |
| --- | --- |
| `memory::set_heap_source(fn() -> usize) -> bool` | add an allocator figure, set once |
| `MemoryGuard::new(config)` | build, detecting the source and limit |
| `MemoryGuard::with_usage_source(config, source)` | build on a pinned `UsageSource` |
| `MemoryGuard::try_reserve(n) -> bool` | projected-admission check |
| `MemoryGuard::add_bytes(n)` | unchecked lease tracking |
| `MemoryGuard::release(n)` | end a lease, oldest charge first |
| `MemoryGuard::lease(n)`, `lease_unchecked(n)` | the same, as a `MemoryLease` that drops its own bytes |
| `MemoryGuard::lease_ahead(n)`, `MemoryLease::mark_allocated()` | a lease taken before its bytes are allocated |
| `MemoryLease::carry(Bytes) -> Bytes` | hold the lease for the block's life |
| `MemoryGuard::under_pressure() -> bool` | the hot-path probe |
| `MemoryGuard::pressure() -> MemoryPressure` | three levels for logs and labels |
| `MemoryGuard::pressure_ratio() -> f64` | usage over the effective limit |
| `MemoryGuard::current_bytes() -> u64` | kernel charge plus admitted bytes |
| `MemoryGuard::reserved_bytes() -> u64` | outstanding leases, not usage |
| `MemoryGuard::usage_source() -> &'static str` | the source in force |
| `MemoryGuard::limit_bytes() -> u64` | the effective limit, after headroom |
| `UsageSource` | the six rungs, below |
| `MemoryGuardConfig` | the serde config struct |
| `MemoryGuardConfig::from_cascade()` | load from the config cascade |
| `MemoryGuardConfig::from_env(prefix)` | build from `{PREFIX}_MEMORY_*` |
| `MemoryPressure` | `Low`, `Medium`, `High` |
| `cgroup::detect_memory_limit() -> u64` | limit detection on its own |
| `cgroup::detect_memory_pressure() -> Option<f64>` | highest usage, less inactive page cache, over a cgroup's limits |

</details>

`UsageSource` is `CgroupV2`, `CgroupV1`, `ProcStatus`, `WorkingSet`, `TaskInfo` or `Reservations`, and `#[non_exhaustive]`. `MemoryBudget` is one producer's byte cap under the guard, and `cgroup::detect_memory_high()` and `detect_memory_stall()` read `memory.high` and PSI. `set_heap_source` returns false if a source is already set. `release` never erases a charge made after a re-sample.

The governor and byte budget are in [self-regulation.md](../self-regulation.md), cgroup limit detection in [runtime-context.md](runtime-context.md), and `ServiceRuntime` in [service-runtime.md](service-runtime.md). The `memory` and `governor` features are in [feature-flags.md](../feature-flags.md). The source is [crates/scalo/src/sub/memory/guard.rs](../../crates/scalo/src/sub/memory/guard.rs), [crates/scalo/src/sub/memory/cgroup.rs](../../crates/scalo/src/sub/memory/cgroup.rs) and [crates/scalo/src/sub/memory/usage.rs](../../crates/scalo/src/sub/memory/usage.rs).
