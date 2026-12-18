# Allocator

scalo picks no allocator, and takes no allocator dependency. The binary does, and jemalloc is the usual pick for a long-running, multi-threaded data-plane service: one set of heap stats and one profiling story.

In a container `MemoryGuard` reads the kernel's `memory.current`, which counts every page the process holds, arenas the allocator keeps after a free included. An allocator figure such as jemalloc's `stats.allocated` is read only when the binary registers it with `set_heap_source`, and the guard then takes the larger of it and the kernel figure.

`memory::set_heap_source(fn() -> usize)` registers a process-wide total-live-heap reader, set once at startup. On its own the allocator figure is narrower than the cgroup's: it can't see thread stacks, mmap'd buffers, a C library's own allocations, or pages the allocator keeps after a free. Where the guard has no usage source (its reservation counter, rung 6 in [memory.md](memory.md#usage-detection)), the heap source is the reading. `usage_source()` names it `max(explicit,cgroup-v2)`, or `explicit` on its own.

The source is allocator-agnostic: pass `cap::Cap::allocated`, a jemalloc `stats.allocated` reader (advance the epoch inside the closure), or any `fn() -> usize`.

The original `jemallocator` crate stopped at 0.5.4. The TiKV project maintains it as `tikv-jemallocator` from the same repo, <https://github.com/tikv/jemallocator>, so `tikv-` is the maintained line, not a side fork. There are three crates, each with one job:

- `tikv-jemalloc-sys` builds jemalloc and links it in. It compiles jemalloc's C source and links it statically into the binary, and comes in under the other two. Its version names the upstream build: `<crate version>+<jemalloc version>-<commit>`.
- `tikv-jemallocator` is the `#[global_allocator]` shim.
- `tikv-jemalloc-ctl` asks jemalloc how much it holds. Turn on its `stats` feature, or there are no stats to read.

Rust ships no allocator of its own, so a binary without jemalloc gets the platform's C `malloc`, glibc on Linux. The real choice is which C allocator, and jemalloc's heap stats and profiling are ahead of mimalloc's and snmalloc's.

## Two layers of memory protection

The two layers below differ in who sets them and what happens at the limit.

| Layer | Default | Behaviour |
| --- | --- | --- |
| 1, a capping allocator | opt-in | a hard cap that crashes before the OOM-kill |
| 2, `MemoryGuard` | on | cgroup-aware tracking and a backpressure signal |

Layer 2 is what most services need, and it's the one scalo provides. Layer 1 crashes through `handle_alloc_error`. It's an allocator the binary picks, a seatbelt for a binary that can't trust every dependency to honour backpressure.
