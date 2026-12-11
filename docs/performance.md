# Performance

Instruction counts for scalo's own hot paths, transport first. Pattern matching, parsing and scrubbing are grippo's and are counted there.

Every table here shares one provenance: x86_64 (Intel i7-1255U class, the arm pinned to a P-core), the `bench` profile (no PGO or BOLT, unlike a shipped DFE build), glibc malloc with `glibc.malloc.tcache_count=4096`, Gungraun's perf backend counting `instructions:u`. Each row records the runner version the lockfile resolved. DFE's default nodes are arm64 and there is no arm64 bench host, so these counts are x86_64 only.

## How to run

On the bench host, in order:

1. Run each step with `hyperi-ai remote run --quiet -- <command>`, which takes the exclusive `bench-desktop-ubuntu` lease for the job and drops it after.
2. Check the 1-minute load is under 0.1 (`uptime`).
3. Build unpinned: `hyperi-ci bench install-runner`, then `cargo bench --bench instr --features transport-memory,transport-grpc,compression --no-run`.
4. Warm CPU 0 for 45 s (`taskset -c 0 timeout 45 sh -c 'while :; do :; done'`), then run pinned:
   `taskset -c 0 cargo bench --bench instr --features transport-memory,transport-grpc,compression -- --default-tool=perf --nocapture`.

Each arm's teardown prints a `BENCH_ROW` JSON line: its fixture fingerprint, records completed, output digest, allocator and threads. A count that isn't N x B, a digest that differs from the fixture's or a thread that appeared during the run fails the bench.

Two back-to-back runs on the bench host differed by at most 0.0007% on any arm, so a smaller change is noise.

The target compiles on Windows and macOS to an empty `main`, because Gungraun is Linux only.

## Techniques

| Technique | What it does | Where it won | Measured gain | Code it needs |
|---|---|---|---|---|

Techniques tried and lost:

| Technique | Where | What it cost |
|---|---|---|

## Workloads

Every workload reads `benches/instr/fixtures/records.ndjson`: 64 JSON log lines from 136 B to 2.6 KiB, sent as one batch (B = 64). Each runs N = 30,000 batches. Async arms build a current-thread runtime in setup and call `block_on` once a batch. `copy_b64` clones the batch into an owned Vec and is each workload's control arm: no transport change touches it.

W1 is the memory transport. Code it enters: `src/transport/memory/mod.rs`, the `send_batch` default in `src/transport/traits.rs`, `src/transport/filter/mod.rs` (the empty filter engine).

| Arm | Adds | Path | Unit | Instructions a record |
|---|---|---|---|---|
| `copy_b64` | the owned batch | copy | batch | |
| `send_recv_b64` | `send_batch`, then `recv` of the whole batch | memory | batch | |
| `commit_b64` | `commit` of the batch's tokens | memory | batch | |

W2 is the routed sender over two memory transports as custom routes `a` and `b`. Code it enters: `src/transport/routed.rs`, `src/transport/custom.rs`, and W1's memory paths.

| Arm | Adds | Path | Unit | Instructions a record |
|---|---|---|---|---|
| `copy_b64` | the owned batch | copy | batch | |
| `one_route_b64` | every record to `a`: one sender, one call | routed one sender | batch | |
| `two_routes_b64` | A/B against `one_route_b64`: records alternate `a` and `b`, grouped by sender first | routed grouped | batch | |

W3 is the gRPC wire, what the gRPC sender does to a batch before the wire. Code it enters: `src/transport/grpc/batch.rs`, the prost encode, `src/compression/engine.rs`.

| Arm | Adds | Path | Unit | Instructions a record |
|---|---|---|---|---|
| `copy_b64` | the owned batch | copy | batch | |
| `to_proto_b64` | `records_to_proto` | grpc batch | batch | |
| `encode_b64` | the protobuf encode | grpc batch | batch | |
| `gzip_b64` | gzip at its default level, A/B with `zstd_b64` | grpc batch gzip | batch | |
| `zstd_b64` | zstd at its default level | grpc batch zstd | batch | |

The encoded arms decode their last output with prost, flate2 and zstd in teardown and compare it with the fixture.

No baseline is recorded yet: the counts come once `hyperi-ci bench table` builds both revisions the same way.
