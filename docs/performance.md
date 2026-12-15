# Performance

Instruction counts for scalo's own hot paths, transport first. Pattern matching, parsing and scrubbing are grippo's and are counted there.

Every table here shares one provenance: x86_64 (Intel i7-1255U class, the arm pinned to a P-core), the `bench` profile (no PGO or BOLT, unlike a shipped DFE build), glibc malloc with `glibc.malloc.tcache_count=4096`, Gungraun's perf backend counting `instructions:u`. Each row records the runner version the lockfile resolved. DFE's default nodes are arm64 and there is no arm64 bench host, so these counts are x86_64 only.

## How to run

On the bench host, in order:

1. Run each step with `hyperi-ai remote run --quiet -- <command>`, which takes the exclusive `bench-desktop-ubuntu` lease for the job and drops it after.
2. Check the 1-minute load is under 0.1 (`uptime`).
3. Build unpinned: `hyperi-ci bench install-runner`, then `cargo bench --bench instr --features transport-memory,transport-grpc,compression,dlq,tiered-sink,sink-stack --no-run`.
4. Warm CPU 0 for 45 s (`taskset -c 0 timeout 45 sh -c 'while :; do :; done'`), then run pinned:
   `taskset -c 0 cargo bench --bench instr --features transport-memory,transport-grpc,compression,dlq,tiered-sink,sink-stack -- --default-tool=perf`.
   To run one workload, append a filter. It matches the whole `FILE::GROUP::FUNCTION::ID` path, so W4 is `'*::dlq_entry::*'`.

A count that isn't N x B, a batch digest other than the arm's in `benches/instr/digests.rs` or a thread that started or ended during the run fails the bench. With `BENCH_ROWS_FILE` set, each arm's teardown appends one `BENCH_ROW` JSON line to it. A plain `cargo bench` runs the checks and records no row.

Two back-to-back runs on the bench host differed by at most 0.0007% on any arm, so a smaller change is noise.

The target compiles on Windows and macOS to an empty `main`, because Gungraun is Linux only.

A base-vs-head comparison uses `hyperi-ci bench table`, which reads the `bench:` block in `.hyperi-ci.yaml`. `--before <rev> --after <rev> --build-only --out <dir>` builds both revisions in one directory path. `--wait-load <dir> --cpus 0,2` waits for a quiet host and warms the CPUs. `--reuse <dir> --cpus 0,2` runs the ABBA blocks and writes the table. `--reuse` reads bench-harness's inventory file (ported from Derek's Gungraun bench automation framework) and the rows it writes to `BENCH_ROWS_FILE`. Per-function attribution uses Gungraun's callgrind tool (`--default-tool=callgrind`) to diagnose a count, and its counts never enter a table.

`scripts/gen_instr_fixture.py` regenerates `benches/instr/fixtures/records.ndjson` from a fixed seed and works out each arm's digest into `benches/instr/digests.rs`. `--check` fails when either committed file differs.

## Techniques

| Technique | What it does | Where it won | Measured gain | Code it needs |
| --- | --- | --- | --- | --- |

Techniques tried and lost:

| Technique | Where | What it cost |
| --- | --- | --- |

## Workloads

Every workload reads `benches/instr/fixtures/records.ndjson`: 64 JSON log lines from 136 B to 2.6 KiB, sent as one batch (B = 64). Each runs N = 30,000 batches. Async arms build a current-thread runtime in setup and call `block_on` once a batch. `copy_b64` clones the batch into an owned Vec and is each workload's control arm: no transport change touches it.

W1 is the memory transport. Code it enters: `src/transport/memory/mod.rs`, the `send_batch` default in `src/transport/traits.rs`, `src/transport/filter/mod.rs` (the empty filter engine).

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `send_recv_b64` | `send_batch`, then `recv` of the whole batch | memory | batch | |
| `commit_b64` | `commit` of the batch's tokens | memory | batch | |

W2 is the routed sender over two memory transports as custom routes `a` and `b`. Code it enters: `src/transport/routed.rs`, `src/transport/custom.rs`, and W1's memory paths.

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `one_route_b64` | every record to `a`: one sender, one call | routed one sender | batch | |
| `two_routes_b64` | A/B against `one_route_b64`: records alternate `a` and `b`, grouped by sender first | routed grouped | batch | |

W3 is the gRPC wire, what the gRPC sender does to a batch before the wire. Code it enters: `src/transport/grpc/batch.rs`, the prost encode, `src/compression/engine.rs`.

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `to_proto_b64` | `records_to_proto` | grpc batch | batch | |
| `encode_b64` | the protobuf encode | grpc batch | batch | |
| `gzip_b64` | gzip at its default level, A/B with `zstd_b64` | grpc batch gzip | batch | |
| `zstd_b64` | zstd at its default level | grpc batch zstd | batch | |

Setup checks each encoded arm's output decodes to the fixture with prost, flate2 and zstd.

W4 is the DLQ entry, what a service does to dead-letter a batch up to the NDJSON a backend writes. Code it enters: `src/dlq/entry.rs` (`DlqEntry::new`, `truncate_to`, the `Serialize` impl that files a JSON payload under `_json`).

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | each payload as an owned Vec | copy | batch | |
| `entry_b64` | `DlqEntry::new`, then `truncate_to` at the default 512 KiB cap | dlq entry | batch | |
| `write_b64` | each entry serialised as an NDJSON line | dlq write | batch | |
| `capped_b64` | A/B against `write_b64` at a 1 KiB cap: the longer records have their header read and their payload cut | dlq write capped | batch | |

Setup checks each written arm's buffer parses back into the fixture's entries. Their digest weighs each record's original length and first byte, which a cut payload keeps.

W5 is ingest framing and the spill codec: an NDJSON body framed into records, then each spilled and replayed as the tiered sink does. Code it enters: `src/framing.rs` (`Ndjson`), `WorkBatch::from_ndjson`, `Record::encode` and `Record::decode` in `src/transport/work_batch.rs`.

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the blob as an owned buffer | copy | batch | |
| `frame_b64` | `WorkBatch::from_ndjson`, one zero-copy record a line | ndjson framing | batch | |
| `encode_b64` | each record encoded as a spill frame | spill encode | batch | |
| `decode_b64` | each frame decoded back to a record | spill decode | batch | |

Setup checks `encode_b64`'s frames decode to the fixture.

W6 is the outbound filter engine: what a sender does to a batch when outbound filters are configured, before the wire. Code it enters: `src/transport/filter/mod.rs` (`partition_outbound`), `src/transport/filter/compiled.rs` (tier-1 rules).

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `none_b64` | `partition_outbound` with no rules | filter none | batch | |
| `miss_b64` | one rule, `level == "fatal"`, that no record matches | filter tier 1 | batch | |
| `drop_b64` | one `drop` rule, `level == "debug"`, matching 5 records | filter tier 1 | batch | |
| `dlq_b64` | one `dlq` rule, `level == "error"`, matching 15 records | filter tier 1 | batch | |

The expected kept set comes from the fixture text, not the engine, and each arm checks the sender's answer: `Ok`, or `FilteredDlq` for `dlq_b64`.

W7 is the outbound sink wrappers: a batch sent through `TieredSink` or `SinkStack` into a memory transport and received back. Code it enters: `src/tiered_sink/tiered.rs` (`send_batch`), `src/sink_stack/mod.rs` (`send_batch`), `src/sink_stack/adaptive.rs`.

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `direct_b64` | sent to the memory transport and received | memory send recv | batch | |
| `tiered_b64` | A/B with `direct_b64`: through `TieredSink`'s hot path | tiered hot path | batch | |
| `stack_b64` | A/B with `direct_b64`: through `SinkStack` with its default fixed gate | sink stack fixed | batch | |
| `adaptive_b64` | A/B with `direct_b64`: through `SinkStack` with the adaptive gate | sink stack adaptive | batch | |

The drain and sync timers are set to an hour, so neither fires inside a count.

W8 is the tiered sink's spill: a batch into `TieredSink` over a sender answering `Backpressured`, encoded and written to the spool, for 1,000 batches. Code it enters: `src/tiered_sink/tiered.rs` (`spill_records`).

| Arm | Adds | Path | Unit | Instructions a record |
| --- | --- | --- | --- | --- |
| `copy_b64` | the owned batch | copy | batch | |
| `spill_b64` | spilled to the spool | tiered spill | batch | |

The spool keeps every batch, so `spill_b64` warms on a throwaway batch. Setup first checks a batch drains from a second spool.

No baseline is recorded yet: the counts come once `hyperi-ci bench table` builds both revisions the same way.
