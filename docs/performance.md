# Performance

Instruction counts for scalo's own hot paths, transport first. Pattern matching, parsing and scrubbing belong to grippo and are counted there.

Every count here has one setup: x86_64 (an Intel i7-1255U class core, the arm pinned to a P-core), the `bench` profile with no PGO or BOLT, glibc malloc with `glibc.malloc.tcache_count=4096`, and Gungraun's perf backend counting `instructions:u`. Each row records the runner version the lockfile resolved. There's no arm64 bench host, so the counts are x86_64 only.

No baseline is recorded yet. The counts come once `hyperi-ci bench table` builds the base and head revisions the same way. Until then the workloads below say what each arm measures, and no technique has a measured gain or loss to report.

## Running the bench

Run it on a quiet Linux host with `perf` access, one job at a time.

1. Check the 1-minute load is under 0.1 (`uptime`).
2. Build unpinned: `hyperi-ci bench install-runner`, `GUNGRAUN_RUNNER` exported as the path it prints, then `cargo bench -p scalo-bench --bench instr --features transport-memory,transport-grpc,compression,dlq,tiered-sink,sink-stack --no-run`.
3. Pick two physical cores, P-cores on a hybrid CPU (CPUs 0 and 2 below), and warm each for 45 s (`taskset -c 0 timeout 45 sh -c 'while :; do :; done'`). W7 and W8 run a worker on the second.
4. Run pinned: `env GLIBC_TUNABLES=glibc.malloc.tcache_count=4096 taskset -c 0,2 cargo bench -p scalo-bench --bench instr --features transport-memory,transport-grpc,compression,dlq,tiered-sink,sink-stack -- --default-tool=perf`.
5. To run one workload, add a filter. It matches the whole `FILE::GROUP::FUNCTION::ID` path, so W4 is `'*::dlq_entry::*'`.

The bench fails when a count isn't N x B, a batch digest differs from the arm's entry in `crates/scalo-bench/benches/instr/digests.rs`, or the process has other threads at the end than at the start. With `BENCH_ROWS_FILE` set, each arm's teardown appends one `BENCH_ROW` JSON line to it. Without it, step 4 runs the checks and records no row.

The target compiles on Windows and macOS to an empty `main`, because Gungraun is Linux only.

To compare two revisions, `hyperi-ci bench table` reads the `bench:` block in `.hyperi-ci.yaml` and runs in three steps.

1. `--before <rev> --after <rev> --build-only --out <dir>` builds both revisions in one directory path.
2. `--wait-load <dir> --cpus 0,2` waits for a quiet host and warms the CPUs.
3. `--reuse <dir> --cpus 0,2` runs the ABBA blocks and writes the table.

`--reuse` reads bench-harness's inventory file (ported from Derek's Gungraun bench automation framework) and the rows it writes to `BENCH_ROWS_FILE`. To see which function a count comes from, run Gungraun's callgrind tool (`--default-tool=callgrind`). Its counts never enter a table.

`scripts/gen_instr_fixture.py` regenerates `crates/scalo-bench/benches/instr/fixtures/records.ndjson` from a fixed seed and works out each arm's digest into `crates/scalo-bench/benches/instr/digests.rs`. `--check` fails when either committed file differs.

## Workloads

Every workload reads `crates/scalo-bench/benches/instr/fixtures/records.ndjson`: 64 JSON log lines from 136 B to 2.6 KiB, sent as one batch (B = 64). Each runs N = 30,000 batches, W8 runs 1,000, and each count is `instructions:u` per batch. Async arms build a current-thread runtime in setup and call `block_on` once a batch.

`copy_b64` clones the batch into an owned Vec and is each workload's control arm, which no transport change touches. In each table an arm adds one step to the arm above it, except the A/B arms, which are alternatives compared with the arm each names.

W1 is the memory transport. It enters `crates/scalo/src/sub/transport/memory/mod.rs`, the `send_batch` default in `crates/scalo/src/sub/transport/traits.rs` and the empty filter engine in `crates/scalo/src/sub/transport/filter/mod.rs`.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `send_recv_b64` | `send_batch`, then `recv` of the whole batch |
| `commit_b64` | `commit` of the batch's tokens |

W2 is the routed sender over two memory transports as custom routes `a` and `b`. It enters `crates/scalo/src/sub/transport/routed.rs`, `crates/scalo/src/sub/transport/custom.rs` and W1's memory paths. `two_routes_b64` is an A/B against `one_route_b64`.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `one_route_b64` | every record to `a`, one sender, one call |
| `two_routes_b64` | records alternating `a` and `b`, grouped by sender |

W3 turns a batch into its protobuf message. It enters `crates/scalo/src/sub/transport/grpc/batch.rs`, the prost encode and `crates/scalo/src/sub/compression/engine.rs`. The gRPC sender frames its records itself and leaves compression to tonic, so W3 doesn't cover it. Setup checks each encoded arm's output decodes back to the fixture with prost, flate2 and zstd. `gzip_b64` and `zstd_b64` are an A/B pair.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `to_proto_b64` | `records_to_proto` |
| `encode_b64` | the protobuf encode |
| `gzip_b64` | gzip at its default level |
| `zstd_b64` | zstd at its default level |

W6 is the outbound filter engine, what a sender does to a batch when outbound filters are set. It enters `partition_outbound` in `crates/scalo/src/sub/transport/filter/mod.rs` and the tier-1 rules in `crates/scalo/src/sub/transport/filter/compiled.rs`. `miss_b64`, `drop_b64` and `dlq_b64` are each an A/B against `none_b64`. The expected kept set comes from the fixture text, not the engine. Each arm checks the engine's result is `Ok`, or `FilteredDlq` for `dlq_b64`.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `none_b64` | `partition_outbound` with no rules |
| `miss_b64` | one rule, `level == "fatal"`, matching none |
| `drop_b64` | one `drop` rule, `level == "debug"`, matching 5 |
| `dlq_b64` | one `dlq` rule, `level == "error"`, matching 15 |

## Sink and spill workloads

W4 is the DLQ entry, what a service does to dead-letter a batch, up to the NDJSON a backend writes. It enters `crates/scalo/src/sub/dlq/entry.rs`: `DlqEntry::new`, `truncate_to`, and the `Serialize` impl that files a JSON payload under `_json`.

| Arm | Adds |
| --- | --- |
| `copy_b64` | each payload as an owned Vec |
| `entry_b64` | `DlqEntry::new`, then `truncate_to` at 512 KiB |
| `write_b64` | each entry serialised as an NDJSON line |
| `capped_b64` | the same at a 1 KiB cap |

`capped_b64` is an A/B against `write_b64`, where a longer record keeps its header and its payload is cut to 1 KiB. Setup checks each written buffer parses back into the fixture's entries. The digest weighs each record's original length and first byte, which a cut payload keeps.

W5 is ingest framing and the spill codec: an NDJSON body framed into records, then each encoded and decoded in memory as the tiered sink does. W8 is the disk. It enters `Ndjson` in `crates/scalo/src/sub/framing/mod.rs`, and `WorkBatch::from_ndjson`, `Record::encode` and `Record::decode` in `crates/scalo/src/sub/transport/work_batch.rs`. Setup checks `encode_b64`'s frames decode to the fixture.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the blob as an owned buffer |
| `frame_b64` | `WorkBatch::from_ndjson`, one zero-copy record a line |
| `encode_b64` | each record encoded as a spill frame |
| `decode_b64` | each frame decoded back to a record |

W7 is the outbound sink wrappers: a batch sent through `TieredSink` or `SinkStack` into a memory transport and received back. It enters `send_batch` in `crates/scalo/src/sub/tiered_sink/tiered.rs` and `crates/scalo/src/sub/sink_stack/mod.rs`, and `crates/scalo/src/sub/sink_stack/adaptive.rs`. The drain and sync timers are set to an hour, so neither fires inside a count. `tiered_b64`, `stack_b64` and `adaptive_b64` are each an A/B against `direct_b64`.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `direct_b64` | sent to the memory transport and received |
| `tiered_b64` | through `TieredSink`'s hot path |
| `stack_b64` | through `SinkStack` with its default fixed gate |
| `adaptive_b64` | through `SinkStack` with the adaptive gate |

W8 is the tiered sink's spill: a batch into `TieredSink` over a sender returning `Backpressured`, encoded and written to the spool, for 1,000 batches. It enters `spill_records` in `crates/scalo/src/sub/tiered_sink/tiered.rs`. The spool keeps every batch, so `spill_b64` warms on a throwaway batch. Setup first checks a batch drains from a second spool.

| Arm | Adds |
| --- | --- |
| `copy_b64` | the owned batch |
| `spill_b64` | spilled to the spool |

W9 is what a request costs through each receiver, client and server on one thread over loopback. It has a bench target of its own, `receive`, because its features would change the other workloads' rows: use `--bench receive --features receivers` in the steps above. A `_b1` arm sends 100,000 requests of one record, and a `_b64` arm 30,000 of the whole fixture. Each request is taken, checked and answered before the next.

| Arm | Taken by |
| --- | --- |
| `copy_b64` | nothing: the control |
| `push_b1` | the gRPC transport, `Push` |
| `route_batch_b1`, `route_batch_b64` | the gRPC transport, `RouteBatch` |
| `service_b1`, `service_b64` | an app's `RecordHandler` on `HttpServer` |
| `vector_b1`, `vector_b64` | the gRPC transport, Vector's `PushEvents` |
| `otlp_grpc_b1`, `otlp_grpc_b64` | `OtlpReceiver`, over gRPC |
| `otlp_http_b1`, `otlp_http_b64` | `OtlpReceiver`, over HTTP |
| `ingest_b1`, `ingest_b64` | the HTTP transport's NDJSON ingest |

The client's own work is in each count, so compare arms of one kind.
