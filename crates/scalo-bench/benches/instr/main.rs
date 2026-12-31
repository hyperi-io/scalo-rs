// Project:   scalo
// File:      crates/scalo-bench/benches/instr/main.rs
// Purpose:   The instr target: scalo's transport workloads counted under Gungraun
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `cargo bench -p scalo-bench --bench instr --features transport-memory,transport-grpc,compression,dlq,tiered-sink,sink-stack
//! -- --default-tool=perf` counts each arm's batches. Ids go by name so adding
//! an arm doesn't shift a baseline. The arms, counted loop and teardown checks
//! come from bench-harness, ported from Derek's Gungraun bench
//! automation framework.
//! docs/performance.md has the workloads, how to run them on the bench host
//! and the tables.
//!
//! W1 the memory transport, W2 the routed sender, W3 the gRPC wire, W4 the
//! DLQ entry, W5 ingest framing and the spill codec, W6 the outbound filter
//! engine, W7 the outbound sink wrappers, W8 the tiered sink's spill.

#![cfg_attr(
    target_os = "linux",
    allow(missing_docs, reason = "the bench macros generate the items")
)]
#![cfg_attr(
    target_os = "linux",
    allow(
        clippy::significant_drop_tightening,
        reason = "Gungraun's library_benchmark macro holds a lock to its end"
    )
)]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::missing_panics_doc,
    clippy::cast_possible_truncation,
    reason = "a case that fails to build is a bench bug, and counts fit in u64"
)]

#[cfg(target_os = "linux")]
#[allow(dead_code, reason = "the receive target uses the others")]
mod digests;
#[cfg(target_os = "linux")]
mod records;
#[cfg(target_os = "linux")]
mod w1;
#[cfg(target_os = "linux")]
mod w2;
#[cfg(target_os = "linux")]
mod w3;
#[cfg(target_os = "linux")]
mod w4;
#[cfg(target_os = "linux")]
mod w5;
#[cfg(target_os = "linux")]
mod w6;
#[cfg(target_os = "linux")]
mod w7;
#[cfg(target_os = "linux")]
mod w8;

#[cfg(target_os = "linux")]
use std::hint::black_box;

#[cfg(target_os = "linux")]
use bench_harness::{Allocator, Arm, Case, Done, Workload, case, gungraun, run, teardown};
#[cfg(target_os = "linux")]
use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group, main};

/// The target and group names as Gungraun prints them, the front of each arm's `bench_key`.
#[cfg(target_os = "linux")]
const MODULE: &str = "instr::transport";

/// Each workload, the bench function that runs it, and its arms.
#[cfg(target_os = "linux")]
const WORKLOADS: [(&str, &str, fn() -> Vec<Arm>); 8] = [
    ("W1", "memory", w1::arms),
    ("W2", "routed", w2::arms),
    ("W3", "grpc_wire", w3::arms),
    ("W4", "dlq_entry", w4::arms),
    ("W5", "ingest_spill", w5::arms),
    ("W6", "outbound_filter", w6::arms),
    ("W7", "sink_wrappers", w7::arms),
    ("W8", "tiered_spill", w8::arms),
];

#[cfg(target_os = "linux")]
fn workloads() -> Vec<Workload<'static>> {
    WORKLOADS
        .into_iter()
        .map(|(label, function, arms)| (label, function, arms()))
        .collect()
}

#[cfg(target_os = "linux")]
fn setup(workload: &str, name: &str) -> Case {
    let Some((_, _, arms)) = WORKLOADS.iter().find(|(label, _, _)| *label == workload) else {
        unreachable!("invariant: every setup below names a workload in WORKLOADS");
    };
    case(workload, &arms(), name)
}

#[cfg(target_os = "linux")]
fn setup_w1(name: &str) -> Case {
    setup("W1", name)
}
#[cfg(target_os = "linux")]
fn setup_w2(name: &str) -> Case {
    setup("W2", name)
}
#[cfg(target_os = "linux")]
fn setup_w3(name: &str) -> Case {
    setup("W3", name)
}
#[cfg(target_os = "linux")]
fn setup_w4(name: &str) -> Case {
    setup("W4", name)
}
#[cfg(target_os = "linux")]
fn setup_w5(name: &str) -> Case {
    setup("W5", name)
}
#[cfg(target_os = "linux")]
fn setup_w6(name: &str) -> Case {
    setup("W6", name)
}
#[cfg(target_os = "linux")]
fn setup_w7(name: &str) -> Case {
    setup("W7", name)
}
#[cfg(target_os = "linux")]
fn setup_w8(name: &str) -> Case {
    setup("W8", name)
}

/// The harness's config, with this checkout's fixtures as the cargo fallback.
#[cfg(target_os = "linux")]
fn config() -> LibraryBenchmarkConfig {
    scalo_bench::start_in_repo();
    let checkout = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/benches/instr/fixtures"
    ));
    bench_harness::config(Allocator::glibc(), MODULE, &workloads(), checkout)
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w1, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::send_recv_b64("send_recv_b64")]
#[bench::commit_b64("commit_b64")]
fn memory(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w2, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::one_route_b64("one_route_b64")]
#[bench::two_routes_b64("two_routes_b64")]
fn routed(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w3, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::to_proto_b64("to_proto_b64")]
#[bench::encode_b64("encode_b64")]
#[bench::gzip_b64("gzip_b64")]
#[bench::zstd_b64("zstd_b64")]
fn grpc_wire(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w4, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::entry_b64("entry_b64")]
#[bench::write_b64("write_b64")]
#[bench::capped_b64("capped_b64")]
fn dlq_entry(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w5, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::frame_b64("frame_b64")]
#[bench::encode_b64("encode_b64")]
#[bench::decode_b64("decode_b64")]
fn ingest_spill(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w6, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::none_b64("none_b64")]
#[bench::miss_b64("miss_b64")]
#[bench::drop_b64("drop_b64")]
#[bench::dlq_b64("dlq_b64")]
fn outbound_filter(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w7, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::direct_b64("direct_b64")]
#[bench::tiered_b64("tiered_b64")]
#[bench::stack_b64("stack_b64")]
#[bench::adaptive_b64("adaptive_b64")]
fn sink_wrappers(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w8, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::spill_b64("spill_b64")]
fn tiered_spill(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
library_benchmark_group!(
    name = transport,
    benchmarks = [
        memory,
        routed,
        grpc_wire,
        dlq_entry,
        ingest_spill,
        outbound_filter,
        sink_wrappers,
        tiered_spill
    ]
);

#[cfg(target_os = "linux")]
main!(config = config(), library_benchmark_groups = transport);

#[cfg(not(target_os = "linux"))]
fn main() {}
