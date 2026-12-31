// Project:   scalo
// File:      crates/scalo-bench/benches/receive/main.rs
// Purpose:   The instructions a request costs through each of scalo's receivers
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `cargo bench -p scalo-bench --bench receive --features receivers -- --default-tool=perf`.
//! It has the `instr` target's harness, records and digests. The two are apart so that
//! the features here change none of that one's rows. docs/performance.md has how to
//! run them.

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
#[path = "../instr/digests.rs"]
#[allow(dead_code, reason = "instr uses the others")]
mod digests;
#[cfg(target_os = "linux")]
#[path = "../instr/records.rs"]
#[allow(dead_code, reason = "instr uses the others")]
mod records;
#[cfg(target_os = "linux")]
mod requests;
#[cfg(target_os = "linux")]
mod w9;

#[cfg(target_os = "linux")]
use std::hint::black_box;

#[cfg(target_os = "linux")]
use bench_harness::{Allocator, Case, Done, case, gungraun, run, teardown};
#[cfg(target_os = "linux")]
use gungraun::{LibraryBenchmarkConfig, library_benchmark, library_benchmark_group, main};

#[cfg(target_os = "linux")]
fn setup_w9(name: &str) -> Case {
    case("W9", &w9::arms(), name)
}

/// The harness's config, with this checkout's fixtures as the cargo fallback.
#[cfg(target_os = "linux")]
fn config() -> LibraryBenchmarkConfig {
    scalo_bench::start_in_repo();
    let checkout = std::path::Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/benches/instr/fixtures"
    ));
    let workloads = [("W9", "request", w9::arms())];
    bench_harness::config(
        Allocator::glibc(),
        "receive::receivers",
        &workloads,
        checkout,
    )
}

#[cfg(target_os = "linux")]
#[library_benchmark(setup = setup_w9, teardown = teardown)]
#[bench::copy_b64("copy_b64")]
#[bench::push_b1("push_b1")]
#[bench::route_batch_b1("route_batch_b1")]
#[bench::route_batch_b64("route_batch_b64")]
#[bench::vector_b1("vector_b1")]
#[bench::vector_b64("vector_b64")]
#[bench::otlp_grpc_b1("otlp_grpc_b1")]
#[bench::otlp_grpc_b64("otlp_grpc_b64")]
#[bench::otlp_http_b1("otlp_http_b1")]
#[bench::otlp_http_b64("otlp_http_b64")]
#[bench::ingest_b1("ingest_b1")]
#[bench::ingest_b64("ingest_b64")]
#[bench::service_b1("service_b1")]
#[bench::service_b64("service_b64")]
fn request(arm: Case) -> Done {
    black_box(run(arm))
}

#[cfg(target_os = "linux")]
library_benchmark_group!(name = receivers, benchmarks = [request]);

#[cfg(target_os = "linux")]
main!(config = config(), library_benchmark_groups = receivers);

#[cfg(not(target_os = "linux"))]
fn main() {}
