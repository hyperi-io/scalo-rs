// Project:   scalo
// File:      crates/scalo-bench/benches/receive/w9.rs
// Purpose:   W9, a request through each receiver, from its socket to `recv`
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One request over a loopback socket into a production receiver, its answer read
//! and its records taken with `recv`. Client and receiver share the one thread, so
//! a row counts both. The client sends ready-made bytes, so what moves a row is the
//! receiver.
//!
//! - `copy_b64`: the batch cloned, the control arm.
//! - `<kind>_b1`: one record, where the cost of a request shows.
//! - `<kind>_b64`: the whole fixture.

use std::rc::Rc;

use bench_harness::{Arm, BatchIteration};
use scalo::transport::Record;

use crate::digests::UNKEYED;
use crate::records::{B, digest, fixture, records};
use crate::requests::{Client, Kind, Ready, Receiver};

/// The digest of the first record, with no key.
const FIRST: u64 = 0x0000_0000_7d7b_0241;

/// Whether `got` is the fixture's `lines`. Vector's protocol keeps a line's fields
/// and not its bytes.
fn is_same(kind: Kind, got: &[Record], lines: &[Vec<u8>]) -> bool {
    let json = |bytes: &[u8]| -> serde_json::Value { serde_json::from_slice(bytes).expect("JSON") };
    got.len() == lines.len()
        && got.iter().zip(lines).all(|(got, line)| match kind {
            Kind::Vector => json(&got.payload) == json(line),
            // A body of one line is one record as it came, line end included.
            Kind::Ingest => got.payload.trim_ascii_end() == line.as_slice(),
            _ => got.payload == line.as_slice(),
        })
}

fn control() -> Arm {
    Arm::batch("copy_b64", 30_000, B, || {
        let batch = records(&fixture(), |_| "");
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let copy = batch.clone();
            (digest(&copy), copy.len() as u64)
        });
        iteration
    })
    .expect(UNKEYED)
    .path("copy")
    .interference_sensitive(false)
    .control()
}

fn arm(name: &'static str, kind: Kind, size: usize) -> Arm {
    let (n, expected) = if size == 1 {
        (100_000, FIRST)
    } else {
        (30_000, UNKEYED)
    };
    Arm::batch(name, n, size, move || {
        let lines: Rc<[Vec<u8>]> = fixture().into_iter().take(size).collect();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime");
        let (receiver, mut client, ready) = runtime.block_on(async {
            let (receiver, at) = Receiver::start(kind).await;
            let client = Client::connect(kind, at).await;
            (receiver, client, Ready::new(kind, at, &lines))
        });
        let mut exchange = move || {
            runtime.block_on(async {
                client.send(&ready).await;
                receiver.take().await
            })
        };
        let first = exchange();
        assert!(is_same(kind, &first, &lines), "{name}: other records came");
        let whole = digest(&first);
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let got = exchange();
            let is_whole = digest(&got) == whole;
            (if is_whole { expected } else { 0 }, got.len() as u64)
        });
        iteration
    })
    .expect(expected)
    .path(kind.name())
}

/// W9's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        control(),
        arm("push_b1", Kind::Push, 1),
        arm("route_batch_b1", Kind::RouteBatch, 1),
        arm("route_batch_b64", Kind::RouteBatch, B),
        arm("vector_b1", Kind::Vector, 1),
        arm("vector_b64", Kind::Vector, B),
        arm("otlp_grpc_b1", Kind::OtlpGrpc, 1),
        arm("otlp_grpc_b64", Kind::OtlpGrpc, B),
        arm("otlp_http_b1", Kind::OtlpHttp, 1),
        arm("otlp_http_b64", Kind::OtlpHttp, B),
        arm("ingest_b1", Kind::Ingest, 1),
        arm("ingest_b64", Kind::Ingest, B),
        arm("service_b1", Kind::Service, 1),
        arm("service_b64", Kind::Service, B),
    ]
}
