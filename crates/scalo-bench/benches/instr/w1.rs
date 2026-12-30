// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w1.rs
// Purpose:   W1, the memory transport: a batch sent, received and committed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The fixture's batch through the memory transport on a current-thread
//! runtime, one `block_on` a batch. Each arm adds a step to the last:
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `send_recv_b64`: then `send_batch` and a `recv` of the whole batch. The
//!   completion boundary is the receive.
//! - `commit_b64`: then a `commit` of the batch's tokens.

use bench_harness::{Arm, BatchIteration};
use scalo::transport::{MemoryConfig, MemoryTransport, Record, TransportReceiver, TransportSender};

use crate::digests::EVENTS;
use crate::records::{B, N, digest, fixture, records};

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    SendRecv,
    Commit,
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let batch: Vec<Record> = records(&fixture(), |_| "events");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime");
        let config = MemoryConfig {
            buffer_size: B,
            ..MemoryConfig::default()
        };
        let transport = MemoryTransport::new(&config).expect("memory transport");
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let copy: Vec<Record> = batch.clone();
            if let Step::Copy = step {
                return (digest(&copy), copy.len() as u64);
            }
            runtime.block_on(async {
                let sent = transport.send_batch(&copy).await;
                assert!(sent.is_ok(), "send_batch: {sent:?}");
                let received = transport.recv(B).await.expect("recv");
                if let Step::Commit = step {
                    transport
                        .commit(&received.commit_tokens)
                        .await
                        .expect("commit");
                }
                (digest(&received.records), received.records.len() as u64)
            })
        });
        iteration
    })
    .expect(EVENTS)
    .path("memory");
    match step {
        Step::Copy => arm.control(),
        Step::SendRecv | Step::Commit => arm,
    }
}

/// W1's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("send_recv_b64", Step::SendRecv),
        arm("commit_b64", Step::Commit),
    ]
}
