// Project:   scalo
// File:      benches/instr/w1.rs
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

use scalo::transport::{MemoryConfig, MemoryTransport, Record, TransportReceiver, TransportSender};
use tokio::runtime::Runtime;

use crate::harness::{Arm, Case, threads};
use crate::records::{B, digest, expected, fixture, records};

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    SendRecv,
    Commit,
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("current-thread runtime")
}

fn arm(name: &'static str, step: Step) -> Arm {
    Arm::new(name, move || {
        let (lines, fingerprint) = fixture();
        let batch: Vec<Record> = records(&lines, |_| "events");
        let want = expected(&lines, |_| "events");
        let runtime = runtime();
        let config = MemoryConfig {
            buffer_size: B,
            ..MemoryConfig::default()
        };
        let transport = MemoryTransport::new(&config).expect("memory transport");
        let iteration = Box::new(move |_: usize| -> (u64, u64) {
            let copy: Vec<Record> = batch.clone();
            if let Step::Copy = step {
                return (copy.len() as u64, digest(&copy));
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
                (received.records.len() as u64, digest(&received.records))
            })
        });
        Case {
            name,
            b: B,
            path: "memory",
            iteration,
            expect: Box::new(move |_| (B as u64, want)),
            fingerprint,
            threads: threads(),
            verify: None,
        }
    })
}

/// W1's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("send_recv_b64", Step::SendRecv),
        arm("commit_b64", Step::Commit),
    ]
}
