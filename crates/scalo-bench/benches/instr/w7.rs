// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w7.rs
// Purpose:   W7, outbound sink wrappers: a batch through TieredSink or SinkStack into a memory transport
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The outbound wrappers over a memory transport that takes every batch, on a
//! current-thread runtime, one `block_on` a batch. The completion boundary is
//! the memory transport's receive.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `direct_b64`: then sent to the memory transport and received back.
//! - `tiered_b64`, `stack_b64`, `adaptive_b64`: A/B against `direct_b64`, not
//!   cumulative: the same send through `TieredSink`'s hot path, `SinkStack`
//!   with its default fixed gate, and `SinkStack` with the adaptive gate.
//!
//! The drain and sync intervals are an hour, so neither timer fires inside a
//! count, and blocking-pool threads are kept for an hour, so the thread the
//! spool opened on is still there at teardown.

use std::sync::Arc;
use std::time::Duration;

use bench_harness::{Arm, BatchIteration};
use scalo::sink_stack::{AdaptiveConfig, SinkStack, SinkStackConfig};
use scalo::tiered_sink::{TieredSink, TieredSinkConfig};
use scalo::transport::{
    AnySender, DynTransportSender, MemoryConfig, MemoryTransport, Record, TransportReceiver,
    TransportSender,
};
use tokio::runtime::Runtime;

use crate::digests::ROUTE_A;
use crate::records::{B, N, digest, fixture, records};

/// The threads setup leaves running: the blocking-pool thread the spool opened on.
pub const THREADS: [&str; 1] = ["tokio-rt-worker"];

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    Direct,
    Tiered,
    Stack,
    Adaptive,
}

/// The sink is declared first, so it drops while the runtime is still alive.
struct Held {
    tiered: TieredSink<AnySender>,
    stack: SinkStack,
    adaptive: SinkStack,
    memory: Arc<MemoryTransport>,
    runtime: Runtime,
    _spool: tempfile::TempDir,
}

fn held() -> Held {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(bench_harness::worker_started)
        .thread_keep_alive(Duration::from_secs(3600))
        .build()
        .expect("current-thread runtime");
    let config = MemoryConfig {
        buffer_size: B,
        ..MemoryConfig::default()
    };
    let memory = Arc::new(MemoryTransport::new(&config).expect("memory transport"));
    let spool = tempfile::tempdir().expect("spool dir");
    let mut sink = TieredSinkConfig::new(spool.path().join("spool"));
    sink.drain_interval_ms = 3_600_000;
    sink.sync_interval_ms = 3_600_000;
    let inner = AnySender::Custom(Arc::clone(&memory) as Arc<dyn DynTransportSender>);
    let tiered = runtime
        .block_on(TieredSink::new(inner, sink))
        .expect("tiered sink");
    let stack = SinkStack::new(Arc::clone(&memory), &SinkStackConfig::default());
    let adaptive = SinkStack::new(
        Arc::clone(&memory),
        &SinkStackConfig {
            adaptive: Some(AdaptiveConfig::default()),
            ..SinkStackConfig::default()
        },
    );
    Held {
        tiered,
        stack,
        adaptive,
        memory,
        runtime,
        _spool: spool,
    }
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let batch: Vec<Record> = records(&fixture(), |_| "a");
        let held = held();
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let copy: Vec<Record> = batch.clone();
            if let Step::Copy = step {
                return (digest(&copy), copy.len() as u64);
            }
            held.runtime.block_on(async {
                match step {
                    Step::Tiered => {
                        let sent = held.tiered.send_batch(&copy).await;
                        assert!(sent.is_ok(), "tiered send_batch: {sent:?}");
                    }
                    Step::Stack | Step::Adaptive => {
                        let stack = if let Step::Stack = step {
                            &held.stack
                        } else {
                            &held.adaptive
                        };
                        let outcome = stack.send_batch(copy).await;
                        assert!(outcome.result.is_ok(), "{name}: {:?}", outcome.result);
                        assert!(outcome.dead_letters.is_empty(), "{name}: dead letters");
                    }
                    Step::Direct | Step::Copy => {
                        let sent = held.memory.send_batch(&copy).await;
                        assert!(sent.is_ok(), "send_batch: {sent:?}");
                    }
                }
                let out: Vec<Record> = held.memory.recv(B).await.expect("recv").records;
                (digest(&out), out.len() as u64)
            })
        });
        iteration
    })
    .expect(ROUTE_A)
    .threads(THREADS);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::Direct => arm.path("memory send recv"),
        Step::Tiered => arm.path("tiered hot path"),
        Step::Stack => arm.path("sink stack fixed"),
        Step::Adaptive => arm.path("sink stack adaptive"),
    }
}

/// W7's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("direct_b64", Step::Direct),
        arm("tiered_b64", Step::Tiered),
        arm("stack_b64", Step::Stack),
        arm("adaptive_b64", Step::Adaptive),
    ]
}
