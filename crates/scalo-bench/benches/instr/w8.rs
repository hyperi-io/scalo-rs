// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w8.rs
// Purpose:   W8, the tiered sink's spill: a batch encoded and written to the spool
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `TieredSink` over a sender that answers `Backpressured`, on a current-thread
//! runtime, one `block_on` a batch. Setup's throwaway batch tries the sender
//! and spills, which opens the breaker for an hour, so every counted batch goes
//! straight to the spool. The completion boundary is the spill's write
//! returning.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `spill_b64`: then spilled: encoded, compressed and written to a segment.
//!   The spool keeps every batch, so the arm can't reset.
//!
//! The drain and sync intervals are an hour, so neither timer fires inside a
//! count. Before the count, `spill_b64`'s setup spills one batch to a second
//! spool, reopens it behind an open sender and checks what the drain delivers.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bench_harness::{Arm, BatchIteration, warm_throwaway};
use bytes::Bytes;
use scalo::tiered_sink::{TieredSink, TieredSinkConfig};
use scalo::transport::{
    DeliveryGuarantee, Record, SendResult, TransportBase, TransportResult, TransportSender,
};
use tokio::runtime::Runtime;

use crate::digests::ROUTE_A;
use crate::records::{B, digest, fixture, records};
use crate::w7::THREADS;

/// Batches a spill arm sends: at 28.6 KB a batch, a run spools about 29 MB.
const N_SPILL: usize = 1_000;

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    Spill,
}

/// Answers `Backpressured` while shut, and takes every record once open.
#[derive(Default)]
struct Gate {
    open: AtomicBool,
    taken: Mutex<Vec<Record>>,
}

impl TransportBase for Gate {
    fn close(&self) -> impl Future<Output = TransportResult<()>> + Send {
        std::future::ready(Ok(()))
    }
    fn is_healthy(&self) -> bool {
        true
    }
    fn name(&self) -> &'static str {
        "bench-gate"
    }
    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::Acknowledged
    }
}

impl TransportSender for Gate {
    fn send(&self, _destination: &str, _payload: Bytes) -> impl Future<Output = SendResult> + Send {
        std::future::ready(self.answer(&[]))
    }

    fn send_batch(&self, records: &[Record]) -> impl Future<Output = SendResult> + Send {
        std::future::ready(self.answer(records))
    }
}

impl Gate {
    fn answer(&self, records: &[Record]) -> SendResult {
        if !self.open.load(Ordering::Acquire) {
            return SendResult::Backpressured;
        }
        self.taken
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .extend_from_slice(records);
        SendResult::Ok
    }
}

fn config(spool: &tempfile::TempDir) -> TieredSinkConfig {
    let mut config = TieredSinkConfig::new(spool.path().join("spool"));
    config.circuit_failure_threshold = 1;
    config.circuit_reset_timeout_ms = 3_600_000;
    config.drain_interval_ms = 3_600_000;
    config.sync_interval_ms = 3_600_000;
    config
}

/// The sink is declared first, so it drops while the runtime is still alive.
struct Held {
    sink: TieredSink<Gate>,
    runtime: Runtime,
    _spool: tempfile::TempDir,
}

fn held() -> Held {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .on_thread_start(bench_harness::worker_started)
        .thread_keep_alive(Duration::from_secs(3600))
        // Overlapping spool writes queue on one blocking thread, so the
        // thread set the harness checks can't move.
        .max_blocking_threads(1)
        .build()
        .expect("current-thread runtime");
    let spool = tempfile::tempdir().expect("spool dir");
    let sink = runtime
        .block_on(TieredSink::new(Gate::default(), config(&spool)))
        .expect("tiered sink");
    Held {
        sink,
        runtime,
        _spool: spool,
    }
}

/// Spills `batch` to a separate spool, drains it to an open gate, and
/// returns the digest of what the drain delivered.
fn roundtrip(runtime: &Runtime, batch: &[Record]) -> u64 {
    let spool = tempfile::tempdir().expect("spool dir");
    runtime.block_on(async {
        let sink = TieredSink::new(Gate::default(), config(&spool))
            .await
            .expect("tiered sink");
        let sent = sink.send_batch(batch).await;
        assert!(sent.is_ok(), "spill send_batch: {sent:?}");
        sink.shutdown().await;
        let gate = Gate::default();
        gate.open.store(true, Ordering::Release);
        let mut config = config(&spool);
        config.drain_interval_ms = 5;
        let reader = TieredSink::new(gate, config)
            .await
            .expect("reopen the spool");
        while !reader.spool_is_empty().await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let taken = reader
            .inner()
            .taken
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        reader.shutdown().await;
        digest(&taken)
    })
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N_SPILL, B, move || {
        let batch: Vec<Record> = records(&fixture(), |_| "a");
        let held = held();
        if let Step::Spill = step {
            let drained = roundtrip(&held.runtime, &batch);
            assert_eq!(
                drained, ROUTE_A,
                "{name}: the drained spool differs from the fixture"
            );
            warm_throwaway(|| {
                let sent = held.runtime.block_on(held.sink.send_batch(&batch));
                assert!(sent.is_ok(), "spill send_batch: {sent:?}");
            });
        }
        let iteration: BatchIteration = Box::new(move |_: usize| {
            let copy: Vec<Record> = batch.clone();
            if let Step::Spill = step {
                let sent = held.runtime.block_on(held.sink.send_batch(&copy));
                assert!(sent.is_ok(), "spill send_batch: {sent:?}");
            }
            (digest(&copy), copy.len() as u64)
        });
        iteration
    })
    .expect(ROUTE_A)
    .threads(THREADS);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::Spill => arm.path("tiered spill").non_resettable(),
    }
}

/// W8's arms.
pub fn arms() -> Vec<Arm> {
    vec![arm("copy_b64", Step::Copy), arm("spill_b64", Step::Spill)]
}
