// Project:   scalo
// File:      benches/instr/w8.rs
// Purpose:   W8, the tiered sink's spill: a batch encoded and written to the spool
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `TieredSink` over a sender that answers `Backpressured`, on a current-thread
//! runtime, one `block_on` a batch. The first batch tries the sender and
//! spills, which opens the breaker for an hour, so every later batch goes
//! straight to the spool. The completion boundary is the spill's write
//! returning.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `spill_b64`: then spilled: encoded, compressed and written to a segment.
//!
//! The drain and sync intervals are an hour, so neither timer fires inside a
//! count. Verify shuts the sink, reopens the spool behind an open sender, and
//! digests the last batch the drain delivers.

use std::cell::RefCell;
use std::rc::Rc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::tiered_sink::{TieredSink, TieredSinkConfig};
use scalo::transport::{
    DeliveryGuarantee, Record, SendResult, TransportBase, TransportResult, TransportSender,
};
use tokio::runtime::Runtime;

use crate::harness::{Arm, Case, threads};
use crate::records::{B, digest, expected, fixture, records};

/// Batches a spill bench sends: at 28.6 KB a batch, a run spools about 29 MB.
pub const N_SPILL: usize = 1_000;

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

/// The sink is declared first, so it drops while the runtime is still alive.
struct Held {
    sink: RefCell<Option<TieredSink<Gate>>>,
    runtime: Runtime,
    spool: tempfile::TempDir,
}

fn config(spool: &tempfile::TempDir) -> TieredSinkConfig {
    let mut config = TieredSinkConfig::new(spool.path().join("spool"));
    config.circuit_failure_threshold = 1;
    config.circuit_reset_timeout_ms = 3_600_000;
    config.drain_interval_ms = 3_600_000;
    config.sync_interval_ms = 3_600_000;
    config
}

fn held() -> Rc<Held> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .thread_keep_alive(Duration::from_secs(3600))
        // Overlapping spool writes queue on one blocking thread, so the
        // thread count the harness checks can't move.
        .max_blocking_threads(1)
        .build()
        .expect("current-thread runtime");
    let spool = tempfile::tempdir().expect("spool dir");
    let sink = runtime
        .block_on(TieredSink::new(Gate::default(), config(&spool)))
        .expect("tiered sink");
    Rc::new(Held {
        sink: RefCell::new(Some(sink)),
        runtime,
        spool,
    })
}

/// Shuts the counted sink, drains its spool to an open gate, and digests the
/// last batch delivered.
fn drained_digest(held: &Held) -> u64 {
    let sink = held.sink.borrow_mut().take().expect("the counted sink");
    held.runtime.block_on(async {
        sink.shutdown().await;
        let gate = Gate::default();
        gate.open.store(true, Ordering::Release);
        let mut config = config(&held.spool);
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
        assert_eq!(taken.len(), N_SPILL * B, "the spool holds every batch");
        digest(&taken[taken.len() - B..])
    })
}

fn arm(name: &'static str, step: Step) -> Arm {
    Arm::new(name, move || {
        let (lines, fingerprint) = fixture();
        let batch: Vec<Record> = records(&lines, |_| "a");
        let want = expected(&lines, |_| "a");
        let held = held();
        let counted = Rc::clone(&held);
        let iteration = Box::new(move |_: usize| -> (u64, u64) {
            let copy: Vec<Record> = batch.clone();
            if let Step::Spill = step {
                let sink = counted.sink.borrow();
                let sink = sink.as_ref().expect("the counted sink");
                let sent = counted.runtime.block_on(sink.send_batch(&copy));
                assert!(sent.is_ok(), "spill send_batch: {sent:?}");
            }
            (copy.len() as u64, digest(&copy))
        });
        Case {
            name,
            b: B,
            path: match step {
                Step::Copy => "copy",
                Step::Spill => "tiered spill",
            },
            iteration,
            expect: Box::new(move |_| (B as u64, want)),
            fingerprint,
            threads: threads(),
            verify: match step {
                Step::Copy => None,
                Step::Spill => Some(Box::new(move || drained_digest(&held))),
            },
        }
    })
}

/// W8's arms.
pub fn arms() -> Vec<Arm> {
    vec![arm("copy_b64", Step::Copy), arm("spill_b64", Step::Spill)]
}
