// Project:   scalo
// File:      crates/scalo/tests/prometheus_upkeep.rs
// Purpose:   Prove a metrics manager frees recorded histogram samples with no scrape
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A service nobody scrapes holds no histogram samples.
//!
//! The Prometheus recorder keeps every histogram sample in a bucket until a
//! render or an upkeep drains it into the series. An idle service with no
//! scraper renders nothing, so without an upkeep the samples pile up for the
//! life of the process. This records a million samples, waits up to one upkeep
//! interval with no scrape, and reads the heap back.
//!
//! This test owns the global allocator, which is why it is its own binary.
#![cfg(feature = "metrics")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicIsize, Ordering};
use std::time::{Duration, Instant};

use scalo::metrics::{MetricsConfig, MetricsManager};

/// Samples recorded: about 4 MB in the recorder's buckets. An upkeep takes about
/// a quarter second to drain them in a debug build, and more on a busy host.
const SAMPLES: usize = 250_000;

/// One upkeep interval, plus margin for a loaded runner.
const UPKEEP_WAIT: Duration = Duration::from_secs(7);

/// Bytes the heap may sit above its baseline once the samples are drained.
const TOLERANCE: isize = 1024 * 1024;

static LIVE: AtomicIsize = AtomicIsize::new(0);

/// The system allocator, tracking bytes live on the heap.
struct LiveBytes;

// SAFETY: every call forwards to the system allocator with the layout and
// pointer it was given, so the contract is the system allocator's own. The
// counter is an atomic and allocates nothing, so it cannot re-enter.
#[allow(unsafe_code, reason = "an allocator is an unsafe trait")]
unsafe impl GlobalAlloc for LiveBytes {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            LIVE.fetch_add(size(layout), Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        LIVE.fetch_sub(size(layout), Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new = unsafe { System.realloc(ptr, layout, new_size) };
        if !new.is_null() {
            LIVE.fetch_add(
                isize::try_from(new_size).unwrap_or(isize::MAX) - size(layout),
                Ordering::Relaxed,
            );
        }
        new
    }
}

fn size(layout: Layout) -> isize {
    isize::try_from(layout.size()).unwrap_or(isize::MAX)
}

#[global_allocator]
static ALLOCATOR: LiveBytes = LiveBytes;

/// Record [`SAMPLES`] samples and wait for the heap to drop back.
async fn assert_samples_are_freed(case: &str) {
    // The first upkeep runs at once, and would drain samples as they're recorded.
    tokio::time::sleep(Duration::from_secs(1)).await;
    let histogram = metrics::histogram!("upkeep_probe_seconds");
    let baseline = LIVE.load(Ordering::Relaxed);
    // The most held, as an upkeep can drain some while others are recorded.
    let mut recorded = 0;
    for i in 0..SAMPLES {
        #[expect(
            clippy::cast_precision_loss,
            reason = "a sample count is far below 2^52"
        )]
        histogram.record(i as f64);
        if i % 1_000 == 0 {
            recorded = recorded.max(LIVE.load(Ordering::Relaxed) - baseline);
        }
    }
    assert!(
        recorded > 2 * TOLERANCE,
        "{case}: the samples were held at all: {recorded} bytes over baseline"
    );

    let deadline = Instant::now() + UPKEEP_WAIT;
    loop {
        let held = LIVE.load(Ordering::Relaxed) - baseline;
        if held < TOLERANCE {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{case}: {held} bytes still held a full upkeep interval after recording, \
             {recorded} at the peak"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// One test, because the recorder and the heap count are the process's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recorded_samples_are_freed_within_one_upkeep_interval() {
    let build = || MetricsManager::with_config(MetricsConfig::offline("upkeep"));

    let manager = build();
    assert_samples_are_freed("no listener").await;
    drop(manager);

    let mut manager = std::thread::spawn(build).join().expect("a manager");
    manager
        .start_server("127.0.0.1:0")
        .await
        .expect("the listener starts");
    assert_samples_are_freed("built outside the runtime, then a listener").await;
}
