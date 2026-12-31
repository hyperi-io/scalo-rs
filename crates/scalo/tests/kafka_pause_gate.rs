// Project:   scalo
// File:      crates/scalo/tests/kafka_pause_gate.rs
// Purpose:   Real-broker proof that a gated Kafka consumer receives a fetch larger than its pause mark
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A pause makes librdkafka discard what it has fetched. When one fetch, once
//! unpacked, holds the process above the pause mark by itself, the consumer has
//! to hand it over before the gate pauses again, or it's fetched for ever.
//!
//! The pressure is this process's own resident memory, so the test has a
//! process to itself, started with [`FREED_GOES_BACK`]. It needs a Docker
//! daemon: without one it skips on a developer's machine and fails when `CI`
//! is set.

#![cfg(all(
    feature = "transport-kafka-test-support",
    feature = "governor",
    target_os = "linux"
))]

mod common;

use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::producer::{FutureProducer, FutureRecord};
use scalo::governor::{Hysteresis, InboundGate, Pressure, PressureSource, UnifiedPressure};
use scalo::transport::kafka::test_support::require_docker;
use scalo::transport::kafka::{KafkaAdmin, KafkaConfig, KafkaTransport};
use scalo::transport::{RecvLimits, TransportBase, TransportReceiver};

use common::kafka::shared_bootstrap;

const MIB: u64 = 1 << 20;
const RECORDS: usize = 300;
/// Records of the fetch that show it gets its turn. Each few cost another fetch
/// and unpack of the whole, so taking them all would time the host's CPU.
const WANTED: usize = RECORDS / 10;
/// How long without a new record means the consumer is stuck.
const STUCK_AFTER: Duration = Duration::from_secs(90);
/// One record's payload. It compresses to a few hundred bytes.
const RECORD_BYTES: usize = 1_200_000;
/// The memory limit the pressure is a fraction of.
const LIMIT: u64 = 200 * MIB;
/// The fraction of [`LIMIT`] that pauses the consumer, under half of the fetch.
const PAUSE_ABOVE: f64 = 0.80;

/// A record of the busy partition.
const BUSY_BYTES: usize = 900_000;
/// Records the busy partition stays ahead of the consumer. With no cap it writes
/// as fast as the disk goes, which holds up every other container on the host.
const BUSY_AHEAD: u64 = 200;

/// Memory a record takes once parsed, for each byte of its payload.
const PARSED: usize = 10;
/// Batches the pipeline holds parsed before it writes them.
const HELD_BATCHES: usize = 2;
/// Most the pipeline may add to the fetch: its batches of a slice and one
/// record each, parsed, and the process itself.
const HEADROOM: u64 = 192 * MIB;

/// Makes glibc return each large block to the kernel as it's freed. This is the
/// threshold glibc starts at, and setting it stops glibc raising it. Raised, it
/// can keep a discarded fetch, which holds the consumer for `max_hold` and then
/// hands it one receive of the caller's whole limit.
const FREED_GOES_BACK: (&str, &str) = ("MALLOC_MMAP_THRESHOLD_", "131072");

/// The broker's address, set in the process a test starts to drain in.
const BROKER: &str = "PAUSE_GATE_BROKER";

/// Resident bytes of this process.
fn resident() -> u64 {
    let status = std::fs::read_to_string("/proc/self/status").expect("status");
    let kib: u64 = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|rest| rest.split_whitespace().next()?.parse().ok())
        .expect("VmRSS");
    kib * 1024
}

/// Resident memory as a fraction of [`LIMIT`], keeping the highest it read.
struct Resident(AtomicU64);

impl PressureSource for Resident {
    fn name(&self) -> &'static str {
        "resident"
    }
    #[expect(
        clippy::cast_precision_loss,
        reason = "a byte count here is far below 2^52"
    )]
    fn sample(&self) -> Pressure {
        let now = resident();
        self.0.fetch_max(now, Ordering::Relaxed);
        Pressure::new(now as f64 / LIMIT as f64)
    }
    fn is_hard(&self) -> bool {
        true
    }
}

/// The partition with the large fetch. The other one is busy.
const LARGE: i32 = 1;

/// One record a batch, so the consumer frees each as it is read.
async fn fill(bootstrap: &str, topic: &str) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("compression.type", "zstd")
        .set("message.max.bytes", "2000000")
        .create()
        .expect("raw producer");
    let payload = "[1],".repeat(RECORD_BYTES / 4);
    for _ in 0..RECORDS {
        producer
            .send(
                FutureRecord::<(), str>::to(topic)
                    .partition(LARGE)
                    .payload(&payload),
                Duration::from_secs(30),
            )
            .await
            .expect("deliver");
    }
}

/// Keeps [`BUSY_AHEAD`] records the consumer hasn't `taken` in the other
/// partition for as long as it runs.
async fn keep_busy(bootstrap: String, topic: String, taken: Arc<AtomicU64>) {
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("linger.ms", "0")
        .create()
        .expect("raw producer");
    let payload = vec![7_u8; BUSY_BYTES];
    let mut sent = 0;
    loop {
        if sent >= taken.load(Ordering::Relaxed) + BUSY_AHEAD {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        }
        let record = FutureRecord::<(), [u8]>::to(&topic)
            .partition(1 - LARGE)
            .payload(&payload);
        producer
            .send(record, Duration::from_secs(30))
            .await
            .expect("deliver");
        sent += 1;
    }
}

#[test]
fn a_fetch_larger_than_the_pause_mark_is_received() {
    drain_in_own_process(scalo::test_name!(), false);
}

#[test]
fn a_busy_partition_leaves_a_large_fetch_its_turn() {
    drain_in_own_process(scalo::test_name!(), true);
}

/// Runs `test` again with [`FREED_GOES_BACK`] set, which glibc reads only as a
/// process starts, and drains there.
///
/// The broker is started here, because the run's shared broker is removed when
/// the parent of the process that started it exits.
fn drain_in_own_process(test: &str, busy: bool) {
    let runtime = tokio::runtime::Runtime::new().expect("runtime");
    if let Ok(bootstrap) = std::env::var(BROKER) {
        runtime.block_on(drain(bootstrap, busy));
        return;
    }
    if !require_docker() {
        return;
    }
    let bootstrap = runtime.block_on(shared_bootstrap());
    let (name, value) = FREED_GOES_BACK;
    let status = Command::new(std::env::current_exe().expect("this test's binary"))
        .args([test, "--exact", "--include-ignored", "--nocapture"])
        .env(name, value)
        .env(BROKER, bootstrap)
        .status()
        .expect("start the test's own process");
    assert!(status.success(), "{test}: {status}");
}

/// Reads [`WANTED`] records of the large fetch through a gated consumer.
async fn drain(bootstrap: String, busy: bool) {
    let topic = format!("pause-gate-{busy}-{}", std::process::id());
    KafkaAdmin::new(&KafkaConfig {
        brokers: vec![bootstrap.clone()],
        group: String::new(),
        ..Default::default()
    })
    .expect("kafka admin")
    .create_topics(&[(topic.as_str(), 2, 1)])
    .await
    .expect("create topic");
    fill(&bootstrap, &topic).await;
    // Records received from the busy partition.
    let others = Arc::new(AtomicU64::new(0));
    // Dropped at the end, which stops its task.
    let mut sender = tokio::task::JoinSet::new();
    if busy {
        let taken = Arc::clone(&others);
        sender.spawn(keep_busy(bootstrap.clone(), topic.clone(), taken));
    }

    let source = Arc::new(Resident(AtomicU64::new(0)));
    let pressure = UnifiedPressure::new(
        vec![Arc::clone(&source) as Arc<dyn PressureSource>],
        Hysteresis::new(PAUSE_ABOVE, 0.65).expect("valid band"),
    );
    let transport = KafkaTransport::new(&KafkaConfig {
        brokers: vec![bootstrap],
        group: topic.clone(),
        topics: vec![topic],
        ..Default::default()
    })
    .await
    .expect("kafka consumer");
    let actuator = transport.gate_actuator();
    let transport = transport.with_inbound_gate(InboundGate::new(Arc::new(pressure), actuator));

    let started = Instant::now();
    let mut received = std::collections::HashSet::new();
    let mut parsed = std::collections::VecDeque::new();
    let mut last_new = started;
    while received.len() < WANTED && last_new.elapsed() < STUCK_AFTER {
        let batch = transport
            .recv_limited(RecvLimits {
                max_records: 100,
                max_bytes: 32 * MIB,
            })
            .await
            .expect("recv");
        if batch.records.is_empty() {
            // The pipeline has written what it held by now.
            parsed.clear();
        } else {
            for token in &batch.commit_tokens {
                if token.partition == LARGE {
                    if received.insert(token.offset) {
                        last_new = Instant::now();
                    }
                } else {
                    others.fetch_add(1, Ordering::Relaxed);
                }
            }
            let bytes: usize = batch.records.iter().map(|r| r.payload.len()).sum();
            parsed.push_back(vec![1_u8; bytes * PARSED]);
            source.sample();
            if parsed.len() == HELD_BATCHES {
                parsed.clear();
            }
            // What a pipeline takes to write the batch.
            tokio::time::sleep(Duration::from_millis(20)).await;
            transport
                .commit(&batch.commit_tokens)
                .await
                .expect("commit");
        }
    }
    assert!(sender.try_join_next().is_none(), "the busy sender stopped");
    assert_eq!(
        busy,
        others.load(Ordering::Relaxed) > 0,
        "the other partition"
    );
    let peak = source.0.load(Ordering::Relaxed);
    println!(
        "received {} of {WANTED} and {} others in {:?}, peak {} MiB",
        received.len(),
        others.load(Ordering::Relaxed),
        started.elapsed(),
        peak / MIB
    );
    transport.close().await.expect("close");
    assert!(received.len() >= WANTED, "{} received", received.len());
    let last = received.iter().max().copied();
    assert_eq!(
        last,
        i64::try_from(received.len()).ok().map(|n| n - 1),
        "none skipped"
    );
    let fetch = (RECORDS * RECORD_BYTES) as u64;
    assert!(peak > fetch, "one fetch held them all: {peak}");
    assert!(peak < fetch + HEADROOM, "the drain stays small: {peak}");
}
