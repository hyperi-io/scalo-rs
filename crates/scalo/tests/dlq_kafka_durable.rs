// Project:   scalo
// File:      crates/scalo/tests/dlq_kafka_durable.rs
// Purpose:   Real-broker proof of what a Kafka DLQ flush() waits for and reports
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Real-broker tests for `Dlq::flush` over the Kafka backend.
//!
//! NO mocks: scalo's DLQ produces, and a raw rdkafka consumer reads what
//! landed. The broker is paused, stopped and restarted under a live DLQ, and
//! it refuses records past its own size ceiling.
//!
//! They need a Docker daemon: without one they skip on a developer's machine and
//! fail when `CI` is set.
//!
//! ```text
//! cargo nextest run --features dlq-kafka,dlq-http,transport-kafka-test-support --test dlq_kafka_durable --ignore-default-filter --no-capture
//! ```

#![cfg(all(feature = "dlq-kafka", feature = "transport-kafka-test-support", unix))]

mod common;

use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message as _;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use scalo::dlq::{
    Dlq, DlqConfig, DlqEntry, DlqError, DlqMode, DlqRouting, FileDlqConfig, KafkaDlqConfig,
    RotationPeriod,
};
use scalo::test_name;
use scalo::transport::kafka::test_support::require_docker;
use scalo::transport::kafka::{KafkaAdmin, KafkaConfig};
use tokio_util::sync::CancellationToken;

/// An ack wait long enough to outlast a paused broker, or one restarting.
const LONG_ACK_WAIT: Duration = Duration::from_secs(30);

/// The default `kafka.send_timeout_ms`, the barrier's ack wait.
fn ack_wait() -> Duration {
    Duration::from_millis(KafkaDlqConfig::default().send_timeout_ms)
}

/// `config` with its Kafka ack wait set to [`LONG_ACK_WAIT`].
fn long_ack_wait(mut config: DlqConfig) -> DlqConfig {
    config.kafka.send_timeout_ms = u64::try_from(LONG_ACK_WAIT.as_millis()).expect("fits");
    config
}

/// Record ceiling of the topics the broker refuses oversize records on.
const SMALL_TOPIC_MAX_BYTES: &str = "262144";

/// Raw payload bytes past [`SMALL_TOPIC_MAX_BYTES`] once base64'd, under the
/// producer's own 16 MiB ceiling, and under the 512 KiB Kafka is given whole.
const OVER_BROKER_LIMIT: usize = 300_000;

/// Entries sent per phase.
const ENTRIES: usize = 5;

/// The run's shared broker, warmed up, and its bootstrap address.
async fn shared_broker() -> String {
    let bootstrap = common::kafka::shared_bootstrap().await;
    warm_up(&bootstrap).await;
    bootstrap
}

/// A broker only `test` uses, because the test pauses or stops it, warmed
/// up, and its bootstrap address.
async fn own_broker(
    test: &str,
) -> (
    scalo::deployment::test_support::shared_service::OwnedContainer,
    String,
) {
    let (node, bootstrap) = common::kafka::broker_alone(test).await;
    warm_up(&bootstrap).await;
    (node, bootstrap)
}

/// Wait until the broker has taken a record, off the topics under test.
///
/// A JVM broker that has just logged "started" can take longer than the 5 s
/// ack wait to answer its first produce, most of all with several brokers
/// starting on one host. A test whose own warm-up flush paid that cost failed
/// on the ack wait rather than on what it checks.
async fn warm_up(bootstrap: &str) {
    create_topic(bootstrap, WARM_UP_TOPIC).await;
    broker_takes_a_record(bootstrap).await;
}

/// The topic [`warm_up`] writes to, apart from the topics under test.
const WARM_UP_TOPIC: &str = "dlq.broker-warm-up";

/// Wait until the broker acks a record on [`WARM_UP_TOPIC`]: after a start,
/// and after a restart, which can take longer than the 30 s ack wait.
async fn broker_takes_a_record(bootstrap: &str) {
    const WARM_UP_WITHIN: Duration = Duration::from_secs(120);
    let topic = WARM_UP_TOPIC;
    let producer: rdkafka::producer::FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("warm-up producer");
    producer
        .send(
            rdkafka::producer::FutureRecord::to(topic)
                .payload("warm")
                .key("warm"),
            WARM_UP_WITHIN,
        )
        .await
        .unwrap_or_else(|(e, _)| {
            panic!("the broker took no record within {WARM_UP_WITHIN:?}: {e}")
        });
}

/// The producer side of the DLQ: an empty group subscribes to nothing, and a
/// short reconnect backoff picks a restarted broker up promptly.
fn kafka_config(bootstrap: &str) -> KafkaConfig {
    KafkaConfig {
        brokers: vec![bootstrap.to_string()],
        group: String::new(),
        ..Default::default()
    }
    .with_override("reconnect.backoff.max.ms", "500")
}

async fn create_topic(bootstrap: &str, topic: &str) {
    let admin = KafkaAdmin::new(&kafka_config(bootstrap)).expect("kafka admin");
    admin
        .create_topics(&[(topic, 1, 1)])
        .await
        .expect("create topic");
}

/// Create `topic` and land one entry on it through a DLQ of its own with
/// [`LONG_ACK_WAIT`], so the topic's first produce is paid before the test's
/// own DLQ, whose ack wait is the default 5 s, writes to it. Under load that
/// first produce outlasted 5 s and failed a warm-up flush, not the check.
async fn create_warm_topic(bootstrap: &str, topic: &str) {
    create_topic(bootstrap, topic).await;
    let warmer = spawn_dlq(
        &long_ack_wait(dlq_config(DlqMode::KafkaOnly, topic, None)),
        &kafka_config(bootstrap),
    );
    warmer.send(entry("topic-warm-up")).await.expect("queued");
    warmer
        .flush()
        .await
        .expect("the topic took its first entry");
    warmer.shutdown().await.expect("warm-up DLQ shutdown");
}

/// A topic whose own record ceiling is [`SMALL_TOPIC_MAX_BYTES`], so the
/// broker refuses a record the producer queued. `KafkaAdmin` sets 16 MiB on
/// every topic it creates, hence the raw client.
async fn create_small_topic(bootstrap: &str, topic: &str) {
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("raw admin");
    let spec = NewTopic::new(topic, 1, TopicReplication::Fixed(1))
        .set("max.message.bytes", SMALL_TOPIC_MAX_BYTES);
    for result in admin
        .create_topics(&[spec], &AdminOptions::new())
        .await
        .expect("create topics")
    {
        result.expect("topic created");
    }
}

/// Only the barrier writes: the batch and tick triggers are out of reach.
fn dlq_config(mode: DlqMode, topic: &str, file_dir: Option<&Path>) -> DlqConfig {
    DlqConfig {
        mode,
        queue_capacity: 1024,
        batch_size: 1024,
        flush_interval_ms: 600_000,
        file: FileDlqConfig {
            enabled: file_dir.is_some(),
            path: file_dir.map_or_else(|| "/nonexistent".into(), Path::to_path_buf),
            rotation: RotationPeriod::Daily,
            max_age_days: Some(1),
            compress_rotated: scalo::compression::Compression::NONE,
            ..FileDlqConfig::default()
        },
        kafka: KafkaDlqConfig {
            enabled: true,
            routing: DlqRouting::Common,
            common_topic: Some(topic.to_string()),
            ..KafkaDlqConfig::default()
        },
        ..DlqConfig::default()
    }
}

fn spawn_dlq(config: &DlqConfig, kafka: &KafkaConfig) -> Dlq {
    Dlq::spawn(config, "svc", Some(kafka), CancellationToken::new()).expect("spawn DLQ")
}

fn entry(reason: &str) -> DlqEntry {
    DlqEntry::new("svc", reason, br#"{"k":"v"}"#.to_vec())
}

/// An entry past [`SMALL_TOPIC_MAX_BYTES`] once base64'd. The bytes are
/// pseudo-random so compression cannot bring the record back under it.
fn oversize_entry(reason: &str) -> DlqEntry {
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let payload: Vec<u8> = (0..OVER_BROKER_LIMIT)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect();
    DlqEntry::new("svc", reason, payload)
}

async fn send_all(dlq: &Dlq, prefix: &str, count: usize) {
    for i in 0..count {
        dlq.send(entry(&format!("{prefix}-{i}")))
            .await
            .expect("queued");
    }
}

/// The `reason` of every entry on `topic`, read from the start of partition 0
/// up to its high watermark.
fn read_reasons(bootstrap: &str, topic: &str) -> Vec<String> {
    read_entries(bootstrap, topic)
        .iter()
        .map(|entry| entry["reason"].as_str().unwrap_or_default().to_string())
        .collect()
}

/// Every entry on `topic` as JSON, read from the start of partition 0 up to
/// its high watermark.
fn read_entries(bootstrap: &str, topic: &str) -> Vec<serde_json::Value> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", format!("verify-{topic}"))
        .set("enable.auto.commit", "false")
        .create()
        .expect("verify consumer");
    let (low, high) = consumer
        .fetch_watermarks(topic, 0, Duration::from_secs(10))
        .expect("fetch watermarks");
    let mut assignment = TopicPartitionList::new();
    assignment
        .add_partition_offset(topic, 0, Offset::Beginning)
        .expect("assign partition");
    consumer.assign(&assignment).expect("assign");

    let expected = usize::try_from(high - low).expect("non-negative record count");
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut entries = Vec::with_capacity(expected);
    while entries.len() < expected && Instant::now() < deadline {
        match consumer.poll(Duration::from_millis(200)) {
            Some(Ok(msg)) => entries
                .push(serde_json::from_slice(msg.payload().unwrap_or_default()).expect("DLQ JSON")),
            Some(Err(e)) => panic!("verify consumer error on {topic}: {e}"),
            None => {}
        }
    }
    assert_eq!(
        entries.len(),
        expected,
        "read {topic} up to its high watermark"
    );
    entries
}

async fn read_reasons_async(bootstrap: &str, topic: &str) -> Vec<String> {
    let bootstrap = bootstrap.to_string();
    let topic = topic.to_string();
    tokio::task::spawn_blocking(move || read_reasons(&bootstrap, &topic))
        .await
        .expect("verify task")
}

/// The `reason` of every entry the file backend wrote, oldest first.
fn file_reasons(dir: &Path) -> Vec<String> {
    scalo_testkit::dlq_file_lines(dir, "svc")
        .iter()
        .map(|line| {
            let entry: serde_json::Value = serde_json::from_str(line).expect("DLQ JSON");
            entry["reason"].as_str().unwrap_or_default().to_string()
        })
        .collect()
}

/// Replace the file backend's directory with a regular file so every write fails.
fn break_file_backend(dir: &Path) {
    std::fs::remove_dir_all(dir.join("svc")).expect("remove DLQ dir");
    std::fs::write(dir.join("svc"), b"not a directory").expect("plant file");
}

/// A flush returns only once the broker has acked what it covers. With the
/// broker paused nothing can be acked, so the flush must still be waiting.
#[tokio::test]
async fn a_flush_returns_only_after_the_broker_acks() {
    if !require_docker() {
        return;
    }
    let topic = "dlq.acked";
    let (node, bootstrap) = own_broker(test_name!()).await;
    create_warm_topic(&bootstrap, topic).await;
    let dlq = spawn_dlq(
        &long_ack_wait(dlq_config(DlqMode::KafkaOnly, topic, None)),
        &kafka_config(&bootstrap),
    );
    // Connection and topic metadata are paid before the broker is paused.
    send_all(&dlq, "warm", 1).await;
    dlq.flush().await.expect("warm-up flush");

    common::kafka::pause(&node).await;
    send_all(&dlq, "acked", ENTRIES).await;
    let flusher = {
        let dlq = dlq.clone();
        tokio::spawn(async move { dlq.flush().await })
    };
    tokio::time::sleep(Duration::from_secs(3)).await;
    let waited = !flusher.is_finished();
    common::kafka::unpause(&node).await;
    assert!(
        waited,
        "flush returned while the paused broker could not have acked anything"
    );

    let result = tokio::time::timeout(LONG_ACK_WAIT + Duration::from_secs(15), flusher)
        .await
        .expect("flush resolves within its bound")
        .expect("flush task");
    result.expect("flush is Ok once the broker acks");

    // Read straight after the flush: everything it covered is already there.
    let reasons = read_reasons_async(&bootstrap, topic).await;
    for i in 0..ENTRIES {
        let want = format!("acked-{i}");
        assert!(reasons.contains(&want), "{want} missing from {reasons:?}");
    }
    assert_eq!(dlq.dropped(), 0);
}

/// With the broker stopped, the flush gives up at its bound, reports the
/// loss, and counts every entry once -- and not again once the broker returns.
/// The long ack wait gives the producer time to find the restarted broker.
#[tokio::test]
async fn a_flush_with_the_broker_down_fails_within_its_bound_and_counts_the_loss() {
    if !require_docker() {
        return;
    }
    let topic = "dlq.down";
    let (node, bootstrap) = own_broker(test_name!()).await;
    create_warm_topic(&bootstrap, topic).await;
    let dlq = spawn_dlq(
        &long_ack_wait(dlq_config(DlqMode::KafkaOnly, topic, None)),
        &kafka_config(&bootstrap),
    );
    send_all(&dlq, "warm", 1).await;
    dlq.flush().await.expect("warm-up flush");

    common::kafka::stop(&node).await;
    send_all(&dlq, "lost", ENTRIES).await;
    let started = Instant::now();
    let result = dlq.flush().await;
    let took = started.elapsed();
    eprintln!("flush with the broker down returned {result:?} after {took:?}");
    std::assert_matches!(
        result,
        Err(DlqError::Kafka(_)),
        "a flush the broker never acked must fail, got {result:?}"
    );
    assert!(
        took < LONG_ACK_WAIT + Duration::from_secs(10),
        "flush held the caller for {took:?}"
    );
    assert_eq!(dlq.dropped(), ENTRIES as u64, "every unacked entry counted");

    common::kafka::restart(&node).await;
    broker_takes_a_record(&bootstrap).await;
    send_all(&dlq, "after", ENTRIES).await;
    dlq.flush()
        .await
        .expect("flush is Ok once the broker is back");
    assert_eq!(
        dlq.dropped(),
        ENTRIES as u64,
        "the entries lost at the earlier flush are not counted again"
    );
    let reasons = read_reasons_async(&bootstrap, topic).await;
    assert!(
        !reasons.iter().any(|r| r.starts_with("lost-")),
        "an entry reported lost must not land later: {reasons:?}"
    );
    for i in 0..ENTRIES {
        let want = format!("after-{i}");
        assert!(reasons.contains(&want), "{want} missing from {reasons:?}");
    }
}

/// The flush waits on Kafka off the runtime: a single-threaded runtime keeps
/// running a ticking task for the whole wait.
#[tokio::test(flavor = "current_thread")]
async fn the_runtime_keeps_running_while_a_flush_waits_on_kafka() {
    if !require_docker() {
        return;
    }
    let topic = "dlq.runtime";
    let (node, bootstrap) = own_broker(test_name!()).await;
    create_warm_topic(&bootstrap, topic).await;
    let dlq = spawn_dlq(
        &dlq_config(DlqMode::KafkaOnly, topic, None),
        &kafka_config(&bootstrap),
    );
    send_all(&dlq, "warm", 1).await;
    dlq.flush().await.expect("warm-up flush");

    common::kafka::stop(&node).await;
    send_all(&dlq, "stalled", ENTRIES).await;

    let ticks = Arc::new(AtomicU64::new(0));
    let ticker = {
        let ticks = Arc::clone(&ticks);
        tokio::spawn(async move {
            let mut every = tokio::time::interval(Duration::from_millis(10));
            every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                every.tick().await;
                ticks.fetch_add(1, Ordering::Relaxed);
            }
        })
    };
    let started = Instant::now();
    let result = dlq.flush().await;
    let took = started.elapsed();
    ticker.abort();
    let advanced = ticks.load(Ordering::Relaxed);
    eprintln!("flush took {took:?}; the ticker advanced {advanced} times meanwhile");

    assert!(result.is_err(), "no broker, so the flush fails: {result:?}");
    assert!(
        took >= ack_wait(),
        "the flush returned after {took:?} -- it did not wait on Kafka"
    );
    let possible = u64::try_from(took.as_millis() / 10).unwrap_or(u64::MAX);
    assert!(
        advanced * 2 >= possible,
        "the ticker advanced {advanced} of a possible {possible} times -- the flush \
         held the runtime thread"
    );
}

/// A payload whose whole entry is over the topic's ceiling lands cut to
/// `max_payload_bytes`, saying how long it was, and nothing is lost.
#[tokio::test]
async fn an_oversize_payload_lands_truncated() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.truncated");
    let topic = topic.as_str();
    let bootstrap = shared_broker().await;
    create_small_topic(&bootstrap, topic).await;
    let cap = 100_000;
    let dlq = spawn_dlq(
        &DlqConfig {
            max_payload_bytes: Some(cap),
            ..dlq_config(DlqMode::KafkaOnly, topic, None)
        },
        &kafka_config(&bootstrap),
    );

    dlq.send(oversize_entry("oversize")).await.expect("queued");
    dlq.flush().await.expect("the truncated entry lands");
    assert_eq!(dlq.dropped(), 0);

    let bootstrap_for_read = bootstrap.clone();
    let topic_for_read = topic.to_string();
    let entries =
        tokio::task::spawn_blocking(move || read_entries(&bootstrap_for_read, &topic_for_read))
            .await
            .expect("verify task");
    let [entry] = entries.as_slice() else {
        panic!("one entry on {topic}, got {}", entries.len());
    };
    let landed: DlqEntry = serde_json::from_value(entry.clone()).expect("a DLQ entry");
    assert_eq!(
        (
            landed.payload.len(),
            landed.truncated,
            landed.original_bytes
        ),
        (cap, true, Some(OVER_BROKER_LIMIT))
    );
}

/// A record the broker refuses fails the flush that covers it and is counted
/// once. Entries acked around it are not. Kafka is the only backend, so a
/// refusal for its size is one for good.
#[tokio::test]
async fn a_delivery_the_broker_refuses_fails_the_flush_and_is_counted_once() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.refused");
    let topic = topic.as_str();
    let bootstrap = shared_broker().await;
    create_small_topic(&bootstrap, topic).await;
    let dlq = spawn_dlq(
        &dlq_config(DlqMode::KafkaOnly, topic, None),
        &kafka_config(&bootstrap),
    );

    send_all(&dlq, "before", ENTRIES).await;
    dlq.flush().await.expect("acked entries flush clean");

    for i in 0..2 {
        dlq.send(oversize_entry(&format!("oversize-{i}")))
            .await
            .expect("queued");
    }
    let started = Instant::now();
    let result = dlq.flush().await;
    eprintln!(
        "flush over refused records returned {result:?} after {:?}",
        started.elapsed()
    );
    std::assert_matches!(&result, Err(DlqError::Refused(refused)) if refused.len() == 2,
        "a refused delivery must fail the flush as refused for good, got {result:?}");
    assert_eq!(dlq.dropped(), 2, "each refused record counted");

    send_all(&dlq, "after", ENTRIES).await;
    dlq.flush().await.expect("the next flush starts clean");
    assert_eq!(dlq.dropped(), 2, "a refusal is counted once");

    let reasons = read_reasons_async(&bootstrap, topic).await;
    assert_eq!(
        reasons.len(),
        2 * ENTRIES,
        "only the acked entries landed: {reasons:?}"
    );
}

/// Entries for a topic the broker doesn't have fail the flush, and each is
/// counted once.
#[tokio::test]
async fn entries_for_a_topic_that_does_not_exist_are_counted_lost() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.missing");
    let bootstrap = shared_broker().await;
    let dlq = spawn_dlq(
        &dlq_config(DlqMode::KafkaOnly, &topic, None),
        &kafka_config(&bootstrap),
    );
    for lost in [ENTRIES as u64, 2 * ENTRIES as u64] {
        send_all(&dlq, "nowhere", ENTRIES).await;
        let result = dlq.flush().await;
        std::assert_matches!(&result, Err(DlqError::Kafka(_)), "{result:?}");
        assert_eq!(dlq.dropped(), lost);
    }
    let admin = KafkaAdmin::new(&kafka_config(&bootstrap)).expect("kafka admin");
    let topics = admin.list_topics().expect("topics");
    assert!(!topics.contains(&topic), "it was created");
}

/// Fan-out: a record Kafka loses is not a loss while the file backend holds it,
/// and is one once the file backend refused it too.
#[tokio::test]
async fn fan_out_counts_a_kafka_loss_only_where_no_other_backend_holds_the_entry() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.fanout");
    let topic = topic.as_str();
    let bootstrap = shared_broker().await;
    create_small_topic(&bootstrap, topic).await;
    let dir = tempfile::tempdir().expect("tempdir");
    let dlq = spawn_dlq(
        &dlq_config(DlqMode::FanOut, topic, Some(dir.path())),
        &kafka_config(&bootstrap),
    );

    for i in 0..2 {
        dlq.send(oversize_entry(&format!("mirrored-{i}")))
            .await
            .expect("queued");
    }
    dlq.flush()
        .await
        .expect("the file backend holds what Kafka refused");
    assert_eq!(dlq.dropped(), 0);
    assert_eq!(file_reasons(dir.path()), ["mirrored-0", "mirrored-1"]);

    break_file_backend(dir.path());
    for i in 0..2 {
        dlq.send(oversize_entry(&format!("kafka-only-{i}")))
            .await
            .expect("queued");
    }
    let result = dlq.flush().await;
    std::assert_matches!(
        result,
        Err(DlqError::Kafka(_)),
        "Kafka was the only backend to take these, and lost them: {result:?}"
    );
    assert_eq!(dlq.dropped(), 2);
}

/// Kafka-only: a confirmed write the broker refuses part of for its size is
/// `Refused`, naming only its own refused entries, and the rest lands once,
/// though it shared a batch with them. The queued entry before it is the DLQ's
/// own loss: counted in `dropped` and named to the next barrier.
#[tokio::test]
async fn a_confirmed_write_names_the_entries_the_broker_refused_for_good() {
    if !require_docker() {
        return;
    }
    let bootstrap = shared_broker().await;
    for (case, batch_size) in [("alone", None), ("shared", Some(1_000_000))] {
        let topic = scalo_testkit::unique(&format!("dlq.refused.{case}"));
        let topic = topic.as_str();
        create_small_topic(&bootstrap, topic).await;
        let mut kafka = kafka_config(&bootstrap);
        kafka.sizing.producer.batch_size_bytes = batch_size;
        // Long enough for one write to fill one batch.
        kafka.sizing.producer.linger_ms = batch_size.map(|_| 200);
        // A first produce to the new topic can outlast the default ack wait, and a timeout is no refusal.
        let dlq = spawn_dlq(
            &long_ack_wait(dlq_config(DlqMode::KafkaOnly, topic, None)),
            &kafka,
        );

        // Capped as the pipeline caps them, so they name what the DLQ wrote.
        let queued = dlq.cap(oversize_entry("queued"));
        let refused = dlq.cap(oversize_entry("refused"));
        let held = dlq.cap(entry("held"));
        // More than one at a time could land within a barrier's wait.
        let mut entries = vec![held.clone(); 200];
        entries.push(refused.clone());
        dlq.send(queued.clone()).await.expect("queued");
        let result = dlq.write_confirmed(entries).await;

        let Err(DlqError::Refused(named)) = &result else {
            panic!("{case}: the only backend refused them for their size, got {result:?}");
        };
        assert_eq!(named.len(), 1, "{case}: {named:?}");
        assert!(named.contains(&refused), "{case}: {named:?}");
        assert!(
            !named.contains(&held),
            "{case}: the entry the broker took is not named"
        );
        assert_eq!(
            dlq.dropped(),
            1,
            "{case}: the queued entry, not the confirmed write's"
        );
        let next = dlq.flush().await;
        let Err(DlqError::Refused(earlier)) = &next else {
            panic!("{case}: the next barrier carries the queued entry's refusal, got {next:?}");
        };
        assert!(earlier.contains(&queued), "{case}: {earlier:?}");
        assert_eq!(
            read_reasons_async(&bootstrap, topic).await,
            vec!["held"; 200],
            "{case}"
        );
    }
}

/// Cascade: what the broker refuses for its size goes on to the file backend,
/// so the confirmed write that carried it holds and nothing is dropped.
#[tokio::test]
async fn cascade_lands_what_the_broker_refuses_for_its_size_in_the_file() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.refused.cascade");
    let topic = topic.as_str();
    let bootstrap = shared_broker().await;
    create_small_topic(&bootstrap, topic).await;
    let dir = tempfile::tempdir().expect("tempdir");
    // A timed-out first produce would fall through to the file as well.
    let dlq = spawn_dlq(
        &long_ack_wait(dlq_config(DlqMode::Cascade, topic, Some(dir.path()))),
        &kafka_config(&bootstrap),
    );

    dlq.write_confirmed(vec![entry("kafka"), oversize_entry("file")])
        .await
        .expect("the file backend holds what the broker refused");

    assert_eq!(dlq.dropped(), 0);
    assert_eq!(file_reasons(dir.path()), ["file"]);
    assert_eq!(read_reasons_async(&bootstrap, topic).await, ["kafka"]);
}

/// The entries a DLQ topic got since `before` of them, by reason, and whether each
/// was cut. A cut one has to be the start of [`oversize_entry`]'s payload.
async fn landed(bootstrap: &str, topic: &str, before: usize) -> Vec<(String, bool)> {
    let (bootstrap, topic) = (bootstrap.to_string(), topic.to_string());
    let entries = tokio::task::spawn_blocking(move || read_entries(&bootstrap, &topic));
    let entries = entries.await.expect("verify task");
    let mut landed: Vec<_> = entries[before..]
        .iter()
        .map(|entry| {
            let entry: DlqEntry = serde_json::from_value(entry.clone()).expect("a DLQ entry");
            let whole = oversize_entry("").payload;
            let is_start = !entry.payload.is_empty() && whole.starts_with(&entry.payload);
            assert!(!entry.truncated || is_start, "{} is no start", entry.reason);
            (entry.reason, entry.truncated)
        })
        .collect();
    landed.sort_unstable();
    landed
}

/// A confirmed write with a payload Kafka takes only the start of fails while the
/// file backend is down, and gives Kafka none of the batch. An unconfirmed one
/// keeps the start. Once the file is back, a second try lands each entry once.
#[tokio::test]
async fn a_confirmed_write_waits_for_a_whole_copy() {
    if !require_docker() {
        return;
    }
    let bootstrap = shared_broker().await;
    let mut kafka = kafka_config(&bootstrap);
    kafka.sizing.producer.message_max_bytes = Some(200_000);
    let small = |cut| ("small".to_string(), cut);
    let large = |cut| ("large".to_string(), cut);
    for (mode, in_file) in [
        (DlqMode::Cascade, &["large"][..]),
        (DlqMode::FanOut, &["large", "small"]),
    ] {
        let topic = scalo_testkit::unique("dlq.whole");
        create_warm_topic(&bootstrap, &topic).await;
        let warmed = read_reasons_async(&bootstrap, &topic).await.len();
        let dir = tempfile::tempdir().expect("tempdir");
        let config = long_ack_wait(dlq_config(mode, &topic, Some(dir.path())));
        let dlq = spawn_dlq(&config, &kafka);
        dlq.write_confirmed(vec![entry("first")])
            .await
            .expect("both backends work");
        break_file_backend(dir.path());
        let before = read_reasons_async(&bootstrap, &topic).await.len();
        assert_eq!(before, warmed + 1, "{mode:?}");

        let batch = || vec![entry("small"), oversize_entry("large")];
        for _ in 0..2 {
            let written = dlq.write_confirmed(batch()).await;
            std::assert_matches!(written, Err(DlqError::File(_)), "{mode:?}");
        }
        let got = landed(&bootstrap, &topic, before).await;
        assert_eq!(got, [], "{mode:?}: no part of a failed write");

        std::fs::remove_file(dir.path().join("svc")).expect("take the file away");
        std::fs::create_dir(dir.path().join("svc")).expect("put the folder back");
        // The file writer opens its file again after a wait.
        let kept = async {
            while dlq.write_confirmed(batch()).await.is_err() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        };
        let kept = tokio::time::timeout(Duration::from_secs(30), kept).await;
        kept.expect("the file holds it whole");
        let got = landed(&bootstrap, &topic, before).await;
        assert_eq!(got, [large(true), small(false)], "{mode:?}");
        let mut reasons = file_reasons(dir.path());
        reasons.sort_unstable();
        assert_eq!(reasons, in_file, "{mode:?}");
        let entries = scalo_testkit::dlq_file_lines(dir.path(), "svc");
        let mut entries = entries
            .iter()
            .map(|line| serde_json::from_str::<DlqEntry>(line).expect("a DLQ entry"));
        let kept = entries.find(|entry| entry.reason == "large");
        let whole = oversize_entry("").payload;
        assert!(
            kept.expect("in the file").payload == whole,
            "{mode:?}: not whole"
        );

        break_file_backend(dir.path());
        dlq.send_batch(batch()).await.expect("queued");
        dlq.flush().await.expect("Kafka holds the start");
        let got = landed(&bootstrap, &topic, before + 2).await;
        assert_eq!(got, [large(true), small(false)], "{mode:?} unconfirmed");
        assert_eq!(dlq.dropped(), 0, "{mode:?}");

        let topic = scalo_testkit::unique("dlq.uncut");
        create_warm_topic(&bootstrap, &topic).await;
        let warmed = read_reasons_async(&bootstrap, &topic).await.len();
        let dir = tempfile::tempdir().expect("tempdir");
        let mut config = long_ack_wait(dlq_config(mode, &topic, Some(dir.path())));
        config.max_payload_bytes = Some(usize::MAX);
        let dlq = spawn_dlq(&config, &kafka);
        let written = dlq.write_confirmed(batch()).await;
        written.expect("the file holds it whole");
        let got = landed(&bootstrap, &topic, warmed).await;
        assert_eq!(got, [small(false)], "{mode:?}: nothing is cut");
        let mut reasons = file_reasons(dir.path());
        reasons.sort_unstable();
        assert_eq!(reasons, in_file, "{mode:?}: whole in the file");

        break_file_backend(dir.path());
        let written = dlq.write_confirmed(vec![oversize_entry("large")]).await;
        written.expect_err("no backend takes it");
        let got = landed(&bootstrap, &topic, warmed).await;
        assert_eq!(got, [small(false)], "{mode:?}: and none has it");
    }
}

/// Where the one other backend is an endpoint that never takes an entry that
/// large, a confirmed write keeps its start in Kafka. One that fails for another
/// reason fails the write.
#[cfg(feature = "dlq-http")]
#[tokio::test]
async fn an_entry_the_endpoint_never_takes_is_kept_as_its_start() {
    use axum::http::StatusCode;
    use std::sync::atomic::AtomicBool;

    if !require_docker() {
        return;
    }
    let bootstrap = shared_broker().await;
    let mut kafka = kafka_config(&bootstrap);
    kafka.sizing.producer.message_max_bytes = Some(200_000);
    let is_up = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&is_up);
    let refused: Arc<Mutex<Vec<DlqEntry>>> = Arc::default();
    let turned_down = Arc::clone(&refused);
    let answer = move |body: bytes::Bytes| {
        let is_up = seen.load(Ordering::Acquire);
        if is_up && let Ok(entry) = serde_json::from_slice(&body) {
            turned_down.lock().expect("the entries").push(entry);
        }
        async move {
            match body.len() {
                _ if !is_up => StatusCode::SERVICE_UNAVAILABLE,
                0..100_000 => StatusCode::OK,
                _ => StatusCode::PAYLOAD_TOO_LARGE,
            }
        }
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let endpoint = format!("http://{}/dlq", listener.local_addr().expect("its address"));
    let app = axum::Router::new()
        .fallback(answer)
        .layer(axum::extract::DefaultBodyLimit::disable());
    tokio::spawn(async move { axum::serve(listener, app).await });
    for mode in [DlqMode::Cascade, DlqMode::FanOut] {
        let topic = scalo_testkit::unique("dlq.start");
        create_warm_topic(&bootstrap, &topic).await;
        let warmed = read_reasons_async(&bootstrap, &topic).await.len();
        let mut config = long_ack_wait(dlq_config(mode, &topic, None));
        config.http.enabled = true;
        config.http.endpoint = endpoint.clone();
        let dlq = spawn_dlq(&config, &kafka);
        let batch = || vec![entry("small"), oversize_entry("large")];

        is_up.store(false, Ordering::Release);
        let written = dlq.write_confirmed(batch()).await;
        std::assert_matches!(written, Err(DlqError::File(_)), "{mode:?}");
        assert_eq!(landed(&bootstrap, &topic, warmed).await, [], "{mode:?}");

        is_up.store(true, Ordering::Release);
        dlq.write_confirmed(batch()).await.expect("Kafka holds it");
        let got = landed(&bootstrap, &topic, warmed).await;
        let want = [("large".to_string(), true), ("small".to_string(), false)];
        assert_eq!(got, want, "{mode:?}");
        let offered = std::mem::take(&mut *refused.lock().expect("the entries"));
        let offered = offered.iter().find(|entry| entry.reason == "large");
        let offered = offered.expect("offered to the endpoint");
        assert!(!offered.truncated, "{mode:?}: offered whole");
        let whole = offered.payload == oversize_entry("").payload;
        assert!(whole, "{mode:?}: offered whole");
    }
}

/// The offset `group` last committed on partition 0 of `topic`.
#[cfg(all(feature = "worker-batch", feature = "metrics"))]
async fn committed(bootstrap: &str, group: &str, topic: &str) -> Option<i64> {
    let (bootstrap, group, topic) = (bootstrap.to_string(), group.to_string(), topic.to_string());
    tokio::task::spawn_blocking(move || {
        let client: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .set("enable.auto.commit", "false")
            .create()
            .expect("offset client");
        let mut partitions = TopicPartitionList::new();
        partitions.add_partition(&topic, 0);
        // A new broker answers with an error until its group coordinator is ready.
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        let found = loop {
            match client.committed_offsets(partitions.clone(), Duration::from_secs(10)) {
                Ok(found) => break found,
                Err(e) if std::time::Instant::now() < deadline => {
                    eprintln!("committed offsets: {e}, asking again");
                    std::thread::sleep(Duration::from_millis(200));
                }
                Err(e) => panic!("committed offsets: {e}"),
            }
        };
        match found.find_partition(&topic, 0)?.offset() {
            Offset::Offset(offset) => Some(offset),
            _ => None,
        }
    })
    .await
    .expect("offset task")
}

/// Dead-letter every record of a block: `{"seq":0}` as an entry past the DLQ
/// topic's ceiling, the others as themselves.
#[cfg(all(feature = "worker-batch", feature = "metrics"))]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the run loop's process returns a Result"
)]
fn dead_letter_every_record(
    batch: scalo::transport::WorkBatch<scalo::transport::kafka::KafkaToken>,
    _scope: &scalo::worker::BatchScope<'_>,
) -> Result<
    scalo::transport::WorkBatch<scalo::transport::kafka::KafkaToken>,
    scalo::worker::EngineError,
> {
    let mut dead = Vec::new();
    let batch = batch.map_records(|records| {
        for record in records {
            let entry = if record.payload.as_ref() == br#"{"seq":0}"# {
                oversize_entry("oversize")
            } else {
                entry("held")
            };
            dead.push(scalo::transport::filter::FilteredDlqEntry {
                payload: entry.payload,
                key: None,
                reason: entry.reason,
            });
        }
        Vec::new()
    });
    Ok(batch.with_dlq_entries(dead))
}

/// A Kafka-sourced pipeline whose dead letters go to a DLQ topic that refuses
/// one of them, which the producer's own ceiling passes. Kafka-only, the
/// refused one is dropped and counted in
/// `pipeline_dead_letters_dropped_total{reason="too_large"}` and not in the
/// DLQ's own `dropped`, since the pipeline drops it, the other
/// lands once, and the block is released and committed rather than written
/// again. Cascade, the file backend holds the refused one and nothing drops.
#[cfg(all(feature = "worker-batch", feature = "metrics"))]
#[tokio::test]
async fn a_pipeline_releases_a_block_whose_dead_letter_the_broker_refuses() {
    use scalo::worker::{BatchEngine, BatchProcessingConfig};

    /// How long the block may take to be released and committed.
    const RELEASED_WITHIN: Duration = Duration::from_secs(60);

    if !require_docker() {
        return;
    }
    let bootstrap = shared_broker().await;
    // (mode, the file backend's entries, dropped as too large)
    let cases: [(DlqMode, &[&str], u64); 2] = [
        (DlqMode::KafkaOnly, &[], 1),
        (DlqMode::Cascade, &["oversize"], 0),
    ];
    for (mode, in_file, too_large) in cases {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let rendered = recorder.handle();
        // Current-thread runtime: the pipeline and the DLQ drain run on this thread.
        let _local = metrics::set_default_local_recorder(&recorder);
        let source_topic = scalo_testkit::unique(&format!("dlq.pipeline.{mode:?}.source"));
        let dlq_topic = scalo_testkit::unique(&format!("dlq.pipeline.{mode:?}"));
        let group = scalo_testkit::unique(&format!("dlq.pipeline.{mode:?}.group"));
        create_topic(&bootstrap, &source_topic).await;
        create_small_topic(&bootstrap, &dlq_topic).await;
        let producer: rdkafka::producer::FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .create()
            .expect("source producer");
        for seq in 0..2 {
            let payload = format!(r#"{{"seq":{seq}}}"#);
            producer
                .send(
                    rdkafka::producer::FutureRecord::<(), str>::to(&source_topic).payload(&payload),
                    Duration::from_secs(10),
                )
                .await
                .unwrap_or_else(|(e, _)| panic!("deliver source record {seq}: {e}"));
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let file = (mode == DlqMode::Cascade).then(|| dir.path());
        // A timed-out first produce is retried, which would write the held entry twice.
        let dlq = Arc::new(spawn_dlq(
            &long_ack_wait(dlq_config(mode, &dlq_topic, file)),
            &kafka_config(&bootstrap),
        ));
        let source = scalo::transport::kafka::KafkaTransport::new(&KafkaConfig {
            brokers: vec![bootstrap.clone()],
            group: group.clone(),
            topics: vec![source_topic.clone()],
            ..Default::default()
        })
        .await
        .expect("source consumer");
        let engine = BatchEngine::new(BatchProcessingConfig::default()).with_dlq(Arc::clone(&dlq));
        let shutdown = CancellationToken::new();
        let run = engine.pipeline(&source).shutdown(shutdown.clone()).run(
            dead_letter_every_record,
            |_out: &scalo::transport::WorkBatch<_>| std::future::ready(Ok(())),
        );
        tokio::pin!(run);

        let deadline = Instant::now() + RELEASED_WITHIN;
        let released = loop {
            tokio::select! {
                out = &mut run => panic!("{mode:?}: the pipeline ended early: {out:?}"),
                () = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
            if committed(&bootstrap, &group, &source_topic).await == Some(2) {
                break true;
            }
            if Instant::now() > deadline {
                break false;
            }
        };
        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(30), run).await;

        assert!(
            released,
            "{mode:?}: the block was still held {RELEASED_WITHIN:?} after its dead letters were written"
        );
        assert_eq!(
            read_reasons_async(&bootstrap, &dlq_topic).await,
            ["held"],
            "{mode:?}"
        );
        assert_eq!(file_reasons(dir.path()), in_file, "{mode:?}");
        assert_eq!(
            dlq.dropped(),
            0,
            "{mode:?}: the DLQ hands the refusal back to the pipeline"
        );
        let counted = rendered
            .render()
            .lines()
            .find(|line| {
                line.starts_with(r#"pipeline_dead_letters_dropped_total{reason="too_large"}"#)
            })
            .and_then(|line| line.rsplit(' ').next()?.parse::<u64>().ok())
            .unwrap_or(0);
        assert_eq!(counted, too_large, "{mode:?}");
        dlq.shutdown().await.expect("DLQ shutdown");
    }
}

/// Cascade: when Kafka queues part of a batch and refuses the rest, the next
/// backend takes only the rest, so no entry is held twice or counted twice. With
/// no payload cap Kafka is given the start of the oversize entry, and the next
/// backend the whole of it.
#[tokio::test]
async fn cascade_hands_the_next_backend_only_what_kafka_refused() {
    if !require_docker() {
        return;
    }
    let bootstrap = shared_broker().await;
    let mut kafka = kafka_config(&bootstrap);
    // Refuse the oversize entry locally, before anything reaches the broker.
    kafka.sizing.producer.message_max_bytes = Some(262_144);
    let cases: [(&str, Option<usize>, &[&str], &[&str]); 2] = [
        (
            "dlq.cascade.refused",
            Some(usize::MAX),
            &["oversize", "fourth"],
            &["first", "second"],
        ),
        (
            "dlq.cascade.cut",
            None,
            &["oversize"],
            &["first", "fourth", "oversize", "second"],
        ),
    ];
    for (name, max_payload_bytes, in_file, in_kafka) in cases {
        let topic = scalo_testkit::unique(name);
        let topic = topic.as_str();
        create_topic(&bootstrap, topic).await;
        let dir = tempfile::tempdir().expect("tempdir");
        let dlq = spawn_dlq(
            &DlqConfig {
                max_payload_bytes,
                ..dlq_config(DlqMode::Cascade, topic, Some(dir.path()))
            },
            &kafka,
        );

        dlq.send(entry("first")).await.expect("queued");
        dlq.send(entry("second")).await.expect("queued");
        dlq.send(oversize_entry("oversize")).await.expect("queued");
        dlq.send(entry("fourth")).await.expect("queued");
        dlq.flush().await.expect("every entry has a home");

        assert_eq!(dlq.dropped(), 0);
        assert_eq!(file_reasons(dir.path()), in_file, "{name}");
        let mut landed = read_reasons_async(&bootstrap, topic).await;
        landed.sort_unstable();
        assert_eq!(landed, in_kafka, "{name}");
    }
}

/// Shutdown with no flush delivers what the producer still held. `linger.ms`
/// keeps the entries queued in the producer when the drain exits, which is
/// when dropping the producer discards them.
#[tokio::test]
async fn shutdown_without_a_flush_delivers_what_the_producer_held() {
    if !require_docker() {
        return;
    }
    let topic = scalo_testkit::unique("dlq.shutdown.healthy");
    let topic = topic.as_str();
    let bootstrap = shared_broker().await;
    create_topic(&bootstrap, topic).await;
    let mut kafka = kafka_config(&bootstrap);
    kafka
        .sizing
        .producer_librdkafka
        .insert("linger.ms".to_string(), "3000".to_string());
    let dlq = spawn_dlq(&dlq_config(DlqMode::KafkaOnly, topic, None), &kafka);

    send_all(&dlq, "held", ENTRIES).await;
    dlq.shutdown().await.expect("shutdown");

    assert_eq!(dlq.dropped(), 0);
    let reasons = read_reasons_async(&bootstrap, topic).await;
    for i in 0..ENTRIES {
        let want = format!("held-{i}");
        assert!(reasons.contains(&want), "{want} missing from {reasons:?}");
    }
}

/// Shutdown with no flush and the broker stopped counts every entry no broker
/// acked, within the ack wait plus the purge.
#[tokio::test]
async fn shutdown_without_a_flush_counts_what_a_stopped_broker_never_acked() {
    if !require_docker() {
        return;
    }
    let topic = "dlq.shutdown.down";
    let (node, bootstrap) = own_broker(test_name!()).await;
    create_warm_topic(&bootstrap, topic).await;
    let dlq = spawn_dlq(
        &dlq_config(DlqMode::KafkaOnly, topic, None),
        &kafka_config(&bootstrap),
    );
    send_all(&dlq, "warm", 1).await;
    dlq.flush().await.expect("warm-up flush");

    common::kafka::stop(&node).await;
    send_all(&dlq, "lost", ENTRIES).await;
    let started = Instant::now();
    dlq.shutdown().await.expect("shutdown");
    let took = started.elapsed();
    eprintln!("shutdown with the broker down took {took:?}");

    assert_eq!(dlq.dropped(), ENTRIES as u64, "every unacked entry counted");
    assert!(
        took < ack_wait() + Duration::from_secs(10),
        "shutdown held the caller for {took:?}"
    );
}

/// `send_timeout_ms` is the barrier's ack wait: a value other than the
/// default bounds the flush.
#[tokio::test]
async fn the_configured_send_timeout_bounds_the_flush() {
    if !require_docker() {
        return;
    }
    const SEND_TIMEOUT: Duration = Duration::from_secs(15);
    let topic = "dlq.timeout";
    let (node, bootstrap) = own_broker(test_name!()).await;
    create_warm_topic(&bootstrap, topic).await;
    let mut config = dlq_config(DlqMode::KafkaOnly, topic, None);
    config.kafka.send_timeout_ms = u64::try_from(SEND_TIMEOUT.as_millis()).expect("fits");
    let dlq = spawn_dlq(&config, &kafka_config(&bootstrap));
    send_all(&dlq, "warm", 1).await;
    dlq.flush().await.expect("warm-up flush");

    common::kafka::stop(&node).await;
    send_all(&dlq, "lost", ENTRIES).await;
    let started = Instant::now();
    let result = dlq.flush().await;
    let took = started.elapsed();
    eprintln!("flush with a {SEND_TIMEOUT:?} send timeout returned {result:?} after {took:?}");

    assert!(result.is_err(), "no broker acked these: {result:?}");
    assert!(
        took >= SEND_TIMEOUT,
        "gave up after {took:?}, before the configured wait"
    );
    assert!(
        took < SEND_TIMEOUT + Duration::from_secs(10),
        "the configured wait did not bound the flush: {took:?}"
    );
}
