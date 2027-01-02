// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/mod.rs
// Purpose:   High-throughput Kafka transport for PB/day workloads
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # Kafka Transport
//!
//! High-throughput Kafka transport optimized for PB/day batch processing.
//! Uses rdkafka (librdkafka wrapper) with batch-first design.
//!
//! ## Performance Characteristics
//!
//! - **Batch-first**: Designed for 10K+ messages per batch
//! - **Zero-copy where possible**: Minimizes allocations in hot path
//! - **Interned topic cache**: shared RwLock map, read-fast-path per message
//! - **Non-blocking batch drain**: Uses zero-timeout poll to drain internal queue
//! - **At-least-once delivery**: Manual commit after processing
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::{KafkaTransport, KafkaConfig, Transport};
//!
//! let config = KafkaConfig {
//!     brokers: vec!["kafka:9092".to_string()],
//!     group: "consumer-a".to_string(),
//!     topics: vec!["events".to_string()],
//!     ..Default::default()
//! };
//!
//! let transport = KafkaTransport::new(&config).await?;
//!
//! // Batch processing loop
//! loop {
//!     // Poll for up to 10K messages
//!     let batch = transport.recv(10_000).await?;
//!     if batch.is_empty() {
//!         continue;
//!     }
//!
//!     // Process entire batch
//!     process_batch(&batch.records);
//!
//!     // Commit AFTER successful processing (at-least-once)
//!     transport.commit(&batch.commit_tokens).await?;
//! }
//! ```

mod acks;
mod admin;
mod classify;
mod destinations;
mod floor_probe;
mod headers;
#[cfg(all(test, feature = "transport-kafka-test-support", unix))]
mod key_tests;
mod metrics;
mod openssl_floor;
mod producer;
#[cfg(all(test, feature = "transport-kafka-test-support", unix))]
mod rebuild_tests;
#[cfg(all(feature = "transport-kafka-test-support", unix))]
pub mod test_support;
pub mod topic_resolver;
mod types;

pub use admin::{KafkaAdmin, TopicInfo};
pub use metrics::{
    BrokerMetrics, KafkaMetrics, StatsContext, healthy_broker_count, total_consumer_lag,
};
pub use openssl_floor::set_openssl_conf;
#[cfg(feature = "config")]
pub(crate) use openssl_floor::write_at_start as write_openssl_floor_at_start;
#[cfg(feature = "cli-service")]
pub(crate) use openssl_floor::write_if_possible as write_openssl_floor_if_possible;
#[cfg(feature = "dlq-kafka")]
pub(crate) use producer::UndeliveredMessage;
pub use producer::{KafkaProducer, ProducerMetrics, ProducerProfile};
pub use topic_resolver::{TopicFilters, TopicRefreshHandle, TopicResolver};
use types::config;
pub use types::*;

use config::{librdkafka_alias, raw_layer};
use metrics::Rebalanced;
use types::tls_settings::{KafkaLists, TLS_LIST_KEYS};

use super::ack::{
    AckControl, AcknowledgementsConfig, AcknowledgingReceiver, DeadLetterReason, SinkConfirmation,
};
use super::core::Meter;
use super::delivery::DeliveryGuarantee;
use super::error::{TransportError, TransportResult};
use super::finalizer::DeliveryStatus;
use super::traits::{RecvBatch, TransportBase, TransportReceiver, TransportSender};
use super::types::{BlockOutcome, Message, PayloadFormat, SendResult};
use super::work_batch::{Record, WorkBatch};
use crate::backoff::Backoff;
use arc_swap::ArcSwap;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::Message as KafkaMessage;
use rdkafka::message::{BorrowedMessage, OwnedHeaders};
use rdkafka::producer::future_producer::OwnedDeliveryResult;
use rdkafka::producer::{DeliveryFuture, FutureProducer, FutureRecord, Producer as _};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use rdkafka::util::Timeout;
use std::collections::HashMap;
use std::mem::ManuallyDrop;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::Duration;

/// High-throughput tuning defaults.
///
/// These are optimized for PB/day batch workloads.
pub mod tuning {
    /// Default batch size for recv() - 10K messages.
    pub const DEFAULT_BATCH_SIZE: usize = 10_000;

    /// Maximum time to spend draining the internal queue (ms).
    /// After this, return what we have to maintain responsiveness.
    pub const MAX_DRAIN_MS: u64 = 100;

    /// Poll timeout when queue is empty - triggers network fetch.
    pub const POLL_TIMEOUT_MS: u64 = 50;

    /// Pre-allocated message vector capacity.
    pub const INITIAL_BATCH_CAPACITY: usize = 10_000;
}

/// How long a send keeps re-offering a record to a full producer queue before
/// reporting `Backpressured`.
const QUEUE_FULL_TIMEOUT: Duration = Duration::from_secs(5);

/// Pause between re-offers while the producer queue is full.
const QUEUE_FULL_RETRY: Duration = Duration::from_millis(100);

/// librdkafka's `message.max.bytes` when the producer config leaves it unset.
const LIBRDKAFKA_MESSAGE_MAX_BYTES: usize = 1_000_000;

/// Room librdkafka adds to a record's payload when it checks
/// `message.max.bytes`: the record's framing plus a trace header.
const RECORD_WIRE_OVERHEAD: usize = 128;

/// How long `commit` keeps retrying a transient failure. One synchronous commit
/// can itself block for about `session.timeout.ms` during an outage, so this
/// keeps the whole retry well inside the default 300 s `max.poll.interval.ms`.
const COMMIT_RETRY_WINDOW: Duration = Duration::from_secs(60);

/// Most polls one receive spends on errors queued ahead of its first record;
/// [`tuning::MAX_DRAIN_MS`] bounds the time they take.
const ERROR_DRAIN_MAX_POLLS: usize = 1_000;

/// The W3C traceparent of the active span, when propagation is built in.
fn active_traceparent() -> Option<String> {
    #[cfg(feature = "transport-trace")]
    {
        super::propagation::current_traceparent()
    }
    #[cfg(not(feature = "transport-trace"))]
    {
        None
    }
}

/// Build one produce record for `destination`, carrying `headers` when set,
/// `key` as the message key, and `timestamp_ms` as the message timestamp. A
/// time before the epoch is left unset, since a broker rejects a negative
/// timestamp other than -1.
fn produce_record<'a>(
    destination: &'a str,
    payload: &'a [u8],
    key: Option<&'a [u8]>,
    headers: Option<&OwnedHeaders>,
    timestamp_ms: Option<i64>,
) -> FutureRecord<'a, [u8], [u8]> {
    let mut record = FutureRecord::to(destination).payload(payload);
    if let Some(key) = key {
        record = record.key(key);
    }
    record.timestamp = timestamp_ms.filter(|ms| *ms >= 0);
    match headers {
        Some(h) => record.headers(h.clone()),
        None => record,
    }
}

/// Fold per-record results into the block's result: the first result in
/// record order that is neither `Ok` nor `FilteredDlq`, else `Ok`.
///
/// `Ok` (sent or dropped by a filter) and `FilteredDlq` are handled records, so
/// they never fail the block. Any other result means at least one record is
/// unconfirmed, and the caller must retry the block rather than commit it. A
/// handled block with a `FilteredDlq` in it answers `FilteredDlq`, as the
/// trait's `send_batch` does.
fn block_result(results: Vec<SendResult>) -> SendResult {
    let mut outcome = BlockOutcome::default();
    for result in results {
        if let Some(failed) = outcome.add(result) {
            return failed;
        }
    }
    outcome.finish()
}

/// What a send's `Ok` proves under the producer's `acks`, set by either name:
/// nothing at `acks=0`, the broker's acknowledgement otherwise.
fn producer_guarantee(producer_config: &ClientConfig) -> DeliveryGuarantee {
    let acks = producer_config
        .get("acks")
        .or_else(|| producer_config.get("request.required.acks"));
    if acks.is_some_and(|v| v.trim() == "0") {
        DeliveryGuarantee::FireAndForget
    } else {
        DeliveryGuarantee::Acknowledged
    }
}

/// One client role's acceptance state, and whether readiness waits for it.
#[derive(Clone)]
struct RoleAuth {
    auth: Arc<classify::AuthState>,
    /// Whether this role's client emits statistics, so a broker `UP` can prove
    /// it while idle. Readiness never waits on a role that cannot be proven so.
    #[cfg(feature = "health")]
    waits_for_contact: bool,
}

impl RoleAuth {
    fn new(client: &ClientConfig) -> Self {
        #[cfg(not(feature = "health"))]
        let _ = client;
        Self {
            auth: Arc::default(),
            #[cfg(feature = "health")]
            waits_for_contact: client
                .get("statistics.interval.ms")
                .and_then(|ms| ms.trim().parse::<u64>().ok())
                .is_some_and(|ms| ms > 0),
        }
    }

    /// Accepted, or never waited on, and not refused.
    #[cfg(feature = "health")]
    fn reached(&self) -> bool {
        !self.auth.is_refused() && (self.auth.is_proven() || !self.waits_for_contact)
    }
}

/// The acceptance state of each client role a transport has.
#[derive(Clone)]
struct Roles {
    producer: Option<RoleAuth>,
    consumer: Option<RoleAuth>,
}

impl Roles {
    fn each(&self) -> impl Iterator<Item = &RoleAuth> {
        self.producer.iter().chain(self.consumer.iter())
    }

    /// Whether any role is refused.
    fn is_refused(&self) -> bool {
        self.each().any(|role| role.auth.is_refused())
    }

    /// The refusal of the first refused role.
    fn refusal(&self) -> Option<String> {
        self.each().find_map(|role| role.auth.refusal())
    }

    /// Whether the producer role is refused.
    fn producer_refused(&self) -> bool {
        self.producer
            .as_ref()
            .is_some_and(|role| role.auth.is_refused())
    }
}

#[cfg(test)]
impl Roles {
    fn producer_auth(&self) -> &classify::AuthState {
        &self.producer.as_ref().expect("a producer role").auth
    }

    fn consumer_auth(&self) -> &classify::AuthState {
        &self.consumer.as_ref().expect("a consumer role").auth
    }
}

/// What the `transport:kafka` health check reports.
///
/// Unhealthy until a broker has accepted every client role (a broker `UP` in
/// its statistics, a delivered record or a received one), so a pod that cannot
/// reach Kafka is not ready from the start. Then as [`TransportBase::is_healthy`],
/// and degraded while some destination topics are missing and another delivers.
/// A role with statistics off is not waited on, since no broker `UP` can prove
/// it while idle.
#[cfg(feature = "health")]
fn registry_status(
    healthy: &AtomicBool,
    roles: &Roles,
    topic_missing: &AtomicBool,
    destinations: &parking_lot::Mutex<destinations::Destinations>,
) -> crate::health::HealthStatus {
    let reached = roles.each().all(RoleAuth::reached);
    let destinations = destinations.lock().health();
    if !healthy.load(Ordering::Relaxed)
        || !reached
        || topic_missing.load(Ordering::Relaxed)
        || destinations == destinations::DestinationHealth::AllMissing
    {
        crate::health::HealthStatus::Unhealthy
    } else if destinations == destinations::DestinationHealth::SomeMissing {
        crate::health::HealthStatus::Degraded
    } else {
        crate::health::HealthStatus::Healthy
    }
}

/// High-throughput Kafka transport using rdkafka.
///
/// Optimized for batch-oriented consumption at PB/day scale:
/// - Uses `BaseConsumer` for direct poll control, polled on tokio's blocking pool
/// - Interns topic strings in a shared cache (read-fast-path per message)
/// - Drains internal queue with zero-timeout polls
/// - Minimizes allocations in hot path
pub struct KafkaTransport {
    /// Removes this component from the health registry when it drops.
    #[cfg(feature = "health")]
    _health_registration: crate::health::HealthRegistration,
    /// Removes this component from the health registry when it drops.
    #[cfg(all(feature = "governor", feature = "health"))]
    _partition_limited_registration: crate::health::HealthRegistration,
    /// librdkafka consumer and the group protocol it joined with.
    ///
    /// Shared with the optional [`KafkaGateActuator`] (`governor` feature), so
    /// a client replaced after a fatal error is the one the actuator pauses.
    /// Every `Consumer` method used takes `&self`. A caller loads the slot
    /// without a lock and works on an `Arc` clone of its client, which keeps
    /// a client a rebuild replaces alive until that caller is done.
    /// `None` on a transport that only sends.
    consumer: Option<SharedConsumer>,
    /// The resolved config the consumer was built from, kept to rebuild it.
    /// Boxed: it is read only on a rebuild, and inline it makes the transport
    /// the oversized variant of every receiver enum that holds it.
    config: Box<KafkaConfig>,
    /// Completed consumer rebuilds since a record last arrived, or since a
    /// rebuild [`REBUILD_QUIET`] before the next.
    rebuilds: std::sync::atomic::AtomicU32,
    /// When the last fatal rebuild completed.
    last_rebuild: parking_lot::Mutex<Option<std::time::Instant>>,
    /// Set while a failed or repeated rebuild holds readiness down. A record
    /// clears it, and so does [`REBUILD_QUIET`] without a fatal error.
    rebuild_unready: AtomicBool,
    /// The earliest the next poll may run after a repeated rebuild. Waited out
    /// at the start of a receive, so a receive dropped mid-wait changes nothing.
    rebuild_not_before: parking_lot::Mutex<Option<std::time::Instant>>,
    /// Latches the rebuild warn to the first of a run, cleared by a record.
    rebuild_latch: classify::DegradedLatch,
    /// Latches the fenced-member error to one line.
    fenced_latch: classify::DegradedLatch,
    /// `None` on a transport that only receives. Replaced whole while a broker refuses the
    /// client or after a fatal error, so a send works on a clone of the current one.
    producer: Option<ProducerSlot>,
    /// Stops the refusal watch when the transport drops.
    _refusal_watch: tokio_util::sync::DropGuard,
    /// Persistent topic-string interner. Shared across `recv()` calls so a
    /// newly-discovered topic is interned once (not re-`Arc`'d every batch) --
    /// the previous per-recv clone discarded new entries. RwLock: reads
    /// dominate (topics repeat), writes only on first sight of a topic. Behind
    /// an `Arc` because the polls that fill it run on tokio's blocking pool.
    topic_cache: Arc<parking_lot::RwLock<HashMap<String, Arc<str>>>>,
    /// The poll of a `recv` that was dropped before it finished, whose records
    /// the next `recv` returns.
    in_flight: tokio::sync::Mutex<Option<InFlightPoll>>,
    closed: AtomicBool,
    /// Shared healthy flag, read by the health registry closure. `close()`, a
    /// fenced member, a failed rebuild and a second rebuild with no record
    /// between clear it. A record sets it again, except after `close()`, and
    /// so does a rebuilt client that runs [`REBUILD_QUIET`] with no fatal error.
    healthy: Arc<AtomicBool>,
    /// Whether a broker refuses each client role's credentials or TLS setup, or a fatal
    /// error ended the producer, kept per role across its rebuilds. Any role refused fails readiness. A
    /// refused producer keeps every undelivered send `Backpressured`, and each
    /// role's refusal watch rebuilds that role only.
    auth: Roles,
    /// Latches a sustained retryable send failure so the warn fires on the edge,
    /// not once per record.
    send_degraded: classify::DegradedLatch,
    /// Transient poll-failure count, backoff and outage log latch.
    recv_state: classify::RecvState,
    /// A permanent poll error met mid-drain, held for the next `recv` so the
    /// records drained before it still reach the caller.
    deferred_recv_error: parking_lot::Mutex<Option<KafkaError>>,
    /// Set while a subscribed topic is missing and the consumer holds no
    /// partition, which fails readiness: nothing can be consumed.
    topic_missing: Arc<AtomicBool>,
    /// Destination topics a send found missing, and those delivered to since.
    /// Readiness fails only while every destination written to is missing.
    destinations: Arc<parking_lot::Mutex<destinations::Destinations>>,
    /// Latches the missing-destination warn to the first of a run.
    destination_latch: classify::DegradedLatch,
    /// Topics we're subscribed to (for cache warming and Debug).
    /// Behind RwLock so recv() can update after topic refresh re-subscribe.
    subscribed_topics: parking_lot::RwLock<Vec<String>>,
    /// Consumer group id, retained so the partition-limited diagnostic can scope
    /// `fetch_group_list` to THIS group rather than reading every group on the
    /// (possibly shared, PB-scale) cluster. Only the governor-gated diagnostic
    /// reads it.
    #[cfg(feature = "governor")]
    group_id: String,
    /// Shutdown token -- cancelled on close() to stop background tasks.
    shutdown_token: tokio_util::sync::CancellationToken,
    /// Periodic topic refresh handle (auto-discovery mode only).
    /// Checked on each recv() call to detect new/removed topics.
    /// Uses parking_lot::Mutex (no poisoning, faster uncontended) since this
    /// is on the recv() hot path.
    topic_refresh: Option<parking_lot::Mutex<TopicRefreshHandle>>,
    /// Transport-level message filter engine.
    filter_engine: super::filter::TransportFilterEngine,
    /// Optional inbound gate (`governor` feature). `None` by default ->
    /// `recv()` makes no gate calls.
    /// When `Some`, each `recv()` calls `InboundGate::evaluate`, which drives
    /// the [`KafkaGateActuator`] on pause/resume edges, and reports the records
    /// its poll returned with `InboundGate::note_received`. The poll is ALWAYS
    /// issued regardless of hold state -- paused partitions just return nothing,
    /// keeping the consumer-group heartbeat alive (no rebalance). It is purely
    /// additive and opt-in until a later release turns it on by default.
    #[cfg(feature = "governor")]
    inbound_gate: Option<crate::governor::InboundGate>,
    /// Diagnostic dedup latch for the `kafka_partition_limited` warning.
    /// Rate-limits the warning to once per cooldown window so a persistently
    /// partition-limited consumer does not spam the log. `None` until the
    /// diagnostic is consulted. Behaviour is unchanged when the diagnostic is
    /// never invoked.
    #[cfg(feature = "governor")]
    partition_limited_warn: PartitionLimitedDiagnostic,
    /// Live partition-limited flag, read by a health check registered ONCE at
    /// construction. `check_partition_limited` stores into this flag instead of
    /// re-registering a health entry per tick: the registry does not dedupe, so
    /// the old per-tick `register` both grew the components Vec unboundedly and
    /// pinned health to `Degraded` forever after the first limited tick (one
    /// transient lag spike during scale-out would permanently fail `/readyz`).
    /// Reading the flag lets the status track the live condition in both
    /// directions.
    #[cfg(all(feature = "governor", feature = "health"))]
    partition_limited_flag: Arc<AtomicBool>,
    /// Asks the broker for the log ends of an assignment librdkafka is not
    /// fetching.
    asked_ends: AskedEnds,
    /// Source acknowledgement config, arming and held offsets.
    acks: Arc<acks::KafkaAcks>,
    /// The producer's `message.max.bytes`, for screening records before a send.
    message_max_bytes: usize,
    /// What a send's `Ok` proves under the producer's `acks`.
    delivery: DeliveryGuarantee,
    /// Most records one receive returns, whatever the caller asks for.
    /// `sizing.consumer.max_poll_records`, or its profile's default.
    poll_cap: usize,
}

/// The consumer client and the group protocol it joined with, replaced whole
/// when a fatal error ends the client.
struct ConsumerSlot {
    client: Arc<ConsumerClient>,
    protocol: ConsumerProtocol,
    /// Clients this transport built before this one, which keeps a lease from
    /// an earlier client from matching one of this client's.
    epoch: u64,
    /// The refusal generation this client was built at: an older one holds a
    /// setup a broker refused, and the next receive rebuilds it.
    generation: u64,
}

/// The transport's consumer slot, shared with the gate actuator. Read on every
/// receive and swapped only by a rebuild.
type SharedConsumer = Arc<ArcSwap<ConsumerSlot>>;

/// A librdkafka consumer. One that is not the transport's current client, a
/// replaced one or one never put in place, is closed on a thread of its own by
/// whichever holder drops it last, because a close leaves the group and waits
/// on the broker.
struct ConsumerClient {
    /// Taken only by `drop`.
    consumer: Option<BaseConsumer<StatsContext>>,
    group: String,
    /// Set while this is the transport's client, which closes where the
    /// transport drops.
    current: AtomicBool,
}

impl ConsumerClient {
    fn new(consumer: BaseConsumer<StatsContext>, group: String) -> Self {
        Self {
            consumer: Some(consumer),
            group,
            current: AtomicBool::new(false),
        }
    }

    /// Mark this the transport's client.
    fn mark_current(&self) {
        self.current.store(true, Ordering::Release);
    }

    /// Mark this a client a rebuild replaced.
    fn retire(&self) {
        self.current.store(false, Ordering::Release);
    }

    /// Whether no rebuild has replaced this client.
    fn is_current(&self) -> bool {
        self.current.load(Ordering::Acquire)
    }
}

impl std::ops::Deref for ConsumerClient {
    type Target = BaseConsumer<StatsContext>;

    fn deref(&self) -> &Self::Target {
        self.consumer
            .as_ref()
            .unwrap_or_else(|| unreachable!("invariant: only drop takes the consumer"))
    }
}

impl Drop for ConsumerClient {
    fn drop(&mut self) {
        let Some(consumer) = self.consumer.take() else {
            return;
        };
        let group = std::mem::take(&mut self.group);
        if *self.current.get_mut() {
            close_within(consumer, &group, CLOSE_WITHIN);
            return;
        }
        // A runtime that is shutting down drops a blocking task unrun.
        on_close_thread(move || close_replaced(consumer, &group));
    }
}

/// How long a consumer has to leave its group as it closes. librdkafka gives the
/// request 5 s.
const CLOSE_WITHIN: Duration = Duration::from_secs(10);

/// Close `consumer`, which leaves `group`, and wait for it up to `limit`: rdkafka's drop
/// has none. Returns whether it closed in time. One that didn't closes when it can, or
/// never where no thread could be started.
fn close_within(consumer: BaseConsumer<StatsContext>, group: &str, limit: Duration) -> bool {
    let (closed, close) = mpsc::channel();
    let has_thread = on_close_thread(move || {
        drop(consumer);
        let _ = closed.send(());
    });
    if !has_thread {
        return false;
    }
    if close.recv_timeout(limit) != Err(RecvTimeoutError::Timeout) {
        return true;
    }
    // A log call that panics as this thread unwinds aborts the process.
    if std::thread::panicking() {
        return false;
    }
    tracing::warn!(
        group,
        limit_ms = limit.as_millis(),
        "kafka: the consumer hasn't left its group, and scalo goes on without it. The \
         broker drops it at its session timeout"
    );
    false
}

/// Run `close` on a thread of its own. Returns whether there was one to be had.
fn on_close_thread(close: impl FnOnce() + Send + 'static) -> bool {
    // Dropped unrun, it would close its consumer here, with no limit.
    let close = ManuallyDrop::new(close);
    let thread = std::thread::Builder::new().name("kafka-close".to_string());
    let spawned = thread.spawn(move || ManuallyDrop::into_inner(close)());
    if let Err(error) = &spawned
        && !std::thread::panicking()
    {
        tracing::warn!(%error, "kafka: no thread to close a consumer on, so it stays open");
    }
    spawned.is_ok()
}

/// Close a consumer the transport no longer uses, logging how long it took.
fn close_replaced(consumer: BaseConsumer<StatsContext>, group: &str) {
    let started = std::time::Instant::now();
    if close_within(consumer, group, CLOSE_WITHIN) {
        tracing::debug!(
            elapsed_ms = started.elapsed().as_millis(),
            "kafka: closed a replaced consumer"
        );
    }
}

/// How long a rebuilt client must run without a fatal error for the next one
/// to start a new run, which keeps readiness and waits no backoff. Longer than
/// librdkafka's 45 s default session timeout, so a client that fails at its
/// first still counts as a repeat.
const REBUILD_QUIET: Duration = Duration::from_secs(300);

/// A producer client and the refusal generation it was built at.
#[derive(Clone)]
struct ProducerEntry {
    client: FutureProducer<StatsContext>,
    generation: u64,
}

impl ProducerEntry {
    /// Whether librdkafka has ended this client, which `auth` is told.
    fn has_ended(&self, auth: &classify::AuthState) -> bool {
        // Each record the client still held asks, and librdkafka copies the error out.
        if auth.is_ended() && auth.generation() == self.generation {
            return true;
        }
        let Some((code, detail)) = self.client.client().fatal_error() else {
            return false;
        };
        auth.end(&format!("{code:?}: {detail}"), self.generation);
        true
    }
}

/// The transport's producer, shared with its refusal watch.
type ProducerSlot = Arc<parking_lot::RwLock<ProducerEntry>>;

/// The wait before each client rebuild while a broker refuses the client, or after
/// a fatal error ended the producer.
const REFUSAL_REBUILD: Backoff = Backoff::new(Duration::from_secs(5), Duration::from_secs(60));

/// For one client role: rebuild it on [`REFUSAL_REBUILD`] while a broker
/// refuses it, and declare it refused again once a run of failures after proof
/// has lasted `grace`. The producer role passes its slot and config and is
/// rebuilt here, and is rebuilt once for each fatal error that ends it. The consumer
/// role passes `None`, and its next receive rebuilds it from the advanced generation.
///
/// A producer that ends within [`REBUILD_QUIET`] of its last rebuild waits longer than it
/// did then, so one that keeps ending isn't rebuilt every few seconds. A refusal that a
/// success ended adds nothing to the next one's wait.
///
/// librdkafka reads the CA bundle, certificate and credentials once, when it
/// builds a client, so only a new client picks up a fixed or rotated setup.
/// With nothing refused and no run open it waits on the auth state's notify,
/// so a healthy transport wakes it never. Ends when `stop` is cancelled.
async fn refusal_watch(
    auth: Arc<classify::AuthState>,
    producer: Option<(ProducerSlot, ClientConfig)>,
    grace: Duration,
    stop: tokio_util::sync::CancellationToken,
) {
    // Rebuilds in this refusal, and after a fatal error since the last quiet time.
    let (mut refusals, mut endings) = (0_u32, 0_u32);
    let mut last_ending: Option<tokio::time::Instant> = None;
    // For an error no send was waiting on.
    let ask_producer = || {
        if let Some((slot, _)) = &producer {
            slot.read().has_ended(&auth);
        }
    };
    loop {
        ask_producer();
        if !auth.is_refused() {
            refusals = 0;
            let open_for = auth
                .run_started_ms()
                .map(|started| classify::monotonic_ms().saturating_sub(started));
            let Some(open_ms) = open_for else {
                tokio::select! {
                    biased;
                    () = stop.cancelled() => return,
                    () = auth.changed.notified() => {}
                }
                continue;
            };
            let left = grace.saturating_sub(Duration::from_millis(open_ms));
            tokio::select! {
                biased;
                () = stop.cancelled() => return,
                () = auth.changed.notified() => {}
                () = tokio::time::sleep(left) => {}
            }
            auth.refuse_if_overdue(grace, classify::monotonic_ms());
            continue;
        }
        if last_ending.is_some_and(|at| at.elapsed() >= REBUILD_QUIET) {
            endings = 0;
        }
        let had_ended = auth.is_ended();
        let earlier = if had_ended { endings } else { refusals };
        let wait = tokio::time::sleep(REFUSAL_REBUILD.delay(earlier.saturating_add(1)));
        tokio::pin!(wait);
        // A refusal that clears, or a fatal error during one, starts its own wait.
        let is_due = loop {
            let has_waited = tokio::select! {
                biased;
                () = stop.cancelled() => return,
                () = &mut wait => true,
                () = auth.changed.notified() => false,
            };
            ask_producer();
            if has_waited || !auth.is_refused() || auth.is_ended() != had_ended {
                break has_waited && auth.is_refused();
            }
        };
        if !is_due {
            continue;
        }
        if auth.is_ended() {
            last_ending = Some(tokio::time::Instant::now());
            endings = endings.saturating_add(1);
        } else {
            refusals = refusals.saturating_add(1);
            #[cfg(feature = "metrics")]
            ::metrics::counter!("transport_refusal_rebuilds_total", "transport" => "kafka")
                .increment(1);
        }
        if let Some((slot, config)) = &producer {
            rebuild_producer(slot, config, &auth).await;
        } else {
            auth.advance_generation();
        }
        tracing::debug!(
            generation = auth.generation(),
            role = if producer.is_some() {
                "producer"
            } else {
                "consumer"
            },
            "kafka: rebuilding the client"
        );
    }
}

/// Replace the producer in `slot` with one built from `config`, off the runtime.
///
/// The generation moves on only with the new client in place, so after a failed build
/// `auth` still takes what the old one reports.
async fn rebuild_producer(
    slot: &ProducerSlot,
    config: &ClientConfig,
    auth: &Arc<classify::AuthState>,
) {
    let generation = auth.generation().saturating_add(1);
    let (config, context_auth) = (config.clone(), Arc::clone(auth));
    let built = tokio::task::spawn_blocking(move || {
        config.create_with_context::<_, FutureProducer<StatsContext>>(
            StatsContext::new().sharing(context_auth, generation),
        )
    })
    .await;
    match built {
        Ok(Ok(client)) => {
            let fresh = ProducerEntry { client, generation };
            let (old, had_ended) = {
                let mut slot = slot.write();
                auth.advance_generation();
                (std::mem::replace(&mut *slot, fresh), auth.replaced())
            };
            if had_ended {
                #[cfg(feature = "metrics")]
                ::metrics::counter!("transport_producer_rebuilds_total", "transport" => "kafka")
                    .increment(1);
                tracing::info!("kafka: rebuilt the producer a fatal error ended");
            }
            // Dropping a producer joins its poll thread.
            drop(tokio::task::spawn_blocking(move || drop(old)));
        }
        Ok(Err(e)) => tracing::warn!(error = %e, "kafka: the producer rebuild failed"),
        Err(e) => tracing::warn!(error = %e, "kafka: the producer rebuild task failed"),
    }
}

/// Fatal codes that mean the broker will not take this member on KIP-848.
///
/// `GroupIdNotFound` is the refusal of a group still holding a classic member
/// whose subscription carries assignor data, which the broker will not drop to
/// convert the group. `Unknown` is what a KIP-848 member got from a group whose
/// other member had just moved to classic, with librdkafka 2.15.1. librdkafka
/// 2.16.0 gets `GroupIdNotFound` there from Kafka 4.3.1 and 4.4.0, so `Unknown`
/// stays for clients that still answer with it. The rest are a broker that
/// does not speak KIP-848.
const PROTOCOL_MISMATCH_CODES: &[RDKafkaErrorCode] = &[
    RDKafkaErrorCode::GroupIdNotFound,
    RDKafkaErrorCode::Unknown,
    RDKafkaErrorCode::UnsupportedVersion,
    RDKafkaErrorCode::UnsupportedFeature,
    RDKafkaErrorCode::UnsupportedAssignor,
];

/// What the transport does with a consumer librdkafka has flagged fatal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FatalAction {
    /// Replace the client with one joined under this protocol.
    Rebuild(ConsumerProtocol),
    /// Keep the dead client and report the error: another consumer holds this
    /// member's `group.instance.id`, and a new client would fence it back.
    Stop,
}

/// The action for a consumer ended by the fatal `code`: stop when fenced,
/// rebuild as classic when the broker refused KIP-848, and otherwise rebuild
/// with the protocol it had.
fn action_after_fatal(current: ConsumerProtocol, code: RDKafkaErrorCode) -> FatalAction {
    match code {
        RDKafkaErrorCode::FencedInstanceId | RDKafkaErrorCode::Fenced => FatalAction::Stop,
        code if PROTOCOL_MISMATCH_CODES.contains(&code) => {
            FatalAction::Rebuild(ConsumerProtocol::Classic)
        }
        _ => FatalAction::Rebuild(current),
    }
}

/// A poll job still running, with the client it polls.
struct InFlightPoll {
    client: Arc<ConsumerClient>,
    job: tokio::task::JoinHandle<Polled>,
}

/// One receive's poll, taken under the receive lock.
struct PollTaken<'a> {
    polled: Polled,
    /// The ownership changes the receiving client served, none from a client a
    /// rebuild replaced.
    rebalanced: Vec<(u64, Rebalanced)>,
    /// Whether the client that read the records is still the current one.
    current: bool,
    /// Held until the records are held.
    serial: tokio::sync::MutexGuard<'a, Option<InFlightPoll>>,
}

/// What a poll job that ran on a client since replaced hands back: its
/// records, which that client had already moved past, and never its failure,
/// which belongs to the client that is gone.
fn settle_stale_poll(polled: Polled) -> Polled {
    match polled {
        Polled::Records { arena, spans, .. } => Polled::Records {
            arena,
            spans,
            stopped_by: None,
        },
        Polled::Empty | Polled::Failed(..) => Polled::Empty,
    }
}

/// Build the consumer's librdkafka config for one group protocol.
///
/// Every documented layer runs first -- see
/// [`KafkaConfig::resolved_consumer_settings`] -- and the protocol is applied
/// LAST, because under `consumer` librdkafka refuses the client outright if a
/// classic-only property was set by any of them.
///
/// Only a transport with a `group` builds a consumer.
///
/// # Errors
///
/// `TransportError::Config` when [`set_tls`] or [`finish_tls`] refuses the
/// client.
fn consumer_client_config(
    config: &KafkaConfig,
    protocol: ConsumerProtocol,
) -> TransportResult<ClientConfig> {
    let mut client_config = ClientConfig::new();

    client_config.set("bootstrap.servers", config.brokers.join(","));
    client_config.set("group.id", &config.group);
    // Static membership (KIP-345): opt-in, must be unique per replica.
    if let Some(ref id) = config.group_instance_id {
        client_config.set("group.instance.id", id);
    }
    let settings = config.resolved_consumer_settings();
    apply_layer(&mut client_config, &raw_layer(&settings));

    // Security.
    client_config.set("security.protocol", &config.security_protocol);
    if let Some(ref mechanism) = config.sasl_mechanism {
        apply_layer(
            &mut client_config,
            &[("sasl.mechanism", mechanism.as_str())],
        );
    }
    if let Some(ref username) = config.sasl_username {
        client_config.set("sasl.username", username);
    }
    if let Some(ref password) = config.sasl_password {
        client_config.set("sasl.password", password.expose());
    }

    set_tls(&mut client_config, config)?;

    client_config.set("client.id", &config.client_id);
    // Fetch-from-follower (KIP-392): with a rack set, the consumer reads
    // from an in-zone replica instead of the leader. Consumer-side only,
    // and a no-op when the field is unset.
    if let Some(ref rack) = config.client_rack {
        client_config.set("client.rack", rack);
    }

    if client_config.get("statistics.interval.ms").is_none() {
        // Ensure statistics callbacks fire (all profiles already set this, but
        // guarantee it as a fallback for manual configs).
        client_config.set("statistics.interval.ms", "5000");
    }

    apply_group_protocol(&mut client_config, protocol);
    finish_tls(&mut client_config, config)?;
    Ok(client_config)
}

/// Build the librdkafka config every scalo producer runs on: connection and
/// security, `profile_defaults`, the sizing surface, then `librdkafka_overrides`,
/// each key replacing its other librdkafka name set earlier.
///
/// It neither applies `provider` nor runs [`KafkaConfig::validate`]: a caller
/// building its own client from it runs
/// [`KafkaConfig::apply_provider`] and `validate` first, as scalo's own
/// constructors do.
///
/// # Errors
///
/// `TransportError::Config` when a layer sets a TLS list, or the `tls`
/// client identity is one `validate` refuses. When the effective
/// `security.protocol` runs TLS, also when the exception doesn't resolve or
/// OpenSSL refuses its lists, or the process's OpenSSL TLS floor refuses the
/// client. The floor file is written here first when `config::setup` or
/// [`set_openssl_conf`] didn't write it.
///
/// # Examples
///
/// ```
/// use scalo::transport::kafka::{KafkaConfig, PRODUCER_HIGH_THROUGHPUT, producer_client_config};
///
/// # fn main() -> Result<(), scalo::transport::TransportError> {
/// // An override wins over the sizing surface under either librdkafka name.
/// let config = KafkaConfig::default()
///     .with_override("linger.ms", "5")
///     .with_override("compression.codec", "lz4");
/// let client = producer_client_config(&config, PRODUCER_HIGH_THROUGHPUT)?;
///
/// assert_eq!(client.get("linger.ms"), Some("5"));
/// assert_eq!(client.get("compression.codec"), Some("lz4"));
/// assert_eq!(client.get("compression.type"), None);
/// assert_eq!(client.get("socket.nagle.disable"), Some("true"));
/// # Ok(())
/// # }
/// ```
pub fn producer_client_config(
    config: &KafkaConfig,
    profile_defaults: &[(&str, &str)],
) -> TransportResult<ClientConfig> {
    let mut client_config = ClientConfig::new();
    client_config.set("bootstrap.servers", config.brokers.join(","));
    client_config.set("client.id", &config.client_id);
    client_config.set("security.protocol", &config.security_protocol);
    if let Some(ref mechanism) = config.sasl_mechanism {
        client_config.set("sasl.mechanism", mechanism);
    }
    if let Some(ref username) = config.sasl_username {
        client_config.set("sasl.username", username);
    }
    if let Some(ref password) = config.sasl_password {
        client_config.set("sasl.password", password.expose());
    }
    set_tls(&mut client_config, config)?;
    // librdkafka's producer default is `true`. Set before the layers, so a raw override wins.
    client_config.set(
        "allow.auto.create.topics",
        config.allow_auto_create_topics.to_string(),
    );
    apply_layer(&mut client_config, profile_defaults);
    let settings = config.resolved_producer_settings();
    apply_layer(&mut client_config, &raw_layer(&settings));
    finish_tls(&mut client_config, config)?;
    Ok(client_config)
}

/// Set librdkafka's CA and client identity from the `tls` section of
/// `config`. [`finish_tls`] sets the lists once every layer has run.
///
/// # Errors
///
/// `TransportError::Config` when the client identity is half a pair of
/// paths, paths and PEM bytes both, or PEM bytes that are not text.
pub(super) fn set_tls(
    client_config: &mut ClientConfig,
    config: &KafkaConfig,
) -> TransportResult<()> {
    use crate::tls_config::{ClientIdentitySource, TrustChoice};

    let tls = &config.tls;
    match (tls.trust, tls.ca_paths.as_slice()) {
        // The OS store, through set_default_ca, or Windows' own store.
        (_, []) | (TrustChoice::Platform, _) => {}
        (TrustChoice::Bundle, [one]) => {
            client_config.set("ssl.ca.location", one.to_string_lossy());
        }
        (trust, files) => match ca_pem(trust == TrustChoice::Native, files) {
            Ok(pem) => {
                client_config.set("ssl.ca.pem", pem);
            }
            // librdkafka refuses the client naming the file it cannot read.
            Err(unreadable) => {
                client_config.set("ssl.ca.location", unreadable.to_string_lossy());
            }
        },
    }
    let identity = tls
        .identity()
        .map_err(|e| TransportError::Config(format!("kafka: tls: {e}")))?;
    match identity {
        Some(ClientIdentitySource::Paths { cert, key }) => {
            client_config.set("ssl.certificate.location", cert.to_string_lossy());
            client_config.set("ssl.key.location", key.to_string_lossy());
        }
        Some(ClientIdentitySource::Pem(pem)) => {
            let text = |pem: &[u8]| {
                std::str::from_utf8(pem).map(str::to_string).map_err(|_| {
                    TransportError::Config(
                        "kafka: tls.client_identity_pem must be PEM text".to_string(),
                    )
                })
            };
            client_config.set("ssl.certificate.pem", text(pem.cert_pem())?);
            client_config.set("ssl.key.pem", text(pem.key_pem())?);
        }
        None => {}
    }
    Ok(())
}

/// Finish a client's TLS once every layer has run. The OpenSSL floor file is
/// written first, if nothing wrote it at start, since any client can
/// initialise OpenSSL, and a file scalo can't use refuses every client. A layer that set a TLS list is refused. When the
/// effective `security.protocol` runs TLS, the client is admitted on the
/// floor and given the profile's lists with its exception's additions. Then
/// the default CA.
///
/// # Errors
///
/// `TransportError::Config` when a layer set `ssl.cipher.suites`,
/// `ssl.curves.list` or `ssl.sigalgs.list`. When the protocol runs TLS, also
/// when the exception doesn't resolve or OpenSSL refuses its lists, or the
/// floor refuses the client: see `openssl_floor::apply`.
pub(super) fn finish_tls(
    client_config: &mut ClientConfig,
    config: &KafkaConfig,
) -> TransportResult<()> {
    openssl_floor::write_at_start().map_err(|e| TransportError::Config(format!("kafka: {e}")))?;
    let layered = client_config.config_map().into_keys().find_map(|set| {
        TLS_LIST_KEYS
            .iter()
            .find(|(key, _)| set.eq_ignore_ascii_case(key))
    });
    if let Some((key, axis)) = layered {
        return Err(TransportError::Config(format!(
            "kafka: a librdkafka layer sets {key}, which scalo derives from tls.profile: widen \
             the profile with tls.exception `{axis}` instead"
        )));
    }
    // Before the check, so it covers the path `SSL_CERT_FILE` gives.
    set_default_ca(client_config);
    let pasted = client_config
        .config_map()
        .into_iter()
        .find(|(key, value)| config::is_pasted_location(key, value));
    if let Some((key, _)) = pasted {
        return Err(TransportError::Config(format!(
            "kafka: {key}: {}",
            crate::tls_config::NOT_A_PATH
        )));
    }
    if client_config.get("security.protocol").is_some_and(runs_tls) {
        let tls = &config.tls;
        let lists = KafkaLists::resolve(tls.profile, tls.exception.as_ref())
            .map_err(|e| TransportError::Config(format!("kafka: tls: {e}")))?;
        openssl_floor::apply(tls.profile, lists.tls12.as_deref())?;
        for (key, value) in lists.settings() {
            client_config.set(key, value);
        }
        if let Some(exception) = &tls.exception {
            openssl_floor::check_lists(&lists, exception.name())?;
            #[cfg(feature = "tls")]
            if let Ok(settings) =
                crate::tls::ProfileSettings::new(tls.profile, crate::crypto::KeyShare::Profile)
                    .with_exception(exception)
            {
                settings.log_exception(Some(&format!("kafka {}", config.brokers.join(","))));
            }
        }
    }
    Ok(())
}

/// Whether librdkafka's `security.protocol` value runs TLS.
fn runs_tls(protocol: &str) -> bool {
    let protocol = protocol.trim();
    protocol.eq_ignore_ascii_case("ssl") || protocol.eq_ignore_ascii_case("sasl_ssl")
}

/// The CA files at `files`, after the OS root store when `with_os`, as one
/// PEM string for `ssl.ca.pem`, which librdkafka reads every certificate of.
///
/// # Errors
///
/// The path of a file that cannot be read.
fn ca_pem(with_os: bool, files: &[std::path::PathBuf]) -> Result<String, std::path::PathBuf> {
    use base64::Engine as _;

    let mut pem = String::new();
    if with_os {
        let native = rustls_native_certs::load_native_certs();
        for cert in &native.certs {
            let body = base64::engine::general_purpose::STANDARD.encode(cert.as_ref());
            pem.push_str("-----BEGIN CERTIFICATE-----\n");
            for line in body.as_bytes().chunks(64) {
                pem.push_str(&String::from_utf8_lossy(line));
                pem.push('\n');
            }
            pem.push_str("-----END CERTIFICATE-----\n");
        }
    }
    for file in files {
        let text = std::fs::read_to_string(file).map_err(|_| file.clone())?;
        pem.push_str(&text);
        pem.push('\n');
    }
    Ok(pem)
}

/// With TLS on and no CA named, trust what [`default_ca_location`] picks. A
/// `ssl.ca.location` or `ssl.ca.pem` from any layer wins.
fn set_default_ca(client_config: &mut ClientConfig) {
    let tls = client_config.get("security.protocol").is_some_and(runs_tls);
    if tls
        && client_config.get("ssl.ca.location").is_none()
        && client_config.get("ssl.ca.pem").is_none()
    {
        let location = default_ca_location(env_path("SSL_CERT_FILE"), env_path("SSL_CERT_DIR"));
        client_config.set("ssl.ca.location", location);
    }
}

/// The CA a TLS client trusts when its config names none: the bundle
/// `SSL_CERT_FILE` names, else the directory `SSL_CERT_DIR` names, else
/// librdkafka's `probe` of the usual system paths.
///
/// librdkafka's probe reads neither variable, and a static OpenSSL's own
/// default reads `/etc/ssl/certs` hashed links, which only Debian-family bases
/// carry, so a private CA delivered through either variable is passed on here.
fn default_ca_location(cert_file: Option<String>, cert_dir: Option<String>) -> String {
    cert_file
        .or(cert_dir)
        .unwrap_or_else(|| "probe".to_string())
}

/// A path variable from the environment, `None` when unset or blank.
fn env_path(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// Set every key of `layer` over `client_config`, each replacing the other
/// librdkafka name for its property set before it.
///
/// rdkafka hands a client config to librdkafka in hash order, so a property
/// left under both names would run whichever came last by chance. A layer
/// that names both itself is left as it stands.
pub(super) fn apply_layer(client_config: &mut ClientConfig, layer: &[(&str, &str)]) {
    for &(key, value) in layer {
        if let Some(alias) = librdkafka_alias(key)
            && !layer.iter().any(|&(k, _)| k == alias)
        {
            client_config.remove(alias);
        }
        client_config.set(key, value);
    }
}

/// The config a client is built from: the provider preset applied, then
/// [`KafkaConfig::validate`] run for the environment
/// [`crate::env::is_production`] reports.
///
/// Every constructor that turns a [`KafkaConfig`] into an rdkafka client
/// builds from this, so each refuses the same configs.
///
/// # Errors
///
/// `TransportError::Config` when `provider` names no known provider or
/// `validate` refuses the config.
fn checked_config(config: &KafkaConfig) -> TransportResult<KafkaConfig> {
    let mut checked = config.clone();
    checked.apply_provider().map_err(TransportError::Config)?;
    checked
        .validate(is_production())
        .map_err(TransportError::Config)?;
    if password_is_a_reference(&checked) {
        static WARNED: std::sync::Once = std::sync::Once::new();
        WARNED.call_once(|| {
            tracing::warn!(
                key = "sasl_password",
                "the Kafka password is written as a secret reference, and nothing looks it up, \
                 so the reference itself is the password. Set the secret's value instead"
            );
        });
    }
    Ok(checked)
}

/// Whether `sasl_password` is still a reference such as `env:KAFKA_PASSWORD`
/// when a client is built. An app that looks its own up has replaced it.
fn password_is_a_reference(config: &KafkaConfig) -> bool {
    config.sasl_password.as_ref().is_some_and(|password| {
        let (head, _) = password.expose().split_once(':').unwrap_or_default();
        crate::sensitive::REFERENCE_PREFIXES.contains(&head)
    })
}

/// [`crate::env::is_production`]. In this crate's tests the read holds
/// temp-env's lock, so a test's scoped `APP_ENV` never reaches another test.
fn is_production() -> bool {
    #[cfg(test)]
    {
        temp_env::with_vars([] as [(&str, Option<&str>); 0], crate::env::is_production)
    }
    #[cfg(not(test))]
    {
        crate::env::is_production()
    }
}

/// Checks every client constructor runs against [`checked_config`]'s refusals.
#[cfg(test)]
pub(crate) mod client_gate {
    use super::{KafkaConfig, TransportError, TransportResult};

    /// Producer-only, at a loopback port that refuses at once, so building a
    /// client does no network I/O the test waits on.
    fn unreachable() -> KafkaConfig {
        KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..KafkaConfig::default()
        }
    }

    /// Assert `build` refuses each config the Kafka transport refuses, with a
    /// refusal that says why. `build` returns the refusal's text, or `None`
    /// when it built a client.
    pub(crate) fn assert_refuses_as_the_transport_does(
        build: impl Fn(&KafkaConfig) -> Option<String>,
    ) {
        let in_production = [
            (
                KafkaConfig {
                    security_protocol: "ssl".to_string(),
                    librdkafka_overrides: [(
                        "enable.ssl.certificate.verification".to_string(),
                        "false".to_string(),
                    )]
                    .into_iter()
                    .collect(),
                    ..unreachable()
                },
                "disables TLS certificate verification",
            ),
            (unreachable(), "security_protocol='plaintext'"),
            // Only the provider preset makes this plaintext: `ssl` as written passes.
            (
                KafkaConfig {
                    security_protocol: "ssl".to_string(),
                    provider: Some("plaintext".to_string()),
                    ..unreachable()
                },
                "security_protocol='plaintext'",
            ),
            // Only an override turns verification off: the typed fields pass.
            (
                KafkaConfig {
                    security_protocol: "ssl".to_string(),
                    ..unreachable()
                }
                .with_override("enable.ssl.certificate.verification", "false"),
                "librdkafka_overrides key 'enable.ssl.certificate.verification'",
            ),
            (
                KafkaConfig {
                    security_protocol: "ssl".to_string(),
                    ..unreachable()
                }
                .with_override("security.protocol", "plaintext"),
                "librdkafka_overrides key 'security.protocol'='plaintext'",
            ),
        ];
        let in_any_environment = [
            (
                KafkaConfig {
                    security_protocol: "sasl_plaintext".to_string(),
                    sasl_mechanism: Some("PLAIN".to_string()),
                    ..unreachable()
                },
                "SASL PLAIN requires security_protocol=sasl_ssl",
            ),
            // Only an override takes a PLAIN password off TLS.
            (
                KafkaConfig {
                    security_protocol: "sasl_ssl".to_string(),
                    sasl_mechanism: Some("PLAIN".to_string()),
                    ..unreachable()
                }
                .with_override("security.protocol", "sasl_plaintext"),
                "librdkafka_overrides key 'security.protocol'='sasl_plaintext'",
            ),
            (
                KafkaConfig {
                    provider: Some("no-such-provider".to_string()),
                    ..unreachable()
                },
                "unknown kafka provider",
            ),
        ];
        for (app_env, cases) in [
            ("production", &in_production[..]),
            ("development", &in_any_environment[..]),
        ] {
            temp_env::with_var("APP_ENV", Some(app_env), || {
                for (config, names) in cases {
                    let refusal = build(config).unwrap_or_else(|| {
                        panic!("built a client despite {names} under APP_ENV={app_env}")
                    });
                    assert!(
                        refusal.contains(names),
                        "the refusal under APP_ENV={app_env} does not name {names}: {refusal}"
                    );
                }
            });
        }
    }

    /// Assert `build` builds a client from a TLS-verifying config under a
    /// production posture, with and without overrides that keep it verifying.
    /// `build` is as for [`assert_refuses_as_the_transport_does`].
    pub(crate) fn assert_builds_under_production(build: impl Fn(&KafkaConfig) -> Option<String>) {
        let verified = KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..unreachable()
        };
        let overridden = verified
            .clone()
            .with_override("security.protocol", "SSL")
            .with_override("enable.ssl.certificate.verification", "true");
        temp_env::with_var("APP_ENV", Some("production"), || {
            with_floor(|| {
                for config in [&verified, &overridden] {
                    if let Some(refusal) = build(config) {
                        panic!("refused a TLS-verifying config under production: {refusal}");
                    }
                }
            });
        });
    }

    /// Run `f` with `OPENSSL_CONF` naming a floor file in a new temp
    /// directory, as a deployment sets it. The process's first Kafka TLS
    /// client writes it, and later clients on another profile only warn.
    pub(crate) fn with_floor<R>(f: impl FnOnce() -> R) -> R {
        let dir = tempfile::tempdir().expect("a temp dir for the floor file");
        temp_env::with_var("OPENSSL_CONF", Some(dir.path().join("openssl.cnf")), f)
    }

    /// The refusal a transport-side constructor returned, `None` when it built.
    ///
    /// # Panics
    ///
    /// When it failed with anything but `TransportError::Config`.
    pub(crate) fn config_refusal<T>(built: TransportResult<T>) -> Option<String> {
        match built {
            Ok(_) => None,
            Err(TransportError::Config(why)) => Some(why),
            Err(other) => panic!("failed as {other}, not as a config refusal"),
        }
    }
}

/// The `KafkaTransport` producer's config, with statistics on when no layer
/// set an interval, since the transport's metrics read them.
///
/// # Errors
///
/// `TransportError::Config` when [`producer_client_config`] refuses the client.
fn transport_producer_config(config: &KafkaConfig) -> TransportResult<ClientConfig> {
    let mut producer_config = producer_client_config(config, &[])?;
    if producer_config.get("statistics.interval.ms").is_none() {
        producer_config.set("statistics.interval.ms", "5000");
    }
    Ok(producer_config)
}

/// The value librdkafka itself resolves `key` to once it has taken `built`.
#[cfg(test)]
pub(super) fn librdkafka_resolves(built: &ClientConfig, key: &str) -> String {
    built
        .create_native_config()
        .expect("librdkafka takes every key the config sets")
        .get(key)
        .expect("librdkafka knows the key")
}

/// Set `group.protocol` and strip what that protocol forbids.
///
/// `group.remote.assignor` is deliberately left unset: with no client-side
/// choice the broker applies its own default (`uniform`), which is the
/// assignment KIP-848 exists to give.
fn apply_group_protocol(client_config: &mut ClientConfig, protocol: ConsumerProtocol) {
    client_config.set("group.protocol", protocol.as_str());
    if protocol != ConsumerProtocol::Consumer {
        return;
    }
    // librdkafka fails client creation if any of these was set AT ALL, so
    // remove rather than skip -- a raw override could otherwise reintroduce one.
    let dropped: Vec<&str> = CLASSIC_ONLY_CONSUMER_KEYS
        .iter()
        .copied()
        .filter(|key| client_config.get(key).is_some())
        .collect();
    for key in &dropped {
        client_config.remove(key);
    }
    if !dropped.is_empty() {
        tracing::debug!(
            keys = %dropped.join(", "),
            "kafka: dropped classic-only properties for group.protocol=consumer; \
             their replacements are broker-side"
        );
    }
}

/// Create the consumer client, `Arc`-wrapped so the optional gate actuator
/// (governor feature) can share it for pause/resume without `unsafe`. Its
/// context counts lag to the end `client_config`'s isolation level reads to,
/// and labels its `consumer_` series with the group `client_config` joins.
///
/// `rd_kafka_new` starts the client's threads and reads its CA and
/// credential files, so call this on the blocking pool.
fn create_consumer(
    client_config: &ClientConfig,
    auth: &Arc<classify::AuthState>,
    generation: u64,
) -> TransportResult<Arc<ConsumerClient>> {
    let context = StatsContext::new()
        .sharing(Arc::clone(auth), generation)
        .reading(metrics::Isolation::of(client_config))
        .queueing(metrics::QueueCap::of(client_config));
    #[cfg(feature = "metrics")]
    let context = context.in_group(client_config.get("group.id"));
    let group = client_config.get("group.id").unwrap_or_default().to_owned();
    client_config
        .create_with_context(context)
        .map(|consumer| Arc::new(ConsumerClient::new(consumer, group)))
        .map_err(|e| client_build_error("consumer", &e))
}

/// [`create_consumer`] on the blocking pool, subscribed to `topics` when given.
async fn create_consumer_off_runtime(
    client_config: ClientConfig,
    auth: Arc<classify::AuthState>,
    generation: u64,
    topics: Option<Vec<String>>,
) -> TransportResult<Arc<ConsumerClient>> {
    tokio::task::spawn_blocking(move || {
        let client = create_consumer(&client_config, &auth, generation)?;
        if let Some(topics) = topics {
            subscribe_consumer(&client, &topics)?;
        }
        Ok(client)
    })
    .await
    .map_err(|e| TransportError::Connection(format!("the consumer build task failed: {e}")))?
}

/// The transport error for a librdkafka `client` that would not build:
/// `Config` for a key, value or combination librdkafka refuses, which no retry
/// fixes, and `Connection` for a failure to start the client's threads.
///
/// A refused key is named with librdkafka's reason, and the configured value,
/// which may be a credential, is redacted out of that reason.
fn client_build_error(client: &str, error: &KafkaError) -> TransportError {
    match error {
        KafkaError::ClientConfig(_, description, key, value) => TransportError::Config(format!(
            "Failed to create {client}: librdkafka refused {key}: {}",
            redact_value(description, value)
        )),
        KafkaError::Nul(_) => TransportError::Config(format!(
            "Failed to create {client}: a librdkafka key or value holds a NUL byte"
        )),
        KafkaError::ClientCreation(reason) if !is_thread_start_failure(reason) => {
            TransportError::Config(format!(
                "Failed to create {client}: {reason}{}",
                openssl_3_5_hint(reason)
            ))
        }
        other => TransportError::Connection(format!("Failed to create {client}: {other}")),
    }
}

/// The cause of a refused group or signature list, which only the cnsa2
/// profiles set: librdkafka's OpenSSL predates the ML-KEM and ML-DSA names.
/// Empty for any other failure.
fn openssl_3_5_hint(reason: &str) -> &'static str {
    if reason.contains("ssl.curves.list") || reason.contains("ssl.sigalgs.list") {
        ": the cnsa2 profiles need librdkafka built on OpenSSL 3.5 or later"
    } else {
        ""
    }
}

/// Whether `rd_kafka_new` failed starting a thread, its only failures that are
/// not about the config it was given.
fn is_thread_start_failure(reason: &str) -> bool {
    reason.starts_with("Failed to create") || reason.starts_with("Timed out waiting for")
}

/// What stands in for a configured value in an error message.
const REDACTED: &str = "<redacted>";

/// `text` with every occurrence of `value`, and of each whitespace- or
/// comma-separated token of it, replaced by [`REDACTED`].
///
/// librdkafka quotes a refused value whole or one token of it, and its 512-byte
/// error buffer can cut the quote short, so a tail of `text` that starts one of
/// them is redacted too. Over-redacting text that merely matches is accepted.
fn redact_value(text: &str, value: &str) -> String {
    let parts: Vec<&str> = std::iter::once(value)
        .chain(value.split(|c: char| c.is_whitespace() || c == ','))
        .filter(|part| !part.trim().is_empty())
        .collect();
    let mut hidden = vec![false; text.len()];
    for part in &parts {
        for (at, _) in text.match_indices(part) {
            hidden[at..at + part.len()].fill(true);
        }
    }
    // A cut-short quote may end in a replacement character for a split UTF-8 byte.
    let body_end = text.trim_end_matches('\u{FFFD}').len();
    let body = &text[..body_end];
    for part in &parts {
        // Every prefix of the part, longest first.
        let cut = part
            .char_indices()
            .rev()
            .map(|(at, ch)| at + ch.len_utf8())
            .find(|&len| body.ends_with(&part[..len]));
        if let Some(len) = cut {
            hidden[body_end - len..].fill(true);
        }
    }
    let mut redacted = String::with_capacity(text.len());
    let mut in_run = false;
    for (at, ch) in text.char_indices() {
        if hidden[at] {
            if !in_run {
                redacted.push_str(REDACTED);
            }
            in_run = true;
        } else {
            redacted.push(ch);
            in_run = false;
        }
    }
    redacted
}

/// Subscribe the consumer to `topics`, or do nothing when the list is empty
/// (a transport whose `group` subscribes it to nothing yet).
fn subscribe_consumer(
    consumer: &BaseConsumer<StatsContext>,
    topics: &[String],
) -> TransportResult<()> {
    if topics.is_empty() {
        return Ok(());
    }
    let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
    consumer
        .subscribe(&topics)
        .map_err(|e| TransportError::Connection(format!("Failed to subscribe: {e}")))
}

/// Move the consumer's subscription to `topics`. An empty list unsubscribes,
/// because librdkafka refuses an empty subscription and would keep the old one.
fn resubscribe_consumer(
    consumer: &BaseConsumer<StatsContext>,
    topics: &[String],
) -> Result<(), KafkaError> {
    if topics.is_empty() {
        consumer.unsubscribe();
        return Ok(());
    }
    let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
    consumer.subscribe(&topics)
}

/// The consumer's fatal error, when librdkafka has set one.
///
/// A fatal client can never poll again, so the transport never keeps one.
fn fatal_error(consumer: &BaseConsumer<StatsContext>) -> Option<(RDKafkaErrorCode, String)> {
    consumer.client().fatal_error()
}

/// Count one consumer rebuild, by the protocol the new client joins with.
fn count_consumer_rebuild(protocol: ConsumerProtocol) {
    #[cfg(feature = "metrics")]
    ::metrics::counter!(
        "transport_consumer_rebuilds_total",
        "transport" => "kafka",
        "protocol" => protocol.as_str()
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = protocol;
}

/// The `stage` of a record `recv` left out: read before a revoke of its
/// partition in the same poll.
const REVOKE_STAGE_RECEIVE: &str = "receive";

/// The `stage` of a record a caller discarded from its own buffer.
const REVOKE_STAGE_BUFFER: &str = "buffer";

/// The refusal of a send on a transport built by [`KafkaTransport::receiver`].
fn receive_only() -> TransportError {
    TransportError::Config(
        "this kafka transport only receives: it was built without a producer".into(),
    )
}

/// Count `records` a revoke kept from a write, by where they were discarded.
fn count_revoke_discarded(stage: &'static str, records: u64) {
    #[cfg(feature = "metrics")]
    if records > 0 {
        ::metrics::counter!(
            "transport_revoke_discarded_total",
            "transport" => "kafka",
            "stage" => stage
        )
        .increment(records);
    }
    #[cfg(not(feature = "metrics"))]
    let _ = (stage, records);
}

/// The directions a transport serves. A direction it does not serve builds no
/// librdkafka client, so it opens no broker connections and runs no threads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Role {
    /// A producer always, and a consumer when `group` is set.
    Both,
    /// A consumer only. `group` must be set.
    Receive,
    /// A producer only, whatever `group` and `topics` hold.
    Send,
}

impl KafkaTransport {
    /// A transport that consumes and produces: a producer always, and a
    /// consumer when `group` is set. Use [`receiver`](Self::receiver) or
    /// [`sender`](Self::sender) for a transport that only goes one way.
    ///
    /// # Errors
    ///
    /// As [`receiver`](Self::receiver), less the empty-`group` refusal.
    pub async fn new(config: &KafkaConfig) -> TransportResult<Self> {
        Self::build(config, Role::Both).await
    }

    /// A transport that only sends: it builds no consumer, whatever `group`
    /// and `topics` hold. [`recv`](TransportReceiver::recv) and commits on it
    /// return `TransportError::Config`.
    ///
    /// # Errors
    ///
    /// As [`receiver`](Self::receiver), less the empty-`group` refusal.
    pub async fn sender(config: &KafkaConfig) -> TransportResult<Self> {
        Self::build(config, Role::Send).await
    }

    /// A transport that only receives, built with no producer.
    /// [`send`](TransportSender::send) on it is `SendResult::Fatal`.
    ///
    /// The transport is optimized for batch consumption at PB/day scale.
    /// Configuration defaults are tuned for high throughput:
    /// - `fetch.max.bytes`: 50MB (controls network batch size)
    /// - `enable.auto.commit`: false (manual commit for at-least-once)
    ///
    /// A subscribing consumer joins with the `classic` group protocol unless
    /// the config opts in to KIP-848. A consumer whose client librdkafka flags
    /// fatal is rebuilt by the next receive, as `classic` when the broker
    /// refused KIP-848. See [`ConsumerProtocol`].
    ///
    /// Explicit `topics` need no broker here: librdkafka connects later. Topic
    /// auto-discovery lists the broker's topics on tokio's blocking pool,
    /// waiting up to 10 s. When that fails and `topic_refresh_secs` is above
    /// 0, the transport is built subscribed to `topic_pins` alone, and the first
    /// refresh that lists the matching topics subscribes the next receive.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when `group` is empty, when the provider preset
    /// or [`KafkaConfig::validate`] refuses the config, before any client is
    /// built, and when librdkafka refuses a key, a value or their combination
    /// while building a client. `TransportError::Connection` when librdkafka
    /// cannot start a client's threads. `TransportError::Admin` when
    /// auto-discovery with `topic_refresh_secs: 0` cannot list the broker's
    /// topics.
    pub async fn receiver(config: &KafkaConfig) -> TransportResult<Self> {
        Self::build(config, Role::Receive).await
    }

    #[expect(
        clippy::too_many_lines,
        reason = "one step per part of the client, in order"
    )]
    async fn build(config: &KafkaConfig, role: Role) -> TransportResult<Self> {
        let owned = checked_config(config)?;
        let config = &owned;
        if role == Role::Receive && config.group.is_empty() {
            return Err(TransportError::Config(
                "a receiving kafka transport needs a consumer group: set `group`".into(),
            ));
        }
        let reads = role != Role::Send && !config.group.is_empty();
        if reads && config.sizing.effective_poll_cap() == 0 {
            return Err(TransportError::Config(
                "kafka: sizing.consumer.max_poll_records must be at least 1, because a receive \
                 always takes its first record, so a cap of 0 would act as 1"
                    .into(),
            ));
        }
        if !reads && (!config.topics.is_empty() || config.auto_discover) {
            tracing::debug!(
                topics = ?config.topics,
                "kafka: this transport only sends, so it builds no consumer and subscribes to nothing"
            );
        }

        // StatsContext receives librdkafka statistics callbacks and auto-emits
        // rdkafka_* Prometheus metrics when a recorder is installed.
        // Consumer and producer each get their own context instance.
        let protocol = config.effective_consumer_protocol();
        let consumer_config = reads
            .then(|| consumer_client_config(config, protocol))
            .transpose()?;
        let consumer_auth = consumer_config.as_ref().map(RoleAuth::new);
        let consumer = match consumer_config.as_ref().zip(consumer_auth.as_ref()) {
            Some((c, role)) => {
                Some(create_consumer_off_runtime(c.clone(), Arc::clone(&role.auth), 0, None).await?)
            }
            None => None,
        };

        // Resolve effective topics:
        // - No consumer -> no subscription, whatever `topics` holds
        // - Explicit list -> subscribe to those
        // - Empty + auto_discover -> auto-discover from broker
        // - Empty + !auto_discover -> no subscription
        let (effective_topics, topic_refresh, shutdown_token) = if !reads {
            (Vec::new(), None, tokio_util::sync::CancellationToken::new())
        } else if config.topics.is_empty() && config.auto_discover {
            tracing::info!("Topics empty -- auto-discovering from broker");
            let resolver = Arc::new(topic_resolver::TopicResolver::new(config)?);
            let discovered = match topic_resolver::resolve_off_runtime(Arc::clone(&resolver)).await
            {
                Ok(discovered) => {
                    if discovered.is_empty() {
                        // No match yet is not a misconfiguration: the refresh loop
                        // subscribes when the first matching topic appears.
                        tracing::warn!(
                            "Auto-discovery found no matching topics -- consuming nothing until one appears"
                        );
                    }
                    discovered
                }
                // The refresh loop subscribes once a refresh reaches the broker.
                Err(e) if config.topic_refresh_secs > 0 => {
                    tracing::warn!(
                        error = %e,
                        refresh_secs = config.topic_refresh_secs,
                        "Auto-discovery could not list the broker's topics -- consuming only \
                         `topic_pins` until a refresh does"
                    );
                    topic_resolver::pins_alone(&config.topic_pins)
                }
                Err(e) => return Err(e),
            };

            let token = tokio_util::sync::CancellationToken::new();
            let refresh = if config.topic_refresh_secs > 0 {
                let handle = resolver.refresh_from(
                    discovered.clone(),
                    Duration::from_secs(config.topic_refresh_secs),
                    token.clone(),
                );
                tracing::info!(
                    interval_secs = config.topic_refresh_secs,
                    "Started periodic topic refresh"
                );
                Some(parking_lot::Mutex::new(handle))
            } else {
                None
            };

            (discovered, refresh, token)
        } else {
            let mut listed = config.topics.clone();
            topic_resolver::add_pins(&mut listed, &config.topic_pins);
            (listed, None, tokio_util::sync::CancellationToken::new())
        };

        let subscribed_topics = effective_topics;
        if let Some(consumer) = &consumer {
            subscribe_consumer(consumer, &subscribed_topics)?;
        }

        // Pre-populate topic cache -- eliminates locks in the hot path.
        let mut topic_cache = HashMap::with_capacity(subscribed_topics.len());
        for topic in &subscribed_topics {
            topic_cache.insert(topic.clone(), Arc::from(topic.as_str()));
        }

        let producer_config = transport_producer_config(config)?;
        let delivery = producer_guarantee(&producer_config);
        let message_max_bytes = producer_config
            .get("message.max.bytes")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(LIBRDKAFKA_MESSAGE_MAX_BYTES);

        // Create producer with StatsContext for metrics collection.
        let producer_auth = (role != Role::Receive).then(|| RoleAuth::new(&producer_config));
        let producer: Option<ProducerSlot> = match &producer_auth {
            None => None,
            Some(role) => {
                let client: FutureProducer<StatsContext> = producer_config
                    .create_with_context(StatsContext::new().sharing(Arc::clone(&role.auth), 0))
                    .map_err(|e| client_build_error("producer", &e))?;
                Some(Arc::new(parking_lot::RwLock::new(ProducerEntry {
                    client,
                    generation: 0,
                })))
            }
        };
        let auth = Roles {
            producer: producer_auth,
            consumer: consumer_auth,
        };
        let watch_stop = shutdown_token.child_token();
        // Stops both watches if the rest of the build fails.
        let refusal_guard = watch_stop.clone().drop_guard();
        let grace = Duration::from_secs(config.auth_refusal_grace_secs);
        if let (Some(role), Some(slot)) = (&auth.producer, &producer) {
            tokio::spawn(refusal_watch(
                Arc::clone(&role.auth),
                Some((Arc::clone(slot), producer_config.clone())),
                grace,
                watch_stop.clone(),
            ));
        }
        if let Some(role) = &auth.consumer {
            tokio::spawn(refusal_watch(
                Arc::clone(&role.auth),
                None,
                grace,
                watch_stop.clone(),
            ));
        }

        let healthy = Arc::new(AtomicBool::new(true));
        let topic_missing = Arc::new(AtomicBool::new(false));
        let destinations = Arc::new(parking_lot::Mutex::new(
            destinations::Destinations::default(),
        ));

        let filter_engine = super::filter::TransportFilterEngine::new(
            &config.filters_in,
            &config.filters_out,
            &crate::transport::filter::TransportFilterTierConfig::from_cascade()?,
        )?;

        #[cfg(feature = "health")]
        let health_registration = {
            let h = Arc::clone(&healthy);
            let roles = auth.clone();
            let missing = Arc::clone(&topic_missing);
            let tracked = Arc::clone(&destinations);
            crate::health::HealthRegistry::register_scoped("transport:kafka", move || {
                registry_status(&h, &roles, &missing, &tracked)
            })
        };

        #[cfg(all(feature = "governor", feature = "health"))]
        let partition_limited_flag = Arc::new(AtomicBool::new(false));

        // Register the partition-limited health check ONCE, reading the live
        // flag, so it tracks the condition in both directions and never grows
        // the registry per tick.
        #[cfg(all(feature = "governor", feature = "health"))]
        let partition_limited_registration = {
            let f = Arc::clone(&partition_limited_flag);
            crate::health::HealthRegistry::register_scoped("kafka:partition_limited", move || {
                if f.load(Ordering::Relaxed) {
                    crate::health::HealthStatus::Degraded
                } else {
                    crate::health::HealthStatus::Healthy
                }
            })
        };

        Ok(Self {
            #[cfg(feature = "health")]
            _health_registration: health_registration,
            #[cfg(all(feature = "governor", feature = "health"))]
            _partition_limited_registration: partition_limited_registration,
            consumer: consumer.map(|client| {
                client.mark_current();
                Arc::new(ArcSwap::from_pointee(ConsumerSlot {
                    client,
                    protocol,
                    epoch: 0,
                    generation: 0,
                }))
            }),
            config: Box::new(owned.clone()),
            rebuilds: std::sync::atomic::AtomicU32::new(0),
            last_rebuild: parking_lot::Mutex::new(None),
            rebuild_unready: AtomicBool::new(false),
            rebuild_not_before: parking_lot::Mutex::new(None),
            rebuild_latch: classify::DegradedLatch::default(),
            fenced_latch: classify::DegradedLatch::default(),
            producer,
            _refusal_watch: refusal_guard,
            topic_cache: Arc::new(parking_lot::RwLock::new(topic_cache)),
            in_flight: tokio::sync::Mutex::new(None),
            closed: AtomicBool::new(false),
            healthy,
            auth,
            send_degraded: classify::DegradedLatch::default(),
            recv_state: classify::RecvState::default(),
            deferred_recv_error: parking_lot::Mutex::new(None),
            topic_missing,
            destinations,
            destination_latch: classify::DegradedLatch::default(),
            subscribed_topics: parking_lot::RwLock::new(subscribed_topics),
            #[cfg(feature = "governor")]
            group_id: config.group.clone(),
            shutdown_token,
            topic_refresh,
            filter_engine,
            #[cfg(feature = "governor")]
            inbound_gate: None,
            #[cfg(feature = "governor")]
            partition_limited_warn: PartitionLimitedDiagnostic::default(),
            #[cfg(all(feature = "governor", feature = "health"))]
            partition_limited_flag,
            asked_ends: AskedEnds::new(consumer_config.as_ref()),
            acks: acks::KafkaAcks::shared(),
            message_max_bytes,
            delivery,
            poll_cap: config.sizing.effective_poll_cap(),
        })
    }

    /// Set the `acknowledgements` config (default: enabled).
    ///
    /// A transport built from an explicit [`KafkaConfig`] takes its
    /// `acknowledgements` section here. `AnyReceiver::from_config` reads it
    /// from `<key>.kafka.acknowledgements`.
    #[must_use]
    pub fn with_acknowledgements(self, config: AcknowledgementsConfig) -> Self {
        self.acks.set_config(config);
        self
    }

    /// Attach an [`InboundGate`](crate::governor::InboundGate) to this
    /// transport (`governor` feature).
    ///
    /// Opt-in: a transport built without this call has no gate. When attached, every
    /// [`recv`](TransportReceiver::recv) calls [`evaluate`](crate::governor::InboundGate::evaluate)
    /// which drives a `KafkaGateActuator` on pause/resume edges. Build the
    /// gate with [`KafkaTransport::gate_actuator`] so it pauses the consumer's
    /// ASSIGNED partitions (member stays in the group -- no rebalance).
    ///
    /// CRUCIAL: even while held, `recv()` still issues the poll -- the
    /// actuator pauses partitions, not the poll, so the heartbeat is preserved.
    /// The CALLER must therefore keep calling `recv()` while the gate is held:
    /// `recv()` is what services the poll (and re-applies pause across any
    /// cooperative rebalance that lands during the hold). A driver that backs
    /// OFF `recv()` under pressure for longer than `max.poll.interval.ms`
    /// (default 300 s) is evicted from the group mid-hold -- so gate the SOURCE
    /// via this pause, never by pausing the recv loop itself.
    #[cfg(feature = "governor")]
    #[must_use]
    pub fn with_inbound_gate(mut self, gate: crate::governor::InboundGate) -> Self {
        self.inbound_gate = Some(gate);
        self
    }

    /// Whether an [`InboundGate`](crate::governor::InboundGate) is attached
    /// (`governor` feature).
    ///
    /// `true` once [`with_inbound_gate`](Self::with_inbound_gate) (directly or
    /// via [`SelfRegulationGovernor::attach_kafka_gate`](crate::SelfRegulationGovernor::attach_kafka_gate))
    /// has wired a gate. Used to assert governor-aware factory construction
    /// without reaching into the private field.
    #[cfg(feature = "governor")]
    #[must_use]
    pub fn has_inbound_gate(&self) -> bool {
        self.inbound_gate.is_some()
    }

    /// Build a [`GateActuator`](crate::governor::GateActuator) that pauses and
    /// resumes THIS transport's consumer (`governor` feature).
    ///
    /// The returned actuator holds an `Arc` clone of the shared consumer. On
    /// the rising edge it reads the current [`assignment`](rdkafka::consumer::Consumer::assignment)
    /// and [`pause`](rdkafka::consumer::Consumer::pause)s exactly those
    /// partitions. On the falling edge it [`resume`](rdkafka::consumer::Consumer::resume)s
    /// them. Pausing the ASSIGNED set (not unsubscribing) keeps the member in
    /// the consumer group, so no rebalance is triggered while we hold.
    ///
    /// Pass the result to [`InboundGate::new`](crate::governor::InboundGate::new),
    /// then [`with_inbound_gate`](Self::with_inbound_gate) the gate back onto
    /// the transport.
    #[cfg(feature = "governor")]
    #[must_use]
    pub fn gate_actuator(&self) -> Box<dyn crate::governor::GateActuator> {
        Box::new(KafkaGateActuator {
            consumer: self.consumer.clone(),
        })
    }

    /// The current consumer client, `None` on a transport that only sends.
    fn client(&self) -> Option<Arc<ConsumerClient>> {
        self.consumer
            .as_ref()
            .map(|slot| Arc::clone(&slot.load().client))
    }

    /// The current consumer client, refused on a transport that only sends.
    fn receiving_client(&self) -> TransportResult<Arc<ConsumerClient>> {
        self.client().ok_or_else(|| {
            TransportError::Config(
                "this kafka transport only sends: it was built without a consumer".into(),
            )
        })
    }

    /// The current consumer client, for a test that built one.
    #[cfg(test)]
    fn consumer(&self) -> Arc<ConsumerClient> {
        self.client().expect("the transport has a consumer")
    }

    /// The current producer, `None` on a transport that only receives.
    fn current_producer(&self) -> Option<ProducerEntry> {
        self.producer.as_ref().map(|slot| slot.read().clone())
    }

    /// Whether the producer built at `generation` has since been replaced.
    fn producer_replaced_since(&self, generation: u64) -> bool {
        self.producer
            .as_ref()
            .is_some_and(|slot| slot.read().generation != generation)
    }

    /// A `Fatal` from a producer since replaced is a record dropped with it,
    /// which the caller keeps and retries.
    fn settle_on_replaced(&self, result: SendResult, sent_on: u64) -> SendResult {
        if matches!(result, SendResult::Fatal(_)) && self.producer_replaced_since(sent_on) {
            SendResult::Backpressured
        } else {
            result
        }
    }

    /// [`settle_on_replaced`](Self::settle_on_replaced), and the same for a `Fatal` from
    /// a producer librdkafka has ended, which is then rebuilt.
    fn settle(&self, result: SendResult, sent_on: &ProducerEntry) -> SendResult {
        let result = self.settle_on_replaced(result, sent_on.generation);
        if matches!(result, SendResult::Fatal(_))
            && let Some(role) = &self.auth.producer
            && sent_on.has_ended(&role.auth)
        {
            return SendResult::Backpressured;
        }
        result
    }

    /// The consumer-group protocol the consumer is joined with now: the one
    /// requested, or `classic` once the transport has fallen back to it.
    #[must_use]
    pub fn group_protocol(&self) -> ConsumerProtocol {
        self.consumer.as_ref().map_or_else(
            || self.config.effective_consumer_protocol(),
            |slot| slot.load().protocol,
        )
    }

    /// The lease this consumer holds `topic`/`partition` under, or `None`
    /// while it does not hold it.
    ///
    /// A lease runs from the assignment that gives this consumer a partition
    /// to the revoke, or the consumer rebuild, that ends it. A record read
    /// under a lease is this consumer's to write and commit while the lease
    /// lasts. After that, the partition's next owner reads the record again
    /// from the committed offset: another member, or this one under a new
    /// lease, as when an eager rebalance hands a partition straight back.
    ///
    /// Take a record's lease when `recv` returns it, before the next `recv`.
    /// A rebalance runs only inside a receive's poll, and `recv` never hands
    /// out a record read before its partition's last revoke, so every record
    /// of a partition in a batch was read under the lease the partition has
    /// when the batch arrives. One call per partition per batch is enough:
    /// each takes the assignment's read lock and copies the topic name.
    ///
    /// `None` for a record just received means this consumer no longer holds
    /// its partition, as after a consumer rebuild since the poll that read
    /// it: discard the record.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # async fn example(transport: scalo::transport::KafkaTransport) -> scalo::transport::TransportResult<()> {
    /// use scalo::transport::TransportReceiver;
    ///
    /// let batch = transport.recv(1_000).await?;
    /// for (record, token) in batch.records.iter().zip(&batch.commit_tokens) {
    ///     // Buffer the record with the lease its partition has now.
    ///     let lease = transport.lease(&token.topic, token.partition);
    /// #   let _ = (record, lease);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn lease(&self, topic: &str, partition: i32) -> Option<PartitionLease> {
        let slot = self.consumer.as_ref()?.load();
        slot.client
            .context()
            .assignment(topic, partition)
            .map(|assignment| PartitionLease::new(slot.epoch, assignment))
    }

    /// Whether `lease` is still this consumer's claim on `topic`/`partition`.
    ///
    /// Ask right before writing a buffered record. `false` means a revoke or
    /// a consumer rebuild ended the lease, and the partition's next owner
    /// reads the record again from the committed offset, so writing the
    /// buffered copy as well duplicates it. Discard it and count it with
    /// [`discarded_after_revoke`](Self::discarded_after_revoke). Unarmed,
    /// leave its token out of [`commit`](TransportReceiver::commit): its
    /// offset can move the commit past a record nobody wrote. Armed, release
    /// its token as for any record the caller drops: an offset handed out
    /// before its partition's revoke commits nothing, and the release keeps
    /// the copy read again from stalling the partition's commit.
    ///
    /// The answer is live. It covers a revoke served by a poll whose `recv`
    /// has not returned yet, such as one a `select!` arm dropped.
    ///
    /// A partition nothing has committed to yet is read again from where
    /// `auto.offset.reset` points: the log start under `earliest`, the
    /// default. Under `latest` its next owner starts at the log end, so a
    /// record of such a partition that is discarded is read by nobody.
    #[must_use]
    pub fn holds(&self, topic: &str, partition: i32, lease: PartitionLease) -> bool {
        self.lease(topic, partition) == Some(lease)
    }

    /// Count `records` the caller discarded because the lease they were read
    /// under ended, in `transport_revoke_discarded_total{transport="kafka",stage="buffer"}`.
    ///
    /// The same series counts under `stage="receive"` the records `recv`
    /// leaves out itself: those read before a revoke of their partition in
    /// the same poll.
    #[allow(
        clippy::unused_self,
        reason = "a method, so a caller finds it beside `holds`"
    )]
    pub fn discarded_after_revoke(&self, records: u64) {
        count_revoke_discarded(REVOKE_STAGE_BUFFER, records);
    }

    /// Replace the consumer client with a new one joined under `protocol`,
    /// subscribed to the same topics.
    ///
    /// The new client is built and subscribed on the blocking pool. A receive
    /// dropped while it builds leaves the old client in place, and the next
    /// receive builds again. A caller still using the old client keeps it
    /// until it is done, and the last to let go closes it on a thread of its own.
    async fn rebuild_consumer(
        &self,
        protocol: ConsumerProtocol,
        reason: &str,
    ) -> TransportResult<()> {
        if self.rebuild_latch.enter() {
            tracing::warn!(
                brokers = %self.config.brokers.join(","),
                group = %self.config.group,
                protocol = %protocol,
                reason,
                "kafka: rebuilding the consumer; further rebuilds before a record are counted, \
                 not logged"
            );
        } else {
            tracing::debug!(protocol = %protocol, reason, "kafka: rebuilding the consumer again");
        }
        let (Some(shared), Some(role)) = (&self.consumer, &self.auth.consumer) else {
            return Err(TransportError::Config(
                "this kafka transport only sends: it has no consumer to rebuild".into(),
            ));
        };
        let generation = role.auth.generation();
        let topics = self.subscribed_topics.read().clone();
        let client = create_consumer_off_runtime(
            consumer_client_config(&self.config, protocol)?,
            Arc::clone(&role.auth),
            generation,
            Some(topics),
        )
        .await?;
        client.mark_current();
        // Under the receive lock, so no receive stamps or holds records between
        // the swap and the new assignment.
        let serial = self.in_flight.lock().await;
        let old = shared.rcu(|slot| ConsumerSlot {
            client: Arc::clone(&client),
            protocol,
            epoch: slot.epoch.saturating_add(1),
            generation,
        });
        old.client.retire();
        self.acks.rebuilt();
        drop(serial);
        self.deferred_recv_error.lock().take();
        count_consumer_rebuild(protocol);
        Ok(())
    }

    /// Replace a consumer built before the refusal watch's latest generation,
    /// so it reads the setup again.
    ///
    /// The consumer role's generation advances only while it is refused, so an
    /// older one holds a refused setup. A failed rebuild keeps the old client,
    /// and the next receive tries again.
    async fn rebuild_refused_consumer(&self) {
        let (Some(shared), Some(role)) = (&self.consumer, &self.auth.consumer) else {
            return;
        };
        if shared.load().generation >= role.auth.generation() {
            return;
        }
        let protocol = self.group_protocol();
        if let Err(e) = self
            .rebuild_consumer(protocol, "a broker refused its credentials or TLS setup")
            .await
        {
            tracing::debug!(error = %e, "kafka: the refused consumer was not rebuilt");
        }
    }

    /// Replace a consumer librdkafka has flagged fatal, and answer the receive
    /// with an empty batch.
    ///
    /// The new client joins as classic when the fatal `code` is the broker
    /// refusing KIP-848, and with the protocol it had otherwise. A rebuild that
    /// follows another with no record between, within [`REBUILD_QUIET`], fails
    /// readiness, and spaces the next poll by a backoff. A record brings
    /// readiness back, as does [`recover_if_quiet`](Self::recover_if_quiet).
    /// A fenced static member is not rebuilt: the error is returned and
    /// readiness fails.
    ///
    /// The count moves only once the new client is in place, so a receive
    /// dropped while it builds leaves the count and the client in step.
    async fn replace_fatal_consumer(
        &self,
        code: RDKafkaErrorCode,
        detail: &str,
    ) -> TransportResult<WorkBatch<KafkaToken>> {
        let protocol = match action_after_fatal(self.group_protocol(), code) {
            FatalAction::Stop => {
                self.healthy.store(false, Ordering::Relaxed);
                if self.fenced_latch.enter() {
                    tracing::error!(
                        group = %self.config.group,
                        code = ?code,
                        detail,
                        "kafka: another consumer holds this member's group.instance.id -- \
                         this instance must stop"
                    );
                }
                return Err(TransportError::Recv(format!(
                    "kafka consumer fenced ({code:?}): {detail}"
                )));
            }
            FatalAction::Rebuild(protocol) => protocol,
        };
        if self.rebuilt_quiet() {
            self.rebuilds.store(0, Ordering::Relaxed);
            self.rebuild_latch.clear();
        }
        let reason = format!("librdkafka fatal error {code:?}: {detail}");
        if let Err(e) = self.rebuild_consumer(protocol, &reason).await {
            self.rebuild_unready.store(true, Ordering::Relaxed);
            self.healthy.store(false, Ordering::Relaxed);
            return Err(e);
        }
        *self.last_rebuild.lock() = Some(std::time::Instant::now());
        let rebuilds = self
            .rebuilds
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        if rebuilds > 1 {
            self.rebuild_unready.store(true, Ordering::Relaxed);
            self.healthy.store(false, Ordering::Relaxed);
            *self.rebuild_not_before.lock() =
                Some(std::time::Instant::now() + Backoff::TRANSIENT.delay(rebuilds - 1));
        }
        Ok(RecvBatch::from_messages(Vec::new()).into())
    }

    /// Whether the client the last fatal rebuild built has run
    /// [`REBUILD_QUIET`] since.
    fn rebuilt_quiet(&self) -> bool {
        self.last_rebuild
            .lock()
            .is_some_and(|at| at.elapsed() >= REBUILD_QUIET)
    }

    /// On a client that is not fatal: once [`REBUILD_QUIET`] has passed since
    /// the last fatal rebuild, start a new run and bring back the readiness a
    /// failed or repeated rebuild took, so a quiet topic is not held down
    /// until a record arrives.
    fn recover_if_quiet(&self) {
        let unready = self.rebuild_unready.load(Ordering::Relaxed);
        if (self.rebuilds.load(Ordering::Relaxed) == 0 && !unready) || !self.rebuilt_quiet() {
            return;
        }
        self.rebuilds.store(0, Ordering::Relaxed);
        self.rebuild_latch.clear();
        if self.rebuild_unready.swap(false, Ordering::Relaxed)
            && !self.closed.load(Ordering::Relaxed)
        {
            self.healthy.store(true, Ordering::Relaxed);
            tracing::info!(
                quiet_secs = REBUILD_QUIET.as_secs(),
                "kafka: the rebuilt consumer ran with no fatal error, so it is ready again"
            );
        }
    }

    /// Wait out the spacing a repeated rebuild set before the next poll.
    ///
    /// Nothing changes until the wait ends, so a receive dropped here loses
    /// nothing and the next one waits out what is left.
    async fn wait_rebuild_backoff(&self) -> TransportResult<()> {
        let not_before = *self.rebuild_not_before.lock();
        let Some(until) = not_before else {
            return Ok(());
        };
        tokio::select! {
            () = self.shutdown_token.cancelled() => return Err(TransportError::Closed),
            () = tokio::time::sleep_until(tokio::time::Instant::from_std(until)) => {}
        }
        let mut slot = self.rebuild_not_before.lock();
        if *slot == Some(until) {
            *slot = None;
        }
        Ok(())
    }

    /// The destination topics a send found missing and no send has delivered
    /// to since, sorted. Records for them come back `Backpressured`.
    #[must_use]
    pub fn missing_destinations(&self) -> Vec<String> {
        self.destinations.lock().missing_topics()
    }

    /// Whether a send to `topic` failed with an unknown-topic error and no
    /// later send to it has been delivered. A send to it still goes out.
    #[must_use]
    pub fn is_destination_missing(&self, topic: &str) -> bool {
        self.destinations.lock().is_missing(topic)
    }

    /// Get the consumer's metrics snapshot.
    ///
    /// Returns statistics collected via librdkafka callbacks. Includes
    /// broker RTT, consumer lag, rebalance count, etc.
    #[must_use]
    pub fn stats(&self) -> KafkaMetrics {
        self.client()
            .map_or_else(KafkaMetrics::default, |consumer| {
                consumer.context().get_metrics()
            })
    }

    /// Records past this consumer's read position, summed over its assigned
    /// partitions: unread backlog, which a commit held for delivery does not
    /// inflate. See [`StatsContext::total_position_lag`].
    #[must_use]
    pub fn total_position_lag(&self) -> i64 {
        self.client()
            .map_or_default(|consumer| consumer.context().total_position_lag())
    }

    /// Run the `kafka_partition_limited` DIAGNOSTIC against the live group
    /// (`governor` feature).
    ///
    /// Reads the consumer-group member count (via `fetch_group_list`), the
    /// topic partition count (from cached metadata), and the current total
    /// consumer lag (from `StatsContext`), then evaluates the pure
    /// [`partition_limited`] decision. When limited it:
    /// - sets the `kafka_partition_limited` gauge to `1.0` (else `0.0`),
    /// - records the diagnostic on the health registry, and
    /// - emits ONE rate-limited warning per cooldown window.
    ///
    /// NO topology mutation -- it never calls `createPartitions`. Returns the
    /// decision so callers can act on it. This is a
    /// metadata round-trip. Call it periodically (e.g. once per refresh tick),
    /// NOT on the recv hot path.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker metadata / group-list fetch fails.
    #[cfg(feature = "governor")]
    pub fn check_partition_limited(&self) -> TransportResult<bool> {
        let Some(consumer) = self.client() else {
            return Ok(false);
        };
        // Total consumer lag across all assigned partitions.
        let metrics = consumer.context().get_metrics();
        let lag = u64::try_from(total_consumer_lag(&metrics).max(0)).unwrap_or(0);

        // Partition count: the TOPIC's TOTAL partitions, summed over the
        // subscribed topics -- NOT this member's assigned slice. (Using the
        // assignment count made `members >= partitions` fire whenever m^2 >= P,
        // a false positive with headroom for many more consumers.) Read from
        // broker metadata. A failed/empty fetch yields 0, which makes the
        // decision below false (never a false-positive "limited").
        let topics = self.subscribed_topics.read().clone();
        let mut partitions = 0usize;
        for topic in &topics {
            if let Ok(md) = consumer.fetch_metadata(Some(topic), Duration::from_secs(3)) {
                partitions += md
                    .topics()
                    .iter()
                    .map(|t| t.partitions().len())
                    .sum::<usize>();
            }
        }

        // Member count: scope to THIS group, not every group on the cluster
        // (the old `None` read some other team's group on a shared cluster).
        // A transient/empty read is treated as a single member -- never a
        // false-positive "limited".
        let members = consumer
            .fetch_group_list(Some(&self.group_id), Duration::from_secs(3))
            .ok()
            .and_then(|list| list.groups().iter().map(|g| g.members().len()).max())
            .unwrap_or(1);

        let limited = partition_limited(members, partitions, lag);

        #[cfg(feature = "metrics")]
        ::metrics::gauge!("kafka_partition_limited").set(if limited { 1.0 } else { 0.0 });

        // Store into the flag the health check (registered once in `new`) reads,
        // so the status tracks the live condition in BOTH directions. The old
        // per-tick `register` leaked a Vec entry every tick and never cleared
        // Degraded once set.
        #[cfg(feature = "health")]
        self.partition_limited_flag
            .store(limited, Ordering::Relaxed);

        if limited
            && self
                .partition_limited_warn
                .should_warn_at(std::time::Instant::now())
        {
            tracing::warn!(
                members,
                partitions,
                lag,
                "kafka consumer group is partition-limited: members >= partitions \
                 with persistent lag -- extra consumers sit idle; the topic needs \
                 more partitions (diagnostic only, no topology change made)"
            );
        }

        Ok(limited)
    }

    /// Spawn a periodic background task that runs the
    /// [`check_partition_limited`](Self::check_partition_limited) diagnostic on
    /// `interval` until `shutdown` is cancelled (`governor` feature).
    ///
    /// This is the intended caller for the diagnostic: a COLD periodic tick OFF
    /// the hot recv path. Each tick is a broker metadata round-trip
    /// (`fetch_group_list`), so keep `interval` coarse (tens of seconds);
    /// pairing it with the topic-refresh cadence is a sensible default. The task
    /// only updates the `kafka_partition_limited` gauge + a rate-limited warning;
    /// it NEVER mutates topology.
    ///
    /// Wrap the transport in an `Arc` first (the actuator + receiver share it
    /// anyway), then call this with a clone.
    #[cfg(feature = "governor")]
    pub fn spawn_partition_limited_tick(
        self: Arc<Self>,
        interval: Duration,
        shutdown: tokio_util::sync::CancellationToken,
    ) {
        crate::concurrency::PeriodicWorker::spawn(PartitionLimitedTick(self), interval, shutdown);
    }
}

/// [`KafkaTransport::spawn_partition_limited_tick`]'s task.
#[cfg(feature = "governor")]
struct PartitionLimitedTick(Arc<KafkaTransport>);

#[cfg(feature = "governor")]
impl crate::concurrency::PeriodicTask for PartitionLimitedTick {
    async fn tick(&mut self) -> Result<(), crate::concurrency::TickError> {
        // The diagnostic does synchronous broker round-trips
        // (fetch_metadata + fetch_group_list). Run them OFF the
        // async runtime worker so a slow broker cannot pin it.
        let this = Arc::clone(&self.0);
        match tokio::task::spawn_blocking(move || this.check_partition_limited()).await {
            Ok(Err(e)) => tracing::debug!(error = %e, "partition-limited diagnostic tick failed"),
            Err(e) => tracing::debug!(error = %e, "partition-limited diagnostic task join failed"),
            Ok(Ok(_)) => {}
        }
        Ok(())
    }
}

/// Produce-path steps shared by `send` and `send_batch`, so both paths classify
/// and count a record the same way.
impl KafkaTransport {
    /// Offer one record to `producer`'s queue without waiting for delivery.
    ///
    /// A full queue is re-offered every [`QUEUE_FULL_RETRY`] for up to
    /// [`QUEUE_FULL_TIMEOUT`], the same policy `send` gets from rdkafka. `Err`
    /// carries the settled result of a record the producer refused.
    async fn enqueue(
        &self,
        producer: &FutureProducer<StatsContext>,
        destination: &str,
        payload: &[u8],
        key: Option<&[u8]>,
        headers: Option<&OwnedHeaders>,
        timestamp_ms: Option<i64>,
    ) -> Result<DeliveryFuture, SendResult> {
        let mut queue_full_since: Option<std::time::Instant> = None;
        loop {
            match producer.send_result(produce_record(
                destination,
                payload,
                key,
                headers,
                timestamp_ms,
            )) {
                Ok(delivery) => return Ok(delivery),
                Err((err, _)) => {
                    let queue_full =
                        classify::classify_send_failure(&err) == classify::SendFailure::QueueFull;
                    let since = *queue_full_since.get_or_insert_with(std::time::Instant::now);
                    if queue_full && since.elapsed() < QUEUE_FULL_TIMEOUT {
                        tokio::time::sleep(QUEUE_FULL_RETRY).await;
                        continue;
                    }
                    return Err(self.failure_result(destination, payload.len(), &err));
                }
            }
        }
    }

    /// Turn one delivery report from the producer built at `generation` into
    /// the caller's result.
    fn delivery_result(
        &self,
        destination: &str,
        bytes: usize,
        report: OwnedDeliveryResult,
        generation: u64,
    ) -> SendResult {
        match report {
            Ok(_) => {
                Self::count_sent(1, bytes as u64);
                if let Some(role) = &self.auth.producer {
                    role.auth.mark_proven_by(generation);
                }
                if self.send_degraded.clear() {
                    tracing::info!(destination, "kafka send recovered");
                }
                self.destination_delivered(destination);
                SendResult::Ok
            }
            Err((err, _)) => self.failure_result(destination, bytes, &err),
        }
    }

    /// Classify a failed produce, at enqueue or in the delivery report.
    fn failure_result(&self, destination: &str, bytes: usize, err: &KafkaError) -> SendResult {
        let class = classify::classify_send_failure(err);
        // A refused client's record times out, queues up, or is purged with a
        // replaced producer. The caller keeps it and retries until a rebuilt
        // client is accepted.
        if matches!(
            class,
            classify::SendFailure::QueueFull
                | classify::SendFailure::Retryable
                | classify::SendFailure::Fatal
        ) && self.auth.producer_refused()
        {
            Self::count_send_error();
            return SendResult::Backpressured;
        }
        match class {
            classify::SendFailure::QueueFull => {
                Self::count_backpressured();
                SendResult::Backpressured
            }
            classify::SendFailure::TooLarge => {
                let refused = TransportError::MessageTooLarge {
                    bytes,
                    detail: err.to_string(),
                };
                Self::count_too_large();
                tracing::warn!(
                    destination,
                    error = %refused,
                    "kafka: record exceeds message.max.bytes -- dead-lettering it; \
                     raise the producer, broker and topic ceilings together"
                );
                SendResult::FilteredDlq
            }
            classify::SendFailure::Retryable => {
                Self::count_send_error();
                if self.send_degraded.enter() {
                    tracing::warn!(
                        destination,
                        error = %err,
                        "kafka send failed on a retryable condition; the caller retries"
                    );
                }
                SendResult::Backpressured
            }
            classify::SendFailure::MissingTopic => {
                #[cfg(feature = "metrics")]
                ::metrics::counter!(
                    "transport_send_missing_topic_total",
                    "transport" => "kafka"
                )
                .increment(1);
                self.destinations.lock().missing(destination);
                if self.destination_latch.enter() {
                    tracing::warn!(
                        destination,
                        error = %err,
                        "kafka: the destination topic does not exist; the caller keeps the \
                         record and retries until it does"
                    );
                }
                SendResult::Backpressured
            }
            classify::SendFailure::Refused => {
                Self::count_send_error();
                tracing::warn!(
                    destination,
                    error = %err,
                    "kafka: the broker refused the record -- the caller dead-letters it"
                );
                SendResult::Reject(TransportError::Send(err.to_string()))
            }
            classify::SendFailure::Fatal => {
                Self::count_send_error();
                SendResult::Fatal(TransportError::Send(err.to_string()))
            }
        }
    }

    /// A delivery to `destination` proves the topic exists.
    fn destination_delivered(&self, destination: &str) {
        let mut destinations = self.destinations.lock();
        if destinations.delivered(destination)
            && !destinations.any_missing()
            && self.destination_latch.clear()
        {
            tracing::info!(
                destination,
                "kafka: the missing destination topic is being written"
            );
        }
    }
}

/// One record's progress through `send_block`.
enum Offered {
    /// Resolved without a delivery report: filtered, or refused at enqueue.
    Settled(SendResult),
    /// Queued. The delivery report arrives on the future.
    Queued(DeliveryFuture),
}

impl TransportBase for KafkaTransport {
    async fn close(&self) -> TransportResult<()> {
        self.closed.store(true, Ordering::Relaxed);
        self.healthy.store(false, Ordering::Relaxed);
        self.shutdown_token.cancel();
        // rdkafka handles cleanup on drop
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.healthy.load(Ordering::Relaxed)
            && !self.auth.is_refused()
            && !self.topic_missing.load(Ordering::Relaxed)
            && self.destinations.lock().health() != destinations::DestinationHealth::AllMissing
    }

    async fn healthcheck(&self) -> TransportResult<()> {
        // Not `Config`: the transport rebuilds the client, so a fixed setup recovers without a restart.
        if let Some(refusal) = self.auth.refusal() {
            return Err(TransportError::Connection(refusal));
        }
        if self.is_healthy() {
            Ok(())
        } else {
            Err(TransportError::Connection(
                "kafka transport failed boot healthcheck (not healthy)".to_string(),
            ))
        }
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        self.delivery
    }
}

impl Meter for KafkaTransport {
    const TRANSPORT: &'static str = "kafka";
}

impl KafkaTransport {
    /// Send one payload to `destination` with `record_headers` as its Kafka
    /// headers, bounded as [`headers`] bounds them.
    async fn send_with_headers(
        &self,
        destination: &str,
        payload: &bytes::Bytes,
        record_headers: &[crate::transport::Header],
    ) -> SendResult {
        if self.closed.load(Ordering::Relaxed) {
            return SendResult::Fatal(TransportError::Closed);
        }
        if let Some(settled) = self.filter_engine.outbound_one(payload) {
            return settled;
        }
        let Some(producer) = self.current_producer() else {
            return SendResult::Fatal(receive_only());
        };

        let traceparent = active_traceparent();
        let headers = headers::for_send(record_headers, traceparent.as_deref());
        let record = produce_record(
            destination,
            payload,
            headers::partition_key(record_headers),
            headers.as_ref(),
            None,
        );

        let timer = Self::send_timer();

        let result = self.delivery_result(
            destination,
            payload.len(),
            producer
                .client
                .send(record, Timeout::After(QUEUE_FULL_TIMEOUT))
                .await,
            producer.generation,
        );
        let result = self.settle(result, &producer);
        timer.record();
        result
    }

    /// Offer every record of the block to the producer, await each queued
    /// record's delivery report, and answer one result per record in record order.
    ///
    /// A refusal that stops the block leaves the records after it unoffered,
    /// and each takes the refusal's result. `send_batch` folds the answers with
    /// [`block_result`], `send_batch_each` returns them.
    async fn send_block(&self, records: &[Record]) -> Vec<SendResult> {
        if records.is_empty() {
            return Vec::new();
        }
        if self.closed.load(Ordering::Relaxed) {
            return records
                .iter()
                .map(|_| SendResult::Fatal(TransportError::Closed))
                .collect();
        }
        // One producer for the whole block, so a replacement mid-block leaves it alive until every report settles.
        let Some(producer) = self.current_producer() else {
            return records
                .iter()
                .map(|_| SendResult::Fatal(receive_only()))
                .collect();
        };

        let traceparent = active_traceparent();
        let block_headers = headers::for_send(&[], traceparent.as_deref());
        let timer = Self::send_timer();

        let mut offered = Vec::with_capacity(records.len());
        let mut stopped: Option<SendResult> = None;
        for record in records {
            // A block of tens of thousands must not hold the runtime worker between awaits.
            tokio::task::coop::consume_budget().await;
            if let Some(settled) = self.filter_engine.outbound_one(&record.payload) {
                offered.push(Offered::Settled(settled));
                continue;
            }
            let destination = record.key.as_deref().unwrap_or("");
            // A record with no headers of its own shares the block's trace header.
            let own_headers;
            let headers = if record.headers.is_empty() {
                block_headers.as_ref()
            } else {
                own_headers = headers::for_send(&record.headers, traceparent.as_deref());
                own_headers.as_ref()
            };
            match self
                .enqueue(
                    &producer.client,
                    destination,
                    &record.payload,
                    headers::partition_key(&record.headers),
                    headers,
                    record.metadata.timestamp_ms,
                )
                .await
            {
                Ok(delivery) => offered.push(Offered::Queued(delivery)),
                Err(settled) => {
                    let stops = settled.stops_block();
                    if stops {
                        stopped = Some(settled.clone());
                    }
                    offered.push(Offered::Settled(settled));
                    if stops {
                        break;
                    }
                }
            }
        }

        let mut results = Vec::with_capacity(records.len());
        for (record, offer) in records.iter().zip(offered) {
            // Resolved reports are Ready at once, so this loop needs the same budget.
            tokio::task::coop::consume_budget().await;
            let result = match offer {
                Offered::Settled(settled) => settled,
                Offered::Queued(delivery) => {
                    let destination = record.key.as_deref().unwrap_or("");
                    let result = match delivery.await {
                        Ok(report) => self.delivery_result(
                            destination,
                            record.payload.len(),
                            report,
                            producer.generation,
                        ),
                        // A report lost with the producer is an unknown outcome, never a delivery.
                        Err(_) => SendResult::Fatal(TransportError::Send(
                            "kafka delivery report lost: producer dropped".into(),
                        )),
                    };
                    timer.record();
                    result
                }
            };
            results.push(result);
        }
        if let Some(stop) = stopped {
            results.resize_with(records.len(), || stop.clone());
        }
        results
            .into_iter()
            .map(|result| self.settle(result, &producer))
            .collect()
    }
}

impl TransportSender for KafkaTransport {
    async fn send(&self, destination: &str, payload: bytes::Bytes) -> SendResult {
        self.send_with_headers(destination, &payload, &[]).await
    }

    /// Sends the record's payload to its `key` with its headers as Kafka
    /// headers, and its [`partition_key`](Record::partition_key) as the
    /// message key. Like [`send`](TransportSender::send), it sets no message
    /// timestamp.
    async fn send_record(&self, record: &Record) -> SendResult {
        let destination = record.key.as_deref().unwrap_or("");
        self.send_with_headers(destination, &record.payload, &record.headers)
            .await
    }

    /// Offer every record of the block to the producer, then await all the
    /// delivery reports.
    ///
    /// Overrides the trait's per-record default, which waited out each record's
    /// delivery before offering the next and so paid one `linger.ms` window per
    /// record. Here the whole block is queued first, so librdkafka fills its
    /// MessageSets from it and the block costs roughly one linger window plus
    /// the broker round-trip. Records keep the default's routing: each goes to
    /// its own `key` (empty when `None`), payload, headers and `timestamp_ms`
    /// as the message timestamp, and its [`partition_key`](Record::partition_key)
    /// as the message key, so records with one key share a partition. A record
    /// carries at most 64 headers and 64 KiB of header names and values, and
    /// the key header is neither sent nor counted.
    ///
    /// ## Result -- never `Ok` unless every record is handled
    ///
    /// - Outbound filters apply per record before it is queued, exactly as in
    ///   [`send`](TransportSender::send): `Drop` and `FilteredDlq` records never
    ///   reach the wire and do not fail the block, and neither does a record
    ///   over `message.max.bytes`.
    /// - A record the producer refuses at enqueue (after the same queue-full
    ///   wait `send` allows) stops further offers.
    /// - Every queued record's report is awaited, even after a failure, so the
    ///   result describes the whole block and a caller retry never overlaps it.
    /// - The result is the first `Backpressured` or `Fatal` in record order,
    ///   else `FilteredDlq` when a record was dead-lettered, else `Ok`. `Ok`
    ///   means every record was confirmed by the broker or dropped by a filter.
    ///
    /// ## At-least-once caveat -- a failed block can be partly delivered
    ///
    /// Records are in flight together, so when one fails any subset of the
    /// others may already be confirmed (the default could only leave a prefix).
    /// The caller retries the whole block: duplicates, never loss. Per-partition
    /// order follows offer order while the idempotent producer is on (the
    /// default). With `idempotence: false`, a broker retry can reorder records
    /// within a partition.
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        block_result(self.send_block(records).await)
    }

    /// Queues the block as [`send_batch`](TransportSender::send_batch) does and
    /// answers each record from its own delivery report, in record order.
    ///
    /// A record the producer refuses with `Backpressured` or `Fatal` stops
    /// further offers, and every record after it is left unsent and takes that
    /// same answer. A record already queued still reports its own delivery.
    async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
        self.send_block(records).await
    }

    /// The broker acknowledged the record under the producer's `acks`.
    fn confirms_delivery(&self) -> SinkConfirmation {
        SinkConfirmation::Remote
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record whose payload and headers are over `message.max.bytes`, less
    /// the framing librdkafka adds, or one an outbound `dlq` filter matches.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        let limit = self.message_max_bytes.saturating_sub(RECORD_WIRE_OVERHEAD);
        let bytes = record.payload.len() + headers::wire_len(&record.headers);
        if bytes > limit {
            return Some(DeadLetterReason::TooLarge { bytes, limit });
        }
        self.filter_engine
            .outbound_dead_letter(&record.payload)
            .then_some(DeadLetterReason::OutboundFilter)
    }
}

impl AcknowledgingReceiver for KafkaTransport {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.acks.config()
    }
}

impl TransportReceiver for KafkaTransport {
    type Token = KafkaToken;

    /// Receive a batch of messages.
    ///
    /// This is optimized for high-throughput batch processing:
    /// - Uses zero-timeout polls to drain librdkafka's internal queue
    /// - Returns up to `max` messages per call, and never more than the poll
    ///   cap, `sizing.consumer.max_poll_records` (2000 on the default
    ///   `throughput` profile)
    /// - Pre-populates topic cache to avoid allocations
    ///
    /// A larger batch needs a larger poll cap: `max` above it changes nothing.
    ///
    /// ## Broker outages
    ///
    /// A broker, network, coordinator or group-membership failure never ends
    /// the consumer. The poll is retried on the next call after a jittered
    /// backoff (100 ms doubling to 2 s), the call returns an empty batch, and
    /// librdkafka reconnects and rejoins by itself. Only a failure no retry can
    /// clear -- authentication, authorisation, a missing topic the consumer may
    /// not create, invalid configuration -- is returned as
    /// [`TransportError::Recv`], and it leaves readiness alone. One met after
    /// records were already drained is returned by the next call, so those
    /// records are not lost.
    ///
    /// ## A fatal client
    ///
    /// A client librdkafka flags fatal is rebuilt on the same subscription and
    /// the call returns an empty batch. Readiness fails only after a second
    /// rebuild within 5 minutes with no record between, or when a rebuild
    /// fails. A record sets it again, and so does the first call after the
    /// rebuilt client has run 5 minutes with no fatal error. A fenced static member (`group.instance.id` held by
    /// another consumer) is not rebuilt: the call returns
    /// [`TransportError::Recv`] and readiness fails.
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        // `recv_limited` is the poll with a byte limit.
        self.recv_inner(max, None).await
    }

    /// Byte-aware receive (governed path): bound the poll by BOTH the record cap
    /// and `limits.max_bytes`. The drain stops once the recv-arena reaches
    /// `max_bytes` (floor: always take at least one record so an oversized
    /// record never stalls the loop), so each governed-recv arena is no larger
    /// than `max_bytes + one record`. This is what makes the self-regulation
    /// byte budget actually bound RECEIVE memory -- the whole-poll arena can no
    /// longer dwarf the budget before the driver's sub-block split runs.
    async fn recv_limited(
        &self,
        limits: super::traits::RecvLimits,
    ) -> TransportResult<WorkBatch<Self::Token>> {
        self.recv_inner(limits.max_records, Some(limits.max_bytes))
            .await
    }

    /// Commit offsets for processed messages.
    ///
    /// The commit is batched by partition -- only the HIGHEST offset per
    /// partition is committed (the offset list is built by
    /// `highest_offsets_per_partition`, which is unit-tested broker-free).
    ///
    /// ## Observable (synchronous) commit
    ///
    /// [`CommitMode::Sync`] waits for the broker's answer, so a failed commit
    /// is reported rather than swallowed. Rdkafka's `CommitMode::Async` returns
    /// `Ok` once the request is queued. The blocking call runs on tokio's
    /// blocking pool, never on a runtime worker. An app that wants the weaker
    /// fire-and-forget commit opts in with
    /// [`commit_weak_async`](Self::commit_weak_async).
    ///
    /// ## Broker outages
    ///
    /// A commit that fails while the coordinator or broker is unavailable is
    /// retried after a jittered backoff (100 ms doubling to 2 s) for up to 60 s,
    /// and never after `close()`. A failure no retry can land -- the partitions
    /// now belong to a newer group generation, or an authorisation error -- is
    /// returned at once. The `BatchEngine` driver logs a failed commit and
    /// carries on: the block was already delivered, and the next commit is
    /// cumulative, so a failed commit costs duplicates on restart, never data.
    ///
    /// ## Once armed
    ///
    /// After [`AckControl::arm`], a commit is a release of `tokens` as
    /// delivered: each partition commits only up to its lowest offset handed
    /// out and not yet released, whatever order releases arrive in.
    async fn commit(&self, tokens: &[Self::Token]) -> TransportResult<()> {
        if tokens.is_empty() {
            return Ok(());
        }
        if self.acks.is_armed() {
            return self
                .release_delivered(tokens, DeliveryStatus::Delivered)
                .await;
        }
        self.commit_tpl(build_commit_tpl(tokens)?).await
    }

    fn ack_control(&self) -> Option<&dyn AckControl> {
        Some(&*self.acks)
    }

    /// Commit per partition up to the lowest offset not yet released, once
    /// armed. Unarmed, the default: commit when the outcome allows it.
    ///
    /// An `Errored` release commits nothing, and once armed keeps its offsets
    /// held, so no later release commits past them.
    async fn release(
        &self,
        tokens: &[Self::Token],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        if tokens.is_empty() {
            return Ok(());
        }
        if !outcome.should_commit() {
            self.acks.withhold(tokens);
            return Ok(());
        }
        if self.acks.is_armed() {
            return self.release_delivered(tokens, outcome).await;
        }
        self.commit_tpl(build_commit_tpl(tokens)?).await
    }
}

impl KafkaTransport {
    /// Release `tokens` through the held-offset record and commit what that
    /// allows.
    async fn release_delivered(
        &self,
        tokens: &[KafkaToken],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        let _serial = self.acks.serialise_commit().await;
        let targets = self.acks.release(tokens, outcome).await;
        if targets.is_empty() {
            return Ok(());
        }
        let mut tpl = TopicPartitionList::new();
        for ((topic, partition), next) in &targets {
            tpl.add_partition_offset(topic.as_ref(), *partition, Offset::Offset(*next))
                .map_err(|e| TransportError::Commit(format!("Failed to build TPL: {e}")))?;
        }
        self.commit_tpl(tpl).await?;
        self.acks.committed(&targets);
        Ok(())
    }

    /// Commit `tpl` synchronously, retrying a transient failure. See
    /// [`commit`](TransportReceiver::commit).
    async fn commit_tpl(&self, mut tpl: TopicPartitionList) -> TransportResult<()> {
        let started = std::time::Instant::now();
        let mut failures = 0_u32;
        loop {
            let consumer = self.receiving_client()?;
            let (returned, result) = tokio::task::spawn_blocking(move || {
                let result = consumer.commit(&tpl, CommitMode::Sync);
                (tpl, result)
            })
            .await
            .map_err(|e| TransportError::Commit(format!("commit task failed: {e}")))?;
            tpl = returned;

            let Err(err) = result else {
                return Ok(());
            };
            if !classify::commit_is_retryable(&err)
                || started.elapsed() >= COMMIT_RETRY_WINDOW
                || self.shutdown_token.is_cancelled()
            {
                return Err(TransportError::Commit(err.to_string()));
            }
            failures = failures.saturating_add(1);
            tracing::debug!(error = %err, failures, "kafka commit failed; retrying");
            tokio::select! {
                () = self.shutdown_token.cancelled() => {
                    return Err(TransportError::Commit(err.to_string()));
                }
                () = tokio::time::sleep(Backoff::TRANSIENT.delay(failures)) => {}
            }
        }
    }

    /// Evaluate the inbound gate, which pauses or resumes the assigned
    /// partitions on its edges, and return the bytes this receive may take.
    ///
    /// The caller polls whatever the gate answers: a paused partition returns
    /// no records, and the poll keeps the group heartbeat alive while pressure
    /// drains.
    #[cfg(feature = "governor")]
    fn evaluate_gate(&self, consumer: &ConsumerClient) -> Option<u64> {
        let gate = self.inbound_gate.as_ref()?;
        let _ = gate.evaluate();
        // Level-triggered: a client rebuilt since the edge has its first
        // assignment paused by `StatsContext::post_rebalance`.
        if gate.is_held() {
            consumer.context().set_paused(true);
            if let Ok(tpl) = consumer.assignment()
                && tpl.count() > 0
                && let Err(e) = consumer.pause(&tpl)
            {
                tracing::debug!(error = %e, "kafka gate: re-pause under hold failed");
            }
        }
        gate.receive_cap()
    }

    /// Shared poll + recv-arena body for [`recv`](TransportReceiver::recv) and
    /// [`recv_limited`](TransportReceiver::recv_limited).
    ///
    /// `max_msgs`, held to the poll cap, bounds the poll by record count. `max_bytes`, when
    /// `Some`, ADDITIONALLY stops the drain once the recv-arena has accumulated
    /// at least that many payload bytes -- with a FLOOR of one record so an
    /// oversized record is still returned (the loop never stalls). `None`
    /// (the bare `recv` path) has no byte cap.
    ///
    /// The recv-arena lifetime guarantee is UNCHANGED: every borrowed
    /// librdkafka payload is copied OUT into the growable `arena` inside its
    /// poll arm (never escapes the arm), the arena is frozen to ONE refcounted
    /// `Bytes` after the polls, and each `Message::payload` is a zero-copy slice
    /// into it. With a byte cap the arena is simply SMALLER -- bounded to
    /// `max_bytes + one record` -- not different in kind.
    ///
    /// The polls themselves run in [`PollJob::run`] on tokio's blocking pool,
    /// through [`poll_off_runtime`](Self::poll_off_runtime).
    async fn recv_inner(
        &self,
        max_msgs: usize,
        max_bytes: Option<u64>,
    ) -> TransportResult<WorkBatch<KafkaToken>> {
        if self.closed.load(Ordering::Relaxed) {
            return Err(TransportError::Closed);
        }
        let max_msgs = max_msgs.min(self.poll_cap);

        self.wait_rebuild_backoff().await?;
        self.rebuild_refused_consumer().await;
        let consumer = self.receiving_client()?;
        if let Some((code, detail)) = fatal_error(&consumer) {
            return self.replace_fatal_consumer(code, &detail).await;
        }
        self.recover_if_quiet();

        if let Some(err) = self.deferred_recv_error.lock().take() {
            return Err(TransportError::Recv(err.to_string()));
        }

        #[cfg(feature = "governor")]
        let gate_cap = self.evaluate_gate(&consumer);
        #[cfg(not(feature = "governor"))]
        let gate_cap = None;
        self.asked_ends.refresh(&consumer);

        // Check for topic changes from the background refresh loop
        if let Some(ref refresh) = self.topic_refresh
            && let Some(new_topics) = refresh.lock().check_changed()
        {
            match resubscribe_consumer(&consumer, &new_topics) {
                Ok(()) => {
                    tracing::info!(?new_topics, "Re-subscribed after topic refresh");
                    *self.subscribed_topics.write() = new_topics;
                }
                Err(e) => {
                    tracing::warn!(error = %e, "Failed to re-subscribe after topic refresh");
                }
            }
        }

        // The poll runs on tokio's blocking pool: its idle wait and its drain
        // would otherwise hold this worker for up to 150 ms a call, and a loop
        // that never pends starves every other task on the runtime.
        #[cfg(feature = "metrics")]
        let poll_start = std::time::Instant::now();
        let PollTaken {
            polled,
            rebalanced,
            current,
            serial,
        } = self
            .poll_off_runtime(&consumer, max_msgs, max_bytes, gate_cap)
            .await?;
        // A partition to consume ends the wait for a missing topic.
        if rebalanced
            .iter()
            .any(|(_, change)| matches!(change, Rebalanced::Assigned(given) if !given.is_empty()))
        {
            self.topic_missing.store(false, Ordering::Relaxed);
        }
        // Rebalances run inside the poll, so what one changed is known before
        // anything this poll read is held or handed out.
        let revoked_at = self.acks.rebalanced(rebalanced);
        let (arena, mut spans) = match polled {
            Polled::Empty => {
                #[cfg(feature = "governor")]
                if let Some(ref gate) = self.inbound_gate {
                    gate.note_received(0);
                }
                #[cfg(feature = "metrics")]
                ::metrics::histogram!("kafka_poll_duration_seconds")
                    .record(poll_start.elapsed().as_secs_f64());
                return Ok(RecvBatch::from_messages(Vec::new()).into());
            }
            Polled::Failed(err, class) => {
                // A fatal error rebuilds the consumer, which takes the lock.
                drop(serial);
                return self.first_poll_failed(&consumer, err, class).await;
            }
            Polled::Records {
                arena,
                spans,
                stopped_by,
            } => {
                self.recv_state.record_success();
                consumer.context().prove();
                self.rebuilds.store(0, Ordering::Relaxed);
                self.rebuild_unready.store(false, Ordering::Relaxed);
                if self.rebuild_latch.clear() {
                    tracing::info!("kafka: the rebuilt consumer is reading");
                }
                if !self.closed.load(Ordering::Relaxed) {
                    self.healthy.store(true, Ordering::Relaxed);
                }
                self.topic_missing.store(false, Ordering::Relaxed);
                match stopped_by {
                    None => {}
                    // Records are in hand. The next call backs off if it persists.
                    Some(DrainStop::Transient(e)) => self.recv_state.record_transient(&e),
                    Some(DrainStop::MissingTopic(e)) => self.recv_state.record_missing_topic(&e),
                    // Returned by the next call, after these records.
                    Some(DrainStop::Permanent(e, class)) => {
                        classify::record_permanent_recv_failure(&e, class);
                        *self.deferred_recv_error.lock() = Some(e);
                    }
                }
                (arena, spans)
            }
        };
        let dropped = drop_read_before_revoke(&mut spans, &revoked_at);
        count_revoke_discarded(REVOKE_STAGE_RECEIVE, dropped as u64);
        #[cfg(feature = "governor")]
        if let Some(ref gate) = self.inbound_gate {
            // The arena still holds the payloads of the records just dropped.
            let bytes = spans.iter().map(|span| span.range.len() as u64).sum();
            gate.note_received_bytes(spans.len(), bytes);
        }
        let armed = self.acks.is_armed();
        if armed {
            let tokens = spans.iter_mut().map(|span| &mut span.token);
            if current {
                self.acks.stamp(tokens);
            } else {
                // A replaced client's records are read again by the new one.
                tokens.for_each(|token| token.assignment = KafkaToken::RETIRED_ASSIGNMENT);
            }
        }

        // Freeze the arena to ONE refcounted Bytes, then rebuild messages as
        // zero-copy slices into it. All borrowed Kafka buffers are long gone --
        // every byte we keep was copied into `arena` inside a poll arm above.
        let arena: bytes::Bytes = bytes::Bytes::from(arena);
        let messages = build_batch_from_spans(arena, spans);

        // Apply inbound filters via the shared partition helper. DLQ entries
        // are returned in the RecvBatch for the caller to route onward.
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token.clone(),
        );
        let messages = batch.messages;
        let dlq_entries = batch.dlq_entries;
        let filtered_tokens = batch.filtered_tokens;

        // Transport-level ingress (raw wire receipt, post-filter). Batch-at-a-time,
        // distinct from the pipeline-level records_received_total (post-decode).
        Self::count_received_messages(&messages);

        // Once armed every offset handed out is held until released, so a
        // release out of order never commits past one still in flight.
        if armed && current {
            self.acks.register(
                messages
                    .iter()
                    .map(|m| (&m.token, m.payload.len() as u64))
                    .chain(filtered_tokens.iter().map(|t| (t, 0))),
            );
        }
        drop(serial);

        Ok(RecvBatch {
            messages,
            dlq_entries,
            filtered_tokens,
        }
        .into())
    }

    /// Run one [`PollJob`] on tokio's blocking pool and wait for it without
    /// holding a runtime worker.
    ///
    /// A call dropped while the job runs -- a `select!` arm that won -- leaves
    /// the job in `in_flight`, and the next call returns its records instead
    /// of starting another. librdkafka has already moved past them, so
    /// dropping them would skip them for this consumer, and a later commit
    /// would skip them for good. A job picked up that way keeps the limits of
    /// the call that started it. One that polled a client replaced since is
    /// settled by [`settle_stale_poll`], never against the new client.
    ///
    /// Returns the job's result with the ownership changes `consumer` served
    /// since the last call took them, and the receive lock. Holding it until
    /// the records are held keeps their partitions' held offsets in the order
    /// the polls read them, and keeps a rebuild from starting a new assignment
    /// between the stamp and the hold.
    async fn poll_off_runtime(
        &self,
        consumer: &Arc<ConsumerClient>,
        max_msgs: usize,
        max_bytes: Option<u64>,
        gate_cap: Option<u64>,
    ) -> TransportResult<PollTaken<'_>> {
        let mut in_flight = self.in_flight.lock().await;
        let running = in_flight.get_or_insert_with(|| {
            let job = PollJob {
                consumer: Arc::clone(consumer),
                topic_cache: Arc::clone(&self.topic_cache),
                max_msgs,
                max_bytes: match (max_bytes, gate_cap) {
                    (Some(asked), Some(cap)) => Some(asked.min(cap)),
                    (asked, cap) => asked.or(cap),
                },
                arena_bytes: arena_hint(max_bytes, gate_cap, max_msgs),
                received_before: self.recv_state.has_received(),
                #[cfg(feature = "transport-trace")]
                span: tracing::Span::current(),
            };
            InFlightPoll {
                client: Arc::clone(consumer),
                job: tokio::task::spawn_blocking(move || job.run()),
            }
        });
        let polled = (&mut running.job).await;
        let stale = !Arc::ptr_eq(&running.client, consumer);
        *in_flight = None;
        let polled =
            polled.map_err(|e| TransportError::Recv(format!("kafka poll task failed: {e}")))?;
        // Taken under the lock, so a revoke a waiting receive's poll serves is
        // left for that receive to check its own records against. A replaced
        // client's changes are to partitions a rebuild already reset.
        let rebalanced = consumer.context().take_rebalanced();
        let consumer_current = consumer.is_current();
        let polled = if stale {
            settle_stale_poll(polled)
        } else {
            polled
        };
        Ok(PollTaken {
            polled,
            rebalanced: if consumer_current {
                rebalanced
            } else {
                Vec::new()
            },
            current: consumer_current && !stale,
            serial: in_flight,
        })
    }

    /// Settle a poll job that ended on an error before any record: an empty
    /// batch after a backoff when it is transient, a replaced consumer when
    /// librdkafka flagged the client fatal, and otherwise the error. Readiness
    /// is left alone: the caller decides what an error means for it.
    async fn first_poll_failed(
        &self,
        consumer: &BaseConsumer<StatsContext>,
        err: KafkaError,
        class: classify::RecvFailure,
    ) -> TransportResult<WorkBatch<KafkaToken>> {
        match class {
            classify::RecvFailure::EndOfPartition => {}
            classify::RecvFailure::Transient => {
                self.recv_state.record_transient(&err);
                // Spaces the polls while the broker stays down, yielding the runtime meanwhile.
                tokio::time::sleep(self.recv_state.backoff()).await;
            }
            classify::RecvFailure::MissingTopic => {
                self.recv_state.record_missing_topic(&err);
                if consumer.assignment().map_or(true, |held| held.count() == 0) {
                    self.topic_missing.store(true, Ordering::Relaxed);
                }
                tokio::time::sleep(self.recv_state.backoff()).await;
            }
            classify::RecvFailure::Refused => {
                self.recv_state.record_refused(&err);
                tokio::time::sleep(self.recv_state.backoff()).await;
            }
            classify::RecvFailure::Permanent | classify::RecvFailure::Unclassified => {
                classify::record_permanent_recv_failure(&err, class);
                if let Some((code, detail)) = fatal_error(consumer) {
                    return self.replace_fatal_consumer(code, &detail).await;
                }
                return Err(TransportError::Recv(err.to_string()));
            }
        }
        Ok(RecvBatch::from_messages(Vec::new()).into())
    }

    /// WEAKER, opt-in fire-and-forget commit (throughput over correctness).
    ///
    /// Uses rdkafka's `CommitMode::Async`, which returns once the commit request
    /// is ENQUEUED -- it does NOT wait for the broker and does NOT surface a
    /// broker-side commit failure. This is strictly WEAKER than the default
    /// observable [`commit`](TransportReceiver::commit): a swallowed commit
    /// failure breaks the ack barrier and can silently weaken at-least-once.
    ///
    /// The `BatchEngine` governed driver does NOT use this. Reach for it only
    /// when a consumer has independently accepted the weaker guarantee (e.g. an
    /// at-most-once / best-effort pipeline) and wants the throughput.
    ///
    /// # Errors
    ///
    /// Returns [`TransportError::Commit`] only if the offset list cannot be built
    /// or the request cannot be ENQUEUED -- never on a broker-side commit
    /// rejection (which is invisible to async commit by construction).
    pub fn commit_weak_async(&self, tokens: &[KafkaToken]) -> TransportResult<()> {
        if tokens.is_empty() {
            return Ok(());
        }
        let tpl = build_commit_tpl(tokens)?;
        self.receiving_client()?
            .commit(&tpl, CommitMode::Async)
            .map_err(|e| TransportError::Commit(e.to_string()))?;
        Ok(())
    }
}

/// Highest offset per `(topic, partition)` across `tokens`.
///
/// Kafka commit is CUMULATIVE -- "commit up to offset N" -- so per partition we
/// keep only the highest seen offset. The committed TPL then stores
/// `highest + 1` (the next offset to be read). Extracted as a free function so
/// the correctness-critical fold is unit-testable WITHOUT a live broker.
fn highest_offsets_per_partition(tokens: &[KafkaToken]) -> HashMap<(Arc<str>, i32), i64> {
    let mut partition_offsets: HashMap<(Arc<str>, i32), i64> =
        HashMap::with_capacity(tokens.len().min(1024));
    for token in tokens {
        let key = (Arc::clone(&token.topic), token.partition);
        partition_offsets
            .entry(key)
            .and_modify(|current| {
                if token.offset > *current {
                    *current = token.offset;
                }
            })
            .or_insert(token.offset);
    }
    partition_offsets
}

/// Build the commit [`TopicPartitionList`] from `tokens`: highest offset per
/// partition, stored as `highest + 1` (next-to-read). Shared by the observable
/// and weak-async commit paths.
fn build_commit_tpl(tokens: &[KafkaToken]) -> TransportResult<TopicPartitionList> {
    let mut tpl = TopicPartitionList::new();
    for ((topic, partition), offset) in highest_offsets_per_partition(tokens) {
        tpl.add_partition_offset(topic.as_ref(), partition, Offset::Offset(offset + 1))
            .map_err(|e| TransportError::Commit(format!("Failed to build TPL: {e}")))?;
    }
    Ok(tpl)
}

/// PURE byte-budget stop decision for the recv-arena drain loop.
///
/// Returns `true` when the governed poll should STOP draining because the
/// recv-arena has reached its byte budget:
///
/// - `max_bytes == None` -> never stop on bytes (the bare `recv` path is
///   record-bounded only);
/// - `span_count == 0` -> never stop (FLOOR one record: the arena must hold at
///   least one record before a byte cap can close the poll, so an oversized
///   record is still returned and the loop never stalls);
/// - otherwise stop once `arena_len >= max_bytes`.
///
/// Free-standing + side-effect-free so the correctness-critical stop condition
/// is unit-testable WITHOUT a live broker (the rest of the drain is a librdkafka
/// poll loop).
fn arena_byte_limit_reached(arena_len: usize, span_count: usize, max_bytes: Option<u64>) -> bool {
    match max_bytes {
        Some(cap) => span_count > 0 && arena_len as u64 >= cap,
        None => false,
    }
}

/// The largest byte cap the recv-arena is sized to up front. A cap above it,
/// such as `u64::MAX` for no limit, sizes the arena as `None` does.
const ARENA_HINT_CEILING: u64 = 1 << 30;

/// Bytes to reserve for the recv-arena before the first record is copied in.
///
/// A byte cap up to [`ARENA_HINT_CEILING`] sizes the up-front alloc to the cap
/// (plus a one-record cushion), so the governed arena is right-sized. With no
/// cap, or one above the ceiling, it is about 256 bytes per record (a typical
/// JSON event). The arena grows as needed either way, and one up-front alloc
/// beats many small ones. A gate's cap can lower the estimate and never raises
/// it, because records kept downstream keep the whole arena.
fn arena_hint(max_bytes: Option<u64>, gate_cap: Option<u64>, max_msgs: usize) -> usize {
    let capped = |cap: u64| {
        usize::try_from(cap)
            .unwrap_or(usize::MAX)
            .saturating_add(256)
    };
    let asked = match max_bytes {
        Some(cap) if cap <= ARENA_HINT_CEILING => capped(cap),
        _ => max_msgs
            .min(tuning::INITIAL_BATCH_CAPACITY)
            .saturating_mul(256),
    };
    gate_cap.map_or(asked, |cap| asked.min(capped(cap)))
}

/// One record's worth of OWNED metadata collected during a poll, plus the
/// byte range of its payload inside the recv-arena.
///
/// This carries NO borrowed data: the `BorrowedMessage` and the
/// `&[u8]` payload it lends are valid only until the next poll / until that
/// message drops, so every field here is owned (`Arc<str>`, `i64`, indices).
/// The payload itself has already been copied into the shared arena; `range`
/// is where. See `PollJob::run` for the poll-arm safety argument.
struct Span {
    /// Routing key (interned topic Arc), mirrors `Message::key`.
    key: Option<Arc<str>>,
    /// Commit token (topic/partition/offset), owned.
    token: KafkaToken,
    /// Transport timestamp in millis since epoch, if present.
    timestamp_ms: Option<i64>,
    /// Detected payload format (matches the legacy per-message default).
    format: PayloadFormat,
    /// Half-open byte range of this record's payload within the frozen arena.
    range: core::ops::Range<usize>,
    /// Ownership changes served before the poll that returned this record
    /// returned, which orders the record against a revoke in the same job.
    rebalances: u64,
    /// The Kafka headers, owned, within the caps of [`headers`].
    headers: Vec<crate::transport::Header>,
}

/// Rebuild a batch of `Message`s from a frozen recv-arena and its spans.
///
/// The arena is ONE `Bytes` holding every record's payload back-to-back. Each
/// span's `range` indexes into it. We build each `Message::payload` via
/// `arena.slice(range)` -- a refcount bump into the shared backing buffer, NOT
/// a per-record copy. So the whole batch shares ONE allocation and frees once
/// when the last record drops (the "whole batch shares one allocation"
/// contract).
///
/// This is a free function so the correctness-critical assembly is unit
/// testable WITHOUT a live Kafka broker.
fn build_batch_from_spans(arena: bytes::Bytes, spans: Vec<Span>) -> Vec<Message<KafkaToken>> {
    spans
        .into_iter()
        .map(|span| Message {
            key: span.key,
            // Zero-copy slice into the shared arena (refcount bump only).
            payload: arena.slice(span.range),
            token: span.token,
            timestamp_ms: span.timestamp_ms,
            format: span.format,
            headers: span.headers,
        })
        .collect()
}

/// Leave out every record read before a revoke of its partition in the same
/// poll job, and return how many.
///
/// Its partition's next owner reads it again from the committed offset, which
/// is below it, so leaving it out loses nothing. Handed out, a caller would
/// write a copy the next owner writes too, and take it under the lease the
/// partition has once the job ends, which is not the one it was read under.
/// Armed, its release would be a release for a partition this member no
/// longer holds, which, once the partition came back in the same job, would
/// commit past an offset the member released `Errored` before the revoke.
fn drop_read_before_revoke(
    spans: &mut Vec<Span>,
    revoked_at: &HashMap<(Arc<str>, i32), u64>,
) -> usize {
    if revoked_at.is_empty() {
        return 0;
    }
    let before = spans.len();
    spans.retain(|span| {
        revoked_at
            .get(&(Arc::clone(&span.token.topic), span.token.partition))
            .is_none_or(|&revoke| span.rebalances >= revoke)
    });
    let dropped = before - spans.len();
    if dropped > 0 {
        tracing::debug!(
            dropped,
            "kafka: records read before their partition was revoked are left for its next owner"
        );
    }
    dropped
}

/// Get or insert topic Arc into cache.
///
/// Inline helper for hot path - avoids method call overhead.
#[inline]
fn get_or_insert_topic(
    cache: &parking_lot::RwLock<HashMap<String, Arc<str>>>,
    topic: &str,
) -> Arc<str> {
    // Fast path: shared read lock, hit on the common case (topic seen before).
    if let Some(arc) = cache.read().get(topic) {
        return arc.clone();
    }
    // First sight: take the write lock and intern. A benign race (two callers
    // miss and both insert) just converges on equivalent Arcs -- harmless.
    let arc: Arc<str> = Arc::from(topic);
    cache.write().insert(topic.to_string(), arc.clone());
    arc
}

/// What one [`PollJob`] took off librdkafka's queue.
enum Polled {
    /// The first poll waited out its timeout with nothing queued.
    Empty,
    /// The job ended on a poll error before any record arrived: a failure no
    /// retry clears, an end of partition, or the last of a run of transient
    /// errors.
    Failed(KafkaError, classify::RecvFailure),
    /// At least one record, and what ended the drain early, if anything did.
    Records {
        arena: Vec<u8>,
        spans: Vec<Span>,
        stopped_by: Option<DrainStop>,
    },
}

/// A poll failure that ended the drain after at least one record.
enum DrainStop {
    /// A condition librdkafka recovers from. The next call backs off if it persists.
    Transient(KafkaError),
    /// A subscribed topic is missing while another delivers records.
    MissingTopic(KafkaError),
    /// A failure no retry clears, returned by the next call.
    Permanent(KafkaError, classify::RecvFailure),
}

/// One receive's polls, owning what they touch so they can run on tokio's
/// blocking pool: the first poll waits up to [`tuning::POLL_TIMEOUT_MS`] on an
/// empty queue, and every drain after it ends within [`tuning::MAX_DRAIN_MS`]
/// of the job's start.
struct PollJob {
    consumer: Arc<ConsumerClient>,
    topic_cache: Arc<parking_lot::RwLock<HashMap<String, Arc<str>>>>,
    max_msgs: usize,
    max_bytes: Option<u64>,
    /// Bytes to reserve for the recv-arena.
    arena_bytes: usize,
    /// Whether a record reached this consumer before the job started, which
    /// proves its credentials.
    received_before: bool,
    /// The caller's span. A pool thread has none of its own to record on.
    #[cfg(feature = "transport-trace")]
    span: tracing::Span,
}

impl PollJob {
    /// Take the first record, clearing any errors queued ahead of it, then
    /// drain what librdkafka already holds with zero-timeout polls.
    fn run(self) -> Polled {
        // --- recv-arena ----------------------------------------------------
        // Instead of `payload.to_vec()` per message (N copies + N heap allocs),
        // we copy every record's payload ONCE into a single growable arena and
        // collect OWNED span metadata. After the polls we freeze the arena to
        // one refcounted `Bytes` and slice it -- so the whole batch shares ONE
        // allocation. See `build_batch_from_spans` and the per-arm safety note.
        let span_cap = self.max_msgs.min(tuning::INITIAL_BATCH_CAPACITY);
        let drain_deadline =
            std::time::Instant::now() + Duration::from_millis(tuning::MAX_DRAIN_MS);

        // Phase 1: the first record, or the job's result when none arrives.
        let msg = match self.first_record(drain_deadline) {
            ControlFlow::Continue(msg) => msg,
            ControlFlow::Break(polled) => return polled,
        };

        // Extract W3C traceparent from Kafka headers (first message only,
        // to associate the batch span with the upstream trace)
        #[cfg(feature = "transport-trace")]
        if let Some(headers) = msg.headers() {
            use rdkafka::message::Headers;
            for idx in 0..headers.count() {
                if let Ok(Some(header)) = headers::header_at(headers, idx)
                    && header.key == super::propagation::TRACEPARENT_HEADER
                {
                    if let Some(value) = header.value
                        && let Ok(tp) = std::str::from_utf8(value)
                        && super::propagation::is_valid_traceparent(tp)
                    {
                        self.span.record("traceparent", tp);
                    }
                    break;
                }
            }
        }

        let mut spans: Vec<Span> = Vec::with_capacity(span_cap);
        let mut arena: Vec<u8> = Vec::with_capacity(self.arena_bytes);

        let topic: Arc<str> = get_or_insert_topic(&self.topic_cache, msg.topic());
        // SAFETY (lifetime, not unsafe): `msg.payload()` borrows librdkafka's
        // internal buffer and is valid ONLY while this `BorrowedMessage` lives
        // (until the next poll / its drop). We copy it OUT into the arena RIGHT
        // HERE -- this is the one unavoidable copy out of the borrowed buffer --
        // and drop `msg` before the next poll.
        let start = arena.len();
        arena.extend_from_slice(msg.payload().unwrap_or(&[]));
        let end = arena.len();
        spans.push(Span {
            key: Some(topic.clone()),
            token: KafkaToken::new(topic, msg.partition(), msg.offset()),
            timestamp_ms: msg.timestamp().to_millis(),
            format: PayloadFormat::Auto,
            range: start..end,
            rebalances: self.consumer.context().rebalances(),
            headers: headers::from_message(msg.headers()),
        });
        drop(msg);

        // A record has arrived, which proves the credentials.
        let ctx = classify::RecvContext {
            credentials_proven: true,
        };
        let mut stopped_by = None;

        // Phase 2: drain the queue with zero-timeout polls. librdkafka has
        // already fetched a batch from the network. We just drain it fast.
        //
        // BYTE-AWARE STOP: when `max_bytes` is set, stop
        // draining once the arena has reached the cap. Phase 1 already took one
        // record (the floor), so a single oversized record is always returned
        // and the loop never stalls. The arena is bounded to
        // `max_bytes + one record`. Without a cap (`None`) this check is skipped
        // and the drain is record-bounded exactly as before.
        while spans.len() < self.max_msgs {
            if std::time::Instant::now() >= drain_deadline {
                break;
            }
            if arena_byte_limit_reached(arena.len(), spans.len(), self.max_bytes) {
                // Arena hit the byte budget -- stop the governed poll here so the
                // whole-poll arena cannot dwarf the budget. Already drained >= 1
                // record (floor), so this never stalls.
                break;
            }

            match self.consumer.poll(Duration::ZERO) {
                Some(Ok(msg)) => {
                    let topic: Arc<str> = get_or_insert_topic(&self.topic_cache, msg.topic());
                    // Same lifetime contract as Phase 1: copy the borrowed
                    // payload into the arena HERE, extract owned metadata HERE,
                    // never let `msg`/`&[u8]` escape this arm.
                    let start = arena.len();
                    arena.extend_from_slice(msg.payload().unwrap_or(&[]));
                    let end = arena.len();
                    spans.push(Span {
                        key: Some(topic.clone()),
                        token: KafkaToken::new(topic, msg.partition(), msg.offset()),
                        timestamp_ms: msg.timestamp().to_millis(),
                        format: PayloadFormat::Auto,
                        range: start..end,
                        rebalances: self.consumer.context().rebalances(),
                        headers: headers::from_message(msg.headers()),
                    });
                }
                Some(Err(e)) => match classify::classify_recv_failure(&e, ctx) {
                    // Another assigned partition may still hold records.
                    classify::RecvFailure::EndOfPartition => {}
                    // A record proved the credentials, so no refusal is classified here.
                    classify::RecvFailure::Transient | classify::RecvFailure::Refused => {
                        stopped_by = Some(DrainStop::Transient(e));
                        break;
                    }
                    classify::RecvFailure::MissingTopic => {
                        stopped_by = Some(DrainStop::MissingTopic(e));
                        break;
                    }
                    class @ (classify::RecvFailure::Permanent
                    | classify::RecvFailure::Unclassified) => {
                        stopped_by = Some(DrainStop::Permanent(e, class));
                        break;
                    }
                },
                None => break,
            }
        }

        Polled::Records {
            arena,
            spans,
            stopped_by,
        }
    }

    /// Wait up to [`tuning::POLL_TIMEOUT_MS`] for the first record, or break
    /// with the job's result when none arrives.
    ///
    /// librdkafka keeps queueing error events while nothing polls, ahead of
    /// the rebalance events and records that follow. So a transient or
    /// missing-topic first error starts a drain that clears them, serving each
    /// rebalance on the way, until a record arrives, a failure no retry
    /// clears, or `drain_deadline` passes. A drain that ends with no record
    /// returns its last error, and the caller backs off once for the lot.
    /// One error per backoff falls behind a deleted topic's partitions, and
    /// the rebalance that revokes them is never served.
    fn first_record(
        &self,
        drain_deadline: std::time::Instant,
    ) -> ControlFlow<Polled, BorrowedMessage<'_>> {
        let mut last = match self
            .consumer
            .poll(Duration::from_millis(tuning::POLL_TIMEOUT_MS))
        {
            None => return ControlFlow::Break(Polled::Empty),
            Some(Ok(msg)) => return ControlFlow::Continue(msg),
            Some(Err(e)) => match self.classify_before_a_record(&e) {
                class if drains(class) => (e, class),
                class => return ControlFlow::Break(Polled::Failed(e, class)),
            },
        };

        let mut errors = 1_u32;
        let mut polls = 0_usize;
        let outcome = loop {
            let remaining = drain_deadline.saturating_duration_since(std::time::Instant::now());
            // librdkafka waits in whole milliseconds, so a shorter wait would spin.
            if remaining < Duration::from_millis(1) || polls == ERROR_DRAIN_MAX_POLLS {
                let (err, class) = last;
                break ControlFlow::Break(Polled::Failed(err, class));
            }
            polls += 1;
            // Not a zero-timeout poll: that returns None for a stats event it
            // consumed too, which would end the drain short of what follows.
            match self.consumer.poll(remaining) {
                // A rebalance or commit result served inside the poll, or the wait ran out.
                None => {}
                Some(Ok(msg)) => break ControlFlow::Continue(msg),
                Some(Err(e)) => match self.classify_before_a_record(&e) {
                    classify::RecvFailure::EndOfPartition => {}
                    class if drains(class) => {
                        errors = errors.saturating_add(1);
                        last = (e, class);
                    }
                    class => break ControlFlow::Break(Polled::Failed(e, class)),
                },
            }
        };
        if errors > 1 {
            tracing::debug!(errors, "kafka receive cleared queued poll errors");
        }
        outcome
    }

    /// Classify a poll error met before this job has a record in hand.
    fn classify_before_a_record(&self, err: &KafkaError) -> classify::RecvFailure {
        classify::classify_recv_failure(
            err,
            classify::RecvContext {
                credentials_proven: (self.received_before
                    || self.consumer.context().auth().is_proven())
                    && !self.consumer.context().auth().is_refused(),
            },
        )
    }
}

/// Whether a poll error met before a record keeps [`PollJob::first_record`]
/// draining the queue.
fn drains(class: classify::RecvFailure) -> bool {
    matches!(
        class,
        classify::RecvFailure::Transient
            | classify::RecvFailure::MissingTopic
            | classify::RecvFailure::Refused
    )
}

// --- Inbound gate actuator (governor feature) -------------------------------

/// A [`GateActuator`](crate::governor::GateActuator) that pauses/resumes a
/// shared Kafka consumer's ASSIGNED partitions.
///
/// Holds the transport's consumer slot (see [`KafkaTransport::gate_actuator`]),
/// so it acts on whichever client the transport runs now. On the rising edge it
/// reads the live assignment and pauses exactly those partitions. On the
/// falling edge it resumes them. Pausing the assignment (not unsubscribing)
/// keeps the member in the group, so no rebalance fires while held.
/// Pause/resume failures are logged but never panic -- the gate's edge
/// bookkeeping has already advanced, and a missed pause degrades to "kept
/// ingesting", never a deadlock.
#[cfg(feature = "governor")]
struct KafkaGateActuator {
    /// `None` for a transport that only sends: pause and resume do nothing.
    consumer: Option<SharedConsumer>,
}

#[cfg(feature = "governor")]
impl KafkaGateActuator {
    fn client(&self) -> Option<Arc<ConsumerClient>> {
        self.consumer
            .as_ref()
            .map(|slot| Arc::clone(&slot.load().client))
    }
}

#[cfg(feature = "governor")]
impl crate::governor::GateActuator for KafkaGateActuator {
    fn pause(&self) {
        let Some(consumer) = self.client() else {
            return;
        };
        match consumer.assignment() {
            Ok(tpl) => match consumer.pause(&tpl) {
                Ok(()) => consumer.context().set_paused(true),
                Err(e) => {
                    tracing::warn!(error = %e, "kafka gate: pause(assignment) failed");
                    gate_actuator_error("pause");
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, "kafka gate: assignment() failed on pause");
                gate_actuator_error("pause");
            }
        }
    }

    fn resume(&self) {
        let Some(consumer) = self.client() else {
            return;
        };
        match consumer.assignment() {
            Ok(tpl) => match consumer.resume(&tpl) {
                Ok(()) => consumer.context().set_paused(false),
                Err(e) => {
                    tracing::warn!(error = %e, "kafka gate: resume(assignment) failed");
                    gate_actuator_error("resume");
                }
            },
            Err(e) => {
                tracing::warn!(error = %e, "kafka gate: assignment() failed on resume");
                gate_actuator_error("resume");
            }
        }
    }
}

/// Least time between two asks for an assignment's log end.
const ASKED_END_FLOOR: Duration = Duration::from_secs(1);

/// Longest an ask for an assignment's log end waits on the broker.
const ASKED_END_TIMEOUT: Duration = Duration::from_secs(5);

/// Keeps the lag of an assignment librdkafka is not fetching moving.
///
/// librdkafka learns a partition's log end only from a fetch reply. It never
/// fetches a partition the gate has paused, nor one whose local queue is at
/// `queued.min.messages` (or a consumer queue at `queued.max.messages.kbytes`),
/// so the lag it reports stops rising however much is written. This asks the
/// broker for the ends instead, in one `ListOffsets` per leader, once per
/// statistics interval and no more often than [`ASKED_END_FLOOR`], with one
/// ask in flight at most.
struct AskedEnds {
    /// How often to ask, or `None` when statistics, and so lag, are off.
    every: Option<Duration>,
    /// When the last ask started.
    asked: parking_lot::Mutex<Option<std::time::Instant>>,
    in_flight: Arc<AtomicBool>,
}

impl AskedEnds {
    fn new(consumer_config: Option<&ClientConfig>) -> Self {
        let every = consumer_config
            .and_then(|c| c.get("statistics.interval.ms"))
            .and_then(|ms| ms.parse::<u64>().ok())
            .filter(|&ms| ms > 0)
            .map(|ms| Duration::from_millis(ms).max(ASKED_END_FLOOR));
        Self {
            every,
            asked: parking_lot::Mutex::new(None),
            in_flight: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Ask the broker for the assignment's ends on the blocking pool, when one
    /// is due. Called from every `recv`, which the run loop keeps making while
    /// the gate holds and while it works through a full local queue.
    fn refresh(&self, consumer: &Arc<ConsumerClient>) {
        let Some(every) = self.every else {
            return;
        };
        if !consumer.context().needs_asked_ends() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let now = std::time::Instant::now();
        {
            let mut asked = self.asked.lock();
            if asked.is_some_and(|at| now.saturating_duration_since(at) < every)
                || self.in_flight.swap(true, Ordering::AcqRel)
            {
                return;
            }
            *asked = Some(now);
        }
        let consumer = Arc::clone(consumer);
        let in_flight = Arc::clone(&self.in_flight);
        runtime.spawn_blocking(move || {
            if let Some(ends) = assignment_ends(&consumer) {
                consumer.context().set_asked_ends(ends);
            }
            in_flight.store(false, Ordering::Release);
        });
    }
}

/// The log end of every partition assigned to `consumer`, from the broker.
fn assignment_ends(consumer: &BaseConsumer<StatsContext>) -> Option<HashMap<(String, i32), i64>> {
    let mut assignment = consumer.assignment().ok()?;
    if assignment.count() == 0 {
        return Some(HashMap::new());
    }
    // A ListOffsets for timestamp -1 answers with the end, as the watermark query does.
    assignment.set_all_offsets(Offset::End).ok()?;
    let found = match consumer.offsets_for_times(assignment, ASKED_END_TIMEOUT) {
        Ok(found) => found,
        Err(e) => {
            tracing::debug!(error = %e, "kafka: asking the broker for an assignment's end failed");
            return None;
        }
    };
    Some(
        found
            .elements()
            .iter()
            .filter(|e| e.error().is_ok())
            .filter_map(|e| match e.offset() {
                Offset::Offset(end) => Some(((e.topic().to_string(), e.partition()), end)),
                _ => None,
            })
            .collect(),
    )
}

/// Count a kafka gate pause/resume failure. A sustained failure silently
/// disables the governor's brake for the Kafka source, so it must be visible
/// (not just a log line) -- alert on a non-zero rate.
#[cfg(feature = "governor")]
fn gate_actuator_error(op: &'static str) {
    #[cfg(feature = "metrics")]
    ::metrics::counter!("self_regulation_kafka_gate_errors_total", "op" => op).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = op;
}

// --- kafka_partition_limited diagnostic -------------------------------------

/// PURE decision for the `kafka_partition_limited` diagnostic.
///
/// A consumer group is "partition limited" when it has at least as many member
/// consumers as the topic has partitions AND there is still backlog: extra
/// members sit idle (Kafka assigns at most one consumer per partition) yet lag
/// persists, so adding consumers cannot help -- the topic needs more
/// partitions. This is a DIAGNOSTIC only: it never mutates topology.
///
/// Truth table:
/// - `members >= partitions && lag > 0` -> `true`  (over-provisioned + backlog)
/// - `members <  partitions`            -> `false` (headroom to scale out)
/// - `lag == 0`                         -> `false` (no backlog, not limited)
/// - `partitions == 0`                  -> `false` (no topic info / not limited)
///
/// Kept free-standing and side-effect-free so it is unit-testable without a
/// live broker.
#[cfg(feature = "governor")]
#[must_use]
pub fn partition_limited(members: usize, partitions: usize, lag: u64) -> bool {
    partitions > 0 && members >= partitions && lag > 0
}

/// Time-windowed dedup latch for the `kafka_partition_limited` warning.
///
/// The kafka `SuppressionRule` in this crate is a topic-suffix suppressor
/// (auto-discovery), NOT a rate-limiter -- so the once-per-window dedup is a
/// small purpose-built latch here. [`should_warn_at`](Self::should_warn_at)
/// returns `true` at most once per `cooldown`, so a persistently partition-limited
/// consumer logs once per window rather than every recv.
#[cfg(feature = "governor")]
struct PartitionLimitedDiagnostic {
    last_warn: parking_lot::Mutex<Option<std::time::Instant>>,
    cooldown: Duration,
}

#[cfg(feature = "governor")]
impl Default for PartitionLimitedDiagnostic {
    fn default() -> Self {
        Self {
            last_warn: parking_lot::Mutex::new(None),
            // 5 minutes: long enough to avoid spam, short enough to re-surface
            // a persistent condition in logs/alerts.
            cooldown: Duration::from_mins(5),
        }
    }
}

#[cfg(feature = "governor")]
impl PartitionLimitedDiagnostic {
    /// Whether to emit the warning now, given the current monotonic time.
    ///
    /// Returns `true` on the first call and then at most once per `cooldown`.
    /// `now` is injected so the dedup window is unit-testable without sleeping.
    fn should_warn_at(&self, now: std::time::Instant) -> bool {
        let mut last = self.last_warn.lock();
        match *last {
            Some(prev) if now.duration_since(prev) < self.cooldown => false,
            _ => {
                *last = Some(now);
                true
            }
        }
    }
}

impl std::fmt::Debug for KafkaTransport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaTransport")
            .field("subscribed_topics", &*self.subscribed_topics.read())
            .field("closed", &self.closed.load(Ordering::Relaxed))
            .field("healthy", &self.healthy.load(Ordering::Relaxed))
            .field("topic_refresh_active", &self.topic_refresh.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The refusal `KafkaTransport::new` returned, `None` when it built.
    fn transport_refusal(config: &KafkaConfig) -> Option<String> {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a current-thread runtime")
            .block_on(async { client_gate::config_refusal(KafkaTransport::new(config).await) })
    }

    /// A record's time is the produce record's timestamp, except where a
    /// broker would refuse it.
    #[test]
    fn a_produce_record_takes_the_record_time() {
        // (case, timestamp_ms, produce record timestamp)
        let cases: [(&str, Option<i64>, Option<i64>); 4] = [
            ("set", Some(1_791_756_855_003), Some(1_791_756_855_003)),
            ("the epoch", Some(0), Some(0)),
            ("unset", None, None),
            ("before the epoch", Some(-5), None),
        ];
        for (case, timestamp_ms, want) in cases {
            let record = produce_record("topic", b"x", None, None, timestamp_ms);
            assert_eq!(record.timestamp, want, "{case}");
        }
    }

    /// A produce record keeps the message key it is given, and has none by default.
    #[test]
    fn a_produce_record_takes_the_message_key() {
        let keyed = produce_record("topic", b"x", Some(b"snap-7"), None, None);
        assert_eq!(keyed.key, Some(&b"snap-7"[..]));
        let unkeyed = produce_record("topic", b"x", None, None, None);
        assert_eq!(unkeyed.key, None);
    }

    #[test]
    fn the_transport_refuses_what_every_client_constructor_refuses() {
        client_gate::assert_refuses_as_the_transport_does(transport_refusal);
    }

    #[test]
    fn the_transport_builds_on_a_verified_config_under_production() {
        client_gate::assert_builds_under_production(transport_refusal);
    }

    /// A direction the transport does not serve builds no client: no broker
    /// connection, no group coordinator lookup. Topics on a config with no
    /// consumer name where it sends, so nothing subscribes. Broker-free:
    /// construction connects lazily and nothing is polled.
    #[tokio::test]
    async fn each_constructor_builds_only_the_clients_its_directions_use() {
        const NEW: u8 = 0;
        const RECEIVER: u8 = 1;
        const SENDER: u8 = 2;
        // (case, constructor, group, consumer built, producer built)
        let cases = [
            ("new with a group", NEW, "consumer-a", true, true),
            ("new without a group", NEW, "", false, true),
            ("receiver", RECEIVER, "consumer-a", true, false),
            ("sender with a group", SENDER, "consumer-a", false, true),
            ("sender without a group", SENDER, "", false, true),
        ];
        for (name, constructor, group, reads, produces) in cases {
            let config = KafkaConfig {
                brokers: vec!["127.0.0.1:1".to_string()],
                group: group.to_string(),
                topics: vec!["syslog_load".to_string()],
                ..Default::default()
            };
            let transport = match constructor {
                NEW => KafkaTransport::new(&config).await,
                RECEIVER => KafkaTransport::receiver(&config).await,
                _ => KafkaTransport::sender(&config).await,
            }
            .unwrap_or_else(|e| panic!("{name}: builds broker-free: {e}"));
            assert_eq!(transport.client().is_some(), reads, "{name}: consumer");
            assert_eq!(transport.producer.is_some(), produces, "{name}: producer");
            assert_eq!(
                transport.subscribed_topics.read().is_empty(),
                !reads,
                "{name}: subscription"
            );
        }
    }

    /// A receive always takes its first record, so a poll cap of 0 would act as
    /// 1. A transport that reads refuses it, and one that only sends has no
    /// receive for it to cap and builds.
    #[tokio::test]
    async fn a_poll_cap_of_zero_fails_a_receiver_and_spares_a_sender() {
        let mut config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "consumer-a".to_string(),
            topics: vec!["syslog_load".to_string()],
            ..Default::default()
        };
        config.sizing.consumer.max_poll_records = Some(0);

        for (name, built) in [
            ("receiver", KafkaTransport::receiver(&config).await),
            ("new with a group", KafkaTransport::new(&config).await),
        ] {
            assert!(
                matches!(built, Err(TransportError::Config(ref m)) if m.contains("max_poll_records")),
                "{name}: {:?}",
                built.err()
            );
        }
        let sender = KafkaTransport::sender(&config).await;
        assert!(sender.is_ok(), "sender: {:?}", sender.err());

        config.sizing.consumer.max_poll_records = Some(1);
        let receiver = KafkaTransport::receiver(&config).await;
        assert!(receiver.is_ok(), "a cap of 1: {:?}", receiver.err());
    }

    /// Each direction a transport was built without refuses its calls as a
    /// config error, which stops the app rather than retrying.
    #[tokio::test]
    async fn a_missing_direction_refuses_as_config() {
        let config = |group: &str| KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: group.to_string(),
            ..Default::default()
        };
        let refused = KafkaTransport::receiver(&config("")).await;
        std::assert_matches!(refused, Err(TransportError::Config(ref m)) if m.contains("`group`"),
            "a receiver without a group: {refused:?}");

        let sender = KafkaTransport::sender(&config("consumer-a"))
            .await
            .expect("a sender builds broker-free");
        let recv = sender.recv(10).await;
        assert!(
            matches!(recv, Err(TransportError::Config(ref m)) if m.contains("only sends")),
            "recv on a sender: {:?}",
            recv.err()
        );
        let commit = sender.commit_weak_async(&[KafkaToken::new(Arc::from("t"), 0, 1)]);
        std::assert_matches!(commit, Err(TransportError::Config(_)), "{commit:?}");
        assert_eq!(sender.total_position_lag(), 0);

        let receiver = KafkaTransport::receiver(&config("consumer-a"))
            .await
            .expect("a receiver builds broker-free");
        let records = [batch_record(b"{}")];
        for (name, result) in [
            (
                "send",
                receiver.send("t", bytes::Bytes::from_static(b"{}")).await,
            ),
            ("send_batch", receiver.send_batch(&records).await),
        ] {
            std::assert_matches!(result, SendResult::Fatal(TransportError::Config(ref m)) if m.contains("only receives"),
                "{name} on a receiver: {result:?}");
        }
    }

    /// The control for the test above: the same topics with a group set DO
    /// subscribe, so the empty result there is the group check, not a broken
    /// constructor.
    #[tokio::test]
    async fn consumer_transport_subscribes_to_its_topics() {
        let consumer = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "consumer-a".to_string(),
            topics: vec!["syslog_load".to_string()],
            ..Default::default()
        };
        let transport = KafkaTransport::new(&consumer)
            .await
            .expect("a consumer transport constructs broker-free");
        let subscription = transport
            .consumer()
            .subscription()
            .expect("librdkafka reports the subscription");
        let topics: Vec<String> = subscription
            .elements()
            .iter()
            .map(|e| e.topic().to_string())
            .collect();
        assert_eq!(topics, vec!["syslog_load".to_string()]);
    }

    /// A key librdkafka does not know, a value it refuses or a combination it
    /// rejects fails the build as `Config`, which is fatal, so the app stops
    /// rather than retrying a config no retry fixes. Broker-free.
    #[tokio::test]
    async fn a_config_librdkafka_refuses_fails_the_build_as_config() {
        let base = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-refused".to_string(),
            topics: vec!["events".to_string()],
            ..Default::default()
        };
        // Only the producer reads `sizing.producer_librdkafka`, so the consumer
        // builds first and the producer is the client that fails.
        let producer_only = |key: &str, value: &str| {
            let mut config = base.clone();
            config
                .sizing
                .producer_librdkafka
                .insert(key.to_string(), value.to_string());
            config
        };
        let mut idempotent_acks_one = producer_only("enable.idempotence", "true");
        idempotent_acks_one
            .sizing
            .producer_librdkafka
            .insert("acks".to_string(), "1".to_string());
        let cases = [
            (
                base.clone().with_override("no.such.property", "1"),
                "consumer",
                "no.such.property",
            ),
            (
                base.clone().with_override("fetch.wait.max.ms", "soon"),
                "consumer",
                "fetch.wait.max.ms",
            ),
            (
                producer_only("no.such.property", "1"),
                "producer",
                "no.such.property",
            ),
            (producer_only("linger.ms", "soon"), "producer", "linger.ms"),
            // librdkafka accepts each key alone and rd_kafka_new refuses the pair.
            (idempotent_acks_one, "producer", "acks"),
        ];
        for (config, client, key) in cases {
            match KafkaTransport::new(&config).await {
                Err(error @ TransportError::Config(_)) => {
                    let why = error.to_string();
                    assert!(error.is_fatal(), "{why}");
                    assert!(why.contains(client), "{why} does not name the {client}");
                    assert!(why.contains(key), "{why} does not name {key}");
                }
                Err(other) => panic!("{key} on the {client} failed as {other}, not as config"),
                Ok(_) => panic!("built a transport with {key} on the {client}"),
            }
        }
    }

    /// An unknown key is named, and its value, which may be a credential, is not.
    #[tokio::test]
    async fn a_refused_property_never_carries_its_value() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..Default::default()
        }
        .with_override("sasl.passwrd", "hunter2-not-logged");
        let Err(error) = KafkaTransport::new(&config).await else {
            panic!("built a transport with an unknown key");
        };
        let why = error.to_string();
        assert!(why.contains("sasl.passwrd"), "{why}");
        assert!(!why.contains("hunter2-not-logged"), "{why}");
    }

    /// librdkafka quotes a value it refuses for some property types, whole or
    /// one comma-separated token of it, and its 512-byte error buffer can cut a
    /// long one short. None of it reaches any client's error, in `Display` or
    /// `Debug`, while the key and librdkafka's reason do.
    #[tokio::test]
    async fn a_value_librdkafka_quotes_never_reaches_the_error() {
        let long = format!("hunter2-long-{}", "x".repeat(600));
        let cases = [
            // S2F, which echoes the token it refused.
            ("debug", "hunter2-s2f", "hunter2-s2f", "Invalid value"),
            (
                "debug",
                "broker,hunter2-csv",
                "hunter2-csv",
                "Invalid value",
            ),
            (
                "builtin.features",
                "hunter2-s2f",
                "hunter2-s2f",
                "Invalid value",
            ),
            // S2I.
            (
                "compression.type",
                "hunter2-s2i",
                "hunter2-s2i",
                "Invalid value",
            ),
            (
                "security.protocol",
                "hunter2-s2i",
                "hunter2-s2i",
                "Invalid value",
            ),
            (
                "ssl.endpoint.identification.algorithm",
                "hunter2-s2i",
                "hunter2-s2i",
                "Invalid value",
            ),
            // Validated strings, which echo the whole value.
            (
                "sasl.mechanism",
                "SCRAM-SHA-512 hunter2-multi",
                "hunter2-multi",
                "Invalid value",
            ),
            (
                "sasl.mechanisms",
                "SCRAM-SHA-512,hunter2-csv",
                "hunter2-csv",
                "Invalid value",
            ),
            (
                "partitioner",
                "hunter2-part",
                "hunter2-part",
                "Invalid value",
            ),
            // Past the error buffer, which keeps only the start of the value.
            ("debug", long.as_str(), &long[..40], "Invalid value"),
        ];
        let mut faults = Vec::new();
        for (key, value, planted, reason) in cases {
            let mut config = KafkaConfig {
                brokers: vec!["127.0.0.1:1".to_string()],
                group: "scalo-quoted".to_string(),
                topics: vec!["events".to_string()],
                ..Default::default()
            }
            .with_override(key, value);
            // A mechanism needs a SASL protocol to pass validate and reach librdkafka.
            if key.starts_with("sasl.mechanism") {
                config.security_protocol = "sasl_plaintext".to_string();
            }
            let errors = [
                ("transport", KafkaTransport::new(&config).await.err()),
                (
                    "producer",
                    KafkaProducer::new(&config, ProducerProfile::HighThroughput).err(),
                ),
                ("admin", KafkaAdmin::new(&config).err()),
            ];
            for (client, error) in errors {
                let error = error.unwrap_or_else(|| panic!("the {client} built with {key}"));
                let shown = format!("{error} {error:?}");
                let fault = if !matches!(error, TransportError::Config(_)) {
                    "not Config"
                } else if shown.contains(planted) {
                    "leaked the value"
                } else if !shown.contains(key) {
                    "lost the key"
                } else if !shown.contains(reason) {
                    "lost librdkafka's reason"
                } else if !shown.contains("<redacted>") {
                    "no redaction marker"
                } else {
                    continue;
                };
                faults.push(format!("{client} / {key}: {fault}: {shown}"));
            }
        }
        assert!(faults.is_empty(), "{faults:#?}");
    }

    /// The value goes whole, token by token and when cut short, mid-character
    /// included, and one marker stands for each run it covers.
    #[test]
    fn redact_value_covers_every_form_librdkafka_quotes() {
        let reason = "for configuration property \"debug\"";
        for (text, value, want) in [
            (
                format!("Invalid value \"s3cret\" {reason}"),
                "s3cret",
                format!("Invalid value \"<redacted>\" {reason}"),
            ),
            (
                format!("Invalid value \"s3cret\" {reason}"),
                "broker, s3cret",
                format!("Invalid value \"<redacted>\" {reason}"),
            ),
            (
                "Invalid value for configuration property \"sasl.mechanisms\": SCRAM s3cret"
                    .to_string(),
                "SCRAM s3cret",
                "Invalid value for configuration property \"sasl.mechanisms\": <redacted>"
                    .to_string(),
            ),
            (
                "Invalid value \"s3cr".to_string(),
                "s3cret-cut-short",
                "Invalid value \"<redacted>".to_string(),
            ),
            (
                "Invalid value \"s3cr\u{FFFD}".to_string(),
                "s3cr\u{e9}t",
                "Invalid value \"<redacted>".to_string(),
            ),
            (
                format!("Invalid value \"x\" {reason}"),
                " , ",
                format!("Invalid value \"x\" {reason}"),
            ),
        ] {
            assert_eq!(redact_value(&text, value), want, "{value:?}");
        }
    }

    /// Only a failure to start the client's threads stays `Connection`: those
    /// are the `rd_kafka_new` failures a retry can outlast. A refused group
    /// list names OpenSSL 3.5.
    #[test]
    fn a_thread_start_failure_stays_a_connection_error() {
        for reason in [
            "Failed to create thread: Resource temporarily unavailable (11)",
            "Failed to create background thread: Resource temporarily unavailable",
            "Timed out waiting for 2 background thread(s) to initialize",
        ] {
            let error = client_build_error("producer", &KafkaError::ClientCreation(reason.into()));
            std::assert_matches!(
                error,
                TransportError::Connection(_),
                "{reason} became {error}"
            );
        }
        let error = client_build_error(
            "consumer",
            &KafkaError::ClientCreation("`acks` must be set to `all`".into()),
        );
        std::assert_matches!(error, TransportError::Config(_), "{error}");
        let error = client_build_error("consumer", &KafkaError::Global(RDKafkaErrorCode::Fail));
        std::assert_matches!(error, TransportError::Connection(_), "{error}");
        let error = client_build_error(
            "producer",
            &KafkaError::ClientCreation(
                "ssl.curves.list failed: error:0A080106:SSL routines::passed invalid argument: \
                 group 'MLKEM1024' cannot be set"
                    .into(),
            ),
        );
        assert!(
            error
                .to_string()
                .ends_with("need librdkafka built on OpenSSL 3.5 or later"),
            "{error}"
        );
    }

    /// Pinned topics are subscribed to even when the first listing fails, sorted
    /// as a listing is, so one that adds none is no change.
    #[tokio::test]
    async fn auto_discovery_keeps_its_pins_when_no_broker_answers() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "pins".to_string(),
            auto_discover: true,
            topic_refresh_secs: 60,
            topic_pins: ["orders", "audit", "orders"].map(String::from).to_vec(),
            ..Default::default()
        };
        let transport = KafkaTransport::receiver(&config).await.expect("receiver");
        assert_eq!(*transport.subscribed_topics.read(), ["audit", "orders"]);
    }

    /// With no refresh loop to recover, auto-discovery that cannot reach the
    /// broker still fails construction.
    #[tokio::test]
    async fn auto_discovery_with_no_refresh_fails_when_no_broker_answers() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "no-refresh".to_string(),
            auto_discover: true,
            topic_refresh_secs: 0,
            ..Default::default()
        };
        match KafkaTransport::new(&config).await {
            Err(TransportError::Admin(detail)) => assert!(
                detail.contains("Failed to fetch metadata"),
                "not the metadata failure: {detail}"
            ),
            other => panic!("expected the metadata failure, got {other:?}"),
        }
    }

    /// The transport's producer reports statistics, which feed its metrics:
    /// 5 s unless a profile or override sets an interval.
    #[test]
    fn the_transport_producer_reports_statistics() {
        let sender = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            ..Default::default()
        };
        let cases = [
            ("no layer", sender.clone(), "5000"),
            (
                "dev-test profile",
                sender.clone().with_profile(KafkaProfile::DevTest),
                "5000",
            ),
            (
                "override",
                sender.with_override("statistics.interval.ms", "1000"),
                "1000",
            ),
        ];
        for (name, config, interval) in &cases {
            assert_eq!(
                transport_producer_config(config)
                    .unwrap()
                    .get("statistics.interval.ms"),
                Some(*interval),
                "{name}"
            );
        }
    }

    /// The consumer's context counts lag to the end its own config lets it
    /// read to. Broker-free: the consumer is never polled, and statistics are
    /// off so librdkafka sends none of its own.
    #[test]
    fn the_consumer_context_counts_lag_to_the_end_its_isolation_level_reads_to() {
        use rdkafka::client::ClientContext;
        use rdkafka::statistics::{Partition, Statistics, Topic};

        // Read to 0 while a transaction open upstream holds the last stable offset at 6.
        let partition = Partition {
            partition: 0,
            app_offset: 0,
            committed_offset: -1001,
            hi_offset: 10,
            ls_offset: 6,
            consumer_lag: -1,
            ..Default::default()
        };
        let topic = Topic {
            topic: "events".to_string(),
            partitions: HashMap::from([(0, partition)]),
            ..Default::default()
        };
        let stats = Statistics {
            topics: HashMap::from([("events".to_string(), topic)]),
            ..Default::default()
        };
        let lag_under = |config: &KafkaConfig| {
            let built = consumer_client_config(config, ConsumerProtocol::Classic).unwrap();
            let consumer =
                create_consumer(&built, &Arc::default(), 0).expect("a consumer builds broker-free");
            consumer.context().stats(stats.clone());
            consumer.context().total_position_lag()
        };
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-isolation".to_string(),
            ..Default::default()
        }
        .with_override("statistics.interval.ms", "0");

        assert_eq!(lag_under(&config), 6, "read_committed by default: 6 less 0");
        let uncommitted = config.with_override("isolation.level", "read_uncommitted");
        assert_eq!(lag_under(&uncommitted), 10, "read_uncommitted: 10 less 0");
    }

    /// A consumer whose only broker refuses connections keeps getting empty
    /// batches: librdkafka's transport errors are absorbed, never returned.
    /// Broker-free: port 1 on loopback refuses every connect.
    #[tokio::test]
    async fn an_unreachable_broker_never_fails_recv() {
        let consumer = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-unreachable".to_string(),
            topics: vec!["events".to_string()],
            ..Default::default()
        };
        let transport = KafkaTransport::new(&consumer)
            .await
            .expect("a consumer transport constructs broker-free");

        let window = Duration::from_secs(3);
        let started = std::time::Instant::now();
        let mut calls = 0_u32;
        while started.elapsed() < window {
            let batch = transport
                .recv(100)
                .await
                .expect("an unreachable broker must not end the consumer");
            assert_eq!(
                batch.records,
                [] as [crate::transport::work_batch::Record; 0]
            );
            calls += 1;
        }
        assert!(
            transport.recv_state.failures() > 0,
            "librdkafka surfaced no transport error, so the transient path went untested"
        );
        // Each call blocks in the poll or the backoff, so the loop cannot spin.
        assert!(
            calls < 200,
            "{calls} recv calls in {window:?} -- the failing poll is spinning"
        );
    }

    /// A task looping on `recv` hands its thread back between polls, so a timer
    /// beside it still fires. The broker here accepts the connection and never
    /// answers, so for librdkafka's 10 s API-version timeout every poll comes
    /// back empty with no error: a `recv` that never pends keeps the
    /// current-thread runtime to itself and the timer never fires.
    #[test]
    fn an_idle_recv_loop_leaves_the_runtime_free() {
        let broker = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a silent broker");
        let address = broker.local_addr().expect("silent broker address");
        std::thread::spawn(move || {
            // Held open without a byte, so librdkafka waits instead of failing.
            let mut held = Vec::new();
            for stream in broker.incoming() {
                held.push(stream);
            }
        });

        let (fired_tx, fired_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("current-thread runtime");
            runtime.block_on(async move {
                let transport = KafkaTransport::new(&KafkaConfig {
                    brokers: vec![address.to_string()],
                    group: "scalo-idle-loop".to_string(),
                    topics: vec!["events".to_string()],
                    ..Default::default()
                })
                .await
                .expect("a consumer transport constructs against a silent broker");
                let stop = tokio_util::sync::CancellationToken::new();
                let stop_loop = stop.clone();
                let looping = tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            biased;
                            () = stop_loop.cancelled() => break,
                            batch = transport.recv(100) => {
                                let batch = batch.expect("an idle consumer's recv is Ok");
                                assert_eq!(batch.records, [] as [crate::transport::work_batch::Record; 0]);
                            }
                        }
                    }
                });
                let started = std::time::Instant::now();
                tokio::time::sleep(Duration::from_millis(100)).await;
                let _ = fired_tx.send(started.elapsed());
                stop.cancel();
                looping.await.expect("recv loop");
            });
        });

        let fired = fired_rx.recv_timeout(Duration::from_secs(3));
        assert!(
            fired.is_ok(),
            "a 100 ms timer beside the recv loop did not fire within 3 s -- the loop is \
             holding the runtime"
        );
    }

    /// Errors librdkafka queued while nothing polled are cleared by ONE
    /// receive, so whatever is queued behind them -- a rebalance, a record --
    /// is reached without a backoff per stale error.
    ///
    /// Broker-free, and no error can be queued after the backlog: the
    /// consumer's only broker is a local peer that resets its first two
    /// connections and holds the third open without a byte. Each reset queues
    /// all-brokers-down, plus a transport error where librdkafka reports the
    /// reset as a receive failure, so the backlog holds at least two errors.
    /// The broker thread queues them before it opens the third connection, so
    /// its arrival proves the backlog complete, and with the setup and request
    /// timeouts past the end of the test, nothing fails after it.
    #[tokio::test]
    async fn queued_errors_clear_in_one_receive() {
        use tokio::io::AsyncReadExt as _;

        let peer = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a peer broker");
        let peer_address = peer.local_addr().expect("peer broker address");
        let (backlog_tx, backlog_rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            for _ in 0..2 {
                let (mut reset, _) = peer.accept().await.expect("a connection to reset");
                // Reset only once the request is in, so the client is reading when it lands.
                let mut request_size = [0_u8; 4];
                reset
                    .read_exact(&mut request_size)
                    .await
                    .expect("the client's first request");
                reset.set_zero_linger().expect("reset on close");
            }
            let (held, _) = peer.accept().await.expect("a connection to hold");
            let _ = backlog_tx.send(());
            let mut held = vec![held];
            while let Ok((stream, _)) = peer.accept().await {
                held.push(stream);
            }
        });
        let mut config = KafkaConfig {
            brokers: vec![peer_address.to_string()],
            group: "scalo-error-backlog".to_string(),
            topics: vec!["events".to_string()],
            ..Default::default()
        }
        .with_overrides(&[
            // Off, so the first poll's 50 ms is not spent on queued stats events.
            ("statistics.interval.ms", "0"),
            ("socket.connection.setup.timeout.ms", "60000"),
            ("api.version.request.timeout.ms", "60000"),
        ]);
        // The transport's producer dials elsewhere, so every connection the peer sees is the consumer's.
        config
            .sizing
            .producer_librdkafka
            .insert("bootstrap.servers".to_string(), "127.0.0.1:1".to_string());
        let transport = KafkaTransport::new(&config)
            .await
            .expect("a consumer transport constructs broker-free");
        // A liveness bound only: the consumer reconnects within a second or two.
        tokio::time::timeout(Duration::from_secs(30), backlog_rx)
            .await
            .expect("the consumer reconnects to the peer")
            .expect("the peer task reports the held connection");

        let batch = transport
            .recv(100)
            .await
            .expect("a transient backlog must not fail recv");
        assert_eq!(
            batch.records,
            [] as [crate::transport::work_batch::Record; 0]
        );
        assert_eq!(
            transport.recv_state.failures(),
            1,
            "one receive backs off once, however many errors it cleared"
        );

        let consumer = transport.consumer();
        let left =
            tokio::task::spawn_blocking(move || match consumer.poll(Duration::from_millis(300)) {
                Some(Err(e)) => Some(e.to_string()),
                _ => None,
            })
            .await
            .expect("check poll");
        assert_eq!(
            left, None,
            "an error queued before the receive was still queued after it"
        );
    }

    // =========================================================================
    // Consumer group protocol (KIP-848)
    // =========================================================================

    /// librdkafka rejects the whole client if a classic-only property was set
    /// alongside `group.protocol=consumer`, so the built config must carry
    /// none of them -- including any an operator put there by hand.
    #[test]
    fn consumer_protocol_config_drops_every_classic_only_key() {
        let config = KafkaConfig {
            group: "loader".to_string(),
            topics: vec!["events".to_string()],
            librdkafka_overrides: HashMap::from([(
                "partition.assignment.strategy".to_string(),
                "range".to_string(),
            )]),
            ..Default::default()
        };
        let built = consumer_client_config(&config, ConsumerProtocol::Consumer).unwrap();
        assert_eq!(built.get("group.protocol"), Some("consumer"));
        for key in CLASSIC_ONLY_CONSUMER_KEYS {
            assert_eq!(
                built.get(key),
                None,
                "{key} alongside group.protocol=consumer fails client creation"
            );
        }
        // The rest of the surface is untouched.
        assert_eq!(built.get("group.id"), Some("loader"));
        assert_eq!(built.get("enable.auto.commit"), Some("false"));
        assert!(built.get("max.poll.interval.ms").is_some());
    }

    /// Under classic the same properties are exactly what the protocol runs
    /// on, so nothing is stripped.
    #[test]
    fn classic_protocol_config_keeps_the_classic_keys() {
        let config = KafkaConfig {
            group: "loader".to_string(),
            ..Default::default()
        };
        let built = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
        assert_eq!(built.get("group.protocol"), Some("classic"));
        assert_eq!(
            built.get("session.timeout.ms"),
            Some(config.session_timeout_ms.to_string().as_str())
        );
        assert_eq!(
            built.get("heartbeat.interval.ms"),
            Some(config.heartbeat_interval_ms.to_string().as_str())
        );
        assert_eq!(
            built.get("partition.assignment.strategy"),
            Some("cooperative-sticky")
        );
    }

    /// The broker refusing KIP-848 -- `GroupIdNotFound` or `Unknown` from a
    /// group left on classic, or an unsupported version, feature or assignor --
    /// rebuilds the consumer as classic, a fenced member stops, and any other
    /// fatal rebuilds with the protocol it had.
    #[test]
    fn a_fatal_code_picks_rebuild_or_stop() {
        for code in PROTOCOL_MISMATCH_CODES {
            assert_eq!(
                action_after_fatal(ConsumerProtocol::Consumer, *code),
                FatalAction::Rebuild(ConsumerProtocol::Classic),
                "{code:?} is the broker refusing KIP-848"
            );
        }
        assert!(PROTOCOL_MISMATCH_CODES.contains(&RDKafkaErrorCode::GroupIdNotFound));
        for protocol in [ConsumerProtocol::Consumer, ConsumerProtocol::Classic] {
            assert_eq!(
                action_after_fatal(protocol, RDKafkaErrorCode::Fatal),
                FatalAction::Rebuild(protocol)
            );
            for code in [RDKafkaErrorCode::FencedInstanceId, RDKafkaErrorCode::Fenced] {
                assert_eq!(
                    action_after_fatal(protocol, code),
                    FatalAction::Stop,
                    "{code:?}: a rebuild would fence the newer member back"
                );
            }
        }
    }

    /// A broker-free consumer transport for `group`: port 1 on loopback
    /// refuses every connect, and every receive comes back empty.
    async fn broker_free(group: &str, protocol: ConsumerProtocol) -> KafkaTransport {
        KafkaTransport::new(&KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: group.to_string(),
            topics: vec!["events".to_string()],
            consumer_protocol: protocol,
            ..Default::default()
        })
        .await
        .expect("a consumer transport constructs broker-free")
    }

    /// A fenced static member keeps its dead client, returns the error and
    /// fails readiness, every time it is asked.
    #[tokio::test]
    async fn a_fenced_member_is_stopped_not_rebuilt() {
        let transport = broker_free("scalo-fenced", ConsumerProtocol::Classic).await;
        let before = transport.consumer();
        for _ in 0..2 {
            let result = transport
                .replace_fatal_consumer(RDKafkaErrorCode::FencedInstanceId, "fenced")
                .await;
            assert!(
                matches!(&result, Err(TransportError::Recv(detail)) if detail.contains("fenced")),
                "a fenced member returns the error, got {:?}",
                result.map(|batch| batch.records.len())
            );
        }
        assert!(!transport.is_healthy(), "a fenced member fails readiness");
        assert!(
            Arc::ptr_eq(&before, &transport.consumer()),
            "a fenced member is not rebuilt"
        );
        assert_eq!(transport.rebuilds.load(Ordering::Relaxed), 0);
    }

    /// Without an opt-in the consumer joins as classic. Broker-free.
    #[tokio::test]
    async fn a_consumer_joins_as_classic_unless_it_opts_in() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-default-protocol".to_string(),
            topics: vec!["events".to_string()],
            ..Default::default()
        };
        let transport = KafkaTransport::new(&config)
            .await
            .expect("a consumer transport constructs broker-free");
        assert_eq!(transport.group_protocol(), ConsumerProtocol::Classic);
        let built = consumer_client_config(&config, config.effective_consumer_protocol()).unwrap();
        assert_eq!(built.get("group.protocol"), Some("classic"));
    }

    /// A rebuilt consumer takes the new protocol and the same subscription.
    /// A caller still holding the replaced client keeps it whole, as its only
    /// owner, and its drop closes it on a thread of its own. Broker-free: port
    /// 1 on loopback refuses every connect.
    #[tokio::test]
    async fn a_rebuilt_consumer_keeps_its_subscription() {
        let transport = KafkaTransport::new(&KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-rebuilt".to_string(),
            topics: vec!["events".to_string()],
            consumer_protocol: ConsumerProtocol::Consumer,
            ..Default::default()
        })
        .await
        .expect("a consumer transport constructs broker-free");
        assert_eq!(transport.group_protocol(), ConsumerProtocol::Consumer);
        let held = transport.consumer();

        transport
            .rebuild_consumer(ConsumerProtocol::Classic, "test")
            .await
            .expect("rebuild");
        assert_eq!(transport.group_protocol(), ConsumerProtocol::Classic);
        let subscribed = |client: &ConsumerClient| -> Vec<String> {
            client
                .subscription()
                .expect("librdkafka reports the subscription")
                .elements()
                .iter()
                .map(|e| e.topic().to_string())
                .collect()
        };
        assert_eq!(
            subscribed(&transport.consumer()),
            vec!["events".to_string()]
        );
        assert!(transport.consumer().current.load(Ordering::Acquire));

        assert_eq!(
            Arc::strong_count(&held),
            1,
            "the slot let the old client go"
        );
        assert!(
            !held.current.load(Ordering::Acquire),
            "the old client is retired"
        );
        assert_eq!(subscribed(&held), vec!["events".to_string()]);
    }

    /// A refresh that lists none of the discovered topics leaves the consumer
    /// subscribed to nothing, where librdkafka refuses an empty subscribe and
    /// keeps the old one. Broker-free.
    #[test]
    fn an_empty_refresh_unsubscribes_the_consumer() {
        let config = KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-emptied".to_string(),
            ..Default::default()
        };
        let consumer = create_consumer(
            &consumer_client_config(&config, ConsumerProtocol::Classic).unwrap(),
            &Arc::default(),
            0,
        )
        .expect("a consumer builds broker-free");
        let subscribed = |consumer: &BaseConsumer<StatsContext>| -> Vec<String> {
            consumer
                .subscription()
                .expect("librdkafka reports the subscription")
                .elements()
                .iter()
                .map(|e| e.topic().to_string())
                .collect()
        };
        resubscribe_consumer(&consumer, &["events".to_string()]).expect("subscribe");
        assert_eq!(subscribed(&consumer), vec!["events".to_string()]);

        assert!(
            consumer.subscribe(&[]).is_err(),
            "librdkafka refuses an empty subscribe"
        );
        assert_eq!(subscribed(&consumer), vec!["events".to_string()]);

        resubscribe_consumer(&consumer, &[]).expect("unsubscribe");
        assert_eq!(subscribed(&consumer), Vec::<String>::new());

        resubscribe_consumer(&consumer, &["next".to_string()]).expect("subscribe again");
        assert_eq!(subscribed(&consumer), vec!["next".to_string()]);
    }

    /// A broker that never answers the leave holds up a close for its limit alone.
    #[test]
    fn a_close_the_broker_never_answers_ends_at_its_limit() {
        let cluster = rdkafka::mocking::MockCluster::new(1).expect("a mock cluster");
        cluster.create_topic("events", 1, 1).expect("a topic");
        for (is_stuck, limit) in [(false, CLOSE_WITHIN), (true, Duration::from_millis(300))] {
            let config = KafkaConfig {
                brokers: vec![cluster.bootstrap_servers()],
                group: format!("scalo-closing-{is_stuck}"),
                ..Default::default()
            };
            let config = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
            let client = create_consumer(&config, &Arc::default(), 0).expect("a consumer");
            subscribe_consumer(&client, &["events".to_string()]).expect("subscribe");
            let joined = std::time::Instant::now();
            while client.assignment().expect("an assignment").count() == 0 {
                assert!(joined.elapsed() < Duration::from_secs(60), "never joined");
                let _ = client.poll(Duration::from_millis(50));
            }
            if is_stuck {
                let never = Duration::from_secs(600);
                cluster.broker_round_trip_time(1, never).expect("a delay");
            }
            let mut client = Arc::into_inner(client).expect("the one holder");
            let consumer = client.consumer.take().expect("a consumer");
            let started = std::time::Instant::now();
            assert_eq!(close_within(consumer, "g", limit), !is_stuck);
            // librdkafka gives the leave up after 5 s by itself.
            assert!(started.elapsed() < Duration::from_secs(4), "{is_stuck}");
        }
    }

    /// One fatal rebuild keeps readiness. A second with no record between
    /// them fails it, so a consumer that keeps dying is not reported Ready,
    /// and spaces the next poll. A second after [`REBUILD_QUIET`] starts a new
    /// run, as a record would. Either way, a receive once the rebuilt client
    /// has run [`REBUILD_QUIET`] finds it ready, with no record.
    #[tokio::test]
    async fn repeated_fatal_rebuilds_fail_readiness() {
        // (case, how long before the second fatal the first rebuild ran, ready after it)
        let cases = [
            ("back to back", Duration::ZERO, false),
            ("after a quiet period", REBUILD_QUIET, true),
        ];
        for (case, gap, ready) in cases {
            let transport = broker_free("scalo-fatal-twice", ConsumerProtocol::Classic).await;
            let batch = transport
                .replace_fatal_consumer(RDKafkaErrorCode::Fatal, "fatal")
                .await
                .expect("first rebuild");
            assert_eq!(
                batch.records,
                [] as [crate::transport::work_batch::Record; 0]
            );
            assert!(
                transport.is_healthy(),
                "{case}: one rebuild is recovery, not failure"
            );
            assert!(transport.rebuild_not_before.lock().is_none());

            let rebuilt_at = std::time::Instant::now().checked_sub(gap);
            *transport.last_rebuild.lock() = Some(rebuilt_at.expect("the clock reaches back"));
            transport
                .replace_fatal_consumer(RDKafkaErrorCode::Fatal, "fatal again")
                .await
                .expect("second rebuild");
            assert_eq!(transport.is_healthy(), ready, "{case}: readiness");
            assert_eq!(
                transport.rebuilds.load(Ordering::Relaxed),
                if ready { 1 } else { 2 },
                "{case}: rebuilds in this run"
            );
            assert_eq!(
                transport.rebuild_not_before.lock().is_some(),
                !ready,
                "{case}: only a repeat spaces the next poll"
            );

            *transport.rebuild_not_before.lock() = None;
            transport
                .recv(10)
                .await
                .expect("a receive on the rebuilt client");
            assert_eq!(
                transport.is_healthy(),
                ready,
                "{case}: within the quiet period"
            );
            *transport.last_rebuild.lock() = std::time::Instant::now().checked_sub(REBUILD_QUIET);
            transport
                .recv(10)
                .await
                .expect("a receive on the rebuilt client");
            assert!(transport.is_healthy(), "{case}: after the quiet period");
            assert_eq!(
                transport.rebuilds.load(Ordering::Relaxed),
                0,
                "{case}: a new run"
            );
        }
    }

    /// The backoff after a repeated rebuild is waited out at the start of the
    /// next receive, after the rebuild: a receive dropped mid-wait leaves the
    /// rebuilt client and the count as they were, and the next one proceeds.
    #[tokio::test]
    async fn a_receive_dropped_mid_backoff_changes_nothing() {
        let transport = broker_free("scalo-dropped-backoff", ConsumerProtocol::Classic).await;
        for _ in 0..2 {
            transport
                .replace_fatal_consumer(RDKafkaErrorCode::Fatal, "fatal")
                .await
                .expect("rebuild");
        }
        let rebuilt = transport.consumer();
        // Long enough that the receive below is dropped inside the wait.
        *transport.rebuild_not_before.lock() =
            Some(std::time::Instant::now() + Duration::from_secs(30));

        let dropped = tokio::time::timeout(Duration::from_millis(50), transport.recv(10)).await;
        assert!(
            dropped.is_err(),
            "the receive was still waiting when dropped"
        );
        assert_eq!(
            transport.rebuilds.load(Ordering::Relaxed),
            2,
            "a dropped receive completes no rebuild and counts none"
        );
        assert!(Arc::ptr_eq(&rebuilt, &transport.consumer()));

        *transport.rebuild_not_before.lock() = Some(std::time::Instant::now());
        let batch = transport
            .recv(10)
            .await
            .expect("the next receive proceeds on the rebuilt client");
        assert_eq!(
            batch.records,
            [] as [crate::transport::work_batch::Record; 0]
        );
        assert!(Arc::ptr_eq(&rebuilt, &transport.consumer()));
        assert_eq!(transport.rebuilds.load(Ordering::Relaxed), 2);
        assert!(transport.rebuild_not_before.lock().is_none());
    }

    /// Put a finished poll job that ran on `client` in flight, as a receive
    /// dropped mid-poll leaves one.
    async fn leave_in_flight(
        transport: &KafkaTransport,
        client: Arc<ConsumerClient>,
        polled: Polled,
    ) {
        *transport.in_flight.lock().await = Some(InFlightPoll {
            client,
            job: tokio::spawn(async move { polled }),
        });
    }

    /// A poll left in flight on a client replaced since is never settled
    /// against the new client: its failure is the old client's, so the
    /// receive comes back empty, and its records come back without the
    /// failure that ended its drain.
    #[tokio::test]
    async fn a_poll_on_a_replaced_client_is_not_settled_against_the_new_one() {
        let transport = broker_free("scalo-stale-poll", ConsumerProtocol::Classic).await;
        let replaced = transport.consumer();
        transport
            .rebuild_consumer(ConsumerProtocol::Classic, "test")
            .await
            .expect("rebuild");
        let fatal = || KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::Fatal);

        leave_in_flight(
            &transport,
            Arc::clone(&replaced),
            Polled::Failed(fatal(), classify::RecvFailure::Permanent),
        )
        .await;
        let batch = transport
            .recv(10)
            .await
            .expect("the replaced client's failure is not this receive's");
        assert_eq!(
            batch.records,
            [] as [crate::transport::work_batch::Record; 0]
        );

        let topic: Arc<str> = Arc::from("events");
        leave_in_flight(
            &transport,
            replaced,
            Polled::Records {
                arena: b"{}".to_vec(),
                spans: vec![Span {
                    key: Some(Arc::clone(&topic)),
                    token: KafkaToken::new(topic, 0, 7),
                    timestamp_ms: None,
                    format: PayloadFormat::Auto,
                    range: 0..2,
                    rebalances: 0,
                    headers: Vec::new(),
                }],
                stopped_by: Some(DrainStop::Permanent(
                    fatal(),
                    classify::RecvFailure::Permanent,
                )),
            },
        )
        .await;
        let batch = transport
            .recv(10)
            .await
            .expect("records read before the replacement");
        assert_eq!(
            batch.records.len(),
            1,
            "the records it read still come back"
        );
        assert!(
            transport.recv(10).await.is_ok(),
            "and the failure that ended its drain is not returned next"
        );
    }

    // =========================================================================
    // Producer config (the KafkaTransport path)
    // =========================================================================

    #[test]
    fn a_password_left_as_a_reference_is_noticed() {
        let cases = [
            ("env:KAFKA_PASSWORD", true),
            ("vault:secret/kafka:password", true),
            ("plain", false),
            ("pass:word", false),
            ("", false),
        ];
        for (written, want) in cases {
            let config = KafkaConfig {
                sasl_password: Some(written.to_string().into()),
                ..KafkaConfig::default()
            };
            assert_eq!(password_is_a_reference(&config), want, "{written}");
        }
        assert!(!password_is_a_reference(&KafkaConfig::default()));
    }

    /// The transport producer runs the sizing default, and librdkafka takes it.
    #[test]
    fn transport_producer_defaults_to_zstd_at_level_3() {
        let built = transport_producer_config(&KafkaConfig::default()).unwrap();
        assert_eq!(built.get("compression.type"), Some("zstd"));
        assert_eq!(built.get("compression.level"), Some("3"));
        assert_eq!(librdkafka_resolves(&built, "compression.codec"), "zstd");
        assert_eq!(librdkafka_resolves(&built, "compression.level"), "3");
    }

    /// Every scalo producer asks for no topic creation unless the config says
    /// so, and a raw override wins. The config's yes is for sends, so an admin
    /// look-up still creates none. The consumer is left at librdkafka's default.
    #[test]
    fn no_client_creates_a_topic_unless_the_config_allows_it() {
        let allowed = KafkaConfig {
            allow_auto_create_topics: true,
            ..KafkaConfig::default()
        };
        let overridden = KafkaConfig::default().with_override("allow.auto.create.topics", "true");
        let cases = [
            ("default", KafkaConfig::default(), "false"),
            ("allowed", allowed.clone(), "true"),
            ("raw override", overridden.clone(), "true"),
        ];
        for (name, config, want) in cases {
            for (client, built) in [
                ("transport", transport_producer_config(&config).unwrap()),
                (
                    "KafkaProducer and the DLQ",
                    producer_client_config(&config, PRODUCER_LOW_LATENCY).unwrap(),
                ),
            ] {
                // Set, not left unset: rd_kafka_new turns an unset key on for a producer.
                assert_eq!(
                    built.get("allow.auto.create.topics"),
                    Some(want),
                    "{name}: {client}"
                );
                assert_eq!(
                    librdkafka_resolves(&built, "allow.auto.create.topics"),
                    want,
                    "{name}: {client}"
                );
            }
        }
        let consumer = consumer_client_config(&allowed, ConsumerProtocol::Classic).unwrap();
        assert_eq!(consumer.get("allow.auto.create.topics"), None, "consumer");
        for (config, want) in [(allowed, "false"), (overridden, "true")] {
            let admin = admin::admin_client_config(&config).unwrap();
            assert_eq!(admin.get("allow.auto.create.topics"), Some(want), "admin");
        }
    }

    /// `librdkafka_overrides` is the last layer: its codec wins over the zstd
    /// default and over `sizing.producer_librdkafka`, and the zstd level goes
    /// with the codec it replaced.
    #[test]
    fn transport_producer_takes_the_raw_codec_override() {
        let mut config = KafkaConfig::default();
        config
            .sizing
            .producer_librdkafka
            .insert("compression.type".to_string(), "gzip".to_string());
        config
            .librdkafka_overrides
            .insert("compression.type".to_string(), "lz4".to_string());
        let built = transport_producer_config(&config).unwrap();
        assert_eq!(built.get("compression.type"), Some("lz4"));
        assert_eq!(built.get("compression.level"), None);
        assert_eq!(librdkafka_resolves(&built, "compression.codec"), "lz4");
        assert_eq!(
            librdkafka_resolves(&built, "compression.level"),
            "-1",
            "lz4 runs at librdkafka's own level, not the zstd one"
        );
    }

    /// An `acks` override by librdkafka's own name replaces the idempotence
    /// `acks=all`, so the value an operator set is the one librdkafka runs.
    #[test]
    fn transport_producer_takes_an_acks_override_by_the_alias_name() {
        let mut config = KafkaConfig::default();
        config.sizing.producer.idempotence = Some(false);
        config
            .librdkafka_overrides
            .insert("request.required.acks".to_string(), "1".to_string());
        let built = transport_producer_config(&config).unwrap();
        assert_eq!(built.get("acks"), None);
        assert_eq!(librdkafka_resolves(&built, "request.required.acks"), "1");
    }

    /// `acks=0` by either name is fire-and-forget, any other setting the
    /// broker's acknowledgement.
    #[test]
    fn the_guarantee_follows_the_producer_acks() {
        // (case, key, value, guarantee)
        let cases = [
            ("default", None, "", DeliveryGuarantee::Acknowledged),
            (
                "acks 0",
                Some("acks"),
                "0",
                DeliveryGuarantee::FireAndForget,
            ),
            (
                "alias 0",
                Some("request.required.acks"),
                "0",
                DeliveryGuarantee::FireAndForget,
            ),
            ("acks 1", Some("acks"), "1", DeliveryGuarantee::Acknowledged),
            (
                "acks all",
                Some("acks"),
                "all",
                DeliveryGuarantee::Acknowledged,
            ),
            (
                "acks -1",
                Some("acks"),
                "-1",
                DeliveryGuarantee::Acknowledged,
            ),
        ];
        for (case, key, value, guarantee) in cases {
            let mut config = KafkaConfig::default();
            config.sizing.producer.idempotence = Some(false);
            if let Some(key) = key {
                config
                    .librdkafka_overrides
                    .insert(key.to_string(), value.to_string());
            }
            let built = transport_producer_config(&config).unwrap();
            assert_eq!(producer_guarantee(&built), guarantee, "{case}");
        }
    }

    /// A sender with `acks=0` is refused under the default `delivery`, naming
    /// the value that accepts it, and built under `delivery: none`.
    #[tokio::test]
    async fn the_factory_refuses_an_acks_zero_sender_unless_delivery_is_none() {
        let mut kafka = KafkaConfig::for_testing("localhost:9092", "acks-zero", Vec::new());
        kafka.sizing.producer.idempotence = Some(false);
        kafka
            .librdkafka_overrides
            .insert("acks".to_string(), "0".to_string());
        let mut config = crate::transport::TransportConfig {
            transport_type: crate::transport::TransportType::Kafka,
            kafka: Some(kafka),
            ..Default::default()
        };
        let refused = crate::transport::AnySender::from_transport_config(&config).await;
        assert!(
            matches!(&refused, Err(TransportError::Config(m)) if m.contains("set delivery: none")),
            "acks=0 under delivery: ack"
        );
        config.delivery = crate::transport::DeliveryRequirement::None;
        let built = crate::transport::AnySender::from_transport_config(&config)
            .await
            .expect("delivery: none accepts fire-and-forget");
        assert_eq!(built.delivery_guarantee(), DeliveryGuarantee::FireAndForget);
    }

    /// A `tls.exception` widens every client's groups and signatures after the
    /// profile's, under a floor scalo wrote. The effective `security.protocol`
    /// decides whether the lists are set. A layer that sets a list, and TLS 1.2
    /// under a floor scalo wrote, refuse the client.
    #[test]
    fn a_kafka_exception_widens_every_clients_lists() {
        use crate::crypto::TlsException;
        use crate::tls_config::ClientTlsConfig;

        /// ssl.curves.list and ssl.sigalgs.list, None for no lists, or what the
        /// refusal names.
        type Want = Result<Option<(&'static str, &'static str)>, &'static str>;
        const CURVES: &str = "MLKEM1024:SecP384r1MLKEM1024:secp384r1";
        const SIGALGS: &str = "ecdsa_secp384r1_sha384:mldsa87";
        const PUBLIC_PKI: &str = "ecdsa_secp384r1_sha384:mldsa87:ecdsa_secp256r1_sha256:\
                                  ecdsa_secp521r1_sha512:rsa_pss_rsae_sha512:\
                                  rsa_pss_rsae_sha384:rsa_pss_rsae_sha256:rsa_pkcs1_sha512:\
                                  rsa_pkcs1_sha384:rsa_pkcs1_sha256";
        let with = |protocol: &str, exception: Option<TlsException>| KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            security_protocol: protocol.to_string(),
            tls: ClientTlsConfig {
                exception,
                ..ClientTlsConfig::default()
            },
            ..KafkaConfig::default()
        };
        let public_ca = || {
            TlsException::new("public-ca", "an RSA chain from a public CA")
                .signatures(["public_pki"])
        };
        let x25519 = || TlsException::new("x25519", "the broker's groups").groups(["x25519"]);
        let public_rest = || TlsException::built_in("public-rest").unwrap();

        let tls12 = || TlsException::new("old", "TLS 1.2 only").versions(["tls12"]);
        let public = Ok(Some((CURVES, PUBLIC_PKI)));
        let profile = Ok(Some((CURVES, SIGALGS)));
        let groups_refused = Err(
            "a librdkafka layer sets ssl.curves.list, which scalo derives \
                                  from tls.profile: widen the profile with tls.exception \
                                  `groups` instead",
        );
        let sigalgs_refused = Err("tls.exception `signatures`");
        let tls12_refused = Err("kafka: tls.exception `old` enables TLS 1.2, but the floor \
                                 file scalo wrote at OPENSSL_CONF holds every Kafka client in \
                                 the process to TLS 1.3: point OPENSSL_CONF at an OpenSSL \
                                 config of your own");
        // The consumer runs the typed protocol over a raw one, and only the
        // producer takes profile defaults.
        // (case, config, producer profile defaults, [consumer, producer, admin])
        let cases: Vec<(&str, KafkaConfig, &[(&str, &str)], [Want; 3])> = vec![
            (
                "public_pki",
                with("ssl", Some(public_ca())),
                &[],
                [public, public, public],
            ),
            (
                "public-rest",
                with("ssl", Some(public_rest())),
                &[],
                [Ok(Some((
                    "MLKEM1024:SecP384r1MLKEM1024:secp384r1:x25519",
                    PUBLIC_PKI,
                ))); 3],
            ),
            (
                "x25519 on sasl_ssl",
                with("sasl_ssl", Some(x25519())),
                &[],
                [Ok(Some((
                    "MLKEM1024:SecP384r1MLKEM1024:secp384r1:x25519",
                    SIGALGS,
                ))); 3],
            ),
            (
                "an override turns TLS on",
                with("plaintext", Some(public_ca())).with_override("security.protocol", "SSL"),
                &[],
                [Ok(None), public, public],
            ),
            (
                "an override turns TLS off",
                with("ssl", Some(public_ca())).with_override("security.protocol", "plaintext"),
                &[],
                [public, Ok(None), Ok(None)],
            ),
            (
                "a profile default sets the groups",
                with("ssl", None),
                &[("ssl.curves.list", "X25519")],
                [profile, groups_refused, profile],
            ),
            (
                "an override sets the signatures on plaintext",
                with("plaintext", None).with_override("ssl.sigalgs.list", "ed25519"),
                &[],
                [sigalgs_refused; 3],
            ),
            (
                "TLS 1.2 under a floor scalo wrote",
                with("ssl", Some(tls12())),
                &[],
                [tls12_refused; 3],
            ),
        ];
        client_gate::with_floor(|| {
            for (case, config, defaults, wants) in cases {
                let clients = [
                    (
                        "consumer",
                        consumer_client_config(&config, ConsumerProtocol::Classic),
                    ),
                    ("producer", producer_client_config(&config, defaults)),
                    ("admin", admin::admin_client_config(&config)),
                ];
                for ((client, built), want) in clients.into_iter().zip(wants) {
                    match (built, want) {
                        (Ok(built), Ok(want)) => {
                            let lists = built
                                .get("ssl.curves.list")
                                .zip(built.get("ssl.sigalgs.list"));
                            assert_eq!(lists, want, "{case}, {client}");
                        }
                        (built, Err(names)) => {
                            let why = client_gate::config_refusal(built)
                                .unwrap_or_else(|| panic!("{case}, {client}: built"));
                            assert!(why.contains(names), "{case}, {client}: {why}");
                        }
                        (Err(e), Ok(_)) => panic!("{case}, {client}: {e}"),
                    }
                }
            }
        });
    }

    /// Every client on each profile holds the lists `librdkafka_tls_settings`
    /// gives an app's child process, and no other.
    #[test]
    fn each_client_holds_the_lists_a_child_process_gets() {
        use crate::crypto::CryptoProfile;
        use crate::tls_config::ClientTlsConfig;

        for profile in CryptoProfile::ALL {
            let config = KafkaConfig {
                security_protocol: "ssl".to_string(),
                tls: ClientTlsConfig {
                    profile,
                    ..ClientTlsConfig::default()
                },
                ..KafkaConfig::default()
            };
            if profile.client_only() {
                let refusals = client_gate::with_floor(|| {
                    [
                        consumer_client_config(&config, ConsumerProtocol::Classic).err(),
                        producer_client_config(&config, &[]).err(),
                        admin::admin_client_config(&config).err(),
                    ]
                });
                for refused in refusals {
                    let refused = refused.map_or_default(|e| e.to_string());
                    assert!(refused.contains("is for clients only"), "{refused}");
                }
                continue;
            }
            let settings = librdkafka_tls_settings(profile, None).unwrap();
            // Every profile runs in this one process, so the first one's floor stays.
            let clients = client_gate::with_floor(|| {
                [
                    consumer_client_config(&config, ConsumerProtocol::Classic).unwrap(),
                    producer_client_config(&config, &[]).unwrap(),
                    admin::admin_client_config(&config).unwrap(),
                ]
            });
            for client in clients {
                for key in ["ssl.cipher.suites", "ssl.curves.list", "ssl.sigalgs.list"] {
                    let want = settings
                        .iter()
                        .find(|(k, _)| *k == key)
                        .map(|(_, v)| v.as_str());
                    assert_eq!(client.get(key), want, "{profile}: {key}");
                }
            }
        }
    }

    /// A client identity given as PEM bytes reaches every client as
    /// `ssl.certificate.pem` and `ssl.key.pem`, and bytes beside paths, or
    /// bytes that are not text, fail validation.
    #[test]
    fn a_pem_identity_reaches_librdkafka_as_pem() {
        use crate::tls_config::{ClientIdentityPem, ClientTlsConfig};

        const CERT: &str = "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n";
        const KEY: &str = "-----BEGIN PRIVATE KEY-----\nBBBB\n-----END PRIVATE KEY-----\n";
        let with = |tls: ClientTlsConfig| KafkaConfig {
            security_protocol: "ssl".to_string(),
            tls,
            ..KafkaConfig::default()
        };
        let pem = |key: Vec<u8>| Some(ClientIdentityPem::new(CERT, key));
        let config = with(ClientTlsConfig {
            client_identity_pem: pem(KEY.as_bytes().to_vec()),
            ..ClientTlsConfig::default()
        });
        config.validate(false).unwrap();
        let clients = client_gate::with_floor(|| {
            [
                consumer_client_config(&config, ConsumerProtocol::Classic).unwrap(),
                producer_client_config(&config, &[]).unwrap(),
                admin::admin_client_config(&config).unwrap(),
            ]
        });
        for client in clients {
            assert_eq!(client.get("ssl.certificate.pem"), Some(CERT));
            assert_eq!(client.get("ssl.key.pem"), Some(KEY));
            assert_eq!(client.get("ssl.certificate.location"), None);
            assert_eq!(client.get("ssl.key.location"), None);
        }

        let refused = [
            (
                "paths and bytes",
                ClientTlsConfig {
                    client_cert_path: Some("/c.pem".into()),
                    client_key_path: Some("/k.pem".into()),
                    client_identity_pem: pem(KEY.as_bytes().to_vec()),
                    ..ClientTlsConfig::default()
                },
                "not both",
            ),
            (
                "bytes that are not text",
                ClientTlsConfig {
                    client_identity_pem: pem(vec![0xff, 0xfe]),
                    ..ClientTlsConfig::default()
                },
                "must be PEM text",
            ),
        ];
        for (name, tls, want) in refused {
            let config = with(tls);
            let error = config.validate(false).unwrap_err();
            assert!(error.contains(want), "{name}: {error}");
            assert!(!error.contains("BBBB"), "{name}: {error}");
            // A builder called without validate still refuses it.
            let built = client_gate::with_floor(|| producer_client_config(&config, &[]).map(drop));
            match built {
                Err(TransportError::Config(error)) => {
                    assert!(error.contains(want), "{name}: {error}");
                }
                other => panic!("{name}: built a client, or failed another way: {other:?}"),
            }
        }
    }

    /// PEM text in a location property is refused by the property's name, from
    /// the `tls` section of a config nobody validated, a raw override and
    /// `SSL_CERT_FILE`.
    #[test]
    fn pasted_key_text_never_reaches_librdkafka_as_a_path() {
        const PASTED: &str = "-----BEGIN PRIVATE KEY-----\nc2VjcmV0";
        let mut typed = KafkaConfig {
            security_protocol: "ssl".to_string(),
            ..KafkaConfig::default()
        };
        let (mut raw, plain) = (typed.clone(), typed.clone());
        typed.tls.ca_paths = vec![PASTED.into()];
        typed.tls.trust = crate::tls_config::TrustChoice::Bundle;
        raw.librdkafka_overrides
            .insert("ssl.key.location".to_string(), PASTED.to_string());
        for (config, key, cert_file) in [
            (typed, "ssl.ca.location", None),
            (raw, "ssl.key.location", None),
            (plain, "ssl.ca.location", Some(PASTED)),
        ] {
            let built = temp_env::with_var("SSL_CERT_FILE", cert_file, || {
                client_gate::with_floor(|| producer_client_config(&config, &[]).map(drop))
            });
            let error = built.unwrap_err().to_string();
            assert!(error.contains(key), "{error}");
            assert!(!error.contains("c2VjcmV0"), "{error}");
        }
    }

    /// The `tls` section maps onto librdkafka's properties on every client:
    /// CA files to `ssl.ca.location` or `ssl.ca.pem`, the identity to its
    /// files, and the profile to OpenSSL's lists once the protocol runs TLS.
    /// Keys librdkafka cannot honour fail validation.
    #[expect(clippy::too_many_lines, reason = "one row per case")]
    #[test]
    fn the_tls_section_maps_onto_librdkafka() {
        use crate::crypto::{CryptoProfile, KeyShare};
        use crate::tls_config::{ClientTlsConfig, TrustChoice};

        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("a.pem");
        let b = dir.path().join("b.pem");
        std::fs::write(
            &a,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        std::fs::write(
            &b,
            "-----BEGIN CERTIFICATE-----\nBBBB\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let with = |tls: ClientTlsConfig| KafkaConfig {
            security_protocol: "ssl".to_string(),
            tls,
            ..KafkaConfig::default()
        };
        let bundle = |files: Vec<std::path::PathBuf>| ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: files,
            ..ClientTlsConfig::default()
        };
        // Every profile runs in this one process, so the first one's floor stays.
        let built = |config: &KafkaConfig| {
            client_gate::with_floor(|| {
                [
                    consumer_client_config(config, ConsumerProtocol::Classic).unwrap(),
                    producer_client_config(config, &[]).unwrap(),
                    admin::admin_client_config(config).unwrap(),
                ]
            })
        };

        for client in built(&with(bundle(vec![a.clone(), b.clone()]))) {
            let pem = client.get("ssl.ca.pem").unwrap_or_default();
            assert!(pem.contains("AAAA") && pem.contains("BBBB"), "{pem}");
            assert_eq!(client.get("ssl.ca.location"), None);
            assert_eq!(
                client.get("ssl.cipher.suites"),
                Some("ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384")
            );
            assert_eq!(
                client.get("ssl.curves.list"),
                Some("MLKEM1024:SecP384r1MLKEM1024:secp384r1")
            );
        }
        let native = with(ClientTlsConfig {
            ca_paths: vec![a.clone()],
            client_cert_path: Some(b.clone()),
            client_key_path: Some(a.clone()),
            profile: CryptoProfile::Cnsa2,
            ..ClientTlsConfig::default()
        });
        for client in built(&native) {
            let pem = client.get("ssl.ca.pem").unwrap_or_default();
            assert!(pem.ends_with("-----END CERTIFICATE-----\n\n") && pem.contains("AAAA"));
            assert_eq!(
                client.get("ssl.certificate.location"),
                Some(b.to_string_lossy().as_ref())
            );
            assert_eq!(
                client.get("ssl.key.location"),
                Some(a.to_string_lossy().as_ref())
            );
            assert_eq!(
                client.get("ssl.curves.list"),
                Some("MLKEM1024:SecP384r1MLKEM1024:secp384r1")
            );
            assert_eq!(
                client.get("ssl.sigalgs.list"),
                Some("ecdsa_secp384r1_sha384:mldsa87")
            );
        }
        let strict = with(ClientTlsConfig {
            profile: CryptoProfile::Cnsa2Strict,
            ..bundle(vec![a.clone()])
        });
        for client in built(&strict) {
            assert_eq!(client.get("ssl.curves.list"), Some("MLKEM1024"));
            assert_eq!(client.get("ssl.sigalgs.list"), Some("mldsa87"));
        }
        let plain = KafkaConfig {
            tls: bundle(vec![a.clone()]),
            ..KafkaConfig::default()
        };
        for client in built(&plain) {
            assert_eq!(
                client.get("ssl.cipher.suites"),
                None,
                "plaintext takes no lists"
            );
        }

        let refused: Vec<(&str, ClientTlsConfig, &str)> = vec![
            (
                "a pin",
                ClientTlsConfig {
                    pin_sha256: vec!["00".repeat(32).parse().unwrap()],
                    ..ClientTlsConfig::default()
                },
                "pin_sha256 is not taken",
            ),
            (
                "a server name",
                ClientTlsConfig {
                    server_name: Some("broker.example".to_string()),
                    ..ClientTlsConfig::default()
                },
                "server_name is not taken",
            ),
            (
                "a classical key share",
                ClientTlsConfig {
                    key_share: KeyShare::Classical,
                    ..ClientTlsConfig::default()
                },
                "key_share classical is not taken",
            ),
            ("a bundle with no CA", bundle(Vec::new()), "needs a CA file"),
            (
                "half an identity",
                ClientTlsConfig {
                    client_cert_path: Some(a.clone()),
                    ..ClientTlsConfig::default()
                },
                "needs both client_cert_path and client_key_path",
            ),
            (
                "a TLS 1.3 suite in the exception",
                ClientTlsConfig {
                    exception: Some(
                        crate::crypto::TlsException::new("old-broker", "AES-128 only")
                            .ciphers(["TLS_AES_128_GCM_SHA256"]),
                    ),
                    ..ClientTlsConfig::default()
                },
                "kafka: tls: TLS exception `old-broker` ciphers: `TLS_AES_128_GCM_SHA256` is a \
                 TLS 1.3 suite, which a Kafka connection takes only from the OPENSSL_CONF floor \
                 file",
            ),
        ];
        for (name, tls, want) in refused {
            let config = with(tls);
            let error = config.validate(false).unwrap_err();
            assert!(error.contains(want), "{name}: {error}");
            if name.contains("exception") {
                // A builder called without validate refuses it too.
                let built =
                    client_gate::with_floor(|| producer_client_config(&config, &[]).map(|_| ()));
                let error = client_gate::config_refusal(built).unwrap();
                assert!(error.contains(want), "{name}: {error}");
            }
        }
        let platform = with(ClientTlsConfig {
            trust: TrustChoice::Platform,
            ..ClientTlsConfig::default()
        });
        assert_eq!(
            platform.validate(false).is_ok(),
            cfg!(windows),
            "platform is the Windows store, Windows only"
        );
    }

    // =========================================================================
    // Consumer config: one property under two librdkafka names
    // =========================================================================

    /// With TLS on and no CA named, every client trusts the bundle
    /// `SSL_CERT_FILE` names, else the directory `SSL_CERT_DIR` names, else
    /// probes the system paths. A CA named by the typed field or a raw key wins
    /// whatever the environment holds.
    #[test]
    fn tls_with_no_ca_takes_the_environment_then_probes() {
        // A row's expectation, where `Default` is what the environment picks.
        #[derive(Clone, Copy)]
        enum Want {
            Unset,
            Default,
            Exactly(&'static str),
        }
        let ssl = || KafkaConfig::default().with_tls(None);
        let rows: Vec<(&str, KafkaConfig, Want)> = vec![
            ("plaintext", KafkaConfig::default(), Want::Unset),
            ("ssl, no CA", ssl(), Want::Default),
            (
                "sasl_ssl, no CA",
                KafkaConfig {
                    security_protocol: "sasl_ssl".to_string(),
                    ..KafkaConfig::default()
                },
                Want::Default,
            ),
            (
                "upper-case SSL",
                KafkaConfig {
                    security_protocol: "SSL".to_string(),
                    ..KafkaConfig::default()
                },
                Want::Default,
            ),
            (
                "typed CA",
                KafkaConfig::default().with_tls(Some("/etc/ca.pem")),
                Want::Exactly("/etc/ca.pem"),
            ),
            (
                "raw ssl.ca.location",
                ssl().with_override("ssl.ca.location", "/raw/ca.pem"),
                Want::Exactly("/raw/ca.pem"),
            ),
            (
                "raw ssl.ca.pem",
                ssl().with_override("ssl.ca.pem", "-----BEGIN CERTIFICATE-----"),
                Want::Unset,
            ),
        ];
        // env name, SSL_CERT_FILE, SSL_CERT_DIR, the default it gives
        let envs: [(&str, Option<&str>, Option<&str>, &str); 5] = [
            ("neither set", None, None, "probe"),
            (
                "file",
                Some("/run/ca/bundle.pem"),
                None,
                "/run/ca/bundle.pem",
            ),
            ("dir", None, Some("/run/ca/certs"), "/run/ca/certs"),
            (
                "both: the file wins",
                Some("/run/ca/bundle.pem"),
                Some("/run/ca/certs"),
                "/run/ca/bundle.pem",
            ),
            (
                "blank file: the dir",
                Some("  "),
                Some("/run/ca/certs"),
                "/run/ca/certs",
            ),
        ];
        for (env, file, dir, default) in envs {
            let vars = [("SSL_CERT_FILE", file), ("SSL_CERT_DIR", dir)];
            client_gate::with_floor(|| {
                temp_env::with_vars(vars, || {
                    for (name, config, want) in &rows {
                        let want = match want {
                            Want::Unset => None,
                            Want::Default => Some(default),
                            Want::Exactly(location) => Some(*location),
                        };
                        let built = [
                            (
                                "consumer",
                                consumer_client_config(config, ConsumerProtocol::Classic).unwrap(),
                            ),
                            ("producer", producer_client_config(config, &[]).unwrap()),
                            ("admin", admin::admin_client_config(config).unwrap()),
                        ];
                        for (client, built) in built {
                            assert_eq!(
                                built.get("ssl.ca.location"),
                                want,
                                "{env}, {name}, {client}: ssl.ca.location"
                            );
                        }
                    }
                });
            });
        }
    }

    /// The default partition fetch reaches librdkafka as the 1 MiB memory bound.
    #[test]
    fn consumer_fetches_1_mib_per_partition_by_default() {
        let built =
            consumer_client_config(&KafkaConfig::default(), ConsumerProtocol::Classic).unwrap();
        assert_eq!(
            librdkafka_resolves(&built, "fetch.message.max.bytes"),
            PARTITION_FETCH_BYTES.to_string()
        );
    }

    /// The sizing surface sets `max.partition.fetch.bytes`, so an override by
    /// the other name wins only once that name is gone.
    #[test]
    fn consumer_takes_a_fetch_override_by_the_alias_name() {
        let mut config = KafkaConfig::default();
        config
            .librdkafka_overrides
            .insert("fetch.message.max.bytes".to_string(), "2097152".to_string());
        let built = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
        assert_eq!(built.get("max.partition.fetch.bytes"), None);
        assert_eq!(
            librdkafka_resolves(&built, "fetch.message.max.bytes"),
            "2097152"
        );
    }

    /// The sizing raw map replaces the explicit field's name too, and
    /// `librdkafka_overrides` still wins over it.
    #[test]
    fn consumer_fetch_alias_follows_the_layer_order() {
        let mut config = KafkaConfig::default();
        config
            .sizing
            .consumer_librdkafka
            .insert("fetch.message.max.bytes".to_string(), "4194304".to_string());
        let built = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
        assert_eq!(built.get("max.partition.fetch.bytes"), None);
        assert_eq!(
            librdkafka_resolves(&built, "fetch.message.max.bytes"),
            "4194304"
        );

        config.librdkafka_overrides.insert(
            "max.partition.fetch.bytes".to_string(),
            "8388608".to_string(),
        );
        let built = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
        assert_eq!(built.get("fetch.message.max.bytes"), None);
        assert_eq!(
            librdkafka_resolves(&built, "fetch.message.max.bytes"),
            "8388608"
        );
    }

    /// The consumer sets security after the overrides, so the configured
    /// mechanism replaces an override by the other name.
    #[test]
    fn consumer_security_replaces_an_override_by_the_alias_name() {
        let mut config = KafkaConfig {
            sasl_mechanism: Some("SCRAM-SHA-512".to_string()),
            ..Default::default()
        };
        config
            .librdkafka_overrides
            .insert("sasl.mechanisms".to_string(), "PLAIN".to_string());
        let built = consumer_client_config(&config, ConsumerProtocol::Classic).unwrap();
        assert_eq!(built.get("sasl.mechanisms"), None);
        assert_eq!(
            librdkafka_resolves(&built, "sasl.mechanisms"),
            "SCRAM-SHA-512"
        );
    }

    /// An override by the alias name wins however rdkafka orders the keys:
    /// the name the sizing surface set is gone, not merely outranked.
    #[test]
    fn transport_producer_takes_an_override_by_the_alias_name() {
        let mut config = KafkaConfig::default();
        config
            .librdkafka_overrides
            .insert("compression.codec".to_string(), "lz4".to_string());
        let built = transport_producer_config(&config).unwrap();
        assert_eq!(built.get("compression.type"), None);
        assert_eq!(librdkafka_resolves(&built, "compression.codec"), "lz4");
    }

    /// An oversize record is a poison record, not a transport failure: it is
    /// dead-lettered, so the block is neither retried nor spooled.
    #[test]
    fn oversize_record_is_dead_lettered_not_retried() {
        use rdkafka::error::KafkaError;

        assert_eq!(
            classify::classify_send_failure(&KafkaError::MessageProduction(
                RDKafkaErrorCode::MessageSizeTooLarge
            )),
            classify::SendFailure::TooLarge
        );
        assert_eq!(
            classify::classify_send_failure(&KafkaError::MessageProduction(
                RDKafkaErrorCode::QueueFull
            )),
            classify::SendFailure::QueueFull
        );
        // A missing topic is retried: the topic may yet appear.
        assert_eq!(
            classify::classify_send_failure(&KafkaError::MessageProduction(
                RDKafkaErrorCode::UnknownTopicOrPartition
            )),
            classify::SendFailure::MissingTopic
        );
    }

    /// The error the oversize path reports is permanent: a caller branching on
    /// `is_recoverable` must not retry it, and one branching on `is_fatal` must
    /// not tear the transport down over a single bad record.
    #[test]
    fn message_too_large_is_undeliverable_not_recoverable() {
        let err = TransportError::MessageTooLarge {
            bytes: 20_000_000,
            detail: "Broker: Message size too large".to_string(),
        };
        assert!(err.is_undeliverable());
        assert!(!err.is_recoverable());
        assert!(!err.is_fatal());
        assert!(
            err.to_string().contains("20000000"),
            "the refused size belongs in the message: {err}"
        );
        assert!(!TransportError::Send("boom".into()).is_undeliverable());
    }

    // ---- send_batch: block result and broker-free failure paths -------------

    fn batch_record(payload: &'static [u8]) -> Record {
        Record {
            payload: bytes::Bytes::from_static(payload),
            key: Some(Arc::from("events.load")),
            headers: Vec::new(),
            metadata: crate::transport::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    /// A producer-only transport pointed at a port nothing listens on, so no
    /// record it queues can ever be confirmed.
    fn unreachable_config() -> KafkaConfig {
        KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..Default::default()
        }
    }

    /// What `t`'s `transport:kafka` health check reports.
    #[cfg(feature = "health")]
    fn readiness(t: &KafkaTransport) -> crate::health::HealthStatus {
        registry_status(&t.healthy, &t.auth, &t.topic_missing, &t.destinations)
    }

    /// A refused client sees every record time out, queue up or go with a
    /// replaced producer. Each comes back `Backpressured`, so the caller keeps
    /// it and the service runs on, and readiness fails with the reason. A
    /// broker that accepts the client ends the refusal. Other failures keep
    /// their class.
    #[tokio::test]
    async fn a_refused_client_backpressures_sends_and_fails_readiness_until_a_broker_accepts_it() {
        let transport = KafkaTransport::new(&unreachable_config())
            .await
            .expect("a producer-only transport constructs broker-free");
        let produce = |code| KafkaError::MessageProduction(code);
        let classes = |transport: &KafkaTransport| {
            [
                RDKafkaErrorCode::MessageTimedOut,
                RDKafkaErrorCode::QueueFull,
                RDKafkaErrorCode::PurgeQueue,
                RDKafkaErrorCode::MessageSizeTooLarge,
            ]
            .map(|code| transport.failure_result("t", 10, &produce(code)))
        };

        let before = classes(&transport);
        assert!(before[0].is_backpressured() && before[1].is_backpressured());
        std::assert_matches!(
            before[2],
            SendResult::Fatal(_),
            "an unclassified failure of an accepted client stays Fatal"
        );
        assert!(transport.is_healthy());
        assert!(transport.healthcheck().await.is_ok());

        transport.auth.producer_auth().on_error(
            &KafkaError::Global(RDKafkaErrorCode::SaslAuthenticationFailed),
            "invalid credentials",
        );
        let [timed_out, queue_full, purged, too_large] = classes(&transport);
        for refused in [&timed_out, &queue_full, &purged] {
            assert!(
                refused.is_backpressured(),
                "a refused client's undelivered record is kept for a retry, got {refused:?}"
            );
        }
        assert!(
            too_large.is_filtered_dlq(),
            "an oversize record is still dead-lettered"
        );
        assert!(!transport.is_healthy());
        let health = transport.healthcheck().await.expect_err("not ready");
        assert!(
            !health.is_fatal() && health.to_string().contains("invalid credentials"),
            "a refusal is reported, never fatal: {health}"
        );

        transport.auth.producer_auth().mark_proven();
        assert!(classes(&transport)[0].is_backpressured());
        assert!(transport.is_healthy());
    }

    /// The registry check of a transport no broker has answered yet is
    /// unhealthy, while `is_healthy` reports no known fault, and a broker
    /// accepting the client makes the two agree. With statistics off nothing
    /// reports a broker `UP`, so the check does not wait for first contact.
    #[cfg(feature = "health")]
    #[tokio::test]
    async fn the_registry_check_waits_for_a_broker_to_accept_the_client() {
        let status = |t: &KafkaTransport| readiness(t);

        let quiet =
            KafkaTransport::new(&unreachable_config().with_override("statistics.interval.ms", "0"))
                .await
                .expect("a producer-only transport constructs broker-free");
        assert_eq!(
            status(&quiet),
            crate::health::HealthStatus::Healthy,
            "with statistics off no proof can arrive, so readiness follows is_healthy"
        );
        quiet.auth.producer_auth().on_error(
            &KafkaError::Global(RDKafkaErrorCode::SSL),
            "certificate verify failed",
        );
        assert_eq!(
            status(&quiet),
            crate::health::HealthStatus::Unhealthy,
            "a refusal still fails it"
        );

        let transport = KafkaTransport::new(&unreachable_config())
            .await
            .expect("a producer-only transport constructs broker-free");
        assert_eq!(
            status(&transport),
            crate::health::HealthStatus::Unhealthy,
            "no broker has answered, so the pod is not ready"
        );
        assert!(transport.is_healthy(), "no fault is known yet");

        transport.auth.producer_auth().mark_proven();
        assert_eq!(status(&transport), crate::health::HealthStatus::Healthy);

        transport.destinations.lock().delivered("present");
        transport.destinations.lock().missing("absent");
        assert_eq!(
            status(&transport),
            crate::health::HealthStatus::Degraded,
            "one missing topic beside a delivering one degrades the pod, leaving it ready"
        );
        assert!(transport.is_healthy(), "the other topic still delivers");
        assert_eq!(transport.missing_destinations(), ["absent"]);

        transport.destinations.lock().missing("present");
        assert_eq!(
            status(&transport),
            crate::health::HealthStatus::Unhealthy,
            "a reached broker does not mask every topic going missing"
        );
        assert!(!transport.is_healthy());
    }

    /// While a broker refuses the client, the watch replaces the producer and
    /// asks for a consumer rebuild on a backoff, and the next receive rebuilds
    /// the consumer, so each client reads the setup again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_client_is_rebuilt_on_a_backoff() {
        use rdkafka::producer::Producer as _;

        let transport = KafkaTransport::new(&KafkaConfig {
            topics: vec!["refused".to_string()],
            group: "refused-group".to_string(),
            ..unreachable_config()
        })
        .await
        .expect("a transport constructs broker-free");
        let first = transport
            .current_producer()
            .expect("a producer")
            .client
            .client()
            .native_ptr() as usize;
        let epoch = transport
            .consumer
            .as_ref()
            .expect("a consumer")
            .load()
            .epoch;

        for role in [
            transport.auth.producer_auth(),
            transport.auth.consumer_auth(),
        ] {
            role.on_error(
                &KafkaError::Global(RDKafkaErrorCode::SSL),
                "certificate verify failed",
            );
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while transport.auth.producer_auth().generation() == 0
            || transport.auth.consumer_auth().generation() == 0
        {
            assert!(
                std::time::Instant::now() < deadline,
                "no rebuild within the first backoff"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let rebuilt = transport
            .current_producer()
            .expect("a producer")
            .client
            .client()
            .native_ptr() as usize;
        assert_ne!(rebuilt, first, "the producer was replaced");

        transport.recv(10).await.expect("a refused receive runs on");
        let slot = transport.consumer.as_ref().expect("a consumer").load();
        assert_eq!(slot.generation, transport.auth.consumer_auth().generation());
        assert!(slot.epoch > epoch, "the consumer was replaced");
        drop(slot);
        assert!(!transport.is_healthy(), "still refused, so not ready");
    }

    /// A proven client refused for longer than the grace, as after a rotated
    /// CA, goes not ready, has both clients rebuilt, and is ready again once a
    /// rebuilt client is accepted, with no restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_proven_client_refused_past_the_grace_is_rebuilt_and_ready_again() {
        let transport = KafkaTransport::new(&KafkaConfig {
            topics: vec!["rotated".to_string()],
            group: "rotated-group".to_string(),
            auth_refusal_grace_secs: 1,
            ..unreachable_config()
        })
        .await
        .expect("a transport constructs broker-free");
        let roles = || {
            [
                transport.auth.producer_auth(),
                transport.auth.consumer_auth(),
            ]
        };
        for role in roles() {
            role.mark_proven();
        }
        assert!(transport.is_healthy());

        for role in roles() {
            role.on_error(
                &KafkaError::Global(RDKafkaErrorCode::SSL),
                "certificate verify failed",
            );
        }
        assert!(
            transport.is_healthy(),
            "inside the grace: a restarting broker"
        );

        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while roles().iter().any(|role| role.generation() == 0) {
            assert!(
                std::time::Instant::now() < deadline,
                "no rebuild after the grace and one backoff"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        assert!(
            roles().iter().all(|role| role.is_refused()),
            "refused again past the grace"
        );
        assert!(!transport.is_healthy(), "refused, so not ready");
        let producer = transport.current_producer().expect("a producer");
        assert_eq!(
            producer.generation,
            transport.auth.producer_auth().generation(),
            "the producer was rebuilt"
        );
        transport.recv(10).await.expect("a refused receive runs on");
        assert_eq!(
            transport
                .consumer
                .as_ref()
                .expect("a consumer")
                .load()
                .generation,
            transport.auth.consumer_auth().generation(),
            "the consumer was rebuilt"
        );
        #[cfg(feature = "health")]
        assert_eq!(
            readiness(&transport),
            crate::health::HealthStatus::Unhealthy
        );

        // Each rebuilt client accepted: a broker `UP`, a delivery or a record.
        transport.auth.producer_auth().mark_proven();
        assert!(!transport.is_healthy(), "the consumer is still refused");
        transport.auth.consumer_auth().mark_proven();
        assert!(transport.is_healthy(), "ready again with no restart");
        assert!(transport.healthcheck().await.is_ok());
        #[cfg(feature = "health")]
        assert_eq!(readiness(&transport), crate::health::HealthStatus::Healthy);
    }

    /// Per role: one role keeps succeeding on a connection it opened before a
    /// rotation while the other's new connections are refused past the grace.
    /// The refused role fails readiness and is the only one rebuilt.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_role_refused_past_the_grace_is_rebuilt_while_the_other_succeeds() {
        for refused_role in ["producer", "consumer"] {
            let transport = KafkaTransport::new(&KafkaConfig {
                topics: vec!["rotated".to_string()],
                group: "rotated-group".to_string(),
                auth_refusal_grace_secs: 1,
                ..unreachable_config()
            })
            .await
            .expect("a transport constructs broker-free");
            let producer = transport.current_producer().expect("a producer");
            let consumer = transport.consumer();
            transport.auth.producer_auth().mark_proven();
            transport.auth.consumer_auth().mark_proven();
            let (refused, succeeding, refused_ctx_error): (_, _, Box<dyn Fn() + Send + Sync>) =
                if refused_role == "producer" {
                    let client = producer.client.clone();
                    (
                        transport.auth.producer_auth(),
                        transport.auth.consumer_auth(),
                        Box::new(move || {
                            rdkafka::ClientContext::error(
                                &**rdkafka::producer::Producer::context(&client),
                                KafkaError::Global(RDKafkaErrorCode::SSL),
                                "certificate verify failed",
                            );
                        }),
                    )
                } else {
                    let client = Arc::clone(&consumer);
                    (
                        transport.auth.consumer_auth(),
                        transport.auth.producer_auth(),
                        Box::new(move || {
                            rdkafka::ClientContext::error(
                                &**client.context(),
                                KafkaError::Global(RDKafkaErrorCode::SSL),
                                "certificate verify failed",
                            );
                        }),
                    )
                };

            refused_ctx_error();
            let deadline = std::time::Instant::now() + Duration::from_secs(20);
            while refused.generation() == 0 {
                assert!(
                    std::time::Instant::now() < deadline,
                    "{refused_role}: not rebuilt while the other role kept succeeding"
                );
                // The other role's old connection keeps delivering or fetching.
                succeeding.mark_proven_by(0);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(refused.is_refused(), "{refused_role}: refused");
            assert!(
                !succeeding.is_refused(),
                "{refused_role}: the other role is not"
            );
            assert!(!transport.is_healthy(), "{refused_role}: not ready");
            #[cfg(feature = "health")]
            assert_eq!(
                readiness(&transport),
                crate::health::HealthStatus::Unhealthy,
                "{refused_role}"
            );
            assert_eq!(
                succeeding.generation(),
                0,
                "{refused_role}: the other role is not rebuilt"
            );
            let current = transport.current_producer().expect("a producer").generation;
            if refused_role == "producer" {
                assert_eq!(current, refused.generation(), "the producer was rebuilt");
            } else {
                assert_eq!(current, 0, "the producer was left alone");
                transport.recv(10).await.expect("a refused receive runs on");
                assert_eq!(
                    transport
                        .consumer
                        .as_ref()
                        .expect("a consumer")
                        .load()
                        .generation,
                    refused.generation(),
                    "the consumer was rebuilt"
                );
            }
        }
    }

    /// A record in flight on a producer the refusal watch replaced answers
    /// `Backpressured`, even once the rebuilt client has been accepted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_record_on_a_replaced_producer_is_kept_after_the_client_is_proven() {
        use rdkafka::producer::{Producer as _, PurgeConfig};

        let transport = KafkaTransport::sender(&unreachable_config())
            .await
            .expect("a sender constructs broker-free");
        let old = transport.current_producer().expect("a producer");
        let records = [batch_record(b"{\"a\":1}")];
        let replace = async {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let role = &transport
                .auth
                .producer
                .as_ref()
                .expect("a producer role")
                .auth;
            role.on_error(
                &KafkaError::Global(RDKafkaErrorCode::SSL),
                "certificate verify failed",
            );
            rebuild_producer(
                transport.producer.as_ref().expect("a producer slot"),
                &transport_producer_config(&transport.config).unwrap(),
                role,
            )
            .await;
            role.mark_proven();
            // Fails the record still queued on the old producer.
            old.client.purge(PurgeConfig::default().queue().inflight());
        };
        let (sent, ()) = tokio::join!(
            tokio::time::timeout(Duration::from_secs(30), transport.send_batch(&records)),
            replace
        );
        let sent = sent.expect("the purged record settles");
        assert!(
            transport.producer_replaced_since(old.generation),
            "the producer was replaced"
        );
        assert!(
            sent.is_backpressured(),
            "a record dropped with a replaced producer is kept, got {sent:?}"
        );

        // Only a `Fatal` is settled again. A handled block answer passes untouched.
        let sent_on = old.generation;
        assert!(
            transport
                .settle_on_replaced(SendResult::FilteredDlq, sent_on)
                .is_filtered_dlq()
        );
        assert!(
            transport
                .settle_on_replaced(SendResult::Ok, sent_on)
                .is_ok()
        );
        assert!(
            transport
                .settle_on_replaced(SendResult::Fatal(TransportError::Closed), sent_on)
                .is_backpressured()
        );
        let current = transport.current_producer().expect("a producer").generation;
        assert!(
            transport
                .settle_on_replaced(SendResult::Fatal(TransportError::Closed), current)
                .is_fatal(),
            "a Fatal from the producer still in place stays Fatal"
        );
    }

    /// A rebuild that fails leaves the producer it had in place, and a fatal error that
    /// ends that one still fails readiness.
    #[tokio::test]
    async fn a_failed_rebuild_keeps_the_producer_it_had() {
        let transport = KafkaTransport::sender(&unreachable_config())
            .await
            .expect("a sender constructs broker-free");
        let slot = transport.producer.as_ref().expect("a producer slot");
        let auth = &transport.auth.producer.as_ref().expect("a role").auth;
        let mut broken = transport_producer_config(&transport.config).unwrap();
        broken.set("linger.ms", "never");
        rebuild_producer(slot, &broken, auth).await;
        assert_eq!((auth.generation(), slot.read().generation), (0, 0));
        auth.mark_proven();
        assert!(!auth.is_refused());

        auth.end("lost count", slot.read().generation);
        assert!(auth.is_ended() && !transport.is_healthy());
    }

    /// A fatal error ends the producer. Its records come back to be sent again, and the
    /// transport isn't ready, until a new producer takes them.
    #[tokio::test]
    #[allow(
        clippy::used_underscore_binding,
        reason = "the guard of the watch to stop"
    )]
    async fn a_producer_a_fatal_error_ended_is_rebuilt() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        #[cfg(feature = "metrics")]
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        #[cfg(feature = "metrics")]
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let cluster = rdkafka::mocking::MockCluster::new(1).expect("a mock cluster");
        cluster.create_topic("events", 1, 1).expect("a topic");
        let config = KafkaConfig {
            brokers: vec![cluster.bootstrap_servers()],
            group: String::new(),
            allow_insecure_transport: true,
            ..Default::default()
        };
        let mut transport = KafkaTransport::sender(&config).await.expect("a sender");
        // On a slow host its own watch could rebuild the producer before it is looked at.
        let stop = tokio_util::sync::CancellationToken::new();
        let guard = stop.clone().drop_guard();
        drop(std::mem::replace(&mut transport._refusal_watch, guard));
        let records = [b"{\"a\":1}", b"{\"a\":2}"].map(|payload| {
            let mut record = batch_record(payload);
            record.key = Some("events".into());
            record
        });
        assert!(transport.send_batch(&records).await.is_ok());

        // The broker has lost count of this producer's batches.
        let lost = RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER;
        cluster.request_errors(RDKafkaApiKey::Produce, &[lost]);
        let sent = transport.send_batch_each(&records).await;
        assert_eq!(sent.len(), records.len());
        assert!(sent.iter().all(SendResult::is_backpressured), "{sent:?}");
        let alone = transport.send("events", records[0].payload.clone()).await;
        assert!(alone.is_backpressured(), "{alone:?}");
        assert!(!transport.is_healthy());
        let health = transport.healthcheck().await.unwrap_err().to_string();
        assert!(health.contains("OutOfOrderSequenceNumber"), "{health}");

        let auth = Arc::clone(&transport.auth.producer.as_ref().expect("a role").auth);
        let slot = Arc::clone(transport.producer.as_ref().expect("a producer slot"));
        let rebuilds = Some((slot, transport_producer_config(&transport.config).unwrap()));
        tokio::spawn(refusal_watch(auth, rebuilds, REBUILD_QUIET, stop));
        until("rebuilt", || transport.is_healthy()).await;
        assert!(transport.send_batch(&records).await.is_ok());
        assert_eq!(transport.auth.producer_auth().generation(), 1);
        #[cfg(feature = "metrics")]
        {
            let rendered = recorder.handle().render();
            let count = |name| scraped(&rendered, name, &["transport=\"kafka\""]);
            assert_eq!(count("transport_producer_rebuilds_total"), Some(1.0));
            assert_eq!(count("transport_refusal_rebuilds_total"), None);
        }
    }

    /// Wait up to a minute for `holds`.
    async fn until(what: &str, holds: impl Fn() -> bool) {
        let started = std::time::Instant::now();
        while !holds() {
            assert!(started.elapsed() < Duration::from_secs(60), "never {what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A broker that denies idempotent writes ends a producer nothing has sent on, and
    /// it is rebuilt all the same.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_idle_producer_a_fatal_error_ended_is_rebuilt() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        let cluster = rdkafka::mocking::MockCluster::new(1).expect("a mock cluster");
        cluster.create_topic("events", 1, 1).expect("a topic");
        let denied = RDKafkaRespErr::RD_KAFKA_RESP_ERR_CLUSTER_AUTHORIZATION_FAILED;
        cluster.request_errors(RDKafkaApiKey::InitProducerId, &[denied]);
        let config = KafkaConfig {
            brokers: vec![cluster.bootstrap_servers()],
            group: String::new(),
            allow_insecure_transport: true,
            ..Default::default()
        };
        let transport = KafkaTransport::sender(&config).await.expect("a sender");
        let auth = transport.auth.producer_auth();
        until("rebuilt", || auth.generation() == 1 && !auth.is_ended()).await;
        let sent = transport
            .send("events", bytes::Bytes::from_static(b"{}"))
            .await;
        assert!(sent.is_ok(), "{sent:?}");
    }

    /// Four rounds of a refusal leave a wait of about a minute under way. Another refusal
    /// after a success is rebuilt about 5 s later, and so is a fatal error during the
    /// first, whose next one waits longer.
    #[tokio::test(start_paused = true)]
    async fn a_refusals_wait_holds_up_nothing_after_it() {
        for is_fatal in [false, true] {
            let auth = Arc::new(classify::AuthState::default());
            let stop = tokio_util::sync::CancellationToken::new();
            let watch = refusal_watch(Arc::clone(&auth), None, Duration::ZERO, stop.clone());
            let watch = tokio::spawn(watch);
            let rebuilt_at = async |generation: u64| {
                let started = tokio::time::Instant::now();
                while auth.generation() < generation {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                started.elapsed().as_secs_f64()
            };
            let refuse = || auth.on_error(&KafkaError::Global(RDKafkaErrorCode::SSL), "rotated");
            refuse();
            let four_rounds = rebuilt_at(4).await;
            assert!(four_rounds > 50.0, "{four_rounds}");

            if is_fatal {
                auth.end("lost count", auth.generation());
            } else {
                auth.mark_proven();
                tokio::time::sleep(Duration::from_secs(1)).await;
                refuse();
            }
            let next = rebuilt_at(5).await;
            assert!(next < 7.0, "fatal {is_fatal}: {next}");
            if is_fatal {
                auth.replaced();
                auth.end("lost count", auth.generation());
                let again = rebuilt_at(6).await;
                assert!(again > 7.5, "{again}");
            }
            stop.cancel();
            watch.await.expect("the watch ends");
        }
    }

    /// The first rebuild after quiet is about 5 s away, whatever wait was under way and
    /// however many fatal errors came with no rebuild. The next one waits longer.
    #[tokio::test(start_paused = true)]
    async fn a_rebuild_waits_on_no_earlier_failure() {
        let auth = Arc::new(classify::AuthState::default());
        let stop = tokio_util::sync::CancellationToken::new();
        let grace = Duration::from_secs(120);
        let watch = tokio::spawn(refusal_watch(Arc::clone(&auth), None, grace, stop.clone()));
        let rebuild = async |generation: u64| {
            let started = tokio::time::Instant::now();
            auth.end("lost count", auth.generation());
            while auth.generation() < generation {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            auth.replaced();
            started.elapsed().as_secs_f64()
        };
        // A run of failures opens a wait of the grace, and a success ends the run.
        auth.mark_proven();
        auth.on_error(&KafkaError::Global(RDKafkaErrorCode::SSL), "broker restart");
        tokio::time::sleep(Duration::from_secs(1)).await;
        auth.mark_proven();
        for _ in 0..3 {
            auth.end("lost count", auth.generation());
            tokio::time::sleep(Duration::from_secs(1)).await;
            auth.replaced();
            tokio::time::sleep(Duration::from_secs(20)).await;
        }
        let first = rebuild(1).await;
        tokio::time::sleep(Duration::from_secs(20)).await;
        let waits = [first, rebuild(2).await];
        assert!(waits[0] < 7.0 && waits[1] > 7.5, "{waits:?}");
        tokio::time::sleep(REBUILD_QUIET).await;
        let after_quiet = rebuild(3).await;
        assert!(after_quiet < 7.0, "{after_quiet}");
        stop.cancel();
        watch.await.expect("the watch ends");
    }

    /// A missing destination backpressures and fails readiness while nothing
    /// else delivers. A delivery elsewhere restores readiness and leaves the
    /// topic listed, and only a delivery to that topic clears it.
    #[tokio::test]
    async fn a_missing_destination_is_listed_until_it_is_written() {
        let transport = KafkaTransport::sender(&unreachable_config())
            .await
            .expect("a sender constructs broker-free");
        let missing = KafkaError::MessageProduction(RDKafkaErrorCode::UnknownTopicOrPartition);
        let delivered = |topic: &str| {
            transport.delivery_result(
                topic,
                10,
                Ok(rdkafka::producer::future_producer::Delivery {
                    partition: 0,
                    offset: 0,
                    timestamp: rdkafka::Timestamp::NotAvailable,
                }),
                0,
            )
        };

        assert!(
            transport
                .failure_result("absent", 10, &missing)
                .is_backpressured()
        );
        assert!(
            !transport.is_healthy(),
            "a missing destination fails readiness"
        );
        assert!(transport.is_destination_missing("absent"));
        assert!(
            !transport.is_destination_missing("never-sent"),
            "a topic never sent to is not missing"
        );
        assert!(delivered("other").is_ok());
        assert!(transport.is_healthy(), "another topic delivers");
        assert_eq!(
            transport.missing_destinations(),
            ["absent"],
            "another topic's delivery leaves it missing"
        );
        assert!(
            transport.is_destination_missing("absent")
                && !transport.is_destination_missing("other"),
            "another topic's delivery leaves it missing"
        );
        assert!(delivered("absent").is_ok());
        assert_eq!(
            transport.missing_destinations(),
            Vec::<String>::new(),
            "a delivery to it clears it"
        );
        assert!(!transport.is_destination_missing("absent"));
    }

    #[test]
    fn block_result_is_ok_only_when_every_record_is_sent_or_dropped() {
        assert!(block_result(Vec::new()).is_ok(), "an empty block is Ok");
        assert!(
            block_result(vec![
                SendResult::Ok,
                SendResult::FilteredDlq,
                SendResult::Ok
            ])
            .is_filtered_dlq(),
            "a dead-lettered record is handled but never answered as sent"
        );
        // One unconfirmed record among a thousand confirmed ones fails the
        // block, so the caller retries it rather than committing past it.
        let mut results: Vec<SendResult> = (0..999).map(|_| SendResult::Ok).collect();
        results.push(SendResult::Backpressured);
        assert!(block_result(results).is_backpressured());
    }

    #[test]
    fn block_result_reports_the_first_failure_in_record_order() {
        let first_backpressured = block_result(vec![
            SendResult::Ok,
            SendResult::Backpressured,
            SendResult::Fatal(TransportError::Closed),
        ]);
        assert!(first_backpressured.is_backpressured());

        let first_fatal = block_result(vec![
            SendResult::FilteredDlq,
            SendResult::Fatal(TransportError::Closed),
            SendResult::Backpressured,
        ]);
        assert!(first_fatal.is_fatal());
    }

    /// `send_batch` answers the fold of what `send_batch_each` answers, and both
    /// answer a closed transport and an empty block alike.
    #[tokio::test]
    async fn send_batch_folds_what_send_batch_each_answers_per_record() {
        let config = KafkaConfig {
            filters_out: vec![
                crate::transport::filter::FilterRule {
                    expression: "has(drop_me)".to_string(),
                    action: crate::transport::filter::FilterAction::Drop,
                },
                crate::transport::filter::FilterRule {
                    expression: "has(dead)".to_string(),
                    action: crate::transport::filter::FilterAction::Dlq,
                },
            ],
            ..unreachable_config()
        };
        let transport = KafkaTransport::new(&config).await.expect("construct");
        let records = [
            batch_record(b"{\"drop_me\":1}"),
            batch_record(b"{\"dead\":1}"),
            batch_record(b"{\"drop_me\":2}"),
        ];

        let each = transport.send_batch_each(&records).await;
        let each: Vec<String> = each.iter().map(|result| format!("{result:?}")).collect();
        assert_eq!(each, ["Ok", "FilteredDlq", "Ok"]);
        assert!(transport.send_batch(&records).await.is_filtered_dlq());
        assert!(transport.send_batch_each(&[]).await.is_empty());

        transport.close().await.expect("close");
        let closed = transport.send_batch_each(&records).await;
        assert_eq!(closed.len(), records.len());
        assert!(
            closed
                .iter()
                .all(|r| matches!(r, SendResult::Fatal(TransportError::Closed))),
            "{closed:?}"
        );
        assert!(transport.send_batch(&records).await.is_fatal());
    }

    /// A producer queue that holds one record refuses the second for the whole
    /// queue-full wait, which stops the block: the third record is never
    /// offered and still gets an answer.
    #[tokio::test]
    async fn send_batch_each_answers_the_records_a_refused_enqueue_left_unoffered() {
        let config = unreachable_config()
            .with_override("queue.buffering.max.messages", "1")
            .with_override("message.timeout.ms", "6000");
        let transport = KafkaTransport::new(&config).await.expect("construct");
        let records = [
            batch_record(b"{\"a\":1}"),
            batch_record(b"{\"a\":2}"),
            batch_record(b"{\"a\":3}"),
        ];
        let each =
            tokio::time::timeout(Duration::from_secs(30), transport.send_batch_each(&records))
                .await
                .expect("the delivery report must arrive once message.timeout.ms expires");
        assert_eq!(each.len(), records.len(), "{each:?}");
        assert!(each.iter().all(SendResult::is_backpressured), "{each:?}");
    }

    #[tokio::test]
    async fn send_batch_of_nothing_is_ok_and_after_close_is_fatal() {
        let transport = KafkaTransport::new(&unreachable_config())
            .await
            .expect("a producer-only transport constructs broker-free");
        assert!(transport.send_batch(&[]).await.is_ok());

        transport.close().await.expect("close");
        let result = transport.send_batch(&[batch_record(b"{\"a\":1}")]).await;
        std::assert_matches!(
            result,
            SendResult::Fatal(TransportError::Closed),
            "a closed transport must refuse the block, got {result:?}"
        );
    }

    /// Filtered records never reach the producer: with no broker, a
    /// `FilteredDlq` answer inside the deadline means no record was queued, and
    /// the block's `dlq` record makes that answer `FilteredDlq`, not `Ok`.
    #[tokio::test]
    async fn send_batch_filters_every_record_before_queueing_it() {
        let config = KafkaConfig {
            filters_out: vec![
                crate::transport::filter::FilterRule {
                    expression: "has(drop_me)".to_string(),
                    action: crate::transport::filter::FilterAction::Drop,
                },
                crate::transport::filter::FilterRule {
                    expression: "has(dead)".to_string(),
                    action: crate::transport::filter::FilterAction::Dlq,
                },
            ],
            ..unreachable_config()
        };
        let transport = KafkaTransport::new(&config).await.expect("construct");
        let records = [
            batch_record(b"{\"drop_me\":1}"),
            batch_record(b"{\"dead\":1}"),
            batch_record(b"{\"drop_me\":2}"),
        ];
        let result = tokio::time::timeout(Duration::from_secs(5), transport.send_batch(&records))
            .await
            .expect("a filtered record was queued and waited on a broker that does not exist");
        assert!(
            result.is_filtered_dlq(),
            "filtered records are handled, got {result:?}"
        );
    }

    /// A record the broker never confirms fails the block, and the filtered
    /// records beside it cannot mask that.
    #[tokio::test]
    async fn send_batch_is_not_ok_when_a_delivery_fails() {
        let config = KafkaConfig {
            filters_out: vec![crate::transport::filter::FilterRule {
                expression: "has(drop_me)".to_string(),
                action: crate::transport::filter::FilterAction::Drop,
            }],
            ..unreachable_config()
        }
        .with_override("message.timeout.ms", "1000");
        let transport = KafkaTransport::new(&config).await.expect("construct");
        let records = [
            batch_record(b"{\"drop_me\":1}"),
            batch_record(b"{\"a\":1}"),
            batch_record(b"{\"drop_me\":2}"),
            batch_record(b"{\"a\":2}"),
        ];
        let result = tokio::time::timeout(Duration::from_secs(20), transport.send_batch(&records))
            .await
            .expect("the delivery reports must arrive once message.timeout.ms expires");
        assert!(
            result.is_backpressured(),
            "an unconfirmed record must fail the block as retryable, got {result:?}"
        );
    }

    #[test]
    fn test_tuning_constants() {
        assert_eq!(tuning::DEFAULT_BATCH_SIZE, 10_000);
        assert_eq!(tuning::MAX_DRAIN_MS, 100);
        assert_eq!(tuning::POLL_TIMEOUT_MS, 50);
    }

    #[test]
    fn test_get_or_insert_topic_cached() {
        let mut map = HashMap::new();
        map.insert("events".to_string(), Arc::from("events"));
        let cache = parking_lot::RwLock::new(map);

        let arc1 = get_or_insert_topic(&cache, "events");
        let arc2 = get_or_insert_topic(&cache, "events");

        // Should return same Arc (pointer equality)
        assert!(Arc::ptr_eq(&arc1, &arc2));
    }

    #[test]
    fn test_get_or_insert_topic_new() {
        let cache = parking_lot::RwLock::new(HashMap::new());

        let arc = get_or_insert_topic(&cache, "new-topic");
        assert_eq!(&*arc, "new-topic");
        assert!(cache.read().contains_key("new-topic"));
        // Insert persists across calls (the previous per-recv clone lost it).
        let arc2 = get_or_insert_topic(&cache, "new-topic");
        assert!(Arc::ptr_eq(&arc, &arc2));
    }

    #[test]
    fn test_kafka_config_defaults() {
        let config = KafkaConfig::default();
        assert!(!config.enable_auto_commit); // Manual commit
    }

    #[tokio::test]
    async fn test_topic_refresh_check_changed_detects_updates() {
        // Simulate the watch channel that TopicRefreshHandle uses internally
        let (tx, rx) = tokio::sync::watch::channel(vec!["events_load".to_string()]);

        let mut handle = topic_resolver::TopicRefreshHandle::new_for_test(rx);

        // Initially no change (first check sees initial value as "no change")
        assert!(handle.check_changed().is_none());

        tx.send(vec!["events_load".to_string(), "logs_load".to_string()])
            .unwrap();

        // A pending update yields the new list.
        let changed = handle.check_changed();
        assert!(changed.is_some());
        let topics = changed.unwrap();
        assert_eq!(topics.len(), 2);
        assert!(topics.contains(&"logs_load".to_string()));

        // No further change -> None.
        assert!(handle.check_changed().is_none());
    }

    // --- recv-arena: build_batch_from_spans -------------------------------
    //
    // These de-risk the recv-arena WITHOUT a live broker: they prove the free
    // function rebuilds messages as zero-copy slices into one shared arena.

    /// Assert that `slice` is a zero-copy view INTO `blob` (a refcounted slice,
    /// not a fresh allocation): its byte range must fall within `blob`'s range.
    /// Mirrors the helper in `work_batch.rs` tests.
    fn assert_within(slice: &bytes::Bytes, blob: &bytes::Bytes) {
        let blob_start = blob.as_ptr() as usize;
        let blob_end = blob_start + blob.len();
        let slice_start = slice.as_ptr() as usize;
        let slice_end = slice_start + slice.len();
        assert!(
            slice_start >= blob_start && slice_end <= blob_end,
            "slice [{slice_start:#x}, {slice_end:#x}) is not within arena \
             [{blob_start:#x}, {blob_end:#x}) -- it is a copy, not a view"
        );
    }

    /// Build an arena + spans by appending payloads back-to-back, exactly as
    /// the poll arms do, returning the frozen arena and the spans.
    fn arena_with(payloads: &[&[u8]]) -> (bytes::Bytes, Vec<Span>) {
        let mut arena: Vec<u8> = Vec::new();
        let mut spans: Vec<Span> = Vec::new();
        for (i, p) in payloads.iter().enumerate() {
            let start = arena.len();
            arena.extend_from_slice(p);
            let end = arena.len();
            let offset = i64::try_from(i).expect("test index fits i64");
            spans.push(Span {
                key: Some(Arc::from("events")),
                token: KafkaToken::new(Arc::from("events"), 0, offset),
                timestamp_ms: Some(1_000 + offset),
                format: PayloadFormat::Auto,
                range: start..end,
                rebalances: 0,
                headers: Vec::new(),
            });
        }
        (bytes::Bytes::from(arena), spans)
    }

    /// A span's headers reach its message, each message its own.
    #[test]
    fn build_batch_gives_each_message_its_own_headers() {
        let (arena, mut spans) = arena_with(&[b"a", b"b", b"c"]);
        spans[0].headers = vec![(Arc::from("tenant"), bytes::Bytes::from_static(b"t1"))];
        spans[2].headers = vec![
            (Arc::from("bin"), bytes::Bytes::from_static(&[0xff, 0x00])),
            (Arc::from("tenant"), bytes::Bytes::new()),
        ];
        let want: Vec<Vec<crate::transport::Header>> =
            spans.iter().map(|s| s.headers.clone()).collect();
        let msgs = build_batch_from_spans(arena, spans);
        let got: Vec<_> = msgs.into_iter().map(|m| m.headers).collect();
        assert_eq!(got, want);
    }

    #[test]
    fn build_batch_payloads_match_and_in_order() {
        let payloads: &[&[u8]] = &[b"{\"a\":1}", b"hello world", b"[1,2,3]"];
        let (arena, spans) = arena_with(payloads);
        let msgs = build_batch_from_spans(arena, spans);

        assert_eq!(msgs.len(), 3);
        for (i, expected) in payloads.iter().enumerate() {
            assert_eq!(msgs[i].payload.as_ref(), *expected, "payload {i} mismatch");
            // Metadata carried through the span, in order.
            let offset = i64::try_from(i).expect("test index fits i64");
            assert_eq!(msgs[i].token.offset, offset);
            assert_eq!(msgs[i].timestamp_ms, Some(1_000 + offset));
        }
    }

    #[test]
    fn build_batch_payloads_are_views_into_shared_arena() {
        let payloads: &[&[u8]] = &[b"first-record", b"second", b"third-payload-xyz"];
        let (arena, spans) = arena_with(payloads);
        // Keep a clone of the arena Bytes to compare pointer ranges against.
        let arena_ref = arena.clone();
        let msgs = build_batch_from_spans(arena, spans);

        // (b) every payload pointer lies WITHIN the arena -- zero-copy slicing,
        // not copies. This is the core recv-arena contract.
        for m in &msgs {
            assert_within(&m.payload, &arena_ref);
        }
        // All records share the SAME backing allocation (one arena).
        let base = arena_ref.as_ptr() as usize;
        for m in &msgs {
            let off = m.payload.as_ptr() as usize - base;
            assert!(off < arena_ref.len() || m.payload.is_empty());
        }
    }

    #[test]
    fn build_batch_empty_payload_span_yields_empty_slice() {
        // (c) a record with an empty payload (start == end) -> empty slice.
        let payloads: &[&[u8]] = &[b"before", b"", b"after"];
        let (arena, spans) = arena_with(payloads);
        let msgs = build_batch_from_spans(arena, spans);

        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0].payload.as_ref(), b"before");
        assert!(
            msgs[1].payload.is_empty(),
            "empty span must yield empty slice"
        );
        assert_eq!(msgs[2].payload.as_ref(), b"after");
    }

    #[test]
    fn build_batch_no_spans_yields_empty_batch() {
        // (d) empty spans -> empty batch (the empty-poll early-return path).
        let msgs = build_batch_from_spans(bytes::Bytes::new(), Vec::new());
        assert!(msgs.is_empty());
    }

    #[test]
    fn build_batch_preserves_key_token_format() {
        let (arena, mut spans) = arena_with(&[b"{\"k\":1}"]);
        // Override the single span's format to assert it is carried through.
        spans[0].format = PayloadFormat::Json;
        let msgs = build_batch_from_spans(arena, spans);
        assert_eq!(msgs[0].key.as_deref(), Some("events"));
        assert_eq!(msgs[0].token.topic.as_ref(), "events");
        assert_eq!(msgs[0].format, PayloadFormat::Json);
    }

    // --- Byte-aware recv-arena stop (broker-free) -------------------------
    //
    // The drain loop itself is a librdkafka poll loop (needs a broker), but the
    // byte-budget STOP decision is a pure predicate extracted as
    // `arena_byte_limit_reached`. These prove it stops the governed poll near
    // the budget AND honours the one-oversized-record floor, WITHOUT a broker.

    #[test]
    fn arena_stop_record_bounded_when_no_byte_cap() {
        // No byte cap (bare recv path) -> never stop on bytes, however large.
        assert!(!arena_byte_limit_reached(10_000_000, 5, None));
        assert!(!arena_byte_limit_reached(0, 0, None));
    }

    #[test]
    fn arena_stop_floors_at_one_record() {
        // Byte cap reached but ZERO records drained yet -> do NOT stop. The
        // floor guarantees an oversized record (bigger than the whole budget) is
        // still admitted as its own poll, so the loop never stalls forever.
        assert!(
            !arena_byte_limit_reached(50_000, 0, Some(1024)),
            "floor: must take at least one record before a byte cap can stop"
        );
    }

    #[test]
    fn arena_stop_when_cap_reached_with_records() {
        // >= 1 record AND arena at/over the cap -> stop the governed poll.
        assert!(
            arena_byte_limit_reached(1024, 1, Some(1024)),
            "arena_len == cap with a record present -> stop"
        );
        assert!(
            arena_byte_limit_reached(2048, 3, Some(1024)),
            "arena_len > cap with records present -> stop"
        );
        // Under the cap with records present -> keep draining.
        assert!(
            !arena_byte_limit_reached(512, 2, Some(1024)),
            "arena_len < cap -> keep draining toward the budget"
        );
    }

    /// The arena is sized to a byte cap up to the ceiling, and to the record
    /// estimate with no cap or one above it. `u64::MAX` means no limit, so it
    /// must not size the arena. A gate's cap only makes it smaller.
    #[test]
    fn the_arena_hint_follows_the_cap_and_saturates_above_the_ceiling() {
        const SLICE: u64 = 4 << 20;
        const SLICE_ARENA: usize = (4 << 20) + 256;
        let cases: [(&str, Option<u64>, Option<u64>, usize); 10] = [
            ("no cap", None, None, 2_560),
            ("a small cap", Some(1024), None, 1_280),
            (
                "the governed maximum",
                Some(128 << 20),
                None,
                (128 << 20) + 256,
            ),
            (
                "the ceiling",
                Some(ARENA_HINT_CEILING),
                None,
                (1 << 30) + 256,
            ),
            ("above it", Some(ARENA_HINT_CEILING + 1), None, 2_560),
            ("u64::MAX", Some(u64::MAX), None, 2_560),
            ("a gate and no cap", None, Some(512 << 20), 2_560),
            (
                "a gate under the cap",
                Some(16 << 20),
                Some(SLICE),
                SLICE_ARENA,
            ),
            ("a gate over the cap", Some(1024), Some(SLICE), 1_280),
            ("a gate, no limit", Some(u64::MAX), Some(SLICE), 2_560),
        ];
        for (name, cap, gate, want) in cases {
            assert_eq!(arena_hint(cap, gate, 10), want, "{name}");
        }
    }

    // --- Highest-offset-per-partition commit list -------------------------
    //
    // The ack barrier commits the HIGHEST offset per partition (cumulative,
    // Kafka "commit up to N"). These prove the fold is correct WITHOUT a live
    // broker -- broker-free, exactly as the recv-arena tests above.

    #[test]
    fn highest_offsets_picks_max_per_partition() {
        let topic: Arc<str> = Arc::from("events");
        // Out-of-order offsets across two partitions: p0 sees {5, 2, 9, 7},
        // p1 sees {3, 1}. Highest per partition: p0 -> 9, p1 -> 3.
        let tokens = vec![
            KafkaToken::new(Arc::clone(&topic), 0, 5),
            KafkaToken::new(Arc::clone(&topic), 1, 3),
            KafkaToken::new(Arc::clone(&topic), 0, 2),
            KafkaToken::new(Arc::clone(&topic), 0, 9),
            KafkaToken::new(Arc::clone(&topic), 1, 1),
            KafkaToken::new(Arc::clone(&topic), 0, 7),
        ];
        let map = highest_offsets_per_partition(&tokens);
        assert_eq!(map.len(), 2, "two partitions");
        assert_eq!(
            map.get(&(Arc::clone(&topic), 0)),
            Some(&9),
            "partition 0 keeps the highest offset 9, not the last-seen 7"
        );
        assert_eq!(
            map.get(&(Arc::clone(&topic), 1)),
            Some(&3),
            "partition 1 keeps the highest offset 3"
        );
    }

    #[test]
    fn highest_offsets_separates_distinct_topics() {
        let a: Arc<str> = Arc::from("topic-a");
        let b: Arc<str> = Arc::from("topic-b");
        // Same partition number on two topics must NOT collide.
        let tokens = vec![
            KafkaToken::new(Arc::clone(&a), 0, 10),
            KafkaToken::new(Arc::clone(&b), 0, 4),
            KafkaToken::new(Arc::clone(&a), 0, 11),
        ];
        let map = highest_offsets_per_partition(&tokens);
        assert_eq!(map.len(), 2, "two (topic, partition) keys");
        assert_eq!(map.get(&(a, 0)), Some(&11));
        assert_eq!(map.get(&(b, 0)), Some(&4));
    }

    #[test]
    fn highest_offsets_empty_tokens_yield_empty_map() {
        let map = highest_offsets_per_partition(&[]);
        assert!(map.is_empty());
    }

    #[test]
    fn build_commit_tpl_stores_highest_plus_one() {
        let topic: Arc<str> = Arc::from("events");
        let tokens = vec![
            KafkaToken::new(Arc::clone(&topic), 0, 5),
            KafkaToken::new(Arc::clone(&topic), 0, 9),
            KafkaToken::new(Arc::clone(&topic), 1, 3),
        ];
        let tpl = build_commit_tpl(&tokens).expect("valid tpl");
        // Next-to-read offset is highest + 1: p0 -> 10, p1 -> 4.
        let e0 = tpl
            .find_partition("events", 0)
            .expect("partition 0 present");
        assert_eq!(
            e0.offset(),
            Offset::Offset(10),
            "p0 commits highest(9) + 1 = 10 (next-to-read)"
        );
        let e1 = tpl
            .find_partition("events", 1)
            .expect("partition 1 present");
        assert_eq!(
            e1.offset(),
            Offset::Offset(4),
            "p1 commits highest(3) + 1 = 4 (next-to-read)"
        );
    }

    // --- partition_limited diagnostic + gate wiring -----------------------

    #[cfg(feature = "governor")]
    #[test]
    fn partition_limited_truth_table() {
        // members >= partitions && lag > 0 -> limited.
        assert!(
            partition_limited(4, 4, 10),
            "equal members+partitions, lag>0"
        );
        assert!(partition_limited(6, 4, 1), "more members than partitions");

        // members < partitions -> headroom to scale out, NOT limited.
        assert!(
            !partition_limited(2, 4, 10),
            "fewer members -> can scale out"
        );

        // lag == 0 -> no backlog, not limited even when over-provisioned.
        assert!(!partition_limited(8, 4, 0), "no lag -> not limited");

        // partitions == 0 (no topic info) -> never a false positive.
        assert!(
            !partition_limited(4, 0, 10),
            "no partition info -> not limited"
        );
        assert!(!partition_limited(0, 0, 0), "all zero -> not limited");
    }

    #[cfg(feature = "governor")]
    #[test]
    fn partition_limited_warn_dedups_within_window() {
        use std::time::{Duration, Instant};

        let diag = PartitionLimitedDiagnostic {
            last_warn: parking_lot::Mutex::new(None),
            cooldown: Duration::from_mins(5),
        };
        let t0 = Instant::now();

        // First call in the window -> warns.
        assert!(diag.should_warn_at(t0), "first warning fires");
        // Same window -> suppressed.
        assert!(
            !diag.should_warn_at(t0 + Duration::from_secs(10)),
            "second warning within cooldown is suppressed"
        );
        assert!(
            !diag.should_warn_at(t0 + Duration::from_secs(299)),
            "still within cooldown -> suppressed"
        );
        // Past the cooldown -> warns again exactly once.
        assert!(
            diag.should_warn_at(t0 + Duration::from_secs(301)),
            "after cooldown the warning re-fires once"
        );
        assert!(
            !diag.should_warn_at(t0 + Duration::from_secs(305)),
            "new window re-armed; immediate repeat suppressed"
        );
    }

    /// The Kafka gate actuator drives pause/resume EXACTLY ONCE per edge
    /// through an `InboundGate`, broker-free. We prove the EDGE wiring (the
    /// risky part) with a counting actuator. The live consumer pause/resume
    /// path is left to a broker integration test. The `recv` gate
    /// hook is verified `None`-default no-op by every existing recv test.
    #[cfg(feature = "governor")]
    #[test]
    fn inbound_gate_edge_wiring_drives_actuator_once_per_edge() {
        use crate::governor::{Admit, GateActuator, Hysteresis, InboundGate, UnifiedPressure};
        use crate::governor::{Pressure, PressureSource};
        use std::sync::atomic::{AtomicU64, AtomicUsize};

        struct MockSource(AtomicU64);
        impl PressureSource for MockSource {
            fn name(&self) -> &'static str {
                "mock"
            }
            fn sample(&self) -> Pressure {
                Pressure::new(f64::from_bits(self.0.load(Ordering::Relaxed)))
            }
            fn is_hard(&self) -> bool {
                true
            }
        }

        struct Counter {
            pauses: AtomicUsize,
            resumes: AtomicUsize,
        }
        struct Forward(Arc<Counter>);
        impl GateActuator for Forward {
            fn pause(&self) {
                self.0.pauses.fetch_add(1, Ordering::Relaxed);
            }
            fn resume(&self) {
                self.0.resumes.fetch_add(1, Ordering::Relaxed);
            }
        }

        let src = Arc::new(MockSource(AtomicU64::new(0.1_f64.to_bits())));
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::clone(&src) as Arc<dyn PressureSource>],
            Hysteresis::new(0.80, 0.65).expect("valid band"),
        ));
        let counter = Arc::new(Counter {
            pauses: AtomicUsize::new(0),
            resumes: AtomicUsize::new(0),
        });
        let gate = InboundGate::new(
            Arc::clone(&pressure),
            Box::new(Forward(Arc::clone(&counter))),
        );

        // Low -> open, no calls.
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert_eq!(counter.pauses.load(Ordering::Relaxed), 0);

        // Rising edge -> pause once even across repeated evaluates.
        src.0.store(0.95_f64.to_bits(), Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(
            counter.pauses.load(Ordering::Relaxed),
            1,
            "pause once per edge"
        );

        // Falling edge -> resume once.
        src.0.store(0.10_f64.to_bits(), Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert_eq!(
            counter.resumes.load(Ordering::Relaxed),
            1,
            "resume once per edge"
        );
    }

    #[test]
    fn test_subscribed_topics_rwlock_update() {
        // Verify the RwLock pattern used in recv() for subscribed_topics
        let topics = parking_lot::RwLock::new(vec!["events_load".to_string()]);

        // Read path (Debug, metrics)
        assert_eq!(topics.read().len(), 1);

        // Write path (after topic refresh re-subscribe)
        *topics.write() = vec!["events_load".to_string(), "logs_load".to_string()];
        assert_eq!(topics.read().len(), 2);
        assert_eq!(topics.read()[1], "logs_load");
    }

    /// A broker-free, armed transport: no topics, so it never subscribes.
    async fn armed_without_a_broker() -> KafkaTransport {
        let transport = KafkaTransport::new(&KafkaConfig::for_testing(
            "127.0.0.1:1",
            "revoke-test",
            Vec::new(),
        ))
        .await
        .expect("broker-free kafka transport");
        transport.acks.arm();
        transport
    }

    fn tokens(partition: i32, offsets: std::ops::Range<i64>) -> Vec<KafkaToken> {
        offsets
            .map(|offset| KafkaToken::new(Arc::from("events"), partition, offset))
            .collect()
    }

    /// Serve a rebalance on `transport`'s context, as librdkafka does inside
    /// a poll.
    fn serve(transport: &KafkaTransport, revoke: bool, partition: i32) {
        use rdkafka::consumer::{ConsumerContext, Rebalance};
        let mut list = TopicPartitionList::new();
        list.add_partition("events", partition);
        let rebalance = if revoke {
            Rebalance::Revoke(&list)
        } else {
            Rebalance::Assign(&list)
        };
        let consumer = transport.consumer();
        consumer.context().pre_rebalance(&consumer, &rebalance);
    }

    /// A record of `token`, polled now: it carries the rebalances served so far.
    fn polled(transport: &KafkaTransport, token: KafkaToken) -> Span {
        Span {
            key: Some(Arc::clone(&token.topic)),
            token,
            timestamp_ms: None,
            format: PayloadFormat::Auto,
            range: 0..0,
            rebalances: transport.consumer().context().rebalances(),
            headers: Vec::new(),
        }
    }

    /// The tail of a `recv`: apply the job's rebalances, then leave out what
    /// was read before a revoke and hold the rest.
    fn settle(transport: &KafkaTransport, mut spans: Vec<Span>) -> Vec<KafkaToken> {
        let revoked_at = transport
            .acks
            .rebalanced(transport.consumer().context().take_rebalanced());
        drop_read_before_revoke(&mut spans, &revoked_at);
        let kept: Vec<KafkaToken> = spans.into_iter().map(|s| s.token).collect();
        transport.acks.register(kept.iter().map(|t| (t, 10)));
        kept
    }

    fn committed_to(
        transport: &KafkaTransport,
        released: &[KafkaToken],
        partition: i32,
    ) -> Vec<i64> {
        let targets = transport
            .acks
            .release_now(released, DeliveryStatus::Delivered);
        transport.acks.committed(&targets);
        targets
            .into_iter()
            .filter(|((_, p), _)| *p == partition)
            .map(|(_, next)| next)
            .collect()
    }

    /// A revoke librdkafka reports during a poll ends the transport's hold on
    /// that partition's offsets once the poll returns.
    #[tokio::test]
    async fn a_recv_after_a_revoke_holds_nothing_for_the_revoked_partition() {
        let transport = armed_without_a_broker().await;
        let withheld = tokens(0, 0..10);
        transport.acks.register(withheld.iter().map(|t| (t, 10)));
        transport.acks.withhold(&withheld);

        serve(&transport, true, 0);
        assert_eq!(
            transport.acks.held().count,
            10,
            "held until the poll the revoke arrived in returns"
        );

        // Whatever the broker-free poll returns, the revoke it carried is applied.
        let _ = transport.recv(10).await;
        assert_eq!(transport.acks.held().count, 0);
        assert_eq!(
            transport.consumer().context().take_rebalanced(),
            [] as [(u64, crate::transport::kafka::metrics::Rebalanced); 0]
        );
    }

    /// Records of a partition read in the same poll job as its revoke, after
    /// an Errored block on it: the revoke took the Errored floor away, so
    /// neither they nor anything else commit the partition until it is
    /// assigned again.
    #[tokio::test]
    async fn records_read_in_the_job_that_revokes_their_partition_commit_nothing() {
        let transport = armed_without_a_broker().await;
        let withheld = tokens(0, 0..10);
        transport.acks.register(withheld.iter().map(|t| (t, 10)));
        transport.acks.withhold(&withheld);

        let later = tokens(0, 10..15);
        let mut job: Vec<Span> = later
            .iter()
            .map(|t| polled(&transport, t.clone()))
            .collect();
        serve(&transport, true, 0);
        job.push(polled(&transport, tokens(1, 0..1).remove(0)));
        let handed_out = settle(&transport, job);
        assert_eq!(
            handed_out.iter().map(|t| t.partition).collect::<Vec<_>>(),
            vec![1],
            "partition 0's records read before its revoke are its next owner's"
        );

        assert!(
            committed_to(&transport, &later, 0).is_empty(),
            "no commit of partition 0 past its Errored floor"
        );
        assert_eq!(committed_to(&transport, &handed_out, 1), vec![1]);

        serve(&transport, false, 0);
        let read_again = settle(
            &transport,
            tokens(0, 0..10)
                .into_iter()
                .map(|t| polled(&transport, t))
                .collect(),
        );
        assert_eq!(
            committed_to(&transport, &read_again, 0),
            vec![10],
            "assigned again, it commits what it reads again"
        );
    }

    /// Revoked and assigned back inside one job, as the eager protocol does:
    /// what was read before the revoke is left out, and what was read after is
    /// held from where the consumer reads again.
    #[tokio::test]
    async fn a_revoke_and_reassign_in_one_job_keeps_only_what_was_read_after() {
        let transport = armed_without_a_broker().await;
        let withheld = tokens(0, 0..10);
        transport.acks.register(withheld.iter().map(|t| (t, 10)));
        transport.acks.withhold(&withheld);

        let mut job: Vec<Span> = tokens(0, 10..15)
            .into_iter()
            .map(|t| polled(&transport, t))
            .collect();
        serve(&transport, true, 0);
        serve(&transport, false, 0);
        job.extend(tokens(0, 0..3).into_iter().map(|t| polled(&transport, t)));
        let handed_out = settle(&transport, job);

        assert_eq!(
            handed_out.iter().map(|t| t.offset).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );
        assert_eq!(
            committed_to(&transport, &handed_out, 0),
            vec![3],
            "the commit follows what was read again, never past 3"
        );
    }

    /// A broker-free transport nothing arms, as a hand-rolled loop leaves it.
    async fn unarmed_without_a_broker() -> KafkaTransport {
        KafkaTransport::new(&KafkaConfig::for_testing(
            "127.0.0.1:1",
            "lease-test",
            Vec::new(),
        ))
        .await
        .expect("broker-free kafka transport")
    }

    /// A lease runs from the assignment to the revoke. Given back, the same
    /// partition is under a new lease, so a record read under the old one is
    /// never taken for one read again.
    #[tokio::test]
    async fn a_lease_lasts_from_an_assignment_to_the_revoke_that_ends_it() {
        let transport = unarmed_without_a_broker().await;
        assert_eq!(transport.lease("events", 0), None, "nothing assigned yet");

        serve(&transport, false, 0);
        let first = transport.lease("events", 0).expect("assigned");
        assert!(transport.holds("events", 0, first));
        assert!(!transport.holds("events", 1, first), "another partition");
        assert!(!transport.holds("other", 0, first), "another topic");

        serve(&transport, false, 1);
        assert!(
            transport.holds("events", 0, first),
            "an incremental assignment of another partition leaves this lease"
        );

        serve(&transport, true, 0);
        assert!(!transport.holds("events", 0, first), "revoked");
        assert_eq!(transport.lease("events", 0), None);
        assert!(transport.lease("events", 1).is_some(), "partition 1 kept");

        serve(&transport, false, 0);
        let second = transport.lease("events", 0).expect("given back");
        assert_ne!(first, second, "given back is a new lease");
        assert!(!transport.holds("events", 0, first));
        assert!(transport.holds("events", 0, second));
    }

    /// A rebuilt consumer rejoins and reads every partition again from the
    /// committed offset, so what the old client read is under no lease the
    /// new one holds, even where the two number their assignments alike.
    #[tokio::test]
    async fn a_rebuilt_consumer_holds_its_partitions_under_new_leases() {
        let transport = unarmed_without_a_broker().await;
        serve(&transport, false, 0);
        let before = transport.lease("events", 0).expect("assigned");

        transport
            .rebuild_consumer(ConsumerProtocol::Classic, "test rebuild")
            .await
            .expect("broker-free rebuild");
        assert_eq!(
            transport.lease("events", 0),
            None,
            "the new client holds nothing yet"
        );
        assert!(!transport.holds("events", 0, before));

        // The new client's first assignment takes the old one's number.
        serve(&transport, false, 0);
        let after = transport
            .lease("events", 0)
            .expect("assigned to the new client");
        assert_ne!(before, after);
        assert!(!transport.holds("events", 0, before));
        assert!(transport.holds("events", 0, after));
    }

    /// Unarmed as armed, a record read before a revoke of its partition in the
    /// same poll is left out and counted, and one read after it is kept.
    #[tokio::test]
    async fn an_unarmed_receive_leaves_out_what_was_read_before_a_revoke() {
        let transport = unarmed_without_a_broker().await;
        serve(&transport, false, 0);
        serve(&transport, false, 1);

        let mut job: Vec<Span> = tokens(0, 10..15)
            .into_iter()
            .map(|t| polled(&transport, t))
            .collect();
        job.push(polled(&transport, tokens(1, 0..1).remove(0)));
        serve(&transport, true, 0);
        serve(&transport, false, 0);
        job.extend(tokens(0, 0..3).into_iter().map(|t| polled(&transport, t)));

        let revoked_at = transport
            .acks
            .rebalanced(transport.consumer().context().take_rebalanced());
        assert_eq!(drop_read_before_revoke(&mut job, &revoked_at), 5);
        let kept: Vec<(i32, i64)> = job
            .iter()
            .map(|s| (s.token.partition, s.token.offset))
            .collect();
        assert_eq!(kept, vec![(1, 0), (0, 0), (0, 1), (0, 2)]);
    }

    /// Both places a revoke keeps a record from a write count in one series,
    /// told apart by `stage`, and a count of none writes nothing.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn records_discarded_on_a_revoke_are_counted_by_stage() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let transport = unarmed_without_a_broker().await;
        transport.discarded_after_revoke(0);
        assert!(
            !handle.render().contains("transport_revoke_discarded_total"),
            "nothing discarded, nothing written"
        );

        transport.discarded_after_revoke(7);
        count_revoke_discarded(REVOKE_STAGE_RECEIVE, 2);
        let rendered = handle.render();
        let discarded = |stage: &str| {
            scraped(
                &rendered,
                "transport_revoke_discarded_total",
                &["transport=\"kafka\"", &format!("stage=\"{stage}\"")],
            )
        };
        assert_eq!(discarded("buffer"), Some(7.0), "{rendered}");
        assert_eq!(discarded("receive"), Some(2.0), "{rendered}");
    }

    /// The value of the series `name` whose labels include every one of
    /// `labels`, as the scrape renders it.
    #[cfg(feature = "metrics")]
    fn scraped(rendered: &str, name: &str, labels: &[&str]) -> Option<f64> {
        rendered
            .lines()
            .filter(|line| line.split([' ', '{']).next() == Some(name))
            .filter(|line| labels.iter().all(|label| line.contains(label)))
            .find_map(|line| line.rsplit(' ').next()?.parse().ok())
    }

    /// The count follows each rebalance the consumer serves, and neither the
    /// transport's producer nor a producer-only transport, which never
    /// rebalance, writes over it.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_assigned_partition_count_follows_rebalances_and_nothing_else_writes_it() {
        use rdkafka::client::ClientContext;
        use rdkafka::producer::Producer;
        use rdkafka::statistics::Statistics;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let transport = armed_without_a_broker().await;
        let producer_only = KafkaTransport::new(&KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..Default::default()
        })
        .await
        .expect("a producer-only transport constructs broker-free");

        serve(&transport, false, 0);
        serve(&transport, false, 1);
        serve(&transport, true, 0);
        transport.consumer().context().emit_prometheus_metrics();
        // Each statistics callback ends in an emit, the producers' included.
        transport
            .current_producer()
            .expect("a producer")
            .client
            .context()
            .stats(Statistics::default());
        producer_only
            .current_producer()
            .expect("a producer")
            .client
            .context()
            .stats(Statistics::default());

        let rendered = handle.render();
        assert_eq!(
            scraped(&rendered, "consumer_partitions_assigned", &[]),
            Some(1.0),
            "assigned 0 and 1, then revoked 0:\n{rendered}"
        );
    }

    /// A revoked partition's lag reads 0 from the revoke on: the recorder
    /// never drops a series, so it would otherwise show its last lag for good.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn a_revoked_partition_publishes_lag_zero() {
        use rdkafka::client::ClientContext;
        use rdkafka::statistics::{Partition, Statistics, Topic};

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let partition_0 = ["topic=\"events\"", "partition=\"0\""];

        let transport = armed_without_a_broker().await;
        serve(&transport, false, 0);
        let consumer = transport.consumer();
        consumer.context().stats(Statistics {
            topics: HashMap::from([(
                "events".to_string(),
                Topic {
                    topic: "events".to_string(),
                    partitions: HashMap::from([(
                        0,
                        Partition {
                            partition: 0,
                            app_offset: 12,
                            committed_offset: 5,
                            hi_offset: 12,
                            consumer_lag: 7,
                            ..Default::default()
                        },
                    )]),
                    ..Default::default()
                },
            )]),
            ..Default::default()
        });
        let lag = |rendered: &str| {
            scraped(
                rendered,
                "rdkafka_topic_partition_consumer_lag",
                &partition_0,
            )
        };
        assert_eq!(lag(&handle.render()), Some(7.0));

        serve(&transport, true, 0);
        assert_eq!(lag(&handle.render()), Some(0.0), "revoked");
        assert_eq!(total_consumer_lag(&transport.stats()), 0);

        consumer.context().emit_prometheus_metrics();
        assert_eq!(
            lag(&handle.render()),
            Some(0.0),
            "an emit before the next statistics does not bring the old lag back"
        );
    }

    /// Statistics for `events` with each `(partition, lag)` committed to and
    /// read to 5, its end at `5 + lag`. librdkafka keeps reporting a partition
    /// this way after it is revoked.
    #[cfg(feature = "metrics")]
    fn events_committed_at_5(partitions: &[(i32, i64)]) -> rdkafka::statistics::Statistics {
        use rdkafka::statistics::{Partition, Statistics, Topic};
        let partitions = partitions
            .iter()
            .map(|&(partition, lag)| {
                let stats = Partition {
                    partition,
                    app_offset: 5,
                    committed_offset: 5,
                    hi_offset: 5 + lag,
                    consumer_lag: lag,
                    ..Default::default()
                };
                (partition, stats)
            })
            .collect();
        Statistics {
            topics: HashMap::from([(
                "events".to_string(),
                Topic {
                    topic: "events".to_string(),
                    partitions,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        }
    }

    /// The transport fills `ConsumerMetrics`' `consumer_lag` and
    /// `consumer_rebalance_total` from the consumer it owns: each held
    /// partition's lag, 0 once revoked, and one count per revoke or
    /// assignment. A context that has served no rebalance never writes the lag.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_transport_fills_consumer_lag_and_the_rebalance_count() {
        use rdkafka::client::ClientContext;
        use rdkafka::producer::Producer;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let transport = armed_without_a_broker().await;
        let producer_only = KafkaTransport::new(&KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: String::new(),
            ..Default::default()
        })
        .await
        .expect("a producer-only transport constructs broker-free");

        let consumer = transport.consumer();
        let stats = events_committed_at_5(&[(0, 7), (1, 11)]);
        serve(&transport, false, 0);
        serve(&transport, false, 1);
        consumer.context().stats(stats.clone());
        serve(&transport, true, 0);
        consumer.context().stats(stats);

        // Contexts that have served no rebalance, each reporting partition 1 with lag 0.
        let unheld = events_committed_at_5(&[(1, 0)]);
        for t in [&transport, &producer_only] {
            t.current_producer()
                .expect("a producer")
                .client
                .context()
                .stats(unheld.clone());
        }

        let rendered = handle.render();
        let consumer_lag = |partition: &str| {
            scraped(
                &rendered,
                "consumer_lag",
                &["topic=\"events\"", &format!("partition=\"{partition}\"")],
            )
        };
        assert_eq!(
            scraped(&rendered, "consumer_rebalance_total", &[]),
            Some(3.0),
            "assigned 0, assigned 1, revoked 0:\n{rendered}"
        );
        let total = total_consumer_lag(&transport.stats());
        assert_eq!(total, 11, "only partition 1 is held");
        assert_eq!(
            consumer_lag("1"),
            Some(11.0),
            "the held partition's lag is the total:\n{rendered}"
        );
        assert_eq!(consumer_lag("0"), Some(0.0), "revoked:\n{rendered}");
    }

    /// Two consumers in one process, in different groups, each keep their own
    /// `consumer_` series, keyed by the group their config joins, and a revoke
    /// in one leaves the other's lag alone.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn two_groups_in_one_process_keep_their_own_consumer_series() {
        use rdkafka::client::ClientContext;

        async fn in_group(group: &str) -> KafkaTransport {
            KafkaTransport::new(&KafkaConfig::for_testing("127.0.0.1:1", group, Vec::new()))
                .await
                .expect("broker-free kafka transport")
        }

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let loader = in_group("loader").await;
        let archiver = in_group("archiver").await;

        serve(&loader, false, 0);
        serve(&archiver, false, 0);
        serve(&archiver, false, 1);
        loader
            .consumer()
            .context()
            .stats(events_committed_at_5(&[(0, 7)]));
        archiver
            .consumer()
            .context()
            .stats(events_committed_at_5(&[(0, 11), (1, 13)]));
        serve(&loader, true, 0);
        // librdkafka keeps reporting a partition after its revoke.
        loader
            .consumer()
            .context()
            .stats(events_committed_at_5(&[(0, 7)]));

        let rendered = handle.render();
        let series = |name: &str, group: &str, partition: Option<&str>| {
            let group = format!("group_id=\"{group}\"");
            let partition = partition.map(|p| format!("partition=\"{p}\""));
            let labels: Vec<&str> = [Some(group.as_str()), partition.as_deref()]
                .into_iter()
                .flatten()
                .collect();
            scraped(&rendered, name, &labels)
        };
        assert_eq!(
            series("consumer_partitions_assigned", "loader", None),
            Some(0.0),
            "assigned 0, then revoked 0:\n{rendered}"
        );
        assert_eq!(
            series("consumer_partitions_assigned", "archiver", None),
            Some(2.0),
            "assigned 0 and 1:\n{rendered}"
        );
        assert_eq!(
            series("consumer_lag", "loader", Some("0")),
            Some(0.0),
            "revoked:\n{rendered}"
        );
        assert_eq!(
            series("consumer_lag", "archiver", Some("0")),
            Some(11.0),
            "the loader's revoke leaves the archiver's lag:\n{rendered}"
        );
        assert_eq!(
            series("consumer_lag", "archiver", Some("1")),
            Some(13.0),
            "{rendered}"
        );
        assert_eq!(
            series("consumer_rebalance_total", "loader", None),
            Some(2.0),
            "assigned 0, revoked 0:\n{rendered}"
        );
        assert_eq!(
            series("consumer_rebalance_total", "archiver", None),
            Some(2.0),
            "assigned 0, assigned 1:\n{rendered}"
        );
    }

    /// The group a consumer's series carry is the one librdkafka joins, so a
    /// `group.id` set in `librdkafka_overrides` names them.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn the_consumer_series_carry_the_group_the_client_config_joins() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let config = KafkaConfig::for_testing("127.0.0.1:1", "configured", Vec::new())
            .with_override("group.id", "overridden");
        let transport = KafkaTransport::new(&config)
            .await
            .expect("broker-free kafka transport");
        serve(&transport, false, 0);

        let rendered = handle.render();
        assert_eq!(
            scraped(
                &rendered,
                "consumer_rebalance_total",
                &["group_id=\"overridden\""]
            ),
            Some(1.0),
            "{rendered}"
        );
        assert!(!rendered.contains("group_id=\"configured\""), "{rendered}");
    }

    /// A revoked partition's committed offset reads 0 from the revoke on, and
    /// its offsets leave the snapshot, though librdkafka keeps reporting them.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn a_revoked_partition_publishes_committed_offset_zero() {
        use rdkafka::client::ClientContext;

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let committed = |rendered: &str| {
            scraped(
                rendered,
                "rdkafka_topic_partition_committed_offset",
                &["topic=\"events\"", "partition=\"0\""],
            )
        };

        let transport = armed_without_a_broker().await;
        let consumer = transport.consumer();
        let stats = events_committed_at_5(&[(0, 7)]);
        serve(&transport, false, 0);
        consumer.context().stats(stats.clone());
        assert_eq!(committed(&handle.render()), Some(5.0));
        assert_eq!(
            transport
                .stats()
                .partition_high_watermark
                .get(&("events".to_string(), 0)),
            Some(&12)
        );

        serve(&transport, true, 0);
        assert_eq!(committed(&handle.render()), Some(0.0), "revoked");
        let snapshot = transport.stats();
        assert!(
            snapshot.partition_committed.is_empty() && snapshot.partition_high_watermark.is_empty(),
            "revoked, before the next statistics: {snapshot:?}"
        );

        consumer.context().stats(stats);
        assert_eq!(
            committed(&handle.render()),
            Some(0.0),
            "the next statistics do not bring the old offset back"
        );
        let snapshot = transport.stats();
        assert!(
            snapshot.partition_committed.is_empty(),
            "{:?}",
            snapshot.partition_committed
        );
        assert!(
            snapshot.partition_high_watermark.is_empty(),
            "{:?}",
            snapshot.partition_high_watermark
        );
    }
}
