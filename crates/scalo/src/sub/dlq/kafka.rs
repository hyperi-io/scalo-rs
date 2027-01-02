// Project:   scalo
// File:      crates/scalo/src/sub/dlq/kafka.rs
// Purpose:   Kafka-based DLQ backend variant
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka backend variant for the DLQ enum.
//!
//! Routes failed messages to Kafka topics using scalo's [`KafkaProducer`].
//! The producer uses the `LowLatency` profile -- DLQ volume is low and we
//! want failures visible quickly.
//!
//! ## Topic Routing
//!
//! - **Per-table**: Destination `acme.auth` -> topic `acme.auth.dlq`
//! - **Common**: All failures -> single common topic (e.g. `acme.dlq`)
//!
//! ## Durability
//!
//! `send_batch` only queues to the producer. The barrier's `flush_durable`
//! waits for the broker's acks, purges what is still unacked after
//! `kafka.send_timeout_ms`, and charges the delivery failures to the entries
//! Kafka held alone -- see `docs/pipeline/dlq.md`, "The Kafka barrier".
//! The drain runs the same wait when it closes, because dropping the
//! producer discards whatever it still holds.
//!
//! In cascade mode with a backend after Kafka, a failed delivery is not a
//! loss: the entry is handed back for the drain to offer to that backend.
//! With no backend beside Kafka, an entry the broker refuses for its size is
//! refused for good, and the barrier says so with `DlqError::Refused`.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use tracing::{debug, error, info, warn};

use crate::transport::kafka::{KafkaProducer, ProducerProfile, UndeliveredMessage};
use crate::transport::{KafkaConfig, TransportResult};

use super::config::{DlqRouting, KafkaDlqConfig};
use super::entry::DlqEntry;
use super::error::{DlqError, RefusedEntries};

/// How long a barrier waits for the reports of the messages it purged.
const PURGE_REPORT_WAIT: Duration = Duration::from_secs(5);

/// The least time between two rebuilds of a producer that fatal errors end.
const RENEW_EVERY: Duration = Duration::from_secs(5);

/// Payload bytes the writes between two barriers keep to send again. Past it
/// an entry stays lost.
const MAX_RESEND_BYTES: usize = 16 * 1024 * 1024;

/// Why the broker never acked an entry Kafka queued.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Unacked {
    /// The broker refused the entry.
    DeliveryFailed,
    /// No ack came in time, so the entry expired or was purged.
    AckTimeout,
}

impl Unacked {
    /// The `reason` label of `dlq_cascade_fallthrough_total`.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::DeliveryFailed => "delivery_failed",
            Self::AckTimeout => "ack_timeout",
        }
    }
}

/// Kafka backend -- internal variant carried by [`super::DlqBackend::Kafka`].
pub struct KafkaDlqInner {
    /// Shared with the blocking task a barrier waits on.
    producer: Arc<KafkaProducer>,
    /// Sends each entry in a batch of its own, built when the broker first
    /// refuses a shared one.
    lone_producer: Option<Arc<KafkaProducer>>,
    kafka_config: Box<KafkaConfig>,
    /// When a producer a fatal error ended was last rebuilt.
    renewed: Option<std::time::Instant>,
    /// How long a barrier waits for the broker to ack everything queued.
    ack_wait: Duration,
    routing: DlqRouting,
    topic_suffix: String,
    common_topic: String,
    /// Queued entries no other backend holds, whose fate no barrier has counted.
    sole_custody: u64,
    /// Entries the last `send_batch` queued before it failed.
    queued_before_failure: usize,
    /// Entries lost since the drain last took them.
    durable_losses: u64,
    /// Those of `durable_losses` the broker refused for good.
    refused: RefusedEntries,
    /// Those the broker refused for the size of the batch they shared, for the
    /// next barrier to send again.
    shared: Vec<UndeliveredMessage>,
    /// Whether a later backend takes what the broker never acked.
    hand_on: bool,
    /// Whether Kafka is the only backend, so nothing takes what the broker refuses.
    alone: bool,
    /// Whether an entry is cut to [`DlqEntry::kafka_limit`].
    cuts: bool,
    /// Entries the broker never acked, until the drain takes them to hand on.
    returned: Vec<(Unacked, DlqEntry)>,
}

impl std::fmt::Debug for KafkaDlqInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaDlqInner")
            .field("routing", &self.routing)
            .field("topic_suffix", &self.topic_suffix)
            .field("common_topic", &self.common_topic)
            .finish_non_exhaustive()
    }
}

impl KafkaDlqInner {
    /// Build the Kafka backend for the DLQ of `service_name`, which names the
    /// common topic when the config leaves it unset.
    ///
    /// # Errors
    ///
    /// `DlqError::Kafka` when the Kafka producer cannot be created, including
    /// when the provider preset or [`KafkaConfig::validate`] refuses
    /// `kafka_config`, as they do for the Kafka transport.
    pub fn new(
        kafka_config: &KafkaConfig,
        dlq_config: &KafkaDlqConfig,
        service_name: &str,
    ) -> Result<Self, DlqError> {
        let producer =
            KafkaProducer::keeping_undelivered(kafka_config, ProducerProfile::LowLatency)
                .map_err(|e| DlqError::Kafka(format!("failed to create DLQ producer: {e}")))?;
        let common_topic = dlq_config.resolved_common_topic(service_name);

        info!(
            routing = ?dlq_config.routing,
            suffix = %dlq_config.topic_suffix,
            common_topic = %common_topic,
            send_timeout_ms = dlq_config.send_timeout_ms,
            "Kafka DLQ backend initialised"
        );

        Ok(Self {
            producer: Arc::new(producer),
            lone_producer: None,
            kafka_config: Box::new(kafka_config.clone()),
            renewed: None,
            ack_wait: Duration::from_millis(dlq_config.send_timeout_ms),
            routing: dlq_config.routing,
            topic_suffix: dlq_config.topic_suffix.clone(),
            common_topic,
            sole_custody: 0,
            queued_before_failure: 0,
            durable_losses: 0,
            refused: RefusedEntries::default(),
            shared: Vec::new(),
            hand_on: false,
            alone: false,
            cuts: false,
            returned: Vec::new(),
        })
    }

    /// Hand back what the broker never acked, for the drain to offer to the
    /// backend after this one, instead of counting it lost.
    pub(crate) fn hand_on_unacked(&mut self) {
        self.hand_on = true;
    }

    /// Report an entry the broker refuses for its size as refused for good,
    /// since no other backend can take it.
    pub(crate) fn mark_alone(&mut self) {
        self.alone = true;
    }

    /// Queue only the start of a large entry, since a backend beside this one
    /// keeps it whole.
    pub(crate) fn cut_oversize(&mut self) {
        self.cuts = true;
    }

    /// Whether this backend takes only the start of `entry`'s payload.
    pub(crate) fn cuts(&self, entry: &DlqEntry) -> bool {
        self.cuts && entry.payload.len() > entry.kafka_limit(self.entry_ceiling())
    }

    /// Charge the delivery failures reported since the last call to the
    /// entries only Kafka holds: handed back when a later backend takes them,
    /// counted lost when none does. At most `resend_bytes` of the entries
    /// refused in a shared batch are kept to send again.
    fn reap(&mut self, resend_bytes: usize) {
        let undelivered = self.producer.take_undelivered();
        let failed = undelivered.len() as u64;
        let charged = failed.min(self.sole_custody);
        self.sole_custody -= charged;
        if failed > charged {
            debug!(
                failed,
                charged, "Kafka lost DLQ entries another backend also holds"
            );
        }
        if !self.hand_on {
            self.durable_losses += charged;
            // A loss charged by count alone can't be pinned to an entry, so it stays one a retry may land.
            if self.alone && charged == failed {
                let ceiling = self.producer.batch_ceiling();
                let mut kept: usize = self.shared.iter().map(|m| m.payload.len()).sum();
                for message in undelivered.into_iter().filter(|m| m.too_large) {
                    // Over `batch.size` it travelled alone, so the refusal is its own.
                    if message.payload.len() > ceiling {
                        self.refused.push(&message.payload);
                    } else if kept + message.payload.len() <= resend_bytes {
                        kept += message.payload.len();
                        self.shared.push(message);
                    }
                }
            }
            return;
        }
        // Cascade queues nothing another backend holds, so every failure goes on: a
        // count past custody can cost a duplicate in the next backend, never a loss.
        if failed > charged {
            warn!(
                failed,
                charged, "Kafka DLQ reported more failed deliveries than it held; handing on all"
            );
        }
        for message in undelivered {
            let cause = if message.timed_out {
                Unacked::AckTimeout
            } else {
                Unacked::DeliveryFailed
            };
            match serde_json::from_slice::<DlqEntry>(&message.payload) {
                Ok(entry) => self.returned.push((cause, entry)),
                Err(e) => {
                    warn!(error = %e, "undelivered DLQ entry does not decode; counted as dropped");
                    self.durable_losses += 1;
                }
            }
        }
    }

    /// Entries the broker never acked, grouped under the fallthrough `reason`
    /// label of why, for the drain to offer to the next backend.
    pub(crate) fn take_returned(&mut self) -> Vec<(&'static str, Vec<DlqEntry>)> {
        let mut groups: Vec<(&'static str, Vec<DlqEntry>)> = Vec::new();
        for (cause, entry) in self.returned.drain(..) {
            let reason = cause.label();
            match groups.iter_mut().find(|(held, _)| *held == reason) {
                Some((_, entries)) => entries.push(entry),
                None => groups.push((reason, vec![entry])),
            }
        }
        groups
    }

    fn resolve_topic(&self, entry: &DlqEntry) -> String {
        match self.routing {
            DlqRouting::Common => self.common_topic.clone(),
            DlqRouting::PerTable => entry.destination.as_ref().map_or_else(
                || self.common_topic.clone(),
                |dest| format!("{dest}{}", self.topic_suffix),
            ),
        }
    }

    /// Send a batch. Per-entry topic resolution + non-blocking producer
    /// queue. The producer's background delivery thread does the network
    /// I/O -- `send()` is sync-shaped and returns immediately.
    ///
    /// On `Err` the entries before the one that failed are already queued, and
    /// `queued_before_failure` says how many.
    ///
    /// Takes the delivery failures reported since the last write first, so
    /// the payloads they hold never outgrow what the producer had queued.
    pub async fn send_batch(&mut self, batch: &[DlqEntry]) -> Result<(), DlqError> {
        self.reap(MAX_RESEND_BYTES);
        self.renew_ended().await;
        let mut queued = 0;
        let result = batch.iter().try_for_each(|entry| {
            self.enqueue(entry, |producer, topic, payload| {
                producer.send(topic, None, payload)
            })?;
            queued += 1;
            Ok(())
        });
        self.sole_custody += queued as u64;
        self.queued_before_failure = if result.is_err() { queued } else { 0 };
        result
    }

    /// Queue `entries`, which another backend holds, so one the broker never
    /// takes is no loss.
    pub(crate) async fn send_copies(&mut self, entries: &[DlqEntry]) {
        self.renew_ended().await;
        for entry in entries {
            // `enqueue` logs the failure.
            let _ = self.enqueue(entry, KafkaProducer::send_copy);
        }
    }

    fn enqueue(
        &self,
        whole: &DlqEntry,
        send: impl FnOnce(&KafkaProducer, &str, &[u8]) -> TransportResult<()>,
    ) -> Result<(), DlqError> {
        let mut entry = Cow::Borrowed(whole);
        if self.cuts {
            let max = whole.kafka_limit(self.entry_ceiling());
            // `truncate_to` leaves a payload of half the limit as it is.
            if whole.payload.len() > max / 2 {
                entry = Cow::Owned(whole.start(max));
            }
        }
        let topic = self.resolve_topic(&entry);
        let payload = serde_json::to_vec(&entry)
            .map_err(|e| DlqError::Serialization(format!("DLQ serialise: {e}")))?;

        if let Err(e) = send(&self.producer, &topic, &payload) {
            error!(
                error = %e,
                topic = %topic,
                "Failed to queue DLQ entry to Kafka"
            );
            return Err(DlqError::Kafka(format!("DLQ send failed: {e}")));
        }
        #[cfg(feature = "metrics")]
        if entry.payload.len() < whole.payload.len() {
            ::metrics::counter!("dlq_payload_truncated_total").increment(1);
        }
        debug!(topic = %topic, reason = %entry.reason, "DLQ entry queued to Kafka");
        Ok(())
    }

    /// Wait for the broker to ack every queued entry, then charge the
    /// delivery failures since the previous barrier to the entries only
    /// Kafka holds.
    ///
    /// The wait runs on the blocking pool for up to `kafka.send_timeout_ms`.
    /// Whatever is still unacked then is purged, which adds up to 5 s. Entries
    /// refused in a shared batch are sent again, with the same bound. An
    /// entry the broker refused or never acked is handed back through
    /// `take_returned` when a later backend takes such entries, and counted
    /// as lost otherwise. An entry in flight to a stalled broker at the purge
    /// can still be written, so the broker can hold what is handed back or
    /// counted lost, but nothing it did not ack goes uncounted. The loss is
    /// taken by the drain through `take_durable_losses`.
    ///
    /// # Errors
    ///
    /// `DlqError::Refused` when Kafka is the only backend, every report is in,
    /// and every entry lost since the previous barrier is one the broker
    /// refused for its size, sent by itself. `DlqError::Kafka` when any other
    /// entry lost since then was held by Kafka alone, or the blocking task
    /// failed.
    pub async fn flush_durable(&mut self) -> Result<(), DlqError> {
        let producer = Arc::clone(&self.producer);
        let ack_wait = self.ack_wait;
        let drained = tokio::task::spawn_blocking(move || {
            if producer.drain_within(ack_wait) {
                return true;
            }
            producer.purge_outstanding();
            producer.drain_within(PURGE_REPORT_WAIT)
        })
        .await
        .map_err(|e| DlqError::Kafka(format!("DLQ durable flush task failed: {e}")))?;

        self.reap(usize::MAX);
        let shared = std::mem::take(&mut self.shared);
        // Every report is in, so what is left in custody was acked.
        if drained {
            self.sole_custody = 0;
            if !shared.is_empty() {
                self.resend_alone(shared).await?;
            }
        } else {
            warn!(
                pending = self.sole_custody,
                "Kafka DLQ entries purged but not yet reported; the next flush or the close settles them"
            );
        }
        let lost = self.durable_losses;
        let refused = std::mem::take(&mut self.refused);
        // An entry with no report yet may be lost too, and a caller told only of refusals would let it go.
        if drained && lost > 0 && refused.len() as u64 == lost {
            return Err(DlqError::Refused(refused));
        }
        if lost > 0 {
            return Err(DlqError::Kafka(format!(
                "{lost} DLQ entries lost: the broker refused them or did not ack within {} ms",
                self.ack_wait.as_millis()
            )));
        }
        Ok(())
    }

    /// Replace a producer a fatal error ended once every report it owes is in, at most
    /// once every [`RENEW_EVERY`]. Until then each write to it fails, as to a broker that
    /// takes nothing.
    async fn renew_ended(&mut self) {
        if self.renewed.is_some_and(|at| at.elapsed() < RENEW_EVERY) {
            return;
        }
        let Some(error) = self.producer.ended_by() else {
            return;
        };
        if !self.producer.drain_within(Duration::ZERO) {
            return;
        }
        // Takes what it failed. It acked the rest, so nothing is owed.
        self.reap(MAX_RESEND_BYTES);
        self.sole_custody = 0;
        self.renewed = Some(std::time::Instant::now());
        let config = self.kafka_config.clone();
        let built = tokio::task::spawn_blocking(move || {
            KafkaProducer::keeping_undelivered(&config, ProducerProfile::LowLatency)
        });
        match built.await {
            Ok(Ok(producer)) => {
                let ended = std::mem::replace(&mut self.producer, Arc::new(producer));
                // Dropping a producer joins its poll thread.
                drop(tokio::task::spawn_blocking(move || drop(ended)));
                warn!(error, "Kafka DLQ: rebuilt the producer a fatal error ended");
            }
            Ok(Err(e)) => warn!(error = %e, "Kafka DLQ: the producer rebuild failed"),
            Err(e) => warn!(error = %e, "Kafka DLQ: the producer rebuild task failed"),
        }
    }

    /// Send each of `shared` again in a batch of its own, so the broker's answer
    /// is about that entry alone. One that isn't answered in time stays lost.
    async fn resend_alone(&mut self, shared: Vec<UndeliveredMessage>) -> Result<(), DlqError> {
        let built = self.lone_producer.take();
        let config = self.kafka_config.clone();
        let ack_wait = self.ack_wait;
        let sent = tokio::task::spawn_blocking(move || {
            let producer = match built.filter(|p| p.ended_by().is_none()) {
                Some(producer) => producer,
                None => Arc::new(KafkaProducer::keeping_undelivered(
                    &(*config).with_override("batch.num.messages", "1"),
                    ProducerProfile::LowLatency,
                )?),
            };
            let queued = shared
                .iter()
                .filter(|m| producer.send(&m.topic, None, &m.payload).is_ok())
                .count();
            let mut is_settled = producer.drain_within(ack_wait);
            if !is_settled {
                producer.purge_outstanding();
                is_settled = producer.drain_within(PURGE_REPORT_WAIT);
            }
            let undelivered = producer.take_undelivered();
            let landed = if is_settled {
                queued.saturating_sub(undelivered.len())
            } else {
                0
            };
            // One still owed a report is dropped, so a late one can't be read as the next resend's.
            let is_kept = is_settled && producer.ended_by().is_none();
            let producer = is_kept.then_some(producer);
            Ok::<_, crate::transport::TransportError>((producer, landed, undelivered))
        })
        .await
        .map_err(|e| DlqError::Kafka(format!("DLQ resend task failed: {e}")))?;
        let (producer, landed, undelivered) =
            sent.map_err(|e| DlqError::Kafka(format!("DLQ resend producer: {e}")))?;
        self.lone_producer = producer;

        debug!(
            landed,
            undelivered = undelivered.len(),
            "Kafka DLQ entries refused in a shared batch sent again by themselves"
        );
        self.durable_losses = self.durable_losses.saturating_sub(landed as u64);
        for message in undelivered.iter().filter(|m| m.too_large) {
            self.refused.push(&message.payload);
        }
        Ok(())
    }

    /// Entries only Kafka holds whose fate no barrier learned, handed over
    /// as lost: the drain calls this as it closes, and dropping the producer
    /// then discards whatever it still holds.
    pub(crate) fn take_unconfirmed(&mut self) -> u64 {
        std::mem::take(&mut self.sole_custody)
    }

    /// The largest serialised entry the producer takes.
    pub(crate) fn entry_ceiling(&self) -> usize {
        self.producer.payload_ceiling()
    }

    /// Entries only Kafka holds whose fate no barrier has learned yet.
    pub(crate) fn unsettled(&self) -> u64 {
        self.sole_custody
    }

    /// Entries the last failed `send_batch` queued before it stopped.
    pub(crate) fn queued_before_failure(&self) -> usize {
        self.queued_before_failure
    }

    /// Entries the barriers since the last call found lost.
    pub(crate) fn take_durable_losses(&mut self) -> u64 {
        self.refused = RefusedEntries::default();
        std::mem::take(&mut self.durable_losses)
    }
}

/// A producer config for a broker that refuses at once -- port 1 on
/// loopback -- so nothing queued is ever acked.
///
/// It opts into plaintext, which the production check accepts, because
/// another test can hold `APP_ENV=production` while this one builds, and a
/// TLS client would need an `OPENSSL_CONF` floor file.
#[cfg(test)]
pub(crate) fn unreachable_broker() -> KafkaConfig {
    let mut config = KafkaConfig {
        brokers: vec!["127.0.0.1:1".to_string()],
        group: String::new(),
        allow_insecure_transport: true,
        ..KafkaConfig::default()
    };
    config.sizing.producer.idempotence = Some(false);
    for (key, value) in [
        ("statistics.interval.ms", "0"),
        ("reconnect.backoff.max.ms", "100"),
        ("log_level", "0"),
    ] {
        config
            .sizing
            .producer_librdkafka
            .insert(key.to_string(), value.to_string());
    }
    config
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::kafka::client_gate;

    /// The refusal `KafkaDlqInner::new` returned, `None` when it built.
    fn backend_refusal(kafka_config: &KafkaConfig) -> Option<String> {
        match KafkaDlqInner::new(kafka_config, &KafkaDlqConfig::default(), "loader") {
            Ok(_) => None,
            Err(DlqError::Kafka(why)) => Some(why),
            Err(other) => panic!("failed as {other}, not as a Kafka backend error"),
        }
    }

    #[test]
    fn the_kafka_backend_refuses_the_configs_the_transport_refuses() {
        client_gate::assert_refuses_as_the_transport_does(backend_refusal);
    }

    #[test]
    fn the_kafka_backend_builds_on_a_verified_config_under_production() {
        client_gate::assert_builds_under_production(backend_refusal);
    }

    /// A fatal error ends the producer. The entry it held is handed back, or counted lost,
    /// and a new producer takes the next one, with a flush between them and
    /// without, and so does a copy. What the old one acked isn't left owed. One that ends
    /// again at once isn't rebuilt yet, so its writes fail.
    #[tokio::test]
    async fn a_dlq_producer_a_fatal_error_ended_is_rebuilt() {
        use rdkafka::types::{RDKafkaApiKey, RDKafkaRespErr};

        let cluster = rdkafka::mocking::MockCluster::new(1).expect("a mock cluster");
        cluster.create_topic("dead", 1, 1).expect("a topic");
        let config = KafkaConfig {
            brokers: vec![cluster.bootstrap_servers()],
            group: String::new(),
            allow_insecure_transport: true,
            ..KafkaConfig::default()
        };
        let dlq_config = KafkaDlqConfig {
            routing: DlqRouting::Common,
            common_topic: Some("dead".into()),
            ..KafkaDlqConfig::default()
        };
        let ended = RDKafkaRespErr::RD_KAFKA_RESP_ERR_OUT_OF_ORDER_SEQUENCE_NUMBER;
        for (hands_on, flushes, copies) in [
            (true, true, false),
            (true, false, false),
            (true, false, true),
            (false, true, false),
            (false, false, false),
        ] {
            let case = format!("hands on {hands_on}, flushes {flushes}, copies {copies}");
            let mut backend = KafkaDlqInner::new(&config, &dlq_config, "svc").expect("backend");
            if hands_on {
                backend.hand_on_unacked();
            }
            let entry = [DlqEntry::new("svc", "bad", b"payload".to_vec())];
            let settle = async |backend: &KafkaDlqInner| {
                let producer = Arc::clone(&backend.producer);
                let drained = move || producer.drain_within(Duration::from_secs(30));
                assert!(tokio::task::spawn_blocking(drained).await.expect("joined"));
            };
            backend.send_batch(&entry).await.expect("queued");
            if flushes {
                backend.flush_durable().await.expect("acked");
            } else {
                settle(&backend).await;
            }

            cluster.request_errors(RDKafkaApiKey::Produce, &[ended]);
            backend.send_batch(&entry).await.expect("queued");
            if flushes {
                assert_eq!(backend.flush_durable().await.is_ok(), hands_on, "{case}");
            } else {
                settle(&backend).await;
            }
            if copies {
                backend.send_copies(&entry).await;
                assert!(backend.producer.ended_by().is_none(), "{case}");
                assert_eq!(backend.producer.metrics().messages_sent, 1, "{case}");
            }
            backend.send_batch(&entry).await.expect("rebuilt");
            assert_eq!(backend.unsettled(), 1, "{case}");
            let returned = backend.take_returned();
            let returned: Vec<_> = returned.iter().flat_map(|(_, all)| all).collect();
            assert_eq!(returned.len(), usize::from(hands_on), "{case}");
            assert!(
                returned.iter().all(|e| e.payload == entry[0].payload),
                "{case}"
            );
            assert_eq!(
                backend.take_durable_losses(),
                u64::from(!hands_on),
                "{case}"
            );
            backend.flush_durable().await.expect("the new producer's");

            // The last rebuild stays recent however slow the host is.
            backend.renewed = Some(std::time::Instant::now() + Duration::from_secs(3600));
            cluster.request_errors(RDKafkaApiKey::Produce, &[ended]);
            backend.send_batch(&entry).await.expect("queued");
            assert_eq!(backend.flush_durable().await.is_ok(), hands_on, "{case}");
            backend.send_batch(&entry).await.expect_err("still ended");
        }
    }

    #[tokio::test]
    async fn the_ack_wait_is_the_configured_send_timeout() {
        let dlq_config = KafkaDlqConfig {
            send_timeout_ms: 400,
            ..KafkaDlqConfig::default()
        };
        let mut backend =
            KafkaDlqInner::new(&unreachable_broker(), &dlq_config, "svc").expect("backend");
        backend
            .send_batch(&[DlqEntry::new("svc", "err", b"x".to_vec())])
            .await
            .expect("queued");

        let started = std::time::Instant::now();
        let result = backend.flush_durable().await;
        let took = started.elapsed();
        assert!(result.is_err(), "no broker acked the entry: {result:?}");
        assert!(
            took >= Duration::from_millis(400),
            "gave up before the configured wait: {took:?}"
        );
        assert!(
            took < Duration::from_secs(4),
            "the configured 400 ms did not bound the wait: {took:?}"
        );
        assert_eq!(backend.take_durable_losses(), 1);
    }

    /// An entry goes to its destination's topic only when each table has one.
    /// The rest go to the common topic, the service's own unless configured.
    #[tokio::test]
    async fn an_entry_goes_to_the_topic_its_routing_names() {
        use DlqRouting::{Common, PerTable};
        let plain = DlqEntry::new("loader", "err", b"x".to_vec());
        let to_table = plain.clone().with_destination("acme.auth");
        for (routing, common_topic, entry, topic) in [
            (PerTable, None, &to_table, "acme.auth-dead"),
            (PerTable, Some("all-errors"), &to_table, "acme.auth-dead"),
            (PerTable, None, &plain, "loader.dlq"),
            (PerTable, Some("all-errors"), &plain, "all-errors"),
            (Common, None, &to_table, "loader.dlq"),
            (Common, Some("all-errors"), &to_table, "all-errors"),
        ] {
            let config = KafkaDlqConfig {
                routing,
                common_topic: common_topic.map(Into::into),
                topic_suffix: "-dead".into(),
                ..KafkaDlqConfig::default()
            };
            let backend =
                KafkaDlqInner::new(&unreachable_broker(), &config, "loader").expect("backend");
            assert_eq!(backend.resolve_topic(entry), topic, "{routing:?}");
        }
    }
}
