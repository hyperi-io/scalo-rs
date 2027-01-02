// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/classify.rs
// Purpose:   Produce- and consume-failure policy shared by every Kafka path
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka failure policy: how a failed send or poll is classified, and how it is
//! reported without flooding the log.
//!
//! Every send path -- the transport's `send`, the standalone
//! [`KafkaProducer`](super::KafkaProducer), and both delivery callbacks -- asks
//! the same question of a failure: retry the same message, retry later, or give
//! up. They answer it here so the paths cannot drift.
//!
//! The consume path asks the matching question of a failed poll: keep polling
//! or give up. librdkafka reconnects to brokers and rejoins the group by
//! itself, so an unavailable broker is never a reason to end the consumer. Only
//! a failure no retry can clear is surfaced.
//!
//! An authentication or TLS refusal reaches a client only through librdkafka's
//! error callback. The message it leaves behind times out like any message sent
//! to an unreachable broker, so [`AuthState`] keeps the refusal and the send path
//! reads it back, rather than guessing from the timeout.
//!
//! The classification reads [`KafkaError::rdkafka_error_code`], never the
//! rendered message. The error STRING comes from whichever librdkafka the build
//! linked and can change with any librdkafka bump. The error CODE is a stable
//! protocol constant.

use rdkafka::error::KafkaError;
use rdkafka::types::RDKafkaErrorCode;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use crate::backoff::Backoff;
use crate::transport::core::Meter;

/// What a caller should do about a failed Kafka produce.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SendFailure {
    /// The local producer queue is full. Drain it and re-offer the message.
    QueueFull,
    /// The record is over the message-size ceiling. No retry and no ceiling the
    /// broker currently carries will take it, so dead-letter the record and
    /// keep the transport.
    TooLarge,
    /// A transient broker, leader or network condition. The message is still
    /// deliverable, so the caller retries rather than dropping it.
    Retryable,
    /// The destination topic does not exist yet. The caller keeps the record
    /// and retries, as it does a retryable failure.
    MissingTopic,
    /// The broker refused this one record: a bad record, timestamp or topic
    /// name. Resending it fails the same way, and the rest of its block is fine.
    Refused,
    /// Retrying cannot help -- authorisation or a permanent topic error.
    Fatal,
}

/// Classify a produce-side failure by its librdkafka error code.
pub(crate) fn classify_send_failure(err: &KafkaError) -> SendFailure {
    match err.rdkafka_error_code() {
        Some(RDKafkaErrorCode::QueueFull) => SendFailure::QueueFull,
        Some(RDKafkaErrorCode::MessageSizeTooLarge) => SendFailure::TooLarge,
        Some(code) if is_retryable(code) => SendFailure::Retryable,
        Some(code) if is_missing_topic(code) => SendFailure::MissingTopic,
        Some(
            RDKafkaErrorCode::InvalidRecord
            | RDKafkaErrorCode::InvalidTimestamp
            | RDKafkaErrorCode::InvalidTopic,
        ) => SendFailure::Refused,
        _ => SendFailure::Fatal,
    }
}

/// A topic that does not exist yet or has been deleted. librdkafka raises
/// `UnknownPartition` for an assigned partition whose topic is gone, and it
/// clears when the topic comes back or the group rebalances.
fn is_missing_topic(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::UnknownTopicOrPartition
            | RDKafkaErrorCode::UnknownTopic
            | RDKafkaErrorCode::UnknownPartition
    )
}

/// Codes that clear without operator action, so the message is worth retrying.
///
/// Mirrors Kafka's own retriable-error set plus the librdkafka-local transport
/// and timeout codes. A missing topic is retried too, as
/// [`SendFailure::MissingTopic`], so it fails readiness and counts on its own.
fn is_retryable(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        // librdkafka-local: transport, DNS and timeout conditions.
        RDKafkaErrorCode::BrokerTransportFailure
            | RDKafkaErrorCode::Resolve
            | RDKafkaErrorCode::MessageTimedOut
            | RDKafkaErrorCode::AllBrokersDown
            | RDKafkaErrorCode::OperationTimedOut
            | RDKafkaErrorCode::ISRInsufficient
            // Broker-side: leadership, replication and coordinator churn.
            | RDKafkaErrorCode::LeaderNotAvailable
            | RDKafkaErrorCode::NotLeaderForPartition
            | RDKafkaErrorCode::RequestTimedOut
            | RDKafkaErrorCode::BrokerNotAvailable
            | RDKafkaErrorCode::ReplicaNotAvailable
            | RDKafkaErrorCode::NetworkException
            | RDKafkaErrorCode::CoordinatorNotAvailable
            | RDKafkaErrorCode::NotCoordinator
            | RDKafkaErrorCode::NotEnoughReplicas
            | RDKafkaErrorCode::NotEnoughReplicasAfterAppend
            | RDKafkaErrorCode::KafkaStorageError
            | RDKafkaErrorCode::FencedLeaderEpoch
            | RDKafkaErrorCode::UnknownLeaderEpoch
            | RDKafkaErrorCode::ThrottlingQuotaExceeded
    )
}

/// What a caller should do about a failed Kafka poll.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecvFailure {
    /// librdkafka reached the end of a partition. Informational, not a failure.
    EndOfPartition,
    /// A broker, network, coordinator or group-membership condition that
    /// librdkafka recovers from by itself. The caller keeps polling.
    Transient,
    /// A subscribed topic does not exist yet: one not deployed yet, a topic
    /// ensure that failed, a broker rebuilt. The consumer waits for it.
    MissingTopic,
    /// The broker refuses the client's credentials or TLS setup and none has
    /// accepted them yet. The consumer polls on, not ready, and is rebuilt on
    /// a backoff so a fixed CA bundle or password is read again.
    Refused,
    /// Retrying cannot help -- authorisation, invalid configuration, or an
    /// error flagged fatal.
    Permanent,
    /// A code this module does not classify. Treated as permanent, and logged
    /// by name so it can be classified.
    Unclassified,
}

/// What the consumer knows when it classifies a poll failure.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct RecvContext {
    /// Whether this consumer has reached a broker with its credentials before.
    /// An authentication or TLS failure after that is most likely a restarting
    /// broker. Before it, a refusal the operator has to fix.
    pub(crate) credentials_proven: bool,
}

/// Classify a consume-side failure returned by a poll.
pub(crate) fn classify_recv_failure(err: &KafkaError, ctx: RecvContext) -> RecvFailure {
    match err {
        KafkaError::PartitionEOF(_) => RecvFailure::EndOfPartition,
        // librdkafka raises the fatal flag when the client can no longer be used.
        KafkaError::MessageConsumptionFatal(_) => RecvFailure::Permanent,
        _ => match err.rdkafka_error_code() {
            Some(code) if is_retryable(code) || is_consumer_retryable(code) => {
                RecvFailure::Transient
            }
            Some(code) if is_missing_topic(code) => RecvFailure::MissingTopic,
            Some(code) if is_auth_failure(code) && ctx.credentials_proven => RecvFailure::Transient,
            Some(code) if is_auth_failure(code) => RecvFailure::Refused,
            Some(code) if is_recv_permanent(code) => RecvFailure::Permanent,
            _ => RecvFailure::Unclassified,
        },
    }
}

/// Consume-side codes that clear on librdkafka's own reconnect, rejoin or
/// refetch, on top of the transport set in [`is_retryable`].
fn is_consumer_retryable(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        // Coordinator discovery and loading.
        RDKafkaErrorCode::WaitingForCoordinator
            | RDKafkaErrorCode::CoordinatorLoadInProgress
            // Group membership churn: the member rejoins on the next poll.
            | RDKafkaErrorCode::RebalanceInProgress
            | RDKafkaErrorCode::IllegalGeneration
            | RDKafkaErrorCode::UnknownMemberId
            | RDKafkaErrorCode::FencedMemberEpoch
            | RDKafkaErrorCode::StaleMemberEpoch
            | RDKafkaErrorCode::AssignmentLost
            | RDKafkaErrorCode::PollExceeded
            // Local waits and broker-set changes.
            | RDKafkaErrorCode::TimedOutQueue
            | RDKafkaErrorCode::NodeUpdate
            | RDKafkaErrorCode::DestroyBroker
            | RDKafkaErrorCode::RebootstrapRequired
            | RDKafkaErrorCode::Retry
            // Leadership catching up.
            | RDKafkaErrorCode::OffsetNotAvailable
            | RDKafkaErrorCode::PreferredLeaderNotAvailable
    )
}

/// Authentication and TLS handshake failures: a refusal on first contact,
/// transient once the same credentials have worked.
pub(crate) fn is_auth_failure(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        RDKafkaErrorCode::Authentication
            | RDKafkaErrorCode::SSL
            | RDKafkaErrorCode::SaslAuthenticationFailed
            | RDKafkaErrorCode::IllegalSASLState
            | RDKafkaErrorCode::UnsupportedSASLMechanism
    )
}

/// Consume-side codes that need operator action whatever the consumer's history.
fn is_recv_permanent(code: RDKafkaErrorCode) -> bool {
    matches!(
        code,
        // Authorisation: an ACL has to change.
        RDKafkaErrorCode::TopicAuthorizationFailed
            | RDKafkaErrorCode::GroupAuthorizationFailed
            | RDKafkaErrorCode::ClusterAuthorizationFailed
            // Configuration the broker or client refuses.
            | RDKafkaErrorCode::InvalidArgument
            | RDKafkaErrorCode::InvalidConfig
            | RDKafkaErrorCode::InvalidGroupId
            | RDKafkaErrorCode::InvalidSessionTimeout
            | RDKafkaErrorCode::InconsistentGroupProtocol
            | RDKafkaErrorCode::UnsupportedVersion
            | RDKafkaErrorCode::UnsupportedFeature
            | RDKafkaErrorCode::UnsupportedAssignor
            // The client is finished or replaced.
            | RDKafkaErrorCode::Fatal
            | RDKafkaErrorCode::Fenced
            | RDKafkaErrorCode::FencedInstanceId
            // Offsets the operator chose not to reset automatically.
            | RDKafkaErrorCode::AutoOffsetReset
            | RDKafkaErrorCode::OffsetOutOfRange
            | RDKafkaErrorCode::LogTruncation
    )
}

/// Whether a failed synchronous commit can succeed if it is retried.
///
/// The generation-fencing codes are excluded: they mean the offsets belong to
/// an assignment this member no longer holds, so no retry can land them.
pub(crate) fn commit_is_retryable(err: &KafkaError) -> bool {
    err.rdkafka_error_code().is_some_and(|code| {
        is_retryable(code)
            || matches!(
                code,
                RDKafkaErrorCode::WaitingForCoordinator
                    | RDKafkaErrorCode::CoordinatorLoadInProgress
                    | RDKafkaErrorCode::RebalanceInProgress
                    | RDKafkaErrorCode::TimedOutQueue
                    | RDKafkaErrorCode::Retry
            )
    })
}

/// Poll-failure state for one consumer: counts transient failures, spaces the
/// polls that follow them, and reports an outage once rather than per poll.
#[derive(Debug, Default)]
pub(crate) struct RecvState {
    /// Transient failures since the last record arrived. Drives the backoff.
    consecutive: AtomicU32,
    degraded: DegradedLatch,
    /// Latches the missing-topic warn to the first of a run.
    missing: DegradedLatch,
    /// Set by the first record, which proves the credentials were accepted.
    received: AtomicBool,
}

impl RecvState {
    /// Count a transient poll failure. Warn on the first of a run only.
    pub(crate) fn record_transient(&self, err: &KafkaError) {
        let failures = self
            .consecutive
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);
        count_recv_error("transient");
        if self.degraded.enter() {
            tracing::warn!(
                error = %err,
                "kafka consume failed on a transient condition; polling on with backoff \
                 while librdkafka reconnects"
            );
        } else {
            tracing::debug!(error = %err, failures, "kafka consume still failing");
        }
    }

    /// Count a poll that found a subscribed topic missing, in the backoff
    /// with the transient failures. Warn on the first of a run only.
    pub(crate) fn record_missing_topic(&self, err: &KafkaError) {
        self.consecutive.fetch_add(1, Ordering::Relaxed);
        count_recv_error("missing_topic");
        if self.missing.enter() {
            tracing::warn!(
                error = %err,
                "kafka: a subscribed topic does not exist; waiting for it, consuming once \
                 librdkafka's next metadata refresh finds it"
            );
        } else {
            tracing::debug!(error = %err, "kafka: a subscribed topic is still missing");
        }
    }

    /// Count a poll refused for the client's credentials or TLS setup, in the
    /// backoff with the transient failures. [`AuthState`] logs the refusal.
    pub(crate) fn record_refused(&self, err: &KafkaError) {
        self.consecutive.fetch_add(1, Ordering::Relaxed);
        count_recv_error("refused");
        tracing::debug!(error = %err, "kafka consume refused; polling on");
    }

    /// Note a received record: report the first after a run of transient
    /// failures or a missing topic, and remember that the credentials work.
    pub(crate) fn record_success(&self) {
        // Load first: this runs once per poll and the flag is set only once.
        if !self.received.load(Ordering::Relaxed) {
            self.received.store(true, Ordering::Relaxed);
        }
        if self.missing.clear() {
            tracing::info!("kafka: the missing topic is being consumed");
        }
        if self.degraded.clear() {
            let failures = self.consecutive.swap(0, Ordering::Relaxed);
            tracing::info!(failures, "kafka consume resumed");
        } else {
            self.consecutive.store(0, Ordering::Relaxed);
        }
    }

    /// Whether a record has ever arrived on this consumer.
    pub(crate) fn has_received(&self) -> bool {
        self.received.load(Ordering::Relaxed)
    }

    /// How long to wait before the next poll after the current run of failures.
    pub(crate) fn backoff(&self) -> Duration {
        Backoff::TRANSIENT.delay(self.consecutive.load(Ordering::Relaxed))
    }

    /// Transient failures in the current run.
    #[cfg(test)]
    pub(crate) fn failures(&self) -> u32 {
        self.consecutive.load(Ordering::Relaxed)
    }
}

/// Count a poll failure that ends the consumer, and name a code this module
/// does not classify so it can be added.
pub(crate) fn record_permanent_recv_failure(err: &KafkaError, class: RecvFailure) {
    count_recv_error("permanent");
    if class == RecvFailure::Unclassified {
        tracing::error!(
            code = ?err.rdkafka_error_code(),
            error = %err,
            "kafka consume failed with a librdkafka code the transport does not classify; \
             treating it as permanent"
        );
    }
}

/// Count one poll failure by class.
fn count_recv_error(class: &'static str) {
    #[cfg(feature = "metrics")]
    ::metrics::counter!(
        "transport_recv_errors_total",
        "transport" => "kafka",
        "class" => class
    )
    .increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = class;
}

/// Edge latch for a sustained failure, so an outage logs once instead of once
/// per record.
///
/// Every send and poll path here runs per message or per poll at PB/day rates,
/// so the failure branch reports on the transition and leaves the count to the
/// metric.
#[derive(Debug, Default)]
pub(crate) struct DegradedLatch(AtomicBool);

impl DegradedLatch {
    /// True only on the transition INTO the failing state.
    pub(crate) fn enter(&self) -> bool {
        !self.0.swap(true, Ordering::Relaxed)
    }

    /// True only on the transition OUT of the failing state. Loads before it
    /// stores: the success path is per-record and a load is the cheaper half.
    pub(crate) fn clear(&self) -> bool {
        self.0.load(Ordering::Relaxed) && self.0.swap(false, Ordering::Relaxed)
    }
}

/// Whether a client's credentials and TLS setup are being refused, kept from
/// librdkafka's error callback so the send path and readiness can say why.
///
/// Before a broker first accepts the client, any authentication or TLS failure
/// is a refusal. After that one is most likely a broker restarting, which
/// librdkafka rides out, so it opens a run that any success ends, and only a
/// run lasting the grace (a rotated CA or password) is a refusal again.
///
/// A transport keeps one state per client role, the producer and the consumer,
/// across that role's rebuilds. A broker checks credentials per connection, so
/// one role's connection opened before a rotation can keep succeeding while
/// the other's new ones are refused. Evidence from a client built at an
/// earlier generation is ignored, as it comes from a setup since replaced.
#[derive(Debug, Default)]
pub(crate) struct AuthState {
    /// A broker has accepted this client, by reaching `UP` or confirming a record.
    proven: AtomicBool,
    /// The client is refused and no broker has accepted it yet.
    refused: AtomicBool,
    /// Latches the log line to the first refusal of a run.
    latch: DegradedLatch,
    /// The last refusal, for the message a caller sees.
    reason: parking_lot::Mutex<Option<String>>,
    /// librdkafka ended the client with a fatal error, and no new one is in place.
    ended: AtomicBool,
    /// The fatal error that ended it.
    ended_by: parking_lot::Mutex<String>,
    /// Client rebuilds asked for while refused. A client built at an earlier
    /// generation holds the setup that was refused and is replaced.
    generation: AtomicU64,
    /// When the current run of failures after proof began, on
    /// [`monotonic_ms`], or 0 with no run open. Any success ends the run.
    run_started_ms: AtomicU64,
    /// Woken by a refusal, a run opening or any other client error, so the refusal
    /// watch sleeps otherwise.
    pub(crate) changed: tokio::sync::Notify,
}

/// Milliseconds since this process first asked, never 0, so 0 can mean unset.
pub(crate) fn monotonic_ms() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let elapsed = START.get_or_init(std::time::Instant::now).elapsed();
    u64::try_from(elapsed.as_millis())
        .unwrap_or(u64::MAX)
        .saturating_add(1)
}

impl AuthState {
    /// Take an error from librdkafka's error callback. Returns whether it was an
    /// authentication or TLS failure, which this state has then handled.
    pub(crate) fn on_error(&self, err: &KafkaError, detail: &str) -> bool {
        self.on_error_at(err, detail, monotonic_ms())
    }

    /// [`on_error`](Self::on_error) from a client built at `generation`. A
    /// replaced client's authentication or TLS failure is handled and ignored.
    pub(crate) fn on_error_from(&self, err: &KafkaError, detail: &str, generation: u64) -> bool {
        if self.is_replaced(generation) {
            return err.rdkafka_error_code().is_some_and(is_auth_failure);
        }
        let is_auth = self.on_error(err, detail);
        if !is_auth {
            // A fatal error comes with the broker's own code, so the watch asks the client.
            self.changed.notify_one();
        }
        is_auth
    }

    /// [`mark_proven`](Self::mark_proven) by a client built at `generation`,
    /// ignored for a replaced client.
    pub(crate) fn mark_proven_by(&self, generation: u64) {
        if !self.is_replaced(generation) {
            self.mark_proven();
        }
    }

    /// Whether a client built at `generation` has been asked to be rebuilt.
    fn is_replaced(&self, generation: u64) -> bool {
        generation < self.generation.load(Ordering::Acquire)
    }

    /// [`on_error`](Self::on_error) at `now_ms` on [`monotonic_ms`].
    pub(crate) fn on_error_at(&self, err: &KafkaError, detail: &str, now_ms: u64) -> bool {
        let Some(code) = err.rdkafka_error_code().filter(|c| is_auth_failure(*c)) else {
            return false;
        };
        let named = super::openssl_floor::version_failure(detail)
            .map(|failure| format!("{failure}: {detail}"));
        let detail = named.as_deref().unwrap_or(detail);
        if self.proven.load(Ordering::Relaxed) {
            *self.reason.lock() = Some(format!("{code:?}: {detail}"));
            if self.refused.load(Ordering::Relaxed) {
                #[cfg(feature = "metrics")]
                ::metrics::counter!("transport_auth_refused_total", "transport" => "kafka")
                    .increment(1);
                return true;
            }
            if self
                .run_started_ms
                .compare_exchange(0, now_ms, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.changed.notify_one();
            }
            if self.latch.enter() {
                tracing::warn!(
                    code = ?code,
                    detail,
                    "kafka authentication or TLS failed after the credentials had worked; \
                     treating it as a restarting broker until auth_refusal_grace_secs passes \
                     with no success"
                );
            }
            return true;
        }
        *self.reason.lock() = Some(format!("{code:?}: {detail}"));
        self.refused.store(true, Ordering::Relaxed);
        self.changed.notify_one();
        #[cfg(feature = "metrics")]
        ::metrics::counter!("transport_auth_refused_total", "transport" => "kafka").increment(1);
        if self.latch.enter() {
            tracing::error!(
                code = ?code,
                detail,
                "kafka refused this client's credentials or TLS setup. Sends backpressure \
                 and readiness reports not-ready until a broker accepts it, and the client \
                 is rebuilt on a backoff to read a fixed setup. Check the broker CA, the \
                 client certificate and the SASL user and password"
            );
        }
        true
    }

    /// Record that a broker accepted this client: ends a refusal and any run of
    /// failures, and re-arms the log line for a later one.
    ///
    /// Runs per delivery and per received batch, so it only loads unless a run
    /// or a refusal is open.
    pub(crate) fn mark_proven(&self) {
        if self.proven.load(Ordering::Relaxed) {
            // SeqCst pairs with refuse_if_overdue, so a success and a promotion never both miss the other.
            if self.run_started_ms.load(Ordering::Relaxed) != 0 {
                self.run_started_ms.store(0, Ordering::SeqCst);
            }
            if self.refused.load(Ordering::SeqCst) && self.refused.swap(false, Ordering::SeqCst) {
                *self.reason.lock() = None;
                tracing::info!("kafka: a broker accepted this client's credentials again");
            }
            self.latch.clear();
            return;
        }
        self.proven.store(true, Ordering::Relaxed);
        self.refused.store(false, Ordering::Relaxed);
        *self.reason.lock() = None;
        if self.latch.clear() {
            tracing::info!("kafka: a broker accepted this client's credentials");
        }
    }

    /// Whether a broker has accepted this client.
    pub(crate) fn is_proven(&self) -> bool {
        self.proven.load(Ordering::Relaxed)
    }

    /// Whether the client can't be used: refused and never accepted yet, accepted
    /// once and refused for longer than the grace since, or ended.
    pub(crate) fn is_refused(&self) -> bool {
        self.refused.load(Ordering::Relaxed) || self.is_ended()
    }

    /// Whether librdkafka ended the client and no new one is in place.
    pub(crate) fn is_ended(&self) -> bool {
        self.ended.load(Ordering::Acquire)
    }

    /// Record that librdkafka ended the client built at `generation`, so it is
    /// rebuilt. Ignored for a replaced client.
    pub(crate) fn end(&self, error: &str, generation: u64) {
        {
            // Held over the check, so a late call can't mark the client after it.
            let mut ended_by = self.ended_by.lock();
            if self.is_replaced(generation) || self.is_ended() {
                return;
            }
            error.clone_into(&mut ended_by);
            self.ended.store(true, Ordering::Release);
        }
        tracing::warn!(
            error,
            "kafka: a fatal error ended the producer. Sends backpressure and readiness \
             reports not-ready until it is rebuilt"
        );
        self.changed.notify_one();
    }

    /// Record that a new client is in place of the one that ended.
    pub(crate) fn replaced(&self) {
        let was_ended = {
            let _marking = self.ended_by.lock();
            self.ended.swap(false, Ordering::AcqRel)
        };
        if was_ended {
            tracing::info!("kafka: rebuilt the producer a fatal error ended");
        }
    }

    /// Whether a success would end something open: no proof yet, a run of
    /// failures, or a refusal.
    pub(crate) fn awaits_success(&self) -> bool {
        !self.proven.load(Ordering::Relaxed) || self.run_started_ms.load(Ordering::Relaxed) != 0
    }

    /// When the open run of failures after proof began, if one is open.
    pub(crate) fn run_started_ms(&self) -> Option<u64> {
        Some(self.run_started_ms.load(Ordering::Acquire)).filter(|&ms| ms != 0)
    }

    /// Declare the client refused again once its run of failures after proof
    /// has lasted `grace` at `now_ms`, with no success between. Returns
    /// whether this call did so.
    pub(crate) fn refuse_if_overdue(&self, grace: std::time::Duration, now_ms: u64) -> bool {
        let Some(started) = self.run_started_ms() else {
            return false;
        };
        self.promote(started, grace, now_ms)
    }

    /// [`refuse_if_overdue`](Self::refuse_if_overdue) for the run read as
    /// starting at `started`, which a success may have ended since.
    fn promote(&self, started: u64, grace: std::time::Duration, now_ms: u64) -> bool {
        let grace_ms = u64::try_from(grace.as_millis()).unwrap_or(u64::MAX);
        if now_ms.saturating_sub(started) < grace_ms || self.refused.swap(true, Ordering::SeqCst) {
            return false;
        }
        // A success that ended the run since it was read saw `refused` unset, so undo it here.
        if self.run_started_ms.load(Ordering::SeqCst) != started {
            self.refused.store(false, Ordering::SeqCst);
            return false;
        }
        #[cfg(feature = "metrics")]
        ::metrics::counter!("transport_auth_refused_total", "transport" => "kafka").increment(1);
        tracing::error!(
            grace_secs = grace.as_secs(),
            reason = self.reason.lock().as_deref().unwrap_or(""),
            "kafka refused this client's credentials or TLS setup for the whole grace after \
             they had worked. Readiness reports not-ready and the client is rebuilt on a \
             backoff to read a rotated CA bundle, certificate or password"
        );
        true
    }

    /// Why the client can't be used, while it is refused or ended.
    pub(crate) fn refusal(&self) -> Option<String> {
        if self.is_ended() {
            let error = self.ended_by.lock();
            return Some(format!("a fatal error ended the kafka producer ({error})"));
        }
        if !self.is_refused() {
            return None;
        }
        let reason = self.reason.lock();
        let reason = reason.as_deref()?;
        Some(format!(
            "kafka refused this client's credentials or TLS setup ({reason})"
        ))
    }

    /// The current rebuild generation.
    pub(crate) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Ask every client built before now to be rebuilt, and return the new generation.
    pub(crate) fn advance_generation(&self) -> u64 {
        self.generation
            .fetch_add(1, Ordering::AcqRel)
            .saturating_add(1)
    }
}

/// Broker-side delivery outcomes, recorded from librdkafka's poll thread.
///
/// A produce call only reports that a message was QUEUED. Whether the broker
/// took it arrives asynchronously in the delivery callback, so a context that
/// discards that callback reports full throughput while losing records.
#[derive(Debug, Default)]
pub(crate) struct DeliveryState {
    failures: AtomicU64,
    /// Delivery reports handled, either outcome.
    reports: AtomicU64,
    degraded: DegradedLatch,
}

impl DeliveryState {
    /// Count every failed delivery. Report the first of a run.
    pub(crate) fn record_failure(&self, err: &KafkaError, topic: &str, partition: i32) {
        self.failures.fetch_add(1, Ordering::Relaxed);
        super::KafkaTransport::count_send_error();
        if self.degraded.enter() {
            tracing::warn!(
                topic,
                partition,
                class = ?classify_send_failure(err),
                error = %err,
                "kafka delivery failed"
            );
        }
    }

    /// Report the first success after a run of failures.
    pub(crate) fn record_success(&self) {
        if self.degraded.clear() {
            tracing::info!("kafka delivery recovered");
        }
    }

    /// Deliveries the broker refused or never acknowledged.
    pub(crate) fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Delivery reports handled so far, acked and failed alike.
    pub(crate) fn reports(&self) -> u64 {
        self.reports.load(Ordering::Relaxed)
    }

    /// Record a delivery report of either outcome.
    pub(crate) fn record(&self, result: &rdkafka::producer::DeliveryResult<'_>) {
        use rdkafka::message::Message as _;
        self.reports.fetch_add(1, Ordering::Relaxed);
        match result {
            Ok(_) => self.record_success(),
            Err((err, msg)) => self.record_failure(err, msg.topic(), msg.partition()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delivery_failures_are_counted_not_discarded() {
        let state = DeliveryState::default();
        let err = KafkaError::MessageProduction(RDKafkaErrorCode::TopicAuthorizationFailed);

        assert_eq!(state.failures(), 0);
        state.record_failure(&err, "events.land", 0);
        state.record_failure(&err, "events.land", 1);
        assert_eq!(
            state.failures(),
            2,
            "every failed delivery must be counted -- a discarded report is a \
             lost record reported as throughput"
        );
    }

    #[test]
    fn delivery_state_latches_the_outage_and_clears_on_recovery() {
        let state = DeliveryState::default();
        let err = KafkaError::MessageProduction(RDKafkaErrorCode::BrokerTransportFailure);

        state.record_failure(&err, "events.land", 0);
        state.record_failure(&err, "events.land", 0);
        assert!(
            !state.degraded.enter(),
            "a run of failures stays latched after the first"
        );
        state.record_success();
        assert!(state.degraded.enter(), "recovery cleared the latch");
        assert_eq!(state.failures(), 2);
    }

    #[test]
    fn degraded_latch_fires_once_per_transition() {
        let latch = DegradedLatch::default();
        assert!(latch.enter(), "first failure is the transition");
        assert!(!latch.enter(), "a sustained outage must not re-log");
        assert!(!latch.enter());
        assert!(latch.clear(), "recovery is a transition too");
        assert!(!latch.clear(), "a healthy run must not log per record");
        assert!(latch.enter(), "the latch re-arms after recovery");
    }

    #[test]
    fn auth_state_takes_only_authentication_and_tls_errors() {
        for (code, handled) in [
            (RDKafkaErrorCode::Authentication, true),
            (RDKafkaErrorCode::SSL, true),
            (RDKafkaErrorCode::SaslAuthenticationFailed, true),
            (RDKafkaErrorCode::AllBrokersDown, false),
            (RDKafkaErrorCode::BrokerTransportFailure, false),
            (RDKafkaErrorCode::MessageTimedOut, false),
            (RDKafkaErrorCode::TopicAuthorizationFailed, false),
        ] {
            let auth = AuthState::default();
            let taken = auth.on_error(&KafkaError::Global(code), "ssl://broker/bootstrap: refused");
            assert_eq!(taken, handled, "{code:?} handled");
            assert_eq!(auth.is_refused(), handled, "{code:?} refused");
            assert_eq!(auth.refusal().is_some(), handled, "{code:?} reason kept");
        }
    }

    /// After the credentials worked, a run of failures is a restarting broker
    /// until it has lasted the grace with no success between, then a refusal
    /// again, which the next success ends.
    #[test]
    fn a_proven_client_is_refused_again_only_past_the_grace() {
        let grace = std::time::Duration::from_secs(120);
        let auth = AuthState::default();
        let refusal = KafkaError::Global(RDKafkaErrorCode::SaslAuthenticationFailed);
        assert!(auth.on_error_at(&refusal, "bad password", 1_000));
        assert!(auth.refusal().is_some_and(|r| r.contains("bad password")));

        auth.mark_proven();
        assert!(auth.is_proven() && !auth.is_refused() && auth.refusal().is_none());

        // A run that a success ends never becomes a refusal.
        assert!(auth.on_error_at(&refusal, "broker restarting", 10_000));
        assert!(!auth.refuse_if_overdue(grace, 129_999), "inside the grace");
        auth.mark_proven();
        assert!(auth.run_started_ms().is_none(), "a success ends the run");
        assert!(!auth.refuse_if_overdue(grace, 1_000_000), "no run is open");

        // A run that lasts the grace is a refusal again.
        assert!(auth.on_error_at(&refusal, "rotated password", 200_000));
        assert!(auth.on_error_at(&refusal, "rotated password", 250_000));
        assert_eq!(
            auth.run_started_ms(),
            Some(200_000),
            "the run keeps its start"
        );
        assert!(!auth.refuse_if_overdue(grace, 319_999));
        assert!(!auth.is_refused());
        assert!(auth.refuse_if_overdue(grace, 320_000));
        assert!(auth.is_refused());
        assert!(
            auth.refusal()
                .is_some_and(|r| r.contains("rotated password"))
        );
        assert!(!auth.refuse_if_overdue(grace, 400_000), "declared once");

        auth.mark_proven();
        assert!(!auth.is_refused() && auth.refusal().is_none() && auth.run_started_ms().is_none());
    }

    /// Evidence from a client built before the latest rebuild comes from a
    /// replaced setup: its success neither ends a refusal nor a run, and its
    /// failure opens no run. The rebuilt client's evidence counts.
    #[test]
    fn a_replaced_clients_evidence_is_ignored() {
        let grace = std::time::Duration::from_secs(120);
        let refusal = KafkaError::Global(RDKafkaErrorCode::SaslAuthenticationFailed);
        let auth = AuthState::default();
        auth.mark_proven_by(0);
        assert!(auth.on_error_from(&refusal, "rotated", 0));
        assert!(auth.refuse_if_overdue(grace, monotonic_ms() + 200_000));
        let current = auth.advance_generation();

        auth.mark_proven_by(current - 1);
        assert!(
            auth.is_refused(),
            "a replaced client's success ends no refusal"
        );

        auth.mark_proven_by(current);
        assert!(!auth.is_refused(), "the rebuilt client's success does");
        assert!(
            auth.on_error_from(&refusal, "old connection", current - 1),
            "a replaced client's refusal is still handled"
        );
        assert_eq!(auth.run_started_ms(), None, "and opens no run");
        assert!(auth.on_error_from(&refusal, "rebuilt client", current));
        assert!(
            auth.run_started_ms().is_some(),
            "the rebuilt client's opens one"
        );
    }

    /// A success between reading the run and promoting it ends the run, so the
    /// promotion leaves the client accepted, where nothing but a record could
    /// clear it: broker statistics prove a client only while a run is open.
    #[test]
    fn a_success_racing_the_promotion_leaves_the_client_accepted() {
        let grace = std::time::Duration::from_secs(120);
        let refusal = KafkaError::Global(RDKafkaErrorCode::SaslAuthenticationFailed);
        let auth = AuthState::default();
        auth.mark_proven();
        assert!(auth.on_error_at(&refusal, "rotated", 1_000));
        let started = auth.run_started_ms().expect("a run is open");
        auth.mark_proven();
        assert!(!auth.promote(started, grace, 200_000));
        assert!(!auth.is_refused(), "refused with no run open");

        // The same race on two threads, through the public calls.
        let grace = std::time::Duration::from_millis(1);
        for round in 0..5_000 {
            let auth = std::sync::Arc::new(AuthState::default());
            auth.mark_proven();
            auth.on_error_at(&refusal, "rotated", 1);
            let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
            let (promoter_auth, promoter_barrier) = (
                std::sync::Arc::clone(&auth),
                std::sync::Arc::clone(&barrier),
            );
            let promoter = std::thread::spawn(move || {
                promoter_barrier.wait();
                promoter_auth.refuse_if_overdue(grace, 10_000)
            });
            barrier.wait();
            auth.mark_proven();
            promoter.join().unwrap();
            assert!(
                !auth.is_refused() || auth.awaits_success(),
                "round {round}: refused with no run open"
            );
        }
    }

    #[cfg(feature = "logger")]
    #[test]
    fn a_refusal_is_logged_once_at_error_and_a_proven_blip_once_at_warn() {
        use std::sync::{Arc, Mutex};
        use tracing_subscriber::layer::SubscriberExt;

        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buf = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&buf);
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(move || Sink(Arc::clone(&writer))),
        );
        let refusal = KafkaError::Global(RDKafkaErrorCode::SSL);
        let auth = AuthState::default();
        tracing::subscriber::with_default(subscriber, || {
            // librdkafka repeats the error on every reconnect.
            for _ in 0..1000 {
                auth.on_error(&refusal, "certificate verify failed");
            }
            auth.mark_proven();
            for _ in 0..1000 {
                auth.on_error(&refusal, "broker restarting");
            }
        });

        let out = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
        let count = |needle: &str| out.matches(needle).count();
        assert_eq!(count("ERROR"), 1, "{out}");
        assert_eq!(count("refused this client's credentials"), 1, "{out}");
        assert_eq!(count("accepted this client's credentials"), 1, "{out}");
        assert_eq!(count("WARN"), 1, "{out}");
    }

    #[test]
    fn queue_full_is_its_own_class() {
        let err = KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull);
        assert_eq!(classify_send_failure(&err), SendFailure::QueueFull);
    }

    #[test]
    fn an_oversize_record_is_its_own_class() {
        // Classing it fatal tears the transport down over one poison record.
        // Classing it retryable loops on a record no retry can deliver.
        let err = KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge);
        assert_eq!(classify_send_failure(&err), SendFailure::TooLarge);
    }

    #[test]
    fn transient_broker_conditions_are_retryable_not_fatal() {
        // Reporting any of these as fatal drops a deliverable message in an
        // at-least-once pipeline.
        for code in [
            RDKafkaErrorCode::MessageTimedOut,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::NotLeaderForPartition,
            RDKafkaErrorCode::RequestTimedOut,
            RDKafkaErrorCode::NotEnoughReplicas,
            RDKafkaErrorCode::CoordinatorNotAvailable,
            RDKafkaErrorCode::ThrottlingQuotaExceeded,
        ] {
            let err = KafkaError::MessageProduction(code);
            assert_eq!(
                classify_send_failure(&err),
                SendFailure::Retryable,
                "{code:?} should be retryable"
            );
        }
    }

    #[test]
    fn permanent_conditions_stay_fatal() {
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::ClusterAuthorizationFailed,
            RDKafkaErrorCode::InvalidArgument,
        ] {
            let err = KafkaError::MessageProduction(code);
            assert_eq!(
                classify_send_failure(&err),
                SendFailure::Fatal,
                "{code:?} should be fatal"
            );
        }
    }

    /// A record the broker refuses is refused alone, never the whole transport.
    #[test]
    fn a_refused_record_is_refused_not_fatal() {
        for code in [
            RDKafkaErrorCode::InvalidRecord,
            RDKafkaErrorCode::InvalidTimestamp,
            RDKafkaErrorCode::InvalidTopic,
        ] {
            assert_eq!(
                classify_send_failure(&KafkaError::MessageProduction(code)),
                SendFailure::Refused,
                "{code:?}"
            );
        }
    }

    /// A send to a topic that does not exist yet, or was deleted, is retried,
    /// never fatal: a failed topic ensure, a rebuilt broker or a recreated
    /// topic clears on its own.
    #[test]
    fn a_missing_destination_topic_is_retried() {
        for code in [
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::UnknownTopic,
            RDKafkaErrorCode::UnknownPartition,
        ] {
            assert_eq!(
                classify_send_failure(&KafkaError::MessageProduction(code)),
                SendFailure::MissingTopic,
                "{code:?}"
            );
        }
    }

    #[test]
    fn an_error_carrying_no_code_is_fatal() {
        // Classification reads the code, so a codeless error must not be
        // mistaken for a retryable one.
        assert_eq!(
            classify_send_failure(&KafkaError::Canceled),
            SendFailure::Fatal
        );
    }

    #[test]
    fn a_substring_match_on_the_rendered_text_cannot_reach_this_verdict() {
        // MessageTimedOut renders without any "queue full" text, so text
        // matching can only call it fatal. By code it is retryable. Pins the
        // classifier to the code and blocks a return to string matching.
        let err = KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut);
        let rendered = err.to_string();
        assert!(
            !rendered.contains("queue full") && !rendered.contains("Local: Queue full"),
            "unexpected rendering: {rendered}"
        );
        assert_eq!(classify_send_failure(&err), SendFailure::Retryable);
    }

    // ---- consume side ------------------------------------------------------

    /// A consumer that has not yet reached a broker with its credentials.
    const FIRST_CONTACT: RecvContext = RecvContext {
        credentials_proven: false,
    };

    /// A consumer whose credentials a broker has already accepted.
    const PROVEN: RecvContext = RecvContext {
        credentials_proven: true,
    };

    #[test]
    fn an_unavailable_broker_never_ends_the_consumer() {
        // Each of these ended a running pipeline when every poll error was
        // fatal. librdkafka reconnects and rejoins on its own.
        for code in [
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
            RDKafkaErrorCode::Resolve,
            RDKafkaErrorCode::OperationTimedOut,
            RDKafkaErrorCode::RequestTimedOut,
            RDKafkaErrorCode::NetworkException,
            RDKafkaErrorCode::BrokerNotAvailable,
            RDKafkaErrorCode::LeaderNotAvailable,
            RDKafkaErrorCode::NotLeaderForPartition,
            RDKafkaErrorCode::CoordinatorNotAvailable,
            RDKafkaErrorCode::NotCoordinator,
            RDKafkaErrorCode::WaitingForCoordinator,
            RDKafkaErrorCode::CoordinatorLoadInProgress,
            RDKafkaErrorCode::RebalanceInProgress,
            RDKafkaErrorCode::IllegalGeneration,
            RDKafkaErrorCode::UnknownMemberId,
            RDKafkaErrorCode::FencedMemberEpoch,
            RDKafkaErrorCode::StaleMemberEpoch,
            RDKafkaErrorCode::AssignmentLost,
            RDKafkaErrorCode::PollExceeded,
            RDKafkaErrorCode::TimedOutQueue,
            RDKafkaErrorCode::DestroyBroker,
            RDKafkaErrorCode::RebootstrapRequired,
        ] {
            let err = KafkaError::MessageConsumption(code);
            assert_eq!(
                classify_recv_failure(&err, FIRST_CONTACT),
                RecvFailure::Transient,
                "{code:?} should keep the consumer polling"
            );
        }
    }

    #[test]
    fn a_failure_no_retry_can_clear_still_surfaces() {
        for code in [
            RDKafkaErrorCode::TopicAuthorizationFailed,
            RDKafkaErrorCode::GroupAuthorizationFailed,
            RDKafkaErrorCode::ClusterAuthorizationFailed,
            RDKafkaErrorCode::InvalidArgument,
            RDKafkaErrorCode::InvalidConfig,
            RDKafkaErrorCode::Fatal,
            RDKafkaErrorCode::AutoOffsetReset,
        ] {
            let err = KafkaError::MessageConsumption(code);
            assert_eq!(
                classify_recv_failure(&err, FIRST_CONTACT),
                RecvFailure::Permanent,
                "{code:?} should end the consumer"
            );
        }
    }

    /// Nothing has accepted these credentials yet: a refusal the operator fixes
    /// while the consumer polls on, never an error that ends it.
    #[test]
    fn an_auth_failure_on_first_contact_is_a_refusal() {
        for code in [
            RDKafkaErrorCode::Authentication,
            RDKafkaErrorCode::SSL,
            RDKafkaErrorCode::SaslAuthenticationFailed,
            RDKafkaErrorCode::IllegalSASLState,
            RDKafkaErrorCode::UnsupportedSASLMechanism,
        ] {
            let err = KafkaError::MessageConsumption(code);
            assert_eq!(
                classify_recv_failure(&err, FIRST_CONTACT),
                RecvFailure::Refused,
                "{code:?} on first contact keeps the consumer polling, not ready"
            );
        }
    }

    #[test]
    fn a_refused_poll_backs_off_and_counts_toward_the_run() {
        let state = RecvState::default();
        let err = KafkaError::MessageConsumption(RDKafkaErrorCode::SSL);
        state.record_refused(&err);
        state.record_refused(&err);
        assert_eq!(state.failures(), 2);
        state.record_success();
        assert_eq!(state.failures(), 0);
    }

    #[test]
    fn each_advance_asks_for_a_newer_generation() {
        let auth = AuthState::default();
        assert_eq!(auth.generation(), 0);
        assert_eq!(auth.advance_generation(), 1);
        assert_eq!(auth.advance_generation(), 2);
        assert_eq!(auth.generation(), 2);
    }

    #[test]
    fn an_auth_failure_after_the_credentials_worked_is_a_restarting_broker() {
        for code in [
            RDKafkaErrorCode::Authentication,
            RDKafkaErrorCode::SSL,
            RDKafkaErrorCode::SaslAuthenticationFailed,
            RDKafkaErrorCode::IllegalSASLState,
            RDKafkaErrorCode::UnsupportedSASLMechanism,
        ] {
            let err = KafkaError::MessageConsumption(code);
            assert_eq!(
                classify_recv_failure(&err, PROVEN),
                RecvFailure::Transient,
                "{code:?} after the credentials worked should keep the consumer polling"
            );
        }
        // Authorisation is an ACL decision, not a restart, so it stays permanent.
        let denied = KafkaError::MessageConsumption(RDKafkaErrorCode::TopicAuthorizationFailed);
        assert_eq!(
            classify_recv_failure(&denied, PROVEN),
            RecvFailure::Permanent
        );
    }

    #[test]
    fn the_fatal_flag_wins_over_a_transient_code() {
        // librdkafka can flag any code fatal. The client is unusable after it.
        let err = KafkaError::MessageConsumptionFatal(RDKafkaErrorCode::BrokerTransportFailure);
        assert_eq!(
            classify_recv_failure(&err, FIRST_CONTACT),
            RecvFailure::Permanent
        );
        assert_eq!(classify_recv_failure(&err, PROVEN), RecvFailure::Permanent);
    }

    /// A missing topic is waited for, whether or not the consumer may create
    /// it and whatever its history: nothing about it ends the consumer. A
    /// subscribed topic deleted under a live consumer raises `UnknownPartition`.
    #[test]
    fn a_missing_topic_is_waited_for() {
        for code in [
            RDKafkaErrorCode::UnknownTopicOrPartition,
            RDKafkaErrorCode::UnknownTopic,
            RDKafkaErrorCode::UnknownPartition,
        ] {
            for ctx in [FIRST_CONTACT, PROVEN] {
                let err = KafkaError::MessageConsumption(code);
                assert_eq!(
                    classify_recv_failure(&err, ctx),
                    RecvFailure::MissingTopic,
                    "{code:?}, {ctx:?}"
                );
            }
        }
        // An authorisation failure on a topic is still the operator's to fix.
        let denied = KafkaError::MessageConsumption(RDKafkaErrorCode::TopicAuthorizationFailed);
        assert_eq!(
            classify_recv_failure(&denied, PROVEN),
            RecvFailure::Permanent
        );
    }

    #[test]
    fn a_missing_topic_backs_off_and_a_record_resets_the_run() {
        let state = RecvState::default();
        let err = KafkaError::MessageConsumption(RDKafkaErrorCode::UnknownTopicOrPartition);
        state.record_missing_topic(&err);
        state.record_missing_topic(&err);
        assert_eq!(state.failures(), 2, "each wait counts toward the backoff");
        state.record_success();
        assert_eq!(state.failures(), 0);
    }

    #[test]
    fn end_of_partition_is_not_a_failure() {
        assert_eq!(
            classify_recv_failure(&KafkaError::PartitionEOF(3), FIRST_CONTACT),
            RecvFailure::EndOfPartition
        );
    }

    #[test]
    fn an_unlisted_code_is_unclassified_and_ends_the_consumer_by_name() {
        // Unclassified is handled as permanent, with its own log line.
        for err in [
            KafkaError::MessageConsumption(RDKafkaErrorCode::BadMessage),
            KafkaError::MessageConsumption(RDKafkaErrorCode::InvalidRecord),
            KafkaError::Canceled,
        ] {
            assert_eq!(
                classify_recv_failure(&err, PROVEN),
                RecvFailure::Unclassified,
                "{err:?}"
            );
        }
    }

    #[test]
    fn a_commit_is_retried_only_while_the_offsets_can_still_land() {
        for code in [
            RDKafkaErrorCode::WaitingForCoordinator,
            RDKafkaErrorCode::CoordinatorNotAvailable,
            RDKafkaErrorCode::NotCoordinator,
            RDKafkaErrorCode::CoordinatorLoadInProgress,
            RDKafkaErrorCode::RebalanceInProgress,
            RDKafkaErrorCode::RequestTimedOut,
            RDKafkaErrorCode::BrokerTransportFailure,
            RDKafkaErrorCode::AllBrokersDown,
        ] {
            assert!(
                commit_is_retryable(&KafkaError::ConsumerCommit(code)),
                "{code:?} should be retried"
            );
        }
        // A new generation owns the partitions: retrying cannot land these offsets.
        for code in [
            RDKafkaErrorCode::IllegalGeneration,
            RDKafkaErrorCode::UnknownMemberId,
            RDKafkaErrorCode::FencedMemberEpoch,
            RDKafkaErrorCode::StaleMemberEpoch,
            RDKafkaErrorCode::GroupAuthorizationFailed,
        ] {
            assert!(
                !commit_is_retryable(&KafkaError::ConsumerCommit(code)),
                "{code:?} should not be retried"
            );
        }
    }

    #[test]
    fn recv_state_backs_off_through_an_outage_and_resets_on_recovery() {
        let ceiling = Duration::from_secs(2);
        let state = RecvState::default();
        let err = KafkaError::MessageConsumption(RDKafkaErrorCode::AllBrokersDown);
        for _ in 0..10 {
            state.record_transient(&err);
        }
        assert!(
            state.backoff() >= ceiling * 4 / 5 && state.backoff() <= ceiling,
            "a sustained outage backs off to the ceiling, got {:?}",
            state.backoff()
        );
        assert!(!state.degraded.enter(), "the outage stays latched");
        assert!(!state.has_received());
        state.record_success();
        assert!(state.has_received(), "a record proves the credentials");
        assert_eq!(state.consecutive.load(Ordering::Relaxed), 0);
        assert!(
            state.backoff() <= Duration::from_millis(120),
            "a record resets the backoff"
        );
        assert!(state.degraded.enter(), "recovery cleared the latch");
    }
}
