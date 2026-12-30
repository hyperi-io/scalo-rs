// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/admin.rs
// Purpose:   Kafka administrative operations
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka administrative operations.
//!
//! `KafkaAdmin` provides programmatic access to managing consumer group offsets,
//! topic configuration, and partition management. Matches the Python
//! `scalo.kafka.KafkaAdmin` API.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::kafka::{KafkaAdmin, KafkaConfig};
//!
//! let config = KafkaConfig::default();
//! let admin = KafkaAdmin::new(&config)?;
//!
//! // Reset consumer group to earliest
//! admin.reset_offsets_to_earliest("my-group", "events", None).await?;
//!
//! // Get consumer lag
//! let lag = admin.get_consumer_lag("my-group", "events").await?;
//! for (partition, lag) in lag {
//!     println!("Partition {}: lag {}", partition, lag);
//! }
//! ```

use super::config::{KafkaConfig, MESSAGE_MAX_BYTES, raw_layer};
use crate::transport::error::{TransportError, TransportResult};
use rdkafka::admin::{
    AdminClient, AdminOptions, AlterConfig, ConfigEntry, ConfigSource, NewPartitions, NewTopic,
    ResourceSpecifier, TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::error::KafkaError;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList, TopicPartitionListElem};
use rdkafka::types::RDKafkaErrorCode;
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

/// Information about a topic.
#[derive(Debug, Clone)]
pub struct TopicInfo {
    /// Topic name.
    pub name: String,
    /// Number of partitions.
    pub partition_count: i32,
    /// Replication factor (from first partition's ISR).
    pub replication_factor: i32,
}

/// Build the create-topic requests, each carrying the record-size ceiling.
///
/// A topic created with no `max.message.bytes` of its own inherits the broker's
/// `message.max.bytes`, which is 1 MiB on a stock broker -- so the 16 MiB record
/// the producer is configured to send is refused by the very topic scalo just
/// created, and the refusal arrives as a dead-lettered record rather than a
/// configuration error. `max_message_bytes` is a string because librdkafka's
/// topic config is string-valued, and it has to outlive the returned requests.
fn create_topic_requests<'a>(
    topics: &'a [(&'a str, i32, i32)],
    max_message_bytes: &'a str,
) -> Vec<NewTopic<'a>> {
    topics
        .iter()
        .map(|(name, partitions, replication)| {
            NewTopic::new(name, *partitions, TopicReplication::Fixed(*replication))
                .set("max.message.bytes", max_message_bytes)
        })
        .collect()
}

/// Whether asking for a topic that doesn't exist creates it.
const AUTO_CREATE: &str = "allow.auto.create.topics";

/// Build the admin client's config: connection and security, then the profile
/// defaults and `librdkafka_overrides`, whose keys replace the other librdkafka
/// name for their property.
///
/// # Errors
///
/// `TransportError::Config` when [`super::set_tls`] or [`super::finish_tls`]
/// refuses the client.
pub(super) fn admin_client_config(config: &KafkaConfig) -> TransportResult<ClientConfig> {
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

    super::set_tls(&mut client_config, config)?;

    // After the fields above, so a raw override wins.
    let rdkafka_config = config.build_librdkafka_config();
    super::apply_layer(&mut client_config, &raw_layer(&rdkafka_config));
    // Nothing polls the admin's handles for statistics, so each event would
    // sit on the client's queue for the life of the process.
    client_config.set("statistics.interval.ms", "0");
    // librdkafka lets every client but a consumer create a topic by asking for it.
    if client_config.get(AUTO_CREATE).is_none() {
        client_config.set(AUTO_CREATE, "false");
    }
    super::finish_tls(&mut client_config, config)?;
    Ok(client_config)
}

/// An admin client for `config`, which belongs to no consumer group.
///
/// A consumer connects to its group's coordinator once it reaches a broker, and
/// dropping it before that connection is up logs an error. So a client built
/// to list topics and dropped is this one.
///
/// # Errors
///
/// As [`KafkaAdmin::new`].
pub(super) fn groupless_client(
    config: &KafkaConfig,
) -> TransportResult<AdminClient<DefaultClientContext>> {
    build_admin_client(&admin_client_config(&super::checked_config(config)?)?)
}

fn build_admin_client(
    client_config: &ClientConfig,
) -> TransportResult<AdminClient<DefaultClientContext>> {
    client_config
        .create()
        .map_err(|e| super::client_build_error("admin client", &e))
}

/// Every topic name the broker lists to `client`.
///
/// # Errors
///
/// `TransportError::Admin` when the metadata fetch fails.
pub(super) fn topic_names(
    client: &AdminClient<DefaultClientContext>,
) -> TransportResult<Vec<String>> {
    let metadata = client
        .inner()
        .fetch_metadata(None, Duration::from_secs(10))
        .map_err(|e| TransportError::Admin(format!("Failed to fetch metadata: {e}")))?;
    Ok(metadata
        .topics()
        .iter()
        .map(|t| t.name().to_string())
        .collect())
}

/// The config of a consumer bound to `group_id`, for that group's offsets.
fn group_consumer_config(client_config: &ClientConfig, group_id: &str) -> ClientConfig {
    let mut group_config = client_config.clone();
    group_config.set("group.id", group_id);
    group_config.set("enable.auto.commit", "false");
    group_config
}

/// Kafka administrative client.
///
/// Provides operations for managing consumer group offsets, topic configuration,
/// and partition scaling. Designed to match the Python `KafkaAdmin` API.
pub struct KafkaAdmin {
    inner: Arc<Inner>,
}

/// The admin client, and the config a group consumer is built from.
struct Inner {
    admin: AdminClient<DefaultClientContext>,
    config: ClientConfig,
}

impl KafkaAdmin {
    /// Create a new Kafka admin client.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the provider preset or
    /// [`KafkaConfig::validate`] refuses the config, as
    /// [`KafkaTransport::new`](super::KafkaTransport::new) does, or when
    /// librdkafka refuses a key, a value or their combination.
    /// `TransportError::Connection` when librdkafka cannot start a client's
    /// threads.
    pub fn new(config: &KafkaConfig) -> TransportResult<Self> {
        let config = &super::checked_config(config)?;
        let client_config = admin_client_config(config)?;

        let admin = build_admin_client(&client_config)?;

        Ok(Self {
            inner: Arc::new(Inner {
                admin,
                config: client_config,
            }),
        })
    }

    /// Run `work` on the blocking pool, because librdkafka's offset calls wait
    /// for the broker on the thread they're made on. With no tokio runtime there
    /// is no pool, so `work` runs here.
    ///
    /// `work` outlives a dropped call, and [`Claim::take`] tells it of one.
    async fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Inner, &Claim) -> TransportResult<T> + Send + 'static,
    ) -> TransportResult<T> {
        let inner = Arc::clone(&self.inner);
        let claim = Claim::default();
        let _dropped = GiveUp(claim.clone());
        let work = move || work(&inner, &claim);
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => runtime.spawn_blocking(work).await.unwrap_or_else(|e| {
                Err(TransportError::Admin(format!(
                    "The admin call did not finish: {e}"
                )))
            }),
            Err(_) => work(),
        }
    }

    // --- Consumer Group Offset Management ---

    /// Reset consumer group offsets to earliest (reprocess all messages).
    ///
    /// The consumer group must be stopped (no active consumers) before resetting.
    ///
    /// # Arguments
    ///
    /// * `group_id` - Consumer group ID
    /// * `topic` - Topic name
    /// * `partitions` - Specific partitions to reset, or None for all
    ///
    /// A call dropped before it returns, by a timeout say, moves the group only
    /// if it was already committing.
    ///
    /// # Errors
    ///
    /// Returns error if offset reset fails.
    pub async fn reset_offsets_to_earliest(
        &self,
        group_id: &str,
        topic: &str,
        partitions: Option<&[i32]>,
    ) -> TransportResult<()> {
        self.reset(group_id, topic, partitions, ResetTo::Earliest)
            .await
    }

    /// Reset consumer group offsets to latest (skip to end).
    ///
    /// # Arguments
    ///
    /// * `group_id` - Consumer group ID
    /// * `topic` - Topic name
    /// * `partitions` - Specific partitions to reset, or None for all
    ///
    /// A call dropped before it returns, by a timeout say, moves the group only
    /// if it was already committing.
    ///
    /// # Errors
    ///
    /// Returns error if offset reset fails.
    pub async fn reset_offsets_to_latest(
        &self,
        group_id: &str,
        topic: &str,
        partitions: Option<&[i32]>,
    ) -> TransportResult<()> {
        self.reset(group_id, topic, partitions, ResetTo::Latest)
            .await
    }

    /// Reset consumer group offsets to a specific timestamp.
    ///
    /// Offsets are set to the first message at or after the specified timestamp.
    /// A partition whose messages are all older goes to its end.
    ///
    /// # Arguments
    ///
    /// * `group_id` - Consumer group ID
    /// * `topic` - Topic name
    /// * `timestamp_ms` - Unix timestamp in milliseconds
    /// * `partitions` - Specific partitions to reset, or None for all
    ///
    /// A call dropped before it returns, by a timeout say, moves the group only
    /// if it was already committing.
    ///
    /// # Errors
    ///
    /// Returns error if offset reset fails, or if no partition has a message at
    /// or after the timestamp, which leaves the group where it was.
    pub async fn reset_offsets_to_timestamp(
        &self,
        group_id: &str,
        topic: &str,
        timestamp_ms: i64,
        partitions: Option<&[i32]>,
    ) -> TransportResult<()> {
        self.reset(
            group_id,
            topic,
            partitions,
            ResetTo::Timestamp(timestamp_ms),
        )
        .await
    }

    /// Get consumer lag per partition.
    ///
    /// Lag is the offsets left to read: from the committed offset, or from the
    /// partition's first record when retention has passed it or the group has
    /// committed nothing. On a compacted topic it can be more than the records.
    ///
    /// # Returns
    ///
    /// Map of partition ID to lag (messages behind).
    ///
    /// # Errors
    ///
    /// Returns error if lag calculation fails.
    pub async fn get_consumer_lag(
        &self,
        group_id: &str,
        topic: &str,
    ) -> TransportResult<HashMap<i32, i64>> {
        let (group_id, topic) = (group_id.to_owned(), topic.to_owned());
        self.blocking(move |inner, claim| inner.consumer_lag(&group_id, &topic, claim))
            .await
    }

    /// The offsets each partition of `topic` holds, by partition: its first
    /// record's, up to the one its next record takes. A reader has read all there
    /// was once its position, the offset after its last record, reaches the end.
    /// Markers and compaction can leave no record just before it. While a
    /// transaction is open the end is where that transaction started, unless the
    /// client's `isolation.level` is `read_uncommitted`. No consumer group is
    /// joined.
    ///
    /// # Errors
    ///
    /// `TransportError::Admin` for a topic that doesn't exist, or a broker that
    /// doesn't answer.
    pub async fn offset_ranges(&self, topic: &str) -> TransportResult<HashMap<i32, Range<i64>>> {
        let topic = topic.to_owned();
        self.blocking(move |inner, claim| inner.offset_ranges(&topic, claim))
            .await
    }

    // --- Topic Management ---

    /// Create one or more topics, each accepting a record up to
    /// [`MESSAGE_MAX_BYTES`].
    ///
    /// Ignores "topic already exists" errors -- safe to call repeatedly, though
    /// an existing topic keeps whatever ceiling it was created with.
    ///
    /// # Arguments
    ///
    /// * `topics` - Slice of `(name, num_partitions, replication_factor)` tuples
    ///
    /// # Errors
    ///
    /// Returns error if topic creation fails for reasons other than already existing.
    pub async fn create_topics(&self, topics: &[(&str, i32, i32)]) -> TransportResult<()> {
        let max_message_bytes = MESSAGE_MAX_BYTES.to_string();
        let new_topics = create_topic_requests(topics, &max_message_bytes);

        let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));

        let results = self
            .inner
            .admin
            .create_topics(&new_topics, &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to create topics: {e}")))?;

        for result in results {
            if let Err((topic_name, err_code)) = result {
                if err_code == RDKafkaErrorCode::TopicAlreadyExists {
                    continue;
                }
                return Err(TransportError::Admin(format!(
                    "Failed to create topic {topic_name}: {err_code:?}"
                )));
            }
        }

        Ok(())
    }

    /// Delete one or more topics.
    ///
    /// # Errors
    ///
    /// Returns error if topic deletion fails.
    pub async fn delete_topics(&self, topics: &[&str]) -> TransportResult<()> {
        let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(30)));

        let results = self
            .inner
            .admin
            .delete_topics(topics, &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to delete topics: {e}")))?;

        for result in results {
            if let Err((topic_name, err_code)) = result {
                return Err(TransportError::Admin(format!(
                    "Failed to delete topic {topic_name}: {err_code:?}"
                )));
            }
        }

        Ok(())
    }

    /// Increase the partition count for a topic.
    ///
    /// Partition count can only be increased, not decreased.
    ///
    /// # Errors
    ///
    /// Returns error if partition increase fails.
    #[expect(clippy::cast_sign_loss, reason = "clamped to 0 first")]
    pub async fn increase_partitions(&self, topic: &str, new_total: i32) -> TransportResult<()> {
        let new_partitions = NewPartitions::new(topic, new_total.max(0) as usize);
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
            .inner
            .admin
            .create_partitions(&[new_partitions], &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to create partitions: {e}")))?;

        for result in results {
            if let Err((topic_name, err_code)) = result {
                return Err(TransportError::Admin(format!(
                    "Failed to increase partitions for {topic_name}: {err_code:?}"
                )));
            }
        }

        Ok(())
    }

    /// Set the retention period for a topic.
    ///
    /// The request replaces the topic's whole configuration, so the topic's own
    /// settings are read first and sent back with it. A setting someone else
    /// changes between the two goes back to what was read.
    ///
    /// # Arguments
    ///
    /// * `topic` - Topic name
    /// * `retention_ms` - Retention period in milliseconds
    ///
    /// # Errors
    ///
    /// Returns error if the first read fails or the broker hides the value of a
    /// setting, which leaves the topic as it was. Returns error too if the topic
    /// can't be seen to have the new retention within 10 s of the change, which
    /// may still have been made.
    pub async fn set_retention(&self, topic: &str, retention_ms: i64) -> TransportResult<()> {
        const RETENTION: &str = "retention.ms";
        let retention_str = retention_ms.to_string();
        let entries = self.topic_config(topic).await?;
        let mut alter_config =
            AlterConfig::new(ResourceSpecifier::Topic(topic)).set(RETENTION, &retention_str);
        for entry in entries
            .iter()
            .filter(|e| is_topics_own(e) && e.name != RETENTION)
        {
            let value = entry.value.as_deref().ok_or_else(|| {
                TransportError::Admin(format!(
                    "Failed to set retention: the broker hides the value of {}",
                    entry.name
                ))
            })?;
            alter_config = alter_config.set(&entry.name, value);
        }
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
            .inner
            .admin
            .alter_configs(&[alter_config], &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to alter config: {e}")))?;

        for result in results {
            if let Err((_, e)) = result {
                return Err(TransportError::Admin(format!(
                    "Failed to set retention: {e}"
                )));
            }
        }

        // rdkafka reports a change the broker refuses as `Ok`.
        let deadline = Instant::now() + SETTING_WAIT;
        loop {
            let read = self.topic_config(topic).await;
            let is_set = |e: &ConfigEntry| {
                is_topics_own(e)
                    && e.name == RETENTION
                    && e.value.as_deref() == Some(retention_str.as_str())
            };
            if read
                .as_ref()
                .is_ok_and(|entries| entries.iter().any(is_set))
            {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(TransportError::Admin(match read {
                    Ok(_) => format!(
                        "Failed to set retention: the broker didn't set {retention_ms} ms on {topic}"
                    ),
                    Err(e) => format!(
                        "The retention of {topic} may be {retention_ms} ms now, and reading it back failed: {e}"
                    ),
                }));
            }
            tokio::time::sleep(SETTING_RETRY).await;
        }
    }

    /// Get topic configuration.
    ///
    /// # Returns
    ///
    /// Map of configuration key to value.
    ///
    /// # Errors
    ///
    /// Returns error if configuration fetch fails.
    pub async fn get_topic_config(&self, topic: &str) -> TransportResult<HashMap<String, String>> {
        let entries = self.topic_config(topic).await?;
        Ok(entries
            .into_iter()
            .filter_map(|entry| Some((entry.name, entry.value?)))
            .collect())
    }

    async fn topic_config(&self, topic: &str) -> TransportResult<Vec<ConfigEntry>> {
        let resource = ResourceSpecifier::Topic(topic);
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
            .inner
            .admin
            .describe_configs(&[resource], &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to describe configs: {e}")))?;

        let mut entries = Vec::new();
        for result in results {
            let resource = result
                .map_err(|e| TransportError::Admin(format!("Failed to get topic config: {e}")))?;
            entries.extend(resource.entries);
        }
        // rdkafka drops the broker's reason. A topic has a value for every setting.
        if entries.is_empty() {
            return Err(TransportError::Admin(format!(
                "Failed to get topic config: the broker returned none for {topic}, which doesn't \
                 exist or can't be read with these credentials"
            )));
        }
        Ok(entries)
    }

    /// List all topics.
    ///
    /// # Returns
    ///
    /// List of topic names.
    ///
    /// # Errors
    ///
    /// Returns error if metadata fetch fails.
    pub fn list_topics(&self) -> TransportResult<Vec<String>> {
        topic_names(&self.inner.admin)
    }

    /// Get topic metadata including partition count and replication factor.
    ///
    /// # Errors
    ///
    /// Returns error if metadata fetch fails or the topic doesn't exist.
    pub fn describe_topic(&self, topic: &str) -> TransportResult<TopicInfo> {
        let partitions = self.inner.partitions(topic)?;

        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_possible_wrap,
            reason = "a Kafka count is an `i32` on the wire"
        )]
        let replication_factor = partitions
            .first()
            .map_or_default(|&(_, replicas)| replicas as i32);

        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_possible_wrap,
            reason = "a Kafka count is an `i32` on the wire"
        )]
        let partition_count = partitions.len() as i32;

        Ok(TopicInfo {
            name: topic.to_string(),
            partition_count,
            replication_factor,
        })
    }

    async fn reset(
        &self,
        group_id: &str,
        topic: &str,
        partitions: Option<&[i32]>,
        to: ResetTo,
    ) -> TransportResult<()> {
        let (group_id, topic) = (group_id.to_owned(), topic.to_owned());
        let partitions = partitions.map(<[i32]>::to_vec);
        self.blocking(move |inner, claim| {
            inner.reset(&group_id, &topic, partitions.as_deref(), to, claim)
        })
        .await
    }
}

/// Whether `entry` is set on the topic, not inherited. A broker before Kafka 1.1
/// names no source.
fn is_topics_own(entry: &ConfigEntry) -> bool {
    match entry.source {
        ConfigSource::DynamicTopic => true,
        ConfigSource::Unknown => !entry.is_default && !entry.is_read_only,
        _ => false,
    }
}

/// Who decides what happens to a call's work: the first to take it, the work
/// before it changes anything, or the call when it is dropped.
#[derive(Clone, Default)]
struct Claim(Arc<AtomicBool>);

impl Claim {
    fn is_taken(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// Whether this is the first to take it.
    fn take(&self) -> bool {
        !self.0.swap(true, Ordering::AcqRel)
    }
}

/// Takes the claim when the call is dropped.
struct GiveUp(Claim);

impl Drop for GiveUp {
    fn drop(&mut self) {
        self.0.take();
    }
}

/// Where a reset moves a group to.
#[derive(Clone, Copy)]
enum ResetTo {
    Earliest,
    Latest,
    /// The first message at or after this Unix time in milliseconds.
    Timestamp(i64),
}

/// The calls that wait for the broker on the thread they're made on.
impl Inner {
    fn reset(
        &self,
        group_id: &str,
        topic: &str,
        partitions: Option<&[i32]>,
        to: ResetTo,
        claim: &Claim,
    ) -> TransportResult<()> {
        let mut tpl = self.partition_list(topic, partitions)?;
        let (group_consumer, _) = self.group_consumer(group_id, &tpl)?;
        if let ResetTo::Timestamp(timestamp_ms) = to {
            tpl = self.offsets_at(&group_consumer, topic, tpl, timestamp_ms, claim)?;
        } else {
            for mut elem in tpl.elements() {
                // librdkafka commits an absolute offset and refuses `Offset::Beginning`.
                let (low, high) = self.watermarks(topic, elem.partition(), claim)?;
                let offset = if matches!(to, ResetTo::Earliest) {
                    low
                } else {
                    high
                };
                set_offset(&mut elem, offset)?;
            }
        }
        Self::commit_reset(&group_consumer, group_id, &tpl, claim)
    }

    /// Commit a reset's offsets, unless its caller has gone: the group may have
    /// been restarted since.
    fn commit_reset(
        group_consumer: &BaseConsumer,
        group_id: &str,
        offsets: &TopicPartitionList,
        claim: &Claim,
    ) -> TransportResult<()> {
        if !claim.take() {
            return Err(TransportError::Admin(
                "the reset was dropped before its commit".into(),
            ));
        }
        commit_offsets(group_consumer, group_id, offsets)
    }

    /// Each partition's first offset at or after `timestamp_ms`, or its end when
    /// every message is older.
    fn offsets_at(
        &self,
        group_consumer: &BaseConsumer,
        topic: &str,
        tpl: TopicPartitionList,
        timestamp_ms: i64,
        claim: &Claim,
    ) -> TransportResult<TopicPartitionList> {
        // Read before the lookup, so a message that arrives during it isn't skipped.
        let mut ends = HashMap::new();
        for mut elem in tpl.elements() {
            let (_, high) = self.watermarks(topic, elem.partition(), claim)?;
            ends.insert(elem.partition(), high);
            set_offset(&mut elem, timestamp_ms)?;
        }

        let offsets = group_consumer
            .offsets_for_times(tpl, Duration::from_secs(30))
            .map_err(|e| TransportError::Admin(format!("Failed to get offsets for times: {e}")))?;
        let mut any_found = false;
        for mut elem in offsets.elements() {
            elem.error().map_err(|e| {
                TransportError::Admin(format!(
                    "Failed to get the offset for partition {}: {e}",
                    elem.partition()
                ))
            })?;
            if let Offset::Offset(_) = elem.offset() {
                any_found = true;
            } else if let Some(&end) = ends.get(&elem.partition()) {
                set_offset(&mut elem, end)?;
            }
        }
        if !any_found {
            return Err(TransportError::Admin(format!(
                "no message in {topic} at or after {timestamp_ms}"
            )));
        }
        Ok(offsets)
    }

    fn consumer_lag(
        &self,
        group_id: &str,
        topic: &str,
        claim: &Claim,
    ) -> TransportResult<HashMap<i32, i64>> {
        let tpl = self.partition_list(topic, None)?;
        let (_, committed) = self.group_consumer(group_id, &tpl)?;

        let mut lag_map = HashMap::new();
        for elem in committed.elements() {
            elem.error().map_err(|e| {
                TransportError::Admin(format!(
                    "Failed to get the committed offset of {topic}/{}: {e}",
                    elem.partition()
                ))
            })?;
            let (low, high) = self.watermarks(topic, elem.partition(), claim)?;
            let next = match elem.offset() {
                Offset::Offset(committed) => committed.max(low),
                _ => low,
            };
            lag_map.insert(elem.partition(), (high - next).max(0));
        }

        Ok(lag_map)
    }

    fn offset_ranges(
        &self,
        topic: &str,
        claim: &Claim,
    ) -> TransportResult<HashMap<i32, Range<i64>>> {
        self.partitions(topic)?
            .into_iter()
            .map(|(partition, _)| {
                let (low, high) = self.watermarks(topic, partition, claim)?;
                Ok((partition, low..high))
            })
            .collect()
    }

    /// The first offset a partition holds and the one after its last, unless the
    /// caller has gone.
    fn watermarks(
        &self,
        topic: &str,
        partition: i32,
        claim: &Claim,
    ) -> TransportResult<(i64, i64)> {
        if claim.is_taken() {
            return Err(TransportError::Admin("the caller is gone".to_string()));
        }
        self.admin
            .inner()
            .fetch_watermarks(topic, partition, Duration::from_secs(10))
            .map_err(|e| {
                TransportError::Admin(format!(
                    "Failed to fetch watermarks for partition {partition}: {e}"
                ))
            })
    }

    /// Each partition of `topic` and its replica count.
    fn partitions(&self, topic: &str) -> TransportResult<Vec<(i32, usize)>> {
        // librdkafka's client panics on a name it can't make a topic from.
        if topic.is_empty() || topic.len() > 249 || topic.contains('\0') {
            return Err(TransportError::Admin(format!(
                "{topic:?} is not a Kafka topic name"
            )));
        }
        let metadata = self
            .admin
            .inner()
            .fetch_metadata(Some(topic), Duration::from_secs(10))
            .map_err(|e| TransportError::Admin(format!("Failed to fetch metadata: {e}")))?;
        let found = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| TransportError::Admin(format!("Topic {topic} not found")))?;
        if let Some(code) = found.error() {
            return Err(TransportError::Admin(format!(
                "Failed to read topic {topic}: {}",
                RDKafkaErrorCode::from(code)
            )));
        }
        Ok(found
            .partitions()
            .iter()
            .map(|p| (p.id(), p.replicas().len()))
            .collect())
    }

    /// The partitions asked for, each of which `topic` must have, or every one
    /// it has.
    fn partition_list(
        &self,
        topic: &str,
        asked: Option<&[i32]>,
    ) -> TransportResult<TopicPartitionList> {
        let held: Vec<i32> = self.partitions(topic)?.iter().map(|&(id, _)| id).collect();
        if let Some(missing) = asked.into_iter().flatten().find(|id| !held.contains(id)) {
            return Err(TransportError::Admin(format!(
                "Topic {topic} has no partition {missing}"
            )));
        }
        let mut tpl = TopicPartitionList::new();
        for &partition in asked.unwrap_or(&held) {
            tpl.add_partition(topic, partition);
        }
        Ok(tpl)
    }

    /// A consumer in `group_id`, and what the group has committed for
    /// `partitions`.
    ///
    /// A consumer dropped before it reaches its group's coordinator logs an
    /// error, and reading the group's offsets waits for that connection. A
    /// broker still setting the coordinator up refuses the read, so it's asked
    /// again for up to [`COORDINATOR_WAIT`].
    fn group_consumer(
        &self,
        group_id: &str,
        partitions: &TopicPartitionList,
    ) -> TransportResult<(BaseConsumer, TopicPartitionList)> {
        let consumer: BaseConsumer = group_consumer_config(&self.config, group_id)
            .create()
            .map_err(|e| super::client_build_error("group consumer", &e))?;
        let deadline = Instant::now() + COORDINATOR_WAIT;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            match consumer.committed_offsets(partitions.clone(), left) {
                Ok(committed) => return Ok((consumer, committed)),
                Err(e) if coordinator_not_ready(&e) && left > COORDINATOR_RETRY => {
                    std::thread::sleep(COORDINATOR_RETRY);
                }
                Err(e) => {
                    return Err(TransportError::Admin(format!(
                        "Failed to get committed offsets: {e}"
                    )));
                }
            }
        }
    }
}

/// How long to wait for a topic to show a changed setting.
const SETTING_WAIT: Duration = Duration::from_secs(10);

/// The pause before reading the setting again.
const SETTING_RETRY: Duration = Duration::from_millis(100);

/// How long to wait for a group's coordinator.
const COORDINATOR_WAIT: Duration = Duration::from_secs(10);

/// The pause before asking a coordinator that isn't ready again.
const COORDINATOR_RETRY: Duration = Duration::from_millis(100);

/// Whether the broker is still setting up the group's coordinator, as a new
/// cluster does on the first group request.
fn coordinator_not_ready(error: &KafkaError) -> bool {
    matches!(
        error.rdkafka_error_code(),
        Some(
            RDKafkaErrorCode::NotCoordinator
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::CoordinatorLoadInProgress
        )
    )
}

/// Commit `offsets` for the group `consumer` is in.
///
/// The commit answers for the whole list and can pass over a partition, so
/// the group's offsets are read back and any that didn't move is an error.
fn commit_offsets(
    consumer: &BaseConsumer,
    group_id: &str,
    offsets: &TopicPartitionList,
) -> TransportResult<()> {
    consumer
        .commit(offsets, rdkafka::consumer::CommitMode::Sync)
        .map_err(|e| TransportError::Commit(format!("Failed to commit offsets: {e}")))?;

    let committed = consumer
        .committed_offsets(offsets.clone(), Duration::from_secs(10))
        .map_err(|e| TransportError::Commit(format!("Failed to read offsets back: {e}")))?
        .to_topic_map();
    let unmoved: Vec<i32> = offsets
        .elements()
        .iter()
        .filter(|want| {
            let key = (want.topic().to_owned(), want.partition());
            committed.get(&key) != Some(&want.offset())
        })
        .map(|want| want.partition())
        .collect();
    if unmoved.is_empty() {
        Ok(())
    } else {
        Err(TransportError::Commit(format!(
            "group {group_id} did not move on partitions {unmoved:?}"
        )))
    }
}

fn set_offset(elem: &mut TopicPartitionListElem<'_>, offset: i64) -> TransportResult<()> {
    elem.set_offset(Offset::Offset(offset))
        .map_err(|e| TransportError::Admin(format!("Failed to set an offset: {e}")))
}

impl std::fmt::Debug for KafkaAdmin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaAdmin").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::super::client_gate;
    use super::super::config::KafkaProfile;
    use super::*;

    #[test]
    fn the_admin_refuses_the_configs_the_transport_refuses() {
        client_gate::assert_refuses_as_the_transport_does(|config| {
            client_gate::config_refusal(KafkaAdmin::new(config))
        });
    }

    #[test]
    fn the_admin_builds_on_a_verified_config_under_production() {
        client_gate::assert_builds_under_production(|config| {
            client_gate::config_refusal(KafkaAdmin::new(config))
        });
    }

    /// Nothing polls the admin's clients for statistics, so none may emit
    /// them, whatever the profile or an override asks for.
    #[test]
    fn no_admin_client_emits_statistics() {
        let cases = [
            ("production", KafkaProfile::Production, None),
            ("devtest", KafkaProfile::DevTest, None),
            (
                "production, 5000 override",
                KafkaProfile::Production,
                Some("5000"),
            ),
            (
                "devtest, 1000 override",
                KafkaProfile::DevTest,
                Some("1000"),
            ),
        ];
        for (name, profile, interval) in cases {
            let mut config = unreachable().with_profile(profile);
            if let Some(ms) = interval {
                config
                    .librdkafka_overrides
                    .insert("statistics.interval.ms".to_string(), ms.to_string());
            }
            let admin = admin_client_config(&config).unwrap();
            let consumer = group_consumer_config(&admin, "events");
            for (handle, client) in [("admin client", &admin), ("group consumer", &consumer)] {
                assert_eq!(
                    client.get("statistics.interval.ms"),
                    Some("0"),
                    "{name}: {handle}"
                );
            }
        }
    }

    /// At a loopback port that refuses at once, so no client waits on a broker.
    fn unreachable() -> KafkaConfig {
        KafkaConfig {
            brokers: vec!["127.0.0.1:1".to_string()],
            group: "scalo-admin".to_string(),
            ..KafkaConfig::default()
        }
    }

    /// Fail with `Config` naming `client` and `key`, or panic.
    fn assert_config_refusal<T>(result: TransportResult<T>, client: &str, key: &str) {
        match result {
            Err(error @ TransportError::Config(_)) => {
                let why = error.to_string();
                assert!(why.contains(client), "{why} does not name the {client}");
                assert!(why.contains(key), "{why} does not name {key}");
                assert!(!why.contains("value-not-logged"), "{why}");
            }
            Err(other) => panic!("the {client} failed as {other}, not as config"),
            Ok(_) => panic!("the {client} built despite {key}"),
        }
    }

    /// The admin client and a group consumer fail as `Config` on a config
    /// librdkafka refuses, naming the key, with the value it was set to redacted.
    #[test]
    fn a_config_librdkafka_refuses_fails_the_admin_as_config() {
        let unknown = unreachable().with_override("no.such.property", "value-not-logged");
        assert_config_refusal(
            KafkaAdmin::new(&unknown),
            "admin client",
            "no.such.property",
        );
        // The admin client ignores consumer properties, and a classic consumer
        // refuses a poll interval under its session timeout.
        let consumer_only = unreachable().with_overrides(&[
            ("max.poll.interval.ms", "10000"),
            ("session.timeout.ms", "45000"),
        ]);
        assert_config_refusal(
            KafkaAdmin::new(&consumer_only)
                .expect("the admin client builds")
                .inner
                .group_consumer("events", &TopicPartitionList::new()),
            "group consumer",
            "max.poll.interval.ms",
        );
    }

    #[test]
    fn a_group_id_librdkafka_refuses_fails_the_group_consumer_as_config() {
        let admin = KafkaAdmin::new(&unreachable()).expect("an admin builds broker-free");
        let refused = admin
            .inner
            .group_consumer("bad\0group", &TopicPartitionList::new());
        assert_config_refusal(refused, "group consumer", "NUL");
    }

    /// The admin client is in no group, and a group consumer is in the one
    /// asked for, whatever a raw `group.id` aimed at the app's consumer says.
    #[test]
    fn a_group_consumer_is_in_the_group_asked_for() {
        let config = unreachable();
        assert_eq!(admin_client_config(&config).unwrap().get("group.id"), None);

        let overridden = config.with_override("group.id", "operator-override");
        let admin = admin_client_config(&overridden).unwrap();
        let consumer = group_consumer_config(&admin, "events");
        assert_eq!(consumer.get("group.id"), Some("events"));
        assert_eq!(consumer.get("enable.auto.commit"), Some("false"));
    }

    /// The admin lays `librdkafka_overrides` over its connection settings, so
    /// an override by the other librdkafka name replaces the configured one,
    /// and a group consumer inherits the result.
    #[test]
    fn admin_overrides_replace_the_other_librdkafka_name() {
        let mut config = KafkaConfig {
            security_protocol: "sasl_ssl".to_string(),
            sasl_mechanism: Some("PLAIN".to_string()),
            ..Default::default()
        };
        config
            .librdkafka_overrides
            .insert("sasl.mechanisms".to_string(), "SCRAM-SHA-256".to_string());
        config
            .librdkafka_overrides
            .insert("fetch.message.max.bytes".to_string(), "2097152".to_string());

        let admin = super::super::client_gate::with_floor(|| admin_client_config(&config)).unwrap();
        assert_eq!(admin.get("sasl.mechanism"), None);
        assert_eq!(
            super::super::librdkafka_resolves(&admin, "sasl.mechanisms"),
            "SCRAM-SHA-256"
        );

        let consumer = group_consumer_config(&admin, "events");
        assert_eq!(
            super::super::librdkafka_resolves(&consumer, "fetch.message.max.bytes"),
            "2097152"
        );
    }

    /// A name librdkafka can't make a topic from is an error, not its panic.
    #[test]
    fn a_topic_name_that_cannot_exist_is_refused() {
        let admin = KafkaAdmin::new(&unreachable()).unwrap();
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        for topic in ["", "a\0b", &"t".repeat(250), &"t".repeat(513)] {
            let got = std::pin::pin!(admin.offset_ranges(topic)).poll(&mut context);
            std::assert_matches!(
                got,
                std::task::Poll::Ready(Err(TransportError::Admin(why)))
                    if why.contains("not a Kafka topic name")
            );
        }
    }

    /// No broker is asked for a partition once the caller has gone.
    #[test]
    fn a_partition_is_not_read_for_a_caller_that_left() {
        let admin = KafkaAdmin::new(&unreachable()).unwrap();
        let claim = Claim(Arc::new(AtomicBool::new(true)));
        std::assert_matches!(
            admin.inner.watermarks("events", 0, &claim),
            Err(TransportError::Admin(why)) if why.contains("the caller is gone")
        );
    }

    /// Work the caller stopped waiting for can tell, and with no runtime the
    /// work runs all the same.
    #[test]
    fn admin_work_sees_a_dropped_call_and_needs_no_runtime() {
        let admin = KafkaAdmin::new(&unreachable()).unwrap();
        let waited_for = |_: &Inner, claim: &Claim| Ok(claim.take());
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        let here = std::pin::pin!(admin.blocking(waited_for)).poll(&mut context);
        std::assert_matches!(here, std::task::Poll::Ready(Ok(true)), "no runtime");

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        assert!(runtime.block_on(admin.blocking(waited_for)).unwrap());

        let (go, wait) = std::sync::mpsc::channel::<()>();
        let (tell, told) = std::sync::mpsc::channel();
        runtime.block_on(async {
            let call = admin.blocking(move |_, claim| {
                wait.recv().unwrap();
                tell.send(claim.take()).unwrap();
                Ok(())
            });
            let timed_out = tokio::time::timeout(Duration::from_millis(20), call).await;
            assert!(timed_out.is_err());
        });
        go.send(()).unwrap();
        assert!(!told.recv().unwrap(), "a dropped call");
    }

    /// Each reset moves every partition of the group: one whose first record is
    /// deleted, one with an old record alone, and an empty one. A timestamp
    /// after every record is an error and moves none. Then the lag past deleted
    /// records, and a retention change that keeps the other settings.
    #[cfg(feature = "transport-kafka-test-support")]
    #[tokio::test]
    #[ignore = "needs Docker for a Kafka broker -- run: cargo nextest run --run-ignored all --ignore-default-filter"]
    #[expect(
        clippy::too_many_lines,
        reason = "one broker and topic take every case in turn"
    )]
    async fn a_reset_moves_every_partition_of_the_group() {
        use crate::deployment::test_support::shared_service::Suite;
        use crate::transport::kafka::test_support::{KAFKA_PORT, require_docker, shared_kafka};
        use rdkafka::producer::{FutureProducer, FutureRecord};

        if !require_docker() {
            return;
        }
        let suite = Suite {
            repo: "scalo-rs",
            manifest_dir: concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
            tmp_dir: option_env!("CARGO_TARGET_TMPDIR"),
        };
        let bootstrap = shared_kafka(suite).await.addr(KAFKA_PORT);
        let topic = format!("resets-p{}", std::process::id());
        let group = format!("{topic}-group");
        let admin = KafkaAdmin::new(&KafkaConfig::producer_only([bootstrap.clone()])).unwrap();
        admin.create_topics(&[(&topic, 3, 1)]).await.unwrap();

        let now = std::time::SystemTime::UNIX_EPOCH.elapsed().unwrap();
        let start = i64::try_from(now.as_millis()).unwrap() - 60_000;
        let producer: FutureProducer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .create()
            .unwrap();
        for (partition, after_ms) in [(0, 0), (0, 2_000), (0, 4_000), (1, 0)] {
            let record = FutureRecord::<(), str>::to(&topic)
                .partition(partition)
                .timestamp(start + after_ms)
                .payload("{}");
            producer
                .send(record, Duration::from_secs(30))
                .await
                .unwrap();
        }
        let mut first = TopicPartitionList::new();
        first
            .add_partition_offset(&topic, 0, Offset::Offset(1))
            .unwrap();
        admin
            .inner
            .admin
            .delete_records(&first, &AdminOptions::new())
            .await
            .unwrap();

        let reader: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .create()
            .unwrap();
        let committed = || {
            let mut asked = TopicPartitionList::new();
            asked.add_partition_range(&topic, 0, 2);
            let got = reader
                .committed_offsets(asked, Duration::from_secs(10))
                .unwrap()
                .to_topic_map();
            [0, 1, 2].map(|partition| got[&(topic.clone(), partition)])
        };
        let at = |offsets: [i64; 3]| offsets.map(Offset::Offset);

        admin
            .reset_offsets_to_latest(&group, &topic, None)
            .await
            .unwrap();
        assert_eq!(committed(), at([3, 1, 0]), "latest");
        admin
            .reset_offsets_to_earliest(&group, &topic, None)
            .await
            .unwrap();
        assert_eq!(committed(), at([1, 0, 0]), "earliest");
        admin
            .reset_offsets_to_timestamp(&group, &topic, start + 3_000, None)
            .await
            .unwrap();
        assert_eq!(committed(), at([2, 1, 0]), "timestamp");
        let dropped = admin
            .blocking({
                let (group, topic) = (group.clone(), topic.clone());
                move |inner, claim| {
                    let offsets = inner.partition_list(&topic, None)?;
                    for mut offset in offsets.elements() {
                        set_offset(&mut offset, 0)?;
                    }
                    let (consumer, _) = inner.group_consumer(&group, &offsets)?;
                    claim.take();
                    Inner::commit_reset(&consumer, &group, &offsets, claim)
                }
            })
            .await;
        let why = dropped.unwrap_err().to_string();
        assert!(why.contains("dropped before its commit"), "{why}");
        assert_eq!(committed(), at([2, 1, 0]), "a dropped reset moves none");
        let after_all = admin
            .reset_offsets_to_timestamp(&group, &topic, start + 50_000, None)
            .await;
        std::assert_matches!(after_all, Err(TransportError::Admin(_)));
        assert_eq!(committed(), at([2, 1, 0]), "a failed reset moves none");
        admin
            .reset_offsets_to_earliest(&group, &topic, Some(&[1]))
            .await
            .unwrap();
        assert_eq!(committed(), at([2, 0, 0]), "one partition");

        let no_partition = [
            admin
                .reset_offsets_to_earliest(&group, &topic, Some(&[0, 9]))
                .await,
            admin
                .reset_offsets_to_timestamp(&group, &topic, start, Some(&[0, 9]))
                .await,
        ];
        for refused in no_partition {
            let why = refused.expect_err("partition 9 doesn't exist").to_string();
            assert!(why.contains("has no partition 9"), "{why}");
        }
        assert_eq!(
            committed(),
            at([2, 0, 0]),
            "an unknown partition moves none"
        );

        // The broker creates topics on request, so a second look would find one.
        let absent = format!("{topic}-absent");
        for look in 0..3 {
            let described = admin.describe_topic(&absent);
            std::assert_matches!(described, Err(TransportError::Admin(_)), "look {look}");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let ranges = admin.offset_ranges(&absent).await;
        std::assert_matches!(ranges, Err(TransportError::Admin(_)));
        assert_eq!(
            admin.offset_ranges(&topic).await.unwrap(),
            HashMap::from([(0, 1..3), (1, 0..1), (2, 0..0)]),
            "partition 0's first record is deleted"
        );
        let lag = admin.get_consumer_lag(&group, &absent).await;
        std::assert_matches!(lag, Err(TransportError::Admin(_)));
        assert_eq!(
            admin.get_consumer_lag(&group, &topic).await.unwrap(),
            HashMap::from([(0, 1), (1, 1), (2, 0)])
        );
        // Partition 0 holds two records of the three it was sent.
        let new_group = format!("{group}-new");
        assert_eq!(
            admin.get_consumer_lag(&new_group, &topic).await.unwrap(),
            HashMap::from([(0, 2), (1, 1), (2, 0)]),
            "a group with no commit"
        );
        let mut past_the_commit = TopicPartitionList::new();
        past_the_commit
            .add_partition_offset(&topic, 0, Offset::Offset(3))
            .unwrap();
        admin
            .inner
            .admin
            .delete_records(&past_the_commit, &AdminOptions::new())
            .await
            .unwrap();
        assert_eq!(
            admin.get_consumer_lag(&group, &topic).await.unwrap(),
            HashMap::from([(0, 0), (1, 1), (2, 0)]),
            "records deleted past the commit"
        );

        let own = AlterConfig::new(ResourceSpecifier::Topic(&topic))
            .set("cleanup.policy", "compact")
            .set("max.message.bytes", "2000000")
            .set("retention.ms", "120000");
        for altered in admin
            .inner
            .admin
            .alter_configs(&[own], &AdminOptions::new())
            .await
            .unwrap()
        {
            altered.unwrap();
        }
        for (case, target, retention_ms) in [
            ("a value the broker refuses", topic.as_str(), -5),
            ("a topic that isn't there", "no-such-topic", 60_000),
        ] {
            let refused = admin.set_retention(target, retention_ms).await;
            std::assert_matches!(refused, Err(TransportError::Admin(_)), "{case}");
        }
        admin.set_retention(&topic, 60_000).await.unwrap();
        let config = admin.get_topic_config(&topic).await.unwrap();
        for (name, want) in [
            ("retention.ms", "60000"),
            ("cleanup.policy", "compact"),
            ("max.message.bytes", "2000000"),
        ] {
            assert_eq!(config[name], want, "{name}");
        }
        let unchanged: Vec<String> = admin
            .topic_config(&topic)
            .await
            .unwrap()
            .into_iter()
            .filter(is_topics_own)
            .map(|entry| entry.name)
            .collect();
        assert_eq!(
            unchanged.len(),
            3,
            "an inherited setting was set: {unchanged:?}"
        );
    }

    #[test]
    fn test_topic_info_debug() {
        let info = TopicInfo {
            name: "test".to_string(),
            partition_count: 3,
            replication_factor: 2,
        };
        assert!(format!("{info:?}").contains("test"));
    }

    /// Without an explicit `max.message.bytes` the new topic inherits the
    /// broker's 1 MiB default, and the 16 MiB record the producer is
    /// configured to send is refused by a topic scalo created itself.
    #[test]
    fn created_topics_carry_the_chain_wide_record_ceiling() {
        let ceiling = MESSAGE_MAX_BYTES.to_string();
        let requests = create_topic_requests(&[("events", 3, 2), ("events-dlq", 1, 1)], &ceiling);

        assert_eq!(requests.len(), 2);
        for request in &requests {
            assert_eq!(
                request.config,
                vec![("max.message.bytes", ceiling.as_str())],
                "topic {} must accept the same record the producer sends",
                request.name
            );
        }

        // The rest of the request is unchanged.
        assert_eq!(requests[0].name, "events");
        assert_eq!(requests[0].num_partitions, 3);
        std::assert_matches!(requests[0].replication, TopicReplication::Fixed(2));
        std::assert_matches!(requests[1].replication, TopicReplication::Fixed(1));
    }
}
