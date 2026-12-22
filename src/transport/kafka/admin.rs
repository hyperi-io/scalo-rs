// Project:   scalo
// File:      src/transport/kafka/admin.rs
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
    AdminClient, AdminOptions, AlterConfig, NewPartitions, NewTopic, ResourceSpecifier,
    TopicReplication,
};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::metadata::MetadataTopic;
use rdkafka::topic_partition_list::{Offset, TopicPartitionList, TopicPartitionListElem};
use rdkafka::types::RDKafkaErrorCode;
use std::collections::HashMap;
use std::time::Duration;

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

    // Security.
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

    // Profile defaults and user overrides.
    let rdkafka_config = config.build_librdkafka_config();
    super::apply_layer(&mut client_config, &raw_layer(&rdkafka_config));
    // Nothing polls the admin's handles for statistics, so each event would
    // sit on the client's queue for the life of the process.
    client_config.set("statistics.interval.ms", "0");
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
/// As [`KafkaAdmin::new`], short of the keys only a consumer refuses.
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

/// Role naming the admin's offset-query consumer in its derived group id.
const OFFSET_QUERY_GROUP_ROLE: &str = "admin";

/// Build the config for the admin's offset-query consumer.
///
/// librdkafka will not build a consumer without a `group.id` and queries that
/// group's coordinator as soon as it connects, so the id is derived from
/// `config` (see [`KafkaConfig::internal_group_id`]) rather than a literal the
/// broker's group ACLs would refuse. The consumer never joins or commits.
fn offset_query_consumer_config(
    client_config: &ClientConfig,
    config: &KafkaConfig,
) -> ClientConfig {
    let mut consumer_config = client_config.clone();
    consumer_config.set(
        "group.id",
        config.internal_group_id(OFFSET_QUERY_GROUP_ROLE),
    );
    consumer_config.set("statistics.interval.ms", "0");
    consumer_config
}

/// Kafka administrative client.
///
/// Provides operations for managing consumer group offsets, topic configuration,
/// and partition scaling. Designed to match the Python `KafkaAdmin` API.
pub struct KafkaAdmin {
    admin: AdminClient<DefaultClientContext>,
    consumer: BaseConsumer,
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

        let consumer: BaseConsumer = offset_query_consumer_config(&client_config, config)
            .create()
            .map_err(|e| super::client_build_error("consumer", &e))?;

        Ok(Self {
            admin,
            consumer,
            config: client_config,
        })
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
    /// # Errors
    ///
    /// Returns error if offset reset fails.
    pub async fn reset_offsets_to_earliest(
        &self,
        group_id: &str,
        topic: &str,
        partitions: Option<&[i32]>,
    ) -> TransportResult<()> {
        // librdkafka commits an absolute offset and refuses `Offset::Beginning`.
        let tpl: TopicPartitionList = self.get_partition_list(topic, partitions).await?;
        for mut elem in tpl.elements() {
            let (low, _) = self.watermarks(topic, elem.partition())?;
            set_offset(&mut elem, low)?;
        }
        self.commit_offsets_for_group(group_id, &tpl).await
    }

    /// Reset consumer group offsets to latest (skip to end).
    ///
    /// # Arguments
    ///
    /// * `group_id` - Consumer group ID
    /// * `topic` - Topic name
    /// * `partitions` - Specific partitions to reset, or None for all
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
        let tpl: TopicPartitionList = self.get_partition_list(topic, partitions).await?;
        for mut elem in tpl.elements() {
            let (_, high) = self.watermarks(topic, elem.partition())?;
            set_offset(&mut elem, high)?;
        }
        self.commit_offsets_for_group(group_id, &tpl).await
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
        let tpl: TopicPartitionList = self.get_partition_list(topic, partitions).await?;
        for mut elem in tpl.elements() {
            set_offset(&mut elem, timestamp_ms)?;
        }

        let offsets = self
            .consumer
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
            } else {
                let (_, high) = self.watermarks(topic, elem.partition())?;
                set_offset(&mut elem, high)?;
            }
        }
        if !any_found {
            return Err(TransportError::Admin(format!(
                "no message in {topic} at or after {timestamp_ms}"
            )));
        }

        self.commit_offsets_for_group(group_id, &offsets).await
    }

    /// Get consumer lag per partition.
    ///
    /// Lag is the difference between the high watermark and the committed offset.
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
        // Bind a consumer to the queried group so committed offsets resolve.
        let mut group_config = self.config.clone();
        group_config.set("group.id", group_id);
        let group_consumer: BaseConsumer = group_config
            .create()
            .map_err(|e| super::client_build_error("consumer", &e))?;

        let metadata = self
            .consumer
            .fetch_metadata(Some(topic), Duration::from_secs(10))
            .map_err(|e| TransportError::Admin(format!("Failed to fetch metadata: {e}")))?;

        let topic_meta: &MetadataTopic = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| TransportError::Admin(format!("Topic {topic} not found")))?;

        let mut tpl = TopicPartitionList::new();
        for partition in topic_meta.partitions() {
            tpl.add_partition(topic, partition.id());
        }

        let committed = group_consumer
            .committed_offsets(tpl, Duration::from_secs(10))
            .map_err(|e| TransportError::Admin(format!("Failed to get committed offsets: {e}")))?;

        // lag = high watermark - committed offset, per partition.
        let mut lag_map = HashMap::new();
        for elem in committed.elements() {
            let (_, high) = self.watermarks(topic, elem.partition())?;

            let committed_offset = if let Offset::Offset(o) = elem.offset() {
                o
            } else {
                0
            };

            let lag = high - committed_offset;
            lag_map.insert(elem.partition(), lag.max(0));
        }

        Ok(lag_map)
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
    #[allow(clippy::cast_sign_loss)] // new_total is validated to be positive
    pub async fn increase_partitions(&self, topic: &str, new_total: i32) -> TransportResult<()> {
        let new_partitions = NewPartitions::new(topic, new_total.max(0) as usize);
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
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
    /// # Arguments
    ///
    /// * `topic` - Topic name
    /// * `retention_ms` - Retention period in milliseconds
    ///
    /// # Errors
    ///
    /// Returns error if configuration change fails.
    pub async fn set_retention(&self, topic: &str, retention_ms: i64) -> TransportResult<()> {
        let retention_str = retention_ms.to_string();
        let alter_config =
            AlterConfig::new(ResourceSpecifier::Topic(topic)).set("retention.ms", &retention_str);
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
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

        Ok(())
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
        let resource = ResourceSpecifier::Topic(topic);
        let opts = AdminOptions::new().request_timeout(Some(Duration::from_secs(30)));

        let results = self
            .admin
            .describe_configs(&[resource], &opts)
            .await
            .map_err(|e| TransportError::Admin(format!("Failed to describe configs: {e}")))?;

        let mut config_map = HashMap::new();
        for result in results {
            match result {
                Ok(config_resource) => {
                    for entry in config_resource.entries {
                        if let Some(value) = entry.value {
                            config_map.insert(entry.name, value);
                        }
                    }
                }
                Err(e) => {
                    return Err(TransportError::Admin(format!(
                        "Failed to get topic config: {e}"
                    )));
                }
            }
        }

        Ok(config_map)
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
        topic_names(&self.admin)
    }

    /// Get topic metadata including partition count and replication factor.
    ///
    /// # Errors
    ///
    /// Returns error if metadata fetch fails.
    pub fn describe_topic(&self, topic: &str) -> TransportResult<TopicInfo> {
        let metadata = self
            .consumer
            .fetch_metadata(Some(topic), Duration::from_secs(10))
            .map_err(|e| TransportError::Admin(format!("Failed to fetch metadata: {e}")))?;

        let topic_meta: &MetadataTopic = metadata
            .topics()
            .iter()
            .find(|t| t.name() == topic)
            .ok_or_else(|| TransportError::Admin(format!("Topic {topic} not found")))?;

        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let replication_factor = topic_meta
            .partitions()
            .first()
            .map_or_default(|p| p.replicas().len() as i32);

        #[allow(clippy::cast_possible_truncation, clippy::cast_possible_wrap)]
        let partition_count = topic_meta.partitions().len() as i32;

        Ok(TopicInfo {
            name: topic.to_string(),
            partition_count,
            replication_factor,
        })
    }

    // --- Internal helpers ---

    /// The first offset a partition holds and the one after its last.
    fn watermarks(&self, topic: &str, partition: i32) -> TransportResult<(i64, i64)> {
        self.consumer
            .fetch_watermarks(topic, partition, Duration::from_secs(10))
            .map_err(|e| {
                TransportError::Admin(format!(
                    "Failed to fetch watermarks for partition {partition}: {e}"
                ))
            })
    }

    /// Get partition list for a topic.
    async fn get_partition_list(
        &self,
        topic: &str,
        partitions: Option<&[i32]>,
    ) -> TransportResult<TopicPartitionList> {
        let mut tpl = TopicPartitionList::new();

        if let Some(parts) = partitions {
            for &partition in parts {
                tpl.add_partition(topic, partition);
            }
        } else {
            // All partitions when none specified.
            let metadata = self
                .consumer
                .fetch_metadata(Some(topic), Duration::from_secs(10))
                .map_err(|e| TransportError::Admin(format!("Failed to fetch metadata: {e}")))?;

            let topic_meta: &MetadataTopic =
                metadata
                    .topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .ok_or_else(|| TransportError::Admin(format!("Topic {topic} not found")))?;

            for partition in topic_meta.partitions() {
                tpl.add_partition(topic, partition.id());
            }
        }

        Ok(tpl)
    }

    /// Commit offsets for a consumer group.
    ///
    /// Note: This requires stopping all consumers in the group first.
    /// The Kafka protocol requires using a consumer from the group to commit offsets,
    /// so we create a temporary consumer with the target group ID.
    ///
    /// The commit answers for the whole list and can pass over a partition, so
    /// the group's offsets are read back and any that didn't move is an error.
    async fn commit_offsets_for_group(
        &self,
        group_id: &str,
        offsets: &TopicPartitionList,
    ) -> TransportResult<()> {
        // Commit must come from a consumer bound to the target group.
        let mut group_config = self.config.clone();
        group_config.set("group.id", group_id);
        group_config.set("enable.auto.commit", "false");

        let group_consumer: BaseConsumer = group_config
            .create()
            .map_err(|e| super::client_build_error("group consumer", &e))?;

        group_consumer
            .commit(offsets, rdkafka::consumer::CommitMode::Sync)
            .map_err(|e| TransportError::Commit(format!("Failed to commit offsets: {e}")))?;

        let committed = group_consumer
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

    /// The admin's handles are never polled for statistics, so neither may
    /// emit them, whatever the profile or an override asks for.
    #[test]
    fn neither_admin_handle_emits_statistics() {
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
            let consumer = offset_query_consumer_config(&admin, &config);
            for (handle, client) in [("admin client", &admin), ("offset consumer", &consumer)] {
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

    /// Each of `KafkaAdmin::new`'s two clients fails as `Config` on a config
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
            KafkaAdmin::new(&consumer_only),
            "consumer",
            "max.poll.interval.ms",
        );
    }

    /// The per-group consumers fail as `Config` on a group id librdkafka cannot
    /// take, before any broker round trip.
    #[tokio::test]
    async fn a_group_id_librdkafka_refuses_fails_the_group_consumers_as_config() {
        let admin = KafkaAdmin::new(&unreachable()).expect("an admin builds broker-free");
        assert_config_refusal(
            admin.get_consumer_lag("bad\0group", "events").await,
            "consumer",
            "NUL",
        );
        assert_config_refusal(
            admin
                .commit_offsets_for_group("bad\0group", &TopicPartitionList::new())
                .await,
            "group consumer",
            "NUL",
        );
    }

    /// The offset-query consumer asks for its group's coordinator on connect,
    /// and a broker refuses any group outside the `dfe-` prefix it grants.
    #[test]
    fn offset_query_consumer_takes_a_group_under_the_app_prefix() {
        let config = KafkaConfig {
            // The broker ACL grants the dfe- prefix, so the test group names stay under it.
            group: "dfe-loader".to_string(),
            ..Default::default()
        };
        let base = ClientConfig::new();
        let built = offset_query_consumer_config(&base, &config);
        assert_eq!(built.get("group.id"), Some("dfe-loader-admin"));

        // The admin client's own config carries no group.
        assert_eq!(base.get("group.id"), None);
    }

    /// A raw `group.id` override is aimed at the app's own consumer. The
    /// admin's offset-query consumer keeps its derived id.
    #[test]
    fn offset_query_group_id_wins_over_a_raw_override() {
        let config = KafkaConfig {
            // The broker ACL grants the dfe- prefix, so the test group names stay under it.
            group: "dfe-archiver".to_string(),
            ..Default::default()
        };
        let mut base = ClientConfig::new();
        base.set("group.id", "operator-override");
        let built = offset_query_consumer_config(&base, &config);
        assert_eq!(built.get("group.id"), Some("dfe-archiver-admin"));
    }

    /// The admin lays `librdkafka_overrides` over its connection settings, so
    /// an override by the other librdkafka name replaces the configured one,
    /// and the offset-query consumer inherits the result.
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

        let consumer = offset_query_consumer_config(&admin, &config);
        assert_eq!(
            super::super::librdkafka_resolves(&consumer, "fetch.message.max.bytes"),
            "2097152"
        );
    }

    /// Each reset moves every partition of the group: one whose first record is
    /// deleted, one with an old record alone, and an empty one. A timestamp
    /// after every record is an error and moves none.
    #[cfg(feature = "transport-kafka-test-support")]
    #[tokio::test]
    #[ignore = "needs Docker for a Kafka broker -- run: cargo nextest run --run-ignored all --ignore-default-filter"]
    async fn a_reset_moves_every_partition_of_the_group() {
        use crate::deployment::test_support::shared_service::Suite;
        use crate::transport::kafka::test_support::{KAFKA_PORT, require_docker, shared_kafka};
        use rdkafka::producer::{FutureProducer, FutureRecord};

        if !require_docker() {
            return;
        }
        let suite = Suite {
            repo: "scalo-rs",
            manifest_dir: env!("CARGO_MANIFEST_DIR"),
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
