// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/token.rs
// Purpose:   Kafka transport commit token
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use crate::transport::traits::CommitToken;
use std::sync::Arc;

/// Commit token for Kafka transport.
///
/// Contains topic, partition, and offset for consumer group commits. Pass back
/// the token `recv` handed out: it also records which assignment of its
/// partition read it, so a release from before a rebalance or a consumer
/// rebuild commits nothing.
#[derive(Debug, Clone)]
pub struct KafkaToken {
    /// Topic name (shared Arc for efficiency).
    pub topic: Arc<str>,
    /// Partition number.
    pub partition: i32,
    /// Message offset.
    pub offset: i64,
    /// The assignment of the partition that read the record. Not part of the
    /// token's identity.
    pub(in crate::transport::kafka) assignment: u64,
}

/// Which assignment of its partition read a [`KafkaToken`]. A consumer that
/// holds many offsets can store it once per partition and rebuild each token
/// with [`KafkaToken::with_assignment`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KafkaAssignment(u64);

impl KafkaToken {
    /// The assignment of a token built with [`new`](Self::new): taken as the
    /// partition's current one.
    pub(in crate::transport::kafka) const ANY_ASSIGNMENT: u64 = u64::MAX;

    /// The assignment of a record read by a consumer a rebuild has replaced:
    /// older than every assignment.
    #[cfg_attr(
        not(feature = "transport-kafka"),
        allow(dead_code, reason = "set by the consumer's receive")
    )]
    pub(in crate::transport::kafka) const RETIRED_ASSIGNMENT: u64 = 0;

    /// Create a new Kafka token.
    ///
    /// Its release is taken as one for the partition's current assignment,
    /// so a token rebuilt from a stored offset can release a copy read again
    /// after a rebalance.
    #[must_use]
    pub fn new(topic: Arc<str>, partition: i32, offset: i64) -> Self {
        Self {
            topic,
            partition,
            offset,
            assignment: Self::ANY_ASSIGNMENT,
        }
    }

    /// A token rebuilt from a stored offset and the
    /// [`assignment`](Self::assignment) of the token `recv` handed out, so a
    /// release from an older assignment still commits nothing.
    #[must_use]
    pub fn with_assignment(
        topic: Arc<str>,
        partition: i32,
        offset: i64,
        assignment: KafkaAssignment,
    ) -> Self {
        Self {
            topic,
            partition,
            offset,
            assignment: assignment.0,
        }
    }

    /// The assignment of its partition that read this token.
    #[must_use]
    pub const fn assignment(&self) -> KafkaAssignment {
        KafkaAssignment(self.assignment)
    }
}

impl CommitToken for KafkaToken {}

impl std::fmt::Display for KafkaToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "kafka:{}:{}:{}", self.topic, self.partition, self.offset)
    }
}

impl PartialEq for KafkaToken {
    fn eq(&self, other: &Self) -> bool {
        self.topic == other.topic
            && self.partition == other.partition
            && self.offset == other.offset
    }
}

impl Eq for KafkaToken {}

impl std::hash::Hash for KafkaToken {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.topic.hash(state);
        self.partition.hash(state);
        self.offset.hash(state);
    }
}
