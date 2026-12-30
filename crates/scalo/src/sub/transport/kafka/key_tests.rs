// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/key_tests.rs
// Purpose:   Message keys on the send path against a real Kafka broker
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A record's partition key reaches the broker as the message key, so records
//! with one key share a partition, and the key header is not sent. Needs
//! Docker for a broker, so it is ignored and runs in the full tier.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::{Headers, Message};
use rdkafka::{Offset, TopicPartitionList};

use super::{KafkaConfig, KafkaTransport};
use crate::deployment::test_support::shared_service::Suite;
use crate::transport::kafka::KafkaAdmin;
use crate::transport::kafka::test_support::{KAFKA_PORT, require_docker, shared_kafka};
use crate::transport::{PARTITION_KEY_HEADER, PayloadFormat, Record, RecordMeta, TransportSender};

const SUITE: Suite = Suite {
    repo: "scalo-rs",
    manifest_dir: concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
    tmp_dir: option_env!("CARGO_TARGET_TMPDIR"),
};

const PARTITIONS: i32 = 6;
const WITHIN: Duration = Duration::from_secs(60);

/// What a consumer read of one message: its key, partition and header names.
type Read = (Option<Vec<u8>>, i32, Vec<String>);

/// Every message on `topic`, read from the start of each partition.
fn read_all(bootstrap: &str, topic: &str, want: usize) -> Vec<Read> {
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", format!("{topic}-reader"))
        .set("enable.auto.commit", "false")
        .create()
        .expect("consumer");
    let mut assignment = TopicPartitionList::new();
    for partition in 0..PARTITIONS {
        assignment
            .add_partition_offset(topic, partition, Offset::Beginning)
            .expect("assignment");
    }
    consumer.assign(&assignment).expect("assign");
    let deadline = Instant::now() + WITHIN;
    let mut got = Vec::new();
    while got.len() < want && Instant::now() < deadline {
        let Some(Ok(message)) = consumer.poll(Duration::from_millis(200)) else {
            continue;
        };
        let names = message.headers().map_or_default(|h| {
            h.iter()
                .map(|header| header.key.to_owned())
                .collect::<Vec<String>>()
        });
        got.push((
            message.key().map(<[u8]>::to_vec),
            message.partition(),
            names,
        ));
    }
    got
}

#[tokio::test]
#[ignore = "needs Docker for a Kafka broker -- run: cargo nextest run --run-ignored all --ignore-default-filter"]
async fn a_partition_key_is_the_message_key_and_places_records_by_it() {
    if !require_docker() {
        return;
    }
    let bootstrap = shared_kafka(SUITE).await.addr(KAFKA_PORT);
    let topic = format!("keyed-p{}", std::process::id());
    KafkaAdmin::new(&KafkaConfig::producer_only([bootstrap.clone()]))
        .expect("kafka admin")
        .create_topics(&[(topic.as_str(), PARTITIONS, 1)])
        .await
        .expect("create topic");
    let sender = KafkaTransport::sender(&KafkaConfig::producer_only([bootstrap.clone()]))
        .await
        .expect("kafka sender");

    let keys = ["snap-a", "snap-b", "snap-c", "snap-d"];
    let records: Vec<Record> = (0..24)
        .map(|i| Record {
            payload: bytes::Bytes::from(format!("{{\"seq\":{i}}}")),
            key: Some(Arc::from(topic.as_str())),
            headers: vec![(Arc::from("tenant"), bytes::Bytes::from_static(b"t1"))],
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        })
        .enumerate()
        .map(|(i, record)| record.with_partition_key(keys[i % keys.len()]))
        .collect();
    let sent = sender.send_batch(&records).await;
    assert!(sent.is_ok(), "deliver the block: {sent:?}");
    let unkeyed = sender.send(&topic, bytes::Bytes::from_static(b"{}")).await;
    assert!(unkeyed.is_ok(), "deliver an unkeyed record: {unkeyed:?}");

    let read = read_all(&bootstrap, &topic, records.len() + 1);
    assert_eq!(read.len(), records.len() + 1, "every record arrives");

    let mut placed: BTreeMap<Vec<u8>, BTreeSet<i32>> = BTreeMap::new();
    for (key, partition, headers) in &read {
        assert!(
            !headers.iter().any(|name| name == PARTITION_KEY_HEADER),
            "the key header is not sent: {headers:?}"
        );
        if let Some(key) = key {
            placed.entry(key.clone()).or_default().insert(*partition);
            assert!(
                headers.iter().any(|name| name == "tenant"),
                "other headers still go"
            );
        }
    }
    assert_eq!(
        placed.len(),
        keys.len(),
        "each key arrives as the message key"
    );
    for (key, partitions) in &placed {
        assert_eq!(
            partitions.len(),
            1,
            "{}: one partition, got {partitions:?}",
            String::from_utf8_lossy(key)
        );
    }
    let unkeyed_count = read.iter().filter(|(key, ..)| key.is_none()).count();
    assert_eq!(unkeyed_count, 1, "a send with no key has no message key");
}
