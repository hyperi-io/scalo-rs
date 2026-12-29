// Project:   scalo
// File:      tests/transport_pairs.rs
// Purpose:   Each transport's sender against its own receiver, built from config
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka, gRPC, OTLP, HTTP, file, syslog, UDP and signed files, each as a pair
//! over a real socket, file or broker. The two halves come from config through [`AnySender`] and
//! [`AnyReceiver`], as an app builds them.
//!
//! [`check`] gives each pair the same cases: a block arrives as sent, records
//! an app couldn't deliver come again, and an endpoint that is away is never
//! taken for a delivery. A [`Pair`] says what its transport can't do.

#![cfg(all(feature = "config", feature = "transport-all", feature = "http-server"))]

mod common;

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use scalo::config::ConfigOptions;
use scalo::transport::{
    AnyReceiver, AnySender, AnyToken, DeliveryStatus, PayloadFormat, Record, RecordMeta,
    SendResult, TransportBase, TransportConfig, TransportReceiver, TransportSender,
};
use serde_json::{Value, json};
use tokio::time::{Instant, sleep, timeout_at};

/// Long enough for a loaded build host and a consumer group's first join.
const PATIENCE: Duration = Duration::from_secs(60);

/// A port the receiver can come back to.
fn local() -> String {
    format!("127.0.0.1:{}", common::free_port())
}

/// What becomes of records the app releases as `Errored`.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Undelivered {
    /// The sender is told, and sends them again.
    ToldToSender,
    /// The source keeps its place, and its next reader gets them again.
    ReadAgain,
    /// Nothing can be told, so they are gone.
    Gone,
}

/// What arrives with a record's payload.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kept {
    PayloadAlone,
    Headers,
    KeyAndHeaders,
}

/// A transport's two halves and what they can do.
struct Pair {
    /// The receiver's config, given where to listen, read or subscribe.
    input: fn(&str) -> Value,
    /// The sender's config, given the same.
    output: fn(&str) -> Value,
    /// Where the first receiver is.
    place: String,
    /// The key each record has, which is its topic on Kafka.
    key: String,
    undelivered: Undelivered,
    kept: Kept,
    /// Text comes before each payload, as syslog's header does.
    adds_text: bool,
    /// Payload bytes that aren't UTF-8 arrive as sent.
    is_binary: bool,
    /// Where nothing takes a record once the receiver is gone. `None` where a
    /// sender can't tell, or the test can't stop the far end.
    away: Option<fn(&str) -> String>,
}

/// Records small and large, with text a line format has to keep whole.
fn records(pair: &Pair) -> Vec<Record> {
    let large = format!(r#"{{"big":"{}"}}"#, "x".repeat(6000));
    let mut payloads = vec![
        Bytes::from_static(br#"{"id":1,"text":"plain"}"#),
        Bytes::from("{\"id\":2,\"text\":\"caf\u{e9} \u{1f600}\"}"),
        Bytes::from(large),
        Bytes::from_static(br#"{"id":4,"text":"\t and \"quotes\""}"#),
    ];
    if pair.is_binary {
        payloads.push(Bytes::from_static(&[0xff, 0xfe, 0x00, 0x80, b'!']));
    }
    payloads
        .into_iter()
        .map(|payload| Record {
            payload,
            key: Some(Arc::from(pair.key.as_str())),
            headers: vec![(Arc::from("tenant"), Bytes::from_static(b"acme"))],
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        })
        .collect()
}

fn parse(config: Value) -> TransportConfig {
    serde_json::from_value(config).expect("a transport config")
}

/// Where `receiver` listens, or `None` for one that reads a file or a topic.
fn address_of(receiver: &AnyReceiver) -> Option<String> {
    let address = match receiver {
        AnyReceiver::Grpc(grpc) => grpc.local_addr(),
        AnyReceiver::Http(http) => http.local_addr(),
        AnyReceiver::Otlp(otlp) => Some(otlp.local_addr()),
        AnyReceiver::Syslog(syslog) => syslog.tcp_addr(),
        AnyReceiver::Udp(udp) => udp.local_addr(),
        _ => None,
    };
    address.map(|address| address.to_string())
}

/// Put `input` where a source's `acknowledgements` section is read from.
fn set_input(input: &Value) {
    let dir = tempfile::tempdir().expect("a folder");
    let settings = json!({ "input": input }).to_string();
    std::fs::write(dir.path().join("settings.yaml"), settings).expect("the settings");
    scalo::config::setup(ConfigOptions {
        config_paths: vec![dir.path().to_path_buf()],
        ..ConfigOptions::default()
    })
    .expect("the cascade");
}

/// The receiver in the cascade, holding its acknowledgement where it has one.
async fn receiver() -> AnyReceiver {
    let receiver = AnyReceiver::from_config_armed("input").await;
    receiver.expect("a receiver")
}

async fn sender(config: Value) -> AnySender {
    let sender = AnySender::from_transport_config(&parse(config)).await;
    sender.expect("a sender")
}

/// `count` records from `receiver`, or those that came before `patience` ran
/// out, with their tokens.
async fn take(
    receiver: &AnyReceiver,
    count: usize,
    patience: Duration,
) -> (Vec<Record>, Vec<AnyToken>) {
    let deadline = Instant::now() + patience;
    let (mut records, mut tokens) = (Vec::new(), Vec::new());
    while records.len() < count {
        let Ok(batch) = timeout_at(deadline, receiver.recv(count - records.len())).await else {
            break;
        };
        let batch = batch.expect("the receiver is open");
        assert!(batch.dlq_entries.is_empty(), "{:?}", batch.dlq_entries);
        records.extend(batch.records);
        tokens.extend(batch.commit_tokens);
    }
    (records, tokens)
}

/// The records `receiver` gets of `sent`, released as `status`, and their
/// sender's answer.
async fn pass(
    sender: &AnySender,
    receiver: &AnyReceiver,
    sent: &[Record],
    status: DeliveryStatus,
) -> (Vec<Record>, SendResult) {
    let taking = async {
        let (got, tokens) = take(receiver, sent.len(), PATIENCE).await;
        receiver.release(&tokens, status).await.expect("released");
        got
    };
    tokio::join!(taking, sender.send_batch(sent))
}

/// `got` is `sent`, in order.
fn assert_same(pair: &Pair, got: &[Record], sent: &[Record]) {
    assert_eq!(got.len(), sent.len(), "{got:?}");
    for (got, sent) in got.iter().zip(sent) {
        let (came, went) = (&got.payload, &sent.payload);
        let is_same = came == went || pair.adds_text && came.ends_with(went);
        assert!(is_same, "{went:?} came as {came:?}");
        if pair.kept == Kept::KeyAndHeaders {
            assert_eq!(got.key, sent.key);
        }
        if pair.kept != Kept::PayloadAlone {
            assert!(got.headers.contains(&sent.headers[0]), "{:?}", got.headers);
        }
    }
}

/// What the app releases as `Errored` comes again, and what it releases as
/// `Delivered` doesn't.
async fn check_undelivered(
    pair: &Pair,
    output: &AnySender,
    mut source: AnyReceiver,
    sent: &[Record],
) -> AnyReceiver {
    use DeliveryStatus::{Delivered, Errored};

    match pair.undelivered {
        Undelivered::ToldToSender => {
            for status in [Errored, Delivered] {
                let (got, result) = pass(output, &source, sent, status).await;
                assert_same(pair, &got, sent);
                assert_eq!(result.is_ok(), status == Delivered, "{result:?}");
                assert_eq!(result.is_retryable(), status == Errored, "{result:?}");
            }
        }
        Undelivered::ReadAgain => {
            assert!(output.send_batch(sent).await.is_ok());
            for status in [Errored, Delivered] {
                let (got, tokens) = take(&source, sent.len(), PATIENCE).await;
                assert_same(pair, &got, sent);
                source.release(&tokens, status).await.expect("released");
                source.close().await.expect("closed");
                drop(source);
                source = receiver().await;
            }
            // One more shows what comes first, with nothing to wait out.
            let next = Record {
                payload: Bytes::from_static(b"{\"id\":\"next\"}"),
                ..sent[0].clone()
            };
            let next = std::slice::from_ref(&next);
            let (got, result) = pass(output, &source, next, Delivered).await;
            assert!(result.is_ok(), "{result:?}");
            assert_same(pair, &got, next);
        }
        Undelivered::Gone => assert!(source.ack_control().is_none()),
    }
    source
}

async fn check(pair: Pair) {
    set_input(&(pair.input)(&pair.place));
    let source = receiver().await;
    let place = address_of(&source).unwrap_or_else(|| pair.place.clone());
    let output = sender((pair.output)(&place)).await;
    let sent = records(&pair);

    let (got, result) = pass(&output, &source, &sent, DeliveryStatus::Delivered).await;
    assert!(result.is_ok(), "a delivered block is confirmed: {result:?}");
    assert_same(&pair, &got, &sent);

    let source = Box::pin(check_undelivered(&pair, &output, source, &sent)).await;
    source.close().await.expect("closed");
    drop(source);
    if let Some(away) = pair.away {
        let output = sender((pair.output)(&away(&place))).await;
        let result = output.send_batch(&sent).await;
        assert!(!result.is_ok(), "nothing took the block: {result:?}");
    }

    // The first sender finds the receiver that takes its place.
    let input = parse((pair.input)(&place));
    let source = AnyReceiver::from_transport_config(&input).await;
    let source = source.expect("a receiver in the same place");
    let deadline = Instant::now() + PATIENCE;
    loop {
        // What a sender can't confirm may be lost, so it sends until some arrives.
        let _ = output.send_batch(&sent).await;
        let (got, _) = take(&source, sent.len(), Duration::from_secs(1)).await;
        if let Some(first) = got.first() {
            assert!(first.payload.ends_with(&sent[0].payload), "{first:?}");
            break;
        }
        assert!(Instant::now() < deadline, "the sender never came back");
        sleep(Duration::from_millis(100)).await;
    }
    output.close().await.expect("closed");
    source.close().await.expect("closed");
}

#[tokio::test]
async fn grpc() {
    Box::pin(check(Pair {
        input: |at| json!({"type": "grpc", "grpc": {"listen": at}}),
        output: |at| json!({"type": "grpc", "grpc": {"endpoint": format!("http://{at}")}}),
        place: local(),
        key: "events".to_string(),
        undelivered: Undelivered::ToldToSender,
        kept: Kept::KeyAndHeaders,
        adds_text: false,
        is_binary: true,
        away: Some(str::to_string),
    }))
    .await;
}

#[tokio::test]
async fn http() {
    Box::pin(check(Pair {
        input: |at| {
            let (acknowledgements, framing) = (json!({"enabled": true}), json!({"type": "ndjson"}));
            let http =
                json!({"listen": at, "acknowledgements": acknowledgements, "framing": framing});
            json!({"type": "http", "http": http})
        },
        // The default frames one record a request, each waiting for its answer.
        output: |at| {
            let endpoint = format!("http://{at}/ingest");
            json!({"type": "http", "http": {"endpoint": endpoint, "framing": {"type": "ndjson"}}})
        },
        place: local(),
        key: String::new(),
        undelivered: Undelivered::ToldToSender,
        kept: Kept::PayloadAlone,
        adds_text: false,
        is_binary: false,
        away: Some(str::to_string),
    }))
    .await;
}

#[tokio::test]
async fn otlp() {
    Box::pin(check(Pair {
        input: |at| json!({"type": "otlp", "otlp": {"listen": {"address": at}}}),
        output: |at| json!({"type": "otlp", "otlp": {"endpoint": format!("http://{at}")}}),
        place: local(),
        key: "events".to_string(),
        undelivered: Undelivered::ToldToSender,
        kept: Kept::Headers,
        adds_text: false,
        is_binary: true,
        away: Some(str::to_string),
    }))
    .await;
}

#[tokio::test]
async fn file() {
    let dir = tempfile::tempdir().expect("a folder");
    let path = dir.path().join("events.ndjson");
    // A source reads a file that exists.
    tokio::fs::write(&path, "").await.expect("the file");
    Box::pin(check(Pair {
        input: |at| {
            let acknowledgements = json!({"enabled": true});
            json!({"type": "file", "file": {"path": at, "acknowledgements": acknowledgements}})
        },
        output: |at| json!({"type": "file", "delivery": "flush", "file": {"path": at}}),
        place: path.display().to_string(),
        key: "events".to_string(),
        undelivered: Undelivered::ReadAgain,
        kept: Kept::PayloadAlone,
        adds_text: false,
        is_binary: true,
        // A file isn't a folder, so nothing can be written under it.
        away: Some(|at| format!("{at}/events.ndjson")),
    }))
    .await;
}

#[tokio::test]
async fn syslog() {
    Box::pin(check(Pair {
        input: |at| json!({"type": "syslog", "syslog": {"listen": {"tcp_address": at}}}),
        output: |at| {
            let syslog = json!({"address": at, "protocol": "tcp"});
            json!({"type": "syslog", "delivery": "flush", "syslog": syslog})
        },
        place: local(),
        key: "events".to_string(),
        undelivered: Undelivered::Gone,
        kept: Kept::PayloadAlone,
        adds_text: true,
        is_binary: false,
        away: Some(str::to_string),
    }))
    .await;
}

#[cfg(unix)]
#[tokio::test]
async fn signed_files() {
    let dir = tempfile::tempdir().expect("a folder");
    let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).expect("a key");
    for (name, pem) in [
        ("site.key", pair.serialize_pem()),
        ("site.pub", pair.public_key_pem()),
    ] {
        let written = tokio::fs::write(dir.path().join(name), pem).await;
        written.expect("the key");
    }
    let outbox = dir.path().join("files/outbox");
    tokio::fs::create_dir_all(outbox).await.expect("the outbox");
    Box::pin(check(Pair {
        input: |at| {
            let listen = json!({
                "path": format!("{at}/files/outbox"),
                "state_path": format!("{at}/state"),
                "sites": {"site-a": format!("{at}/site.pub")},
                "scan_interval_ms": 20,
            });
            json!({"type": "signed-files", "signed_files": {"listen": listen}})
        },
        output: |at| {
            let files = json!({
                "path": format!("{at}/files"),
                "site": "site-a",
                "signing_key_file": format!("{at}/site.key"),
                // What each file reserves on the disk.
                "max_unpacked_bytes": 65536,
            });
            json!({"type": "signed-files", "delivery": "flush", "signed_files": files})
        },
        place: dir.path().display().to_string(),
        key: "events".to_string(),
        undelivered: Undelivered::ReadAgain,
        kept: Kept::KeyAndHeaders,
        adds_text: false,
        is_binary: true,
        // A sender can't tell who reads its folder.
        away: None,
    }))
    .await;
}

#[tokio::test]
async fn udp() {
    Box::pin(check(Pair {
        input: |at| json!({"type": "udp", "udp": {"listen": {"address": at}}}),
        output: |at| {
            let udp = json!({"address": at, "sender": "site-a"});
            json!({"type": "udp", "delivery": "none", "udp": udp})
        },
        place: local(),
        key: "events".to_string(),
        undelivered: Undelivered::Gone,
        kept: Kept::KeyAndHeaders,
        adds_text: false,
        is_binary: true,
        away: None,
    }))
    .await;
}

/// The place is `<broker> <topic>`, the topic being the consumer group too.
#[cfg(all(feature = "transport-kafka-test-support", unix))]
#[tokio::test]
async fn kafka() {
    use scalo::transport::kafka::test_support::require_docker;
    use scalo::transport::kafka::{KafkaAdmin, KafkaConfig};

    fn config(place: &str) -> Value {
        let (broker, topic) = place.split_once(' ').expect("a broker and a topic");
        let kafka = json!({"brokers": [broker], "topics": [topic], "group": topic});
        json!({"type": "kafka", "kafka": kafka})
    }

    if !require_docker() {
        return;
    }
    let broker = common::kafka::shared_bootstrap().await;
    let topic = format!("transport-pairs-{}", std::process::id());
    let admin = KafkaAdmin::new(&KafkaConfig {
        brokers: vec![broker.clone()],
        ..KafkaConfig::default()
    });
    let topics = [(topic.as_str(), 1, 1)];
    let created = admin.expect("an admin client").create_topics(&topics).await;
    created.expect("the topic");
    Box::pin(check(Pair {
        input: config,
        output: config,
        place: format!("{broker} {topic}"),
        key: topic,
        undelivered: Undelivered::ReadAgain,
        kept: Kept::KeyAndHeaders,
        adds_text: false,
        is_binary: true,
        // `kafka_consumer_outage` stops a broker of its own.
        away: None,
    }))
    .await;
}
