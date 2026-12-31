// Project:   scalo
// File:      crates/scalo/tests/store_and_forward.rs
// Purpose:   A relay killed and restarted behind a proxy that lies
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay process stores records with [`StoreForward`] and sends them over OTLP
//! through a proxy to a receiver, all on real sockets. The proxy takes turns to
//! pass requests on, fail them, answer for the receiver, and lose its answers.
//! The relay is killed with SIGKILL again and again while it does.
//!
//! Every record the relay answered for must reach the receiver, and the first
//! arrivals in the order stored.

#![cfg(all(feature = "spool", feature = "transport-otlp", feature = "http-server"))]

use std::io::{BufRead as _, BufReader, Write as _};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse as _, Response};
use parking_lot::Mutex;
use scalo::spool::{StoreForward, StoreForwardConfig};
use scalo::transport::otlp::{
    OtlpConfig, OtlpListenConfig, OtlpProtocol, OtlpReceiver, OtlpTransport, StoredCount,
};
use scalo::transport::{
    DeliveryStatus, PayloadFormat, Record, RecordMeta, TransportBase as _, TransportReceiver as _,
};

/// Set in the relay's own process: its queue, the proxy's address and the first
/// number to store.
const QUEUE: &str = "RELAY_QUEUE";
const PROXY: &str = "RELAY_PROXY";
const FIRST: &str = "RELAY_FIRST";

const TEST: &str = "records_outlive_kills_behind_a_proxy_that_lies";
/// Times the relay is killed.
const KILLS: usize = 12;
/// Records it answers for before each.
const EACH: usize = 100;
/// For the slowest build host.
const PATIENCE: Duration = Duration::from_mins(1);

fn stored_count() -> StoredCount {
    StoredCount::new("x-records-sent", "x-records-stored")
}

/// What the proxy does with a request.
#[derive(Clone, Copy, Debug)]
enum Turn {
    /// Passes it on, and the answer back.
    Pass,
    /// Answers 500 or 503 itself.
    Fail(StatusCode),
    /// Answers a 200 of its own, which says nothing was stored.
    MakeUp,
    /// Answers a 200 with a count of its own, one short.
    MiscountsBy1,
    /// Passes it on and answers 502, so the records arrive twice.
    LoseAnswer,
}

/// Passes one request in three on, so a relay never gets far between lies.
const TURNS: [Turn; 9] = [
    Turn::Fail(StatusCode::INTERNAL_SERVER_ERROR),
    Turn::MakeUp,
    Turn::Pass,
    Turn::MiscountsBy1,
    Turn::Fail(StatusCode::SERVICE_UNAVAILABLE),
    Turn::Pass,
    Turn::LoseAnswer,
    Turn::MakeUp,
    Turn::Pass,
];

struct Proxy {
    client: reqwest::Client,
    receiver: String,
    taken: AtomicUsize,
}

async fn proxy(State(proxy): State<Arc<Proxy>>, headers: HeaderMap, body: Bytes) -> Response {
    let turn = TURNS[proxy.taken.fetch_add(1, Ordering::Relaxed) % TURNS.len()];
    let sent = headers.get("x-records-sent").cloned().expect("a count");
    match turn {
        Turn::Fail(status) => status.into_response(),
        Turn::MakeUp => StatusCode::OK.into_response(),
        Turn::MiscountsBy1 => {
            let sent: usize = sent.to_str().expect("text").parse().expect("a number");
            [("x-records-stored", (sent - 1).to_string())].into_response()
        }
        Turn::Pass | Turn::LoseAnswer => {
            let request = proxy.client.post(&proxy.receiver).headers(headers);
            let Ok(answer) = request.body(body).send().await else {
                return StatusCode::BAD_GATEWAY.into_response();
            };
            if matches!(turn, Turn::LoseAnswer) {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            let (status, headers) = (answer.status(), answer.headers().clone());
            let body = answer.bytes().await.unwrap_or_default();
            (status, headers, body).into_response()
        }
    }
}

/// In the relay's process, stores records and prints each number once `store`
/// has answered for it, until it is killed. True there, false in the test's own.
async fn ran_as_relay() -> bool {
    let Ok(queue) = std::env::var(QUEUE) else {
        return false;
    };
    let first: usize = std::env::var(FIRST)
        .expect("first")
        .parse()
        .expect("a number");
    let sender = OtlpTransport::new(&OtlpConfig {
        endpoint: std::env::var(PROXY).expect("the proxy"),
        protocol: OtlpProtocol::Http,
        stored_count: Some(stored_count()),
        ..OtlpConfig::default()
    })
    .expect("a sender");
    let relay = StoreForward::open(&relay_config(Path::new(&queue)), Arc::new(sender))
        .await
        .expect("a killed relay's queue opens");
    for number in first..=usize::MAX {
        let record = Record {
            payload: Bytes::from(number.to_string()),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        };
        relay.store(&[record]).await.expect("stored");
        let mut out = std::io::stdout().lock();
        writeln!(out, "{number}").expect("report it");
        out.flush().expect("flush the report");
    }
    true
}

fn relay_config(queue: &Path) -> StoreForwardConfig {
    let mut config = StoreForwardConfig::new(queue);
    // Small, so a queue left by a kill is several blocks.
    config.max_block_bytes = 1_000;
    config.retry_ms = 1;
    config.max_retry_ms = 10;
    config
}

/// Runs the relay until it has answered for `EACH` more records and kills it.
/// Returns the number after the last it answered for, up to the kill.
fn run_and_kill(queue: &Path, proxy: &str, first: usize) -> usize {
    let mut relay = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", TEST, "--nocapture"])
        .envs([(QUEUE, queue.to_str().expect("UTF-8")), (PROXY, proxy)])
        .env(FIRST, first.to_string())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn the relay");
    let stdout = relay.stdout.take().expect("its stdout");
    let mut stdout = BufReader::new(stdout);
    let mut answered = None;
    let mut line = String::new();
    while stdout.read_line(&mut line).expect("read the relay") > 0 {
        // The test harness prints lines too, and the kill can cut one short.
        let number = line
            .strip_suffix('\n')
            .and_then(|n| n.parse::<usize>().ok());
        if let Some(number) = number {
            answered = Some(number);
            if number + 1 == first + EACH {
                relay.kill().expect("SIGKILL the relay");
            }
        }
        line.clear();
    }
    let ended = relay.wait().expect("reap the relay");
    #[cfg(unix)]
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&ended),
        Some(9)
    );
    #[cfg(not(unix))]
    assert!(!ended.success());
    answered.expect("the relay answered for none") + 1
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_outlive_kills_behind_a_proxy_that_lies() {
    if ran_as_relay().await {
        return;
    }
    let receiver = OtlpReceiver::builder(&OtlpListenConfig {
        address: "127.0.0.1:0".into(),
        stored_count: Some(stored_count()),
        ..OtlpListenConfig::default()
    })
    .armed(true)
    .start()
    .await
    .expect("a receiver");
    let receiver = Arc::new(receiver);
    let arrived = Arc::new(Mutex::new(Vec::<usize>::new()));
    let receiving = tokio::spawn({
        let (receiver, arrived) = (Arc::clone(&receiver), Arc::clone(&arrived));
        async move {
            while let Ok(batch) = receiver.recv(1_000).await {
                for record in &batch.records {
                    let text = std::str::from_utf8(&record.payload).expect("text");
                    arrived.lock().push(text.parse().expect("a number"));
                }
                let released = receiver.release(&batch.commit_tokens, DeliveryStatus::Delivered);
                released.await.expect("released");
            }
        }
    });

    let state = Arc::new(Proxy {
        client: reqwest::Client::builder()
            .no_proxy()
            .build()
            .expect("a client"),
        receiver: format!("http://{}/v1/logs", receiver.local_addr()),
        taken: AtomicUsize::new(0),
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the proxy");
    let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
    let app = Router::new().fallback(proxy).with_state(Arc::clone(&state));
    let proxying = tokio::spawn(async move { axum::serve(listener, app).await });

    let dir = tempfile::tempdir().expect("a folder");
    let queue = dir.path().join("relay");
    let mut answered = 0;
    for _ in 0..KILLS {
        // The one it was killed on may be stored too, and the next run stores that
        // number again.
        let (queue, endpoint) = (queue.clone(), endpoint.clone());
        let run = move || run_and_kill(&queue, &endpoint, answered);
        answered = tokio::task::spawn_blocking(run)
            .await
            .expect("the relay ran");
    }
    assert!(answered >= KILLS * EACH);

    // Nothing new is stored, so what is left on disk has to come by itself.
    let last = OtlpTransport::new(&OtlpConfig {
        endpoint,
        protocol: OtlpProtocol::Http,
        stored_count: Some(stored_count()),
        ..OtlpConfig::default()
    })
    .expect("a sender");
    let relay = StoreForward::open(&relay_config(&queue), Arc::new(last))
        .await
        .expect("the queue opens");
    let drained = async {
        while arrived.lock().iter().max() < Some(&(answered - 1)) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let drained = tokio::time::timeout(PATIENCE, drained).await;
    relay.close().await.expect("the relay closes");
    receiver.close().await.expect("the receiver closes");
    receiving.await.expect("the receiver ended");
    proxying.abort();

    let arrived = arrived.lock();
    let newest = arrived.iter().max();
    assert!(drained.is_ok(), "{newest:?} of {answered} came");
    let mut next = 0;
    for &number in arrived.iter() {
        assert!(number <= next, "{number} came before {next}");
        next = next.max(number + 1);
    }
    assert!(next >= answered, "{next} of {answered} came");
    let turns = state.taken.load(Ordering::Relaxed);
    assert!(turns > TURNS.len(), "only {turns} requests");
    assert!(arrived.len() > next, "a lost answer sends records twice");
    // A write the kill cut short is kept aside too, as the end of its segment.
    let mut given_up = Vec::new();
    for entry in std::fs::read_dir(&queue).expect("list the queue") {
        let entry = entry.expect("an entry");
        if entry.file_name().to_string_lossy().starts_with("corrupt-") {
            let kept = std::fs::read_dir(entry.path()).expect("list what is kept");
            given_up.extend(kept.map(|file| file.expect("a file").path()));
        }
    }
    given_up.retain(|file| file.extension().is_some_and(|ext| ext == "entry"));
    assert!(given_up.is_empty(), "given up on: {given_up:?}");
}

/// Over HTTP, an ingest that turns blocks down every way it can, then takes them.
/// Only a block it calls too large is halved, with fewer than ten refusals in a
/// row, and no record is lost or set aside.
#[cfg(feature = "transport-http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_http_ingest_gets_every_record_whatever_it_answers() {
    use scalo::framing::FramingConfig;
    use scalo::transport::http::{HttpTransport, HttpTransportConfig};

    /// Records the ingest takes at once.
    const MOST: usize = 3;
    const RECORDS: usize = 40;

    type Bodies = Arc<Mutex<Vec<(u16, Vec<usize>)>>>;
    async fn ingest(State(bodies): State<Bodies>, headers: HeaderMap, body: Bytes) -> Response {
        let text = std::str::from_utf8(&body).expect("text");
        assert!(text.ends_with('\n'), "the last line ends");
        let lines = text.lines().map(|line| line.parse().expect("a number"));
        let records: Vec<usize> = lines.collect();
        let sent = headers["x-records-sent"].to_str().expect("text");
        assert_eq!(sent, records.len().to_string());
        let mut bodies = bodies.lock();
        // Each answer in turn, so the block after each is the same one again.
        let status = match bodies.len() % 7 {
            _ if records.len() > MOST => 413,
            0 => 503,
            1 => 400,
            2 => 401,
            3 => 403,
            // A proxy's own answer.
            4 => 204,
            _ => 200,
        };
        bodies.push((status, records));
        let code = StatusCode::from_u16(status).expect("a status");
        if status == 200 {
            return (code, [("x-records-stored", sent.to_string())]).into_response();
        }
        code.into_response()
    }

    let bodies = Bodies::default();
    let app = Router::new()
        .fallback(ingest)
        .with_state(Arc::clone(&bodies));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind the ingest");
    let endpoint = format!(
        "http://{}/ingest",
        listener.local_addr().expect("its address")
    );
    let serving = tokio::spawn(async move { axum::serve(listener, app).await });
    let sender = HttpTransport::new(&HttpTransportConfig {
        stored_count: Some(stored_count()),
        send_timeout_ms: 10_000,
        framing: FramingConfig {
            framing_type: "ndjson".into(),
            ..FramingConfig::default()
        },
        ..HttpTransportConfig::sender(&endpoint)
    })
    .await
    .expect("a sender");

    let dir = tempfile::tempdir().expect("a folder");
    let relay = StoreForward::open(&relay_config(&dir.path().join("relay")), Arc::new(sender))
        .await
        .expect("a queue");
    let records: Vec<Record> = (0..RECORDS)
        .map(|number| Record {
            payload: Bytes::from(number.to_string()),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        })
        .collect();
    relay.store(&records).await.expect("stored");
    let stored = || {
        let bodies = bodies.lock();
        let taken = bodies.iter().filter(|(status, _)| *status == 200);
        taken
            .flat_map(|(_, records)| records.clone())
            .collect::<Vec<usize>>()
    };
    let drained = async {
        while stored().len() < RECORDS {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let drained = tokio::time::timeout(PATIENCE, drained).await;
    relay.close().await.expect("the relay closes");
    serving.abort();
    assert!(drained.is_ok(), "{:?} came", stored());
    assert_eq!(stored(), Vec::from_iter(0..RECORDS), "each once, in order");
    for pair in bodies.lock().windows(2) {
        let [(status, held), (_, next)] = pair else {
            unreachable!("windows of two");
        };
        assert!(
            matches!(status, 200 | 413) || held == next,
            "{status} for {held:?}, then {next:?}"
        );
    }
    for status in [413, 503, 400, 401, 403, 204] {
        let bodies = bodies.lock();
        let is_met = bodies.iter().any(|(answered, _)| *answered == status);
        assert!(is_met, "{status} was never answered");
    }
}

/// Records that aren't JSON, or are over several lines, go through between some
/// that are: a receiver that can't tell a block's records apart has it sent in
/// smaller ones.
#[cfg(feature = "transport-http")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_that_are_not_json_do_not_stop_a_relay_over_http() {
    use scalo::framing::FramingConfig;
    use scalo::transport::AcknowledgementsConfig;
    use scalo::transport::http::{HttpTransport, HttpTransportConfig};

    let config = HttpTransportConfig {
        stored_count: Some(stored_count()),
        send_timeout_ms: 10_000,
        framing: FramingConfig {
            framing_type: "ndjson".into(),
            ..FramingConfig::default()
        },
        ..HttpTransportConfig::default()
    };
    let receiver = HttpTransport::builder(&HttpTransportConfig {
        listen: Some("127.0.0.1:0".into()),
        ..config.clone()
    })
    .acknowledgements(AcknowledgementsConfig::new(true))
    .armed(true)
    .start()
    .await
    .expect("a receiver");
    let address = receiver.local_addr().expect("its address");
    let sender = HttpTransport::new(&HttpTransportConfig {
        endpoint: Some(format!("http://{address}/ingest")),
        ..config
    })
    .await
    .expect("a sender");
    let dir = tempfile::tempdir().expect("a folder");
    let relay = StoreForward::open(&relay_config(&dir.path().join("relay")), Arc::new(sender))
        .await
        .expect("a queue");
    // The receiver splits a body only where its first line is JSON.
    let pretty = "{\n  \"a\": [\n    1\n  ]\n}";
    let payloads = [
        "hello",
        "{\"a\":1}",
        pretty,
        "2",
        "not json",
        "[3]",
        "4\n5",
        pretty,
    ];
    let records: Vec<Record> = payloads
        .iter()
        .map(|payload| Record {
            payload: Bytes::from(*payload),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        })
        .collect();
    relay.store(&records).await.expect("stored");
    let mut came = Vec::new();
    let receiving = async {
        while came.len() < payloads.len() {
            let batch = receiver.recv(10).await.expect("records");
            let released = receiver.release(&batch.commit_tokens, DeliveryStatus::Delivered);
            released.await.expect("released");
            let texts = batch.records.iter().map(|record| &record.payload);
            came.extend(texts.map(|text| String::from_utf8_lossy(text).trim().to_string()));
        }
    };
    let ended = tokio::time::timeout(PATIENCE, receiving).await;
    assert!(ended.is_ok(), "{came:?} came");
    assert_eq!(came, payloads);
    let confirmed = async {
        while relay.status().waiting_blocks > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let ended = tokio::time::timeout(PATIENCE, confirmed).await;
    assert!(ended.is_ok(), "the last answer has its count");
    assert_eq!(relay.status().set_aside, 0);
    relay.close().await.expect("the relay closes");
}
