// Project:   scalo
// File:      tests/store_and_forward.rs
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
    StoreForwardConfig {
        // Small, so a queue left by a kill is several blocks.
        max_block_bytes: 1_000,
        retry_ms: 1,
        max_retry_ms: 10,
        ..StoreForwardConfig::new(queue)
    }
}

/// Runs the relay until it has answered for `EACH` more records and kills it.
/// Returns the number after the last it answered for, up to the kill.
fn run_and_kill(queue: &Path, proxy: &str, first: usize) -> usize {
    let mut relay = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", TEST, "--nocapture"])
        .envs([(QUEUE, queue.to_str().expect("UTF-8")), (PROXY, proxy)])
        .env(FIRST, first.to_string())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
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
