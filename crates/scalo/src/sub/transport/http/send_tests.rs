// Project:   scalo
// File:      crates/scalo/src/sub/transport/http/send_tests.rs
// Purpose:   HTTP send-side tests against local servers that record each request
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

use super::{HttpAuth, HttpEndpoint, HttpTransport, HttpTransportConfig};
use crate::framing::FramingConfig;
use crate::sensitive::SensitiveString;
use crate::transport::error::TransportError;
use crate::transport::link::LinkFault;
use crate::transport::proxy::ProxyConfig;
#[cfg(all(feature = "transport-proxy-test-support", unix))]
use crate::transport::proxy::squid::{Squid, TARGET_HOST, USER};
use crate::transport::proxy::test_front::tls_front;
use crate::transport::traits::{TransportBase as _, TransportSender};
use crate::transport::types::{PayloadFormat, SendResult};
use crate::transport::{Record, RecordMeta};

/// Compression that finds no free thread ends at the send deadline.
#[test]
fn a_slow_compression_ends_at_the_deadline() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let (free, busy) = std::sync::mpsc::channel::<()>();
    runtime.block_on(async move {
        let config = HttpTransportConfig {
            endpoint: Some("http://127.0.0.1:9".to_string()),
            compression: crate::compression::Compression::new(crate::compression::Codec::Gzip),
            send_timeout_ms: 50,
            ..HttpTransportConfig::default()
        };
        let sender = HttpTransport::new(&config).await.unwrap();
        tokio::task::spawn_blocking(move || busy.recv());
        let places = std::thread::available_parallelism().map_or(1, usize::from);
        for _ in 0..places + 5 {
            let sending = sender.send("", bytes::Bytes::from_static(b"{}"));
            let sent = tokio::time::timeout(Duration::from_secs(5), sending).await;
            std::assert_matches!(sent, Ok(SendResult::Backpressured));
        }
        let queued = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        free.send(()).unwrap();
        assert!(
            queued <= places + 2,
            "{queued} compressions wait for a thread"
        );
    });
}

/// A send given up on keeps its place among the bodies compressing at once
/// until its compression ends.
#[tokio::test]
async fn a_compression_keeps_its_place_until_it_ends() {
    let config = HttpTransportConfig {
        endpoint: Some("http://127.0.0.1:9".to_string()),
        compression: crate::compression::Compression::new(crate::compression::Codec::Gzip),
        ..HttpTransportConfig::default()
    };
    let transport = HttpTransport::new(&config).await.unwrap();
    let compressing = Arc::clone(&transport.sender.as_ref().unwrap().compressing);
    let places = compressing.available_permits();
    let mut noise = 0x9e37_79b9_u32;
    let body: Vec<u8> = std::iter::repeat_with(|| {
        noise ^= noise << 13;
        noise ^= noise >> 17;
        noise ^= noise << 5;
        noise.to_le_bytes()[0]
    })
    .take(32 << 20)
    .collect();
    let sending = transport.send("", body.into());
    let given_up = tokio::time::timeout(Duration::from_millis(100), sending).await;
    assert!(given_up.is_err(), "still compressing");
    assert_eq!(compressing.available_permits(), places - 1);
    let all = u32::try_from(places).unwrap();
    let ended = compressing.acquire_many(all);
    let ended = tokio::time::timeout(Duration::from_secs(60), ended).await;
    assert!(ended.is_ok(), "the place comes back");
}

/// A refusal that comes after a newer send stored its body says nothing of the
/// endpoint, and one after that does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_sends_refusal_is_no_link_fault() {
    let has_stored = Arc::new(AtomicBool::new(false));
    let may_refuse = Arc::clone(&has_stored);
    let server = Server::start(move |seen| {
        if seen.path() == "/new" {
            return reply(200, &[]);
        }
        // The tasks queued on this thread go on elsewhere.
        tokio::task::block_in_place(|| {
            while !may_refuse.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1)); // allow-sync-in-async: the stub answers from a plain function
            }
        });
        reply(401, &[])
    })
    .await;
    let config = HttpTransportConfig {
        endpoint: Some(server.url()),
        ..HttpTransportConfig::default()
    };
    let transport = Arc::new(HttpTransport::new(&config).await.unwrap());
    let older = Arc::clone(&transport);
    let older = tokio::spawn(async move { older.send("old", Bytes::from_static(b"a")).await });
    // Its request is sent once a connection waits for the answer.
    while server.read.load(Ordering::SeqCst) == 0 {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(
        transport
            .send("new", Bytes::from_static(b"b"))
            .await
            .is_ok()
    );
    has_stored.store(true, Ordering::SeqCst);
    assert!(!older.await.unwrap().is_ok());
    assert_eq!(transport.link_fault(), None);
    assert!(
        !transport
            .send("old", Bytes::from_static(b"c"))
            .await
            .is_ok()
    );
    assert_eq!(transport.link_fault(), Some(LinkFault::Misconfigured));
}

/// More headers than a map holds are an error, where `insert` panics.
#[tokio::test]
async fn too_many_headers_fail_the_build() {
    let config = HttpTransportConfig {
        endpoint: Some("http://127.0.0.1:9".to_string()),
        headers: (0..40_000)
            .map(|n| (format!("x-{n}"), SensitiveString::from("v")))
            .collect(),
        ..HttpTransportConfig::default()
    };
    let refused = HttpTransport::new(&config).await.err().unwrap();
    assert!(refused.to_string().contains("HTTP headers"), "{refused}");
}

/// One request as a [`Server`] read it.
#[derive(Debug, Clone)]
pub(super) struct Seen {
    /// The request line, such as `POST /ingest HTTP/1.1`.
    pub(super) line: String,
    /// Header names in lowercase, in order.
    pub(super) headers: Vec<(String, String)>,
    pub(super) body: Vec<u8>,
}

impl Seen {
    pub(super) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    pub(super) fn path(&self) -> &str {
        self.line.split(' ').nth(1).unwrap_or_default()
    }
}

type Reply = Arc<dyn Fn(&Seen) -> String + Send + Sync>;

/// A loopback server that records every request and answers with `reply`,
/// one request per connection.
pub(super) struct Server {
    pub(super) addr: SocketAddr,
    seen: Arc<Mutex<Vec<Seen>>>,
    /// Requests read so far.
    read: Arc<AtomicUsize>,
}

impl Server {
    pub(super) async fn start(reply: impl Fn(&Seen) -> String + Send + Sync + 'static) -> Self {
        let reply: Reply = Arc::new(reply);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let read = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&read);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let reply = Arc::clone(&reply);
                let log = Arc::clone(&log);
                let count = Arc::clone(&count);
                tokio::spawn(async move {
                    let Some(request) = read_request(&mut stream).await else {
                        return;
                    };
                    count.fetch_add(1, Ordering::SeqCst);
                    let answer = reply(&request);
                    log.lock().unwrap().push(request);
                    let _ = stream.write_all(answer.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        Self { addr, seen, read }
    }

    /// Answers every request with `status` and no body.
    pub(super) async fn status(status: u16) -> Self {
        Self::start(move |_| reply(status, &[])).await
    }

    /// Accepts connections and never answers.
    async fn hang() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        Self {
            addr,
            seen: Arc::default(),
            read: Arc::default(),
        }
    }

    pub(super) fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub(super) fn seen(&self) -> Vec<Seen> {
        self.seen.lock().unwrap().clone()
    }
}

/// A response with `status`, `headers` and no body.
pub(super) fn reply(status: u16, headers: &[(&str, &str)]) -> String {
    let mut text =
        format!("HTTP/1.1 {status} Canned\r\ncontent-length: 0\r\nconnection: close\r\n");
    for (name, value) in headers {
        let _ = write!(text, "{name}: {value}\r\n");
    }
    text.push_str("\r\n");
    text
}

/// Read one request head and the body its `Content-Length` declares.
async fn read_request(stream: &mut tokio::net::TcpStream) -> Option<Seen> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 8192];
    let head_end = loop {
        if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break at;
        }
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).into_owned();
    let mut lines = head.split("\r\n");
    let line = lines.next()?.to_string();
    let headers: Vec<(String, String)> = lines
        .filter_map(|l| l.split_once(':'))
        .map(|(n, v)| (n.trim().to_ascii_lowercase(), v.trim().to_string()))
        .collect();
    let length: usize = headers
        .iter()
        .find(|(n, _)| n == "content-length")
        .and_then(|(_, v)| v.parse().ok())
        .unwrap_or(0);
    while buf.len() < head_end + 4 + length {
        let n = stream.read(&mut chunk).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Some(Seen {
        line,
        headers,
        body: buf[head_end + 4..head_end + 4 + length].to_vec(),
    })
}

fn record(key: Option<&str>, payload: &str) -> Record {
    Record {
        payload: bytes::Bytes::copy_from_slice(payload.as_bytes()),
        key: key.map(Arc::from),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

fn secret(text: &str) -> SensitiveString {
    SensitiveString::new(text)
}

/// A free loopback port nothing listens on.
fn refused_url() -> String {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .unwrap()
        .port();
    format!("http://127.0.0.1:{port}")
}

/// What a send came to, coarse enough to tabulate.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Got {
    Ok,
    Backpressured,
    RetryAfter(Duration),
    Hold,
    Reject,
    TooLarge,
    Other(String),
}

fn got(result: &SendResult) -> Got {
    match result {
        SendResult::Ok => Got::Ok,
        SendResult::Backpressured => Got::Backpressured,
        SendResult::RetryAfter(wait) => Got::RetryAfter(*wait),
        SendResult::Fatal(TransportError::Config(_)) => Got::Hold,
        SendResult::Reject(TransportError::MessageTooLarge { .. }) => Got::TooLarge,
        SendResult::Reject(_) => Got::Reject,
        other => Got::Other(format!("{other:?}")),
    }
}

fn framing(name: &str) -> FramingConfig {
    FramingConfig {
        framing_type: name.to_string(),
        ..FramingConfig::default()
    }
}

async fn sender(config: &HttpTransportConfig) -> HttpTransport {
    HttpTransport::new(config).await.unwrap()
}

async fn build_error(config: &HttpTransportConfig) -> String {
    match HttpTransport::new(config).await {
        Ok(_) => "built".to_string(),
        Err(e) => e.to_string(),
    }
}

/// Each credential kind, custom headers and the User-Agent arrive as set.
#[tokio::test]
async fn each_auth_kind_and_header_reaches_the_endpoint() {
    // (name, auth, userinfo in the URL, extra config, header wanted)
    type Row = (
        &'static str,
        HttpAuth,
        Option<&'static str>,
        fn(&mut HttpTransportConfig),
        Vec<(&'static str, Option<&'static str>)>,
    );
    let basic = HttpAuth::Basic {
        username: "u".into(),
        password: secret("pw-basic"),
    };
    let rows: [Row; 6] = [
        (
            "none",
            HttpAuth::None,
            None,
            |_| {},
            vec![("authorization", None), ("user-agent", None)],
        ),
        (
            "basic",
            basic.clone(),
            None,
            |_| {},
            vec![("authorization", Some("Basic dTpwdy1iYXNpYw=="))],
        ),
        (
            "bearer",
            HttpAuth::Bearer {
                token: secret("tok-1"),
            },
            None,
            |_| {},
            vec![("authorization", Some("Bearer tok-1"))],
        ),
        (
            "api key",
            HttpAuth::ApiKey {
                header: "X-Api-Key".into(),
                key: secret("key-1"),
            },
            None,
            |_| {},
            vec![("x-api-key", Some("key-1")), ("authorization", None)],
        ),
        (
            "userinfo in the URL is basic auth",
            HttpAuth::None,
            Some("u:pw-basic"),
            |_| {},
            vec![("authorization", Some("Basic dTpwdy1iYXNpYw=="))],
        ),
        (
            "custom headers and user agent",
            HttpAuth::None,
            None,
            |c| {
                c.headers.insert("X-Tenant".into(), secret("t1"));
                c.user_agent = Some("app/1.0".into());
            },
            vec![("x-tenant", Some("t1")), ("user-agent", Some("app/1.0"))],
        ),
    ];
    for (name, auth, userinfo, extra, want) in rows {
        let server = Server::status(200).await;
        let url = match userinfo {
            Some(info) => format!("http://{info}@{}", server.addr),
            None => server.url(),
        };
        let mut config = HttpTransportConfig {
            auth,
            ..HttpTransportConfig::sender(&url)
        };
        extra(&mut config);
        let result = sender(&config).await.send("ingest", "{}".into()).await;
        assert_eq!(got(&result), Got::Ok, "{name}");
        let seen = server.seen();
        assert_eq!(seen.len(), 1, "{name}");
        for (header, value) in want {
            assert_eq!(seen[0].header(header), value, "{name}: {header}");
        }
    }

    // A failover endpoint with its own credential sends that one.
    let busy = Server::status(503).await;
    let spare = Server::status(200).await;
    let config = HttpTransportConfig {
        auth: basic,
        failover: vec![HttpEndpoint {
            url: spare.url(),
            auth: Some(HttpAuth::Bearer {
                token: secret("tok-2"),
            }),
        }],
        ..HttpTransportConfig::sender(&busy.url())
    };
    let result = sender(&config).await.send("", "{}".into()).await;
    assert_eq!(got(&result), Got::Ok);
    assert_eq!(
        busy.seen()[0].header("authorization"),
        Some("Basic dTpwdy1iYXNpYw==")
    );
    assert_eq!(
        spare.seen()[0].header("authorization"),
        Some("Bearer tok-2")
    );
}

/// A credential or header that can't be sent fails the build, naming no secret.
#[tokio::test]
async fn a_credential_that_cannot_be_sent_fails_the_build() {
    let bad: [(&str, HttpTransportConfig, &str); 5] = [
        (
            "empty bearer",
            HttpTransportConfig {
                auth: HttpAuth::Bearer { token: secret("") },
                ..HttpTransportConfig::sender("http://127.0.0.1:9")
            },
            "token is empty",
        ),
        (
            "userinfo and auth",
            HttpTransportConfig {
                auth: HttpAuth::Bearer {
                    token: secret("tok-3"),
                },
                ..HttpTransportConfig::sender("http://u:pw-url@127.0.0.1:9")
            },
            "use one",
        ),
        (
            "a colon in the basic user",
            HttpTransportConfig {
                auth: HttpAuth::Basic {
                    username: "a:b".into(),
                    password: secret("pw-colon"),
                },
                ..HttpTransportConfig::sender("http://127.0.0.1:9")
            },
            "colon",
        ),
        (
            "a header value with a newline",
            HttpTransportConfig {
                headers: BTreeMap::from([("X-Key".to_string(), secret("key\nbad"))]),
                ..HttpTransportConfig::sender("http://127.0.0.1:9")
            },
            "X-Key",
        ),
        (
            "a bad header name",
            HttpTransportConfig {
                auth: HttpAuth::ApiKey {
                    header: "bad header".into(),
                    key: secret("key-2"),
                },
                ..HttpTransportConfig::sender("http://127.0.0.1:9")
            },
            "not valid",
        ),
    ];
    for (name, config, want) in bad {
        let error = build_error(&config).await;
        assert!(error.contains(want), "{name}: {error}");
        for leaked in ["tok-3", "pw-url", "pw-colon", "key\nbad", "key-2"] {
            assert!(!error.contains(leaked), "{name} leaked {leaked}: {error}");
        }
    }
}

/// A registered framing for the body test.
#[derive(Debug)]
struct Piped;

impl crate::framing::Framing for Piped {
    fn content_type(&self) -> &'static str {
        "text/plain"
    }
    fn appends(&self) -> bool {
        true
    }
    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        for record in records {
            out.extend_from_slice(record);
            out.push(b'|');
        }
        records.len()
    }
}

/// Each framing shapes the body and its `Content-Type`, one body per run of
/// records with the same key, and `compression` compresses it.
#[tokio::test]
async fn each_framing_shapes_the_body_and_compression_compresses_it() {
    use crate::compression::{Codec, Compression};

    // (framing, key, codec, records, (path, content type, body) per request)
    type Row = (
        &'static str,
        &'static str,
        Codec,
        Vec<Record>,
        Vec<(&'static str, &'static str, &'static str)>,
    );
    let _ = crate::framing::register_framing("piped_http_test", Arc::new(Piped));
    let two = || vec![record(None, r#"{"a":1}"#), record(None, r#"{"b":2}"#)];
    let rows: Vec<Row> = vec![
        (
            "ndjson",
            "",
            Codec::None,
            two(),
            vec![("/", "application/x-ndjson", "{\"a\":1}\n{\"b\":2}\n")],
        ),
        (
            "json_array",
            "",
            Codec::None,
            two(),
            vec![("/", "application/json", r#"[{"a":1},{"b":2}]"#)],
        ),
        (
            "json_wrapped",
            "events",
            Codec::None,
            two(),
            vec![("/", "application/json", r#"{"events":[{"a":1},{"b":2}]}"#)],
        ),
        (
            "json_concat",
            "",
            Codec::None,
            two(),
            vec![("/", "application/json", r#"{"a":1}{"b":2}"#)],
        ),
        (
            "single",
            "",
            Codec::None,
            two(),
            vec![
                ("/", "application/octet-stream", r#"{"a":1}"#),
                ("/", "application/octet-stream", r#"{"b":2}"#),
            ],
        ),
        (
            "piped_http_test",
            "",
            Codec::None,
            two(),
            vec![("/", "text/plain", r#"{"a":1}|{"b":2}|"#)],
        ),
        (
            "ndjson",
            "",
            Codec::Gzip,
            two(),
            vec![("/", "application/x-ndjson", "{\"a\":1}\n{\"b\":2}\n")],
        ),
        (
            "ndjson",
            "",
            Codec::Zstd,
            two(),
            vec![("/", "application/x-ndjson", "{\"a\":1}\n{\"b\":2}\n")],
        ),
        (
            "json_array",
            "",
            Codec::None,
            vec![
                record(Some("x"), "1"),
                record(Some("x"), "2"),
                record(Some("y"), "3"),
                record(Some("x"), "4"),
            ],
            vec![
                ("/x", "application/json", "[1,2]"),
                ("/y", "application/json", "[3]"),
                ("/x", "application/json", "[4]"),
            ],
        ),
    ];
    for (framing, key, codec, records, want) in rows {
        let name = format!("{framing} {codec}");
        let server = Server::status(200).await;
        let config = HttpTransportConfig {
            framing: FramingConfig {
                framing_type: framing.into(),
                key: if key.is_empty() {
                    "records".into()
                } else {
                    key.into()
                },
            },
            compression: Compression::new(codec),
            ..HttpTransportConfig::sender(&server.url())
        };
        let result = sender(&config).await.send_batch(&records).await;
        assert_eq!(got(&result), Got::Ok, "{name}");
        let seen = server.seen();
        assert_eq!(seen.len(), want.len(), "{name}: {seen:?}");
        for (request, (path, content_type, body)) in seen.iter().zip(want) {
            assert_eq!(request.path(), path, "{name}");
            assert_eq!(request.header("content-type"), Some(content_type), "{name}");
            let sent = if codec == Codec::None {
                assert_eq!(request.header("content-encoding"), None, "{name}");
                request.body.clone()
            } else {
                assert_eq!(
                    request.header("content-encoding"),
                    Some(codec.name()),
                    "{name}"
                );
                Compression::new(codec)
                    .decompress(&request.body, 1 << 20)
                    .unwrap()
            };
            assert_eq!(String::from_utf8_lossy(&sent), body, "{name}");
        }
    }

    // (framing a sender can't build, what the refusal says)
    let refused = [
        ("no_such_framing", "no_such_framing"),
        ("json", "`json` is receive-only"),
    ];
    for (framing, want) in refused {
        let config = HttpTransportConfig {
            framing: FramingConfig {
                framing_type: framing.into(),
                ..FramingConfig::default()
            },
            ..HttpTransportConfig::sender("http://127.0.0.1:9")
        };
        let error = build_error(&config).await;
        assert!(error.contains(want), "{framing}: {error}");
    }
}

/// Each status maps to stored, sent again (after `Retry-After`, capped),
/// held, or rejected for good.
#[tokio::test]
async fn statuses_map_to_ok_retry_hold_and_reject() {
    let s = Duration::from_secs;
    // (status, Retry-After, success_status, max_retry_after_ms, wanted)
    let rows: Vec<(u16, Option<&str>, Vec<u16>, u64, Got)> = vec![
        (200, None, vec![], 60_000, Got::Ok),
        (201, None, vec![], 60_000, Got::Ok),
        (204, None, vec![], 60_000, Got::Ok),
        (202, None, vec![], 60_000, Got::Ok),
        (202, None, vec![200, 201, 204], 60_000, Got::Backpressured),
        (202, Some("7"), vec![200], 60_000, Got::RetryAfter(s(7))),
        (202, None, vec![202], 60_000, Got::Ok),
        (400, None, vec![], 60_000, Got::Reject),
        (422, None, vec![], 60_000, Got::Reject),
        (413, None, vec![], 60_000, Got::TooLarge),
        (408, None, vec![], 60_000, Got::Backpressured),
        (429, None, vec![], 60_000, Got::Backpressured),
        (500, None, vec![], 60_000, Got::Backpressured),
        (501, None, vec![], 60_000, Got::Backpressured),
        (503, None, vec![], 60_000, Got::Backpressured),
        (599, None, vec![], 60_000, Got::Backpressured),
        (429, Some("7"), vec![], 60_000, Got::RetryAfter(s(7))),
        (503, Some("600"), vec![], 60_000, Got::RetryAfter(s(60))),
        (503, Some("600"), vec![], 0, Got::Backpressured),
        (
            503,
            Some("Wed, 21 Oct 2015 07:28:00 GMT"),
            vec![],
            60_000,
            Got::RetryAfter(s(0)),
        ),
        (
            503,
            Some("Fri, 01 Jan 2100 00:00:00 GMT"),
            vec![],
            60_000,
            Got::RetryAfter(s(60)),
        ),
        (301, None, vec![], 60_000, Got::Hold),
        (307, None, vec![], 60_000, Got::Hold),
        (401, None, vec![], 60_000, Got::Hold),
        (403, None, vec![], 60_000, Got::Hold),
        (404, None, vec![], 60_000, Got::Hold),
        (405, None, vec![], 60_000, Got::Hold),
        (407, None, vec![], 60_000, Got::Hold),
        (409, None, vec![], 60_000, Got::Hold),
        (415, None, vec![], 60_000, Got::Hold),
        (401, None, vec![401], 60_000, Got::Ok),
    ];
    for (status, retry_after, success_status, max_retry_after_ms, want) in rows {
        let server = Server::start(move |_| match retry_after {
            Some(value) => reply(status, &[("retry-after", value)]),
            None => reply(status, &[]),
        })
        .await;
        let config = HttpTransportConfig {
            success_status: success_status.clone(),
            max_retry_after_ms,
            ..HttpTransportConfig::sender(&server.url())
        };
        let result = sender(&config).await.send("ingest", "{}".into()).await;
        assert_eq!(
            got(&result),
            want,
            "HTTP {status} retry-after={retry_after:?} success={success_status:?}: {result:?}"
        );
    }

    let bad = HttpTransportConfig {
        success_status: vec![42],
        ..HttpTransportConfig::sender("http://127.0.0.1:9")
    };
    assert!(build_error(&bad).await.contains("success_status 42"));
}

/// A counted sender logs the status that stored nothing, once until it changes.
#[cfg(feature = "logger")]
#[tokio::test]
async fn a_refusal_of_a_counted_send_is_logged_with_its_status() {
    use crate::transport::StoredCount;

    let left = Arc::new(Mutex::new(vec![
        204, 200, 200, 404, 401, 401, 422, 400, 400,
    ]));
    let server = Server::start(move |_| reply(left.lock().unwrap().pop().unwrap(), &[])).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let writer = Mutex::new(file.reopen().unwrap());
    let subscriber = tracing_subscriber::fmt().with_ansi(false);
    let subscriber = subscriber.with_writer(writer).finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let sender = sender(&HttpTransportConfig {
        stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
        ..HttpTransportConfig::sender(&server.url())
    })
    .await;
    for _ in 0..9 {
        let _ = sender.send("", "{}".into()).await;
    }
    let log = tokio::fs::read_to_string(file.path()).await.unwrap();
    let faults = log
        .lines()
        .filter(|line| line.contains("the records aren't stored"));
    let statuses: Vec<&str> = faults
        .filter_map(|line| line.split_once("status=")?.1.split(' ').next())
        .collect();
    assert_eq!(
        statuses,
        ["400", "422", "401", "404", "200", "204"],
        "{log}"
    );
}

/// A 2xx left out of `success_status` is a link fault that names the status
/// until a send is stored. Readiness stands.
#[tokio::test]
async fn an_unlisted_success_is_a_named_link_fault() {
    use crate::transport::LinkFault;

    let status = Arc::new(std::sync::atomic::AtomicU16::new(202));
    let answers = Arc::clone(&status);
    let server =
        Server::start(move |_| reply(answers.load(std::sync::atomic::Ordering::Relaxed), &[]))
            .await;
    let config = HttpTransportConfig {
        success_status: vec![200],
        ..HttpTransportConfig::sender(&server.url())
    };
    let sender = sender(&config).await;
    // (status, wanted, the fault after it)
    let rows = [
        (
            202,
            Got::Backpressured,
            Some(LinkFault::StatusNotStored(202)),
        ),
        (
            503,
            Got::Backpressured,
            Some(LinkFault::StatusNotStored(202)),
        ),
        (
            204,
            Got::Backpressured,
            Some(LinkFault::StatusNotStored(204)),
        ),
        (401, Got::Hold, Some(LinkFault::Misconfigured)),
        (200, Got::Ok, None),
        (503, Got::Backpressured, None),
    ];
    for (answer, want, fault) in rows {
        status.store(answer, std::sync::atomic::Ordering::Relaxed);
        let result = sender.send("ingest", "{}".into()).await;
        assert_eq!(got(&result), want, "HTTP {answer}: {result:?}");
        assert_eq!(sender.link_fault(), fault, "HTTP {answer}");
        assert!(
            sender.is_healthy(),
            "HTTP {answer}: another send can end it"
        );
    }
}

/// A tunnel the proxy refuses keeps the sender unready whatever another endpoint
/// answers, until that one stores a send.
#[tokio::test]
async fn a_refused_tunnel_outlasts_another_endpoints_answer() {
    use std::sync::atomic::{AtomicU16, Ordering};

    use crate::transport::LinkFault;

    let status = Arc::new(AtomicU16::new(0));
    let answers = Arc::clone(&status);
    // It refuses every tunnel, and answers for the plain endpoint itself.
    let proxy = Server::start(move |request| {
        let is_tunnel = request.line.starts_with("CONNECT ");
        let plain = answers.load(Ordering::Relaxed);
        reply(if is_tunnel { 403 } else { plain }, &[])
    })
    .await;
    let (tunnelled, plain) = ("https://first.example", "http://second.example");
    for (first, second) in [(tunnelled, plain), (plain, tunnelled)] {
        let config = HttpTransportConfig {
            proxy: ProxyConfig::Url(secret(&proxy.url())),
            failover: vec![HttpEndpoint {
                url: second.to_string(),
                auth: None,
            }],
            ..HttpTransportConfig::sender(first)
        };
        let sender = sender(&config).await;
        // A 422 from the plain endpoint ends a send, so with it first the tunnel
        // isn't tried again.
        for (answer, want, fault) in [
            (503, Got::Backpressured, Some(LinkFault::ProxyRefused)),
            (422, Got::Reject, Some(LinkFault::ProxyRefused)),
            (200, Got::Ok, None),
            (503, Got::Backpressured, Some(LinkFault::ProxyRefused)),
        ] {
            status.store(answer, Ordering::Relaxed);
            let result = sender.send("ingest", "{}".into()).await;
            assert_eq!(got(&result), want, "{first}, HTTP {answer}: {result:?}");
            assert_eq!(sender.link_fault(), fault, "{first}, HTTP {answer}");
            assert_eq!(
                sender.is_healthy(),
                fault.is_none(),
                "{first}, HTTP {answer}"
            );
        }
    }
}

/// A refused tunnel is noted when the caller gives up on the next endpoint, and
/// not by a send that ends after another one stored its body.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_tunnel_is_noted_by_how_its_send_ends() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use crate::transport::LinkFault;

    for gives_up in [true, false] {
        let (has_come, goes_on) = (Arc::new(AtomicBool::new(false)), Arc::default());
        let (come, go) = (Arc::clone(&has_come), Arc::<AtomicBool>::clone(&goes_on));
        // A failed assertion lets the stub's thread go too.
        let _go = std::mem::DropGuard::new(Arc::clone(&goes_on), |go| {
            go.store(true, Ordering::Release);
        });
        // It refuses every tunnel, and answers for the plain endpoint itself.
        let proxy = Server::start(move |request| {
            if request.line.starts_with("CONNECT ") {
                return reply(403, &[]);
            }
            if request.body != b"slow" {
                return reply(200, &[]);
            }
            come.store(true, Ordering::Release);
            // The tasks queued on this thread go on elsewhere.
            tokio::task::block_in_place(|| {
                while !go.load(Ordering::Acquire) {
                    std::thread::sleep(Duration::from_millis(2)); // allow-sync-in-async: the stub answers from a plain function
                }
            });
            reply(503, &[])
        })
        .await;
        let config = HttpTransportConfig {
            proxy: ProxyConfig::Url(secret(&proxy.url())),
            failover: vec![HttpEndpoint {
                url: "http://second.example".to_string(),
                auth: None,
            }],
            ..HttpTransportConfig::sender("https://first.example")
        };
        let sender = Arc::new(sender(&config).await);
        let slow = tokio::spawn({
            let sender = Arc::clone(&sender);
            async move { sender.send("ingest", "slow".into()).await }
        });
        while !has_come.load(Ordering::Acquire) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!(sender.link_fault(), None, "{gives_up}: still going");
        let fault = if gives_up {
            slow.abort();
            assert!(slow.await.unwrap_err().is_cancelled());
            Some(LinkFault::ProxyRefused)
        } else {
            assert!(sender.send("ingest", "{}".into()).await.is_ok());
            goes_on.store(true, Ordering::Release);
            let result = slow.await.unwrap();
            assert_eq!(got(&result), Got::Backpressured, "{result:?}");
            None
        };
        goes_on.store(true, Ordering::Release);
        assert_eq!(sender.link_fault(), fault, "gives up {gives_up}");
        assert_eq!(sender.is_healthy(), fault.is_none(), "gives up {gives_up}");
    }
}

/// A TLS failure inside the tunnel ends the proxy's refusal: the proxy opened it.
#[cfg(feature = "transport-otlp")]
#[tokio::test]
async fn a_tls_failure_ends_a_proxys_refusal() {
    use crate::transport::LinkFault;
    use crate::transport::proxy::test_front::opening_proxy;

    let target = Server::status(200).await;
    let (untrusted, _) = tls_front(target.addr, &[b"http/1.1"]).await;
    let (proxy, is_open) = opening_proxy(untrusted).await;
    let sender = sender(&HttpTransportConfig {
        proxy: ProxyConfig::Url(secret(&proxy)),
        ..HttpTransportConfig::sender("https://localhost")
    })
    .await;
    for (opens, want, fault) in [
        (false, Got::Backpressured, LinkFault::ProxyRefused),
        (true, Got::Hold, LinkFault::Misconfigured),
    ] {
        is_open.store(opens, std::sync::atomic::Ordering::Relaxed);
        let result = sender.send("ingest", "{}".into()).await;
        assert_eq!(got(&result), want, "{result:?}");
        assert_eq!(sender.link_fault(), Some(fault), "{result:?}");
    }
}

/// An endpoint that stores nothing is no fault while another stores the body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failover_that_stores_the_body_leaves_no_link_fault() {
    let first = Server::status(202).await;
    let second = Server::start(|_| {
        std::thread::sleep(Duration::from_millis(200)); // allow-sync-in-async: the stub answers from a plain function
        reply(200, &[])
    })
    .await;
    let config = HttpTransportConfig {
        success_status: vec![200],
        failover: vec![HttpEndpoint {
            url: second.url(),
            auth: None,
        }],
        ..HttpTransportConfig::sender(&first.url())
    };
    let sender = Arc::new(sender(&config).await);
    let sending = tokio::spawn({
        let sender = Arc::clone(&sender);
        async move { sender.send("ingest", "{}".into()).await }
    });
    while !sending.is_finished() {
        assert_eq!(sender.link_fault(), None);
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(sending.await.unwrap().is_ok());
    assert_eq!(first.seen().len(), 1);
    assert!(sender.is_healthy());
}

/// A later endpoint's rejection doesn't hide that the first one stores nothing.
#[tokio::test]
async fn a_rejection_keeps_the_fault_before_it() {
    let first = Server::status(202).await;
    let second = Server::status(422).await;
    let config = HttpTransportConfig {
        success_status: vec![200],
        failover: vec![HttpEndpoint {
            url: second.url(),
            auth: None,
        }],
        ..HttpTransportConfig::sender(&first.url())
    };
    let sender = sender(&config).await;
    let result = sender.send("ingest", "{}".into()).await;
    assert_eq!(got(&result), Got::Reject, "{result:?}");
    let fault = crate::transport::LinkFault::StatusNotStored(202);
    assert_eq!(sender.link_fault(), Some(fault));
}

/// An `http://` endpoint is reached from a host with no root certificates.
#[cfg(target_os = "linux")]
#[test]
fn a_plain_endpoint_needs_no_root_store() {
    let nothing = Some("/nonexistent");
    temp_env::with_vars(
        [("SSL_CERT_FILE", nothing), ("SSL_CERT_DIR", nothing)],
        || {
            assert!(reqwest::Client::builder().build().is_err(), "none here");
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let config = HttpTransportConfig::sender("http://127.0.0.1:9");
            let built = runtime.block_on(HttpTransport::new(&config));
            assert!(built.is_ok(), "{:?}", built.err());
        },
    );
}

/// A receiver's path without its `/` is a config error, and `recv_limited` ends
/// at the record that takes the bodies to `max_bytes`.
#[tokio::test]
async fn a_receiver_checks_its_path_and_keeps_to_a_byte_limit() {
    use crate::transport::{RecvLimits, TransportReceiver as _};

    let listening = |recv_path: &str| HttpTransportConfig {
        listen: Some("127.0.0.1:0".to_string()),
        recv_path: recv_path.to_string(),
        ..HttpTransportConfig::default()
    };
    let error = build_error(&listening("ingest")).await;
    assert!(error.contains("recv_path"), "{error}");

    let receiver = sender(&listening("/ingest")).await;
    let url = format!("http://{}", receiver.local_addr().unwrap());
    let client = sender(&HttpTransportConfig::sender(&url)).await;
    for _ in 0..3 {
        assert!(client.send("ingest", "0123456789".into()).await.is_ok());
    }
    let limits = RecvLimits {
        max_records: 10,
        max_bytes: 15,
    };
    for want in [2, 1, 0] {
        let got = receiver.recv_limited(limits).await.unwrap();
        assert_eq!(got.records.len(), want);
    }
}

/// Endpoints are tried in order, from the first on every send, until one
/// stores or rejects the body. A busy one anywhere makes the batch a retry.
#[tokio::test]
async fn failover_tries_each_endpoint_in_order() {
    #[derive(Clone, Copy)]
    enum End {
        Status(u16, Option<&'static str>),
        Down,
    }
    use End::{Down, Status};
    let ok = Status(200, None);
    // (endpoints, wanted, requests each endpoint saw)
    let rows: Vec<(Vec<End>, Got, Vec<usize>)> = vec![
        (vec![ok, ok], Got::Ok, vec![1, 0]),
        (vec![Status(503, None), ok, ok], Got::Ok, vec![1, 1, 0]),
        (vec![Status(401, None), ok], Got::Ok, vec![1, 1]),
        (vec![Down, ok], Got::Ok, vec![0, 1]),
        (vec![Status(400, None), ok], Got::Reject, vec![1, 0]),
        (
            vec![Status(503, Some("5")), Status(429, Some("9"))],
            Got::RetryAfter(Duration::from_secs(9)),
            vec![1, 1],
        ),
        (vec![Down, Down], Got::Backpressured, vec![0, 0]),
        (
            vec![Status(401, None), Down],
            Got::Backpressured,
            vec![1, 0],
        ),
        (
            vec![Status(401, None), Status(404, None)],
            Got::Hold,
            vec![1, 1],
        ),
    ];
    for (ends, want, hits) in rows {
        let mut servers = Vec::new();
        let mut urls = Vec::new();
        for end in &ends {
            match *end {
                Status(code, retry_after) => {
                    let server = Server::start(move |_| match retry_after {
                        Some(value) => reply(code, &[("retry-after", value)]),
                        None => reply(code, &[]),
                    })
                    .await;
                    urls.push(server.url());
                    servers.push(Some(server));
                }
                Down => {
                    urls.push(refused_url());
                    servers.push(None);
                }
            }
        }
        let config = HttpTransportConfig {
            failover: urls[1..]
                .iter()
                .map(|url| HttpEndpoint {
                    url: url.clone(),
                    auth: None,
                })
                .collect(),
            ..HttpTransportConfig::sender(&urls[0])
        };
        let transport = sender(&config).await;
        let result = transport.send("", "{}".into()).await;
        assert_eq!(got(&result), want, "{urls:?}: {result:?}");
        let seen: Vec<usize> = servers
            .iter()
            .map(|s| s.as_ref().map_or_default(|s| s.seen().len()))
            .collect();
        assert_eq!(seen, hits, "{urls:?}");

        // The next send starts at the first endpoint again.
        let _ = transport.send("", "{}".into()).await;
        if let Some(Some(first)) = servers.first() {
            assert_eq!(first.seen().len(), hits[0] * 2, "{urls:?}");
        }
    }

    let orphan = HttpTransportConfig {
        failover: vec![HttpEndpoint {
            url: "http://127.0.0.1:9".into(),
            auth: None,
        }],
        ..HttpTransportConfig::default()
    };
    assert!(build_error(&orphan).await.contains("need an endpoint"));
}

/// A redirect is held, never followed, unless `follow_redirects` is set, and
/// then only within the endpoint's origin and with the body sent again.
#[tokio::test]
async fn redirects_are_refused_unless_followed_within_the_origin() {
    let elsewhere = Server::status(200).await;
    let away = format!("{}/moved", elsewhere.url());
    // (follow, Location is on the same server, status, wanted)
    let rows = [
        (false, true, 307, Got::Hold),
        (true, true, 307, Got::Ok),
        (true, true, 308, Got::Ok),
        (true, true, 301, Got::Hold),
        (true, true, 302, Got::Hold),
        (true, true, 303, Got::Hold),
        (true, false, 307, Got::Hold),
    ];
    for (follow, same_origin, status, want) in rows {
        let away = away.clone();
        let server = Server::start(move |seen| {
            if seen.path() == "/moved" {
                reply(200, &[])
            } else if same_origin {
                reply(status, &[("location", "/moved")])
            } else {
                reply(status, &[("location", &away)])
            }
        })
        .await;
        let config = HttpTransportConfig {
            follow_redirects: follow,
            auth: HttpAuth::Bearer {
                token: secret("tok-redirect"),
            },
            ..HttpTransportConfig::sender(&server.url())
        };
        let sender = sender(&config).await;
        let result = sender.send("ingest", "{}".into()).await;
        let name = format!("follow={follow} same_origin={same_origin} {status}");
        assert_eq!(got(&result), want, "{name}: {result:?}");
        let fault = (want != Got::Ok).then_some(crate::transport::LinkFault::Misconfigured);
        assert_eq!(sender.link_fault(), fault, "{name}");
        let seen = server.seen();
        if want == Got::Ok {
            assert_eq!(seen.len(), 2, "{name}");
            assert_eq!(seen[1].path(), "/moved", "{name}");
            assert_eq!(seen[1].body, b"{}", "{name}: the body is sent again");
        } else {
            assert_eq!(seen.len(), 1, "{name}");
        }
    }
    assert!(
        elsewhere.seen().is_empty(),
        "a redirect to another origin was followed"
    );
}

/// `none` ignores the proxy environment, `system` uses it, and a proxy URL
/// carries its own basic auth.
#[tokio::test]
async fn proxy_none_system_and_url() {
    let proxy = Server::status(200).await;
    let target = Server::status(200).await;
    let proxy_url = proxy.url();
    let with_auth = format!("http://pu:pp-proxy@{}", proxy.addr);
    // The proxy answers for a name it never resolves.
    let remote = format!("http://target.example:{}", target.addr.port());
    // (setting, environment proxy set, target, request reaches the proxy)
    let rows = [
        (ProxyConfig::None, true, target.url(), false),
        (ProxyConfig::System, true, remote, true),
        (ProxyConfig::System, true, target.url(), false),
        (ProxyConfig::System, false, target.url(), false),
        (
            ProxyConfig::Url(secret(&with_auth)),
            false,
            target.url(),
            true,
        ),
    ];
    for (setting, env, to, proxied) in rows {
        let name = format!("{setting:?} env={env} {to}");
        let before = (proxy.seen().len(), target.seen().len());
        let env_proxy = env.then_some(proxy_url.as_str());
        let config = HttpTransportConfig {
            proxy: setting.clone(),
            ..HttpTransportConfig::sender(&to)
        };
        let result = temp_env::async_with_vars(
            [
                ("HTTP_PROXY", env_proxy),
                ("http_proxy", env_proxy),
                ("HTTPS_PROXY", None),
                ("https_proxy", None),
                ("ALL_PROXY", None),
                ("all_proxy", None),
                ("NO_PROXY", None),
                ("no_proxy", None),
            ],
            async { sender(&config).await.send("ingest", "{}".into()).await },
        )
        .await;
        assert_eq!(got(&result), Got::Ok, "{name}");
        let after = (proxy.seen().len(), target.seen().len());
        if proxied {
            assert_eq!(after, (before.0 + 1, before.1), "{name}");
            let request = proxy.seen().pop().unwrap();
            assert_eq!(request.line, format!("POST {to}/ingest HTTP/1.1"), "{name}");
            if matches!(setting, ProxyConfig::Url(_)) {
                // base64 of pu:pp-proxy
                assert_eq!(
                    request.header("proxy-authorization"),
                    Some("Basic cHU6cHAtcHJveHk="),
                    "{name}"
                );
            }
        } else {
            assert_eq!(after, (before.0, before.1 + 1), "{name}");
        }
    }

    let shown = format!("{:?}", ProxyConfig::Url(secret(&with_auth)));
    assert!(!shown.contains("pp-proxy"), "{shown}");
    let bad = HttpTransportConfig {
        proxy: ProxyConfig::Url(secret("not a url pp-bad")),
        ..HttpTransportConfig::sender("http://127.0.0.1:9")
    };
    let error = build_error(&bad).await;
    assert!(
        error.contains("proxy") && !error.contains("pp-bad"),
        "{error}"
    );
}

/// An https endpoint goes through a real Squid's CONNECT tunnel, with the
/// proxy's credentials where it asks for them. The target name resolves only
/// inside Squid, so a request that arrives went through it.
#[cfg(all(feature = "transport-proxy-test-support", unix))]
#[tokio::test]
async fn https_goes_through_a_connect_proxy() {
    let Some(squid) = Squid::shared().await else {
        return;
    };
    let target = Server::status(200).await;
    let (front, ca) = tls_front(target.addr, &[b"http/1.1"]).await;
    let ca_file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(ca_file.path(), &ca).await.unwrap();
    let endpoint = format!("https://{TARGET_HOST}:{}", front.port());
    let rows = [
        ("open", squid.open()),
        ("credentials sent", squid.auth_with(USER, squid.password())),
    ];
    for (name, proxy) in rows {
        let config = HttpTransportConfig {
            proxy: ProxyConfig::Url(secret(&proxy)),
            tls: crate::tls::ClientTlsConfig {
                ca_paths: vec![ca_file.path().to_path_buf()],
                ..crate::tls::ClientTlsConfig::default()
            },
            ..HttpTransportConfig::sender(&endpoint)
        };
        let result = sender(&config).await.send("ingest", "{}".into()).await;
        assert_eq!(got(&result), Got::Ok, "{name}");
    }
    assert_eq!(target.seen().len(), 2, "one request per tunnel");
}

/// A failed TLS handshake is not retried: once no other endpoint takes the
/// body or is worth a retry, the batch is held, naming each endpoint and the
/// rustls error.
#[tokio::test]
async fn a_tls_refusal_holds_the_batch_once_no_endpoint_takes_it() {
    #[derive(Debug, Clone, Copy)]
    enum End {
        Trusted,
        Untrusted,
        Down,
    }
    use End::{Down, Trusted, Untrusted};

    let target = Server::status(200).await;
    let (trusted, ca) = tls_front(target.addr, &[b"http/1.1"]).await;
    let ca_file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(ca_file.path(), &ca).await.unwrap();
    // (endpoints, a pin off the trusted key, wanted, text the answer names)
    let rows: Vec<(Vec<End>, bool, Got, &str)> = vec![
        (
            vec![Untrusted],
            false,
            Got::Hold,
            "does not chain to a trusted CA",
        ),
        (
            vec![Untrusted, Untrusted],
            false,
            Got::Hold,
            "does not chain to a trusted CA",
        ),
        (vec![Untrusted, Trusted], false, Got::Ok, ""),
        (vec![Untrusted, Down], false, Got::Backpressured, ""),
        (
            vec![Trusted],
            true,
            Got::Hold,
            "matches no configured pin_sha256",
        ),
    ];
    for (ends, pinned, want, named) in rows {
        let mut hosts = Vec::new();
        let mut urls = Vec::new();
        for end in &ends {
            let url = match end {
                Trusted => format!("https://localhost:{}", trusted.port()),
                Untrusted => {
                    let (front, _) = tls_front(target.addr, &[b"http/1.1"]).await;
                    format!("https://localhost:{}", front.port())
                }
                Down => refused_url(),
            };
            hosts.push(url.split("//").nth(1).unwrap_or_default().to_string());
            urls.push(url);
        }
        let config = HttpTransportConfig {
            failover: urls[1..]
                .iter()
                .map(|url| HttpEndpoint {
                    url: url.clone(),
                    auth: None,
                })
                .collect(),
            tls: crate::tls::ClientTlsConfig {
                trust: crate::tls::TrustChoice::Bundle,
                ca_paths: vec![ca_file.path().to_path_buf()],
                pin_sha256: if pinned {
                    vec!["00".repeat(32).parse().unwrap()]
                } else {
                    Vec::new()
                },
                ..crate::tls::ClientTlsConfig::default()
            },
            ..HttpTransportConfig::sender(&urls[0])
        };
        let sender = sender(&config).await;
        let result = sender.send("ingest", "{}".into()).await;
        assert_eq!(got(&result), want, "{ends:?}: {result:?}");
        let fault = (want != Got::Ok).then_some(crate::transport::LinkFault::Misconfigured);
        assert_eq!(sender.link_fault(), fault, "{ends:?}");
        if want == Got::Hold {
            let text = format!("{result:?}");
            assert!(text.contains(named), "{ends:?}: {text}");
            for host in &hosts {
                assert!(
                    text.contains(host.as_str()),
                    "{ends:?} names {host}: {text}"
                );
            }
        }
    }
    assert_eq!(
        target.seen().len(),
        1,
        "only the trusted endpoint is reached"
    );
}

/// The `tls` section reaches the handshake: a cnsa2 client against a
/// standard server agrees ML-KEM-1024, where the default standard client would
/// agree X25519MLKEM768.
#[tokio::test]
async fn the_tls_section_reaches_the_handshake() {
    use crate::tls::test_pki::{Agreed, Front, TestCa, server_tls};

    let target = Server::status(200).await;
    let ca = TestCa::new("http handshake ca");
    let (server, _files) =
        server_tls(&ca, crate::crypto::CryptoProfile::Cnsa2, &[b"http/1.1"]).await;
    let front = Front::start(server, target.addr).await;
    let ca_file = tempfile::NamedTempFile::new().unwrap();
    tokio::fs::write(ca_file.path(), ca.pem()).await.unwrap();
    let config = HttpTransportConfig {
        tls: crate::tls::ClientTlsConfig {
            profile: crate::crypto::CryptoProfile::Cnsa2,
            trust: crate::tls::TrustChoice::Bundle,
            ca_paths: vec![ca_file.path().to_path_buf()],
            ..crate::tls::ClientTlsConfig::default()
        },
        ..HttpTransportConfig::sender(&format!("https://localhost:{}", front.addr.port()))
    };
    let result = sender(&config).await.send("ingest", "{}".into()).await;
    assert_eq!(got(&result), Got::Ok, "{result:?}");
    assert_eq!(
        front.agreed(),
        [Agreed::tls13(
            rustls::CipherSuite::TLS13_AES_256_GCM_SHA384,
            rustls::NamedGroup::MLKEM1024
        )]
    );
}

/// A send answers by its deadline, and a hung endpoint gets only its share
/// of it, so the next endpoint still gets a turn.
#[tokio::test]
async fn a_deadline_is_shared_across_the_endpoints() {
    let hung = Server::hang().await;
    let spare = Server::status(200).await;
    let budget = Duration::from_millis(1500);
    // (endpoints, wanted)
    let rows = [
        (vec![hung.url(), spare.url()], Got::Ok),
        (vec![hung.url(), hung.url()], Got::Backpressured),
    ];
    for (urls, want) in rows {
        let config = HttpTransportConfig {
            failover: vec![HttpEndpoint {
                url: urls[1].clone(),
                auth: None,
            }],
            ..HttpTransportConfig::sender(&urls[0])
        };
        let transport = sender(&config).await;
        let started = Instant::now();
        let result = transport
            .send_batch_by(&[record(None, "{}")], started + budget)
            .await;
        let took = started.elapsed();
        assert_eq!(got(&result), want, "{urls:?}");
        assert!(
            took < budget + Duration::from_millis(500),
            "{urls:?}: answered after {took:?}"
        );
    }
}

/// No user name, password, token, key or header value reaches the config's
/// `Debug`, a send error or the logs.
#[cfg(feature = "logger")]
#[tokio::test]
async fn secrets_never_reach_debug_errors_or_logs() {
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Clone, Default)]
    struct Buffer(Arc<Mutex<Vec<u8>>>);
    impl std::io::Write for Buffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let refused = Server::status(401).await;
    let config = HttpTransportConfig {
        failover: vec![HttpEndpoint {
            url: format!("http://fu:pw-failover@{}", refused.addr),
            auth: None,
        }],
        headers: BTreeMap::from([("X-Api-Key".to_string(), secret("key-header"))]),
        proxy: ProxyConfig::None,
        ..HttpTransportConfig::sender(&format!("http://eu:pw-endpoint@{}", refused.addr))
    };
    let secrets = ["pw-failover", "key-header", "pw-endpoint", "pp-proxy"];

    let shown = format!(
        "{config:?} {:?}",
        ProxyConfig::Url(secret("http://pu:pp-proxy@proxy.example:3128"))
    );
    for (i, leaked) in secrets.iter().enumerate() {
        assert!(!shown.contains(leaked), "Debug leaked secret {i}");
    }
    assert!(shown.contains("X-Api-Key") && shown.contains("proxy.example:3128"));

    let logs = Buffer::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::registry().with(
        tracing_subscriber::fmt::layer()
            .with_writer(move || writer.clone())
            .with_ansi(false),
    );
    let result = {
        let _guard = tracing::subscriber::set_default(
            subscriber.with(tracing_subscriber::filter::LevelFilter::TRACE),
        );
        sender(&config).await.send("ingest", "{}".into()).await
    };
    let error = format!("{result:?}");
    assert_eq!(got(&result), Got::Hold, "{error}");
    let logged = String::from_utf8_lossy(&logs.0.lock().unwrap()).into_owned();
    assert!(logged.contains("HTTP sender ready"), "{logged}");
    for (i, leaked) in secrets.iter().enumerate() {
        assert!(!error.contains(leaked), "the error leaked secret {i}");
        assert!(!logged.contains(leaked), "the logs leaked secret {i}");
    }
}

/// A caller dead-letters a lone `Fatal` record, so a host with no memory to
/// compress it answers with a retry.
#[test]
fn a_body_with_no_memory_to_compress_is_sent_again() {
    use std::io::ErrorKind;
    for (kind, retried) in [(ErrorKind::OutOfMemory, true), (ErrorKind::Other, false)] {
        let answer = super::send::uncompressed(&kind.into(), "no body".into());
        assert_eq!(answer.is_backpressured(), retried, "{kind:?}: {answer:?}");
        assert_eq!(answer.is_fatal(), !retried, "{kind:?}: {answer:?}");
    }
}

/// A key goes below the endpoint's path whatever is in it, and the endpoint's
/// query stays where it was.
#[test]
fn a_key_cannot_leave_the_endpoints_path() {
    let cases = [
        ("http://h/in", "", "http://h/in"),
        ("http://h/in/", "", "http://h/in/"),
        ("http://h", "events", "http://h/events"),
        ("http://h/in/", "/events", "http://h/in/events"),
        ("http://h/in//", "events", "http://h/in/events"),
        ("http://h/a%2Fb/", "events", "http://h/a%2Fb/events"),
        ("http://h/in", "eu/west", "http://h/in/eu/west"),
        ("http://h/in?t=1", "events", "http://h/in/events?t=1"),
        (
            "http://h/in",
            "../admin?a=1#b",
            "http://h/in/admin%3Fa=1%23b",
        ),
        ("http://h/in", "a/../../b/.", "http://h/in/a/b"),
        (
            "http://h/in",
            "%2e%2e/admin",
            "http://h/in/%252e%252e/admin",
        ),
        ("http://h/in", ".\t./admin", "http://h/in/admin"),
        ("http://h/in", "..\\admin", "http://h/in/..%5Cadmin"),
        ("http://h/in", "//other/x", "http://h/in/other/x"),
    ];
    for (endpoint, key, want) in cases {
        let endpoint = reqwest::Url::parse(endpoint).unwrap();
        assert_eq!(
            super::send::join(&endpoint, key).as_str(),
            want,
            "{endpoint} {key:?}"
        );
    }
}

/// Every send key reaches the config through the cascade, from YAML and
/// from the environment, which wins.
#[cfg(feature = "config")]
#[test]
fn send_keys_reach_the_config_through_the_cascade() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("settings.yaml"),
        "transport:
  http:
    endpoint: https://a.example/ingest
    failover:
      - url: https://b.example/ingest
        auth: { type: bearer, token: tok-b }
      - url: https://c.example/ingest
    auth: { type: basic, username: u, password: pw-yaml }
    headers: { X-Api-Key: key-yaml }
    user_agent: yaml/1
    framing: { type: json_wrapped, key: events }
    compression: { codec: gzip, level: 9 }
    success_status: [200, 201, 204]
    proxy: http://proxy.example:3128
    follow_redirects: false
    max_retry_after_ms: 1000
",
    )
    .unwrap();
    temp_env::with_vars(
        [
            (
                "HTTPSEND__TRANSPORT__HTTP__COMPRESSION__CODEC",
                Some("zstd"),
            ),
            ("HTTPSEND__TRANSPORT__HTTP__USER_AGENT", Some("env/2")),
            ("HTTPSEND__TRANSPORT__HTTP__PROXY", Some("system")),
            ("HTTPSEND__TRANSPORT__HTTP__FOLLOW_REDIRECTS", Some("true")),
            (
                "HTTPSEND__TRANSPORT__HTTP__MAX_RETRY_AFTER_MS",
                Some("2500"),
            ),
            ("HTTPSEND__TRANSPORT__HTTP__AUTH__TYPE", Some("bearer")),
            ("HTTPSEND__TRANSPORT__HTTP__AUTH__TOKEN", Some("tok-env")),
            ("HTTPSEND__TRANSPORT__HTTP__FRAMING__TYPE", Some("ndjson")),
        ],
        || {
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "HTTPSEND".to_string(),
                config_paths: vec![dir.path().to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap();
        },
    );
    let config = HttpTransportConfig::from_cascade().unwrap();
    assert_eq!(config.endpoint.as_deref(), Some("https://a.example/ingest"));
    assert_eq!(
        config.failover,
        vec![
            HttpEndpoint {
                url: "https://b.example/ingest".into(),
                auth: Some(HttpAuth::Bearer {
                    token: secret("tok-b")
                }),
            },
            HttpEndpoint {
                url: "https://c.example/ingest".into(),
                auth: None,
            },
        ]
    );
    assert_eq!(
        config.auth,
        HttpAuth::Bearer {
            token: secret("tok-env")
        }
    );
    assert_eq!(
        config.headers,
        BTreeMap::from([("X-Api-Key".to_string(), secret("key-yaml"))])
    );
    assert_eq!(config.user_agent.as_deref(), Some("env/2"));
    assert_eq!(
        config.framing,
        FramingConfig {
            framing_type: "ndjson".into(),
            key: "events".into(),
        }
    );
    assert_eq!(
        config.compression,
        crate::compression::Compression::new(crate::compression::Codec::Zstd).with_level(9),
        "codec from env, level from YAML"
    );
    assert_eq!(config.success_status, [200, 201, 204]);
    assert_eq!(config.proxy, ProxyConfig::System);
    assert!(config.follow_redirects);
    assert_eq!(config.max_retry_after_ms, 2500);
}

/// Unset send keys take their defaults: one record per request, any 2xx,
/// no proxy, no redirects, no compression. A codec HTTP does not take fails
/// the build.
#[test]
fn send_keys_default_to_the_conservative_choice() {
    let config: HttpTransportConfig = serde_json::from_str("{}").unwrap();
    assert_eq!(config.framing.framing_type, "single");
    assert_eq!(config.success_status, [] as [u16; 0]);
    assert_eq!(config.proxy, ProxyConfig::None);
    assert!(!config.follow_redirects);
    assert!(config.compression.is_none());
    assert_eq!(config.auth, HttpAuth::None);
    let lz4: HttpTransportConfig =
        serde_json::from_str(r#"{"compression": {"codec": "lz4"}}"#).unwrap();
    assert!(super::HTTP_ACCEPTS.check(lz4.compression).is_err());
    assert_eq!(config.max_retry_after_ms, 60_000);

    let proxy: ProxyConfig = serde_json::from_str("null").unwrap();
    assert_eq!(proxy, ProxyConfig::None);
    let written = serde_json::to_string(&ProxyConfig::Url(secret("http://u:p@h:1"))).unwrap();
    assert!(!written.contains("u:p"), "{written}");
}

/// Outbound filters run before framing: a dropped record is never sent, a
/// dead-lettered one makes the block `FilteredDlq` while the rest is sent,
/// and a block left with no record sends nothing.
#[tokio::test]
async fn outbound_filters_run_before_the_body_is_framed() {
    use crate::transport::filter::{FilterAction, FilterRule};

    let rule = |status: &str, action| FilterRule {
        expression: format!(r#"status == "{status}""#),
        action,
    };
    // (records, wanted, body sent, if any)
    let rows = [
        (
            vec![r#"{"status":"keep"}"#, r#"{"status":"drop"}"#],
            Got::Ok,
            Some("[{\"status\":\"keep\"}]"),
        ),
        (
            vec![r#"{"status":"keep"}"#, r#"{"status":"dlq"}"#],
            Got::Other("FilteredDlq".into()),
            Some("[{\"status\":\"keep\"}]"),
        ),
        (vec![r#"{"status":"drop"}"#], Got::Ok, None),
    ];
    for (payloads, want, body) in rows {
        let server = Server::status(200).await;
        let config = HttpTransportConfig {
            filters_out: vec![
                rule("drop", FilterAction::Drop),
                rule("dlq", FilterAction::Dlq),
            ],
            framing: FramingConfig {
                framing_type: "json_array".into(),
                ..FramingConfig::default()
            },
            ..HttpTransportConfig::sender(&server.url())
        };
        let records: Vec<Record> = payloads.iter().map(|p| record(None, p)).collect();
        let result = sender(&config).await.send_batch(&records).await;
        assert_eq!(got(&result), want, "{payloads:?}");
        let bodies: Vec<String> = server
            .seen()
            .iter()
            .map(|s| String::from_utf8_lossy(&s.body).into_owned())
            .collect();
        assert_eq!(
            bodies,
            body.into_iter().collect::<Vec<&str>>(),
            "{payloads:?}"
        );
    }
}

/// With `stored_count`, only an answer that counts every record is a delivery,
/// and a 413 is the one refusal that ends a record.
#[tokio::test]
async fn only_a_full_count_is_a_delivery() {
    use crate::transport::{LinkFault, StoredCount};

    const STORED: &str = "x-records-stored";
    let unconfirmed = Some(LinkFault::Unconfirmed);
    let accepted = Some(LinkFault::StatusNotStored(202));
    let refused = Some(LinkFault::Refused);
    let misconfigured = Some(LinkFault::Misconfigured);
    let held = Got::Backpressured;
    // (status, counts answered, result without the setting, with it, its fault)
    let rows: [(u16, &'static [&'static str], Got, Got, Option<LinkFault>); 16] = [
        (200, &["2"], Got::Ok, Got::Ok, None),
        (204, &[" 2 "], Got::Ok, Got::Ok, None),
        (202, &["2"], Got::Ok, held.clone(), accepted),
        (200, &[], Got::Ok, held.clone(), unconfirmed),
        (200, &["1"], Got::Ok, held.clone(), unconfirmed),
        (200, &["3"], Got::Ok, held.clone(), unconfirmed),
        (200, &["2", "2"], Got::Ok, held.clone(), unconfirmed),
        (200, &["2, 2"], Got::Ok, held.clone(), unconfirmed),
        (200, &["yes"], Got::Ok, held.clone(), unconfirmed),
        // A count on a refusal confirms nothing.
        (400, &["2"], Got::Reject, held.clone(), refused),
        (422, &[], Got::Reject, held.clone(), refused),
        (413, &["2"], Got::TooLarge, Got::TooLarge, None),
        (401, &[], Got::Hold, held.clone(), misconfigured),
        (404, &[], Got::Hold, held.clone(), misconfigured),
        (500, &["2"], held.clone(), held.clone(), None),
        (503, &[], held.clone(), held.clone(), None),
    ];
    let records = [record(None, "{}"), record(None, "[]")];
    for (status, counts, lax, strict, fault) in rows {
        let headers: Vec<(&str, &str)> = counts.iter().map(|count| (STORED, *count)).collect();
        let answer = reply(status, &headers);
        let server = Server::start(move |_| answer.clone()).await;
        let count = StoredCount::new("x-records-sent", STORED);
        for (stored_count, want) in [(None, lax), (Some(count), strict)] {
            let case = format!("{status} {counts:?} with {stored_count:?}");
            let is_counted = stored_count.is_some();
            let config = HttpTransportConfig {
                stored_count,
                framing: framing("ndjson"),
                ..HttpTransportConfig::sender(&server.url())
            };
            let sender = sender(&config).await;
            let result = sender.send_batch(&records).await;
            assert_eq!(got(&result), want, "{case}: {result:?}");
            if is_counted {
                assert_eq!(sender.link_fault(), fault, "{case}");
            }
            let seen = server.seen();
            let request = seen.last().unwrap();
            let sent = request.header("x-records-sent");
            assert_eq!(sent, is_counted.then_some("2"), "{case}");
            assert!(request.body.ends_with(b"\n"), "{case}: the last line ends");
        }
    }
}

/// A counted sender halves a body its endpoint finds too large, whatever
/// `success_status` lists.
#[tokio::test]
async fn a_counted_413_is_a_refusal_when_listed_as_success() {
    let server = Server::start(|_| reply(413, &[("x-records-stored", "1")])).await;
    let config = HttpTransportConfig {
        stored_count: Some(crate::transport::StoredCount::new(
            "x-records-sent",
            "x-records-stored",
        )),
        success_status: vec![200, 413],
        ..HttpTransportConfig::sender(&server.url())
    };
    let result = sender(&config).await.send_batch(&[record(None, "1")]).await;
    assert_eq!(got(&result), Got::TooLarge, "{result:?}");
}

/// A 202 that `success_status` lists is a delivery once its count is right.
#[tokio::test]
async fn a_listed_202_is_a_delivery_with_a_full_count() {
    use crate::transport::{LinkFault, StoredCount};

    let short = Some(LinkFault::Unconfirmed);
    for (stored, want, fault) in [
        ("2", Got::Ok, None),
        ("1", Got::Backpressured, short),
        ("0", Got::Backpressured, short),
    ] {
        let answer = reply(202, &[("x-records-stored", stored)]);
        let server = Server::start(move |_| answer.clone()).await;
        let config = HttpTransportConfig {
            stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
            success_status: vec![202],
            framing: framing("ndjson"),
            ..HttpTransportConfig::sender(&server.url())
        };
        let sender = sender(&config).await;
        let records = [record(None, "{}"), record(None, "[]")];
        let result = sender.send_batch(&records).await;
        assert_eq!(got(&result), want, "{stored} stored: {result:?}");
        assert_eq!(sender.link_fault(), fault, "{stored} stored");
    }
}

/// An endpoint that doesn't confirm a body leaves it to the next one, and each
/// framing counts what it put in a body.
#[tokio::test]
async fn a_failover_can_confirm_what_the_first_did_not() {
    use crate::transport::StoredCount;

    let echo = |request: &Seen| {
        let sent = request.header("x-records-sent").unwrap().to_string();
        reply(200, &[("x-records-stored", &sent)])
    };
    for (name, bodies) in [
        ("ndjson", &["3"][..]),
        ("json_array", &["3"]),
        ("single", &["1", "1", "1"]),
    ] {
        let (silent, stores) = (Server::status(200).await, Server::start(echo).await);
        let config = HttpTransportConfig {
            stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
            framing: framing(name),
            failover: vec![HttpEndpoint {
                url: stores.url(),
                auth: None,
            }],
            ..HttpTransportConfig::sender(&silent.url())
        };
        let sender = sender(&config).await;
        let records = ["1", "2", "3"].map(|payload| record(None, payload));
        let result = sender.send_batch(&records).await;
        assert_eq!(got(&result), Got::Ok, "{name}: {result:?}");
        assert_eq!(sender.link_fault(), None, "{name}");
        for server in [&silent, &stores] {
            let seen = server.seen();
            let counts = seen.iter().map(|request| request.header("x-records-sent"));
            let counts: Vec<&str> = counts.map(Option::unwrap).collect();
            assert_eq!(counts, bodies, "{name}");
        }
    }
}

/// A token from a file is read again when an endpoint turns it down and once an
/// interval. One that can't be read leaves the last one in use.
#[tokio::test]
async fn a_token_is_read_from_its_file_again() {
    use crate::transport::HeaderFile;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "first\n").await.unwrap();
    let wanted = Arc::new(Mutex::new("Bearer first"));
    let is_wanted = Arc::clone(&wanted);
    let server = Server::start(move |request| {
        let wanted = *is_wanted.lock().unwrap();
        let status = match request.header("authorization") {
            Some(sent) if sent == wanted => 200,
            _ if wanted == "Bearer second" => 403,
            _ => 401,
        };
        reply(status, &[])
    })
    .await;
    let config = |reload_interval_secs| HttpTransportConfig {
        header_files: BTreeMap::from([(
            "Authorization".to_string(),
            HeaderFile {
                path: path.clone(),
                prefix: "Bearer ".to_string(),
            },
        )]),
        reload_interval_secs,
        ..HttpTransportConfig::sender(&server.url())
    };

    let on_refusal = sender(&config(0)).await;
    let send = async || got(&on_refusal.send("", "{}".into()).await);
    assert_eq!(send().await, Got::Ok);
    *wanted.lock().unwrap() = "Bearer second";
    assert_eq!(send().await, Got::Hold, "the file hasn't changed");
    tokio::fs::write(&path, "second").await.unwrap();
    let misconfigured = Some(crate::transport::LinkFault::Misconfigured);
    assert_eq!(on_refusal.link_fault(), misconfigured);
    assert_eq!(send().await, Got::Backpressured, "read for the next send");
    assert_eq!(send().await, Got::Ok);
    assert_eq!(on_refusal.link_fault(), None);
    tokio::fs::remove_file(&path).await.unwrap();
    *wanted.lock().unwrap() = "Bearer third";
    assert_eq!(send().await, Got::Hold, "looked for and not there");
    *wanted.lock().unwrap() = "Bearer second";
    assert_eq!(send().await, Got::Ok, "the last one stays in use");
    assert!(build_error(&config(0)).await.contains("Authorization"));

    tokio::fs::write(&path, "second").await.unwrap();
    let each_second = sender(&config(1)).await;
    tokio::fs::write(&path, "third").await.unwrap();
    *wanted.lock().unwrap() = "Bearer third";
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let result = each_second.send("", "{}".into()).await;
    assert_eq!(got(&result), Got::Ok, "read before the send: {result:?}");
}

/// The app's own reader takes the token out of a file that holds more. One it
/// turns down fails the build, and later leaves the last token in use.
#[tokio::test]
async fn an_app_reads_its_header_files_itself() {
    use crate::transport::HeaderFile;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("credential");
    let wanted = Arc::new(Mutex::new("Bearer a:1"));
    let is_wanted = Arc::clone(&wanted);
    let server = Server::start(move |request| {
        let is_right = request.header("authorization") == Some(*is_wanted.lock().unwrap());
        reply(if is_right { 200 } else { 401 }, &[])
    })
    .await;
    let file = HeaderFile {
        path: path.clone(),
        prefix: "Bearer ".to_string(),
    };
    let config = HttpTransportConfig {
        header_files: BTreeMap::from([("Authorization".to_string(), file)]),
        reload_interval_secs: 0,
        ..HttpTransportConfig::sender(&server.url())
    };
    let is_split_last = Arc::new(AtomicBool::new(false));
    let start = || {
        let is_split_last = Arc::clone(&is_split_last);
        let read = move |path: &std::path::Path| {
            let text = std::fs::read_to_string(path)?; // allow-sync-in-async: a plain function
            let split = if is_split_last.load(Ordering::Relaxed) {
                text.rsplit_once(':')
            } else {
                text.split_once(':')
            };
            let token = split.map(|(_, token)| token.to_string());
            token.ok_or_else(|| std::io::Error::other("it names no credential"))
        };
        HttpTransport::builder(&config).header_reader(read).start()
    };

    tokio::fs::write(&path, "a").await.unwrap();
    let refused = start().await.err().unwrap().to_string();
    assert!(refused.contains("it names no credential"), "{refused}");
    tokio::fs::write(&path, "site:a:1\n").await.unwrap();
    let sender = start().await.unwrap();
    let send = async || got(&sender.send("", "{}".into()).await);
    assert_eq!(send().await, Got::Ok);

    *wanted.lock().unwrap() = "Bearer b:2";
    assert_eq!(send().await, Got::Hold, "the file hasn't changed");
    tokio::fs::write(&path, "b").await.unwrap();
    assert_eq!(send().await, Got::Hold, "the reader turns it down");
    tokio::fs::write(&path, "site:b:2").await.unwrap();
    assert_eq!(send().await, Got::Backpressured, "read for the next send");
    assert_eq!(send().await, Got::Ok);

    // The same file, read as another token.
    *wanted.lock().unwrap() = "Bearer 2";
    is_split_last.store(true, Ordering::Relaxed);
    assert_eq!(send().await, Got::Backpressured, "read for the next send");
    assert_eq!(send().await, Got::Ok);
}

/// Two sends that are turned down with the old token both go again, though only
/// one of them finds the file changed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sends_turned_down_together_all_go_again() {
    use crate::transport::HeaderFile;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "old").await.unwrap();
    // Neither is answered before both are here.
    let both = std::sync::Barrier::new(2);
    let server = Server::start(move |_| {
        tokio::task::block_in_place(|| both.wait());
        reply(401, &[])
    })
    .await;
    let file = HeaderFile {
        path: path.clone(),
        prefix: String::new(),
    };
    let sender = sender(&HttpTransportConfig {
        header_files: BTreeMap::from([("x-token".to_string(), file)]),
        reload_interval_secs: 0,
        ..HttpTransportConfig::sender(&server.url())
    })
    .await;
    tokio::fs::write(&path, "new").await.unwrap();
    let send = || sender.send("", "{}".into());
    let (one, two) = tokio::join!(send(), send());
    assert_eq!(
        (got(&one), got(&two)),
        (Got::Backpressured, Got::Backpressured)
    );
    assert_eq!(sender.link_fault(), None, "a new token is no fault");
}

/// A token file that hangs leaves the next endpoint its share of the time. With
/// no other endpoint the send goes again, since a new token may be on its way, and
/// the fault says so while it hangs.
#[cfg(unix)]
#[tokio::test]
async fn a_slow_token_file_leaves_time_for_the_next_endpoint() {
    let stores = Server::status(200).await;
    let next = HttpEndpoint {
        url: stores.url(),
        auth: None,
    };
    let misconfigured = Some(crate::transport::LinkFault::Misconfigured);
    for (failover, want, fault) in [
        (vec![next], Got::Ok, None),
        (Vec::new(), Got::Backpressured, misconfigured),
    ] {
        let (sent, shown) = send_with_a_slow_token(failover).await;
        assert_eq!((got(&sent), shown), (want, fault), "{sent:?}");
    }
}

#[cfg(unix)]
async fn send_with_a_slow_token(
    failover: Vec<HttpEndpoint>,
) -> (SendResult, Option<crate::transport::LinkFault>) {
    use crate::transport::HeaderFile;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "old").await.unwrap();
    let refuses = Server::status(401).await;
    let file = HeaderFile {
        path: path.clone(),
        prefix: String::new(),
    };
    let sender = sender(&HttpTransportConfig {
        header_files: BTreeMap::from([("x-token".to_string(), file)]),
        reload_interval_secs: 0,
        failover,
        ..HttpTransportConfig::sender(&refuses.url())
    })
    .await;
    // A pipe with nobody writing to it reads as a mount that hangs.
    let pipe = dir.path().join("pipe");
    let mut mkfifo = tokio::process::Command::new("mkfifo");
    assert!(mkfifo.arg(&pipe).status().await.unwrap().success());
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::hard_link(&pipe, &path).await.unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let sent = sender.send_batch_by(&[record(None, "{}")], deadline).await;
    // Ends the read, which the runtime waits for. What reads next finds a file.
    let next = dir.path().join("next");
    tokio::fs::write(&next, "new").await.unwrap();
    tokio::fs::rename(&next, &path).await.unwrap();
    // Opened for both, so it doesn't wait where nothing reads.
    let mut pipe_file = tokio::fs::OpenOptions::new();
    let mut pipe_file = pipe_file.read(true).write(true).open(&pipe).await.unwrap();
    pipe_file.write_all(b"new").await.unwrap();
    pipe_file.flush().await.unwrap();
    (sent, sender.link_fault())
}

/// A header set two ways, or one that would confirm a send by accident, fails
/// the build.
#[tokio::test]
async fn a_header_set_twice_or_counted_fails_the_build() {
    use crate::transport::filter::{FilterAction, FilterRule};
    use crate::transport::{HeaderFile, StoredCount};

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("key");
    tokio::fs::write(&path, "key").await.unwrap();
    let file = |name: &str| {
        let file = HeaderFile {
            path: path.clone(),
            prefix: String::new(),
        };
        BTreeMap::from([(name.to_string(), file)])
    };
    let count = |stored: &str| Some(StoredCount::new("x-sent", stored));
    let base = || HttpTransportConfig::sender("http://127.0.0.1:9");
    let key_in = |header: &str| HttpAuth::ApiKey {
        header: header.to_string(),
        key: secret("k"),
    };
    let rows = [
        (
            "set twice",
            HttpTransportConfig {
                header_files: file("X-Key"),
                headers: BTreeMap::from([("x-key".to_string(), secret("k"))]),
                ..base()
            },
        ),
        (
            "endpoint's credential",
            HttpTransportConfig {
                header_files: file("authorization"),
                auth: HttpAuth::Bearer { token: secret("t") },
                ..base()
            },
        ),
        (
            "endpoint's credential",
            HttpTransportConfig {
                header_files: file("authorization"),
                ..HttpTransportConfig::sender("http://user:password@127.0.0.1:9")
            },
        ),
        (
            "endpoint's credential",
            HttpTransportConfig {
                header_files: file("X-Api-Key"),
                failover: vec![HttpEndpoint {
                    url: "http://127.0.0.1:9".to_string(),
                    auth: Some(key_in("x-api-key")),
                }],
                ..base()
            },
        ),
        (
            "the sender itself",
            HttpTransportConfig {
                header_files: file("Content-Type"),
                ..base()
            },
        ),
        (
            "the sender itself",
            HttpTransportConfig {
                header_files: file("traceparent"),
                ..base()
            },
        ),
        (
            "the sender itself",
            HttpTransportConfig {
                header_files: file("User-Agent"),
                ..base()
            },
        ),
        (
            "a configured header too",
            HttpTransportConfig {
                header_files: file("X-Stored"),
                stored_count: count("x-stored"),
                ..base()
            },
        ),
        (
            "a configured header too",
            HttpTransportConfig {
                auth: key_in("x-stored"),
                stored_count: count("X-Stored"),
                ..base()
            },
        ),
        (
            "two different headers",
            HttpTransportConfig {
                stored_count: count("X-Sent"),
                ..base()
            },
        ),
        (
            "stored_header",
            HttpTransportConfig {
                stored_count: count("Content-Length"),
                ..base()
            },
        ),
        (
            "stored_header",
            HttpTransportConfig {
                stored_count: count("Retry-After"),
                ..base()
            },
        ),
        (
            "sent_header",
            HttpTransportConfig {
                stored_count: Some(StoredCount::new("traceparent", "x-stored")),
                ..base()
            },
        ),
        (
            "drop filter",
            HttpTransportConfig {
                stored_count: count("x-stored"),
                filters_out: vec![FilterRule {
                    expression: "true".to_string(),
                    action: FilterAction::Drop,
                }],
                ..base()
            },
        ),
    ];
    for (want, config) in rows {
        let error = build_error(&config).await;
        assert!(
            error.contains(want) && error.contains("HTTP"),
            "{want}: {error}"
        );
        assert!(!error.contains("password"), "{error}");
    }
}

/// A sender and a receiver with one `stored_count`: an armed receiver confirms
/// its records once they are released, and one that isn't armed, or fails them,
/// confirms none.
#[tokio::test]
async fn a_receiver_confirms_what_its_records_came_to() {
    use crate::transport::finalizer::DeliveryStatus;
    use crate::transport::traits::TransportReceiver as _;
    use crate::transport::{AcknowledgementsConfig, LinkFault, SinkConfirmation, StoredCount};

    let uncounted = sender(&HttpTransportConfig::sender("http://127.0.0.1:9")).await;
    assert_eq!(uncounted.confirms_delivery(), SinkConfirmation::None);
    let count = || Some(StoredCount::new("x-records-sent", "x-records-stored"));
    let in_a_second = Got::RetryAfter(Duration::from_secs(1));
    let unconfirmed = Some(LinkFault::Unconfirmed);
    for (armed, status, want, fault) in [
        (true, DeliveryStatus::Delivered, Got::Ok, None),
        (true, DeliveryStatus::Rejected, Got::Ok, None),
        (true, DeliveryStatus::Errored, in_a_second, None),
        (
            false,
            DeliveryStatus::Delivered,
            Got::Backpressured,
            unconfirmed,
        ),
    ] {
        let listening = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            stored_count: count(),
            framing: framing("ndjson"),
            recv_timeout_ms: 10_000,
            ..HttpTransportConfig::default()
        };
        let refused = build_error(&listening).await;
        assert!(
            refused.contains("needs acknowledgements.enabled"),
            "{refused}"
        );
        let receiver = HttpTransport::builder(&listening)
            .acknowledgements(AcknowledgementsConfig::new(true))
            .armed(armed)
            .start()
            .await
            .unwrap()
            // It would answer with no count.
            .with_acknowledgements(AcknowledgementsConfig::new(false));
        let url = format!("http://{}/ingest", receiver.local_addr().unwrap());
        let sending = HttpTransportConfig {
            stored_count: count(),
            framing: framing("ndjson"),
            ..HttpTransportConfig::sender(&url)
        };
        let sender = sender(&sending).await;
        assert_eq!(sender.confirms_delivery(), SinkConfirmation::Remote);
        let records = ["1", "2", "3"].map(|payload| record(None, payload));
        let receiving = async {
            let batch = receiver.recv(10).await.unwrap();
            let released = receiver.release(&batch.commit_tokens, status).await;
            released.unwrap();
            batch.records.len()
        };
        let (result, taken) = tokio::join!(sender.send_batch(&records), receiving);
        assert_eq!(taken, 3);
        let case = format!("armed {armed}, {status:?}");
        assert_eq!(got(&result), want, "{case}: {result:?}");
        assert_eq!(sender.link_fault(), fault, "{case}");
    }
}

/// A body that doesn't read as the records it was sent as is stored nowhere, or
/// its sender would never have the count it waits for.
#[tokio::test]
async fn a_body_that_reads_as_other_records_is_refused() {
    use crate::transport::traits::TransportReceiver as _;
    use crate::transport::{AcknowledgementsConfig, StoredCount};

    // (the receiver's framing, the count sent, the body, its status and count)
    for (name, sent, body, status, stored) in [
        ("ndjson", "2", "hello\n{\"a\":1}\n", 413, None),
        ("ndjson", "3", "1\n\n2\n", 413, None),
        // `1` with `2` in one record, and an empty record after it.
        ("ndjson", "2", "1\n2\n \n", 413, None),
        // An empty record by itself.
        ("ndjson", "1", "\n", 413, None),
        ("ndjson", "1", "\u{feff} \n\n", 413, None),
        ("ndjson", "0", "\n", 200, Some("0")),
        ("ndjson", "0", "1\n\n", 413, None),
        ("ndjson", "two", "1\n2\n", 400, None),
        ("ndjson", "\u{e9}", "1\n", 400, None),
        ("ndjson", "1, 1", "1\n", 400, None),
        // An empty record by itself, which its sender can set aside.
        ("single", "1", "", 413, None),
        ("single", "0", "", 400, None),
        ("single", "2", "1\n2\n", 413, None),
    ] {
        let config = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
            framing: framing(name),
            recv_timeout_ms: 20,
            ..HttpTransportConfig::default()
        };
        let receiver = HttpTransport::builder(&config)
            .acknowledgements(AcknowledgementsConfig::new(true))
            .armed(true)
            .start()
            .await
            .unwrap();
        let url = format!("http://{}/ingest", receiver.local_addr().unwrap());
        let mut request = reqwest::Client::new().post(&url).body(body);
        for sent in sent.split(", ") {
            request = request.header("x-records-sent", sent.as_bytes());
        }
        let answer = request.send().await.unwrap();
        let got = answer.headers().get("x-records-stored");
        let got = got.map(|count| count.to_str().unwrap());
        assert_eq!(
            (answer.status().as_u16(), got),
            (status, stored),
            "{name} {body}"
        );
        let queued = receiver.recv(10).await.unwrap().records;
        assert!(queued.is_empty(), "{name} {body}: {queued:?}");
    }
}

/// A counted receiver takes the framings that bring each record back as it was
/// sent. `lf` reads `a\nb` and an empty record as `a` and `b`, two for two.
#[tokio::test]
async fn a_counted_receiver_takes_framings_that_keep_a_record_whole() {
    use crate::transport::{AcknowledgementsConfig, StoredCount};

    let names = crate::framing::BUILT_IN.iter().copied();
    for name in names.chain([crate::transport::http::JSON_FRAMING]) {
        let config = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
            framing: framing(name),
            ..HttpTransportConfig::default()
        };
        let built = HttpTransport::builder(&config)
            .acknowledgements(AcknowledgementsConfig::new(true))
            .armed(true)
            .start()
            .await;
        let refused = built.err().map(|e| e.to_string());
        if ["single", "ndjson"].contains(&name) {
            assert_eq!(refused, None, "{name}");
        } else {
            let refused = refused.unwrap_or_else(|| panic!("{name} is taken"));
            assert!(refused.contains("`single` or `ndjson`"), "{refused}");
        }
    }
}

/// Only a request that sent a count and was stored is answered with one. One
/// record is stored whole, line breaks and all.
#[tokio::test]
async fn a_count_answers_a_stored_request_that_sent_one() {
    use crate::transport::finalizer::DeliveryStatus;
    use crate::transport::traits::TransportReceiver as _;
    use crate::transport::{AcknowledgementsConfig, StoredCount};

    let config = HttpTransportConfig {
        listen: Some("127.0.0.1:0".to_string()),
        stored_count: Some(StoredCount::new("x-records-sent", "x-records-stored")),
        framing: framing("ndjson"),
        recv_timeout_ms: 10_000,
        ..HttpTransportConfig::default()
    };
    let receiver = HttpTransport::builder(&config)
        .acknowledgements(AcknowledgementsConfig::new(true))
        .armed(true)
        .start()
        .await
        .unwrap();
    let url = format!("http://{}/ingest", receiver.local_addr().unwrap());
    for (sent, body, status, want) in [
        (true, "{}", DeliveryStatus::Delivered, Some("1")),
        (true, "1\n2\n", DeliveryStatus::Delivered, Some("1")),
        (true, "1\n\n", DeliveryStatus::Delivered, Some("1")),
        (true, "{}", DeliveryStatus::Errored, None),
        (false, "{}", DeliveryStatus::Delivered, None),
    ] {
        let mut request = reqwest::Client::new().post(&url).body(body);
        if sent {
            request = request.header("x-records-sent", "1");
        }
        let receiving = async {
            let batch = receiver.recv(10).await.unwrap();
            let payloads: Vec<_> = batch.records.iter().map(|r| &r.payload[..]).collect();
            assert_eq!(payloads, [body.as_bytes()]);
            let released = receiver.release(&batch.commit_tokens, status).await;
            released.unwrap();
        };
        let (answer, ()) = tokio::join!(request.send(), receiving);
        let answer = answer.unwrap();
        let stored = answer.headers().get("x-records-stored");
        let stored = stored.map(|count| count.to_str().unwrap());
        assert_eq!(stored, want, "sent {sent}, {status:?}");
    }
}
