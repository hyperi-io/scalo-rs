// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/delivery_tests.rs
// Purpose:   When an OTLP export counts as delivered, splits, and takes new credentials
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use prost::Message as _;
use tonic::Code;

use super::{
    HeaderFile, OtlpConfig, OtlpProtocol, OtlpTransport, StoredCount, TooBig, grpc_failure,
};
use crate::compression::Codec;
use crate::tls::test_pki::TestCa;
use crate::tls::{ClientTlsConfig, TrustChoice};
use crate::transport::credential_files::{Check, Files};
use crate::transport::filter::{FilterAction, FilterRule};
use crate::transport::{
    ConnectResolver, LinkFault, PayloadFormat, ProxyConfig, Record, RecordMeta, SendResult,
    TransportBase, TransportSender,
};

const SENT: &str = "x-sent";
const STORED: &str = "x-stored";
const PROTOCOLS: [OtlpProtocol; 2] = [OtlpProtocol::Grpc, OtlpProtocol::Http];

/// What the stub collector answers one request with.
#[derive(Debug, Clone, Copy)]
enum Reply {
    /// Success, with the count of records the request says it has as the count
    /// stored.
    Stored,
    /// Success with this in the stored header, whatever was sent.
    Fixed(&'static str),
    /// Success with no stored header.
    Plain,
    /// The right count with this status and a wait, as a gateway answers. HTTP
    /// alone.
    Gateway(u16),
    /// OTLP's partial success, with one record turned down.
    Partial,
    /// The right count over that partial success.
    Contradicted,
    /// The right count, over a body that is no OTLP response. HTTP alone.
    Garbled,
    /// The HTTP status or the gRPC code, by protocol.
    Fail(u16, Code, &'static str),
}

const TOO_BIG: Reply = Reply::Fail(413, Code::OutOfRange, "message length too large: 9 bytes");
const BAD: Reply = Reply::Fail(400, Code::InvalidArgument, "a bad record");
const DENIED: Reply = Reply::Fail(401, Code::Unauthenticated, "who are you");

type Rule = Arc<dyn Fn(&[String], Option<&str>) -> Reply + Send + Sync>;

/// A collector on localhost that answers by a rule on the bodies and the
/// `authorization` header, and keeps the bodies of each request it took.
#[derive(Clone)]
struct Stub {
    rule: Rule,
    taken: Arc<Mutex<Vec<Vec<String>>>>,
    refused: Arc<Mutex<usize>>,
}

impl Stub {
    fn new(rule: impl Fn(&[String], Option<&str>) -> Reply + Send + Sync + 'static) -> Self {
        Self {
            rule: Arc::new(rule),
            taken: Arc::default(),
            refused: Arc::default(),
        }
    }

    fn answer(&self, request: &ExportLogsServiceRequest, authorization: Option<&str>) -> Reply {
        let bodies: Vec<String> = request
            .resource_logs
            .iter()
            .flat_map(|r| &r.scope_logs)
            .flat_map(|s| &s.log_records)
            .map(
                |log| match log.body.as_ref().and_then(|b| b.value.as_ref()) {
                    Some(Value::StringValue(text)) => text.clone(),
                    other => format!("{other:?}"),
                },
            )
            .collect();
        let reply = (self.rule)(&bodies, authorization);
        if let Reply::Fail(..) = reply {
            *self.refused.lock().unwrap() += 1;
        } else {
            self.taken.lock().unwrap().push(bodies);
        }
        reply
    }

    /// Every body taken, in the order they came.
    fn bodies(&self) -> Vec<String> {
        self.taken.lock().unwrap().concat()
    }

    /// How many requests were refused since the last call.
    fn refusals(&self) -> usize {
        std::mem::take(&mut *self.refused.lock().unwrap())
    }

    async fn serve(&self, protocol: OtlpProtocol) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        match protocol {
            OtlpProtocol::Grpc => {
                let incoming = tonic::transport::server::TcpIncoming::from(listener);
                tokio::spawn(
                    tonic::transport::Server::builder()
                        .add_service(LogsServiceServer::new(self.clone()))
                        .serve_with_incoming(incoming),
                );
            }
            OtlpProtocol::Http => {
                let stub = self.clone();
                let logs = move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                    std::future::ready(stub.http(&headers, &body))
                };
                let app = axum::Router::new().route("/v1/logs", axum::routing::post(logs));
                tokio::spawn(async move { axum::serve(listener, app).await });
            }
        }
        addr
    }

    fn http(&self, headers: &axum::http::HeaderMap, body: &[u8]) -> axum::response::Response {
        use axum::http::StatusCode;
        use axum::response::IntoResponse as _;

        let authorization = headers.get("authorization").and_then(|v| v.to_str().ok());
        let request = ExportLogsServiceRequest::decode(body).unwrap();
        match self.answer(&request, authorization) {
            Reply::Stored => ([(STORED, sent(headers))], Vec::new()).into_response(),
            Reply::Fixed(count) => ([(STORED, count)], Vec::new()).into_response(),
            Reply::Plain => StatusCode::OK.into_response(),
            Reply::Gateway(status) => {
                let status = StatusCode::from_u16(status).unwrap();
                let headers = [(STORED, sent(headers)), ("retry-after", "7".into())];
                (status, headers).into_response()
            }
            Reply::Partial => partial().encode_to_vec().into_response(),
            Reply::Contradicted => {
                let body = partial().encode_to_vec();
                ([(STORED, sent(headers))], body).into_response()
            }
            Reply::Garbled => {
                let headers = [(STORED, sent(headers)), ("retry-after", "7".into())];
                (headers, vec![0xff_u8; 4]).into_response()
            }
            Reply::Fail(status, _, text) => {
                (StatusCode::from_u16(status).unwrap(), text).into_response()
            }
        }
    }
}

/// The record count a request says it has, empty when it says none.
fn sent(headers: &axum::http::HeaderMap) -> String {
    let count = headers.get(SENT).and_then(|v| v.to_str().ok());
    count.unwrap_or_default().to_string()
}

fn partial() -> ExportLogsServiceResponse {
    ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 1,
            error_message: "one is bad".to_string(),
        }),
    }
}

fn counted() -> StoredCount {
    StoredCount::new(SENT, STORED)
}

#[tonic::async_trait]
impl LogsService for Stub {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        let authorization = request
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        let mut response = tonic::Response::new(ExportLogsServiceResponse::default());
        let reply = self.answer(request.get_ref(), authorization);
        if let Reply::Partial | Reply::Contradicted = reply {
            *response.get_mut() = partial();
        }
        match reply {
            Reply::Stored | Reply::Contradicted | Reply::Garbled | Reply::Gateway(_) => {
                let count = sent(request.metadata().as_ref());
                let metadata = response.metadata_mut();
                metadata.insert(STORED, count.parse().unwrap());
            }
            Reply::Fixed(count) => {
                let metadata = response.metadata_mut();
                metadata.insert(STORED, count.parse().unwrap());
            }
            Reply::Plain | Reply::Partial => {}
            Reply::Fail(_, code, text) => return Err(tonic::Status::new(code, text)),
        }
        Ok(response)
    }
}

fn config(protocol: OtlpProtocol, addr: SocketAddr) -> OtlpConfig {
    OtlpConfig {
        endpoint: format!("http://{addr}"),
        protocol,
        ..OtlpConfig::default()
    }
}

fn records(payloads: &[&str]) -> Vec<Record> {
    payloads
        .iter()
        .map(|payload| Record {
            payload: bytes::Bytes::copy_from_slice(payload.as_bytes()),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        })
        .collect()
}

/// Each result as its `Debug` text up to the first detail.
fn kinds(results: &[SendResult]) -> Vec<String> {
    results
        .iter()
        .map(|r| {
            let text = format!("{r:?}");
            text.split(['{', '"']).next().unwrap().trim().to_string()
        })
        .collect()
}

/// With `stored_count`, only an answer that counts every record is a delivery,
/// and a size is the one refusal that ends a record. Without it, the OTLP
/// specification's list stands.
#[tokio::test]
async fn only_a_full_count_is_a_delivery() {
    const UNKNOWN: Reply = Reply::Fail(500, Code::Unknown, "a proxy broke");
    const HELD: &str = "Backpressured";
    let unconfirmed = Some(LinkFault::Unconfirmed);
    let refused = Some(LinkFault::Refused);
    let rows = [
        // reply, result without the setting, then with it and the link fault
        (Reply::Stored, "Ok", "Ok", None),
        (Reply::Plain, "Ok", HELD, unconfirmed),
        (Reply::Fixed("1"), "Ok", HELD, unconfirmed),
        (Reply::Fixed("3"), "Ok", HELD, unconfirmed),
        (Reply::Fixed("2, 2"), "Ok", HELD, unconfirmed),
        (Reply::Fixed("true"), "Ok", HELD, unconfirmed),
        (Reply::Partial, "Reject(Send(", HELD, unconfirmed),
        (Reply::Contradicted, "Reject(Send(", HELD, refused),
        (UNKNOWN, "Reject(Send(", HELD, refused),
        (BAD, "Reject(Send(", HELD, refused),
        (
            TOO_BIG,
            "Reject(MessageTooLarge",
            "Reject(MessageTooLarge",
            None,
        ),
        (
            DENIED,
            "Fatal(Config(",
            HELD,
            Some(LinkFault::Misconfigured),
        ),
    ];
    let not_stored = |status| Some(LinkFault::StatusNotStored(status));
    let over_http = [
        (Reply::Garbled, "Ok", "RetryAfter(7s)", unconfirmed),
        (Reply::Gateway(202), "Ok", "RetryAfter(7s)", not_stored(202)),
        (Reply::Gateway(204), "Ok", "RetryAfter(7s)", not_stored(204)),
    ];
    for protocol in PROTOCOLS {
        let http_only = (protocol == OtlpProtocol::Http).then_some(over_http);
        let http_only = http_only.into_iter().flatten();
        for (reply, lax, strict, fault) in rows.into_iter().chain(http_only) {
            let stub = Stub::new(move |_, _| reply);
            let mut config = config(protocol, stub.serve(protocol).await);
            for (count, want, fault) in [(None, lax, None), (Some(counted()), strict, fault)] {
                config.stored_count = count;
                let sender = OtlpTransport::new(&config).unwrap();
                let got = sender.send_batch(&records(&["{}", "[]"])).await;
                let case = format!("{protocol:?} {reply:?} {:?}", config.stored_count);
                assert_eq!(kinds(&[got]), [want], "{case}");
                assert_eq!(sender.link_fault(), fault, "{case}");
                assert!(sender.is_healthy(), "{case}: another send can end it");
            }
        }
    }
}

/// A link fault lasts until a block is confirmed, and each half of a
/// block that was too big is counted by itself.
#[tokio::test]
async fn a_link_fault_lasts_until_a_block_is_confirmed() {
    for protocol in PROTOCOLS {
        let stores = Arc::new(AtomicBool::new(false));
        let is_storing = Arc::clone(&stores);
        let stub = Stub::new(move |bodies, _| {
            if !is_storing.load(Ordering::Relaxed) {
                Reply::Plain
            } else if bodies.len() > 2 {
                TOO_BIG
            } else {
                Reply::Stored
            }
        });
        let mut config = config(protocol, stub.serve(protocol).await);
        config.stored_count = Some(counted());
        let sender = OtlpTransport::new(&config).unwrap();
        assert_eq!(sender.link_fault(), None, "{protocol:?}: before a send");

        let block = records(&["a", "b", "c", "d", "e"]);
        let held = sender.send_batch(&block).await;
        assert!(matches!(held, SendResult::Backpressured), "{held:?}");
        assert_eq!(sender.link_fault(), Some(LinkFault::Unconfirmed));

        stores.store(true, Ordering::Relaxed);
        assert!(sender.send_batch(&block).await.is_ok());
        assert_eq!(sender.link_fault(), None, "{protocol:?}: confirmed again");
    }
}

/// A collector that takes logs alone is a fault with metrics, which logs neither
/// end nor share.
#[tokio::test]
async fn logs_and_metrics_have_a_link_fault_each() {
    for protocol in PROTOCOLS {
        let stub = Stub::new(|_, _| Reply::Stored);
        let mut config = config(protocol, stub.serve(protocol).await);
        config.stored_count = Some(counted());
        let sender = OtlpTransport::new(&config).unwrap();
        let held = sender.export_metrics(ExportMetricsServiceRequest::default());
        assert_eq!(kinds(&[held.await]), ["Backpressured"], "{protocol:?}");
        for _ in 0..2 {
            let fault = Some(LinkFault::Misconfigured);
            assert_eq!(sender.link_fault(), fault, "{protocol:?}");
            assert!(sender.send_batch(&records(&["{}"])).await.is_ok());
        }
    }
}

/// The words of a refusal, with a wait or without, as the result for a record.
#[test]
fn a_size_is_told_from_a_wait() {
    use tonic_types::{ErrorDetails, StatusExt as _};

    let max = Duration::from_secs(60);
    let wait = Some(Duration::from_secs(7));
    let by_proxy = "grpc-status header missing, mapped from HTTP status code 413";
    let by_body = "while receiving response with status: 413 Payload Too Large";
    let page = |status| {
        format!(
            "protocol error: received message with invalid compression flag: 60 (valid flags are 0 and 1) while receiving response with status: {status}"
        )
    };
    let (down, denied, odd, fine) = (
        page("503 Service Unavailable"),
        page("401 Unauthorized"),
        page("400 Bad Request"),
        page("200 OK"),
    );
    for (code, message, retry, want) in [
        (
            Code::ResourceExhausted,
            "message too large",
            wait,
            "RetryAfter(7s)",
        ),
        (
            Code::ResourceExhausted,
            "message too large",
            None,
            "Reject(MessageTooLarge",
        ),
        (
            Code::ResourceExhausted,
            "Error decompressing: size limit, of 9 bytes, exceeded while decompressing message",
            None,
            "Reject(MessageTooLarge",
        ),
        (Code::ResourceExhausted, "over quota", None, "Reject(Send("),
        (Code::Unknown, by_proxy, None, "Reject(MessageTooLarge"),
        (Code::Internal, by_body, None, "Reject(MessageTooLarge"),
        (Code::Internal, &down, None, "Backpressured"),
        (Code::Internal, &denied, None, "Fatal(Config("),
        (Code::Internal, &odd, None, "Reject(Send("),
        (Code::Internal, &fine, None, "Reject(Send("),
        (
            Code::ResourceExhausted,
            "queue size limit reached",
            None,
            "Reject(Send(",
        ),
        (Code::Unknown, "a panic", None, "Reject(Send("),
        (Code::Unknown, "over a size limit", None, "Reject(Send("),
    ] {
        let details = ErrorDetails::with_retry_info(retry);
        let status = tonic::Status::with_error_details(code, message, details);
        let got = grpc_failure(&status, max, None, 9);
        assert_eq!(kinds(&[got]), [want], "{code:?} {message}");
    }
}

/// A block over the collector's size limit goes in halves, each record once
/// and in order, and the next block is halved without asking.
#[tokio::test]
async fn a_block_too_big_is_halved_and_the_next_one_unasked() {
    let sent = ["a", "b", "c", "d", "e", "f", "g"];
    for protocol in PROTOCOLS {
        let stub = Stub::new(|bodies, _| {
            if bodies.len() > 2 {
                TOO_BIG
            } else {
                Reply::Plain
            }
        });
        let sender = OtlpTransport::new(&config(protocol, stub.serve(protocol).await)).unwrap();

        assert!(sender.send_batch(&records(&sent)).await.is_ok());
        assert_eq!(stub.bodies(), sent, "{protocol:?}");
        assert!(stub.refusals() > 0, "{protocol:?}: the limit was met");

        assert!(sender.send_batch(&records(&sent)).await.is_ok());
        assert_eq!(stub.bodies(), [sent, sent].concat(), "{protocol:?}");
        assert_eq!(stub.refusals(), 0, "{protocol:?}: halved unasked");
    }
}

/// Each half has `timeout_ms` of its own, so a block whose records take longer
/// than that together still gets through.
#[tokio::test]
async fn halves_have_the_timeout_each() {
    let sent = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for protocol in PROTOCOLS {
        let stub = Stub::new(|bodies, _| {
            if bodies.len() > 1 {
                return TOO_BIG;
            }
            std::thread::sleep(Duration::from_millis(300)); // allow-sync-in-async: the stub answers from a plain function
            Reply::Plain
        });
        let mut config = config(protocol, stub.serve(protocol).await);
        config.timeout_ms = 2000;
        let sender = OtlpTransport::new(&config).unwrap();
        let got = sender.send_batch(&records(&sent)).await;
        assert!(got.is_ok(), "{protocol:?}: {got:?}");
        assert_eq!(stub.bodies(), sent, "{protocol:?}");
    }
}

/// A size counts headers and not the key, which isn't sent, so a block refused
/// for its headers doesn't halve every later one with none.
#[tokio::test]
async fn headers_count_in_a_size() {
    for protocol in PROTOCOLS {
        let stub = Stub::new(|bodies, _| {
            if bodies.concat().contains("big") && bodies.len() > 1 {
                TOO_BIG
            } else {
                Reply::Plain
            }
        });
        let sender = OtlpTransport::new(&config(protocol, stub.serve(protocol).await)).unwrap();
        let mut big = records(&["big", "big"]);
        for record in &mut big {
            record.headers = vec![("x".into(), vec![b'x'; 1000].into())];
        }
        assert!(sender.send_batch(&big).await.is_ok());
        let mut small = records(&["small"; 8]);
        for record in &mut small {
            record.key = Some("k".repeat(1000).into());
        }
        assert!(sender.send_batch(&small).await.is_ok());
        let requests = stub.taken.lock().unwrap().len();
        assert_eq!(requests, 3, "{protocol:?}: the small ones went together");
    }
}

/// The smallest refused size counts, and is forgotten so that a raised limit is
/// found.
#[tokio::test(start_paused = true)]
async fn a_refused_size_is_kept_for_ten_minutes() {
    let too_big = TooBig::default();
    assert!(!too_big.covers(usize::MAX));
    too_big.note(100);
    tokio::time::advance(TooBig::KEPT / 2).await;
    too_big.note(50);
    too_big.note(80);
    assert!(too_big.covers(50));
    assert!(!too_big.covers(49));
    tokio::time::advance(TooBig::KEPT / 2).await;
    assert!(!too_big.covers(usize::MAX));
}

/// `send_batch_each` finds the record a refusal is for, by size or by content,
/// and a failure that can clear stops the block there.
#[tokio::test]
async fn each_record_gets_its_own_answer() {
    let sent = ["a", "b", "bad", "c", "d"];
    // how a request holding "bad" is answered, then each record's result
    let rows: [(Reply, [&str; 5]); 4] = [
        // It took the others, so none may be sent again.
        (Reply::Partial, ["Reject(Send("; 5]),
        (BAD, ["Ok", "Ok", "Reject(Send(", "Ok", "Ok"]),
        (TOO_BIG, ["Ok", "Ok", "Reject(MessageTooLarge", "Ok", "Ok"]),
        (
            Reply::Fail(503, Code::Unavailable, "busy"),
            ["Backpressured"; 5],
        ),
    ];
    for protocol in PROTOCOLS {
        for (reply, want) in rows {
            let stub = Stub::new(move |bodies, _| {
                if bodies.iter().any(|b| b == "bad") {
                    reply
                } else {
                    Reply::Plain
                }
            });
            let sender = OtlpTransport::new(&config(protocol, stub.serve(protocol).await)).unwrap();
            let got = sender.send_batch_each(&records(&sent)).await;
            assert_eq!(kinds(&got), want, "{protocol:?} {reply:?}");
            if matches!(reply, Reply::Partial) {
                assert_eq!(stub.taken.lock().unwrap().len(), 1, "{protocol:?}");
            }
        }
    }
}

/// A failure that can clear is the answer for a filtered record after it too,
/// so a caller that sends the rest again sends them in order.
#[tokio::test]
async fn a_failure_that_can_clear_covers_the_filtered_records_after_it() {
    let block = records(&[r#"{"a":1}"#, r#"{"poison":1}"#]);
    for protocol in PROTOCOLS {
        for (reply, want) in [
            (Reply::Plain, ["Ok", "FilteredDlq"]),
            (
                Reply::Fail(503, Code::Unavailable, "busy"),
                ["Backpressured"; 2],
            ),
        ] {
            let stub = Stub::new(move |_, _| reply);
            let config = OtlpConfig {
                filters_out: vec![FilterRule {
                    expression: "has(poison)".to_string(),
                    action: FilterAction::Dlq,
                }],
                ..config(protocol, stub.serve(protocol).await)
            };
            let got = OtlpTransport::new(&config).unwrap();
            let got = got.send_batch_each(&block).await;
            assert_eq!(kinds(&got), want, "{protocol:?} {reply:?}");
        }
    }
}

/// An `http://` collector is reached from a host with no root certificates.
#[cfg(target_os = "linux")]
#[test]
fn a_plain_endpoint_needs_no_root_store() {
    let nothing = Some("/nonexistent");
    temp_env::with_vars(
        [("SSL_CERT_FILE", nothing), ("SSL_CERT_DIR", nothing)],
        || {
            assert!(reqwest::Client::builder().build().is_err(), "none here");
            let addr = "127.0.0.1:4318".parse().unwrap();
            let built = OtlpTransport::new(&config(OtlpProtocol::Http, addr));
            assert!(built.is_ok(), "{:?}", built.err());
        },
    );
}

/// A token file is read again when the collector turns the old token down: that
/// send is held, and the next goes out on the new one.
#[tokio::test]
async fn a_rotated_token_file_is_picked_up() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    for protocol in PROTOCOLS {
        tokio::fs::write(&path, "old\n").await.unwrap();
        let stub = Stub::new(|_, authorization| match authorization {
            Some("Bearer new") => Reply::Plain,
            _ => DENIED,
        });
        let config = OtlpConfig {
            header_files: [(
                "authorization".to_string(),
                HeaderFile {
                    path: path.clone(),
                    prefix: "Bearer ".to_string(),
                },
            )]
            .into(),
            reload_interval_secs: 0,
            ..config(protocol, stub.serve(protocol).await)
        };
        let sender = OtlpTransport::new(&config).unwrap();
        let block = records(&["{}"]);
        let refused = sender.send_batch(&block).await;
        let text = format!("{refused:?}");
        assert!(!text.contains("who are you"), "it may be the token: {text}");
        assert_eq!(
            kinds(&[refused]),
            ["Fatal(Config("],
            "{protocol:?}: an unchanged file leaves the refusal"
        );

        tokio::fs::write(&path, "new\n").await.unwrap();
        // Both go out on the old token, and one of them reads the new one.
        let (first, second) = tokio::join!(sender.send_batch(&block), sender.send_batch(&block));
        let held = ["Backpressured"; 2];
        assert_eq!(kinds(&[first, second]), held, "{protocol:?}");
        assert!(sender.send_batch(&block).await.is_ok(), "{protocol:?}");
    }
}

/// The app's own reader takes the place of a plain read. What it turns down fails
/// the build, and later leaves the last value in use.
#[tokio::test]
async fn an_app_reads_its_header_files_itself() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    for protocol in PROTOCOLS {
        tokio::fs::write(&path, "old").await.unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let came = Arc::clone(&seen);
        let stub = Stub::new(move |_, authorization| {
            let value = authorization.unwrap_or_default().to_string();
            came.lock().unwrap().push(value);
            Reply::Plain
        });
        let file = HeaderFile {
            path: path.clone(),
            prefix: String::new(),
        };
        let config = OtlpConfig {
            header_files: [("authorization".to_string(), file)].into(),
            ..config(protocol, stub.serve(protocol).await)
        };
        let is_private = Arc::new(AtomicBool::new(false));
        let build = || {
            let is_private = Arc::clone(&is_private);
            let read = move |path: &std::path::Path| {
                if !is_private.load(Ordering::Relaxed) {
                    return Err(std::io::Error::other("anyone can read it"));
                }
                let text = std::fs::read_to_string(path)?; // allow-sync-in-async: a plain function
                Ok(text.to_uppercase())
            };
            OtlpTransport::builder(&config).header_reader(read).build()
        };
        let refused = build().err().unwrap().to_string();
        assert!(refused.contains("anyone can read it"), "{refused}");
        is_private.store(true, Ordering::Relaxed);
        let sender = build().unwrap();
        tokio::fs::write(&path, "new").await.unwrap();
        for private in [false, true] {
            is_private.store(private, Ordering::Relaxed);
            let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
            assert_eq!(sender.refresh(Check::Now, deadline).await, private);
            assert!(sender.send_batch(&records(&["{}"])).await.is_ok());
        }
        assert_eq!(*seen.lock().unwrap(), ["OLD", "NEW"], "{protocol:?}");
        // The app now refuses the same bytes, so the last value stays in use.
        assert_eq!(sender.files.seen_failure().await, None, "{protocol:?}");
        is_private.store(false, Ordering::Relaxed);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        assert!(!sender.refresh(Check::Now, deadline).await);
        assert!(sender.files.seen_failure().await.is_some(), "{protocol:?}");
    }
}

/// An answer that breaks off may have said that records were refused, so they are
/// sent again. A whole one that isn't an OTLP answer took them.
#[tokio::test]
async fn an_answer_cut_short_is_no_delivery() {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    for (declared, want) in [(10, "Backpressured"), (3, "Ok")] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let is_whole = |request: &[u8]| {
                let text = String::from_utf8_lossy(request).to_lowercase();
                let end = request.windows(4).position(|at| at == b"\r\n\r\n");
                let len = text.split_once("content-length: ").and_then(|(_, rest)| {
                    let (len, _) = rest.split_once("\r\n")?;
                    len.parse::<usize>().ok()
                });
                end.zip(len)
                    .is_some_and(|(end, len)| request.len() == end + 4 + len)
            };
            while !is_whole(&request) {
                assert!(stream.read_buf(&mut request).await.unwrap() > 0);
            }
            let answer = format!("HTTP/1.1 200 OK\r\ncontent-length: {declared}\r\n\r\n\u{1}ab");
            stream.write_all(answer.as_bytes()).await.unwrap();
        });
        let sender = OtlpTransport::new(&config(OtlpProtocol::Http, addr)).unwrap();
        let sent = sender.send_batch(&records(&["{}"])).await;
        assert_eq!(kinds(&[sent]), [want], "{declared} bytes declared");
    }
}

/// An answer that is too long or isn't an OTLP one took the export, and a run of
/// them is logged once for each signal.
#[cfg(feature = "logger")]
#[tokio::test]
async fn a_run_of_unreadable_answers_is_logged_once() {
    let oversized = ExportLogsServiceResponse {
        partial_success: Some(ExportLogsPartialSuccess {
            rejected_log_records: 1,
            error_message: "x".repeat(super::MAX_RESPONSE_BYTES),
        }),
    };
    let (odd, oversized) = (b"\x01ab".to_vec(), oversized.encode_to_vec());
    // (the signal sent, its answer)
    let answers = [
        ("Logs", odd.clone()),
        ("Metrics", odd.clone()),
        ("Logs", odd.clone()),
        ("Logs", Vec::new()),
        ("Metrics", odd),
        ("Logs", oversized),
    ];
    let left = Arc::new(Mutex::new(
        answers.clone().map(|(_, answer)| answer).to_vec(),
    ));
    let app =
        axum::Router::new().fallback(move || std::future::ready(left.lock().unwrap().remove(0)));
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = socket.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(socket, app).await });

    let file = tempfile::NamedTempFile::new().unwrap();
    let writer = Mutex::new(file.reopen().unwrap());
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(writer)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let sender = OtlpTransport::new(&config(OtlpProtocol::Http, addr)).unwrap();
    for (signal, _) in answers {
        let sent = if signal == "Logs" {
            sender.send_batch(&records(&["{}"])).await
        } else {
            let export = ExportMetricsServiceRequest::default();
            sender.export_metrics(export).await
        };
        assert!(sent.is_ok(), "{signal}: {sent:?}");
    }
    let log = tokio::fs::read_to_string(file.path()).await.unwrap();
    for (signal, times) in [("signal=Logs", 2), ("signal=Metrics", 1)] {
        assert_eq!(log.matches(signal).count(), times, "{signal}: {log}");
    }
}

/// A TLS failure inside the tunnel ends the proxy's refusal: the proxy opened it.
#[cfg(feature = "transport-http")]
#[tokio::test]
async fn a_tls_failure_ends_a_proxys_refusal() {
    use crate::transport::proxy::test_front::{opening_proxy, tls_front};

    for (protocol, alpn) in PROTOCOLS.into_iter().zip([b"h2".as_slice(), b"http/1.1"]) {
        let stub = Stub::new(|_, _| Reply::Plain);
        let (untrusted, _) = tls_front(stub.serve(protocol).await, &[alpn]).await;
        let (proxy, is_open) = opening_proxy(untrusted).await;
        let sender = OtlpTransport::new(&OtlpConfig {
            endpoint: "https://localhost".to_string(),
            protocol,
            proxy: ProxyConfig::Url(proxy.into()),
            ..OtlpConfig::default()
        })
        .unwrap();
        for (opens, want, fault) in [
            (false, "Backpressured", Some(LinkFault::ProxyRefused)),
            (true, "Fatal(Config(", None),
        ] {
            is_open.store(opens, Ordering::Relaxed);
            let sent = sender.send_batch(&records(&["{}"])).await;
            assert_eq!(kinds(&[sent]), [want], "{protocol:?}");
            assert_eq!(sender.link_fault(), fault, "{protocol:?}");
        }
    }
}

/// A send goes out on the client there is when its files take too long to read.
#[cfg(unix)]
#[tokio::test]
async fn a_slow_credential_mount_leaves_a_send_time_to_go_out() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "old").await.unwrap();
    let stub = Stub::new(|_, _| Reply::Plain);
    let protocol = OtlpProtocol::Grpc;
    let sender = OtlpTransport::new(&OtlpConfig {
        header_files: [(
            "x-token".to_string(),
            HeaderFile {
                path: path.clone(),
                prefix: String::new(),
            },
        )]
        .into(),
        reload_interval_secs: 1,
        timeout_ms: 2_000,
        ..config(protocol, stub.serve(protocol).await)
    })
    .unwrap();
    // A pipe with nobody writing to it reads as a mount that hangs.
    let pipe = dir.path().join("pipe");
    let mut mkfifo = tokio::process::Command::new("mkfifo");
    assert!(mkfifo.arg(&pipe).status().await.unwrap().success());
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::hard_link(&pipe, &path).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let sent = sender.send_batch(&records(&["{}"])).await;
    let is_checking = sender.files.is_checking();
    // Ends the read, which the runtime waits for. What reads next finds a file.
    let next = dir.path().join("next");
    tokio::fs::write(&next, "new").await.unwrap();
    tokio::fs::rename(&next, &path).await.unwrap();
    tokio::fs::write(&pipe, "new").await.unwrap();
    assert!(sent.is_ok(), "{sent:?}");
    assert!(is_checking, "the read was still going");
}

/// A client certificate file is read again as a token file is.
#[tokio::test]
async fn a_rotated_client_certificate_is_picked_up() {
    let ca = TestCa::new("otlp rotation CA");
    let dir = tempfile::tempdir().unwrap();
    let write = async |name: &str, text: String| {
        let path = dir.path().join(name);
        tokio::fs::write(&path, text).await.unwrap();
        path
    };
    let stranger = TestCa::new("otlp stranger CA").client("stranger");
    let leaf = ca.server("otlp collector");
    let addr = crate::tls::test_pki::mtls_ok_server(&ca, &leaf).await;
    let config = OtlpConfig {
        endpoint: format!("https://localhost:{}", addr.port()),
        protocol: OtlpProtocol::Http,
        reload_interval_secs: 0,
        tls: Some(ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: vec![write("ca.pem", ca.pem()).await],
            client_cert_path: Some(write("client.pem", stranger.cert_pem.clone()).await),
            client_key_path: Some(write("client.key", stranger.key_pem.clone()).await),
            ..ClientTlsConfig::default()
        }),
        ..OtlpConfig::default()
    };
    let sender = OtlpTransport::new(&config).unwrap();
    let block = records(&["{}"]);
    let refused = sender.send_batch(&block).await;
    assert_eq!(kinds(&[refused]), ["Fatal(Config("]);

    let known = ca.client("otlp client");
    write("client.pem", known.cert_pem.clone()).await;
    write("client.key", known.key_pem.clone()).await;
    let held = sender.send_batch(&block).await;
    assert_eq!(kinds(&[held]), ["Backpressured"]);
    assert!(sender.send_batch(&block).await.is_ok());
}

/// The files are read once an interval, a change rebuilds once, and a failed
/// rebuild is tried again at every check.
#[tokio::test(start_paused = true)]
async fn files_are_checked_once_an_interval() {
    const EVERY: Duration = Duration::from_secs(30);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("token");
    tokio::fs::write(&path, "one").await.unwrap();
    let files = Files::new("otlp", vec![path.clone().into()], EVERY);
    let builds = Arc::new(Mutex::new(0));
    let check = async |when, result: Result<(), String>| {
        let builds = Arc::clone(&builds);
        files
            .check(when, Files::LONGEST_WAIT, move || {
                *builds.lock().unwrap() += 1;
                result
            })
            .await
    };
    let built = || std::mem::take(&mut *builds.lock().unwrap());

    tokio::fs::write(&path, "two").await.unwrap();
    assert!(!check(Check::Due, Ok(())).await, "not due");
    assert_eq!(built(), 0);
    tokio::time::advance(EVERY).await;
    assert!(check(Check::Due, Ok(())).await, "due, and changed");
    assert_eq!(built(), 1);
    assert!(!check(Check::Now, Ok(())).await, "unchanged");
    assert_eq!(built(), 0);

    tokio::fs::remove_file(&path).await.unwrap();
    let failed = || Err("no descriptors left".to_string());
    assert!(!check(Check::Now, failed()).await);
    assert!(!check(Check::Now, failed()).await);
    assert!(
        check(Check::Now, Ok(())).await,
        "the same files, tried again"
    );
    assert_eq!(built(), 3);

    // Files put back while the client was being built, or after a build that
    // failed, are read again: what is in use may not be built from them.
    let changed_under_it = |text: &'static str| {
        let path = path.clone();
        files.check(Check::Now, Files::LONGEST_WAIT, move || {
            crate::tls::test_pki::write(&path, text);
            Ok(())
        })
    };
    tokio::fs::write(&path, "between").await.unwrap();
    assert!(changed_under_it("one").await);
    assert!(check(Check::Now, Ok(())).await, "put back during the build");
    tokio::fs::write(&path, "bad").await.unwrap();
    assert!(!check(Check::Now, failed()).await);
    tokio::fs::write(&path, "one").await.unwrap();
    assert!(check(Check::Now, Ok(())).await, "put back after a failure");
    assert!(!check(Check::Now, Ok(())).await, "unchanged since");
    assert_eq!(built(), 3);

    // A check that hangs is left to it after five seconds.
    tokio::fs::write(&path, "hangs").await.unwrap();
    let (hang_up, hung) = std::sync::mpsc::channel::<()>();
    let hanging = files.check(Check::Now, Files::LONGEST_WAIT, move || {
        hung.recv().map_err(|e| e.to_string())
    });
    let (got, ()) = tokio::join!(hanging, tokio::time::advance(Files::LONGEST_WAIT));
    assert!(!got, "nobody waits for it any longer");
    assert!(files.is_checking());
    hang_up.send(()).unwrap();
    // Waits for the check that hung to let go of the files.
    assert!(!check(Check::Now, Ok(())).await, "it read them as they are");
    assert_eq!(built(), 0, "so nothing is built again");
    assert!(!files.is_checking());

    // A caller that goes away leaves its check running, and a send meanwhile
    // goes out without waiting for it.
    tokio::fs::write(&path, "three").await.unwrap();
    let (go, wait) = std::sync::mpsc::channel::<()>();
    let left = files.check(Check::Now, Files::LONGEST_WAIT, move || {
        wait.recv().map_err(|e| e.to_string())
    });
    {
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        assert!(std::pin::pin!(left).poll(&mut context).is_pending());
    }
    tokio::time::advance(EVERY).await;
    assert!(!check(Check::Due, Ok(())).await, "one is running");
    go.send(()).unwrap();
    assert!(
        !check(Check::Now, Ok(())).await,
        "it finished, so none is due"
    );
    assert_eq!(built(), 0);
}

/// Where one name dials, moved by the test.
struct Slot(Mutex<Option<SocketAddr>>);

impl ConnectResolver for Slot {
    fn resolve(&self, host: &str) -> Option<SocketAddr> {
        (host == "collector.test")
            .then(|| *self.0.lock().unwrap())
            .flatten()
    }
}

/// Each export dials where the resolver says at the time, and is held while it
/// has no answer.
#[tokio::test]
async fn exports_dial_where_the_resolver_says() {
    for protocol in PROTOCOLS {
        let first = Stub::new(|_, _| Reply::Plain);
        let second = Stub::new(|_, _| Reply::Plain);
        let slot = Arc::new(Slot(Mutex::new(Some(first.serve(protocol).await))));
        let config = OtlpConfig {
            // Port 80 is http's own, so the resolver's port is the one dialled.
            endpoint: "http://collector.test:80".to_string(),
            protocol,
            ..OtlpConfig::default()
        };
        let sender = OtlpTransport::builder(&config)
            .resolver(Arc::clone(&slot) as Arc<dyn ConnectResolver>)
            .build()
            .unwrap();

        assert!(sender.send_batch(&records(&["a"])).await.is_ok());
        let moved = second.serve(protocol).await;
        *slot.0.lock().unwrap() = Some(moved);
        assert!(sender.send_batch(&records(&["b"])).await.is_ok());
        *slot.0.lock().unwrap() = None;
        let held = sender.send_batch(&records(&["c"])).await;
        assert_eq!(kinds(&[held]), ["Backpressured"], "{protocol:?}");
        assert_eq!(first.bodies(), ["a"], "{protocol:?}");
        assert_eq!(second.bodies(), ["b"], "{protocol:?}");
    }
}

/// Settings that contradict each other fail the build, naming what is wrong.
#[tokio::test]
async fn contradicting_settings_fail_the_build() {
    /// The error, what is set, and whether a resolver is.
    type Row<'a> = (&'a str, &'a dyn Fn(&mut OtlpConfig), bool);

    let addr: SocketAddr = "127.0.0.1:4317".parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let empty = dir.path().join("empty");
    tokio::fs::write(&empty, " \n").await.unwrap();
    let from_file = |path: &std::path::Path| {
        let file = HeaderFile {
            path: path.to_path_buf(),
            prefix: String::new(),
        };
        std::collections::BTreeMap::from([("x-key".to_string(), file)])
    };
    let headers = |names: &[&str]| {
        names
            .iter()
            .map(|n| ((*n).to_string(), "v".into()))
            .collect()
    };
    let (sent, stored) = (SENT.to_uppercase(), STORED.to_uppercase());
    let missing = dir.path().join("missing-token");
    let rows: [Row<'_>; 14] = [
        (
            "the protocol uses it",
            &|c| c.stored_count = Some(StoredCount::new(SENT, "grpc-message-type")),
            false,
        ),
        (
            "the protocol uses it",
            &|c| c.stored_count = Some(StoredCount::new(SENT, "Content-Length")),
            false,
        ),
        (
            "two different headers",
            &|c| c.stored_count = Some(StoredCount::new(&stored, STORED)),
            false,
        ),
        (
            "stored_count.stored_header",
            &|c| c.stored_count = Some(StoredCount::new(SENT, "no spaces")),
            false,
        ),
        (
            "stored_count.sent_header",
            &|c| c.stored_count = Some(StoredCount::new("x-sent-bin", STORED)),
            false,
        ),
        (
            "is a configured header too",
            &|c| {
                c.headers = headers(&[&sent]);
                c.stored_count = Some(counted());
            },
            false,
        ),
        (
            "is a configured header too",
            &|c| {
                c.headers = headers(&[&stored]);
                c.stored_count = Some(counted());
            },
            false,
        ),
        (
            "is set twice in headers and header_files",
            &|c| c.headers = headers(&["X-Key", "x-key"]),
            false,
        ),
        (
            "is set twice in headers and header_files",
            &|c| {
                c.headers = headers(&["X-Key"]);
                c.header_files = from_file(&empty);
            },
            false,
        ),
        (
            "the file is empty",
            &|c| c.header_files = from_file(&empty),
            false,
        ),
        (
            "missing-token",
            &|c| c.header_files = from_file(&missing),
            false,
        ),
        (
            "beside an outbound drop filter",
            &|c| {
                c.stored_count = Some(counted());
                c.filters_out = vec![FilterRule {
                    expression: "has(debug)".to_string(),
                    action: FilterAction::Drop,
                }];
            },
            false,
        ),
        (
            "both name the address",
            &|c| {
                c.endpoint = "http://collector.test:4317".to_string();
                c.connect_to = Some(addr.to_string());
            },
            true,
        ),
        (
            "resolver is set beside proxy",
            &|c| c.proxy = ProxyConfig::System,
            true,
        ),
    ];
    for protocol in PROTOCOLS {
        for (want, change, with_resolver) in rows {
            let mut config = config(protocol, addr);
            change(&mut config);
            let mut builder = OtlpTransport::builder(&config);
            if with_resolver {
                builder = builder.resolver(Arc::new(Slot(Mutex::new(Some(addr)))));
            }
            let error = builder.build().err().map(|e| e.to_string());
            assert!(
                error.as_deref().is_some_and(|e| e.contains(want)),
                "{protocol:?} {want}: {error:?}"
            );
        }
    }
}

/// A send given up on while its body compresses keeps its place until the
/// compression ends, so abandoned sends can't pile up more work than there are
/// cores.
#[tokio::test]
async fn an_abandoned_compression_keeps_its_place() {
    let mut config = config(OtlpProtocol::Http, SocketAddr::from(([127, 0, 0, 1], 9)));
    config.compression.codec = Codec::Gzip;
    let sender = OtlpTransport::new(&config).unwrap();
    let places = sender.compressing.available_permits();
    // Digits that don't repeat, so the compression is still going at the check.
    let payload: String = (0..16_000_000_u64)
        .map(|n| char::from(b'0' + (n.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 60) as u8 % 10))
        .collect();
    let block = records(&[&payload]);
    {
        let mut sending = std::pin::pin!(sender.send_batch(&block));
        let started = tokio::time::timeout(Duration::from_millis(50), &mut sending).await;
        assert!(started.is_err(), "the body is still compressing");
    }
    assert_eq!(sender.compressing.available_permits(), places - 1);
    let ended = async {
        while sender.compressing.available_permits() < places {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), ended)
        .await
        .expect("the place comes back once the compression ends");
}
