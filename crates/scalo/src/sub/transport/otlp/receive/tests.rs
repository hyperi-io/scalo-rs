// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/tests.rs
// Purpose:   OTLP received from scalo's own sender and from hostile ones
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::VecDeque;
use std::io::Write as _;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use bytes::{BufMut as _, Bytes, BytesMut};
use http::header::{AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, RETRY_AFTER};
use http::{HeaderMap, HeaderName, HeaderValue, Request};
use hyper::body::Body as _;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1 as metrics;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1 as trace;
use prost::Message as _;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tonic_types::StatusExt as _;
use tower::ServiceExt as _;

use super::super::{
    OtlpConfig, OtlpProtocol, OtlpTransport, SEVERITY_HEADER, StoredCount, TRACE_ID_HEADER,
};
use super::decode::{count_entries, quoted};
use super::tokens::Tokens;
use super::{
    OtlpAnswer, OtlpBodyKind, OtlpDecodeError, OtlpEncoding, OtlpExport, OtlpHandler,
    OtlpListenConfig, OtlpPeer, OtlpReceiver, OtlpRequest, OtlpService, OtlpSignal, ReceiveToken,
    body_bytes, log_records,
};
use crate::compression::{Codec, Compression};
use crate::http_server::whole::PART_BYTES;
use crate::tls::PeerCertificate;
use crate::tls::test_pki::TestCa;
use crate::transport::core::capture::Capture;
use crate::transport::{
    AcknowledgementsConfig, ByteHold, ByteSource, BytesKind, DeliveryStatus, InFlightBudget,
    LinkFault, NoRoom, PayloadFormat, Record, RecordMeta, RecvLimits, SendResult,
    TIME_UNIX_NANO_HEADER, TransportBase as _, TransportError, TransportReceiver as _,
    TransportSender as _,
};

const PROTOCOLS: [OtlpProtocol; 2] = [OtlpProtocol::Grpc, OtlpProtocol::Http];
const GRPC_LOGS: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

fn counted() -> StoredCount {
    StoredCount {
        sent_header: "x-sent".to_string(),
        stored_header: "x-stored".to_string(),
    }
}

fn listening() -> OtlpListenConfig {
    OtlpListenConfig {
        address: "127.0.0.1:0".to_string(),
        ..OtlpListenConfig::default()
    }
}

fn sender(protocol: OtlpProtocol, receiver: &OtlpReceiver, codec: Codec) -> OtlpTransport {
    OtlpTransport::new(&OtlpConfig {
        endpoint: format!("http://{}", receiver.local_addr()),
        protocol,
        compression: Compression::new(codec),
        stored_count: Some(counted()),
        ..OtlpConfig::default()
    })
    .unwrap()
}

fn text(payload: &str) -> Record {
    Record {
        payload: Bytes::copy_from_slice(payload.as_bytes()),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

/// An app that answers each request from a function.
struct App<F>(F);

impl<F: Fn(OtlpRequest) -> OtlpAnswer + Send + Sync + 'static> OtlpHandler for App<F> {
    async fn receive(&self, request: OtlpRequest) -> OtlpAnswer {
        (self.0)(request)
    }
}

/// What a request was answered with, its code the HTTP status or `grpc-status`.
#[derive(Debug)]
struct Answered {
    code: u16,
    headers: HeaderMap,
    body: Bytes,
}

async fn call(router: Router, request: Request<Body>) -> Answered {
    let is_grpc = request.uri().path() == GRPC_LOGS;
    let response = router.oneshot(request).await.unwrap();
    let (parts, mut body) = response.into_parts();
    let (mut whole, mut trailers) = (BytesMut::new(), HeaderMap::new());
    while let Some(frame) = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await {
        match frame.unwrap().into_data() {
            Ok(data) => whole.put(data),
            Err(last) => trailers = last.into_trailers().unwrap(),
        }
    }
    let status = trailers
        .get("grpc-status")
        .or_else(|| parts.headers.get("grpc-status"));
    let code = match status {
        Some(status) if is_grpc => status.to_str().unwrap().parse().unwrap(),
        _ => parts.status.as_u16(),
    };
    Answered {
        code,
        headers: parts.headers,
        body: whole.freeze(),
    }
}

/// `message` framed as one gRPC message.
fn framed(message: &[u8], is_compressed: bool) -> Bytes {
    let mut body = BytesMut::new();
    body.put_u8(u8::from(is_compressed));
    body.put_u32(u32::try_from(message.len()).unwrap());
    body.put_slice(message);
    body.freeze()
}

/// A logs request holding `message`, compressed by `coding` already.
fn logs_request(protocol: OtlpProtocol, message: &[u8], coding: Option<&str>) -> Request<Body> {
    let (path, content_type, coding_header, body) = match protocol {
        OtlpProtocol::Grpc => (
            GRPC_LOGS,
            "application/grpc",
            HeaderName::from_static("grpc-encoding"),
            framed(message, coding.is_some()),
        ),
        OtlpProtocol::Http => (
            "/v1/logs",
            "application/x-protobuf",
            CONTENT_ENCODING,
            Bytes::copy_from_slice(message),
        ),
    };
    let mut request = Request::post(path).header(CONTENT_TYPE, content_type);
    if let Some(coding) = coding {
        request = request.header(coding_header, coding);
    }
    request.body(Body::from(body)).unwrap()
}

fn gzip(plain: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    encoder.write_all(plain).unwrap();
    encoder.finish().unwrap()
}

/// A logs request of `count` records, the shortest there is.
fn empty_logs(count: usize) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord::default(); count],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
    .encode_to_vec()
}

/// A logs request of `len` bytes, between 16 KB and 2 MB, with no records.
fn padded_logs(len: usize) -> Vec<u8> {
    let request = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            // Two tags, and two lengths of three bytes each.
            schema_url: "x".repeat(len - 8),
            ..ResourceLogs::default()
        }],
    };
    let body = request.encode_to_vec();
    assert_eq!(body.len(), len);
    body
}

/// A logs request whose one body nests `levels` lists.
fn nested_logs(levels: usize) -> Vec<u8> {
    let field = |tag: u8, body: &[u8]| {
        let mut out = vec![tag << 3 | 2];
        prost::encoding::encode_varint(body.len() as u64, &mut out);
        out.extend_from_slice(body);
        out
    };
    // AnyValue.array_value is field 5 and ArrayValue.values field 1.
    let value = (0..levels).fold(Vec::new(), |inner, _| field(5, &field(1, &inner)));
    field(1, &field(2, &field(2, &field(5, &value))))
}

/// Records sent by the transport arrive as they left, and the send is `Ok`
/// only once the app has released them.
#[tokio::test]
async fn a_send_ends_when_the_receivers_app_releases_it() {
    for protocol in PROTOCOLS {
        for codec in [Codec::None, Codec::Gzip] {
            let case = format!("{protocol:?} {codec}");
            let config = OtlpListenConfig {
                stored_count: Some(counted()),
                ..listening()
            };
            let receiver = OtlpReceiver::builder(&config)
                .armed(true)
                .start()
                .await
                .unwrap();
            let sender = sender(protocol, &receiver, codec);
            let sent = vec![
                Record {
                    headers: vec![
                        (Arc::from(SEVERITY_HEADER), Bytes::from("WARN")),
                        (Arc::from("site"), Bytes::from("north")),
                        (
                            Arc::from(TIME_UNIX_NANO_HEADER),
                            Bytes::from("1766880000123456789"),
                        ),
                    ],
                    ..text("{\"a\":1}")
                },
                Record {
                    payload: Bytes::from_static(&[0xff, 0x00, 0x01]),
                    metadata: RecordMeta {
                        timestamp_ms: Some(1_766_880_000_123),
                        ..text("").metadata
                    },
                    ..text("")
                },
            ];
            for (outcome, want) in [
                (DeliveryStatus::Errored, "Backpressured"),
                (DeliveryStatus::Delivered, "Ok"),
                (DeliveryStatus::Rejected, "Ok"),
            ] {
                let sending = sender.send_batch(&sent);
                let serving = async {
                    let mut tokens = Vec::new();
                    let mut records = Vec::new();
                    while records.len() < sent.len() {
                        let batch = receiver.recv(1).await.unwrap();
                        records.extend(batch.records);
                        tokens.extend(batch.commit_tokens);
                    }
                    receiver.release(&tokens[..1], outcome).await.unwrap();
                    assert!(receiver.hold_deadline(&tokens).is_some(), "{case}: held");
                    receiver.release(&tokens[1..], outcome).await.unwrap();
                    records
                };
                let (got, records) = tokio::join!(sending, serving);
                assert_eq!(format!("{got:?}"), want, "{case} {outcome:?}");

                assert_eq!(records[0].payload, sent[0].payload, "{case}");
                for (name, value) in &sent[0].headers {
                    assert_eq!(records[0].header(name), Some(value), "{case} {name}");
                }
                assert_eq!(records[0].metadata.timestamp_ms, Some(1_766_880_000_123));
                assert!(records[0].header("service.name").is_some(), "{case}");
                assert_eq!(records[1].payload, sent[1].payload, "{case}");
                assert_eq!(records[1].metadata.timestamp_ms, Some(1_766_880_000_123));
                assert_eq!(records[1].header(TIME_UNIX_NANO_HEADER), None, "{case}");
            }
            assert_eq!(sender.link_fault(), None, "{case}");
        }
    }
}

/// A block over the receiver's limits goes in halves until each part fits, and
/// every record arrives once and in order.
#[tokio::test]
async fn a_block_over_the_receivers_limit_arrives_in_parts() {
    let config = OtlpListenConfig {
        max_entries: 64,
        ..listening()
    };
    for protocol in PROTOCOLS {
        for codec in [Codec::None, Codec::Gzip] {
            let receiver = OtlpReceiver::new(&config).await.unwrap();
            let sender = OtlpTransport::new(&OtlpConfig {
                endpoint: format!("http://{}", receiver.local_addr()),
                protocol,
                compression: Compression::new(codec),
                ..OtlpConfig::default()
            })
            .unwrap();
            // Over 64 KB, so it is compressed off the runtime's threads.
            let block: Vec<Record> = (0..100).map(|n| text(&format!("{n:04096}"))).collect();
            let got = sender.send_batch(&block).await;
            assert!(got.is_ok(), "{protocol:?} {codec}: {got:?}");
            let mut arrived = Vec::new();
            while arrived.len() < block.len() {
                let batch = receiver.recv(1000).await.unwrap();
                assert!(!batch.records.is_empty(), "{protocol:?} {codec}");
                arrived.extend(batch.records.into_iter().map(|r| r.payload));
            }
            let sent: Vec<Bytes> = block.into_iter().map(|r| r.payload).collect();
            assert!(arrived == sent, "{protocol:?} {codec}");
        }
    }
}

/// Records taken into memory are answered with no count, so a sender that
/// wants one holds its records. An app that never releases them gets the same.
#[tokio::test]
async fn records_in_memory_are_never_counted_as_stored() {
    for protocol in PROTOCOLS {
        let config = OtlpListenConfig {
            stored_count: Some(counted()),
            max_hold_ms: 100,
            ..listening()
        };
        for (is_armed, fault) in [(false, Some(LinkFault::Unconfirmed)), (true, None)] {
            let receiver = OtlpReceiver::builder(&config)
                .armed(is_armed)
                .start()
                .await
                .unwrap();
            let sender = sender(protocol, &receiver, Codec::None);
            let got = sender.send_batch(&[text("{}")]).await;
            assert!(matches!(got, SendResult::Backpressured), "{got:?}");
            assert_eq!(sender.link_fault(), fault, "{protocol:?} armed {is_armed}");
            assert_eq!(receiver.recv(10).await.unwrap().records.len(), 1);
        }
    }
}

/// A held answer goes out after `close`, and `recv` then ends.
#[tokio::test]
async fn a_closed_receiver_answers_what_it_took() {
    for protocol in PROTOCOLS {
        let config = OtlpListenConfig {
            stored_count: Some(counted()),
            ..listening()
        };
        let receiver = OtlpReceiver::builder(&config)
            .armed(true)
            .start()
            .await
            .unwrap();
        let sender = sender(protocol, &receiver, Codec::None);
        let block = [text("1"), text("2")];
        let serving = async {
            let mut tokens = receiver.recv(1).await.unwrap().commit_tokens;
            while tokens.is_empty() {
                tokens = receiver.recv(1).await.unwrap().commit_tokens;
            }
            receiver.close().await.unwrap();
            assert!(!receiver.is_healthy());
            tokens.extend(receiver.recv(10).await.unwrap().commit_tokens);
            assert_eq!(tokens.len(), 2, "{protocol:?}: the rest stays for recv");
            receiver
                .release(&tokens, DeliveryStatus::Delivered)
                .await
                .unwrap();
        };
        let (got, ()) = tokio::join!(sender.send_batch(&block), serving);
        assert!(got.is_ok(), "{protocol:?}: {got:?}");
        assert!(matches!(
            receiver.recv(1).await,
            Err(TransportError::Closed)
        ));
    }
}

/// A request whose body is still arriving when its receiver closes is a retry,
/// and `recv` never has it.
#[tokio::test]
async fn a_request_that_ends_after_close_is_a_retry() {
    let receiver = OtlpReceiver::new(&listening()).await.unwrap();
    let body = empty_logs(1);
    let address = receiver.local_addr();
    let mut client = tokio::net::TcpStream::connect(address).await.unwrap();
    let head = format!(
        "POST /v1/logs HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\
         content-type: application/x-protobuf\r\ncontent-length: {}\r\n\
         expect: 100-continue\r\n\r\n",
        body.len()
    );
    client.write_all(head.as_bytes()).await.unwrap();
    // Sent once the service reads the body.
    let mut going_on = [0; 12];
    client.read_exact(&mut going_on).await.unwrap();
    assert_eq!(&going_on, b"HTTP/1.1 100");
    receiver.close().await.unwrap();
    client.write_all(&body).await.unwrap();
    let mut answer = Vec::new();
    client.read_to_end(&mut answer).await.unwrap();
    let answer = String::from_utf8_lossy(&answer);
    assert!(answer.contains("HTTP/1.1 503"), "{answer}");
    assert!(matches!(
        receiver.recv(1).await,
        Err(TransportError::Closed)
    ));
}

/// What a hostile or a broken request is answered, with every reserved byte
/// given back, on a 64 KiB body limit and 100 entries.
#[tokio::test]
async fn a_bad_request_is_refused_and_holds_no_memory() {
    const LIMIT: usize = 64 * 1024;
    let good = empty_logs(3);
    let mut not_utf8 = ExportLogsServiceRequest::decode(&*good).unwrap();
    not_utf8.resource_logs[0].schema_url = "abcd".to_string();
    let mut not_utf8 = not_utf8.encode_to_vec();
    let at = not_utf8.windows(4).position(|w| w == b"abcd").unwrap();
    not_utf8[at] = 0xff;
    let mut rows: Vec<(&str, Vec<u8>, Option<&str>, (u16, u16))> = Vec::new();
    #[cfg(feature = "compression")]
    {
        let zstd = |plain: &[u8]| ::zstd::bulk::compress(plain, 3).unwrap();
        let bomb = zstd(&vec![0; 32 * LIMIT]);
        rows.extend([
            ("zstd", zstd(&good), Some("zstd"), (200, 0)),
            (
                "zstd to the limit",
                zstd(&padded_logs(LIMIT)),
                Some("zstd"),
                (200, 0),
            ),
            ("a zstd bomb", bomb, Some("zstd"), (413, 8)),
            ("not zstd", good.clone(), Some("zstd"), (400, 3)),
        ]);
    }
    rows.extend([
        ("whole", good.clone(), None, (200, 0)),
        ("at the limit", padded_logs(LIMIT), None, (200, 0)),
        ("past the limit", padded_logs(LIMIT + 1), None, (413, 8)),
        ("empty", Vec::new(), None, (200, 0)),
        ("gzip", gzip(&good), Some("gzip"), (200, 0)),
        ("cut short", good[..good.len() - 1].to_vec(), None, (400, 3)),
        ("not UTF-8", not_utf8, None, (400, 3)),
        ("nested in reach", nested_logs(40), None, (200, 0)),
        ("nested too deep", nested_logs(200), None, (400, 3)),
        ("too many entries", empty_logs(99), None, (413, 8)),
        ("too long", vec![0; LIMIT + 1], None, (413, 8)),
        (
            "a gzip bomb",
            gzip(&vec![0; 32 * LIMIT]),
            Some("gzip"),
            (413, 8),
        ),
        ("not gzip", good.clone(), Some("gzip"), (400, 3)),
        (
            "half a gzip",
            gzip(&good)[..12].to_vec(),
            Some("gzip"),
            (400, 3),
        ),
        ("an unknown coding", good, Some("br"), (415, 12)),
    ]);
    let config = OtlpListenConfig {
        max_body_bytes: LIMIT,
        max_in_flight_bytes: 4 * LIMIT,
        max_entries: 100,
        ..OtlpListenConfig::default()
    };
    let budget = InFlightBudget::new(4 * LIMIT).unwrap();
    let router = OtlpService::builder(&config, App(|_| OtlpAnswer::stored()))
        .unwrap()
        .budget(budget.clone())
        .build()
        .router();
    for (name, body, coding, (http, grpc)) in rows {
        for (protocol, want) in [(OtlpProtocol::Http, http), (OtlpProtocol::Grpc, grpc)] {
            let request = logs_request(protocol, &body, coding);
            let got = call(router.clone(), request).await;
            assert_eq!(got.code, want, "{name} over {protocol:?}: {got:?}");
            assert_eq!(budget.available(), 4 * LIMIT, "{name} over {protocol:?}");
        }
    }
}

/// A body that gives `parts`, then ends or waits for ever.
struct Parts {
    parts: VecDeque<Result<Bytes, std::io::Error>>,
    ends: bool,
}

impl hyper::body::Body for Parts {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, std::io::Error>>> {
        match self.parts.pop_front() {
            Some(part) => Poll::Ready(Some(part.map(hyper::body::Frame::data))),
            None if self.ends => Poll::Ready(None),
            None => Poll::Pending,
        }
    }
}

/// A body that comes in parts is put together in order, one that breaks off is
/// a retry, and one that stalls holds what it sent and no more.
#[tokio::test]
async fn a_body_in_parts_is_joined_or_given_back() {
    const BUDGET: usize = 256 * 1024;
    let budget = InFlightBudget::new(BUDGET).unwrap();
    let app = App(|request: OtlpRequest| {
        assert_eq!(request.export.len(), 5);
        OtlpAnswer::stored()
    });
    let config = OtlpListenConfig {
        max_body_bytes: 1024,
        max_in_flight_bytes: BUDGET,
        ..OtlpListenConfig::default()
    };
    let service = OtlpService::builder(&config, app).unwrap();
    let router = service.budget(budget.clone()).build().router();
    for (protocol, stored, busy) in [(OtlpProtocol::Grpc, 0, 14), (OtlpProtocol::Http, 200, 503)] {
        let whole = match protocol {
            OtlpProtocol::Grpc => framed(&empty_logs(5), false),
            OtlpProtocol::Http => empty_logs(5).into(),
        };
        let parts = || {
            let parts = [whole.slice(..3), whole.slice(3..9), whole.slice(9..)];
            VecDeque::from(parts.map(Ok))
        };
        let request = |parts, ends| {
            logs_request(protocol, b"", None).map(|_| Body::new(Parts { parts, ends }))
        };
        let got = call(router.clone(), request(parts(), true)).await;
        assert_eq!(got.code, stored, "{protocol:?}: {got:?}");

        let mut broken = parts();
        broken[2] = Err(std::io::ErrorKind::ConnectionReset.into());
        let got = call(router.clone(), request(broken, true)).await;
        assert_eq!(got.code, busy, "{protocol:?}: {got:?}");
        assert_eq!(budget.available(), BUDGET, "{protocol:?}");

        let mut stalled = parts();
        stalled.truncate(2);
        let waiting = call(router.clone(), request(stalled, false));
        let waited = tokio::time::timeout(Duration::from_millis(50), async {
            tokio::join!(waiting, async {
                tokio::task::yield_now().await;
                // The second part is copied into a buffer for all that can follow.
                let most = 1024 + whole.len() - empty_logs(5).len();
                let held = most + 2 * PART_BYTES;
                assert_eq!(budget.available(), BUDGET - held, "{protocol:?}");
            })
        });
        assert!(waited.await.is_err(), "{protocol:?}");
        assert_eq!(budget.available(), BUDGET, "{protocol:?}: left");
    }
}

/// A body that hasn't come within `body_timeout_ms` is a retry, and what it sent
/// is given back.
#[tokio::test(start_paused = true)]
async fn a_body_that_stalls_past_its_time_is_a_retry() {
    let config = OtlpListenConfig {
        body_timeout_ms: 2000,
        ..OtlpListenConfig::default()
    };
    let budget = InFlightBudget::new(config.max_in_flight_bytes).unwrap();
    let service = OtlpService::builder(&config, App(|_| OtlpAnswer::stored())).unwrap();
    let router = service.budget(budget.clone()).build().router();
    for (protocol, busy) in [(OtlpProtocol::Grpc, 14), (OtlpProtocol::Http, 503)] {
        let request = logs_request(protocol, b"", None).map(|_| {
            let parts = VecDeque::from([Ok(Bytes::from_static(&[0, 0]))]);
            Body::new(Parts { parts, ends: false })
        });
        let started = tokio::time::Instant::now();
        let got = call(router.clone(), request).await;
        assert_eq!(got.code, busy, "{protocol:?}: {got:?}");
        assert_eq!(started.elapsed().as_secs(), 2, "{protocol:?}");
        assert_eq!(budget.available(), budget.max_bytes(), "{protocol:?}");
    }
}

/// `grpc-timeout` is gRPC's, so an HTTP request is held as long as any other.
#[tokio::test]
async fn only_a_grpc_call_shortens_its_hold() {
    let left: Arc<Mutex<Duration>> = Arc::default();
    let seen = Arc::clone(&left);
    let app = App(move |request: OtlpRequest| {
        *seen.lock().unwrap() = request.deadline - tokio::time::Instant::now();
        OtlpAnswer::stored()
    });
    let router = OtlpService::new(&OtlpListenConfig::default(), app)
        .unwrap()
        .router();
    for (protocol, is_short) in [(OtlpProtocol::Grpc, true), (OtlpProtocol::Http, false)] {
        let mut request = logs_request(protocol, b"", None);
        let two_seconds = HeaderValue::from_static("2S");
        request.headers_mut().insert("grpc-timeout", two_seconds);
        call(router.clone(), request).await;
        let left = *left.lock().unwrap();
        assert_eq!(
            left < Duration::from_secs(2),
            is_short,
            "{protocol:?}: {left:?}"
        );
    }
}

/// Records whose sender has been told to send them again aren't queued as well.
#[tokio::test]
async fn a_request_past_its_deadline_is_not_queued() {
    use super::receiver::Queue;
    use crate::transport::RecvLimits;

    /// A queue handed each request with this long left.
    struct Late(Queue, Duration);

    impl OtlpHandler for Late {
        async fn receive(&self, mut request: OtlpRequest) -> OtlpAnswer {
            request.deadline = tokio::time::Instant::now() + self.1;
            self.0.receive(request).await
        }
    }

    let long = Duration::from_secs(10);
    for (timeout, left, code, queued) in [
        ("1n", long, 14, 0),
        ("10S", Duration::ZERO, 14, 0),
        ("10S", long, 0, 1),
    ] {
        let (intake, mut inbox) = crate::transport::request_queue::channel(8, None);
        let handler = Late(Queue(intake), left);
        let router = OtlpService::new(&OtlpListenConfig::default(), handler)
            .unwrap()
            .router();
        let mut request = logs_request(OtlpProtocol::Grpc, &empty_logs(1), None);
        let headers = request.headers_mut();
        headers.insert("grpc-timeout", HeaderValue::from_static(timeout));
        assert_eq!(call(router, request).await.code, code, "{timeout} {left:?}");
        let limits = RecvLimits {
            max_records: 10,
            max_bytes: u64::MAX,
        };
        let taken = inbox.take(limits, Duration::ZERO).await;
        assert_eq!(
            taken.map_or(0, |records| records.len()),
            queued,
            "{timeout} {left:?}"
        );
    }
}

/// A body in tiny parts is copied into chunks, so it takes little more than its
/// bytes. Empty parts take nothing.
#[tokio::test]
async fn a_body_in_tiny_parts_is_taken() {
    const BUDGET: usize = 256 * 1024;
    let config = OtlpListenConfig {
        max_body_bytes: 64 * 1024,
        max_in_flight_bytes: BUDGET,
        ..OtlpListenConfig::default()
    };
    let router = OtlpService::new(&config, App(|_| OtlpAnswer::stored()))
        .unwrap()
        .router();
    let body = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            schema_url: "x".repeat(4_000),
            ..ResourceLogs::default()
        }],
    };
    let body = Bytes::from(body.encode_to_vec());
    for (step, empty) in [(1, 0), (100, 0), (100, 50_000)] {
        let whole = (0..body.len()).step_by(step);
        let parts = whole.map(|at| Ok(body.slice(at..body.len().min(at + step))));
        let parts = std::iter::repeat_with(|| Ok(Bytes::new()))
            .take(empty)
            .chain(parts)
            .collect();
        let request = logs_request(OtlpProtocol::Http, b"", None);
        let request = request.map(|_| Body::new(Parts { parts, ends: true }));
        let got = call(router.clone(), request).await;
        assert_eq!(got.code, 200, "{step} bytes a part, {empty} empty: {got:?}");
    }
}

/// A body over the limit an app's own server sets is a size, not a broken
/// connection, so its sender splits it.
#[tokio::test]
async fn a_servers_own_body_limit_is_a_size() {
    let service = OtlpService::new(&OtlpListenConfig::default(), App(|_| OtlpAnswer::stored()));
    let router = service
        .unwrap()
        .router()
        .layer(tower_http::limit::RequestBodyLimitLayer::new(100));
    for (protocol, stored, too_large) in
        [(OtlpProtocol::Grpc, 0, 8), (OtlpProtocol::Http, 200, 413)]
    {
        for (count, want) in [(10, stored), (100, too_large)] {
            let whole = match protocol {
                OtlpProtocol::Grpc => framed(&empty_logs(count), false),
                OtlpProtocol::Http => empty_logs(count).into(),
            };
            let parts = VecDeque::from([Ok(whole.slice(..20)), Ok(whole.slice(20..))]);
            let request = logs_request(protocol, b"", None);
            let request = request.map(|_| Body::new(Parts { parts, ends: true }));
            let got = call(router.clone(), request).await;
            assert_eq!(got.code, want, "{protocol:?} {count}: {got:?}");
        }
    }
}

/// A list or map is written as JSON, which can take six times what was sent, so
/// that is reserved too, on a record and on its resource.
#[tokio::test]
async fn structured_values_count_against_the_budget() {
    let receiver = OtlpReceiver::new(&OtlpListenConfig {
        max_body_bytes: 1024 * 1024,
        max_in_flight_bytes: 4 * 1024 * 1024,
        ..listening()
    })
    .await
    .unwrap();
    let list = |text: String| AnyValue {
        value: Some(Value::ArrayValue(ArrayValue {
            values: vec![AnyValue {
                value: Some(Value::StringValue(text)),
            }],
        })),
    };
    let attribute = |text: String| KeyValue {
        key: "k".to_string(),
        value: Some(list(text)),
        ..KeyValue::default()
    };
    let url = format!("http://{}/v1/logs", receiver.local_addr());
    let client = reqwest::Client::new();
    let text = |unit: &str| unit.repeat(900 * 1024);
    // (where the list is, the character it repeats, the answer)
    for (place, unit, want) in [
        ("body", "a", 200),
        ("body", "\u{1}", 413),
        ("attribute", "\u{1}", 413),
        ("resource", "\u{1}", 413),
    ] {
        let mut log = LogRecord::default();
        let mut resource = Resource::default();
        match place {
            "body" => log.body = Some(list(text(unit))),
            "attribute" => log.attributes = vec![attribute(text(unit))],
            _ => resource.attributes = vec![attribute(text(unit))],
        }
        let request = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(resource),
                scope_logs: vec![ScopeLogs {
                    log_records: vec![log],
                    ..ScopeLogs::default()
                }],
                ..ResourceLogs::default()
            }],
        };
        let answer = client
            .post(&url)
            .header(CONTENT_TYPE, "application/x-protobuf")
            .body(request.encode_to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(answer.status(), want, "{place} {unit:?}");
    }
}

/// A resource's attributes go on each of its records, so a request of a few KB
/// that would take 190 MB is too large, and takes nothing from the next one.
#[tokio::test]
async fn attributes_on_every_record_count_against_the_budget() {
    let receiver = OtlpReceiver::new(&OtlpListenConfig {
        max_body_bytes: 1024 * 1024,
        max_in_flight_bytes: 4 * 1024 * 1024,
        ..listening()
    })
    .await
    .unwrap();
    let request = |entries: usize| ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![KeyValue::default(); entries],
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord::default(); entries],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    let url = format!("http://{}/v1/logs", receiver.local_addr());
    let client = reqwest::Client::new();
    for (entries, want) in [(2_000, 413), (20, 200), (2_000, 413), (20, 200)] {
        let body = request(entries).encode_to_vec();
        assert!(body.len() < 16 * 1024);
        let got = client
            .post(&url)
            .header(CONTENT_TYPE, "application/x-protobuf")
            .body(body)
            .send()
            .await
            .unwrap();
        assert_eq!(got.status(), want, "{entries}");
    }
    let taken = receiver.recv(100).await.unwrap().records;
    assert_eq!(taken.len(), 40);
    assert_eq!(taken[0].headers.len(), 20, "each one the budget counted");
}

/// `close` ends a `recv` that waits, and the address is free when it returns,
/// with TLS or without.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_ends_a_waiting_recv_and_frees_the_address() {
    let leaf = TestCa::new("otlp closing").server("receiver");
    let dir = tempfile::tempdir().unwrap();
    let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
    crate::tls::test_pki::write(&cert, &leaf.cert_pem);
    crate::tls::test_pki::write(&key, &leaf.key_pem);
    for tls in [
        None,
        Some(crate::tls::ServerTlsConfig::from_files(cert, key)),
    ] {
        close_while_receiving(OtlpListenConfig {
            recv_timeout_ms: 60_000,
            tls,
            ..listening()
        })
        .await;
    }
}

async fn close_while_receiving(config: OtlpListenConfig) {
    let receiver = OtlpReceiver::new(&config).await.unwrap();
    let address = receiver.local_addr();
    let mut waiting = std::pin::pin!(receiver.recv(10));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(waiting.as_mut().poll(&mut context).is_pending());
    let both = async { tokio::join!(waiting, receiver.close()) };
    let (got, closed) = tokio::time::timeout(Duration::from_secs(10), both)
        .await
        .expect("close ends the recv");
    closed.unwrap();
    assert!(matches!(got, Err(TransportError::Closed)));
    std::net::TcpListener::bind(address).expect("the address is free");
}

/// Settings at their limits are taken, and answered with, as they are.
#[tokio::test]
async fn the_longest_waits_and_a_signal_named_twice_are_taken() {
    let app = App(|_| OtlpAnswer::busy(Some(Duration::MAX)));
    let router = OtlpService::builder(&OtlpListenConfig::default(), app)
        .unwrap()
        .max_hold(Duration::MAX)
        .signals([OtlpSignal::Logs, OtlpSignal::Logs])
        .build()
        .router();
    for (protocol, busy) in [(OtlpProtocol::Http, 503), (OtlpProtocol::Grpc, 14)] {
        let got = call(router.clone(), logs_request(protocol, b"", None)).await;
        assert_eq!(got.code, busy, "{protocol:?}: {got:?}");
    }
}

/// A `max_hold` of nothing is a millisecond, so an answer that is ready goes out.
#[tokio::test]
async fn a_service_with_no_hold_still_answers() {
    let service = OtlpService::builder(&OtlpListenConfig::default(), App(|_| OtlpAnswer::stored()));
    let service = service.unwrap().max_hold(Duration::ZERO).build();
    let request = logs_request(OtlpProtocol::Http, b"", None);
    assert_eq!(call(service.router(), request).await.code, 200);
}

/// A gRPC body that isn't one message is refused.
#[tokio::test]
async fn a_grpc_body_holds_one_message() {
    let router = OtlpService::new(&OtlpListenConfig::default(), App(|_| OtlpAnswer::stored()))
        .unwrap()
        .router();
    let good = framed(&empty_logs(1), false);
    let mut false_length = good.to_vec();
    false_length[4] += 1;
    let mut unknown_flag = good.to_vec();
    unknown_flag[0] = 2;
    for (name, body) in [
        ("nothing", Vec::new()),
        ("half a prefix", good[..3].to_vec()),
        ("a false length", false_length),
        ("two messages", [&good[..], &good[..]].concat()),
        ("an unknown flag", unknown_flag),
        ("no coding named", framed(&gzip(b""), true).to_vec()),
    ] {
        let request = Request::post(GRPC_LOGS)
            .header("content-type", "application/grpc")
            .body(Body::from(body))
            .unwrap();
        assert_eq!(call(router.clone(), request).await.code, 3, "{name}");
    }
}

/// A gRPC path answers a request that isn't gRPC in HTTP, which a plain client
/// would otherwise read as a success.
#[tokio::test]
async fn a_grpc_path_takes_grpc_alone() {
    let router = OtlpService::new(&OtlpListenConfig::default(), App(|_| OtlpAnswer::stored()))
        .unwrap()
        .router();
    for (content_type, is_taken) in [
        (Some("application/grpc"), true),
        (Some("application/grpc+proto; x=1"), true),
        (Some("application/grpc+json"), false),
        (Some("application/grpc-web"), false),
        (Some("application/x-protobuf"), false),
        (None, false),
    ] {
        let mut request = Request::post(GRPC_LOGS);
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        let body = Body::from(framed(&empty_logs(1), false));
        let got = call(router.clone(), request.body(body).unwrap()).await;
        assert_eq!(got.code, if is_taken { 0 } else { 415 }, "{content_type:?}");
    }
    let request = Request::post("/v1/logs").header(CONTENT_TYPE, "application/grpc");
    let request = request.version(http::Version::HTTP_2);
    let got = router.oneshot(request.body(Body::empty()).unwrap()).await;
    assert_eq!(got.unwrap().status(), 415, "gRPC on an HTTP path");
}

/// A request with no room now is told to try again, and one that would never
/// fit is told it is too large, so its sender splits it.
#[tokio::test]
async fn a_full_budget_is_a_retry_and_a_budget_too_small_is_a_size() {
    let config = OtlpListenConfig {
        max_body_bytes: 1024,
        max_in_flight_bytes: 64 * 1024,
        ..OtlpListenConfig::default()
    };
    let budget = InFlightBudget::new(64 * 1024).unwrap();
    let router = OtlpService::builder(&config, App(|_| OtlpAnswer::stored()))
        .unwrap()
        .budget(budget.clone())
        .build()
        .router();
    for protocol in PROTOCOLS {
        let (busy, too_large) = match protocol {
            OtlpProtocol::Grpc => (14, 8),
            OtlpProtocol::Http => (503, 413),
        };
        for (body, coding) in [
            (empty_logs(20), None),
            (gzip(&empty_logs(20)), Some("gzip")),
        ] {
            for left in [0, 100, 2000] {
                let held = budget.try_reserve(64 * 1024 - left).unwrap();
                let got = call(router.clone(), logs_request(protocol, &body, coding)).await;
                assert_eq!(got.code, busy, "{protocol:?} {left} left: {got:?}");
                if protocol == OtlpProtocol::Http {
                    assert_eq!(got.headers[RETRY_AFTER], "1", "{left} left");
                }
                drop(held);
            }
            let got = call(router.clone(), logs_request(protocol, &body, coding)).await;
            assert!(matches!(got.code, 0 | 200), "{protocol:?}: {got:?}");
        }
        let got = call(
            router.clone(),
            logs_request(protocol, &empty_logs(400), None),
        )
        .await;
        assert_eq!(got.code, too_large, "{protocol:?}: {got:?}");
        assert_eq!(budget.available(), 64 * 1024, "{protocol:?}");
    }
}

/// A compressed body that names its size takes one buffer, so its text can be
/// nearly all the budget has left beside it.
#[tokio::test]
async fn a_text_of_the_size_it_names_needs_no_room_to_move() {
    const LIMIT: usize = 1 << 20;
    let config = OtlpListenConfig {
        max_body_bytes: LIMIT,
        max_in_flight_bytes: 2 * LIMIT,
        ..OtlpListenConfig::default()
    };
    let budget = InFlightBudget::new(config.max_in_flight_bytes).unwrap();
    let service = OtlpService::builder(&config, App(|_| OtlpAnswer::stored())).unwrap();
    let router = service.budget(budget.clone()).build().router();
    // Six random bits a byte, so it goes as three quarters of its size.
    let mut state = 1_u64;
    let schema_url: String = std::iter::repeat_with(|| {
        state = state.wrapping_mul(0x5851_F42D_4C95_7F2D).wrapping_add(1);
        char::from(b'0' + (state >> 58) as u8)
    })
    .take(1_000_000)
    .collect();
    let plain = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            schema_url,
            ..ResourceLogs::default()
        }],
    }
    .encode_to_vec();
    let bodies = [
        (gzip(&plain), "gzip"),
        #[cfg(feature = "compression")]
        (::zstd::bulk::compress(&plain, 3).unwrap(), "zstd"),
    ];
    for (body, coding) in bodies {
        assert!((2 * LIMIT - body.len()) / 3 * 2 < plain.len(), "{coding}");
        for protocol in PROTOCOLS {
            let got = call(router.clone(), logs_request(protocol, &body, Some(coding))).await;
            assert!(
                matches!(got.code, 0 | 200),
                "{coding}, {protocol:?}: {got:?}"
            );
            assert_eq!(budget.available(), 2 * LIMIT, "{coding}, {protocol:?}");
        }
        // A body whose size lies is still held to what the budget can move.
        if coding == "gzip" {
            let two = [
                gzip(&plain[..plain.len() / 2]),
                gzip(&plain[plain.len() / 2..]),
            ]
            .concat();
            let got = call(
                router.clone(),
                logs_request(PROTOCOLS[1], &two, Some(coding)),
            )
            .await;
            assert_eq!(got.code, 413, "{got:?}");
        }
    }
}

/// The buffer of a text far larger than its body is taken in steps, so under an
/// app's own small budget the text is held to what leaves room to move.
#[cfg(feature = "compression")]
#[tokio::test]
async fn a_text_far_larger_than_its_body_is_held_to_the_room_to_move() {
    const LIMIT: usize = 1 << 20;
    let config = OtlpListenConfig {
        max_body_bytes: LIMIT,
        max_in_flight_bytes: 2 * LIMIT,
        ..OtlpListenConfig::default()
    };
    let plain = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            schema_url: "0".repeat(900_000),
            ..ResourceLogs::default()
        }],
    }
    .encode_to_vec();
    let zstd = ::zstd::bulk::compress(&plain, 3).unwrap();
    for (body, coding) in [(zstd, "zstd"), (gzip(&plain), "gzip")] {
        let service = OtlpService::builder(&config, App(|_| OtlpAnswer::stored())).unwrap();
        let budget = InFlightBudget::new(LIMIT).unwrap();
        let router = service.budget(budget.clone()).build().router();
        let got = call(router, logs_request(PROTOCOLS[1], &body, Some(coding))).await;
        assert_eq!(got.code, 413, "{coding}: {got:?}");
        let text = String::from_utf8_lossy(&got.body);
        assert!(text.contains("once decompressed"), "{coding}: {text}");
        assert_eq!(budget.available(), LIMIT, "{coding}");
    }
}

/// An app's own total, which can turn down one kind of bytes.
#[derive(Debug, Default)]
struct Total {
    held: AtomicUsize,
    most: AtomicUsize,
    turns_down: Mutex<Option<(BytesKind, NoRoom)>>,
    /// Whether it has room for no more than is held once a request shrinks.
    closes: AtomicBool,
}

struct AppHold(Arc<Total>, usize);

impl ByteSource for Arc<Total> {
    fn max_bytes(&self) -> usize {
        self.most.load(Ordering::Relaxed)
    }

    fn available(&self) -> usize {
        self.max_bytes() - self.held.load(Ordering::Relaxed)
    }

    fn open(&self) -> Box<dyn ByteHold> {
        Box::new(AppHold(Arc::clone(self), 0))
    }
}

impl ByteHold for AppHold {
    fn bytes(&self) -> usize {
        self.1
    }

    fn try_grow(&mut self, bytes: usize, kind: BytesKind) -> Result<(), NoRoom> {
        let turns_down = self.0.turns_down.lock().unwrap();
        if let Some((_, why)) = turns_down.as_ref().filter(|(of, _)| *of == kind) {
            return Err(why.clone());
        }
        if self.0.available() < bytes {
            return Err(NoRoom::now("the app is full"));
        }
        self.0.held.fetch_add(bytes, Ordering::Relaxed);
        self.1 += bytes;
        Ok(())
    }

    fn shrink_to(&mut self, bytes: usize) {
        let spare = self.1.saturating_sub(bytes);
        let held = self.0.held.fetch_sub(spare, Ordering::Relaxed) - spare;
        self.1 -= spare;
        if self.0.closes.load(Ordering::Relaxed) {
            self.0.most.store(held, Ordering::Relaxed);
        }
    }
}

impl Drop for AppHold {
    fn drop(&mut self) {
        self.shrink_to(0);
    }
}

/// A budget on an app's own total answers as that says, in its words, and gives
/// back every byte.
#[tokio::test]
async fn a_budget_on_an_apps_total_answers_as_it_says() {
    const MOST: usize = 1024 * 1024;
    let total = Arc::new(Total::default());
    total.most.store(MOST, Ordering::Relaxed);
    let budget = InFlightBudget::from_source(Arc::new(Arc::clone(&total)));
    let seen = Arc::clone(&total);
    let app = App(move |mut request: OtlpRequest| {
        let before = seen.held.load(Ordering::Relaxed);
        assert_eq!(request.in_flight.bytes(), before);
        assert!(before > 0, "a request holds its bytes in the app's total");
        if let Err(answer) = request.reserve(100) {
            return answer;
        }
        assert_eq!(seen.held.load(Ordering::Relaxed), before + 100);
        OtlpAnswer::stored()
    });
    let config = OtlpListenConfig::default();
    let service = OtlpService::builder(&config, app).unwrap();
    let router = service.budget(budget.clone()).build().router();
    let later = NoRoom::Now {
        message: "the app is busy".into(),
        after: Some(Duration::from_millis(6500)),
    };
    // what the app says, the HTTP status, the gRPC code, and the wait in seconds
    let rows = [
        (NoRoom::now("the app is full"), 503, 14, Some(1.0)),
        (later, 503, 14, Some(6.5)),
        (NoRoom::never("over the app's own limit"), 413, 8, None),
    ];
    let logs = empty_logs(20);
    for (protocol, is_grpc) in [(OtlpProtocol::Http, false), (OtlpProtocol::Grpc, true)] {
        for body in [(&logs[..], None), (&gzip(&logs), Some("gzip"))] {
            for kind in [BytesKind::Arrived, BytesKind::ToAllocate] {
                for (why, http, grpc, wait) in &rows {
                    let case = format!("{why:?} for {kind:?} over {protocol:?}, {:?}", body.1);
                    *total.turns_down.lock().unwrap() = Some((kind, why.clone()));
                    let got = call(router.clone(), logs_request(protocol, body.0, body.1)).await;
                    assert_eq!(got.code, if is_grpc { *grpc } else { *http }, "{case}");
                    let (NoRoom::Now { message, .. } | NoRoom::Never { message }) = why;
                    if is_grpc {
                        let status = tonic::Status::from_header_map(&got.headers).unwrap();
                        assert!(status.message().contains(&**message), "{case}: {status:?}");
                        let retry = status.get_details_retry_info();
                        let after = retry.and_then(|retry| retry.retry_delay);
                        assert_eq!(after, wait.map(Duration::from_secs_f64), "{case}");
                    } else {
                        let has = |part: &[u8]| part == message.as_bytes();
                        assert!(got.body.windows(message.len()).any(has), "{case}: {got:?}");
                        let after = got.headers.get(RETRY_AFTER);
                        let after = after.map(|after| after.to_str().unwrap().to_owned());
                        assert_eq!(after, wait.map(|wait| wait.ceil().to_string()), "{case}");
                    }
                    assert_eq!(total.held.load(Ordering::Relaxed), 0, "{case}");
                }
            }
            *total.turns_down.lock().unwrap() = None;
            let got = call(router.clone(), logs_request(protocol, body.0, body.1)).await;
            assert_eq!(got.code, if is_grpc { 0 } else { 200 }, "{got:?}");
            assert_eq!(budget.available(), MOST, "{protocol:?}");
        }
        // The limit moves, and a request over it is a size.
        total.most.store(logs.len(), Ordering::Relaxed);
        let got = call(router.clone(), logs_request(protocol, &logs, None)).await;
        assert!(matches!(got.code, 8 | 413), "{protocol:?}: {got:?}");
        assert_eq!(total.held.load(Ordering::Relaxed), 0, "{protocol:?}");
        // Nothing is left once the body is there, which is no text and a window of
        // 8 MiB.
        #[cfg(feature = "compression")]
        {
            total.most.store(MOST, Ordering::Relaxed);
            total.closes.store(true, Ordering::Relaxed);
            let wide = [0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, 1, 0, 0];
            let got = call(router.clone(), logs_request(protocol, &wide, Some("zstd"))).await;
            assert!(matches!(got.code, 8 | 413), "{protocol:?}: {got:?}");
            total.closes.store(false, Ordering::Relaxed);
        }
        total.most.store(MOST, Ordering::Relaxed);
    }
}

/// Each limit a request can be over is counted under its own reason.
#[test]
fn a_request_over_a_limit_counts_the_limit() {
    let config = OtlpListenConfig {
        max_body_bytes: 64 * 1024,
        max_in_flight_bytes: 128 * 1024,
        max_entries: 1000,
        ..OtlpListenConfig::default()
    };
    let own = OtlpService::new(&config, App(|_| OtlpAnswer::stored()));
    let own = own.unwrap().router();
    // An app's total that has less than one body can be.
    let total = Arc::new(Total::default());
    total.most.store(32 * 1024, Ordering::Relaxed);
    let budget = InFlightBudget::from_source(Arc::new(total));
    let small = OtlpService::builder(&config, App(|_| OtlpAnswer::stored())).unwrap();
    let small = small.budget(budget).build().router();
    let bomb = gzip(&vec![0; 1024 * 1024]);
    for (router, body, coding, reason) in [
        (&own, padded_logs(64 * 1024 + 1), None, "body_bytes"),
        (&own, bomb.clone(), Some("gzip"), "body_bytes"),
        (&own, empty_logs(1200), None, "entries"),
        (&own, empty_logs(900), None, "in_flight_bytes"),
        (&small, bomb, Some("gzip"), "in_flight_bytes"),
    ] {
        for protocol in PROTOCOLS {
            // A compressed body is decoded on a blocking thread, which needs the recorder too.
            let capture: &'static Capture = Box::leak(Box::default());
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .on_thread_start(|| {
                    std::mem::forget(::metrics::set_default_local_recorder(capture));
                })
                .build()
                .unwrap();
            let _recording = ::metrics::set_default_local_recorder(capture);
            let got = runtime.block_on(call(router.clone(), logs_request(protocol, &body, coding)));
            assert!(
                matches!(got.code, 8 | 413),
                "{reason}, {protocol:?}: {got:?}"
            );
            let name = "transport_message_too_large_total";
            let mut series = capture.series();
            series.retain(|series| series.starts_with(name));
            let want = format!("{name}{{transport=\"otlp\",reason=\"{reason}\"}}");
            assert_eq!(series.into_iter().collect::<Vec<_>>(), [&*want]);
            assert_eq!(capture.counted(&want), 1, "{want}, {protocol:?}");
            let answer = String::from_utf8_lossy(&got.body).into_owned()
                + &format!("{:?}", got.headers.get("grpc-message"));
            let answer = answer.replace("%20", " ");
            assert!(answer.contains("too large"), "{protocol:?}: {answer}");
            assert!(!answer.contains("too large: too large"), "{answer}");
        }
    }
}

/// Each answer an app gives, as the sender reads it.
#[tokio::test]
async fn each_answer_reaches_the_sender() {
    type Say = fn() -> OtlpAnswer;
    // the answer, its HTTP status, its gRPC code, and the count stored of 3
    let rows: [(Say, u16, u16, Option<&str>); 5] = [
        (OtlpAnswer::stored, 200, 0, Some("3")),
        (|| OtlpAnswer::partial(1, "one is bad"), 200, 0, Some("2")),
        (
            || OtlpAnswer::busy(Some(Duration::from_millis(1500))),
            503,
            14,
            None,
        ),
        (|| OtlpAnswer::too_large("by half"), 413, 8, None),
        (|| OtlpAnswer::refused("no such site"), 400, 3, None),
    ];
    let config = OtlpListenConfig {
        stored_count: Some(counted()),
        ..OtlpListenConfig::default()
    };
    let name = HeaderName::from_static("x-seen");
    for (say, http, grpc, stored) in rows {
        let header = name.clone();
        let app = App(move |request: OtlpRequest| {
            let seen = request.headers["x-ask"].clone();
            let own = HeaderValue::from_static("13");
            say()
                .header(header.clone(), seen)
                .header(CONTENT_TYPE, own.clone())
                .header(HeaderName::from_static("grpc-status"), own)
        });
        let router = OtlpService::new(&config, app).unwrap().router();
        for (protocol, want) in [(OtlpProtocol::Http, http), (OtlpProtocol::Grpc, grpc)] {
            for is_counted in [true, false] {
                let mut request = logs_request(protocol, &empty_logs(3), None);
                let headers = request.headers_mut();
                headers.insert("x-ask", HeaderValue::from_static("why"));
                if is_counted {
                    headers.insert("x-sent", HeaderValue::from_static("3"));
                }
                let got = call(router.clone(), request).await;
                let case = format!("{:?} over {protocol:?}: {got:?}", say());
                assert_eq!(got.code, want, "{case}");
                assert_eq!(got.headers["x-seen"], "why", "{case}");
                assert_ne!(got.headers[CONTENT_TYPE], "13", "{case}");
                let status = got.headers.get("grpc-status");
                assert!(status.is_none_or(|status| status != "13"), "{case}");
                let count = got.headers.get("x-stored").map(|c| c.to_str().unwrap());
                assert_eq!(count, stored.filter(|_| is_counted), "{case}");
                if http == 503 && protocol == OtlpProtocol::Http {
                    assert_eq!(got.headers[RETRY_AFTER], "2", "1.5 s rounds up");
                }
                if http == 200 {
                    let body = match protocol {
                        OtlpProtocol::Grpc => got.body.slice(5..),
                        OtlpProtocol::Http => got.body.clone(),
                    };
                    let partial = ExportLogsServiceResponse::decode(body)
                        .unwrap()
                        .partial_success
                        .map(|p| (p.rejected_log_records, p.error_message));
                    let want = (stored == Some("2")).then(|| (1, "one is bad".to_string()));
                    assert_eq!(partial, want, "{case}");
                }
            }
        }
    }
}

/// What an app says of a partial success is cut between two characters.
#[tokio::test]
async fn a_long_explanation_is_cut() {
    let app = App(|_| OtlpAnswer::partial(1, format!("a{}", "\u{e9}".repeat(600))));
    let router = OtlpService::new(&OtlpListenConfig::default(), app)
        .unwrap()
        .router();
    let got = call(router, logs_request(OtlpProtocol::Http, b"", None)).await;
    let answer = ExportLogsServiceResponse::decode(got.body).unwrap();
    let said = answer.partial_success.unwrap().error_message;
    assert_eq!(said, format!("a{}", "\u{e9}".repeat(511)));
}

/// OTLP/JSON is read and answered in JSON, for each signal.
#[tokio::test]
async fn json_is_read_and_answered_in_json() {
    let seen: Arc<Mutex<Vec<OtlpExport>>> = Arc::default();
    let taken = Arc::clone(&seen);
    let app = App(move |request: OtlpRequest| {
        taken.lock().unwrap().push(request.export);
        if request.headers.contains_key("x-whole") {
            OtlpAnswer::stored()
        } else {
            OtlpAnswer::partial(1, "bad")
        }
    });
    let router = OtlpService::new(&OtlpListenConfig::default(), app)
        .unwrap()
        .router();
    let attributes = r#""attributes":[{"key":"k","value":{"stringValue":"v {"}}]"#;
    for (path, body, signal, field) in [
        (
            "/v1/logs",
            format!(
                r#"{{"resourceLogs":[{{"scopeLogs":[{{"logRecords":[{{{attributes}}}]}}]}}]}}"#
            ),
            OtlpSignal::Logs,
            "rejectedLogRecords",
        ),
        (
            "/v1/metrics",
            format!(
                r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"m","gauge":{{"dataPoints":[{{"asDouble":1.5,{attributes}}}]}}}}]}}]}}]}}"#
            ),
            OtlpSignal::Metrics,
            "rejectedDataPoints",
        ),
        (
            "/v1/traces",
            format!(
                r#"{{"resourceSpans":[{{"scopeSpans":[{{"spans":[{{"name":"s",{attributes}}}]}}]}}]}}"#
            ),
            OtlpSignal::Traces,
            "rejectedSpans",
        ),
    ] {
        let partial = serde_json::json!({"partialSuccess": {field: "1", "errorMessage": "bad"}});
        for (header, want) in [("x-part", partial), ("x-whole", serde_json::json!({}))] {
            let request = Request::post(path)
                .header(CONTENT_TYPE, "application/json; charset=utf-8")
                .header(header, "")
                .body(Body::from(body.clone()))
                .unwrap();
            let got = call(router.clone(), request).await;
            assert_eq!(got.code, 200, "{path}: {got:?}");
            assert_eq!(got.headers[CONTENT_TYPE], "application/json", "{path}");
            let answer: serde_json::Value = serde_json::from_slice(&got.body).unwrap();
            assert_eq!(answer, want, "{path}");
            let export = seen.lock().unwrap().pop().unwrap();
            assert_eq!((export.signal(), export.len()), (signal, 1), "{path}");
        }
    }
    for content_type in [None, Some("text/plain")] {
        let mut request = Request::post("/v1/logs");
        if let Some(content_type) = content_type {
            request = request.header(CONTENT_TYPE, content_type);
        }
        let got = call(router.clone(), request.body(Body::from("{}")).unwrap()).await;
        assert_eq!(got.code, 415, "{content_type:?}");
    }
}

/// A JSON metric whose number can't be read is rejected, where the decoder would
/// drop the number and say nothing.
#[test]
fn a_json_metric_without_its_number_is_rejected() {
    for (name, data, is_read) in [
        (
            "a number",
            r#","gauge":{"dataPoints":[{"asDouble":1.5}]}"#,
            true,
        ),
        (
            "a whole number",
            r#","sum":{"dataPoints":[{"asInt":"1"}]}"#,
            true,
        ),
        (
            "flagged as none",
            r#","gauge":{"dataPoints":[{"flags":1}]}"#,
            true,
        ),
        (
            "a histogram",
            r#","histogram":{"dataPoints":[{"count":"1"}]}"#,
            true,
        ),
        (
            "NaN",
            r#","gauge":{"dataPoints":[{"asDouble":"NaN"}]}"#,
            false,
        ),
        ("no number", r#","sum":{"dataPoints":[{}]}"#, false),
        (
            "an exemplar with none",
            r#","sum":{"dataPoints":[{"asInt":"1","exemplars":[{}]}]}"#,
            false,
        ),
        ("no data", "", false),
        ("an unknown kind", r#","gage":{"dataPoints":[]}"#, false),
    ] {
        let json = format!(
            r#"{{"resourceMetrics":[{{"scopeMetrics":[{{"metrics":[{{"name":"m"{data}}}]}}]}}]}}"#
        );
        let got = OtlpExport::decode(
            OtlpSignal::Metrics,
            OtlpEncoding::Json,
            json.as_bytes(),
            1000,
        );
        match got {
            Ok(_) => assert!(is_read, "{name}"),
            Err(e) => {
                assert!(!is_read, "{name}: {e}");
                assert!(matches!(e, OtlpDecodeError::Malformed(_)), "{name}: {e}");
            }
        }
    }
}

/// Every message that decodes into a `Vec` entry is counted, whichever signal
/// it is in, and nesting is stopped before the decoder.
#[test]
#[expect(
    clippy::too_many_lines,
    reason = "one request of each signal, with every field"
)]
fn every_repeated_entry_is_counted() {
    // The attribute, the key in its map, and that key's two values.
    const ATTRIBUTE: usize = 4;
    // The resource's block, the scope's block, and an attribute on each.
    const AROUND: usize = 2 + 2 * ATTRIBUTE;
    // A point, its attribute, its exemplar and that one's attribute.
    const POINT: usize = 2 + 2 * ATTRIBUTE;
    let attribute = || KeyValue {
        key: "k".to_string(),
        value: Some(AnyValue {
            value: Some(Value::KvlistValue(KeyValueList {
                values: vec![KeyValue {
                    key: "list".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::ArrayValue(ArrayValue {
                            values: vec![AnyValue::default(); 2],
                        })),
                    }),
                    ..KeyValue::default()
                }],
            })),
        }),
        ..KeyValue::default()
    };
    let resource = Some(Resource {
        attributes: vec![attribute()],
        ..Resource::default()
    });
    let scope = Some(InstrumentationScope {
        attributes: vec![attribute()],
        ..InstrumentationScope::default()
    });

    let logs = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: resource.clone(),
            scope_logs: vec![ScopeLogs {
                scope: scope.clone(),
                log_records: vec![LogRecord {
                    body: attribute().value,
                    attributes: vec![attribute()],
                    ..LogRecord::default()
                }],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    let exemplars = vec![metrics::Exemplar {
        filtered_attributes: vec![attribute()],
        ..metrics::Exemplar::default()
    }];
    let numbers = vec![metrics::NumberDataPoint {
        attributes: vec![attribute()],
        exemplars: exemplars.clone(),
        ..metrics::NumberDataPoint::default()
    }];
    let metric = |data| metrics::Metric {
        metadata: vec![attribute()],
        data: Some(data),
        ..metrics::Metric::default()
    };
    let points = ExportMetricsServiceRequest {
        resource_metrics: vec![metrics::ResourceMetrics {
            resource: resource.clone(),
            scope_metrics: vec![metrics::ScopeMetrics {
                scope: scope.clone(),
                metrics: vec![
                    metric(metrics::metric::Data::Gauge(metrics::Gauge {
                        data_points: numbers.clone(),
                    })),
                    metric(metrics::metric::Data::Sum(metrics::Sum {
                        data_points: numbers,
                        ..metrics::Sum::default()
                    })),
                    metric(metrics::metric::Data::Histogram(metrics::Histogram {
                        data_points: vec![metrics::HistogramDataPoint {
                            attributes: vec![attribute()],
                            exemplars: exemplars.clone(),
                            ..metrics::HistogramDataPoint::default()
                        }],
                        ..metrics::Histogram::default()
                    })),
                    metric(metrics::metric::Data::ExponentialHistogram(
                        metrics::ExponentialHistogram {
                            data_points: vec![metrics::ExponentialHistogramDataPoint {
                                attributes: vec![attribute()],
                                exemplars,
                                ..metrics::ExponentialHistogramDataPoint::default()
                            }],
                            ..metrics::ExponentialHistogram::default()
                        },
                    )),
                    metric(metrics::metric::Data::Summary(metrics::Summary {
                        data_points: vec![metrics::SummaryDataPoint {
                            attributes: vec![attribute()],
                            quantile_values: vec![
                                metrics::summary_data_point::ValueAtQuantile::default();
                                3
                            ],
                            ..metrics::SummaryDataPoint::default()
                        }],
                    })),
                ],
                ..metrics::ScopeMetrics::default()
            }],
            ..metrics::ResourceMetrics::default()
        }],
    };
    let spans = ExportTraceServiceRequest {
        resource_spans: vec![trace::ResourceSpans {
            resource,
            scope_spans: vec![trace::ScopeSpans {
                scope,
                spans: vec![trace::Span {
                    attributes: vec![attribute()],
                    events: vec![trace::span::Event {
                        attributes: vec![attribute()],
                        ..trace::span::Event::default()
                    }],
                    links: vec![trace::span::Link {
                        attributes: vec![attribute()],
                        ..trace::span::Link::default()
                    }],
                    ..trace::Span::default()
                }],
                ..trace::ScopeSpans::default()
            }],
            ..trace::ResourceSpans::default()
        }],
    };
    let metric_entries = 1 + ATTRIBUTE;
    for (signal, body, want) in [
        // The body's map has its key and two values.
        (
            OtlpSignal::Logs,
            logs.encode_to_vec(),
            AROUND + 1 + ATTRIBUTE + (ATTRIBUTE - 1),
        ),
        (
            OtlpSignal::Metrics,
            points.encode_to_vec(),
            AROUND + 5 * metric_entries + 4 * POINT + (1 + ATTRIBUTE + 3),
        ),
        (
            OtlpSignal::Traces,
            spans.encode_to_vec(),
            AROUND + 3 + 3 * ATTRIBUTE,
        ),
    ] {
        let count =
            |max| count_entries(signal, OtlpEncoding::Protobuf, &body, max).map(|e| e.count);
        assert_eq!(count(want), Ok(want), "{signal:?}");
        let over = OtlpDecodeError::TooManyEntries { max: want - 1 };
        assert_eq!(count(want - 1), Err(over), "{signal:?}");
        let export = OtlpExport::decode(signal, OtlpEncoding::Protobuf, &body, want).unwrap();
        assert_eq!(export.signal(), signal);
    }

    // A list of 640 numbers of a byte each, packed, inside four entries.
    let point = metrics::ExponentialHistogramDataPoint {
        positive: Some(metrics::exponential_histogram_data_point::Buckets {
            offset: 0,
            bucket_counts: vec![1; 640],
        }),
        ..metrics::ExponentialHistogramDataPoint::default()
    };
    let histogram = metrics::ExponentialHistogram {
        data_points: vec![point],
        ..metrics::ExponentialHistogram::default()
    };
    let buckets = ExportMetricsServiceRequest {
        resource_metrics: vec![metrics::ResourceMetrics {
            scope_metrics: vec![metrics::ScopeMetrics {
                metrics: vec![metrics::Metric {
                    data: Some(metrics::metric::Data::ExponentialHistogram(histogram)),
                    ..metrics::Metric::default()
                }],
                ..metrics::ScopeMetrics::default()
            }],
            ..metrics::ResourceMetrics::default()
        }],
    }
    .encode_to_vec();
    let got = count_entries(OtlpSignal::Metrics, OtlpEncoding::Protobuf, &buckets, 1000);
    assert_eq!(got.map(|e| e.count), Ok(4 + 640 / 32));

    // The same list with each number in a field of its own: tag 2, a varint.
    let nest = |field: u8, body: &[u8]| {
        let mut out = vec![field << 3 | 2];
        prost::encoding::encode_varint(body.len() as u64, &mut out);
        out.extend_from_slice(body);
        out
    };
    let numbers = [0x10, 1].repeat(640);
    // The request, the resource, the scope, the metric, the histogram, the
    // point, then its positive buckets.
    let unpacked = [8, 1, 10, 2, 2, 1]
        .into_iter()
        .fold(numbers, |inner, field| nest(field, &inner));
    let got = count_entries(OtlpSignal::Metrics, OtlpEncoding::Protobuf, &unpacked, 1000);
    assert_eq!(got.map(|e| e.count), Ok(4 + 640));

    // Objects, lists and each 8 commas, but nothing inside a string.
    for (json, want) in [
        ("{}", 1),
        (r#"{"resourceLogs":[[null,[[null,[[],[],[]]]]]]}"#, 10),
        (r#"{"a":"{[,\"{[,\\","b":"{"}"#, 2),
        (&format!(r#"{{"x":[0{}]}}"#, ",0".repeat(80)), 12),
    ] {
        let got = count_entries(OtlpSignal::Logs, OtlpEncoding::Json, json.as_bytes(), 1000);
        assert_eq!(got.map(|e| e.count), Ok(want), "{json}");
    }

    // Cut off anywhere, in a string and in an escape too.
    let whole = r#"{"resourceLogs":[{"schemaUrl":"a\\b\"","x":[1.5e3,"\u00e9",{}]}]}"#;
    for end in 0..whole.len() {
        let cut = &whole.as_bytes()[..end];
        let got = OtlpExport::decode(OtlpSignal::Logs, OtlpEncoding::Json, cut, 1000);
        assert!(matches!(got, Err(OtlpDecodeError::Malformed(_))), "{end}");
    }

    let json = "[".repeat(100_000);
    let refused = OtlpExport::decode(OtlpSignal::Logs, OtlpEncoding::Json, json.as_bytes(), 10);
    assert!(matches!(refused, Err(OtlpDecodeError::Malformed(_))));
}

/// serde's error shows no character longer than the room kept for it.
#[test]
fn a_quote_fits_whatever_the_character() {
    for character in '\0'..=char::MAX {
        let text = character.to_string();
        let json = serde_json::to_vec(&text).unwrap();
        let shown = format!("{text:?}");
        let room = quoted(&json[1..json.len() - 1]);
        assert!(room >= 3 * (shown.len() - 2), "{shown}");
    }
}

/// A metrics request is as long as its data points, whatever kind they are and
/// however many metrics and scopes hold them.
#[test]
fn a_metrics_request_is_as_long_as_its_points() {
    use metrics::metric::Data;

    let metric = |data| metrics::Metric {
        data,
        ..metrics::Metric::default()
    };
    let scope = |metrics| metrics::ScopeMetrics {
        metrics,
        ..metrics::ScopeMetrics::default()
    };
    let request = ExportMetricsServiceRequest {
        resource_metrics: vec![metrics::ResourceMetrics {
            scope_metrics: vec![
                scope(vec![
                    metric(None),
                    metric(Some(Data::Gauge(metrics::Gauge {
                        data_points: vec![metrics::NumberDataPoint::default()],
                    }))),
                    metric(Some(Data::Sum(metrics::Sum {
                        data_points: vec![metrics::NumberDataPoint::default(); 2],
                        ..metrics::Sum::default()
                    }))),
                    metric(Some(Data::Histogram(metrics::Histogram {
                        data_points: vec![metrics::HistogramDataPoint::default(); 4],
                        ..metrics::Histogram::default()
                    }))),
                ]),
                scope(vec![
                    metric(Some(Data::ExponentialHistogram(
                        metrics::ExponentialHistogram {
                            data_points: vec![metrics::ExponentialHistogramDataPoint::default(); 8],
                            ..metrics::ExponentialHistogram::default()
                        },
                    ))),
                    metric(Some(Data::Summary(metrics::Summary {
                        data_points: vec![metrics::SummaryDataPoint::default(); 16],
                    }))),
                ]),
            ],
            ..metrics::ResourceMetrics::default()
        }],
    };
    assert_eq!(OtlpExport::Metrics(request).len(), 1 + 2 + 4 + 8 + 16);
}

/// The tokens a request may come with, and whose each is, across a change of
/// the file.
#[tokio::test]
async fn a_token_is_matched_and_its_file_read_again() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens");
    let other = dir.path().join("other");
    let (old, new) = ("o".repeat(40), "n".repeat(40));
    crate::tls::test_pki::write(&path, &format!("{old}\n"));
    crate::tls::test_pki::write(&other, &"1".repeat(40));
    let own = "f".repeat(40);
    let configured = [
        ReceiveToken {
            id: "edge".to_string(),
            path: Some(path.clone()),
            ..ReceiveToken::default()
        },
        ReceiveToken {
            id: "hub".to_string(),
            value: Some(own.clone().into()),
            ..ReceiveToken::default()
        },
        ReceiveToken {
            id: "other".to_string(),
            path: Some(other.clone()),
            ..ReceiveToken::default()
        },
    ];
    let tokens = Tokens::new(&configured, Duration::from_nanos(1))
        .unwrap()
        .unwrap();
    let whose = async |token: &str| {
        let mut headers = HeaderMap::new();
        let value = format!("Bearer {token}");
        headers.insert(AUTHORIZATION, value.parse().unwrap());
        tokens.check(&headers).await.ok()
    };
    assert_eq!(whose(&old).await.as_deref(), Some("edge"));
    assert_eq!(whose(&own).await.as_deref(), Some("hub"));
    assert_eq!(whose(&new).await, None);
    assert!(tokens.check(&HeaderMap::new()).await.is_err());

    crate::tls::test_pki::write(&path, &format!("{new}\n\n {old} \n"));
    for token in [&old, &new] {
        assert_eq!(whose(token).await.as_deref(), Some("edge"), "both live");
    }
    crate::tls::test_pki::write(&path, "short");
    crate::tls::test_pki::write(&other, &"2".repeat(40));
    assert_eq!(whose(&new).await.as_deref(), Some("edge"), "a weak file");
    let moved = whose(&"2".repeat(40)).await;
    assert_eq!(moved.as_deref(), Some("other"), "beside a weak file");
    assert_eq!(whose(&"1".repeat(40)).await, None, "beside a weak file");
    crate::tls::test_pki::write(&path, &own);
    assert_eq!(whose(&own).await.as_deref(), Some("hub"), "another's token");
    crate::tls::test_pki::write(&path, &new);
    assert_eq!(whose(&old).await, None, "the old one ends");
    assert_eq!(whose(&new).await.as_deref(), Some("edge"));
}

/// A rotation that half failed and is put back ends the token that went in, and
/// no token is ever two senders'.
#[tokio::test]
async fn a_rotation_put_back_ends_what_it_let_in() {
    let dir = tempfile::tempdir().unwrap();
    let [a, b] = ["a", "b"].map(|id| dir.path().join(id));
    let token = |c: char| c.to_string().repeat(40);
    let put = |path: &std::path::Path, text: &str| crate::tls::test_pki::write(path, text);
    put(&a, &token('1'));
    put(&b, &token('2'));
    let configured = [("a", &a), ("b", &b)].map(|(id, path)| ReceiveToken {
        id: id.to_string(),
        path: Some(path.clone()),
        ..ReceiveToken::default()
    });
    let tokens = Tokens::new(&configured, Duration::from_nanos(1))
        .unwrap()
        .unwrap();
    let whose = async |of: char| {
        let mut headers = HeaderMap::new();
        let value = format!("Bearer {}", token(of));
        headers.insert(AUTHORIZATION, value.parse().unwrap());
        tokens.check(&headers).await.ok().map(|id| id.to_string())
    };

    put(&a, "short");
    put(&b, &token('3'));
    assert_eq!(whose('3').await.as_deref(), Some("b"), "one file is good");
    put(&a, &token('1'));
    put(&b, &token('2'));
    assert_eq!(whose('3').await, None, "both are put back");
    assert_eq!(whose('2').await.as_deref(), Some("b"));

    // The first file takes the token the second had, and still has.
    put(&a, &token('2'));
    put(&b, "short");
    assert_eq!(whose('2').await.as_deref(), Some("b"), "kept by its owner");
    assert_eq!(whose('1').await.as_deref(), Some("a"), "kept as well");
    put(&b, &token('4'));
    assert_eq!(
        whose('2').await.as_deref(),
        Some("a"),
        "once it is given up"
    );
    assert_eq!(whose('1').await, None);

    // Both files change to one token, and the sender that had it keeps it, with
    // another its file has now.
    for (shared, owner, other, kept) in [('4', "b", "a", '2'), ('2', "a", "b", '4')] {
        let both = format!("{}\n{}", token(shared), token('5'));
        for (id, path) in [("a", &a), ("b", &b)] {
            let text = if id == owner { &both } else { &token(shared) };
            put(path, text);
        }
        assert_eq!(whose('5').await.as_deref(), Some(owner), "{shared}");
        assert_eq!(whose(shared).await.as_deref(), Some(owner), "{shared}");
        assert_eq!(whose(kept).await.as_deref(), Some(other), "{shared}");
        put(&a, &token('2'));
        put(&b, &token('4'));
        assert_eq!(whose('4').await.as_deref(), Some("b"), "put back");
    }
}

/// A request without a good token is turned down before its body is read.
#[tokio::test]
async fn a_request_needs_a_token_when_one_is_set() {
    let config = OtlpListenConfig {
        tokens: vec![ReceiveToken {
            id: "edge".to_string(),
            value: Some("t".repeat(40).into()),
            path: None,
        }],
        ..OtlpListenConfig::default()
    };
    let app = App(|request: OtlpRequest| {
        assert_eq!(request.token_id.as_deref(), Some("edge"));
        OtlpAnswer::stored()
    });
    let router = OtlpService::new(&config, app).unwrap().router();
    for (protocol, denied) in [(OtlpProtocol::Http, 401), (OtlpProtocol::Grpc, 16)] {
        for (token, is_good) in [(None, false), (Some("wrong"), false), (Some("good"), true)] {
            let mut request = logs_request(protocol, &empty_logs(1), None);
            if let Some(token) = token {
                let token = token.replace("good", &"t".repeat(40));
                let value = format!("Bearer {token}").parse().unwrap();
                request.headers_mut().insert(AUTHORIZATION, value);
            }
            if !is_good {
                let (parts, ends) = (VecDeque::new(), false);
                request = request.map(|_| Body::new(Parts { parts, ends }));
            }
            let got = call(router.clone(), request).await;
            let is_taken = matches!(got.code, 0 | 200);
            assert_eq!(is_taken, is_good, "{protocol:?} {token:?}: {got:?}");
            assert!(is_taken || got.code == denied, "{protocol:?}: {got:?}");
        }
    }
}

/// The service sits beside another gRPC service on tonic's server, under the
/// app's own TLS, and hands over the certificate each client proved.
#[tokio::test]
async fn an_apps_own_server_mounts_it_and_says_who_the_client_is() {
    use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
    use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
        TraceService, TraceServiceServer,
    };

    struct Beside;

    #[tonic::async_trait]
    impl TraceService for Beside {
        async fn export(
            &self,
            _: tonic::Request<ExportTraceServiceRequest>,
        ) -> Result<
            tonic::Response<
                opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse,
            >,
            tonic::Status,
        > {
            Err(tonic::Status::data_loss("the other service"))
        }
    }

    let seen: Arc<Mutex<Vec<OtlpPeer>>> = Arc::default();
    let taken = Arc::clone(&seen);
    let app = App(move |request: OtlpRequest| {
        taken.lock().unwrap().push(request.peer);
        OtlpAnswer::stored()
    });
    let config = OtlpListenConfig {
        stored_count: Some(counted()),
        ..OtlpListenConfig::default()
    };
    let service = OtlpService::builder(&config, app)
        .unwrap()
        .signals([OtlpSignal::Logs])
        .build();
    let routes =
        tonic::service::Routes::from(service.router()).add_service(TraceServiceServer::new(Beside));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .accept_http1(true)
            .add_routes(routes)
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
    );
    for protocol in PROTOCOLS {
        let sender = OtlpTransport::new(&OtlpConfig {
            endpoint: format!("http://{addr}"),
            protocol,
            stored_count: Some(counted()),
            ..OtlpConfig::default()
        })
        .unwrap();
        let got = sender.send_batch(&[text("{}")]).await;
        assert!(got.is_ok(), "{protocol:?}: {got:?}");
    }
    let mut other = TraceServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    let answer = other.export(ExportTraceServiceRequest::default()).await;
    assert_eq!(answer.unwrap_err().code(), tonic::Code::DataLoss);

    // The certificate a request's server leaves in its extensions.
    seen.lock().unwrap().clear();
    let leaf = TestCa::new("otlp clients").client("agent");
    let certificate = Arc::new(PeerCertificate::read(&leaf.der));
    let mut request = logs_request(OtlpProtocol::Http, &empty_logs(1), None);
    request.extensions_mut().insert(OtlpPeer {
        addr: None,
        certificate: Some(Arc::clone(&certificate)),
    });
    assert_eq!(call(service.router(), request).await.code, 200);
    let peer = seen.lock().unwrap().pop().unwrap();
    assert_eq!(peer.certificate, Some(certificate));
}

tokio::task_local! {
    static SENDER: &'static str;
}

/// What an app's own layer finds of the sender reaches its handler and its
/// budget, in the request and in a task-local, over both protocols.
#[tokio::test]
async fn an_apps_layer_reaches_its_handler() {
    #[derive(Debug, Clone, PartialEq)]
    struct Tenant(&'static str);

    /// Notes whose request each hold is opened for.
    #[derive(Debug, Default)]
    struct Named(Mutex<Vec<&'static str>>, Arc<Total>);

    impl ByteSource for Named {
        fn max_bytes(&self) -> usize {
            self.1.max_bytes()
        }

        fn available(&self) -> usize {
            self.1.available()
        }

        fn open(&self) -> Box<dyn ByteHold> {
            self.0.lock().unwrap().push(SENDER.get());
            self.1.open()
        }
    }

    let named = Arc::new(Named::default());
    named.1.most.store(1024 * 1024, Ordering::Relaxed);
    let app = App(|request: OtlpRequest| {
        assert_eq!(request.extensions.get(), Some(&Tenant("acme")));
        assert_eq!(SENDER.get(), "acme");
        OtlpAnswer::stored()
    });
    let budget = InFlightBudget::from_source(Arc::clone(&named) as Arc<dyn ByteSource>);
    let service = OtlpService::builder(&OtlpListenConfig::default(), app).unwrap();
    let router = service.budget(budget).build().router();
    let router = router.layer(axum::middleware::from_fn(
        |mut request: axum::extract::Request, next: axum::middleware::Next| {
            request.extensions_mut().insert(Tenant("acme"));
            SENDER.scope("acme", next.run(request))
        },
    ));
    let logs = empty_logs(20);
    for protocol in PROTOCOLS {
        // A compressed body is decoded on another thread before the handler runs.
        for (body, coding) in [(&logs, None), (&gzip(&logs), Some("gzip"))] {
            let got = call(router.clone(), logs_request(protocol, body, coding)).await;
            assert!(
                matches!(got.code, 0 | 200),
                "{protocol:?} {coding:?}: {got:?}"
            );
        }
    }
    assert_eq!(*named.0.lock().unwrap(), ["acme"; 4]);
}

/// A receiver with TLS takes a sender on its CA, over both protocols.
#[tokio::test]
async fn a_receiver_with_tls_takes_a_sender_on_its_ca() {
    use crate::tls::{ClientTlsConfig, ServerTlsConfig, TrustChoice};

    let ca = TestCa::new("otlp receiver");
    let leaf = ca.server("receiver");
    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str, contents: &str| {
        let path = dir.path().join(name);
        crate::tls::test_pki::write(&path, contents);
        path
    };
    let cert = path("cert.pem", &leaf.cert_pem);
    let key = path("key.pem", &leaf.key_pem);
    let trusted = path("ca.pem", &ca.pem());
    let receiver = OtlpReceiver::new(&OtlpListenConfig {
        tls: Some(ServerTlsConfig {
            reload_interval_secs: 0,
            ..ServerTlsConfig::from_files(cert, key)
        }),
        ..listening()
    })
    .await
    .unwrap();
    for protocol in PROTOCOLS {
        let sender = OtlpTransport::new(&OtlpConfig {
            endpoint: format!("https://localhost:{}", receiver.local_addr().port()),
            protocol,
            tls: Some(ClientTlsConfig {
                trust: TrustChoice::Bundle,
                ca_paths: vec![trusted.clone()],
                ..ClientTlsConfig::default()
            }),
            connect_to: Some("127.0.0.1".to_string()),
            ..OtlpConfig::default()
        })
        .unwrap();
        let got = sender.send_batch(&[text("{}")]).await;
        assert!(got.is_ok(), "{protocol:?}: {got:?}");
        assert_eq!(receiver.recv(10).await.unwrap().records.len(), 1);
    }
}

/// A receiver whose governor holds intake sheds, and takes nothing.
#[cfg(feature = "governor")]
#[tokio::test]
async fn a_receiver_under_pressure_sheds() {
    use crate::governor::{Hysteresis, Pressure, PressureSource, UnifiedPressure};

    struct Full;

    impl PressureSource for Full {
        fn name(&self) -> &'static str {
            "full"
        }

        fn sample(&self) -> Pressure {
            Pressure::new(1.0)
        }

        fn is_hard(&self) -> bool {
            true
        }
    }

    let band = Hysteresis::new(0.8, 0.7).unwrap();
    let receiver = OtlpReceiver::builder(&listening())
        .pressure(Arc::new(UnifiedPressure::new(vec![Arc::new(Full)], band)))
        .start()
        .await
        .unwrap();
    for protocol in PROTOCOLS {
        let got = sender(protocol, &receiver, Codec::None)
            .send_batch(&[text("{}")])
            .await;
        let wait = Duration::from_secs(1);
        assert!(
            matches!(got, SendResult::RetryAfter(after) if after == wait),
            "{protocol:?}: {got:?}"
        );
    }
    assert_eq!(receiver.recv(10).await.unwrap().records.len(), 0);
}

/// How each kind of body and attribute becomes a payload or a header.
#[test]
fn a_log_record_becomes_a_record() {
    let value = |value| Some(AnyValue { value: Some(value) });
    let map = value(Value::KvlistValue(KeyValueList {
        values: vec![KeyValue {
            key: "a".to_string(),
            value: value(Value::IntValue(1)),
            ..KeyValue::default()
        }],
    }));
    for (body, bytes, kind) in [
        (None, &b""[..], OtlpBodyKind::Empty),
        (
            value(Value::StringValueStrindex(3)),
            b"",
            OtlpBodyKind::Empty,
        ),
        (
            value(Value::StringValue("<13>x".to_string())),
            b"<13>x",
            OtlpBodyKind::Text,
        ),
        (
            value(Value::BytesValue(vec![0, 0xff])),
            &[0, 0xff],
            OtlpBodyKind::Bytes,
        ),
        (map, b"{\"a\":1}", OtlpBodyKind::Structured),
        (
            value(Value::BoolValue(true)),
            b"true",
            OtlpBodyKind::Structured,
        ),
        (
            value(Value::DoubleValue(f64::NAN)),
            b"\"NaN\"",
            OtlpBodyKind::Structured,
        ),
    ] {
        assert_eq!(body_bytes(body), (Bytes::copy_from_slice(bytes), kind));
    }

    let attribute = |key: &str, text: &str| KeyValue {
        key: key.to_string(),
        value: value(Value::StringValue(text.to_string())),
        ..KeyValue::default()
    };
    let request = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: vec![attribute("site", "north"), attribute("hop", "1")],
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![
                    LogRecord {
                        observed_time_unix_nano: 5_000_000,
                        severity_number: 9,
                        attributes: vec![attribute("severity", "mine"), attribute("hop", "2")],
                        trace_id: vec![0xab; 16],
                        ..LogRecord::default()
                    },
                    LogRecord::default(),
                ],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    let records = log_records(request);
    let headers = |record: &Record| -> Vec<String> {
        let pairs = record.headers.iter();
        pairs
            .map(|(name, value)| format!("{name}={}", String::from_utf8_lossy(value)))
            .collect()
    };
    assert_eq!(
        headers(&records[0]),
        [
            format!("{SEVERITY_HEADER}=9"),
            format!("{TRACE_ID_HEADER}={}", "ab".repeat(16)),
            "severity=mine".to_string(),
            "hop=2".to_string(),
            "site=north".to_string(),
        ],
        "the record's own fields, then its attributes, then the resource's"
    );
    assert_eq!(records[0].metadata.timestamp_ms, Some(5));
    assert_eq!(headers(&records[1]), ["site=north", "hop=1"]);
    assert_eq!(records[1].metadata.timestamp_ms, None);
}

/// A record received and sent on keeps its fields, and the attributes that have
/// a field's name.
#[test]
fn a_record_passed_on_keeps_its_fields() {
    let text = |text: &str| {
        Some(AnyValue {
            value: Some(Value::StringValue(text.to_string())),
        })
    };
    // Each value would do for the field.
    let attribute = |(key, value): (&str, &str)| KeyValue {
        key: key.to_string(),
        value: text(value),
        ..KeyValue::default()
    };
    let (other_trace, other_span) = ("12".repeat(16), "34".repeat(8));
    let log = LogRecord {
        time_unix_nano: 5_000_000,
        observed_time_unix_nano: 7,
        severity_number: 13,
        severity_text: "WARN".to_string(),
        body: text("x"),
        attributes: [
            ("severity", "ERROR"),
            ("severity_number", "3"),
            ("time_unix_nano", "9"),
            ("trace_id", &other_trace),
            ("span_id", &other_span),
        ]
        .map(attribute)
        .to_vec(),
        trace_id: vec![0xab; 16],
        span_id: vec![0xcd; 8],
        ..LogRecord::default()
    };
    let request = |log: LogRecord| ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: Some(Resource {
                attributes: [("severity_number", "4"), ("time_unix_nano", "8")]
                    .map(attribute)
                    .to_vec(),
                ..Resource::default()
            }),
            scope_logs: vec![ScopeLogs {
                log_records: vec![log],
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    };
    // The number as given, where the text says it, says another, or says none.
    for (severity_text, severity_number) in [
        ("WARN", 13),
        ("SEVERE", 17),
        ("CRITICAL", 21),
        ("9", 9),
        ("", 5),
    ] {
        let mut log = LogRecord {
            severity_text: severity_text.to_string(),
            severity_number,
            ..log.clone()
        };
        // With its own attributes of those names, then with its resource's alone.
        for attributes in [log.attributes.clone(), Vec::new()] {
            log.attributes = attributes;
            let received = log_records(request(log.clone()));
            let mut want = log.clone();
            if severity_text.is_empty() {
                // The severity header is never left out.
                want.severity_text = severity_number.to_string();
            }
            assert_eq!(super::super::record::log_record(&received[0], 7), want);
        }
    }

    let timeless = LogRecord {
        time_unix_nano: 0,
        observed_time_unix_nano: 0,
        ..log.clone()
    };
    let cost = |log| super::records::records_cost(&request(log)).1;
    assert!(cost(log) > cost(timeless), "the time's header is paid for");
}

/// `recv_limited` ends at the record that takes the payloads to `max_bytes`, and
/// the rest of the request stays for the next.
#[tokio::test]
async fn a_byte_limit_ends_a_recv() {
    let receiver = OtlpReceiver::new(&listening()).await.unwrap();
    let sender = OtlpTransport::new(&OtlpConfig {
        endpoint: format!("http://{}", receiver.local_addr()),
        ..OtlpConfig::default()
    })
    .unwrap();
    let block = vec![text("0123456789"); 5];
    assert!(sender.send_batch(&block).await.is_ok());
    let limits = RecvLimits {
        max_records: 10,
        max_bytes: 25,
    };
    for want in [3, 2, 0] {
        let got = receiver.recv_limited(limits).await.unwrap();
        assert_eq!(got.records.len(), want);
    }
}

/// A full queue, and a request past `max_held_bytes`, are told to try again,
/// and there is room once the app has taken or released what was there.
#[tokio::test]
async fn a_receiver_with_no_room_is_a_retry() {
    let queue = OtlpListenConfig {
        recv_buffer_size: 1,
        ..listening()
    };
    let ceiling = OtlpListenConfig {
        max_held_bytes: 1,
        ..listening()
    };
    for (config, is_armed) in [(queue, false), (ceiling, true)] {
        let receiver = OtlpReceiver::builder(&config)
            .armed(is_armed)
            .start()
            .await
            .unwrap();
        let sender = OtlpTransport::new(&OtlpConfig {
            endpoint: format!("http://{}", receiver.local_addr()),
            ..OtlpConfig::default()
        })
        .unwrap();
        let block = [text("{}")];
        let is_retry = async || {
            let got = sender.send_batch(&block).await;
            matches!(got, SendResult::RetryAfter(wait) if wait == Duration::from_secs(1))
        };
        if is_armed {
            let serving = async {
                let mut tokens = Vec::new();
                while tokens.is_empty() {
                    tokens = receiver.recv(1).await.unwrap().commit_tokens;
                }
                assert!(is_retry().await, "the first one is held");
                let stored = DeliveryStatus::Delivered;
                receiver.release(&tokens, stored).await.unwrap();
            };
            let (first, ()) = tokio::join!(sender.send_batch(&block), serving);
            assert!(first.is_ok(), "{first:?}");
        } else {
            assert!(sender.send_batch(&block).await.is_ok());
            assert!(is_retry().await, "the first one is queued");
            let nothing = reqwest::Client::new()
                .post(format!("http://{}/v1/logs", receiver.local_addr()))
                .header(CONTENT_TYPE, "application/x-protobuf")
                .body(empty_logs(0))
                .send();
            assert_eq!(nothing.await.unwrap().status(), 200, "it needs no room");
            assert_eq!(receiver.recv(1).await.unwrap().records.len(), 1);
            assert!(sender.send_batch(&block).await.is_ok());
        }
    }
}

/// A config that could never work is refused when the listener is built.
#[tokio::test]
async fn a_config_that_cannot_work_is_refused() {
    let counting = OtlpListenConfig {
        stored_count: Some(counted()),
        ..listening()
    };
    let off = AcknowledgementsConfig::new(false);
    let built = OtlpReceiver::builder(&counting).acknowledgements(off);
    let receiver = OtlpReceiver::new(&counting).await.unwrap();
    for refused in [
        built.start().await.err(),
        receiver.with_acknowledgements(off).err(),
    ] {
        let refused = refused.expect("no answer would have a count").to_string();
        assert!(
            refused.contains("needs acknowledgements.enabled"),
            "{refused}"
        );
    }

    let token = |id: &str, value: Option<&str>, path: Option<&str>| ReceiveToken {
        id: id.to_string(),
        value: value.map(|v| v.to_string().into()),
        path: path.map(Into::into),
    };
    let long = "t".repeat(40);
    let with = |change: &dyn Fn(&mut OtlpListenConfig)| {
        let mut config = listening();
        change(&mut config);
        config
    };
    for (config, says) in [
        (with(&|c| c.address = "nowhere".to_string()), "nowhere"),
        (with(&|c| c.max_body_bytes = 0), "max_body_bytes"),
        (with(&|c| c.max_entries = 0), "max_entries"),
        (with(&|c| c.max_hold_ms = 0), "max_hold_ms"),
        (with(&|c| c.max_body_bytes = 5 << 30), "gRPC message"),
        (
            with(&|c| c.max_in_flight_bytes = 2 * c.max_body_bytes - 1),
            "max_in_flight_bytes",
        ),
        (with(&|c| c.recv_buffer_size = 0), "recv_buffer_size"),
        (
            with(&|c| c.recv_buffer_size = usize::MAX),
            "recv_buffer_size",
        ),
        (
            with(&|c| c.tokens = vec![token("", Some(&long), None)]),
            "id is empty",
        ),
        (
            with(&|c| c.tokens = vec![token("a", None, None)]),
            "one of value and path",
        ),
        (
            with(&|c| c.tokens = vec![token("a", Some(&long), Some("/x"))]),
            "one of value and path",
        ),
        (
            with(&|c| c.tokens = vec![token("a", Some(" \n"), None)]),
            "it is empty",
        ),
        (
            with(&|c| c.tokens = vec![token("a", None, Some("/no/such/file"))]),
            "/no/such/file",
        ),
        (
            with(&|c| {
                c.tokens = vec![token("a", Some(&long), None), token("b", Some(&long), None)];
            }),
            "\"a\" has the same token",
        ),
        (
            with(&|c| {
                c.stored_count = Some(StoredCount {
                    sent_header: "a b".to_string(),
                    ..counted()
                });
            }),
            "sent_header",
        ),
    ] {
        let error = OtlpReceiver::new(&config)
            .await
            .err()
            .map(|e| e.to_string());
        assert!(
            error.as_ref().is_some_and(|e| e.contains(says)),
            "{says}: {error:?}"
        );
    }

    let least = with(&|c| c.max_in_flight_bytes = 2 * c.max_body_bytes);
    assert!(OtlpReceiver::new(&least).await.is_ok());

    let open = OtlpListenConfig {
        address: "0.0.0.0:4317".to_string(),
        ..OtlpListenConfig::default()
    };
    assert!(open.listen_address(false).is_ok());
    let refused = open.listen_address(true).unwrap_err().to_string();
    assert!(refused.contains("allow_insecure_transport"), "{refused}");
}

/// An inbound filter keeps a record from the app, and what it dropped still
/// ends the sender's send once released.
#[tokio::test]
async fn a_filtered_record_is_released_with_the_rest() {
    use crate::transport::filter::{FilterAction, FilterRule};

    let rule = |status: &str, action| FilterRule {
        expression: format!(r#"status == "{status}""#),
        action,
    };
    let receiver = OtlpReceiver::builder(&OtlpListenConfig {
        filters_in: vec![
            rule("drop", FilterAction::Drop),
            rule("dead", FilterAction::Dlq),
        ],
        stored_count: Some(counted()),
        ..listening()
    })
    .armed(true)
    .start()
    .await
    .unwrap();
    let sender = sender(OtlpProtocol::Grpc, &receiver, Codec::None);
    let block = ["keep", "drop", "dead"].map(|s| text(&format!(r#"{{"status":"{s}"}}"#)));
    let taking = async {
        let mut batch = receiver.recv(10).await.unwrap();
        while batch.is_empty() {
            batch = receiver.recv(10).await.unwrap();
        }
        let kept: Vec<Bytes> = batch.records.iter().map(|r| r.payload.clone()).collect();
        assert_eq!(kept, [&br#"{"status":"keep"}"#[..]]);
        assert_eq!(batch.dlq_entries.len(), 1);
        assert_eq!(batch.commit_tokens.len(), 3, "every record's token");
        receiver
            .release(&batch.commit_tokens, DeliveryStatus::Delivered)
            .await
            .unwrap();
    };
    let both = async { tokio::join!(sender.send_batch(&block), taking) };
    let (sent, ()) = tokio::time::timeout(Duration::from_secs(20), both)
        .await
        .expect("the send is answered");
    assert!(sent.is_ok(), "{sent:?}");
}
