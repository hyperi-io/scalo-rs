// Project:   scalo
// File:      crates/scalo-bench/benches/receive/requests.rs
// Purpose:   Ready-made requests, the client that sends them and the receivers they go to
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A request is built once and its bytes sent as they are, so the client costs the
//! same whichever receiver answers.

use std::collections::HashMap;
use std::future::{Future, ready};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use bytes::{BufMut as _, Bytes, BytesMut};
use http_body_util::{BodyExt as _, Full};
use hyper::client::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use scalo::framing::FramingConfig;
use scalo::http_server::{HttpServer, HttpServerConfig, Refusal, Router};
use scalo::transport::grpc::batch::records_to_proto;
use scalo::transport::grpc::proto::{Format, PushRequest};
use scalo::transport::otlp::proto::common::v1::{AnyValue, any_value::Value};
use scalo::transport::otlp::proto::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use scalo::transport::otlp::{ExportLogsServiceRequest, OtlpListenConfig, OtlpReceiver};
use scalo::transport::vector_compat::json_to_event_wrapper;
use scalo::transport::vector_compat::proto::vector::PushEventsRequest;
use scalo::transport::{
    GrpcConfig, GrpcTransport, HttpTransport, HttpTransportConfig, PayloadFormat, Record,
    RecordHandler, RecordMeta, RecordRequest, RecordService, TransportReceiver as _,
};
use tokio::net::TcpStream;

/// The most records one `recv` gives.
const MOST: usize = 10_000;

/// The time each record carries.
const TIME_MS: i64 = 1_765_447_200_000;

/// What a request is, and so which receiver takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The native protocol's single record.
    Push,
    /// The native protocol's batch.
    RouteBatch,
    Vector,
    OtlpGrpc,
    OtlpHttp,
    /// HTTP ingest of newline-delimited JSON.
    Ingest,
    /// The native batch, to an app's own handler on an [`HttpServer`].
    Service,
}

impl Kind {
    pub const fn name(self) -> &'static str {
        match self {
            Self::Push => "push",
            Self::RouteBatch => "route_batch",
            Self::Vector => "vector",
            Self::OtlpGrpc => "otlp_grpc",
            Self::OtlpHttp => "otlp_http",
            Self::Ingest => "ingest",
            Self::Service => "service",
        }
    }

    const fn is_grpc(self) -> bool {
        !matches!(self, Self::OtlpHttp | Self::Ingest)
    }

    const fn path(self) -> &'static str {
        match self {
            Self::Push => "/scalo.transport.v1.Transport/Push",
            Self::RouteBatch | Self::Service => "/scalo.transport.v1.Transport/RouteBatch",
            Self::Vector => "/vector.Vector/PushEvents",
            Self::OtlpGrpc => "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
            Self::OtlpHttp => "/v1/logs",
            Self::Ingest => "/ingest",
        }
    }

    const fn content_type(self) -> &'static str {
        match self {
            Self::OtlpHttp => "application/x-protobuf",
            Self::Ingest => "application/x-ndjson",
            Self::Push | Self::RouteBatch | Self::Vector | Self::OtlpGrpc | Self::Service => {
                "application/grpc"
            }
        }
    }

    /// The body that carries `lines`.
    fn body(self, lines: &[Vec<u8>]) -> Bytes {
        let message: Vec<u8> = match self {
            Self::Push => PushRequest {
                payload: Bytes::from(lines[0].clone()),
                format: Format::Json.into(),
                metadata: HashMap::new(),
            }
            .encode_to_vec(),
            Self::RouteBatch | Self::Service => {
                records_to_proto(lines.iter().map(|line| record(line)).collect()).encode_to_vec()
            }
            Self::Vector => {
                let json = |line: &Vec<u8>| serde_json::from_slice(line).expect("a JSON line");
                let events = lines.iter().map(|line| json_to_event_wrapper(&json(line)));
                PushEventsRequest {
                    events: events.collect(),
                }
                .encode_to_vec()
            }
            Self::OtlpGrpc | Self::OtlpHttp => export(lines).encode_to_vec(),
            Self::Ingest => [lines.join(&b'\n'), b"\n".to_vec()].concat(),
        };
        if !self.is_grpc() {
            return Bytes::from(message);
        }
        let mut framed = BytesMut::with_capacity(message.len() + 5);
        framed.put_u8(0);
        framed.put_u32(u32::try_from(message.len()).expect("a small message"));
        framed.put_slice(&message);
        framed.freeze()
    }
}

fn record(line: &[u8]) -> Record {
    Record {
        payload: Bytes::copy_from_slice(line),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: Some(TIME_MS),
            format: PayloadFormat::Json,
        },
    }
}

fn export(lines: &[Vec<u8>]) -> ExportLogsServiceRequest {
    let row = |line: &Vec<u8>| LogRecord {
        time_unix_nano: TIME_MS.unsigned_abs() * 1_000_000,
        body: Some(AnyValue {
            value: Some(Value::StringValue(
                String::from_utf8(line.clone()).expect("a UTF-8 line"),
            )),
        }),
        ..LogRecord::default()
    };
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: lines.iter().map(row).collect(),
                ..ScopeLogs::default()
            }],
            ..ResourceLogs::default()
        }],
    }
}

/// One request's bytes.
#[derive(Clone)]
pub struct Ready {
    kind: Kind,
    uri: String,
    host: String,
    body: Bytes,
}

impl Ready {
    pub fn new(kind: Kind, to: SocketAddr, lines: &[Vec<u8>]) -> Self {
        // An HTTP/2 request names its host in the URI, an HTTP/1 one in a header.
        let uri = if kind.is_grpc() {
            format!("http://{to}{}", kind.path())
        } else {
            kind.path().to_string()
        };
        Self {
            kind,
            uri,
            host: to.to_string(),
            body: kind.body(lines),
        }
    }

    fn request(&self) -> hyper::Request<Full<Bytes>> {
        let request =
            hyper::Request::post(&*self.uri).header("content-type", self.kind.content_type());
        let request = if self.kind.is_grpc() {
            request.header("te", "trailers")
        } else {
            request.header("host", &*self.host)
        };
        request
            .body(Full::new(self.body.clone()))
            .expect("a valid request")
    }
}

/// One connection.
pub enum Client {
    Http1(http1::SendRequest<Full<Bytes>>),
    Http2(http2::SendRequest<Full<Bytes>>),
}

impl Client {
    pub async fn connect(kind: Kind, to: SocketAddr) -> Self {
        let socket = TcpStream::connect(to).await.expect("connect");
        socket.set_nodelay(true).expect("nodelay");
        let io = TokioIo::new(socket);
        if kind.is_grpc() {
            let (client, connection) = http2::handshake(TokioExecutor::new(), io)
                .await
                .expect("an HTTP/2 handshake");
            tokio::spawn(connection);
            Self::Http2(client)
        } else {
            let (client, connection) = http1::handshake(io).await.expect("an HTTP/1 handshake");
            tokio::spawn(connection);
            Self::Http1(client)
        }
    }

    /// Send `ready` and read its answer.
    ///
    /// # Panics
    ///
    /// When it isn't a success.
    pub async fn send(&mut self, ready: &Ready) {
        let request = ready.request();
        let response = match self {
            Self::Http1(client) => {
                client.ready().await.expect("an open connection");
                client.send_request(request).await
            }
            Self::Http2(client) => client.send_request(request).await,
        };
        let (head, body) = response.expect("an answer").into_parts();
        assert_eq!(head.status, 200, "{:?}", ready.kind);
        let body = body.collect().await.expect("a whole answer");
        if ready.kind.is_grpc() {
            let trailers = body.trailers().unwrap_or(&head.headers);
            let status = trailers.get("grpc-status").map(|status| status.as_bytes());
            assert_eq!(status, Some(&b"0"[..]), "{:?}: {trailers:?}", ready.kind);
        }
    }
}

/// A production receiver.
#[expect(clippy::large_enum_variant, reason = "a run makes one")]
pub enum Receiver {
    Grpc(GrpcTransport),
    Otlp(OtlpReceiver),
    Http(HttpTransport),
    Service(Arc<Kept>),
}

/// An app's handler, which keeps each request's records for `take`.
#[derive(Default)]
pub struct Kept(Mutex<Vec<Record>>);

impl RecordHandler for Kept {
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send {
        *self.0.lock().expect("a lock") = request.records;
        ready(Ok(()))
    }
}

async fn serve(kept: &Arc<Kept>) -> SocketAddr {
    let free = std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    let at = free.local_addr().expect("an address");
    drop(free);
    let server = HttpServer::new(HttpServerConfig::new(at.to_string()))
        .service(RecordService::native(Arc::clone(kept)))
        .serve_with_handle(Router::new());
    let (handle, serving) = server.await.expect("a server");
    tokio::spawn(async move {
        let _handle = handle;
        serving.await
    });
    at
}

impl Receiver {
    /// Start the one that takes `kind`, on a free port of loopback.
    ///
    /// # Panics
    ///
    /// When it doesn't start.
    pub async fn start(kind: Kind) -> (Self, SocketAddr) {
        let any = "127.0.0.1:0";
        match kind {
            Kind::Push | Kind::RouteBatch | Kind::Vector => {
                let config = GrpcConfig::server(any).with_vector_compat();
                let receiver = GrpcTransport::new(&config).await.expect("a gRPC receiver");
                let at = receiver.local_addr().expect("an address");
                (Self::Grpc(receiver), at)
            }
            Kind::OtlpGrpc | Kind::OtlpHttp => {
                let config = OtlpListenConfig {
                    address: any.into(),
                    ..OtlpListenConfig::default()
                };
                let receiver = OtlpReceiver::new(&config).await.expect("an OTLP receiver");
                let at = receiver.local_addr();
                (Self::Otlp(receiver), at)
            }
            Kind::Service => {
                let kept = Arc::<Kept>::default();
                let at = serve(&kept).await;
                (Self::Service(kept), at)
            }
            Kind::Ingest => {
                let config = HttpTransportConfig {
                    listen: Some(any.into()),
                    recv_path: kind.path().into(),
                    framing: FramingConfig {
                        framing_type: "ndjson".into(),
                        ..FramingConfig::default()
                    },
                    ..HttpTransportConfig::default()
                };
                let receiver = HttpTransport::new(&config).await.expect("an HTTP receiver");
                let at = receiver.local_addr().expect("an address");
                (Self::Http(receiver), at)
            }
        }
    }

    /// The records that have come.
    ///
    /// # Panics
    ///
    /// When the receiver failed.
    pub async fn take(&self) -> Vec<Record> {
        match self {
            Self::Grpc(receiver) => receiver.recv(MOST).await.expect("records").records,
            Self::Otlp(receiver) => receiver.recv(MOST).await.expect("records").records,
            Self::Http(receiver) => receiver.recv(MOST).await.expect("records").records,
            Self::Service(kept) => std::mem::take(&mut *kept.0.lock().expect("a lock")),
        }
    }
}
