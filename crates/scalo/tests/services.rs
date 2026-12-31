// Project:   scalo
// File:      crates/scalo/tests/services.rs
// Purpose:   An app's own HTTP and gRPC services on one HttpServer
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A webhook with a signature over its body, a gRPC service with a sign-in and a
//! plain route, all on one port. Each service answers a refusal in its own form.
#![cfg(feature = "transport-otlp")]

use std::fmt::Write as _;
use std::future::ready;
use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::hmac;
use bytes::Bytes;
use http::StatusCode;
use http::request::Parts;
use http_body_util::StreamBody;
use hyper::body::Frame;
use scalo::http_server::inbound::{BearerTokens, SignedRequest};
use scalo::http_server::{
    Asked, HttpServer, HttpServerConfig, IntoResponse as _, Json, Refusal, Response, Router,
    Service, ServiceLimits, State, Whole, get, post,
};
use scalo::transport::otlp::proto::collector::logs::v1::logs_service_client::LogsServiceClient;
use scalo::transport::otlp::proto::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use scalo::transport::otlp::proto::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use scalo::transport::otlp::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use scalo::transport::otlp::proto::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use tonic::Code;

const SECRET: &[u8] = b"a-shared-secret-of-the-hook";
const TOKEN: &str = "a-token-for-the-grpc-service";
const MOST: usize = 1024;

/// Takes a signed body and answers with its length once decompressed.
struct Hook {
    signature: SignedRequest,
}

impl Service for Hook {
    fn name(&self) -> &'static str {
        "hook"
    }

    fn routes(self: Arc<Self>) -> Router {
        Router::new().route("/hook", post(take)).with_state(self)
    }

    fn limits(&self) -> ServiceLimits {
        let mut limits = ServiceLimits::default();
        limits.max_body_bytes = MOST;
        limits.max_requests = Some(1);
        limits.timeout = Some(Duration::from_millis(500));
        limits
    }

    fn refuse(&self, asked: &Asked, refusal: &Refusal) -> Response {
        let body = serde_json::json!({"error": refusal.message(), "at": asked.uri().path()});
        (refusal.answer(asked).status(), Json(body)).into_response()
    }
}

async fn take(State(hook): State<Arc<Hook>>, whole: Whole) -> Result<String, Refusal> {
    let header = |name| whole.head.headers.get(name).and_then(|v| v.to_str().ok());
    let (signature, timestamp) = (header("x-signature"), header("x-timestamp"));
    hook.signature
        .verify(signature, timestamp, "POST", "/hook", &whole.body)?;
    let whole = whole.plain().await?;
    if &whole.body[..] == b"slow" {
        std::future::pending::<()>().await;
    }
    Ok(whole.body.len().to_string())
}

/// Answers with the caller its sign-in found.
struct Logs {
    tokens: BearerTokens,
}

#[derive(Clone)]
struct Caller(&'static str);

impl Service for Logs {
    fn name(&self) -> &'static str {
        "logs"
    }

    fn routes(self: Arc<Self>) -> Router {
        tonic::service::Routes::from(Router::new())
            .add_service(LogsServiceServer::from_arc(self))
            .into_axum_router()
    }

    fn sign_in(&self, head: &mut Parts) -> impl Future<Output = Result<(), Refusal>> + Send {
        let presented = head.headers.get(http::header::AUTHORIZATION);
        let presented = presented.and_then(|value| value.to_str().ok());
        let verified = self.tokens.verify(presented).map_err(Refusal::from);
        ready(verified.map(|()| {
            head.extensions.insert(Caller("the caller"));
        }))
    }
}

#[tonic::async_trait]
impl LogsService for Logs {
    async fn export(
        &self,
        request: tonic::Request<ExportLogsServiceRequest>,
    ) -> Result<tonic::Response<ExportLogsServiceResponse>, tonic::Status> {
        let Caller(name) = request.extensions().get().expect("a caller signed in");
        Ok(tonic::Response::new(ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 0,
                error_message: (*name).to_string(),
            }),
        }))
    }
}

/// The address of a server with both services and a plain route.
async fn serve() -> SocketAddr {
    let address = SocketAddr::from(([127, 0, 0, 1], scalo_testkit::free_port()));
    let server = HttpServer::new(HttpServerConfig::new(address.to_string()))
        .service(Hook {
            signature: SignedRequest::new(SECRET, Duration::from_secs(300)),
        })
        .service(Logs {
            tokens: BearerTokens::new([TOKEN]),
        });
    let app = Router::new().route("/plain", get(|| async { "plain" }));
    let (handle, serving) = server.serve_with_handle(app).await.expect("it starts");
    tokio::spawn(async move {
        let _handle = handle;
        serving.await
    });
    address
}

fn signed(client: &reqwest::Client, url: &str, body: &[u8]) -> reqwest::RequestBuilder {
    let now = std::time::UNIX_EPOCH.elapsed().expect("a clock").as_secs();
    let key = hmac::Key::new(hmac::HMAC_SHA256, SECRET);
    let mut context = hmac::Context::with_key(&key);
    context.update(format!("{now}.POST /hook.").as_bytes());
    context.update(body);
    let mut tag = String::new();
    for byte in context.sign().as_ref() {
        write!(tag, "{byte:02x}").expect("a string");
    }
    client
        .post(url)
        .header("x-timestamp", now)
        .header("x-signature", tag)
        .body(body.to_vec())
}

fn gzip(text: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(text).expect("written");
    encoder.finish().expect("finished")
}

#[tokio::test]
async fn a_webhook_checks_the_body_as_sent_and_refuses_in_its_own_form() {
    let url = format!("http://{}/hook", serve().await);
    let client = reqwest::Client::builder().no_proxy().build().expect("one");
    let small = gzip(&[b'x'; MOST]);
    let bomb = gzip(&[b'x'; MOST + 1]);
    let zipped = |body: &[u8]| signed(&client, &url, body).header("content-encoding", "gzip");
    let part = |len| Ok::<_, std::convert::Infallible>(Frame::data(Bytes::from(vec![b'x'; len])));
    let parts = StreamBody::new(tokio_stream::iter([part(MOST), part(1)]));
    let cases = [
        ("signed", signed(&client, &url, b"hello"), 200, "5"),
        ("gzip", zipped(&small), 200, "1024"),
        (
            "unsigned",
            client.post(&url).body("hello"),
            401,
            "credential",
        ),
        (
            "changed",
            signed(&client, &url, b"hello").body("jello"),
            401,
            "credential",
        ),
        (
            "too long",
            signed(&client, &url, &[b'x'; MOST + 1]),
            413,
            "max_body_bytes",
        ),
        (
            "too long with no length",
            signed(&client, &url, &[b'x'; MOST + 1]).body(reqwest::Body::wrap(parts)),
            413,
            "max_body_bytes",
        ),
        ("a bomb", zipped(&bomb), 413, "once decompressed"),
        (
            "br",
            signed(&client, &url, b"x").header("content-encoding", "br"),
            415,
            "compression",
        ),
        ("damaged", zipped(b"not gzip"), 400, "gzip body"),
        ("slow", signed(&client, &url, b"slow"), 503, "took too long"),
        // The one place is free again.
        ("after it", signed(&client, &url, b"hello"), 200, "5"),
    ];
    for (name, request, status, said) in cases {
        let answer = request.send().await.expect(name);
        assert_eq!(answer.status().as_u16(), status, "{name}");
        let text = answer.text().await.expect(name);
        assert!(text.contains(said), "{name}: {text}");
        if status != 200 {
            let body: serde_json::Value = serde_json::from_str(&text).expect(name);
            assert_eq!(body["at"], "/hook", "{name}");
        }
    }
}

#[tokio::test]
async fn a_grpc_service_signs_its_callers_in_beside_plain_routes() {
    let address = serve().await;
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("an address")
        .connect()
        .await
        .expect("it answers");
    let mut client = LogsServiceClient::new(channel.clone());
    for (token, want) in [
        (Some(TOKEN), Ok("the caller")),
        (Some("another"), Err(Code::Unauthenticated)),
        (None, Err(Code::Unauthenticated)),
    ] {
        let mut request = tonic::Request::new(ExportLogsServiceRequest::default());
        if let Some(token) = token {
            let value = format!("Bearer {token}").parse().expect("text");
            request.metadata_mut().insert("authorization", value);
        }
        let got = client.export(request).await;
        match (got, want) {
            (Ok(got), Ok(name)) => {
                let said = got.into_inner().partial_success.expect("a caller");
                assert_eq!(said.error_message, name);
            }
            (Err(status), Err(code)) => {
                assert_eq!(status.code(), code);
                assert!(status.message().contains("credential"), "{status}");
            }
            (got, _) => panic!("{token:?}: {got:?}"),
        }
    }
    // A method nobody serves.
    let mut metrics = MetricsServiceClient::new(channel);
    let status = metrics
        .export(tonic::Request::new(ExportMetricsServiceRequest::default()))
        .await;
    assert_eq!(
        status.expect_err("no such service").code(),
        Code::Unimplemented
    );

    let client = reqwest::Client::builder().no_proxy().build().expect("one");
    for (path, status) in [
        ("plain", StatusCode::OK),
        ("livez", StatusCode::OK),
        ("none", StatusCode::NOT_FOUND),
    ] {
        let answer = client.get(format!("http://{address}/{path}")).send().await;
        assert_eq!(answer.expect(path).status(), status, "{path}");
    }
}
