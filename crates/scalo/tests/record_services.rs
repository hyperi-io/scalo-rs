// Project:   scalo
// File:      crates/scalo/tests/record_services.rs
// Purpose:   An app's record handler behind the native and Vector protocols
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One handler takes records from `GrpcTransport` and from a Vector sink on one
//! port, and each sender reads a refusal as it does a `GrpcTransport` receiver's.
#![cfg(feature = "transport-grpc-vector-compat")]

use std::future::ready;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use http::request::Parts;
use parking_lot::Mutex;
use scalo::http_server::inbound::{BearerTokens, Rejection};
use scalo::http_server::{
    Asked, HttpServer, HttpServerConfig, Refusal, Response, Router, Service, ServiceLimits,
};
use scalo::transport::grpc::proto;
use scalo::transport::grpc::proto::transport_client::TransportClient;
use scalo::transport::{
    GrpcConfig, GrpcTransport, PayloadFormat, Record, RecordHandler, RecordMeta, RecordRequest,
    RecordService, SendResult, TransportSender as _, VectorCompatClient,
};
use tonic::Code;

const TOKEN: &str = "a-token-for-the-record-service";

/// Keeps what it takes, or turns it down as told.
#[derive(Default)]
struct Store {
    taken: Mutex<Vec<RecordRequest>>,
    refusal: Mutex<Option<Refusal>>,
    ready: AtomicBool,
}

impl RecordHandler for Store {
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send {
        if let Some(refusal) = self.refusal.lock().clone() {
            return ready(Err(refusal));
        }
        self.taken.lock().push(request);
        ready(Ok(()))
    }

    fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }
}

/// `S`, for senders with the token.
struct SignedIn<S> {
    service: S,
    tokens: BearerTokens,
}

#[derive(Debug, Clone, PartialEq)]
struct Caller(&'static str);

impl<S: Service + Clone> Service for SignedIn<S> {
    fn name(&self) -> &'static str {
        self.service.name()
    }

    fn routes(self: Arc<Self>) -> Router {
        Arc::new(self.service.clone()).routes()
    }

    fn limits(&self) -> ServiceLimits {
        self.service.limits()
    }

    fn sign_in(&self, head: &mut Parts) -> impl Future<Output = Result<(), Refusal>> + Send {
        let presented = head.headers.get(http::header::AUTHORIZATION);
        let presented = presented.and_then(|value| value.to_str().ok());
        let verified = self.tokens.verify(presented).map_err(Refusal::from);
        ready(verified.map(|()| {
            head.extensions.insert(Caller("a site"));
        }))
    }

    fn refuse(&self, asked: &Asked, refusal: &Refusal) -> Response {
        self.service.refuse(asked, refusal)
    }
}

async fn serve(server: impl FnOnce(HttpServer) -> HttpServer) -> SocketAddr {
    let address = SocketAddr::from(([127, 0, 0, 1], scalo_testkit::free_port()));
    let server = server(HttpServer::new(HttpServerConfig::new(address.to_string())));
    let serving = server.serve_with_handle(Router::new()).await;
    let (handle, serving) = serving.expect("it starts");
    tokio::spawn(async move {
        let _handle = handle;
        serving.await
    });
    address
}

/// A port with both protocols in front of `store`, 64 KiB a message at most.
async fn both(store: &Arc<Store>) -> SocketAddr {
    let mut limits = ServiceLimits::default();
    limits.max_body_bytes = 64 * 1024;
    let native = RecordService::native(Arc::clone(store)).with_limits(limits.clone());
    let vector = RecordService::vector(Arc::clone(store)).with_limits(limits);
    serve(|server| server.service(native).service(vector)).await
}

fn record(key: Option<&str>, payload: impl Into<bytes::Bytes>) -> Record {
    Record {
        payload: payload.into(),
        key: key.map(Arc::from),
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: Some(7),
            format: PayloadFormat::Auto,
        },
    }
}

#[tokio::test]
async fn one_handler_takes_records_from_both_protocols() {
    let store = Arc::new(Store::default());
    let address = both(&store).await;
    let sender = GrpcTransport::new(&GrpcConfig::client(&format!("http://{address}")))
        .await
        .expect("a sender");
    let mut sent = [record(Some("land"), "{\"a\":1}"), record(None, "[2]")];
    sent[0].headers = vec![(Arc::from("site"), bytes::Bytes::from_static(b"one"))];
    assert!(sender.send_batch(&sent).await.is_ok());

    let vector = VectorCompatClient::connect_lazy(&format!("http://{address}")).expect("a client");
    let event = serde_json::json!({"message": "from Vector"});
    vector.send_events(&[event]).await.expect("taken");
    // No event is a record, so there is nothing for the handler.
    vector.send_events(&[]).await.expect("taken");

    let taken = store.taken.lock();
    let [native, from_vector] = &taken[..] else {
        panic!("{} requests", taken.len());
    };
    for record in &mut sent {
        record.metadata.format = PayloadFormat::Json;
    }
    assert_eq!(native.records, sent);
    assert!(native.sender_deadline.is_some());
    assert!(native.headers.contains_key("user-agent"));
    assert!(native.bytes > 10);
    let payload: serde_json::Value =
        serde_json::from_slice(&from_vector.records[0].payload).expect("JSON");
    assert_eq!(payload["message"], "from Vector");
    drop(taken);

    for is_ready in [true, false] {
        store.ready.store(is_ready, Ordering::Relaxed);
        assert_eq!(vector.health_check().await.expect("answered"), is_ready);
    }
}

/// What a released sender does with each refusal. One it would send again for
/// ever, or drop when it could be stored later, loses records.
#[tokio::test]
async fn each_sender_reads_a_refusal_as_it_is_meant() {
    let store = Arc::new(Store::default());
    let address = both(&store).await;
    let url = format!("http://{address}");
    let sender = GrpcTransport::new(&GrpcConfig::client(&url)).await;
    let sender = sender.expect("a sender");
    let vector = VectorCompatClient::connect_lazy(&url).expect("a client");
    let wait = Duration::from_secs(2);
    let cases = [
        // (the refusal, the native sender's result, Vector's code, whether it drops them)
        (Refusal::busy("later"), "again", Code::Unavailable, false),
        (
            Refusal::busy("after two seconds").after(wait),
            "again",
            Code::Unavailable,
            false,
        ),
        (
            Refusal::too_large("halve it"),
            "dead letter",
            Code::OutOfRange,
            true,
        ),
        (
            Refusal::invalid("not a record"),
            "reject",
            Code::InvalidArgument,
            true,
        ),
        (
            Refusal::unauthenticated(Rejection::InvalidToken, "who?"),
            "hold",
            Code::Unauthenticated,
            false,
        ),
    ];
    for (refusal, native, code, drops) in cases {
        *store.refusal.lock() = Some(refusal.clone());
        let got = sender.send_record(&record(None, "{}")).await;
        let read = match &got {
            SendResult::Ok => "ok".to_string(),
            SendResult::Backpressured => "again".to_string(),
            SendResult::RetryAfter(_) => "wait".to_string(),
            SendResult::FilteredDlq => "dead letter".to_string(),
            SendResult::Reject(_) => "reject".to_string(),
            SendResult::Fatal(_) => "hold".to_string(),
        };
        assert_eq!(read, native, "{refusal:?}: {got:?}");
        let status = vector.send_events_status(&[serde_json::json!({})]).await;
        let status = status.expect_err("turned down");
        assert_eq!(status.code(), code, "{refusal:?}: {status}");
        assert_eq!(status.message(), refusal.message());
        let pushback = status.metadata().get("grpc-retry-pushback-ms");
        let asked = pushback.map(|wait| wait.to_str().expect("text").to_string());
        let waits = refusal.message() == "after two seconds";
        assert_eq!(asked, waits.then(|| "2000".to_string()), "{refusal:?}");
        assert_eq!(VectorCompatClient::is_permanent_rejection(&status), drops);
    }

    // Over the service's own limit, by the decoder rather than the handler.
    *store.refusal.lock() = None;
    let big = "x".repeat(100 * 1024);
    let got = sender.send_record(&record(None, big.clone())).await;
    assert!(matches!(got, SendResult::FilteredDlq), "{got:?}");
    let event = serde_json::json!({"message": big});
    let status = vector.send_events_status(&[event]).await;
    let status = status.expect_err("over the limit");
    assert!(
        VectorCompatClient::is_permanent_rejection(&status),
        "{status}"
    );
    assert!(store.taken.lock().is_empty());
}

/// A wrapper signs senders in for either protocol, and the caller it finds
/// reaches the handler.
#[tokio::test]
async fn a_wrapper_signs_senders_in_for_both_protocols() {
    fn signed_in<S>(service: S) -> SignedIn<S> {
        SignedIn {
            service,
            tokens: BearerTokens::new([TOKEN]),
        }
    }
    let store = Arc::new(Store::default());
    let address = serve(|server| {
        server
            .service(signed_in(RecordService::native(Arc::clone(&store))))
            .service(signed_in(RecordService::vector(Arc::clone(&store))))
    })
    .await;
    let url = format!("http://{address}");
    let mut client = TransportClient::connect(url.clone())
        .await
        .expect("it answers");
    for (token, code) in [
        (None, Err(Code::Unauthenticated)),
        (Some("another"), Err(Code::Unauthenticated)),
        (Some(TOKEN), Ok(1)),
    ] {
        let mut request = tonic::Request::new(proto::PushRequest {
            payload: bytes::Bytes::from_static(b"{}"),
            ..proto::PushRequest::default()
        });
        if let Some(token) = token {
            let value = format!("Bearer {token}").parse().expect("text");
            request.metadata_mut().insert("authorization", value);
        }
        let got = client.push(request).await;
        let got = got.map(|answer| answer.into_inner().accepted);
        assert_eq!(got.map_err(|status| status.code()), code, "{token:?}");
    }
    let vector = VectorCompatClient::connect_lazy(&url).expect("a client");
    let status = vector.send_events_status(&[serde_json::json!({})]).await;
    assert_eq!(status.expect_err("unsigned").code(), Code::Unauthenticated);

    let taken = store.taken.lock();
    let callers: Vec<_> = taken.iter().map(|r| r.extensions.get::<Caller>()).collect();
    assert_eq!(callers, [Some(&Caller("a site"))]);
}
