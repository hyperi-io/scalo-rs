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
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use http::request::Parts;
use parking_lot::Mutex;
use scalo::http_server::inbound::{BearerTokens, Rejection};
use scalo::http_server::{
    Asked, HttpServer, HttpServerConfig, Refusal, Response, Router, Service, ServiceLimits,
};
use scalo::transport::grpc::proto;
use scalo::transport::grpc::proto::transport_client::TransportClient;
use scalo::transport::vector_compat::json_to_event_wrapper;
use scalo::transport::vector_compat::proto::vector::PushEventsRequest;
use scalo::transport::vector_compat::proto::vector::vector_client::VectorClient;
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
    /// What came by another way than a record handler.
    #[cfg_attr(
        not(all(feature = "transport-otlp", feature = "transport-http")),
        expect(dead_code, reason = "the test over TLS alone has other senders")
    )]
    others: Mutex<Vec<http::HeaderValue>>,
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

#[cfg(all(feature = "transport-otlp", feature = "transport-http"))]
impl scalo::transport::otlp::OtlpHandler for Store {
    fn receive(
        &self,
        request: scalo::transport::otlp::OtlpRequest,
    ) -> impl Future<Output = scalo::transport::otlp::OtlpAnswer> + Send {
        assert_eq!(request.export.len(), 1);
        let media = request.headers["content-type"].clone();
        self.others.lock().push(media);
        ready(scalo::transport::otlp::OtlpAnswer::stored())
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

    let mut client = TransportClient::connect(format!("http://{address}")).await;
    let native = client.as_mut().expect("a client");
    for is_ready in [true, false] {
        store.ready.store(is_ready, Ordering::Relaxed);
        let answer = native.health_check(proto::HealthCheckRequest {}).await;
        let status = answer.expect("answered").into_inner().status();
        assert_eq!(status == proto::ServingStatus::Serving, is_ready);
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

    let events = vec![json_to_event_wrapper(&serde_json::json!({"a": 1}))];
    let mut client = VectorClient::connect(url).await.expect("it answers");
    let mut request = tonic::Request::new(PushEventsRequest { events });
    let value = format!("Bearer {TOKEN}").parse().expect("text");
    request.metadata_mut().insert("authorization", value);
    client.push_events(request).await.expect("signed in");

    let taken = store.taken.lock();
    let callers: Vec<_> = taken.iter().map(|r| r.extensions.get::<Caller>()).collect();
    assert_eq!(callers, [Some(&Caller("a site")); 2]);
}

/// An answer is a few bytes, so it goes as it is to a sender that takes gzip.
#[tokio::test]
async fn an_answer_is_not_compressed() {
    const GZIP: tonic::codec::CompressionEncoding = tonic::codec::CompressionEncoding::Gzip;
    let url = format!("http://{}", both(&Arc::new(Store::default())).await);
    let native = TransportClient::connect(url.clone()).await;
    let mut native = native.expect("it answers").accept_compressed(GZIP);
    let vector = VectorClient::connect(url).await;
    let mut vector = vector.expect("it answers").accept_compressed(GZIP);
    let answer = native.push(proto::PushRequest::default()).await;
    let answer = answer.expect("taken");
    assert_eq!(answer.metadata().get("grpc-encoding"), None);
    let answer = vector.push_events(PushEventsRequest::default()).await;
    let answer = answer.expect("taken");
    assert_eq!(answer.metadata().get("grpc-encoding"), None);
}

/// A message still arriving at `body_timeout` is answered as one to send again,
/// and its place is given back.
#[tokio::test]
async fn a_slow_message_gives_its_place_back() {
    use scalo::http_server::mount;
    use tokio_stream::StreamExt as _;
    use tower::ServiceExt as _;

    // The head of a message of 64 KiB, then five bytes of it at a time.
    const PART: &[u8] = &[0, 0, 0, 255, 255];

    let mut limits = ServiceLimits::default();
    limits.max_requests = Some(1);
    limits.body_timeout = Some(Duration::from_millis(200));
    let app = mount(RecordService::native(Arc::new(Store::default())).with_limits(limits));
    let push = |body| {
        let request = http::Request::post("/scalo.transport.v1.Transport/Push")
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc");
        app.clone().oneshot(request.body(body).expect("a request"))
    };
    let parts = tokio_stream::iter(std::iter::repeat(PART)).then(|part| async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        Ok::<_, std::convert::Infallible>(part)
    });
    let slow = axum::body::Body::from_stream(parts);
    let whole = || axum::body::Body::from(vec![0; 5]);
    let (slow, beside) = tokio::join!(push(slow), async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        push(whole()).await
    });
    let code = |answer: &http::Response<axum::body::Body>| {
        let code = answer.headers().get("grpc-status");
        code.map(|code| code.to_str().expect("text").to_owned())
    };
    assert_eq!(code(&beside.expect("answered")).as_deref(), Some("14"));
    assert_eq!(code(&slow.expect("answered")).as_deref(), Some("14"));
    let after = push(whole()).await.expect("answered");
    assert_eq!(
        code(&after),
        None,
        "it has a message, so its status is a trailer"
    );
}

/// The code a batch of `n` records gets on either protocol at `url`.
async fn send_empty(url: &str, n: usize) -> [Code; 2] {
    let mut native = TransportClient::connect(url.to_owned()).await.expect("up");
    let mut vector = VectorClient::connect(url.to_owned()).await.expect("up");
    let records = vec![proto::Record::default(); n];
    let native = native.route_batch(proto::Batch { records }).await;
    let events = vec![json_to_event_wrapper(&serde_json::json!({})); n];
    let vector = vector.push_events(PushEventsRequest { events }).await;
    [
        native.map_or_else(|status| status.code(), |_| Code::Ok),
        vector.map_or_else(|status| status.code(), |_| Code::Ok),
    ]
}

/// A message is counted against the app's budget before it is decoded, and its
/// records for as long as the handler keeps them. The cap on its entries is the
/// service's own.
#[tokio::test]
async fn each_service_decodes_within_its_budget_and_its_own_cap() {
    use scalo::transport::InFlightBudget;

    const MOST: usize = 256 * 1024;
    let budget = InFlightBudget::new(MOST).expect("a budget");
    let mut limits = ServiceLimits::default();
    limits.budget = budget.clone();
    let store = Arc::new(Store::default());
    let start = async |max_entries| {
        let native = RecordService::native(Arc::clone(&store));
        let vector = RecordService::vector(Arc::clone(&store));
        let native = native.with_limits(limits.clone());
        let vector = vector.with_limits(limits.clone());
        let native = native.with_max_entries(max_entries);
        let vector = vector.with_max_entries(max_entries);
        let address = serve(|server| server.service(native).service(vector)).await;
        format!("http://{address}")
    };
    let (capped, open) = (start(3).await, start(0).await);

    assert_eq!(send_empty(&open, 20).await, [Code::Ok; 2]);
    let taken = std::mem::take(&mut *store.taken.lock());
    let held: Vec<usize> = taken.iter().map(|taken| taken.in_flight.bytes()).collect();
    let records = 20 * size_of::<Record>();
    for held in &held {
        assert!((records..3 * records).contains(held), "{held}");
    }
    assert_eq!(budget.available(), MOST - held.iter().sum::<usize>());
    // The records have gone, and what they are counted as is still held.
    let kept: Vec<_> = taken.into_iter().map(|taken| taken.in_flight).collect();
    assert!(budget.available() < MOST);
    drop(kept);
    assert_eq!(budget.available(), MOST);

    let rest = budget.try_reserve(MOST - 1024).expect("room");
    let later = [Code::Unavailable; 2];
    assert_eq!(send_empty(&open, 20).await, later, "no room for now");
    // A Vector client keeps a push that is too much, as it can't send less.
    let over = [Code::OutOfRange, Code::ResourceExhausted];
    assert_eq!(send_empty(&open, 5000).await, over, "over a full budget");
    drop(rest);
    assert_eq!(send_empty(&open, 5000).await, over, "over an empty one");
    assert_eq!(send_empty(&capped, 4).await, over);
    assert_eq!(budget.available(), MOST);
    assert!(store.taken.lock().is_empty());
    assert_eq!(send_empty(&capped, 3).await, [Code::Ok; 2]);
    assert_eq!(send_empty(&open, 4).await, [Code::Ok; 2]);
}

/// Every message of a call is within the limits, one that is empty included, and a
/// sender reads the code with nothing in front of the routes.
#[tokio::test]
async fn no_message_goes_round_the_limits() {
    use scalo::transport::InFlightBudget;
    use tower::ServiceExt as _;

    const BATCH: &str = "/scalo.transport.v1.Transport/RouteBatch";
    const PUSH: &str = "/scalo.transport.v1.Transport/Push";
    const EVENTS: &str = "/vector.Vector/PushEvents";
    // `n` empty entries of the message's first field, behind its flag and length.
    let framed = |n: usize| {
        let len = u32::try_from(2 * n).expect("a length").to_be_bytes();
        [&[0], len.as_slice(), &[0x0a, 0].repeat(n)].concat()
    };
    let twice = [framed(1), framed(4)].concat();
    let store = Arc::new(Store::default());
    for (what, path, budget, taken, body, want) in [
        ("a second message", BATCH, 1 << 20, 0, twice, "11"),
        ("an empty push over it", PUSH, 0, 0, framed(0), "11"),
        ("over the budget", BATCH, 512, 0, framed(3), "11"),
        ("over the budget, Vector", EVENTS, 512, 0, framed(3), "8"),
        ("no room now", BATCH, 1 << 20, 1 << 20, framed(3), "14"),
        (
            "no room now, Vector",
            EVENTS,
            1 << 20,
            1 << 20,
            framed(3),
            "14",
        ),
        ("an empty push", PUSH, 1 << 10, 0, framed(0), "0"),
    ] {
        let mut limits = ServiceLimits::default();
        limits.budget = InFlightBudget::new(budget).expect("a budget");
        let free = limits.budget.clone();
        let others = free.try_reserve(taken).expect("room");
        let service = if path == EVENTS {
            RecordService::vector(Arc::clone(&store))
        } else {
            RecordService::native(Arc::clone(&store))
        };
        let routes = Arc::new(service.with_limits(limits).with_max_entries(3)).routes();
        let request = http::Request::post(path)
            .version(http::Version::HTTP_2)
            .header("content-type", "application/grpc")
            .body(axum::body::Body::from(body))
            .expect("a request");
        let answer = routes.oneshot(request).await.expect("an answer");
        let code = answer.headers().get("grpc-status");
        let code = code.map_or("0", |code| code.to_str().expect("text"));
        assert_eq!(code, want, "{what}");
        let held: usize = store.taken.lock().iter().map(|r| r.in_flight.bytes()).sum();
        assert_eq!(held > 0, want == "0", "{what}: {held} held");
        drop(others);
        assert_eq!(free.available(), budget - held, "{what}");
    }
}

/// Counts the records it takes and lets them go.
struct Counter(Arc<AtomicUsize>);

impl RecordHandler for Counter {
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send {
        self.0.fetch_add(request.records.len(), Ordering::Relaxed);
        ready(Ok(()))
    }
}

/// scalo's own Vector client sends half of a push that is over the source's budget,
/// and gives up one event that is.
#[tokio::test]
async fn a_push_over_the_budget_goes_in_parts() {
    use scalo::transport::InFlightBudget;

    let mut limits = ServiceLimits::default();
    limits.budget = InFlightBudget::new(128 * 1024).expect("a budget");
    let taken = Arc::new(AtomicUsize::new(0));
    let service = RecordService::vector(Counter(Arc::clone(&taken))).with_limits(limits);
    let address = serve(|server| server.service(service)).await;
    let client = VectorCompatClient::connect_lazy(&format!("http://{address}")).expect("a client");
    let event = |len: usize| serde_json::json!({"message": "x".repeat(len)});

    let values = [event(36 << 10), event(36 << 10)];
    let sent = client.send_events_status(&values).await;
    sent.expect("taken in parts");
    assert_eq!(taken.load(Ordering::Relaxed), 2);

    let values = [event(1), event(100 << 10), event(1)];
    let refused = client.send_events_rejected(&values).await.expect("sent");
    let [(held, status)] = refused.as_slice() else {
        panic!("{refused:?}");
    };
    assert_eq!(
        (held.clone(), status.code()),
        (1..2, Code::ResourceExhausted)
    );
    assert_eq!(taken.load(Ordering::Relaxed), 4);
}

tokio::task_local! {
    static SITE: &'static str;
}

/// An app's memory total that notes who each hold was opened for.
#[derive(Debug, Default)]
struct Ledger(Mutex<Vec<&'static str>>);

struct Entry(usize);

impl scalo::transport::ByteSource for Ledger {
    fn max_bytes(&self) -> usize {
        usize::MAX
    }
    fn available(&self) -> usize {
        usize::MAX
    }
    fn open(&self) -> Box<dyn scalo::transport::ByteHold> {
        let site = SITE.try_with(|site| *site).unwrap_or("nobody");
        self.0.lock().push(site);
        Box::new(Entry(0))
    }
}

impl scalo::transport::ByteHold for Entry {
    fn bytes(&self) -> usize {
        self.0
    }
    fn try_grow(
        &mut self,
        bytes: usize,
        _: scalo::transport::BytesKind,
    ) -> Result<(), scalo::transport::NoRoom> {
        self.0 += bytes;
        Ok(())
    }
    fn shrink_to(&mut self, bytes: usize) {
        self.0 = self.0.min(bytes);
    }
}

/// An app's own layer goes round the routes, changes the body, and is where its
/// total finds who a request is from.
#[tokio::test]
async fn an_apps_total_is_asked_inside_its_own_layer() {
    use axum::body::Body;
    use axum::extract::Request;
    use axum::middleware::{Next, from_fn};
    use scalo::transport::InFlightBudget;

    struct Layered<S>(S);

    impl<S: Service + Clone> Service for Layered<S> {
        fn name(&self) -> &'static str {
            self.0.name()
        }
        fn routes(self: Arc<Self>) -> Router {
            let layer = from_fn(async |request: Request, next: Next| {
                let request = request.map(|body| Body::from_stream(body.into_data_stream()));
                SITE.scope("a site", next.run(request)).await
            });
            Arc::new(self.0.clone()).routes().layer(layer)
        }
        fn limits(&self) -> ServiceLimits {
            self.0.limits()
        }
    }

    let ledger = Arc::new(Ledger::default());
    let mut limits = ServiceLimits::default();
    limits.budget = InFlightBudget::from_source(ledger.clone());
    let store = Arc::new(Store::default());
    let native = RecordService::native(Arc::clone(&store)).with_limits(limits.clone());
    let vector = RecordService::vector(Arc::clone(&store)).with_limits(limits);
    let address = serve(|server| server.service(Layered(native)).service(Layered(vector))).await;
    assert_eq!(
        send_empty(&format!("http://{address}"), 2).await,
        [Code::Ok; 2]
    );
    assert_eq!(*ledger.0.lock(), ["a site"; 2]);
}

/// A body made to break a decoder is turned down for good by every service. None
/// reaches a handler, and the memory reserved for it is given back.
#[cfg(all(feature = "transport-otlp", feature = "transport-http"))]
#[tokio::test]
async fn hostile_bodies_are_turned_down_by_every_service() {
    use std::io::Write as _;

    use http_body_util::BodyExt as _;
    use scalo::http_server::mount;
    use scalo::transport::InFlightBudget;
    use scalo::transport::otlp::{OtlpListenConfig, OtlpService};
    use tower::ServiceExt as _;

    const MOST: usize = 64 * 1024;
    let frame = |flag: u8, len: usize, message: &[u8]| -> Vec<u8> {
        let len = u32::try_from(len).expect("a length").to_be_bytes();
        [&[flag][..], &len, message].concat()
    };
    let whole = |flag, message: &[u8]| frame(flag, message.len(), message);
    let gzip = |plain: &[u8]| {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        encoder.write_all(plain).expect("in memory");
        encoder.finish().expect("in memory")
    };
    let garbage = [0xff; 64];
    // A field that says it is 4 GiB long.
    let too_long = [0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f];
    let bomb = gzip(&vec![0; 8 << 20]);
    // (the case, a gRPC body, an HTTP one where it applies, the coding named)
    let cases: [(&str, Vec<u8>, Option<&[u8]>, Option<&str>); 11] = [
        ("no message", Vec::new(), None, None),
        ("half a prefix", vec![0, 0, 0], None, None),
        ("a message cut short", frame(0, 100, b"{}"), None, None),
        (
            "a length of 4 GiB",
            frame(0, 0xffff_ffff, b"{}"),
            None,
            None,
        ),
        ("a flag that isn't one", whole(2, b""), None, None),
        ("compressed with no coding", whole(1, b"{}"), None, None),
        ("not protobuf", whole(0, &garbage), Some(&garbage), None),
        ("a long field", whole(0, &too_long), Some(&too_long), None),
        ("not gzip", whole(1, &garbage), Some(&garbage), Some("gzip")),
        ("a bomb", whole(1, &bomb), Some(&bomb), Some("gzip")),
        (
            "an unknown coding",
            whole(1, b"{}"),
            Some(b"{}"),
            Some("br"),
        ),
    ];

    let store = Arc::new(Store::default());
    let budget = InFlightBudget::new(1 << 20).expect("a budget");
    let mut limits = ServiceLimits::default();
    limits.max_body_bytes = MOST;
    limits.budget = budget.clone();
    let config = OtlpListenConfig {
        max_body_bytes: MOST,
        max_in_flight_bytes: 1 << 20,
        ..OtlpListenConfig::default()
    };
    let otlp = OtlpService::builder(&config, Arc::clone(&store)).expect("a service");
    let native = RecordService::native(Arc::clone(&store)).with_limits(limits.clone());
    let vector = RecordService::vector(Arc::clone(&store)).with_limits(limits);
    let app = mount(native)
        .merge(mount(vector))
        .merge(mount(otlp.budget(budget.clone()).build()));

    for (case, by_grpc, by_http, coding) in &cases {
        for path in [
            "/scalo.transport.v1.Transport/Push",
            "/scalo.transport.v1.Transport/RouteBatch",
            "/vector.Vector/PushEvents",
            "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
            "/v1/logs",
        ] {
            let is_grpc = path != "/v1/logs";
            let (media, header, body) = if is_grpc {
                ("application/grpc", "grpc-encoding", by_grpc.clone())
            } else if let Some(body) = by_http {
                ("application/x-protobuf", "content-encoding", body.to_vec())
            } else {
                continue;
            };
            let mut request = http::Request::post(path)
                .version(http::Version::HTTP_2)
                .header("content-type", media);
            if let Some(coding) = coding {
                request = request.header(header, *coding);
            }
            let request = request.body(axum::body::Body::from(body));
            let request = request.expect("a request");
            let answer = app.clone().oneshot(request).await.expect("an answer");
            let status = answer.status().as_u16();
            let mut code = answer.headers().get("grpc-status").cloned();
            let rest = answer.into_body().collect().await.expect("the answer");
            if let Some(trailers) = rest.trailers() {
                code = code.or_else(|| trailers.get("grpc-status").cloned());
            }
            if is_grpc {
                let code = code.unwrap_or_else(|| panic!("{case} at {path}: no gRPC status"));
                // 14 has the sender send it again for ever.
                assert!(code != "0" && code != "14", "{case} at {path}: {code:?}");
            } else {
                assert!((400..500).contains(&status), "{case} at {path}: {status}");
            }
            drop(rest);
            assert_eq!(budget.available(), 1 << 20, "{case} at {path}");
        }
    }
    assert!(store.taken.lock().is_empty() && store.others.lock().is_empty());
}

/// One port, one certificate and one server for gRPC, Vector, OTLP over gRPC
/// and HTTP, and a route of the app's own, each with scalo's own sender.
#[cfg(all(feature = "transport-otlp", feature = "transport-http"))]
#[tokio::test]
async fn one_tls_port_serves_every_protocol() {
    use scalo::http_server::{State, Whole, post};
    use scalo::tls::{ClientTlsConfig, ServerTlsConfig, TrustChoice};
    use scalo::transport::otlp::{
        OtlpConfig, OtlpListenConfig, OtlpProtocol, OtlpService, OtlpTransport,
    };
    use scalo::transport::{HttpTransport, HttpTransportConfig};

    struct Hook(Arc<Store>);

    impl Service for Hook {
        fn name(&self) -> &'static str {
            "hook"
        }

        fn routes(self: Arc<Self>) -> Router {
            Router::new().route("/hook", post(hook)).with_state(self)
        }
    }

    async fn hook(State(hook): State<Arc<Hook>>, whole: Whole) -> Result<(), Refusal> {
        assert_eq!(&whole.plain().await?.body[..], b"{\"a\":1}");
        hook.0.others.lock().push("the hook".parse().expect("text"));
        Ok(())
    }

    let folder = tempfile::tempdir().expect("a folder");
    let file = |name: &str| folder.path().join(name);
    let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).expect("a P-384 key");
    let params = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()]);
    let cert = params.and_then(|params| params.self_signed(&key));
    std::fs::write(file("cert"), cert.expect("a certificate").pem()).expect("written");
    std::fs::write(file("key"), key.serialize_pem()).expect("written");
    let tls = ClientTlsConfig {
        trust: TrustChoice::Bundle,
        ca_paths: vec![file("cert")],
        ..ClientTlsConfig::default()
    };

    let store = Arc::new(Store::default());
    let address = SocketAddr::from(([127, 0, 0, 1], scalo_testkit::free_port()));
    let mut config = HttpServerConfig::new(address.to_string());
    config.tls = Some(ServerTlsConfig {
        cert_file: Some(file("cert")),
        key_file: Some(file("key")),
        ..ServerTlsConfig::default()
    });
    let otlp = OtlpService::new(&OtlpListenConfig::default(), Arc::clone(&store));
    let server = HttpServer::new(config)
        .service(RecordService::native(Arc::clone(&store)))
        .service(RecordService::vector(Arc::clone(&store)))
        .service(otlp.expect("a service"))
        .service(Hook(Arc::clone(&store)));
    let (handle, serving) = server
        .serve_with_handle(Router::new())
        .await
        .expect("it starts");
    tokio::spawn(async move {
        let _handle = handle;
        serving.await
    });

    let url = format!("https://{address}");
    let sent = [record(None, "{\"a\":1}")];
    let mut config = GrpcConfig::client(&url);
    config.tls = Some(tls.clone());
    let native = GrpcTransport::new(&config).await.expect("a sender");
    let mut config = HttpTransportConfig::sender(&format!("{url}/hook"));
    config.tls = tls.clone();
    let http = HttpTransport::new(&config).await.expect("a sender");
    let otlp = |protocol| {
        let config = OtlpConfig {
            endpoint: url.clone(),
            protocol,
            tls: Some(tls.clone()),
            ..OtlpConfig::default()
        };
        OtlpTransport::new(&config).expect("a sender")
    };
    let by_grpc = otlp(OtlpProtocol::Grpc);
    let by_http = otlp(OtlpProtocol::Http);
    let results = [
        native.send_batch(&sent).await,
        http.send_batch(&sent).await,
        by_grpc.send_batch(&sent).await,
        by_http.send_batch(&sent).await,
    ];
    assert!(results.iter().all(SendResult::is_ok), "{results:?}");
    let vector = VectorCompatClient::connect_lazy_tls(&url, 5_000, &tls).expect("a client");
    vector
        .send_events(&[serde_json::json!({})])
        .await
        .expect("taken");
    assert_eq!(store.taken.lock().len(), 2, "the native and Vector ones");
    let others = store.others.lock();
    assert_eq!(
        others[..],
        ["the hook", "application/grpc", "application/x-protobuf"]
    );
}
