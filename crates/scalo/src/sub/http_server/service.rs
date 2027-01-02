// Project:   scalo
// File:      crates/scalo/src/sub/http_server/service.rs
// Purpose:   A service's routes, the checks in front of them, and its refusals
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::borrow::Cow;
use std::convert::Infallible;
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request};
use axum::response::{IntoResponse, Response};
use axum::routing::Route;
use http::header::{CONTENT_TYPE, RETRY_AFTER, WWW_AUTHENTICATE};
use http::request::Parts;
use http::{HeaderMap, HeaderValue, StatusCode, Uri, Version};
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::Instant;
use tower::{ServiceExt as _, layer::layer_fn, service_fn};

use super::inbound::{Rejection, record_rejection};
use super::serve::places;
use super::whole::CODINGS;
use crate::transport::InFlightBudget;

/// Something a server answers: its routes, and what is checked on the way to
/// them.
///
/// The routes are an axum router, which tonic's services turn into with
/// `Routes::into_axum_router`, so HTTP and gRPC are written the same way. Only
/// `name` and `routes` have to be. [`HttpServer::service`](super::HttpServer::service)
/// serves it, and [`mount`] makes it a router for a server of the app's own.
///
/// To change one thing about a service, wrap it, write that method and pass the
/// others on.
pub trait Service: Send + Sync + 'static {
    /// The name its refusals are counted and logged under.
    fn name(&self) -> &'static str;

    /// The routes. The checks run for a request that one of them matches.
    fn routes(self: Arc<Self>) -> Router;

    /// What a request may take. Read once, as the service is mounted.
    fn limits(&self) -> ServiceLimits {
        ServiceLimits::default()
    }

    /// Who is calling, before a byte of the body is read. What this puts in
    /// `head.extensions` reaches the handler. The default lets anyone in.
    ///
    /// A signature over the body is checked in the handler instead, on a
    /// [`Whole`](super::Whole).
    fn sign_in(&self, head: &mut Parts) -> impl Future<Output = Result<(), Refusal>> + Send {
        let _ = head;
        std::future::ready(Ok(()))
    }

    /// The address logged when a credential is rejected. Behind a proxy that names
    /// the client, a service reads it from the proxy's header.
    fn caller(&self, head: &Parts) -> Option<IpAddr> {
        let peer = head.extensions.get::<ConnectInfo<SocketAddr>>()?;
        Some(peer.0.ip())
    }

    /// The answer to a request turned down by a check, or by a handler that
    /// returned a [`Refusal`]. The default is [`Refusal::answer`].
    fn refuse(&self, asked: &Asked, refusal: &Refusal) -> Response {
        refusal.answer(asked)
    }
}

/// What the requests to one service may take.
///
/// ```rust,ignore
/// let mut limits = ServiceLimits::default();
/// limits.max_body_bytes = 1024 * 1024;
/// ```
#[derive(Clone)]
#[non_exhaustive]
pub struct ServiceLimits {
    /// The largest body, as sent and once decompressed. Default 10 MiB.
    pub max_body_bytes: usize,
    /// The longest a body may take to arrive. Default 30 s, `None` for any time.
    pub body_timeout: Option<Duration>,
    /// The longest a request may take until its answer starts, or a gRPC
    /// sender's own deadline when that is sooner. Default `None`, which leaves
    /// both to the handler.
    pub timeout: Option<Duration>,
    /// Requests answered at once, one more being told to try again. Default
    /// 10,000, `None` for any number.
    pub max_requests: Option<usize>,
    /// The memory that bodies are read into, and records decoded in. Default 256 MiB
    /// for this service.
    pub budget: InFlightBudget,
    /// Tells senders to try again while it holds intake. Default `None`.
    #[cfg(feature = "governor")]
    pub pressure: Option<Arc<crate::governor::UnifiedPressure>>,
}

impl Default for ServiceLimits {
    fn default() -> Self {
        Self {
            max_body_bytes: 10 * 1024 * 1024,
            body_timeout: Some(Duration::from_secs(30)),
            timeout: None,
            max_requests: Some(10_000),
            budget: InFlightBudget::of_mib(256),
            #[cfg(feature = "governor")]
            pressure: None,
        }
    }
}

impl std::fmt::Debug for ServiceLimits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServiceLimits")
            .field("max_body_bytes", &self.max_body_bytes)
            .field("body_timeout", &self.body_timeout)
            .field("timeout", &self.timeout)
            .field("max_requests", &self.max_requests)
            .field("budget", &self.budget)
            .finish_non_exhaustive()
    }
}

/// Why a request was turned down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Cause {
    /// Not now: the same request is to be sent again.
    Busy,
    /// A smaller request would do.
    TooLarge,
    /// It can never be taken.
    Invalid,
    /// No credential this service takes.
    Unauthenticated(Rejection),
    /// A coding or media type this service doesn't read.
    Unsupported,
}

/// A request turned down, which its service puts in its own form.
///
/// A handler returns one as its error, and a check does the same. In a tonic
/// service `?` makes a `tonic::Status` of it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
#[must_use = "a refusal does nothing until it is returned"]
pub struct Refusal {
    cause: Cause,
    message: Cow<'static, str>,
    after: Option<Duration>,
    reason: Option<&'static str>,
}

impl Refusal {
    /// The wait given when there is nothing to work one out from.
    pub(crate) const SOON: Duration = Duration::from_secs(1);

    fn new(cause: Cause, message: impl Into<Cow<'static, str>>) -> Self {
        Self {
            cause,
            message: message.into(),
            after: None,
            reason: None,
        }
    }

    /// Nothing was kept, and the same request is to be sent again.
    pub fn busy(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Cause::Busy, message)
    }

    /// Nothing was kept, and a smaller request would do.
    pub fn too_large(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Cause::TooLarge, message)
    }

    /// Nothing was kept, and the same request can never be taken.
    pub fn invalid(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Cause::Invalid, message)
    }

    /// A coding or media type this service doesn't read.
    pub fn unsupported(message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Cause::Unsupported, message)
    }

    /// The credential was turned down as `rejection`.
    pub fn unauthenticated(rejection: Rejection, message: impl Into<Cow<'static, str>>) -> Self {
        Self::new(Cause::Unauthenticated(rejection), message)
    }

    /// Ask the sender to wait this long first.
    pub fn after(mut self, after: Duration) -> Self {
        self.after = Some(after);
        self
    }

    /// Count a [`Busy`](Cause::Busy) in `transport_backpressured_total` and a
    /// [`TooLarge`](Cause::TooLarge) in `transport_message_too_large_total`
    /// under this `reason`. One without a reason isn't counted.
    pub fn reason(mut self, reason: &'static str) -> Self {
        self.reason = Some(reason);
        self
    }

    /// The label it is counted under, which names the limit it is about.
    #[cfg(feature = "transport-grpc")]
    pub(crate) const fn counted_as(&self) -> Option<&'static str> {
        self.reason
    }

    /// Why.
    #[must_use]
    pub const fn cause(&self) -> Cause {
        self.cause
    }

    /// The text for the sender.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// How long the sender is asked to wait.
    #[must_use]
    pub const fn wait(&self) -> Option<Duration> {
        self.after
    }

    /// The gRPC status code and the HTTP one.
    pub(crate) const fn codes(&self) -> (u8, StatusCode) {
        match self.cause {
            Cause::Busy => (14, StatusCode::SERVICE_UNAVAILABLE),
            // OUT_OF_RANGE is sent again for ever.
            Cause::TooLarge => (8, StatusCode::PAYLOAD_TOO_LARGE),
            Cause::Invalid => (3, StatusCode::BAD_REQUEST),
            Cause::Unauthenticated(_) => (16, StatusCode::UNAUTHORIZED),
            Cause::Unsupported => (12, StatusCode::UNSUPPORTED_MEDIA_TYPE),
        }
    }

    /// The plain answer: a gRPC status to a gRPC call, else an HTTP status with
    /// the message as its body.
    #[must_use]
    pub fn answer(&self, asked: &Asked) -> Response {
        let (code, status) = self.codes();
        if !asked.is_grpc() {
            let mut response = (status, self.message.clone().into_owned()).into_response();
            self.add_http_headers(response.headers_mut());
            return response;
        }
        let mut response = Response::new(Body::empty());
        let headers = response.headers_mut();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/grpc"));
        headers.insert("grpc-status", HeaderValue::from(u16::from(code)));
        if let Ok(message) = HeaderValue::from_str(&percent_encoded(&self.message)) {
            headers.insert("grpc-message", message);
        }
        if let Some(after) = self.after {
            let millis = u64::try_from(after.as_millis()).unwrap_or(u64::MAX);
            headers.insert("grpc-retry-pushback-ms", HeaderValue::from(millis));
        }
        self.add_codings(headers);
        response
    }

    /// `Retry-After` and `WWW-Authenticate`, where they apply.
    pub(crate) fn add_http_headers(&self, headers: &mut HeaderMap) {
        if let Some(after) = self.after {
            let part = u64::from(after.subsec_nanos() > 0);
            let secs = after.as_secs().saturating_add(part);
            headers.insert(RETRY_AFTER, HeaderValue::from(secs));
        }
        if matches!(self.cause, Cause::Unauthenticated(_)) {
            headers.insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
    }

    /// The codings a gRPC sender can go back to.
    pub(crate) fn add_codings(&self, headers: &mut HeaderMap) {
        if self.cause == Cause::Unsupported {
            headers.insert("grpc-accept-encoding", HeaderValue::from_static(CODINGS));
        }
    }

    /// Count it for `service`, and log a rejected credential.
    pub(crate) fn count(&self, service: &'static str, peer: Option<IpAddr>) {
        match (self.cause, self.reason) {
            (Cause::Unauthenticated(rejection), _) => {
                record_rejection(&format!("{service}_receive"), rejection, peer);
            }
            (Cause::Busy, Some(reason)) => metrics::counter!(
                "transport_backpressured_total",
                "transport" => service,
                "reason" => reason
            )
            .increment(1),
            (Cause::TooLarge, Some(reason)) => metrics::counter!(
                "transport_message_too_large_total",
                "transport" => service,
                "reason" => reason
            )
            .increment(1),
            _ => {}
        }
    }
}

impl From<Rejection> for Refusal {
    fn from(rejection: Rejection) -> Self {
        Self::unauthenticated(rejection, "a credential this service takes is needed")
    }
}

/// The plain HTTP answer, which the service in front puts in its own form.
impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let mut response = (self.codes().1, self.message.clone().into_owned()).into_response();
        self.add_http_headers(response.headers_mut());
        response.extensions_mut().insert(self);
        response
    }
}

/// The refusal goes along as the status's source, for the service in front.
#[cfg(any(feature = "transport-grpc", feature = "transport-otlp"))]
impl From<Refusal> for tonic::Status {
    fn from(refusal: Refusal) -> Self {
        let code = tonic::Code::from_i32(i32::from(refusal.codes().0));
        let mut status = Self::new(code, refusal.message());
        status.set_source(Arc::new(refusal));
        status
    }
}

/// The refusal `response` is, from an HTTP handler or a tonic one.
fn refusal_of(response: &mut Response) -> Option<Refusal> {
    let extensions = response.extensions_mut();
    #[cfg(any(feature = "transport-grpc", feature = "transport-otlp"))]
    if let Some(status) = extensions.get::<tonic::Status>() {
        return std::error::Error::source(status)?.downcast_ref().cloned();
    }
    extensions.remove()
}

/// `text` as `grpc-message` has it.
fn percent_encoded(text: &str) -> String {
    use std::fmt::Write as _;

    let mut encoded = String::with_capacity(text.len());
    for byte in text.bytes() {
        if matches!(byte, b' '..=b'~') && byte != b'%' {
            encoded.push(char::from(byte));
        } else {
            let _ = write!(encoded, "%{byte:02X}");
        }
    }
    encoded
}

/// The request a [`Refusal`] is the answer to.
#[derive(Debug, Clone)]
pub struct Asked {
    uri: Uri,
    version: Version,
    content_type: Option<HeaderValue>,
}

impl Asked {
    fn of(head: &Parts) -> Self {
        Self {
            uri: head.uri.clone(),
            version: head.version,
            content_type: head.headers.get(CONTENT_TYPE).cloned(),
        }
    }

    /// Where it was sent.
    #[must_use]
    pub const fn uri(&self) -> &Uri {
        &self.uri
    }

    /// The media type of its body, without parameters.
    #[must_use]
    pub fn media_type(&self) -> Option<&str> {
        media_type(self.content_type.as_ref()?)
    }

    /// Whether it is a gRPC call.
    #[must_use]
    pub fn is_grpc(&self) -> bool {
        self.version == Version::HTTP_2 && self.media_type().is_some_and(is_grpc_media)
    }
}

/// `value` without its parameters.
pub(crate) fn media_type(value: &HeaderValue) -> Option<&str> {
    Some(value.to_str().ok()?.split(';').next()?.trim())
}

/// `application/grpc`, and `application/grpc+proto` and the like.
pub(crate) fn is_grpc_media(media: &str) -> bool {
    let grpc = "application/grpc";
    let (head, rest) = media.split_at_checked(grpc.len()).unwrap_or((media, ""));
    head.eq_ignore_ascii_case(grpc) && (rest.is_empty() || rest.starts_with('+'))
}

/// Whether `head` is a gRPC call's.
pub(crate) fn is_grpc(head: &Parts) -> bool {
    let media = || head.headers.get(CONTENT_TYPE).and_then(media_type);
    head.version == Version::HTTP_2 && media().is_some_and(is_grpc_media)
}

/// `service` as a router, with its checks on each route: requests at once, then
/// [`sign_in`](Service::sign_in), then pressure. The body is read after them.
///
/// Any server can serve it, and a layer of the app's own around it runs first.
pub fn mount<S: Service>(service: S) -> Router {
    let checks = Arc::new(Checks::new(service));
    let routes = Arc::clone(&checks.service).routes();
    if !routes.has_routes() {
        return routes;
    }
    // axum's own middleware copies and boxes the route more often than this.
    routes.route_layer(layer_fn(move |route: Route| {
        let (checks, route) = (Arc::clone(&checks), Arc::new(route));
        service_fn(move |mut request: Request| {
            let (checks, route) = (Arc::clone(&checks), Route::clone(&route));
            async move {
                let limits = Arc::clone(&checks.limits);
                request.extensions_mut().insert(limits);
                let next = |head, body| async {
                    let Ok(response) = route.oneshot(Request::from_parts(head, body)).await;
                    response
                };
                Ok::<_, Infallible>(checks.run(request, next).await)
            }
        })
    }))
}

/// A service and what is checked in front of it.
pub(crate) struct Checks<S> {
    pub(crate) service: Arc<S>,
    pub(crate) limits: Arc<ServiceLimits>,
    places: Option<Semaphore>,
}

impl<S: Service> Checks<S> {
    pub(crate) fn new(service: S) -> Self {
        let limits = Arc::new(service.limits());
        Self {
            places: limits.max_requests.map(places),
            limits,
            service: Arc::new(service),
        }
    }

    /// Answer `request` with `next`, once the checks let it through.
    pub(crate) async fn run<F: Future<Output = Response>>(
        &self,
        request: Request,
        next: impl FnOnce(Parts, Body) -> F,
    ) -> Response {
        let (mut head, body) = request.into_parts();
        let asked = Asked::of(&head);
        let caller = self.service.caller(&head);
        let time = self.time(&head);
        let until = time.and_then(|time| Instant::now().checked_add(time));
        let admitted = within(until, pin!(self.admit(&mut head))).await;
        let refusal = match admitted.flatten() {
            Err(refusal) => refusal,
            Ok(_place) => match within(until, pin!(next(head, body))).await {
                Err(refusal) => refusal,
                Ok(mut response) => match refusal_of(&mut response) {
                    Some(refusal) => refusal,
                    None => return response,
                },
            },
        };
        let service = self.service.name();
        tracing::debug!(service, uri = %asked.uri, ?refusal, "a request was turned down");
        refusal.count(service, caller);
        self.service.refuse(&asked, &refusal)
    }

    /// Check the request that `head` is of, and give it a place.
    async fn admit(&self, head: &mut Parts) -> Result<Option<SemaphorePermit<'_>>, Refusal> {
        let place = self.places.as_ref().map(Semaphore::try_acquire);
        let place = place
            .transpose()
            .map_err(|_| Refusal::busy("too many requests").reason("requests"))?;
        self.service.sign_in(head).await?;
        self.pressure()?;
        Ok(place)
    }
}

/// `work`, ended at `until`. It stays pinned where it was made, since a
/// handler's future is large to move.
async fn within<T>(
    until: Option<Instant>,
    work: Pin<&mut impl Future<Output = T>>,
) -> Result<T, Refusal> {
    match until {
        None => Ok(work.await),
        Some(until) => tokio::time::timeout_at(until, work).await.map_err(|_| {
            Refusal::busy("the request took too long: send it again").reason("timeout")
        }),
    }
}

impl<S> Checks<S> {
    /// The service's time for a request, or the sender's when it is less.
    fn time(&self, head: &Parts) -> Option<Duration> {
        let ours = self.limits.timeout?;
        if !is_grpc(head) {
            return Some(ours);
        }
        let theirs = head.headers.get("grpc-timeout");
        let theirs = theirs.and_then(|v| crate::transport::hold::grpc_timeout(v.to_str().ok()?));
        Some(theirs.map_or(ours, |theirs| theirs.min(ours)))
    }

    #[cfg_attr(
        not(feature = "governor"),
        expect(
            clippy::unused_self,
            clippy::unnecessary_wraps,
            reason = "only the governor holds intake"
        )
    )]
    fn pressure(&self) -> Result<(), Refusal> {
        #[cfg(feature = "governor")]
        if self
            .limits
            .pressure
            .as_ref()
            .is_some_and(|p| p.should_hold())
        {
            return Err(
                Refusal::busy("the receiver is short of memory: send it again")
                    .after(Refusal::SOON)
                    .reason("pressure"),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Rejects every caller, which a proxy names in `x-caller`.
    struct Closed {
        places: usize,
    }

    impl Service for Closed {
        fn name(&self) -> &'static str {
            "closed"
        }

        fn routes(self: Arc<Self>) -> Router {
            Router::new().route("/", axum::routing::get(|| async { "in" }))
        }

        fn limits(&self) -> ServiceLimits {
            ServiceLimits {
                max_requests: Some(self.places),
                ..ServiceLimits::default()
            }
        }

        fn sign_in(&self, _: &mut Parts) -> impl Future<Output = Result<(), Refusal>> + Send {
            std::future::ready(Err(Rejection::InvalidToken.into()))
        }

        fn caller(&self, head: &Parts) -> Option<IpAddr> {
            head.headers.get("x-caller")?.to_str().ok()?.parse().ok()
        }
    }

    #[tokio::test]
    async fn the_places_are_checked_before_the_credential() {
        for (places, media, status, code) in [
            (0, "text/plain", 503, None),
            (1, "text/plain", 401, None),
            (0, "application/grpc", 200, Some("14")),
            (1, "application/grpc+proto", 200, Some("16")),
        ] {
            let request = Request::get("/").header(CONTENT_TYPE, media);
            let request = request.version(Version::HTTP_2);
            let request = request.body(Body::empty()).unwrap();
            let answer = mount(Closed { places }).oneshot(request).await.unwrap();
            let said = answer.headers().get("grpc-status");
            let said = said.map(|code| code.to_str().unwrap());
            assert_eq!(
                (answer.status().as_u16(), said),
                (status, code),
                "{places} {media}"
            );
        }
    }

    /// A service with nothing to answer, or with a time for each request.
    struct Timed(bool);

    impl Service for Timed {
        fn name(&self) -> &'static str {
            "timed"
        }

        fn routes(self: Arc<Self>) -> Router {
            if !self.0 {
                return Router::new();
            }
            let answer = || tokio::time::sleep(Duration::from_secs(1));
            Router::new().route("/", axum::routing::get(answer))
        }

        fn limits(&self) -> ServiceLimits {
            ServiceLimits {
                timeout: Some(Duration::from_secs(5)),
                ..ServiceLimits::default()
            }
        }
    }

    #[test]
    fn a_service_with_no_routes_mounts() {
        assert!(!mount(Timed(false)).has_routes());
    }

    /// A gRPC sender's deadline is kept, and the same header on an HTTP request
    /// means nothing.
    #[tokio::test(start_paused = true)]
    async fn only_a_grpc_call_brings_a_deadline() {
        for (version, media, status) in [
            (Version::HTTP_2, "application/grpc", Some("14")),
            (Version::HTTP_2, "application/json", None),
            (Version::HTTP_11, "application/grpc", None),
        ] {
            let request = Request::get("/").version(version);
            let request = request
                .header(CONTENT_TYPE, media)
                .header("grpc-timeout", "9m");
            let request = request.body(Body::empty()).unwrap();
            let answer = mount(Timed(true)).oneshot(request).await.unwrap();
            let said = answer.headers().get("grpc-status");
            let said = said.map(|code| code.to_str().unwrap());
            assert_eq!((answer.status(), said), (StatusCode::OK, status), "{media}");
        }
    }

    /// Takes one request at a time, and answers once it has a permit.
    struct Slow(Arc<Semaphore>);

    impl Service for Slow {
        fn name(&self) -> &'static str {
            "slow"
        }

        fn routes(self: Arc<Self>) -> Router {
            let answer = move || {
                let answers = Arc::clone(&self.0);
                async move { answers.acquire().await.map(drop).unwrap() }
            };
            Router::new().route("/", axum::routing::get(answer))
        }

        fn limits(&self) -> ServiceLimits {
            ServiceLimits {
                max_requests: Some(1),
                ..ServiceLimits::default()
            }
        }
    }

    #[tokio::test]
    async fn a_request_has_its_place_until_it_is_answered_or_dropped() {
        let answers = Arc::new(Semaphore::new(0));
        let router = mount(Slow(Arc::clone(&answers)));
        let get = || {
            let request = Request::get("/").body(Body::empty()).unwrap();
            Box::pin(router.clone().oneshot(request))
        };
        let (mut first, mut second) = (get(), get());
        let wait = Duration::from_millis(20);
        assert!(tokio::time::timeout(wait, &mut first).await.is_err());
        assert_eq!(
            get().await.unwrap().status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        drop(first);
        assert!(tokio::time::timeout(wait, &mut second).await.is_err());
        answers.add_permits(1);
        assert_eq!(second.await.unwrap().status(), StatusCode::OK);
        assert_eq!(get().await.unwrap().status(), StatusCode::OK);
    }

    #[cfg(feature = "logger")]
    #[tokio::test]
    async fn a_rejection_logs_the_address_the_service_reads() {
        use std::io::{Read as _, Seek as _};

        let log = Arc::new(tempfile::tempfile().unwrap());
        let subscriber = tracing_subscriber::fmt().with_writer(Arc::clone(&log));
        let guard = tracing::subscriber::set_default(subscriber.finish());
        let request = Request::get("/").header("x-caller", "192.0.2.7");
        let request = request.body(Body::empty()).unwrap();
        let answer = mount(Closed { places: 1 }).oneshot(request).await.unwrap();
        assert_eq!(answer.status(), StatusCode::UNAUTHORIZED);
        drop(guard);
        let mut text = String::new();
        let mut file = &*log;
        file.rewind().unwrap();
        file.read_to_string(&mut text).unwrap();
        assert!(
            text.contains("192.0.2.7") && text.contains("closed_receive"),
            "{text}"
        );
    }
}
