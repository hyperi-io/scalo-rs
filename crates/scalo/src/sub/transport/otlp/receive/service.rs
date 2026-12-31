// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/service.rs
// Purpose:   The OTLP service an app answers, over gRPC and HTTP
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{ConnectInfo, Request};
use axum::response::{IntoResponse as _, Response};
use axum::routing::post;
use http::request::Parts;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use tokio::time::Instant;

use super::super::OFF_WORKER_BYTES;
use super::config::OtlpListenConfig;
use super::decode::{OtlpDecodeError, OtlpExport, OtlpSignal, count_entries};
use super::tokens::Tokens;
use super::wire::{Protocol, Taken, is_grpc};
use crate::compression::Codec;
use crate::http_server::service::Checks;
use crate::http_server::whole::{Sent, off_worker, reserve};
use crate::http_server::{Asked, Refusal, Service, ServiceLimits};
use crate::tls::PeerCertificate;
use crate::transport::error::TransportResult;
use crate::transport::hold::hold_budget;
use crate::transport::in_flight::{BytesKind, InFlight, InFlightBudget};
use crate::transport::stored_count::CountHeaders;

/// Who sent a request.
///
/// [`OtlpReceiver`](super::OtlpReceiver) fills it in. An app that mounts an
/// [`OtlpService`] behind its own TLS puts one in the request's extensions, as
/// tonic's `Connected::ConnectInfo` or from a layer, and without one the
/// address comes from axum's `ConnectInfo<SocketAddr>` and the certificate from
/// an `Arc<PeerCertificate>`, which [`HttpServer`](crate::http_server::HttpServer)
/// puts there.
#[derive(Debug, Clone, Default)]
pub struct OtlpPeer {
    /// The address the connection came from.
    pub addr: Option<SocketAddr>,
    /// The client certificate the listener verified.
    pub certificate: Option<Arc<PeerCertificate>>,
}

/// An export request with who sent it.
#[derive(Debug)]
#[non_exhaustive]
pub struct OtlpRequest {
    /// The records, points or spans.
    pub export: OtlpExport,
    /// The request's headers, gRPC metadata included.
    pub headers: HeaderMap,
    /// What the app's own layers and server left with the request, such as who
    /// a layer found it to be from. An [`OtlpPeer`] is in `peer` instead.
    pub extensions: http::Extensions,
    /// Who sent it.
    pub peer: OtlpPeer,
    /// The id of the bearer token it came with. `None` when none is asked for.
    pub token_id: Option<Arc<str>>,
    /// When the sender is told to try again if there's no answer yet.
    pub deadline: Instant,
    /// The decoded size on the wire, in bytes.
    pub bytes: usize,
    /// The memory reserved for it, given back when this drops. Move it out to
    /// hold it for as long as the records are held.
    pub in_flight: InFlight,
}

impl OtlpRequest {
    /// Reserve `bytes` more in [`in_flight`](Self::in_flight), for what an app
    /// makes of the request beside it.
    ///
    /// # Errors
    ///
    /// The answer to give when they don't fit: try again, or too large when the
    /// whole budget couldn't hold them.
    pub fn reserve(&mut self, bytes: usize) -> Result<(), OtlpAnswer> {
        reserve(&mut self.in_flight, bytes, BytesKind::ToAllocate)
            .map_err(|refusal| OtlpAnswer::new(Outcome::Refused(refusal)))
    }
}

/// How an app answers a request.
#[derive(Debug, Clone)]
#[must_use = "an answer does nothing until the handler returns it"]
pub struct OtlpAnswer {
    outcome: Outcome,
    headers: HeaderMap,
}

#[derive(Debug, Clone)]
enum Outcome {
    /// Taken, and counted in the stored header.
    Stored(Taken),
    /// Taken into memory, so no count goes with it.
    Queued,
    Refused(Refusal),
}

impl OtlpAnswer {
    fn new(outcome: Outcome) -> Self {
        Self {
            outcome,
            headers: HeaderMap::new(),
        }
    }

    /// Every record is safe, wherever the app keeps it.
    pub fn stored() -> Self {
        Self::new(Outcome::Stored(Taken::default()))
    }

    /// All but `rejected` records are safe, and the sender must not send the
    /// request again: OTLP's partial success, which names no record. `message`
    /// says why, its first 1024 bytes sent.
    pub fn partial(rejected: usize, message: impl Into<String>) -> Self {
        Self::new(Outcome::Stored(Taken {
            rejected,
            message: message.into(),
        }))
    }

    /// The records are queued in memory. The sender is told they were taken,
    /// with no count of records stored.
    pub(super) fn queued() -> Self {
        Self::new(Outcome::Queued)
    }

    /// Nothing was kept, and the sender is to send the request again, after
    /// `after` when there is one.
    pub fn busy(after: Option<Duration>) -> Self {
        let refusal = Refusal::busy("the records are not stored: send them again");
        Self::new(Outcome::Refused(match after {
            Some(after) => refusal.after(after),
            None => refusal,
        }))
    }

    /// Nothing was kept, and a request with fewer records would do.
    pub fn too_large(message: impl Into<String>) -> Self {
        let message = format!("too large: {}", message.into());
        Self::new(Outcome::Refused(Refusal::too_large(message)))
    }

    /// Nothing was kept, and the same request can never be taken.
    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(Outcome::Refused(Refusal::invalid(message.into())))
    }

    /// Send `name` with the answer: a header, or gRPC metadata. One the protocol
    /// sets itself, such as `grpc-status` or `content-type`, is left out.
    pub fn header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.insert(name, value);
        self
    }
}

/// What an app does with each export request.
///
/// The answer goes out when the future ends, so an app returns
/// [`stored`](OtlpAnswer::stored) once the records are where a crash can't lose
/// them. The future is dropped at the request's `deadline`, and the sender told
/// to send again, so records stored after that come twice.
pub trait OtlpHandler: Send + Sync + 'static {
    /// Take `request`, and say what became of it.
    ///
    /// It runs in the request's own task, inside the app's layers, so a
    /// task-local one of them set can be read here.
    fn receive(&self, request: OtlpRequest) -> impl Future<Output = OtlpAnswer> + Send;
}

impl<H: OtlpHandler> OtlpHandler for Arc<H> {
    fn receive(&self, request: OtlpRequest) -> impl Future<Output = OtlpAnswer> + Send {
        H::receive(self, request)
    }
}

/// OTLP receiving for an app's own server: gRPC and HTTP, protobuf and JSON,
/// logs, metrics and traces.
///
/// With no `tokens` in its config it takes a request from anyone who can reach
/// it.
///
/// ```rust,ignore
/// // The `config` feature, once `config::setup` has run.
/// let otlp = OtlpService::new(&OtlpListenConfig::from_cascade()?, handler)?;
/// // Beside another gRPC service, on one port:
/// let routes = tonic::service::Routes::from(otlp.router()).add_service(vector);
/// tonic::transport::Server::builder().accept_http1(true).add_routes(routes);
/// ```
pub struct OtlpService<H> {
    inner: Arc<Inner<H>>,
}

impl<H> Clone for OtlpService<H> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// A request's export, that one's size and the memory it has.
type Decoded = (OtlpExport, usize, InFlight);

struct Inner<H> {
    handler: H,
    signals: Vec<OtlpSignal>,
    tokens: Option<Tokens>,
    count: Option<CountHeaders>,
    max_entries: usize,
    max_hold: Duration,
    limits: ServiceLimits,
}

/// Builds an [`OtlpService`].
#[must_use]
pub struct OtlpServiceBuilder<H> {
    inner: Inner<H>,
}

impl<H: OtlpHandler> OtlpServiceBuilder<H> {
    /// Take these signals alone. The rest answer as a path that isn't there.
    pub fn signals(mut self, signals: impl IntoIterator<Item = OtlpSignal>) -> Self {
        self.inner.signals.clear();
        for signal in signals {
            if !self.inner.signals.contains(&signal) {
                self.inner.signals.push(signal);
            }
        }
        self
    }

    /// The longest an answer is held, in place of `max_hold_ms`. At least a
    /// millisecond, since a shorter one would turn every request down.
    pub fn max_hold(mut self, max_hold: Duration) -> Self {
        self.inner.max_hold = max_hold.max(Duration::from_millis(1));
        self
    }

    /// Reserve from `budget`, shared with whatever else reads bodies, in place
    /// of one of `max_in_flight_bytes`.
    pub fn budget(mut self, budget: InFlightBudget) -> Self {
        self.inner.limits.budget = budget;
        self
    }

    /// Tell senders to try again while `pressure` holds intake.
    #[cfg(feature = "governor")]
    pub fn pressure(mut self, pressure: Arc<crate::governor::UnifiedPressure>) -> Self {
        self.inner.limits.pressure = Some(pressure);
        self
    }

    /// The service.
    #[must_use]
    pub fn build(self) -> OtlpService<H> {
        OtlpService {
            inner: Arc::new(self.inner),
        }
    }
}

impl<H: OtlpHandler> OtlpService<H> {
    /// A service that hands each request to `handler`, within the limits and
    /// with the tokens of `config`.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a limit out of range, a token that is empty,
    /// weak or can't be read, or a header name that isn't one.
    pub fn new(config: &OtlpListenConfig, handler: H) -> TransportResult<Self> {
        Ok(Self::builder(config, handler)?.build())
    }

    /// [`new`](Self::new), with more to set.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    pub fn builder(
        config: &OtlpListenConfig,
        handler: H,
    ) -> TransportResult<OtlpServiceBuilder<H>> {
        config.validate()?;
        let reload = Duration::from_secs(config.reload_interval_secs);
        let body_timeout = Duration::from_millis(config.body_timeout_ms);
        let limits = ServiceLimits {
            max_body_bytes: config.max_body_bytes,
            body_timeout: Some(body_timeout).filter(|limit| !limit.is_zero()),
            max_requests: None,
            budget: InFlightBudget::new(config.max_in_flight_bytes)?,
            ..ServiceLimits::default()
        };
        let inner = Inner {
            handler,
            signals: vec![OtlpSignal::Logs, OtlpSignal::Metrics, OtlpSignal::Traces],
            tokens: Tokens::new(&config.tokens, reload)?,
            count: config
                .stored_count
                .as_ref()
                .map(|count| count.compile("OTLP"))
                .transpose()?,
            max_entries: config.max_entries,
            max_hold: Duration::from_millis(config.max_hold_ms),
            limits,
        };
        Ok(OtlpServiceBuilder { inner })
    }

    /// The routes: the gRPC `Export` methods, and `POST /v1/logs`,
    /// `/v1/metrics` and `/v1/traces`. Serve them as they are, merge them into
    /// an app's router, or hand them to tonic as `Routes::from`.
    pub fn router(&self) -> Router {
        // In the handlers, because axum's middleware costs a small request
        // more than the checks do.
        let checks = Arc::new(Checks::new(self.clone()));
        self.inner.route_each(move |signal, by_grpc, request| {
            let checks = Arc::clone(&checks);
            async move {
                let limits = Arc::clone(&checks.limits);
                let inner = &checks.service.inner;
                let next = |head, body| inner.respond(signal, by_grpc, head, body, limits);
                checks.run(request, next).await
            }
        })
    }
}

/// When a request's token was looked at, which its sender's own deadline counts.
#[derive(Clone)]
struct Started(Instant);

/// The id of the token a request came with.
#[derive(Clone)]
struct TokenId(Arc<str>);

impl<H: OtlpHandler> Service for OtlpService<H> {
    fn name(&self) -> &'static str {
        "otlp"
    }

    fn limits(&self) -> ServiceLimits {
        self.inner.limits.clone()
    }

    async fn sign_in(&self, head: &mut Parts) -> Result<(), Refusal> {
        let started = Started(Instant::now());
        let Some(tokens) = &self.inner.tokens else {
            return Ok(());
        };
        let id = tokens.check(&head.headers).await.map_err(|rejection| {
            let needed = "a bearer token this receiver takes is needed";
            Refusal::unauthenticated(rejection, needed)
        })?;
        head.extensions.insert(started);
        head.extensions.insert(TokenId(id));
        Ok(())
    }

    fn caller(&self, head: &Parts) -> Option<IpAddr> {
        Some(addr_of(&head.extensions)?.ip())
    }

    fn refuse(&self, asked: &Asked, refusal: &Refusal) -> Response {
        Protocol::of(asked).refused(refusal, HeaderMap::new())
    }

    fn routes(self: Arc<Self>) -> Router {
        let inner = Arc::clone(&self.inner);
        self.inner.route_each(move |signal, by_grpc, mut request| {
            let inner = Arc::clone(&inner);
            async move {
                let limits = request.extensions_mut().remove();
                let limits = limits.unwrap_or_else(|| Arc::new(inner.limits.clone()));
                let (head, body) = request.into_parts();
                inner.respond(signal, by_grpc, head, body, limits).await
            }
        })
    }
}

impl<H: OtlpHandler> Inner<H> {
    /// Each signal's two routes, with `answer` told the signal and whether it is
    /// the gRPC one.
    fn route_each<A, F>(&self, answer: A) -> Router
    where
        A: Fn(OtlpSignal, bool, Request) -> F + Clone + Send + Sync + 'static,
        F: Future<Output = Response> + Send + 'static,
    {
        let mut router = Router::new();
        for &signal in &self.signals {
            let (grpc, http) = match signal {
                OtlpSignal::Logs => (
                    "/opentelemetry.proto.collector.logs.v1.LogsService/Export",
                    "/v1/logs",
                ),
                OtlpSignal::Metrics => (
                    "/opentelemetry.proto.collector.metrics.v1.MetricsService/Export",
                    "/v1/metrics",
                ),
                OtlpSignal::Traces => (
                    "/opentelemetry.proto.collector.trace.v1.TraceService/Export",
                    "/v1/traces",
                ),
            };
            for (path, by_grpc) in [(grpc, true), (http, false)] {
                let answer = answer.clone();
                let route = post(move |request: Request| answer(signal, by_grpc, request));
                router = router.route(path, route);
            }
        }
        router
    }

    async fn respond(
        self: &Arc<Self>,
        signal: OtlpSignal,
        by_grpc: bool,
        head: Parts,
        body: Body,
        limits: Arc<ServiceLimits>,
    ) -> Response {
        let protocol = if !by_grpc {
            let Some(protocol) = Protocol::of_http(&head.headers) else {
                let taken = "send application/x-protobuf or application/json";
                return Refusal::unsupported(taken).into_response();
            };
            protocol
        } else if is_grpc(&head.headers) {
            Protocol::Grpc
        } else {
            // A plain HTTP client would read a gRPC error as a success.
            return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
        };
        let is_counted = self
            .count
            .as_ref()
            .is_some_and(|count| head.headers.contains_key(&count.sent));
        let (records, mut answer) = match self.take(signal, protocol, head, body, limits).await {
            Ok(taken) => taken,
            Err(refusal) => return refusal.into_response(),
        };
        match &answer.outcome {
            Outcome::Stored(taken) => {
                if let Some(count) = self.count.as_ref().filter(|_| is_counted) {
                    let stored = records.saturating_sub(taken.rejected);
                    answer
                        .headers
                        .insert(count.stored.clone(), HeaderValue::from(stored));
                }
                protocol.taken(signal, taken, answer.headers)
            }
            Outcome::Queued => protocol.taken(signal, &Taken::default(), answer.headers),
            Outcome::Refused(refusal) => {
                tracing::debug!(?signal, ?refusal, "OTLP request turned down");
                refusal.count("otlp", None);
                protocol.refused(refusal, answer.headers)
            }
        }
    }

    /// The records in `body` and what the handler said of them.
    async fn take(
        self: &Arc<Self>,
        signal: OtlpSignal,
        protocol: Protocol,
        mut head: Parts,
        body: Body,
        limits: Arc<ServiceLimits>,
    ) -> Result<(usize, OtlpAnswer), Refusal> {
        let started = head.extensions.remove();
        let started = started.map_or_else(Instant::now, |Started(at)| at);
        let is_grpc = protocol == Protocol::Grpc;
        let mut sent = Sent::read(&head.headers, body, is_grpc, limits).await?;
        (sent.body, sent.codec) = protocol.message(sent.body, sent.codec)?;
        let (export, bytes, in_flight) = self.decode(signal, protocol, sent).await?;
        let peer = peer_of(&head.extensions);
        head.extensions.remove::<ConnectInfo<OtlpPeer>>();
        head.extensions.remove::<OtlpPeer>();
        let token_id = head.extensions.remove().map(|TokenId(id)| id);

        let records = export.len();
        // The sender's clock started with the request, ours once it was here.
        let arrived = Instant::now();
        let sender = is_grpc
            .then(|| sender_deadline(&head.headers))
            .flatten()
            .map(|whole| whole.saturating_sub(arrived.duration_since(started)));
        let hold = hold_budget(self.max_hold, sender);
        if hold.is_zero() {
            let late = "the deadline passed as the request arrived: send it again";
            return Err(Refusal::busy(late));
        }
        // A hold too long to add is a year, as for a held answer.
        let deadline = arrived
            .checked_add(hold)
            .unwrap_or_else(|| arrived + Duration::from_hours(8760));
        let request = OtlpRequest {
            export,
            headers: head.headers,
            extensions: head.extensions,
            peer,
            token_id,
            deadline,
            bytes,
            in_flight,
        };
        let answer = std::pin::pin!(self.handler.receive(request));
        let answer = tokio::time::timeout_at(deadline, answer)
            .await
            .unwrap_or_else(|_| OtlpAnswer::busy(None));
        Ok((records, answer))
    }

    /// `sent` decompressed, counted and decoded, with what it takes reserved
    /// before each step.
    async fn decode(
        self: &Arc<Self>,
        signal: OtlpSignal,
        protocol: Protocol,
        sent: Sent,
    ) -> Result<Decoded, Refusal> {
        if sent.codec == Codec::None && sent.body.len() < OFF_WORKER_BYTES {
            return self.decode_now(signal, protocol, sent);
        }
        let inner = Arc::clone(self);
        off_worker(move || inner.decode_now(signal, protocol, sent)).await?
    }

    fn decode_now(
        &self,
        signal: OtlpSignal,
        protocol: Protocol,
        mut sent: Sent,
    ) -> Result<Decoded, Refusal> {
        sent.unpack(false)?;
        let Sent {
            // Goes after the body, which it is for.
            mut in_flight,
            body: message,
            ..
        } = sent;
        let encoding = protocol.encoding();
        let refused = |e: OtlpDecodeError| match e {
            OtlpDecodeError::TooManyEntries { .. } => {
                Refusal::too_large(e.to_string()).reason("entries")
            }
            OtlpDecodeError::Malformed(_) => Refusal::invalid(e.to_string()),
        };
        let counted =
            count_entries(signal, encoding, &message, self.max_entries).map_err(refused)?;
        // The decoder copies every string and byte field out of the message.
        let bytes = message.len();
        let decoded = counted.held.saturating_add(bytes);
        let most = decoded.saturating_add(counted.moved);
        reserve(&mut in_flight, most, BytesKind::ToAllocate)?;
        let export = OtlpExport::decode_counted(signal, encoding, message).map_err(refused)?;
        in_flight.shrink_to(decoded);
        Ok((export, bytes, in_flight))
    }
}

/// Who sent the request, as an app's own server left it.
fn left_by_app(extensions: &http::Extensions) -> Option<&OtlpPeer> {
    let left = extensions.get::<ConnectInfo<OtlpPeer>>();
    let left = left.map(|ConnectInfo(peer)| peer);
    left.or_else(|| extensions.get::<OtlpPeer>())
}

fn addr_of(extensions: &http::Extensions) -> Option<SocketAddr> {
    if let Some(peer) = left_by_app(extensions) {
        return peer.addr;
    }
    let addr = extensions.get::<ConnectInfo<SocketAddr>>();
    addr.map(|ConnectInfo(addr)| *addr)
}

/// Who sent the request, from what its server left in the extensions.
fn peer_of(extensions: &http::Extensions) -> OtlpPeer {
    left_by_app(extensions)
        .cloned()
        .unwrap_or_else(|| OtlpPeer {
            addr: addr_of(extensions),
            certificate: extensions.get::<Arc<PeerCertificate>>().cloned(),
        })
}

/// The deadline a gRPC sender set in `grpc-timeout`.
fn sender_deadline(headers: &HeaderMap) -> Option<Duration> {
    crate::transport::hold::grpc_timeout(headers.get("grpc-timeout")?.to_str().ok()?)
}
