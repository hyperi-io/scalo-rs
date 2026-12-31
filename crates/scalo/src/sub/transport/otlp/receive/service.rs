// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/service.rs
// Purpose:   The OTLP service an app answers, over gRPC and HTTP
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::{ConnectInfo, Request, State};
use axum::response::{IntoResponse as _, Response};
use axum::routing::post;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use tokio::time::Instant;

use super::super::OFF_WORKER_BYTES;
use super::config::OtlpListenConfig;
use super::decode::{OtlpDecodeError, OtlpExport, OtlpSignal, count_entries};
use super::plain_size::{decoder_needs, named_size, takes_one_buffer};
use super::tokens::Tokens;
use super::wire::{
    Protocol, Refusal, Taken, count_too_large, is_grpc, out_of_memory, read_body, reserve,
    too_large,
};
use crate::compression::Codec;
use crate::tls::PeerCertificate;
use crate::transport::error::TransportResult;
use crate::transport::hold::hold_budget;
use crate::transport::in_flight::{BytesKind, InFlight, InFlightBudget};
use crate::transport::request_queue::{BodyDecoders, body_codec};
use crate::transport::stored_count::CountHeaders;

/// How many times its size a zstd body that names none is first taken to be. One
/// that is larger is decompressed again, held to the most it may be.
const EXPANSION: usize = 16;

/// The codings a request's body may have, in `grpc-accept-encoding`'s form.
pub(super) const CODINGS: &str = if cfg!(feature = "compression") {
    "identity,gzip,zstd"
} else {
    "identity,gzip"
};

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
        Self::new(Outcome::Refused(Refusal::Busy {
            message: "the records are not stored: send them again".into(),
            after,
        }))
    }

    /// Nothing was kept, and a request with fewer records would do.
    pub fn too_large(message: impl Into<String>) -> Self {
        let message = format!("too large: {}", message.into());
        Self::new(Outcome::Refused(Refusal::TooLarge(message)))
    }

    /// Nothing was kept, and the same request can never be taken.
    pub fn refused(message: impl Into<String>) -> Self {
        Self::new(Outcome::Refused(Refusal::Invalid(message.into())))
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

struct Inner<H> {
    handler: H,
    signals: Vec<OtlpSignal>,
    tokens: Option<Tokens>,
    count: Option<CountHeaders>,
    budget: InFlightBudget,
    decoders: BodyDecoders,
    max_body_bytes: usize,
    max_entries: usize,
    body_timeout: Option<Duration>,
    max_hold: Duration,
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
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
        self.inner.budget = budget;
        self
    }

    /// Tell senders to try again while `pressure` holds intake.
    #[cfg(feature = "governor")]
    pub fn pressure(mut self, pressure: Arc<crate::governor::UnifiedPressure>) -> Self {
        self.inner.pressure = Some(pressure);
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
        let inner = Inner {
            handler,
            signals: vec![OtlpSignal::Logs, OtlpSignal::Metrics, OtlpSignal::Traces],
            tokens: Tokens::new(&config.tokens, reload)?,
            count: config
                .stored_count
                .as_ref()
                .map(|count| count.compile("OTLP"))
                .transpose()?,
            budget: InFlightBudget::new(config.max_in_flight_bytes)?,
            decoders: BodyDecoders::new()?,
            max_body_bytes: config.max_body_bytes,
            max_entries: config.max_entries,
            body_timeout: (config.body_timeout_ms > 0)
                .then(|| Duration::from_millis(config.body_timeout_ms)),
            max_hold: Duration::from_millis(config.max_hold_ms),
            #[cfg(feature = "governor")]
            pressure: None,
        };
        Ok(OtlpServiceBuilder { inner })
    }

    /// The routes: the gRPC `Export` methods, and `POST /v1/logs`,
    /// `/v1/metrics` and `/v1/traces`. Serve them as they are, merge them into
    /// an app's router, or hand them to tonic as `Routes::from`.
    pub fn router(&self) -> Router {
        let mut router = Router::new();
        for &signal in &self.inner.signals {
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
            let by_grpc = move |State(service): State<Self>, request: Request| async move {
                if !is_grpc(request.headers()) {
                    // A plain HTTP client would read a gRPC error as a success.
                    return StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
                }
                service.inner.answer(signal, Protocol::Grpc, request).await
            };
            let by_http = move |State(service): State<Self>, request: Request| async move {
                match Protocol::of_http(request.headers()) {
                    Some(protocol) => service.inner.answer(signal, protocol, request).await,
                    None => Protocol::Http(super::decode::OtlpEncoding::Json).refused(
                        &Refusal::Unsupported(
                            "send application/x-protobuf or application/json".to_string(),
                        ),
                        HeaderMap::new(),
                    ),
                }
            };
            router = router.route(grpc, post(by_grpc)).route(http, post(by_http));
        }
        router.with_state(self.clone())
    }
}

impl<H: OtlpHandler> Inner<H> {
    async fn answer(
        self: &Arc<Self>,
        signal: OtlpSignal,
        protocol: Protocol,
        request: Request,
    ) -> Response {
        let is_counted = self
            .count
            .as_ref()
            .is_some_and(|count| request.headers().contains_key(&count.sent));
        let (records, mut answer) = match self.take(signal, protocol, request).await {
            Ok(taken) => taken,
            Err(refusal) => (0, OtlpAnswer::new(Outcome::Refused(refusal))),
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
                protocol.refused(refusal, answer.headers)
            }
        }
    }

    /// The records in `request` and what the handler said of them.
    async fn take(
        self: &Arc<Self>,
        signal: OtlpSignal,
        protocol: Protocol,
        request: Request,
    ) -> Result<(usize, OtlpAnswer), Refusal> {
        let started = Instant::now();
        let (mut parts, body) = request.into_parts();
        let peer = peer_of(&mut parts.extensions);
        let token_id = match &self.tokens {
            None => None,
            Some(tokens) => match tokens.check(&parts.headers).await {
                Ok(id) => Some(id),
                Err(rejection) => {
                    let ip = peer.addr.map(|addr| addr.ip());
                    crate::http_server::inbound::record_rejection("otlp_receive", rejection, ip);
                    return Err(Refusal::Unauthenticated);
                }
            },
        };
        #[cfg(feature = "governor")]
        if self.pressure.as_ref().is_some_and(|p| p.should_hold()) {
            shed("pressure");
            return Err(Refusal::Busy {
                message: "the receiver is short of memory: send it again".into(),
                after: Some(Duration::from_secs(1)),
            });
        }
        let codec = body_codec(&parts.headers, &protocol.coding_header()).ok_or_else(|| {
            Refusal::Unsupported(format!("the body's compression is none of {CODINGS}"))
        })?;
        let read = read_body(protocol, body, self.max_body_bytes, &self.budget);
        let (body, in_flight) = match self.body_timeout {
            None => read.await?,
            Some(limit) => {
                tokio::time::timeout(limit, read)
                    .await
                    .map_err(|_| Refusal::Busy {
                        message: "the body took too long to arrive: send it again".into(),
                        after: None,
                    })??
            }
        };
        let (body, codec) = protocol.message(body, codec)?;
        let (export, bytes, in_flight) = self
            .decode(signal, protocol, codec, body, in_flight)
            .await?;

        let records = export.len();
        // The sender's clock started with the request, ours once it was here.
        let arrived = Instant::now();
        let sender = (protocol == Protocol::Grpc)
            .then(|| sender_deadline(&parts.headers))
            .flatten()
            .map(|whole| whole.saturating_sub(arrived.duration_since(started)));
        let hold = hold_budget(self.max_hold, sender);
        if hold.is_zero() {
            return Err(Refusal::Busy {
                message: "the deadline passed as the request arrived: send it again".into(),
                after: None,
            });
        }
        // A hold too long to add is a year, as for a held answer.
        let deadline = arrived
            .checked_add(hold)
            .unwrap_or_else(|| arrived + Duration::from_hours(8760));
        let request = OtlpRequest {
            export,
            headers: parts.headers,
            extensions: parts.extensions,
            peer,
            token_id,
            deadline,
            bytes,
            in_flight,
        };
        let answer = tokio::time::timeout_at(deadline, self.handler.receive(request))
            .await
            .unwrap_or_else(|_| OtlpAnswer::busy(None));
        Ok((records, answer))
    }

    /// `body` decompressed, counted and decoded, with what it takes reserved
    /// before each step.
    async fn decode(
        self: &Arc<Self>,
        signal: OtlpSignal,
        protocol: Protocol,
        codec: Codec,
        body: Bytes,
        in_flight: InFlight,
    ) -> Result<(OtlpExport, usize, InFlight), Refusal> {
        if codec == Codec::None && body.len() < OFF_WORKER_BYTES {
            return self.decode_now(signal, protocol, codec, in_flight, body);
        }
        let inner = Arc::clone(self);
        tokio::task::spawn_blocking(move || {
            inner.decode_now(signal, protocol, codec, in_flight, body)
        })
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
    }

    fn decode_now(
        &self,
        signal: OtlpSignal,
        protocol: Protocol,
        codec: Codec,
        // Goes after the body, which it is for.
        mut in_flight: InFlight,
        body: Bytes,
    ) -> Result<(OtlpExport, usize, InFlight), Refusal> {
        let message = if codec == Codec::None {
            body
        } else {
            let sent = in_flight.bytes();
            let plain = self.decompress(codec, &body, &mut in_flight)?;
            drop(body);
            in_flight.shrink_to(in_flight.bytes() - sent);
            Bytes::from(plain)
        };
        let encoding = protocol.encoding();
        let refused = |e: OtlpDecodeError| match e {
            OtlpDecodeError::TooManyEntries { .. } => {
                count_too_large("entries");
                Refusal::TooLarge(e.to_string())
            }
            OtlpDecodeError::Malformed(_) => Refusal::Invalid(e.to_string()),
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

    /// `body` decompressed, with the plain size reserved beside it.
    fn decompress(
        &self,
        codec: Codec,
        body: &[u8],
        in_flight: &mut InFlight,
    ) -> Result<Vec<u8>, Refusal> {
        use std::io::ErrorKind;

        let sent = in_flight.bytes();
        let invalid = |e: std::io::Error| Refusal::Invalid(format!("the {codec} body: {e}"));
        let decoder = decoder_needs(codec, body, self.max_body_bytes).map_err(invalid)?;
        // What the budget could hold beside the body as sent. The text's old buffer,
        // half of the new one, is there while it moves. One buffer never does.
        let left = self.budget.max_bytes().saturating_sub(sent);
        let fits = self.max_body_bytes.min(left);
        let named = named_size(codec, body);
        let whole = named
            .filter(|&size| size <= fits && takes_one_buffer(codec, body, size))
            .unwrap_or_default();
        let most = fits.min(left / 3 * 2).max(whole);
        // A size that lies costs a second try.
        let guess = named
            .unwrap_or_else(|| body.len().saturating_mul(EXPANSION))
            .max(decoder.limit)
            .clamp(OFF_WORKER_BYTES.min(most), most);
        let limits = [guess, most];
        let tries = if guess == most { 1 } else { 2 };
        for &limit in limits.iter().take(tries) {
            in_flight.shrink_to(sent);
            // One that needs more than the budget gets all of it, alone. With none
            // left, one byte is still asked for, and refused.
            let needed = (decoder.bytes + limit + limit.div_ceil(2)).min(left.max(1));
            reserve(in_flight, needed, BytesKind::ToAllocate)?;
            match self.decoders.decode(codec, body, limit) {
                Ok(plain) => {
                    in_flight.shrink_to(sent + plain.capacity());
                    return Ok(plain);
                }
                Err(e) if e.kind() == ErrorKind::FileTooLarge => {}
                Err(e) if e.kind() == ErrorKind::OutOfMemory => return Err(out_of_memory()),
                Err(e) => return Err(invalid(e)),
            }
        }
        let reason = if most == self.max_body_bytes {
            "body_bytes"
        } else {
            "in_flight_bytes"
        };
        let text = format!("over {most} bytes once decompressed");
        Err(too_large(reason, &text))
    }
}

/// Count a request told to try again before the app saw it.
pub(super) fn shed(reason: &'static str) {
    metrics::counter!(
        "transport_backpressured_total",
        "transport" => "otlp",
        "reason" => reason
    )
    .increment(1);
}

/// Who sent the request, from what its server left in the extensions.
fn peer_of(extensions: &mut http::Extensions) -> OtlpPeer {
    if let Some(ConnectInfo(peer)) = extensions.remove::<ConnectInfo<OtlpPeer>>() {
        return peer;
    }
    extensions.remove::<OtlpPeer>().unwrap_or_else(|| OtlpPeer {
        addr: extensions
            .get::<ConnectInfo<SocketAddr>>()
            .map(|ConnectInfo(addr)| *addr),
        certificate: extensions.get::<Arc<PeerCertificate>>().cloned(),
    })
}

/// The deadline a gRPC sender set in `grpc-timeout`.
fn sender_deadline(headers: &HeaderMap) -> Option<Duration> {
    crate::transport::hold::grpc_timeout(headers.get("grpc-timeout")?.to_str().ok()?)
}
