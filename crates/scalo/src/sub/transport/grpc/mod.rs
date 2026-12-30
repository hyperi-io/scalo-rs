// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/mod.rs
// Purpose:   gRPC transport backend
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # gRPC Transport
//!
//! Native gRPC transport using tonic. Supports client mode (sending),
//! server mode (receiving), or both.
//!
//! ## Native Protocol
//!
//! Lightweight bulk bytes transfer via `scalo.transport.v1.Transport/Push`.
//! Payload is opaque bytes (JSON, MsgPack, or Arrow IPC) with a format hint.
//!
//! ## Vector Wire Protocol Compatibility (optional)
//!
//! When the `transport-grpc-vector-compat` feature is enabled and
//! `GrpcConfig::vector_compat` is true, the server also accepts
//! `vector.Vector/PushEvents` RPCs from legacy Vector sinks.
//!
//! ## Held responses
//!
//! Once a caller that releases every token it takes arms the server, a push is
//! answered only when its records are released: `OK` when they were
//! delivered, dropped by policy or dead-lettered, `Unavailable` when they were
//! not, which senders retry. A response still held when its hold budget runs
//! out, or at the drain deadline after `close()`, is answered `Unavailable`
//! too. Unarmed, or with acknowledgements disabled, the server answers once
//! the records are queued for `recv`.
//!
//! ## Shutdown
//!
//! A receiving service shuts down in this order: `close()`, then `recv` until
//! it returns `TransportError::Closed`, then its final flush. `close()` refuses
//! new pushes with `Unavailable`, which senders retry.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::{GrpcTransport, GrpcConfig, TransportBase, TransportError, TransportReceiver};
//!
//! // Server mode (receive from remote senders)
//! let config = GrpcConfig::server("0.0.0.0:6000");
//! let transport = GrpcTransport::new(&config).await?;
//!
//! let records = transport.recv(100).await?.records;
//! // commit is a no-op for gRPC (no persistence)
//! transport.commit(&[]).await?;
//!
//! // Shutdown: stop intake, then take everything already acknowledged.
//! transport.close().await?;
//! loop {
//!     match transport.recv(100).await {
//!         Ok(batch) => { /* process batch.records */ }
//!         Err(TransportError::Closed) => break,
//!         Err(e) => return Err(e.into()),
//!     }
//! }
//! ```

pub mod batch;
pub(crate) mod bounded;
mod coalesce;
pub mod config;
pub(crate) use super::pending;
mod incoming;
mod passing;
pub mod proto;
pub mod token;

pub use super::hold::{HoldLadder, HoldLadderError, Rung, hold_budget};
pub use config::{CoalesceConfig, GRPC_ACCEPTS, GrpcConfig};
pub use token::GrpcToken;

use super::ack::{
    AckControl, AcknowledgementsConfig, AcknowledgingReceiver, DeadLetterReason, SinkConfirmation,
};
use super::core::{Lifecycle, Meter};
use super::error::{TransportError, TransportResult};
use super::finalizer::DeliveryStatus;
use super::proxy::Refusals;
use super::queue_bytes::{QueueBytes, record_bytes};
use super::tonic_channel::{ChannelTls, Channels};
use super::traits::{RecvBatch, TransportBase, TransportReceiver, TransportSender, send_in_turn};
use super::types::{Message, PayloadFormat, SendResult};
use super::work_batch::{Record, WorkBatch};
use crate::backoff::Backoff;
use batch::{BlockId, Body, Framed, Sample};
use passing::Passing;
use pending::{Held, Outcome, PendingRegistry};
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tonic::{Request, Response, Status};

/// Trailer on a push an armed server held past its hold budget: its records
/// may still be delivered, so the sender's retry can duplicate them.
pub(crate) const HOLD_EXPIRED: &str = "scalo-hold-expired";

/// How long a sender refused at the held-byte ceiling is asked to wait, sent
/// as `grpc-retry-pushback-ms`.
const RETRY_PUSHBACK_MS: u64 = 1_000;
const RETRY_PUSHBACK_KEY: &str = "grpc-retry-pushback-ms";

/// How long `close()` leaves held responses to be released before answering
/// the rest `Unavailable`, inside Kubernetes' default 30 s grace period.
const DEFAULT_DRAIN_DEADLINE: Duration = Duration::from_secs(20);

/// The spawned tonic serve loop.
type ServerTask = tokio::task::JoinHandle<Result<(), tonic::transport::Error>>;

/// Holds one `RouteBatch` with more records than `recv_buffer_size`, whole,
/// until `recv` has taken all of it.
///
/// The record queue can never reserve room for such a batch at once, so it
/// waits here and is admitted in one step or refused, as a batch that fits the
/// queue is. One batch at a time bounds what the slot holds.
#[derive(Default)]
struct OversizeSlot {
    state: parking_lot::Mutex<OversizeState>,
    /// Wakes a `recv` waiting on the record queue when a batch lands here.
    landed: tokio::sync::Notify,
}

#[derive(Default)]
struct OversizeState {
    records: VecDeque<Message<GrpcToken>>,
    closed: bool,
}

impl OversizeSlot {
    /// Admit a whole batch, or refuse it with the answer for the sender.
    fn admit(&self, batch: VecDeque<Message<GrpcToken>>) -> Result<(), Status> {
        let mut state = self.state.lock();
        if state.closed {
            return Err(receiver_closed());
        }
        if !state.records.is_empty() {
            return Err(receiver_full());
        }
        state.records = batch;
        drop(state);
        self.landed.notify_one();
        Ok(())
    }

    /// Move records into `out` until it holds `max`.
    fn take(&self, out: &mut Vec<Message<GrpcToken>>, max: usize) {
        let mut state = self.state.lock();
        let n = max.saturating_sub(out.len()).min(state.records.len());
        out.extend(state.records.drain(..n));
    }

    /// Refuse batches from now on. One already admitted stays for `recv`.
    fn close(&self) {
        self.state.lock().closed = true;
    }
}

/// The answer to a push the receive queue has no room for: `ResourceExhausted`,
/// which a sender retries.
pub(crate) fn receiver_full() -> Status {
    GrpcTransport::count_backpressured();
    Status::resource_exhausted("receiver buffer full")
}

/// The answer to a push after `close()`: `Unavailable`, which a sender retries.
pub(crate) fn receiver_closed() -> Status {
    GrpcTransport::count_refused();
    Status::unavailable("receiver closed")
}

/// The pressure governor a receive server sheds on, carried to the
/// Vector-compat handler as a request extension.
#[cfg(all(feature = "governor", feature = "transport-grpc-vector-compat"))]
#[derive(Clone)]
pub(crate) struct InboundGate(pub(crate) Arc<crate::governor::UnifiedPressure>);

/// Refuse a push with `Unavailable`, the gRPC analogue of HTTP 503, while the
/// pressure governor holds intake.
#[cfg(feature = "governor")]
pub(crate) fn shed_if_held(
    pressure: Option<&Arc<crate::governor::UnifiedPressure>>,
    pending: Option<&PendingRegistry>,
) -> Result<(), Status> {
    if pressure.is_some_and(|p| p.should_hold()) {
        #[cfg(feature = "metrics")]
        metrics::counter!(
            "transport_backpressured_total",
            "transport" => "grpc",
            "reason" => "pressure"
        )
        .increment(1);
        note_refusal(pending, "pressure");
        return Err(Status::unavailable("under pressure -- inbound held"));
    }
    Ok(())
}

/// Count a push refused before it was held, while responses are held.
pub(crate) fn note_refusal(pending: Option<&PendingRegistry>, reason: &'static str) {
    if let Some(pending) = pending.filter(|p| p.holding()) {
        pending.count_refused(reason);
    }
}

/// The deadline a sender set in its `grpc-timeout` header, read as tonic's
/// server reads it: at most 8 digits and a unit of H, M, S, m, u or n.
///
/// `None` when the header is absent or malformed. An app's own gRPC listener
/// that holds its answer passes this to [`hold_budget`] to answer before the
/// sender gives up.
///
/// ```
/// use std::time::Duration;
/// use scalo::transport::grpc::sender_deadline;
///
/// let mut metadata = tonic::metadata::MetadataMap::new();
/// assert_eq!(sender_deadline(&metadata), None);
/// metadata.insert("grpc-timeout", "1500m".parse()?);
/// assert_eq!(sender_deadline(&metadata), Some(Duration::from_millis(1500)));
/// # Ok::<(), tonic::metadata::errors::InvalidMetadataValue>(())
/// ```
#[must_use]
pub fn sender_deadline(metadata: &tonic::metadata::MetadataMap) -> Option<Duration> {
    super::hold::grpc_timeout(metadata.get("grpc-timeout")?.to_str().ok()?)
}

/// The answer to a push the held-byte ceiling has no room for:
/// `ResourceExhausted`, with the wait a sender's retry policy honours.
fn held_ceiling_full() -> Status {
    #[cfg(feature = "metrics")]
    metrics::counter!(
        "transport_backpressured_total",
        "transport" => "grpc",
        "reason" => "ceiling"
    )
    .increment(1);
    let mut status = Status::resource_exhausted("held responses at the held-byte ceiling");
    status.metadata_mut().insert(
        RETRY_PUSHBACK_KEY,
        tonic::metadata::MetadataValue::from(RETRY_PUSHBACK_MS),
    );
    status
}

/// Take the sequence range for a request of `len` records carrying `bytes`
/// and, while responses are held, reserve its bytes and hold it.
///
/// The request starts at `floor`: `Dropped` when some of its input was skipped
/// rather than queued.
pub(crate) fn admit(
    pending: Option<&Arc<PendingRegistry>>,
    sequence: &AtomicU64,
    sender_deadline: Option<Duration>,
    len: u64,
    bytes: u64,
    floor: DeliveryStatus,
) -> Result<(u64, Option<Held>), Status> {
    let Some(pending) = pending.filter(|p| p.holding()) else {
        return Ok((sequence.fetch_add(len, Ordering::Relaxed), None));
    };
    let Some(reservation) = pending.reserve(bytes) else {
        pending.count_refused("ceiling");
        return Err(held_ceiling_full());
    };
    let base = sequence.fetch_add(len, Ordering::Relaxed);
    let budget = pending.budget(sender_deadline);
    Ok((base, Some(reservation.hold(base, len, budget, floor))))
}

/// Answer a held request from its outcome: `OK` once every record was
/// delivered, dropped by policy or dead-lettered, `Unavailable` otherwise.
pub(crate) fn answer<T>(outcome: Outcome, response: T) -> Result<Response<T>, Status> {
    match outcome {
        Outcome::Released(
            DeliveryStatus::Delivered | DeliveryStatus::Dropped | DeliveryStatus::Rejected,
        ) => Ok(Response::new(response)),
        Outcome::Released(DeliveryStatus::Errored) => Err(Status::unavailable(
            "records not delivered downstream -- retry",
        )),
        Outcome::Expired => {
            let mut status =
                Status::unavailable("records not released within the hold budget -- retry");
            status
                .metadata_mut()
                .insert(HOLD_EXPIRED, tonic::metadata::MetadataValue::from(1_u32));
            Err(status)
        }
        Outcome::Shutdown => Err(Status::unavailable(
            "receiver shut down before its records were released -- retry",
        )),
    }
}

/// The server TLS for `listen_tls`, or `None` for a plaintext listener.
///
/// The client refuses a server that does not agree to h2 over ALPN, so the
/// listener always offers it.
async fn load_listen_tls(config: &GrpcConfig) -> TransportResult<Option<crate::tls::ServerTls>> {
    let Some(section) = &config.listen_tls else {
        return Ok(None);
    };
    let options = crate::tls::ServerTlsOptions {
        alpn_protocols: vec![b"h2".to_vec()],
        connection: config
            .listen
            .as_ref()
            .map(|listen| format!("grpc listener {listen}")),
    };
    crate::tls::ServerTls::load_with(section, options)
        .await
        .map(Some)
        .map_err(|e| TransportError::Config(format!("gRPC listen_tls: {e}")))
}

/// gRPC transport for inter-service communication.
///
/// Implements both `TransportSender` and `TransportReceiver`, so it also
/// satisfies the unified `Transport` trait via blanket impl.
pub struct GrpcTransport {
    /// Client for sending and its send deadline (None if server-only mode).
    wire: Option<Wire>,

    /// The stage joining small `send_batch` blocks (None if server-only mode
    /// or `coalesce.enabled` is false). Boxed, so the transport stays close in
    /// size to the other `AnySender` variants.
    coalesce: Option<Box<coalesce::Coalescer>>,

    /// Receiver channel (None if client-only mode).
    receiver: Option<tokio::sync::Mutex<mpsc::Receiver<Message<GrpcToken>>>>,

    /// A `RouteBatch` too large for the receiver channel, waiting for `recv`.
    oversize: Arc<OversizeSlot>,

    /// Record bytes queued for `recv`, against `max_queued_bytes`.
    queue_bytes: Arc<QueueBytes>,

    /// Responses held until their records are released (None if client-only
    /// mode).
    pending: Option<Arc<PendingRegistry>>,

    /// The `acknowledgements` section this transport was built with.
    acknowledgements: AcknowledgementsConfig,

    /// How long `close()` leaves held responses to be released.
    drain_deadline: Duration,

    /// Graceful-shutdown signal for the server task. Behind a
    /// `Mutex<Option<..>>` so `close(&self)` can take and fire it.
    shutdown_tx: parking_lot::Mutex<Option<oneshot::Sender<()>>>,

    /// Server task. `close()` awaits it and `Drop` aborts it: a dropped
    /// `JoinHandle` only detaches the task, leaving the listener bound.
    server_task: parking_lot::Mutex<Option<ServerTask>>,

    /// Closed, or the send side's proxy refused: either fails readiness.
    lifecycle: Lifecycle,

    /// Receive timeout (milliseconds).
    recv_timeout_ms: u64,

    /// Send deadline, end to end (milliseconds, 0 = none).
    send_timeout_ms: u64,

    /// Largest encoded message `send` and `send_batch` put on the wire,
    /// measured uncompressed, as the receiver's decoder measures it.
    max_message_size: usize,

    /// What one `RouteBatch` body `send_batch` puts on the wire may hold.
    body_limit: BodyLimit,

    /// Address the receive server bound (None if client-only mode).
    local_addr: Option<std::net::SocketAddr>,

    /// In-flight send count (for metrics).
    #[cfg(feature = "metrics")]
    inflight: Arc<AtomicU64>,

    /// Transport-level message filter engine.
    filter_engine: super::filter::TransportFilterEngine,
}

/// What each `RouteBatch` request is sent with: the client and the send
/// deadline.
#[derive(Clone)]
struct Wire {
    clients: Clients,
    /// The TLS settings of an `https://` endpoint, which names a handshake
    /// failure. `None` in plain text.
    settings: Option<crate::tls::ProfileSettings>,
    send_timeout_ms: u64,
    /// Whether the proxy is refusing CONNECT, shared with the transport's readiness.
    refusals: Refusals,
    /// Which failures are worth sending again after, shared with `send`.
    passing: Passing,
    /// In-flight send count (for metrics), shared with the transport's `send`.
    #[cfg(feature = "metrics")]
    inflight: Arc<AtomicU64>,
}

/// The answer to `RouteBatch` requests: the result, and the status code the
/// server answered the request that failed, if it answered.
#[derive(Debug, Clone)]
struct Answer {
    result: SendResult,
    code: Option<tonic::Code>,
    /// The records of the requests the server took before the one that failed.
    taken: usize,
    /// How long the server asked the sender to wait.
    retry_in: Option<Duration>,
}

/// The waits before a request the receiver had no room for goes again.
pub(in crate::transport) const RESEND: Backoff =
    Backoff::new(Duration::from_millis(50), Duration::from_secs(1));

/// How long the requests of a block the receiver took in part go again for.
/// Short, because a caller with a deadline of its own drops the answer at it and
/// sends the whole block again.
pub(in crate::transport) const RESEND_FOR: Duration = Duration::from_secs(2);

impl From<SendResult> for Answer {
    fn from(result: SendResult) -> Self {
        Self {
            result,
            code: None,
            taken: 0,
            retry_in: None,
        }
    }
}

/// One RPC counted in flight until dropped, so an RPC dropped mid-call, as
/// at a deadline or on close, is counted out too.
#[cfg(feature = "metrics")]
fn in_flight<'a>(
    count: &'a AtomicU64,
) -> std::mem::DropGuard<&'a AtomicU64, impl FnOnce(&'a AtomicU64)> {
    count.fetch_add(1, Ordering::Relaxed);
    std::mem::DropGuard::new(count, |count| {
        count.fetch_sub(1, Ordering::Relaxed);
        metrics::gauge!("transport_inflight", "transport" => "grpc")
            .set(count.load(Ordering::Relaxed) as f64);
    })
}

/// The channel TLS for `endpoint` and its settings: the `tls` section, or the
/// defaults when there is none, for `https://`, and `None` for `http://`.
fn build_grpc_client_tls(
    config: &GrpcConfig,
    endpoint: &str,
) -> TransportResult<Option<(ChannelTls, crate::tls::ProfileSettings)>> {
    let fail = |e: &dyn std::fmt::Display| TransportError::Config(format!("gRPC {e}"));
    let Some(tls) = crate::tls::ClientTlsConfig::for_endpoint(config.tls.as_ref(), endpoint)
        .map_err(|e| fail(&e))?
    else {
        return Ok(None);
    };
    let settings = tls.profile_settings().map_err(|e| fail(&e))?;
    let channel = ChannelTls::for_origin(&tls, endpoint).map_err(|e| fail(&e))?;
    Ok(Some((channel, settings)))
}

/// Builds a [`GrpcTransport`] with the settings [`GrpcConfig`] does not
/// carry: acknowledgements, the pressure governor, and the limits on
/// responses held until their records are released.
///
/// An app that releases every token it takes, through the `BatchEngine`
/// pipeline builder or `SourceAck`, builds its receive server armed, so no
/// push is answered before it is delivered:
///
/// ```rust,ignore
/// let transport = GrpcTransport::builder(&config)
///     .acknowledgements(app_config.acknowledgements)
///     .armed(true)
///     .pressure(governor.pressure())
///     .memory_guard(guard)
///     .start()
///     .await?;
/// ```
#[must_use = "the transport starts only when `start` is awaited"]
pub struct GrpcTransportBuilder<'a> {
    config: &'a GrpcConfig,
    acknowledgements: AcknowledgementsConfig,
    armed: bool,
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    #[cfg(feature = "memory")]
    memory_guard: Option<Arc<crate::memory::MemoryGuard>>,
    max_held_bytes: Option<u64>,
    max_hold: Duration,
    drain_deadline: Duration,
    resolver: Option<Arc<dyn super::ConnectResolver>>,
}

impl std::fmt::Debug for GrpcTransportBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GrpcTransportBuilder")
            .field("config", self.config)
            .field("acknowledgements", &self.acknowledgements)
            .field("armed", &self.armed)
            .field("max_held_bytes", &self.max_held_bytes)
            .field("max_hold", &self.max_hold)
            .field("drain_deadline", &self.drain_deadline)
            .field("resolver", &self.resolver.is_some())
            .finish_non_exhaustive()
    }
}

impl GrpcTransportBuilder<'_> {
    /// The `acknowledgements` section. Enabled (the default), the receive
    /// server holds each response until its records are released, once a
    /// caller arms it. Disabled, it answers once they are queued.
    pub fn acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        self.acknowledgements = acknowledgements;
        self
    }

    /// Arm the receive server before it listens, so the first push that can
    /// arrive, native or Vector-compat, is held until released.
    ///
    /// Set it only when the caller releases every token it takes, through the
    /// `BatchEngine` pipeline builder or `SourceAck`: a held push nobody
    /// releases is answered `Unavailable` at its hold budget. Unarmed (the
    /// default), pushes are answered once queued until a caller calls
    /// [`AckControl::arm`], which leaves every push before that call
    /// unprotected. A later `arm` on an armed server changes nothing.
    pub fn armed(mut self, armed: bool) -> Self {
        self.armed = armed;
        self
    }

    /// Shed pushes with `Unavailable` while `pressure` holds, and hold its
    /// latch while held responses near the held-byte ceiling (`governor`
    /// feature).
    #[cfg(feature = "governor")]
    pub fn pressure(mut self, pressure: Arc<crate::governor::UnifiedPressure>) -> Self {
        self.pressure = Some(pressure);
        self
    }

    /// Lease held bytes on `guard` from admission to answer, and size the
    /// default held-byte ceiling at a quarter of its limit (`memory` feature).
    #[cfg(feature = "memory")]
    pub fn memory_guard(mut self, guard: Arc<crate::memory::MemoryGuard>) -> Self {
        self.memory_guard = Some(guard);
        self
    }

    /// Refuse a push with `ResourceExhausted` once the responses held carry
    /// this many bytes of payloads, keys and headers. One push is always admitted while none is
    /// held. Default: a quarter of the memory guard's limit, else 256 MiB.
    pub fn max_held_bytes(mut self, bytes: u64) -> Self {
        self.max_held_bytes = Some(bytes);
        self
    }

    /// The longest a response is held, and the whole budget for a sender that
    /// sets no deadline. A sender's `grpc-timeout` shortens it to leave a
    /// margin of a tenth of the deadline, at least 1 s. Default 25 s.
    pub fn max_hold(mut self, max_hold: Duration) -> Self {
        self.max_hold = max_hold;
        self
    }

    /// How long [`close`](TransportBase::close) leaves held responses to be
    /// released before answering the rest `Unavailable`. Default 20 s, which
    /// the pod's termination grace period must cover.
    pub fn drain_deadline(mut self, drain_deadline: Duration) -> Self {
        self.drain_deadline = drain_deadline;
        self
    }

    /// Dial the endpoint where `resolver` says. Each call then goes out on a
    /// connection of its own, closed after, so a changed answer takes the
    /// next call, and a `proxy` other than `none` fails
    /// [`start`](Self::start). See [`ConnectResolver`](super::ConnectResolver).
    pub fn resolver(mut self, resolver: Arc<dyn super::ConnectResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    /// Bind the receive server and build the client, as configured.
    ///
    /// # Errors
    ///
    /// Returns error if the listen address is invalid or the server fails to
    /// start, or a resolver is set beside a proxy.
    pub async fn start(self) -> TransportResult<GrpcTransport> {
        // Boxed, or every caller's future carries its 16 KiB.
        Box::pin(GrpcTransport::new_inner(self)).await
    }
}

impl GrpcTransportBuilder<'_> {
    /// The registry a receive server holds responses in. `None` in client-only
    /// mode.
    fn hold_registry(&self) -> Option<Arc<PendingRegistry>> {
        self.config.listen.as_ref()?;
        #[cfg(feature = "memory")]
        let guard_limit = self.memory_guard.as_ref().map(|g| g.limit_bytes());
        #[cfg(not(feature = "memory"))]
        let guard_limit: Option<u64> = None;
        Some(PendingRegistry::new(pending::HoldSettings {
            enabled: self.acknowledgements.enabled,
            armed: self.armed,
            // A quarter of the memory guard's limit, else a fixed default.
            max_held_bytes: self.max_held_bytes.unwrap_or_else(|| {
                guard_limit.map_or(super::ack::DEFAULT_MAX_HELD_BYTES, |limit| {
                    (limit / 4).max(1)
                })
            }),
            max_hold: self.max_hold,
            label: "grpc",
            #[cfg(feature = "memory")]
            guard: self.memory_guard.clone(),
        }))
    }
}

/// The receive queue's length, once it and `max_requests_per_connection` are
/// known to fit a semaphore.
fn recv_queue(config: &GrpcConfig) -> TransportResult<usize> {
    if config.max_requests_per_connection > 0 {
        super::error::queue_capacity(
            "max_requests_per_connection",
            config.max_requests_per_connection,
        )?;
    }
    super::error::queue_capacity("recv_buffer_size", config.recv_buffer_size)
}

/// A receive server builder with `config`'s stream, connection and keepalive
/// limits. A zero leaves that limit off.
fn server_builder(config: &GrpcConfig) -> tonic::transport::Server {
    let millis = |ms: u64| (ms > 0).then(|| Duration::from_millis(ms));
    let mut builder = tonic::transport::Server::builder()
        .max_concurrent_streams(
            (config.max_concurrent_streams > 0).then_some(config.max_concurrent_streams),
        )
        .http2_keepalive_interval(millis(config.http2_keepalive_interval_ms))
        .http2_keepalive_timeout(millis(config.http2_keepalive_timeout_ms));
    if config.max_requests_per_connection > 0 {
        builder = builder.concurrency_limit_per_connection(config.max_requests_per_connection);
    }
    if let Some(timeout) = millis(config.request_timeout_ms) {
        builder = builder.timeout(timeout);
    }
    builder
}

/// The native service, reading and answering in every encoding this build
/// compiles, within `max_message_size` both ways.
fn native_server(
    service: TransportServiceImpl,
    max_message_size: usize,
) -> proto::transport_server::TransportServer<TransportServiceImpl> {
    let mut server = proto::transport_server::TransportServer::new(service)
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size);
    for &encoding in super::tonic_channel::ACCEPTED_ENCODINGS {
        server = server.accept_compressed(encoding).send_compressed(encoding);
    }
    server
}

/// A `Transport` service method: its name and its request path.
struct Method {
    name: &'static str,
    path: &'static str,
}

const SERVICE: &str = "scalo.transport.v1.Transport";
const PUSH: Method = Method {
    name: "Push",
    path: "/scalo.transport.v1.Transport/Push",
};
const ROUTE_BATCH: Method = Method {
    name: "RouteBatch",
    path: "/scalo.transport.v1.Transport/RouteBatch",
};

/// The channels RPCs go out on, with the decoding limit and compression each
/// call uses.
#[derive(Clone)]
struct Clients {
    channels: Channels,
    max_message_size: usize,
    encoding: Option<tonic::codec::CompressionEncoding>,
}

impl Clients {
    /// Call `method` as a generated client would. `codec` sets what the
    /// request and answer are, so `RouteBatch` can send a body framed ahead of
    /// the call.
    async fn unary<C>(
        &self,
        method: &Method,
        mut request: Request<C::Encode>,
        codec: C,
    ) -> Result<Response<C::Decode>, Status>
    where
        C: tonic::codec::Codec,
        C::Encode: Sync,
        C::Decode: Sync,
    {
        // No encoding limit: tonic's refusal arrives as a stream reset that
        // reads as an outage, so send and send_batch check the size instead.
        let mut grpc = tonic::client::Grpc::new(self.channels.channel())
            .max_decoding_message_size(self.max_message_size);
        for &accepted in super::tonic_channel::ACCEPTED_ENCODINGS {
            grpc = grpc.accept_compressed(accepted);
        }
        if let Some(encoding) = self.encoding {
            grpc = grpc.send_compressed(encoding);
        }
        grpc.ready()
            .await
            .map_err(|e| Status::unknown(format!("Service was not ready: {e}")))?;
        request
            .extensions_mut()
            .insert(tonic::GrpcMethod::new(SERVICE, method.name));
        let path = tonic::codegen::http::uri::PathAndQuery::from_static(method.path);
        grpc.unary(request, path, codec).await
    }
}

/// The lazily connected clients for `endpoint`, with the configured TLS,
/// deadlines and compression, dialled where `resolver` says when one is
/// given, and the TLS settings when it is `https://`.
fn build_client(
    config: &GrpcConfig,
    endpoint: &str,
    resolver: Option<Arc<dyn super::ConnectResolver>>,
) -> TransportResult<(Clients, Option<crate::tls::ProfileSettings>)> {
    let tls = build_grpc_client_tls(config, endpoint)?;
    let ep = super::tonic_channel::endpoint(endpoint, None, tls.is_some())
        .map_err(TransportError::Config)?;
    let (tls, settings) = tls.unzip();
    let send_timeout_ms = config.send_timeout_ms;
    let channels = match resolver {
        None => Channels::Kept(super::tonic_channel::lazy_channel(
            ep,
            send_timeout_ms,
            config.proxy.dialer()?,
            tls,
        )),
        Some(resolver) => {
            super::resolver::refuse_proxy(&config.proxy, "gRPC")?;
            let origin = endpoint
                .parse()
                .map_err(|e| TransportError::Config(format!("invalid endpoint: {e}")))?;
            Channels::resolved(ep, &origin, send_timeout_ms, resolver, tls)
        }
    };
    let clients = Clients {
        channels,
        max_message_size: config.max_message_size,
        encoding: super::tonic_channel::encoding(config.compression.codec),
    };
    Ok((clients, settings))
}

impl GrpcTransport {
    /// Create a new gRPC transport.
    ///
    /// # Configuration
    ///
    /// - Set `config.listen` to start a gRPC server (receive mode).
    /// - Set `config.endpoint` to connect to a remote server (send mode).
    /// - Set both for bidirectional communication.
    ///
    /// # Errors
    ///
    /// Returns error if the listen address is invalid or the server fails to start.
    pub async fn new(config: &GrpcConfig) -> TransportResult<Self> {
        Self::builder(config).start().await
    }

    /// A builder for the settings `config` does not carry.
    pub fn builder(config: &GrpcConfig) -> GrpcTransportBuilder<'_> {
        GrpcTransportBuilder {
            config,
            acknowledgements: AcknowledgementsConfig::default(),
            armed: false,
            #[cfg(feature = "governor")]
            pressure: None,
            #[cfg(feature = "memory")]
            memory_guard: None,
            max_held_bytes: None,
            max_hold: pending::DEFAULT_MAX_HOLD,
            drain_deadline: DEFAULT_DRAIN_DEADLINE,
            resolver: None,
        }
    }

    /// Create a gRPC transport bound to a pressure governor (`governor`
    /// feature).
    ///
    /// Like [`new`](Self::new), but the receive server consults `pressure`
    /// before enqueuing each inbound Push / batch record: while
    /// [`UnifiedPressure::should_hold`](crate::governor::UnifiedPressure::should_hold)
    /// holds, the RPC is rejected with `Status::unavailable` (the gRPC analogue
    /// of HTTP 503). `None` is equivalent to [`new`](Self::new). The same as
    /// [`builder`](Self::builder) with [`pressure`](GrpcTransportBuilder::pressure).
    ///
    /// # Errors
    ///
    /// Same as [`new`](Self::new).
    #[cfg(feature = "governor")]
    pub async fn with_pressure(
        config: &GrpcConfig,
        pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    ) -> TransportResult<Self> {
        let builder = Self::builder(config);
        match pressure {
            Some(pressure) => builder.pressure(pressure),
            None => builder,
        }
        .start()
        .await
    }

    async fn new_inner(options: GrpcTransportBuilder<'_>) -> TransportResult<Self> {
        let config = options.config;
        config.check_compression()?;
        config.check_listen(crate::env::is_production())?;
        let filter_engine = super::filter::TransportFilterEngine::new(
            &config.filters_in,
            &config.filters_out,
            &crate::transport::filter::TransportFilterTierConfig::from_cascade()?,
        )?;
        let pending = options.hold_registry();
        #[cfg(feature = "memory")]
        let guarded = options.memory_guard.is_some();
        #[cfg(not(feature = "memory"))]
        let guarded = false;
        #[cfg(feature = "governor")]
        let guarded = guarded || options.pressure.is_some();
        let recv_buffer = super::listener::recv_buffer(config.tcp_recv_buffer_bytes, guarded);
        #[cfg(feature = "governor")]
        let pressure = options.pressure;
        let mut receiver = None;
        let mut shutdown_tx = None;
        let mut server_handle = None;
        let mut local_addr = None;
        let sequence = Arc::new(AtomicU64::new(0));
        let oversize = Arc::new(OversizeSlot::default());
        let queue_bytes = Arc::new(QueueBytes::new(config.max_queued_bytes));

        // Set up client (lazy connection -- doesn't fail until first RPC)
        let wire = config
            .endpoint
            .as_ref()
            .map(|e| build_client(config, e, options.resolver.clone()))
            .transpose()?
            .map(|client| Wire::new(client, config.send_timeout_ms));
        #[cfg(feature = "metrics")]
        let inflight = wire
            .as_ref()
            .map_or_else(Arc::default, |w| Arc::clone(&w.inflight));
        let coalesce = coalescer(wire.as_ref(), config)?;

        // Set up server
        if let Some(listen) = &config.listen {
            let addr: std::net::SocketAddr = listen
                .parse()
                .map_err(|e| TransportError::Config(format!("invalid listen address: {e}")))?;
            let listen_tls = load_listen_tls(config).await?;
            let (tx, rx) = mpsc::channel(recv_queue(config)?);
            let (sd_tx, sd_rx) = oneshot::channel();

            // Native service
            let transport_svc = TransportServiceImpl {
                sender: tx.clone(),
                sequence: sequence.clone(),
                oversize: Arc::clone(&oversize),
                queue_bytes: Arc::clone(&queue_bytes),
                pending: pending.clone(),
                #[cfg(feature = "governor")]
                pressure: pressure.clone(),
            };

            let transport_server = native_server(transport_svc, config.max_message_size);

            // Build server with optional Vector compat
            let mut builder = server_builder(config);

            #[cfg(feature = "transport-grpc-vector-compat")]
            let router = if config.vector_compat {
                let vector_svc = super::vector_compat::source::VectorCompatService::with_hold(
                    tx,
                    sequence.clone(),
                    pending.clone(),
                )
                .with_queue_bytes(Arc::clone(&queue_bytes));
                let mut vector_server =
                    super::vector_compat::proto::vector::vector_server::VectorServer::new(
                        vector_svc,
                    )
                    .max_decoding_message_size(config.max_message_size)
                    .send_compressed(tonic::codec::CompressionEncoding::Gzip);
                for &encoding in super::tonic_channel::ACCEPTED_ENCODINGS {
                    vector_server = vector_server.accept_compressed(encoding);
                }

                // Hand the governor to the Vector-compat pushes, which shed on it
                // as the native handlers do.
                #[cfg(feature = "governor")]
                let vector_server = {
                    let gate = pressure.clone().map(InboundGate);
                    tonic::service::interceptor::InterceptedService::new(
                        vector_server,
                        move |mut request: Request<()>| {
                            if let Some(gate) = &gate {
                                request.extensions_mut().insert(gate.clone());
                            }
                            Ok(request)
                        },
                    )
                };

                builder
                    .add_service(transport_server)
                    .add_service(vector_server)
            } else {
                builder.add_service(transport_server)
            };

            #[cfg(not(feature = "transport-grpc-vector-compat"))]
            let router = builder.add_service(transport_server);

            // Bind the listener synchronously BEFORE spawning the serve task,
            // so `new()` returning is a true readiness signal -- callers connect
            // immediately, no polling.
            let listener = super::bind_tcp(addr, recv_buffer)
                .await
                .map_err(|e| TransportError::Config(format!("failed to bind {addr}: {e}")))?;
            local_addr = Some(listener.local_addr().map_err(|e| {
                TransportError::Config(format!("cannot read the address bound for {addr}: {e}"))
            })?);
            // Both reach past this receiver, so nothing after them fails the build.
            bounded::lower_max_entries(config.max_batch_records);
            // Held bytes near the ceiling hold the same latch the governor's
            // other sources do. Nothing is held while unarmed or disabled.
            #[cfg(feature = "governor")]
            if let (Some(pressure), Some(pending)) = (&pressure, &pending) {
                pressure.attach_source(Arc::new(crate::governor::AckHeldSource::new(
                    pending.held_bytes(),
                    pending.max_held_bytes(),
                )));
            }
            let shutdown = async move {
                sd_rx.await.ok();
            };
            let incoming = incoming::Incoming::new(listener, listen_tls, config.max_connections)
                .preface_timeout(config.http2_keepalive_timeout_ms);
            let handle = tokio::spawn(router.serve_with_incoming_shutdown(incoming, shutdown));

            receiver = Some(tokio::sync::Mutex::new(rx));
            shutdown_tx = Some(sd_tx);
            server_handle = Some(handle);
        } else {
            // No receive server -> nothing to attach the governor to. Consume
            // it to silence the unused-variable warning.
            #[cfg(feature = "governor")]
            let _ = pressure;
        }

        let lifecycle = {
            let refusals = wire.as_ref().map(|w| w.refusals.clone());
            Lifecycle::new::<Self>(move || !refusals.as_ref().is_some_and(Refusals::is_refused))
        };

        Ok(Self {
            wire,
            coalesce,
            receiver,
            oversize,
            queue_bytes,
            pending,
            acknowledgements: options.acknowledgements,
            drain_deadline: options.drain_deadline,
            shutdown_tx: parking_lot::Mutex::new(shutdown_tx),
            server_task: parking_lot::Mutex::new(server_handle),
            lifecycle,
            recv_timeout_ms: config.recv_timeout_ms,
            send_timeout_ms: config.send_timeout_ms,
            max_message_size: config.max_message_size,
            body_limit: BodyLimit::new(config),
            local_addr,
            #[cfg(feature = "metrics")]
            inflight,
            filter_engine,
        })
    }

    /// Apply an `acknowledgements` section after construction, as the factory
    /// does from `<key>.grpc.acknowledgements`.
    ///
    /// Takes effect for requests arriving from then on.
    #[must_use]
    pub fn with_acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        self.acknowledgements = acknowledgements;
        if let Some(pending) = &self.pending {
            pending.set_enabled(acknowledgements.enabled);
        }
        self
    }

    /// The address the receive server is listening on, or `None` in
    /// client-only mode.
    ///
    /// With `listen` set to port 0 this is where the OS-assigned port is read
    /// back.
    #[must_use]
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        self.local_addr
    }

    /// Stop the receive server without waiting on its clients.
    ///
    /// The graceful signal has every open connection finish its in-flight RPCs
    /// in tonic's own per-connection tasks, which outlive the serve task.
    /// Aborting the serve task frees the listener at once, so a client that
    /// never completes its RPC cannot hold `close()` open.
    async fn stop_server(&self) {
        if let Some(tx) = self.shutdown_tx.lock().take() {
            let _ = tx.send(());
        }
        let Some(task) = self.server_task.lock().take() else {
            return;
        };
        task.abort();
        match task.await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => tracing::warn!(error = %e, "gRPC: server ended with an error"),
            Err(e) if e.is_cancelled() => {}
            Err(e) => tracing::warn!(error = %e, "gRPC: server task panicked"),
        }
    }
}

/// Run one RPC under `send_timeout_ms`, end to end.
///
/// The `grpc-timeout` header only starts counting once the request is on a
/// connection, so DNS, the TCP connect and the TLS handshake are bounded
/// here. Running out reads as `DeadlineExceeded`, which is backpressure.
async fn within_send_timeout<T>(
    send_timeout_ms: u64,
    rpc: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    if send_timeout_ms == 0 {
        return rpc.await;
    }
    tokio::time::timeout(Duration::from_millis(send_timeout_ms), rpc)
        .await
        .unwrap_or_else(|_elapsed| {
            Err(Status::deadline_exceeded(format!(
                "no answer within send_timeout_ms ({send_timeout_ms} ms)"
            )))
        })
}

/// Build the `Push` body for one record, metadata included, so its encoded
/// length is the length tonic checks against `max_message_size`.
fn push_request(destination: &str, payload: bytes::Bytes) -> proto::PushRequest {
    let mut metadata = HashMap::new();
    if !destination.is_empty() {
        metadata.insert("topic".to_string(), destination.to_string());
    }

    // Inject W3C traceparent into gRPC metadata.
    #[cfg(feature = "transport-trace")]
    if let Some(tp) = super::propagation::current_traceparent() {
        metadata.insert(super::propagation::TRACEPARENT_HEADER.to_string(), tp);
    }

    proto::PushRequest {
        // proto field is `Bytes` (`.bytes(".")` in build.rs) -- move, no copy.
        payload,
        format: proto::Format::Auto.into(),
        metadata,
    }
}

/// How tonic's message starts for one over the limit once decompressed. Its
/// code is `ResourceExhausted`, as a full receiver's is.
const PAST_LIMIT_DECOMPRESSED: &str = "Error decompressing: size limit";

/// Whether the receiver's decoder refused the message as over its
/// `max_message_size` or `max_batch_records`. An older receiver
/// says the second with `ResourceExhausted` too. A status with a source error is
/// the client's own connection failing.
pub(crate) fn refused_for_size(status: &tonic::Status) -> bool {
    if std::error::Error::source(status).is_some() {
        return false;
    }
    match status.code() {
        tonic::Code::OutOfRange => true,
        tonic::Code::ResourceExhausted => [PAST_LIMIT_DECOMPRESSED, bounded::OVER_CAP]
            .iter()
            .any(|start| status.message().starts_with(start)),
        _ => false,
    }
}

/// How long `status` asks the sender to wait before it sends again. `None` for
/// a wait of 0, so the sender's own backoff applies.
fn pushback(status: &tonic::Status) -> Option<Duration> {
    let wait = status.metadata().get(RETRY_PUSHBACK_KEY)?;
    let wait = wait.to_str().ok()?.parse().ok().map(Duration::from_millis);
    wait.filter(|wait| !wait.is_zero())
}

/// The send result for one record over a size limit: dead-letter it, because
/// the same bytes are refused on every retry. `detail` says which limit.
fn too_large_result(
    destination: &str,
    encoded_len: usize,
    limit: usize,
    detail: &str,
) -> SendResult {
    GrpcTransport::count_too_large();
    tracing::warn!(
        destination,
        encoded_len,
        limit,
        detail,
        "gRPC: a record over max_message_size or max_batch_records is dead-lettered. Raise \
         the limit `detail` names on the sender and the receiver together"
    );
    SendResult::FilteredDlq
}

/// Whether a failed RPC means the server is down or busy rather than refusing
/// the request.
///
/// A transient code qualifies, and so does any status carrying a source error:
/// tonic attaches one only when the client's own connection failed, or its h2
/// stream was reset, so the server never answered. A status the server sent
/// carries none. `DeadlineExceeded` is `send_timeout_ms` firing on a slow or
/// hung server, and `Cancelled` the server cutting the RPC at its own deadline,
/// as tonic's server does at the `grpc-timeout` a send carries.
fn downstream_unavailable(status: &tonic::Status) -> bool {
    if refused_for_size(status) {
        return false;
    }
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::ResourceExhausted
            | tonic::Code::DeadlineExceeded
            | tonic::Code::Cancelled
    ) || std::error::Error::source(status).is_some()
}

/// Why a failed send may still be delivered by the receiver, so the caller's
/// retry can duplicate it: a response held past its budget, or a deadline
/// that ran out after the request may have been accepted.
#[cfg(feature = "metrics")]
fn redelivery_reason(status: &tonic::Status) -> Option<&'static str> {
    if status.metadata().get(HOLD_EXPIRED).is_some() {
        return Some("hold_expired");
    }
    match status.code() {
        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled => Some("deadline"),
        _ => None,
    }
}

/// The send result for a failed RPC: backpressure while the server is down or
/// busy, the proxy refused the tunnel or `passing` covers the failure, so the
/// caller retries rather than drops, `Reject` for the codes the same bytes
/// always get, and `Fatal(Config)` when the TLS handshake failed on `settings`
/// or the receiver turned the caller away, which is no record's fault. Any
/// other code is `Fatal`.
fn failed_rpc_result(
    status: &tonic::Status,
    refusals: &Refusals,
    passing: &Passing,
    settings: Option<&crate::tls::ProfileSettings>,
    block: Option<&impl std::hash::Hash>,
) -> SendResult {
    if let Some(refused) = crate::transport::proxy::refusal(status) {
        passing.server_down();
        return refusals.hold(refused, "grpc");
    }
    let tls = match settings {
        Some(settings) => crate::tls::describe_failure(status, settings),
        None => crate::tls::rustls_error(status).map(ToString::to_string),
    };
    if let Some(tls) = tls {
        if passing.covers_tls() {
            GrpcTransport::count_backpressured();
            tracing::warn!(error = %tls, "gRPC: TLS with the server failed, sending again");
            return SendResult::Backpressured;
        }
        GrpcTransport::count_send_error();
        tracing::error!(error = %tls, "gRPC: TLS with the server failed");
        return SendResult::Fatal(TransportError::Config(format!(
            "gRPC: TLS with the server failed: {tls}"
        )));
    }
    if downstream_unavailable(status) {
        passing.server_down();
        GrpcTransport::count_backpressured();
        #[cfg(feature = "metrics")]
        if let Some(reason) = redelivery_reason(status) {
            metrics::counter!(
                "transport_redelivered_total",
                "transport" => "grpc",
                "reason" => reason
            )
            .increment(1);
        }
        return SendResult::Backpressured;
    }
    passing.answered();
    if passing.covers_status(status, block) {
        GrpcTransport::count_backpressured();
        tracing::warn!(
            code = ?status.code(),
            error = status.message(),
            "gRPC: the send failed, sending again"
        );
        SendResult::Backpressured
    } else {
        GrpcTransport::count_send_error();
        let message = status.message();
        match status.code() {
            code if code == tonic::Code::InvalidArgument || refused_for_size(status) => {
                SendResult::Reject(TransportError::Send(message.to_string()))
            }
            code @ (tonic::Code::Unauthenticated
            | tonic::Code::PermissionDenied
            | tonic::Code::Unimplemented) => SendResult::Fatal(TransportError::Config(format!(
                "gRPC: the receiver answered {code:?}: {message}"
            ))),
            _ => SendResult::Fatal(TransportError::Send(message.to_string())),
        }
    }
}

#[cfg(test)]
impl GrpcTransport {
    /// Whether the sender is waiting out a TLS failure.
    pub(crate) fn is_waiting_on_tls(&self) -> bool {
        self.wire
            .as_ref()
            .is_some_and(|wire| wire.passing.is_waiting_on_tls())
    }
}

impl Meter for GrpcTransport {
    const TRANSPORT: &'static str = "grpc";
}

impl TransportSender for GrpcTransport {
    async fn send(&self, destination: &str, payload: bytes::Bytes) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }

        if let Some(settled) = self.filter_engine.outbound_one(&payload) {
            return settled;
        }

        let Some(Wire {
            clients,
            refusals,
            passing,
            settings,
            ..
        }) = &self.wire
        else {
            return SendResult::Fatal(TransportError::Config(
                "no endpoint configured for sending".into(),
            ));
        };

        // Capture wire size before `payload` moves into the request.
        let payload_len = payload.len();

        // Checked uncompressed, as the receiver decompresses to this limit and
        // answers a compressed over-limit record with ResourceExhausted.
        let sent = payload.clone();
        let body = push_request(destination, payload);
        let encoded_len = prost::Message::encoded_len(&body);
        if encoded_len > self.max_message_size {
            return too_large_result(
                destination,
                encoded_len,
                self.max_message_size,
                "over the sender's max_message_size",
            );
        }

        let mut request = tonic::Request::new(body);

        // The grpc-timeout header tells the server the deadline.
        if self.send_timeout_ms > 0 {
            let limit = Duration::from_millis(self.send_timeout_ms);
            request.set_timeout(limit.min(super::tonic_channel::LONGEST_TIMEOUT));
        }

        let timer = Self::send_timer();

        #[cfg(feature = "metrics")]
        let in_flight = in_flight(&self.inflight);

        let codec = tonic_prost::ProstCodec::<proto::PushRequest, proto::PushResponse>::default();
        let rpc = clients.unary(&PUSH, request, codec);
        let unanswered = passing.unanswered();
        let answered = within_send_timeout(self.send_timeout_ms, rpc).await;
        unanswered.answered();
        let result = match answered {
            Ok(_) => {
                refusals.clear("grpc");
                passing.served(&(destination, Sample(&sent)));
                Self::count_sent(1, payload_len as u64);
                SendResult::Ok
            }
            // The receiver's limit can be below ours, and gzip can grow an
            // at-limit record past it.
            Err(status) if refused_for_size(&status) => {
                passing.answered();
                too_large_result(
                    destination,
                    encoded_len,
                    self.max_message_size,
                    status.message(),
                )
            }
            Err(status) => failed_rpc_result(
                &status,
                refusals,
                passing,
                settings.as_ref(),
                Some(&(destination, Sample(&sent))),
            ),
        };

        #[cfg(feature = "metrics")]
        drop(in_flight);
        timer.record();

        result
    }

    /// Send a whole batch of records in ONE `RouteBatch` RPC.
    ///
    /// Native batch override of [`TransportSender::send_batch`]: serde-less
    /// scalo<->scalo transfer. Records are framed as a proto
    /// [`Batch`](proto::Batch) body without a copy of each record's headers.
    /// Payloads travel as OPAQUE `bytes`, the JSON / MsgPack codec is NEVER
    /// invoked in transit.
    ///
    /// Commit tokens and inline-DLQ entries are NOT sent -- the SENDER's local
    /// concern. Pass the records (e.g. `&workbatch.records`). The caller fires
    /// its commit tokens locally after this returns `Ok`.
    ///
    /// ## Joined calls
    ///
    /// With `coalesce.enabled` (the default), a block under the least of
    /// `coalesce.max_batch_bytes` and `max_message_size`, encoded, waits for one
    /// of `coalesce.in_flight` call slots and goes out in one `RouteBatch` with
    /// the blocks queued behind it, within the same cap. The result is that
    /// call's, given once the call returns: a call that fails for now fails
    /// every block in it, and each caller sends again. When the receiver
    /// refuses a call of several blocks for good, or answers it `Internal`,
    /// `Unknown` or, as one with a lower limit does, `ResourceExhausted`, each block goes
    /// again on its own through the same slots and gets its own answer. A
    /// block the stage has no room for waits for room. `send_timeout_ms` from
    /// the start of `send_batch` bounds the wait for room and a slot, a
    /// resend's included: a block no call has taken by then is withdrawn
    /// unsent, and the result is `Backpressured`. A block in a call gets that
    /// call's answer, which `send_timeout_ms` bounds per request, so a joined
    /// `send_batch` can take up to about twice `send_timeout_ms`. Once the
    /// transport closes, the result is `Backpressured`. A block whose caller is
    /// dropped before the stage takes it is not sent. A block at the cap or
    /// over it, or any block with joining off, goes on its own with
    /// `send_timeout_ms` per request.
    ///
    /// ## Atomic (all-or-nothing) acceptance
    ///
    /// The server reserves channel capacity for the WHOLE batch (one
    /// `try_reserve_many`) before enqueuing any record -- no partial-send
    /// window. A batch with more records than the receiver's
    /// `recv_buffer_size` never fits the channel, so it is held whole in a slot
    /// of its own, one batch at a time.
    ///
    /// ## Blocks over `max_message_size`
    ///
    /// A block that encodes past `max_message_size`, or holds more records
    /// and headers than `max_batch_records`, goes as several `RouteBatch`
    /// RPCs, in order, each within both limits. Each is accepted
    /// whole or not at all. One after the first that finds the receiver full
    /// goes again by itself for up to 2 s. Any other
    /// failure after the first leaves the earlier ones accepted, and the
    /// caller's retry of the whole block sends them again (at-least-once). A record over either limit on its own is left out
    /// and counted in `transport_message_too_large_total`, as
    /// [`send`](TransportSender::send) refuses it. The rest of the block is
    /// sent and the result is `FilteredDlq`, never `Ok`. The record left out is
    /// dropped, and counted in `pipeline_dead_letters_dropped_total`. [`dead_letter_reason`] names such a record
    /// before the send, so a caller holding a source acknowledgement
    /// dead-letters it instead.
    ///
    /// [`dead_letter_reason`]: TransportSender::dead_letter_reason
    ///
    /// # Errors / result
    ///
    /// Returns a [`SendResult`]. `Backpressured` maps the same transient gRPC
    /// codes as [`send`](TransportSender::send).
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        let (result, left_out) = self.send_block(records).await;
        // Counted once the block is sent, so a retried block counts its drops once.
        count_left_out(left_out);
        result
    }

    /// Send one record as a `RouteBatch` of one, with its headers, which a
    /// `Push` doesn't carry. It is never joined with other blocks.
    async fn send_record(&self, record: &Record) -> SendResult {
        let wire = match self.sending() {
            Ok(wire) => wire,
            Err(stopped) => return stopped,
        };
        let (to_send, handled) = self.outbound(std::slice::from_ref(record));
        if to_send.is_empty() {
            return handled;
        }
        let (batches, left_out) = batches_within(to_send, self.body_limit);
        if left_out > 0 {
            return SendResult::FilteredDlq;
        }
        let answer = wire.answer_to(batches).await;
        self.lone_result(record, answer)
    }

    /// Send the block as [`send_batch`](TransportSender::send_batch) does and
    /// answer each record.
    ///
    /// A record an outbound filter matches, or one over a size limit, is left
    /// out and has its own answer. A block sent in several calls is `Ok` for the
    /// records of those the receiver took, and the rest share the failure of the
    /// one that stopped it. Where the receiver refused them for good, or can't
    /// hold them once decompressed, the rest go again one record at a time.
    async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
        let wire = match self.sending() {
            Ok(wire) => wire,
            Err(stopped) => return vec![stopped; records.len()],
        };
        let mut answers = Vec::with_capacity(records.len());
        let mut kept = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            let handled = self.filtered_out(record).unwrap_or_else(|| {
                if sized(record, self.body_limit).is_none() {
                    return SendResult::FilteredDlq;
                }
                kept.push(index);
                SendResult::Ok
            });
            answers.push(handled);
        }
        if kept.is_empty() {
            return answers;
        }
        let to_send = kept.iter().map(|&index| &records[index]).collect();
        let (sent, _) = self.send_kept(wire, to_send).await;
        if sent.result.is_ok() {
            return answers;
        }
        kept.drain(..sent.taken);
        if let [only] = kept.as_slice() {
            answers[*only] = self.lone_result(&records[*only], sent);
            return answers;
        }
        // A full receiver answers `ResourceExhausted` too, and then the first
        // record alone stops the rest.
        let in_turn = matches!(
            sent.result,
            SendResult::Reject(_) | SendResult::Fatal(TransportError::Send(_))
        ) || sent.code == Some(tonic::Code::ResourceExhausted);
        let results = if in_turn {
            send_in_turn(self, kept.iter().map(|&index| &records[index])).await
        } else {
            vec![sent.result; kept.len()]
        };
        for (index, result) in kept.into_iter().zip(results) {
            answers[index] = result;
        }
        answers
    }

    /// The receive server answers only once the records are queued, or, armed,
    /// once they are released.
    fn confirms_delivery(&self) -> SinkConfirmation {
        SinkConfirmation::Remote
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record over `max_message_size` on its own, as a field of a
    /// `RouteBatch`, or one an outbound `dlq` filter matches.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        // Measured as `send_batch` measures it: encoded, as a field of a batch.
        let framed = batch::record_field_len(record);
        if framed > self.max_message_size {
            return Some(DeadLetterReason::TooLarge {
                bytes: framed,
                limit: self.max_message_size,
            });
        }
        if !self.body_limit.fits(framed, batch::record_entries(record)) {
            return Some(DeadLetterReason::Rejected);
        }
        self.filter_engine
            .outbound_dead_letter(&record.payload)
            .then_some(DeadLetterReason::OutboundFilter)
    }
}

impl GrpcTransport {
    /// The sending half, or the answer when there is none or it is closed.
    fn sending(&self) -> Result<&Wire, SendResult> {
        if self.lifecycle.is_closed() {
            return Err(SendResult::Fatal(TransportError::Closed));
        }
        self.wire.as_ref().ok_or_else(|| {
            SendResult::Fatal(TransportError::Config(
                "no endpoint configured for sending".into(),
            ))
        })
    }

    /// `send_batch` with how many records it left out for their size, which the
    /// caller counts as dropped when it can't name them.
    async fn send_block(&self, records: &[Record]) -> (SendResult, u64) {
        let wire = match self.sending() {
            Ok(wire) => wire,
            Err(stopped) => return (stopped, 0),
        };
        let (to_send, handled) = self.outbound(records);
        if to_send.is_empty() {
            return (handled, 0);
        }
        let (sent, left_out) = self.send_kept(wire, to_send).await;
        if !sent.result.is_ok() {
            return (sent.result, 0);
        }
        if left_out > 0 {
            (SendResult::FilteredDlq, left_out)
        } else {
            (handled, 0)
        }
    }

    /// Send the records the outbound filters let through, and count those left
    /// out for their size.
    async fn send_kept(&self, wire: &Wire, to_send: Vec<&Record>) -> (Answer, u64) {
        if let Some(stage) = &self.coalesce {
            return self.send_joined(stage, wire, to_send).await;
        }
        // A block over the ceiling goes as several requests in order.
        let (batches, left_out) = batches_within(to_send, self.body_limit);
        (wire.answer_to(batches).await, left_out)
    }

    /// The answer for a record an outbound filter matches, `None` for one to send.
    fn filtered_out(&self, record: &Record) -> Option<SendResult> {
        if !self.filter_engine.has_outbound_filters() {
            return None;
        }
        let (kept, handled) = self.outbound(std::slice::from_ref(record));
        kept.is_empty().then_some(handled)
    }
}

/// `record` as a field of a `Batch` body.
#[cfg(test)]
fn as_field(record: &Record) -> Framed {
    let mut framed = batch::frame_all(&[(record, batch::record_field_len(record))]);
    framed.remove(0)
}

/// What one `Batch` body may hold: `max_message_size` bytes encoded, and
/// `max_batch_records` records and headers, a header counting as one.
#[derive(Debug, Clone, Copy)]
struct BodyLimit {
    bytes: usize,
    entries: usize,
}

impl BodyLimit {
    fn new(config: &GrpcConfig) -> Self {
        Self {
            bytes: config.max_message_size,
            entries: match config.max_batch_records {
                0 => usize::MAX,
                max => max,
            },
        }
    }

    /// Whether a record of `len` bytes encoded and `entries` records and
    /// headers fits a body on its own.
    fn fits(self, len: usize, entries: usize) -> bool {
        len <= self.bytes && entries <= self.entries
    }
}

/// `record`'s encoded length as a field of a `Batch` body, or `None`, warned
/// and counted, when it is over `limit` on its own: the same bytes are refused
/// on every retry.
fn sized(record: &Record, limit: BodyLimit) -> Option<usize> {
    let len = batch::record_field_len(record);
    if !limit.fits(len, batch::record_entries(record)) {
        GrpcTransport::count_too_large();
        tracing::warn!(
            destination = record.key.as_deref().unwrap_or(""),
            encoded_len = len,
            headers = record.headers.len(),
            "gRPC: a record over max_message_size or max_batch_records on its own is left out, \
             and the rest of its block is sent. send_batch loses it unless the block was \
             screened with dead_letter_reason first"
        );
        return None;
    }
    Some(len)
}

/// Cut `records` into `Batch` bodies that each fit `limit`, in order.
fn bodies_within(records: impl IntoIterator<Item = Framed>, limit: BodyLimit) -> Vec<Body> {
    let mut bodies = Vec::new();
    let mut current = Vec::new();
    let (mut current_len, mut current_entries) = (0, 0);
    for record in records {
        let (len, entries) = (record.len(), record.entries());
        let over = current_len + len > limit.bytes || current_entries + entries > limit.entries;
        if over && !current.is_empty() {
            bodies.push(Body {
                records: std::mem::take(&mut current),
            });
            (current_len, current_entries) = (0, 0);
        }
        current_len += len;
        current_entries += entries;
        current.push(record);
    }
    if !current.is_empty() {
        bodies.push(Body { records: current });
    }
    bodies
}

/// Split `records` into `Batch` bodies that each fit `limit`, in order, and
/// count the records left out.
fn batches_within(records: Vec<&Record>, limit: BodyLimit) -> (Vec<Body>, u64) {
    let (sized, left_out) = sized_within(records, limit);
    (bodies_within(batch::frame_all(&sized), limit), left_out)
}

/// `records` within `limit` with their encoded lengths, in order, and the
/// count left out.
fn sized_within(records: Vec<&Record>, limit: BodyLimit) -> (Vec<(&Record, usize)>, u64) {
    let mut left_out = 0_u64;
    let sized = records
        .into_iter()
        .filter_map(|record| {
            let len = sized(record, limit);
            left_out += u64::from(len.is_none());
            Some((record, len?))
        })
        .collect();
    (sized, left_out)
}

/// Count records `send_batch` left out of a block: they were dropped, not
/// dead-lettered, so they count with the dead letters dropped.
fn count_left_out(left_out: u64) {
    #[cfg(feature = "metrics")]
    if left_out > 0 {
        metrics::counter!(
            "pipeline_dead_letters_dropped_total",
            "reason" => super::ack::TOO_LARGE
        )
        .increment(left_out);
    }
    #[cfg(not(feature = "metrics"))]
    let _ = left_out;
}

impl GrpcTransport {
    /// The result for `record` sent alone. The receiver's size limit can be below
    /// ours, and a record over it is a dead letter.
    fn lone_result(&self, record: &Record, answer: Answer) -> SendResult {
        if answer.code == Some(tonic::Code::OutOfRange) {
            return too_large_result(
                record.key.as_deref().unwrap_or(""),
                batch::record_field_len(record),
                self.max_message_size,
                match &answer.result {
                    SendResult::Reject(TransportError::MessageTooLarge { detail, .. }) => detail,
                    _ => "over the receiver's limit",
                },
            );
        }
        answer.result
    }

    /// The records of `records` the outbound filters let through, and the
    /// answer for a block that sends them all: `FilteredDlq` when a `dlq`
    /// filter matched one, else `Ok`. A record matched by a `drop` or `dlq`
    /// filter is never transmitted.
    fn outbound<'a>(&self, records: &'a [Record]) -> (Vec<&'a Record>, SendResult) {
        self.filter_engine
            .partition_outbound(records, |r| &r.payload)
    }

    /// Send `to_send` in a call joined with
    /// the blocks queued beside it, taken by a call within `send_timeout_ms`
    /// from here, or on its own when it is too large to join. Returns the
    /// result and the records left out for size.
    async fn send_joined(
        &self,
        stage: &coalesce::Coalescer,
        wire: &Wire,
        to_send: Vec<&Record>,
    ) -> (Answer, u64) {
        // Records over the ceiling on their own are left out here, so a joined
        // call carries only records within max_message_size.
        let (sized, left_out) = sized_within(to_send, self.body_limit);
        let framed: usize = sized.iter().map(|&(_, len)| len).sum();
        let entries: usize = sized.iter().map(|&(r, _)| batch::record_entries(r)).sum();
        let result = if stage.joins(framed, entries) {
            let deadline = coalesce::Deadline::after(wire.send_timeout_ms);
            // Runs only for a resend after a refused joined call, so no copy of
            // the block is kept.
            let again = || batch::frame_all(&sized);
            stage
                .send(framed, || batch::frame_all(&sized), deadline, again)
                .await
        } else {
            // A block over the ceiling goes as several requests in order.
            wire.answer_to(bodies_within(batch::frame_all(&sized), self.body_limit))
                .await
        };
        (result, left_out)
    }
}

/// The stage joining `wire`'s small blocks, when `coalesce.enabled`.
fn coalescer(
    wire: Option<&Wire>,
    config: &GrpcConfig,
) -> TransportResult<Option<Box<coalesce::Coalescer>>> {
    match wire {
        Some(wire) if config.coalesce.enabled => {
            coalesce::Coalescer::spawn(wire.clone(), &config.coalesce, BodyLimit::new(config))
                .map(|stage| Some(Box::new(stage)))
        }
        _ => Ok(None),
    }
}

impl Wire {
    fn new(
        (clients, settings): (Clients, Option<crate::tls::ProfileSettings>),
        send_timeout_ms: u64,
    ) -> Self {
        Self {
            clients,
            settings,
            send_timeout_ms,
            refusals: Refusals::default(),
            passing: Passing::default(),
            #[cfg(feature = "metrics")]
            inflight: Arc::default(),
        }
    }

    /// Send one caller's block, as [`send_bodies`](Self::send_bodies) does.
    async fn answer_to(&self, bodies: Vec<Body>) -> Answer {
        let id = BlockId::of_bodies(&bodies);
        let answer = self.send_bodies(bodies, Some(&id)).await;
        if answer.taken > 0 && answer.result.is_ok() {
            self.passing.served(&id);
        }
        answer
    }

    /// Send several callers' blocks as one. A failure times none of them,
    /// because each then goes again by itself.
    async fn answer_joined(&self, bodies: Vec<Body>) -> Answer {
        self.send_bodies(bodies, None).await
    }

    /// Send `bodies` in order, one `RouteBatch` RPC each, stopping at the first
    /// that is not `Ok`, with that RPC's status code and the records taken
    /// before it.
    ///
    /// Once the receiver has taken a body, one it has no room for goes again for
    /// up to [`RESEND_FOR`], because the caller's retry of the whole block would
    /// deliver the taken ones twice.
    async fn send_bodies(&self, bodies: Vec<Body>, id: Option<&BlockId>) -> Answer {
        let resend_for = match self.send_timeout_ms {
            0 => RESEND_FOR,
            ms => RESEND_FOR.min(Duration::from_millis(ms)),
        };
        let mut until = None;
        let mut taken = 0;
        for body in bodies {
            let body = Arc::new(body);
            let mut failures = 0;
            loop {
                let answer = self.route_batch(Arc::clone(&body), id).await;
                if answer.result.is_ok() {
                    break;
                }
                // A receiver under memory pressure answers `Unavailable`.
                let is_full = matches!(
                    answer.code,
                    Some(tonic::Code::ResourceExhausted | tonic::Code::Unavailable)
                );
                failures += 1;
                let wait = RESEND.next_delay(failures, answer.retry_in);
                let now = tokio::time::Instant::now();
                let until = *until.get_or_insert(now + resend_for);
                if taken == 0 || !is_full || now + wait > until {
                    return Answer { taken, ..answer };
                }
                tokio::time::sleep(wait).await;
            }
            taken += body.records.len();
        }
        Answer {
            taken,
            ..SendResult::Ok.into()
        }
    }

    /// Send one `Batch` body of the block `id` as a `RouteBatch` RPC under
    /// `send_timeout_ms`.
    async fn route_batch(&self, body: Arc<Body>, id: Option<&BlockId>) -> Answer {
        let sent_count = body.records.len();
        let encoded_len = body.encoded_len();
        #[cfg(feature = "metrics")]
        let payload_bytes = body.payload_len();

        let mut request = tonic::Request::new(body);

        // Inject W3C traceparent into gRPC metadata.
        #[cfg(feature = "transport-trace")]
        if let Some(tp) = super::propagation::current_traceparent()
            && let Ok(val) = tp.parse()
        {
            request
                .metadata_mut()
                .insert(super::propagation::TRACEPARENT_HEADER, val);
        }

        if self.send_timeout_ms > 0 {
            let limit = Duration::from_millis(self.send_timeout_ms);
            request.set_timeout(limit.min(super::tonic_channel::LONGEST_TIMEOUT));
        }

        let timer = GrpcTransport::send_timer();
        #[cfg(feature = "metrics")]
        let in_flight = in_flight(&self.inflight);

        let rpc = self.clients.unary(&ROUTE_BATCH, request, batch::BodyCodec);
        let mut code = None;
        let mut retry_in = None;
        let unanswered = self.passing.unanswered();
        let answered = within_send_timeout(self.send_timeout_ms, rpc).await;
        unanswered.answered();
        let result = match answered {
            Ok(response) => {
                // Server is all-or-nothing, but the proto permits partial
                // acceptance. Treating ANY Ok as full success would fire every
                // commit token while the receiver kept only a prefix -- silent
                // loss. Require accepted == sent. A shortfall is retryable
                // (at-least-once).
                let accepted = response.into_inner().accepted;
                if accepted < sent_count as u64 {
                    self.passing.server_down();
                    GrpcTransport::count_backpressured();
                    tracing::warn!(
                        accepted,
                        sent = sent_count,
                        "gRPC RouteBatch partially accepted -- retrying whole block"
                    );
                    SendResult::Backpressured
                } else {
                    self.refusals.clear("grpc");
                    self.passing.delivered();
                    #[cfg(feature = "metrics")]
                    {
                        metrics::counter!(
                            "transport_sent_total",
                            "transport" => "grpc",
                            "path" => "batch"
                        )
                        .increment(sent_count as u64);
                        metrics::counter!("transport_sent_bytes_total", "transport" => "grpc")
                            .increment(payload_bytes as u64);
                    }
                    SendResult::Ok
                }
            }
            Err(status) => {
                // One tonic raised for its own connection has a source.
                if std::error::Error::source(&status).is_none() {
                    code = Some(if refused_for_size(&status) {
                        tonic::Code::OutOfRange
                    } else if status.metadata().get(HOLD_EXPIRED).is_some() {
                        // It may still be delivered, so it doesn't go again as
                        // one a full receiver turned away does.
                        tonic::Code::DeadlineExceeded
                    } else {
                        status.code()
                    });
                    retry_in = pushback(&status);
                }
                let result = failed_rpc_result(
                    &status,
                    &self.refusals,
                    &self.passing,
                    self.settings.as_ref(),
                    id,
                );
                match result {
                    // The caller can send fewer records.
                    SendResult::Reject(TransportError::Send(detail))
                        if code == Some(tonic::Code::OutOfRange) =>
                    {
                        SendResult::Reject(TransportError::MessageTooLarge {
                            bytes: encoded_len,
                            detail,
                        })
                    }
                    result => result,
                }
            }
        };

        #[cfg(feature = "metrics")]
        drop(in_flight);
        timer.record();

        Answer {
            result,
            code,
            taken: 0,
            retry_in,
        }
    }
}

impl TransportBase for GrpcTransport {
    /// Stop sending and receiving, keeping every record already acknowledged.
    ///
    /// A push that arrives from here on is refused with `Unavailable`, which a
    /// sender retries. Records already queued stay queued: call
    /// [`recv`](TransportReceiver::recv) until it returns
    /// [`TransportError::Closed`] or they are lost. Held responses are
    /// answered as their records are released, and any still held at the drain
    /// deadline are answered `Unavailable`. Open connections finish their
    /// in-flight RPCs on their own, and the listener is free when this
    /// returns. Waits for a `recv` in progress (at most `recv_timeout_ms`).
    /// Idempotent.
    ///
    /// On the send side, the joined calls in flight are stopped, and every
    /// `send_batch` still waiting on one is answered `Backpressured`.
    async fn close(&self) -> TransportResult<()> {
        let first = self.lifecycle.close();
        if let Some(stage) = &self.coalesce {
            stage.close();
        }

        // Before anything waits, so a caller that gives up on `close` still
        // leaves the held responses a deadline.
        if first && let Some(pending) = &self.pending {
            // Weak, so a transport dropped before the deadline is not kept.
            let pending = Arc::downgrade(pending);
            let drain_deadline = self.drain_deadline;
            tokio::spawn(async move {
                tokio::time::sleep(drain_deadline).await;
                if let Some(pending) = pending.upgrade() {
                    pending.shutdown();
                }
            });
        }

        // The slot first: once recv sees the channel closed, nothing more can
        // land in the slot.
        self.oversize.close();
        if let Some(receiver) = &self.receiver {
            receiver.lock().await.close();
        }
        self.stop_server().await;
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        let healthy = self.lifecycle.is_healthy();
        #[cfg(feature = "metrics")]
        metrics::gauge!("transport_healthy", "transport" => "grpc").set(if healthy {
            1.0
        } else {
            0.0
        });
        healthy
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> super::DeliveryGuarantee {
        super::DeliveryGuarantee::Acknowledged
    }
}

impl TransportReceiver for GrpcTransport {
    type Token = GrpcToken;

    /// Receive up to `max` records the server has acked.
    ///
    /// A `RouteBatch` held whole because it outnumbers `recv_buffer_size` is
    /// handed over first. After [`close`](TransportBase::close) this keeps
    /// returning the records still queued, then [`TransportError::Closed`] once
    /// none are left.
    ///
    /// Cancel-safe: dropping the future (a losing `select!` arm on shutdown)
    /// loses no record. The only waits are the receiver lock, taken before any
    /// record is, and the wait for a first record, which runs only while none
    /// has been taken and is itself a cancel-safe channel receive. Once a record
    /// is taken the call returns without awaiting again, so a dropped call
    /// leaves every record still queued for the next one.
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        let Some(receiver) = &self.receiver else {
            if self.lifecycle.is_closed() {
                return Err(TransportError::Closed);
            }
            return Err(TransportError::Config(
                "no listen address configured for receiving".into(),
            ));
        };

        let mut rx = receiver.lock().await;
        let mut messages = Vec::with_capacity(max.min(100));
        // Only the first record is waited for, up to recv_timeout_ms. The rest
        // only take what is already queued.
        let wait_until = (self.recv_timeout_ms > 0)
            .then(|| tokio::time::Instant::now() + Duration::from_millis(self.recv_timeout_ms));

        while messages.len() < max {
            self.oversize.take(&mut messages, max);
            if messages.len() >= max {
                break;
            }
            match rx.try_recv() {
                Ok(msg) => {
                    messages.push(msg);
                    continue;
                }
                Err(mpsc::error::TryRecvError::Disconnected) => {
                    // close() shut the slot before the channel, so what it
                    // holds now is all it will hold.
                    self.oversize.take(&mut messages, max);
                    if messages.is_empty() {
                        return Err(TransportError::Closed);
                    }
                    break;
                }
                Err(mpsc::error::TryRecvError::Empty) => {}
            }
            let Some(deadline) = wait_until.filter(|_| messages.is_empty()) else {
                break;
            };
            // A batch that lands in the slot after the take above wakes this.
            let landed = self.oversize.landed.notified();
            tokio::select! {
                msg = rx.recv() => {
                    // None: closed and drained. The next pass says Closed.
                    if let Some(msg) = msg {
                        messages.push(msg);
                    }
                }
                () = landed => {}
                () = tokio::time::sleep_until(deadline) => break,
            }
        }

        let taken = |m: &Message<GrpcToken>| record_bytes(m.key.as_deref(), &m.payload, &m.headers);
        self.queue_bytes.release(messages.iter().map(taken).sum());

        // Apply inbound filters via the shared partition helper. DLQ entries
        // are returned in the RecvBatch for the caller to route onward.
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token.clone(),
        );
        let messages = batch.messages;
        let dlq_entries = batch.dlq_entries;
        let filtered_tokens = batch.filtered_tokens;

        Ok(RecvBatch {
            messages,
            dlq_entries,
            filtered_tokens,
        }
        .into())
    }

    async fn commit(&self, _tokens: &[Self::Token]) -> TransportResult<()> {
        // gRPC has no broker-side persistence -- commit is a no-op.
        // Acknowledgement is implicit in the Push RPC response.
        Ok(())
    }

    /// The held-response controls of the receive server. `None` in
    /// client-only mode.
    fn ack_control(&self) -> Option<&dyn AckControl> {
        self.pending.as_deref().map(|p| p as &dyn AckControl)
    }

    /// Answer the held requests whose last records these are: `OK` for
    /// `Delivered`, `Dropped` and `Rejected`, `Unavailable` for `Errored`,
    /// which the sender retries. Tokens of requests answered at enqueue, or
    /// released already, are ignored.
    async fn release(
        &self,
        tokens: &[Self::Token],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        if let Some(pending) = &self.pending {
            pending.release(tokens.iter().map(|t| t.seq), outcome);
        }
        Ok(())
    }

    /// The earliest instant by which a held request among `tokens` must be
    /// answered: its hold budget from admission.
    fn hold_deadline(&self, tokens: &[Self::Token]) -> Option<tokio::time::Instant> {
        self.pending
            .as_ref()?
            .deadline(tokens.iter().map(|t| t.seq))
    }
}

impl AcknowledgingReceiver for GrpcTransport {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.acknowledgements
    }
}

impl Drop for GrpcTransport {
    fn drop(&mut self) {
        // An open connection outlives the serve task, and nobody is left to
        // drain what it lands here.
        self.oversize.close();
        // Abort explicitly: dropping the handle would detach the serve task.
        if let Some(task) = self.server_task.get_mut().take() {
            task.abort();
        }
        // Nothing can release a held record once the transport is gone.
        if let Some(pending) = &self.pending {
            pending.shutdown();
        }
    }
}

// --- Transport gRPC service implementation ---

/// A request with fewer bytes than this is copied off the buffer it came in,
/// which is 8 KiB at least and stays whole while any slice of it is held.
const OWN_BELOW: usize = 4096;

/// Internal service implementation that receives Push RPCs
/// and forwards messages into the transport's mpsc channel.
struct TransportServiceImpl {
    sender: mpsc::Sender<Message<GrpcToken>>,
    sequence: Arc<AtomicU64>,
    /// Where a `RouteBatch` too large for `sender` waits for `recv`.
    oversize: Arc<OversizeSlot>,
    /// Payload bytes queued for `recv`.
    queue_bytes: Arc<QueueBytes>,
    /// Responses held until their records are released.
    pending: Option<Arc<PendingRegistry>>,
    /// Optional pressure governor (`governor` feature). `None` -> handlers
    /// never consult it. `Some` rejects an inbound Push / batch record with
    /// `Status::unavailable` while `UnifiedPressure::should_hold` holds --
    /// pressure-driven shedding on top of the channel-full rejection.
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
}

impl TransportServiceImpl {
    /// Wrap one `RouteBatch` record for `recv` under sequence number `seq`.
    fn message(record: Record, seq: u64) -> Message<GrpcToken> {
        // Auto means the sender did not pin a format. Detect from the lead
        // byte so the receiver gets a concrete hint. Does NOT parse/decode.
        let format = if record.metadata.format == PayloadFormat::Auto {
            PayloadFormat::detect(&record.payload)
        } else {
            record.metadata.format
        };
        Message {
            key: record.key,
            payload: record.payload,
            token: GrpcToken::new(seq),
            timestamp_ms: record.metadata.timestamp_ms,
            format,
            headers: record.headers,
        }
    }

    /// Count a refusal of a push while responses are held: `closed` for a
    /// closed receiver, `full` for a receive queue with no room.
    fn refused(&self, status: Status) -> Status {
        match status.code() {
            tonic::Code::Unavailable => note_refusal(self.pending.as_deref(), "closed"),
            tonic::Code::ResourceExhausted => note_refusal(self.pending.as_deref(), "full"),
            _ => {}
        }
        status
    }
}

#[tonic::async_trait]
impl proto::transport_server::Transport for TransportServiceImpl {
    async fn push(
        &self,
        request: Request<proto::PushRequest>,
    ) -> Result<Response<proto::PushResponse>, Status> {
        // Shed before doing any work while the governor holds intake.
        #[cfg(feature = "governor")]
        shed_if_held(self.pressure.as_ref(), self.pending.as_deref())?;

        let deadline = sender_deadline(request.metadata());
        let req = request.into_inner();
        let key: Option<Arc<str>> = req.metadata.get("topic").map(|s| Arc::from(s.as_str()));
        let bytes = record_bytes(key.as_deref(), &req.payload, &[]);
        let (seq, held) = admit(
            self.pending.as_ref(),
            &self.sequence,
            deadline,
            1,
            bytes,
            DeliveryStatus::Delivered,
        )?;

        // Extract W3C traceparent from incoming gRPC metadata.
        #[cfg(feature = "transport-trace")]
        if let Some(tp) = req.metadata.get(super::propagation::TRACEPARENT_HEADER)
            && super::propagation::is_valid_traceparent(tp)
        {
            tracing::Span::current().record("traceparent", tp.as_str());
        }

        let format = if req.format == i32::from(proto::Format::Auto) {
            PayloadFormat::detect(&req.payload)
        } else {
            batch::format_from_proto(req.format)
        };

        // Capture wire size before `req.payload` moves into the message.
        let payload_len = req.payload.len();

        // `req.payload` is prost `Bytes` (`.bytes(".")`) -- zero-copy decode,
        // so one that is most of its request moves with no copy. A smaller one
        // would keep the rest of the buffer, which isn't counted.
        let is_minor =
            payload_len < OWN_BELOW || payload_len < prost::Message::encoded_len(&req) / 2;
        let msg = Message {
            key,
            payload: if is_minor {
                bytes::Bytes::copy_from_slice(&req.payload)
            } else {
                req.payload
            },
            token: GrpcToken::new(seq),
            timestamp_ms: None,
            format,
            headers: Vec::new(),
        };

        if !self.queue_bytes.admit(bytes) {
            return Err(self.refused(receiver_full()));
        }
        match self.sender.try_send(msg) {
            Ok(()) => {
                GrpcTransport::count_received(1, payload_len as u64);
                #[cfg(feature = "metrics")]
                {
                    metrics::gauge!("transport_queue_size", "transport" => "grpc").set(
                        self.sender
                            .max_capacity()
                            .saturating_sub(self.sender.capacity()) as f64,
                    );
                }
            }
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.queue_bytes.release(bytes);
                return Err(self.refused(receiver_full()));
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.queue_bytes.release(bytes);
                return Err(self.refused(receiver_closed()));
            }
        }

        let response = proto::PushResponse { accepted: 1 };
        match held {
            Some(mut held) => {
                held.queued();
                answer(held.outcome().await, response)
            }
            None => Ok(Response::new(response)),
        }
    }

    async fn route_batch(
        &self,
        request: Request<proto::Batch>,
    ) -> Result<Response<proto::BatchAck>, Status> {
        // Shed the whole batch while the governor holds intake.
        #[cfg(feature = "governor")]
        shed_if_held(self.pressure.as_ref(), self.pending.as_deref())?;

        // Extract W3C traceparent BEFORE consuming the request body.
        #[cfg(feature = "transport-trace")]
        if let Some(tp) = request
            .metadata()
            .get(super::propagation::TRACEPARENT_HEADER)
            .and_then(|v| v.to_str().ok())
            && super::propagation::is_valid_traceparent(tp)
        {
            tracing::Span::current().record("traceparent", tp);
        }

        let deadline = sender_deadline(request.metadata());
        let proto_batch = request.into_inner();

        // Decode proto Batch -> scalo Records (payloads zero-copy `Bytes`,
        // codec NOT invoked). recv() delivers them unchanged, from the channel
        // the single-message Push path uses or from the oversize slot.
        let mut records = batch::proto_batch_to_records(proto_batch);
        let count = records.len();
        let accepted = count as u64;
        // Nothing to hold or queue, but a closed receiver still says so.
        if records.is_empty() {
            if self.sender.is_closed() {
                return Err(self.refused(receiver_closed()));
            }
            return Ok(Response::new(proto::BatchAck { accepted }));
        }
        // Sum raw wire bytes BEFORE the records move into the channel below.
        let batch_bytes: usize = records.iter().map(|r| r.payload.len()).sum();
        let held_bytes = records
            .iter()
            .map(|r| record_bytes(r.key.as_deref(), &r.payload, &r.headers))
            .sum();
        if held_bytes < OWN_BELOW as u64 {
            for record in &mut records {
                record.payload = bytes::Bytes::copy_from_slice(&record.payload);
                for (_, value) in &mut record.headers {
                    *value = bytes::Bytes::copy_from_slice(value);
                }
            }
        }
        // One contiguous sequence range per request, so a held request is
        // found from any of its tokens.
        let (base, held) = admit(
            self.pending.as_ref(),
            &self.sequence,
            deadline,
            accepted,
            held_bytes,
            DeliveryStatus::Delivered,
        )?;
        let messages = records
            .into_iter()
            .zip(base..)
            .map(|(record, seq)| Self::message(record, seq));

        if !self.queue_bytes.admit(held_bytes) {
            return Err(self.refused(receiver_full()));
        }
        let refused = |status| {
            self.queue_bytes.release(held_bytes);
            self.refused(status)
        };
        // A batch the channel can never hold at once waits whole in its own
        // slot, admitted in one step or refused, like one that fits.
        if count > self.sender.max_capacity() {
            self.oversize.admit(messages.collect()).map_err(refused)?;
        } else {
            // ATOMICITY: reserve channel capacity for the WHOLE batch via
            // `try_reserve_many` BEFORE enqueuing ANY record. Cannot fit ->
            // reject all-or-nothing, so a retry re-sends the full block with no
            // partial-acceptance / duplicate window. A per-record `try_send`
            // loop could enqueue some then fail mid-batch, stranding a prefix.
            let permits = match self.sender.try_reserve_many(count) {
                Ok(permits) => permits,
                Err(mpsc::error::TrySendError::Full(())) => {
                    return Err(refused(receiver_full()));
                }
                Err(mpsc::error::TrySendError::Closed(())) => {
                    return Err(refused(receiver_closed()));
                }
            };

            // Capacity now held for every record -- enqueuing is infallible.
            for (permit, message) in permits.zip(messages) {
                permit.send(message);
            }
        }

        GrpcTransport::count_received(accepted, batch_bytes as u64);

        let response = proto::BatchAck { accepted };
        match held {
            Some(mut held) => {
                held.queued();
                answer(held.outcome().await, response)
            }
            None => Ok(Response::new(response)),
        }
    }

    async fn health_check(
        &self,
        _request: Request<proto::HealthCheckRequest>,
    ) -> Result<Response<proto::HealthCheckResponse>, Status> {
        Ok(Response::new(proto::HealthCheckResponse {
            status: proto::ServingStatus::Serving.into(),
        }))
    }
}

/// Loopback peers the gRPC client tests dial.
#[cfg(test)]
pub(crate) mod test_peers {
    use std::net::SocketAddr;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A TCP relay to an upstream server whose open connections can be frozen:
    /// a frozen connection stays open and relays nothing more, as a peer that
    /// hangs without closing its socket does. Connections accepted after a
    /// freeze relay as normal.
    pub(crate) struct FreezingProxy {
        pub(crate) addr: SocketAddr,
        generation: Arc<AtomicUsize>,
        accepts: Arc<AtomicUsize>,
    }

    impl FreezingProxy {
        pub(crate) async fn start(upstream: SocketAddr) -> Self {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind proxy");
            let addr = listener.local_addr().expect("proxy addr");
            let generation = Arc::new(AtomicUsize::new(0));
            let accepts = Arc::new(AtomicUsize::new(0));
            tokio::spawn({
                let generation = Arc::clone(&generation);
                let accepts = Arc::clone(&accepts);
                async move {
                    while let Ok((client, _)) = listener.accept().await {
                        accepts.fetch_add(1, Ordering::SeqCst);
                        let Ok(server) = tokio::net::TcpStream::connect(upstream).await else {
                            continue;
                        };
                        let born = generation.load(Ordering::SeqCst);
                        let (client_rx, client_tx) = client.into_split();
                        let (server_rx, server_tx) = server.into_split();
                        tokio::spawn(relay(client_rx, server_tx, born, Arc::clone(&generation)));
                        tokio::spawn(relay(server_rx, client_tx, born, Arc::clone(&generation)));
                    }
                }
            });
            Self {
                addr,
                generation,
                accepts,
            }
        }

        /// Stop relaying on every connection open now, keeping them open.
        pub(crate) fn freeze(&self) {
            self.generation.fetch_add(1, Ordering::SeqCst);
        }

        /// Connections accepted so far.
        pub(crate) fn accepted(&self) -> usize {
            self.accepts.load(Ordering::SeqCst)
        }
    }

    /// Copy bytes one way until the connection is frozen, then hold both
    /// halves open and relay nothing more.
    async fn relay(
        mut from: tokio::net::tcp::OwnedReadHalf,
        mut to: tokio::net::tcp::OwnedWriteHalf,
        born: usize,
        generation: Arc<AtomicUsize>,
    ) {
        let mut buf = vec![0_u8; 16 * 1024];
        loop {
            let n = match from.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => n,
            };
            if generation.load(Ordering::SeqCst) > born {
                std::future::pending::<()>().await;
            }
            if to.write_all(&buf[..n]).await.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::{Codec, Compression};

    #[test]
    fn grpc_token_display() {
        let token = GrpcToken::new(42);
        assert_eq!(format!("{token}"), "grpc:42");

        let token = GrpcToken::with_source(7, Arc::from("peer-1"));
        assert_eq!(format!("{token}"), "grpc:peer-1:7");
    }

    #[test]
    fn grpc_config_defaults() {
        let config = GrpcConfig::default();
        assert!(config.listen.is_none());
        assert!(config.endpoint.is_none());
        assert_eq!(config.recv_buffer_size, 10_000);
        assert_eq!(config.recv_timeout_ms, 100);
        assert_eq!(config.send_timeout_ms, 30_000);
        assert_eq!(config.max_message_size, 16 * 1024 * 1024);
        assert!(config.compression.is_none());
        assert!(config.tls.is_none());
        assert!(config.listen_tls.is_none());
        assert_eq!(
            config.coalesce,
            CoalesceConfig {
                enabled: true,
                max_batch_bytes: 65_536,
                in_flight: 4,
            }
        );
    }

    /// The endpoint's scheme decides TLS: `https://` takes the section or the
    /// defaults, `http://` none, and a section beside `http://`, half an
    /// identity or a missing CA file fail the build.
    #[test]
    fn grpc_client_tls_follows_the_scheme_and_refuses_mistakes() {
        use crate::tls::{ClientTlsConfig, TrustChoice};

        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        std::fs::write(&ca, crate::tls::test_pki::TestCa::new("grpc ca").pem()).unwrap();
        let section = |cert: Option<&std::path::Path>, ca: &std::path::Path| ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: vec![ca.to_path_buf()],
            client_cert_path: cert.map(std::path::Path::to_path_buf),
            server_name: Some("grpc.test".to_string()),
            ..ClientTlsConfig::default()
        };
        let build = |endpoint: &str, tls: Option<ClientTlsConfig>| {
            let config = GrpcConfig {
                tls,
                ..GrpcConfig::client(endpoint)
            };
            build_grpc_client_tls(&config, endpoint)
                .map(|tls| tls.is_some())
                .map_err(|e| e.to_string())
        };
        let cases: Vec<(&str, Result<bool, String>, Result<bool, &str>)> = vec![
            ("plain text", build("http://peer:6000", None), Ok(false)),
            (
                "https with no section",
                build("https://peer:6000", None),
                Ok(true),
            ),
            (
                "https with a private CA and a server name",
                build("https://peer:6000", Some(section(None, &ca))),
                Ok(true),
            ),
            (
                "a section beside http",
                build("http://peer:6000", Some(section(None, &ca))),
                Err("needs an https:// endpoint"),
            ),
            (
                "a certificate without its key",
                build("https://peer:6000", Some(section(Some(&ca), &ca))),
                Err("needs both client_cert_path and client_key_path"),
            ),
            (
                "a missing CA file",
                build(
                    "https://peer:6000",
                    Some(section(None, &dir.path().join("gone.pem"))),
                ),
                Err("gone.pem"),
            ),
        ];
        for (name, got, want) in cases {
            match (got, want) {
                (Ok(got), Ok(want)) => assert_eq!(got, want, "{name}"),
                (Err(got), Err(want)) => assert!(got.contains(want), "{name}: {got}"),
                (got, want) => panic!("{name}: got {got:?}, want {want:?}"),
            }
        }
    }

    #[test]
    fn grpc_config_server() {
        let config = GrpcConfig::server("0.0.0.0:6000");
        assert_eq!(config.listen.as_deref(), Some("0.0.0.0:6000"));
        assert!(config.endpoint.is_none());
    }

    #[test]
    fn grpc_config_client() {
        let config = GrpcConfig::client("http://loader:6000");
        assert!(config.listen.is_none());
        assert_eq!(config.endpoint.as_deref(), Some("http://loader:6000"));
    }

    /// The warning for the record left out names its destination.
    #[tokio::test]
    async fn send_batch_leaves_out_a_record_over_the_limit_on_its_own() {
        // Current-thread runtime: the send runs on this thread and logs here.
        #[cfg(feature = "logger")]
        let (logs, _logging) = {
            use tracing_subscriber::layer::SubscriberExt;
            struct Sink(Arc<std::sync::Mutex<Vec<u8>>>);
            impl std::io::Write for Sink {
                fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                    self.0.lock().unwrap().extend_from_slice(buf);
                    Ok(buf.len())
                }
                fn flush(&mut self) -> std::io::Result<()> {
                    Ok(())
                }
            }
            let logs = Arc::new(std::sync::Mutex::new(Vec::new()));
            let writer = Arc::clone(&logs);
            let subscriber = tracing_subscriber::registry().with(
                tracing_subscriber::fmt::layer()
                    .with_ansi(false)
                    .with_writer(move || Sink(Arc::clone(&writer))),
            );
            (logs, tracing::subscriber::set_default(subscriber))
        };

        // The same bytes are refused on every retry, so the record is left
        // out before any connection, as `send` refuses it, so no server runs.
        let config = GrpcConfig::client("http://127.0.0.1:1").with_max_message_size(64);
        let transport = GrpcTransport::new(&config).await.unwrap();
        let rec = Record {
            payload: bytes::Bytes::from(vec![b'x'; 256]),
            key: Some(Arc::from("events.land")),
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        let result = transport.send_batch(&[rec]).await;
        assert!(
            result.is_filtered_dlq(),
            "the only record, over the limit: got {result:?}"
        );

        #[cfg(feature = "logger")]
        {
            let out = String::from_utf8_lossy(&logs.lock().unwrap()).into_owned();
            assert!(
                out.lines()
                    .any(|line| line.contains("left out") && line.contains("events.land")),
                "no warning names the destination:\n{out}"
            );
        }
    }

    /// The configured time closes a connection that sends no preface, and
    /// counts it.
    #[tokio::test]
    async fn a_silent_connection_is_closed_and_counted() {
        #[cfg(feature = "metrics")]
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        #[cfg(feature = "metrics")]
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let (server, _) = receiver(GrpcConfig {
            http2_keepalive_timeout_ms: 200,
            ..GrpcConfig::server("127.0.0.1:0")
        })
        .await;
        let addr = server.local_addr().expect("server mode binds a listener");
        let mut silent = tokio::net::TcpStream::connect(addr).await.unwrap();
        let mut sent = Vec::new();
        let closed = tokio::io::AsyncReadExt::read_to_end(&mut silent, &mut sent);
        tokio::time::timeout(Duration::from_secs(5), closed)
            .await
            .expect("closed")
            .unwrap();
        #[cfg(feature = "metrics")]
        {
            let rendered = recorder.handle().render();
            let line = rendered
                .lines()
                .find(|line| line.contains("reason=\"no_preface\""));
            assert!(line.is_some_and(|line| line.ends_with(" 1")), "{rendered}");
        }
        server.close().await.unwrap();
    }

    /// The record left out counts as too large and as a dropped dead letter.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn send_batch_counts_the_record_it_leaves_out() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let config = GrpcConfig::client("http://127.0.0.1:1").with_max_message_size(64);
        let transport = GrpcTransport::new(&config).await.unwrap();
        let rec = Record {
            payload: bytes::Bytes::from(vec![b'x'; 256]),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        assert!(transport.send_batch(&[rec]).await.is_filtered_dlq());

        let rendered = handle.render();
        for series in [
            r#"transport_message_too_large_total{transport="grpc"} 1"#,
            r#"pipeline_dead_letters_dropped_total{reason="too_large"} 1"#,
        ] {
            assert!(
                rendered.lines().any(|line| line == series),
                "{series} missing:\n{rendered}"
            );
        }
    }

    /// A server with no codec set reads a gzip client, and a zstd one with
    /// `compression`. A codec or a level the build does not take fails it.
    #[tokio::test]
    async fn each_codec_reaches_a_plain_server_and_others_are_refused() {
        let (server, endpoint) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let zstd = cfg!(feature = "compression").then_some(Codec::Zstd);
        for codec in std::iter::once(Codec::Gzip).chain(zstd) {
            let client = GrpcTransport::new(
                &GrpcConfig::client(&endpoint).with_compression(Compression::new(codec)),
            )
            .await
            .unwrap();
            let sent = client.send("events", filled(4096)).await;
            assert!(sent.is_ok(), "{codec}: {sent:?}");
            let got = server.recv(10).await.unwrap().records;
            assert_eq!(got.len(), 1, "{codec}");
            assert_eq!(got[0].payload.len(), 4096, "{codec}");
            client.close().await.unwrap();
        }
        server.close().await.unwrap();

        let no_zstd = (!cfg!(feature = "compression")).then_some(Compression::new(Codec::Zstd));
        for refused in [
            Compression::new(Codec::Lz4),
            Compression::new(Codec::Zstd).with_level(3),
        ]
        .into_iter()
        .chain(no_zstd)
        {
            let built = GrpcTransport::new(
                &GrpcConfig::client("http://127.0.0.1:1").with_compression(refused),
            )
            .await;
            assert!(
                matches!(built, Err(TransportError::Config(_))),
                "{refused}: {:?}",
                built.err()
            );
        }
    }

    #[tokio::test]
    async fn grpc_transport_client_only() {
        // Client-only transport (lazy connection, no server)
        let config = GrpcConfig::client("http://localhost:16000");
        let transport = GrpcTransport::new(&config).await.unwrap();

        assert!(transport.wire.is_some());
        assert!(transport.receiver.is_none());
        assert!(transport.is_healthy());
        assert_eq!(transport.name(), "grpc");

        // recv should error (no server)
        let result = transport.recv(10).await;
        assert!(result.is_err());

        // commit is always ok
        transport.commit(&[]).await.unwrap();
    }

    /// With a pressure governor pinned HIGH, the gRPC Push handler rejects
    /// with `Status::unavailable` (the gRPC analogue of 503). The default `new`
    /// (no governor) accepts as before.
    #[cfg(feature = "governor")]
    #[tokio::test]
    async fn grpc_pressure_high_rejects_unavailable() {
        use crate::governor::{Hysteresis, MemoryPressureSource, PressureSource, UnifiedPressure};
        use crate::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};

        // Pinned to the reservation counter so 950/1000 is the ratio, not the
        // host's own memory usage.
        let guard = Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1000,
                pressure_threshold: 0.80,
                ..Default::default()
            },
            UsageSource::Reservations,
        ));
        guard.add_bytes(950); // 95%
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::new(MemoryPressureSource::new(Arc::clone(&guard))) as Arc<dyn PressureSource>],
            Hysteresis::new(0.80, 0.65).expect("valid band"),
        ));
        assert!(pressure.should_hold(), "pinned-high governor must hold");

        // Server bound to the governor.
        let server_cfg = GrpcConfig::server("127.0.0.1:0");
        let server = GrpcTransport::with_pressure(&server_cfg, Some(Arc::clone(&pressure)))
            .await
            .unwrap();
        let addr = server.local_addr().expect("server mode binds a listener");

        // Client pushes -> rejected as backpressure (maps to Backpressured).
        let client_cfg = GrpcConfig::client(&format!("http://{addr}"));
        let client = GrpcTransport::new(&client_cfg).await.unwrap();
        let result = client
            .send("events", bytes::Bytes::from_static(b"{\"x\":1}"))
            .await;
        std::assert_matches!(
            result,
            SendResult::Backpressured,
            "push under pressure must surface as backpressure, got {result:?}"
        );

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    #[tokio::test]
    async fn grpc_transport_server_only() {
        // Server-only transport (no client for sending)
        let config = GrpcConfig::server("127.0.0.1:0");
        let transport = GrpcTransport::new(&config).await.unwrap();

        assert!(transport.wire.is_none());
        assert!(transport.receiver.is_some());
        assert!(transport.is_healthy());

        // send should error (no client)
        let result = transport
            .send("test", bytes::Bytes::from_static(b"payload"))
            .await;
        assert!(result.is_fatal());

        // Close
        transport.close().await.unwrap();
        assert!(!transport.is_healthy());
    }

    /// A loopback endpoint whose peer dies on every connection, optionally
    /// after reading the client's first bytes.
    async fn dying_endpoint(read_first: bool) -> std::net::SocketAddr {
        use tokio::io::AsyncReadExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                if read_first {
                    let mut buf = [0_u8; 1024];
                    let _ = stream.read(&mut buf).await;
                }
                drop(stream);
            }
        });
        addr
    }

    /// A server that dies mid-connection is down, not refusing the request:
    /// both shapes returned Fatal before, which ended the sender over an outage.
    #[tokio::test]
    async fn a_server_dying_mid_connection_is_backpressure_not_fatal() {
        for read_first in [false, true] {
            let addr = dying_endpoint(read_first).await;
            let client = GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
                .await
                .unwrap();
            let one = client.send("topic", bytes::Bytes::from_static(b"{}")).await;
            assert!(
                one.is_backpressured(),
                "send, read_first={read_first}: got {one:?}"
            );
            let rec = Record {
                payload: bytes::Bytes::from_static(b"{}"),
                key: None,
                headers: Vec::new(),
                metadata: crate::transport::work_batch::RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            };
            let batch = client.send_batch(&[rec]).await;
            assert!(
                batch.is_backpressured(),
                "send_batch, read_first={read_first}: got {batch:?}"
            );
        }
    }

    /// A status the server sent is its answer and keeps its code's meaning. A
    /// status tonic raised for the client's own connection is an outage.
    #[test]
    fn only_transient_codes_and_connection_failures_are_backpressure() {
        let refusals = Refusals::default();
        // No time to pass, so each failure gets its own answer.
        let passing = Passing::within(Duration::ZERO, Duration::ZERO);
        for status in [
            tonic::Status::unavailable("down"),
            tonic::Status::resource_exhausted("full"),
            tonic::Status::deadline_exceeded("slow"),
            tonic::Status::cancelled("Timeout expired"),
            tonic::Status::from_error(Box::new(std::io::Error::new(
                std::io::ErrorKind::ConnectionReset,
                "reset by peer",
            ))),
        ] {
            assert!(
                failed_rpc_result(&status, &refusals, &passing, None, Some(&())).is_backpressured(),
                "{status:?} should be retried"
            );
        }
        for status in [
            tonic::Status::invalid_argument("bad record"),
            tonic::Status::out_of_range("too long"),
            tonic::Status::resource_exhausted(
                "Error decompressing: size limit, of 1024 bytes, exceeded while decompressing",
            ),
            tonic::Status::resource_exhausted(
                "gRPC message holds more repeated entries than max_batch_records (10)",
            ),
        ] {
            assert!(
                failed_rpc_result(&status, &refusals, &passing, None, Some(&())).is_reject(),
                "{status:?} is what the same record always gets"
            );
        }
        // (status, whether the transport can't be used until its config is right)
        for (status, unusable) in [
            (tonic::Status::permission_denied("no"), true),
            (tonic::Status::unauthenticated("no"), true),
            (tonic::Status::unimplemented("no"), true),
            (tonic::Status::unknown("server bug"), false),
            (tonic::Status::internal("server bug"), false),
            (tonic::Status::failed_precondition("no"), false),
        ] {
            let SendResult::Fatal(error) =
                failed_rpc_result(&status, &refusals, &passing, None, Some(&()))
            else {
                panic!("{status:?} is the server's answer and should stay fatal");
            };
            assert_eq!(error.is_fatal(), unusable, "{status:?}: {error}");
            let at_first =
                failed_rpc_result(&status, &refusals, &Passing::default(), None, Some(&()));
            assert_eq!(
                at_first.is_backpressured(),
                matches!(status.code(), tonic::Code::Unknown | tonic::Code::Internal),
                "{status:?} while it may pass"
            );
        }
    }

    fn json_record(payload: &'static [u8]) -> Record {
        Record {
            payload: bytes::Bytes::from_static(payload),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        }
    }

    /// A receive service whose every RPC outlives the server's timeout.
    struct SlowService;

    #[tonic::async_trait]
    impl proto::transport_server::Transport for SlowService {
        async fn push(
            &self,
            _request: Request<proto::PushRequest>,
        ) -> Result<Response<proto::PushResponse>, Status> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(Response::new(proto::PushResponse { accepted: 1 }))
        }

        async fn route_batch(
            &self,
            request: Request<proto::Batch>,
        ) -> Result<Response<proto::BatchAck>, Status> {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let accepted = request.into_inner().records.len() as u64;
            Ok(Response::new(proto::BatchAck { accepted }))
        }

        async fn health_check(
            &self,
            _request: Request<proto::HealthCheckRequest>,
        ) -> Result<Response<proto::HealthCheckResponse>, Status> {
            Ok(Response::new(proto::HealthCheckResponse {
                status: proto::ServingStatus::Serving.into(),
            }))
        }
    }

    /// A tonic server that cuts every RPC at `timeout` and answers `Cancelled`.
    async fn server_cutting_rpcs_at(timeout: Duration) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .timeout(timeout)
                .add_service(proto::transport_server::TransportServer::new(SlowService))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        addr
    }

    /// A server that cuts an RPC at its deadline answers `Cancelled` with
    /// nothing queued. The sender retries it rather than stopping.
    #[tokio::test]
    async fn an_rpc_the_server_cuts_at_its_deadline_is_backpressure() {
        let addr = server_cutting_rpcs_at(Duration::from_millis(100)).await;
        let client = GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
            .await
            .unwrap();

        let one = client
            .send("events", bytes::Bytes::from_static(b"{}"))
            .await;
        assert!(one.is_backpressured(), "send: got {one:?}");
        let batch = client.send_batch(&[json_record(b"{}")]).await;
        assert!(batch.is_backpressured(), "send_batch: got {batch:?}");
    }

    /// A peer that answers the first RPC's headers and then resets its stream
    /// with `INTERNAL_ERROR`, as an h2 layer does when it drops a stream
    /// mid-response. The connection stays open.
    async fn stream_resetting_endpoint() -> std::net::SocketAddr {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut stream, _)) = listener.accept().await {
                // Take the client's preface and first request before answering.
                let mut buf = [0_u8; 4096];
                while let Ok(Ok(n)) =
                    tokio::time::timeout(Duration::from_millis(100), stream.read(&mut buf)).await
                {
                    if n == 0 {
                        break;
                    }
                }
                let content_type = b"application/grpc";
                let mut block = vec![0x88, 0x0f, 0x10];
                block.push(u8::try_from(content_type.len()).unwrap());
                block.extend_from_slice(content_type);
                let len = u32::try_from(block.len()).unwrap().to_be_bytes();

                // SETTINGS, SETTINGS ACK, HEADERS on stream 1 (:status 200,
                // END_HEADERS), then RST_STREAM(INTERNAL_ERROR) on stream 1.
                let mut frames = vec![0, 0, 0, 0x04, 0, 0, 0, 0, 0];
                frames.extend_from_slice(&[0, 0, 0, 0x04, 0x01, 0, 0, 0, 0]);
                frames.extend_from_slice(&[len[1], len[2], len[3], 0x01, 0x04, 0, 0, 0, 1]);
                frames.extend_from_slice(&block);
                frames.extend_from_slice(&[0, 0, 4, 0x03, 0, 0, 0, 0, 1, 0, 0, 0, 0x02]);
                let _ = stream.write_all(&frames).await;
                held.push(stream);
            }
        });
        addr
    }

    /// A stream the peer's h2 layer resets mid-response is an outage, not the
    /// server refusing the record: tonic reports it as `Internal` with the h2
    /// error as its source, and a status the server sent has no source.
    #[tokio::test]
    async fn a_stream_reset_mid_response_is_backpressure() {
        let addr = stream_resetting_endpoint().await;
        let mut raw = proto::transport_client::TransportClient::connect(format!("http://{addr}"))
            .await
            .unwrap();
        let status = raw
            .push(push_request("events", bytes::Bytes::from_static(b"{}")))
            .await
            .expect_err("the peer resets the stream");
        assert_eq!(status.code(), tonic::Code::Internal, "{status:?}");
        assert!(
            std::error::Error::source(&status).is_some(),
            "a reset carries the h2 error as its source: {status:?}"
        );

        let client = GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
            .await
            .unwrap();
        let one = client
            .send("events", bytes::Bytes::from_static(b"{}"))
            .await;
        assert!(one.is_backpressured(), "send: got {one:?}");
    }

    /// A peer that stays connected but stops answering at the HTTP/2 level is
    /// found by an unanswered PING, and the connection is dropped, so the next
    /// send dials afresh rather than riding the dead one.
    #[tokio::test]
    async fn a_connection_whose_peer_stops_answering_is_dropped_and_the_next_send_redials() {
        use super::test_peers::FreezingProxy;

        let (server, _) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let proxy = FreezingProxy::start(server.local_addr().unwrap()).await;
        let mut config = GrpcConfig::client(&format!("http://{}", proxy.addr));
        config.send_timeout_ms = 400;
        let client = GrpcTransport::new(&config).await.unwrap();

        let first = client.send("events", filled(8)).await;
        assert!(first.is_ok(), "before the freeze: got {first:?}");
        proxy.freeze();
        let stalled = client.send("events", filled(8)).await;
        assert!(
            stalled.is_backpressured(),
            "on the frozen connection: got {stalled:?}"
        );

        // PING after 400 ms of silence, dropped after 400 ms unanswered.
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let fresh = client.send("events", filled(8)).await;
        assert!(
            fresh.is_ok(),
            "the send after the dead connection was found: got {fresh:?}"
        );
        assert_eq!(
            proxy.accepted(),
            2,
            "the send after the freeze should dial a second connection"
        );
        assert_eq!(server.recv(10).await.unwrap().records.len(), 2);
    }

    const LIMIT: usize = 1024;

    fn filled(len: usize) -> bytes::Bytes {
        bytes::Bytes::from(vec![b'x'; len])
    }

    fn encoded_len(destination: &str, payload_len: usize) -> usize {
        prost::Message::encoded_len(&push_request(destination, filled(payload_len)))
    }

    /// The payload length whose `Push` body encodes to exactly `limit` bytes.
    fn payload_len_encoding_to(destination: &str, limit: usize) -> usize {
        let len = (0..=limit)
            .rev()
            .find(|&n| encoded_len(destination, n) == limit)
            .expect("some payload length encodes to the limit");
        assert_eq!(encoded_len(destination, len + 1), limit + 1);
        len
    }

    /// A scalo receive server on an OS-assigned loopback port, and its URI.
    async fn receiver(config: GrpcConfig) -> (GrpcTransport, String) {
        let server = GrpcTransport::new(&config).await.unwrap();
        let addr = server.local_addr().expect("server mode binds a listener");
        (server, format!("http://{addr}"))
    }

    /// A send goes through a real Squid's CONNECT tunnel, plain or with TLS
    /// inside it, with the proxy's credentials where it asks for them. The
    /// target name resolves only inside Squid, so a record that arrives went
    /// through it.
    #[cfg(all(feature = "transport-proxy-test-support", unix))]
    #[tokio::test]
    async fn sends_go_through_a_connect_proxy() {
        use crate::sensitive::SensitiveString;
        use crate::transport::ProxyConfig;
        use crate::transport::proxy::squid::{Squid, TARGET_HOST, USER};
        use crate::transport::proxy::test_front::{plain_front, tls_front};

        let Some(squid) = Squid::shared().await else {
            return;
        };
        let (server, _) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let listening = server.local_addr().unwrap();
        let plain = format!(
            "http://{TARGET_HOST}:{}",
            plain_front(listening).await.port()
        );
        let (front, ca) = tls_front(listening, &[b"h2"]).await;
        let ca_file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(ca_file.path(), &ca).await.unwrap();
        let tls = format!("https://{TARGET_HOST}:{}", front.port());
        // (proxy URL, TLS inside the tunnel)
        let rows = [
            (squid.open(), false),
            (squid.open(), true),
            (squid.auth_with(USER, squid.password()), true),
        ];
        for (proxy, over_tls) in &rows {
            let mut config = GrpcConfig::client(if *over_tls { &tls } else { &plain });
            config.proxy = ProxyConfig::Url(SensitiveString::new(proxy.as_str()));
            config.send_timeout_ms = 10_000;
            if *over_tls {
                config.tls = Some(crate::tls::ClientTlsConfig {
                    trust: crate::tls::TrustChoice::Bundle,
                    ca_paths: vec![ca_file.path().to_path_buf()],
                    ..crate::tls::ClientTlsConfig::default()
                });
            }
            let client = GrpcTransport::new(&config).await.unwrap();
            let result = client.send("events", filled(8)).await;
            assert!(result.is_ok(), "tls={over_tls}: got {result:?}");
        }
        assert_eq!(server.recv(10).await.unwrap().records.len(), rows.len());
    }

    /// A server certificate the client does not trust holds the batch as
    /// `Fatal(Config)` naming the failure, never a retry.
    #[cfg(any(
        feature = "transport-http",
        all(feature = "transport-proxy-test-support", unix)
    ))]
    #[tokio::test]
    async fn an_untrusted_server_certificate_holds_the_batch() {
        use crate::transport::proxy::test_front::tls_front;

        let (server, _) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let (front, _ca) = tls_front(server.local_addr().unwrap(), &[b"h2"]).await;
        let mut config = GrpcConfig::client(&format!("https://localhost:{}", front.port()));
        config.send_timeout_ms = 5_000;
        let client = GrpcTransport::new(&config).await.unwrap();
        let result = client.send("events", filled(8)).await;
        let SendResult::Fatal(TransportError::Config(text)) = &result else {
            panic!("got {result:?}");
        };
        assert!(text.contains("does not chain to a trusted CA"), "{text}");
    }

    /// The `tls` section reaches the handshake: a cnsa2 client against a
    /// standard server agrees ML-KEM-1024, where the default standard client
    /// would agree X25519MLKEM768.
    #[tokio::test]
    async fn the_tls_section_reaches_the_handshake() {
        use crate::tls::test_pki::{Agreed, Front, TestCa, server_tls};

        let (server, _) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let ca = TestCa::new("grpc handshake ca");
        let (tls, _files) = server_tls(&ca, crate::crypto::CryptoProfile::Cnsa2, &[b"h2"]).await;
        let front = Front::start(tls, server.local_addr().unwrap()).await;
        let ca_file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(ca_file.path(), ca.pem()).unwrap();
        let mut config = GrpcConfig::client(&format!("https://localhost:{}", front.addr.port()));
        config.tls = Some(crate::tls::ClientTlsConfig {
            profile: crate::crypto::CryptoProfile::Cnsa2,
            trust: crate::tls::TrustChoice::Bundle,
            ca_paths: vec![ca_file.path().to_path_buf()],
            ..crate::tls::ClientTlsConfig::default()
        });
        let client = GrpcTransport::new(&config).await.unwrap();
        let result = client.send("events", filled(8)).await;
        assert!(result.is_ok(), "{result:?}");
        assert_eq!(
            front.agreed(),
            [Agreed::tls13(
                rustls::CipherSuite::TLS13_AES_256_GCM_SHA384,
                rustls::NamedGroup::MLKEM1024
            )]
        );
    }

    /// `listen_tls` serves TLS from config. A client trusting the server's CA
    /// is served, and one trusting another CA is refused at its handshake.
    /// Under `client_auth: required` a client presenting a certificate from the
    /// CA is served, and one presenting none is turned away.
    #[tokio::test]
    async fn the_push_listener_serves_tls_from_config() {
        use crate::tls::test_pki::TestCa;
        use crate::tls::{ClientAuth, ClientTlsConfig, ServerTlsConfig, TrustChoice};

        enum Outcome {
            Delivered,
            Refused(&'static str),
            Backpressured,
        }

        let ca = TestCa::new("push listener ca");
        let other = TestCa::new("push listener other ca");
        let leaf = ca.server("push");
        let client_leaf = ca.client("push client");
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, pem: &str| -> std::path::PathBuf {
            let path = dir.path().join(name);
            std::fs::write(&path, pem).unwrap();
            path
        };
        let cert = write("cert.pem", &leaf.cert_pem);
        let key = write("key.pem", &leaf.key_pem);
        let ca_file = write("ca.pem", &ca.pem());
        let other_file = write("other.pem", &other.pem());
        let client_cert = write("client.pem", &client_leaf.cert_pem);
        let client_key = write("client.key", &client_leaf.key_pem);

        let rows = [
            (
                "trusted CA",
                ClientAuth::None,
                &ca_file,
                false,
                Outcome::Delivered,
            ),
            (
                "another CA",
                ClientAuth::None,
                &other_file,
                false,
                Outcome::Refused("does not chain to a trusted CA"),
            ),
            (
                "required, client certificate",
                ClientAuth::Required,
                &ca_file,
                true,
                Outcome::Delivered,
            ),
            (
                "required, no client certificate",
                ClientAuth::Required,
                &ca_file,
                false,
                Outcome::Backpressured,
            ),
        ];
        for (name, client_auth, trust, identity, want) in rows {
            let server_tls = ServerTlsConfig {
                client_auth,
                ca_files: match client_auth {
                    ClientAuth::None => Vec::new(),
                    _ => vec![ca_file.clone()],
                },
                reload_interval_secs: 0,
                ..ServerTlsConfig::from_files(cert.clone(), key.clone())
            };
            let server = GrpcTransport::new(&GrpcConfig {
                listen_tls: Some(server_tls),
                ..GrpcConfig::server("127.0.0.1:0")
            })
            .await
            .unwrap();
            let port = server.local_addr().unwrap().port();

            let mut config = GrpcConfig::client(&format!("https://localhost:{port}"));
            config.send_timeout_ms = 5_000;
            config.tls = Some(ClientTlsConfig {
                trust: TrustChoice::Bundle,
                ca_paths: vec![trust.clone()],
                client_cert_path: identity.then(|| client_cert.clone()),
                client_key_path: identity.then(|| client_key.clone()),
                ..ClientTlsConfig::default()
            });
            let client = GrpcTransport::new(&config).await.unwrap();
            let result = client.send("events", filled(8)).await;
            match want {
                Outcome::Delivered => {
                    assert!(result.is_ok(), "{name}: {result:?}");
                    assert_eq!(server.recv(10).await.unwrap().records.len(), 1, "{name}");
                }
                Outcome::Refused(text) => {
                    let SendResult::Fatal(TransportError::Config(got)) = &result else {
                        panic!("{name}: {result:?}");
                    };
                    assert!(got.contains(text), "{name}: {got}");
                }
                Outcome::Backpressured => {
                    std::assert_matches!(result, SendResult::Backpressured, "{name}: {result:?}");
                }
            }
            client.close().await.unwrap();
            server.close().await.unwrap();
        }
    }

    /// The build refuses `listen_tls` with no `listen` anywhere, and a
    /// plaintext listener off loopback in production unless
    /// `allow_insecure_transport` opts in.
    #[test]
    fn listen_tls_needs_listen_and_production_refuses_plaintext() {
        let tls = Some(crate::tls::ServerTlsConfig::from_files("/c.pem", "/k.pem"));
        let client = GrpcConfig::client("http://peer:6000");
        let plaintext = GrpcConfig::server("0.0.0.0:6000");
        let opted_in = GrpcConfig {
            allow_insecure_transport: true,
            ..GrpcConfig::server("0.0.0.0:6000")
        };
        let secured = GrpcConfig {
            listen_tls: tls.clone(),
            ..GrpcConfig::server("0.0.0.0:6000")
        };
        let orphan = GrpcConfig {
            listen_tls: tls,
            ..GrpcConfig::client("http://peer:6000")
        };

        let unencrypted = Some("receives data unencrypted");
        for (name, config, production, refused) in [
            ("client only, dev", &client, false, None),
            ("client only, production", &client, true, None),
            ("plaintext, dev", &plaintext, false, None),
            ("plaintext, production", &plaintext, true, unencrypted),
            ("plaintext opted in, production", &opted_in, true, None),
            ("TLS, production", &secured, true, None),
            (
                "listen_tls alone, dev",
                &orphan,
                false,
                Some("listen_tls needs listen"),
            ),
        ] {
            let got = config.check_listen(production).err().map(|e| e.to_string());
            match refused {
                None => assert_eq!(got, None, "{name}"),
                Some(reason) => assert!(got.is_some_and(|e| e.contains(reason)), "{name}"),
            }
        }

        for (listen, loopback) in [
            ("127.0.0.1:6101", true),
            ("127.0.0.2:6000", true),
            ("[::1]:6000", true),
            ("localhost:6000", true),
            ("LocalHost:6000", true),
            ("0.0.0.0:6000", false),
            ("[::]:6000", false),
            (":6000", false),
            ("10.0.0.5:6000", false),
            ("localhost.example:6000", false),
        ] {
            let refused = GrpcConfig::server(listen).check_listen(true).is_err();
            assert_eq!(refused, !loopback, "{listen} in production");
        }
    }

    /// A production build of a plaintext listener fails before it binds,
    /// naming the fix, and one on loopback binds.
    #[tokio::test]
    async fn a_production_plaintext_listener_fails_the_build_off_loopback() {
        let (refused, loopback) = temp_env::async_with_vars(
            [("APP_ENV", Some("production"))],
            Box::pin(async {
                (
                    GrpcTransport::new(&GrpcConfig::server("0.0.0.0:0")).await,
                    GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0")).await,
                )
            }),
        )
        .await;
        let error = refused.err().map_or_default(|e| e.to_string());
        assert!(error.contains("set listen_tls"), "{error}");
        assert!(loopback.is_ok(), "a loopback listener binds in production");
    }

    /// `send_batch_each` answers each record and keeps its headers: a clean
    /// block, a record over our limit, one over only the receiver's, and a
    /// block over the receiver's whose records fit. `send_record` does too.
    /// With gzip the receiver meets its limit only once it decompresses.
    #[tokio::test]
    async fn each_record_is_answered_and_keeps_its_headers() {
        // (case, our limit, the receiver's, payload sizes, answered FilteredDlq)
        let cases: [(&str, usize, usize, &[usize], &[usize]); 4] = [
            ("clean", 4096, 4096, &[10, 20, 30], &[]),
            ("over our limit", 1024, 4096, &[10, 2000, 30], &[1]),
            ("over the receiver's", 65_536, 1024, &[10, 2000, 30], &[1]),
            ("a block over it", 65_536, 1024, &[600, 600], &[]),
        ];
        for (joined, codec) in [
            (true, Codec::None),
            (false, Codec::None),
            (true, Codec::Gzip),
            (false, Codec::Gzip),
        ] {
            for (case, ours, theirs, sizes, refused) in cases {
                let case = format!("{case}, joined {joined}, {codec}");
                let mut config = GrpcConfig::server("127.0.0.1:0");
                config.max_message_size = theirs;
                let (server, endpoint) = receiver(config).await;
                let mut config = GrpcConfig::client(&endpoint)
                    .with_max_message_size(ours)
                    .with_compression(Compression::new(codec));
                config.coalesce.enabled = joined;
                let client = GrpcTransport::new(&config).await.unwrap();
                let sent: Vec<Record> = (0..sizes.len())
                    .map(|i| {
                        let mut record = json_record(b"{}").with_dedup_key(format!("dedup-{i}"));
                        record.payload = bytes::Bytes::from(vec![b'x'; sizes[i]]);
                        record
                    })
                    .collect();
                let answers = client.send_batch_each(&sent).await;
                assert_eq!(answers.len(), sent.len(), "{case}");
                for (i, answer) in answers.iter().enumerate() {
                    let left_out = answer.is_filtered_dlq();
                    assert!(
                        left_out || answer.is_ok(),
                        "{case}: record {i} got {answer:?}"
                    );
                    assert_eq!(left_out, refused.contains(&i), "{case}: record {i}");
                }
                if let [large] = refused {
                    let alone = client.send("events", sent[*large].payload.clone()).await;
                    assert!(alone.is_filtered_dlq(), "{case}: sent alone got {alone:?}");
                    let block = client.send_batch(&sent[*large..=*large]).await;
                    let size = batch::record_field_len(&sent[*large]);
                    let is_size = matches!(
                        &block,
                        SendResult::Reject(TransportError::MessageTooLarge { bytes, .. })
                            if *bytes == size
                    );
                    assert!(
                        if ours < theirs {
                            block.is_filtered_dlq()
                        } else {
                            is_size
                        },
                        "{case}: a block of it got {block:?}"
                    );
                }
                let alone = client.send_record(&sent[0]).await;
                assert!(alone.is_ok(), "{case}: alone got {alone:?}");

                let mut want: Vec<String> = (0..sizes.len())
                    .filter(|i| !refused.contains(i))
                    .map(|i| format!("dedup-{i}"))
                    .collect();
                want.push("dedup-0".to_string());
                let mut got = Vec::new();
                while got.len() < want.len() {
                    for record in server.recv(10).await.unwrap().records {
                        let key = record.dedup_key().expect("a dedup key").to_vec();
                        got.push(String::from_utf8(key).unwrap());
                    }
                }
                assert_eq!(got, want, "{case}");
                client.close().await.unwrap();
                server.close().await.unwrap();
            }
        }
    }

    /// A filtered record has its own answer beside a block that is sent, and is
    /// counted once. A gzip block the receiver can't hold decompressed goes one
    /// record at a time.
    #[tokio::test]
    async fn filtered_records_and_an_unpacked_block_are_answered_apart() {
        for joined in [true, false] {
            let mut config = GrpcConfig::server("127.0.0.1:0");
            config.max_message_size = 1024;
            let (server, endpoint) = receiver(config).await;
            let mut config = GrpcConfig::client(&endpoint).with_max_message_size(65_536);
            config.compression =
                crate::compression::Compression::new(crate::compression::Codec::Gzip);
            config.coalesce.enabled = joined;
            config.filters_out = vec![
                crate::transport::filter::FilterRule {
                    expression: r#"kind == "dead""#.into(),
                    action: crate::transport::filter::FilterAction::Dlq,
                },
                crate::transport::filter::FilterRule {
                    expression: r#"kind == "drop""#.into(),
                    action: crate::transport::filter::FilterAction::Drop,
                },
            ];
            let client = GrpcTransport::new(&config).await.unwrap();
            let record = |kind: &str| {
                let mut record = json_record(b"{}");
                let pad = "x".repeat(600);
                record.payload = format!(r#"{{"kind":"{kind}","pad":"{pad}"}}"#).into();
                record
            };
            let sent = ["a", "dead", "drop", "b"].map(record);
            let answers = client.send_batch_each(&sent).await;
            let dead: Vec<bool> = answers.iter().map(SendResult::is_filtered_dlq).collect();
            assert_eq!(
                dead,
                [false, true, false, false],
                "joined {joined}: {answers:?}"
            );
            for index in [0, 2, 3] {
                assert!(
                    answers[index].is_ok(),
                    "joined {joined}: {index} got {:?}",
                    answers[index]
                );
            }
            let mut got = 0;
            while got < 2 {
                got += server.recv(10).await.unwrap().records.len();
            }
            assert_eq!(got, 2, "joined {joined}: records received");
            client.close().await.unwrap();
            server.close().await.unwrap();
        }
    }

    /// Record headers, the dedup key among them, reach `recv` from a
    /// `RouteBatch` that fits the receive queue and from one held whole
    /// because it outnumbers `recv_buffer_size`.
    #[tokio::test]
    async fn route_batch_headers_reach_recv() {
        for (name, records) in [("queued", 1_usize), ("held whole", 3)] {
            let mut config = GrpcConfig::server("127.0.0.1:0");
            config.recv_buffer_size = 2;
            let (server, endpoint) = receiver(config).await;
            let client = GrpcTransport::new(&GrpcConfig::client(&endpoint))
                .await
                .unwrap();
            let sent: Vec<Record> = (0..records)
                .map(|i| {
                    let mut record = json_record(b"{}").with_dedup_key(format!("dedup-{i}"));
                    record
                        .headers
                        .push((Arc::from("tenant"), bytes::Bytes::from_static(b"acme")));
                    record
                })
                .collect();
            let result = client.send_batch(&sent).await;
            assert!(result.is_ok(), "{name}: send_batch got {result:?}");

            let got = server.recv(10).await.unwrap().records;
            assert_eq!(got.len(), records, "{name}: records received");
            for (i, record) in got.iter().enumerate() {
                assert_eq!(
                    record.dedup_key(),
                    Some(format!("dedup-{i}").as_bytes()),
                    "{name}: record {i} headers {:?}",
                    record.headers
                );
                assert!(
                    record
                        .headers
                        .iter()
                        .any(|(k, v)| &**k == "tenant" && v.as_ref() == b"acme"),
                    "{name}: record {i} lost its tenant header: {:?}",
                    record.headers
                );
            }
            client.close().await.unwrap();
            server.close().await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_record_over_the_limit_is_dead_lettered_and_one_at_it_is_sent() {
        let (server, endpoint) =
            receiver(GrpcConfig::server("127.0.0.1:0").with_max_message_size(LIMIT)).await;
        let client =
            GrpcTransport::new(&GrpcConfig::client(&endpoint).with_max_message_size(LIMIT))
                .await
                .unwrap();
        let at = payload_len_encoding_to("events", LIMIT);

        let over = client.send("events", filled(at + 1)).await;
        assert!(
            over.is_filtered_dlq(),
            "one byte over the limit: got {over:?}"
        );
        let at_limit = client.send("events", filled(at)).await;
        assert!(at_limit.is_ok(), "exactly at the limit: got {at_limit:?}");

        let got = server.recv(10).await.unwrap().records;
        assert_eq!(
            got.len(),
            1,
            "only the at-limit record reaches the receiver"
        );
        assert_eq!(got[0].payload.len(), at);

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// A push past `max_queued_bytes` is refused as busy while the queue is
    /// full, a push into an empty queue lands even over the budget, and a
    /// receive frees the room again.
    #[tokio::test]
    async fn a_push_past_the_queued_byte_budget_waits_for_a_receive() {
        let (server, endpoint) = receiver(GrpcConfig {
            max_queued_bytes: 100,
            ..GrpcConfig::server("127.0.0.1:0")
        })
        .await;
        let client = GrpcTransport::new(&GrpcConfig::client(&endpoint))
            .await
            .unwrap();

        let first = client.send("events", filled(80)).await;
        assert!(first.is_ok(), "within the budget: {first:?}");
        let refused = client.send("events", filled(80)).await;
        assert!(refused.is_backpressured(), "past the budget: {refused:?}");

        assert_eq!(server.recv(10).await.unwrap().records.len(), 1);
        let over = client.send("events", filled(150)).await;
        assert!(
            over.is_ok(),
            "an empty queue takes one over the budget: {over:?}"
        );
        let refused = client.send("events", filled(1)).await;
        assert!(refused.is_backpressured(), "{refused:?}");
        assert_eq!(server.recv(10).await.unwrap().records.len(), 1);
        let again = client.send("events", filled(80)).await;
        assert!(again.is_ok(), "drained, so room again: {again:?}");
        assert_eq!(server.recv(10).await.unwrap().records.len(), 1);

        // A batch counts its headers, going in and coming out.
        let mut record = json_record(b"x");
        record.headers = vec![(Arc::from("h"), filled(40))];
        for round in 0..2 {
            let batch = client.send_batch(&[record.clone()]).await;
            assert!(batch.is_ok(), "round {round}: {batch:?}");
            let refused = client.send_batch(&[record.clone()]).await;
            assert!(refused.is_backpressured(), "round {round}: {refused:?}");
            assert_eq!(server.recv(10).await.unwrap().records.len(), 1);
        }

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// Compressed, an over-limit record is small on the wire and the receiver
    /// refuses it while decompressing, with ResourceExhausted, which reads as
    /// busy.
    #[tokio::test]
    async fn a_compressed_record_over_the_limit_is_dead_lettered() {
        let (server, endpoint) = receiver(
            GrpcConfig::server("127.0.0.1:0")
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await;
        let client = GrpcTransport::new(
            &GrpcConfig::client(&endpoint)
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await
        .unwrap();
        let at = payload_len_encoding_to("events", LIMIT);

        let over = client.send("events", filled(4 * LIMIT)).await;
        assert!(
            over.is_filtered_dlq(),
            "compressible, over the limit: got {over:?}"
        );
        let at_limit = client.send("events", filled(at)).await;
        assert!(
            at_limit.is_ok(),
            "compressed, at the limit: got {at_limit:?}"
        );

        let got = server.recv(10).await.unwrap().records;
        assert_eq!(
            got.len(),
            1,
            "only the at-limit record reaches the receiver"
        );
        assert_eq!(got[0].payload.len(), at);

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// Bytes gzip cannot shrink (xorshift output), so compressing them grows
    /// the frame by gzip's own framing.
    fn incompressible(len: usize) -> bytes::Bytes {
        let mut state: u32 = 0x9e37_79b9;
        let bytes: Vec<u8> = (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                state.to_le_bytes()[0]
            })
            .collect();
        bytes.into()
    }

    /// An at-limit record gzip cannot shrink compresses past the limit, and
    /// is refused for its size rather than retried as an outage.
    #[tokio::test]
    async fn a_record_that_compresses_past_the_limit_is_dead_lettered() {
        let (server, endpoint) = receiver(
            GrpcConfig::server("127.0.0.1:0")
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await;
        let client = GrpcTransport::new(
            &GrpcConfig::client(&endpoint)
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await
        .unwrap();
        let at = payload_len_encoding_to("events", LIMIT);

        let grown = client.send("events", incompressible(at)).await;
        assert!(
            grown.is_filtered_dlq(),
            "compressed past the limit: got {grown:?}"
        );
        let fits = client.send("events", incompressible(LIMIT / 2)).await;
        assert!(fits.is_ok(), "compressed within the limit: got {fits:?}");

        let got = server.recv(10).await.unwrap().records;
        assert_eq!(got.len(), 1, "only the record within the limit arrives");
        assert_eq!(got[0].payload.len(), LIMIT / 2);

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// A record whose payload fits but whose framing does not is left out
    /// before the RPC. Compressed, the receiver would answer ResourceExhausted.
    #[tokio::test]
    async fn a_record_over_the_limit_by_its_framing_alone_is_left_out() {
        let (server, endpoint) = receiver(
            GrpcConfig::server("127.0.0.1:0")
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await;
        let client = GrpcTransport::new(
            &GrpcConfig::client(&endpoint)
                .with_max_message_size(LIMIT)
                .with_compression(Compression::new(Codec::Gzip)),
        )
        .await
        .unwrap();
        let record = Record {
            payload: filled(LIMIT - 2),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };

        let result = client.send_batch(&[record]).await;
        assert!(result.is_filtered_dlq(), "got {result:?}");
        assert_eq!(
            server.recv(10).await.unwrap().records,
            [] as [crate::transport::work_batch::Record; 0]
        );

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// A receiver configured below the sender refuses what the sender allows.
    #[tokio::test]
    async fn a_receiver_with_a_lower_limit_dead_letters_the_record() {
        let (server, endpoint) =
            receiver(GrpcConfig::server("127.0.0.1:0").with_max_message_size(LIMIT / 2)).await;
        let client =
            GrpcTransport::new(&GrpcConfig::client(&endpoint).with_max_message_size(LIMIT))
                .await
                .unwrap();

        let refused = client.send("events", filled(LIMIT - 100)).await;
        assert!(
            refused.is_filtered_dlq(),
            "over the receiver's limit only: got {refused:?}"
        );
        let mut block = [json_record(b"{}")];
        block[0].payload = filled(LIMIT - 100);
        let refused = client.send_batch(&block).await;
        assert!(
            matches!(&refused, SendResult::Reject(TransportError::MessageTooLarge { bytes, .. })
                if *bytes >= LIMIT - 100),
            "a block says that its size is why: got {refused:?}"
        );
        let small = client.send("events", filled(16)).await;
        assert!(small.is_ok(), "the sender carries on: got {small:?}");

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// An armed receive server holding at most `max_held_bytes`, and its URI.
    async fn armed(max_held_bytes: u64, drain_deadline: Duration) -> (GrpcTransport, String) {
        let config = GrpcConfig::server("127.0.0.1:0");
        let server = GrpcTransport::builder(&config)
            .armed(true)
            .max_held_bytes(max_held_bytes)
            .drain_deadline(drain_deadline)
            .start()
            .await
            .unwrap();
        let uri = format!("http://{}", server.local_addr().unwrap());
        (server, uri)
    }

    /// Release every token of `batch` with `status`, as the engine does.
    fn release(server: &GrpcTransport, batch: &WorkBatch<GrpcToken>, status: DeliveryStatus) {
        server
            .pending
            .as_ref()
            .unwrap()
            .release(batch.commit_tokens.iter().map(|t| t.seq), status);
    }

    /// Receive until `n` records have arrived.
    async fn recv_n(server: &GrpcTransport, n: usize) -> WorkBatch<GrpcToken> {
        let mut all = server.recv(n).await.unwrap();
        while all.records.len() < n {
            let more = server.recv(n - all.records.len()).await.unwrap();
            all.records.extend(more.records);
            all.commit_tokens.extend(more.commit_tokens);
        }
        all
    }

    #[tokio::test]
    async fn a_held_block_takes_one_contiguous_range_and_waits_for_release() {
        let (server, uri) = armed(1 << 20, DEFAULT_DRAIN_DEADLINE).await;
        let client = Arc::new(GrpcTransport::new(&GrpcConfig::client(&uri)).await.unwrap());
        let sending = tokio::spawn({
            let client = Arc::clone(&client);
            async move {
                client
                    .send_batch(&[json_record(b"{}"), json_record(b"{}"), json_record(b"{}")])
                    .await
            }
        });

        let batch = recv_n(&server, 3).await;
        let seqs: Vec<u64> = batch.commit_tokens.iter().map(|t| t.seq).collect();
        assert_eq!(seqs, vec![0, 1, 2], "one contiguous range per request");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(!sending.is_finished(), "answered before release");

        release(&server, &batch, DeliveryStatus::Delivered);
        let result = tokio::time::timeout(Duration::from_secs(2), sending)
            .await
            .expect("answered once released")
            .unwrap();
        assert!(result.is_ok(), "released Delivered: got {result:?}");
        assert_eq!(server.pending.as_ref().unwrap().snapshot().count, 0);
    }

    #[tokio::test]
    async fn the_held_byte_ceiling_answers_with_a_retry_pushback() {
        let (server, uri) = armed(1 << 10, DEFAULT_DRAIN_DEADLINE).await;
        let client = Arc::new(GrpcTransport::new(&GrpcConfig::client(&uri)).await.unwrap());
        let first = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.send("events", filled(1 << 10)).await }
        });
        let held = recv_n(&server, 1).await;

        let mut raw = proto::transport_client::TransportClient::connect(uri)
            .await
            .unwrap();
        let status = raw
            .push(push_request("events", filled(8)))
            .await
            .expect_err("past the ceiling");
        assert_eq!(status.code(), tonic::Code::ResourceExhausted, "{status:?}");
        assert_eq!(
            status
                .metadata()
                .get("grpc-retry-pushback-ms")
                .and_then(|v| v.to_str().ok()),
            Some("1000")
        );

        release(&server, &held, DeliveryStatus::Delivered);
        assert!(first.await.unwrap().is_ok());
    }

    /// The parts `batches_within` adds up are the body's own encoded length
    /// and the entries the receiver's codec counts, so every split request
    /// fits the limit it was cut to, in bytes and in records and headers. A
    /// record over the entry cap on its own is left out.
    #[test]
    fn split_batches_each_fit_the_limit() {
        for (headers, by_bytes, entries, min_batches, left) in [
            (0, true, usize::MAX, 3, 0),
            (0, false, 10, 4, 0),
            (2, false, 9, 14, 0),
            (3, false, 3, 0, 40),
        ] {
            let mut records: Vec<Record> =
                (0..40).map(|_| json_record(b"0123456789abcdef")).collect();
            for record in &mut records {
                record.headers = vec![(Arc::from("h"), bytes::Bytes::from_static(b"v")); headers];
            }
            let whole = prost::Message::encoded_len(&batch::records_to_proto(records.clone()));
            let limit = BodyLimit {
                bytes: if by_bytes { whole / 3 } else { whole },
                entries,
            };
            let case = format!("{headers} headers, {limit:?}");
            let (batches, left_out) = batches_within(records.iter().collect(), limit);
            assert_eq!(left_out, left, "{case}");
            assert!(
                batches.len() >= min_batches,
                "{case}: {} batches",
                batches.len()
            );
            let total: usize = batches.iter().map(|b| b.records.len()).sum();
            assert_eq!(
                u64::try_from(total).ok(),
                Some(40 - left),
                "{case}: none lost"
            );
            for b in &batches {
                let bytes = b.to_vec();
                assert_eq!(bytes.len(), b.encoded_len());
                assert!(bytes.len() <= limit.bytes, "{case}");
                let counted =
                    bounded::entries_of::<proto::Batch>(&bytes).expect("a framed body parses");
                assert!(counted <= limit.entries, "{case}: {counted} entries");
            }
        }
    }

    /// A payload that is little of its request is held at its own size, not its
    /// receive buffer's. A `Push` that names its format keeps it, and one whose
    /// format has no name here isn't guessed at.
    #[tokio::test]
    async fn a_small_request_leaves_its_receive_buffer() {
        let (server, uri) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let mut raw = proto::transport_client::TransportClient::connect(uri)
            .await
            .unwrap();
        let mut push = push_request("events", bytes::Bytes::from_static(&[1]));
        push.format = proto::Format::Msgpack.into();
        raw.push(push).await.unwrap();
        let mut padded = push_request("events", vec![b'['; OWN_BELOW].into());
        padded.format = proto::Format::ArrowIpc.into();
        let pad = "x".repeat(64 * 1024);
        padded.metadata.insert("pad".to_string(), pad);
        raw.push(padded).await.unwrap();
        raw.route_batch(proto::Batch {
            records: vec![proto::Record {
                payload: bytes::Bytes::from_static(b"{}"),
                headers: vec![proto::Header {
                    key: "h".to_string(),
                    value: bytes::Bytes::from_static(b"v"),
                }],
                ..proto::Record::default()
            }],
        })
        .await
        .unwrap();
        let mut got = recv_n(&server, 3).await.records;
        assert_eq!(got[0].metadata.format, PayloadFormat::MsgPack);
        assert_eq!(got[1].metadata.format, PayloadFormat::Auto);
        let header = got[2].headers.remove(0).1;
        for (bytes, len) in [
            (got.remove(0).payload, 1),
            (got.remove(0).payload, OWN_BELOW),
            (got.remove(0).payload, 2),
            (header, 1),
        ] {
            assert_eq!(bytes.len(), len);
            let owned = bytes.try_into_mut().expect("its only holder");
            assert!(
                owned.capacity() < len + 64,
                "{} bytes kept",
                owned.capacity()
            );
        }
    }

    /// A receiver that can't bind leaves the process's entry cap and the shared
    /// governor alone, and one that is gone leaves the governor.
    #[cfg(feature = "governor")]
    #[tokio::test]
    async fn only_a_running_receiver_counts_on_the_governor() {
        use crate::governor::{Hysteresis, UnifiedPressure};

        let pressure = Arc::new(UnifiedPressure::new(
            Vec::new(),
            Hysteresis::new(0.8, 0.6).unwrap(),
        ));
        let start = |listen: String| {
            let mut config = GrpcConfig::server(&listen);
            config.max_batch_records = 7;
            let pressure = Arc::clone(&pressure);
            async move {
                GrpcTransport::builder(&config)
                    .armed(true)
                    .pressure(pressure)
                    .start()
                    .await
            }
        };
        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = taken.local_addr().map(|addr| (taken, addr)).unwrap();
        assert!(start(taken.1.to_string()).await.is_err());
        assert_eq!(pressure.snapshot().sources.len(), 0);
        assert_eq!(bounded::max_entries(), bounded::DEFAULT_MAX_BATCH_RECORDS);

        for _ in 0..3 {
            let server = start("127.0.0.1:0".to_string()).await.unwrap();
            assert_eq!(pressure.snapshot().sources.len(), 1);
            assert_eq!(bounded::max_entries(), 7);
            server.close().await.unwrap();
        }
    }

    /// A batch landing after the receiver is dropped is refused, since nobody
    /// is left to take it.
    #[tokio::test]
    async fn a_dropped_receiver_takes_no_more_batches() {
        let (server, _) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let slot = Arc::clone(&server.oversize);
        drop(server);
        let status = slot.admit(VecDeque::new()).unwrap_err();
        assert_eq!(status.code(), tonic::Code::Unavailable);
    }

    /// A caller that gives up on `close` leaves the drain deadline running.
    #[tokio::test]
    async fn an_abandoned_close_still_answers_held_responses() {
        let (server, uri) = armed(1 << 20, Duration::from_millis(100)).await;
        let client = GrpcTransport::new(&GrpcConfig::client(&uri)).await.unwrap();
        let sending = tokio::spawn(async move {
            client
                .send("events", bytes::Bytes::from_static(b"{}"))
                .await
        });
        let _held = recv_n(&server, 1).await;
        let _receiving = server.receiver.as_ref().unwrap().lock().await;
        let closed = tokio::time::timeout(Duration::from_millis(20), server.close()).await;
        assert!(closed.is_err(), "it waits for the recv");
        let answer = tokio::time::timeout(Duration::from_secs(5), sending).await;
        let answer = answer.expect("answered at the drain deadline").unwrap();
        std::assert_matches!(answer, SendResult::Backpressured);
    }

    /// Settings past what tonic and tokio count are an error or clamped, and
    /// never a panic.
    #[tokio::test]
    async fn settings_past_their_limits_do_not_panic() {
        let mut config = GrpcConfig::server("127.0.0.1:0");
        config.max_requests_per_connection = usize::MAX;
        let refused = GrpcTransport::new(&config).await.err().unwrap().to_string();
        assert!(refused.contains("max_requests_per_connection"), "{refused}");

        let (_server, uri) = receiver(GrpcConfig::server("127.0.0.1:0")).await;
        let mut config = GrpcConfig::client(&uri);
        config.send_timeout_ms = 360_000_000_000_000;
        let client = GrpcTransport::new(&config).await.unwrap();
        assert!(client.send("events", filled(8)).await.is_ok());
        assert!(client.send_batch(&[json_record(b"{}")]).await.is_ok());
    }

    /// A receiver refuses a `RouteBatch` past `max_batch_records`, headers
    /// counted, before decoding it, and takes one at the cap. The cap is the
    /// process's, so this relies on nextest's process per test.
    #[tokio::test]
    async fn a_route_batch_past_max_batch_records_is_refused() {
        let mut config = GrpcConfig::server("127.0.0.1:0");
        config.max_batch_records = 4;
        let (_server, uri) = receiver(config).await;
        let mut raw = proto::transport_client::TransportClient::connect(uri)
            .await
            .unwrap();
        for (records, headers, refused) in
            [(4, 0, false), (2, 1, false), (5, 0, true), (2, 2, true)]
        {
            let batch = proto::Batch {
                records: (0..records)
                    .map(|_| proto::Record {
                        payload: bytes::Bytes::from_static(b"{}"),
                        headers: vec![proto::Header::default(); headers],
                        ..proto::Record::default()
                    })
                    .collect(),
            };
            let code = raw.route_batch(batch).await.err().map(|s| s.code());
            assert_eq!(
                code,
                refused.then_some(tonic::Code::OutOfRange),
                "{records} records x {headers} headers"
            );
        }
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn a_hold_expiry_or_a_deadline_is_a_possible_redelivery() {
        let mut expired = tonic::Status::unavailable("held");
        expired
            .metadata_mut()
            .insert(HOLD_EXPIRED, tonic::metadata::MetadataValue::from(1_u32));
        assert_eq!(redelivery_reason(&expired), Some("hold_expired"));
        assert_eq!(
            redelivery_reason(&tonic::Status::deadline_exceeded("slow")),
            Some("deadline")
        );
        assert_eq!(
            redelivery_reason(&tonic::Status::cancelled("Timeout expired")),
            Some("deadline")
        );
        assert_eq!(redelivery_reason(&tonic::Status::unavailable("down")), None);
        assert_eq!(
            redelivery_reason(&tonic::Status::resource_exhausted("full")),
            None
        );
    }

    #[test]
    fn the_sender_deadline_is_read_as_tonic_reads_it() {
        let deadline = |value: &str| {
            let mut metadata = tonic::metadata::MetadataMap::new();
            metadata.insert("grpc-timeout", value.parse().unwrap());
            sender_deadline(&metadata)
        };
        assert_eq!(deadline("2S"), Some(Duration::from_secs(2)));
        assert_eq!(deadline("1500m"), Some(Duration::from_millis(1_500)));
        assert_eq!(deadline("1H"), Some(Duration::from_secs(3_600)));
        assert_eq!(deadline("S"), None);
        assert_eq!(deadline("123456789S"), None, "at most 8 digits");
        assert_eq!(deadline("5x"), None);
        assert_eq!(sender_deadline(&tonic::metadata::MetadataMap::new()), None);
    }

    /// An outage stays backpressure at the limit. Over it, the record is
    /// refused without reaching for the network.
    #[tokio::test]
    async fn a_down_receiver_is_backpressure_and_an_over_limit_record_is_still_dead_lettered() {
        let addr = dying_endpoint(false).await;
        let client = GrpcTransport::new(
            &GrpcConfig::client(&format!("http://{addr}")).with_max_message_size(LIMIT),
        )
        .await
        .unwrap();
        let at = payload_len_encoding_to("events", LIMIT);

        let at_limit = client.send("events", filled(at)).await;
        assert!(
            at_limit.is_backpressured(),
            "at the limit, receiver down: got {at_limit:?}"
        );
        let over = client.send("events", filled(at + 1)).await;
        assert!(
            over.is_filtered_dlq(),
            "over the limit, receiver down: got {over:?}"
        );
    }
}
