// Project:   scalo
// File:      crates/scalo/src/sub/transport/http.rs
// Purpose:   HTTP/HTTPS transport (send via POST, receive via embedded server)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # HTTP Transport
//!
//! HTTP/HTTPS transport for webhook delivery and REST ingest.
//!
//! ## Send
//!
//! POSTs each run of records with the same key to `{endpoint}/{key}` as one
//! body, framed by `framing` and compressed by `compression`. `failover`
//! endpoints are tried in order after `endpoint`. Redirects are refused unless
//! `follow_redirects` is set, and no proxy is used unless `proxy` names one.
//! The guide is `docs/transport/http.md`.
//!
//! ## Receive (requires `http-server` feature)
//!
//! Starts an embedded axum HTTP server that accepts POST requests on a
//! configurable path. Each body is split into records by `framing`, and its
//! records are queued together into a bounded `tokio::sync::mpsc` channel.
//! `recv()` drains from this channel.
//!
//! ## Held responses
//!
//! Once a caller that releases every token it takes arms the server, a POST is
//! answered only when every record of its body is released: 200 when they
//! were delivered, dropped by policy or dead-lettered, 503 with `Retry-After`
//! when they were not, which senders retry with the whole body. A response
//! still held after `max_hold_ms`, or refused because `max_held_bytes` of
//! held bodies leave no room, is answered 503 too. Unarmed, or with
//! acknowledgements off, which they are unless set, the server answers 200
//! once the records are queued for `recv`.
//!
//! ## Shutdown
//!
//! A receiving service shuts down in this order: `close()`, then `recv` until
//! it returns `TransportError::Closed`, then its final flush. `close()`
//! answers new POSTs with 503, which senders retry.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::http::{HttpTransport, HttpTransportConfig};
//!
//! // Send-only
//! let config = HttpTransportConfig {
//!     endpoint: Some("http://loader:8080/ingest".into()),
//!     ..Default::default()
//! };
//! let transport = HttpTransport::new(&config).await?;
//! transport.send("events", bytes::Bytes::from_static(b"{\"msg\":\"hello\"}")).await;
//! ```

mod receive_auth;
mod send;
#[cfg(test)]
mod send_tests;
#[cfg(feature = "http-server")]
mod split;

pub use receive_auth::HttpReceiveAuth;
pub use send::{HttpAuth, HttpEndpoint};

/// The receive-only `framing`: a JSON array or NDJSON, told apart by the body.
const JSON_FRAMING: &str = "json";

/// The codecs an HTTP request body takes.
pub const HTTP_ACCEPTS: Accepts = Accepts::new(
    "transport.http.compression",
    &[Codec::None, Codec::Gzip, Codec::Zstd],
);

#[cfg(feature = "http-server")]
use super::ack::AckControl;
use super::ack::{AcknowledgementsConfig, AcknowledgingReceiver, SinkConfirmation};
use super::core::{Lifecycle, Meter};
use super::error::{TransportError, TransportResult};
#[cfg(feature = "http-server")]
use super::finalizer::DeliveryStatus;
#[cfg(feature = "http-server")]
use super::in_flight::{BytesKind, InFlight, InFlightBudget, NoRoom};
#[cfg(feature = "http-server")]
use super::pending::{Held, HoldSettings, Outcome, PendingRegistry};
#[cfg(feature = "http-server")]
use super::request_queue::{BodyDecoders, NotQueued, RequestInbox, RequestIntake, body_codec};
#[cfg(feature = "http-server")]
use super::traits::RecvBatch;
use super::traits::{CommitToken, RecvLimits, TransportBase, TransportReceiver, TransportSender};
#[cfg(feature = "http-server")]
use super::types::Message;
#[cfg(feature = "http-server")]
use super::types::PayloadFormat;
use super::types::SendResult;
use super::work_batch::WorkBatch;
use crate::compression::{Accepts, Codec, Compression};
use crate::tls_config::Removed;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

/// The spawned axum serve loop.
#[cfg(feature = "http-server")]
type ServerTask = tokio::task::JoinHandle<std::io::Result<()>>;

/// Commit token for HTTP transport.
///
/// The response is the acknowledgement, so commit is a no-op. The sequence
/// number finds the held request a record came from, and the client address
/// is for observability.
#[derive(Debug, Clone)]
pub struct HttpToken {
    /// Local sequence number (monotonically increasing per transport instance).
    pub seq: u64,

    /// Source client address (if available from the HTTP request).
    pub source_addr: Option<String>,
}

impl HttpToken {
    /// Create a new token with sequence number.
    #[must_use]
    pub fn new(seq: u64) -> Self {
        Self {
            seq,
            source_addr: None,
        }
    }

    /// Create a new token with sequence number and source address.
    #[must_use]
    pub fn with_source(seq: u64, addr: String) -> Self {
        Self {
            seq,
            source_addr: Some(addr),
        }
    }
}

impl CommitToken for HttpToken {}

impl std::fmt::Display for HttpToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.source_addr {
            Some(addr) => write!(f, "http:{}:{}", addr, self.seq),
            None => write!(f, "http:{}", self.seq),
        }
    }
}

fn default_recv_path() -> String {
    "/ingest".to_string()
}

fn default_buffer_size() -> usize {
    10_000
}

fn default_recv_timeout_ms() -> u64 {
    100
}

fn default_connect_timeout_ms() -> u64 {
    5_000
}

fn default_reload_interval_secs() -> u64 {
    30
}

fn default_send_timeout_ms() -> u64 {
    30_000
}

fn default_body_timeout_ms() -> u64 {
    30_000
}

fn default_max_body_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_header_read_timeout_ms() -> u64 {
    30_000
}

fn default_max_connections() -> usize {
    10_000
}

fn default_max_in_flight_bytes() -> usize {
    64 * 1024 * 1024
}

fn default_framing() -> crate::framing::FramingConfig {
    crate::framing::FramingConfig {
        framing_type: "single".to_string(),
        ..crate::framing::FramingConfig::default()
    }
}

fn default_max_retry_after_ms() -> u64 {
    60_000
}

fn default_max_hold_ms() -> u64 {
    u64::try_from(super::hold::HoldLadder::DEFAULT.top().as_millis()).unwrap_or(u64::MAX)
}

fn default_max_held_bytes() -> u64 {
    super::ack::DEFAULT_MAX_HELD_BYTES
}

/// Configuration for HTTP transport.
#[derive(Clone, Serialize, Deserialize)]
pub struct HttpTransportConfig {
    /// Endpoint URL for sending (e.g., "http://loader:8080/ingest"). None = send disabled.
    /// `user:password@` in it is basic auth, and is never logged.
    #[serde(default)]
    pub endpoint: Option<String>,

    /// Endpoints tried in order after `endpoint`, each with its own `auth` or
    /// the transport's. Every request starts at `endpoint`.
    #[serde(default)]
    pub failover: Vec<HttpEndpoint>,

    /// Credentials for `endpoint`, and for each `failover` endpoint without its own.
    #[serde(default)]
    pub auth: HttpAuth,

    /// Headers sent on every request. Values are secrets: never logged.
    #[serde(default)]
    pub headers: std::collections::BTreeMap<String, crate::sensitive::SensitiveString>,

    /// Headers whose values come from files, by header name, such as a token a
    /// secret store rewrites. A name is set once, here, in `headers` or by `auth`.
    #[serde(default)]
    pub header_files: std::collections::BTreeMap<String, super::HeaderFile>,

    /// How often a send reads the files behind `header_files` again, in seconds.
    /// Default 30. They are also read when an endpoint answers 401 or 403, which
    /// is the one time under `0`.
    #[serde(default = "default_reload_interval_secs")]
    pub reload_interval_secs: u64,

    /// `User-Agent` header. Unset sends none.
    #[serde(default)]
    pub user_agent: Option<String>,

    /// How records share a request body, sent and received. Default `single`,
    /// one record per request. Any [`crate::framing`] name, an app's own
    /// included, or `json`, which receives a JSON array or NDJSON and can't
    /// send. The receive side refuses a body of more than
    /// [`DEFAULT_MAX_RECORDS`](crate::framing::DecodeLimits::DEFAULT_MAX_RECORDS)
    /// records with 413, and takes one that does not frame as one record.
    #[serde(default = "default_framing")]
    pub framing: crate::framing::FramingConfig,

    /// Request body codec, sent as `Content-Encoding`: `none` (default),
    /// `gzip` or `zstd`. The receiver must decode it.
    #[serde(default)]
    pub compression: Compression,

    /// Statuses that mean the body is stored. Empty, the default, is any 2xx, or
    /// any but 202 with `stored_count`.
    #[serde(default)]
    pub success_status: Vec<u16>,

    /// The headers that make each answer say how many records it stored. Unset
    /// by default, when a success is enough. Set, a send sends its records again
    /// after any answer that doesn't confirm them all, a refusal included. Only a
    /// 413 is a `Reject`. The receive side takes `framing` `single` or `ndjson`
    /// with it. It answers with the count once a request's records are released,
    /// and an unarmed one with none.
    #[serde(default)]
    pub stored_count: Option<super::StoredCount>,

    /// `none` (default), `system` (the machine's proxy) or a proxy URL. See
    /// [`ProxyConfig`](crate::transport::ProxyConfig).
    #[serde(default)]
    pub proxy: crate::transport::ProxyConfig,

    /// Follow same-origin redirects, up to 5. Default off: a 3xx is the
    /// endpoint's fault and holds the records.
    #[serde(default)]
    pub follow_redirects: bool,

    /// Longest `Retry-After` wait taken, in ms. Default 60000. 0 ignores the header.
    #[serde(default = "default_max_retry_after_ms")]
    pub max_retry_after_ms: u64,

    /// Listen address for receiving (e.g., "0.0.0.0:8080"). None = receive disabled.
    /// Requires the `http-server` feature.
    #[serde(default)]
    pub listen: Option<String>,

    /// Path receive mode accepts POSTs on, `/ingest` unless set. A `{name}`
    /// segment captures what the caller put there (`/ingest/{tenant}`), and
    /// `{*name}` the rest of the path.
    #[serde(default = "default_recv_path")]
    pub recv_path: String,

    /// Credential every POST must carry: `none` (default), `bearer` or
    /// `signed_request`. A POST without it is answered 401. A bearer token,
    /// and a signed request's headers and timestamp, are checked before the
    /// body is read, and the signature once it is in. The credential crosses
    /// the network in clear unless `recv_tls` is set or TLS ends in front of
    /// the listener.
    #[serde(default)]
    pub recv_auth: HttpReceiveAuth,

    /// TLS for the receive listener: certificate and key, with client
    /// certificates and reload, as the `tls` section of
    /// [`HttpServerConfig`](crate::http_server::HttpServerConfig). Unset, the
    /// listener is plain HTTP.
    #[serde(default)]
    pub recv_tls: Option<Box<crate::tls_config::ServerTlsConfig>>,

    /// With `{name}` captures in `recv_path`, the capture whose value is each
    /// record's routing key. Unset, no capture is the key. Every capture is
    /// also a record header named after it.
    #[serde(default)]
    pub recv_key_param: Option<String>,

    /// Requests queued for `recv` at once, each with all its records
    /// (bounded channel capacity). Default: 10000.
    #[serde(default = "default_buffer_size")]
    pub recv_buffer_size: usize,

    /// Receive timeout in milliseconds. Default: 100.
    #[serde(default = "default_recv_timeout_ms")]
    pub recv_timeout_ms: u64,

    /// Inbound message filters (applied on recv before caller sees messages).
    #[serde(default)]
    pub filters_in: Vec<super::filter::FilterRule>,

    /// Outbound message filters (applied on send before transport dispatches).
    #[serde(default)]
    pub filters_out: Vec<super::filter::FilterRule>,

    /// Connect timeout (ms) for the send-side HTTP client. Default 5000.
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,

    /// Total request timeout (ms) per send. Default 30000. Prevents a hung
    /// send from consuming worker capacity indefinitely.
    #[serde(default = "default_send_timeout_ms")]
    pub send_timeout_ms: u64,

    /// Maximum accepted request body size in bytes (receive side). Default
    /// 16 MiB. Oversized POSTs are rejected with 413 before buffering.
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,

    /// Body bytes the receive side holds at once, read and queued for `recv`
    /// together. Default 64 MiB. A request is admitted only when its declared
    /// `Content-Length`, or `max_body_bytes` without one, fits what is left,
    /// and is answered 503 before its body is read otherwise. Must be at
    /// least `max_body_bytes`.
    #[serde(default = "default_max_in_flight_bytes")]
    pub max_in_flight_bytes: usize,

    /// Longest a request's body may take to arrive once its headers have, in
    /// ms (receive side). A slower body fails the request and frees the bytes
    /// it reserved. Default 30000. `0` sets none.
    #[serde(default = "default_body_timeout_ms")]
    pub body_timeout_ms: u64,

    /// Longest a client may take to send a request's headers, in ms (receive
    /// side), the next request's on a kept-alive connection included, and an
    /// HTTP/2 connection may have no request open. Past it the connection
    /// closes. Default 30000. `0` sets none.
    #[serde(default = "default_header_read_timeout_ms")]
    pub header_read_timeout_ms: u64,

    /// Most connections the receive side holds open at once. Default 10,000,
    /// `0` for no limit. A connection over it is closed at accept and counted
    /// in `http_server_connections_closed_total{server="transport",reason="over_limit"}`.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,

    /// Receive buffer (`SO_RCVBUF`) of each connection the receive side
    /// accepts, in bytes. `0` leaves the size to the kernel. Unset, 128 KiB
    /// with a pressure governor attached, else the kernel's. A set size caps
    /// one connection at about that much per round trip.
    #[serde(default)]
    pub tcp_recv_buffer_bytes: Option<u32>,

    /// Longest a response is held for its records' delivery, in ms, once
    /// acknowledgements hold it, after which it is answered 503. Default
    /// 25000. A sender's own timeout must be longer.
    #[serde(default = "default_max_hold_ms")]
    pub max_hold_ms: u64,

    /// Body bytes of held responses past which a request is answered 503,
    /// except while nothing is held. Default 256 MiB.
    #[serde(default = "default_max_held_bytes")]
    pub max_held_bytes: u64,

    /// Client TLS for `https://` endpoints, the [`ClientTlsConfig`] every
    /// transport reads: profile, trust, CA files, client certificate and key
    /// pins. The endpoint's host is the name checked, so `server_name` is
    /// refused.
    ///
    /// [`ClientTlsConfig`]: crate::tls::ClientTlsConfig
    #[serde(default)]
    pub tls: crate::tls::ClientTlsConfig,

    /// Removed: `tls.ca_paths`.
    #[doc(hidden)]
    #[serde(default, skip_serializing, deserialize_with = "removed_tls_ca_path")]
    pub tls_ca_path: Removed,

    /// Removed: `tls.trust`.
    #[doc(hidden)]
    #[serde(default, skip_serializing, deserialize_with = "removed_tls_trust")]
    pub tls_trust: Removed,

    /// Removed: `tls.client_cert_path`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_tls_client_cert_path"
    )]
    pub tls_client_cert_path: Removed,

    /// Removed: `tls.client_key_path`.
    #[doc(hidden)]
    #[serde(
        default,
        skip_serializing,
        deserialize_with = "removed_tls_client_key_path"
    )]
    pub tls_client_key_path: Removed,

    /// Removed: `tls.pin_sha256`.
    #[doc(hidden)]
    #[serde(default, skip_serializing, deserialize_with = "removed_tls_pin_sha256")]
    pub tls_pin_sha256: Removed,
}

crate::tls_config::removed_keys! {
    removed_tls_ca_path: "tls_ca_path" => "tls.ca_paths";
    removed_tls_trust: "tls_trust" => "tls.trust";
    removed_tls_client_cert_path: "tls_client_cert_path" => "tls.client_cert_path";
    removed_tls_client_key_path: "tls_client_key_path" => "tls.client_key_path";
    removed_tls_pin_sha256: "tls_pin_sha256" => "tls.pin_sha256";
}

impl Default for HttpTransportConfig {
    fn default() -> Self {
        Self {
            endpoint: None,
            failover: Vec::new(),
            auth: HttpAuth::None,
            headers: std::collections::BTreeMap::new(),
            user_agent: None,
            framing: default_framing(),
            compression: Compression::NONE,
            success_status: Vec::new(),
            header_files: std::collections::BTreeMap::new(),
            reload_interval_secs: default_reload_interval_secs(),
            stored_count: None,
            proxy: crate::transport::ProxyConfig::None,
            follow_redirects: false,
            max_retry_after_ms: default_max_retry_after_ms(),
            listen: None,
            recv_path: default_recv_path(),
            recv_auth: HttpReceiveAuth::None,
            recv_tls: None,
            recv_key_param: None,
            recv_buffer_size: default_buffer_size(),
            recv_timeout_ms: default_recv_timeout_ms(),
            filters_in: Vec::new(),
            filters_out: Vec::new(),
            connect_timeout_ms: default_connect_timeout_ms(),
            send_timeout_ms: default_send_timeout_ms(),
            max_body_bytes: default_max_body_bytes(),
            body_timeout_ms: default_body_timeout_ms(),
            header_read_timeout_ms: default_header_read_timeout_ms(),
            max_connections: default_max_connections(),
            tcp_recv_buffer_bytes: None,
            max_in_flight_bytes: default_max_in_flight_bytes(),
            max_hold_ms: default_max_hold_ms(),
            max_held_bytes: default_max_held_bytes(),
            tls: crate::tls::ClientTlsConfig::default(),
            tls_ca_path: Removed,
            tls_trust: Removed,
            tls_client_cert_path: Removed,
            tls_client_key_path: Removed,
            tls_pin_sha256: Removed,
        }
    }
}

/// Written out so `endpoint` shows without its user name and password.
impl std::fmt::Debug for HttpTransportConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransportConfig")
            .field("endpoint", &self.endpoint.as_deref().map(send::shown_text))
            .field("failover", &self.failover)
            .field("auth", &self.auth)
            .field("headers", &self.headers)
            .field("user_agent", &self.user_agent)
            .field("framing", &self.framing)
            .field("compression", &self.compression)
            .field("success_status", &self.success_status)
            .field("header_files", &self.header_files)
            .field("reload_interval_secs", &self.reload_interval_secs)
            .field("stored_count", &self.stored_count)
            .field("proxy", &self.proxy)
            .field("follow_redirects", &self.follow_redirects)
            .field("max_retry_after_ms", &self.max_retry_after_ms)
            .field("listen", &self.listen)
            .field("recv_path", &self.recv_path)
            .field("recv_auth", &self.recv_auth)
            .field("recv_tls", &self.recv_tls)
            .field("recv_key_param", &self.recv_key_param)
            .field("recv_buffer_size", &self.recv_buffer_size)
            .field("recv_timeout_ms", &self.recv_timeout_ms)
            .field("tcp_recv_buffer_bytes", &self.tcp_recv_buffer_bytes)
            .field("filters_in", &self.filters_in)
            .field("filters_out", &self.filters_out)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("send_timeout_ms", &self.send_timeout_ms)
            .field("max_body_bytes", &self.max_body_bytes)
            .field("body_timeout_ms", &self.body_timeout_ms)
            .field("max_in_flight_bytes", &self.max_in_flight_bytes)
            .field("max_hold_ms", &self.max_hold_ms)
            .field("max_held_bytes", &self.max_held_bytes)
            .field("tls", &self.tls)
            .finish_non_exhaustive()
    }
}

impl HttpTransportConfig {
    /// Load from the config cascade under the `transport.http` key, or the defaults
    /// when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> crate::transport::TransportResult<Self> {
        <Self as super::traits::FromCascade>::from_cascade_key("transport.http")
    }

    /// The client TLS the `tls` section names.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for half a client identity, a `server_name`,
    /// or refused profile settings.
    fn client_tls(&self) -> TransportResult<crate::tls::ClientTls> {
        let fail = |e: &dyn std::fmt::Display| TransportError::Config(format!("HTTP client {e}"));
        if self.tls.server_name.is_some() {
            return Err(fail(
                &"TLS: tls.server_name is not taken: the endpoint's host is the name checked",
            ));
        }
        self.tls.client_tls().map_err(|e| fail(&e))
    }

    /// Create a send-only config pointing at the given endpoint URL.
    #[must_use]
    pub fn sender(endpoint: &str) -> Self {
        Self {
            endpoint: Some(endpoint.to_string()),
            ..Default::default()
        }
    }

    /// Create a receive-only config listening on the given address.
    #[must_use]
    pub fn receiver(listen: &str) -> Self {
        Self {
            listen: Some(listen.to_string()),
            ..Default::default()
        }
    }
}

/// HTTP/HTTPS transport.
///
/// Supports send (POST to endpoint) and receive (embedded axum server).
/// The receive side requires the `http-server` feature for axum.
pub struct HttpTransport {
    /// The send side, `None` when no `endpoint` is set.
    sender: Option<send::Sender>,

    /// Receiver channel populated by the embedded HTTP server.
    /// Only available when `http-server` feature is enabled AND `listen` is configured.
    #[cfg(feature = "http-server")]
    receiver: Option<tokio::sync::Mutex<RequestInbox<HttpToken>>>,

    /// Address the embedded server bound, with any port-0 request resolved.
    #[cfg(feature = "http-server")]
    local_addr: Option<std::net::SocketAddr>,

    /// The body bytes read or queued, for the tests to read.
    #[cfg(all(test, feature = "http-server"))]
    in_flight: Option<InFlightBudget>,

    /// Graceful-shutdown signal for the server task. Behind a
    /// `Mutex<Option<..>>` so `close(&self)` can take and fire it.
    #[cfg(feature = "http-server")]
    shutdown_tx: parking_lot::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,

    /// Server task. `close()` awaits it and `Drop` aborts it: a dropped
    /// `JoinHandle` only detaches the task.
    #[cfg(feature = "http-server")]
    server_task: parking_lot::Mutex<Option<ServerTask>>,

    /// Closed, or a tunnel the proxy refuses: either fails readiness.
    lifecycle: Lifecycle,

    /// Receive timeout in milliseconds (used by receive side).
    #[cfg(feature = "http-server")]
    recv_timeout_ms: u64,

    /// A listener whose answers carry `stored_count`.
    #[cfg(feature = "http-server")]
    is_counted: bool,

    /// The `acknowledgements` section this transport was built with.
    acknowledgements: AcknowledgementsConfig,

    /// Responses held until their records are released, `None` when `listen`
    /// is unset.
    #[cfg(feature = "http-server")]
    pending: Option<Arc<PendingRegistry>>,

    /// Transport-level message filter engine.
    filter_engine: super::filter::TransportFilterEngine,
}

/// Builds an [`HttpTransport`] with what [`HttpTransportConfig`] does not
/// carry: acknowledgements, the pressure governor and a connect resolver.
///
/// An app that releases every token it takes, through the `BatchEngine`
/// pipeline builder or `SourceAck`, builds its receive server armed, so no
/// POST is answered before its records are delivered:
///
/// ```rust,ignore
/// let transport = HttpTransport::builder(&config)
///     .acknowledgements(app_config.acknowledgements)
///     .armed(true)
///     .resolver(Arc::new(proven_routes))
///     .start()
///     .await?;
/// ```
#[must_use = "the transport starts only when `start` is awaited"]
pub struct HttpTransportBuilder<'a> {
    config: &'a HttpTransportConfig,
    acknowledgements: AcknowledgementsConfig,
    armed: bool,
    max_hold: std::time::Duration,
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    resolver: Option<Arc<dyn super::ConnectResolver>>,
}

impl std::fmt::Debug for HttpTransportBuilder<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpTransportBuilder")
            .field("config", self.config)
            .field("acknowledgements", &self.acknowledgements)
            .field("armed", &self.armed)
            .field("max_hold", &self.max_hold)
            .field("resolver", &self.resolver.is_some())
            .finish_non_exhaustive()
    }
}

impl HttpTransportBuilder<'_> {
    /// The `acknowledgements` section. Enabled, the receive server holds each
    /// response until its records are released, once a caller arms it.
    /// Disabled, or never set, it answers 200 once they are queued.
    pub fn acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        self.acknowledgements = acknowledgements;
        self
    }

    /// Arm the receive server before it listens, so the first POST that can
    /// arrive is held until its records are released.
    ///
    /// Set it only when the caller releases every token it takes: a held POST
    /// nobody releases is answered 503 after `max_hold_ms`. Unarmed (the
    /// default), POSTs are answered once queued until a caller calls
    /// [`AckControl::arm`].
    pub fn armed(mut self, armed: bool) -> Self {
        self.armed = armed;
        self
    }

    /// The longest the receive server holds an answer, in place of
    /// `max_hold_ms`.
    pub fn max_hold(mut self, max_hold: std::time::Duration) -> Self {
        self.max_hold = max_hold;
        self
    }

    /// Answer 503 on the receive side while `pressure` holds (`governor`
    /// feature), as [`HttpTransport::with_pressure`] does.
    #[cfg(feature = "governor")]
    pub fn pressure(mut self, pressure: Arc<crate::governor::UnifiedPressure>) -> Self {
        self.pressure = Some(pressure);
        self
    }

    /// Dial each endpoint where `resolver` says, asked at every connect. The
    /// send side then keeps no idle connection, so a changed answer takes
    /// the next request, and a `proxy` other than `none` fails
    /// [`start`](Self::start). See [`ConnectResolver`](super::ConnectResolver).
    pub fn resolver(mut self, resolver: Arc<dyn super::ConnectResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    /// Bind the receive server and build the client, as configured.
    ///
    /// # Errors
    ///
    /// As [`HttpTransport::new`], and a resolver beside a proxy.
    pub async fn start(self) -> TransportResult<HttpTransport> {
        // Boxed, so an app's own start-up future stays small.
        Box::pin(HttpTransport::new_inner(self)).await
    }
}

impl HttpTransport {
    /// Create a new HTTP transport.
    ///
    /// - Set `config.endpoint` to enable sending (POST to URL).
    /// - Set `config.listen` to enable receiving (embedded HTTP server, requires `http-server` feature).
    ///
    /// # Errors
    ///
    /// Returns error if the listen address is invalid or the server fails to bind.
    pub async fn new(config: &HttpTransportConfig) -> TransportResult<Self> {
        Self::builder(config).start().await
    }

    /// A builder for the settings `config` does not carry.
    pub fn builder(config: &HttpTransportConfig) -> HttpTransportBuilder<'_> {
        HttpTransportBuilder {
            config,
            acknowledgements: AcknowledgementsConfig::new(false),
            armed: false,
            max_hold: std::time::Duration::from_millis(config.max_hold_ms),
            #[cfg(feature = "governor")]
            pressure: None,
            resolver: None,
        }
    }

    /// Why no endpoint stored the last body one answered, until a send is
    /// stored, or that a proxy refuses the tunnel to one, until that endpoint
    /// answers. [`is_healthy`](TransportBase::is_healthy) is false for a refused
    /// tunnel alone. A busy or unreachable endpoint sets none.
    #[must_use]
    pub fn link_fault(&self) -> Option<super::LinkFault> {
        self.sender.as_ref()?.link_fault()
    }

    /// Create an HTTP transport bound to a pressure governor (`governor`
    /// feature).
    ///
    /// Identical to [`new`](Self::new) except the embedded receive server
    /// consults `pressure` BEFORE enqueuing each request: while
    /// [`UnifiedPressure::should_hold`](crate::governor::UnifiedPressure::should_hold)
    /// holds, the handler returns 503 (SERVICE_UNAVAILABLE) -- the same status
    /// the existing channel-full backpressure path uses. Passing `None` is
    /// exactly equivalent to [`new`](Self::new).
    ///
    /// # Errors
    ///
    /// Same as [`new`](Self::new).
    #[cfg(feature = "governor")]
    pub async fn with_pressure(
        config: &HttpTransportConfig,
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

    async fn new_inner(options: HttpTransportBuilder<'_>) -> TransportResult<Self> {
        let config = options.config;
        #[cfg(feature = "governor")]
        let pressure = options.pressure;
        let mut client_builder = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_millis(config.connect_timeout_ms))
            .timeout(std::time::Duration::from_millis(config.send_timeout_ms));

        let sender = match config.endpoint.as_deref() {
            Some(endpoint) => {
                // A kept connection would outlive a moved answer.
                if let Some(resolver) = options.resolver {
                    super::resolver::refuse_proxy(&config.proxy, "HTTP")?;
                    client_builder = client_builder
                        .dns_resolver(super::resolver::ReqwestResolver(resolver))
                        .pool_max_idle_per_host(0);
                }
                let tls = config.client_tls()?.with_connection(endpoint);
                let settings = tls
                    .profile_settings()
                    .map_err(|e| TransportError::Config(format!("HTTP client {e}")))?;
                // Plain endpoints need no root store, which a scratch image may lack.
                let mut urls = std::iter::once(endpoint)
                    .chain(config.failover.iter().map(|failover| failover.url.as_str()));
                if urls.any(crate::tls::is_https) {
                    let tls_cfg = crate::tls::build_client_tls(&tls)
                        .map_err(|e| TransportError::Config(format!("HTTP client {e}")))?;
                    client_builder = client_builder.use_preconfigured_tls((*tls_cfg).clone());
                } else {
                    client_builder = client_builder.tls_certs_only([]);
                }
                Some(send::Sender::new(
                    config,
                    endpoint,
                    client_builder,
                    settings,
                )?)
            }
            None => None,
        };
        if sender.is_none() && !config.failover.is_empty() {
            return Err(TransportError::Config(
                "HTTP failover endpoints need an endpoint to fail over from".into(),
            ));
        }

        // Fail loud on bad filter config -- silently disabling filters
        // turns a misconfigured `drop` / `dlq` rule into a permanent pass.
        let filter_engine = super::filter::TransportFilterEngine::new(
            &config.filters_in,
            &config.filters_out,
            &crate::transport::filter::TransportFilterTierConfig::from_cascade()?,
        )?;

        #[cfg(feature = "http-server")]
        let (armed, hold) = (options.armed, options.max_hold);
        #[cfg(feature = "http-server")]
        let pending = config
            .listen
            .as_ref()
            .map(|_| hold_registry(config, options.acknowledgements, armed, hold))
            .transpose()?;

        #[cfg(feature = "http-server")]
        let recv_buffer = {
            #[cfg(feature = "governor")]
            let guarded = pressure.is_some();
            #[cfg(not(feature = "governor"))]
            let guarded = false;
            super::listener::recv_buffer(config.tcp_recv_buffer_bytes, guarded)
        };

        #[cfg(feature = "http-server")]
        let (receiver, local_addr, in_flight, shutdown_tx, server_handle) =
            if let Some(listen) = &config.listen {
                let addr: std::net::SocketAddr = listen
                    .parse()
                    .map_err(|e| TransportError::Config(format!("invalid listen address: {e}")))?;
                let in_flight = in_flight_budget(config)?;
                let capacity =
                    super::error::queue_capacity("recv_buffer_size", config.recv_buffer_size)?;
                let split = split::BodySplit::new(&config.framing)?;

                let (intake, inbox) = super::request_queue::channel(capacity, pending.clone());
                let (sd_tx, sd_rx) = tokio::sync::oneshot::channel::<()>();

                let app = build_receiver_router(
                    ReceiverState {
                        auth: config.recv_auth.compile()?,
                        count: config
                            .stored_count
                            .as_ref()
                            .map(|count| count.compile("HTTP"))
                            .transpose()?,
                        key_param: key_param(&config.recv_path, config.recv_key_param.as_deref())?,
                        intake,
                        in_flight: in_flight.clone(),
                        max_body_bytes: config.max_body_bytes,
                        split,
                        decoders: Arc::new(BodyDecoders::new()?),
                        #[cfg(feature = "governor")]
                        pressure: pressure.clone(),
                    },
                    &config.recv_path,
                    config.body_timeout_ms,
                )?;

                let (bound, handle) =
                    Box::pin(serve_receiver(config, addr, recv_buffer, app, sd_rx)).await?;

                // Held bytes near the ceiling hold the same latch the governor's
                // other sources do. Nothing is held while unarmed or disabled. A start
                // that failed adds no source.
                #[cfg(feature = "governor")]
                if let (Some(pressure), Some(pending)) = (&pressure, &pending) {
                    pressure.attach_source(Arc::new(crate::governor::AckHeldSource::new(
                        pending.held_bytes(),
                        pending.max_held_bytes(),
                    )));
                }

                (
                    Some(tokio::sync::Mutex::new(inbox)),
                    Some(bound),
                    Some(in_flight),
                    Some(sd_tx),
                    Some(handle),
                )
            } else {
                (None, None, None, None, None)
            };

        // When the governor feature is on but http-server is off there is no
        // receive server to attach the pressure governor to. Consume it so the
        // signature stays uniform without an unused-variable warning.
        #[cfg(all(feature = "governor", not(feature = "http-server")))]
        let _ = pressure;
        #[cfg(not(feature = "http-server"))]
        let _ = options.armed;
        #[cfg(all(not(test), feature = "http-server"))]
        drop(in_flight);

        #[cfg(feature = "logger")]
        tracing::info!(
            send = sender.is_some(),
            listen = ?config.listen,
            "HTTP transport opened"
        );

        let refusals = sender.as_ref().map_or_default(send::Sender::refusals);

        Ok(Self {
            sender,
            #[cfg(feature = "http-server")]
            receiver,
            #[cfg(feature = "http-server")]
            local_addr,
            #[cfg(all(test, feature = "http-server"))]
            in_flight,
            #[cfg(feature = "http-server")]
            shutdown_tx: parking_lot::Mutex::new(shutdown_tx),
            #[cfg(feature = "http-server")]
            server_task: parking_lot::Mutex::new(server_handle),
            // Not by a link fault, which only another send can end: a service
            // fed by push would get none once it isn't ready.
            lifecycle: Lifecycle::new::<Self>(move || !refusals.is_refused()),
            #[cfg(feature = "http-server")]
            recv_timeout_ms: config.recv_timeout_ms,
            #[cfg(feature = "http-server")]
            is_counted: config.listen.is_some() && config.stored_count.is_some(),
            acknowledgements: options.acknowledgements,
            #[cfg(feature = "http-server")]
            pending,
            filter_engine,
        })
    }

    /// Set the `acknowledgements` config. Unset it is off, unlike Kafka and
    /// gRPC, and the receive server answers 200 once a body is queued, armed
    /// or not.
    ///
    /// `AnyReceiver::from_config` reads it from `<key>.http.acknowledgements`,
    /// and a section present with no `enabled` key turns it on.
    ///
    /// A listener with `stored_count` keeps them on, or it would answer with no
    /// count and its senders would repeat their records for ever.
    #[must_use]
    pub fn with_acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        #[cfg(feature = "http-server")]
        if self.is_counted && !acknowledgements.enabled {
            tracing::error!("HTTP listen: stored_count needs acknowledgements, so they stay on");
            return self;
        }
        self.acknowledgements = acknowledgements;
        #[cfg(feature = "http-server")]
        if let Some(pending) = &self.pending {
            pending.set_enabled(acknowledgements.enabled);
        }
        self
    }

    /// Address the embedded receive server is listening on, or `None` when
    /// `listen` is unset. Configure `listen` with port 0 to take any free port.
    #[cfg(feature = "http-server")]
    #[must_use]
    pub fn local_addr(&self) -> Option<std::net::SocketAddr> {
        self.local_addr
    }

    /// Stop the receive server without waiting on its clients.
    ///
    /// The graceful signal has every open connection finish its in-flight
    /// request in axum's own per-connection tasks, which outlive the serve task.
    /// Aborting the serve task frees the listener at once, so a client that
    /// never completes its request cannot hold `close()` open.
    #[cfg(feature = "http-server")]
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
            Ok(Err(e)) => tracing::warn!(error = %e, "HTTP: server ended with an error"),
            Err(e) if e.is_cancelled() => {}
            Err(e) => tracing::warn!(error = %e, "HTTP: server task panicked"),
        }
    }
}

/// The registry the receive server holds responses in, refusing a hold of 0,
/// which would answer every held request 503.
#[cfg(feature = "http-server")]
fn hold_registry(
    config: &HttpTransportConfig,
    acknowledgements: AcknowledgementsConfig,
    armed: bool,
    max_hold: std::time::Duration,
) -> TransportResult<Arc<PendingRegistry>> {
    if max_hold.is_zero() {
        return Err(TransportError::Config(
            "max_hold_ms is 0, which answers every held request 503".into(),
        ));
    }
    // It would never answer with a count, so the sender would send for ever.
    if config.stored_count.is_some() && !acknowledgements.enabled {
        return Err(TransportError::Config(
            "HTTP listen: stored_count needs acknowledgements.enabled".into(),
        ));
    }
    // Another can read a record with a line break or a bracket in it as records
    // that weren't sent, and their count can still be right.
    let framing = config.framing.framing_type.as_str();
    if config.stored_count.is_some() && !matches!(framing, "single" | "ndjson") {
        return Err(TransportError::Config(format!(
            "HTTP listen: stored_count takes framing `single` or `ndjson`, not `{framing}`"
        )));
    }
    Ok(PendingRegistry::new(HoldSettings {
        enabled: acknowledgements.enabled,
        armed,
        max_held_bytes: config.max_held_bytes,
        max_hold,
        label: "http",
        #[cfg(feature = "memory")]
        guard: None,
    }))
}

/// The receive side's body-byte budget, refusing a `max_in_flight_bytes` that
/// could never admit a `max_body_bytes` request.
#[cfg(feature = "http-server")]
fn in_flight_budget(config: &HttpTransportConfig) -> TransportResult<InFlightBudget> {
    if u32::try_from(config.max_body_bytes).is_err() {
        return Err(TransportError::Config(format!(
            "max_body_bytes {} is over the {} a request can reserve",
            config.max_body_bytes,
            u32::MAX
        )));
    }
    if config.max_in_flight_bytes < config.max_body_bytes {
        return Err(TransportError::Config(format!(
            "max_in_flight_bytes {} is below max_body_bytes {}, so a request of the largest \
             accepted size could never be admitted",
            config.max_in_flight_bytes, config.max_body_bytes
        )));
    }
    InFlightBudget::new(config.max_in_flight_bytes)
}

/// Build the axum router for the receive side.
#[cfg(feature = "http-server")]
fn build_receiver_router(
    state: ReceiverState,
    recv_path: &str,
    body_timeout_ms: u64,
) -> TransportResult<axum::Router> {
    use axum::routing::post;

    // axum panics on it.
    if !recv_path.starts_with('/') {
        return Err(TransportError::Config(format!(
            "recv_path {recv_path:?} doesn't start with a /"
        )));
    }
    let max_body_bytes = state.max_body_bytes;
    let route = if recv_path.contains('{') {
        post(ingest_with_captures)
    } else {
        post(ingest_handler)
    };
    let router = axum::Router::new()
        .route(recv_path, route)
        // Reject oversized bodies with 413 before the handler buffers them.
        .layer(axum::extract::DefaultBodyLimit::max(max_body_bytes));
    // Bounds the body read alone, so a held answer can still wait max_hold_ms.
    let router = if body_timeout_ms > 0 {
        router.layer(tower_http::timeout::RequestBodyTimeoutLayer::new(
            std::time::Duration::from_millis(body_timeout_ms),
        ))
    } else {
        router
    };
    Ok(router.with_state(state))
}

/// Bind `addr` and serve `app` until `shutdown`, behind TLS when `recv_tls` is set.
#[cfg(feature = "http-server")]
async fn serve_receiver(
    config: &HttpTransportConfig,
    addr: std::net::SocketAddr,
    recv_buffer: Option<u32>,
    app: axum::Router,
    shutdown: tokio::sync::oneshot::Receiver<()>,
) -> TransportResult<(
    std::net::SocketAddr,
    tokio::task::JoinHandle<std::io::Result<()>>,
)> {
    use crate::tls::{ServerTls, ServerTlsOptions};

    let tls = match &config.recv_tls {
        Some(tls_config) => Some(
            ServerTls::load_with(
                tls_config,
                ServerTlsOptions::http().with_connection(format!("http receive {addr}")),
            )
            .await
            .map_err(|e| TransportError::Config(format!("HTTP recv_tls: {e}")))?,
        ),
        None => None,
    };
    #[cfg(feature = "logger")]
    if tls.is_none() && config.recv_auth != HttpReceiveAuth::None {
        tracing::warn!(
            %addr,
            "HTTP recv_auth is set with no recv_tls: the credential crosses the network in clear unless TLS ends in front of this listener"
        );
    }
    let listener = super::bind_tcp(addr, recv_buffer)
        .await
        .map_err(|e| TransportError::Connection(format!("failed to bind to {addr}: {e}")))?;
    let bound = listener.local_addr().map_err(|e| {
        TransportError::Connection(format!("failed to read bound address for {addr}: {e}"))
    })?;
    let limits = crate::http_server::serve::Limits {
        max_open_connections: config.max_connections,
        header_read_timeout: (config.header_read_timeout_ms > 0)
            .then(|| std::time::Duration::from_millis(config.header_read_timeout_ms)),
        http2: true,
    };
    let stopped = async move {
        shutdown.await.ok();
    };
    let handle = match tls {
        Some(tls) => {
            let max = config.max_connections;
            let listener =
                crate::http_server::TlsListener::serving(listener, tls, max, "transport").map_err(
                    |e| TransportError::Connection(format!("TLS listener on {addr}: {e}")),
                )?;
            tokio::spawn(drive_receiver(listener, app, limits, stopped))
        }
        None => tokio::spawn(drive_receiver(listener, app, limits, stopped)),
    };
    Ok((bound, handle))
}

#[cfg(feature = "http-server")]
async fn drive_receiver<L>(
    listener: L,
    app: axum::Router,
    limits: crate::http_server::serve::Limits,
    stopped: impl std::future::Future<Output = ()>,
) -> std::io::Result<()>
where
    L: axum::serve::Listener,
    L::Addr: Clone + Send + Sync + 'static,
{
    crate::http_server::serve::serve(listener, app, limits, "transport", stopped).await;
    Ok(())
}

/// The capture `recv_key_param` names, which must be a `{name}` or `{*name}`
/// segment of `path`.
#[cfg(feature = "http-server")]
fn key_param(path: &str, param: Option<&str>) -> TransportResult<Option<Arc<str>>> {
    let Some(name) = param else {
        return Ok(None);
    };
    let captured = path.split('/').any(|segment| {
        segment
            .strip_prefix('{')
            .and_then(|s| s.strip_suffix('}'))
            .is_some_and(|capture| capture.trim_start_matches('*') == name)
    });
    if captured {
        Ok(Some(Arc::from(name)))
    } else {
        Err(TransportError::Config(format!(
            "recv_key_param {name:?} is not a {{name}} capture in recv_path {path:?}"
        )))
    }
}

/// Shared state for the receive handler.
#[cfg(feature = "http-server")]
#[derive(Clone)]
struct ReceiverState {
    /// The credential each POST must carry, from `recv_auth`.
    auth: Option<Arc<receive_auth::ReceiveCheck>>,
    /// The headers of a counted answer, from `stored_count`.
    count: Option<super::stored_count::CountHeaders>,
    /// The `recv_path` capture that is each record's routing key.
    key_param: Option<Arc<str>>,
    /// Where a request's records wait for `recv`, and its answer for them.
    intake: RequestIntake<HttpToken>,
    /// Body bytes read or queued, see [`HttpTransportConfig::max_in_flight_bytes`].
    in_flight: InFlightBudget,
    max_body_bytes: usize,
    /// How a body splits into records, from `framing`.
    split: split::BodySplit,
    /// Decoding contexts for a compressed request body, kept between requests.
    decoders: Arc<BodyDecoders>,
    /// Optional pressure governor (`governor` feature). `None` by default
    /// -> the handler never consults it. When `Some`, the handler rejects with
    /// 503 while `UnifiedPressure::should_hold` holds -- pressure-driven
    /// shedding ON TOP of the channel-full and byte-budget 503s.
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
}

/// `body` decoded, held to `limit` bytes, on the blocking pool.
#[cfg(feature = "http-server")]
async fn decode_body(
    decoders: Arc<BodyDecoders>,
    codec: Codec,
    body: bytes::Bytes,
    mut in_flight: InFlight,
    limit: usize,
) -> std::io::Result<(Vec<u8>, InFlight)> {
    // The job holds the reservation, because it runs on when the client goes.
    tokio::task::spawn_blocking(move || {
        let mut decoded = decoders.decode(codec, &body, limit)?;
        drop(body);
        // The records wait in it, so it gives back the room it grew into.
        decoded.shrink_to_fit();
        in_flight.shrink_to(decoded.capacity());
        Ok((decoded, in_flight))
    })
    .await
    .map_err(std::io::Error::other)?
}

/// POST handler that accepts raw bytes and queues their records into the mpsc channel.
///
/// A `Content-Encoding` of gzip or zstd is decoded first, to at most
/// `max_body_bytes`, and the decoded bytes are what the in-flight budget
/// counts. Any other coding is a 415, answered before the body is read.
///
/// The pressure check and the byte reservation come before the body is read,
/// so a held governor or a spent budget costs no body buffer. Answers 200 once
/// the records are queued, or, held, once they are released. A full queue, a
/// held inbound gate, a spent byte budget, a full held-byte ceiling and a
/// closed receiver answer 503, which a sender retries.
#[cfg(feature = "http-server")]
async fn ingest_handler(
    axum::extract::State(state): axum::extract::State<ReceiverState>,
    axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<std::net::SocketAddr>,
    request: axum::extract::Request,
) -> axum::response::Response {
    ingest(state, addr, Captures::default(), request).await
}

/// [`ingest_handler`] for a `recv_path` with `{name}` captures, which become
/// a header each on every record and, for `recv_key_param`, its key.
#[cfg(feature = "http-server")]
async fn ingest_with_captures(
    axum::extract::State(state): axum::extract::State<ReceiverState>,
    axum::extract::ConnectInfo(addr): axum::extract::ConnectInfo<std::net::SocketAddr>,
    params: axum::extract::RawPathParams,
    request: axum::extract::Request,
) -> axum::response::Response {
    let mut captures = Captures::default();
    for (name, value) in &params {
        if state.key_param.as_deref() == Some(name) {
            captures.key = Some(Arc::from(value));
        }
        captures.headers.push((
            Arc::from(name),
            bytes::Bytes::copy_from_slice(value.as_bytes()),
        ));
    }
    ingest(state, addr, captures, request).await
}

/// What a request's path gave its records.
#[cfg(feature = "http-server")]
#[derive(Default)]
struct Captures {
    key: Option<Arc<str>>,
    headers: Vec<super::work_batch::Header>,
}

/// A refused credential: counted, logged and answered 401.
#[cfg(feature = "http-server")]
fn unauthorized(
    check: &receive_auth::ReceiveCheck,
    addr: std::net::SocketAddr,
    rejection: crate::http_server::inbound::Rejection,
) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    crate::http_server::inbound::record_rejection("http_receive", rejection, Some(addr.ip()));
    if check.challenges() {
        (
            axum::http::StatusCode::UNAUTHORIZED,
            [(axum::http::header::WWW_AUTHENTICATE, "Bearer")],
        )
            .into_response()
    } else {
        axum::http::StatusCode::UNAUTHORIZED.into_response()
    }
}

#[cfg(feature = "http-server")]
async fn ingest(
    state: ReceiverState,
    addr: std::net::SocketAddr,
    captures: Captures,
    request: axum::extract::Request,
) -> axum::response::Response {
    use axum::extract::FromRequest as _;
    use axum::response::IntoResponse as _;

    // A bearer token and a signed request's headers and timestamp, before any
    // budget is reserved or body read. A signature needs the body, so a forged
    // one costs the read below.
    if let Some(auth) = &state.auth
        && let Err(rejection) = auth.before_body(request.headers())
    {
        return unauthorized(auth, addr, rejection);
    }

    // Pressure-driven shedding (governor feature, opt-in), before any body
    // byte is read -- consistent with the channel-full 503 below (NOT 429).
    #[cfg(feature = "governor")]
    if let Some(pressure) = &state.pressure
        && pressure.should_hold()
    {
        #[cfg(feature = "metrics")]
        metrics::counter!("transport_backpressured_total", "transport" => "http", "reason" => "pressure")
            .increment(1);
        state.intake.note_refusal("pressure");
        return shed_503();
    }

    let Some(codec) = body_codec(request.headers(), &axum::http::header::CONTENT_ENCODING) else {
        return axum::http::StatusCode::UNSUPPORTED_MEDIA_TYPE.into_response();
    };

    let count = state.count.as_ref().and_then(|count| {
        let mut sent = request.headers().get_all(&count.sent).iter();
        let number = sent.next()?.to_str().ok();
        let number = number.and_then(|number| number.trim().parse::<usize>().ok());
        Some((count, number.filter(|_| sent.next().is_none())))
    });
    if let Some((count, None)) = &count {
        let answer = format!("{} is not one number of records", count.sent);
        return (axum::http::StatusCode::BAD_REQUEST, answer).into_response();
    }
    // An empty record is an empty body, which its sender can then set aside.
    let empty = || match count {
        Some((_, Some(sent))) if sent > 0 => miscounted(0, sent),
        _ => axum::http::StatusCode::BAD_REQUEST.into_response(),
    };

    let declared = request
        .headers()
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<usize>().ok());
    match declared {
        Some(0) => return empty(),
        Some(n) if n > state.max_body_bytes => {
            return axum::http::StatusCode::PAYLOAD_TOO_LARGE.into_response();
        }
        _ => {}
    }
    // A body with no Content-Length can run to max_body_bytes.
    let reserved = declared.unwrap_or(state.max_body_bytes);
    let Some(mut in_flight) = state.in_flight.try_reserve(reserved) else {
        return budget_spent();
    };

    // Extract W3C traceparent from incoming HTTP headers for distributed tracing
    #[cfg(feature = "transport-trace")]
    if let Some(tp) = request
        .headers()
        .get(super::propagation::TRACEPARENT_HEADER)
        .and_then(|v| v.to_str().ok())
        && super::propagation::is_valid_traceparent(tp)
    {
        tracing::Span::current().record("traceparent", tp);
    }

    // A signature covers the request line and body, so they outlive the request the body read takes.
    let signed = state
        .auth
        .as_ref()
        .filter(|auth| auth.needs_body())
        .map(|_| {
            (
                request.headers().clone(),
                request.method().clone(),
                request.uri().path().to_owned(),
            )
        });
    // Under the DefaultBodyLimit layer, a body over max_body_bytes is a 413.
    let body = match axum::body::Bytes::from_request(request, &()).await {
        Ok(body) => body,
        Err(rejection) => return rejection.into_response(),
    };
    if let (Some(auth), Some((headers, method, path))) = (&state.auth, &signed)
        && let Err(rejection) = auth.with_body(headers, method.as_str(), path, &body)
    {
        return unauthorized(auth, addr, rejection);
    }
    if body.is_empty() {
        return empty();
    }
    // Keep exactly the bytes read. A short body returns the rest of its reservation.
    in_flight.shrink_to(body.len());

    let body = if codec == Codec::None {
        body
    } else {
        // Decoding holds the body and up to `max_body_bytes` decoded at once.
        // A budget of under twice that decodes to what is left of it.
        let most = state
            .max_body_bytes
            .min(state.in_flight.max_bytes().saturating_sub(body.len()));
        if !in_flight.try_grow(most) {
            return budget_spent();
        }
        let decoders = Arc::clone(&state.decoders);
        let decoded = match decode_body(decoders, codec, body, in_flight, most).await {
            Ok((decoded, held)) => {
                in_flight = held;
                decoded
            }
            Err(e) => return undecoded(e.kind()),
        };
        if decoded.is_empty() {
            return empty();
        }
        bytes::Bytes::from(decoded)
    };

    let body_len = body.len();
    let sent = count.and_then(|(_, sent)| sent);
    let (parts, in_flight) = split_body(state.split.clone(), body, sent, in_flight).await;
    let records = match &parts {
        Split::Whole(_) => 1,
        Split::Each(records) => records.len(),
        Split::TooMany(_) => 0,
    };
    // Stored, they would be answered with a count the sender never takes, and sent for ever.
    if let Some((_, Some(sent))) = count
        && sent != records
        && !matches!(parts, Split::TooMany(_))
    {
        return miscounted(records, sent);
    }
    match queue(&state, in_flight, parts, body_len, addr, &captures) {
        // Only in memory, so no count goes with it.
        Ok(None) if records > 0 => axum::http::StatusCode::OK.into_response(),
        Ok(held) => {
            let mut answer = match held {
                Some(held) => held_answer(held.outcome().await),
                None => axum::http::StatusCode::OK.into_response(),
            };
            if let Some((count, _)) = count.filter(|_| answer.status().is_success()) {
                let headers = answer.headers_mut();
                headers.insert(count.stored.clone(), axum::http::HeaderValue::from(records));
            }
            answer
        }
        Err(refused) => refused,
    }
}

/// Refuse a body of `read` records that says it has `sent`, so its sender halves
/// it.
#[cfg(feature = "http-server")]
fn miscounted(read: usize, sent: usize) -> axum::response::Response {
    use axum::response::IntoResponse as _;

    tracing::debug!(sent, read, "HTTP body refused: its records don't add up");
    let answer = format!(
        "the body reads as {read} records, not the {sent} sent: send fewer per request, or use \
         the receiver's framing"
    );
    (axum::http::StatusCode::PAYLOAD_TOO_LARGE, answer).into_response()
}

/// Answer a held request from its outcome: 200 once every record was
/// delivered, dropped by policy or dead-lettered, 503 otherwise.
#[cfg(feature = "http-server")]
fn held_answer(outcome: Outcome) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    match outcome {
        Outcome::Released(
            DeliveryStatus::Delivered | DeliveryStatus::Dropped | DeliveryStatus::Rejected,
        ) => axum::http::StatusCode::OK.into_response(),
        Outcome::Released(DeliveryStatus::Errored) | Outcome::Expired | Outcome::Shutdown => {
            shed_503()
        }
    }
}

/// A body split into its records, each a slice of the body.
#[cfg(feature = "http-server")]
enum Split {
    /// One record, the whole body.
    Whole(bytes::Bytes),
    /// Each record, in order.
    Each(Vec<bytes::Bytes>),
    /// More records than the cap.
    TooMany(usize),
}

/// Bodies this size or larger are split on the blocking pool, where a depth
/// scan and parse of the whole body can't hold a runtime worker.
#[cfg(feature = "http-server")]
const SPLIT_OFF_WORKER_BYTES: usize = 64 * 1024;

/// `body` split by `split`, on the blocking pool for a large body. The work
/// holds the body's reservation, because it runs on when the client goes.
#[cfg(feature = "http-server")]
async fn split_body(
    split: split::BodySplit,
    body: bytes::Bytes,
    sent: Option<usize>,
    in_flight: InFlight,
) -> (Split, InFlight) {
    let len = body.len();
    let run = move || {
        let parts = match split.parts(&body, sent) {
            split::BodyParts::Whole => Split::Whole(body.clone()),
            split::BodyParts::Each(records) => Split::Each(
                records
                    .iter()
                    .map(|record| split::slice_of(&body, record))
                    .collect(),
            ),
            split::BodyParts::TooMany(max) => Split::TooMany(max),
        };
        (parts, in_flight)
    };
    if len < SPLIT_OFF_WORKER_BYTES {
        return run();
    }
    tokio::task::spawn_blocking(run)
        .await
        .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
}

/// Split the records of `parts` into messages and queue them together.
/// `in_flight` is the body's bytes of the budget.
///
/// `Ok(None)` is answered 200 now, and `Ok(Some(held))` once its records are
/// released. A body over the record cap is 413, naming the cap, and nothing
/// of it is queued, so its sender can retry it smaller.
#[cfg(feature = "http-server")]
fn queue(
    state: &ReceiverState,
    mut in_flight: InFlight,
    parts: Split,
    body_len: usize,
    addr: std::net::SocketAddr,
    captures: &Captures,
) -> Result<Option<Held>, axum::response::Response> {
    use axum::response::IntoResponse as _;

    let source = addr.to_string();
    let timestamp_ms = Some(crate::clock::epoch_millis());
    let message = |payload: bytes::Bytes, seq: u64| Message {
        key: captures.key.clone(),
        format: PayloadFormat::detect(&payload),
        payload,
        token: HttpToken::with_source(seq, source.clone()),
        timestamp_ms,
        headers: captures.headers.clone(),
    };
    let (count, overhead) = match &parts {
        Split::Whole(_) => (1, capture_cost(captures, 1)),
        // An empty array: nothing to queue, and its bytes go back here.
        Split::Each(records) if records.is_empty() => return Ok(None),
        Split::Each(records) => {
            // Each record's message and source address are memory the body's bytes do not count.
            let overhead = records
                .len()
                .saturating_mul(size_of::<Message<HttpToken>>() + source.len())
                .saturating_add(capture_cost(captures, records.len()));
            (records.len(), overhead)
        }
        Split::TooMany(max) => {
            let answer = format!("the body holds more than {max} records: send fewer per request");
            return Err((axum::http::StatusCode::PAYLOAD_TOO_LARGE, answer).into_response());
        }
    };
    match in_flight.grow(overhead, BytesKind::ToAllocate) {
        Ok(()) => {}
        Err(NoRoom::Now { .. }) => return Err(budget_spent()),
        Err(NoRoom::Never { .. }) => {
            let answer = "the body's records need more memory than the receiver has: \
                          send fewer per request";
            return Err((axum::http::StatusCode::PAYLOAD_TOO_LARGE, answer).into_response());
        }
    }
    let queued = state
        .intake
        .queue(count, body_len as u64, in_flight, |first| match parts {
            Split::Whole(body) => vec![message(body, first)],
            Split::Each(records) => {
                let numbered = records.into_iter().zip(first..);
                numbered.map(|(record, seq)| message(record, seq)).collect()
            }
            Split::TooMany(_) => Vec::new(),
        });
    match queued {
        Ok(held) => {
            HttpTransport::count_received(count as u64, body_len as u64);
            Ok(held)
        }
        Err(refused) => {
            match refused {
                NotQueued::Ceiling => {
                    #[cfg(feature = "metrics")]
                    metrics::counter!("transport_backpressured_total", "transport" => "http", "reason" => "ceiling")
                        .increment(1);
                }
                NotQueued::Full => HttpTransport::count_backpressured(),
                // A closed receiver is shutting down: 503 so the sender retries, not drops.
                NotQueued::Closed => HttpTransport::count_refused(),
            }
            Err(shed_503())
        }
    }
}

/// Memory `records` records hold for the path captures: a header vector each,
/// and the name and value bytes once, which every record shares.
#[cfg(feature = "http-server")]
fn capture_cost(captures: &Captures, records: usize) -> usize {
    let held_once: usize = captures
        .headers
        .iter()
        .map(|(name, value)| name.len() + value.len())
        .sum();
    let vector = captures.headers.len() * size_of::<super::work_batch::Header>();
    records.saturating_mul(vector).saturating_add(held_once)
}

/// The answer for a body that wasn't decoded: too large, a host short of
/// memory, which the sender retries, or bytes that never will decode.
#[cfg(feature = "http-server")]
fn undecoded(error: std::io::ErrorKind) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    match error {
        std::io::ErrorKind::FileTooLarge => {
            axum::http::StatusCode::PAYLOAD_TOO_LARGE.into_response()
        }
        std::io::ErrorKind::OutOfMemory => shed_503(),
        _ => axum::http::StatusCode::BAD_REQUEST.into_response(),
    }
}

/// The 503 for a spent in-flight budget, counted.
#[cfg(feature = "http-server")]
fn budget_spent() -> axum::response::Response {
    #[cfg(feature = "metrics")]
    metrics::counter!("transport_backpressured_total", "transport" => "http", "reason" => "in_flight_bytes")
        .increment(1);
    shed_503()
}

/// 503 shed response with a `Retry-After: 1` hint, so a well-behaved sender
/// backs off briefly instead of hot-retrying into a pod that is already holding.
#[cfg(feature = "http-server")]
fn shed_503() -> axum::response::Response {
    use axum::response::IntoResponse as _;
    (
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        [(axum::http::header::RETRY_AFTER, "1")],
    )
        .into_response()
}

impl TransportBase for HttpTransport {
    /// Stop sending and receiving, keeping every record already acknowledged.
    ///
    /// A POST that arrives from here on is answered 503, which a sender
    /// retries. Records already queued stay queued: call
    /// [`recv`](TransportReceiver::recv) until it returns
    /// [`TransportError::Closed`] or they are lost. Held responses are
    /// answered as their records are released, or 503 at `max_hold_ms`. Open
    /// connections finish their in-flight requests on their own, and the
    /// listener is free when this returns. Waits for a `recv` in progress (at
    /// most `recv_timeout_ms`). Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();

        #[cfg(feature = "http-server")]
        {
            if let Some(receiver) = &self.receiver {
                receiver.lock().await.close();
            }
            self.stop_server().await;
        }
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> super::DeliveryGuarantee {
        super::DeliveryGuarantee::Acknowledged
    }
}

impl HttpTransport {
    /// Send `records`, the block answering by `deadline` when there is one,
    /// and each body by `send_timeout_ms` when there is not.
    async fn send_block(
        &self,
        records: impl Iterator<Item = (&str, &bytes::Bytes)>,
        deadline: Option<tokio::time::Instant>,
    ) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let (kept, handled) = self.filter_engine.partition_outbound(
            records.map(|(destination, payload)| (destination, payload.as_ref())),
            |(_, payload)| payload,
        );
        if kept.is_empty() {
            return handled;
        }
        let Some(sender) = &self.sender else {
            return SendResult::Fatal(TransportError::Config(
                "no endpoint configured for sending".into(),
            ));
        };
        let sent = match deadline {
            None => sender.send(&kept, None).await,
            Some(deadline) => tokio::time::timeout_at(deadline, sender.send(&kept, Some(deadline)))
                .await
                .unwrap_or_else(|_elapsed| {
                    tracing::warn!(
                        records = kept.len(),
                        "HTTP send deadline elapsed; the records may have arrived and are \
                             sent again"
                    );
                    SendResult::Backpressured
                }),
        };
        if sent.is_ok() { handled } else { sent }
    }
}

impl Meter for HttpTransport {
    const TRANSPORT: &'static str = "http";
}

impl TransportSender for HttpTransport {
    /// `Remote` with `stored_count`, since a 2xx by itself can be a proxy's.
    fn confirms_delivery(&self) -> SinkConfirmation {
        if self.sender.as_ref().is_some_and(send::Sender::counts) {
            SinkConfirmation::Remote
        } else {
            SinkConfirmation::None
        }
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record an outbound `dlq` filter matches.
    fn dead_letter_reason(
        &self,
        record: &super::work_batch::Record,
    ) -> Option<super::ack::DeadLetterReason> {
        self.filter_engine
            .outbound_dead_letter(&record.payload)
            .then_some(super::ack::DeadLetterReason::OutboundFilter)
    }

    async fn send(&self, destination: &str, payload: bytes::Bytes) -> SendResult {
        self.send_block(std::iter::once((destination, &payload)), None)
            .await
    }

    /// One body per run of records with the same key, each by `send_timeout_ms`.
    async fn send_batch(&self, records: &[super::work_batch::Record]) -> SendResult {
        self.send_block(keyed(records), None).await
    }

    /// One body per run of records with the same key. Each request's timeout
    /// is its share of the time left, so failover endpoints all get a turn.
    async fn send_batch_by(
        &self,
        records: &[super::work_batch::Record],
        deadline: tokio::time::Instant,
    ) -> SendResult {
        self.send_block(keyed(records), Some(deadline)).await
    }
}

/// Each record's destination, its key or none, beside its payload.
fn keyed(records: &[super::work_batch::Record]) -> impl Iterator<Item = (&str, &bytes::Bytes)> {
    records
        .iter()
        .map(|r| (r.key.as_deref().unwrap_or(""), &r.payload))
}

impl TransportReceiver for HttpTransport {
    type Token = HttpToken;

    /// Receive up to `max` records the server has acked.
    ///
    /// After [`close`](TransportBase::close) this keeps returning the records
    /// still queued, then [`TransportError::Closed`] once none are left.
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        self.recv_limited(RecvLimits {
            max_records: max,
            max_bytes: u64::MAX,
        })
        .await
    }

    /// [`recv`](Self::recv), ending at the record that takes the payloads to
    /// `max_bytes`. Cancel-safe.
    async fn recv_limited(&self, limits: RecvLimits) -> TransportResult<WorkBatch<Self::Token>> {
        #[cfg(feature = "http-server")]
        {
            let Some(receiver) = &self.receiver else {
                if self.lifecycle.is_closed() {
                    return Err(TransportError::Closed);
                }
                return Err(TransportError::Config(
                    "no listen address configured for receiving".into(),
                ));
            };

            let wait = std::time::Duration::from_millis(self.recv_timeout_ms);
            let messages = receiver.lock().await.take(limits, wait).await?;

            // Apply inbound filters via the shared partition helper. DLQ
            // entries are returned in the RecvBatch for the caller to route.
            let batch = self.filter_engine.partition_batch(
                messages,
                |m| m.payload.as_ref(),
                |m| m.key.clone(),
                |m| m.token.clone(),
            );
            let messages = batch.messages;
            let dlq_entries = batch.dlq_entries;
            let filtered_tokens = batch.filtered_tokens;

            #[cfg(feature = "logger")]
            if !messages.is_empty() {
                tracing::debug!(messages = messages.len(), "HTTP transport: batch received");
            }

            Ok(RecvBatch {
                messages,
                dlq_entries,
                filtered_tokens,
            }
            .into())
        }

        #[cfg(not(feature = "http-server"))]
        {
            let _ = limits;
            if self.lifecycle.is_closed() {
                return Err(TransportError::Closed);
            }
            Err(TransportError::Config(
                "HTTP receive requires the 'http-server' feature".into(),
            ))
        }
    }

    async fn commit(&self, _tokens: &[Self::Token]) -> TransportResult<()> {
        // The response is the acknowledgement, so there is nothing to commit.
        Ok(())
    }

    /// The held-response controls of the receive server. `None` when
    /// `listen` is unset.
    #[cfg(feature = "http-server")]
    fn ack_control(&self) -> Option<&dyn AckControl> {
        self.pending.as_deref().map(|p| p as &dyn AckControl)
    }

    /// Answer the held requests whose last records these are: 200 for
    /// `Delivered`, `Dropped` and `Rejected`, 503 for `Errored`, which the
    /// sender retries. Tokens of requests answered at enqueue, or released
    /// already, are ignored.
    #[cfg(feature = "http-server")]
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
    /// answered: `max_hold_ms` from admission.
    #[cfg(feature = "http-server")]
    fn hold_deadline(&self, tokens: &[Self::Token]) -> Option<tokio::time::Instant> {
        self.pending
            .as_ref()?
            .deadline(tokens.iter().map(|t| t.seq))
    }
}

impl AcknowledgingReceiver for HttpTransport {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.acknowledgements
    }
}

impl Drop for HttpTransport {
    fn drop(&mut self) {
        // Abort explicitly: dropping the handle would detach the serve task.
        #[cfg(feature = "http-server")]
        if let Some(task) = self.server_task.get_mut().take() {
            task.abort();
        }
        // Nothing can release a held record once the transport is gone.
        #[cfg(feature = "http-server")]
        if let Some(pending) = &self.pending {
            pending.shutdown();
        }
    }
}

impl super::traits::FromCascade for HttpTransportConfig {}

#[cfg(test)]
pub(in crate::transport) mod tests {
    use super::*;
    #[cfg(feature = "http-server")]
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn http_token_display() {
        let token = HttpToken::new(42);
        assert_eq!(format!("{token}"), "http:42");
    }

    #[test]
    fn http_token_display_with_source() {
        let token = HttpToken::with_source(7, "192.168.1.1:54321".to_string());
        assert_eq!(format!("{token}"), "http:192.168.1.1:54321:7");
    }

    #[test]
    fn config_defaults() {
        let config = HttpTransportConfig::default();
        assert!(config.endpoint.is_none());
        assert!(config.listen.is_none());
        assert_eq!(config.recv_path, "/ingest");
        assert_eq!(config.recv_buffer_size, 10_000);
        assert_eq!(config.recv_timeout_ms, 100);
    }

    #[test]
    fn config_sender_helper() {
        let config = HttpTransportConfig::sender("http://localhost:8080/ingest");
        assert_eq!(
            config.endpoint.as_deref(),
            Some("http://localhost:8080/ingest")
        );
        assert!(config.listen.is_none());
    }

    /// Every `tls` key reaches the config through the cascade, from YAML and
    /// from the environment, which wins, and a single CA path reads as a list.
    #[cfg(feature = "config")]
    #[test]
    fn tls_keys_reach_the_config_through_the_cascade() {
        use crate::tls::{ClientTlsConfig, CryptoProfile, KeyShare, TlsException, TrustChoice};

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "transport:\n  http:\n    tcp_recv_buffer_bytes: 13\n    tls:\n      profile: cnsa2\n      trust: bundle\n      \
             exception:\n        name: public-ca\n        reason: the API has a public CA\n        \
             signatures: public_pki\n      \
             ca_paths: /etc/tls/ca.pem\n      client_cert_path: /etc/tls/client.pem\n      \
             client_key_path: /etc/tls/yaml.key\n      key_share: classical\n      \
             pin_sha256: [\"47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=\"]\n",
        )
        .unwrap();
        temp_env::with_vars(
            [
                ("HTTPTLS__TRANSPORT__HTTP__TLS__TRUST", Some("platform")),
                (
                    "HTTPTLS__TRANSPORT__HTTP__TLS__EXCEPTION__VERSIONS",
                    Some("tls12"),
                ),
                (
                    "HTTPTLS__TRANSPORT__HTTP__TLS__CLIENT_KEY_PATH",
                    Some("/etc/tls/env.key"),
                ),
            ],
            || {
                crate::config::setup(crate::config::ConfigOptions {
                    env_prefix: "HTTPTLS".to_string(),
                    config_paths: vec![dir.path().to_path_buf()],
                    search_standard_paths: false,
                    load_dotenv: false,
                    ..crate::config::ConfigOptions::default()
                })
                .unwrap();
            },
        );
        let config = HttpTransportConfig::from_cascade().unwrap();
        assert_eq!(config.tcp_recv_buffer_bytes, Some(13));
        assert_eq!(
            config.tls,
            ClientTlsConfig {
                profile: CryptoProfile::Cnsa2,
                exception: Some(
                    TlsException::new("public-ca", "the API has a public CA")
                        .signatures(["public_pki"])
                        .versions(["tls12"])
                ),
                trust: TrustChoice::Platform,
                ca_paths: vec!["/etc/tls/ca.pem".into()],
                client_cert_path: Some("/etc/tls/client.pem".into()),
                client_key_path: Some("/etc/tls/env.key".into()),
                pin_sha256: vec![
                    "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
                        .parse()
                        .unwrap()
                ],
                server_name: None,
                key_share: KeyShare::Classical,
                ..ClientTlsConfig::default()
            }
        );
    }

    /// A sink with only `http://` endpoints builds no TLS, so it starts where
    /// no root store can be read, and an `https://` endpoint, failover
    /// included, still needs one.
    #[tokio::test]
    async fn only_an_https_endpoint_builds_tls() {
        let no_roots = crate::tls::ClientTlsConfig {
            trust: crate::tls::TrustChoice::Bundle,
            ..crate::tls::ClientTlsConfig::default()
        };
        let config = |endpoint: &str, failover: &[&str]| HttpTransportConfig {
            endpoint: Some(endpoint.to_string()),
            failover: failover
                .iter()
                .map(|url| HttpEndpoint {
                    url: (*url).to_string(),
                    auth: None,
                })
                .collect(),
            tls: no_roots.clone(),
            ..HttpTransportConfig::default()
        };
        let cases = [
            (
                "plain",
                config("http://127.0.0.1:9", &["http://127.0.0.1:10"]),
                None,
            ),
            (
                "https",
                config("HTTPS://127.0.0.1:9", &[]),
                Some("no trusted root"),
            ),
            (
                "https failover",
                config("http://127.0.0.1:9", &["https://127.0.0.1:10"]),
                Some("no trusted root"),
            ),
        ];
        for (name, config, refused) in cases {
            let built = HttpTransport::new(&config).await;
            match (refused, built) {
                (None, Ok(_)) => {}
                (Some(want), Err(TransportError::Config(message))) => {
                    assert!(message.contains(want), "{name}: {message}");
                }
                (_, other) => panic!("{name}: {:?}", other.err()),
            }
        }
    }

    /// A removed TLS key fails the load, naming its replacement, where the
    /// sink would send with the key dropped.
    #[cfg(all(feature = "yaml", feature = "figment"))]
    #[test]
    fn a_removed_tls_key_fails_the_load() {
        crate::tls_config::assert_removed::<HttpTransportConfig>(&[
            (r#"{"tls_ca_path": "/ca.pem"}"#, "tls.ca_paths"),
            (r#"{"tls_trust": "bundle"}"#, "tls.trust"),
            (
                r#"{"tls_client_cert_path": "/c.pem"}"#,
                "tls.client_cert_path",
            ),
            (
                r#"{"tls_client_key_path": "/k.pem"}"#,
                "tls.client_key_path",
            ),
            (r#"{"tls_pin_sha256": ["x"]}"#, "tls.pin_sha256"),
        ]);
    }

    /// The `tls` section refuses what HTTP cannot honour, and a key the
    /// section does not have, at load.
    #[test]
    fn the_tls_section_refuses_what_http_cannot_honour() {
        let refused = [
            (
                "a server name",
                serde_json::json!({"tls": {"server_name": "other.example"}}),
                "tls.server_name is not taken",
            ),
            (
                "half an identity",
                serde_json::json!({"tls": {"client_cert_path": "c.pem"}}),
                "needs both client_cert_path and client_key_path",
            ),
            (
                "a malformed pin",
                serde_json::json!({"tls": {"pin_sha256": ["not a pin"]}}),
                "\"not a pin\" is not a SHA-256",
            ),
            (
                "the old one-file ca_path key",
                serde_json::json!({"tls": {"ca_path": "ca.pem"}}),
                "`ca_path` is removed: set ca_paths",
            ),
            (
                "the fips profile",
                serde_json::json!({"tls": {"profile": "fips"}}),
                "needs a FIPS 140-3 build",
            ),
        ];
        for (name, value, want) in refused {
            let got = serde_json::from_value::<HttpTransportConfig>(value)
                .map_err(|e| e.to_string())
                .and_then(|config| config.client_tls().map(drop).map_err(|e| e.to_string()));
            assert!(
                got.as_ref().is_err_and(|e| e.contains(want)),
                "{name}: {got:?}"
            );
        }
    }

    /// A send over HTTPS to a server that asks for a client certificate, under
    /// each trust choice, with and without the identity.
    #[tokio::test]
    async fn https_send_uses_the_trust_and_identity_configured() {
        use crate::tls::TrustChoice;
        use crate::tls::test_pki::TestCa;

        let ca = TestCa::new("http transport test CA");
        let server_leaf = ca.server("http server");
        let client_leaf = ca.client("http client");
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str, text: &str| {
            let path = dir.path().join(name);
            std::fs::write(&path, text).unwrap();
            path.to_string_lossy().into_owned()
        };
        let ca_path: std::path::PathBuf = file("ca.pem", &ca.pem()).into();
        let cert: std::path::PathBuf = file("client.pem", &client_leaf.cert_pem).into();
        let key: std::path::PathBuf = file("client.key", &client_leaf.key_pem).into();
        let addr = crate::tls::test_pki::mtls_ok_server(&ca, &server_leaf).await;
        let endpoint = format!("https://localhost:{}", addr.port());

        let cases = [
            ("bundle with the identity", TrustChoice::Bundle, true, true),
            ("native with the identity", TrustChoice::Native, true, true),
            (
                "platform with the identity",
                TrustChoice::Platform,
                true,
                true,
            ),
            (
                "bundle without the identity",
                TrustChoice::Bundle,
                false,
                false,
            ),
        ];
        for (name, trust, identity, delivered) in cases {
            let config = HttpTransportConfig {
                tls: crate::tls::ClientTlsConfig {
                    trust,
                    ca_paths: vec![ca_path.clone()],
                    client_cert_path: identity.then(|| cert.clone()),
                    client_key_path: identity.then(|| key.clone()),
                    ..crate::tls::ClientTlsConfig::default()
                },
                ..HttpTransportConfig::sender(&endpoint)
            };
            let transport = HttpTransport::new(&config).await.unwrap();
            let result = transport
                .send("ingest", bytes::Bytes::from_static(b"{}"))
                .await;
            assert_eq!(result.is_ok(), delivered, "{name}: {result:?}");
        }

        let missing = HttpTransportConfig {
            tls: crate::tls::ClientTlsConfig {
                trust: TrustChoice::Bundle,
                ca_paths: vec![dir.path().join("gone.pem")],
                ..crate::tls::ClientTlsConfig::default()
            },
            ..HttpTransportConfig::sender(&endpoint)
        };
        let error = HttpTransport::new(&missing)
            .await
            .err()
            .map(|e| e.to_string());
        assert!(
            error.as_deref().is_some_and(|e| e.contains("gone.pem")),
            "a missing CA file fails the build: {error:?}"
        );
    }

    #[test]
    fn config_receiver_helper() {
        let config = HttpTransportConfig::receiver("0.0.0.0:8080");
        assert!(config.endpoint.is_none());
        assert_eq!(config.listen.as_deref(), Some("0.0.0.0:8080"));
    }

    #[tokio::test]
    async fn send_only_transport() {
        // Send-only config (no endpoint = send disabled, but transport creates fine)
        let config = HttpTransportConfig::default();
        let transport = HttpTransport::new(&config).await.unwrap();

        assert!(transport.is_healthy());
        assert_eq!(transport.name(), "http");

        // Send without endpoint should fail
        let result = transport
            .send("test", bytes::Bytes::from_static(b"payload"))
            .await;
        assert!(result.is_fatal());

        // Commit is always ok
        transport.commit(&[]).await.unwrap();
    }

    #[tokio::test]
    async fn close_prevents_send() {
        let config = HttpTransportConfig::sender("http://localhost:19999/test");
        let transport = HttpTransport::new(&config).await.unwrap();

        transport.close().await.unwrap();
        assert!(!transport.is_healthy());

        let result = transport
            .send("test", bytes::Bytes::from_static(b"data"))
            .await;
        assert!(result.is_fatal());
    }

    /// An endpoint that is down is waited out, not treated as a dead transport.
    #[tokio::test]
    async fn a_refused_connection_is_backpressure_not_fatal() {
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|l| l.local_addr())
            .expect("bind an ephemeral port")
            .port();
        // The listener is dropped above, so the port now refuses connections.
        let transport = HttpTransport::new(&HttpTransportConfig::sender(&format!(
            "http://127.0.0.1:{port}"
        )))
        .await
        .unwrap();
        let result = transport
            .send("ingest", bytes::Bytes::from_static(b"{}"))
            .await;
        assert!(
            result.is_backpressured(),
            "a refused connection must be retried, got {result:?}"
        );
    }

    /// A record spooled while the endpoint answers 500 stays spooled through
    /// the 500s and is delivered once the endpoint recovers.
    #[cfg(feature = "tiered-sink")]
    #[tokio::test]
    async fn a_spooled_record_survives_a_server_error_and_is_delivered() {
        use crate::tiered_sink::{TieredSink, TieredSinkConfig};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicU16, Ordering};

        let status = Arc::new(AtomicU16::new(500));
        let addr = switchable_endpoint(Arc::clone(&status)).await;
        let sender = HttpTransport::new(&HttpTransportConfig::sender(&format!("http://{addr}")))
            .await
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut config = TieredSinkConfig::new(dir.path().join("q"));
        config.circuit_failure_threshold = 1;
        config.circuit_reset_timeout_ms = 20;
        config.drain_interval_ms = 5;
        let tiered = TieredSink::new(sender, config).await.unwrap();

        let record = crate::transport::Record {
            payload: bytes::Bytes::from_static(b"{\"keep\":1}"),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::RecordMeta {
                timestamp_ms: None,
                format: crate::transport::PayloadFormat::Json,
            },
        };
        tiered.send(&record).await.expect("spooled on the 500");
        assert_eq!(tiered.spool_len().await, 1, "the 500 spools the record");

        // The drainer offers it to the failing endpoint many times over.
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(
            tiered.spool_len().await,
            1,
            "a server error must not remove the spooled record"
        );

        status.store(200, Ordering::SeqCst);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while tiered.spool_len().await > 0 {
            assert!(std::time::Instant::now() < deadline, "never drained");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        tiered.shutdown().await;
    }

    /// A loopback endpoint that answers every request with whatever `status`
    /// holds at the time.
    #[cfg(feature = "tiered-sink")]
    async fn switchable_endpoint(
        status: std::sync::Arc<std::sync::atomic::AtomicU16>,
    ) -> std::net::SocketAddr {
        use std::sync::atomic::Ordering;
        send_tests::Server::start(move |_| send_tests::reply(status.load(Ordering::SeqCst), &[]))
            .await
            .addr
    }

    #[tokio::test]
    async fn close_prevents_recv() {
        let config = HttpTransportConfig::default();
        let transport = HttpTransport::new(&config).await.unwrap();

        transport.close().await.unwrap();
        let result = transport.recv(1).await;
        assert!(result.is_err());
    }

    /// Full send + receive round-trip test.
    /// Requires both `transport-http` and `http-server` features.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn send_and_receive_roundtrip() {
        // Port 0 binds a free port atomically. A probe-then-rebind races
        // parallel tests for the same port.
        let recv_config = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_path: "/ingest".to_string(),
            recv_buffer_size: 100,
            recv_timeout_ms: 1000,
            ..Default::default()
        };
        let receiver = HttpTransport::new(&recv_config).await.unwrap();
        let addr = receiver.local_addr().expect("receiver bound");

        // Give the server a moment to start
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Send a message via a separate sender transport
        let send_config =
            HttpTransportConfig::sender(&format!("http://127.0.0.1:{}/ingest", addr.port()));
        let sender = HttpTransport::new(&send_config).await.unwrap();

        let result = sender
            .send("", bytes::Bytes::from_static(b"{\"msg\":\"hello\"}"))
            .await;
        assert!(result.is_ok(), "send failed: {result:?}");

        // Receive it
        let batch = receiver.recv(10).await.unwrap();
        assert_eq!(batch.records.len(), 1);
        assert_eq!(batch.records[0].payload.as_ref(), b"{\"msg\":\"hello\"}");
        // The source address rides on the batch commit token, not the record.
        assert!(batch.commit_tokens[0].source_addr.is_some());

        // Cleanup
        sender.close().await.unwrap();
        receiver.close().await.unwrap();
    }

    /// Test that the receiver rejects empty bodies.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn receive_rejects_empty_body() {
        let recv_config = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms: 200,
            ..Default::default()
        };
        let receiver = HttpTransport::new(&recv_config).await.unwrap();
        let addr = receiver.local_addr().expect("receiver bound");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // Send empty body
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/ingest", addr.port()))
            .body(Vec::<u8>::new())
            .send()
            .await
            .unwrap();

        assert_eq!(resp.status(), reqwest::StatusCode::BAD_REQUEST);

        // recv should timeout with no messages
        let records = receiver.recv(10).await.unwrap().records;
        assert_eq!(records, [] as [crate::transport::work_batch::Record; 0]);

        receiver.close().await.unwrap();
    }

    /// Oversized bodies are rejected with 413 before the handler buffers them.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn receive_rejects_oversized_body() {
        let recv_config = HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms: 200,
            max_body_bytes: 1024, // 1 KiB cap
            ..Default::default()
        };
        let receiver = HttpTransport::new(&recv_config).await.unwrap();
        let addr = receiver.local_addr().expect("receiver bound");
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        // POST 8 KiB -- over the 1 KiB cap.
        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/ingest", addr.port()))
            .body(vec![b'x'; 8 * 1024])
            .send()
            .await
            .unwrap();

        assert_eq!(resp.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);

        // The oversized POST never reached the queue.
        let records = receiver.recv(10).await.unwrap().records;
        assert!(records.is_empty(), "oversized body must not be queued");

        receiver.close().await.unwrap();
    }

    /// A scalo sender's gzip and zstd bodies arrive decoded. Any other
    /// `Content-Encoding` is a 415, a body that decodes past `max_body_bytes`
    /// a 413 and one that does not decode a 400, and none of those queues
    /// anything.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn compressed_bodies_decode_and_refusals_queue_nothing() {
        use crate::compression::{Codec, Compression};

        enum Post {
            Scalo(Codec),
            Raw(&'static str, Vec<u8>, u16),
        }
        let receiver = HttpTransport::new(&HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms: 200,
            max_body_bytes: 1024,
            // No room for a body and `max_body_bytes` decoded beside it.
            max_in_flight_bytes: 1024,
            ..Default::default()
        })
        .await
        .unwrap();
        let addr = receiver.local_addr().expect("receiver bound");
        let bomb = Compression::new(Codec::Gzip)
            .compress(&[b'x'; 4096])
            .unwrap();
        assert!(bomb.len() < 1024, "the body itself is under the cap");
        let rows = [
            ("scalo gzip", Post::Scalo(Codec::Gzip)),
            ("scalo zstd", Post::Scalo(Codec::Zstd)),
            ("scalo none", Post::Scalo(Codec::None)),
            ("brotli", Post::Raw("br", b"{}".to_vec(), 415)),
            ("two codings", Post::Raw("gzip, zstd", b"{}".to_vec(), 415)),
            ("decodes past the cap", Post::Raw("gzip", bomb, 413)),
            ("not gzip", Post::Raw("gzip", b"{\"a\":1}".to_vec(), 400)),
        ];
        let client = reqwest::Client::new();
        for (case, post) in rows {
            match post {
                Post::Scalo(codec) => {
                    let sender = HttpTransport::new(&HttpTransportConfig {
                        compression: Compression::new(codec),
                        ..HttpTransportConfig::sender(&format!("http://{addr}"))
                    })
                    .await
                    .unwrap();
                    let payload = format!(r#"{{"case":"{case}","pad":"{}"}}"#, "a".repeat(200));
                    let sent = sender
                        .send("ingest", bytes::Bytes::from(payload.clone()))
                        .await;
                    assert!(sent.is_ok(), "{case}: {sent:?}");
                    let records = receiver.recv(10).await.unwrap().records;
                    assert_eq!(records.len(), 1, "{case}");
                    assert_eq!(records[0].payload.as_ref(), payload.as_bytes(), "{case}");
                    sender.close().await.unwrap();
                }
                Post::Raw(encoding, body, want) => {
                    let status = client
                        .post(format!("http://{addr}/ingest"))
                        .header(reqwest::header::CONTENT_ENCODING, encoding)
                        .body(body)
                        .send()
                        .await
                        .unwrap()
                        .status();
                    assert_eq!(status.as_u16(), want, "{case}");
                    let records = receiver.recv(10).await.unwrap().records;
                    assert!(records.is_empty(), "{case}: nothing queued");
                }
            }
        }
        receiver.close().await.unwrap();
    }

    /// What a POST in a split row is answered, and what `recv` then takes.
    #[cfg(feature = "http-server")]
    enum SplitWant {
        /// 200, and these records.
        Records(Vec<String>),
        /// 200, and the body as one record.
        Whole,
        /// 413 naming the cap, and nothing queued.
        Refused,
    }

    /// A split row: (case, framing, body, want).
    #[cfg(feature = "http-server")]
    type SplitRow = (&'static str, &'static str, String, SplitWant);

    /// `1` nested in `depth` arrays.
    #[cfg(feature = "http-server")]
    fn nested(depth: usize) -> String {
        format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
    }

    /// `n` ones with `between` between them.
    #[cfg(feature = "http-server")]
    fn ones(n: usize, between: &str) -> String {
        vec!["1"; n].join(between)
    }

    /// 200, and `items` as the records.
    #[cfg(feature = "http-server")]
    fn split_records(items: &[&str]) -> SplitWant {
        SplitWant::Records(items.iter().map(|i| (*i).into()).collect())
    }

    /// Rows for `json_array`, `json_concat` and `single`.
    #[cfg(feature = "http-server")]
    fn array_split_rows() -> Vec<SplitRow> {
        use crate::parse_guard::MAX_PARSE_DEPTH;
        use SplitWant::{Records, Refused, Whole};

        let cap = crate::framing::DecodeLimits::DEFAULT_MAX_RECORDS;
        let wide = r#"{"id":123456789012345678901234}"#;
        vec![
            (
                "array elements as sent",
                "json_array",
                format!(r#"[{wide}, {{"n":1.0e2}} ,"a,]"]"#),
                split_records(&[wide, r#"{"n":1.0e2}"#, r#""a,]""#]),
            ),
            (
                "an array after a UTF-8 byte-order mark",
                "json_array",
                "\u{feff}[1,2]".into(),
                split_records(&["1", "2"]),
            ),
            (
                "the deepest array that splits",
                "json_array",
                format!("[{}]", nested(MAX_PARSE_DEPTH)),
                split_records(&[&nested(MAX_PARSE_DEPTH)]),
            ),
            (
                "an array too deep to split",
                "json_array",
                format!("[{}]", nested(MAX_PARSE_DEPTH + 1)),
                Whole,
            ),
            (
                "an element that does not parse",
                "json_array",
                r#"[{"a":1},{"b":}]"#.into(),
                Whole,
            ),
            (
                "bytes after the closing bracket",
                "json_array",
                r#"[{"a":1}] and then some"#.into(),
                Whole,
            ),
            (
                "a second array after the first",
                "json_array",
                "[1][2]".into(),
                Whole,
            ),
            (
                "an object, not an array",
                "json_array",
                r#"{"a":1}"#.into(),
                Whole,
            ),
            (
                "an array cut short",
                "json_array",
                r#"[{"a":1},"#.into(),
                Whole,
            ),
            (
                "an empty array",
                "json_array",
                " [ ] ".into(),
                split_records(&[]),
            ),
            (
                "cap - 1 elements",
                "json_array",
                format!("[{}]", ones(cap - 1, ",")),
                Records(vec!["1".into(); cap - 1]),
            ),
            (
                "cap elements",
                "json_array",
                format!("[{}]", ones(cap, ",")),
                Records(vec!["1".into(); cap]),
            ),
            (
                "cap + 1 elements",
                "json_array",
                format!("[{}]", ones(cap + 1, ",")),
                Refused,
            ),
            (
                "json_concat values as sent, a number included",
                "json_concat",
                format!("{wide} [1,2] 3"),
                split_records(&[wide, "[1,2]", "3"]),
            ),
            (
                "json_concat with a bad item between values",
                "json_concat",
                r#"{"a":1} x {"b":2}"#.into(),
                Whole,
            ),
            (
                "json_concat cut short",
                "json_concat",
                r#"{"a":1} {"b":"#.into(),
                Whole,
            ),
            (
                "single keeps an array whole",
                "single",
                "[1,2]".into(),
                Whole,
            ),
        ]
    }

    /// Rows for `ndjson`, and for `json`, which takes an array or NDJSON.
    #[cfg(feature = "http-server")]
    fn line_split_rows() -> Vec<SplitRow> {
        use crate::parse_guard::MAX_PARSE_DEPTH;
        use SplitWant::{Records, Refused, Whole};

        let cap = crate::framing::DecodeLimits::DEFAULT_MAX_RECORDS;
        let wide = r#"{"id":123456789012345678901234}"#;
        let pretty = "{\n  \"a\": 1\n}";
        vec![
            (
                "ndjson lines as sent, a bad later line included",
                "ndjson",
                format!("{{\"a\":1}}\r\n\n  {wide}  \nnot json\n"),
                split_records(&[r#"{"a":1}"#, wide, "not json"]),
            ),
            (
                "a leading UTF-8 byte-order mark is dropped before the split",
                "ndjson",
                "\u{feff}{\"a\":1}\n{\"b\":2}\n".into(),
                split_records(&[r#"{"a":1}"#, r#"{"b":2}"#]),
            ),
            ("a pretty-printed object", "ndjson", pretty.into(), Whole),
            (
                "a first line that is not JSON",
                "ndjson",
                "not json\n{\"a\":1}".into(),
                Whole,
            ),
            (
                "a first line too deep to parse",
                "ndjson",
                format!("{}\n1", nested(MAX_PARSE_DEPTH + 1)),
                Whole,
            ),
            ("one line", "ndjson", "{\"a\":1}\n".into(), Whole),
            (
                "cap lines",
                "ndjson",
                ones(cap, "\n"),
                Records(vec!["1".into(); cap]),
            ),
            ("cap + 1 lines", "ndjson", ones(cap + 1, "\n"), Refused),
            (
                "json: an array",
                "json",
                format!(" [{wide},{{\"a\":2}}]"),
                split_records(&[wide, r#"{"a":2}"#]),
            ),
            (
                "json: ndjson",
                "json",
                format!("{wide}\n{{\"a\":2}}\n"),
                split_records(&[wide, r#"{"a":2}"#]),
            ),
            (
                "json: ndjson of arrays",
                "json",
                "[1]\n[2,3]".into(),
                split_records(&["[1]", "[2,3]"]),
            ),
            (
                "json: an element that does not parse",
                "json",
                r#"[{"a":1},{"b":}]"#.into(),
                Whole,
            ),
            (
                "json: a pretty-printed object",
                "json",
                pretty.into(),
                Whole,
            ),
            (
                "json: cap + 1 elements",
                "json",
                format!("[{}]", ones(cap + 1, ",")),
                Refused,
            ),
        ]
    }

    /// A body splits by `framing` into records holding its own bytes. An array
    /// too deep to split, holding an element that does not parse, or with bytes
    /// after its `]` stays one record, as does NDJSON whose first line is not a
    /// JSON value. `json` takes either shape on one path. A body of more than
    /// 100000 records is refused whole with 413 naming the cap. The in-flight
    /// budget is whole again once `recv` has taken every record.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_body_splits_by_framing_and_one_over_the_cap_is_refused_whole() {
        let cap = crate::framing::DecodeLimits::DEFAULT_MAX_RECORDS.to_string();
        for (case, framing, body, want) in array_split_rows().into_iter().chain(line_split_rows()) {
            let (status, answer, got, budget_whole) = post_split(framing, &body).await;
            let (want_status, want): (u16, Vec<&[u8]>) = match &want {
                SplitWant::Records(records) => {
                    (200, records.iter().map(String::as_bytes).collect())
                }
                SplitWant::Whole => (200, vec![body.as_bytes()]),
                SplitWant::Refused => {
                    assert!(answer.contains(&cap), "{case}: {answer:?}");
                    (413, Vec::new())
                }
            };
            assert_eq!(status, want_status, "{case}: {answer:?}");
            assert!(
                got.iter().map(AsRef::as_ref).eq(want.iter().copied()),
                "{case}: {} records, want {}, first different at {:?}",
                got.len(),
                want.len(),
                got.iter().zip(&want).position(|(g, w)| g.as_ref() != *w),
            );
            assert!(budget_whole, "{case}: in-flight bytes not returned");
        }
    }

    /// POST `body` to a receiver splitting by `framing`. Returns the answer's
    /// status and text, every record `recv` then takes, over several calls so
    /// a request is taken across them, and whether the in-flight budget is
    /// whole again.
    #[cfg(feature = "http-server")]
    async fn post_split(framing: &str, body: &str) -> (u16, String, Vec<bytes::Bytes>, bool) {
        let config = HttpTransportConfig {
            framing: crate::framing::FramingConfig {
                framing_type: framing.into(),
                ..crate::framing::FramingConfig::default()
            },
            ..receiver_config(50)
        };
        let receiver = HttpTransport::new(&config).await.unwrap();
        let addr = receiver.local_addr().expect("receiver bound");
        let response = reqwest::Client::new()
            .post(format!("http://{addr}/ingest"))
            .body(body.to_owned())
            .send()
            .await
            .unwrap();
        let status = response.status().as_u16();
        let answer = response.text().await.unwrap();
        let mut got = Vec::new();
        loop {
            let batch = receiver.recv(40_000).await.unwrap();
            if batch.records.is_empty() {
                break;
            }
            got.extend(batch.records.into_iter().map(|r| r.payload));
        }
        let in_flight = receiver.in_flight.as_ref().expect("receiving");
        let budget_whole = in_flight.available() == config.max_in_flight_bytes;
        receiver.close().await.unwrap();
        (status, answer, got, budget_whole)
    }

    /// The shared secret of the signed-request tests, 16 bytes or more.
    #[cfg(feature = "http-server")]
    const SIGNING_SECRET: &str = "shared-secret-0123456789";

    /// What a sender puts in `X-Signature`: the tag over
    /// `<timestamp>.POST <path>.<body>`, in hex.
    #[cfg(feature = "http-server")]
    fn sign_request(timestamp: &str, path: &str, body: &[u8]) -> String {
        use aws_lc_rs::hmac;

        let key = hmac::Key::new(hmac::HMAC_SHA256, SIGNING_SECRET.as_bytes());
        let mut context = hmac::Context::with_key(&key);
        context.update(format!("{timestamp}.POST {path}.").as_bytes());
        context.update(body);
        crate::hex::encode(context.sign().as_ref())
    }

    /// A receiver with `recv_auth` set, answering at enqueue.
    #[cfg(feature = "http-server")]
    async fn guarded_receiver(recv_auth: HttpReceiveAuth) -> HttpTransport {
        HttpTransport::new(&HttpTransportConfig {
            recv_auth,
            ..receiver_config(50)
        })
        .await
        .expect("receiver")
    }

    /// Every record `recv` takes, over several calls.
    #[cfg(feature = "http-server")]
    async fn drain(receiver: &HttpTransport) -> Vec<crate::transport::work_batch::Record> {
        let mut got = Vec::new();
        loop {
            let batch = receiver.recv(100).await.unwrap();
            if batch.records.is_empty() {
                return got;
            }
            got.extend(batch.records);
        }
    }

    /// A bearer receiver answers 401 to a missing, malformed, wrong or
    /// wrong-length token before it reads the body, queues nothing for them,
    /// and takes the right one.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn bearer_recv_auth_admits_only_a_listed_token() {
        let receiver = guarded_receiver(HttpReceiveAuth::Bearer {
            tokens: vec!["alpha-token-0123456".into(), "beta-token-01234567".into()],
        })
        .await;
        let addr = receiver.local_addr().expect("receiver bound");
        let client = reqwest::Client::new();

        let not_text = reqwest::header::HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap();
        let value = |text: &str| Some(reqwest::header::HeaderValue::from_str(text).unwrap());
        let cases: Vec<(&str, Option<reqwest::header::HeaderValue>, u16)> = vec![
            ("no header", None, 401),
            ("header not text", Some(not_text), 401),
            ("wrong token", value("Bearer gamma-token-01234"), 401),
            (
                "longer token",
                value("Bearer alpha-token-0123456-extra"),
                401,
            ),
            ("shorter token", value("Bearer alpha"), 401),
            ("wrong scheme", value("Basic alpha-token-0123456"), 401),
            ("no token", value("Bearer "), 401),
            ("first token", value("Bearer alpha-token-0123456"), 200),
            ("second token", value("bearer beta-token-01234567"), 200),
        ];
        for (name, header, want) in cases {
            let mut request = client.post(format!("http://{addr}/ingest")).body("{}");
            if let Some(header) = header {
                request = request.header("Authorization", header);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status().as_u16(), want, "{name}");
            if want == 401 {
                assert!(
                    response.headers().contains_key("www-authenticate"),
                    "{name}: a 401 names the scheme"
                );
            }
        }
        assert_eq!(
            drain(&receiver).await.len(),
            2,
            "only the two admitted POSTs queue"
        );
        let in_flight = receiver.in_flight.as_ref().expect("receiving");
        assert_eq!(
            in_flight.available(),
            receiver_config(0).max_in_flight_bytes
        );
        receiver.close().await.unwrap();
    }

    /// A signed-request receiver verifies the signature over the body as it
    /// travelled, then the timestamp window.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn signed_recv_auth_checks_signature_then_timestamp() {
        type Case<'a> = (&'a str, Option<String>, Option<String>, &'a [u8], u16);

        let receiver = guarded_receiver(HttpReceiveAuth::SignedRequest {
            secret: SIGNING_SECRET.into(),
            signature_header: "X-Signature".into(),
            timestamp_header: "X-Timestamp".into(),
            tolerance_secs: 300,
        })
        .await;
        let addr = receiver.local_addr().expect("receiver bound");
        let client = reqwest::Client::new();
        let sign = |timestamp: &str, body: &[u8]| sign_request(timestamp, "/ingest", body);
        let now = crate::clock::epoch_millis() / 1000;
        let fresh = now.to_string();
        let stale = (now - 3600).to_string();
        let body = br#"{"event":1}"#.as_slice();

        let cases: Vec<Case<'_>> = vec![
            (
                "signed",
                Some(sign(&fresh, body)),
                Some(fresh.clone()),
                body,
                200,
            ),
            (
                "prefixed",
                Some(format!("sha256={}", sign(&fresh, body))),
                Some(fresh.clone()),
                body,
                200,
            ),
            ("unsigned", None, Some(fresh.clone()), body, 401),
            ("no timestamp", Some(sign(&fresh, body)), None, body, 401),
            (
                "body changed",
                Some(sign(&fresh, body)),
                Some(fresh.clone()),
                b"{}",
                401,
            ),
            (
                "wrong signature",
                Some("00".into()),
                Some(fresh.clone()),
                body,
                401,
            ),
            (
                "stale",
                Some(sign(&stale, body)),
                Some(stale.clone()),
                body,
                401,
            ),
        ];
        for (name, signature, timestamp, payload, want) in cases {
            let mut request = client
                .post(format!("http://{addr}/ingest"))
                .body(payload.to_vec());
            if let Some(signature) = signature {
                request = request.header("X-Signature", signature);
            }
            if let Some(timestamp) = timestamp {
                request = request.header("X-Timestamp", timestamp);
            }
            let response = request.send().await.unwrap();
            assert_eq!(response.status().as_u16(), want, "{name}");
            assert!(
                !response.headers().contains_key("www-authenticate"),
                "{name}: a signing caller is not offered a bearer challenge"
            );
        }
        assert_eq!(
            drain(&receiver).await.len(),
            2,
            "only the two signed POSTs queue"
        );
        receiver.close().await.unwrap();
    }

    /// `{name}` captures reach each record as a header, one of them as its
    /// routing key, and a path that does not match the route is 404.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn path_captures_become_headers_and_the_key() {
        type Seen<'a> = (Option<&'a str>, Vec<(&'a str, &'a [u8])>);
        let receiver = HttpTransport::new(&HttpTransportConfig {
            recv_path: "/ingest/{tenant}/{*rest}".into(),
            recv_key_param: Some("tenant".into()),
            framing: crate::framing::FramingConfig {
                framing_type: "ndjson".into(),
                ..crate::framing::FramingConfig::default()
            },
            ..receiver_config(50)
        })
        .await
        .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let client = reqwest::Client::new();

        let post = |path: &str| {
            client
                .post(format!("http://{addr}{path}"))
                .body("{\"a\":1}\n{\"a\":2}")
                .send()
        };
        let status =
            |response: reqwest::Result<reqwest::Response>| response.unwrap().status().as_u16();
        assert_eq!(status(post("/ingest/acme/eu/west").await), 200);
        assert_eq!(status(post("/ingest/a%20b/x").await), 200);
        assert_eq!(status(post("/ingest").await), 404);
        assert_eq!(status(post("/other/acme/x").await), 404);

        let records = drain(&receiver).await;
        let seen: Vec<Seen<'_>> = records
            .iter()
            .map(|r| {
                (
                    r.key.as_deref(),
                    r.headers.iter().map(|(n, v)| (&**n, v.as_ref())).collect(),
                )
            })
            .collect();
        let acme: Seen<'_> = (
            Some("acme"),
            vec![("tenant", &b"acme"[..]), ("rest", &b"eu/west"[..])],
        );
        let spaced: Seen<'_> = (
            Some("a b"),
            vec![("tenant", &b"a b"[..]), ("rest", &b"x"[..])],
        );
        assert_eq!(seen, [acme.clone(), acme, spaced.clone(), spaced]);
        receiver.close().await.unwrap();
    }

    /// A signature covers the path, so a request signed for one tenant's path
    /// and sent to another's is refused, and the right path routes by its key.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_signature_binds_the_path_that_picks_the_route() {
        let receiver = HttpTransport::new(&HttpTransportConfig {
            recv_path: "/ingest/{tenant}".into(),
            recv_key_param: Some("tenant".into()),
            recv_auth: HttpReceiveAuth::SignedRequest {
                secret: SIGNING_SECRET.into(),
                signature_header: "X-Signature".into(),
                timestamp_header: "X-Timestamp".into(),
                tolerance_secs: 300,
            },
            ..receiver_config(50)
        })
        .await
        .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let client = reqwest::Client::new();
        let now = (crate::clock::epoch_millis() / 1000).to_string();
        let body = br#"{"event":1}"#.as_slice();

        let cases = [
            ("signed for a, sent to a", "/ingest/a", "/ingest/a", 200),
            ("signed for a, sent to b", "/ingest/a", "/ingest/b", 401),
            ("signed for b, sent to a", "/ingest/b", "/ingest/a", 401),
            ("query is not signed", "/ingest/a", "/ingest/a?x=1", 200),
            (
                "encoded path is signed as received",
                "/ingest/a%20b",
                "/ingest/a%20b",
                200,
            ),
            (
                "decoded form is another path",
                "/ingest/a b",
                "/ingest/a%20b",
                401,
            ),
        ];
        for (name, signed_for, sent_to, want) in cases {
            let response = client
                .post(format!("http://{addr}{sent_to}"))
                .header("X-Signature", sign_request(&now, signed_for, body))
                .header("X-Timestamp", &now)
                .body(body.to_vec())
                .send()
                .await
                .unwrap();
            assert_eq!(response.status().as_u16(), want, "{name}");
        }
        let keys: Vec<Option<String>> = drain(&receiver)
            .await
            .iter()
            .map(|r| r.key.as_deref().map(str::to_owned))
            .collect();
        assert_eq!(
            keys,
            [Some("a".into()), Some("a".into()), Some("a b".into())]
        );
        receiver.close().await.unwrap();
    }

    /// A compressed body decodes to `max_body_bytes` and no further, however much
    /// room the budget has, and a builder's `max_hold` of 0 is refused.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_body_decodes_to_max_body_bytes_and_no_further() {
        use crate::compression::{Codec, Compression};

        let config = HttpTransportConfig {
            max_body_bytes: 1024,
            max_in_flight_bytes: 1024 * 1024,
            ..receiver_config(100)
        };
        let receiver = HttpTransport::new(&config).await.unwrap();
        let url = format!("http://{}/ingest", receiver.local_addr().unwrap());
        for (len, want) in [(1024, 200), (1025, 413)] {
            let body = Compression::new(Codec::Gzip)
                .compress(&vec![b'x'; len])
                .unwrap();
            let answer = reqwest::Client::new()
                .post(&url)
                .header(reqwest::header::CONTENT_ENCODING, "gzip")
                .body(body)
                .send()
                .await
                .unwrap();
            assert_eq!(answer.status(), want, "{len}");
        }
        assert_eq!(receiver.recv(10).await.unwrap().records.len(), 1);

        let no_hold = HttpTransport::builder(&config).max_hold(std::time::Duration::ZERO);
        assert!(no_hold.start().await.is_err());
    }

    /// Only bytes that can't decode are the sender's fault, so a host short of
    /// memory gets a status the sender retries.
    #[cfg(feature = "http-server")]
    #[test]
    fn a_body_that_is_not_decoded_is_answered_by_its_cause() {
        use std::io::ErrorKind;
        for (error, status) in [
            (ErrorKind::FileTooLarge, 413),
            (ErrorKind::OutOfMemory, 503),
            (ErrorKind::InvalidData, 400),
            (ErrorKind::UnexpectedEof, 400),
        ] {
            assert_eq!(undecoded(error).status().as_u16(), status, "{error:?}");
        }
    }

    /// The charge for the path captures is one header vector a record plus the
    /// name and value bytes once, and none without captures.
    #[cfg(feature = "http-server")]
    #[test]
    fn capture_cost_charges_the_shared_bytes_once() {
        let header = size_of::<super::super::work_batch::Header>();
        let captures = Captures {
            key: None,
            headers: vec![
                (Arc::from("tenant"), bytes::Bytes::from_static(b"acme")),
                (Arc::from("rest"), bytes::Bytes::from_static(b"eu")),
            ],
        };
        let once = "tenant".len() + "acme".len() + "rest".len() + "eu".len();
        assert_eq!(capture_cost(&captures, 1), 2 * header + once);
        assert_eq!(capture_cost(&captures, 10), 20 * header + once);
        assert_eq!(capture_cost(&captures, 0), once);
        assert_eq!(capture_cost(&Captures::default(), 10), 0);
    }

    /// With `recv_tls` set the receive listener speaks TLS, a plain request
    /// to it is not served, and a client that trusts its CA meets `recv_auth`.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn recv_tls_puts_the_credential_behind_tls() {
        use crate::tls::ServerTlsConfig;
        use crate::tls::test_pki::{TestCa, connect, connector, write};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let ca = TestCa::new("recv tls ca");
        let leaf = ca.server("http");
        let dir = tempfile::TempDir::new().unwrap();
        let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
        write(&cert, &leaf.cert_pem);
        write(&key, &leaf.key_pem);
        let receiver = HttpTransport::new(&HttpTransportConfig {
            recv_tls: Some(Box::new(ServerTlsConfig {
                reload_interval_secs: 0,
                ..ServerTlsConfig::from_files(cert, key)
            })),
            recv_auth: HttpReceiveAuth::Bearer {
                tokens: vec!["alpha-token-0123456".into()],
            },
            ..receiver_config(50)
        })
        .await
        .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");

        let post = |token: &str| {
            format!(
                "POST /ingest HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer {token}\r\n\
                 Content-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            )
        };
        let mut answers = Vec::new();
        for token in ["wrong-token-0123456", "alpha-token-0123456"] {
            let mut stream = connect(&connector(&ca.pem(), None, &[b"http/1.1"]), addr)
                .await
                .expect("a client that trusts the CA handshakes");
            stream.write_all(post(token).as_bytes()).await.unwrap();
            let mut text = String::new();
            stream.read_to_string(&mut text).await.ok();
            answers.push(text.lines().next().unwrap_or_default().to_owned());
        }
        assert_eq!(answers, ["HTTP/1.1 401 Unauthorized", "HTTP/1.1 200 OK"]);

        let mut plain = tokio::net::TcpStream::connect(addr).await.unwrap();
        plain
            .write_all(post("alpha-token-0123456").as_bytes())
            .await
            .unwrap();
        let mut text = Vec::new();
        let read = plain.read_to_end(&mut text);
        tokio::time::timeout(std::time::Duration::from_secs(2), read)
            .await
            .ok();
        assert!(
            !text.starts_with(b"HTTP/1.1 200"),
            "a plain request must not be served: {}",
            String::from_utf8_lossy(&text)
        );
        receiver.close().await.unwrap();
    }

    /// scalo's own sender and receiver agree on every framing and codec, over
    /// TLS with a token, and a send ends as the app releases its records.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_sender_and_a_receiver_agree_on_every_framing_and_codec() {
        use crate::compression::Codec;
        use crate::tls::test_pki::{TestCa, write};
        use crate::tls::{ClientTlsConfig, ServerTlsConfig, TrustChoice};
        use crate::transport::{Record, RecordMeta};

        let ca = TestCa::new("http pair ca");
        let leaf = ca.server("http");
        let dir = tempfile::TempDir::new().unwrap();
        let path = |name: &str, text: &str| {
            let path = dir.path().join(name);
            write(&path, text);
            path
        };
        let trusted = path("ca.pem", &ca.pem());
        let cert = path("cert.pem", &leaf.cert_pem);
        let key = path("key.pem", &leaf.key_pem);
        let token = "alpha-token-0123456";
        let records = |payloads: [&'static str; 3]| {
            payloads.map(|payload| Record {
                payload: payload.into(),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            })
        };
        let json = records(["{\"n\":0}", "{\"n\":1}", "{\"n\":2}"]);
        let syslog = records(["<14>zero", "<14>one", "<14>two"]);
        for framing in crate::framing::BUILT_IN {
            let mut receiving = HttpTransportConfig {
                recv_tls: Some(Box::new(ServerTlsConfig {
                    reload_interval_secs: 0,
                    ..ServerTlsConfig::from_files(cert.clone(), key.clone())
                })),
                recv_auth: HttpReceiveAuth::Bearer {
                    tokens: vec![token.into()],
                },
                ..receiver_config(100)
            };
            receiving.framing.framing_type = (*framing).to_string();
            let receiver = HttpTransport::builder(&receiving)
                .acknowledgements(AcknowledgementsConfig::new(true))
                .armed(true)
                .start()
                .await
                .expect("receiver");
            let port = receiver.local_addr().expect("bound").port();
            for codec in [Codec::None, Codec::Gzip, Codec::Zstd] {
                let mut sending =
                    HttpTransportConfig::sender(&format!("https://localhost:{port}/ingest"));
                sending.framing = receiving.framing.clone();
                sending.compression = Compression::new(codec);
                sending.auth = HttpAuth::Bearer {
                    token: token.into(),
                };
                sending.tls = ClientTlsConfig {
                    trust: TrustChoice::Bundle,
                    ca_paths: vec![trusted.clone()],
                    ..ClientTlsConfig::default()
                };
                let sender = HttpTransport::new(&sending).await.expect("sender");
                let block = match *framing {
                    // One record a request.
                    "single" => &json[..1],
                    // It counts syslog lines alone.
                    "octet_counting" => &syslog[..],
                    _ => &json[..],
                };
                for (status, is_stored) in [
                    (DeliveryStatus::Errored, false),
                    (DeliveryStatus::Delivered, true),
                ] {
                    let case = format!("{framing} {codec} {status:?}");
                    let serving = async {
                        let batch = recv_n(&receiver, block.len()).await;
                        receiver
                            .release(&batch.commit_tokens, status)
                            .await
                            .unwrap();
                        batch.records
                    };
                    let both = async { tokio::join!(sender.send_batch(block), serving) };
                    let (got, records) =
                        tokio::time::timeout(std::time::Duration::from_secs(20), both)
                            .await
                            .unwrap_or_else(|_| panic!("{case}: no answer"));
                    assert_eq!(got.is_ok(), is_stored, "{case}: {got:?}");
                    assert!(is_stored || !matches!(got, SendResult::Reject(_)), "{case}");
                    let payloads = |records: &[Record]| -> Vec<bytes::Bytes> {
                        records.iter().map(|r| r.payload.clone()).collect()
                    };
                    assert_eq!(payloads(&records), payloads(block), "{case}");
                }
            }
        }
    }

    /// A `recv_key_param` that no capture carries, and a `recv_auth` that
    /// admits no one, are refused at construction.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn receive_config_that_cannot_work_is_refused() {
        let cases = [
            (
                "key param not in the path",
                HttpTransportConfig {
                    recv_key_param: Some("tenant".into()),
                    ..receiver_config(50)
                },
                "recv_key_param",
            ),
            (
                "key param with no capture",
                HttpTransportConfig {
                    recv_path: "/ingest/{org}".into(),
                    recv_key_param: Some("tenant".into()),
                    ..receiver_config(50)
                },
                "recv_key_param",
            ),
            (
                "bearer with no token",
                HttpTransportConfig {
                    recv_auth: HttpReceiveAuth::Bearer { tokens: vec![] },
                    ..receiver_config(50)
                },
                "recv_auth",
            ),
            (
                "bearer with a short token",
                HttpTransportConfig {
                    recv_auth: HttpReceiveAuth::Bearer {
                        tokens: vec!["short".into()],
                    },
                    ..receiver_config(50)
                },
                "under 16 bytes",
            ),
            (
                "recv_tls with no certificate",
                HttpTransportConfig {
                    recv_tls: Some(Box::default()),
                    ..receiver_config(50)
                },
                "recv_tls",
            ),
        ];
        for (name, config, want) in cases {
            let err = HttpTransport::new(&config)
                .await
                .err()
                .unwrap_or_else(|| panic!("{name}: constructed"));
            assert!(err.to_string().contains(want), "{name}: {err}");
        }
    }

    /// Test recv without listen returns config error.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn recv_without_listen_returns_error() {
        let config = HttpTransportConfig::sender("http://localhost:9999");
        let transport = HttpTransport::new(&config).await.unwrap();

        let result = transport.recv(10).await;
        assert!(result.is_err());
    }

    /// A receiver that can't bind, or whose filter doesn't compile, adds no source
    /// to the shared governor.
    #[cfg(all(feature = "governor", feature = "http-server"))]
    #[tokio::test]
    async fn only_a_running_receiver_counts_on_the_governor() {
        use crate::governor::{Hysteresis, UnifiedPressure};
        use crate::transport::filter::{FilterAction, FilterRule};

        let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = (taken.local_addr().unwrap().to_string(), taken);
        let bad = FilterRule {
            expression: "(".to_string(),
            action: FilterAction::Drop,
        };
        for (listen, filters_in, want) in [
            (taken.0.as_str(), vec![], 0),
            ("127.0.0.1:0", vec![bad], 0),
            ("127.0.0.1:0", vec![], 1),
        ] {
            let pressure = Arc::new(UnifiedPressure::new(
                Vec::new(),
                Hysteresis::new(0.8, 0.6).unwrap(),
            ));
            let config = HttpTransportConfig {
                listen: Some(listen.to_string()),
                filters_in,
                ..Default::default()
            };
            let started = HttpTransport::builder(&config)
                .acknowledgements(AcknowledgementsConfig::new(true))
                .armed(true)
                .pressure(Arc::clone(&pressure))
                .start()
                .await;
            assert_eq!(started.is_ok(), want == 1, "{listen}");
            assert_eq!(pressure.snapshot().sources.len(), want, "{listen}");
        }
    }

    /// With a pressure governor pinned HIGH, the ingest handler sheds with
    /// 503 (SERVICE_UNAVAILABLE) -- the same status as the channel-full path.
    /// With `None` (the default `new`), POST is accepted (200) as before.
    #[cfg(all(feature = "http-server", feature = "governor"))]
    #[tokio::test]
    async fn pressure_high_sheds_with_503_and_none_is_normal() {
        use crate::governor::{Hysteresis, MemoryPressureSource, PressureSource, UnifiedPressure};
        use crate::memory::{MemoryGuard, MemoryGuardConfig};

        // --- None default: POST accepted (200) ---
        {
            let cfg = HttpTransportConfig {
                listen: Some("127.0.0.1:0".to_string()),
                recv_timeout_ms: 200,
                ..Default::default()
            };
            let receiver = HttpTransport::new(&cfg).await.unwrap();
            let addr = receiver.local_addr().expect("receiver bound");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let client = reqwest::Client::new();
            let resp = client
                .post(format!("http://127.0.0.1:{}/ingest", addr.port()))
                .body(b"{\"msg\":\"ok\"}".to_vec())
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::OK,
                "no governor -> accepted"
            );
            receiver.close().await.unwrap();
        }

        // --- Governor pinned HIGH (HARD memory source at 95%): 503 ---
        {
            // Pinned to the reservation counter so 950/1000 is the ratio, not
            // the host's own memory usage.
            let guard = Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1000,
                    pressure_threshold: 0.80,
                    ..Default::default()
                },
                crate::memory::UsageSource::Reservations,
            ));
            guard.add_bytes(950); // 95% -> well above pause_above
            let src = MemoryPressureSource::new(Arc::clone(&guard));
            let pressure = Arc::new(UnifiedPressure::new(
                vec![Arc::new(src) as Arc<dyn PressureSource>],
                Hysteresis::new(0.80, 0.65).expect("valid band"),
            ));
            // Sanity: the latch is armed.
            assert!(pressure.should_hold(), "pinned-high governor must hold");

            let cfg = HttpTransportConfig {
                listen: Some("127.0.0.1:0".to_string()),
                recv_timeout_ms: 200,
                ..Default::default()
            };
            let receiver = HttpTransport::with_pressure(&cfg, Some(Arc::clone(&pressure)))
                .await
                .unwrap();
            let addr = receiver.local_addr().expect("receiver bound");
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let client = reqwest::Client::new();
            let resp = client
                .post(format!("http://127.0.0.1:{}/ingest", addr.port()))
                .body(b"{\"msg\":\"shed\"}".to_vec())
                .send()
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                reqwest::StatusCode::SERVICE_UNAVAILABLE,
                "pinned-high governor must shed with 503"
            );
            // The 503 carries a Retry-After hint so a well-behaved sender backs
            // off instead of hot-retrying into a holding pod.
            assert_eq!(
                resp.headers()
                    .get(reqwest::header::RETRY_AFTER)
                    .and_then(|v| v.to_str().ok()),
                Some("1"),
                "503 shed must carry Retry-After"
            );

            // A held gate answers before the body is read: the client has
            // sent only the head.
            let mut stream = post_head(addr, 64).await;
            let status = status_line(&mut stream).await;
            assert!(
                status.starts_with("HTTP/1.1 503"),
                "a held gate must refuse before the body, got {status:?}"
            );

            // The shed POST never reached the queue.
            let records = receiver.recv(10).await.unwrap().records;
            assert!(records.is_empty(), "shed request must not be queued");
            receiver.close().await.unwrap();
        }
    }

    /// A receive-only config on a free loopback port.
    #[cfg(feature = "http-server")]
    fn receiver_config(recv_timeout_ms: u64) -> HttpTransportConfig {
        HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms,
            ..Default::default()
        }
    }

    /// A sender posting to `receiver`'s ingest path.
    #[cfg(feature = "http-server")]
    async fn sender_to(receiver: &HttpTransport) -> HttpTransport {
        let addr = receiver.local_addr().expect("receiver bound");
        HttpTransport::new(&HttpTransportConfig::sender(&format!(
            "http://{addr}/ingest"
        )))
        .await
        .expect("sender")
    }

    /// Receive until the transport reports `Closed`, counting records. Bounded,
    /// so a recv that never ends fails the test instead of hanging it.
    #[cfg(feature = "http-server")]
    async fn drain_until_closed(receiver: &HttpTransport) -> Result<usize, String> {
        let mut delivered = 0;
        for _ in 0..1000 {
            match receiver.recv(100).await {
                Ok(batch) => delivered += batch.records.len(),
                Err(TransportError::Closed) => return Ok(delivered),
                Err(e) => return Err(format!("recv failed after {delivered} records: {e}")),
            }
        }
        Err(format!(
            "recv never reported Closed; {delivered} records so far"
        ))
    }

    /// Send the head of a POST and part of its body, holding the request open.
    #[cfg(feature = "http-server")]
    async fn partial_post(
        addr: std::net::SocketAddr,
        body: &[u8],
        sent: usize,
    ) -> tokio::net::TcpStream {
        use tokio::io::AsyncWriteExt;

        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let head = format!(
            "POST /ingest HTTP/1.1\r\nhost: {addr}\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        stream
            .write_all(head.as_bytes())
            .await
            .expect("write request head");
        stream
            .write_all(&body[..sent])
            .await
            .expect("write part of the body");
        stream
    }

    /// Read a response's status line, bounded so a silent server fails the test.
    #[cfg(feature = "http-server")]
    async fn status_line(stream: &mut tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;

        let mut buf = Vec::new();
        let mut chunk = [0_u8; 1024];
        let read = async {
            while !buf.windows(2).any(|w| w == b"\r\n") {
                let n = stream.read(&mut chunk).await.unwrap_or(0);
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n]);
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), read)
            .await
            .expect("the server answered within 5 s");
        let text = String::from_utf8_lossy(&buf);
        text.lines().next().unwrap_or_default().to_string()
    }

    /// Every record the server acked reaches `recv`, even when `close()` comes
    /// before the consumer read it -- with a blocking and a non-blocking `recv`.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn acked_records_reach_recv_after_close() {
        for recv_timeout_ms in [100, 0] {
            let receiver = HttpTransport::new(&receiver_config(recv_timeout_ms))
                .await
                .expect("receiver");
            let sender = sender_to(&receiver).await;
            for seq in 0..3 {
                let sent = sender
                    .send("", bytes::Bytes::from(format!("{{\"seq\":{seq}}}")))
                    .await;
                assert!(sent.is_ok(), "{sent:?}");
            }

            receiver.close().await.expect("close");
            let delivered = drain_until_closed(&receiver).await;
            assert_eq!(
                delivered,
                Ok(3),
                "recv_timeout_ms={recv_timeout_ms}: the server acked 3 records and recv \
                 returned {delivered:?} of them after close()"
            );
            std::assert_matches!(
                receiver.recv(10).await,
                Err(TransportError::Closed),
                "Closed must stay terminal once drained"
            );
            let _ = sender.close().await;
        }
    }

    /// A POST whose body is still arriving when `close()` runs is answered 503,
    /// which the sender retries, never 200: nothing is left to deliver it.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_request_in_flight_at_close_is_refused_not_acked() {
        use tokio::io::AsyncWriteExt;

        let receiver = HttpTransport::new(&receiver_config(100))
            .await
            .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let body = br#"{"late":1}"#;
        let mut stream = partial_post(addr, body, 4).await;
        // Let the server read the head and start waiting on the body.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        receiver.close().await.expect("close");
        stream.write_all(&body[4..]).await.expect("finish the body");
        let status = status_line(&mut stream).await;

        assert!(
            status.starts_with("HTTP/1.1 503"),
            "a request that completes after close() must be refused with 503, got {status:?}"
        );
        assert_eq!(
            drain_until_closed(&receiver).await,
            Ok(0),
            "nothing sent after close() may be queued"
        );
    }

    /// Send a POST head declaring `content_length` and none of its body.
    #[cfg(feature = "http-server")]
    async fn post_head(addr: std::net::SocketAddr, content_length: usize) -> tokio::net::TcpStream {
        use tokio::io::AsyncWriteExt;

        let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let head = format!(
            "POST /ingest HTTP/1.1\r\nhost: {addr}\r\ncontent-length: {content_length}\r\n\r\n"
        );
        stream
            .write_all(head.as_bytes())
            .await
            .expect("write request head");
        stream
    }

    /// POST `body` until the answer is `want`, bounded so a server that never
    /// answers it fails the test.
    #[cfg(feature = "http-server")]
    async fn post_until(addr: std::net::SocketAddr, body: &'static [u8], want: u16) {
        let client = reqwest::Client::new();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        let mut last = None;
        while std::time::Instant::now() < deadline {
            let status = client
                .post(format!("http://{addr}/ingest"))
                .body(body)
                .send()
                .await
                .map(|r| r.status().as_u16());
            if matches!(status, Ok(s) if s == want) {
                return;
            }
            last = Some(status);
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        panic!("never answered {want} within 5 s, last {last:?}");
    }

    /// Requests are admitted against `max_in_flight_bytes` by their declared
    /// length before their bodies are read: four that declare the largest
    /// body take the default budget and the next is refused at once, and the
    /// budget comes back as those requests end and as `recv` takes records.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn admission_reserves_declared_bytes_before_reading_the_body() {
        let receiver = HttpTransport::new(&receiver_config(100))
            .await
            .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let largest = HttpTransportConfig::default().max_body_bytes;
        let mut held = Vec::new();
        for _ in 0..4 {
            held.push(post_head(addr, largest).await);
        }
        post_until(addr, b"{}", 503).await;

        drop(held);
        post_until(addr, b"{}", 200).await;
        let records = receiver.recv(10).await.expect("recv").records;
        assert!(
            records.iter().all(|r| r.payload.as_ref() == b"{}"),
            "only the small POSTs were queued: {records:?}"
        );
        receiver.close().await.expect("close");
    }

    /// A decompressed body that waits for `recv` holds its own bytes and no more.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_decompressed_body_is_held_by_its_size() {
        use std::io::Write as _;

        const LIMIT: usize = 1 << 20;
        let text = vec![b'x'; LIMIT / 2 + 1];
        let mut gzip = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gzip.write_all(&text).unwrap();
        let body = bytes::Bytes::from(gzip.finish().unwrap());
        let held = InFlightBudget::new(LIMIT)
            .unwrap()
            .try_reserve(LIMIT)
            .unwrap();
        let decoders = Arc::new(BodyDecoders::new().unwrap());
        let (decoded, held) = decode_body(decoders, Codec::Gzip, body, held, LIMIT)
            .await
            .unwrap();
        assert_eq!(decoded, text);
        assert_eq!(held.bytes(), text.len());
    }

    /// A budget below the largest accepted body could never admit one.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn an_in_flight_budget_below_the_largest_body_is_refused() {
        let config = HttpTransportConfig {
            max_body_bytes: 2048,
            max_in_flight_bytes: 1024,
            ..receiver_config(100)
        };
        assert!(
            matches!(HttpTransport::new(&config).await, Err(TransportError::Config(m)) if m.contains("max_in_flight_bytes")),
            "a budget under max_body_bytes must be refused"
        );
    }

    /// A handler that finds the receive queue closed answers 503 with a
    /// `Retry-After`, the status a sender retries, not 410.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_closed_queue_answers_retryable_503() {
        let (intake, mut inbox) = super::super::request_queue::channel(4, None);
        inbox.close();
        let state = ReceiverState {
            auth: None,
            count: None,
            key_param: None,
            intake,
            in_flight: InFlightBudget::new(1024).unwrap(),
            max_body_bytes: 1024,
            split: split::BodySplit::Single,
            decoders: Arc::new(BodyDecoders::new().expect("decoders")),
            #[cfg(feature = "governor")]
            pressure: None,
        };

        let response = ingest_handler(
            axum::extract::State(state),
            axum::extract::ConnectInfo("127.0.0.1:9".parse().expect("addr")),
            axum::http::Request::post("/ingest")
                .body(axum::body::Body::from("{}"))
                .expect("request"),
        )
        .await;

        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|v| v.to_str().ok()),
            Some("1")
        );
    }

    /// An armed NDJSON receiver with acknowledgements as given.
    #[cfg(feature = "http-server")]
    async fn armed_receiver(enabled: bool, max_hold_ms: u64, max_held_bytes: u64) -> HttpTransport {
        let mut config = receiver_config(100);
        config.framing.framing_type = "ndjson".into();
        config.max_hold_ms = max_hold_ms;
        config.max_held_bytes = max_held_bytes;
        HttpTransport::builder(&config)
            .acknowledgements(AcknowledgementsConfig::new(enabled))
            .armed(true)
            .start()
            .await
            .expect("receiver")
    }

    /// POST `body` to `receiver` in a task, giving the status and `Retry-After`.
    #[cfg(feature = "http-server")]
    pub(in crate::transport) fn post(
        receiver: &HttpTransport,
        body: &'static str,
    ) -> tokio::task::JoinHandle<(u16, Option<String>)> {
        let url = format!("http://{}/ingest", receiver.local_addr().expect("bound"));
        tokio::spawn(async move {
            let answer = reqwest::Client::new()
                .post(url)
                .body(body)
                .send()
                .await
                .expect("answered");
            let retry = answer
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            (answer.status().as_u16(), retry)
        })
    }

    /// Receive until `n` records have arrived.
    #[cfg(feature = "http-server")]
    pub(in crate::transport) async fn recv_n(
        receiver: &HttpTransport,
        n: usize,
    ) -> WorkBatch<HttpToken> {
        let mut all = receiver.recv(n).await.expect("recv");
        while all.records.len() < n {
            let more = receiver.recv(n - all.records.len()).await.expect("recv");
            all.records.extend(more.records);
            all.commit_tokens.extend(more.commit_tokens);
        }
        all
    }

    /// Armed, a POST is answered only once every record of its body is
    /// released: 200 for delivered, dead-lettered or dropped, 503 with
    /// `Retry-After` for an errored record or a hold past `max_hold_ms`.
    /// With acknowledgements off it is answered at enqueue.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_held_post_is_answered_from_the_release_of_every_record() {
        use DeliveryStatus as S;
        let rows = [
            ("delivered", true, Some(S::Delivered), 200),
            ("dead-lettered", true, Some(S::Rejected), 200),
            ("dropped", true, Some(S::Dropped), 200),
            ("errored", true, Some(S::Errored), 503),
            ("expired", true, None, 503),
            ("acks off", false, None, 200),
        ];
        for (name, enabled, released, want) in rows {
            let receiver = armed_receiver(enabled, 500, 1 << 20).await;
            let answer = post(&receiver, "{\"n\":0}\n{\"n\":1}\n{\"n\":2}\n");
            let batch = recv_n(&receiver, 3).await;
            let seqs: Vec<u64> = batch.commit_tokens.iter().map(|t| t.seq).collect();
            assert_eq!(seqs, [0, 1, 2], "{name}: one contiguous range per request");
            let control = receiver.ack_control().expect("ack-capable");
            if let Some(status) = released {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                assert!(!answer.is_finished(), "{name}: answered before release");
                assert_eq!(control.held().count, 3, "{name}");
                receiver
                    .release(&batch.commit_tokens[..1], S::Delivered)
                    .await
                    .expect("release");
                receiver
                    .release(&batch.commit_tokens[1..], status)
                    .await
                    .expect("release");
            }
            let (code, retry) = answer.await.expect("post task");
            assert_eq!(code, want, "{name}");
            let want_retry = (want == 503).then(|| "1".to_owned());
            assert_eq!(retry, want_retry, "{name}: Retry-After");
            receiver
                .release(&batch.commit_tokens, S::Delivered)
                .await
                .expect("release");
            assert_eq!(control.held().count, 0, "{name}: nothing left held");
            assert_eq!(control.held().bytes, 0, "{name}: the bytes go back");
        }
    }

    /// A POST that would take held bodies past `max_held_bytes` is refused 503
    /// at once, and one is admitted while nothing is held, however large.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn the_held_byte_ceiling_refuses_with_a_retry() {
        let receiver = armed_receiver(true, 5_000, 8).await;
        let first = post(&receiver, "{\"over\":\"the ceiling\"}\n");
        let held = recv_n(&receiver, 1).await;
        let (code, retry) = post(&receiver, "{}\n").await.expect("post task");
        assert_eq!(
            (code, retry.as_deref()),
            (503, Some("1")),
            "past the ceiling"
        );
        receiver
            .release(&held.commit_tokens, DeliveryStatus::Delivered)
            .await
            .expect("release");
        assert_eq!(first.await.expect("post task").0, 200);
    }

    /// Dropping an armed transport answers every POST it still holds 503.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_dropped_transport_answers_its_held_posts_503() {
        let receiver = armed_receiver(true, 5_000, 1 << 20).await;
        let answer = post(&receiver, "{}\n");
        let _batch = recv_n(&receiver, 1).await;
        drop(receiver);
        let (code, _) = tokio::time::timeout(std::time::Duration::from_secs(2), answer)
            .await
            .expect("answered at the drop")
            .expect("post task");
        assert_eq!(code, 503);
    }

    /// A body that stalls past `body_timeout_ms` fails its request and frees
    /// the bytes it reserved, so the next request is admitted.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn a_stalled_body_frees_its_budget_at_the_body_timeout() {
        let receiver = HttpTransport::new(&HttpTransportConfig {
            max_body_bytes: 64,
            max_in_flight_bytes: 64,
            body_timeout_ms: 300,
            ..receiver_config(100)
        })
        .await
        .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let mut stalled = partial_post(addr, &[b'x'; 60], 2).await;
        // The handler reserves when it reads the head, which a busy host can delay.
        let in_flight = receiver.in_flight.as_ref().expect("receiving");
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while in_flight.available() == 64 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the stalled request reserves its bytes");
        let (code, _) = post(&receiver, "{\"a\":1}").await.expect("post task");
        assert_eq!(code, 503, "the stalled body holds the budget");

        let line = status_line(&mut stalled).await;
        assert!(
            !line.contains(" 200 "),
            "a stalled body was answered {line}"
        );
        let (code, _) = post(&receiver, "{\"a\":1}").await.expect("post task");
        assert_eq!(code, 200, "the budget came back at the body timeout");
        receiver.close().await.unwrap();
    }

    /// `close()` stops the server even while a client holds a request open,
    /// without waiting on that client, and the listener is free when it returns.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn close_stops_the_server_while_a_client_holds_a_request_open() {
        let receiver = HttpTransport::new(&receiver_config(100))
            .await
            .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let _stalled = partial_post(addr, br#"{"stalled":1}"#, 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        let started = std::time::Instant::now();
        let closing =
            tokio::time::timeout(std::time::Duration::from_secs(5), receiver.close()).await;
        let took = started.elapsed();
        std::assert_matches!(
            closing,
            Ok(Ok(())),
            "close() waited on the stalled client, got {closing:?}"
        );
        assert!(
            took < std::time::Duration::from_secs(1),
            "close() took {took:?}"
        );
        let rebind = HttpTransportConfig {
            listen: Some(addr.to_string()),
            ..Default::default()
        };
        assert!(
            HttpTransport::new(&rebind).await.is_ok(),
            "{addr} still bound when close() returned -- the server outlived close()"
        );
    }

    /// Dropping the transport without `close()` stops the server too.
    #[cfg(feature = "http-server")]
    #[tokio::test]
    async fn drop_stops_the_server_while_a_client_holds_a_request_open() {
        let receiver = HttpTransport::new(&receiver_config(100))
            .await
            .expect("receiver");
        let addr = receiver.local_addr().expect("receiver bound");
        let _stalled = partial_post(addr, br#"{"stalled":1}"#, 2).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;

        drop(receiver);
        let rebind = HttpTransportConfig {
            listen: Some(addr.to_string()),
            ..Default::default()
        };
        let mut free = false;
        for _ in 0..40 {
            if HttpTransport::new(&rebind).await.is_ok() {
                free = true;
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert!(free, "{addr} still bound 2 s after drop");
    }

    /// Senders still posting while the server closes: every record acked to
    /// them is one `recv` returns, whichever side of `close()` it landed on.
    #[cfg(feature = "http-server")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn every_acked_record_is_delivered_when_close_races_the_senders() {
        use std::sync::atomic::AtomicUsize;

        /// Acks left unread before `close()`, as behind a consumer that stopped calling recv.
        const BACKLOG: usize = 20;

        let receiver = HttpTransport::new(&receiver_config(100))
            .await
            .expect("receiver");
        let sender = Arc::new(sender_to(&receiver).await);
        let stop = Arc::new(AtomicBool::new(false));
        let acked = Arc::new(AtomicUsize::new(0));

        let mut senders = tokio::task::JoinSet::new();
        for task in 0..4_u32 {
            let sender = Arc::clone(&sender);
            let stop = Arc::clone(&stop);
            let acked = Arc::clone(&acked);
            senders.spawn(async move {
                let mut seq = task * 1_000_000;
                while !stop.load(Ordering::Relaxed) {
                    let payload = bytes::Bytes::from(format!("{{\"seq\":{seq}}}"));
                    if sender.send("", payload).await.is_ok() {
                        acked.fetch_add(1, Ordering::Relaxed);
                    }
                    seq += 1;
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            });
        }

        // Close on a backlog, not a timer: a loaded host can take longer than any sleep to ack.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while acked.load(Ordering::Relaxed) < BACKLOG {
            assert!(
                std::time::Instant::now() < deadline,
                "the senders got {} of {BACKLOG} acks in 10 s",
                acked.load(Ordering::Relaxed)
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        receiver.close().await.expect("close");
        let delivered = drain_until_closed(&receiver).await.expect("drain");
        stop.store(true, Ordering::Relaxed);

        while let Some(joined) = senders.join_next().await {
            joined.expect("sender task");
        }
        let acked = acked.load(Ordering::Relaxed);
        assert_eq!(
            delivered, acked,
            "{acked} records acked to the senders, {delivered} returned by recv"
        );
    }

    /// Accepted HTTP records count as received, never as sent: in one process
    /// the sender's counts are the only sends.
    #[cfg(all(feature = "http-server", feature = "metrics"))]
    #[tokio::test]
    async fn receipts_count_as_received_not_sent() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        // Current-thread runtime: the server's tasks run on this thread and see it.
        let _local = metrics::set_default_local_recorder(&recorder);

        let receiver = HttpTransport::new(&receiver_config(1000))
            .await
            .expect("receiver");
        let sender = sender_to(&receiver).await;
        for seq in 0..2 {
            let sent = sender
                .send("", bytes::Bytes::from(format!("{{\"seq\":{seq}}}")))
                .await;
            assert!(sent.is_ok(), "{sent:?}");
        }
        assert_eq!(receiver.recv(10).await.expect("recv").records.len(), 2);

        let rendered = handle.render();
        let value = |name: &str| -> Option<f64> {
            rendered
                .lines()
                .find(|line| line.starts_with(&format!("{name}{{transport=\"http\"}}")))
                .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        };
        assert_eq!(
            value("transport_sent_total"),
            Some(2.0),
            "two POSTs were sent:\n{rendered}"
        );
        assert_eq!(
            value("transport_received_events_total"),
            Some(2.0),
            "two records were received:\n{rendered}"
        );

        let _ = sender.close().await;
        let _ = receiver.close().await;
    }

    #[test]
    fn config_serde_roundtrip() {
        let config = HttpTransportConfig {
            endpoint: Some("http://example.com/ingest".into()),
            listen: Some("0.0.0.0:8080".into()),
            recv_path: "/custom".into(),
            recv_buffer_size: 5000,
            recv_timeout_ms: 250,
            ..Default::default()
        };

        let json = serde_json::to_string(&config).unwrap();
        let parsed: HttpTransportConfig = serde_json::from_str(&json).unwrap();

        assert_eq!(parsed.endpoint, config.endpoint);
        assert_eq!(parsed.listen, config.listen);
        assert_eq!(parsed.recv_path, config.recv_path);
        assert_eq!(parsed.recv_buffer_size, config.recv_buffer_size);
        assert_eq!(parsed.recv_timeout_ms, config.recv_timeout_ms);
    }
}
