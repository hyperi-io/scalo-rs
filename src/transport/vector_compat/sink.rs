// Project:   scalo
// File:      src/transport/vector_compat/sink.rs
// Purpose:   Vector gRPC sink compatibility wrapper
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Vector-compatible gRPC sink.
//!
//! Sends events to a Vector source via the `vector.Vector/PushEvents` RPC.
//! Use this to push events to a downstream Vector pipeline.

use std::time::Duration;

use super::convert::json_to_event_wrapper;
use super::proto::vector;
use crate::compression::{Accepts, Codec, Compression};
use crate::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use crate::tls::ClientTlsConfig;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::grpc::GrpcConfig;
use crate::transport::tonic_channel::{self, lazy_channel};
use crate::transport::work_batch::Record;

/// The field a payload that is not a JSON object is wrapped under: where
/// Vector's own decoders put bytes they cannot read.
const WRAP_FIELD: &str = "message";

/// The codecs a push to a Vector source takes: none, gzip, and zstd with the
/// `compression` feature. tonic applies them and fixes the level.
pub const VECTOR_ACCEPTS: Accepts =
    Accepts::new("vector_compat.compression", tonic_channel::TONIC_CODECS)
        .without_level()
        .external();

/// Client that sends events to a Vector source via gRPC.
///
/// Converts JSON values to Vector's protobuf `EventWrapper` format
/// and sends them via `PushEvents`.
///
/// Bounded by the gRPC transport's default `send_timeout_ms` (30 s), or the
/// limit given to [`connect_lazy_within`](Self::connect_lazy_within): a dial
/// whose DNS lookup or TCP connect is unfinished at nine tenths of it is
/// abandoned, so the call that started it fails and the next dials afresh, and
/// `health_check` gives up at it. `send_events` has no limit once connected: a
/// source that acknowledges end to end holds the RPC until its own sink
/// delivers, and cutting that off would push the same events again while the
/// first push may still land. A connection that has read nothing for 30 s is
/// sent an HTTP/2 PING and closed if the PING goes unanswered for 30 s more,
/// so a send to a peer that stops answering ends with an error and the next
/// dials afresh.
///
/// Plaintext by default. [`connect_lazy_tls`](Self::connect_lazy_tls) connects
/// over TLS with the trust and client identity the caller gives it. Pushes are
/// gzipped, which Vector's source reads, unless
/// [`with_compression`](Self::with_compression) says otherwise.
pub struct VectorCompatClient {
    client: vector::vector_client::VectorClient<tonic::transport::Channel>,

    /// Codec each push is sent with.
    compression: Compression,

    /// Dial and health-check limit (milliseconds, 0 = none).
    send_timeout_ms: u64,
}

impl VectorCompatClient {
    /// Connect to a Vector source endpoint.
    ///
    /// Uses lazy connection -- the actual TCP connection is established
    /// on the first RPC call.
    ///
    /// # Errors
    ///
    /// Returns error if the endpoint URI is invalid.
    pub fn connect_lazy(endpoint: &str) -> TransportResult<Self> {
        Self::connect_lazy_within(endpoint, GrpcConfig::default().send_timeout_ms)
    }

    /// [`connect_lazy`](Self::connect_lazy) with the dial and health-check limit
    /// set to `send_timeout_ms` (0 = none).
    ///
    /// A caller holding its own source's answer sets this below that hold, so
    /// a stalled dial fails while the source can still answer its sender.
    ///
    /// # Errors
    ///
    /// Returns error if the endpoint URI is invalid, or `https://`, which
    /// [`connect_lazy_tls`](Self::connect_lazy_tls) dials.
    pub fn connect_lazy_within(endpoint: &str, send_timeout_ms: u64) -> TransportResult<Self> {
        Self::connect_lazy_inner(endpoint, send_timeout_ms, None)
    }

    /// [`connect_lazy_within`](Self::connect_lazy_within) over TLS, with the
    /// profile, trust, server name, client identity and key pins in `tls`,
    /// the section every transport reads.
    ///
    /// The endpoint must be `https://`. Every file `tls` names is read here, so
    /// a missing or wrong one fails the call and not the first RPC. A server
    /// whose certificate does not verify, or that asks for a client certificate
    /// `tls` lacks, fails each send with the handshake error.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the endpoint is invalid or not `https://`,
    /// `tls` trusts no root, a certificate has no key or a key no certificate,
    /// or a file cannot be read or is not the PEM it should be.
    pub fn connect_lazy_tls(
        endpoint: &str,
        send_timeout_ms: u64,
        tls: &ClientTlsConfig,
    ) -> TransportResult<Self> {
        super::tls::require_https(endpoint)?;
        let tls = super::tls::channel_tls(endpoint, tls)?;
        Self::connect_lazy_inner(endpoint, send_timeout_ms, Some(tls))
    }

    fn connect_lazy_inner(
        endpoint: &str,
        send_timeout_ms: u64,
        tls: Option<tonic_channel::ChannelTls>,
    ) -> TransportResult<Self> {
        // Bound the response decode size. `usize::MAX` contradicts the never-OOM
        // doctrine -- even a (trusted) Vector server response should not be able
        // to drive an unbounded allocation. 64 MiB is far above any real ack
        // response and matches the generous end of the transport size envelope.
        const MAX_DECODE_BYTES: usize = 64 * 1024 * 1024;

        let ep = tonic_channel::endpoint(endpoint, None, tls.is_some())
            .map_err(|e| TransportError::Config(format!("Vector endpoint: {e}")))?;
        let channel = lazy_channel(
            ep,
            send_timeout_ms,
            crate::transport::ProxyDialer::direct(),
            tls,
        );

        let mut client = vector::vector_client::VectorClient::new(channel)
            .max_decoding_message_size(MAX_DECODE_BYTES);
        for &accepted in tonic_channel::ACCEPTED_ENCODINGS {
            client = client.accept_compressed(accepted);
        }

        Ok(Self {
            client,
            compression: Compression::new(Codec::Gzip),
            send_timeout_ms,
        })
    }

    /// Send each push with `compression`: `none`, `gzip` (the default) or
    /// `zstd`, with no level. The source must read the codec.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a codec or level [`VECTOR_ACCEPTS`] refuses.
    pub fn with_compression(mut self, compression: Compression) -> TransportResult<Self> {
        self.compression = VECTOR_ACCEPTS
            .check(compression)
            .map_err(|e| TransportError::Config(e.to_string()))?;
        Ok(self)
    }

    /// Send JSON values as Vector log events.
    ///
    /// Each JSON value is wrapped as a Vector `Log` event inside an `EventWrapper`.
    /// Waits as long as the source holds the RPC and still answers HTTP/2
    /// PINGs. Only the dial is limited.
    ///
    /// # Errors
    ///
    /// Returns error if the gRPC call fails, including a dial abandoned at the
    /// dial limit and a connection closed for an unanswered PING. The error
    /// does not say whether a resend can succeed: a caller that needs to know
    /// uses [`send_events_status`](Self::send_events_status).
    pub async fn send_events(&self, values: &[serde_json::Value]) -> TransportResult<()> {
        self.send_events_status(values)
            .await
            .map_err(|e| TransportError::Send(format!("Vector PushEvents failed: {e}")))
    }

    /// [`send_events`](Self::send_events), failing with the gRPC status, so a
    /// caller can tell a refusal no resend clears from a failure that can
    /// clear, with [`is_permanent_rejection`](Self::is_permanent_rejection).
    ///
    /// # Errors
    ///
    /// The status the source answered with, or the client's own failure (a
    /// dial abandoned at the dial limit, a connection closed for an unanswered
    /// PING) as a status carrying its source error.
    pub async fn send_events_status(
        &self,
        values: &[serde_json::Value],
    ) -> Result<(), tonic::Status> {
        let events: Vec<_> = values.iter().map(json_to_event_wrapper).collect();
        let mut client = self.client.clone();
        if let Some(encoding) = tonic_channel::encoding(self.compression.codec) {
            client = client.send_compressed(encoding);
        }
        client
            .push_events(vector::PushEventsRequest { events })
            .await?;
        Ok(())
    }

    /// Send records as Vector log events, and hand back the ones that nest too
    /// deeply to send.
    ///
    /// A payload that parses as a JSON object is sent as it is. Any other
    /// payload (an array, a scalar, text that is not JSON) is sent as an event
    /// with one field, `message`, holding the payload as text. A payload nested
    /// deeper than [`MAX_PARSE_DEPTH`] is never parsed: it comes back in the
    /// returned vector, the rest are sent, and the caller decides what the
    /// deep ones cost. Nothing is sent for an empty or entirely deep slice.
    ///
    /// # Errors
    ///
    /// As [`send_events`](Self::send_events). When it fails nothing is known
    /// to have landed, so the caller holds every record it passed.
    pub async fn send_records(&self, records: &[Record]) -> TransportResult<Vec<Record>> {
        let (events, too_deep) = split_records(records);
        if !events.is_empty() {
            self.send_events(&events).await?;
        }
        Ok(too_deep)
    }

    /// Whether a failed push is a refusal that no resend of the same events
    /// can clear.
    ///
    /// Permanent:
    ///
    /// - `DataLoss`: Vector's `vector` source answers it when a sink it feeds
    ///   rejected the events.
    /// - `InvalidArgument`: the source cannot use the request.
    /// - `OutOfRange`: the request is over the source's message-size limit.
    ///
    /// Every other code can clear, so the caller holds the events and sends
    /// them again: `Unavailable` and `ResourceExhausted` (the source is down,
    /// busy or shutting down), `DeadlineExceeded` and `Cancelled` (the send
    /// ran out of time, and the source may still take it), and the codes that
    /// name a configuration fault rather than these events (`Unimplemented`,
    /// `PermissionDenied`, `Unauthenticated`), whose events are lost if they
    /// are dropped. A status carrying a source error is the client's own
    /// connection failing, never a refusal.
    #[must_use]
    pub fn is_permanent_rejection(status: &tonic::Status) -> bool {
        std::error::Error::source(status).is_none()
            && matches!(
                status.code(),
                tonic::Code::DataLoss | tonic::Code::InvalidArgument | tonic::Code::OutOfRange
            )
    }

    /// Check if the remote Vector source is healthy.
    ///
    /// A short probe, so it gives up at the send limit, dial included. A
    /// source that does not answer by then is not healthy.
    ///
    /// # Errors
    ///
    /// Returns error if the health check RPC fails, or gets no answer within
    /// the send limit.
    pub async fn health_check(&self) -> TransportResult<bool> {
        let mut request = tonic::Request::new(vector::HealthCheckRequest {});
        // The grpc-timeout header tells the server the deadline.
        if self.send_timeout_ms > 0 {
            request.set_timeout(Duration::from_millis(self.send_timeout_ms));
        }
        let mut client = self.client.clone();
        let probe = client.health_check(request);

        let answered = if self.send_timeout_ms == 0 {
            probe.await
        } else {
            tokio::time::timeout(Duration::from_millis(self.send_timeout_ms), probe)
                .await
                .unwrap_or_else(|_elapsed| {
                    Err(tonic::Status::deadline_exceeded(format!(
                        "no answer within send_timeout_ms ({} ms)",
                        self.send_timeout_ms
                    )))
                })
        };
        let response = answered
            .map_err(|e| TransportError::Connection(format!("Vector health check failed: {e}")))?;

        Ok(response.into_inner().status == vector::ServingStatus::Serving as i32)
    }
}

/// The events to send for `records`, and the records too deep to parse.
fn split_records(records: &[Record]) -> (Vec<serde_json::Value>, Vec<Record>) {
    let mut events = Vec::with_capacity(records.len());
    let mut too_deep = Vec::new();
    for record in records {
        if json_depth_within(&record.payload, MAX_PARSE_DEPTH) {
            events.push(event_of(&record.payload));
        } else {
            too_deep.push(record.clone());
        }
    }
    (events, too_deep)
}

/// A payload as the JSON object Vector's protocol carries.
fn event_of(payload: &[u8]) -> serde_json::Value {
    match serde_json::from_slice::<serde_json::Value>(payload) {
        Ok(object @ serde_json::Value::Object(_)) => object,
        _ => serde_json::json!({ WRAP_FIELD: String::from_utf8_lossy(payload) }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// The client takes none, gzip, or zstd with `compression`, with no level,
    /// and refuses the rest.
    #[tokio::test]
    async fn with_compression_takes_only_what_tonic_sends() {
        let client = || VectorCompatClient::connect_lazy("http://127.0.0.1:1").unwrap();
        assert_eq!(client().compression, Compression::new(Codec::Gzip));
        for (compression, ok) in [
            (Compression::NONE, true),
            (Compression::new(Codec::Zstd), cfg!(feature = "compression")),
            (Compression::new(Codec::Lz4), false),
            (Compression::new(Codec::Gzip).with_level(6), false),
        ] {
            let built = client().with_compression(compression);
            assert_eq!(built.is_ok(), ok, "{compression}");
        }
    }

    /// A listener that completes TCP but never speaks, holding every connection,
    /// and the number of connections it has accepted.
    async fn silent_listener() -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepts);
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                held.push(stream);
            }
        });
        (addr, accepts)
    }

    /// A listener whose accept queue is full, so the kernel drops every SYN and
    /// a dial to it stalls in the TCP connect. Sending on the returned channel
    /// frees the queue. From then on it accepts silently, counting accepts
    /// (the connection that filled the queue included).
    async fn stalled_connect_listener() -> (
        std::net::SocketAddr,
        tokio::sync::oneshot::Sender<()>,
        Arc<AtomicUsize>,
    ) {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket
            .bind("127.0.0.1:0".parse().expect("addr"))
            .expect("bind");
        // On Linux, backlog 0 holds one completed connection and the filler
        // takes it. macOS reads 0 as somaxconn and resets a SYN to a full queue.
        let listener = socket.listen(0).expect("listen");
        let addr = listener.local_addr().expect("addr");
        let filler = tokio::net::TcpStream::connect(addr)
            .await
            .expect("filler connects");

        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepts);
        tokio::spawn(async move {
            let _filler = filler;
            let _ = released.await;
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                counter.fetch_add(1, Ordering::SeqCst);
                held.push(stream);
            }
        });
        (addr, release, accepts)
    }

    /// A send to a peer whose TCP connect never completes ends when the dial is
    /// abandoned, at nine tenths of the send limit.
    #[tokio::test]
    async fn a_send_to_a_server_that_never_completes_the_connect_ends_at_the_dial_limit() {
        let (addr, _release, _accepts) = stalled_connect_listener().await;
        let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 300)
            .expect("client");

        let started = std::time::Instant::now();
        let sent = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_events(&[serde_json::json!({ "seq": 1 })]),
        )
        .await;
        let elapsed = started.elapsed();

        std::assert_matches!(
            sent,
            Ok(Err(TransportError::Send(_))),
            "send_events must end at the dial limit as an error, got {sent:?}"
        );
        assert!(
            elapsed < Duration::from_secs(1),
            "a dial limited to 270 ms took {elapsed:?}"
        );
    }

    /// A health check to a server that accepts and never answers ends at the
    /// send limit: it is a short probe, so a silent peer is a failed probe.
    #[tokio::test]
    async fn a_health_check_to_a_server_that_never_answers_ends_at_send_timeout() {
        let (addr, _accepts) = silent_listener().await;
        let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 300)
            .expect("client");

        let started = std::time::Instant::now();
        let health = tokio::time::timeout(Duration::from_secs(5), client.health_check()).await;
        let elapsed = started.elapsed();

        std::assert_matches!(
            health,
            Ok(Err(TransportError::Connection(_))),
            "health_check must end at the send limit as an error, got {health:?}"
        );
        assert!(
            elapsed < Duration::from_secs(2),
            "a probe at a 300 ms limit took {elapsed:?}"
        );
    }

    /// A send the receiver holds open while it waits for queue room is not cut
    /// at the send limit: it completes once room frees. Cutting it would make
    /// the caller push the same events again while the first push may still
    /// land.
    #[tokio::test]
    async fn a_send_the_receiver_holds_is_not_cut_at_the_send_limit() {
        use crate::transport::grpc::GrpcTransport;
        use crate::transport::{TransportBase, TransportReceiver};

        let mut server_config = GrpcConfig::server("127.0.0.1:0").with_vector_compat();
        server_config.recv_buffer_size = 1;
        server_config.recv_timeout_ms = 100;
        let server = GrpcTransport::new(&server_config)
            .await
            .expect("Vector-compat server");
        let addr = server.local_addr().expect("server bound");
        let client = Arc::new(
            VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 300)
                .expect("client"),
        );

        // One event fills the one-slot queue, so the next push waits for room.
        client
            .send_events(&[serde_json::json!({ "seq": 1 })])
            .await
            .expect("the first event fits");
        let held = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.send_events(&[serde_json::json!({ "seq": 2 })]).await }
        });
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            !held.is_finished(),
            "the held send ended before the receiver had room, 700 ms past its 300 ms limit"
        );

        let first = server.recv(10).await.expect("recv").records.len();
        let result = tokio::time::timeout(Duration::from_secs(5), held)
            .await
            .expect("the held send completes once room frees")
            .expect("send task");
        let second = server.recv(10).await.expect("recv").records.len();

        assert!(result.is_ok(), "the held send must succeed, got {result:?}");
        assert_eq!(
            (first, second),
            (1, 1),
            "each event reaches the receiver once"
        );
        let _ = server.close().await;
    }

    /// A send on a connection whose peer stops answering at the HTTP/2 level
    /// ends once a PING goes unanswered, and the next send dials afresh. A
    /// source that holds the RPC while it still answers PINGs is not cut.
    #[tokio::test]
    async fn a_send_to_a_peer_that_stops_answering_ends_and_the_next_redials() {
        use crate::transport::grpc::GrpcTransport;
        use crate::transport::grpc::test_peers::FreezingProxy;
        use crate::transport::{TransportBase, TransportReceiver};

        let server = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0").with_vector_compat())
            .await
            .expect("Vector-compat server");
        let proxy = FreezingProxy::start(server.local_addr().expect("server bound")).await;
        let client =
            VectorCompatClient::connect_lazy_within(&format!("http://{}", proxy.addr), 300)
                .expect("client");

        client
            .send_events(&[serde_json::json!({ "seq": 1 })])
            .await
            .expect("before the freeze");
        proxy.freeze();
        let stalled = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_events(&[serde_json::json!({ "seq": 2 })]),
        )
        .await;
        std::assert_matches!(
            stalled,
            Ok(Err(TransportError::Send(_))),
            "a send on a connection whose peer stopped answering must end as an error, \
             got {stalled:?}"
        );

        let fresh = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_events(&[serde_json::json!({ "seq": 3 })]),
        )
        .await;
        std::assert_matches!(
            fresh,
            Ok(Ok(())),
            "the next send dials afresh, got {fresh:?}"
        );
        assert_eq!(
            proxy.accepted(),
            2,
            "one connection before the freeze, one after"
        );
        assert_eq!(server.recv(10).await.expect("recv").records.len(), 2);
        let _ = server.close().await;
    }

    /// A Vector source that answers every push with a status of this code.
    struct Refusing(tonic::Code);

    #[tonic::async_trait]
    impl vector::vector_server::Vector for Refusing {
        async fn push_events(
            &self,
            _request: tonic::Request<vector::PushEventsRequest>,
        ) -> Result<tonic::Response<vector::PushEventsResponse>, tonic::Status> {
            Err(tonic::Status::new(self.0, "refused"))
        }

        async fn health_check(
            &self,
            _request: tonic::Request<vector::HealthCheckRequest>,
        ) -> Result<tonic::Response<vector::HealthCheckResponse>, tonic::Status> {
            Ok(tonic::Response::new(vector::HealthCheckResponse {
                status: vector::ServingStatus::Serving.into(),
            }))
        }
    }

    /// Serve [`Refusing`] with `code` on a loopback port.
    async fn refusing_source(code: tonic::Code) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        // The client sends gzip, as Vector's source accepts it.
        let service = vector::vector_server::VectorServer::new(Refusing(code))
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip);
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(service)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        addr
    }

    /// A refusal no resend clears is told apart from a failure that can clear,
    /// so a caller holding its source can drop or dead-letter the one and
    /// resend the other.
    #[tokio::test]
    async fn a_push_refused_for_good_is_told_from_one_that_can_clear() {
        for (code, permanent) in [
            (tonic::Code::DataLoss, true),
            (tonic::Code::InvalidArgument, true),
            (tonic::Code::OutOfRange, true),
            (tonic::Code::Unavailable, false),
            (tonic::Code::ResourceExhausted, false),
            (tonic::Code::Unimplemented, false),
        ] {
            let addr = refusing_source(code).await;
            let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
                .expect("client");
            let status = client
                .send_events_status(&[serde_json::json!({ "seq": 1 })])
                .await
                .expect_err("the source refuses every push");
            assert_eq!(status.code(), code, "{status:?}");
            assert_eq!(
                VectorCompatClient::is_permanent_rejection(&status),
                permanent,
                "{code:?}"
            );
            std::assert_matches!(
                client.send_events(&[serde_json::json!({ "seq": 2 })]).await,
                Err(TransportError::Send(_)),
                "send_events keeps its error for every code"
            );
        }
    }

    /// The client's own connection failing is never a refusal, whatever code
    /// tonic gives it.
    #[tokio::test]
    async fn a_push_that_never_reached_a_source_is_not_a_refusal() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let client = VectorCompatClient::connect_lazy_within(&format!("http://{closed}"), 5_000)
            .expect("client");
        let status = tokio::time::timeout(
            Duration::from_secs(2),
            client.send_events_status(&[serde_json::json!({ "seq": 1 })]),
        )
        .await
        .expect("the refused connect is immediate")
        .expect_err("nothing listens");
        assert!(
            !VectorCompatClient::is_permanent_rejection(&status),
            "{status:?}"
        );
    }

    /// A client with no TLS refuses an `https` endpoint when it is built,
    /// before anything is dialled.
    #[tokio::test]
    async fn an_https_endpoint_is_refused() {
        let built = VectorCompatClient::connect_lazy_within("https://127.0.0.1:9", 5_000);
        assert!(
            matches!(&built, Err(TransportError::Config(m)) if m.contains("needs TLS")),
            "got {:?}",
            built.err()
        );
    }

    /// A TCP connect the server never completes is abandoned inside the send
    /// limit, so the next send dials afresh the moment the server accepts,
    /// rather than queueing behind the stalled dial's SYN retries.
    ///
    /// The kernel retries a SYN at 1 s and again at 3 s. With a 1.5 s limit the
    /// stalled dial ends at 1.35 s, after the first retry, and a dial left
    /// running would next reach the server at 3 s, well past the 500 ms the
    /// fresh dial is given.
    #[tokio::test]
    #[cfg_attr(
        target_os = "macos",
        ignore = "macOS resets a SYN to a full accept queue, so no connect stalls"
    )]
    async fn each_send_after_a_stalled_connect_dials_afresh() {
        let (addr, release, accepts) = stalled_connect_listener().await;
        let client = Arc::new(
            VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 1_500)
                .expect("client"),
        );

        let first = tokio::time::timeout(
            Duration::from_secs(5),
            client.send_events(&[serde_json::json!({ "seq": 1 })]),
        )
        .await;
        std::assert_matches!(
            first,
            Ok(Err(_)),
            "a send to a server that never completes the connect must end at the send \
             limit as an error, got {first:?}"
        );

        release.send(()).expect("listener task alive");
        // The server never answers, so this send stays open. Only its dial is
        // under test.
        let second = tokio::spawn({
            let client = Arc::clone(&client);
            async move { client.send_events(&[serde_json::json!({ "seq": 2 })]).await }
        });

        let started = std::time::Instant::now();
        while accepts.load(Ordering::SeqCst) < 2 && started.elapsed() < Duration::from_millis(500) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let reached = accepts.load(Ordering::SeqCst);
        second.abort();

        assert_eq!(
            reached, 2,
            "the second send's dial should reach the server within 500 ms of it accepting \
             (the filler plus one dial)"
        );
    }

    fn record(payload: &[u8]) -> Record {
        Record {
            payload: bytes::Bytes::copy_from_slice(payload),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: crate::transport::PayloadFormat::Json,
            },
        }
    }

    /// `depth` nested arrays round a `1`.
    fn nested(depth: usize) -> Vec<u8> {
        format!("{}1{}", "[".repeat(depth), "]".repeat(depth)).into_bytes()
    }

    /// An object is sent as it is. Anything else is sent as text under
    /// `message`. A payload past the depth bound is held back unparsed.
    #[test]
    fn a_record_becomes_an_event_or_comes_back_as_too_deep() {
        let deep = nested(MAX_PARSE_DEPTH + 1);
        let records = [
            record(br#"{"id":"e1","n":1}"#),
            record(b"[1,2,3]"),
            record(b"42"),
            record(b"not json at all"),
            record(b""),
            record(&[0xff, b'x']),
            record(&deep),
            record(&nested(MAX_PARSE_DEPTH)),
        ];

        let (events, too_deep) = split_records(&records);

        let sent: Vec<serde_json::Value> = events.iter().take(6).cloned().collect();
        assert_eq!(
            sent,
            [
                serde_json::json!({"id": "e1", "n": 1}),
                serde_json::json!({"message": "[1,2,3]"}),
                serde_json::json!({"message": "42"}),
                serde_json::json!({"message": "not json at all"}),
                serde_json::json!({"message": ""}),
                serde_json::json!({"message": "\u{fffd}x"}),
            ]
        );
        assert_eq!(
            events.len(),
            7,
            "the deepest payload within the bound is sent"
        );
        assert_eq!(
            too_deep,
            [record(&deep)],
            "the deep payload comes back whole"
        );
    }

    /// Records reach a Vector-compatible source as events, the deep one is
    /// returned and not sent, and a slice with nothing to send makes no push.
    #[tokio::test]
    async fn send_records_pushes_the_events_and_returns_the_deep_records() {
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::{TransportBase, TransportReceiver};

        let server = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0").with_vector_compat())
            .await
            .expect("Vector-compat server");
        let addr = server.local_addr().expect("server bound");
        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");
        let deep = record(&nested(MAX_PARSE_DEPTH + 1));

        let returned = client
            .send_records(&[
                record(br#"{"id":"e1"}"#),
                deep.clone(),
                record(b"plain text"),
            ])
            .await
            .expect("push");
        let nothing = client
            .send_records(std::slice::from_ref(&deep))
            .await
            .expect("no push");

        assert_eq!(returned, std::slice::from_ref(&deep));
        assert_eq!(nothing, [deep]);
        let received = server.recv(10).await.expect("recv").records;
        let payloads: Vec<serde_json::Value> = received
            .iter()
            .map(|r| serde_json::from_slice(&r.payload).expect("a JSON event"))
            .collect();
        assert_eq!(payloads.len(), 2, "the deep record was not sent");
        assert_eq!(payloads[0]["id"], "e1");
        assert_eq!(payloads[1]["message"], "plain text");
        let _ = server.close().await;
    }

    /// A failed push sends the caller back every record it passed.
    #[tokio::test]
    async fn send_records_fails_as_send_events_does() {
        let client = VectorCompatClient::connect_lazy("http://127.0.0.1:1").expect("client");

        let failed = client.send_records(&[record(b"{}")]).await;

        std::assert_matches!(failed, Err(TransportError::Send(_)));
    }
}
