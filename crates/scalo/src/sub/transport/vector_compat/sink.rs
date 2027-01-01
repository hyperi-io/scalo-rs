// Project:   scalo
// File:      crates/scalo/src/sub/transport/vector_compat/sink.rs
// Purpose:   Vector gRPC sink compatibility wrapper
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Vector-compatible gRPC sink.
//!
//! Sends events to a Vector source via the `vector.Vector/PushEvents` RPC.
//! Use this to push events to a downstream Vector pipeline.

use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use super::convert::{DEPTH_THAT_DECODES, decodes, json_to_event_wrapper};
use super::proto::vector::vector_client::VectorClient;
use super::proto::{event, vector};
use crate::compression::{Accepts, Codec, Compression};
use crate::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use crate::tls::ClientTlsConfig;
use crate::transport::ConnectResolver;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::grpc::{GrpcConfig, HOLD_EXPIRED, RESEND, RESEND_FOR, refused_for_size};
use crate::transport::tonic_channel::{self, Channels, lazy_channel};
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

/// The default most a `PushEvents` request takes, encoded. A gRPC server takes
/// 4 MiB unless it is told otherwise, and gzip can add a little to a request it
/// can't shrink.
const MAX_REQUEST_BYTES: usize = 4_000_000;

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
    channels: Channels,

    /// What `channels` was built from, for a resolver given later.
    endpoint: tonic::transport::Endpoint,
    origin: http::Uri,
    tls: Option<tonic_channel::ChannelTls>,

    /// Codec each push is sent with.
    compression: Compression,

    /// The most encoded bytes of events in one push.
    max_request_bytes: usize,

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
        let invalid = |e: String| TransportError::Config(format!("Vector endpoint: {e}"));
        let origin = endpoint
            .parse()
            .map_err(|e| invalid(format!("invalid endpoint: {e}")))?;
        let endpoint = tonic_channel::endpoint(endpoint, None, tls.is_some()).map_err(invalid)?;
        let channel = lazy_channel(
            endpoint.clone(),
            send_timeout_ms,
            crate::transport::ProxyDialer::direct(),
            tls.clone(),
        );

        Ok(Self {
            channels: Channels::Kept(channel),
            endpoint,
            origin,
            tls,
            compression: Compression::new(Codec::Gzip),
            max_request_bytes: MAX_REQUEST_BYTES,
            send_timeout_ms,
        })
    }

    /// Dial the endpoint where `resolver` says. Each send then goes out on a
    /// connection of its own, so a moved answer takes the next one. TLS and
    /// `:authority` keep the endpoint's host. See [`ConnectResolver`].
    #[must_use]
    pub fn with_resolver(mut self, resolver: Arc<dyn ConnectResolver>) -> Self {
        self.channels = Channels::resolved(
            self.endpoint.clone(),
            &self.origin,
            self.send_timeout_ms,
            resolver,
            self.tls.clone(),
        );
        self
    }

    /// The generated client for one send.
    fn client(&self) -> VectorClient<tonic::transport::Channel> {
        // Bounds what one answer can allocate, far above any real one.
        const MAX_DECODE_BYTES: usize = 64 * 1024 * 1024;

        let mut client =
            VectorClient::new(self.channels.channel()).max_decoding_message_size(MAX_DECODE_BYTES);
        for &accepted in tonic_channel::ACCEPTED_ENCODINGS {
            client = client.accept_compressed(accepted);
        }
        client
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

    /// Send at most `bytes` of events in one request, measured encoded and
    /// uncompressed, where the default is 4 MB. Keep it 1% under the source's own
    /// limit, for what gzip can add. An event over it goes alone.
    #[must_use]
    pub fn with_max_request_bytes(mut self, bytes: usize) -> Self {
        self.max_request_bytes = bytes;
        self
    }

    /// Send JSON values as Vector log events.
    ///
    /// Each JSON value is wrapped as a Vector `Log` event inside an `EventWrapper`.
    /// Events over [`with_max_request_bytes`](Self::with_max_request_bytes)
    /// together go as several requests, in order, and a request over the
    /// source's own limit goes again in halves.
    /// Waits as long as the source holds the RPC and still answers HTTP/2
    /// PINGs. Only the dial is limited.
    ///
    /// # Errors
    ///
    /// Returns error if a gRPC call fails, including a dial abandoned at the
    /// dial limit and a connection closed for an unanswered PING. Some of the
    /// events may have landed. The error does not say whether a resend can
    /// succeed: a caller that needs to know uses
    /// [`send_events_status`](Self::send_events_status).
    pub async fn send_events(&self, values: &[serde_json::Value]) -> TransportResult<()> {
        self.send_events_status(values)
            .await
            .map_err(|status| push_failed(&status))
    }

    /// [`send_events`](Self::send_events), failing with the gRPC status, so a
    /// caller can tell a refusal no resend clears from a failure that can
    /// clear, with [`is_permanent_rejection`](Self::is_permanent_rejection).
    ///
    /// # Errors
    ///
    /// As [`send_events_rejected`](Self::send_events_rejected), and the first
    /// refusal once the rest were sent. It names no event, so a caller that
    /// drops or dead-letters what was refused uses `send_events_rejected`.
    pub async fn send_events_status(
        &self,
        values: &[serde_json::Value],
    ) -> Result<(), tonic::Status> {
        match self.send_events_rejected(values).await?.into_iter().next() {
            Some((_, status)) => Err(status),
            None => Ok(()),
        }
    }

    /// [`send_events`](Self::send_events), returning what the source refused for
    /// good: the places in `values` each refused request held, in order, with
    /// its status. The source took every other event. A request refused for
    /// anything but its size isn't halved, so its range can hold events the
    /// source would take. An event nested too deeply for the source to decode is
    /// never sent, and is refused alone as `InvalidArgument`.
    ///
    /// # Errors
    ///
    /// The status of a failure that can clear: the source's answer, or the
    /// client's own failure (a dial abandoned at the dial limit, a connection
    /// closed for an unanswered PING) carrying its source error. It stops the
    /// requests after it, and the source holds the events of those before it,
    /// so a resend can duplicate them. A source that took a request and is then
    /// too busy for the next is tried again for up to 2 s first. The source's
    /// refusal of an empty `values` is an error too.
    pub async fn send_events_rejected(
        &self,
        values: &[serde_json::Value],
    ) -> Result<Vec<(Range<usize>, tonic::Status)>, tonic::Status> {
        let mut refused: Vec<(Range<usize>, tonic::Status)> = values
            .iter()
            .enumerate()
            .filter(|(_, value)| !decodes(value))
            .map(|(at, _)| {
                let status = tonic::Status::invalid_argument("nested too deeply to decode");
                (at..at + 1, status)
            })
            .collect();
        // The places of the events to send, empty when that is all of them.
        let mut kept = Vec::new();
        if !refused.is_empty() {
            let mut deep = refused.iter().map(|(held, _)| held.start).peekable();
            kept.extend((0..values.len()).filter(|at| deep.next_if_eq(at).is_none()));
            if kept.is_empty() {
                return Ok(refused);
            }
        }
        let place = |index: usize| kept.get(index).copied().unwrap_or(index);
        let events = |held: &Range<usize>| -> Vec<_> {
            held.clone()
                .map(|index| json_to_event_wrapper(&values[place(index)]))
                .collect()
        };
        let mut client = self.client();
        if let Some(encoding) = tonic_channel::encoding(self.compression.codec) {
            client = client.send_compressed(encoding);
        }
        // The requests still to send, each with the events it holds, last first.
        let mut pending = Vec::new();
        let mut end = values.len() - refused.len();
        for request in requests_within(events(&(0..end)), self.max_request_bytes)
            .into_iter()
            .rev()
        {
            let start = end - request.events.len();
            pending.push((start..end, request));
            end = start;
        }
        let resend_for = match self.send_timeout_ms {
            0 => RESEND_FOR,
            ms => RESEND_FOR.min(Duration::from_millis(ms)),
        };
        let mut is_part_taken = false;
        let mut failures = 0;
        let mut until = None;
        while let Some((held, request)) = pending.pop() {
            let Err(status) = client.push_events(request).await else {
                is_part_taken = true;
                failures = 0;
                continue;
            };
            if held.len() > 1 && refused_for_size(&status) {
                let middle = held.start + held.len() / 2;
                for half in [middle..held.end, held.start..middle] {
                    let events = events(&half);
                    pending.push((half, vector::PushEventsRequest { events }));
                }
            } else if !held.is_empty() && Self::is_permanent_rejection(&status) {
                let places: Vec<usize> = held.map(place).collect();
                for run in places.chunk_by(|a, b| a + 1 == *b) {
                    refused.push((run[0]..run[0] + run.len(), status.clone()));
                }
            } else {
                failures += 1;
                let wait = RESEND.next_delay(failures, None);
                let now = tokio::time::Instant::now();
                let until = *until.get_or_insert(now + resend_for);
                if !is_part_taken || !is_busy(&status) || now + wait > until {
                    return Err(status);
                }
                tokio::time::sleep(wait).await;
                let events = events(&held);
                pending.push((held, vector::PushEventsRequest { events }));
            }
        }
        refused.sort_unstable_by_key(|(held, _)| held.start);
        Ok(refused)
    }

    /// Send records as Vector log events, and hand back the ones no resend can
    /// deliver: nested too deeply to send, or refused by the source for good.
    ///
    /// A payload that parses as a JSON object is sent as it is. Any other
    /// payload (an array, a scalar, text that is not JSON) is sent as an event
    /// with one field, `message`, holding the payload as text. A payload nested
    /// deeper than [`MAX_PARSE_DEPTH`], or an object nested deeper than a source can
    /// decode (32 objects or 48 arrays, fewer where they mix), is never sent: it comes back in the
    /// returned vector, the rest are sent, and the caller drops or
    /// dead-letters what came back. A request refused for anything but its size
    /// comes back whole, so it can hold records the source would take. Nothing
    /// is sent for an empty or entirely deep slice.
    ///
    /// # Errors
    ///
    /// A failure that can clear, as
    /// [`send_events_rejected`](Self::send_events_rejected). The start of the
    /// block may have landed, and the caller holds every record it passed.
    pub async fn send_records(&self, records: &[Record]) -> TransportResult<Vec<Record>> {
        let (events, mut undelivered) = split_records(records);
        if !events.is_empty() {
            let refused = self
                .send_events_rejected(&events)
                .await
                .map_err(|status| push_failed(&status))?;
            if !refused.is_empty() {
                let sent: Vec<usize> = (0..records.len())
                    .filter(|at| undelivered.binary_search(at).is_err())
                    .collect();
                for (held, _) in refused {
                    undelivered.extend_from_slice(&sent[held]);
                }
                undelivered.sort_unstable();
            }
        }
        Ok(undelivered
            .into_iter()
            .map(|at| records[at].clone())
            .collect())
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
    /// - `ResourceExhausted` that says so: the request is over it once
    ///   decompressed, or over a scalo source's `max_batch_records` or whole budget.
    ///
    /// Every other code can clear, so the caller holds the events and sends
    /// them again: `Unavailable` and any other `ResourceExhausted` (the source is down,
    /// busy or shutting down), `DeadlineExceeded` and `Cancelled` (the send
    /// ran out of time, and the source may still take it), and the codes that
    /// name a configuration fault rather than these events (`Unimplemented`,
    /// `PermissionDenied`, `Unauthenticated`), whose events are lost if they
    /// are dropped. A status carrying a source error is the client's own
    /// connection failing, never a refusal.
    #[must_use]
    pub fn is_permanent_rejection(status: &tonic::Status) -> bool {
        refused_for_size(status)
            || std::error::Error::source(status).is_none()
                && matches!(
                    status.code(),
                    tonic::Code::DataLoss | tonic::Code::InvalidArgument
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
            let limit = Duration::from_millis(self.send_timeout_ms);
            request.set_timeout(limit.min(crate::transport::tonic_channel::LONGEST_TIMEOUT));
        }
        let mut client = self.client();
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

fn push_failed(status: &tonic::Status) -> TransportError {
    TransportError::Send(format!("Vector PushEvents failed: {status}"))
}

/// Whether the source answered that it has no room yet. One that held the
/// request past its limit may still deliver it.
fn is_busy(status: &tonic::Status) -> bool {
    std::error::Error::source(status).is_none()
        && status.metadata().get(HOLD_EXPIRED).is_none()
        && matches!(
            status.code(),
            tonic::Code::Unavailable | tonic::Code::ResourceExhausted
        )
}

/// `events` in requests of at most `max_bytes` encoded, in order, with an event
/// over it alone. No events are one empty request.
fn requests_within(
    events: Vec<event::EventWrapper>,
    max_bytes: usize,
) -> Vec<vector::PushEventsRequest> {
    let len = |event: &event::EventWrapper| prost::encoding::message::encoded_len(1, event);
    if events.iter().map(len).sum::<usize>() <= max_bytes {
        return vec![vector::PushEventsRequest { events }];
    }
    let mut requests = Vec::new();
    let mut current = Vec::new();
    let mut bytes = 0;
    for event in events {
        let len = len(&event);
        if bytes + len > max_bytes && !current.is_empty() {
            requests.push(vector::PushEventsRequest {
                events: std::mem::take(&mut current),
            });
            bytes = 0;
        }
        bytes += len;
        current.push(event);
    }
    requests.push(vector::PushEventsRequest { events: current });
    requests
}

/// The events to send for `records`, and the places of the records too deep to
/// parse or for a source to decode.
fn split_records(records: &[Record]) -> (Vec<serde_json::Value>, Vec<usize>) {
    let mut events = Vec::with_capacity(records.len());
    let mut too_deep = Vec::new();
    for (at, record) in records.iter().enumerate() {
        if json_depth_within(&record.payload, DEPTH_THAT_DECODES) {
            events.push(event_of(&record.payload));
            continue;
        }
        let event = json_depth_within(&record.payload, MAX_PARSE_DEPTH)
            .then(|| event_of(&record.payload))
            .filter(decodes);
        match event {
            Some(event) => events.push(event),
            None => too_deep.push(at),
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
    use crate::transport::vector_compat::convert::event_wrapper_to_json;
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

    /// The longest send limit is more than a `grpc-timeout` header can say, so
    /// the header says the most it can.
    #[tokio::test]
    async fn a_health_check_takes_the_longest_send_limit() {
        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let client = VectorCompatClient::connect_lazy_within(&url, u64::MAX).unwrap();
        let health = tokio::time::timeout(Duration::from_secs(20), client.health_check()).await;
        std::assert_matches!(health, Ok(Err(TransportError::Connection(_))));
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

    /// Events go in requests within the limit, in order, one over it alone.
    #[test]
    fn events_are_split_to_the_request_limit() {
        use prost::Message as _;

        let events = |sizes: &[usize]| -> Vec<event::EventWrapper> {
            sizes
                .iter()
                .map(|&size| json_to_event_wrapper(&serde_json::json!({ "m": "x".repeat(size) })))
                .collect()
        };
        let one = vector::PushEventsRequest {
            events: events(&[100]),
        }
        .encoded_len();
        // (case, event sizes, events in each request at a limit of two)
        for (name, sizes, want) in [
            ("none", vec![], vec![0]),
            ("at the limit", vec![100, 100], vec![2]),
            ("one byte over", vec![100, 101], vec![1, 1]),
            ("one over it alone", vec![100, 900, 100, 100], vec![1, 1, 2]),
            ("one over it first", vec![900, 100], vec![1, 1]),
        ] {
            let requests = requests_within(events(&sizes), one * 2);
            let got: Vec<usize> = requests.iter().map(|r| r.events.len()).collect();
            assert_eq!(got, want, "{name}");
            let sent: Vec<_> = requests.into_iter().flat_map(|r| r.events).collect();
            assert_eq!(sent, events(&sizes), "{name}");
        }
    }

    /// A block over a source's message limit, made of records under it, arrives
    /// whole and in order.
    #[tokio::test]
    async fn a_block_over_the_sources_limit_arrives_whole() {
        use crate::transport::TransportBase;
        use crate::transport::grpc::GrpcTransport;

        const LIMIT: usize = 64 * 1024;
        let config = GrpcConfig::server("127.0.0.1:0")
            .with_vector_compat()
            .with_max_message_size(LIMIT);
        let server = GrpcTransport::new(&config).await.expect("server");
        let addr = server.local_addr().expect("server bound");
        let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
            .expect("client")
            .with_max_request_bytes(LIMIT);
        let records: Vec<Record> = (0..20)
            .map(|seq| {
                let payload = serde_json::json!({ "seq": seq, "text": "x".repeat(10_000) });
                record(&serde_json::to_vec(&payload).expect("serialise"))
            })
            .collect();

        let deep = client
            .send_records(&records)
            .await
            .expect("every request fits");
        assert_eq!(deep.len(), 0);
        assert_eq!(
            received(&server, records.len()).await,
            (0..20).collect::<Vec<u64>>()
        );
        let _ = server.close().await;
    }

    /// A push over the source's own limit goes again in halves, gzipped or not,
    /// so one event too large by itself is refused and the rest arrive once.
    #[tokio::test]
    async fn a_push_over_the_sources_own_limit_is_halved() {
        use crate::transport::TransportBase;
        use crate::transport::grpc::GrpcTransport;

        for codec in [Codec::Gzip, Codec::None] {
            let config = GrpcConfig::server("127.0.0.1:0")
                .with_vector_compat()
                .with_max_message_size(4 * 1024);
            let server = GrpcTransport::new(&config).await.expect("server");
            let addr = server.local_addr().expect("server bound");
            let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
                .expect("client")
                .with_compression(Compression::new(codec))
                .expect("a codec the client takes");
            let sizes = [500, 500, 6_000, 500, 500, 500, 500, 500, 500, 500];
            let events: Vec<_> = sizes
                .iter()
                .enumerate()
                .map(|(seq, &size)| serde_json::json!({ "seq": seq, "text": "x".repeat(size) }))
                .collect();

            let refused = client
                .send_events_rejected(&events)
                .await
                .expect("no failure that can clear");
            let [(held, status)] = refused.as_slice() else {
                panic!("{codec:?}: {refused:?}");
            };
            assert_eq!(*held, 2..3, "{codec:?}");
            assert!(
                VectorCompatClient::is_permanent_rejection(status),
                "{codec:?}: a resend can't clear {status:?}"
            );
            let want: Vec<u64> = (0..10).filter(|&seq| seq != 2).collect();
            assert_eq!(received(&server, want.len()).await, want, "{codec:?}");
            let _ = server.close().await;
        }
    }

    /// The `seq` of the next `count` events `server` receives, all within 5 s.
    async fn received(server: &crate::transport::grpc::GrpcTransport, count: usize) -> Vec<u64> {
        use crate::transport::TransportReceiver;

        let mut seen = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while seen.len() < count {
                let batch = server.recv(100).await.expect("recv");
                for record in &batch.records {
                    let event: serde_json::Value =
                        serde_json::from_slice(&record.payload).expect("an event");
                    seen.push(event["seq"].as_u64().expect("a number"));
                }
            }
        })
        .await
        .expect("the events arrive");
        seen
    }

    /// Each event a source takes arrives once and in order, and the refusals name
    /// the rest, whether or not the block was split before it was halved.
    #[tokio::test]
    async fn a_halved_push_names_what_was_refused() {
        // (the most events a push may hold, the event refused for good, the pushes
        // taken before the source is busy, the client's request limit, the events
        // nested too deeply)
        const NEVER: usize = usize::MAX;
        const ALL: usize = MAX_REQUEST_BYTES;
        type Case<'a> = (
            usize,
            usize,
            usize,
            usize,
            &'a [usize],
            &'a [usize],
            Result<&'a [(usize, usize)], tonic::Code>,
        );
        let singles: Vec<(usize, usize)> = (0..10).map(|seq| (seq, seq + 1)).collect();
        let whole: Vec<usize> = (0..10).collect();
        let cases: [Case; 9] = [
            (3, NEVER, NEVER, ALL, &[], &whole, Ok(&[])),
            (3, NEVER, NEVER, 150, &[], &whole, Ok(&[])),
            (3, 4, NEVER, ALL, &[], &[0, 1, 5, 6, 7, 8, 9], Ok(&[(2, 5)])),
            (0, NEVER, NEVER, ALL, &[], &[], Ok(&singles)),
            (
                3,
                NEVER,
                2,
                ALL,
                &[],
                &[0, 1, 2, 3, 4],
                Err(tonic::Code::Unavailable),
            ),
            (10, NEVER, NEVER, ALL, &whole, &[], Ok(&singles)),
            (10, NEVER, NEVER, ALL, &[0, 4, 9], &[1, 2, 3, 5, 6, 7, 8], {
                Ok(&[(0, 1), (4, 5), (9, 10)])
            }),
            (3, 4, NEVER, ALL, &[3], &[0, 1, 5, 6, 7, 8, 9], {
                Ok(&[(2, 3), (3, 4), (4, 5)])
            }),
            (
                3,
                8,
                NEVER,
                ALL,
                &[1, 5],
                &[0, 2, 3, 4, 6, 7],
                Ok(&[(1, 2), (5, 6), (8, 10)]),
            ),
        ];
        for (most, bad, busy_after, max_bytes, deep, taken, want) in cases {
            let source = Picky {
                most,
                bad,
                busy_after,
                busy_for: NEVER,
                holds: false,
                refusals: AtomicUsize::new(0),
                pushes: Arc::default(),
            };
            let pushes = Arc::clone(&source.pushes);
            let addr = serve(source).await;
            let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
                .expect("client")
                .with_max_request_bytes(max_bytes);
            let events: Vec<_> = (0..10)
                .map(|seq| {
                    let nesting = if deep.contains(&seq) { 40 } else { 0 };
                    let mut nested = serde_json::json!(0);
                    for _ in 0..nesting {
                        nested = serde_json::json!({ "a": nested });
                    }
                    serde_json::json!({ "seq": seq, "nested": nested })
                })
                .collect();
            let got: Result<Vec<_>, _> = client
                .send_events_rejected(&events)
                .await
                .map(|refused| {
                    let places = refused.into_iter().map(|(at, _)| (at.start, at.end));
                    places.collect()
                })
                .map_err(|status| status.code());
            let case =
                format!("most {most}, bad {bad}, busy after {busy_after}, {max_bytes}, {deep:?}");
            assert_eq!(got.as_deref(), want.as_ref().copied(), "{case}");
            assert_eq!(pushes.lock().concat(), taken, "{case}");
            if most == 10 {
                let count = pushes.lock().len();
                assert!(count <= 1, "{case}: {count} pushes");
            }
        }
    }

    /// A source that takes the start of a block and has no room for the next
    /// request gets that request again, and each event once. One that held the
    /// request past its limit may have it, so it isn't sent again.
    #[tokio::test]
    async fn a_source_busy_part_way_gets_the_rest_and_no_event_twice() {
        for (holds, taken) in [(false, &[[0], [1], [2], [3]][..]), (true, &[[0], [1]])] {
            let source = Picky {
                most: 10,
                bad: usize::MAX,
                busy_after: 2,
                busy_for: 2,
                holds,
                refusals: AtomicUsize::new(0),
                pushes: Arc::default(),
            };
            let pushes = Arc::clone(&source.pushes);
            let addr = serve(source).await;
            let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
                .expect("client")
                .with_max_request_bytes(1);
            let events = [0, 1, 2, 3].map(|seq| serde_json::json!({ "seq": seq }));

            let sent = client.send_events_rejected(&events).await;

            assert_eq!(sent.is_err(), holds, "{sent:?}");
            assert_eq!(*pushes.lock(), taken, "holds {holds}");
        }
    }

    /// A record the source refuses for good comes back with the deep one, in the
    /// block's order, and the rest are taken once.
    #[tokio::test]
    async fn send_records_returns_what_the_source_refused() {
        let source = Picky {
            most: 1,
            bad: 3,
            busy_after: usize::MAX,
            busy_for: 0,
            holds: false,
            refusals: AtomicUsize::new(0),
            pushes: Arc::default(),
        };
        let pushes = Arc::clone(&source.pushes);
        let addr = serve(source).await;
        let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
            .expect("client");
        let numbered = |seq: usize| record(format!(r#"{{"seq":{seq}}}"#).as_bytes());
        let deep = record(&nested(MAX_PARSE_DEPTH + 1));
        let records = [
            numbered(0),
            deep.clone(),
            numbered(2),
            numbered(3),
            numbered(4),
        ];

        let returned = client.send_records(&records).await.expect("sent");

        assert_eq!(returned, [deep, numbered(3)]);
        assert_eq!(*pushes.lock(), [[0], [2], [4]]);
    }

    /// A Vector source that refuses a push of more than `most` events for its
    /// size and one holding `bad` for good, and is busy after `busy_after` pushes.
    struct Picky {
        most: usize,
        bad: usize,
        busy_after: usize,
        /// The pushes it refuses as busy before it has room again.
        busy_for: usize,
        /// It answers busy after holding the push past its limit.
        holds: bool,
        refusals: AtomicUsize,
        /// The `seq` of each event of each push taken.
        pushes: Arc<parking_lot::Mutex<Vec<Vec<usize>>>>,
    }

    #[tonic::async_trait]
    impl vector::vector_server::Vector for Picky {
        async fn push_events(
            &self,
            request: tonic::Request<vector::PushEventsRequest>,
        ) -> Result<tonic::Response<vector::PushEventsResponse>, tonic::Status> {
            let held: Vec<usize> = request
                .into_inner()
                .events
                .iter()
                .map(|event| {
                    let event = event_wrapper_to_json(event).expect("a log event");
                    serde_json::from_value(event["seq"].clone()).expect("a number")
                })
                .collect();
            if held.len() > self.most {
                return Err(tonic::Status::out_of_range("too large"));
            }
            if held.contains(&self.bad) {
                return Err(tonic::Status::invalid_argument("refused"));
            }
            let mut pushes = self.pushes.lock();
            if pushes.len() == self.busy_after
                && self.refusals.fetch_add(1, Ordering::SeqCst) < self.busy_for
            {
                let mut busy = tonic::Status::unavailable("busy");
                if self.holds {
                    let expired = tonic::metadata::MetadataValue::from(1_u32);
                    busy.metadata_mut().insert(HOLD_EXPIRED, expired);
                }
                return Err(busy);
            }
            pushes.push(held);
            Ok(tonic::Response::new(vector::PushEventsResponse {}))
        }

        async fn health_check(
            &self,
            _request: tonic::Request<vector::HealthCheckRequest>,
        ) -> Result<tonic::Response<vector::HealthCheckResponse>, tonic::Status> {
            Err(tonic::Status::unimplemented("not asked"))
        }
    }

    /// A failure that can clear stops the requests after it. A refusal doesn't,
    /// and is the answer once the rest were sent.
    #[tokio::test]
    async fn a_refused_request_leaves_the_rest_sent() {
        for (code, pushes) in [
            (tonic::Code::InvalidArgument, 3),
            (tonic::Code::Unavailable, 1),
        ] {
            let (addr, seen) = refusing_source(code).await;
            let client = VectorCompatClient::connect_lazy_within(&format!("http://{addr}"), 5_000)
                .expect("client")
                .with_max_request_bytes(1);
            let events = [1, 2, 3].map(|seq| serde_json::json!({ "seq": seq }));
            let status = client.send_events_status(&events).await;
            assert_eq!(status.expect_err("every push is refused").code(), code);
            assert_eq!(seen.load(Ordering::SeqCst), pushes, "{code:?}");
            let none = client.send_events_status(&[]).await;
            assert_eq!(none.expect_err("an empty push too").code(), code);
        }
    }

    /// A Vector source that answers every push with a status of this code, and
    /// counts them.
    struct Refusing(tonic::Code, Arc<AtomicUsize>);

    #[tonic::async_trait]
    impl vector::vector_server::Vector for Refusing {
        async fn push_events(
            &self,
            _request: tonic::Request<vector::PushEventsRequest>,
        ) -> Result<tonic::Response<vector::PushEventsResponse>, tonic::Status> {
            self.1.fetch_add(1, Ordering::SeqCst);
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

    /// Serve [`Refusing`] with `code` on a loopback port, with its count.
    async fn refusing_source(code: tonic::Code) -> (std::net::SocketAddr, Arc<AtomicUsize>) {
        let seen = Arc::new(AtomicUsize::new(0));
        (serve(Refusing(code, Arc::clone(&seen))).await, seen)
    }

    /// Serve `source` on a loopback port.
    async fn serve(source: impl vector::vector_server::Vector) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        // The client sends gzip, as Vector's source accepts it.
        let service = vector::vector_server::VectorServer::new(source)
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
            let (addr, _) = refusing_source(code).await;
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
        // Parses, and no source decodes it as an event.
        let undecodable = [br#"{"a":"#.as_slice(), &nested(50), b"}"].concat();
        let records = [
            record(&undecodable),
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
            too_deep.iter().map(|&at| &records[at]).collect::<Vec<_>>(),
            [&record(&undecodable), &record(&deep)],
            "the deep payloads are named"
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
