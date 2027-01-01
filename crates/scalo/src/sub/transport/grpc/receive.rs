// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/receive.rs
// Purpose:   Records over gRPC, into the transport's queue or an app's own handler
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use axum::{BoxError, Router};
use bytes::{Bytes, BytesMut};
use http::HeaderMap;
use http_body_util::BodyExt as _;
use tonic::metadata::MetadataMap;
use tonic::{Extensions, Request, Response, Status};
use tower_http::timeout::{DeadlineBody, RequestBodyDeadlineLayer, TimeoutError};

use super::bounded::{DEFAULT_MAX_BATCH_RECORDS, Limits, take_decoded};
use super::{batch, proto, sender_deadline};
use crate::http_server::{Asked, Cause, Refusal, Service, ServiceLimits};
use crate::transport::in_flight::InFlight;
use crate::transport::queue_bytes::record_bytes;
use crate::transport::types::PayloadFormat;
use crate::transport::work_batch::{Header, Record, RecordMeta};

/// A request with fewer bytes than this is copied off the buffer it came in,
/// which is 8 KiB at least and stays whole while any slice of it is held.
pub(super) const OWN_BELOW: usize = 4096;

/// The records of one request, whichever protocol brought them.
#[derive(Debug)]
#[non_exhaustive]
pub struct RecordRequest {
    /// The records, in the order they were sent.
    pub records: Vec<Record>,
    /// What they hold in memory: payloads, keys and headers.
    pub bytes: u64,
    /// The request's own headers.
    pub headers: HeaderMap,
    /// What a sign-in or a layer left for the handler.
    pub extensions: Extensions,
    /// How long the sender waits for an answer, by its `grpc-timeout`.
    pub sender_deadline: Option<Duration>,
    /// The memory reserved for the records, given back when this drops. Move it
    /// out to keep them counted for longer.
    pub in_flight: InFlight,
}

impl RecordRequest {
    pub(crate) fn new(records: Vec<Record>, metadata: MetadataMap, extensions: Extensions) -> Self {
        let held = |r: &Record| record_bytes(r.key.as_deref(), &r.payload, &r.headers);
        Self {
            bytes: records.iter().map(held).sum(),
            records,
            sender_deadline: sender_deadline(&metadata),
            headers: metadata.into_headers(),
            extensions,
            in_flight: InFlight::uncounted(),
        }
    }

    /// With what the message was decoded in cut to what the records keep.
    /// `is_shared` where they are slices of that message.
    pub(crate) fn held(mut self, is_shared: bool) -> Result<Self, Status> {
        /// An `Arc<str>`'s two counts and its text, to the next word.
        const fn shared(text: &str) -> usize {
            const WORD: usize = size_of::<usize>();
            (2 * WORD + text.len()).next_multiple_of(WORD)
        }
        let Some(decoded) = take_decoded() else {
            return Ok(self);
        };
        let mut own = 0;
        let mut kept = self.records.capacity() * size_of::<Record>();
        for record in &self.records {
            kept += record.headers.capacity() * size_of::<Header>();
            kept += record.key.as_ref().map_or(0, |key| shared(key));
            own += record.payload.len();
            for (name, value) in &record.headers {
                kept += shared(name);
                own += value.len();
            }
        }
        // An empty payload or value sent as a field holds the buffer as any other does.
        kept += if is_shared { buffer(decoded.len) } else { own };
        self.in_flight = decoded.keep(kept)?;
        Ok(self)
    }

    /// Copy the bytes of a small request, or of a compressed one, off the buffer they
    /// came in.
    fn owned(mut self) -> Result<Self, Status> {
        if self.bytes < OWN_BELOW as u64 {
            slices(&mut self.records).for_each(|bytes| *bytes = Bytes::copy_from_slice(bytes));
        } else if is_compressed(&self.headers) {
            let len = slices(&mut self.records).map(|bytes| bytes.len()).sum();
            let mut copies = BytesMut::with_capacity(len);
            for bytes in slices(&mut self.records) {
                copies.extend_from_slice(bytes);
                *bytes = copies.split().freeze();
            }
        } else {
            return self.held(true);
        }
        self.held(false)
    }
}

/// Each payload and header value of `records`.
fn slices(records: &mut [Record]) -> impl Iterator<Item = &mut Bytes> {
    records.iter_mut().flat_map(|record| {
        let values = record.headers.iter_mut().map(|(_, value)| value);
        std::iter::once(&mut record.payload).chain(values)
    })
}

/// Whether the request's messages can be compressed. tonic decompresses one into a buffer
/// sized from its compressed length, which nothing here can see.
fn is_compressed(headers: &HeaderMap) -> bool {
    let coding = headers.get("grpc-encoding");
    coding.is_some_and(|coding| coding != "identity")
}

/// The most a buffer tonic read a plain message of `len` bytes into takes. It starts at
/// 8 KiB and doubles for the HTTP/2 frame that brings the length, then again for the
/// message beside that frame.
fn buffer(len: usize) -> usize {
    const HEAD: usize = 5;
    const FRAME: usize = 16 * 1024;
    if HEAD + 2 * len <= FRAME {
        FRAME
    } else {
        (len + FRAME).max(2 * FRAME)
    }
}

/// Where a protocol's service puts its requests.
pub(crate) trait Take: Send + Sync + 'static {
    /// Turn a request down before its records are made.
    fn shed(&self) -> Result<(), Status> {
        Ok(())
    }

    /// `Ok` once the sender can forget the records.
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Status>> + Send;

    /// What a health check is told.
    fn is_ready(&self) -> bool {
        true
    }
}

/// The native service, reading every encoding this build compiles, within
/// `max_message_size` both ways. An answer is one number, and an encoder costs
/// more than the rest of a small request, so none is compressed.
pub(super) fn native_server<T: Take>(
    to: T,
    max_message_size: usize,
) -> proto::transport_server::TransportServer<Native<T>> {
    let mut server = proto::transport_server::TransportServer::new(Native(to))
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size);
    for &encoding in crate::transport::tonic_channel::ACCEPTED_ENCODINGS {
        server = server.accept_compressed(encoding);
    }
    server
}

/// The native protocol, `scalo.transport.v1.Transport`.
pub(super) struct Native<T>(T);

#[tonic::async_trait]
impl<T: Take> proto::transport_server::Transport for Native<T> {
    async fn push(
        &self,
        request: Request<proto::PushRequest>,
    ) -> Result<Response<proto::PushResponse>, Status> {
        self.0.shed()?;
        let (metadata, extensions, mut push) = request.into_parts();
        #[cfg(feature = "transport-trace")]
        trace(
            push.metadata
                .get(crate::transport::propagation::TRACEPARENT_HEADER)
                .map(String::as_str),
        );
        // Else it keeps the buffer it came in, or a request it is little of.
        let len = push.payload.len();
        let is_copied = len < OWN_BELOW
            || len < prost::Message::encoded_len(&push) / 2
            || is_compressed(metadata.as_ref());
        if is_copied {
            push.payload = Bytes::copy_from_slice(&push.payload);
        }
        let format = if push.format == i32::from(proto::Format::Auto) {
            PayloadFormat::detect(&push.payload)
        } else {
            batch::format_from_proto(push.format)
        };
        let record = Record {
            key: push.metadata.remove("topic").map(Arc::from),
            payload: push.payload,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format,
            },
        };
        // The record is counted without it.
        drop(push.metadata);
        let request = RecordRequest::new(vec![record], metadata, extensions);
        self.0.take(request.held(!is_copied)?).await?;
        Ok(Response::new(proto::PushResponse { accepted: 1 }))
    }

    async fn route_batch(
        &self,
        request: Request<proto::Batch>,
    ) -> Result<Response<proto::BatchAck>, Status> {
        self.0.shed()?;
        let (metadata, extensions, batch) = request.into_parts();
        #[cfg(feature = "transport-trace")]
        trace(
            metadata
                .get(crate::transport::propagation::TRACEPARENT_HEADER)
                .and_then(|value| value.to_str().ok()),
        );
        // The payloads are slices of the message, and none is parsed.
        let mut records = batch::proto_batch_to_records(batch);
        for record in &mut records {
            // Auto is a sender that named no format.
            if record.metadata.format == PayloadFormat::Auto {
                record.metadata.format = PayloadFormat::detect(&record.payload);
            }
        }
        let accepted = records.len() as u64;
        let request = RecordRequest::new(records, metadata, extensions);
        self.0.take(request.owned()?).await?;
        Ok(Response::new(proto::BatchAck { accepted }))
    }

    async fn health_check(
        &self,
        _request: Request<proto::HealthCheckRequest>,
    ) -> Result<Response<proto::HealthCheckResponse>, Status> {
        let status = if self.0.is_ready() {
            proto::ServingStatus::Serving
        } else {
            proto::ServingStatus::NotServing
        };
        Ok(Response::new(proto::HealthCheckResponse {
            status: status.into(),
        }))
    }
}

/// Put a sender's W3C trace context on the request's span.
#[cfg(feature = "transport-trace")]
fn trace(traceparent: Option<&str>) {
    let is_valid = crate::transport::propagation::is_valid_traceparent;
    if let Some(traceparent) = traceparent.filter(|value| is_valid(value)) {
        tracing::Span::current().record("traceparent", traceparent);
    }
}

/// Takes the records of each request, whichever protocol brought them.
///
/// One handler can serve several [`RecordService`]s, each given an `Arc` of
/// it.
pub trait RecordHandler: Send + Sync + 'static {
    /// Take the records, of which there is at least one. `Ok` tells the
    /// sender to forget them, so return it once they are safe. A
    /// [`Refusal`] says what the sender does with them instead.
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send;

    /// What a sender's health check is told. Default `true`.
    fn is_ready(&self) -> bool {
        true
    }
}

impl<H: RecordHandler> RecordHandler for Arc<H> {
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send {
        H::take(self, request)
    }

    fn is_ready(&self) -> bool {
        H::is_ready(self)
    }
}

/// A gRPC protocol of records, as a [`Service`] that hands them to an app's
/// [`RecordHandler`].
///
/// ```rust,ignore
/// let handler = Arc::new(Store::new());
/// HttpServer::new(config)
///     .service(RecordService::native(Arc::clone(&handler)))
///     .service(RecordService::vector(handler))
///     .serve(Router::new())
///     .await?;
/// ```
///
/// It lets anyone in. To sign senders in, wrap it: pass `name`, `limits` and
/// `refuse` on, and give `Arc::new(self.0.clone()).routes()` as the routes.
pub struct RecordService<H> {
    handler: Arc<H>,
    protocol: Protocol,
    limits: ServiceLimits,
    max_entries: usize,
}

#[derive(Debug, Clone, Copy)]
enum Protocol {
    Native,
    #[cfg(feature = "transport-grpc-vector-compat")]
    Vector,
}

impl<H> Clone for RecordService<H> {
    fn clone(&self) -> Self {
        Self {
            handler: Arc::clone(&self.handler),
            protocol: self.protocol,
            limits: self.limits.clone(),
            max_entries: self.max_entries,
        }
    }
}

impl<H: RecordHandler> RecordService<H> {
    /// Records from a [`GrpcTransport`](crate::transport::GrpcTransport).
    pub fn native(handler: H) -> Self {
        Self::new(handler, Protocol::Native)
    }

    /// Events from Vector's own `vector` sink, each as JSON. Metric events
    /// are skipped and counted.
    #[cfg(feature = "transport-grpc-vector-compat")]
    pub fn vector(handler: H) -> Self {
        Self::new(handler, Protocol::Vector)
    }

    fn new(handler: H, protocol: Protocol) -> Self {
        Self {
            handler: Arc::new(handler),
            protocol,
            limits: ServiceLimits {
                max_body_bytes: 16 * 1024 * 1024,
                ..ServiceLimits::default()
            },
            max_entries: DEFAULT_MAX_BATCH_RECORDS,
        }
    }

    /// In place of 16 MiB a message and the other defaults. tonic reads the body,
    /// so `budget` counts a message from when it is whole, before it is decoded.
    #[must_use]
    pub fn with_limits(mut self, limits: ServiceLimits) -> Self {
        self.limits = limits;
        self
    }

    /// The records, headers and other list entries a message can have, in place of
    /// 1,000,000. `0` is any number.
    #[must_use]
    pub fn with_max_entries(mut self, max_entries: usize) -> Self {
        self.max_entries = max_entries;
        self
    }
}

/// tonic answers an error it doesn't know with `UNKNOWN`, and a sender gives up on
/// that after a while. The records of a late message are good.
fn late(error: BoxError) -> BoxError {
    if error.is::<TimeoutError>() {
        Status::unavailable("the message took longer than body_timeout").into()
    } else {
        error
    }
}

impl<H: RecordHandler> Service for RecordService<H> {
    fn name(&self) -> &'static str {
        match self.protocol {
            Protocol::Native => "grpc",
            #[cfg(feature = "transport-grpc-vector-compat")]
            Protocol::Vector => "vector",
        }
    }

    fn routes(self: Arc<Self>) -> Router {
        let max = self.limits.max_body_bytes;
        let to = Self::clone(&self);
        let routes = tonic::service::Routes::from(Router::new());
        let routes = match self.protocol {
            Protocol::Native => routes.add_service(native_server(to, max)),
            #[cfg(feature = "transport-grpc-vector-compat")]
            Protocol::Vector => {
                use crate::transport::vector_compat::source::{Events, vector_server};
                routes.add_service(vector_server(Events(to), max))
            }
        };
        let limits = Limits::new(self.max_entries, Some(self.limits.budget.clone()));
        let routes = routes.into_axum_router().layer(limits);
        match self.limits.body_timeout {
            None => routes,
            Some(limit) => routes.layer(
                tower::ServiceBuilder::new()
                    .layer(RequestBodyDeadlineLayer::new(limit))
                    .map_request(|request: http::Request<DeadlineBody<_>>| {
                        request.map(|body: DeadlineBody<axum::body::Body>| body.map_err(late))
                    }),
            ),
        }
    }

    fn limits(&self) -> ServiceLimits {
        self.limits.clone()
    }

    fn refuse(&self, asked: &Asked, refusal: &Refusal) -> axum::response::Response {
        let mut response = refusal.answer(asked);
        // A push that needs more than the budget may be of events that each fit, and a
        // Vector client can't send fewer. It keeps them after RESOURCE_EXHAUSTED.
        let is_kept = !matches!(self.protocol, Protocol::Native)
            && refusal.counted_as() == Some("in_flight_bytes");
        if refusal.cause() == Cause::TooLarge && asked.is_grpc() && !is_kept {
            // Both senders send the same records again after RESOURCE_EXHAUSTED.
            let code = http::HeaderValue::from(tonic::Code::OutOfRange as i32);
            response.headers_mut().insert("grpc-status", code);
        }
        response
    }
}

impl<H: RecordHandler> Take for RecordService<H> {
    async fn take(&self, request: RecordRequest) -> Result<(), Status> {
        if request.records.is_empty() {
            return Ok(());
        }
        Ok(self.handler.take(request).await?)
    }

    fn is_ready(&self) -> bool {
        self.handler.is_ready()
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Buf as _, BufMut as _};

    use super::*;

    /// The buffer grows as tonic 0.14's decoder grows it.
    #[test]
    fn a_kept_message_counts_the_whole_buffer_it_is_in() {
        const HEAD: usize = 5;
        let frame = vec![0; 16 * 1024];
        for len in (0..70_000).step_by(7).chain(8_180..8_200) {
            let first = frame.len().min(HEAD + len);
            let mut read = BytesMut::with_capacity(8 * 1024);
            read.put(&frame[..first]);
            read.advance(HEAD);
            read.reserve(len);
            let (whole, counted) = (HEAD + read.capacity(), buffer(len));
            assert!(whole <= counted, "{len}: {whole} over {counted}");
            assert!(counted <= 2 * whole, "{len}: {counted} for {whole}");
        }
    }
}
