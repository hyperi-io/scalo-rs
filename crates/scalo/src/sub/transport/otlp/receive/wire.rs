// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/wire.rs
// Purpose:   OTLP requests read and answered over gRPC and HTTP
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The two ways an export request travels. A gRPC unary call is read here, its
//! 5-byte prefix included, because tonic decompresses and decodes a message
//! before a byte budget can refuse it.

use std::borrow::Cow;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use http::header::{CONTENT_TYPE, HeaderName, RETRY_AFTER, WWW_AUTHENTICATE};
use http::{HeaderMap, HeaderValue, StatusCode};
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceResponse,
};
use prost::Message as _;
use tonic::Code;
use tonic_types::{ErrorDetails, StatusExt as _};

use super::decode::{OtlpEncoding, OtlpSignal};
use super::service::CODINGS;
use crate::compression::Codec;
use crate::transport::in_flight::{BytesKind, InFlight, InFlightBudget, NoRoom};

/// The compressed flag and the length before a gRPC message.
const PREFIX: usize = 5;

/// The most of an answer's text that is sent, in bytes.
const MAX_MESSAGE_BYTES: usize = 1024;

/// What a part of a body takes beside its bytes: its handle, in a list that
/// doubles as it grows, and its framing in the connection's read buffer.
pub(super) const PART_BYTES: usize = 128;

/// How a request came, and so how it is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Protocol {
    Grpc,
    Http(OtlpEncoding),
}

/// A request that isn't handed to the app, or that the app turned down.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Refusal {
    /// Send it again, after this long when the receiver knows.
    Busy {
        message: Cow<'static, str>,
        after: Option<Duration>,
    },
    /// Fewer records a request would do.
    TooLarge(String),
    /// It can never be taken.
    Invalid(String),
    /// No good credential.
    Unauthenticated,
    /// A coding or media type this receiver doesn't read.
    Unsupported(String),
}

/// An answer that took the records, or some of them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Taken {
    /// Records turned down, and why.
    pub(super) rejected: usize,
    pub(super) message: String,
}

/// The media type `headers` name, without its parameters.
fn content_type(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(CONTENT_TYPE)?.to_str().ok()?;
    Some(value.split(';').next()?.trim())
}

/// Whether `headers` are a gRPC call's with protobuf messages.
pub(super) fn is_grpc(headers: &HeaderMap) -> bool {
    content_type(headers).is_some_and(|media| {
        media.eq_ignore_ascii_case("application/grpc")
            || media.eq_ignore_ascii_case("application/grpc+proto")
    })
}

/// `text` cut to [`MAX_MESSAGE_BYTES`].
fn cut(text: &str) -> &str {
    &text[..text.floor_char_boundary(MAX_MESSAGE_BYTES)]
}

/// Add an app's `headers` to `response`, less those that are the protocol's.
fn add_headers(response: &mut Response, mut headers: HeaderMap) {
    for name in [
        "connection",
        "content-encoding",
        "content-length",
        "grpc-encoding",
        "grpc-message",
        "grpc-status",
        "grpc-status-details-bin",
        "trailer",
        "transfer-encoding",
    ] {
        headers.remove(name);
    }
    for name in response.headers().keys() {
        headers.remove(name);
    }
    response.headers_mut().extend(headers);
}

impl Protocol {
    /// The protocol of an HTTP request with `headers`, by its content type.
    pub(super) fn of_http(headers: &HeaderMap) -> Option<Self> {
        let media = content_type(headers)?;
        if media.eq_ignore_ascii_case("application/x-protobuf") {
            Some(Self::Http(OtlpEncoding::Protobuf))
        } else if media.eq_ignore_ascii_case("application/json") {
            Some(Self::Http(OtlpEncoding::Json))
        } else {
            None
        }
    }

    pub(super) const fn encoding(self) -> OtlpEncoding {
        match self {
            Self::Grpc => OtlpEncoding::Protobuf,
            Self::Http(encoding) => encoding,
        }
    }

    /// The header naming the body's compression.
    pub(super) fn coding_header(self) -> HeaderName {
        match self {
            Self::Grpc => HeaderName::from_static("grpc-encoding"),
            Self::Http(_) => http::header::CONTENT_ENCODING,
        }
    }

    /// The bytes a body can have beside its message.
    const fn overhead(self) -> usize {
        match self {
            Self::Grpc => PREFIX,
            Self::Http(_) => 0,
        }
    }

    /// The message in `body` and what compresses it, `codec` being the coding
    /// the headers name. One gRPC call has one message.
    pub(super) fn message(self, mut body: Bytes, codec: Codec) -> Result<(Bytes, Codec), Refusal> {
        if self != Self::Grpc {
            return Ok((body, codec));
        }
        let invalid = |text: &str| Refusal::Invalid(text.to_string());
        if body.len() < PREFIX {
            return Err(invalid("the gRPC message is cut short"));
        }
        let codec = match body.get_u8() {
            0 => Codec::None,
            1 if codec != Codec::None => codec,
            1 => return Err(invalid("a compressed gRPC message names no grpc-encoding")),
            _ => return Err(invalid("the gRPC message has an unknown flag")),
        };
        if body.get_u32() as usize != body.len() {
            return Err(invalid("the call doesn't have exactly one gRPC message"));
        }
        Ok((body, codec))
    }

    /// The answer to a request for `signal` that was taken, with the app's
    /// `headers`.
    pub(super) fn taken(self, signal: OtlpSignal, taken: &Taken, headers: HeaderMap) -> Response {
        let mut response = match self {
            Self::Grpc => {
                let message = encode(signal, taken, OtlpEncoding::Protobuf);
                let mut framed = BytesMut::with_capacity(PREFIX + message.len());
                framed.put_u8(0);
                framed.put_u32(u32::try_from(message.len()).unwrap_or(u32::MAX));
                framed.put_slice(&message);
                let body = GrpcBody {
                    message: Some(framed.freeze()),
                    is_ended: false,
                };
                let content_type = HeaderValue::from_static("application/grpc");
                ([(CONTENT_TYPE, content_type)], Body::new(body)).into_response()
            }
            Self::Http(encoding) => {
                let content_type = HeaderValue::from_static(media_type(encoding));
                let body = encode(signal, taken, encoding);
                ([(CONTENT_TYPE, content_type)], body).into_response()
            }
        };
        add_headers(&mut response, headers);
        response
    }

    /// The answer to a request that was turned down, with the app's `headers`.
    pub(super) fn refused(self, refusal: &Refusal, headers: HeaderMap) -> Response {
        let (code, status) = match refusal {
            Refusal::Busy { .. } => (Code::Unavailable, StatusCode::SERVICE_UNAVAILABLE),
            // Without a retry delay OTLP takes this as final. OUT_OF_RANGE is
            // sent again for ever.
            Refusal::TooLarge(_) => (Code::ResourceExhausted, StatusCode::PAYLOAD_TOO_LARGE),
            Refusal::Invalid(_) => (Code::InvalidArgument, StatusCode::BAD_REQUEST),
            Refusal::Unauthenticated => (Code::Unauthenticated, StatusCode::UNAUTHORIZED),
            Refusal::Unsupported(_) => (Code::Unimplemented, StatusCode::UNSUPPORTED_MEDIA_TYPE),
        };
        let message: &str = match refusal {
            Refusal::Busy { message, .. } => message,
            Refusal::TooLarge(text) | Refusal::Invalid(text) | Refusal::Unsupported(text) => text,
            Refusal::Unauthenticated => "a bearer token this receiver takes is needed",
        };
        let message = cut(message);
        let after = match refusal {
            Refusal::Busy { after, .. } => *after,
            _ => None,
        };
        let mut response = match self {
            Self::Grpc => match after {
                Some(after) => {
                    let details = ErrorDetails::with_retry_info(Some(after));
                    tonic::Status::with_error_details(code, message, details)
                }
                None => tonic::Status::new(code, message),
            }
            .into_http(),
            Self::Http(encoding) => {
                let body = match encoding {
                    OtlpEncoding::Protobuf => tonic_types::Status {
                        code: code as i32,
                        message: message.to_string(),
                        details: Vec::new(),
                    }
                    .encode_to_vec(),
                    OtlpEncoding::Json => {
                        serde_json::json!({"code": code as i32, "message": message})
                            .to_string()
                            .into_bytes()
                    }
                };
                let content_type = HeaderValue::from_static(media_type(encoding));
                let mut response = (status, [(CONTENT_TYPE, content_type)], body).into_response();
                if let Some(after) = after {
                    let part = u64::from(after.subsec_nanos() > 0);
                    let secs = after.as_secs().saturating_add(part);
                    response
                        .headers_mut()
                        .insert(RETRY_AFTER, HeaderValue::from(secs));
                }
                if *refusal == Refusal::Unauthenticated {
                    let scheme = HeaderValue::from_static("Bearer");
                    response.headers_mut().insert(WWW_AUTHENTICATE, scheme);
                }
                response
            }
        };
        if matches!((self, refusal), (Self::Grpc, Refusal::Unsupported(_))) {
            let codings = HeaderValue::from_static(CODINGS);
            response
                .headers_mut()
                .insert("grpc-accept-encoding", codings);
        }
        add_headers(&mut response, headers);
        response
    }
}

const fn media_type(encoding: OtlpEncoding) -> &'static str {
    match encoding {
        OtlpEncoding::Protobuf => "application/x-protobuf",
        OtlpEncoding::Json => "application/json",
    }
}

/// The export response for `signal`: empty, or naming what was turned down.
fn encode(signal: OtlpSignal, taken: &Taken, encoding: OtlpEncoding) -> Vec<u8> {
    let is_partial = *taken != Taken::default();
    let rejected = i64::try_from(taken.rejected).unwrap_or(i64::MAX);
    let error_message = cut(&taken.message).to_string();
    if encoding == OtlpEncoding::Json {
        let count = match signal {
            OtlpSignal::Logs => "rejectedLogRecords",
            OtlpSignal::Metrics => "rejectedDataPoints",
            OtlpSignal::Traces => "rejectedSpans",
        };
        // Protobuf's JSON has a 64-bit number as a string.
        let answer = if is_partial {
            serde_json::json!({
                "partialSuccess": {count: rejected.to_string(), "errorMessage": error_message}
            })
        } else {
            serde_json::json!({})
        };
        return answer.to_string().into_bytes();
    }
    match signal {
        OtlpSignal::Logs => {
            let partial_success = is_partial.then_some(ExportLogsPartialSuccess {
                rejected_log_records: rejected,
                error_message,
            });
            ExportLogsServiceResponse { partial_success }.encode_to_vec()
        }
        OtlpSignal::Metrics => {
            let partial_success = is_partial.then_some(ExportMetricsPartialSuccess {
                rejected_data_points: rejected,
                error_message,
            });
            ExportMetricsServiceResponse { partial_success }.encode_to_vec()
        }
        OtlpSignal::Traces => {
            let partial_success = is_partial.then_some(ExportTracePartialSuccess {
                rejected_spans: rejected,
                error_message,
            });
            ExportTraceServiceResponse { partial_success }.encode_to_vec()
        }
    }
}

/// `body` whole, its bytes reserved from `budget` as they arrive, so a slow or
/// false `Content-Length` holds no more than was sent.
pub(super) async fn read_body(
    protocol: Protocol,
    mut body: Body,
    max_bytes: usize,
    budget: &InFlightBudget,
) -> Result<(Bytes, InFlight), Refusal> {
    let most = max_bytes.saturating_add(protocol.overhead());
    // Nothing always fits.
    let mut held = budget.try_reserve(0).ok_or_else(out_of_memory)?;
    let mut parts: Vec<Bytes> = Vec::new();
    let mut read = 0_usize;
    loop {
        let frame = std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await;
        let data = match frame {
            None => break,
            Some(Err(e)) => return Err(broken_off(&e)),
            Some(Ok(frame)) => match frame.into_data() {
                Ok(data) => data,
                Err(_trailers) => continue,
            },
        };
        if data.is_empty() {
            continue;
        }
        if read + data.len() > most {
            let text = format!("a request over max_body_bytes ({max_bytes})");
            return Err(too_large("body_bytes", &text));
        }
        reserve(&mut held, data.len() + PART_BYTES, BytesKind::Arrived)?;
        read += data.len();
        parts.push(data);
    }
    let body = match parts.len() {
        0 => Bytes::new(),
        1 => parts.swap_remove(0),
        _ => {
            // Joined once, with the copy reserved until the parts go.
            reserve(&mut held, read, BytesKind::ToAllocate)?;
            let mut whole = Vec::new();
            whole.try_reserve_exact(read).map_err(|_| out_of_memory())?;
            for part in parts {
                whole.extend_from_slice(&part);
            }
            Bytes::from(whole)
        }
    };
    held.shrink_to(read);
    Ok((body, held))
}

/// The answer to a body that ended in `error`: a limit the app's server put in
/// front, which fewer records keep to, or a connection that went.
fn broken_off(error: &axum::Error) -> Refusal {
    let error: &(dyn std::error::Error + 'static) = error;
    let mut causes = std::iter::successors(Some(error), |error| error.source());
    if causes.any(|cause| cause.is::<http_body_util::LengthLimitError>()) {
        return too_large("body_bytes", "a request over the server's body limit");
    }
    tracing::debug!(%error, "an OTLP request's body broke off");
    Refusal::Busy {
        message: "the body broke off: send it again".into(),
        after: None,
    }
}

/// Reserve `bytes` more for a request.
pub(super) fn reserve(held: &mut InFlight, bytes: usize, kind: BytesKind) -> Result<(), Refusal> {
    held.grow(bytes, kind).map_err(|no_room| match no_room {
        NoRoom::Now { message, after } => busy_for_bytes(message, after),
        NoRoom::Never { message } => too_large("in_flight_bytes", &message),
    })
}

/// The answer to a request the byte budget has no room for, counted as shed.
fn busy_for_bytes(message: Cow<'static, str>, after: Option<Duration>) -> Refusal {
    super::service::shed("in_flight_bytes");
    Refusal::Busy {
        message,
        after: Some(after.unwrap_or(Duration::from_secs(1))),
    }
}

/// The answer to a request the allocator has no room for.
pub(super) fn out_of_memory() -> Refusal {
    busy_for_bytes("the receiver is out of memory: send it again".into(), None)
}

/// The answer to a request over the limit `reason` names, counted.
pub(super) fn too_large(reason: &'static str, text: &str) -> Refusal {
    count_too_large(reason);
    Refusal::TooLarge(format!("too large: {text}"))
}

pub(super) fn count_too_large(reason: &'static str) {
    metrics::counter!(
        "transport_message_too_large_total",
        "transport" => "otlp",
        "reason" => reason
    )
    .increment(1);
}

/// A gRPC answer's one message, then the trailers that say it is whole.
struct GrpcBody {
    message: Option<Bytes>,
    is_ended: bool,
}

impl HttpBody for GrpcBody {
    type Data = Bytes;
    type Error = std::convert::Infallible;

    fn poll_frame(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let this = self.get_mut();
        if let Some(message) = this.message.take() {
            return Poll::Ready(Some(Ok(Frame::data(message))));
        }
        if std::mem::replace(&mut this.is_ended, true) {
            return Poll::Ready(None);
        }
        let mut trailers = HeaderMap::with_capacity(1);
        trailers.insert("grpc-status", HeaderValue::from_static("0"));
        Poll::Ready(Some(Ok(Frame::trailers(trailers))))
    }

    fn is_end_stream(&self) -> bool {
        self.is_ended
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.message.as_ref().map_or(0, |m| m.len() as u64))
    }
}
