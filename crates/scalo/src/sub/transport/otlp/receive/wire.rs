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

use std::pin::Pin;
use std::task::{Context, Poll};

use axum::body::Body;
use axum::response::{IntoResponse, Response};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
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
use crate::compression::Codec;
use crate::http_server::service::is_grpc_media;
use crate::http_server::whole::GRPC_PREFIX as PREFIX;
use crate::http_server::{Asked, Refusal};

/// The most of an answer's text that is sent, in bytes.
const MAX_MESSAGE_BYTES: usize = 1024;

/// How a request came, and so how it is answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Protocol {
    Grpc,
    Http(OtlpEncoding),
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
    crate::http_server::service::media_type(headers.get(CONTENT_TYPE)?)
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
    /// The protocol to answer `asked` in, JSON for a media type it doesn't read.
    pub(super) fn of(asked: &Asked) -> Self {
        // By the route too, since gRPC's media type is one `/v1/logs` turns down.
        let is_grpc = asked.media_type().is_some_and(is_grpc_media);
        if is_grpc && asked.uri().path().starts_with("/opentelemetry.") {
            return Self::Grpc;
        }
        let is_protobuf = asked
            .media_type()
            .is_some_and(|media| media.eq_ignore_ascii_case("application/x-protobuf"));
        Self::Http(if is_protobuf {
            OtlpEncoding::Protobuf
        } else {
            OtlpEncoding::Json
        })
    }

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

    /// The message in `body` and what compresses it, `codec` being the coding
    /// the headers name. One gRPC call has one message.
    pub(super) fn message(self, mut body: Bytes, codec: Codec) -> Result<(Bytes, Codec), Refusal> {
        if self != Self::Grpc {
            return Ok((body, codec));
        }
        let invalid = |text: &'static str| Refusal::invalid(text);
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
        let (code, status) = refusal.codes();
        let code = Code::from(i32::from(code));
        let message = cut(refusal.message());
        let mut response = match self {
            Self::Grpc => match refusal.wait() {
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
                refusal.add_http_headers(response.headers_mut());
                response
            }
        };
        if self == Self::Grpc {
            refusal.add_codings(response.headers_mut());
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
