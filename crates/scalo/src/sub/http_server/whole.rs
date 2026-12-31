// Project:   scalo
// File:      crates/scalo/src/sub/http_server/whole.rs
// Purpose:   A request's body read whole and decompressed, within a memory budget
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io;
use std::pin::Pin;
use std::sync::{Arc, LazyLock};

use axum::body::Body;
use axum::extract::{FromRequest, Request};
use bytes::Bytes;
use http::request::Parts;
use http::{HeaderMap, HeaderName};
use hyper::body::Body as _;

use super::plain_size::{decoder_needs, named_size, takes_one_buffer};
use super::service::{Refusal, ServiceLimits, is_grpc};
use crate::compression::Codec;
use crate::compression::limited::{buffer_for, read_limited};
#[cfg(feature = "compression")]
use crate::compression::{Compression, CompressorPool};
use crate::transport::{BytesKind, InFlight, NoRoom};

/// What a part of a body takes beside its bytes: its handle, in a list that
/// doubles as it grows, and its framing in the connection's read buffer.
pub(crate) const PART_BYTES: usize = 128;

/// The compressed flag and the length before a gRPC message.
pub(crate) const GRPC_PREFIX: usize = 5;

/// How many times its size a zstd body that names none is first taken to be. One
/// that is larger is decompressed again, held to the most it may be.
const EXPANSION: usize = 16;

/// The least room a decompressed body is given, since less isn't worth a second
/// try.
const LEAST_PLAIN: usize = 64 * 1024;

/// The codings a request's body may have, in `grpc-accept-encoding`'s form.
pub(crate) const CODINGS: &str = if cfg!(feature = "compression") {
    "identity,gzip,zstd"
} else {
    "identity,gzip"
};

/// A request with its body read whole, for a handler to take as its argument.
///
/// The body is read within the service's [`ServiceLimits`], and each part is
/// reserved from its budget as it arrives. It is as it was sent, so a signature
/// over it can be checked, and [`plain`](Self::plain) decompresses it.
///
/// ```rust,ignore
/// async fn hook(State(hook): State<Arc<Hook>>, whole: Whole) -> Result<StatusCode, Refusal> {
///     hook.signature.check(&whole.head.headers, &whole.body)?;
///     let whole = whole.plain().await?;
///     // `whole.in_flight` goes with the records until they are delivered.
///     hook.take(whole.body, whole.in_flight).await
/// }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub struct Whole {
    /// The request without its body.
    pub head: Parts,
    /// The body as it was sent.
    pub body: Bytes,
    /// The memory reserved for the body, given back when it drops. Move it out to
    /// hold it for as long as what was made of the body is held.
    pub in_flight: InFlight,
    codec: Codec,
    limits: Arc<ServiceLimits>,
}

impl<S: Sync> FromRequest<S> for Whole {
    type Rejection = Refusal;

    async fn from_request(request: Request, _: &S) -> Result<Self, Refusal> {
        static UNMOUNTED: LazyLock<Arc<ServiceLimits>> = LazyLock::new(Arc::default);

        let (mut head, body) = request.into_parts();
        let limits = head.extensions.remove::<Arc<ServiceLimits>>();
        let limits = limits.unwrap_or_else(|| Arc::clone(&UNMOUNTED));
        let sent = Sent::read(&head.headers, body, is_grpc(&head), limits).await?;
        Ok(Self::of(head, sent))
    }
}

impl Whole {
    fn of(head: Parts, sent: Sent) -> Self {
        let Sent {
            body,
            in_flight,
            codec,
            limits,
        } = sent;
        Self {
            head,
            body,
            in_flight,
            codec,
            limits,
        }
    }

    /// The request with its body decompressed, to the service's
    /// `max_body_bytes` at most.
    ///
    /// # Errors
    ///
    /// The refusal for a body that is damaged, too large or has no room.
    pub async fn plain(self) -> Result<Self, Refusal> {
        if self.codec == Codec::None {
            return Ok(self);
        }
        let mut sent = Sent {
            body: self.body,
            in_flight: self.in_flight,
            codec: self.codec,
            limits: self.limits,
        };
        // The job has the reservation, because it runs on when the client goes.
        let sent = tokio::task::spawn_blocking(move || sent.unpack().map(|()| sent))
            .await
            .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))?;
        Ok(Self::of(self.head, sent))
    }
}

/// A body read whole, apart from its request's head, which is large to move.
pub(crate) struct Sent {
    pub(crate) body: Bytes,
    pub(crate) in_flight: InFlight,
    pub(crate) codec: Codec,
    limits: Arc<ServiceLimits>,
}

impl Sent {
    /// `body` whole, within `limits`.
    pub(crate) async fn read(
        headers: &HeaderMap,
        body: Body,
        is_grpc: bool,
        limits: Arc<ServiceLimits>,
    ) -> Result<Self, Refusal> {
        let (coding, prefix) = if is_grpc {
            (HeaderName::from_static("grpc-encoding"), GRPC_PREFIX)
        } else {
            (http::header::CONTENT_ENCODING, 0)
        };
        let codec = body_codec(headers, &coding).ok_or_else(|| {
            Refusal::unsupported(format!("the body's compression is none of {CODINGS}"))
        })?;
        let most = limits.max_body_bytes.saturating_add(prefix);
        let (body, in_flight) = {
            let read = std::pin::pin!(read(body, most, &limits));
            match limits.body_timeout {
                None => read.await?,
                Some(limit) => tokio::time::timeout(limit, read).await.map_err(|_| {
                    Refusal::busy("the body took too long to arrive: send it again")
                })??,
            }
        };
        Ok(Self {
            body,
            in_flight,
            codec,
            limits,
        })
    }

    /// Decompress the body here. Call it on the blocking pool.
    pub(crate) fn unpack(&mut self) -> Result<(), Refusal> {
        let codec = std::mem::replace(&mut self.codec, Codec::None);
        if codec == Codec::None {
            return Ok(());
        }
        let sent = self.in_flight.bytes();
        let plain = decompress(codec, &self.body, &self.limits, &mut self.in_flight)?;
        self.body = Bytes::from(plain);
        self.in_flight.shrink_to(self.in_flight.bytes() - sent);
        Ok(())
    }
}

/// `body` whole, of `most` bytes. Each part is reserved as it arrives, so a slow
/// or false `Content-Length` holds no more than was sent.
async fn read(
    mut body: Body,
    most: usize,
    limits: &ServiceLimits,
) -> Result<(Bytes, InFlight), Refusal> {
    let too_long = || {
        let limit = limits.max_body_bytes;
        let text = format!("a request over max_body_bytes ({limit})");
        too_large("body_bytes", &text)
    };
    if body.size_hint().lower() > most as u64 {
        return Err(too_long());
    }
    // Nothing always fits.
    let mut held = limits.budget.try_reserve(0).ok_or_else(out_of_memory)?;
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
            return Err(too_long());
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
/// front, which a smaller request keeps to, or a connection that went.
fn broken_off(error: &axum::Error) -> Refusal {
    let error: &(dyn std::error::Error + 'static) = error;
    let mut causes = std::iter::successors(Some(error), |error| error.source());
    if causes.any(|cause| cause.is::<http_body_util::LengthLimitError>()) {
        return too_large("body_bytes", "a request over the server's body limit");
    }
    tracing::debug!(%error, "a request's body broke off");
    Refusal::busy("the body broke off: send it again")
}

/// Reserve `bytes` more for a request.
///
/// # Errors
///
/// The answer to give when they don't fit: try again, or too large when the whole
/// budget couldn't hold them.
pub(crate) fn reserve(held: &mut InFlight, bytes: usize, kind: BytesKind) -> Result<(), Refusal> {
    held.grow(bytes, kind).map_err(|no_room| match no_room {
        NoRoom::Now { message, after } => Refusal::busy(message)
            .after(after.unwrap_or(Refusal::SOON))
            .reason("in_flight_bytes"),
        NoRoom::Never { message } => too_large("in_flight_bytes", &message),
    })
}

/// The answer to a request the allocator has no room for.
fn out_of_memory() -> Refusal {
    Refusal::busy("the receiver is out of memory: send it again")
        .after(Refusal::SOON)
        .reason("in_flight_bytes")
}

/// The answer to a request over the limit `reason` names.
pub(crate) fn too_large(reason: &'static str, text: &str) -> Refusal {
    Refusal::too_large(format!("too large: {text}")).reason(reason)
}

/// `body` decompressed, with the plain size reserved beside it.
fn decompress(
    codec: Codec,
    body: &[u8],
    limits: &ServiceLimits,
    in_flight: &mut InFlight,
) -> Result<Vec<u8>, Refusal> {
    let sent = in_flight.bytes();
    let invalid = |e: io::Error| Refusal::invalid(format!("the {codec} body: {e}"));
    let decoder = decoder_needs(codec, body, limits.max_body_bytes).map_err(invalid)?;
    // What the budget could hold beside the body as sent. The text's old buffer,
    // half of the new one, is there while it moves. One buffer never does.
    let left = limits.budget.max_bytes().saturating_sub(sent);
    let fits = limits.max_body_bytes.min(left);
    let named = named_size(codec, body);
    let whole = named
        .filter(|&size| size <= fits && takes_one_buffer(codec, body, size))
        .unwrap_or_default();
    let most = fits.min(left / 3 * 2).max(whole);
    // A size that lies costs a second try.
    let guess = named
        .unwrap_or_else(|| body.len().saturating_mul(EXPANSION))
        .max(decoder.limit)
        .clamp(LEAST_PLAIN.min(most), most);
    let tries = if guess == most { 1 } else { 2 };
    for limit in [guess, most].into_iter().take(tries) {
        in_flight.shrink_to(sent);
        // One that needs more than the budget gets all of it, alone. With none
        // left, one byte is still asked for, and refused.
        let needed = (decoder.bytes + limit + limit.div_ceil(2)).min(left.max(1));
        reserve(in_flight, needed, BytesKind::ToAllocate)?;
        match decode(codec, body, limit) {
            Ok(plain) => {
                in_flight.shrink_to(sent + plain.capacity());
                return Ok(plain);
            }
            Err(e) if e.kind() == io::ErrorKind::FileTooLarge => {}
            Err(e) if e.kind() == io::ErrorKind::OutOfMemory => return Err(out_of_memory()),
            Err(e) => return Err(invalid(e)),
        }
    }
    let reason = if most == limits.max_body_bytes {
        "body_bytes"
    } else {
        "in_flight_bytes"
    };
    let text = format!("over {most} bytes once decompressed");
    Err(too_large(reason, &text))
}

/// `body` decompressed, held to `limit` bytes. Its buffer can be larger than the
/// text, though never by more than a byte over `limit`. Call it on the blocking
/// pool.
pub(crate) fn decode(codec: Codec, body: &[u8], limit: usize) -> io::Result<Vec<u8>> {
    let mut decoded = Vec::new();
    match codec {
        Codec::Gzip => {
            // A gzip body ends with its size, and a false one costs copies.
            let named = body.last_chunk().map_or(0, |size| {
                usize::try_from(u32::from_le_bytes(*size)).unwrap_or(limit)
            });
            decoded.try_reserve_exact(buffer_for(named, limit))?;
            let gzip = flate2::read::MultiGzDecoder::new(body);
            read_limited(gzip, &mut decoded, limit)?;
        }
        #[cfg(feature = "compression")]
        Codec::Zstd => {
            static ZSTD: LazyLock<io::Result<CompressorPool>> = LazyLock::new(|| {
                CompressorPool::new(Compression::new(Codec::Zstd)).map_err(io::Error::other)
            });
            let pool = ZSTD.as_ref().map_err(|e| io::Error::other(e.to_string()))?;
            pool.decompress_into(body, &mut decoded, limit)?;
        }
        other => return Err(io::Error::other(format!("no decoder for {other}"))),
    }
    Ok(decoded)
}

/// The codec that the header `name` gives a request's body: none when absent
/// or `identity`, gzip, or zstd with the `compression` feature. `None` for
/// anything else, a list of codings included.
pub(crate) fn body_codec(headers: &http::HeaderMap, name: &HeaderName) -> Option<Codec> {
    let mut values = headers.get_all(name).iter();
    let Some(value) = values.next() else {
        return Some(Codec::None);
    };
    if values.next().is_some() {
        return None;
    }
    match value.to_str().ok()?.trim().to_ascii_lowercase().as_str() {
        "" | "identity" => Some(Codec::None),
        "gzip" | "x-gzip" => Some(Codec::Gzip),
        "zstd" if cfg!(feature = "compression") => Some(Codec::Zstd),
        _ => None,
    }
}
