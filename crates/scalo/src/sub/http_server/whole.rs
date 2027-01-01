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
use bytes::{Bytes, BytesMut};
use http::request::Parts;
use http::{HeaderMap, HeaderName};
use hyper::body::Body as _;
use tokio::sync::Semaphore;

use super::plain_size::{decoder_needs, named_size, takes_one_buffer};
use super::service::{Refusal, ServiceLimits};
use crate::compression::Codec;
use crate::compression::limited::{RESERVE_PER_BYTE, buffer_for, read_limited};
#[cfg(feature = "compression")]
use crate::compression::{Compression, CompressorPool};
use crate::transport::{BytesKind, InFlight, NoRoom};

/// What a part of a body takes beside its bytes: its handle, in a list that
/// doubles as it grows, and its framing in the connection's read buffer.
pub(crate) const PART_BYTES: usize = 128;

/// A part with fewer bytes than this is copied off the buffer it came in, which
/// is 8 KiB at least and stays whole while any slice of it is held.
const OWN_BELOW: usize = 4096;

/// What small parts are copied into.
const CHUNK_BYTES: usize = 2 * OWN_BELOW;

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
/// over it can be checked, and [`plain`](Self::plain) decompresses it. It is for
/// HTTP: a gRPC call's body has its messages framed, and is a tonic service's to
/// read.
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
        let mut sent = Sent::read(&head.headers, body, false, limits).await?;
        if sent.body.len() < OWN_BELOW {
            sent.body = Bytes::copy_from_slice(&sent.body);
        }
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
        let sent = Sent {
            body: self.body,
            in_flight: self.in_flight,
            codec: self.codec,
            limits: self.limits,
        };
        Ok(Self::of(self.head, sent.plain().await?))
    }
}

/// `work` on the blocking pool, as many at once as there are cores, so that the
/// pool has threads left for files and names.
pub(crate) async fn off_worker<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Refusal> {
    static PLACES: LazyLock<Semaphore> = LazyLock::new(|| {
        Semaphore::new(std::thread::available_parallelism().map_or(1, usize::from))
    });
    // It is never closed.
    let place = PLACES.acquire().await;
    let job = move || {
        let _place = place;
        work()
    };
    match tokio::task::spawn_blocking(job).await {
        Ok(done) => Ok(done),
        Err(e) => match e.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(_) => Err(Refusal::busy("the receiver is stopping: send it again")),
        },
    }
}

/// A body read whole, apart from its request's head, which is large to move.
pub(crate) struct Sent {
    pub(crate) body: Bytes,
    pub(crate) in_flight: InFlight,
    pub(crate) codec: Codec,
    pub(crate) limits: Arc<ServiceLimits>,
}

impl Sent {
    /// The body decompressed on the blocking pool, in a buffer of its size. The
    /// job has the reservation, because it runs on when the client goes.
    pub(crate) async fn plain(mut self) -> Result<Self, Refusal> {
        off_worker(move || {
            self.unpack(true)?;
            Ok(self)
        })
        .await?
    }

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

    /// Decompress the body here, in a buffer of its size when it `is_kept`. Call
    /// it on the blocking pool.
    pub(crate) fn unpack(&mut self, is_kept: bool) -> Result<(), Refusal> {
        let codec = std::mem::replace(&mut self.codec, Codec::None);
        if codec == Codec::None {
            return Ok(());
        }
        let before = self.in_flight.bytes();
        let mut plain = decompress(codec, &self.body, &self.limits, &mut self.in_flight)?;
        if is_kept {
            plain.shrink_to_fit();
        }
        // The body as sent goes. The app may have reserved more beside it.
        let held = (before + plain.capacity()).saturating_sub(self.body.len());
        self.body = Bytes::from(plain);
        self.in_flight.shrink_to(held);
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
    let mut small = BytesMut::new();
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
        read += data.len();
        // The first is often the whole body, and stays where it is.
        let is_small = data.len() < OWN_BELOW && read > data.len();
        if is_small && data.len() <= small.capacity() - small.len() {
            small.extend_from_slice(&data);
            continue;
        }
        parts.try_reserve(2).map_err(|_| out_of_memory())?;
        if !small.is_empty() {
            parts.push(small.split().freeze());
        }
        if is_small {
            let room = CHUNK_BYTES.min(most - read + data.len());
            reserve(&mut held, room + PART_BYTES, BytesKind::ToAllocate)?;
            small = BytesMut::with_capacity(room);
            small.extend_from_slice(&data);
        } else {
            reserve(&mut held, data.len() + PART_BYTES, BytesKind::Arrived)?;
            parts.push(data);
        }
    }
    if !small.is_empty() {
        parts.push(small.freeze());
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

/// How the answer to a request over a limit starts.
pub(crate) const TOO_LARGE: &str = "too large: ";

/// The answer to a request over the limit `reason` names.
pub(crate) fn too_large(reason: &'static str, text: &str) -> Refusal {
    Refusal::too_large(format!("{TOO_LARGE}{text}")).reason(reason)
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
        .filter(|&size| size <= fits && takes_one_buffer(body, size))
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
        let text = limit.saturating_add(limit.div_ceil(2));
        let needed = decoder.bytes.saturating_add(text).min(left.max(1));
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
            // A false size costs copies.
            let named = named_size(codec, body).unwrap_or_default();
            let named = named.min(body.len().saturating_mul(RESERVE_PER_BYTE));
            decoded.try_reserve_exact(buffer_for(named, limit))?;
            let gzip = flate2::bufread::MultiGzDecoder::new(body);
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

#[cfg(test)]
mod tests {
    use std::io::Write as _;

    use super::*;
    use crate::transport::InFlightBudget;

    fn gzip(text: &[u8]) -> Vec<u8> {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(text).expect("in memory");
        encoder.finish().expect("in memory")
    }

    fn limits(most: usize) -> Arc<ServiceLimits> {
        Arc::new(ServiceLimits {
            max_body_bytes: most,
            budget: InFlightBudget::new(4 * most).expect("a budget"),
            ..ServiceLimits::default()
        })
    }

    async fn whole(limits: &Arc<ServiceLimits>, headers: &[(&str, &str)], body: Body) -> Whole {
        let mut request = http::Request::post("/").version(http::Version::HTTP_2);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let mut request = request.body(body).expect("a request");
        request.extensions_mut().insert(Arc::clone(limits));
        Whole::from_request(request, &()).await.expect("whole")
    }

    /// A slice keeps the whole buffer it came in, so a small one is copied and
    /// its buffer goes as the next arrives.
    #[tokio::test]
    async fn small_parts_do_not_keep_their_buffers() {
        const PARTS: usize = 3 * CHUNK_BYTES;
        let limits = limits(1 << 20);
        let buffer: Arc<[u8]> = vec![b'x'; CHUNK_BYTES].into();
        let (kept, budget) = (Arc::clone(&buffer), limits.budget.clone());
        let parts = (0..PARTS).map(move |at| {
            assert!(Arc::strong_count(&kept) <= 4, "{at} parts keep theirs");
            let taken = budget.max_bytes() - budget.available();
            assert!(taken >= at, "{at} bytes read, {taken} reserved");
            assert!(
                taken <= at + 2 * (CHUNK_BYTES + PART_BYTES),
                "{at}: {taken}"
            );
            let part = Bytes::from_owner(Arc::clone(&kept)).slice(..1);
            Ok::<_, std::convert::Infallible>(hyper::body::Frame::data(part))
        });
        let body = Body::new(http_body_util::StreamBody::new(tokio_stream::iter(parts)));
        let got = whole(&limits, &[], body).await;
        assert_eq!(got.body, vec![b'x'; PARTS]);
        assert_eq!(got.in_flight.bytes(), PARTS);

        let least = Arc::new(ServiceLimits {
            max_body_bytes: 2048,
            budget: InFlightBudget::new(4096).expect("a budget"),
            ..ServiceLimits::default()
        });
        let parts = ["o", "k"].map(|part| Ok::<_, std::convert::Infallible>(part));
        let body = Body::from_stream(tokio_stream::iter(parts));
        assert_eq!(whole(&least, &[], body).await.body, "ok", "a small budget");

        let one = Body::from(Bytes::from_owner(Arc::clone(&buffer)).slice(..9));
        let got = whole(&limits, &[], one).await;
        assert_eq!((&got.body[..], got.in_flight.bytes()), (&[b'x'; 9][..], 9));
        assert_eq!(
            Arc::strong_count(&buffer),
            1,
            "the first test's parts and this"
        );
    }

    /// What the app reserves beside the body is still held once it is
    /// decompressed, and all of it comes back.
    #[tokio::test]
    async fn what_the_app_reserved_stays() {
        const TEXT: usize = 3000;
        let limits = limits(1 << 20);
        let zipped = gzip(&[b'x'; TEXT]);
        // A route that isn't a gRPC one reads the body as HTTP, whatever it says.
        for media in ["text/plain", "application/grpc"] {
            let headers = [("content-encoding", "gzip"), ("content-type", media)];
            let mut got = whole(&limits, &headers, Body::from(zipped.clone())).await;
            assert_eq!(got.in_flight.bytes(), zipped.len());
            assert!(got.in_flight.try_grow(500));
            let got = got.plain().await.expect("gzip");
            assert_eq!(got.body, vec![b'x'; TEXT], "{media}");
            assert_eq!(got.in_flight.bytes(), TEXT + 500, "{media}");
            drop(got);
            assert_eq!(limits.budget.available(), limits.budget.max_bytes());
        }
    }

    /// A gzip body can name any size, and is taken at its word only as far as its
    /// own bytes could make.
    #[test]
    fn a_small_body_that_names_a_large_size_reserves_little() {
        const MOST: usize = 16 << 20;
        let limits = limits(MOST);
        let size = u32::try_from(MOST).expect("a size").to_le_bytes();
        assert_eq!(named_size(Codec::Gzip, &size), Some(4 * 1032));
        let others = limits.budget.try_reserve(3 * MOST + MOST / 2);
        let mut held = limits.budget.try_reserve(4).expect("room");
        let refused = decompress(Codec::Gzip, &size, &limits, &mut held).expect_err("no gzip");
        assert!(refused.message().starts_with("the gzip body"), "{refused}");
        drop(others);
    }
}
