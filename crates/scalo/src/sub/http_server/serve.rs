// Project:   scalo
// File:      crates/scalo/src/sub/http_server/serve.rs
// Purpose:   Serve a router on one connection, and close it once it's idle
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Serving an axum router on one connection. A client has a bounded time to
//! finish a request's headers and to stay with no request open, so a slow or
//! idle one can't hold its socket for ever.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use hyper::body::{Body as _, Frame, Incoming, SizeHint};
use hyper::server::conn::{http1, http2};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::{Semaphore, watch};
use tokio::time::Instant;
use tower::ServiceExt as _;

#[cfg(feature = "tls")]
use super::listen::certificate_of;
use super::listen::{Connections, Io, Stop, count_closed};

/// What every connection of one server is served with.
///
/// There are builders for each because `auto::Builder`'s `http1_only` and
/// `http2_only` do nothing for a connection served with upgrades.
pub(super) struct Protocols {
    builder: Builder,
    max_requests: Option<usize>,
    limits: Limits,
    server: &'static str,
}

enum Builder {
    Http1(http1::Builder),
    Http2(http2::Builder<TokioExecutor>),
    Either(auto::Builder<TokioExecutor>),
}

impl Protocols {
    pub(super) fn new(connections: &Connections, server: &'static str) -> Self {
        let timer = TokioTimer::new;
        // CONNECT is for HTTP/2 websockets, which axum::serve has too.
        let builder = if !connections.http2 {
            let mut http1 = http1::Builder::new();
            // hyper's own limit counts the wait for a request too, and sets a timer for each.
            http1.timer(timer()).header_read_timeout(None);
            Builder::Http1(http1)
        } else if connections.http1 {
            let mut any = auto::Builder::new(TokioExecutor::new());
            any.http1().timer(timer()).header_read_timeout(None);
            any.http2()
                .timer(timer())
                .enable_connect_protocol()
                .max_concurrent_streams(connections.max_streams)
                .keep_alive_interval(connections.ping)
                .keep_alive_timeout(connections.ping_timeout);
            Builder::Either(any)
        } else {
            let mut http2 = http2::Builder::new(TokioExecutor::new());
            http2
                .timer(timer())
                .enable_connect_protocol()
                .max_concurrent_streams(connections.max_streams)
                .keep_alive_interval(connections.ping)
                .keep_alive_timeout(connections.ping_timeout);
            Builder::Http2(http2)
        };
        Self {
            builder,
            max_requests: connections.max_requests,
            limits: Limits {
                headers: connections.headers.map(|limit| limit.min(LONGEST)),
                idle: connections.idle.map(|limit| limit.min(LONGEST)),
            },
            server,
        }
    }

    /// Serve `router` on `io`, a connection from `peer`, to its close.
    pub(super) async fn serve(
        &self,
        io: Io,
        peer: SocketAddr,
        router: Router,
        stopping: watch::Receiver<Stop>,
    ) {
        let activity = Arc::new(Activity::new(matches!(self.builder, Builder::Http2(_))));
        let requests = Arc::clone(&activity);
        let places = self.max_requests.map(|most| Arc::new(places(most)));
        #[cfg(feature = "tls")]
        let certificate = certificate_of(&io);
        let service = TowerToHyperService::new(tower::service_fn(
            move |request: hyper::Request<Incoming>| {
                let mut request = request.map(axum::body::Body::new);
                request.extensions_mut().insert(ConnectInfo(peer));
                #[cfg(feature = "tls")]
                if let Some(certificate) = &certificate {
                    request.extensions_mut().insert(certificate.clone());
                }
                let open = OpenRequest::new(&requests, request.version());
                let tunnel = request.method() == hyper::Method::CONNECT;
                let answer = router.clone().oneshot(request);
                let places = places.clone();
                async move {
                    let _place = match &places {
                        Some(places) => places.acquire().await.ok(),
                        None => None,
                    };
                    answer.await.map(|response| open.follow(tunnel, response))
                }
            },
        ));
        let io = TokioIo::new(Watched {
            io,
            activity: Arc::clone(&activity),
        });
        match &self.builder {
            Builder::Http1(http1) => {
                let connection = http1.serve_connection(io, service).with_upgrades();
                self.drive(connection, &activity, stopping, |c| c.graceful_shutdown())
                    .await;
            }
            Builder::Http2(http2) => {
                let connection = http2.serve_connection(io, service);
                self.drive(connection, &activity, stopping, |c| c.graceful_shutdown())
                    .await;
            }
            Builder::Either(any) => {
                let connection = any.serve_connection_with_upgrades(io, service);
                self.drive(connection, &activity, stopping, |c| c.graceful_shutdown())
                    .await;
            }
        }
    }

    /// Drive `connection` to its end. `finish` tells it to take no more requests.
    async fn drive<C, E>(
        &self,
        connection: C,
        activity: &Activity,
        mut stopping: watch::Receiver<Stop>,
        finish: impl Fn(Pin<&mut C>),
    ) where
        C: Future<Output = Result<(), E>>,
        E: std::fmt::Display,
    {
        let mut connection = std::pin::pin!(connection);
        let ended = tokio::select! {
            ended = connection.as_mut() => Some(ended),
            _ = Stop::Finish.reached(&mut stopping) => {
                finish(connection.as_mut());
                self.end(connection, activity, stopping, None).await
            }
            idle = activity.over(self.limits, None) => {
                if !idle && activity.preface.load(Ordering::Relaxed) < PREFACE.len() {
                    count_closed(self.server, "no_preface");
                }
                // Tells an HTTP/2 client to send nothing more here. One
                // already on its way is served, and gets the whole limit.
                finish(connection.as_mut());
                if idle {
                    self.end(connection, activity, stopping, Some(GOAWAY_GRACE)).await
                } else {
                    None
                }
            }
        };
        if let Some(Err(e)) = ended {
            tracing::debug!(server = self.server, error = %e, "HTTP connection ended with an error");
        }
    }

    /// Wait for `connection`, which was told to finish. One left idle or half
    /// way through its headers is cut at its limit, first looked at after
    /// `first`, and all are when the server's own time is up.
    async fn end<C: Future>(
        &self,
        connection: Pin<&mut C>,
        activity: &Activity,
        mut stopping: watch::Receiver<Stop>,
        first: Option<Duration>,
    ) -> Option<C::Output> {
        tokio::select! {
            ended = connection => Some(ended),
            true = Stop::Cut.reached(&mut stopping) => None,
            _ = activity.over(self.limits, first) => None,
        }
    }
}

/// The bytes an HTTP/2 connection opens with, RFC 9113 section 3.4.
const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

/// A connection whose first bytes weren't the preface.
const NO_PREFACE: usize = usize::MAX;

/// A semaphore of `most` places, or as many as one can have.
pub(super) fn places(most: usize) -> Semaphore {
    Semaphore::new(most.min(Semaphore::MAX_PERMITS))
}

/// A limit is a year at most, which a clock can still add.
const LONGEST: Duration = Duration::from_hours(8760);

/// How long an idle connection told to finish has before it's cut.
const GOAWAY_GRACE: Duration = Duration::from_secs(1);

/// The bytes written between two looks at a connection that show a response on
/// its way. Fewer are answers to PINGs.
const PROGRESS_BYTES: u64 = 1024;

/// The time a connection has for each thing it can wait on its client for.
#[derive(Debug, Clone, Copy)]
struct Limits {
    headers: Option<Duration>,
    idle: Option<Duration>,
}

/// What keeps a connection from being idle: a request the app is working on, or
/// an answer the client is still reading. Times are nanoseconds from `accepted`.
struct Activity {
    accepted: Instant,
    open: AtomicUsize,
    /// When the app last had no request left to work on.
    last_end: AtomicU64,
    /// When the first byte of an HTTP/1 request's headers came, 0 for none.
    headers_from: AtomicU64,
    http2: AtomicBool,
    /// How much of [`PREFACE`] has come, or [`NO_PREFACE`].
    preface: AtomicUsize,
    /// Bytes written to the client.
    written: AtomicU64,
}

impl Activity {
    fn new(http2_alone: bool) -> Self {
        Self {
            accepted: Instant::now(),
            open: AtomicUsize::new(0),
            last_end: AtomicU64::new(0),
            // The time for a preface starts with the connection.
            headers_from: AtomicU64::new(u64::from(http2_alone)),
            http2: AtomicBool::new(http2_alone),
            preface: AtomicUsize::new(0),
            written: AtomicU64::new(0),
        }
    }

    fn now(&self) -> u64 {
        u64::try_from(self.accepted.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// `bytes` came from the client. With no request open they start one's
    /// headers, but on HTTP/2 they can be a PING.
    fn bytes_came(&self, bytes: &[u8]) {
        if !self.http2.load(Ordering::Relaxed)
            && self.headers_from.load(Ordering::Relaxed) == 0
            && self.open.load(Ordering::Acquire) == 0
        {
            self.headers_from
                .store(self.now().max(1), Ordering::Release);
        }
        let came = self.preface.load(Ordering::Relaxed);
        if came >= PREFACE.len() {
            return;
        }
        let next = &PREFACE[came..PREFACE.len().min(came + bytes.len())];
        let came = if bytes.starts_with(next) {
            came + next.len()
        } else {
            NO_PREFACE
        };
        self.preface.store(came, Ordering::Relaxed);
        if came == PREFACE.len() {
            self.http2.store(true, Ordering::Relaxed);
            self.headers_from.store(0, Ordering::Release);
        }
    }

    fn count(&self, written: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if let Poll::Ready(Ok(bytes)) = written {
            self.written.fetch_add(bytes as u64, Ordering::AcqRel);
        }
        written
    }

    /// Ends once the connection is over one of `limits`, true for the idle one.
    /// It first looks after `first`, or the shorter limit.
    ///
    /// It wakes once a limit at most from there, so a request sets no timer.
    async fn over(&self, limits: Limits, first: Option<Duration>) -> bool {
        let shorter = match (limits.headers, limits.idle) {
            (None, None) => return std::future::pending().await,
            (Some(one), None) | (None, Some(one)) => one,
            (Some(headers), Some(idle)) => headers.min(idle),
        };
        let mut written = self.written.load(Ordering::Acquire);
        let mut check_at = Instant::now() + first.unwrap_or(shorter);
        loop {
            tokio::time::sleep_until(check_at).await;
            let now = Instant::now();
            let before = std::mem::replace(&mut written, self.written.load(Ordering::Acquire));
            let sending = written.saturating_sub(before) >= PROGRESS_BYTES;
            if sending {
                // A client that stops reading has the whole limit from here.
                self.last_end.fetch_max(self.now(), Ordering::AcqRel);
            }
            let headers_from = self.headers_from.load(Ordering::Acquire);
            let (from, limit) = if sending || self.open.load(Ordering::Acquire) > 0 {
                (now, limits.idle)
            } else if headers_from > 0 {
                (
                    self.accepted + Duration::from_nanos(headers_from),
                    limits.headers,
                )
            } else {
                let last_end = self.last_end.load(Ordering::Acquire);
                (self.accepted + Duration::from_nanos(last_end), limits.idle)
            };
            check_at = now + shorter;
            if let Some(limit) = limit {
                if from + limit <= now {
                    return headers_from == 0;
                }
                check_at = check_at.min(from + limit);
            }
        }
    }
}

/// A request the app is working on, until its answer's last byte is taken.
struct OpenRequest {
    activity: Arc<Activity>,
    paused: bool,
}

impl OpenRequest {
    fn new(activity: &Arc<Activity>, version: hyper::Version) -> Self {
        activity.open.fetch_add(1, Ordering::AcqRel);
        activity.headers_from.store(0, Ordering::Release);
        activity
            .http2
            .store(version == hyper::Version::HTTP_2, Ordering::Relaxed);
        Self {
            activity: Arc::clone(activity),
            paused: false,
        }
    }

    /// The app has handed over what it has: the client reads it now.
    fn pause(&mut self) {
        if !std::mem::replace(&mut self.paused, true) {
            let Activity { open, last_end, .. } = &*self.activity;
            // Marked before the count says none is open.
            open.update(Ordering::AcqRel, Ordering::Acquire, |requests| {
                if requests == 1 {
                    last_end.fetch_max(self.activity.now(), Ordering::AcqRel);
                }
                requests - 1
            });
        }
    }

    /// The client took it, and the app is asked for more.
    fn resume(&mut self) {
        if std::mem::replace(&mut self.paused, false) {
            self.activity.open.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// `response`, holding this request open while it has a body to send. An
    /// accepted `CONNECT` stream outlives its response, so its connection
    /// never counts as idle again.
    fn follow(self, tunnel: bool, response: axum::response::Response) -> hyper::Response<Followed> {
        let is_tunnel = tunnel && response.status().is_success();
        if is_tunnel {
            self.activity.open.fetch_add(1, Ordering::AcqRel);
        }
        let is_open = !(is_tunnel || response.body().is_end_stream());
        let open = is_open.then_some(self);
        response.map(|body| Followed { body, open })
    }
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        self.pause();
    }
}

/// A connection's socket, counting what is written to it.
struct Watched {
    io: Io,
    activity: Arc<Activity>,
}

impl AsyncRead for Watched {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        let came = &buf.filled()[before..];
        if !came.is_empty() {
            self.activity.bytes_came(came);
        }
        read
    }
}

impl AsyncWrite for Watched {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.activity.count(written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.activity.count(written)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// A response body whose request is open while the app has more of it to make.
struct Followed {
    body: axum::body::Body,
    open: Option<OpenRequest>,
}

impl hyper::body::Body for Followed {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if let Some(open) = &mut self.open {
            open.resume();
        }
        let frame = Pin::new(&mut self.body).poll_frame(cx);
        if let (Some(open), Poll::Ready(Some(Ok(_)))) = (&mut self.open, &frame) {
            // The client's to read from here, until it asks for more.
            open.pause();
        }
        frame
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http_server::listen::Bound;

    use axum::routing::get;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};

    const LARGE: usize = 4 << 20;

    async fn server(connections: Connections) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let router = Router::new()
            .route(
                "/peer",
                get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
            )
            .route("/large", get(|| async { vec![b'x'; LARGE] }))
            .route(
                "/late",
                get(|| async {
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    vec![b'x'; 10]
                }),
            );
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let bound = Bound {
            listener,
            #[cfg(feature = "tls")]
            tls: None,
            connections,
            server: "test",
        };
        tokio::spawn(async {
            let draining = bound.accept(router, async { drop(stopped.await) }).await;
            draining.finished().await;
        });
        (addr, stop)
    }

    fn limits(max_open: usize, header_read_timeout: Duration) -> Connections {
        Connections::new(max_open, Some(header_read_timeout))
    }

    fn both(limit: Duration) -> Limits {
        Limits {
            headers: Some(limit),
            idle: Some(limit),
        }
    }

    /// Everything the server sends before it closes the connection.
    async fn until_closed(stream: &mut TcpStream) -> String {
        let mut out = Vec::new();
        let read = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut out));
        read.await.expect("closed within 5 s").expect("read");
        String::from_utf8_lossy(&out).into_owned()
    }

    /// The HTTP/2 preface is answered with a SETTINGS frame. With HTTP/2 off it
    /// is a bad HTTP/1 request, and the connection closes.
    #[tokio::test]
    async fn http2_is_served_only_when_it_is_on() {
        for http2 in [true, false] {
            let mut limits = limits(0, Duration::from_secs(5));
            limits.http2 = http2;
            let (addr, _stop) = server(limits).await;
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            stream
                .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0")
                .await
                .expect("write");
            let mut head = [0_u8; 12];
            let read = tokio::time::timeout(Duration::from_secs(5), stream.read_exact(&mut head));
            let read = read.await.expect("an answer or a close within 5 s");
            // Byte 3 of a frame is its type, 4 for SETTINGS.
            let is_settings = read.is_ok() && head[3] == 4 && !head.starts_with(b"HTTP");
            assert_eq!(is_settings, http2, "http2 {http2}: {head:?}");

            let mut stream = TcpStream::connect(addr).await.expect("connect");
            stream
                .write_all(b"GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
                .await
                .expect("write");
            let response = until_closed(&mut stream).await;
            assert!(
                response.starts_with("HTTP/1.1 200"),
                "http2 {http2}: {response}"
            );
        }
    }

    #[tokio::test]
    async fn a_request_carries_its_peer_address() {
        let (addr, _stop) = server(limits(0, Duration::from_secs(5))).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        let local = stream.local_addr().expect("local addr");
        stream
            .write_all(b"GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        let response = until_closed(&mut stream).await;
        assert!(response.ends_with(&local.to_string()), "{response}");
    }

    #[tokio::test]
    async fn a_client_that_never_finishes_its_headers_is_closed() {
        let (addr, _stop) = server(limits(0, Duration::from_millis(200))).await;
        let mut stream = TcpStream::connect(addr).await.expect("connect");
        stream
            .write_all(b"GET /peer HTTP/1.1\r\n")
            .await
            .expect("write");
        let started = tokio::time::Instant::now();
        until_closed(&mut stream).await;
        assert!(started.elapsed() < Duration::from_secs(4));
    }

    /// An HTTP/2 client that sends its preface and settings, then no request,
    /// is closed, and so is one that sends no byte at all.
    #[tokio::test]
    async fn a_connection_with_no_request_is_closed() {
        const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
        for sent in [PREFACE, b""] {
            let (addr, _stop) = server(limits(1, Duration::from_millis(200))).await;
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            stream.write_all(sent).await.expect("write");
            let started = Instant::now();
            until_closed(&mut stream).await;
            assert!(started.elapsed() < Duration::from_secs(4), "{sent:?}");
        }
    }

    /// A handler slower than the idle limit and a response read slower than it
    /// both reach an HTTP/2 client whole, and the connection closes after.
    #[tokio::test]
    async fn a_slow_answer_and_a_slow_reader_get_the_whole_response() {
        for (path, length) in [("/late", 10), ("/large", LARGE)] {
            let (addr, _stop) = server(limits(1, Duration::from_millis(300))).await;
            let stream = TcpStream::connect(addr).await.expect("connect");
            let (mut send, connection) =
                hyper::client::conn::http2::Builder::new(TokioExecutor::new())
                    .initial_stream_window_size(65_535)
                    .initial_connection_window_size(65_535)
                    .handshake(TokioIo::new(stream))
                    .await
                    .expect("handshake");
            let connection = tokio::spawn(connection);
            let request = hyper::Request::get(format!("http://{addr}{path}"))
                .body(axum::body::Body::empty())
                .expect("request");
            let mut body = send
                .send_request(request)
                .await
                .expect("answer")
                .into_body();
            let mut read = 0;
            while let Some(frame) =
                std::future::poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)).await
            {
                let frame = frame.unwrap_or_else(|e| panic!("{path} cut at {read}: {e:?}"));
                read += frame.data_ref().map_or(0, |data| data.len());
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(read, length, "{path}");
            let closed = tokio::time::timeout(Duration::from_secs(5), connection).await;
            assert!(closed.is_ok(), "{path}: idle again, so closed");
        }
    }

    /// Bytes on their way to the client keep a connection open with no request
    /// left, and answers to PINGs don't.
    #[tokio::test(start_paused = true)]
    async fn a_response_still_being_read_is_not_idle() {
        const LIMIT: Duration = Duration::from_secs(30);
        for (bytes, held) in [(PROGRESS_BYTES, true), (170, false)] {
            let activity = Arc::new(Activity::new(false));
            // Idle since before the first look, as after a GOAWAY.
            tokio::time::sleep(LIMIT).await;
            let idle = activity.over(both(LIMIT), Some(GOAWAY_GRACE));
            let writes = async {
                for _ in 0..200 {
                    tokio::time::sleep(GOAWAY_GRACE / 2).await;
                    activity.written.fetch_add(bytes, Ordering::AcqRel);
                }
            };
            tokio::select! {
                _ = idle => assert!(!held, "{bytes} bytes at a time"),
                () = writes => assert!(held, "{bytes} bytes at a time"),
            }
        }
    }

    /// Each limit is counted from what it waits for: a request's headers from
    /// their first byte, unless they are an HTTP/2 client's PINGs, and an answer
    /// the client has stopped reading from the last time the app was asked for
    /// more of it.
    #[tokio::test(start_paused = true)]
    async fn a_connection_has_a_limit_for_what_it_waits_on() {
        const HEADERS: Duration = Duration::from_secs(30);
        const IDLE: Duration = Duration::from_secs(75);
        const AT: Duration = Duration::from_secs(40);
        let limits = Limits {
            headers: Some(HEADERS),
            idle: Some(IDLE),
        };
        for (name, version, bytes, streaming, idle, after) in [
            ("nothing sent", None, &b""[..], false, true, IDLE),
            ("headers begun", None, b"G", false, false, AT + HEADERS),
            ("a whole preface", None, PREFACE, false, true, IDLE),
            (
                "half a preface",
                None,
                &PREFACE[..12],
                false,
                false,
                AT + HEADERS,
            ),
            (
                "a request that starts as a preface does",
                None,
                b"PRI /x HTTP/1.1\r\nA: bcdef",
                false,
                false,
                AT + HEADERS,
            ),
            (
                "headers begun after a request",
                Some(hyper::Version::HTTP_11),
                b"G",
                false,
                false,
                AT + HEADERS,
            ),
            (
                "a PING",
                Some(hyper::Version::HTTP_2),
                b"a frame",
                false,
                true,
                IDLE,
            ),
            (
                "an answer nobody reads",
                Some(hyper::Version::HTTP_2),
                b"",
                true,
                true,
                AT + IDLE,
            ),
        ] {
            let activity = Arc::new(Activity::new(false));
            let started = Instant::now();
            let steps = async {
                let mut request = version.map(|version| OpenRequest::new(&activity, version));
                if !streaming {
                    request = None;
                }
                tokio::time::sleep(AT).await;
                for part in bytes.chunks(3) {
                    activity.bytes_came(part);
                }
                if let Some(request) = &mut request {
                    request.pause();
                }
                std::future::pending::<()>().await;
                drop(request);
            };
            let over = tokio::select! {
                over = activity.over(limits, None) => over,
                () = steps => unreachable!("they never end"),
            };
            let took = started.elapsed();
            assert_eq!(over, idle, "{name}");
            assert!(took >= after && took < after + HEADERS, "{name}: {took:?}");
        }
    }

    /// A client that read some of an answer and stopped has the whole limit from
    /// there.
    #[tokio::test(start_paused = true)]
    async fn an_answer_half_read_has_the_whole_idle_limit() {
        const IDLE: Duration = Duration::from_secs(75);
        const STOPS: Duration = Duration::from_secs(55);
        let limits = Limits {
            headers: Some(Duration::from_secs(30)),
            idle: Some(IDLE),
        };
        let activity = Arc::new(Activity::new(true));
        activity.bytes_came(PREFACE);
        let started = Instant::now();
        let reads = async {
            while started.elapsed() < STOPS {
                activity.written.fetch_add(PROGRESS_BYTES, Ordering::AcqRel);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            std::future::pending::<()>().await;
        };
        tokio::select! {
            idle = activity.over(limits, None) => assert!(idle),
            () = reads => unreachable!("it never ends"),
        }
        assert!(started.elapsed() >= STOPS + IDLE, "{:?}", started.elapsed());
    }

    /// A stop doesn't wait for a client half way through its first headers, with
    /// nobody to cut it.
    #[tokio::test]
    async fn a_stop_ends_a_connection_with_half_a_request() {
        for sent in [&b"GET / HT"[..], b"PRI * HT"] {
            let (addr, stop) = server(limits(0, Duration::from_millis(300))).await;
            let mut stream = TcpStream::connect(addr).await.expect("connect");
            stream.write_all(sent).await.expect("write");
            tokio::time::sleep(Duration::from_millis(50)).await;
            stop.send(()).expect("still serving");
            until_closed(&mut stream).await;
        }
    }

    /// The idle time runs from the end of the last request, however many came
    /// before it, and never while one is open.
    #[tokio::test(start_paused = true)]
    async fn a_connection_is_idle_a_limit_after_its_last_request() {
        const LIMIT: Duration = Duration::from_secs(30);
        let activity = Arc::new(Activity::new(false));
        let waiting = tokio::spawn({
            let activity = Arc::clone(&activity);
            async move { activity.over(both(LIMIT), None).await }
        });
        for _ in 0..3 {
            tokio::time::sleep(LIMIT * 2 / 3).await;
            drop(OpenRequest::new(&activity, hyper::Version::HTTP_11));
        }
        let long = OpenRequest::new(&activity, hyper::Version::HTTP_11);
        tokio::time::sleep(LIMIT * 4).await;
        assert!(!waiting.is_finished(), "a request is open");
        drop(long);
        let ended = Instant::now();
        waiting.await.expect("idle in the end");
        let idle = ended.elapsed();
        assert!(idle >= LIMIT && idle < LIMIT * 2, "{idle:?}");
    }

    /// A response holds its request open until its body is dropped, and an
    /// accepted `CONNECT` holds it for good.
    #[tokio::test]
    async fn a_response_holds_its_request_open_while_it_has_a_body() {
        let open = |activity: &Arc<Activity>| activity.open.load(Ordering::Acquire);
        for (tunnel, status, body, held, after) in [
            (false, 200, "", 0, 0),
            (false, 200, "x", 1, 0),
            (true, 200, "", 1, 1),
            (true, 404, "", 0, 0),
        ] {
            let activity = Arc::new(Activity::new(false));
            let response = axum::http::Response::builder()
                .status(status)
                .body(axum::body::Body::from(body))
                .expect("response");
            let request = OpenRequest::new(&activity, hyper::Version::HTTP_2);
            let response = request.follow(tunnel, response);
            assert_eq!(open(&activity), held, "{tunnel} {status} {body:?}");
            let sent = axum::body::to_bytes(axum::body::Body::new(response.into_body()), 10).await;
            assert_eq!(sent.expect("body"), body);
            assert_eq!(open(&activity), after, "{tunnel} {status} {body:?}");
        }
    }

    #[tokio::test]
    async fn a_connection_over_the_cap_is_closed_and_a_freed_place_is_reused() {
        let (addr, _stop) = server(limits(1, Duration::from_secs(5))).await;
        let held = TcpStream::connect(addr).await.expect("connect");
        // Give the accept loop time to admit the first connection.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut over = TcpStream::connect(addr).await.expect("connect");
        assert_eq!(until_closed(&mut over).await, "");
        drop(held);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut next = TcpStream::connect(addr).await.expect("connect");
        next.write_all(b"GET /peer HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
            .await
            .expect("write");
        assert!(until_closed(&mut next).await.starts_with("HTTP/1.1 200"));
    }
}
