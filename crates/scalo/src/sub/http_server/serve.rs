// Project:   scalo
// File:      crates/scalo/src/sub/http_server/serve.rs
// Purpose:   Serve a router with a header-read timeout and an open-connection cap
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Serving an axum router on a listener. A client has a bounded time to send
//! each request's headers, a connection with no request open is closed after
//! the same time, and at most a capped number stay open at once, so slow or
//! idle clients can't hold sockets without limit.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use hyper::body::{Body as _, Frame, Incoming, SizeHint};
use hyper::server::conn::http1;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto;
use hyper_util::service::TowerToHyperService;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio::time::Instant;
use tower::ServiceExt as _;

use crate::accept::ConnectionCap;

/// How a server takes its connections.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Most connections open at once, 0 for no limit.
    pub(crate) max_open_connections: usize,
    /// The time a client has to send a request's headers, and the longest a
    /// connection stays open with no request, `None` for no limit.
    pub(crate) header_read_timeout: Option<Duration>,
    /// Serve HTTP/2 beside HTTP/1.
    pub(crate) http2: bool,
}

/// Serve `router` on `listener` until `shutdown`, then wait for the open
/// connections to finish. Each request carries its peer's
/// [`ConnectInfo`]. `server` labels the over-cap counter.
pub(crate) async fn serve<L>(
    mut listener: L,
    router: Router,
    limits: Limits,
    server: &'static str,
    shutdown: impl Future<Output = ()>,
) where
    L: axum::serve::Listener,
    L::Addr: Clone + Send + Sync + 'static,
{
    let cap = ConnectionCap::new(limits.max_open_connections);
    let (http1, any) = builders(limits);
    let (stop, stopping) = watch::channel(());
    let mut shutdown = std::pin::pin!(shutdown);
    loop {
        let (io, addr) = tokio::select! {
            accepted = listener.accept() => accepted,
            () = &mut shutdown => break,
        };
        let Some(slot) = cap.admit() else {
            #[cfg(feature = "metrics-core")]
            metrics::counter!(
                "http_server_connections_closed_total",
                "server" => server,
                "reason" => "over_limit"
            )
            .increment(1);
            tracing::debug!(server, "HTTP connection closed over max_open_connections");
            continue;
        };
        let router = router.clone();
        let activity = Arc::new(Activity::new());
        let requests = Arc::clone(&activity);
        let service = TowerToHyperService::new(tower::service_fn(
            move |request: hyper::Request<Incoming>| {
                let mut request = request.map(axum::body::Body::new);
                request.extensions_mut().insert(ConnectInfo(addr.clone()));
                let open = OpenRequest::new(&requests);
                let tunnel = request.method() == hyper::Method::CONNECT;
                let answer = router.clone().oneshot(request);
                async move { answer.await.map(|response| open.follow(tunnel, response)) }
            },
        ));
        let io = Watched {
            io,
            activity: Arc::clone(&activity),
        };
        let io = TokioIo::new(io);
        let open = Open {
            _slot: slot,
            activity,
            idle_limit: limits.header_read_timeout,
            stopping: stopping.clone(),
            server,
        };
        if limits.http2 {
            let connection = any.serve_connection_with_upgrades(io, service).into_owned();
            tokio::spawn(open.run(connection, |c| c.graceful_shutdown()));
        } else {
            let connection = http1.serve_connection(io, service).with_upgrades();
            tokio::spawn(open.run(connection, |c| c.graceful_shutdown()));
        }
    }
    // Closes the socket, so no client waits in the backlog through the drain.
    drop(listener);
    drop(stopping);
    let _ = stop.send(());
    stop.closed().await;
}

/// One open connection, and what ends it besides its client.
struct Open<S> {
    _slot: S,
    activity: Arc<Activity>,
    idle_limit: Option<Duration>,
    stopping: watch::Receiver<()>,
    server: &'static str,
}

impl<S> Open<S> {
    /// Drive `connection` to its end. `finish` tells it to take no more requests.
    async fn run<C, E>(mut self, connection: C, finish: impl Fn(Pin<&mut C>))
    where
        C: Future<Output = Result<(), E>>,
        E: std::fmt::Display,
    {
        let limit = self.idle_limit.unwrap_or_default();
        let activity = &self.activity;
        let mut connection = std::pin::pin!(connection);
        let ended = tokio::select! {
            ended = connection.as_mut() => Some(ended),
            _ = self.stopping.changed() => {
                finish(connection.as_mut());
                Some(connection.as_mut().await)
            }
            () = activity.idle_for(limit, limit), if self.idle_limit.is_some() => {
                // Tells an HTTP/2 client to send nothing more here. One
                // already on its way is served, and gets the whole limit.
                finish(connection.as_mut());
                tokio::select! {
                    ended = connection.as_mut() => Some(ended),
                    () = activity.idle_for(GOAWAY_GRACE, limit) => None,
                }
            }
        };
        if let Some(Err(e)) = ended {
            tracing::debug!(server = self.server, error = %e, "HTTP connection ended with an error");
        }
    }
}

/// How long an idle connection told to finish has before it's cut.
const GOAWAY_GRACE: Duration = Duration::from_secs(1);

/// The bytes written between two looks at a connection that show a response on
/// its way. Fewer are answers to PINGs.
const PROGRESS_BYTES: u64 = 1024;

/// What keeps a connection from being idle: a request open, or a response the
/// client is still reading. A request ends once its response is buffered, long
/// before a slow client has it.
struct Activity {
    accepted: Instant,
    open: AtomicUsize,
    /// Nanoseconds from `accepted` to the end of the last request.
    last_end: AtomicU64,
    /// Bytes written to the client.
    written: AtomicU64,
}

impl Activity {
    fn new() -> Self {
        Self {
            accepted: Instant::now(),
            open: AtomicUsize::new(0),
            last_end: AtomicU64::new(0),
            written: AtomicU64::new(0),
        }
    }

    /// Ends once the connection has been idle for `limit`, first looking after
    /// `first`.
    ///
    /// It wakes once a `limit` at most from there, so a request sets no timer.
    async fn idle_for(&self, first: Duration, limit: Duration) {
        let mut written = self.written.load(Ordering::Acquire);
        let mut check_at = Instant::now() + first;
        loop {
            tokio::time::sleep_until(check_at).await;
            let now = Instant::now();
            let before = std::mem::replace(&mut written, self.written.load(Ordering::Acquire));
            let sending = written.saturating_sub(before) >= PROGRESS_BYTES;
            let idle_from = if sending || self.open.load(Ordering::Acquire) > 0 {
                now
            } else {
                self.accepted + Duration::from_nanos(self.last_end.load(Ordering::Acquire))
            };
            check_at = idle_from + limit;
            if check_at <= now {
                return;
            }
        }
    }
}

/// A request in progress, until its response's last byte is taken.
struct OpenRequest(Arc<Activity>);

impl OpenRequest {
    fn new(activity: &Arc<Activity>) -> Self {
        activity.open.fetch_add(1, Ordering::AcqRel);
        Self(Arc::clone(activity))
    }

    /// `response`, holding this request open while it has a body to send. An
    /// accepted `CONNECT` stream outlives its response, so its connection
    /// never counts as idle again.
    fn follow(self, tunnel: bool, response: axum::response::Response) -> axum::response::Response {
        if tunnel && response.status().is_success() {
            self.0.open.fetch_add(1, Ordering::AcqRel);
            return response;
        }
        if response.body().is_end_stream() {
            return response;
        }
        response.map(|body| axum::body::Body::new(Followed { body, _open: self }))
    }
}

impl Drop for OpenRequest {
    fn drop(&mut self) {
        let since = u64::try_from(self.0.accepted.elapsed().as_nanos()).unwrap_or(u64::MAX);
        self.0.last_end.fetch_max(since, Ordering::AcqRel);
        self.0.open.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A connection's socket, counting what is written to it.
struct Watched<I> {
    io: I,
    activity: Arc<Activity>,
}

impl<I> Watched<I> {
    fn count(&self, written: Poll<io::Result<usize>>) -> Poll<io::Result<usize>> {
        if let Poll::Ready(Ok(bytes)) = written {
            let written = &self.activity.written;
            written.fetch_add(bytes as u64, Ordering::AcqRel);
        }
        written
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for Watched<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Watched<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write(cx, buf);
        self.count(written)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.count(written)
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

/// A response body whose request stays open until it's dropped.
struct Followed {
    body: axum::body::Body,
    _open: OpenRequest,
}

impl hyper::body::Body for Followed {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

/// The builder of an HTTP/1 connection, and of one that can be HTTP/2 as well.
///
/// They are two because `auto::Builder::http1_only` does nothing for a
/// connection served with upgrades.
fn builders(limits: Limits) -> (http1::Builder, auto::Builder<TokioExecutor>) {
    let mut http1 = http1::Builder::new();
    http1
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_read_timeout);
    let mut any = auto::Builder::new(TokioExecutor::new());
    any.http1()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_read_timeout);
    // CONNECT, so HTTP/2 websockets work as they do under axum::serve.
    any.http2()
        .timer(TokioTimer::new())
        .enable_connect_protocol();
    (http1, any)
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::net::SocketAddr;

    use axum::routing::get;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};

    const LARGE: usize = 4 << 20;

    async fn server(limits: Limits) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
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
        tokio::spawn(serve(listener, router, limits, "test", async {
            let _ = stopped.await;
        }));
        (addr, stop)
    }

    fn limits(max_open_connections: usize, header_read_timeout: Duration) -> Limits {
        Limits {
            max_open_connections,
            header_read_timeout: Some(header_read_timeout),
            http2: true,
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
            let limits = Limits {
                http2,
                ..limits(0, Duration::from_secs(5))
            };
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
            let activity = Arc::new(Activity::new());
            // Idle since before the first look, as after a GOAWAY.
            tokio::time::sleep(LIMIT).await;
            let idle = activity.idle_for(GOAWAY_GRACE, LIMIT);
            let writes = async {
                for _ in 0..200 {
                    tokio::time::sleep(GOAWAY_GRACE / 2).await;
                    activity.written.fetch_add(bytes, Ordering::AcqRel);
                }
            };
            tokio::select! {
                () = idle => assert!(!held, "{bytes} bytes at a time"),
                () = writes => assert!(held, "{bytes} bytes at a time"),
            }
        }
    }

    /// The idle time runs from the end of the last request, however many came
    /// before it, and never while one is open.
    #[tokio::test(start_paused = true)]
    async fn a_connection_is_idle_a_limit_after_its_last_request() {
        const LIMIT: Duration = Duration::from_secs(30);
        let activity = Arc::new(Activity::new());
        let waiting = tokio::spawn({
            let activity = Arc::clone(&activity);
            async move { activity.idle_for(LIMIT, LIMIT).await }
        });
        for _ in 0..3 {
            tokio::time::sleep(LIMIT * 2 / 3).await;
            drop(OpenRequest::new(&activity));
        }
        let long = OpenRequest::new(&activity);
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
            let activity = Arc::new(Activity::new());
            let response = axum::http::Response::builder()
                .status(status)
                .body(axum::body::Body::from(body))
                .expect("response");
            let response = OpenRequest::new(&activity).follow(tunnel, response);
            assert_eq!(open(&activity), held, "{tunnel} {status} {body:?}");
            let sent = axum::body::to_bytes(response.into_body(), 10).await;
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
