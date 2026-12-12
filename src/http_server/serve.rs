// Project:   scalo
// File:      src/http_server/serve.rs
// Purpose:   Serve a router with a header-read timeout and an open-connection cap
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Serving an axum router on a listener. A client has a bounded time to send
//! each request's headers, and at most a capped number of connections stay
//! open at once, so slow or idle clients can't hold sockets without limit.

use std::future::Future;
use std::time::Duration;

use axum::Router;
use axum::extract::ConnectInfo;
use hyper::body::Incoming;
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use hyper_util::service::TowerToHyperService;
use tower::ServiceExt as _;

use crate::accept::ConnectionCap;

/// How a server takes its connections.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Limits {
    /// Most connections open at once, 0 for no limit.
    pub(crate) max_open_connections: usize,
    /// The time a client has to send a request's headers, `None` for no limit.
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
    let graceful = GracefulShutdown::new();
    let builder = builder(limits);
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
        let service = TowerToHyperService::new(tower::service_fn(
            move |request: hyper::Request<Incoming>| {
                let mut request = request.map(axum::body::Body::new);
                request.extensions_mut().insert(ConnectInfo(addr.clone()));
                router.clone().oneshot(request)
            },
        ));
        let connection = builder
            .serve_connection_with_upgrades(TokioIo::new(io), service)
            .into_owned();
        let connection = graceful.watch(connection);
        tokio::spawn(async move {
            let _slot = slot;
            if let Err(e) = connection.await {
                tracing::debug!(server, error = %e, "HTTP connection ended with an error");
            }
        });
    }
    // Closes the socket, so no client waits in the backlog through the drain.
    drop(listener);
    graceful.shutdown().await;
}

fn builder(limits: Limits) -> Builder<TokioExecutor> {
    let mut builder = Builder::new(TokioExecutor::new());
    builder
        .http1()
        .timer(TokioTimer::new())
        .header_read_timeout(limits.header_read_timeout);
    // CONNECT, so HTTP/2 websockets work as they do under axum::serve.
    builder
        .http2()
        .timer(TokioTimer::new())
        .enable_connect_protocol();
    if limits.http2 {
        builder
    } else {
        builder.http1_only()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::net::SocketAddr;

    use axum::routing::get;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};

    async fn server(limits: Limits) -> (SocketAddr, tokio::sync::oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let router = Router::new().route(
            "/peer",
            get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move { peer.to_string() }),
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
