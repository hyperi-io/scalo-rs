// Project:   scalo
// File:      crates/scalo/src/sub/http_server/listen.rs
// Purpose:   The one accept loop every server in the crate starts through
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Accepting connections, capped, each in a task of its own from accept through
//! any TLS handshake to its close.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

use super::serve::Protocols;
use crate::accept::{ConnectionCap, ConnectionSlot, pause_after_error};
#[cfg(feature = "tls")]
use crate::tls::{PeerCertificate, ServerTls};

/// An accepted connection's stream.
#[cfg(feature = "tls")]
pub(super) type Io =
    tokio_util::either::Either<TcpStream, Box<tokio_rustls::server::TlsStream<TcpStream>>>;
#[cfg(not(feature = "tls"))]
pub(super) type Io = TcpStream;

/// How a server takes its connections, and when it closes one.
///
/// An [`HttpServer`](super::HttpServer) starts from its config:
/// [`HttpServer::connections`](super::HttpServer::connections) changes the rest.
#[derive(Clone)]
#[non_exhaustive]
pub struct Connections {
    /// Most open at once, one in its TLS handshake included, 0 for no limit.
    pub max_open: usize,
    /// The time an HTTP/1 client has to finish a request's headers from their
    /// first byte, `None` for no limit. One can take up to twice as long.
    pub headers: Option<Duration>,
    /// The longest a connection stays open with no request, or with a client
    /// that has stopped reading its answer, `None` for no limit.
    pub idle: Option<Duration>,
    /// Serve HTTP/1. Without it `headers` is the time a client has to send the
    /// first bytes of an HTTP/2 connection.
    pub http1: bool,
    /// Serve HTTP/2.
    pub http2: bool,
    /// Requests one HTTP/2 connection may have open at once, `None` for no
    /// limit.
    pub max_streams: Option<u32>,
    /// Requests of one connection answered at once, the rest waiting. `None`
    /// for no limit.
    pub max_requests: Option<usize>,
    /// Ask an HTTP/2 client this often whether it is there, `None` for never.
    pub ping: Option<Duration>,
    /// Close the connection of one that hasn't said so in this time.
    pub ping_timeout: Duration,
    /// Send small writes at once (`TCP_NODELAY`).
    pub nodelay: bool,
    admit: Option<Arc<dyn Fn(SocketAddr) -> bool + Send + Sync>>,
}

impl Connections {
    /// At most `max_open` connections, each closed after `limit` with its
    /// headers unfinished or no request.
    pub(crate) fn new(max_open: usize, limit: Option<Duration>) -> Self {
        Self {
            max_open,
            headers: limit,
            idle: limit,
            http1: true,
            http2: true,
            max_streams: Some(200),
            max_requests: None,
            ping: None,
            ping_timeout: Duration::from_secs(20),
            nodelay: true,
            admit: None,
        }
    }

    /// Take a connection only when `admit` answers true for its address, asked
    /// before any TLS handshake. One turned away is counted as `not_admitted`.
    pub fn admit(&mut self, admit: impl Fn(SocketAddr) -> bool + Send + Sync + 'static) {
        self.admit = Some(Arc::new(admit));
    }
}

/// A limit of `ms` milliseconds, 0 for none.
pub(crate) fn limit(ms: u64) -> Option<Duration> {
    (ms > 0).then(|| Duration::from_millis(ms))
}

/// The label of the gRPC receiver, which has counters of its own.
#[cfg(any(feature = "metrics-core", feature = "transport-grpc"))]
pub(crate) const GRPC: &str = "grpc";

/// Count a connection `server` closed, or never took.
pub(super) fn count_closed(server: &'static str, reason: &'static str) {
    #[cfg(feature = "metrics-core")]
    if server == GRPC {
        metrics::counter!(
            "transport_connections_closed_total",
            "transport" => server,
            "reason" => reason
        )
        .increment(1);
    } else {
        metrics::counter!(
            "http_server_connections_closed_total",
            "server" => server,
            "reason" => reason
        )
        .increment(1);
    }
    #[cfg(not(feature = "metrics-core"))]
    let _ = (server, reason);
}

/// The certificate the client on `io` proved itself with, `None` without one.
#[cfg(feature = "tls")]
pub(super) fn certificate_of(io: &Io) -> Option<Arc<PeerCertificate>> {
    let Io::Right(stream) = io else {
        return None;
    };
    PeerCertificate::of(stream.get_ref().1).map(Arc::new)
}

/// A bound listener and how it is served.
pub(crate) struct Bound {
    pub(crate) listener: TcpListener,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<ServerTls>,
    pub(crate) connections: Connections,
    /// Labels the closed-connection counter and the logs.
    pub(crate) server: &'static str,
}

/// What the open connections are told once the listener is gone.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Stop {
    /// Serve on.
    No,
    /// Take no more requests, and end with those in progress.
    Finish,
    /// End now.
    Cut,
}

impl Stop {
    /// Wait until the server is at `self` or past it. False once the server
    /// waits for its connections no more.
    pub(super) async fn reached(self, stopping: &mut watch::Receiver<Self>) -> bool {
        stopping.wait_for(|stop| *stop >= self).await.is_ok()
    }
}

/// The connections left open after the listener has gone. Those left when it drops
/// are cut.
pub(crate) struct Draining(watch::Sender<Stop>);

impl Draining {
    /// Wait for them to finish.
    pub(crate) async fn finished(&self) {
        self.0.closed().await;
    }
}

impl Drop for Draining {
    fn drop(&mut self) {
        self.0.send_replace(Stop::Cut);
    }
}

impl Bound {
    /// Serve `router` until `shutdown`. The address is free when this returns.
    /// Each request has its client's address as `ConnectInfo<SocketAddr>`, and
    /// a certificate the client proved as `Arc<PeerCertificate>`.
    pub(crate) async fn accept(
        self,
        router: Router,
        shutdown: impl Future<Output = ()>,
    ) -> Draining {
        let server = self.server;
        let cap = ConnectionCap::new(self.connections.max_open);
        let protocols = Arc::new(Protocols::new(&self.connections, server));
        let (stop, stopping) = watch::channel(Stop::No);
        // A server dropped before its shutdown cuts its connections too.
        let draining = Draining(stop);
        let mut shutdown = std::pin::pin!(shutdown);
        loop {
            let (tcp, peer) = tokio::select! {
                accepted = next(&self.listener, server, self.connections.nodelay) => accepted,
                () = &mut shutdown => break,
            };
            let admitted = self
                .connections
                .admit
                .as_ref()
                .is_none_or(|admit| admit(peer));
            let Some(slot) = admitted.then(|| cap.admit()).flatten() else {
                let reason = if admitted {
                    "over_limit"
                } else {
                    "not_admitted"
                };
                count_closed(server, reason);
                tracing::debug!(%peer, server, reason, "connection closed at accept");
                continue;
            };
            let connection = Accepted {
                tcp,
                peer,
                _slot: slot,
                #[cfg(feature = "tls")]
                tls: self.tls.clone(),
                stopping: stopping.clone(),
            };
            tokio::spawn(connection.run(Arc::clone(&protocols), router.clone()));
        }
        draining.0.send_replace(Stop::Finish);
        draining
    }
}

/// The next connection, with `TCP_NODELAY` as asked.
async fn next(
    listener: &TcpListener,
    server: &'static str,
    nodelay: bool,
) -> (TcpStream, SocketAddr) {
    loop {
        match listener.accept().await {
            Ok((tcp, peer)) => {
                if nodelay && let Err(e) = tcp.set_nodelay(true) {
                    tracing::debug!(%peer, server, error = %e, "TCP_NODELAY not set on a connection");
                }
                return (tcp, peer);
            }
            Err(e) => pause_after_error(server, &e).await,
        }
    }
}

/// One connection, from accept to close.
struct Accepted {
    tcp: TcpStream,
    peer: SocketAddr,
    _slot: ConnectionSlot,
    #[cfg(feature = "tls")]
    tls: Option<ServerTls>,
    stopping: watch::Receiver<Stop>,
}

impl Accepted {
    async fn run(self, protocols: Arc<Protocols>, router: Router) {
        #[cfg_attr(not(feature = "tls"), allow(unused_mut))]
        let mut stopping = self.stopping;
        #[cfg(feature = "tls")]
        let io = match self.tls {
            None => Io::Left(self.tcp),
            Some(tls) => tokio::select! {
                // ServerTls::accept counts and logs a failed handshake.
                handshake = tls.accept(self.tcp, Some(self.peer)) => match handshake {
                    Ok(stream) => Io::Right(Box::new(stream)),
                    Err(_) => return,
                },
                _ = Stop::Finish.reached(&mut stopping) => return,
            },
        };
        #[cfg(not(feature = "tls"))]
        let io: Io = self.tcp;
        protocols.serve(io, self.peer, router, stopping).await;
    }
}

#[cfg(test)]
mod tests {
    use axum::routing::get;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::sync::oneshot;

    use super::*;

    const REQUEST: &[u8] = b"GET / HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n";
    const LIMIT: Duration = Duration::from_secs(5);

    async fn bound(max_open: usize) -> (Bound, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("local address");
        let bound = Bound {
            listener,
            #[cfg(feature = "tls")]
            tls: None,
            connections: Connections::new(max_open, None),
            server: "test",
        };
        (bound, address)
    }

    /// What the server sends on `stream` before it closes it.
    async fn until_closed(stream: &mut TcpStream) -> String {
        let mut sent = Vec::new();
        let read = tokio::time::timeout(LIMIT, stream.read_to_end(&mut sent)).await;
        // A cut can reach the client as a reset.
        let _ = read.expect("closed in time");
        String::from_utf8_lossy(&sent).into_owned()
    }

    /// Small HTTP/2 frames wait on the client's delayed ACKs without it.
    #[tokio::test]
    async fn tcp_nodelay_is_on_unless_turned_off() {
        let (bound, address) = bound(0).await;
        assert!(bound.connections.nodelay);
        for nodelay in [true, false] {
            let _client = TcpStream::connect(address).await.expect("connect");
            let (tcp, _) = next(&bound.listener, "test", nodelay).await;
            assert_eq!(tcp.nodelay().expect("an open socket"), nodelay);
        }
    }

    /// A stop lets a request in progress finish, and a cut ends it. Either way
    /// the address is free at once and an idle connection is closed.
    #[tokio::test]
    async fn a_stop_waits_for_a_request_and_a_cut_does_not() {
        for cut in [false, true] {
            let (bound, address) = bound(0).await;
            let (answer, answered) = oneshot::channel::<()>();
            let (asked, seen) = oneshot::channel::<()>();
            let once = std::sync::Mutex::new(Some((asked, answered)));
            let once = Arc::new(once);
            let router = Router::new().route(
                "/",
                get(move || {
                    let taken = once.lock().expect("lock").take();
                    async move {
                        let (asked, answered) = taken.expect("one request");
                        let _ = asked.send(());
                        let _ = answered.await;
                        "whole"
                    }
                }),
            );
            let (stop, stopped) = oneshot::channel::<()>();
            let server = tokio::spawn(bound.accept(router, async { drop(stopped.await) }));
            let mut idle = TcpStream::connect(address).await.expect("connect");
            let mut busy = TcpStream::connect(address).await.expect("connect");
            busy.write_all(REQUEST).await.expect("write");
            seen.await.expect("the request arrived");

            stop.send(()).expect("still serving");
            let draining = server.await.expect("stopped");
            TcpListener::bind(address)
                .await
                .expect("the address is free");
            assert_eq!(until_closed(&mut idle).await, "");
            let left = tokio::time::timeout(Duration::from_millis(200), draining.finished());
            assert!(left.await.is_err(), "the request is still open");
            if cut {
                drop(draining);
                assert_eq!(until_closed(&mut busy).await, "");
                continue;
            }
            answer.send(()).expect("the handler waits");
            let sent = until_closed(&mut busy).await;
            assert!(sent.ends_with("whole"), "{sent}");
            let finished = tokio::time::timeout(LIMIT, draining.finished());
            finished.await.expect("none left");
        }
    }

    /// A server dropped while it takes connections leaves none open.
    #[tokio::test]
    async fn a_dropped_server_cuts_its_connections() {
        let (bound, address) = bound(0).await;
        let router = Router::new().route("/", get(std::future::pending::<()>));
        let server = tokio::spawn(bound.accept(router, std::future::pending()));
        let mut busy = TcpStream::connect(address).await.expect("connect");
        busy.write_all(REQUEST).await.expect("write");
        tokio::time::sleep(Duration::from_millis(50)).await;
        server.abort();
        assert_eq!(until_closed(&mut busy).await, "");
    }

    /// A client part way through its handshake has a place, so the next is
    /// closed at accept. A stop ends its handshake.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn a_handshake_holds_a_place_and_ends_with_the_server() {
        use crate::tls::CryptoProfile;
        use crate::tls::test_pki::{TestCa, connector, server_tls};

        let ca = TestCa::new("listener ca");
        let (tls, _files) = server_tls(&ca, CryptoProfile::DEFAULT, &[]).await;
        let (mut bound, address) = bound(1).await;
        assert!(tls.handshake_timeout() > LIMIT);
        bound.tls = Some(tls);
        let (stop, stopped) = oneshot::channel::<()>();
        let router = Router::new().route("/", get(|| async { "whole" }));
        let server = tokio::spawn(bound.accept(router, async { drop(stopped.await) }));

        let stalled = TcpStream::connect(address).await.expect("connect");
        let mut over = TcpStream::connect(address).await.expect("connect");
        assert_eq!(until_closed(&mut over).await, "");
        drop(stalled);

        let connector = connector(&ca.pem(), None, &[]);
        let deadline = tokio::time::Instant::now() + LIMIT;
        let mut stream = loop {
            let tcp = TcpStream::connect(address).await.expect("connect");
            let name = "localhost".try_into().expect("name");
            match connector.connect(name, tcp).await {
                Ok(stream) => break stream,
                Err(e) => assert!(tokio::time::Instant::now() < deadline, "no place: {e}"),
            }
        };
        stream.write_all(REQUEST).await.expect("write");
        let mut sent = String::new();
        // The server closes with no close_notify, which rustls reports.
        let _ = tokio::time::timeout(LIMIT, stream.read_to_string(&mut sent)).await;
        assert!(sent.ends_with("whole"), "{sent}");
        drop(stream);

        let mut stalled = loop {
            let mut tcp = TcpStream::connect(address).await.expect("connect");
            let mut byte = [0];
            let read = tokio::time::timeout(Duration::from_millis(200), tcp.read(&mut byte));
            if read.await.is_err() {
                break tcp;
            }
        };
        stop.send(()).expect("still serving");
        let draining = server.await.expect("stopped");
        let finished = tokio::time::timeout(LIMIT, draining.finished());
        finished.await.expect("the handshake ended");
        assert_eq!(until_closed(&mut stalled).await, "");
    }

    /// Without HTTP/1 a client has the header limit to send its preface, and one
    /// that has sent it may then stay silent.
    #[tokio::test]
    async fn an_http2_client_has_a_limited_time_to_send_its_preface() {
        const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\0\0\0\x04\0\0\0\0\0";
        for (sent, stays) in [(0, false), (23, false), (PREFACE.len(), true)] {
            let (mut bound, address) = bound(0).await;
            bound.connections.http1 = false;
            bound.connections.headers = Some(Duration::from_millis(300));
            tokio::spawn(bound.accept(Router::new(), std::future::pending()));
            let mut client = TcpStream::connect(address).await.expect("connect");
            client.write_all(&PREFACE[..sent]).await.expect("write");
            let mut rest = Vec::new();
            let closed =
                tokio::time::timeout(Duration::from_millis(1_500), client.read_to_end(&mut rest));
            assert_eq!(closed.await.is_err(), stays, "{sent} bytes sent");
        }
    }

    /// Each request says which certificate its client proved, and an address
    /// `admit` turns away never gets as far as a handshake.
    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn a_request_carries_its_clients_certificate() {
        use crate::tls::test_pki::{TestCa, connector, server_tls_with};
        use crate::tls::{ClientAuth, CryptoProfile};

        let ca = TestCa::new("listener ca");
        let leaf = ca.client("robot");
        for admitted in [true, false] {
            let profile = CryptoProfile::DEFAULT;
            let (tls, _files) = server_tls_with(&ca, profile, &[], ClientAuth::Required).await;
            let (mut bound, address) = bound(0).await;
            bound.tls = Some(tls);
            bound.connections.admit(move |_| admitted);
            let certificate =
                |peer: axum::Extension<Arc<PeerCertificate>>| async move { peer.der.to_vec() };
            let router = Router::new().route("/", get(certificate));
            tokio::spawn(bound.accept(router, std::future::pending()));

            let connector = connector(&ca.pem(), Some(&leaf), &[]);
            let tcp = TcpStream::connect(address).await.expect("connect");
            let host = "localhost".try_into().expect("name");
            let connected = connector.connect(host, tcp).await;
            assert_eq!(connected.is_ok(), admitted);
            let Ok(mut stream) = connected else {
                continue;
            };
            stream.write_all(REQUEST).await.expect("write");
            let mut sent = Vec::new();
            let _ = tokio::time::timeout(LIMIT, stream.read_to_end(&mut sent)).await;
            assert!(sent.ends_with(&leaf.der), "{} bytes sent", sent.len());
        }
    }
}
