// Project:   scalo
// File:      src/transport/grpc/incoming.rs
// Purpose:   The receive server's accepted connections, capped and past any TLS handshake
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The incoming stream the receive server serves from.
//!
//! The stream owns the listener, so dropping it closes the socket at once and
//! the server frees its port when it stops. A connection past the listener's
//! cap is closed as it is accepted, before any byte of it is read. Each TLS
//! connection runs its handshake in its own task and reaches tonic once the
//! handshake completes.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_rustls::server::TlsStream;
use tokio_stream::Stream;
use tonic::transport::server::Connected;

use crate::accept::{ConnectionCap, ConnectionSlot, pause_for};
use crate::tls::ServerTls;

/// Finished handshakes waiting for tonic to take them.
const HANDSHAKED_BACKLOG: usize = 1024;

/// An accepted connection's stream.
enum Io {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

/// An accepted connection as tonic's server takes it, holding its place
/// under the listener's cap until it closes.
pub(super) struct Connection {
    io: Io,
    _slot: ConnectionSlot,
}

impl Connection {
    #[cfg(test)]
    pub(super) fn nodelay(&self) -> io::Result<bool> {
        match &self.io {
            Io::Plain(tcp) => tcp.nodelay(),
            Io::Tls(tls) => tls.get_ref().0.nodelay(),
        }
    }
}

impl Connected for Connection {
    type ConnectInfo = ();

    fn connect_info(&self) -> Self::ConnectInfo {}
}

impl AsyncRead for Connection {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
            Io::Tls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut self.get_mut().io {
            Io::Plain(tcp) => Pin::new(tcp).poll_write(cx, buf),
            Io::Tls(tls) => Pin::new(tls.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(tcp) => Pin::new(tcp).poll_flush(cx),
            Io::Tls(tls) => Pin::new(tls.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut self.get_mut().io {
            Io::Plain(tcp) => Pin::new(tcp).poll_shutdown(cx),
            Io::Tls(tls) => Pin::new(tls.as_mut()).poll_shutdown(cx),
        }
    }
}

/// The listener's connections, accepted under its cap and past any TLS
/// handshake.
pub(super) struct Incoming {
    listener: TcpListener,
    tls: Option<ServerTls>,
    cap: ConnectionCap,
    /// Kept so the handshake channel stays open while the stream lives.
    sender: mpsc::Sender<Connection>,
    handshaked: mpsc::Receiver<Connection>,
    /// Set after an accept error that is not the client's, until it passes.
    pause: Option<Pin<Box<tokio::time::Sleep>>>,
}

impl Incoming {
    /// `listener`'s connections, at most `max_connections` open at once (0 is
    /// no limit), each through `tls` when it is set.
    pub(super) fn new(
        listener: TcpListener,
        tls: Option<ServerTls>,
        max_connections: usize,
    ) -> Self {
        let (sender, handshaked) = mpsc::channel(HANDSHAKED_BACKLOG);
        Self {
            listener,
            tls,
            cap: ConnectionCap::new(max_connections),
            sender,
            handshaked,
            pause: None,
        }
    }

    /// `tcp` with its place under the cap, or `None` when it is closed over
    /// the cap or still in its TLS handshake.
    fn admit(&self, tcp: TcpStream, peer: SocketAddr) -> Option<Connection> {
        let Some(slot) = self.cap.admit() else {
            metrics::counter!(
                "transport_connections_closed_total",
                "transport" => "grpc",
                "reason" => "over_limit"
            )
            .increment(1);
            tracing::debug!(%peer, "gRPC: connection closed over max_connections");
            return None;
        };
        // As the client sets it, so a small HTTP/2 frame isn't held for a delayed ACK.
        if let Err(e) = tcp.set_nodelay(true) {
            tracing::debug!(%peer, error = %e, "gRPC: TCP_NODELAY not set on a connection");
        }
        let Some(tls) = self.tls.clone() else {
            return Some(Connection {
                io: Io::Plain(tcp),
                _slot: slot,
            });
        };
        let sender = self.sender.clone();
        tokio::spawn(async move {
            // ServerTls::accept counts and logs a failed handshake.
            if let Ok(stream) = tls.accept(tcp, Some(peer)).await {
                // The receiver is gone once the server has stopped.
                let _ = sender
                    .send(Connection {
                        io: Io::Tls(Box::new(stream)),
                        _slot: slot,
                    })
                    .await;
            }
        });
        None
    }
}

impl Stream for Incoming {
    type Item = io::Result<Connection>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        loop {
            if let Some(pause) = this.pause.as_mut() {
                if pause.as_mut().poll(cx).is_pending() {
                    break;
                }
                this.pause = None;
            }
            match this.listener.poll_accept(cx) {
                Poll::Ready(Ok((tcp, peer))) => {
                    if let Some(connection) = this.admit(tcp, peer) {
                        return Poll::Ready(Some(Ok(connection)));
                    }
                }
                Poll::Ready(Err(e)) => {
                    let Some(pause) = pause_for(e.kind()) else {
                        tracing::debug!(error = %e, "gRPC: connection failed before accept");
                        continue;
                    };
                    tracing::error!(error = %e, listener = "grpc", "listener accept failed");
                    this.pause = Some(Box::pin(tokio::time::sleep(pause)));
                }
                Poll::Pending => break,
            }
        }
        this.handshaked
            .poll_recv(cx)
            .map(|connection| connection.map(Ok))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt as _;
    use tokio_stream::StreamExt as _;

    use super::*;

    async fn listening(max_connections: usize) -> (Incoming, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind a loopback port");
        let addr = listener.local_addr().expect("the bound address");
        (Incoming::new(listener, None, max_connections), addr)
    }

    #[tokio::test]
    async fn an_accepted_connection_has_tcp_nodelay_on() {
        let (mut incoming, addr) = listening(0).await;
        let _client = TcpStream::connect(addr).await.expect("connect");
        let accepted = incoming
            .next()
            .await
            .expect("a connection is accepted")
            .expect("the accept succeeds");
        assert!(
            accepted.nodelay().expect("read TCP_NODELAY"),
            "Nagle is on for an accepted connection"
        );
    }

    /// Past the cap a connection is closed at accept, and a closed one frees
    /// its place for the next.
    #[tokio::test]
    async fn a_listener_holds_at_most_max_connections() {
        let (mut incoming, addr) = listening(1).await;
        let _first = TcpStream::connect(addr).await.expect("connect the first");
        let held = incoming
            .next()
            .await
            .expect("the first is accepted")
            .expect("the accept succeeds");

        let mut over = TcpStream::connect(addr).await.expect("connect the second");
        let next = tokio::time::timeout(Duration::from_millis(200), incoming.next()).await;
        assert!(
            next.is_err(),
            "a connection over the cap reached the server"
        );
        let mut byte = [0_u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(5), over.read(&mut byte))
            .await
            .expect("the over-cap connection closes");
        assert_eq!(read.unwrap_or(0), 0, "the over-cap connection is closed");

        drop(held);
        let _third = TcpStream::connect(addr).await.expect("connect the third");
        let accepted = tokio::time::timeout(Duration::from_secs(5), incoming.next())
            .await
            .expect("a freed place takes the next connection");
        assert!(accepted.is_some_and(|c| c.is_ok()));
    }
}
