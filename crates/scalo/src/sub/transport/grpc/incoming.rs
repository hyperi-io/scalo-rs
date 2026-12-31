// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/incoming.rs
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
//! handshake completes. A connection that doesn't send its HTTP/2 preface in
//! time is closed, because keepalive starts only behind the preface.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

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

/// The bytes a client opens an HTTP/2 connection with, RFC 9113 section 3.4.
const PREFACE_LEN: usize = 24;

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
    /// What is left of the preface and the time to send it, `None` once it's
    /// in or with no limit.
    preface: Option<(usize, Pin<Box<tokio::time::Sleep>>)>,
}

impl Connection {
    fn new(io: Io, slot: ConnectionSlot, limit: Option<Duration>) -> Self {
        Self {
            io,
            _slot: slot,
            preface: limit.map(|limit| (PREFACE_LEN, Box::pin(tokio::time::sleep(limit)))),
        }
    }

    /// Count `read` bytes against the preface, or an error once its time is up.
    fn check_preface(&mut self, read: usize, cx: &mut Context<'_>) -> io::Result<()> {
        let Some((left, limit)) = self.preface.as_mut() else {
            return Ok(());
        };
        *left = left.saturating_sub(read);
        if *left == 0 {
            self.preface = None;
        } else if limit.as_mut().poll(cx).is_ready() {
            metrics::counter!(
                "transport_connections_closed_total",
                "transport" => "grpc",
                "reason" => "no_preface"
            )
            .increment(1);
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(())
    }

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
        let this = self.get_mut();
        let before = buf.filled().len();
        let polled = match &mut this.io {
            Io::Plain(tcp) => Pin::new(tcp).poll_read(cx, buf),
            Io::Tls(tls) => Pin::new(tls.as_mut()).poll_read(cx, buf),
        };
        this.check_preface(buf.filled().len() - before, cx)?;
        polled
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
    preface_timeout: Option<Duration>,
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
            preface_timeout: None,
            sender,
            handshaked,
            pause: None,
        }
    }

    /// Close a connection that hasn't sent its HTTP/2 preface `ms` after the
    /// accept or the TLS handshake, 0 for no limit.
    pub(super) fn preface_timeout(mut self, ms: u64) -> Self {
        self.preface_timeout = (ms > 0).then(|| Duration::from_millis(ms));
        self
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
        let limit = self.preface_timeout;
        let Some(tls) = self.tls.clone() else {
            return Some(Connection::new(Io::Plain(tcp), slot, limit));
        };
        let sender = self.sender.clone();
        tokio::spawn(async move {
            // ServerTls::accept counts and logs a failed handshake.
            if let Ok(stream) = tls.accept(tcp, Some(peer)).await {
                // The receiver is gone once the server has stopped.
                let _ = sender
                    .send(Connection::new(Io::Tls(Box::new(stream)), slot, limit))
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
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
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

    /// A client that stops short of the preface fails its read when the time
    /// is up, and one that sent it is left alone.
    #[tokio::test]
    async fn a_connection_has_a_limited_time_to_send_its_preface() {
        for (sent, open) in [(0, false), (PREFACE_LEN - 1, false), (PREFACE_LEN, true)] {
            let (incoming, addr) = listening(0).await;
            let mut incoming = incoming.preface_timeout(200);
            let mut client = TcpStream::connect(addr).await.expect("connect");
            let mut accepted = incoming
                .next()
                .await
                .expect("a connection is accepted")
                .expect("the accept succeeds");
            client.write_all(&vec![0; sent]).await.expect("write");
            let mut read = vec![0; PREFACE_LEN];
            let mut got = 0;
            let ended = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    match accepted.read(&mut read).await {
                        Ok(n) => got += n,
                        Err(e) => break e.kind(),
                    }
                }
            })
            .await;
            assert_eq!(ended.is_err(), open, "{sent} bytes sent");
            // A late first read can end in the error with its bytes taken.
            assert!(got == sent || !open, "{got} of {sent} bytes read");
            if let Ok(kind) = ended {
                assert_eq!(kind, io::ErrorKind::TimedOut);
            }
        }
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
