// Project:   scalo
// File:      src/http_server/tls.rs
// Purpose:   axum listener that hands over connections after the TLS handshake
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! An [`axum::serve::Listener`] that terminates TLS with a [`ServerTls`].

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_rustls::server::TlsStream;

use crate::accept::ConnectionCap;
use crate::tls::ServerTls;

/// Finished handshakes waiting for axum to take them.
const HANDSHAKED_BACKLOG: usize = 1024;

/// A TCP listener whose connections reach axum after their TLS handshake.
///
/// Handshakes run in their own tasks, each bounded by the handshake timeout,
/// so a slow client holds up nobody else. Dropping the listener stops
/// accepting.
pub struct TlsListener {
    connections: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    local_addr: SocketAddr,
    accept_loop: JoinHandle<()>,
}

impl TlsListener {
    /// Accept on `listener` and hand each connection through `tls`.
    ///
    /// # Errors
    ///
    /// The listener's local address cannot be read.
    pub fn new(listener: TcpListener, tls: ServerTls) -> io::Result<Self> {
        Self::with_max_handshakes(listener, tls, 0)
    }

    /// [`new`](Self::new), with at most `max_handshakes` in flight (0 for no
    /// limit). A connection past it is closed at accept and counted in
    /// `http_server_connections_closed_total{reason="handshakes_over_limit"}`.
    ///
    /// # Errors
    ///
    /// The listener's local address cannot be read.
    pub fn with_max_handshakes(
        listener: TcpListener,
        tls: ServerTls,
        max_handshakes: usize,
    ) -> io::Result<Self> {
        Self::serving(listener, tls, max_handshakes, "http")
    }

    /// [`with_max_handshakes`](Self::with_max_handshakes), counted under the
    /// `server` label.
    pub(crate) fn serving(
        listener: TcpListener,
        tls: ServerTls,
        max_handshakes: usize,
        server: &'static str,
    ) -> io::Result<Self> {
        let local_addr = listener.local_addr()?;
        let (sender, connections) = mpsc::channel(HANDSHAKED_BACKLOG);
        let cap = ConnectionCap::new(max_handshakes);
        let accept_loop = tokio::spawn(accept_loop(listener, tls, cap, sender, server));
        Ok(Self {
            connections,
            local_addr,
            accept_loop,
        })
    }
}

impl Drop for TlsListener {
    fn drop(&mut self) {
        self.accept_loop.abort();
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.connections.recv().await {
            Some(connection) => connection,
            // The accept loop holds a sender until it is aborted on drop.
            None => std::future::pending().await,
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

async fn accept_loop(
    listener: TcpListener,
    tls: ServerTls,
    cap: ConnectionCap,
    sender: mpsc::Sender<(TlsStream<TcpStream>, SocketAddr)>,
    server: &'static str,
) {
    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(connection) => connection,
            Err(e) => {
                crate::accept::pause_after_error("tls", &e).await;
                continue;
            }
        };
        let Some(slot) = cap.admit() else {
            #[cfg(feature = "metrics-core")]
            metrics::counter!(
                "http_server_connections_closed_total",
                "server" => server,
                "reason" => "handshakes_over_limit"
            )
            .increment(1);
            tracing::debug!(%peer, server, "connection closed over the TLS handshake limit");
            continue;
        };
        let tls = tls.clone();
        let sender = sender.clone();
        tokio::spawn(async move {
            // accept counts and logs a failed handshake.
            let handshake = tls.accept(stream, Some(peer)).await;
            drop(slot);
            if let Ok(stream) = handshake {
                let _ = sender.send((stream, peer)).await;
            }
        });
    }
}
