// Project:   scalo
// File:      crates/scalo/src/sub/http_server/tls.rs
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
use tokio::time::Instant;
use tokio_rustls::server::TlsStream;

use crate::accept::ConnectionCap;
use crate::tls::ServerTls;

/// Finished handshakes waiting for axum to take them.
const HANDSHAKED_BACKLOG: usize = 1024;

/// A TCP listener whose connections reach axum after their TLS handshake.
///
/// Handshakes run in their own tasks, each bounded by the handshake timeout,
/// so a slow client holds up nobody else. It accepts only while axum asks for a
/// connection, so a server that stops asking piles up none. Dropping it frees
/// its address.
pub struct TlsListener {
    listener: TcpListener,
    local_addr: SocketAddr,
    tls: ServerTls,
    cap: ConnectionCap,
    /// Until when nothing is accepted, after an error that isn't a client's.
    paused_until: Option<Instant>,
    finished: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    /// Each handshake has a clone, so `finished` never ends.
    handshaking: mpsc::Sender<(TlsStream<TcpStream>, SocketAddr)>,
    server: &'static str,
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
        let (handshaking, finished) = mpsc::channel(HANDSHAKED_BACKLOG);
        Ok(Self {
            listener,
            local_addr,
            tls,
            cap: ConnectionCap::new(max_handshakes),
            paused_until: None,
            finished,
            handshaking,
            server,
        })
    }

    /// Start the handshake of a connection from `peer`, or close it over the
    /// cap.
    fn handshake(&self, stream: TcpStream, peer: SocketAddr) {
        let server = self.server;
        let Some(slot) = self.cap.admit() else {
            #[cfg(feature = "metrics-core")]
            metrics::counter!(
                "http_server_connections_closed_total",
                "server" => server,
                "reason" => "handshakes_over_limit"
            )
            .increment(1);
            tracing::debug!(%peer, server, "connection closed over the TLS handshake limit");
            return;
        };
        let tls = self.tls.clone();
        let handshaking = self.handshaking.clone();
        tokio::spawn(async move {
            let handshake = tokio::select! {
                // accept counts and logs a failed handshake.
                handshake = tls.accept(stream, Some(peer)) => handshake,
                () = handshaking.closed() => return,
            };
            drop(slot);
            if let Ok(stream) = handshake {
                let _ = handshaking.send((stream, peer)).await;
            }
        });
    }
}

impl axum::serve::Listener for TlsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (listener, paused_until) = (&self.listener, self.paused_until);
            let next = async move {
                if let Some(until) = paused_until {
                    tokio::time::sleep_until(until).await;
                }
                listener.accept().await
            };
            let accepted = tokio::select! {
                Some(connection) = self.finished.recv() => return connection,
                accepted = next => accepted,
            };
            self.paused_until = None;
            match accepted {
                Ok((stream, peer)) => self.handshake(stream, peer),
                Err(e) => {
                    if let Some(pause) = crate::accept::pause_for(e.kind()) {
                        tracing::error!(error = %e, listener = "tls", "listener accept failed");
                        self.paused_until = Some(Instant::now() + pause);
                    }
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        Ok(self.local_addr)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use axum::serve::Listener as _;

    use super::*;
    use crate::tls::CryptoProfile;
    use crate::tls::test_pki::{TestCa, connector, server_tls};

    /// The address is free as soon as the listener drops, whatever thread would
    /// have to run for it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_it_frees_the_address() {
        let ca = TestCa::new("listener ca");
        let (tls, _files) = server_tls(&ca, CryptoProfile::DEFAULT, &[]).await;
        let mut address: SocketAddr = "127.0.0.1:0".parse().unwrap();
        for round in 0..50 {
            let listener = TcpListener::bind(address)
                .await
                .unwrap_or_else(|e| panic!("round {round}: {address}: {e}"));
            address = listener.local_addr().unwrap();
            let mut listener = TlsListener::new(listener, tls.clone()).unwrap();
            let asked = tokio::time::timeout(Duration::from_millis(1), listener.accept());
            assert!(asked.await.is_err());
        }
    }

    /// A client part way through its handshake is let go when the listener drops.
    #[tokio::test]
    async fn a_handshake_ends_with_its_listener() {
        use tokio::io::AsyncReadExt as _;

        let ca = TestCa::new("listener ca");
        let (tls, _files) = server_tls(&ca, CryptoProfile::DEFAULT, &[]).await;
        assert!(tls.handshake_timeout() > Duration::from_secs(5));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut listener = TlsListener::new(listener, tls).unwrap();
        let address = axum::serve::Listener::local_addr(&listener).unwrap();
        let mut client = TcpStream::connect(address).await.unwrap();
        let asked = tokio::time::timeout(Duration::from_millis(200), listener.accept());
        assert!(asked.await.is_err(), "the client sends nothing");
        drop(listener);
        let mut byte = [0];
        let ended = tokio::time::timeout(Duration::from_secs(5), client.read(&mut byte));
        let ended = ended.await.expect("the connection is closed");
        assert!(!matches!(ended, Ok(1)), "{ended:?}");
    }

    /// A connection past the handshake cap is closed, counted under the server's
    /// own label.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_handshake_past_the_cap_is_closed_and_counted() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use tokio::io::AsyncReadExt as _;

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let ca = TestCa::new("listener ca");
                let (tls, _files) = server_tls(&ca, CryptoProfile::DEFAULT, &[]).await;
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let mut listener = TlsListener::serving(listener, tls, 1, "otlp").unwrap();
                let address = axum::serve::Listener::local_addr(&listener).unwrap();
                let mut stalled = TcpStream::connect(address).await.unwrap();
                let mut over = TcpStream::connect(address).await.unwrap();
                let (mut first, mut second) = ([0], [0]);
                let closed = tokio::select! {
                    _ = listener.accept() => panic!("neither client finished a handshake"),
                    ended = over.read(&mut first) => ended,
                    () = tokio::time::sleep(Duration::from_secs(5)) => panic!("both are open"),
                };
                assert!(!matches!(closed, Ok(1)), "{closed:?}");
                let open = tokio::time::timeout(Duration::from_millis(100), async {
                    tokio::select! {
                        _ = listener.accept() => {}
                        _ = stalled.read(&mut second) => {}
                    }
                });
                assert!(open.await.is_err(), "the first keeps its slot");
            });
        });
        let closed: Vec<(Vec<String>, DebugValue)> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "http_server_connections_closed_total")
            .map(|(key, _, _, value)| {
                let labels = key.key().labels().map(|label| label.value().to_string());
                (labels.collect(), value)
            })
            .collect();
        let labels = vec!["otlp".to_string(), "handshakes_over_limit".to_string()];
        assert_eq!(closed, [(labels, DebugValue::Counter(1))]);
    }

    /// Nothing is accepted for a server that doesn't ask, so its connections
    /// wait in the kernel's backlog. One that asks gets each of them.
    #[tokio::test]
    async fn a_connection_waits_until_it_is_asked_for() {
        let ca = TestCa::new("listener ca");
        let (tls, _files) = server_tls(&ca, CryptoProfile::DEFAULT, &[]).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut listener = TlsListener::new(listener, tls).unwrap();
        let address = axum::serve::Listener::local_addr(&listener).unwrap();
        let connector = connector(&ca.pem(), None, &[]);
        let mut client = tokio::spawn(async move {
            let stream = TcpStream::connect(address).await.unwrap();
            let name = "localhost".try_into().unwrap();
            connector.connect(name, stream).await.unwrap()
        });
        let unasked = tokio::time::timeout(Duration::from_millis(200), &mut client).await;
        assert!(
            unasked.is_err(),
            "no handshake for a server that isn't asking"
        );
        let asked = tokio::time::timeout(Duration::from_secs(10), listener.accept());
        let (stream, _) = asked.await.expect("accepted once asked");
        let client = client.await.unwrap();
        assert_eq!(
            client.get_ref().0.local_addr().unwrap(),
            stream.get_ref().0.peer_addr().unwrap()
        );
    }
}
