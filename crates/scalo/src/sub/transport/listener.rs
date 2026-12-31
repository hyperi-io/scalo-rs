// Project:   scalo
// File:      crates/scalo/src/sub/transport/listener.rs
// Purpose:   Bind a TCP listener with a chosen receive buffer
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The listener every TCP receiver binds, and the default a pressure guard gives it.

use std::io;
use std::net::SocketAddr;

use tokio::net::{TcpListener, TcpSocket};

use super::error::{TransportError, TransportResult};

/// The receive buffer a scalo receiver asks for when a pressure governor or a
/// memory guard is attached and its config sets none: 128 KiB.
pub const GUARDED_RECV_BUFFER_BYTES: u32 = 128 * 1024;

/// A listener's settings, for [`check_listen`].
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Listening<'a> {
    /// The address it binds, `host:port`.
    pub address: &'a str,
    /// Whether it has TLS.
    pub has_tls: bool,
    /// Whether its config lets it go without.
    pub allow_insecure_transport: bool,
    /// [`crate::env::is_production`]'s answer, passed in so a caller can test
    /// both.
    pub is_production: bool,
}

impl<'a> Listening<'a> {
    /// A listener on `address` with no TLS and no leave to go without, judged
    /// by [`crate::env::is_production`]. Set the fields that differ.
    #[must_use]
    pub fn new(address: &'a str) -> Self {
        Self {
            address,
            has_tls: false,
            allow_insecure_transport: false,
            is_production: crate::env::is_production(),
        }
    }
}

/// The rule the gRPC and OTLP receivers have on plaintext: in production, a
/// listener off loopback has TLS or says that it goes without. An app that
/// binds its own listener calls this with its own config.
///
/// # Errors
///
/// `TransportError::Config` when it would take data unencrypted.
pub fn check_listen(listener: &Listening<'_>) -> TransportResult<()> {
    if !listener.is_production
        || listener.has_tls
        || listener.allow_insecure_transport
        || is_loopback(listener.address)
    {
        return Ok(());
    }
    Err(TransportError::Config(
        "a listener with no TLS receives data unencrypted and is not permitted in production \
         -- set its TLS section, or set allow_insecure_transport=true to deliberately opt in \
         (e.g. mesh-encrypted in-cluster traffic)"
            .to_string(),
    ))
}

/// Whether `listen` names loopback, so its traffic never leaves the host: an IP
/// in 127.0.0.0/8, `::1` or `localhost`. The bind rejects `localhost`, which isn't
/// an IP.
fn is_loopback(listen: &str) -> bool {
    listen
        .rsplit_once(':')
        .is_some_and(|(host, _)| crate::loopback::is_loopback(host))
}

/// The pending connections `TcpListener::bind` asks for.
const BACKLOG: u32 = 128;

/// Bind `addr`, with `SO_RCVBUF` set to `recv_buffer_bytes` on every
/// connection it accepts. `None` or 0 is [`TcpListener::bind`], where the
/// kernel sizes each buffer.
///
/// A set size turns the kernel's own sizing off, so one connection carries at
/// most about one buffer per round trip. Linux reports double the size asked
/// for. A size the kernel cuts short is logged.
///
/// # Errors
///
/// The error from making, sizing or binding the socket.
pub async fn bind_tcp(addr: SocketAddr, recv_buffer_bytes: Option<u32>) -> io::Result<TcpListener> {
    let listener = match recv_buffer_bytes.filter(|&bytes| bytes > 0) {
        Some(asked) => bind_sized(addr, asked)?,
        None => TcpListener::bind(addr).await?,
    };
    #[cfg(all(test, feature = "transport-proxy"))]
    test_sizes::note(&listener, recv_buffer_bytes);
    Ok(listener)
}

fn bind_sized(addr: SocketAddr, asked: u32) -> io::Result<TcpListener> {
    let socket = if addr.is_ipv4() {
        TcpSocket::new_v4()
    } else {
        TcpSocket::new_v6()
    }?;
    // Windows would let another process take a port in use.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    // Before `listen`: the window a peer is offered is fixed at its handshake.
    socket.set_recv_buffer_size(asked)?;
    let reported = socket.recv_buffer_size()?;
    if let Some(granted) = cut_short(u64::from(asked), u64::from(reported)) {
        tracing::warn!(
            %addr,
            asked,
            granted,
            "TCP receive buffer is smaller than asked for: raise net.core.rmem_max on Linux"
        );
    }
    socket.bind(addr)?;
    socket.listen(BACKLOG)
}

/// The size granted when the kernel gave less than `asked`, from the size it
/// reports, which on Linux is double the grant.
pub(super) fn cut_short(asked: u64, reported: u64) -> Option<u64> {
    let granted = if cfg!(target_os = "linux") {
        reported / 2
    } else {
        reported
    };
    (granted < asked).then_some(granted)
}

/// The size a receiver binds with: its config's, else
/// [`GUARDED_RECV_BUFFER_BYTES`] when `guarded`.
#[cfg(any(
    feature = "transport-grpc",
    all(
        any(feature = "transport-http", feature = "transport-otlp"),
        feature = "http-server"
    ),
    feature = "transport-syslog"
))]
pub(crate) fn recv_buffer(configured: Option<u32>, guarded: bool) -> Option<u32> {
    configured.or_else(|| guarded.then_some(GUARDED_RECV_BUFFER_BYTES))
}

/// The size each listener was bound with, `None` for the kernel's own.
#[cfg(all(test, feature = "transport-proxy"))]
mod test_sizes {
    use std::collections::HashMap;
    use std::net::SocketAddr;

    use parking_lot::Mutex;
    use tokio::net::TcpListener;

    pub(super) static BOUND: Mutex<Option<HashMap<SocketAddr, Option<u32>>>> = Mutex::new(None);

    pub(super) fn note(listener: &TcpListener, asked: Option<u32>) {
        let addr = listener.local_addr().unwrap();
        let asked = asked.filter(|&bytes| bytes > 0);
        BOUND.lock().get_or_insert_default().insert(addr, asked);
    }
}

#[cfg(all(test, feature = "transport-proxy"))]
mod tests {
    use tokio::net::TcpStream;

    use super::*;

    /// `SO_RCVBUF` as the kernel reports it on a connection `listener` accepts.
    async fn accepted(listener: &TcpListener) -> usize {
        let addr = listener.local_addr().unwrap();
        let (client, server) = tokio::join!(TcpStream::connect(addr), listener.accept());
        client.unwrap();
        let (server, _) = server.unwrap();
        socket2::SockRef::from(&server).recv_buffer_size().unwrap()
    }

    /// What the kernel reports once `asked` is set, its cap included.
    fn reported(asked: u32) -> usize {
        let socket = TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(asked).unwrap();
        socket.recv_buffer_size().unwrap() as usize
    }

    #[test]
    fn a_grant_below_the_size_asked_for_is_cut_short() {
        let doubled = if cfg!(target_os = "linux") { 2 } else { 1 };
        for (asked, granted, short) in [
            (131_072, 131_072, None),
            (131_072, 212_992, None),
            // Doubled, the grant reads as more than was asked for.
            (300_000, 212_992, Some(212_992)),
            (8 << 20, 212_992, Some(212_992)),
        ] {
            assert_eq!(cut_short(asked, granted * doubled), short, "{asked}");
        }
    }

    #[tokio::test]
    async fn an_accepted_connection_has_the_size_asked_for() {
        for host in ["127.0.0.1:0", "[::1]:0"] {
            let addr: SocketAddr = host.parse().unwrap();
            if addr.is_ipv6() && std::net::TcpListener::bind(addr).is_err() {
                continue; // no IPv6 loopback here
            }
            let kernel = accepted(&TcpListener::bind(addr).await.unwrap()).await;
            for unset in [None, Some(0)] {
                let listener = bind_tcp(addr, unset).await.unwrap();
                assert_eq!(accepted(&listener).await, kernel, "{host} {unset:?}");
            }
            for asked in [32 * 1024, GUARDED_RECV_BUFFER_BYTES] {
                let listener = bind_tcp(addr, Some(asked)).await.unwrap();
                assert_eq!(accepted(&listener).await, reported(asked), "{host} {asked}");
            }
        }
    }

    /// A port with a connection in `TIME_WAIT` binds again at once.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_sized_listener_takes_its_port_back() {
        let listener = bind_tcp("127.0.0.1:0".parse().unwrap(), Some(32 * 1024))
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let client = TcpStream::connect(addr).await.unwrap();
        // The server closes first, so its end is the one left waiting.
        drop(listener.accept().await.unwrap());
        drop(client);
        drop(listener);
        bind_tcp(addr, Some(32 * 1024)).await.unwrap();
    }

    #[tokio::test]
    async fn a_port_in_use_is_an_error() {
        let held = bind_tcp("127.0.0.1:0".parse().unwrap(), Some(32 * 1024))
            .await
            .unwrap();
        let addr = held.local_addr().unwrap();
        let refused = bind_tcp(addr, Some(32 * 1024)).await.unwrap_err();
        assert_eq!(refused.kind(), io::ErrorKind::AddrInUse);
    }

    #[cfg(any(
        feature = "transport-grpc",
        all(feature = "transport-http", feature = "http-server"),
        feature = "transport-syslog"
    ))]
    #[test]
    fn config_wins_and_a_guard_sets_the_default() {
        for (configured, guarded, want) in [
            (None, false, None),
            (None, true, Some(131_072)),
            (Some(4096), false, Some(4096)),
            (Some(4096), true, Some(4096)),
            (Some(0), true, Some(0)),
        ] {
            assert_eq!(recv_buffer(configured, guarded), want);
        }
    }

    /// Each receiver binds with its config's size, the guarded default or the
    /// kernel's own.
    #[cfg(all(
        feature = "governor",
        feature = "transport-grpc",
        feature = "transport-http",
        feature = "http-server",
        feature = "transport-otlp",
        feature = "transport-syslog"
    ))]
    #[tokio::test]
    async fn every_receiver_binds_with_the_size_it_should() {
        use std::sync::Arc;

        use crate::governor::{Hysteresis, UnifiedPressure};
        use crate::memory::{MemoryGuard, MemoryGuardConfig};
        use crate::tls::ServerTlsConfig;
        use crate::tls::test_pki::{TestCa, write};
        use crate::transport::TransportBase;
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::http::{HttpTransport, HttpTransportConfig};
        use crate::transport::otlp::{OtlpListenConfig, OtlpReceiver};
        use crate::transport::syslog::{SyslogListenConfig, SyslogReceiver};

        let of = |addr: SocketAddr| test_sizes::BOUND.lock().as_ref().unwrap()[&addr];
        let listen = Some("127.0.0.1:0".to_string());
        let dir = tempfile::tempdir().unwrap();
        let server = TestCa::new("listener test CA").server("receiver");
        let (cert, key) = (dir.path().join("server.pem"), dir.path().join("server.key"));
        write(&cert, &server.cert_pem);
        write(&key, &server.key_pem);
        for (configured, guarded, want) in [
            (None, false, None),
            (None, true, Some(GUARDED_RECV_BUFFER_BYTES)),
            (Some(32 * 1024), true, Some(32 * 1024)),
            (Some(32 * 1024), false, Some(32 * 1024)),
            (Some(0), true, None),
        ] {
            let case = format!("{configured:?} guarded={guarded}");
            let pressure = guarded.then(|| {
                Arc::new(UnifiedPressure::new(
                    Vec::new(),
                    Hysteresis::new(0.8, 0.5).unwrap(),
                ))
            });

            let config = GrpcConfig {
                listen: listen.clone(),
                tcp_recv_buffer_bytes: configured,
                ..GrpcConfig::default()
            };
            let grpc = GrpcTransport::with_pressure(&config, pressure.clone())
                .await
                .unwrap();
            assert_eq!(of(grpc.local_addr().unwrap()), want, "grpc {case}");
            grpc.close().await.unwrap();

            if guarded {
                let guard = Arc::new(MemoryGuard::new(MemoryGuardConfig::default()));
                let builder = GrpcTransport::builder(&config).memory_guard(guard);
                let grpc = builder.start().await.unwrap();
                assert_eq!(of(grpc.local_addr().unwrap()), want, "grpc guard {case}");
                grpc.close().await.unwrap();
            }

            let config = HttpTransportConfig {
                listen: listen.clone(),
                tcp_recv_buffer_bytes: configured,
                ..HttpTransportConfig::default()
            };
            let http = HttpTransport::with_pressure(&config, pressure.clone())
                .await
                .unwrap();
            assert_eq!(of(http.local_addr().unwrap()), want, "http {case}");
            http.close().await.unwrap();

            let config = OtlpListenConfig {
                address: "127.0.0.1:0".to_string(),
                tcp_recv_buffer_bytes: configured,
                ..OtlpListenConfig::default()
            };
            let mut builder = OtlpReceiver::builder(&config);
            if let Some(pressure) = &pressure {
                builder = builder.pressure(Arc::clone(pressure));
            }
            let otlp = builder.start().await.unwrap();
            assert_eq!(of(otlp.local_addr()), want, "otlp {case}");
            otlp.close().await.unwrap();

            let config = SyslogListenConfig {
                tcp_address: listen.clone(),
                tls_address: listen.clone(),
                tls: Some(ServerTlsConfig {
                    reload_interval_secs: 0,
                    ..ServerTlsConfig::from_files(cert.clone(), key.clone())
                }),
                tcp_recv_buffer_bytes: configured,
                ..SyslogListenConfig::default()
            };
            let syslog = SyslogReceiver::with_pressure(&config, pressure)
                .await
                .unwrap();
            assert_eq!(of(syslog.tcp_addr().unwrap()), want, "syslog {case}");
            assert_eq!(of(syslog.tls_addr().unwrap()), want, "syslog TLS {case}");
            syslog.close().await.unwrap();
        }
    }
}
