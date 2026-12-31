// Project:   scalo
// File:      crates/scalo/src/sub/transport/syslog/stream.rs
// Purpose:   TCP and TLS connections to a syslog receiver
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls_pki_types::ServerName;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio_rustls::TlsConnector;

use crate::transport::ConnectResolver;
use crate::transport::proxy::{ProxyDialer, ProxyError, ProxyRefused, Scheme};

/// A connection that can be written to and checked for a close by the peer.
pub(super) trait Connection: AsyncRead + AsyncWrite + Send + Unpin {}

impl<T: AsyncRead + AsyncWrite + Send + Unpin> Connection for T {}

pub(super) type Stream = Box<dyn Connection>;

/// Why a connection could not be made.
#[derive(Debug)]
pub(super) enum ConnectError {
    /// The receiver could not be reached in time, or the handshake broke off:
    /// try again later.
    Unreachable(io::Error),
    /// The TLS handshake failed: a refused certificate, name or key pin, or no
    /// version, suite or group in common. No retry fixes it.
    Trust(String),
    /// The proxy refused to open a tunnel to the receiver.
    Refused(ProxyRefused),
}

impl std::fmt::Display for ConnectError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable(e) => write!(f, "unreachable: {e}"),
            Self::Trust(e) => write!(f, "TLS refused: {e}"),
            Self::Refused(e) => write!(f, "{e}"),
        }
    }
}

/// Opens connections to one receiver, directly, through the proxy, or where
/// the resolver says.
pub(super) struct Connector {
    host: String,
    port: u16,
    timeout: Duration,
    tls: Option<ConnectorTls>,
    dialer: ProxyDialer,
    resolver: Option<Arc<dyn ConnectResolver>>,
}

/// The client TLS a connector runs over each connection.
pub(super) struct ConnectorTls {
    pub(super) config: Arc<rustls::ClientConfig>,
    pub(super) server_name: ServerName<'static>,
    /// Names a handshake failure.
    pub(super) settings: crate::tls::ProfileSettings,
}

impl Connector {
    pub(super) fn new(
        (host, port): (String, u16),
        timeout: Duration,
        tls: Option<ConnectorTls>,
        dialer: ProxyDialer,
        resolver: Option<Arc<dyn ConnectResolver>>,
    ) -> Self {
        Self {
            host,
            port,
            timeout,
            tls,
            dialer,
            resolver,
        }
    }

    /// The connect timeout, which also bounds a RELP open.
    pub(super) fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Where the next connection goes: the resolver's answer at the address's
    /// port, or `None` with no resolver, to dial the host by name.
    pub(super) fn target(&self) -> Result<Option<SocketAddr>, ConnectError> {
        let Some(resolver) = &self.resolver else {
            return Ok(None);
        };
        crate::transport::resolver::dial_address(
            resolver.as_ref(),
            &self.host,
            Some(self.port),
            self.port,
        )
        .map(Some)
        .map_err(|e| ConnectError::Unreachable(io::Error::other(e)))
    }

    /// A new connection to `target`, else to the host by name, its TLS
    /// handshake done, within the connect timeout. TLS checks the host's name
    /// either way.
    pub(super) async fn connect(&self, target: Option<SocketAddr>) -> Result<Stream, ConnectError> {
        let connecting = async {
            let scheme = if self.tls.is_some() {
                Scheme::Tls
            } else {
                Scheme::Plain
            };
            let tcp = match target {
                Some(addr) => tokio::net::TcpStream::connect(addr)
                    .await
                    .map_err(ConnectError::Unreachable)?,
                None => self
                    .dialer
                    .connect(scheme, &self.host, self.port)
                    .await
                    .map_err(|e| match e {
                        ProxyError::Refused(refused) => ConnectError::Refused(refused),
                        ProxyError::Target(e) => ConnectError::Unreachable(e),
                        other => ConnectError::Unreachable(io::Error::other(other)),
                    })?,
            };
            tcp.set_nodelay(true).map_err(ConnectError::Unreachable)?;
            let stream: Stream = match &self.tls {
                None => Box::new(tcp),
                Some(tls) => Box::new(
                    TlsConnector::from(Arc::clone(&tls.config))
                        .connect(tls.server_name.clone(), tcp)
                        .await
                        .map_err(|e| classify_handshake(e, &tls.settings))?,
                ),
            };
            Ok(stream)
        };
        match tokio::time::timeout(self.timeout, connecting).await {
            Ok(result) => result,
            Err(_) => Err(ConnectError::Unreachable(io::Error::new(
                io::ErrorKind::TimedOut,
                format!("no connection within {} ms", self.timeout.as_millis()),
            ))),
        }
    }
}

/// A rustls failure (refused certificate, name or key pin, nothing in common)
/// is a trust error, named on `settings`.
fn classify_handshake(e: io::Error, settings: &crate::tls::ProfileSettings) -> ConnectError {
    match crate::tls::describe_failure(&e, settings) {
        Some(reason) => ConnectError::Trust(reason),
        None => ConnectError::Unreachable(e),
    }
}

/// What a check of an idle connection found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Idle {
    /// Nothing to read: the connection is open.
    Open,
    /// The peer closed or reset it.
    Closed,
    /// The peer sent bytes.
    Data,
}

/// Check an idle connection without waiting. A read that would wait means
/// the connection is open.
pub(super) async fn check_idle(stream: &mut Stream) -> Idle {
    let mut byte = [0u8; 1];
    match tokio::time::timeout(Duration::ZERO, stream.read(&mut byte)).await {
        Err(_) => Idle::Open,
        Ok(Ok(0) | Err(_)) => Idle::Closed,
        Ok(Ok(_)) => Idle::Data,
    }
}
