// Project:   scalo
// File:      crates/scalo/src/sub/tls/connector.rs
// Purpose:   A hyper-util HTTPS connector on scalo's client TLS
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A hyper-util connector for an HTTPS client that runs [`ClientTls`].
//!
//! [`HttpsConnector`] dials a TCP stream, through an egress proxy when one is
//! set, then runs the client handshake with the profile, trust, CA files and
//! key pins of the [`ClientTls`] it was built from. The connection speaks
//! HTTP/1.1, and offers ALPN `http/1.1` only when [`ConnectorOptions::alpn_http1`]
//! is set. It checks the server against the URI's host, or `tls.server_name`
//! when that is set. Its stream is hyper-rustls's [`MaybeHttpsStream`], which is
//! always the TLS side here because the connector refuses `http://`.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use hyper_rustls::{
    DefaultServerNameResolver, FixedServerNameResolver, MaybeHttpsStream, ResolveServerName,
};
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tower::Service;

use super::{ClientTls, TlsError, build_client_tls};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// How an [`HttpsConnector`] dials: the time it gives a connection, TCP
/// keepalive and, with `transport-proxy`, an egress proxy.
///
/// The default gives a connection 10 s, leaves keepalive to the OS and dials
/// directly. The other timeouts, for a request and for an idle pooled
/// connection, belong to the hyper client the connector is handed to.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ConnectorOptions {
    connect_timeout: Option<Duration>,
    keepalive: Option<Duration>,
    alpn_http1: bool,
    #[cfg(feature = "transport-proxy")]
    proxy: Option<crate::transport::proxy::ProxyDialer>,
}

impl Default for ConnectorOptions {
    fn default() -> Self {
        Self {
            connect_timeout: Some(Duration::from_secs(10)),
            keepalive: None,
            alpn_http1: false,
            #[cfg(feature = "transport-proxy")]
            proxy: None,
        }
    }
}

impl ConnectorOptions {
    /// Options with the defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Give a connection `limit` to dial, tunnel and finish its handshake.
    /// `None` sets none.
    #[must_use]
    pub fn connect_timeout(mut self, limit: impl Into<Option<Duration>>) -> Self {
        self.connect_timeout = limit.into();
        self
    }

    /// Send TCP keepalive probes after `idle`. `None` leaves the OS default.
    #[must_use]
    pub fn keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.keepalive = idle.into();
        self
    }

    /// Offer ALPN `http/1.1`, for a server or gateway that requires ALPN.
    /// Without it no ALPN is offered. The connection speaks HTTP/1.1 either
    /// way, and h2 is never offered.
    #[must_use]
    pub fn alpn_http1(mut self) -> Self {
        self.alpn_http1 = true;
        self
    }

    /// Dial through `proxy`, which tunnels the hosts it covers and dials the
    /// rest directly.
    #[cfg(feature = "transport-proxy")]
    #[cfg_attr(docsrs, doc(cfg(feature = "transport-proxy")))]
    #[must_use]
    pub fn proxy(mut self, proxy: crate::transport::proxy::ProxyDialer) -> Self {
        self.proxy = Some(proxy);
        self
    }
}

type Dialled = Pin<Box<dyn Future<Output = Result<TokioIo<TcpStream>, BoxError>> + Send>>;

/// How the TCP stream is opened.
#[derive(Clone)]
enum Dial {
    Direct(HttpConnector),
    #[cfg(feature = "transport-proxy")]
    Proxied(crate::transport::proxy::Connector, Option<Duration>),
}

impl Service<http::Uri> for Dial {
    type Response = TokioIo<TcpStream>;
    type Error = BoxError;
    type Future = Dialled;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        match self {
            Self::Direct(tcp) => tcp.poll_ready(cx).map_err(Into::into),
            #[cfg(feature = "transport-proxy")]
            Self::Proxied(proxied, _) => proxied.poll_ready(cx),
        }
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        match self {
            Self::Direct(tcp) => {
                let dial = tcp.call(uri);
                Box::pin(async move { dial.await.map_err(Into::into) })
            }
            #[cfg(feature = "transport-proxy")]
            Self::Proxied(proxied, keepalive) => {
                let (dial, keepalive) = (proxied.call(uri), *keepalive);
                Box::pin(async move {
                    let tcp = dial.await?;
                    if let Some(idle) = keepalive {
                        let probes = socket2::TcpKeepalive::new().with_time(idle);
                        socket2::SockRef::from(tcp.inner()).set_tcp_keepalive(&probes)?;
                    }
                    Ok(tcp)
                })
            }
        }
    }
}

/// hyper's connector for an HTTPS client: a TCP dial, then the client
/// handshake on [`ClientTls`].
///
/// Hand it to `hyper_util::client::legacy::Client::builder(..).build(..)`.
#[derive(Clone)]
pub struct HttpsConnector {
    inner: hyper_rustls::HttpsConnector<Dial>,
    connect_timeout: Option<Duration>,
}

impl HttpsConnector {
    /// A connector running `tls`, dialling as `options` say.
    ///
    /// # Errors
    ///
    /// As [`build_client_tls`], and [`TlsError::Build`] for a
    /// `tls.server_name` that is neither a DNS name nor an IP address.
    pub fn new(tls: &ClientTls, options: ConnectorOptions) -> Result<Self, TlsError> {
        let mut config = (*build_client_tls(tls)?).clone();
        if options.alpn_http1 {
            config.alpn_protocols = vec![b"http/1.1".to_vec()];
        }
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_nodelay(true);
        tcp.set_connect_timeout(options.connect_timeout);
        tcp.set_keepalive(options.keepalive);
        #[cfg(feature = "transport-proxy")]
        let dial = match options.proxy {
            Some(proxy) => Dial::Proxied(
                crate::transport::proxy::Connector::new(proxy, tcp),
                options.keepalive,
            ),
            None => Dial::Direct(tcp),
        };
        #[cfg(not(feature = "transport-proxy"))]
        let dial = Dial::Direct(tcp);

        let resolver: Arc<dyn ResolveServerName + Send + Sync> = match tls.server_name.as_deref() {
            Some(name) => Arc::new(FixedServerNameResolver::new(
                ServerName::try_from(name.trim_matches(['[', ']']).to_string())
                    .map_err(|e| TlsError::Build(format!("tls.server_name {name:?}: {e}")))?,
            )),
            None => Arc::new(DefaultServerNameResolver::default()),
        };
        Ok(Self {
            inner: hyper_rustls::HttpsConnector::new(dial, config, true, resolver),
            connect_timeout: options.connect_timeout,
        })
    }
}

impl fmt::Debug for HttpsConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpsConnector").finish_non_exhaustive()
    }
}

impl Service<http::Uri> for HttpsConnector {
    type Response = MaybeHttpsStream<TokioIo<TcpStream>>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        let connecting = self.inner.call(uri);
        let limit = self.connect_timeout;
        Box::pin(async move {
            let Some(limit) = limit else {
                return connecting.await;
            };
            match tokio::time::timeout(limit, connecting).await {
                Ok(connected) => connected,
                Err(_) => Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("connect timed out after {limit:?}"),
                )
                .into()),
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::tls::test_pki::{TestCa, alpn_server, write};

    /// One GET over `connector`, as the reply text, or the connect error.
    async fn get(connector: &mut HttpsConnector, uri: &str) -> Result<String, String> {
        let stream = connector
            .call(uri.parse().unwrap())
            .await
            .map_err(|e| e.to_string())?;
        let mut stream = TokioIo::new(stream);
        stream
            .write_all(b"GET / HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
            .await
            .map_err(|e| e.to_string())?;
        let mut reply = String::new();
        stream
            .read_to_string(&mut reply)
            .await
            .map_err(|e| e.to_string())?;
        Ok(reply)
    }

    /// A client trusting only `ca`, its PEM written to `file` in `dir`.
    fn trusting(dir: &tempfile::TempDir, ca: &TestCa, file: &str) -> ClientTls {
        let path = dir.path().join(file);
        write(&path, &ca.pem());
        ClientTls::pinned(path)
    }

    /// The handshake runs scalo's trust and checks the URI's host, or
    /// `tls.server_name`, and nothing is sent over `http://`. The server
    /// offers h2 first, and the connection agrees no ALPN unless asked for
    /// `http/1.1`, and never h2.
    #[tokio::test]
    async fn the_handshake_runs_the_client_tls() {
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("connector ca");
        let other = TestCa::new("another ca");
        let addr = alpn_server(&ca).await;
        let named = ClientTls {
            server_name: Some("localhost".to_string()),
            ..trusting(&dir, &ca, "ca.pem")
        };

        // (case, tls, options, uri, reply text or the error text it contains)
        let cases = [
            (
                "trusted, host named",
                trusting(&dir, &ca, "ca.pem"),
                ConnectorOptions::new(),
                format!("https://localhost:{}/", addr.port()),
                Ok("none"),
            ),
            (
                "alpn_http1 offers http/1.1 and not h2",
                trusting(&dir, &ca, "ca.pem"),
                ConnectorOptions::new().alpn_http1(),
                format!("https://localhost:{}/", addr.port()),
                Ok("http/1.1"),
            ),
            (
                "another CA",
                trusting(&dir, &other, "other.pem"),
                ConnectorOptions::new(),
                format!("https://localhost:{}/", addr.port()),
                Err("UnknownIssuer"),
            ),
            (
                "an address the leaf does not name",
                trusting(&dir, &ca, "ca.pem"),
                ConnectorOptions::new(),
                format!("https://127.0.0.1:{}/", addr.port()),
                Err("not valid for name"),
            ),
            (
                "server_name sets the name checked",
                named,
                ConnectorOptions::new(),
                format!("https://127.0.0.1:{}/", addr.port()),
                Ok("none"),
            ),
            (
                "plaintext is refused",
                trusting(&dir, &ca, "ca.pem"),
                ConnectorOptions::new(),
                format!("http://localhost:{}/", addr.port()),
                Err("unsupported scheme"),
            ),
        ];
        let mut wrong = Vec::new();
        for (case, tls, options, uri, want) in cases {
            let mut connector = HttpsConnector::new(&tls, options).unwrap();
            let got = get(&mut connector, &uri).await;
            let fits = match (&got, want) {
                (Ok(reply), Ok(want)) => reply.ends_with(want),
                (Err(error), Err(want)) => error.contains(want),
                _ => false,
            };
            if !fits {
                wrong.push(format!("{case}: got {got:?}, want {want:?}"));
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A server that takes the connection and never speaks ends at the limit.
    #[tokio::test]
    async fn a_silent_server_ends_at_the_connect_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("connector ca");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let mut connector = HttpsConnector::new(
            &trusting(&dir, &ca, "ca.pem"),
            ConnectorOptions::new().connect_timeout(Duration::from_millis(200)),
        )
        .unwrap();

        let started = Instant::now();
        let error = get(&mut connector, &format!("https://localhost:{port}/"))
            .await
            .unwrap_err();
        assert!(error.contains("timed out"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5), "{error}");
    }

    /// A proxy that covers the host carries the handshake through its tunnel,
    /// naming the target in the CONNECT.
    #[cfg(feature = "transport-proxy")]
    #[tokio::test]
    async fn the_handshake_runs_through_a_proxy_tunnel() {
        use crate::sensitive::SensitiveString;
        use crate::transport::proxy::ProxyConfig;

        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("connector ca");
        let server = alpn_server(&ca).await;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let proxy = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut client, _) = listener.accept().await.unwrap();
            let mut head = Vec::new();
            let mut byte = [0_u8; 1];
            while !head.ends_with(b"\r\n\r\n") {
                client.read_exact(&mut byte).await.unwrap();
                head.push(byte[0]);
            }
            let mut onward = tokio::net::TcpStream::connect(server).await.unwrap();
            client.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client, &mut onward).await;
            String::from_utf8_lossy(&head)
                .lines()
                .next()
                .unwrap()
                .to_string()
        });
        let dialer = ProxyConfig::Url(SensitiveString::new(format!("http://{proxy}")))
            .dialer()
            .unwrap();
        let mut connector = HttpsConnector::new(
            &trusting(&dir, &ca, "ca.pem"),
            ConnectorOptions::new()
                .proxy(dialer)
                .keepalive(Duration::from_secs(30)),
        )
        .unwrap();

        let reply = get(&mut connector, "https://target.test:8443/")
            .await
            .unwrap();
        assert!(reply.ends_with("none"), "{reply}");
        assert_eq!(seen.await.unwrap(), "CONNECT target.test:8443 HTTP/1.1");
    }
}
