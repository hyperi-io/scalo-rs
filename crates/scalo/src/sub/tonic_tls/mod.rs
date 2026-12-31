// Project:   scalo
// File:      crates/scalo/src/sub/tonic_tls/mod.rs
// Purpose:   scalo's client TLS on a tonic channel, for every gRPC client
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! scalo's rustls client on a tonic channel, which the gRPC, Vector and OTLP
//! transports and the OTLP exporters dial through.
//!
//! [`TlsConnector`] runs the client handshake over each dialled stream, so a
//! gRPC client takes the same profile, trust, CA files and key pins as every
//! other client. tonic's own TLS is not used: it builds its config from PEM
//! bytes on rustls's defaults.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tonic::codegen::Service;

/// ALPN for HTTP/2, which every gRPC server agrees to.
const ALPN_H2: &[u8] = b"h2";

/// Client TLS a channel runs over each dialled stream: a rustls config
/// offering ALPN `h2`, and the name the server's certificate is checked
/// against.
#[derive(Clone)]
pub(crate) struct ChannelTls {
    connector: tokio_rustls::TlsConnector,
    server_name: ServerName<'static>,
}

impl ChannelTls {
    /// `config` with ALPN `h2`, checking the server against `server_name`, a
    /// DNS name or an IP address.
    ///
    /// # Errors
    ///
    /// When `server_name` is neither.
    pub(crate) fn new(config: &rustls::ClientConfig, server_name: &str) -> Result<Self, String> {
        let name = server_name.trim_matches(['[', ']']).to_string();
        let server_name = ServerName::try_from(name)
            .map_err(|e| format!("TLS server name {server_name:?}: {e}"))?;
        let mut config = config.clone();
        config.alpn_protocols = vec![ALPN_H2.to_vec()];
        Ok(Self {
            connector: tokio_rustls::TlsConnector::from(Arc::new(config)),
            server_name,
        })
    }

    /// The channel TLS `tls` builds for calls to `origin`, checking the server
    /// against `tls.server_name`, else `origin`'s host.
    ///
    /// # Errors
    ///
    /// A file `tls` names that cannot be read, nothing trusted, refused
    /// profile settings, or an `origin` with no host.
    pub(crate) fn for_origin(tls: &crate::tls::ClientTls, origin: &str) -> Result<Self, String> {
        let config = crate::tls::build_client_tls(tls).map_err(|e| e.to_string())?;
        let name = match &tls.server_name {
            Some(name) => name.clone(),
            None => origin_host(origin)?,
        };
        Self::new(&config, &name)
    }
}

/// The endpoint for calls naming `origin`, dialling `dial` when set and
/// `origin` otherwise.
///
/// With `tls`, `origin` must be `https://`. The dial URI is then written as
/// `http://` with its port spelled out, so tonic hands the stream to
/// [`TlsConnector`] rather than looking for TLS of its own, and calls still
/// name `origin`'s scheme and authority.
///
/// # Errors
///
/// An invalid URI, or a scheme that does not match `tls`.
pub(crate) fn endpoint(
    origin: &str,
    dial: Option<&str>,
    tls: bool,
) -> Result<tonic::transport::Endpoint, String> {
    let invalid = |e: &dyn std::fmt::Display| format!("invalid endpoint: {e}");
    let origin_uri: http::Uri = origin.parse().map_err(|e| invalid(&e))?;
    let is_https = origin_uri.scheme_str() == Some("https");
    if tls != is_https {
        return Err(if tls {
            "a tls section needs an https:// endpoint".to_string()
        } else {
            "an https:// endpoint needs TLS".to_string()
        });
    }
    let dial_uri: http::Uri = dial.unwrap_or(origin).parse().map_err(|e| invalid(&e))?;
    if !tls {
        let endpoint = tonic::transport::Endpoint::from_shared(dial_uri.to_string())
            .map_err(|e| invalid(&e))?;
        return Ok(if dial.is_some() {
            endpoint.origin(origin_uri)
        } else {
            endpoint
        });
    }
    let authority = dial_uri
        .authority()
        .ok_or_else(|| "invalid endpoint: no host".to_string())?;
    let port = authority.port_u16().unwrap_or(443);
    let path = dial_uri.path_and_query().map_or("", |p| p.as_str());
    let plain = format!("http://{}:{port}{path}", authority.host());
    tonic::transport::Endpoint::from_shared(plain)
        .map(|endpoint| endpoint.origin(origin_uri))
        .map_err(|e| invalid(&e))
}

/// The host `origin` names, without brackets, the default TLS server name.
///
/// # Errors
///
/// An invalid URI, or one with no host.
pub(crate) fn origin_host(origin: &str) -> Result<String, String> {
    let uri: http::Uri = origin
        .parse()
        .map_err(|e| format!("invalid endpoint: {e}"))?;
    uri.host()
        .map(|host| host.trim_matches(['[', ']']).to_string())
        .ok_or_else(|| "invalid endpoint: no host".to_string())
}

/// A TCP dialler for any URI scheme, with Nagle off.
pub(crate) fn plain_tcp() -> HttpConnector {
    let mut tcp = HttpConnector::new();
    tcp.enforce_http(false);
    tcp.set_nodelay(true);
    tcp
}

/// tonic's connector for a TLS channel: dials through `D`, then runs the
/// client handshake and requires ALPN `h2`.
#[derive(Clone)]
pub(crate) struct TlsConnector<D> {
    dial: D,
    tls: ChannelTls,
}

impl<D> TlsConnector<D> {
    /// Run `tls` over each stream `dial` opens.
    pub(crate) fn new(dial: D, tls: ChannelTls) -> Self {
        Self { dial, tls }
    }
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

impl<D> Service<http::Uri> for TlsConnector<D>
where
    D: Service<http::Uri, Response = TokioIo<TcpStream>>,
    D::Error: Into<BoxError>,
    D::Future: Send + 'static,
{
    type Response = TokioIo<tokio_rustls::client::TlsStream<TcpStream>>;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.dial.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, uri: http::Uri) -> Self::Future {
        let dial = self.dial.call(uri);
        let tls = self.tls.clone();
        Box::pin(async move {
            let tcp = dial.await.map_err(Into::into)?.into_inner();
            let stream = tls.connector.connect(tls.server_name, tcp).await?;
            if stream.get_ref().1.alpn_protocol() != Some(ALPN_H2) {
                return Err(
                    "TLS: the server did not agree to HTTP/2 (ALPN h2), which gRPC needs".into(),
                );
            }
            Ok(TokioIo::new(stream))
        })
    }
}
