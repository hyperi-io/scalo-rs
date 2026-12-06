// Project:   scalo
// File:      src/otel_tls.rs
// Purpose:   The connection an OTLP exporter sends to an https:// collector on
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The connection an OTLP metric or span exporter sends to an `https://`
//! endpoint on: a tonic channel or a hyper client on scalo's client TLS, from
//! the exporter's `tls` section, or the defaults when it has none.
//!
//! An `http://` endpoint keeps the exporter's own plaintext connection. A
//! build without the `tls` feature refuses an `https://` endpoint, and a `tls`
//! section fails the load, rather than export on TLS outside scalo's profiles.

use std::time::Duration;

use opentelemetry_otlp::{WithHttpConfig, WithTonicConfig};

/// The `tls` section an exporter's config reads.
#[cfg(feature = "tls")]
pub(crate) type Section = crate::tls::ClientTlsConfig;

/// Never loaded: [`tls_needs_feature`] fails a `tls` section first.
#[cfg(not(feature = "tls"))]
pub(crate) type Section = std::convert::Infallible;

/// `builder` on a tonic channel running scalo's client TLS for an `https://`
/// `endpoint`, and as it is for `http://`, where it dials its own.
///
/// # Errors
///
/// A `tls` section beside an `http://` endpoint, one that does not build, no
/// Tokio runtime to run the channel on, or `https://` without the `tls`
/// feature.
pub(crate) fn on_tonic<B: WithTonicConfig>(
    builder: B,
    endpoint: &str,
    tls: Option<&Section>,
    timeout: Duration,
) -> Result<B, String> {
    #[cfg(feature = "tls")]
    {
        Ok(match https::grpc_channel(endpoint, tls, timeout)? {
            Some(channel) => builder.with_channel(channel),
            None => builder,
        })
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = timeout;
        refuse_https(endpoint, tls).map(|()| builder)
    }
}

/// `builder` on a hyper client running scalo's client TLS for an `https://`
/// `endpoint`, and as it is for `http://`, where it builds its own.
///
/// # Errors
///
/// As [`on_tonic`], and a `tls.server_name`: under HTTP the endpoint's host is
/// the name checked.
pub(crate) fn on_http<B: WithHttpConfig>(
    builder: B,
    endpoint: &str,
    tls: Option<&Section>,
    timeout: Duration,
) -> Result<B, String> {
    #[cfg(feature = "tls")]
    {
        Ok(match https::http_client(endpoint, tls, timeout)? {
            Some(client) => builder.with_http_client(client),
            None => builder,
        })
    }
    #[cfg(not(feature = "tls"))]
    {
        let _ = timeout;
        refuse_https(endpoint, tls).map(|()| builder)
    }
}

/// Refuses an `https://` endpoint in a build with no client TLS to run.
#[cfg(not(feature = "tls"))]
fn refuse_https(endpoint: &str, tls: Option<&Section>) -> Result<(), String> {
    if let Some(&never) = tls {
        match never {}
    }
    let https = endpoint
        .get(..8)
        .is_some_and(|scheme| scheme.eq_ignore_ascii_case("https://"));
    if https {
        return Err("an https:// endpoint needs scalo's `tls` feature".to_string());
    }
    Ok(())
}

/// Fails the load of a `tls` section in a build without the `tls` feature.
#[cfg(not(feature = "tls"))]
pub(crate) fn tls_needs_feature<'de, D: serde::Deserializer<'de>>(
    _: D,
) -> Result<Option<Section>, D::Error> {
    Err(serde::de::Error::custom(
        "a `tls` section needs scalo's `tls` feature",
    ))
}

#[cfg(feature = "tls")]
mod https {
    use std::fmt;
    use std::future::Future;
    use std::io;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use std::time::Duration;

    use hyper_util::client::legacy::connect::{Connected, Connection, HttpConnector};
    use hyper_util::rt::TokioIo;
    use opentelemetry_http::hyper::HyperClient;
    use opentelemetry_http::{Bytes, HttpClient, HttpError, Request, Response};
    use rustls_pki_types::ServerName;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
    use tokio::net::TcpStream;
    use tonic::codegen::Service;

    use crate::tls::ClientTlsConfig;
    use crate::tonic_tls::{ChannelTls, TlsConnector, plain_tcp};

    /// The tonic channel a gRPC exporter sends to `endpoint` on, and `None`
    /// for an `http://` endpoint.
    ///
    /// Each export, and the dial and handshake under it, is bounded at
    /// `timeout`, the exporter's own limit.
    pub(super) fn grpc_channel(
        endpoint: &str,
        tls: Option<&ClientTlsConfig>,
        timeout: Duration,
    ) -> Result<Option<tonic::transport::Channel>, String> {
        let Some(tls) = ClientTlsConfig::for_endpoint(tls, endpoint)? else {
            return Ok(None);
        };
        // The lazy channel spawns its connection task on the current runtime.
        runtime()?;
        let channel_tls = ChannelTls::for_origin(&tls, endpoint)?;
        let endpoint = crate::tonic_tls::endpoint(endpoint, None, true)?
            .connect_timeout(timeout)
            .timeout(timeout);
        Ok(Some(endpoint.connect_with_connector_lazy(
            TlsConnector::new(plain_tcp(), channel_tls),
        )))
    }

    /// The client an HTTP exporter sends to `endpoint` with, and `None` for
    /// an `http://` endpoint.
    pub(super) fn http_client(
        endpoint: &str,
        tls: Option<&ClientTlsConfig>,
        timeout: Duration,
    ) -> Result<Option<HttpsExportClient>, String> {
        let Some(tls) = ClientTlsConfig::for_endpoint(tls, endpoint)? else {
            return Ok(None);
        };
        if tls.server_name.is_some() {
            return Err("TLS: tls.server_name is taken under grpc only: under http \
                        the endpoint's host is the name checked"
                .to_string());
        }
        let runtime = runtime()?;
        let built = crate::tls::build_client_tls(&tls).map_err(|e| e.to_string())?;
        let mut config = (*built).clone();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let mut tcp = plain_tcp();
        tcp.set_connect_timeout(Some(timeout));
        let connector = HttpsConnector {
            tcp,
            tls: tokio_rustls::TlsConnector::from(Arc::new(config)),
        };
        Ok(Some(HttpsExportClient {
            client: HyperClient::new(connector, timeout, None),
            runtime,
        }))
    }

    fn runtime() -> Result<tokio::runtime::Handle, String> {
        tokio::runtime::Handle::try_current()
            .map_err(|_| "an https:// exporter is built inside a Tokio runtime".to_string())
    }

    /// A hyper client on scalo's client TLS, each send run on the Tokio
    /// runtime the exporter was built on.
    ///
    /// The SDK exports from a thread of its own, which has no reactor for the
    /// client's sockets and timer.
    #[derive(Debug)]
    pub(super) struct HttpsExportClient {
        client: HyperClient<HttpsConnector>,
        runtime: tokio::runtime::Handle,
    }

    #[tonic::async_trait]
    impl HttpClient for HttpsExportClient {
        async fn send_bytes(&self, request: Request<Bytes>) -> Result<Response<Bytes>, HttpError> {
            let client = self.client.clone();
            self.runtime
                .spawn(async move { client.send_bytes(request).await })
                .await?
        }
    }

    /// hyper's connector for an HTTPS exporter: a TCP dial, then the client
    /// handshake, checking the server against the URI's host.
    #[derive(Clone)]
    pub(super) struct HttpsConnector {
        tcp: HttpConnector,
        tls: tokio_rustls::TlsConnector,
    }

    impl fmt::Debug for HttpsConnector {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("HttpsConnector").finish_non_exhaustive()
        }
    }

    type BoxError = Box<dyn std::error::Error + Send + Sync>;

    impl Service<http::Uri> for HttpsConnector {
        type Response = TokioIo<TlsIo>;
        type Error = BoxError;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            self.tcp.poll_ready(cx).map_err(Into::into)
        }

        fn call(&mut self, uri: http::Uri) -> Self::Future {
            let host = uri
                .host()
                .map(|host| host.trim_matches(['[', ']']).to_string());
            let dial = self.tcp.call(uri);
            let tls = self.tls.clone();
            Box::pin(async move {
                let name = ServerName::try_from(host.ok_or("the endpoint names no host")?)?;
                let tcp = dial.await?.into_inner();
                Ok(TokioIo::new(TlsIo(tls.connect(name, tcp).await?)))
            })
        }
    }

    /// A client TLS stream, as hyper's client takes a connection.
    pub(super) struct TlsIo(tokio_rustls::client::TlsStream<TcpStream>);

    impl Connection for TlsIo {
        fn connected(&self) -> Connected {
            self.0.get_ref().0.connected()
        }
    }

    impl AsyncRead for TlsIo {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for TlsIo {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
        }

        fn poll_write_vectored(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            bufs: &[io::IoSlice<'_>],
        ) -> Poll<io::Result<usize>> {
            Pin::new(&mut self.get_mut().0).poll_write_vectored(cx, bufs)
        }

        fn is_write_vectored(&self) -> bool {
            self.0.is_write_vectored()
        }

        fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().0).poll_flush(cx)
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
        }
    }
}

/// A plaintext OTLP collector for metrics and spans behind a TLS front per
/// protocol, counting the exports that reach it.
#[cfg(all(test, feature = "transport-otlp"))]
pub(crate) mod test_collector {
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
        MetricsService, MetricsServiceServer,
    };
    use opentelemetry_proto::tonic::collector::metrics::v1::{
        ExportMetricsServiceRequest, ExportMetricsServiceResponse,
    };
    use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
        TraceService, TraceServiceServer,
    };
    use opentelemetry_proto::tonic::collector::trace::v1::{
        ExportTraceServiceRequest, ExportTraceServiceResponse,
    };

    use crate::crypto::CryptoProfile;
    use crate::tls::test_pki::{Front, TestCa, server_tls};
    use crate::tls::{ClientTlsConfig, TrustChoice};

    /// The collector, its fronts on a certificate from its own CA, and a CA
    /// file for that CA and for another.
    pub(crate) struct TlsCollector {
        grpc: Front,
        http: Front,
        trusted: PathBuf,
        untrusted: PathBuf,
        arrived: Arc<AtomicUsize>,
        _files: [tempfile::TempDir; 3],
    }

    #[derive(Clone)]
    struct Count(Arc<AtomicUsize>);

    #[tonic::async_trait]
    impl MetricsService for Count {
        async fn export(
            &self,
            _: tonic::Request<ExportMetricsServiceRequest>,
        ) -> Result<tonic::Response<ExportMetricsServiceResponse>, tonic::Status> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(tonic::Response::new(ExportMetricsServiceResponse::default()))
        }
    }

    #[tonic::async_trait]
    impl TraceService for Count {
        async fn export(
            &self,
            _: tonic::Request<ExportTraceServiceRequest>,
        ) -> Result<tonic::Response<ExportTraceServiceResponse>, tonic::Status> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(tonic::Response::new(ExportTraceServiceResponse::default()))
        }
    }

    impl TlsCollector {
        pub(crate) async fn start() -> Self {
            let arrived = Arc::new(AtomicUsize::new(0));

            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let grpc_addr = listener.local_addr().unwrap();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(MetricsServiceServer::new(Count(Arc::clone(&arrived))))
                    .add_service(TraceServiceServer::new(Count(Arc::clone(&arrived))))
                    .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
            );

            let counted = Arc::clone(&arrived);
            let app = axum::Router::new().fallback(move |_body: axum::body::Bytes| {
                counted.fetch_add(1, Ordering::SeqCst);
                async { axum::http::StatusCode::OK }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let http_addr = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await });

            let ca = TestCa::new("otlp collector ca");
            let (grpc_tls, grpc_files) = server_tls(&ca, CryptoProfile::Standard, &[b"h2"]).await;
            let (http_tls, http_files) = server_tls(&ca, CryptoProfile::Standard, &[]).await;
            let cas = tempfile::tempdir().unwrap();
            let trusted = cas.path().join("trusted.pem");
            let untrusted = cas.path().join("untrusted.pem");
            tokio::fs::write(&trusted, ca.pem()).await.unwrap();
            tokio::fs::write(&untrusted, TestCa::new("another ca").pem())
                .await
                .unwrap();
            Self {
                grpc: Front::start(grpc_tls, grpc_addr).await,
                http: Front::start(http_tls, http_addr).await,
                trusted,
                untrusted,
                arrived,
                _files: [grpc_files, http_files, cas],
            }
        }

        /// The `https://localhost` endpoint for the HTTP protocol, else gRPC.
        pub(crate) fn endpoint(&self, http: bool) -> String {
            let front = if http { &self.http } else { &self.grpc };
            format!("https://localhost:{}", front.addr.port())
        }

        /// A section trusting the collector's CA alone, or another CA alone.
        pub(crate) fn tls(&self, trusted: bool) -> ClientTlsConfig {
            let ca = if trusted {
                &self.trusted
            } else {
                &self.untrusted
            };
            ClientTlsConfig {
                trust: TrustChoice::Bundle,
                ca_paths: vec![ca.clone()],
                ..ClientTlsConfig::default()
            }
        }

        /// The exports that have reached the collector.
        pub(crate) fn arrived(&self) -> usize {
            self.arrived.load(Ordering::SeqCst)
        }
    }
}

#[cfg(all(test, feature = "tls"))]
mod tests {
    use super::*;
    use crate::tls::{ClientTlsConfig, TrustChoice};

    /// Each `tls` section an endpoint cannot take fails the build naming why,
    /// and an `http://` endpoint with none leaves the exporter its own
    /// connection.
    #[tokio::test]
    async fn a_section_the_endpoint_cannot_take_fails_the_build() {
        let dir = tempfile::tempdir().unwrap();
        let ca = dir.path().join("ca.pem");
        tokio::fs::write(&ca, crate::tls::test_pki::TestCa::new("rule ca").pem())
            .await
            .unwrap();
        let bundle = ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: vec![ca],
            ..ClientTlsConfig::default()
        };
        let named = ClientTlsConfig {
            server_name: Some("collector.test".to_string()),
            ..bundle.clone()
        };
        let timeout = Duration::from_secs(1);
        let grpc = |endpoint: &str, tls: Option<&ClientTlsConfig>| {
            https::grpc_channel(endpoint, tls, timeout).map(|channel| channel.is_some())
        };
        let http = |endpoint: &str, tls: Option<&ClientTlsConfig>| {
            https::http_client(endpoint, tls, timeout).map(|client| client.is_some())
        };
        // (case, outcome, scalo connection built or the error text)
        let cases: [(&str, Result<bool, String>, Result<bool, &str>); 7] = [
            (
                "grpc, http with no section",
                grpc("http://localhost:4317", None),
                Ok(false),
            ),
            (
                "http, http with no section",
                http("http://localhost:4318", None),
                Ok(false),
            ),
            (
                "grpc, a section beside http",
                grpc("http://localhost:4317", Some(&bundle)),
                Err("needs an https:// endpoint"),
            ),
            (
                "http, a section beside http",
                http("http://localhost:4318", Some(&bundle)),
                Err("needs an https:// endpoint"),
            ),
            (
                "grpc, a section on https",
                grpc("https://localhost:4317", Some(&bundle)),
                Ok(true),
            ),
            (
                "grpc takes server_name",
                grpc("https://localhost:4317", Some(&named)),
                Ok(true),
            ),
            (
                "http refuses server_name",
                http("https://localhost:4318", Some(&named)),
                Err("server_name is taken under grpc only"),
            ),
        ];
        for (case, outcome, want) in cases {
            match (outcome, want) {
                (Ok(built), Ok(want)) => assert_eq!(built, want, "{case}"),
                (Err(error), Err(want)) => assert!(error.contains(want), "{case}: {error}"),
                (outcome, want) => panic!("{case}: got {outcome:?}, want {want:?}"),
            }
        }
    }
}

#[cfg(all(test, not(feature = "tls")))]
mod without_tls {
    use super::*;

    /// Without the `tls` feature an `https://` endpoint fails the build under
    /// each protocol, naming the feature, and an `http://` one builds.
    #[tokio::test]
    async fn an_https_endpoint_needs_the_tls_feature() {
        let timeout = Duration::from_secs(1);
        for (endpoint, refused) in [
            ("https://collector:4317", true),
            ("HTTPS://collector:4317", true),
            ("http://collector:4317", false),
        ] {
            let grpc = on_tonic(
                opentelemetry_otlp::SpanExporter::builder().with_tonic(),
                endpoint,
                None,
                timeout,
            );
            let http = on_http(
                opentelemetry_otlp::SpanExporter::builder().with_http(),
                endpoint,
                None,
                timeout,
            );
            for (protocol, error) in [("grpc", grpc.err()), ("http", http.err())] {
                match error {
                    Some(error) => assert!(
                        refused && error.contains("`tls` feature"),
                        "{protocol}, {endpoint}: {error}"
                    ),
                    None => assert!(!refused, "{protocol}, {endpoint} built"),
                }
            }
        }
    }

    /// Without the `tls` feature a `tls` section fails the load, naming it.
    #[test]
    fn a_tls_section_needs_the_tls_feature() {
        let section = serde::de::value::StrDeserializer::<serde::de::value::Error>::new("bundle");
        let error = tls_needs_feature(section).unwrap_err().to_string();
        assert!(error.contains("`tls` feature"), "{error}");
    }
}
