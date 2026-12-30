// Project:   scalo
// File:      crates/scalo/src/sub/transport/tonic_channel.rs
// Purpose:   The lazily dialled tonic channel every gRPC client shares
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The tonic channel the gRPC, Vector and OTLP clients dial, with the dial
//! bounded and dead connections dropped.
//!
//! TLS is scalo's rustls client from [`crate::tonic_tls`], run over each
//! dialled stream.

use std::time::Duration;

use tonic::codec::CompressionEncoding;

use crate::compression::Codec;
pub(crate) use crate::tonic_tls::{ChannelTls, endpoint};
use crate::tonic_tls::{TlsConnector, plain_tcp};

/// Default send limit of a gRPC client, and its HTTP/2 PING period when it
/// has none.
pub(crate) const DEFAULT_SEND_TIMEOUT_MS: u64 = 30_000;

/// The longest deadline a call is given. tonic panics on one past 8 digits of
/// seconds.
pub(crate) const LONGEST_TIMEOUT: Duration = Duration::from_secs(99_999_999);

/// Every encoding a tonic server or client here reads. tonic's zstd, and the
/// zstd C library under it, comes only with the `compression` feature.
#[cfg(feature = "compression")]
pub(crate) const ACCEPTED_ENCODINGS: &[CompressionEncoding] =
    &[CompressionEncoding::Gzip, CompressionEncoding::Zstd];
#[cfg(not(feature = "compression"))]
pub(crate) const ACCEPTED_ENCODINGS: &[CompressionEncoding] = &[CompressionEncoding::Gzip];

/// The codecs a gRPC or Vector-compat client sends with: zstd only with `compression`.
#[cfg(all(feature = "transport-grpc", feature = "compression"))]
pub(crate) const TONIC_CODECS: &[Codec] = &[Codec::None, Codec::Gzip, Codec::Zstd];
#[cfg(all(feature = "transport-grpc", not(feature = "compression")))]
pub(crate) const TONIC_CODECS: &[Codec] = &[Codec::None, Codec::Gzip];

/// tonic's encoding for `codec`, which fixes the level. `None` for
/// [`Codec::None`] and for a codec tonic lacks, which an `Accepts` check
/// refuses first.
pub(crate) fn encoding(codec: Codec) -> Option<CompressionEncoding> {
    match codec {
        Codec::Gzip => Some(CompressionEncoding::Gzip),
        #[cfg(feature = "compression")]
        Codec::Zstd => Some(CompressionEncoding::Zstd),
        _ => None,
    }
}

/// A lazily dialled channel to `ep`, direct or through `proxy`, with `tls`
/// run over each stream when set.
///
/// A dial whose DNS lookup, TCP connect or TLS handshake is unfinished at nine
/// tenths of `send_timeout_ms` is abandoned. A connection that has read nothing
/// for `send_timeout_ms` is sent an HTTP/2 PING and closed if the PING goes
/// unanswered for as long again, so a peer that stays connected but stops
/// answering is dropped and the next call dials afresh. `0` leaves the dial
/// unbounded and PINGs at [`DEFAULT_SEND_TIMEOUT_MS`].
pub(crate) fn lazy_channel(
    ep: tonic::transport::Endpoint,
    send_timeout_ms: u64,
    proxy: crate::transport::ProxyDialer,
    tls: Option<ChannelTls>,
) -> tonic::transport::Channel {
    let dial = crate::transport::proxy::Connector::new(proxy, plain_tcp());
    bounded_channel(ep, send_timeout_ms, dial, tls)
}

/// The channel a send goes out on.
#[derive(Clone)]
pub(crate) enum Channels {
    /// One lazily dialled channel for the client's life.
    Kept(tonic::transport::Channel),
    /// A channel per send, dialled where a caller's resolver says at the time
    /// and closed once the send is dropped. A kept one would outlive a moved
    /// answer.
    Fresh(std::sync::Arc<dyn Fn() -> tonic::transport::Channel + Send + Sync>),
}

impl Channels {
    /// A [`lazy_channel`] per send, dialled where `resolver` says for
    /// `origin`, with no proxy. With no `send_timeout_ms` the dial still ends
    /// at [`DEFAULT_SEND_TIMEOUT_MS`], or each cancelled send to a peer that
    /// never answers the handshake would keep its socket.
    pub(crate) fn resolved(
        ep: tonic::transport::Endpoint,
        origin: &http::Uri,
        send_timeout_ms: u64,
        resolver: std::sync::Arc<dyn crate::transport::ConnectResolver>,
        tls: Option<ChannelTls>,
    ) -> Self {
        let ep = ep.connect_timeout(Duration::from_millis(DEFAULT_SEND_TIMEOUT_MS));
        let dial = crate::transport::proxy::Connector::new(
            crate::transport::ProxyDialer::direct(),
            plain_tcp(),
        )
        .resolved_by(crate::transport::resolver::ResolvedDial::new(
            resolver, origin,
        ));
        Self::Fresh(std::sync::Arc::new(move || {
            bounded_channel(ep.clone(), send_timeout_ms, dial.clone(), tls.clone())
        }))
    }

    /// The channel for one send.
    pub(crate) fn channel(&self) -> tonic::transport::Channel {
        match self {
            Self::Kept(channel) => channel.clone(),
            Self::Fresh(dial) => dial(),
        }
    }
}

fn bounded_channel(
    mut ep: tonic::transport::Endpoint,
    send_timeout_ms: u64,
    dial: crate::transport::proxy::Connector,
    tls: Option<ChannelTls>,
) -> tonic::transport::Channel {
    // A dial left running when its send gives up hands its failure to the
    // next send, so the dial ends at nine tenths of the limit.
    if send_timeout_ms > 0 {
        ep = ep.connect_timeout(Duration::from_millis(send_timeout_ms) * 9 / 10);
    }

    let keep_alive = Duration::from_millis(if send_timeout_ms > 0 {
        send_timeout_ms
    } else {
        DEFAULT_SEND_TIMEOUT_MS
    });
    ep = ep
        .http2_keep_alive_interval(keep_alive)
        .keep_alive_timeout(keep_alive)
        .keep_alive_while_idle(true);

    // Given the connector, tonic abandons a dial whose DNS, TCP connect or TLS
    // handshake outruns the connect timeout, where connect_lazy() bounds the
    // TCP connect alone and the next send queues behind it.
    match tls {
        Some(tls) => ep.connect_with_connector_lazy(TlsConnector::new(dial.for_tls(), tls)),
        None => ep.connect_with_connector_lazy(dial),
    }
}

#[cfg(all(
    test,
    feature = "transport-grpc-vector-compat",
    feature = "transport-http"
))]
mod tests {
    use std::net::SocketAddr;
    use std::time::Instant;

    use super::*;
    use crate::tonic_tls::origin_host;
    use crate::transport::grpc::{GrpcConfig, GrpcTransport};
    use crate::transport::proxy::test_front::tls_front;
    use crate::transport::vector_compat::proto::vector;

    /// A Vector-compat server behind a TLS front offering `alpn`, the front's
    /// address and the CA file to trust.
    async fn tls_server(alpn: &[&[u8]]) -> (GrpcTransport, SocketAddr, tempfile::NamedTempFile) {
        let server = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0").with_vector_compat())
            .await
            .unwrap();
        let (front, ca) = tls_front(server.local_addr().unwrap(), alpn).await;
        let ca_file = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(ca_file.path(), ca).await.unwrap();
        (server, front, ca_file)
    }

    fn channel_tls(ca: &std::path::Path, name: &str) -> ChannelTls {
        let tls = crate::tls::ClientTls::pinned(ca);
        let config = crate::tls::build_client_tls(&tls).unwrap();
        ChannelTls::new(&config, name).unwrap()
    }

    async fn health(
        origin: &str,
        timeout_ms: u64,
        proxy: crate::transport::ProxyDialer,
        tls: ChannelTls,
    ) -> Result<(), tonic::Status> {
        let ep = endpoint(origin, None, true).unwrap();
        let channel = lazy_channel(ep, timeout_ms, proxy, Some(tls));
        vector::vector_client::VectorClient::new(channel)
            .health_check(vector::HealthCheckRequest {})
            .await
            .map(drop)
    }

    /// A call over TLS reaches the server, and one to a server that does not
    /// agree to `h2` fails naming ALPN.
    #[tokio::test]
    async fn a_tls_channel_calls_through_the_connector_and_needs_h2() {
        let (_server, front, ca) = tls_server(&[b"h2"]).await;
        let origin = format!("https://localhost:{}", front.port());
        let direct = crate::transport::ProxyDialer::direct();
        let name = origin_host(&origin).unwrap();
        health(
            &origin,
            5_000,
            direct.clone(),
            channel_tls(ca.path(), &name),
        )
        .await
        .expect("a health check over TLS");

        // `platform` trust verifies through the OS verifier, with the CA file beside it.
        let platform =
            crate::tls::ClientTls::new(crate::tls::TrustChoice::Platform).with_ca(ca.path());
        let config = crate::tls::build_client_tls(&platform).unwrap();
        health(
            &origin,
            5_000,
            direct.clone(),
            ChannelTls::new(&config, &name).unwrap(),
        )
        .await
        .expect("a health check over TLS with platform trust");

        // A server with no ALPN at all completes the handshake without one.
        let (_server, front, ca) = tls_server(&[]).await;
        let origin = format!("https://localhost:{}", front.port());
        let error = health(&origin, 5_000, direct, channel_tls(ca.path(), "localhost"))
            .await
            .unwrap_err();
        assert!(format!("{error:?}").contains("ALPN h2"), "{error:?}");
    }

    /// A server that takes the TCP connection and never answers the
    /// ClientHello is abandoned at the dial limit.
    #[tokio::test]
    async fn a_stalled_tls_handshake_ends_at_the_dial_limit() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                held.push(stream);
            }
        });
        let ca = tempfile::NamedTempFile::new().unwrap();
        tokio::fs::write(ca.path(), crate::tls::test_pki::TestCa::new("ca").pem())
            .await
            .unwrap();
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            health(
                &format!("https://localhost:{}", addr.port()),
                300,
                crate::transport::ProxyDialer::direct(),
                channel_tls(ca.path(), "localhost"),
            ),
        )
        .await;
        let elapsed = started.elapsed();
        std::assert_matches!(result, Ok(Err(_)), "{result:?}");
        assert!(
            elapsed < Duration::from_secs(1),
            "a 270 ms dial took {elapsed:?}"
        );
    }

    /// A TLS channel reaches its server through a real Squid's CONNECT tunnel.
    /// The target name resolves only inside Squid.
    #[cfg(all(feature = "transport-proxy-test-support", unix))]
    #[tokio::test]
    async fn a_tls_channel_goes_through_a_connect_proxy() {
        use crate::sensitive::SensitiveString;
        use crate::transport::ProxyConfig;
        use crate::transport::proxy::squid::{Squid, TARGET_HOST};

        let Some(squid) = Squid::shared().await else {
            return;
        };
        let (_server, front, ca) = tls_server(&[b"h2"]).await;
        let proxy = ProxyConfig::Url(SensitiveString::new(squid.open()))
            .dialer()
            .unwrap();
        health(
            &format!("https://{TARGET_HOST}:{}", front.port()),
            10_000,
            proxy,
            channel_tls(ca.path(), TARGET_HOST),
        )
        .await
        .expect("a health check through the proxy");
    }
}
