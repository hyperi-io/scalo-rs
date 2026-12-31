// Project:   scalo
// File:      crates/scalo/src/sub/http_server/config.rs
// Purpose:   HTTP server configuration
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP server configuration.

use serde::{Deserialize, Serialize};
use std::time::Duration;

use super::Connections;
use super::listen::limit;
use crate::tls_config::Removed;

/// HTTP server configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is a separate setting"
)]
pub struct HttpServerConfig {
    /// Address to bind to (e.g., "0.0.0.0:8080").
    pub bind_address: String,

    /// Request timeout in milliseconds.
    /// Defaults to 30 seconds.
    #[serde(default = "default_request_timeout_ms")]
    pub request_timeout_ms: u64,

    /// How long a connection stays open with no request, in ms. Default 75 s,
    /// past the 60 s after which most load balancers drop theirs. A longer
    /// `header_read_timeout_ms` is used in its place, and 0 there sets no limit.
    #[serde(default = "default_keep_alive_timeout_ms")]
    pub keep_alive_timeout_ms: u64,

    /// In-flight request cap. Default 10,000. Enforced via
    /// `tower::limit::ConcurrencyLimitLayer`. Excess requests queue.
    #[serde(default = "default_max_connections")]
    pub max_connections: usize,

    /// Most connections held open at once. Default 10,000, `0` for no limit.
    /// A connection over the cap is closed at accept and counted in
    /// `http_server_connections_closed_total{reason="over_limit"}`. One in its
    /// TLS handshake counts.
    #[serde(default = "default_max_connections")]
    pub max_open_connections: usize,

    /// How long an HTTP/1 client has to finish a request's headers, in ms from
    /// their first byte. Default 30 s. Past it the connection closes. `0` sets
    /// none, and no idle limit either.
    #[serde(default = "default_header_read_timeout_ms")]
    pub header_read_timeout_ms: u64,

    /// Largest request body any route accepts, in bytes. Default 16 MiB, the
    /// same as the HTTP transport's `max_body_bytes`. A larger declared
    /// `Content-Length` is answered 413 before the handler runs, and a chunked
    /// body is cut off at the limit. `0` turns the limit off, for a server whose
    /// routes stream bodies of their own size.
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,

    /// Mount /livez + /readyz. Default true.
    #[serde(default = "default_true")]
    pub enable_health_endpoints: bool,

    /// Parsed and ignored: `MetricsManager` owns the `/metrics` listener.
    #[deprecated(note = "has no effect; removed at GA")]
    #[serde(default)]
    pub enable_metrics_endpoint: bool,

    /// Mount /config (redacted effective config). Default false.
    #[serde(default)]
    pub enable_config_endpoint: bool,

    /// Serve HTTP/2 as well as HTTP/1. Default true. False serves HTTP/1
    /// only, and the `tls` section then offers no `h2`.
    #[serde(default = "default_true")]
    pub enable_http2: bool,

    /// Server TLS, the [`ServerTlsConfig`](crate::tls_config::ServerTlsConfig)
    /// every server reads: profile, certificate and key from files or secrets,
    /// client CAs, client auth and reload. Needs the `tls` feature. Unset, the
    /// server is plain HTTP.
    #[serde(default)]
    pub tls: Option<crate::tls_config::ServerTlsConfig>,

    /// Graceful drain budget in ms. Default 30 s. Caps drain time
    /// to fit under K8s `terminationGracePeriodSeconds`.
    #[serde(default = "default_shutdown_timeout_ms")]
    pub shutdown_timeout_ms: u64,

    /// Removed: `tls.cert_file`.
    #[doc(hidden)]
    #[serde(default, skip_serializing, deserialize_with = "removed_tls_cert_path")]
    pub tls_cert_path: Removed,

    /// Removed: `tls.key_file`.
    #[doc(hidden)]
    #[serde(default, skip_serializing, deserialize_with = "removed_tls_key_path")]
    pub tls_key_path: Removed,
}

crate::tls_config::removed_keys! {
    removed_tls_cert_path: "tls_cert_path" => "tls.cert_file";
    removed_tls_key_path: "tls_key_path" => "tls.key_file";
}

fn default_request_timeout_ms() -> u64 {
    30_000
}

fn default_keep_alive_timeout_ms() -> u64 {
    75_000
}

fn default_max_connections() -> usize {
    10_000
}

fn default_header_read_timeout_ms() -> u64 {
    30_000
}

fn default_max_body_bytes() -> usize {
    16 * 1024 * 1024
}

fn default_shutdown_timeout_ms() -> u64 {
    30_000
}

fn default_true() -> bool {
    true
}

#[allow(deprecated, reason = "a deprecated name is still accepted")]
impl Default for HttpServerConfig {
    fn default() -> Self {
        Self {
            bind_address: "0.0.0.0:8080".to_string(),
            request_timeout_ms: default_request_timeout_ms(),
            keep_alive_timeout_ms: default_keep_alive_timeout_ms(),
            max_connections: default_max_connections(),
            max_open_connections: default_max_connections(),
            header_read_timeout_ms: default_header_read_timeout_ms(),
            max_body_bytes: default_max_body_bytes(),
            enable_health_endpoints: true,
            enable_metrics_endpoint: false,
            enable_config_endpoint: false,
            enable_http2: true,
            tls: None,
            shutdown_timeout_ms: default_shutdown_timeout_ms(),
            tls_cert_path: Removed,
            tls_key_path: Removed,
        }
    }
}

impl HttpServerConfig {
    /// Create a new config with the given bind address.
    #[must_use]
    pub fn new(bind_address: impl Into<String>) -> Self {
        Self {
            bind_address: bind_address.into(),
            ..Default::default()
        }
    }

    /// Get request timeout as Duration.
    #[must_use]
    pub fn request_timeout(&self) -> Duration {
        Duration::from_millis(self.request_timeout_ms)
    }

    /// Get keep-alive timeout as Duration.
    #[must_use]
    pub fn keep_alive_timeout(&self) -> Duration {
        Duration::from_millis(self.keep_alive_timeout_ms)
    }

    /// What the config says of connections. The idle limit is never shorter
    /// than the header limit, which used to be both.
    pub(super) fn connections(&self) -> Connections {
        let headers = limit(self.header_read_timeout_ms);
        let mut connections = Connections::new(self.max_open_connections, headers);
        connections.idle = headers.map(|headers| headers.max(self.keep_alive_timeout()));
        connections.http2 = self.enable_http2;
        connections
    }

    /// The header read timeout as a Duration.
    #[must_use]
    pub fn header_read_timeout(&self) -> Duration {
        Duration::from_millis(self.header_read_timeout_ms)
    }

    /// Get shutdown timeout as Duration.
    #[must_use]
    pub fn shutdown_timeout(&self) -> Duration {
        Duration::from_millis(self.shutdown_timeout_ms)
    }

    /// Whether a `tls` section is set.
    #[must_use]
    pub fn is_tls_enabled(&self) -> bool {
        self.tls.is_some()
    }

    /// Refuse a TLS setting the server would not honour, so it never binds
    /// cleartext while the config asks for TLS. `serve` calls this first, and
    /// loading the section checks its sources.
    ///
    /// # Errors
    ///
    /// A `tls` section in a build without the `tls` feature.
    pub fn validate(&self) -> Result<(), String> {
        if self.tls.is_some() && !cfg!(feature = "tls") {
            return Err(
                "http_server: a tls section needs scalo's `tls` feature, which this build \
                 does not enable"
                    .to_string(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    #[test]
    fn test_default_config() {
        let config = HttpServerConfig::default();
        assert_eq!(config.bind_address, "0.0.0.0:8080");
        assert_eq!(config.request_timeout_ms, 30_000);
        assert_eq!(config.keep_alive_timeout_ms, 75_000);
        assert_eq!(config.max_connections, 10_000);
        assert_eq!(config.max_body_bytes, 16 * 1024 * 1024);
        assert!(config.enable_health_endpoints);
        assert!(!config.enable_metrics_endpoint);
        assert!(config.enable_http2);
        assert!(!config.is_tls_enabled());
    }

    #[test]
    fn test_new_with_address() {
        let config = HttpServerConfig::new("127.0.0.1:3000");
        assert_eq!(config.bind_address, "127.0.0.1:3000");
    }

    /// A `tls` section is refused in a build that cannot terminate TLS, rather
    /// than served in clear text.
    #[test]
    fn validate_refuses_tls_it_would_not_serve() {
        let tls = HttpServerConfig {
            tls: Some(crate::tls_config::ServerTlsConfig::from_files(
                "/c.pem", "/k.pem",
            )),
            ..HttpServerConfig::default()
        };
        assert!(tls.is_tls_enabled());
        assert_eq!(tls.validate().is_ok(), cfg!(feature = "tls"));
        assert!(HttpServerConfig::default().validate().is_ok());
    }

    /// A removed TLS key fails the load, naming its replacement, where the
    /// server would start on plain HTTP with the key dropped.
    #[cfg(all(feature = "yaml", feature = "figment"))]
    #[test]
    fn a_removed_tls_key_fails_the_load() {
        crate::tls_config::assert_removed::<HttpServerConfig>(&[
            (
                r#"{"bind_address": "0.0.0.0:8443", "tls_cert_path": "/c.pem"}"#,
                "tls.cert_file",
            ),
            (
                r#"{"bind_address": "0.0.0.0:8443", "tls_key_path": "/k.pem"}"#,
                "tls.key_file",
            ),
        ]);
    }

    /// The `tls` section reaches the config through the cascade, from YAML
    /// and from the environment, which wins.
    #[cfg(all(feature = "config", feature = "yaml", feature = "figment"))]
    #[test]
    fn the_tls_section_reaches_the_config_through_the_cascade() {
        use crate::crypto::CryptoProfile;
        use crate::tls_config::{ClientAuth, ServerTlsConfig};

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "http_server:\n  bind_address: 0.0.0.0:8443\n  tls:\n    profile: cnsa2-strict\n    \
             cert_file: /etc/tls/tls.crt\n    key_file: /etc/tls/tls.key\n    \
             ca_files: /etc/tls/ca.pem\n    client_auth: optional\n",
        )
        .unwrap();
        temp_env::with_var(
            "HTTPTLS__HTTP_SERVER__TLS__CLIENT_AUTH",
            Some("required"),
            || {
                crate::config::setup(crate::config::ConfigOptions {
                    env_prefix: "HTTPTLS".to_string(),
                    config_paths: vec![dir.path().to_path_buf()],
                    search_standard_paths: false,
                    load_dotenv: false,
                    ..crate::config::ConfigOptions::default()
                })
                .unwrap();
            },
        );
        let config: HttpServerConfig = crate::cascade::section("http_server").unwrap();
        assert_eq!(
            config.tls,
            Some(ServerTlsConfig {
                profile: CryptoProfile::Cnsa2Strict,
                cert_file: Some("/etc/tls/tls.crt".into()),
                key_file: Some("/etc/tls/tls.key".into()),
                ca_files: vec!["/etc/tls/ca.pem".into()],
                client_auth: ClientAuth::Required,
                ..ServerTlsConfig::default()
            })
        );
    }

    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    #[test]
    fn test_duration_conversions() {
        let config = HttpServerConfig::default();
        assert_eq!(config.request_timeout(), Duration::from_secs(30));
        assert_eq!(config.keep_alive_timeout(), Duration::from_secs(75));
        assert_eq!(config.shutdown_timeout(), Duration::from_secs(30));
    }

    /// The idle limit is the keep-alive one, never under the header limit, and
    /// a config that sets no header limit has neither.
    #[test]
    fn a_connection_idles_for_the_longer_of_the_two_limits() {
        for (headers_ms, keep_alive_ms, headers, idle) in [
            (30_000, 75_000, Some(30), Some(75)),
            (120_000, 75_000, Some(120), Some(120)),
            (30_000, 0, Some(30), Some(30)),
            (0, 75_000, None, None),
        ] {
            let config = HttpServerConfig {
                header_read_timeout_ms: headers_ms,
                keep_alive_timeout_ms: keep_alive_ms,
                ..HttpServerConfig::default()
            };
            let connections = config.connections();
            assert_eq!(connections.headers, headers.map(Duration::from_secs));
            assert_eq!(connections.idle, idle.map(Duration::from_secs));
        }
    }

    /// The deprecated key still parses from YAML, so existing files keep loading.
    #[allow(deprecated, reason = "a deprecated name is still accepted")]
    #[cfg(feature = "yaml")]
    #[test]
    fn the_deprecated_key_still_parses() {
        let cases = [
            ("bind_address: 0.0.0.0:80\n", 75_000, false),
            (
                "bind_address: 0.0.0.0:80\nkeep_alive_timeout_ms: 5000\n",
                5_000,
                false,
            ),
            (
                "bind_address: 0.0.0.0:80\nenable_metrics_endpoint: true\n",
                75_000,
                true,
            ),
            (
                "bind_address: 0.0.0.0:80\nkeep_alive_timeout_ms: 1\nenable_metrics_endpoint: true\n",
                1,
                true,
            ),
        ];
        for (yaml, keep_alive_ms, metrics) in cases {
            let config: HttpServerConfig =
                crate::yaml::from_str(yaml, "test", crate::yaml::Profile::Config).unwrap();
            assert_eq!(config.keep_alive_timeout_ms, keep_alive_ms, "{yaml}");
            assert_eq!(config.enable_metrics_endpoint, metrics, "{yaml}");
        }
    }
}
