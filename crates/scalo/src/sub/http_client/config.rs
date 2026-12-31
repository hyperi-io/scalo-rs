// Project:   scalo
// File:      crates/scalo/src/sub/http_client/config.rs
// Purpose:   HTTP client configuration
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP client configuration with config cascade support.

use serde::{Deserialize, Serialize};

/// Configuration for the HTTP client.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpClientConfig {
    /// Request timeout in seconds. Default: 30.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,

    /// Connection timeout in seconds. Default: 10.
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,

    /// Longest wait in seconds for the next bytes of a response, reset by each
    /// read. Ends a stalled body before `timeout_secs`. Default: None (off).
    #[serde(default)]
    pub read_timeout_secs: Option<u64>,

    /// Maximum number of retries for transient errors. Default: 3.
    #[serde(default = "default_max_retries")]
    pub max_retries: u32,

    /// Minimum retry interval in milliseconds. Default: 100.
    #[serde(default = "default_min_retry_interval_ms")]
    pub min_retry_interval_ms: u64,

    /// Maximum retry interval in milliseconds. Default: 30000 (30s).
    #[serde(default = "default_max_retry_interval_ms")]
    pub max_retry_interval_ms: u64,

    /// Allow retrying non-idempotent methods (POST). Default: false -- replaying
    /// a POST can duplicate side effects, so enable only for endpoints that
    /// dedupe (e.g. via an idempotency key).
    #[serde(default)]
    pub retry_non_idempotent: bool,

    /// Custom User-Agent header. Default: None (uses reqwest default).
    #[serde(default)]
    pub user_agent: Option<String>,

    /// Client TLS for `https://` calls, the
    /// [`ClientTlsConfig`](crate::tls::ClientTlsConfig) every client reads.
    /// The URL's host is the name checked, so `server_name` is refused.
    #[serde(default)]
    pub tls: crate::tls::ClientTlsConfig,

    /// The origins the client reaches, as URLs (`https://api.example.com`).
    /// A request or redirect to any other fails before it connects. Required
    /// with `tls.exception`, so the exception widens no other host's
    /// handshake. Empty: any origin.
    #[serde(default)]
    pub origins: Vec<String>,
}

fn default_timeout_secs() -> u64 {
    30
}
fn default_connect_timeout_secs() -> u64 {
    10
}
fn default_max_retries() -> u32 {
    3
}
fn default_min_retry_interval_ms() -> u64 {
    100
}
fn default_max_retry_interval_ms() -> u64 {
    30_000
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            timeout_secs: default_timeout_secs(),
            connect_timeout_secs: default_connect_timeout_secs(),
            read_timeout_secs: None,
            max_retries: default_max_retries(),
            min_retry_interval_ms: default_min_retry_interval_ms(),
            max_retry_interval_ms: default_max_retry_interval_ms(),
            retry_non_idempotent: false,
            user_agent: None,
            tls: crate::tls::ClientTlsConfig::default(),
            origins: Vec::new(),
        }
    }
}

impl HttpClientConfig {
    /// Load from the config cascade under the `http_client` key.
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the `http_client` section
    /// is present but does not parse.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        crate::cascade::section("http_client")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_are_sensible() {
        let config = HttpClientConfig::default();
        assert_eq!(config.timeout_secs, 30);
        assert_eq!(config.connect_timeout_secs, 10);
        assert_eq!(config.read_timeout_secs, None);
        assert_eq!(config.max_retries, 3);
        assert_eq!(config.min_retry_interval_ms, 100);
        assert_eq!(config.max_retry_interval_ms, 30_000);
        assert!(!config.retry_non_idempotent);
        assert!(config.user_agent.is_none());
    }

    #[cfg(feature = "yaml")]
    #[test]
    fn deserialise_from_yaml() {
        let yaml = r#"
timeout_secs: 60
max_retries: 5
user_agent: "my-app/1.0"
"#;
        let config: HttpClientConfig =
            crate::yaml::from_str(yaml, "test", crate::yaml::Profile::Config).unwrap();
        assert_eq!(config.timeout_secs, 60);
        assert_eq!(config.max_retries, 5);
        assert_eq!(config.user_agent.as_deref(), Some("my-app/1.0"));
        // Defaults for unset fields
        assert_eq!(config.connect_timeout_secs, 10);
    }
}
