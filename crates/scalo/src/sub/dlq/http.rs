// Project:   scalo
// File:      crates/scalo/src/sub/dlq/http.rs
// Purpose:   HTTP POST DLQ backend variant
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP backend variant for the DLQ enum.
//!
//! POSTs failed messages as NDJSON to a configured HTTP endpoint via
//! reqwest. The reqwest client is async-native so no `spawn_blocking`
//! is needed.

use serde::{Deserialize, Serialize};

use super::entry::DlqEntry;
use super::error::{DlqError, RefusedEntries, digest};
use crate::framing::{Framing, Ndjson};

/// Configuration for the HTTP DLQ backend.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct HttpDlqConfig {
    /// Enable the HTTP backend.
    pub enabled: bool,

    /// Endpoint URL to POST failed messages to.
    pub endpoint: String,

    /// Request timeout in seconds.
    pub timeout_secs: u64,

    /// Client TLS for an `https://` endpoint, the
    /// [`ClientTlsConfig`](crate::tls::ClientTlsConfig) every client reads.
    /// The endpoint's host is the name checked, so `server_name` is refused.
    pub tls: crate::tls::ClientTlsConfig,
}

impl Default for HttpDlqConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: String::new(),
            timeout_secs: 30,
            tls: crate::tls::ClientTlsConfig::default(),
        }
    }
}

impl HttpDlqConfig {
    /// Refuse settings the backend can't start with.
    pub(super) fn check(&self) -> Result<(), String> {
        if self.endpoint.is_empty() {
            return Err("HTTP DLQ endpoint is empty".into());
        }
        if !crate::tls::is_https(&self.endpoint) {
            return Ok(());
        }
        if self.tls.server_name.is_some() {
            return Err(
                "HTTP DLQ TLS: tls.server_name is not taken: the endpoint's host is the name \
                 checked"
                    .into(),
            );
        }
        let built = self.tls.client_tls();
        built.map(drop).map_err(|e| format!("HTTP DLQ TLS: {e}"))
    }
}

/// HTTP backend -- internal variant carried by [`super::DlqBackend::Http`].
#[derive(Debug)]
pub struct HttpDlqInner {
    client: reqwest::Client,
    endpoint: String,
    /// Whether a batch that fails is sent again, so its progress is kept.
    pub(super) retried: bool,
    /// Entries the endpoint took before the last `send_batch` failed.
    sent_before_failure: usize,
    /// The digest of each entry the endpoint took from the start of a batch that
    /// then failed, so a retry of that batch goes on after them.
    delivered: Vec<u64>,
    /// Those of `delivered` the endpoint refused for good.
    refused_of_delivered: RefusedEntries,
}

/// Requests taken in a row before the next one holds more entries again.
const TAKEN_BEFORE_GROWING: u32 = 4;

/// Follows a redirect that sends the body again. After any other one the client
/// sends a GET with no body, and its answer says nothing about the entries.
fn redirects_with_the_body() -> reqwest::redirect::Policy {
    use reqwest::StatusCode;

    reqwest::redirect::Policy::custom(|attempt| match attempt.status() {
        StatusCode::TEMPORARY_REDIRECT | StatusCode::PERMANENT_REDIRECT => {
            reqwest::redirect::Policy::default().redirect(attempt)
        }
        _ => attempt.stop(),
    })
}

/// `entry` by the bytes it is written as.
fn digest_of(entry: &DlqEntry) -> Option<u64> {
    serde_json::to_vec(entry).ok().map(|json| digest(&json))
}

impl HttpDlqInner {
    /// Build the HTTP backend.
    ///
    /// # Errors
    ///
    /// Returns an error if `endpoint` is empty or the reqwest client
    /// cannot be built.
    pub fn new(config: &HttpDlqConfig) -> Result<Self, DlqError> {
        config.check().map_err(DlqError::BackendError)?;

        let refused =
            |e: &dyn std::fmt::Display| DlqError::BackendError(format!("HTTP DLQ TLS: {e}"));
        let base = || {
            reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(config.timeout_secs))
                .redirect(redirects_with_the_body())
        };
        let mut builder = base();
        let is_https = crate::tls::is_https(&config.endpoint);
        if is_https {
            let tls = config
                .tls
                .client_tls()
                .and_then(|tls| {
                    crate::tls::build_client_tls(&tls.with_connection(&config.endpoint))
                })
                .map_err(|e| refused(&e))?;
            builder = builder.use_preconfigured_tls((*tls).clone());
            // The exception widens the endpoint's handshake, and no other's.
            if config.tls.exception.is_some() {
                let origins = crate::tls::origins::Origins::parse([config.endpoint.as_str()])
                    .map_err(|e| refused(&e))?;
                builder = builder.redirect(origins.redirects(redirects_with_the_body()));
            }
        }
        // Plain text can be redirected to `https://`, so it has the host's roots,
        // and none on a host without a root store.
        let client = builder
            .build()
            .or_else(|e| {
                if is_https {
                    return Err(e);
                }
                base().tls_certs_only([]).build()
            })
            .map_err(|e| DlqError::BackendError(format!("failed to build HTTP DLQ client: {e}")))?;

        Ok(Self {
            client,
            endpoint: config.endpoint.clone(),
            retried: true,
            sent_before_failure: 0,
            delivered: Vec::new(),
            refused_of_delivered: RefusedEntries::default(),
        })
    }

    /// Send a batch as `application/x-ndjson`, in smaller requests when the
    /// endpoint answers 413. A batch that failed part-way goes on after the
    /// entries the endpoint took.
    pub async fn send_batch(&mut self, batch: &[DlqEntry]) -> Result<(), DlqError> {
        self.send(batch, false).await.1
    }

    /// [`send_batch`](Self::send_batch) where no other backend can take an entry
    /// the endpoint answers 413 to by itself: such an entry is passed over, and
    /// named in what comes back beside the result.
    pub(crate) async fn send_passing_over(
        &mut self,
        batch: &[DlqEntry],
    ) -> (RefusedEntries, Result<(), DlqError>) {
        self.send(batch, true).await
    }

    async fn send(
        &mut self,
        batch: &[DlqEntry],
        pass_over: bool,
    ) -> (RefusedEntries, Result<(), DlqError>) {
        let taken = if self.retried {
            self.taken_before(batch)
        } else {
            0
        };
        self.sent_before_failure = taken;
        let mut refused = if taken > 0 {
            self.refused_of_delivered.clone()
        } else {
            RefusedEntries::default()
        };
        let sent = self
            .send_rest(&batch[taken..], pass_over.then_some(&mut refused))
            .await;
        if sent.is_ok() {
            if taken > 0 {
                self.delivered.clear();
                self.refused_of_delivered = RefusedEntries::default();
            }
        } else if self.retried && self.sent_before_failure > taken {
            let taken = &batch[..self.sent_before_failure];
            self.delivered = taken.iter().map_while(digest_of).collect();
            self.refused_of_delivered = refused.clone();
        }
        (refused, sent)
    }

    /// How many entries at the start of `batch` an earlier call delivered.
    fn taken_before(&self, batch: &[DlqEntry]) -> usize {
        let taken = self.delivered.len();
        let same = batch.get(..taken).is_some_and(|start| {
            let delivered = self.delivered.iter().copied().map(Some);
            start.iter().map(digest_of).eq(delivered)
        });
        if same { taken } else { 0 }
    }

    async fn send_rest(
        &mut self,
        mut rest: &[DlqEntry],
        mut refused: Option<&mut RefusedEntries>,
    ) -> Result<(), DlqError> {
        let mut size = rest.len();
        let mut in_a_row = 0;
        while !rest.is_empty() {
            let part = &rest[..size.min(rest.len())];
            let status = self.post(part).await?;
            if status == reqwest::StatusCode::PAYLOAD_TOO_LARGE {
                if part.len() > 1 {
                    size = part.len().div_ceil(2);
                    in_a_row = 0;
                    continue;
                }
                if let Some(refused) = refused.as_deref_mut()
                    && let Some(digest) = digest_of(&part[0])
                {
                    refused.push_digest(digest);
                    self.sent_before_failure += 1;
                    rest = &rest[1..];
                    continue;
                }
            }
            if !status.is_success() {
                return Err(DlqError::BackendError(format!(
                    "HTTP DLQ endpoint returned {status}"
                )));
            }
            #[cfg(feature = "metrics")]
            metrics::counter!("dlq_sent_total", "backend" => "http").increment(part.len() as u64);
            self.sent_before_failure += part.len();
            rest = &rest[part.len()..];
            in_a_row += 1;
            if in_a_row == TAKEN_BEFORE_GROWING {
                size = size.saturating_mul(2);
                in_a_row = 0;
            }
        }
        Ok(())
    }

    /// Entries the endpoint took before the last `send_batch` failed.
    pub(crate) fn sent_before_failure(&self) -> usize {
        self.sent_before_failure
    }

    async fn post(&self, part: &[DlqEntry]) -> Result<reqwest::StatusCode, DlqError> {
        let body = DlqEntry::ndjson(part).map_err(|e| DlqError::Serialization(e.to_string()))?;

        let resp = self
            .client
            .post(&self.endpoint)
            .header("content-type", Ndjson.content_type())
            .body(body)
            .send()
            .await
            // Its address can have a key in it.
            .map_err(reqwest::Error::without_url)
            .map_err(|e| DlqError::BackendError(format!("HTTP DLQ batch send failed: {e}")))?;
        Ok(resp.status())
    }
}

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
#[cfg(test)]
use std::sync::{Arc, Mutex};

/// Take one request from `listener` and answer it with `status(body)`: the
/// request's head and body.
#[cfg(test)]
async fn serve_one(
    listener: &tokio::net::TcpListener,
    status: impl Fn(&[u8]) -> &'static str,
) -> (String, Vec<u8>) {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let (mut socket, _) = listener.accept().await.unwrap();
    let mut request = Vec::new();
    let mut chunk = [0_u8; 4096];
    let body_at = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        request.extend_from_slice(&chunk[..n]);
        if let Some(at) = request.windows(4).position(|w| w == b"\r\n\r\n") {
            break at + 4;
        }
    };
    let head = String::from_utf8_lossy(&request[..body_at]).to_ascii_lowercase();
    let length: usize = head
        .lines()
        .find_map(|line| line.strip_prefix("content-length: "))
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(0);
    while request.len() < body_at + length {
        let n = socket.read(&mut chunk).await.unwrap();
        request.extend_from_slice(&chunk[..n]);
    }
    let body = request.split_off(body_at);
    let status = status(&body);
    socket
        .write_all(
            format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    (head, body)
}

/// A server that answers one request with `status`: its endpoint, and the head and
/// body of that request.
#[cfg(test)]
pub(super) async fn answering(
    status: &'static str,
) -> (String, tokio::task::JoinHandle<(String, Vec<u8>)>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let request = tokio::spawn(async move { serve_one(&listener, |_| status).await });
    (format!("http://{address}/dlq"), request)
}

/// A server that takes bodies up to `limit` bytes, and answers 503 to `failures`
/// of them once it has taken one: its endpoint and the bytes it took.
#[cfg(all(test, feature = "transport"))]
pub(super) async fn limited_and_failing(
    limit: usize,
    mut failures: usize,
) -> (String, Arc<Mutex<Vec<u8>>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/dlq", listener.local_addr().unwrap());
    let taken = Arc::new(Mutex::new(Vec::new()));
    let seen = taken.clone();
    tokio::spawn(async move {
        loop {
            let fails = failures > 0 && !seen.lock().unwrap().is_empty();
            let (_, body) = serve_one(&listener, |body| {
                if body.len() > limit {
                    return "413 Payload Too Large";
                }
                if fails {
                    return "503 Service Unavailable";
                }
                seen.lock().unwrap().extend_from_slice(body);
                "200 OK"
            })
            .await;
            if fails && body.len() <= limit {
                failures -= 1;
            }
        }
    });
    (endpoint, taken)
}

/// A server that takes bodies up to `limit` bytes: its endpoint, the bytes it
/// took and the count of requests it answered.
#[cfg(test)]
pub(super) async fn limited(limit: usize) -> (String, Arc<Mutex<Vec<u8>>>, Arc<AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/dlq", listener.local_addr().unwrap());
    let taken = Arc::new(Mutex::new(Vec::new()));
    let requests = Arc::new(AtomicUsize::new(0));
    let (seen, count) = (taken.clone(), requests.clone());
    tokio::spawn(async move {
        loop {
            let answer = |body: &[u8]| {
                count.fetch_add(1, Ordering::Relaxed);
                if body.len() > limit {
                    return "413 Payload Too Large";
                }
                seen.lock().unwrap().extend_from_slice(body);
                "200 OK"
            };
            serve_one(&listener, answer).await;
        }
    });
    (endpoint, taken, requests)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An `http://` endpoint is reached from a host with no root certificates.
    #[cfg(target_os = "linux")]
    #[test]
    fn a_plain_endpoint_needs_no_root_store() {
        let nothing = Some("/nonexistent");
        temp_env::with_vars(
            [("SSL_CERT_FILE", nothing), ("SSL_CERT_DIR", nothing)],
            || {
                assert!(reqwest::Client::builder().build().is_err(), "none here");
                let built = HttpDlqInner::new(&HttpDlqConfig {
                    endpoint: "http://127.0.0.1:9/dlq".to_string(),
                    ..HttpDlqConfig::default()
                });
                assert!(built.is_ok(), "{:?}", built.err());
            },
        );
    }

    /// An `https://` endpoint builds its TLS from the `tls` section, so a
    /// mistake in it fails the build, and an `http://` one builds none.
    #[test]
    fn only_an_https_endpoint_builds_tls_from_the_section() {
        let no_roots = crate::tls::ClientTlsConfig {
            trust: crate::tls::TrustChoice::Bundle,
            ..crate::tls::ClientTlsConfig::default()
        };
        let named = crate::tls::ClientTlsConfig {
            server_name: Some("other.example".to_string()),
            ..crate::tls::ClientTlsConfig::default()
        };
        let half_identity = crate::tls::ClientTlsConfig {
            client_cert_path: Some("/etc/tls/client.crt".into()),
            ..crate::tls::ClientTlsConfig::default()
        };
        let cases = [
            ("http://127.0.0.1:9/dlq", no_roots.clone(), None),
            ("https://127.0.0.1:9/dlq", no_roots, Some("no trusted root")),
            ("https://127.0.0.1:9/dlq", named, Some("server_name")),
            ("https://127.0.0.1:9/dlq", half_identity, Some("client")),
        ];
        for (endpoint, tls, refused) in cases {
            let config = HttpDlqConfig {
                enabled: true,
                endpoint: endpoint.to_string(),
                tls,
                ..HttpDlqConfig::default()
            };
            // `DlqConfig::validate` refuses what needs no file or trust store read.
            let checked = matches!(refused, Some("server_name" | "client"));
            assert_eq!(config.check().is_err(), checked, "{endpoint}: {refused:?}");
            let built = HttpDlqInner::new(&config);
            match (refused, built) {
                (None, Ok(_)) => {}
                (Some(want), Err(DlqError::BackendError(message))) => {
                    assert!(message.contains(want), "{endpoint}: {message}");
                }
                (_, other) => panic!("{endpoint}: {:?}", other.err()),
            }
        }
    }

    /// The body is each entry's JSON followed by one newline, sent as NDJSON.
    #[tokio::test]
    async fn send_batch_posts_one_json_line_per_entry() {
        let (endpoint, server) = answering("200 OK").await;
        let mut backend = HttpDlqInner::new(&HttpDlqConfig {
            enabled: true,
            endpoint,
            timeout_secs: 5,
            ..HttpDlqConfig::default()
        })
        .unwrap();
        let entries = [
            DlqEntry::new("svc", "parse_error", b"a".to_vec()),
            DlqEntry::new("svc", "too_large", b"b\n".to_vec()),
        ];
        backend.send_batch(&entries).await.unwrap();

        let (head, body) = server.await.unwrap();
        let mut expected = Vec::new();
        for entry in &entries {
            expected.extend(serde_json::to_vec(entry).unwrap());
            expected.push(b'\n');
        }
        assert_eq!(body, expected);
        assert!(
            head.contains("content-type: application/x-ndjson"),
            "{head}"
        );
    }

    fn backend_at(endpoint: String) -> HttpDlqInner {
        HttpDlqInner::new(&HttpDlqConfig {
            enabled: true,
            endpoint,
            timeout_secs: 5,
            ..HttpDlqConfig::default()
        })
        .unwrap()
    }

    /// A send that fails says so without the endpoint's address.
    #[tokio::test]
    async fn a_failed_send_does_not_say_where() {
        let endpoint = "http://user:hunter2@127.0.0.1:9/dlq?token=hunter2";
        let mut backend = backend_at(endpoint.to_string());
        let error = backend.send_batch(&entries_of(&[1])).await.unwrap_err();
        let error = format!("{error} {error:?}");
        assert!(error.contains("send failed"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
    }

    fn entries_of(sizes: &[usize]) -> Vec<DlqEntry> {
        let entry = |&size| DlqEntry::new("svc", "err", vec![b'x'; size]);
        sizes.iter().map(entry).collect()
    }

    /// An endpoint with a 700 byte limit gets a batch in requests it takes, in
    /// order. An entry over the limit by itself stops the batch there, and a
    /// retry of the batch sends none it took again.
    #[tokio::test]
    async fn a_batch_the_endpoint_finds_too_large_goes_in_smaller_requests() {
        // (payload sizes, how many the endpoint takes, whether the batch fails)
        let cases: [(&[usize], usize, bool); 5] = [
            (&[10, 10], 2, false),
            (&[200; 9], 9, false),
            (&[200, 200, 2_000, 200], 2, true),
            (&[2_000], 0, true),
            (&[], 0, false),
        ];
        for (sizes, taken, fails) in cases {
            let (endpoint, accepted, _) = limited(700).await;
            let mut backend = backend_at(endpoint);
            let entries = entries_of(sizes);
            let expected = DlqEntry::ndjson(&entries[..taken]).unwrap();
            // A caller retries a batch that failed.
            for call in 0..=usize::from(fails) {
                let sent = backend.send_batch(&entries).await;
                assert_eq!(sent.is_err(), fails, "call {call} of {sizes:?}: {sent:?}");
                assert_eq!(backend.sent_before_failure(), taken, "{call} of {sizes:?}");
                assert_eq!(*accepted.lock().unwrap(), expected, "{call} of {sizes:?}");
            }
            // The next batch goes whole.
            let next = entries_of(&[10]);
            backend.send_batch(&next).await.unwrap();
            let expected = [expected, DlqEntry::ndjson(&next).unwrap()].concat();
            assert_eq!(*accepted.lock().unwrap(), expected, "after {sizes:?}");
        }
    }

    /// One large entry at the front doesn't leave the rest going one at a time.
    #[tokio::test]
    async fn requests_grow_again_after_a_large_entry() {
        let (endpoint, accepted, requests) = limited(5_000).await;
        let mut backend = backend_at(endpoint);
        let sizes = [&[3_400][..], &[10; 60]].concat();
        let entries = entries_of(&sizes);
        backend.send_batch(&entries).await.unwrap();
        let expected = DlqEntry::ndjson(&entries).unwrap();
        assert_eq!(*accepted.lock().unwrap(), expected);
        let requests = requests.load(Ordering::Relaxed);
        assert!(requests < 40, "{requests} requests for {}", entries.len());
    }

    /// A batch the drain gives up on, between a failed write and its retry.
    #[tokio::test]
    async fn a_batch_never_retried_leaves_the_progress_of_another() {
        let (endpoint, accepted, _) = limited(1_000).await;
        let mut backend = backend_at(endpoint);
        let entries = entries_of(&[10, 4_000, 20, 4_000]);
        let (confirmed, given_up) = entries.split_at(2);
        for (retried, batch) in [(true, confirmed), (false, given_up), (true, confirmed)] {
            backend.retried = retried;
            backend.send_batch(batch).await.unwrap_err();
        }
        let expected = DlqEntry::ndjson(&[confirmed[0].clone(), given_up[0].clone()]).unwrap();
        assert_eq!(*accepted.lock().unwrap(), expected);
    }

    /// After a 302 the client sends a GET with no body, so its answer is no
    /// delivery.
    #[tokio::test]
    async fn only_a_redirect_that_keeps_the_body_delivers() {
        for (redirect, delivered) in [
            ("302 Found\r\nlocation: /moved", false),
            ("303 See Other\r\nlocation: /moved", false),
            ("307 Temporary Redirect\r\nlocation: /moved", true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut backend = backend_at(format!("http://{}/dlq", listener.local_addr().unwrap()));
            tokio::spawn(async move {
                serve_one(&listener, |_| redirect).await;
                serve_one(&listener, |_| "200 OK").await;
            });
            let sent = backend.send_batch(&entries_of(&[10])).await;
            assert_eq!(sent.is_ok(), delivered, "{redirect}: {sent:?}");
        }
    }

    /// An `http://` endpoint may redirect to `https://`, whose certificate the
    /// host's roots vouch for.
    #[cfg(all(target_os = "linux", feature = "http"))]
    #[tokio::test]
    async fn a_redirect_to_https_is_trusted_by_the_hosts_roots() {
        let ca = crate::tls::test_pki::TestCa::new("dlq redirect");
        let versions = [&rustls::version::TLS13];
        let secure = crate::tls::test_pki::https_server(&ca.server("dlq"), &versions, "").await;
        let redirect = format!(
            "307 Temporary Redirect\r\nlocation: https://localhost:{}/",
            secure.port()
        );
        let redirect: &'static str = redirect.leak();
        let plain = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}/dlq", plain.local_addr().unwrap());

        let dir = tempfile::tempdir().unwrap();
        let roots = dir.path().join("ca.pem");
        tokio::fs::write(&roots, ca.pem()).await.unwrap();
        let mut backend = temp_env::with_vars(
            [("SSL_CERT_FILE", Some(roots)), ("SSL_CERT_DIR", None)],
            || backend_at(endpoint),
        );
        tokio::spawn(async move { serve_one(&plain, |_| redirect).await });
        let sent = backend.send_batch(&entries_of(&[10])).await;
        assert!(sent.is_ok(), "{sent:?}");
    }

    #[test]
    fn config_defaults() {
        let config = HttpDlqConfig::default();
        assert!(!config.enabled);
        assert_eq!(config.endpoint, "");
        assert_eq!(config.timeout_secs, 30);
    }

    #[test]
    fn config_deserialise() {
        let json =
            r#"{"enabled":true,"endpoint":"http://dlq.example.com/ingest","timeout_secs":10}"#;
        let config: HttpDlqConfig = serde_json::from_str(json).unwrap();
        assert!(config.enabled);
        assert_eq!(config.endpoint, "http://dlq.example.com/ingest");
        assert_eq!(config.timeout_secs, 10);
    }

    #[test]
    fn rejects_empty_endpoint() {
        let config = HttpDlqConfig::default();
        assert!(HttpDlqInner::new(&config).is_err());
    }
}
