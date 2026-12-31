// Project:   scalo
// File:      crates/scalo/src/sub/http_client/mod.rs
// Purpose:   Production HTTP client with retry/backoff
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Production HTTP client with automatic retries and timeouts.
//!
//! Wraps [`reqwest`] in `backon`'s retry loop on the [`Backoff`] schedule for
//! transient failures (5xx, 429, 408, connect/timeout errors). Permanent
//! errors (other 4xx) return immediately.
//!
//! ## Retry safety
//!
//! Retries are restricted to **idempotent** methods (GET, HEAD, PUT, DELETE,
//! OPTIONS) by default: replaying a non-idempotent POST can duplicate side
//! effects downstream. Set `retry_non_idempotent = true` only when the
//! endpoint is known to dedupe (e.g. an idempotency key). A request the signer
//! could not sign never left, so a transient signing failure is retried
//! whatever the method. When a throttled downstream returns `Retry-After`, that
//! delay is honoured in preference to the exponential schedule, capped at
//! `max_retry_interval_ms`. It paces the attempts `max_retries` already grants
//! and never adds one, so a downstream that answers 429 plus the header forever
//! still ends the loop.
//!
//! After retries are exhausted the **last response is returned** (even a 5xx)
//! so the caller can inspect status/body -- a persistent server error is not
//! masked as a transport error.
//!
//! ## Signed requests
//!
//! [`RequestSigner`] is the hook that puts a credential on a request. It runs
//! on the built request, inside the retry loop, so a signature covers the final
//! body and query and is regenerated on every attempt.
//! [`Self::get_signed`](HttpClient::get_signed) and
//! [`Self::send_signed`](HttpClient::send_signed) are the signed surface. [`Self::send_signed_with`](HttpClient::send_signed_with) adds per-call hooks, see [`SendOptions`]. The
//! unsigned methods are the same loop with [`Unsigned`] in place of a signer.
//!
//! No error leaves the loop carrying the request URL: reqwest keeps a copy of
//! it on a transport error and renders it, and a credential placed in the query
//! is inside that URL. The error names what failed. The caller knows what it
//! called.
//!
//! ## Redirects
//!
//! reqwest follows redirects by default and carries the body and any custom
//! headers across a cross-origin hop, so a signed header follows the request to
//! whatever host the downstream names. Build a client whose calls are signed
//! with a header or a query parameter through
//! [`HttpClient::with_redirect_policy`] and a policy that refuses the hop, as
//! the token exchanges in the `auth` module (`auth` feature) do for
//! themselves.
//!
//! A client with a `tls.exception` names its `origins`, and a request or
//! redirect to any other origin fails with [`HttpError::Origin`] before it
//! connects, so the widened handshake reaches only the hosts it was set for.
//!
//! # Config Cascade
//!
//! When the `config` feature is enabled, config is auto-loaded from the
//! cascade under the `http_client` key:
//!
//! ```yaml
//! http_client:
//!   timeout_secs: 30
//!   connect_timeout_secs: 10
//!   read_timeout_secs: 15
//!   max_retries: 3
//!   min_retry_interval_ms: 100
//!   max_retry_interval_ms: 30000
//!   retry_non_idempotent: false
//!   user_agent: "my-app/1.0"
//!   origins: ["https://api.example.com"]
//!   tls:
//!     profile: cnsa2
//! ```

pub mod config;
pub mod options;
mod proxy;
mod secure_url;
pub mod signer;

pub use config::HttpClientConfig;
pub use options::{Attempt, AttemptOutcome, Rejected, RetryDecision, SendOptions};
pub use secure_url::{InsecureEndpoint, require_secure_url};
pub use signer::{RequestSigner, SignError, Unsigned};

use std::time::Duration;

use backon::Retryable;
use reqwest::{Client, Method, RequestBuilder, Response, StatusCode};

use crate::backoff::{Backoff, Delays};

/// HTTP client build error.
#[derive(Debug, thiserror::Error)]
pub enum HttpClientError {
    /// Failed to build the underlying reqwest client.
    #[error("failed to build HTTP client: {0}")]
    BuildError(#[from] reqwest::Error),

    /// The `http_client` config section does not parse.
    #[error(transparent)]
    Config(#[from] crate::cascade::CascadeError),

    /// The `tls` section names a file that can't be read, trusts nothing, sets
    /// `server_name` or has refused profile settings, or its exception has no
    /// `origins` or one that isn't an http or https URL.
    #[error("HTTP client TLS: {0}")]
    Tls(String),
}

/// Error from an HTTP request.
///
/// `Status` carries the [`Response`] so the caller can still inspect a
/// persistent server error after retries are exhausted. It is surfaced by the
/// public methods as `Ok(response)` (not `Err`), matching the historical
/// "caller checks the status code" contract.
#[derive(Debug, thiserror::Error)]
pub enum HttpError {
    /// Transport-level failure (connect, timeout, TLS, dropped connection).
    #[error("HTTP transport error: {0}")]
    Transport(#[from] reqwest::Error),

    /// Server returned a retryable status (5xx / 429 / 408). Held internally
    /// during the retry loop. Never escapes a public method as an `Err`.
    #[error("HTTP retryable status: {}", .0.status())]
    Status(Box<Response>),

    /// Request body could not be serialised to JSON (not retryable).
    #[error("JSON serialise failed: {0}")]
    Serialize(#[from] serde_json::Error),

    /// The signer could not put its credential on the request. Retried only
    /// when the signer says another attempt could succeed.
    #[error("signing failed: {0}")]
    Sign(#[from] SignError),

    /// The request's origin is not in `origins`. Never sent, never retried.
    #[error("{0} is not one of the client's origins")]
    Origin(String),
}

impl HttpError {
    /// Whether this error warrants a retry.
    ///
    /// `replayable` is whether a request that reached the wire may be sent
    /// again: the method is idempotent, or the caller opted in. A request the
    /// signer refused never left, so that decision does not apply to it.
    fn is_retryable(&self, replayable: bool) -> bool {
        match self {
            // Connect/timeout are transient. decode/redirect/body are not.
            Self::Transport(e) => replayable && (e.is_timeout() || e.is_connect()),
            // A retryable status was only constructed for the retryable set.
            Self::Status(_) => replayable,
            // A body that will not serialise, or an origin outside the
            // client's, is unchanged by sending the request again.
            Self::Serialize(_) | Self::Origin(_) => false,
            // A credential endpoint that could not be reached, or answered
            // 408, 429 or 5xx, may answer the next attempt. Any other refusal
            // will not.
            Self::Sign(e) => e.is_retryable(),
        }
    }

    /// The same failure with reqwest's copy of the request URL dropped.
    ///
    /// reqwest appends the request URL to what it renders, and a credential
    /// placed in the query rides out inside it. Matched variant by variant
    /// rather than through a catch-all, so a new variant carrying a URL has to
    /// answer this question before it compiles.
    #[must_use]
    pub(crate) fn without_url(self) -> Self {
        match self {
            Self::Transport(e) => Self::Transport(e.without_url()),
            // Handed back to the caller as a response rather than rendered as
            // an error: `Display` names only the status.
            Self::Status(response) => Self::Status(response),
            // Names the type that would not serialise, never a URL.
            Self::Serialize(e) => Self::Serialize(e),
            // The signer names its own endpoint, never the request it signed.
            Self::Sign(e) => Self::Sign(e),
            // An origin has no path or query.
            Self::Origin(origin) => Self::Origin(origin),
        }
    }

    /// `Retry-After` delay advertised by the downstream, if any, in seconds or
    /// as an HTTP-date.
    fn retry_after(&self) -> Option<Duration> {
        let Self::Status(resp) = self else {
            return None;
        };
        crate::backoff::parse_retry_after(
            resp.headers()
                .get(reqwest::header::RETRY_AFTER)?
                .to_str()
                .ok()?,
        )
    }
}

/// Status codes worth retrying: throttling + transient server failures.
fn is_retryable_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 429 | 500 | 502 | 503 | 504)
}

/// The metric label for a method, as a static string: a label must outlive the
/// call, and `Method::as_str` borrows the method.
fn method_label(method: &Method) -> &'static str {
    match method.as_str() {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "PATCH" => "PATCH",
        "DELETE" => "DELETE",
        "HEAD" => "HEAD",
        "OPTIONS" => "OPTIONS",
        _ => "OTHER",
    }
}

/// The `status` label of `http_client_requests_total` for a finished call:
/// `success` for a 2xx answer or a status the caller ignores, `error` for any
/// other answer or no answer.
#[cfg(feature = "metrics")]
fn outcome_label(result: &Result<Response, HttpError>, options: &SendOptions) -> &'static str {
    match result {
        Ok(resp) if resp.status().is_success() || options.ignores(resp.status()) => "success",
        _ => "error",
    }
}

/// Whether replaying the method is safe, matching what the typed methods
/// hardcode.
fn is_idempotent(method: &Method) -> bool {
    matches!(
        method.as_str(),
        "GET" | "HEAD" | "PUT" | "DELETE" | "OPTIONS"
    )
}

/// Production HTTP client with retry/backoff.
///
/// `Debug` prints the reqwest client and the timeouts and retry counts, none
/// of which is secret, so a type holding one can derive its own `Debug`.
#[derive(Debug)]
pub struct HttpClient {
    inner: Client,
    config: HttpClientConfig,
    origins: Option<crate::tls::origins::Origins>,
}

impl HttpClient {
    /// Create a new HTTP client with the given config.
    ///
    /// # Errors
    ///
    /// [`HttpClientError::Tls`] when the `tls` section can't be built, and
    /// [`HttpClientError::BuildError`] when reqwest refuses the client. An
    /// empty OS root store is not an error: every `https://` call then fails
    /// as untrusted, and `http://` calls work.
    pub fn new(config: HttpClientConfig) -> Result<Self, HttpClientError> {
        Self::with_redirect_policy(config, reqwest::redirect::Policy::default())
    }

    /// Create a new HTTP client with the given config and redirect policy.
    ///
    /// reqwest carries the body and any custom header across a cross-origin
    /// redirect, so a client whose calls are signed with a header or a query
    /// parameter should refuse the hop ([`reqwest::redirect::Policy::none`])
    /// or allow only the same origin through a custom policy. With `origins`
    /// set, a hop to any other origin fails before `redirects` is asked.
    ///
    /// # Errors
    ///
    /// [`HttpClientError::Tls`] when the `tls` section can't be built, and
    /// [`HttpClientError::BuildError`] when reqwest refuses the client. An
    /// empty OS root store is not an error: every `https://` call then fails
    /// as untrusted, and `http://` calls work.
    pub fn with_redirect_policy(
        config: HttpClientConfig,
        redirects: reqwest::redirect::Policy,
    ) -> Result<Self, HttpClientError> {
        if let (Some(exception), true) = (&config.tls.exception, config.origins.is_empty()) {
            return Err(HttpClientError::Tls(format!(
                "tls.exception `{}` needs `origins`, the URLs this client reaches, so the \
                 exception widens no other host's handshake",
                exception.name()
            )));
        }
        let origins = (!config.origins.is_empty())
            .then(|| crate::tls::origins::Origins::parse(config.origins.iter().map(String::as_str)))
            .transpose()
            .map_err(HttpClientError::Tls)?;
        let redirects = match &origins {
            Some(origins) => origins.redirects(redirects),
            None => redirects,
        };
        let mut builder = Client::builder()
            .timeout(Duration::from_secs(config.timeout_secs))
            .connect_timeout(Duration::from_secs(config.connect_timeout_secs))
            .redirect(redirects);

        if let Some(secs) = config.read_timeout_secs {
            builder = builder.read_timeout(Duration::from_secs(secs));
        }
        if let Some(ref ua) = config.user_agent {
            builder = builder.user_agent(ua.clone());
        }
        if config.tls.server_name.is_some() {
            return Err(HttpClientError::Tls(
                "tls.server_name is not taken: the URL's host is the name checked".to_string(),
            ));
        }
        // The client also serves http:// calls, so an empty OS store refuses
        // https:// at the handshake rather than failing here.
        let tls = config
            .tls
            .client_tls()
            .and_then(|tls| {
                crate::tls::build_client_tls_with(&tls, crate::tls::NoRoots::RefuseEveryServer)
            })
            .map_err(|e| HttpClientError::Tls(e.to_string()))?;
        builder = builder.use_preconfigured_tls((*tls).clone());
        builder = proxy::machine_proxy(builder);

        Ok(Self {
            inner: builder.build()?,
            config,
            origins,
        })
    }

    /// Create a client from the config cascade (or defaults).
    ///
    /// # Errors
    ///
    /// Returns [`HttpClientError::BuildError`] if the underlying reqwest
    /// client cannot be constructed.
    pub fn from_cascade() -> Result<Self, HttpClientError> {
        Self::new(HttpClientConfig::from_cascade()?)
    }

    /// The `max_retries` waits from config, jittered so clients retrying one
    /// downstream do not arrive in step.
    fn backoff(&self) -> std::iter::Take<Delays> {
        Backoff::new(
            Duration::from_millis(self.config.min_retry_interval_ms),
            Duration::from_millis(self.config.max_retry_interval_ms),
        )
        .delays()
        .take(self.config.max_retries as usize)
    }

    /// Send a request (built fresh per attempt by `make`), retrying transient
    /// failures when `idempotent` (or the non-idempotent opt-in) allows it.
    ///
    /// `make` is called once per attempt so each retry dispatches a fresh
    /// request -- `reqwest::RequestBuilder` is not `Clone`.
    async fn execute(
        &self,
        method: &'static str,
        idempotent: bool,
        make: impl Fn() -> RequestBuilder,
    ) -> Result<Response, HttpError> {
        self.execute_signed(method, idempotent, &Unsigned, || {
            make().build().map_err(HttpError::from)
        })
        .await
    }

    /// The one retry loop, with the signer run per attempt.
    ///
    /// `make` builds the request and `signer` puts the credential on it, in that
    /// order, on every attempt: a signature therefore covers the final body and
    /// query, and a per-request nonce or timestamp is fresh on a retry rather
    /// than replayed. `RequestBuilder::send` is `build` then `Client::execute`,
    /// so splitting the two changes nothing for the unsigned path.
    async fn execute_signed<S: RequestSigner>(
        &self,
        method: &'static str,
        idempotent: bool,
        signer: &S,
        make: impl Fn() -> Result<reqwest::Request, HttpError>,
    ) -> Result<Response, HttpError> {
        self.execute_with(method, idempotent, signer, &SendOptions::default(), make)
            .await
    }

    /// [`execute_signed`](Self::execute_signed) with the caller's hooks: the
    /// observer sees each attempt that was sent, an ignored status is
    /// returned at once, and the classifier may overrule the status table.
    async fn execute_with<S: RequestSigner>(
        &self,
        method: &'static str,
        idempotent: bool,
        signer: &S,
        options: &SendOptions,
        make: impl Fn() -> Result<reqwest::Request, HttpError>,
    ) -> Result<Response, HttpError> {
        let attempts = std::sync::atomic::AtomicU32::new(0);
        let attempt = || async {
            let mut request = make()?;
            if let Some(origins) = &self.origins {
                origins
                    .check(request.url())
                    .map_err(|refused| HttpError::Origin(refused.0))?;
            }
            signer.sign(&mut request).await?;
            let number = attempts.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
            let started = std::time::Instant::now();
            let sent = self.inner.execute(request).await;
            options.observed(number, started.elapsed(), &sent);
            let resp = sent?;
            if options.ignores(resp.status()) || resp.status().is_success() {
                return Ok(resp);
            }
            let (resp, decision) = options.classified(resp).await;
            let retry = match decision {
                RetryDecision::Retry => true,
                RetryDecision::Stop => false,
                _ => is_retryable_status(resp.status()),
            };
            if retry {
                return Err(HttpError::Status(Box::new(resp)));
            }
            Ok(resp)
        };

        let replayable = idempotent || self.config.retry_non_idempotent;
        let max_delay = Duration::from_millis(self.config.max_retry_interval_ms);

        let result = if self.config.max_retries > 0 {
            attempt
                .retry(self.backoff())
                .when(move |e: &HttpError| e.is_retryable(replayable))
                .adjust(move |e: &HttpError, candidate| {
                    crate::backoff::hinted_delay(e.retry_after(), candidate, max_delay)
                })
                .sleep(tokio::time::sleep)
                .notify(|_e: &HttpError, _dur: Duration| Self::record_retry(method))
                .await
        } else {
            attempt().await
        };

        match result {
            Ok(resp) => Ok(resp),
            // Retries exhausted on a 5xx/429: hand back the last response so the
            // caller can read status/body, preserving the legacy contract.
            Err(HttpError::Status(resp)) => Ok(*resp),
            // A credential placed in the query is inside the URL reqwest keeps
            // on the error, so no error leaves this loop carrying one.
            Err(e) => Err(e.without_url()),
        }
    }

    /// Emit the retry counter (no-op without the `metrics` feature).
    #[cfg_attr(
        not(feature = "metrics"),
        allow(unused_variables, reason = "read only with the `metrics` feature")
    )]
    fn record_retry(method: &'static str) {
        #[cfg(feature = "metrics")]
        metrics::counter!("http_client_retries_total", "method" => method).increment(1);
    }

    /// Record request outcome metrics (no-op without the `metrics` feature).
    ///
    /// A response counts as a success only when its status is 2xx, so a 5xx
    /// handed back once the retries are spent is recorded as the error it is.
    fn record(
        method: &'static str,
        result: &Result<Response, HttpError>,
        start: std::time::Instant,
    ) {
        Self::record_ignoring(method, result, start, &SendOptions::default());
    }

    /// [`record`](Self::record), counting a status the caller ignores as a success.
    #[cfg_attr(
        not(feature = "metrics"),
        allow(unused_variables, reason = "read only with the `metrics` feature")
    )]
    fn record_ignoring(
        method: &'static str,
        result: &Result<Response, HttpError>,
        start: std::time::Instant,
        options: &SendOptions,
    ) {
        #[cfg(feature = "metrics")]
        {
            let status = outcome_label(result, options);
            metrics::counter!("http_client_requests_total", "method" => method, "status" => status)
                .increment(1);
            metrics::histogram!("http_client_duration_seconds", "method" => method)
                .record(start.elapsed().as_secs_f64());
        }
    }

    /// Send a GET request (idempotent: retried on transient failure).
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Transport`] on a persistent transport failure. A
    /// persistent server status (5xx) is returned as `Ok(response)`.
    pub async fn get(&self, url: &str) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        let result = self.execute("GET", true, || self.inner.get(url)).await;
        Self::record("GET", &result, start);
        result
    }

    /// Send a GET request, customising the request before dispatch.
    ///
    /// Idempotent and retried exactly like [`Self::get`]. `customise` runs once
    /// per attempt, so auth headers, query parameters and custom headers are
    /// reapplied on every retry.
    ///
    /// Use this rather than [`Self::client`] when the request needs decoration
    /// but should keep the retry/backoff and metrics behaviour.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Transport`] on a persistent transport failure. A
    /// persistent server status (5xx) is returned as `Ok(response)`.
    pub async fn get_with(
        &self,
        url: &str,
        customise: impl Fn(RequestBuilder) -> RequestBuilder,
    ) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        let result = self
            .execute("GET", true, || customise(self.inner.get(url)))
            .await;
        Self::record("GET", &result, start);
        result
    }

    /// Send a POST request with a JSON body.
    ///
    /// POST is **not** retried by default (not idempotent). Enable
    /// `retry_non_idempotent` only for dedupe-safe endpoints.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Serialize`] if `body` cannot be encoded as JSON,
    /// or [`HttpError::Transport`] on a persistent transport failure. A
    /// serialisation failure never dispatches an empty body.
    pub async fn post_json<T: serde::Serialize + ?Sized>(
        &self,
        url: &str,
        body: &T,
    ) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        // One buffer, shared by every attempt: a clone is a refcount bump.
        let body_bytes = bytes::Bytes::from(serde_json::to_vec(body)?);
        let result = self
            .execute("POST", false, || {
                self.inner
                    .post(url)
                    .header("content-type", "application/json")
                    .body(body_bytes.clone())
            })
            .await;
        Self::record("POST", &result, start);
        result
    }

    /// Send a PUT request with a JSON body (idempotent: retried).
    ///
    /// # Errors
    ///
    /// See [`Self::post_json`] -- same serialise + transport error contract.
    pub async fn put_json<T: serde::Serialize + ?Sized>(
        &self,
        url: &str,
        body: &T,
    ) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        // One buffer, shared by every attempt: a clone is a refcount bump.
        let body_bytes = bytes::Bytes::from(serde_json::to_vec(body)?);
        let result = self
            .execute("PUT", true, || {
                self.inner
                    .put(url)
                    .header("content-type", "application/json")
                    .body(body_bytes.clone())
            })
            .await;
        Self::record("PUT", &result, start);
        result
    }

    /// Send a DELETE request (idempotent: retried on transient failure).
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Transport`] on a persistent transport failure.
    pub async fn delete(&self, url: &str) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        let result = self
            .execute("DELETE", true, || self.inner.delete(url))
            .await;
        Self::record("DELETE", &result, start);
        result
    }

    /// Send a GET request with `signer` putting the credential on it
    /// (idempotent: retried on transient failure).
    ///
    /// The signer runs per attempt on the built request. Pass [`Unsigned`] for
    /// a call that needs no credential.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Sign`] if the credential cannot be acquired or
    /// placed, or [`HttpError::Transport`] on a persistent transport failure. A
    /// persistent server status (5xx) is returned as `Ok(response)`.
    pub async fn get_signed<S: RequestSigner>(
        &self,
        url: &str,
        signer: &S,
    ) -> Result<Response, HttpError> {
        let start = std::time::Instant::now();
        let result = self
            .execute_signed("GET", true, signer, || {
                self.inner.get(url).build().map_err(HttpError::from)
            })
            .await;
        Self::record("GET", &result, start);
        result
    }

    /// Send a request of any method with `signer` putting the credential on it.
    ///
    /// `body` is the raw request body, if any. `customise` decorates the builder
    /// (headers, query, a form) once per attempt, before signing. Retries follow
    /// the method: GET, HEAD, PUT, DELETE and OPTIONS are replayable, anything
    /// else needs the `retry_non_idempotent` opt-in, matching the typed methods.
    ///
    /// # Errors
    ///
    /// Returns [`HttpError::Sign`] if the credential cannot be acquired or
    /// placed, or [`HttpError::Transport`] on a persistent transport failure. A
    /// persistent server status (5xx) is returned as `Ok(response)`.
    pub async fn send_signed<S: RequestSigner>(
        &self,
        method: Method,
        url: &str,
        body: Option<Vec<u8>>,
        customise: impl Fn(RequestBuilder) -> RequestBuilder,
        signer: &S,
    ) -> Result<Response, HttpError> {
        self.send_signed_with(
            method,
            url,
            body,
            customise,
            signer,
            &SendOptions::default(),
        )
        .await
    }

    /// [`send_signed`](Self::send_signed) with per-call hooks: an observer for
    /// each attempt, a classifier that can retry or stop on a status or body the
    /// client's own table would not, and statuses the caller expects.
    ///
    /// `send_signed` is this with [`SendOptions::default`], and behaves as it
    /// always has. A classifier's `Retry` still needs a replayable method or
    /// the `retry_non_idempotent` opt-in, and the retries it asks for are
    /// bounded by `max_retries` like any other.
    ///
    /// # Errors
    ///
    /// As [`send_signed`](Self::send_signed).
    pub async fn send_signed_with<S: RequestSigner>(
        &self,
        method: Method,
        url: &str,
        body: Option<Vec<u8>>,
        customise: impl Fn(RequestBuilder) -> RequestBuilder,
        signer: &S,
        options: &SendOptions,
    ) -> Result<Response, HttpError> {
        let label = method_label(&method);
        let idempotent = is_idempotent(&method);
        let start = std::time::Instant::now();
        let body = body.map(bytes::Bytes::from);
        let result = self
            .execute_with(label, idempotent, signer, options, || {
                let mut builder = self.inner.request(method.clone(), url);
                if let Some(ref bytes) = body {
                    builder = builder.body(bytes.clone());
                }
                customise(builder).build().map_err(HttpError::from)
            })
            .await;
        Self::record_ignoring(label, &result, start, options);
        result
    }

    /// Access the underlying reqwest client for custom requests.
    ///
    /// Requests made directly through this handle bypass the retry/backoff
    /// wrapper and the `origins` check on the request -- use the typed methods
    /// for retried delivery. Its redirects still stop at `origins`.
    #[must_use]
    pub fn client(&self) -> &Client {
        &self.inner
    }

    /// Access the current config.
    #[must_use]
    pub fn config(&self) -> &HttpClientConfig {
        &self.config
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_status_set() {
        for code in [408, 429, 500, 502, 503, 504] {
            assert!(is_retryable_status(StatusCode::from_u16(code).unwrap()));
        }
        for code in [200, 201, 301, 400, 401, 404, 409, 501] {
            assert!(!is_retryable_status(StatusCode::from_u16(code).unwrap()));
        }
    }

    /// A status the caller ignores is a success in the request counter, and an
    /// unignored one is an error.
    #[cfg(feature = "metrics")]
    #[test]
    fn an_ignored_status_counts_as_a_success() {
        let answered = |status: u16| {
            let mut response = http::Response::new(bytes::Bytes::new());
            *response.status_mut() = StatusCode::from_u16(status).unwrap();
            Ok(Response::from(response))
        };
        let options = SendOptions::new().ignore_statuses([404]);
        for (status, want) in [(200, "success"), (404, "success"), (500, "error")] {
            assert_eq!(outcome_label(&answered(status), &options), want, "{status}");
        }
        assert_eq!(
            outcome_label(&answered(404), &SendOptions::default()),
            "error"
        );
    }

    #[test]
    fn serialise_error_not_retryable() {
        // Build a serde_json error and confirm it never triggers a retry.
        let err = serde_json::from_str::<i32>("not a number").unwrap_err();
        let http_err = HttpError::Serialize(err);
        assert!(!http_err.is_retryable(true));
        assert!(http_err.retry_after().is_none());
    }

    #[test]
    fn a_signing_failure_is_retried_on_the_signers_word_alone() {
        let transient = HttpError::Sign(SignError::new("idp unreachable").retryable());
        assert!(
            transient.is_retryable(false),
            "the request never left, so replaying it is not the question"
        );
        let refused = HttpError::Sign(SignError::new("invalid_client"));
        assert!(!refused.is_retryable(true));
    }

    #[test]
    fn only_replayable_methods_are_idempotent() {
        for method in [Method::GET, Method::HEAD, Method::PUT, Method::DELETE] {
            assert!(is_idempotent(&method), "{method}");
        }
        for method in [Method::POST, Method::PATCH] {
            assert!(!is_idempotent(&method), "{method}");
        }
    }

    #[test]
    fn method_labels_are_static() {
        assert_eq!(method_label(&Method::GET), "GET");
        assert_eq!(method_label(&Method::PATCH), "PATCH");
        assert_eq!(
            method_label(&Method::from_bytes(b"PROPFIND").unwrap()),
            "OTHER"
        );
    }

    /// The client's TLS comes from its `tls` section: a TLS 1.2-only server
    /// is refused on the default profile and reached with a `versions: tls12`
    /// exception, and a `server_name` is refused at build.
    #[tokio::test]
    async fn the_tls_section_and_exception_reach_the_handshake() {
        use crate::tls::test_pki::{TestCa, tls12_https_server};
        use crate::tls::{ClientTlsConfig, TlsException, TrustChoice};

        let ca = TestCa::new("http client ca");
        let dir = tempfile::tempdir().unwrap();
        let ca_file = dir.path().join("ca.pem");
        tokio::fs::write(&ca_file, ca.pem()).await.unwrap();
        let url = format!(
            "https://localhost:{}/",
            tls12_https_server(&ca).await.port()
        );
        let client = |exception| {
            HttpClient::new(HttpClientConfig {
                max_retries: 0,
                tls: ClientTlsConfig {
                    exception,
                    trust: TrustChoice::Bundle,
                    ca_paths: vec![ca_file.clone()],
                    ..ClientTlsConfig::default()
                },
                origins: vec![url.clone()],
                ..HttpClientConfig::default()
            })
            .unwrap()
        };

        let refused = client(None).get(&url).await;
        assert!(refused.is_err(), "cnsa2 reached a TLS 1.2-only server");
        let tls12 = TlsException::new("old-api", "the server has only TLS 1.2").versions(["tls12"]);
        let reached = client(Some(tls12)).get(&url).await.unwrap();
        assert_eq!(reached.status(), StatusCode::OK);

        let named = HttpClient::new(HttpClientConfig {
            tls: ClientTlsConfig {
                server_name: Some("other.example".to_string()),
                ..ClientTlsConfig::default()
            },
            ..HttpClientConfig::default()
        });
        assert!(
            matches!(&named, Err(HttpClientError::Tls(m)) if m.contains("server_name")),
            "{:?}",
            named.err()
        );
    }

    /// An empty OS root store still builds the client, and an https:// call
    /// is then refused as untrusted. `SSL_CERT_FILE` replaces the OS store.
    #[tokio::test]
    async fn an_empty_os_store_builds_and_refuses_https() {
        use crate::tls::test_pki::{TestCa, tls12_https_server};
        use crate::tls::{ClientTlsConfig, TlsException};

        let dir = tempfile::tempdir().unwrap();
        let empty = dir.path().join("empty.pem");
        std::fs::write(&empty, "").unwrap();
        let ca = TestCa::new("unknown ca");
        let url = format!(
            "https://localhost:{}/",
            tls12_https_server(&ca).await.port()
        );
        let client = temp_env::with_vars(
            [
                ("SSL_CERT_FILE", Some(empty.as_os_str())),
                ("SSL_CERT_DIR", None),
            ],
            || {
                HttpClient::new(HttpClientConfig {
                    max_retries: 0,
                    // The server below answers TLS 1.2 only.
                    tls: ClientTlsConfig {
                        exception: Some(
                            TlsException::new("old-api", "the server has only TLS 1.2")
                                .versions(["tls12"]),
                        ),
                        ..ClientTlsConfig::default()
                    },
                    origins: vec![url.clone()],
                    ..HttpClientConfig::default()
                })
            },
        )
        .expect("built with no roots");

        let refused = client.get(&url).await.expect_err("an untrusted server");
        assert!(
            format!("{refused:?}").contains("UnknownIssuer"),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn build_client_from_default_config() {
        let client = HttpClient::new(HttpClientConfig::default()).unwrap();
        assert_eq!(client.config().max_retries, 3);
        // One wait per retry, none past the ceiling.
        let waits: Vec<Duration> = client.backoff().collect();
        assert_eq!(waits.len(), 3);
        assert!(waits.iter().all(|wait| *wait <= Duration::from_secs(30)));
    }

    #[test]
    fn a_type_holding_the_client_can_derive_debug() {
        #[derive(Debug)]
        struct Holder {
            client: std::sync::Arc<HttpClient>,
        }
        let holder = Holder {
            client: std::sync::Arc::new(HttpClient::new(HttpClientConfig::default()).unwrap()),
        };
        let rendered = format!("{holder:?}");
        assert!(rendered.contains("timeout_secs: 30"), "{rendered}");
        assert_eq!(holder.client.config().timeout_secs, 30);
    }

    /// Counters by key, for reading what one call emitted.
    #[cfg(feature = "metrics")]
    #[derive(Default)]
    struct Counters(
        std::sync::Mutex<Vec<(metrics::Key, std::sync::Arc<std::sync::atomic::AtomicU64>)>>,
    );

    #[cfg(feature = "metrics")]
    impl Counters {
        fn value(&self, name: &str, status: &str) -> u64 {
            self.0
                .lock()
                .unwrap()
                .iter()
                .filter(|(key, _)| {
                    key.name() == name
                        && key
                            .labels()
                            .any(|l| l.key() == "status" && l.value() == status)
                })
                .map(|(_, cell)| cell.load(std::sync::atomic::Ordering::Relaxed))
                .sum()
        }
    }

    #[cfg(feature = "metrics")]
    impl metrics::Recorder for Counters {
        fn describe_counter(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: metrics::KeyName,
            _: Option<metrics::Unit>,
            _: metrics::SharedString,
        ) {
        }
        fn register_counter(
            &self,
            key: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Counter {
            let mut held = self.0.lock().unwrap();
            let cell = if let Some((_, cell)) = held.iter().find(|(k, _)| k == key) {
                std::sync::Arc::clone(cell)
            } else {
                let cell = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
                held.push((key.clone(), std::sync::Arc::clone(&cell)));
                cell
            };
            metrics::Counter::from_arc(cell)
        }
        fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
            metrics::Gauge::noop()
        }
        fn register_histogram(
            &self,
            _: &metrics::Key,
            _: &metrics::Metadata<'_>,
        ) -> metrics::Histogram {
            metrics::Histogram::noop()
        }
    }

    /// A listener answering each request with the status line and headers
    /// `answer` gives for its first bytes, and the count it has answered.
    fn serve(
        answer: impl Fn(&[u8]) -> String + Send + 'static,
    ) -> (
        std::net::SocketAddr,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        serve_on("127.0.0.1:0", answer)
    }

    /// [`serve`] bound to `bind`.
    fn serve_on(
        bind: &str,
        answer: impl Fn(&[u8]) -> String + Send + 'static,
    ) -> (
        std::net::SocketAddr,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        use std::io::{Read as _, Write as _};

        let listener = std::net::TcpListener::bind(bind).unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let served = std::sync::Arc::clone(&hits);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut request = [0u8; 4096];
                let read = stream.read(&mut request).unwrap_or(0);
                served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let head = answer(&request[..read]);
                let _ = stream.write_all(
                    format!("HTTP/1.1 {head}\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                        .as_bytes(),
                );
            }
        });
        (addr, hits)
    }

    /// A listener answering `GET /down` with 503 and anything else with 200.
    #[cfg(feature = "metrics")]
    fn status_server() -> (
        std::net::SocketAddr,
        std::sync::Arc<std::sync::atomic::AtomicUsize>,
    ) {
        serve(|request| {
            if request.starts_with(b"GET /down ") {
                "503 Service Unavailable".to_string()
            } else {
                "200 OK".to_string()
            }
        })
    }

    /// A body that stops after one byte ends at `read_timeout_secs`, long
    /// before `timeout_secs`.
    #[tokio::test]
    async fn read_timeout_ends_a_stalled_body() {
        use std::io::{Read as _, Write as _};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let Ok((mut stream, _)) = listener.accept() else {
                return;
            };
            let _ = stream.read(&mut [0u8; 4096]);
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 10\r\n\r\nx");
            std::thread::sleep(Duration::from_secs(20));
        });
        let client = HttpClient::new(HttpClientConfig {
            read_timeout_secs: Some(1),
            max_retries: 0,
            ..HttpClientConfig::default()
        })
        .unwrap();

        let started = std::time::Instant::now();
        let response = client.get(&format!("http://{addr}/")).await.unwrap();
        let error = response.bytes().await.unwrap_err();

        assert!(error.is_timeout(), "{error}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "{:?}",
            started.elapsed()
        );
    }

    /// A client with `origins` reaches only them: a request elsewhere fails
    /// unsent, a redirect elsewhere fails unfollowed, a same-origin redirect
    /// is followed, and an exception without `origins` fails the build.
    #[tokio::test]
    async fn origins_bound_requests_and_redirects() {
        use crate::tls::{ClientTlsConfig, TlsException};

        let (other, other_hits) = serve(|_| "200 OK".to_string());
        let (home, _) = serve(move |request| {
            if request.starts_with(b"GET /away ") {
                format!("302 Found\r\nlocation: http://{other}/")
            } else if request.starts_with(b"GET /stay ") {
                "302 Found\r\nlocation: /".to_string()
            } else {
                "200 OK".to_string()
            }
        });
        let client = HttpClient::new(HttpClientConfig {
            max_retries: 0,
            origins: vec![format!("http://{home}")],
            ..HttpClientConfig::default()
        })
        .unwrap();

        let refused = client.get(&format!("http://{other}/?token=t")).await;
        std::assert_matches!(&refused, Err(HttpError::Origin(o)) if *o == format!("http://{other}"),
            "{refused:?}");
        let hopped = client
            .get(&format!("http://{home}/away"))
            .await
            .expect_err("a redirect to another origin");
        let mut chain = Vec::new();
        let mut link: Option<&dyn std::error::Error> = Some(&hopped);
        while let Some(error) = link {
            chain.push(error.to_string());
            link = error.source();
        }
        assert!(
            chain.contains(&format!(
                "http://{other} is not one of the client's origins"
            )),
            "{chain:?}"
        );
        assert_eq!(
            other_hits.load(std::sync::atomic::Ordering::SeqCst),
            0,
            "nothing reached the other origin"
        );
        let stayed = client.get(&format!("http://{home}/stay")).await.unwrap();
        assert_eq!(stayed.status(), StatusCode::OK);

        let exception = TlsException::new("old-api", "TLS 1.2 only").versions(["tls12"]);
        let config = |origins: Vec<String>| HttpClientConfig {
            tls: ClientTlsConfig {
                exception: Some(exception.clone()),
                ..ClientTlsConfig::default()
            },
            origins,
            ..HttpClientConfig::default()
        };
        for (origins, names) in [
            (vec![], "tls.exception `old-api` needs `origins`"),
            (
                vec!["api.example.com".to_string()],
                "origins: `api.example.com` is not an http or https URL",
            ),
        ] {
            let built = HttpClient::new(config(origins));
            assert!(
                matches!(&built, Err(HttpClientError::Tls(m)) if m.contains(names)),
                "{:?}",
                built.err()
            );
        }
    }

    /// The proxy environment variables, all unset but `set`. Windows names are
    /// case-insensitive, so there only the upper-case spelling is written.
    fn proxy_env<'a>(set: &[(&str, &'a str)]) -> Vec<(&'static str, Option<&'a str>)> {
        let mut names = vec![
            "HTTP_PROXY",
            "HTTPS_PROXY",
            "ALL_PROXY",
            "NO_PROXY",
            "REQUEST_METHOD",
        ];
        if !cfg!(windows) {
            names.extend(["http_proxy", "https_proxy", "all_proxy", "no_proxy"]);
        }
        names
            .into_iter()
            .map(|name| {
                let value = set.iter().find(|(n, _)| *n == name).map(|(_, v)| *v);
                (name, value)
            })
            .collect()
    }

    /// A loopback target is dialled directly whatever the machine's proxy says,
    /// and any other target goes through that proxy unless `NO_PROXY` names it.
    #[tokio::test]
    async fn loopback_is_reached_directly_and_other_hosts_through_the_proxy() {
        use std::sync::atomic::Ordering::SeqCst;

        // TEST-NET-1: no route reaches it, so only a proxy can answer for it.
        const FAR: &str = "192.0.2.1";

        let (server, server_hits) = serve(|_| "204 No Content".to_string());
        let v6 = std::net::TcpListener::bind("[::1]:0")
            .is_ok()
            .then(|| serve_on("[::1]:0", |_| "204 No Content".to_string()));
        // Answers 202 to the absolute-URI request a forward proxy is sent, 400 to anything else.
        let (proxy, proxy_hits) = serve(|request| {
            if request.starts_with(format!("GET http://{FAR}/ ").as_bytes()) {
                "202 Accepted".to_string()
            } else {
                "400 Bad Request".to_string()
            }
        });
        let dead = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();

        // (name, url, proxy, NO_PROXY, wanted status, server hits, proxy hits)
        let mut rows = vec![
            (
                "127.0.0.1, dead proxy",
                format!("http://127.0.0.1:{}/", server.port()),
                dead,
                None,
                Some(204),
                1,
                0,
            ),
            (
                "127.0.0.1, live proxy",
                format!("http://127.0.0.1:{}/", server.port()),
                proxy,
                None,
                Some(204),
                1,
                0,
            ),
            (
                "localhost, dead proxy",
                format!("http://localhost:{}/", server.port()),
                dead,
                None,
                Some(204),
                1,
                0,
            ),
            (
                "far host, live proxy",
                format!("http://{FAR}/"),
                proxy,
                None,
                Some(202),
                0,
                1,
            ),
            (
                "far host, dead proxy",
                format!("http://{FAR}/"),
                dead,
                None,
                None,
                0,
                0,
            ),
            (
                "far host, NO_PROXY",
                format!("http://{FAR}/"),
                proxy,
                Some("192.0.2.0/24"),
                None,
                0,
                0,
            ),
        ];
        // A host without IPv6 loopback has no row for it.
        if let Some((addr, _)) = &v6 {
            rows.push((
                "[::1], dead proxy",
                format!("http://[::1]:{}/", addr.port()),
                dead,
                None,
                Some(204),
                0,
                0,
            ));
        }

        for (name, url, via, no_proxy, status, server_wanted, proxy_wanted) in rows {
            let via = format!("http://{via}");
            let mut set = vec![("HTTP_PROXY", via.as_str())];
            if let Some(no_proxy) = no_proxy {
                set.push(("NO_PROXY", no_proxy));
            }
            let client = temp_env::with_vars(proxy_env(&set), || {
                HttpClient::new(HttpClientConfig {
                    max_retries: 0,
                    connect_timeout_secs: 2,
                    ..HttpClientConfig::default()
                })
            })
            .unwrap();

            let before = (server_hits.load(SeqCst), proxy_hits.load(SeqCst));
            let answer = client.get(&url).await;
            assert_eq!(
                answer.as_ref().ok().map(|r| r.status().as_u16()),
                status,
                "{name}: {answer:?}"
            );
            let after = (server_hits.load(SeqCst), proxy_hits.load(SeqCst));
            assert_eq!(
                (after.0 - before.0, after.1 - before.1),
                (server_wanted, proxy_wanted),
                "{name}: hits on the server and the proxy"
            );
        }
        if let Some((_, v6_hits)) = &v6 {
            assert_eq!(v6_hits.load(SeqCst), 1, "[::1] reached the v6 server");
        }
    }

    #[cfg(feature = "metrics")]
    #[test]
    fn a_5xx_left_after_the_retries_counts_as_an_error() {
        let (addr, hits) = status_server();
        let client = HttpClient::new(HttpClientConfig {
            max_retries: 2,
            min_retry_interval_ms: 1,
            max_retry_interval_ms: 5,
            ..HttpClientConfig::default()
        })
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let capture = Counters::default();

        let down = metrics::with_local_recorder(&capture, || {
            runtime.block_on(client.get(&format!("http://{addr}/down")))
        });
        assert_eq!(down.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            hits.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "the first attempt and both retries"
        );
        assert_eq!(capture.value("http_client_requests_total", "error"), 1);
        assert_eq!(capture.value("http_client_requests_total", "success"), 0);

        let up = metrics::with_local_recorder(&capture, || {
            runtime.block_on(client.get(&format!("http://{addr}/up")))
        });
        assert_eq!(up.unwrap().status(), StatusCode::OK);
        assert_eq!(capture.value("http_client_requests_total", "success"), 1);
        assert_eq!(capture.value("http_client_requests_total", "error"), 1);
    }
}
