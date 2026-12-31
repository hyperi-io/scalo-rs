// Project:   scalo
// File:      crates/scalo/src/sub/http_client/options.rs
// Purpose:   Per-call hooks on the HttpClient retry loop
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Per-call hooks for [`HttpClient::send_signed_with`](super::HttpClient::send_signed_with).
//!
//! [`SendOptions`] carries three, each off by default:
//!
//! - an observer, called after every attempt that was sent, with its status or
//!   transport error, its headers and how long it took, so an app records its
//!   own per-call series and reads rate-limit headers
//! - a classifier, called with the status, headers and the start of the body of
//!   every non-2xx answer, which can retry a status the table does not (a 200
//!   or 400 whose body says "throttled") or stop on one it does
//! - statuses the caller expects, returned at once and never retried
//!
//! Two things stay with the caller: pacing, because a rate limiter awaited
//! before the call covers every attempt of it, and a metric for a response
//! header, because the observer sees the headers and the app names its own
//! series and labels.

use std::sync::Arc;
use std::time::Duration;

use reqwest::StatusCode;
use reqwest::header::HeaderMap;

/// Default bytes of a non-2xx body the classifier is given.
pub const DEFAULT_CLASSIFIER_BODY_BYTES: usize = 16 * 1024;

/// One attempt that was sent. An attempt that failed before it left (the
/// request would not build, its origin is refused, or the signer failed) is
/// not observed.
#[non_exhaustive]
#[derive(Debug, Clone, Copy)]
pub struct Attempt<'a> {
    /// The attempt's number, from 1.
    pub number: u32,
    /// From sending the request to its headers arriving, or to the failure.
    pub elapsed: Duration,
    /// What came back.
    pub outcome: AttemptOutcome<'a>,
}

/// What an [`Attempt`] got.
#[non_exhaustive]
#[derive(Debug, Clone, Copy)]
pub enum AttemptOutcome<'a> {
    /// A response, of any status.
    Response {
        /// The status.
        status: StatusCode,
        /// The response headers.
        headers: &'a HeaderMap,
    },
    /// A transport failure: connect, timeout, TLS or a dropped connection.
    Failed(&'a reqwest::Error),
}

/// A non-2xx answer the classifier is asked about.
#[non_exhaustive]
#[derive(Debug, Clone, Copy)]
pub struct Rejected<'a> {
    /// The status.
    pub status: StatusCode,
    /// The response headers.
    pub headers: &'a HeaderMap,
    /// The start of the body, at most `body_limit` bytes.
    pub body: &'a [u8],
}

/// What the classifier decides for a [`Rejected`] answer.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    /// Follow the client's own table: 408, 429, 500, 502, 503 and 504 retry.
    Default,
    /// Retry it, with the backoff and `Retry-After` the client applies to any
    /// retry. A request the method does not allow to be replayed still isn't.
    Retry,
    /// Return the response now, whatever its status.
    Stop,
}

type Observer = Arc<dyn Fn(&Attempt<'_>) + Send + Sync>;
type Classifier = Arc<dyn Fn(&Rejected<'_>) -> RetryDecision + Send + Sync>;

/// Per-call hooks for `send_signed_with`. The default has none, and sends as
/// `send_signed` does.
#[non_exhaustive]
#[derive(Clone)]
pub struct SendOptions {
    pub(super) observer: Option<Observer>,
    pub(super) classifier: Option<Classifier>,
    pub(super) ignore_statuses: Vec<u16>,
    pub(super) body_limit: usize,
}

impl Default for SendOptions {
    fn default() -> Self {
        Self {
            observer: None,
            classifier: None,
            ignore_statuses: Vec::new(),
            body_limit: DEFAULT_CLASSIFIER_BODY_BYTES,
        }
    }
}

impl SendOptions {
    /// Options with no hook.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Call `observer` after every attempt that was sent.
    #[must_use]
    pub fn observe(mut self, observer: impl Fn(&Attempt<'_>) + Send + Sync + 'static) -> Self {
        self.observer = Some(Arc::new(observer));
        self
    }

    /// Ask `classifier` about every non-2xx answer that is not an ignored
    /// status. It runs after the body's first
    /// [`body_limit`](Self::body_limit) bytes are read, and a response it lets
    /// through is handed back with that much body, so with a classifier set an
    /// error response's body is cut to the limit and its `url()` is not kept.
    #[must_use]
    pub fn classify(
        mut self,
        classifier: impl Fn(&Rejected<'_>) -> RetryDecision + Send + Sync + 'static,
    ) -> Self {
        self.classifier = Some(Arc::new(classifier));
        self
    }

    /// Statuses the caller expects. A response with one is returned at once,
    /// never retried and never given to the classifier, and counts as a
    /// success in `http_client_requests_total`.
    #[must_use]
    pub fn ignore_statuses(mut self, statuses: impl IntoIterator<Item = u16>) -> Self {
        self.ignore_statuses.extend(statuses);
        self
    }

    /// How much of a non-2xx body the classifier is given. Default
    /// [`DEFAULT_CLASSIFIER_BODY_BYTES`].
    #[must_use]
    pub fn body_limit(mut self, bytes: usize) -> Self {
        self.body_limit = bytes;
        self
    }

    pub(super) fn ignores(&self, status: StatusCode) -> bool {
        self.ignore_statuses.contains(&status.as_u16())
    }

    pub(super) fn observed(
        &self,
        number: u32,
        elapsed: Duration,
        sent: &Result<reqwest::Response, reqwest::Error>,
    ) {
        let Some(observer) = &self.observer else {
            return;
        };
        let outcome = match sent {
            Ok(response) => AttemptOutcome::Response {
                status: response.status(),
                headers: response.headers(),
            },
            Err(error) => AttemptOutcome::Failed(error),
        };
        observer(&Attempt {
            number,
            elapsed,
            outcome,
        });
    }
}

impl std::fmt::Debug for SendOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SendOptions")
            .field("observer", &self.observer.is_some())
            .field("classifier", &self.classifier.is_some())
            .field("ignore_statuses", &self.ignore_statuses)
            .field("body_limit", &self.body_limit)
            .finish()
    }
}

/// `response` with its body read to at most `limit` bytes, and the bytes read.
///
/// A body that fails mid-read is what arrived. The rebuilt response keeps the
/// status, version and headers.
pub(super) async fn buffered(
    mut response: reqwest::Response,
    limit: usize,
) -> (reqwest::Response, bytes::Bytes) {
    let (status, version, headers) = (
        response.status(),
        response.version(),
        response.headers().clone(),
    );
    let mut body = bytes::BytesMut::new();
    while body.len() < limit {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let room = limit - body.len();
                body.extend_from_slice(chunk.get(..room.min(chunk.len())).unwrap_or_default());
            }
            Ok(None) | Err(_) => break,
        }
    }
    let body = body.freeze();
    let mut rebuilt = http::Response::new(body.clone());
    *rebuilt.status_mut() = status;
    *rebuilt.version_mut() = version;
    *rebuilt.headers_mut() = headers;
    (reqwest::Response::from(rebuilt), body)
}

impl SendOptions {
    /// What the classifier says about `response`, which it is handed back with
    /// its body cut to the limit. Without a classifier, `Default`, and the
    /// response as it came.
    pub(super) async fn classified(
        &self,
        response: reqwest::Response,
    ) -> (reqwest::Response, RetryDecision) {
        let Some(classifier) = &self.classifier else {
            return (response, RetryDecision::Default);
        };
        let (response, body) = buffered(response, self.body_limit).await;
        let decision = classifier(&Rejected {
            status: response.status(),
            headers: response.headers(),
            body: &body,
        });
        (response, decision)
    }
}
