// Project:   scalo
// File:      crates/scalo/src/sub/transport/http/send.rs
// Purpose:   HTTP send side: endpoints, credentials, body framing, failover, status mapping
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The HTTP send side.
//!
//! A block becomes one request body per run of records with the same
//! destination, framed by the configured [`Framing`] and gzipped when asked.
//! Each body goes to the endpoints in order until one of them takes it or
//! refuses it for good. The guide is `docs/transport/http.md`.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use reqwest::StatusCode;
use reqwest::header::{
    AUTHORIZATION, CONTENT_ENCODING, CONTENT_TYPE, HeaderMap, HeaderName, HeaderValue, RETRY_AFTER,
};
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::{HTTP_ACCEPTS, HttpTransport, HttpTransportConfig};
use crate::compression::CompressorPool;
use crate::framing::Framing;
use crate::sensitive::SensitiveString;
use crate::transport::core::Meter;
use crate::transport::credential_files::{
    Check, Files, HeaderFile, HeaderReader, Watched, read_headers, refuse_twice,
};
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::link::{LinkFault, Unstored};
use crate::transport::proxy::{self, ProxyDialer, ProxyRefused, Refusals, Scheme};
use crate::transport::stored_count::{CountHeaders, check_count};
use crate::transport::types::SendResult;

/// Longest same-origin redirect chain `follow_redirects` follows.
const MAX_REDIRECTS: usize = 5;

/// Credentials sent with every request to an endpoint.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HttpAuth {
    /// No credentials, or the ones in the endpoint URL.
    #[default]
    None,
    /// HTTP basic auth.
    Basic {
        /// The user name. It can't hold a colon.
        username: String,
        /// The password.
        password: SensitiveString,
    },
    /// `Authorization: Bearer <token>`.
    Bearer {
        /// The token.
        token: SensitiveString,
    },
    /// A key in a header the destination names, such as `X-Api-Key`.
    ApiKey {
        /// The header name.
        header: String,
        /// The key, sent as the whole header value.
        key: SensitiveString,
    },
}

impl HttpAuth {
    /// The kind, for logs.
    #[must_use]
    pub fn kind(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Basic { .. } => "basic",
            Self::Bearer { .. } => "bearer",
            Self::ApiKey { .. } => "api_key",
        }
    }

    /// The header this puts on a request, marked sensitive.
    fn header(&self) -> TransportResult<Option<(HeaderName, HeaderValue)>> {
        let refused =
            |what: &str| TransportError::Config(format!("HTTP auth {}: {what}", self.kind()));
        let sensitive = |text: &str| {
            let mut value = HeaderValue::from_str(text)
                .map_err(|_| refused("the credential is not a valid header value"))?;
            value.set_sensitive(true);
            Ok::<_, TransportError>(value)
        };
        Ok(match self {
            Self::None => None,
            Self::Basic { username, password } => Some((
                AUTHORIZATION,
                crate::http_client::signer::basic_auth_value(username, Some(password.expose()))
                    .map_err(|e| refused(&e.to_string()))?,
            )),
            Self::Bearer { token } if token.is_empty() => {
                return Err(refused("the token is empty"));
            }
            Self::Bearer { token } => Some((
                AUTHORIZATION,
                sensitive(&format!("Bearer {}", token.expose()))?,
            )),
            Self::ApiKey { key, .. } if key.is_empty() => return Err(refused("the key is empty")),
            Self::ApiKey { header, key } => Some((header_name(header)?, sensitive(key.expose())?)),
        })
    }
}

/// An endpoint tried after `endpoint`, in list order.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpEndpoint {
    /// Base URL, as `endpoint` is.
    pub url: String,
    /// Credentials for this endpoint. Unset uses the transport's `auth`.
    #[serde(default)]
    pub auth: Option<HttpAuth>,
}

impl fmt::Debug for HttpEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpEndpoint")
            .field("url", &shown_text(&self.url))
            .field("auth", &self.auth)
            .finish()
    }
}

/// `url` as it may be logged, without a user name, password or query.
fn shown(url: &reqwest::Url) -> reqwest::Url {
    let mut url = url.clone();
    // Only a URL that cannot have userinfo refuses these, and it has none to remove.
    let _ = url.set_username("");
    let _ = url.set_password(None);
    url.set_query(None);
    url
}

/// [`shown`] for text that may not parse, which is then not shown at all.
pub(super) fn shown_text(url: &str) -> String {
    reqwest::Url::parse(url).map_or_else(|_| "<not a URL>".to_string(), |u| shown(&u).to_string())
}

/// `url` with `destination` below its path, split at each `/`.
///
/// A record's key is the destination, and a sender may have chosen it. So its
/// segments are escaped, and `.` and `..` left out, which keeps every request
/// under the configured URL with the credential that belongs there.
pub(super) fn join(url: &reqwest::Url, destination: &str) -> reqwest::Url {
    let mut url = url.clone();
    // A URL parser drops these, so `.` tab `.` would read as `..`.
    let destination = destination.replace(['\t', '\n', '\r'], "");
    let destination = destination.trim_start_matches('/');
    if !destination.is_empty() {
        let base = url.path().trim_end_matches('/').to_owned();
        url.set_path(&base);
        if let Ok(mut path) = url.path_segments_mut() {
            path.pop_if_empty().extend(destination.split('/'));
        }
    }
    url
}

fn header_name(name: &str) -> TransportResult<HeaderName> {
    HeaderName::from_bytes(name.as_bytes())
        .map_err(|_| TransportError::Config(format!("HTTP header name {name:?} is not valid")))
}

/// The custom headers, every value marked sensitive.
fn header_map(headers: &BTreeMap<String, SensitiveString>) -> TransportResult<HeaderMap> {
    let mut map = HeaderMap::new();
    for (configured, value) in headers {
        let mut value = HeaderValue::from_str(value.expose()).map_err(|_| {
            TransportError::Config(format!("HTTP header {configured}: the value is not valid"))
        })?;
        value.set_sensitive(true);
        map.try_insert(header_name(configured)?, value)
            .map_err(|e| TransportError::Config(format!("HTTP headers: {e}")))?;
    }
    Ok(map)
}

/// The headers of `files`, as `read` finds them now.
fn file_headers(
    files: &BTreeMap<String, HeaderFile>,
    read: &HeaderReader,
) -> TransportResult<HeaderMap> {
    header_map(&read_headers("HTTP", files, &**read)?.into_iter().collect())
}

/// Headers the sender puts on a request, which one from a file would double.
const SENDER_HEADERS: [&str; 8] = [
    "connection",
    "content-encoding",
    "content-length",
    "content-type",
    "host",
    "traceparent",
    "transfer-encoding",
    "user-agent",
];

/// `stored_count` compiled, once no header it or `header_files` names is set
/// another way.
fn check_headers(
    config: &HttpTransportConfig,
    targets: &[Target],
) -> TransportResult<Option<CountHeaders>> {
    let credentials: Vec<&str> = targets
        .iter()
        .filter_map(|target| match &target.auth {
            Some((name, _)) => Some(name.as_str()),
            // `user:password@` in the URL.
            None if has_userinfo(&target.url) => Some(AUTHORIZATION.as_str()),
            None => None,
        })
        .collect();
    if !config.header_files.is_empty() {
        let names = config.headers.keys().chain(config.header_files.keys());
        refuse_twice("HTTP", names.map(String::as_str))?;
        let mut files = config.header_files.keys();
        if let Some(name) = files.find(|name| {
            let mut credentials = credentials.iter();
            credentials.any(|credential| credential.eq_ignore_ascii_case(name))
        }) {
            return Err(TransportError::Config(format!(
                "HTTP: header {name:?} is set by header_files and by the endpoint's credential"
            )));
        }
        let mut files = config.header_files.keys();
        if let Some(name) =
            files.find(|name| SENDER_HEADERS.contains(&name.to_ascii_lowercase().as_str()))
        {
            return Err(TransportError::Config(format!(
                "HTTP: header {name:?} is set by header_files and by the sender itself"
            )));
        }
    }
    let names = config.headers.keys().chain(config.header_files.keys());
    check_count(
        "HTTP",
        config.stored_count.as_ref(),
        names.map(String::as_str).chain(credentials),
        &config.filters_out,
    )?;
    let count = config.stored_count.as_ref();
    count.map(|count| count.compile("HTTP")).transpose()
}

/// No redirect, or same-origin ones that send the body again. A credential
/// never follows a request to a host the configuration did not name, and a
/// 301, 302 or 303 would turn the POST into an empty GET.
fn redirect_policy(follow: bool) -> reqwest::redirect::Policy {
    if !follow {
        return reqwest::redirect::Policy::none();
    }
    reqwest::redirect::Policy::custom(|attempt| {
        let same_origin = attempt
            .previous()
            .first()
            .is_some_and(|first| first.origin() == attempt.url().origin());
        let sends_body = matches!(
            attempt.status(),
            reqwest::StatusCode::TEMPORARY_REDIRECT | reqwest::StatusCode::PERMANENT_REDIRECT
        );
        if same_origin && sends_body && attempt.previous().len() <= MAX_REDIRECTS {
            attempt.follow()
        } else {
            attempt.stop()
        }
    })
}

/// An error and its causes, without the request URL reqwest keeps on it.
fn describe(error: reqwest::Error) -> String {
    let error = error.without_url();
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(&error);
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// What a response status says about the body that drew it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// Stored.
    Delivered,
    /// The endpoint is busy or failing.
    Retry,
    /// The endpoint answered, and that doesn't say the body is stored: a success
    /// `success_status` doesn't list, or an answer without the count that is
    /// asked for.
    Unstored(LinkFault),
    /// The endpoint or its credentials are wrong, which says nothing about the body.
    Hold,
    /// The body can never be accepted.
    Reject,
}

/// Classify `status`. An empty `success` list takes any 2xx as stored.
pub(super) fn classify(status: StatusCode, success: &[StatusCode]) -> Answer {
    let stored = if success.is_empty() {
        status.is_success()
    } else {
        success.contains(&status)
    };
    if stored {
        return Answer::Delivered;
    }
    match status.as_u16() {
        400 | 413 | 422 => Answer::Reject,
        408 | 429 | 500..=599 => Answer::Retry,
        300..=499 => Answer::Hold,
        200..=299 => Answer::Unstored(LinkFault::StatusNotStored(status.as_u16())),
        // 1xx.
        _ => Answer::Retry,
    }
}

/// The `Retry-After` wait, capped at `max`. A zero `max` ignores the header.
pub(super) fn retry_after(headers: &HeaderMap, max: Duration) -> Option<Duration> {
    if max.is_zero() {
        return None;
    }
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?;
    crate::backoff::parse_retry_after(value).map(|wait| wait.min(max))
}

/// One endpoint, its URL checked and its credential built.
struct Target {
    url: reqwest::Url,
    shown: reqwest::Url,
    auth: Option<(HeaderName, HeaderValue)>,
    scheme: Scheme,
    host: String,
    port: u16,
    /// Whether the proxy refused the last tunnel to it, until it answers.
    is_refused: AtomicBool,
}

impl Target {
    fn new(url: &str, auth: &HttpAuth) -> TransportResult<Self> {
        let parsed = reqwest::Url::parse(url)
            .map_err(|e| TransportError::Config(format!("HTTP endpoint is not a URL: {e}")))?;
        let shown = shown(&parsed);
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(TransportError::Config(format!(
                "HTTP endpoint {shown}: the scheme must be http or https"
            )));
        }
        if has_userinfo(&parsed) && *auth != HttpAuth::None {
            return Err(TransportError::Config(format!(
                "HTTP endpoint {shown} has credentials in its URL and auth {} as well: use one",
                auth.kind()
            )));
        }
        let scheme = if parsed.scheme() == "https" {
            Scheme::Tls
        } else {
            Scheme::Plain
        };
        Ok(Self {
            shown,
            auth: auth.header()?,
            scheme,
            host: parsed.host_str().unwrap_or_default().to_string(),
            port: parsed.port_or_known_default().unwrap_or(80),
            is_refused: AtomicBool::new(false),
            url: parsed,
        })
    }
}

fn has_userinfo(url: &reqwest::Url) -> bool {
    !url.username().is_empty() || url.password().is_some()
}

/// The send half of an HTTP transport.
pub(super) struct Sender {
    client: reqwest::Client,
    dialer: ProxyDialer,
    /// Whether the proxy is refusing CONNECT, shared with the transport's readiness.
    refusals: Refusals,
    /// Whether an endpoint answers with a success that isn't counted as stored.
    unstored: Unstored,
    /// Bodies stored so far. Held while a fault is noted or cleared, so one from
    /// before a stored body can't outlast it.
    stored: Mutex<u64>,
    targets: Vec<Target>,
    framing: Arc<dyn Framing>,
    /// One body codec context per send compressing at once, kept between
    /// bodies. `None` sends as framed.
    compressors: Option<std::sync::Arc<CompressorPool>>,
    /// Bodies compressing at once. One given up on keeps its place until it
    /// ends, so sends that come back can't pile up behind it.
    pub(super) compressing: Arc<tokio::sync::Semaphore>,
    /// The `Content-Encoding` a compressed body goes with.
    encoding: Option<&'static str>,
    success: Vec<StatusCode>,
    count: Option<CountHeaders>,
    /// The headers of `header_files`, as last read.
    file_headers: Arc<arc_swap::ArcSwap<HeaderMap>>,
    header_files: Arc<BTreeMap<String, HeaderFile>>,
    read_header: HeaderReader,
    files: Files,
    max_retry_after: Duration,
    send_timeout: Duration,
    /// The profile settings `builder` carries, which name a handshake failure.
    settings: crate::tls::ProfileSettings,
}

impl Sender {
    /// Finish `builder`, which carries TLS on `settings` and timeouts, for
    /// posting to `endpoint` and then `config.failover`.
    pub(super) fn new(
        config: &HttpTransportConfig,
        endpoint: &str,
        builder: reqwest::ClientBuilder,
        settings: crate::tls::ProfileSettings,
        read_header: HeaderReader,
    ) -> TransportResult<Self> {
        let targets = std::iter::once((endpoint, None))
            .chain(
                config
                    .failover
                    .iter()
                    .map(|e| (e.url.as_str(), e.auth.as_ref())),
            )
            .map(|(url, auth)| Target::new(url, auth.unwrap_or(&config.auth)))
            .collect::<TransportResult<Vec<Target>>>()?;
        if config.framing.framing_type == super::JSON_FRAMING {
            return Err(TransportError::Config(format!(
                "HTTP body framing: `{}` is receive-only: send with json_array or ndjson",
                super::JSON_FRAMING
            )));
        }
        let framing = config
            .framing
            .build()
            .map_err(|e| TransportError::Config(format!("HTTP body framing: {e}")))?;
        let compression = HTTP_ACCEPTS
            .check(config.compression)
            .map_err(|e| TransportError::Config(e.to_string()))?;
        let compressors = if compression.is_none() {
            None
        } else {
            let pool = CompressorPool::new(compression)
                .map_err(|e| TransportError::Config(e.to_string()))?;
            Some(std::sync::Arc::new(pool))
        };
        let success = config
            .success_status
            .iter()
            .map(|code| {
                StatusCode::from_u16(*code).map_err(|_| {
                    TransportError::Config(format!("HTTP success_status {code} is not a status"))
                })
            })
            .collect::<TransportResult<Vec<StatusCode>>>()?;

        let count = check_headers(config, &targets)?;
        let files = Files::new(
            "http",
            config
                .header_files
                .values()
                .map(|file| Watched::with(file.path.clone(), Arc::clone(&read_header)))
                .collect(),
            Duration::from_secs(config.reload_interval_secs),
        );
        let file_headers = file_headers(&config.header_files, &read_header)?;
        let files = files.built();

        let builder = builder
            .redirect(redirect_policy(config.follow_redirects))
            .default_headers(header_map(&config.headers)?);
        let builder = match &config.user_agent {
            Some(agent) => builder.user_agent(agent),
            None => builder,
        };
        let dialer = config.proxy.dialer()?;
        let client = proxy::reqwest_proxy(builder, &config.proxy, &dialer)
            .build()
            .map_err(|e| TransportError::Config(format!("HTTP client: {}", describe(e))))?;

        tracing::info!(
            endpoints = ?targets.iter().map(|t| t.shown.as_str()).collect::<Vec<&str>>(),
            auth_kind = config.auth.kind(),
            headers = ?config.headers.keys().chain(config.header_files.keys()).collect::<Vec<&String>>(),
            framing = %config.framing.framing_type,
            compression = %compression,
            proxy = config.proxy.kind(),
            follow_redirects = config.follow_redirects,
            success_status = ?config.success_status,
            stored_count = count.is_some(),
            "HTTP sender ready"
        );
        Ok(Self {
            client,
            dialer,
            refusals: Refusals::default(),
            unstored: Unstored::default(),
            stored: Mutex::new(0),
            targets,
            framing,
            compressors,
            compressing: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism().map_or(1, usize::from),
            )),
            encoding: (!compression.is_none()).then_some(compression.codec.name()),
            success,
            count,
            file_headers: Arc::new(arc_swap::ArcSwap::from_pointee(file_headers)),
            header_files: Arc::new(config.header_files.clone()),
            read_header,
            files,
            max_retry_after: Duration::from_millis(config.max_retry_after_ms),
            send_timeout: Duration::from_millis(config.send_timeout_ms),
            settings,
        })
    }

    /// Whether only a counted answer ends a record.
    pub(super) const fn counts(&self) -> bool {
        self.count.is_some()
    }

    /// Whether the proxy is refusing CONNECT, for the transport's readiness.
    pub(super) fn refusals(&self) -> Refusals {
        self.refusals.clone()
    }

    pub(super) fn link_fault(&self) -> Option<LinkFault> {
        if self.refusals.is_refused() {
            Some(LinkFault::ProxyRefused)
        } else {
            self.unstored.fault()
        }
    }

    /// Send `(destination, payload)` pairs, one body per run of the same
    /// destination, or more where the framing holds fewer records. Without a
    /// `deadline`, each body has `send_timeout_ms` of its own.
    pub(super) async fn send(
        &self,
        records: &[(&str, &[u8])],
        deadline: Option<Instant>,
    ) -> SendResult {
        let by = || deadline.unwrap_or_else(|| Instant::now() + self.send_timeout);
        // The first body's time has the look at the files in it.
        let first = by();
        let left = first.saturating_duration_since(Instant::now());
        self.refresh(Check::Due, left / 2).await;
        let mut first = Some(first);
        for run in records.chunk_by(|a, b| a.0 == b.0) {
            let destination = run[0].0;
            let payloads: Vec<&[u8]> = run
                .iter()
                .map(|(_, payload)| {
                    tracing::trace!(destination, bytes = payload.len(), "HTTP record framed");
                    *payload
                })
                .collect();
            let mut at = 0;
            while at < payloads.len() {
                let mut body = Vec::new();
                let taken = self.framing.encode(&payloads[at..], &mut body);
                if taken == 0 {
                    return SendResult::Fatal(TransportError::Internal(
                        "HTTP body framing took none of the records".into(),
                    ));
                }
                let by = first.take().unwrap_or_else(by);
                let result = self.post(destination, body, taken, by).await;
                if !result.is_ok() {
                    return result;
                }
                at += taken;
            }
        }
        SendResult::Ok
    }

    /// Read `header_files` again when `check` says, waiting no longer than
    /// `wait`. `true` when one changed.
    async fn refresh(&self, check: Check, wait: Duration) -> bool {
        if self.header_files.is_empty() {
            return false;
        }
        let (files, headers) = (
            Arc::clone(&self.header_files),
            Arc::clone(&self.file_headers),
        );
        let read = Arc::clone(&self.read_header);
        let rebuild = move || {
            let fresh = file_headers(&files, &read).map_err(|e| e.to_string())?;
            headers.store(Arc::new(fresh));
            Ok(())
        };
        self.files.check(check, wait, rebuild).await
    }

    /// After a `status` that turns a credential down: whether the next send goes
    /// with other headers than `sent`, which another send may have put in already,
    /// and whether a slow mount may still be giving them.
    async fn look_again(
        &self,
        status: StatusCode,
        sent: &Arc<HeaderMap>,
        wait: Duration,
    ) -> (bool, bool) {
        if !matches!(status.as_u16(), 401 | 403) {
            return (false, false);
        }
        let has_changed = self.refresh(Check::Now, wait).await;
        // One that ends after this question has its headers in by the next.
        let is_checking = self.files.is_checking();
        let is_other = !Arc::ptr_eq(sent, &self.file_headers.load());
        (has_changed || is_other, is_checking)
    }

    /// What `status` and the headers with it say about a body of `records`.
    fn answer(&self, status: StatusCode, headers: &HeaderMap, records: usize) -> Answer {
        match (classify(status, &self.success), &self.count) {
            // A refusal of the body's size, which halving answers.
            (_, Some(_)) if status == StatusCode::PAYLOAD_TOO_LARGE => Answer::Reject,
            // Accepted isn't stored, unless the config lists it.
            (Answer::Delivered, Some(_))
                if status == StatusCode::ACCEPTED && self.success.is_empty() =>
            {
                Answer::Unstored(LinkFault::StatusNotStored(status.as_u16()))
            }
            (Answer::Delivered, Some(count)) if !count.confirms(headers, records) => {
                Answer::Unstored(LinkFault::Unconfirmed)
            }
            (Answer::Reject, Some(_)) => Answer::Unstored(LinkFault::Refused),
            (answer, _) => answer,
        }
    }

    /// The body as sent, compressed on the blocking pool when `compression`
    /// names a codec, so a large body doesn't hold a runtime worker.
    async fn body(&self, framed: Vec<u8>) -> Result<bytes::Bytes, SendResult> {
        let Some(pool) = self.compressors.clone() else {
            return Ok(bytes::Bytes::from(framed));
        };
        let len = framed.len();
        let codec = pool.compression().codec;
        // Never closed, so there is always a place.
        let place = Arc::clone(&self.compressing).acquire_owned().await;
        let packed = tokio::task::spawn_blocking(move || {
            let _place = place;
            let mut body = Vec::new();
            pool.compress_into(&framed, &mut body).map(|()| body)
        })
        .await
        .unwrap_or_else(|e| Err(std::io::Error::other(e)));
        packed.map(bytes::Bytes::from).map_err(|e| {
            let detail = format!("HTTP {codec} of a {len}-byte body: {e}");
            uncompressed(&e, detail)
        })
    }

    /// Post one body to each endpoint in turn until one stores or rejects it.
    /// Each endpoint gets an equal share of the time left.
    async fn post(
        &self,
        destination: &str,
        framed: Vec<u8>,
        records: usize,
        deadline: Instant,
    ) -> SendResult {
        let framed_len = framed.len();
        let body = match tokio::time::timeout_at(deadline, self.body(framed)).await {
            Ok(Ok(body)) => body,
            Ok(Err(failed)) => return failed,
            // This body wasn't sent, so it goes again.
            Err(_) => {
                tracing::warn!(
                    bytes = framed_len,
                    "HTTP: a body wasn't compressed by the send deadline"
                );
                HttpTransport::count_backpressured();
                return SendResult::Backpressured;
            }
        };

        let mut retry = false;
        let mut wait: Option<Duration> = None;
        let mut faults = Faults {
            sender: self,
            since: *self.stored.lock(),
            tunnel: None,
            unstored: None,
        };
        let mut reasons = Vec::new();
        let total = self.targets.len();
        for (index, target) in self.targets.iter().enumerate() {
            let left = u32::try_from(total - index).unwrap_or(u32::MAX);
            let budget = deadline.saturating_duration_since(Instant::now()) / left;
            let shown = join(&target.shown, destination);
            let file_headers = self.file_headers.load_full();
            let request = self
                .request(target, destination, body.clone(), records, budget)
                .headers(HeaderMap::clone(&file_headers));

            let timer = HttpTransport::send_timer();
            let answered = request.send().await;
            timer.record();

            let response = match answered {
                Ok(response) => response,
                Err(e) if e.is_builder() => {
                    let detail =
                        format!("HTTP request to {shown} cannot be built: {}", describe(e));
                    tracing::warn!(endpoint = %shown, records, "{detail}");
                    HttpTransport::count_send_error();
                    return SendResult::Reject(TransportError::Send(detail));
                }
                Err(e) => {
                    let timed_out = e.is_timeout();
                    let tls = crate::tls::describe_failure(&e, &self.settings);
                    let detail = describe(e);
                    tracing::warn!(endpoint = %shown, records, error = %detail, "HTTP request failed");
                    HttpTransport::count_send_error();
                    // A refused certificate, name or key pin is the config's to fix, so it
                    // holds the batch unless another endpoint takes it or can be retried.
                    if let Some(tls) = tls {
                        // A handshake began, so the proxy opened the tunnel.
                        target.is_refused.store(false, Ordering::Relaxed);
                        faults.unstored(LinkFault::Misconfigured, None, &shown);
                        reasons.push(format!("{shown}: TLS: {tls}"));
                        continue;
                    }
                    retry = true;
                    if !timed_out && let Some(refused) = self.refused(target, deadline).await {
                        // A refused tunnel holds the batch: the proxy's policy is the
                        // operator's to fix, and the records are fine.
                        #[cfg(feature = "metrics")]
                        Refusals::count("http");
                        target.is_refused.store(true, Ordering::Relaxed);
                        reasons.push(format!("{shown}: {refused}"));
                        faults.tunnel.get_or_insert(refused);
                        continue;
                    }
                    reasons.push(format!("{shown}: {detail}"));
                    continue;
                }
            };
            // An answer means the proxy, if any, let the request through.
            target.is_refused.store(false, Ordering::Relaxed);
            let status = response.status();
            match self.answer(status, response.headers(), records) {
                Answer::Delivered => {
                    self.note_stored();
                    tracing::debug!(
                        endpoint = %shown,
                        records,
                        bytes = body.len(),
                        status = status.as_u16(),
                        "HTTP batch delivered"
                    );
                    HttpTransport::count_sent(records as u64, body.len() as u64);
                    return SendResult::Ok;
                }
                Answer::Reject => {
                    let detail = format!("HTTP {status} from {shown}");
                    tracing::warn!(endpoint = %shown, records, status = status.as_u16(), "HTTP batch rejected");
                    HttpTransport::count_send_error();
                    return SendResult::Reject(if status == StatusCode::PAYLOAD_TOO_LARGE {
                        TransportError::MessageTooLarge {
                            bytes: framed_len,
                            detail,
                        }
                    } else {
                        TransportError::Send(detail)
                    });
                }
                Answer::Retry => {
                    let after = retry_after(response.headers(), self.max_retry_after);
                    tracing::warn!(
                        endpoint = %shown,
                        records,
                        status = status.as_u16(),
                        retry_after_ms = after.map(|w| u64::try_from(w.as_millis()).unwrap_or(u64::MAX)),
                        "HTTP endpoint busy"
                    );
                    HttpTransport::count_backpressured();
                    retry = true;
                    wait = wait.max(after);
                    reasons.push(format!("{shown}: HTTP {status}"));
                }
                Answer::Unstored(fault) => {
                    faults.unstored(fault, Some(status), &shown);
                    HttpTransport::count_backpressured();
                    retry = true;
                    wait = wait.max(retry_after(response.headers(), self.max_retry_after));
                    let hint = match fault {
                        LinkFault::StatusNotStored(_) => "; list it in success_status if it is",
                        _ => "",
                    };
                    reasons.push(format!("{shown} {fault}{hint}"));
                }
                Answer::Hold => {
                    let wait = deadline.saturating_duration_since(Instant::now()) / (left + 1);
                    let (is_renewed, is_checking) =
                        self.look_again(status, &file_headers, wait).await;
                    retry |= is_renewed || is_checking;
                    tracing::warn!(endpoint = %shown, records, status = status.as_u16(), "HTTP endpoint refused the request");
                    if !is_renewed {
                        faults.unstored(LinkFault::Misconfigured, Some(status), &shown);
                    }
                    HttpTransport::count_send_error();
                    reasons.push(format!("{shown}: HTTP {status}"));
                }
            }
        }

        let reason = reasons.join("; ");
        // With a count, only a confirmed one ends a record.
        if retry || self.count.is_some() {
            tracing::debug!(records, reason = %reason, "HTTP batch to be sent again");
            return wait.map_or(SendResult::Backpressured, SendResult::RetryAfter);
        }
        tracing::error!(
            records,
            reason = %reason,
            "HTTP: no endpoint takes the batch; fix the endpoint or its credentials"
        );
        SendResult::Fatal(TransportError::Config(format!(
            "HTTP: no endpoint takes the batch: {reason}"
        )))
    }
}

/// The answer for a body that wouldn't compress. A host out of memory is asked
/// again, because a caller dead-letters a record that is `Fatal`.
pub(super) fn uncompressed(error: &std::io::Error, detail: String) -> SendResult {
    if error.kind() == std::io::ErrorKind::OutOfMemory {
        tracing::warn!("{detail}");
        HttpTransport::count_backpressured();
        return SendResult::Backpressured;
    }
    SendResult::Fatal(TransportError::Internal(detail))
}

/// Why a send has stored nothing so far, noted however it ends, also by a caller
/// that gives up part way. A body that is stored leaves nothing to note.
struct Faults<'a> {
    sender: &'a Sender,
    /// The bodies stored before the send.
    since: u64,
    /// The first refused tunnel.
    tunnel: Option<ProxyRefused>,
    /// Why the first endpoint that answered stored nothing.
    unstored: Option<(LinkFault, Option<StatusCode>, reqwest::Url)>,
}

impl Faults<'_> {
    fn unstored(&mut self, fault: LinkFault, status: Option<StatusCode>, shown: &reqwest::Url) {
        self.unstored
            .get_or_insert_with(|| (fault, status, shown.clone()));
    }
}

impl Drop for Faults<'_> {
    fn drop(&mut self) {
        // A log call that panics while this thread unwinds aborts the process.
        if std::thread::panicking() {
            return;
        }
        let stored = self.sender.stored.lock();
        // A body stored since, this one too, says more of the endpoints.
        if *stored != self.since {
            return;
        }
        self.sender.note_tunnels(self.tunnel.as_ref());
        if let Some((fault, status, shown)) = &self.unstored {
            let unstored = &self.sender.unstored;
            let status = status.map(|status| status.as_u16());
            unstored.note(*fault, "http", shown.as_str(), status, None);
        }
    }
}

impl Sender {
    /// The POST of `body` to `target`, with its credential and coding.
    fn request(
        &self,
        target: &Target,
        destination: &str,
        body: bytes::Bytes,
        records: usize,
        timeout: Duration,
    ) -> reqwest::RequestBuilder {
        let mut request = self
            .client
            .post(join(&target.url, destination))
            .timeout(timeout)
            .header(CONTENT_TYPE, self.framing.content_type())
            .body(body);
        if let Some(encoding) = self.encoding {
            request = request.header(CONTENT_ENCODING, encoding);
        }
        if let Some((name, value)) = &target.auth {
            request = request.header(name.clone(), value.clone());
        }
        if let Some(count) = &self.count {
            request = request.header(count.sent.clone(), HeaderValue::from(records));
        }
        #[cfg(feature = "transport-trace")]
        if let Some(tp) = crate::transport::propagation::current_traceparent() {
            request = request.header(crate::transport::propagation::TRACEPARENT_HEADER, tp);
        }
        request
    }

    /// End every fault: an endpoint stored a body.
    fn note_stored(&self) {
        let mut stored = self.stored.lock();
        *stored += 1;
        for target in &self.targets {
            target.is_refused.store(false, Ordering::Relaxed);
        }
        self.unstored.clear("http");
        self.refusals.clear("http");
    }

    /// Start a run of proxy refusals for `refused`, or end one once no endpoint
    /// is behind a refused tunnel.
    fn note_tunnels(&self, refused: Option<&ProxyRefused>) {
        let mut targets = self.targets.iter();
        if !targets.any(|target| target.is_refused.load(Ordering::Relaxed)) {
            self.refusals.clear("http");
        } else if let Some(refused) = refused {
            self.refusals.start(refused, "http");
        }
    }

    /// The proxy's refusal of a CONNECT to `target`. reqwest's tunnel error
    /// carries no status, so one CONNECT of our own reads it.
    async fn refused(&self, target: &Target, deadline: Instant) -> Option<ProxyRefused> {
        if target.scheme != Scheme::Tls {
            return None;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        self.dialer
            .refusal_of(target.scheme, &target.host, target.port, left)
            .await
    }
}
