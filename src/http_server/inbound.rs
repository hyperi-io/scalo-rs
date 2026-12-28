// Project:   scalo
// File:      src/http_server/inbound.rs
// Purpose:   Constant-time bearer and signed-request checks for inbound HTTP
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Checking the credential an inbound request carries.
//!
//! [`BearerTokens`] checks an `Authorization: Bearer` header against a set of
//! tokens, and [`SignedRequest`] checks an HMAC-SHA256 signature over the
//! request's timestamp, method, path and body. Both compare in constant time
//! through aws-lc-rs, and both return a [`Rejection`] whose label is the
//! `reason` of the `auth_failures_total` series. [`record_rejection`] counts
//! one and logs the `auth.failure` security event. [`require_signature`] does
//! all of it for a signed request, as middleware.
//!
//! ```rust
//! use std::time::Duration;
//! use scalo::http_server::inbound::SignedRequest;
//!
//! let verifier = SignedRequest::new(b"shared-secret", Duration::from_secs(300));
//! let outcome = verifier.verify(Some("00"), Some("1700000000"), "POST", "/ingest", b"{}");
//! assert!(outcome.is_err());
//! ```

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use aws_lc_rs::{constant_time::verify_slices_are_equal, digest, hmac};
use axum::body::{Body, Bytes};
use axum::extract::{ConnectInfo, DefaultBodyLimit, FromRequest as _, OriginalUri, Request, State};
use axum::http::{HeaderMap, HeaderName, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use base64::Engine as _;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};

/// Bytes in an HMAC-SHA256 tag.
const TAG_LEN: usize = 32;

/// Standard base64, with or without its padding.
const STANDARD_ANY: GeneralPurpose = GeneralPurpose::new(
    &alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// URL-safe base64, with or without its padding.
const URL_SAFE_ANY: GeneralPurpose = GeneralPurpose::new(
    &alphabet::URL_SAFE,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// Why a request's credential was refused. The label is the `reason` of
/// `auth_failures_total`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Rejection {
    /// The header the credential travels in is absent.
    Missing,
    /// The header is present but is not a credential of the expected kind,
    /// or is not text.
    Malformed,
    /// A bearer token no configured token matches.
    InvalidToken,
    /// The signature does not match the request.
    InvalidSignature,
    /// The timestamp is outside the tolerance.
    Expired,
}

impl Rejection {
    /// The `reason` label of `auth_failures_total`.
    #[must_use]
    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Missing => "unauthorized",
            Self::Malformed => "malformed_token",
            Self::InvalidToken => "invalid_token",
            Self::InvalidSignature => "invalid_signature",
            Self::Expired => "expired",
        }
    }

    /// A slot of [`LogGate`].
    #[cfg(feature = "logger")]
    const fn slot(self) -> usize {
        match self {
            Self::Missing => 0,
            Self::Malformed => 1,
            Self::InvalidToken => 2,
            Self::InvalidSignature => 3,
            Self::Expired => 4,
        }
    }
}

impl std::fmt::Display for Rejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_label())
    }
}

impl std::error::Error for Rejection {}

#[cfg(any(feature = "metrics", feature = "otel-metrics"))]
impl From<Rejection> for crate::metrics::AuthFailureReason {
    fn from(rejection: Rejection) -> Self {
        match rejection {
            Rejection::Missing => Self::Unauthorized,
            Rejection::Malformed => Self::MalformedToken,
            Rejection::InvalidToken => Self::InvalidToken,
            Rejection::InvalidSignature => Self::InvalidSignature,
            Rejection::Expired => Self::Expired,
        }
    }
}

/// Shortest gap between two logged refusals of one reason, in ms.
#[cfg(feature = "logger")]
const LOG_INTERVAL_MS: u64 = 10_000;

/// When each reason was last logged, so a flood of refusals logs one line a
/// reason an interval. The peer is not part of the key: a scan from many
/// addresses is one line, not one a source.
#[cfg(feature = "logger")]
struct LogGate([std::sync::atomic::AtomicU64; 5]);

#[cfg(feature = "logger")]
impl LogGate {
    const fn new() -> Self {
        Self([const { std::sync::atomic::AtomicU64::new(0) }; 5])
    }

    /// Whether `rejection` has not been logged within the interval.
    fn due(&self, rejection: Rejection) -> bool {
        self.0
            .get(rejection.slot())
            .is_some_and(|last| crate::logger::log_debounced(last, LOG_INTERVAL_MS))
    }
}

#[cfg(feature = "logger")]
static LOG_GATE: LogGate = LogGate::new();

/// Count a refused credential in `auth_failures_total{reason}` (with the
/// `metrics` feature), and log its `auth.failure` security event for `action`
/// (with `logger`) for the first refusal of each reason in 10 s. The token or
/// signature itself is never logged.
pub fn record_rejection(action: &str, rejection: Rejection, peer: Option<IpAddr>) {
    #[cfg(feature = "metrics")]
    metrics::counter!("auth_failures_total", "reason" => rejection.as_label()).increment(1);
    #[cfg(feature = "logger")]
    if LOG_GATE.due(rejection) {
        crate::logger::security::auth_failure(action, rejection.as_label(), peer);
    }
    #[cfg(not(any(feature = "metrics", feature = "logger")))]
    let _ = (action, rejection, peer);
}

/// A set of accepted bearer tokens, held as SHA-256 digests.
///
/// Digesting both sides makes every comparison the same length, so the token's
/// length does not show in the time taken, and every stored token is compared
/// whether or not an earlier one matched.
pub struct BearerTokens {
    digests: Vec<digest::Digest>,
}

impl BearerTokens {
    /// The set of `tokens`. An empty token is dropped, because it would match
    /// a request that presents none.
    pub fn new<I, S>(tokens: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let digests = tokens
            .into_iter()
            .filter(|t| !t.as_ref().is_empty())
            .map(|t| digest::digest(&digest::SHA256, t.as_ref().as_bytes()))
            .collect();
        Self { digests }
    }

    /// Whether the set holds no token, so no request can pass.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.digests.is_empty()
    }

    /// Check an `Authorization` header value (`None` when absent) against the set.
    ///
    /// # Errors
    ///
    /// [`Rejection::Missing`] without a header, [`Rejection::Malformed`] when
    /// it is not `Bearer <token>`, and [`Rejection::InvalidToken`] when no
    /// token in the set matches.
    pub fn verify(&self, authorization: Option<&str>) -> Result<(), Rejection> {
        self.matching(authorization).map(drop)
    }

    /// The place in the set of the token `authorization` carries, checked as
    /// [`verify`](Self::verify) does.
    pub(crate) fn matching(&self, authorization: Option<&str>) -> Result<usize, Rejection> {
        let value = authorization.ok_or(Rejection::Missing)?;
        let token = bearer_token(value).ok_or(Rejection::Malformed)?;
        let presented = digest::digest(&digest::SHA256, token.as_bytes());
        let mut matched = None;
        for (place, stored) in self.digests.iter().enumerate() {
            if verify_slices_are_equal(presented.as_ref(), stored.as_ref()).is_ok() {
                matched = Some(place);
            }
        }
        matched.ok_or(Rejection::InvalidToken)
    }
}

impl std::fmt::Debug for BearerTokens {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BearerTokens")
            .field("tokens", &self.digests.len())
            .finish()
    }
}

/// Shortest token or secret a receiver's config may hold.
#[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
const MIN_CREDENTIAL_BYTES: usize = 16;

/// Why `credential` is no use as a receiver's token or secret, `None` when it
/// will do.
#[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
pub(crate) fn weak_credential(credential: &str) -> Option<String> {
    if credential == crate::sensitive::REDACTED {
        Some("is the redacted placeholder, not a credential".to_string())
    } else if credential.len() < MIN_CREDENTIAL_BYTES {
        Some(format!(
            "is under {MIN_CREDENTIAL_BYTES} bytes, too short to resist guessing"
        ))
    } else {
        None
    }
}

/// Why `token` is no use as a receiver's bearer token: [`weak_credential`]'s
/// reasons, or one no `Authorization` header can match.
#[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
pub(crate) fn weak_bearer(token: &str) -> Option<String> {
    weak_credential(token).or_else(|| {
        let is_text = |b: u8| b == b'\t' || (b' '..=b'~').contains(&b);
        let is_sent = token.trim() == token && token.bytes().all(is_text);
        (!is_sent).then(|| "has a space at an end, or isn't printable ASCII".to_string())
    })
}

/// The token of a `Bearer <token>` value, the scheme matched without case.
fn bearer_token(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    let token = token.trim();
    (scheme.eq_ignore_ascii_case("bearer") && !token.is_empty()).then_some(token)
}

/// Verifier for an HMAC-SHA256 signature over
/// `"<timestamp>.<METHOD> <path>.<body>"`.
///
/// The sender signs the timestamp (decimal Unix seconds, as sent in its own
/// header), the request's method and path, and the body bytes exactly as they
/// travel, with the shared secret. The path is the request target as
/// received: not percent-decoded, no query. The signature header carries the
/// 32-byte tag as 64 hex digits, or as base64 (standard or URL-safe, padded or
/// not), with an optional `sha256=` prefix. A timestamp more than `tolerance`
/// from now, either side, is [`Rejection::Expired`].
///
/// A signed request can be sent again until its timestamp leaves the
/// tolerance: no signature is remembered, so a verifier that must refuse a
/// repeat needs the sender's own idempotency key.
pub struct SignedRequest {
    key: hmac::Key,
    tolerance: Duration,
}

impl SignedRequest {
    /// A verifier for `secret`, accepting timestamps within `tolerance` of now.
    #[must_use]
    pub fn new(secret: &[u8], tolerance: Duration) -> Self {
        Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, secret),
            tolerance,
        }
    }

    /// The checks that need no body, against the clock: both headers present,
    /// the timestamp a number, and inside the tolerance.
    ///
    /// # Errors
    ///
    /// See [`verify_at`](Self::verify_at).
    pub fn pre_check(
        &self,
        signature: Option<&str>,
        timestamp: Option<&str>,
    ) -> Result<(), Rejection> {
        self.pre_check_at(signature, timestamp, now_secs())
    }

    /// [`pre_check`](Self::pre_check) against `now_secs`, Unix seconds.
    ///
    /// # Errors
    ///
    /// [`Rejection::Missing`] when either header is absent,
    /// [`Rejection::Malformed`] when the timestamp is not a decimal number,
    /// and [`Rejection::Expired`] when it is outside the tolerance.
    pub fn pre_check_at(
        &self,
        signature: Option<&str>,
        timestamp: Option<&str>,
        now_secs: i64,
    ) -> Result<(), Rejection> {
        if signature.is_none() {
            return Err(Rejection::Missing);
        }
        let sent: i64 = timestamp
            .ok_or(Rejection::Missing)?
            .trim()
            .parse()
            .map_err(|_| Rejection::Malformed)?;
        if now_secs.abs_diff(sent) > self.tolerance.as_secs() {
            return Err(Rejection::Expired);
        }
        Ok(())
    }

    /// Verify `signature` and `timestamp` (`None` when the header is absent)
    /// over the request, against the clock.
    ///
    /// # Errors
    ///
    /// See [`verify_at`](Self::verify_at).
    pub fn verify(
        &self,
        signature: Option<&str>,
        timestamp: Option<&str>,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<(), Rejection> {
        self.verify_at(signature, timestamp, method, path, body, now_secs())
    }

    /// [`verify`](Self::verify) against `now_secs`, Unix seconds.
    ///
    /// # Errors
    ///
    /// Those of [`pre_check_at`](Self::pre_check_at), then
    /// [`Rejection::Malformed`] when the signature is not a hex or base64
    /// 32-byte tag, and [`Rejection::InvalidSignature`] when the tag differs.
    pub fn verify_at(
        &self,
        signature: Option<&str>,
        timestamp: Option<&str>,
        method: &str,
        path: &str,
        body: &[u8],
        now_secs: i64,
    ) -> Result<(), Rejection> {
        self.pre_check_at(signature, timestamp, now_secs)?;
        let timestamp = timestamp.ok_or(Rejection::Missing)?.trim();
        let presented = signature.ok_or(Rejection::Missing)?.trim();
        let presented = presented.strip_prefix("sha256=").unwrap_or(presented);
        let presented = decode_tag(presented).ok_or(Rejection::Malformed)?;

        let mut context = hmac::Context::with_key(&self.key);
        context.update(timestamp.as_bytes());
        context.update(b".");
        context.update(method.as_bytes());
        context.update(b" ");
        context.update(path.as_bytes());
        context.update(b".");
        context.update(body);
        let tag = context.sign();

        verify_slices_are_equal(&presented, tag.as_ref()).map_err(|_| Rejection::InvalidSignature)
    }
}

impl std::fmt::Debug for SignedRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SignedRequest")
            .field("tolerance", &self.tolerance)
            .finish_non_exhaustive()
    }
}

/// What [`require_signature`] checks a request with.
#[derive(Debug, Clone)]
pub struct SignedIntake {
    verifier: Arc<SignedRequest>,
    signature: HeaderName,
    timestamp: HeaderName,
    action: &'static str,
    max_body: Option<usize>,
}

impl SignedIntake {
    /// Check with `verifier`, reading the `X-Signature` and `X-Timestamp`
    /// headers. `action` names the intake in the `auth.failure` event.
    #[must_use]
    pub fn new(verifier: SignedRequest, action: &'static str) -> Self {
        Self {
            verifier: Arc::new(verifier),
            signature: HeaderName::from_static("x-signature"),
            timestamp: HeaderName::from_static("x-timestamp"),
            action,
            max_body: None,
        }
    }

    /// Read the signature and the timestamp from these headers instead.
    #[must_use]
    pub fn headers(mut self, signature: HeaderName, timestamp: HeaderName) -> Self {
        self.signature = signature;
        self.timestamp = timestamp;
        self
    }

    /// The largest body read, in bytes. The handler has the same limit. Without
    /// it, a `DefaultBodyLimit` layered outside the middleware is used, else
    /// axum's 2 MiB.
    #[must_use]
    pub const fn max_body_bytes(mut self, bytes: usize) -> Self {
        self.max_body = Some(bytes);
        self
    }

    /// The signature and timestamp in `headers`. One that isn't text comes back
    /// empty, so it is malformed and not missing.
    fn read<'a>(&self, headers: &'a HeaderMap) -> (Option<&'a str>, Option<&'a str>) {
        let text = |name| headers.get(name).map(|v| v.to_str().unwrap_or_default());
        (text(&self.signature), text(&self.timestamp))
    }
}

/// Middleware that lets a request through once its signature is verified.
///
/// The headers and the timestamp are checked before the body is read. The body
/// is read once, up to [`SignedIntake::max_body_bytes`], and the handler gets the
/// bytes that were verified. A request turned down is answered 401 and goes to
/// [`record_rejection`]. The path is the one the sender asked for, a nested
/// router's prefix included.
///
/// The query and the other headers aren't signed, so a handler can't trust
/// them. Use it on a fixed path: on one with a capture, bytes can move between
/// the end of the path and the start of the body with the signature still right.
///
/// ```rust
/// use std::time::Duration;
/// use scalo::http_server::inbound::{SignedIntake, SignedRequest, require_signature};
/// use scalo::http_server::{Router, post};
/// use axum::{body::Bytes, middleware::from_fn_with_state};
///
/// let verifier = SignedRequest::new(b"shared-secret", Duration::from_secs(300));
/// let app: Router = Router::new()
///     .route("/hook", post(|body: Bytes| async move { body.len().to_string() }))
///     .layer(from_fn_with_state(SignedIntake::new(verifier, "hook"), require_signature));
/// ```
pub async fn require_signature(
    State(intake): State<SignedIntake>,
    mut request: Request,
    next: Next,
) -> Response {
    let peer = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|ConnectInfo(addr)| addr.ip());
    let refuse = |rejection| {
        record_rejection(intake.action, rejection, peer);
        StatusCode::UNAUTHORIZED.into_response()
    };
    let (signature, timestamp) = intake.read(request.headers());
    if let Err(rejection) = intake.verifier.pre_check(signature, timestamp) {
        return refuse(rejection);
    }
    if let Some(bytes) = intake.max_body {
        DefaultBodyLimit::max(bytes).apply(&mut request);
    }
    let (parts, body) = request.into_parts();
    // The copy has the body limit among its extensions.
    let body = match Bytes::from_request(Request::from_parts(parts.clone(), body), &()).await {
        Ok(body) => body,
        Err(rejection) => return rejection.into_response(),
    };
    let asked = parts.extensions.get::<OriginalUri>();
    let path = asked.map_or(&parts.uri, |OriginalUri(uri)| uri).path();
    let (signature, timestamp) = intake.read(&parts.headers);
    let method = parts.method.as_str();
    let verified = intake
        .verifier
        .verify(signature, timestamp, method, path, &body);
    match verified {
        Ok(()) => next.run(Request::from_parts(parts, Body::from(body))).await,
        Err(rejection) => refuse(rejection),
    }
}

fn now_secs() -> i64 {
    crate::clock::epoch_millis().div_euclid(1000)
}

/// The 32 tag bytes in `text`: 64 hex digits, or base64 of either alphabet.
fn decode_tag(text: &str) -> Option<Vec<u8>> {
    let bytes = if text.len() == 2 * TAG_LEN {
        hex_decode(text)?
    } else if text.len() <= 44 {
        STANDARD_ANY
            .decode(text)
            .or_else(|_| URL_SAFE_ANY.decode(text))
            .ok()?
    } else {
        return None;
    };
    (bytes.len() == TAG_LEN).then_some(bytes)
}

fn hex_decode(text: &str) -> Option<Vec<u8>> {
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|[hi, lo]| Some(hex_digit(*hi)? << 4 | hex_digit(*lo)?))
        .collect()
}

fn hex_digit(byte: u8) -> Option<u8> {
    char::from(byte)
        .to_digit(16)
        .and_then(|d| u8::try_from(d).ok())
}

/// `bytes` as lowercase hex, for the tests that sign a request.
#[cfg(test)]
pub(crate) fn hex_lower(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECRET: &[u8] = b"shared-secret";
    const NOW: i64 = 1_700_000_000;

    /// A tag over `timestamp.METHOD path.body`, as a sender computes it.
    fn sign(timestamp: &str, path: &str, body: &[u8]) -> hmac::Tag {
        let key = hmac::Key::new(hmac::HMAC_SHA256, SECRET);
        let mut context = hmac::Context::with_key(&key);
        context.update(format!("{timestamp}.POST {path}.").as_bytes());
        context.update(body);
        context.sign()
    }

    #[test]
    fn bearer_checks_every_header_shape() {
        let tokens = BearerTokens::new(["alpha-token", "beta-token", ""]);
        assert_eq!(tokens.digests.len(), 2, "an empty token is dropped");
        let cases: [(&str, Option<&str>, Result<(), Rejection>); 9] = [
            ("first token", Some("Bearer alpha-token"), Ok(())),
            ("second token", Some("Bearer beta-token"), Ok(())),
            ("scheme case", Some("bearer alpha-token"), Ok(())),
            ("no header", None, Err(Rejection::Missing)),
            (
                "wrong token",
                Some("Bearer gamma-token"),
                Err(Rejection::InvalidToken),
            ),
            (
                "longer token",
                Some("Bearer alpha-token-and-more"),
                Err(Rejection::InvalidToken),
            ),
            (
                "shorter token",
                Some("Bearer alpha"),
                Err(Rejection::InvalidToken),
            ),
            (
                "other scheme",
                Some("Basic alpha-token"),
                Err(Rejection::Malformed),
            ),
            ("no token", Some("Bearer "), Err(Rejection::Malformed)),
        ];
        for (name, header, want) in cases {
            assert_eq!(tokens.verify(header), want, "{name}");
        }
        assert_eq!(
            BearerTokens::new([""; 0]).verify(Some("Bearer anything")),
            Err(Rejection::InvalidToken),
            "an empty set admits nobody"
        );
    }

    #[test]
    #[expect(
        clippy::too_many_lines,
        reason = "one table of every part a signature covers"
    )]
    fn signed_request_checks_every_part_it_covers() {
        type Case<'a> = (
            &'a str,
            Option<&'a str>,
            Option<&'a str>,
            &'a str,
            &'a [u8],
            Result<(), Rejection>,
        );
        let verifier = SignedRequest::new(SECRET, Duration::from_secs(300));
        let body: &[u8] = br#"{"a":1}"#;
        let ts = NOW.to_string();
        let tag = sign(&ts, "/ingest/a", body);
        let hex = hex_lower(tag.as_ref());
        let std_padded = base64::engine::general_purpose::STANDARD.encode(tag.as_ref());
        let std_bare = std_padded.trim_end_matches('=').to_string();
        let url_padded = base64::engine::general_purpose::URL_SAFE.encode(tag.as_ref());
        let url_bare = url_padded.trim_end_matches('=').to_string();
        let prefixed = format!("sha256={hex}");
        let upper = hex.to_ascii_uppercase();
        let stale = (NOW - 301).to_string();
        let stale_tag = hex_lower(sign(&stale, "/ingest/a", body).as_ref());
        let future = (NOW + 301).to_string();
        let future_tag = hex_lower(sign(&future, "/ingest/a", body).as_ref());
        let shifted = (NOW + 1).to_string();
        let other_path = hex_lower(sign(&ts, "/ingest/b", body).as_ref());
        let wrong_tag = "ab".repeat(32);
        let long_tag = "a".repeat(200);

        let a = "/ingest/a";
        let cases: Vec<Case<'_>> = vec![
            ("hex", Some(&hex), Some(&ts), a, body, Ok(())),
            ("prefixed hex", Some(&prefixed), Some(&ts), a, body, Ok(())),
            ("upper hex", Some(&upper), Some(&ts), a, body, Ok(())),
            ("base64", Some(&std_padded), Some(&ts), a, body, Ok(())),
            (
                "base64 unpadded",
                Some(&std_bare),
                Some(&ts),
                a,
                body,
                Ok(()),
            ),
            (
                "url-safe base64",
                Some(&url_padded),
                Some(&ts),
                a,
                body,
                Ok(()),
            ),
            (
                "url-safe unpadded",
                Some(&url_bare),
                Some(&ts),
                a,
                body,
                Ok(()),
            ),
            (
                "no signature",
                None,
                Some(&ts),
                a,
                body,
                Err(Rejection::Missing),
            ),
            (
                "no timestamp",
                Some(&hex),
                None,
                a,
                body,
                Err(Rejection::Missing),
            ),
            (
                "timestamp not a number",
                Some(&hex),
                Some("yesterday"),
                a,
                body,
                Err(Rejection::Malformed),
            ),
            (
                "empty signature",
                Some("sha256="),
                Some(&ts),
                a,
                body,
                Err(Rejection::Malformed),
            ),
            (
                "short tag",
                Some("00"),
                Some(&ts),
                a,
                body,
                Err(Rejection::Malformed),
            ),
            (
                "not hex or base64",
                Some("not a tag!"),
                Some(&ts),
                a,
                body,
                Err(Rejection::Malformed),
            ),
            (
                "long tag",
                Some(&long_tag),
                Some(&ts),
                a,
                body,
                Err(Rejection::Malformed),
            ),
            (
                "wrong tag",
                Some(&wrong_tag),
                Some(&ts),
                a,
                body,
                Err(Rejection::InvalidSignature),
            ),
            (
                "body changed",
                Some(&hex),
                Some(&ts),
                a,
                b"{}",
                Err(Rejection::InvalidSignature),
            ),
            (
                "timestamp changed",
                Some(&hex),
                Some(&shifted),
                a,
                body,
                Err(Rejection::InvalidSignature),
            ),
            (
                "signed for /ingest/a, sent to /ingest/b",
                Some(&hex),
                Some(&ts),
                "/ingest/b",
                body,
                Err(Rejection::InvalidSignature),
            ),
            (
                "signed for /ingest/b, sent to /ingest/a",
                Some(&other_path),
                Some(&ts),
                a,
                body,
                Err(Rejection::InvalidSignature),
            ),
            (
                "stale",
                Some(&stale_tag),
                Some(&stale),
                a,
                body,
                Err(Rejection::Expired),
            ),
            (
                "from the future",
                Some(&future_tag),
                Some(&future),
                a,
                body,
                Err(Rejection::Expired),
            ),
            (
                "stale and unsigned",
                Some("00"),
                Some(&stale),
                a,
                body,
                Err(Rejection::Expired),
            ),
        ];
        for (name, signature, timestamp, path, payload, want) in cases {
            assert_eq!(
                verifier.verify_at(signature, timestamp, "POST", path, payload, NOW),
                want,
                "{name}"
            );
        }
        assert_eq!(
            verifier.verify_at(Some(&hex), Some(&ts), "PUT", a, body, NOW),
            Err(Rejection::InvalidSignature),
            "the method is signed"
        );
    }

    #[test]
    fn pre_check_refuses_before_a_body_is_needed() {
        let verifier = SignedRequest::new(SECRET, Duration::from_secs(300));
        let fresh = NOW.to_string();
        let stale = (NOW - 301).to_string();
        let cases: [(&str, Option<&str>, Option<&str>, Result<(), Rejection>); 6] = [
            ("both present", Some("x"), Some(&fresh), Ok(())),
            ("no signature", None, Some(&fresh), Err(Rejection::Missing)),
            ("no timestamp", Some("x"), None, Err(Rejection::Missing)),
            (
                "unparseable timestamp",
                Some("x"),
                Some("12:00"),
                Err(Rejection::Malformed),
            ),
            ("stale", Some("x"), Some(&stale), Err(Rejection::Expired)),
            (
                "at the edge",
                Some("x"),
                Some(&(NOW - 300).to_string()),
                Ok(()),
            ),
        ];
        for (name, signature, timestamp, want) in cases {
            assert_eq!(
                verifier.pre_check_at(signature, timestamp, NOW),
                want,
                "{name}"
            );
        }
    }

    /// The handler runs for a verified request alone, on the bytes that were
    /// signed, and each other one has its answer.
    #[tokio::test]
    async fn require_signature_guards_a_route() {
        use axum::Router;
        use axum::middleware::from_fn_with_state;
        use axum::routing::post;
        use tower::ServiceExt as _;

        let hook = |name: &'static str| {
            let verifier = SignedRequest::new(SECRET, Duration::from_secs(60));
            let intake = SignedIntake::new(verifier, "test").headers(
                HeaderName::from_static(name),
                HeaderName::from_static("x-timestamp"),
            );
            Router::new()
                .route("/hook", post(|body: Bytes| async move { body }))
                .layer(from_fn_with_state(intake, require_signature))
                .layer(DefaultBodyLimit::max(8))
        };
        let own = SignedIntake::new(SignedRequest::new(SECRET, Duration::from_secs(60)), "test");
        let own = Router::new()
            .route("/own", post(|body: Bytes| async move { body }))
            .layer(from_fn_with_state(own.max_body_bytes(7), require_signature));
        let app = hook("x-signature").nest("/in", hook("x-hub")).merge(own);

        let now = now_secs().to_string();
        let old = (now_secs() - 120).to_string();
        let tag = |time: &str, path: &str| hex_lower(sign(time, path, b"payload").as_ref());
        let good = tag(&now, "/hook");
        let nested = tag(&now, "/in/hook");
        let expired = tag(&old, "/hook");
        let own = tag(&now, "/own");
        for (path, header, signature, time, body, want) in [
            ("/hook", "x-signature", &good, &now, "payload", 200),
            ("/in/hook", "x-hub", &nested, &now, "payload", 200),
            ("/in/hook", "x-hub", &good, &now, "payload", 401),
            ("/hook", "x-signature", &good, &now, "forged", 401),
            ("/hook", "x-signature", &nested, &now, "payload", 401),
            ("/hook", "x-signature", &expired, &old, "payload", 401),
            ("/hook", "x-hub", &good, &now, "payload", 401),
            ("/hook", "x-signature", &good, &now, "too long for it", 413),
            ("/own", "x-signature", &own, &now, "payload", 200),
            ("/own", "x-signature", &own, &now, "payload+", 413),
        ] {
            let request = Request::post(path)
                .header(header, signature)
                .header("x-timestamp", time)
                .body(Body::from(body))
                .unwrap();
            let got = app.clone().oneshot(request).await.unwrap();
            let case = format!("{path} {header} {body} {time}");
            assert_eq!(got.status(), want, "{case}");
            let answer = axum::body::to_bytes(got.into_body(), 100).await.unwrap();
            assert_eq!(answer == "payload", want == 200, "{case}");
        }
    }

    /// A refusal lands in `auth_failures_total` under its label.
    #[cfg(feature = "metrics")]
    #[test]
    fn record_rejection_counts_the_reason() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            record_rejection("test", Rejection::InvalidSignature, None);
            record_rejection("test", Rejection::InvalidSignature, None);
            record_rejection("test", Rejection::InvalidToken, None);
        });
        let mut counts = std::collections::BTreeMap::new();
        for (key, _, _, value) in snapshotter.snapshot().into_vec() {
            let key = key.key();
            if key.name() != "auth_failures_total" {
                continue;
            }
            let reason = key
                .labels()
                .find(|label| label.key() == "reason")
                .map(|label| label.value().to_string())
                .expect("reason label");
            let DebugValue::Counter(n) = value else {
                panic!("auth_failures_total is not a counter");
            };
            counts.insert(reason, n);
        }
        assert_eq!(
            counts,
            std::collections::BTreeMap::from([
                ("invalid_signature".to_string(), 2),
                ("invalid_token".to_string(), 1),
            ])
        );
    }

    /// A reason logs once an interval, whatever the count, and each reason
    /// has its own window.
    #[cfg(feature = "logger")]
    #[test]
    fn the_log_gate_opens_once_a_reason_an_interval() {
        let gate = LogGate::new();
        assert!(gate.due(Rejection::InvalidSignature));
        assert!(!gate.due(Rejection::InvalidSignature));
        assert!(!gate.due(Rejection::InvalidSignature));
        assert!(gate.due(Rejection::InvalidToken), "its own window");
        assert!(gate.due(Rejection::Expired));
    }

    #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
    #[test]
    fn rejection_labels_match_the_auth_failure_reasons() {
        use crate::metrics::AuthFailureReason;
        for rejection in [
            Rejection::Missing,
            Rejection::Malformed,
            Rejection::InvalidToken,
            Rejection::InvalidSignature,
            Rejection::Expired,
        ] {
            assert_eq!(
                AuthFailureReason::from(rejection).as_label(),
                rejection.as_label()
            );
        }
    }

    /// A token some `Authorization` header can carry whole is taken.
    #[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
    #[test]
    fn a_bearer_token_is_one_a_header_can_carry() {
        for (token, is_good) in [
            ("0123456789abcdef", true),
            ("01234567\t9abcdef", true),
            ("0123456789abcdef\n", false),
            ("\t0123456789abcdef", false),
            ("0123456789abcde\u{e9}", false),
            ("01234567\n9abcdef", false),
            ("01234567\u{7f}9abcdef", false),
            ("0123456789abcde", false),
        ] {
            assert_eq!(weak_bearer(token).is_none(), is_good, "{token:?}");
            if is_good {
                let sent = format!("Bearer {token}");
                assert!(BearerTokens::new([token]).matching(Some(&sent)).is_ok());
            }
        }
    }
}
