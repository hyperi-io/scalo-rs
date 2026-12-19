// Project:   scalo
// File:      src/transport/http/receive_auth.rs
// Purpose:   Inbound credential check for the HTTP receive side
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `recv_auth`: how the receive side checks the credential a POST carries.

use serde::{Deserialize, Serialize};

use crate::sensitive::SensitiveString;

fn default_signature_header() -> String {
    "X-Signature".to_string()
}

fn default_timestamp_header() -> String {
    "X-Timestamp".to_string()
}

/// Shortest token or secret `compile` accepts.
#[cfg(feature = "http-server")]
const MIN_CREDENTIAL_BYTES: usize = 16;

fn default_tolerance_secs() -> u64 {
    300
}

/// The credential the receive side requires on each POST, checked in constant
/// time. A refused request is answered 401 and counted in
/// `auth_failures_total{reason}`, with an `auth.failure` security event.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HttpReceiveAuth {
    /// Any POST is taken.
    #[default]
    None,
    /// `Authorization: Bearer <token>` with one of `tokens`.
    Bearer {
        /// The accepted tokens, so a token can rotate with both live.
        tokens: Vec<SensitiveString>,
    },
    /// An HMAC-SHA256 over `<timestamp>.<body>`, the body as it travels
    /// (compressed, when it is). See
    /// [`SignedRequest`](crate::http_server::inbound::SignedRequest).
    SignedRequest {
        /// The shared secret.
        secret: SensitiveString,
        /// Header carrying the signature, hex or base64, `sha256=` optional.
        /// Default `X-Signature`.
        #[serde(default = "default_signature_header")]
        signature_header: String,
        /// Header carrying the timestamp, Unix seconds. Default `X-Timestamp`.
        #[serde(default = "default_timestamp_header")]
        timestamp_header: String,
        /// How far the timestamp may be from now, either side, in seconds.
        /// Default 300.
        #[serde(default = "default_tolerance_secs")]
        tolerance_secs: u64,
    },
}

/// A compiled `recv_auth`, built once at construction.
#[cfg(feature = "http-server")]
pub(super) enum ReceiveCheck {
    Bearer(crate::http_server::inbound::BearerTokens),
    Signed {
        verifier: Box<crate::http_server::inbound::SignedRequest>,
        signature: axum::http::HeaderName,
        timestamp: axum::http::HeaderName,
    },
}

#[cfg(feature = "http-server")]
impl HttpReceiveAuth {
    /// The check for this setting, `None` for [`HttpReceiveAuth::None`].
    pub(super) fn compile(&self) -> super::TransportResult<Option<std::sync::Arc<ReceiveCheck>>> {
        use super::TransportError;
        use crate::http_server::inbound::{BearerTokens, SignedRequest};

        let refused = |what: &str| TransportError::Config(format!("HTTP recv_auth: {what}"));
        let strong = |credential: &SensitiveString, what: &str| {
            let text = credential.expose();
            if text == crate::sensitive::REDACTED {
                Err(refused(&format!(
                    "{what} is the redacted placeholder, not a credential"
                )))
            } else if text.len() < MIN_CREDENTIAL_BYTES {
                Err(refused(&format!(
                    "{what} is under {MIN_CREDENTIAL_BYTES} bytes, too short to resist guessing"
                )))
            } else {
                Ok(())
            }
        };
        let check = match self {
            Self::None => return Ok(None),
            Self::Bearer { tokens } => {
                for token in tokens {
                    strong(token, "a bearer token")?;
                }
                if tokens.is_empty() {
                    return Err(refused("bearer needs at least one token"));
                }
                ReceiveCheck::Bearer(BearerTokens::new(
                    tokens.iter().map(SensitiveString::expose),
                ))
            }
            Self::SignedRequest {
                secret,
                signature_header,
                timestamp_header,
                tolerance_secs,
            } => {
                strong(secret, "the secret")?;
                if *tolerance_secs == 0 {
                    return Err(refused("tolerance_secs must be at least 1"));
                }
                let header = |name: &str| {
                    axum::http::HeaderName::from_bytes(name.as_bytes())
                        .map_err(|_| refused(&format!("{name:?} is not a header name")))
                };
                ReceiveCheck::Signed {
                    verifier: Box::new(SignedRequest::new(
                        secret.expose().as_bytes(),
                        std::time::Duration::from_secs(*tolerance_secs),
                    )),
                    signature: header(signature_header)?,
                    timestamp: header(timestamp_header)?,
                }
            }
        };
        Ok(Some(std::sync::Arc::new(check)))
    }
}

#[cfg(feature = "http-server")]
impl ReceiveCheck {
    /// Whether a refusal names its scheme in `WWW-Authenticate`: a bearer
    /// caller can act on the challenge, a signing caller can't.
    pub(super) fn challenges(&self) -> bool {
        matches!(self, Self::Bearer(_))
    }

    /// Whether the check reads the body, so the request line and headers are
    /// kept for it.
    pub(super) fn needs_body(&self) -> bool {
        matches!(self, Self::Signed { .. })
    }

    /// The checks that need no body, run before one is read or any budget
    /// is reserved.
    pub(super) fn before_body(
        &self,
        headers: &axum::http::HeaderMap,
    ) -> Result<(), crate::http_server::inbound::Rejection> {
        match self {
            Self::Bearer(tokens) => {
                tokens.verify(header_text(headers, &axum::http::header::AUTHORIZATION)?)
            }
            Self::Signed {
                verifier,
                signature,
                timestamp,
            } => verifier.pre_check(
                header_text(headers, signature)?,
                header_text(headers, timestamp)?,
            ),
        }
    }

    /// The checks over the request and the body as it arrived. `path` is the
    /// request target as received, before percent-decoding, without its query.
    pub(super) fn with_body(
        &self,
        headers: &axum::http::HeaderMap,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<(), crate::http_server::inbound::Rejection> {
        match self {
            Self::Bearer(_) => Ok(()),
            Self::Signed {
                verifier,
                signature,
                timestamp,
            } => verifier.verify(
                header_text(headers, signature)?,
                header_text(headers, timestamp)?,
                method,
                path,
                body,
            ),
        }
    }
}

/// A header's text: `None` when absent, and malformed when it is not text.
#[cfg(feature = "http-server")]
fn header_text<'a>(
    headers: &'a axum::http::HeaderMap,
    name: &axum::http::HeaderName,
) -> Result<Option<&'a str>, crate::http_server::inbound::Rejection> {
    headers
        .get(name)
        .map(|value| {
            value
                .to_str()
                .map_err(|_| crate::http_server::inbound::Rejection::Malformed)
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recv_auth_reads_from_config() {
        let bearer: HttpReceiveAuth =
            serde_json::from_str(r#"{"type":"bearer","tokens":["a","b"]}"#).unwrap();
        assert_eq!(
            bearer,
            HttpReceiveAuth::Bearer {
                tokens: vec!["a".into(), "b".into()]
            }
        );
        let signed: HttpReceiveAuth =
            serde_json::from_str(r#"{"type":"signed_request","secret":"s"}"#).unwrap();
        assert_eq!(
            signed,
            HttpReceiveAuth::SignedRequest {
                secret: "s".into(),
                signature_header: "X-Signature".into(),
                timestamp_header: "X-Timestamp".into(),
                tolerance_secs: 300,
            }
        );
        assert_eq!(
            serde_json::from_str::<HttpReceiveAuth>(r#"{"type":"none"}"#).unwrap(),
            HttpReceiveAuth::None
        );
    }

    #[test]
    fn debug_never_prints_a_secret() {
        let shown = format!(
            "{:?} {:?}",
            HttpReceiveAuth::Bearer {
                tokens: vec!["tok-123".into()]
            },
            HttpReceiveAuth::SignedRequest {
                secret: "sec-456".into(),
                signature_header: default_signature_header(),
                timestamp_header: default_timestamp_header(),
                tolerance_secs: 300,
            }
        );
        assert!(
            !shown.contains("tok-123") && !shown.contains("sec-456"),
            "{shown}"
        );
    }

    #[cfg(feature = "http-server")]
    #[test]
    fn compile_refuses_a_setting_that_admits_everyone_or_no_one() {
        let signed =
            |secret: &str, header: &str, tolerance_secs: u64| HttpReceiveAuth::SignedRequest {
                secret: secret.into(),
                signature_header: header.into(),
                timestamp_header: default_timestamp_header(),
                tolerance_secs,
            };
        let bearer = |token: &str| HttpReceiveAuth::Bearer {
            tokens: vec![token.into()],
        };
        let good = "0123456789abcdef";
        let cases = [
            (
                "no tokens",
                HttpReceiveAuth::Bearer { tokens: vec![] },
                "at least one",
            ),
            ("blank token", bearer(""), "under 16 bytes"),
            ("short token", bearer("0123456789abcde"), "under 16 bytes"),
            (
                "redacted token",
                bearer(crate::sensitive::REDACTED),
                "redacted placeholder",
            ),
            (
                "one weak token among good ones",
                HttpReceiveAuth::Bearer {
                    tokens: vec![good.into(), "short".into()],
                },
                "under 16 bytes",
            ),
            (
                "blank secret",
                signed("", "X-Signature", 300),
                "under 16 bytes",
            ),
            (
                "short secret",
                signed("0123456789abcde", "X-Signature", 300),
                "under 16 bytes",
            ),
            (
                "redacted secret",
                signed(crate::sensitive::REDACTED, "X-Signature", 300),
                "redacted placeholder",
            ),
            (
                "zero tolerance",
                signed(good, "X-Signature", 0),
                "at least 1",
            ),
            (
                "bad header",
                signed(good, "not a header", 300),
                "not a header name",
            ),
        ];
        for (name, setting, want) in cases {
            let err = setting.compile().err().unwrap_or_else(|| panic!("{name}"));
            let shown = err.to_string();
            assert!(shown.contains(want), "{name}: {shown}");
            assert!(
                !shown.contains(good),
                "{name}: the error shows a credential"
            );
        }
        assert!(HttpReceiveAuth::None.compile().unwrap().is_none());
        assert!(bearer(good).compile().unwrap().is_some());
        assert!(
            signed(good, "X-Signature", 300)
                .compile()
                .unwrap()
                .is_some()
        );
    }

    /// A header that is not text is malformed, not missing, and a signed
    /// request fails its timestamp and signature checks before any body.
    #[cfg(feature = "http-server")]
    #[test]
    fn before_body_reads_headers_strictly() {
        use crate::http_server::inbound::Rejection;
        use axum::http::{HeaderMap, HeaderValue};

        let bearer = HttpReceiveAuth::Bearer {
            tokens: vec!["0123456789abcdef".into()],
        }
        .compile()
        .unwrap()
        .unwrap();
        let signed = HttpReceiveAuth::SignedRequest {
            secret: "testtesttesttest".into(),
            signature_header: default_signature_header(),
            timestamp_header: default_timestamp_header(),
            tolerance_secs: 300,
        }
        .compile()
        .unwrap()
        .unwrap();
        let now = (crate::clock::epoch_millis() / 1000).to_string();
        let stale = (crate::clock::epoch_millis() / 1000 - 3600).to_string();
        let headers = |pairs: &[(&'static str, HeaderValue)]| {
            let mut map = HeaderMap::new();
            for (name, value) in pairs {
                map.insert(*name, value.clone());
            }
            map
        };
        let binary = HeaderValue::from_bytes(b"Bearer \xff\xfe").unwrap();
        let text = |t: &str| HeaderValue::from_str(t).unwrap();

        let cases: Vec<(&str, &ReceiveCheck, HeaderMap, Result<(), Rejection>)> = vec![
            (
                "bearer, no header",
                &bearer,
                headers(&[]),
                Err(Rejection::Missing),
            ),
            (
                "bearer, header not text",
                &bearer,
                headers(&[("authorization", binary.clone())]),
                Err(Rejection::Malformed),
            ),
            (
                "bearer, wrong token",
                &bearer,
                headers(&[("authorization", text("Bearer 0123456789abcdeX"))]),
                Err(Rejection::InvalidToken),
            ),
            (
                "signed, no signature",
                &signed,
                headers(&[("x-timestamp", text(&now))]),
                Err(Rejection::Missing),
            ),
            (
                "signed, no timestamp",
                &signed,
                headers(&[("x-signature", text("00"))]),
                Err(Rejection::Missing),
            ),
            (
                "signed, timestamp not a number",
                &signed,
                headers(&[("x-signature", text("00")), ("x-timestamp", text("noon"))]),
                Err(Rejection::Malformed),
            ),
            (
                "signed, timestamp not text",
                &signed,
                headers(&[("x-signature", text("00")), ("x-timestamp", binary)]),
                Err(Rejection::Malformed),
            ),
            (
                "signed, stale",
                &signed,
                headers(&[("x-signature", text("00")), ("x-timestamp", text(&stale))]),
                Err(Rejection::Expired),
            ),
            (
                "signed, fresh (the tag waits for the body)",
                &signed,
                headers(&[("x-signature", text("00")), ("x-timestamp", text(&now))]),
                Ok(()),
            ),
        ];
        for (name, check, map, want) in cases {
            assert_eq!(check.before_body(&map), want, "{name}");
        }
        assert!(bearer.challenges() && !signed.challenges());
        assert!(!bearer.needs_body() && signed.needs_body());
    }
}
