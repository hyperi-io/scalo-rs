// Project:   scalo
// File:      crates/scalo/src/sub/http_client/secure_url.rs
// Purpose:   Refuse a plaintext HTTP endpoint off loopback
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The guard a service puts on an endpoint it will send a credential or a
//! record to.

/// Why [`require_secure_url`] refused an endpoint.
///
/// Neither variant holds the URL: a credential placed in the query or the
/// userinfo is inside it, so the caller names the endpoint itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InsecureEndpoint {
    /// The string does not parse as a URL.
    #[error("not a URL")]
    NotAUrl,

    /// The URL is neither `https` nor `http` to a loopback address.
    #[error("must be https, or http to a loopback address")]
    Plaintext,
}

/// Accept an `https` URL, or an `http` one whose host is loopback
/// (`localhost`, 127.0.0.0/8 or `::1`), so a test fixture needs no certificate.
///
/// `allow_insecure` accepts any URL that parses, for the audited case such as
/// mesh-encrypted in-cluster traffic.
///
/// # Errors
///
/// [`InsecureEndpoint::NotAUrl`] when `url` does not parse, and
/// [`InsecureEndpoint::Plaintext`] for a non-`https` URL off loopback while
/// `allow_insecure` is `false`.
pub fn require_secure_url(url: &str, allow_insecure: bool) -> Result<(), InsecureEndpoint> {
    let parsed = reqwest::Url::parse(url).map_err(|_| InsecureEndpoint::NotAUrl)?;
    let accepted = match parsed.scheme() {
        "https" => true,
        "http" => parsed.host_str().is_some_and(crate::loopback::is_loopback),
        _ => false,
    };
    if accepted || allow_insecure {
        return Ok(());
    }
    Err(InsecureEndpoint::Plaintext)
}

#[cfg(test)]
mod tests {
    use super::{InsecureEndpoint, require_secure_url};

    #[test]
    fn plaintext_is_refused_off_loopback_unless_opted_in() {
        for (url, allow_insecure, expected) in [
            ("https://idp.example/token", false, Ok(())),
            ("http://127.0.0.1:8080/token", false, Ok(())),
            ("http://localhost/token", false, Ok(())),
            ("http://[::1]:8080/token", false, Ok(())),
            (
                "http://idp.example/token",
                false,
                Err(InsecureEndpoint::Plaintext),
            ),
            (
                "http://10.0.0.1/token",
                false,
                Err(InsecureEndpoint::Plaintext),
            ),
            (
                "http://localhost.example/token",
                false,
                Err(InsecureEndpoint::Plaintext),
            ),
            (
                "ftp://localhost/token",
                false,
                Err(InsecureEndpoint::Plaintext),
            ),
            ("http://idp.example/token", true, Ok(())),
            ("ftp://localhost/token", true, Ok(())),
            ("idp.example/token", false, Err(InsecureEndpoint::NotAUrl)),
            ("idp.example/token", true, Err(InsecureEndpoint::NotAUrl)),
            ("", false, Err(InsecureEndpoint::NotAUrl)),
        ] {
            assert_eq!(require_secure_url(url, allow_insecure), expected, "{url}");
        }
    }
}
