// Project:   scalo
// File:      src/tls/origins.rs
// Purpose:   The origins an HTTP client with a TLS exception may reach
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! An origin is a URL's scheme, host and port, written `scheme://host[:port]`
//! with the host in lower case and the scheme's default port left out. A
//! client carrying a TLS exception reaches only the origins its config names,
//! so a request or redirect anywhere else fails before it connects.
//! `tests/fixtures/crypto_profiles_parity.json` holds the cases under
//! `http_origins`.

use std::sync::Arc;

use reqwest::Url;
use reqwest::redirect::Policy;

/// A request or redirect to an origin outside the client's.
#[derive(Debug, Clone, thiserror::Error)]
#[error("{0} is not one of the client's origins")]
pub(crate) struct OriginRefused(pub(crate) String);

/// The origins a client may reach.
#[derive(Debug, Clone)]
pub(crate) struct Origins(Arc<[String]>);

impl Origins {
    /// The origins of `urls`.
    ///
    /// # Errors
    ///
    /// Text naming the first entry that isn't an `http` or `https` URL.
    pub(crate) fn parse<'a>(urls: impl IntoIterator<Item = &'a str>) -> Result<Self, String> {
        let origins: Arc<[String]> = urls
            .into_iter()
            .map(|url| {
                Url::parse(url)
                    .ok()
                    .filter(|parsed| matches!(parsed.scheme(), "http" | "https"))
                    .map(|parsed| origin(&parsed))
                    .ok_or_else(|| format!("origins: `{url}` is not an http or https URL"))
            })
            .collect::<Result<_, String>>()?;
        Ok(Self(origins))
    }

    /// Whether `url` is on one of the origins.
    ///
    /// # Errors
    ///
    /// [`OriginRefused`], naming the origin and never the path or query.
    pub(crate) fn check(&self, url: &Url) -> Result<(), OriginRefused> {
        let wanted = origin(url);
        if self.0.contains(&wanted) {
            Ok(())
        } else {
            Err(OriginRefused(wanted))
        }
    }

    /// `inner`, with a hop to any other origin failing first.
    pub(crate) fn redirects(&self, inner: Policy) -> Policy {
        let origins = self.clone();
        Policy::custom(move |attempt| match origins.check(attempt.url()) {
            Ok(()) => inner.redirect(attempt),
            Err(refused) => attempt.error(refused),
        })
    }
}

/// `url`'s origin. A URL with no host, such as `data:`, gives `null`, which no
/// configured origin is.
fn origin(url: &Url) -> String {
    url.origin().ascii_serialization()
}

#[cfg(all(test, feature = "serde_json"))]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    /// (configured, request URL, its origin, admitted)
    const CASES: &[(&[&str], &str, &str, bool)] = &[
        (
            &["https://api.example.com"],
            "https://api.example.com/v1/x?token=t",
            "https://api.example.com",
            true,
        ),
        (
            &["https://api.example.com"],
            "https://API.Example.COM:443/v1",
            "https://api.example.com",
            true,
        ),
        (
            &["https://api.example.com:443/base/"],
            "https://api.example.com/other",
            "https://api.example.com",
            true,
        ),
        (
            &["https://user:pw@api.example.com"],
            "https://api.example.com/",
            "https://api.example.com",
            true,
        ),
        (
            &["http://api.example.com:80"],
            "http://api.example.com/",
            "http://api.example.com",
            true,
        ),
        (
            &["https://api.example.com"],
            "http://api.example.com/",
            "http://api.example.com",
            false,
        ),
        (
            &["https://api.example.com"],
            "https://api.example.com:8443/",
            "https://api.example.com:8443",
            false,
        ),
        (
            &["https://api.example.com"],
            "https://other.example.com/",
            "https://other.example.com",
            false,
        ),
        (
            &["https://api.example.com"],
            "https://api.example.com.evil.test/",
            "https://api.example.com.evil.test",
            false,
        ),
        (
            &["https://a.example", "https://b.example:8443"],
            "https://b.example:8443/x",
            "https://b.example:8443",
            true,
        ),
        (
            &["https://a.example", "https://b.example:8443"],
            "https://b.example/x",
            "https://b.example",
            false,
        ),
        (
            &["https://xn--bcher-kva.example"],
            "https://Bücher.example/",
            "https://xn--bcher-kva.example",
            true,
        ),
        (
            &["https://[::1]"],
            "https://[::1]:443/x",
            "https://[::1]",
            true,
        ),
        (
            &["https://api.example.com"],
            "https://api.example.com./",
            "https://api.example.com.",
            false,
        ),
        (
            &["https://api.example.com"],
            "HTTPS://api.example.com",
            "https://api.example.com",
            true,
        ),
        (
            &["https://api.example.com"],
            "https://api.example.com:/",
            "https://api.example.com",
            true,
        ),
    ];

    /// Configured entries that fail the load.
    const INVALID: &[&str] = &[
        "api.example.com",
        "ftp://files.example.com",
        "data:text/plain,x",
    ];

    fn generated() -> Value {
        let cases: Vec<Value> = CASES
            .iter()
            .map(|(configured, url, origin, admitted)| {
                json!({"origins": configured, "url": url, "origin": origin, "admitted": admitted})
            })
            .collect();
        json!({
            "refused": OriginRefused("<origin>".to_string()).to_string(),
            "invalid": "origins: `<url>` is not an http or https URL",
            "invalid_cases": INVALID,
            "cases": cases,
        })
    }

    #[test]
    fn each_url_is_admitted_or_refused_by_its_origin() {
        for (configured, url, want, admitted) in CASES {
            let origins = Origins::parse(configured.iter().copied()).unwrap();
            let parsed = Url::parse(url).unwrap();
            assert_eq!(origin(&parsed), *want);
            match origins.check(&parsed) {
                Ok(()) => assert!(admitted, "{configured:?} admitted {url}"),
                Err(refused) => {
                    assert!(!admitted, "{configured:?} refused {url}");
                    assert_eq!(
                        refused.to_string(),
                        format!("{want} is not one of the client's origins")
                    );
                }
            }
        }
        for url in INVALID {
            assert_eq!(
                Origins::parse([*url]).unwrap_err(),
                format!("origins: `{url}` is not an http or https URL")
            );
        }
    }

    #[test]
    fn the_cases_match_the_shared_fixture() {
        let fixture: Value = serde_json::from_str(include_str!(
            "../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        assert_eq!(
            fixture["http_origins"],
            generated(),
            "the fixture's http_origins differ from the code's:\n{}",
            serde_json::to_string_pretty(&generated()).unwrap()
        );
    }
}
