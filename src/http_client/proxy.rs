// Project:   scalo
// File:      src/http_client/proxy.rs
// Purpose:   The machine's proxy for HttpClient, with loopback always direct
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The proxy `HttpClient` takes from the machine, picked as reqwest picks it
//! by default except that a loopback target is never proxied.

use base64::Engine as _;
use hyper_util::client::proxy::matcher::{Intercept, Matcher};

/// `builder` routed by the machine's proxy: `HTTPS_PROXY`, `HTTP_PROXY`,
/// `ALL_PROXY` and `NO_PROXY`, read once here.
pub(super) fn machine_proxy(builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
    let matcher = Matcher::from_system();
    builder.proxy(reqwest::Proxy::custom(move |url| proxy_for(&matcher, url)))
}

/// The proxy URL `matcher` picks for a request to `url`, credentials in it, or
/// none for a loopback target.
fn proxy_for(matcher: &Matcher, url: &reqwest::Url) -> Option<reqwest::Url> {
    if is_loopback(url.host_str()?) {
        return None;
    }
    let target = url.as_str().parse().ok()?;
    let picked = matcher.intercept(&target)?;
    let mut proxy = reqwest::Url::parse(&picked.uri().to_string()).ok()?;
    if let Some((user, password)) = credentials(&picked) {
        // Neither setter fails on a URL with a host, and a credential left off
        // gets a 407 from the proxy, never a direct connection.
        proxy.set_username(&user).ok();
        proxy.set_password(Some(&password)).ok();
    }
    Some(proxy)
}

/// The proxy's user and password. The matcher keeps an http proxy's as a
/// `Basic` header value and a socks proxy's as they were written.
fn credentials(picked: &Intercept) -> Option<(String, String)> {
    if let Some((user, password)) = picked.raw_auth() {
        return Some((user.to_string(), password.to_string()));
    }
    let header = picked.basic_auth()?.to_str().ok()?;
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(header.strip_prefix("Basic ")?)
        .ok()?;
    let (user, password) = std::str::from_utf8(&decoded).ok()?.split_once(':')?;
    Some((user.to_string(), password.to_string()))
}

/// Whether `host` is `localhost` or an address in 127.0.0.0/8 or `::1`.
fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_is_localhost_and_the_loopback_addresses() {
        for (host, loopback) in [
            ("127.0.0.1", true),
            ("127.9.9.9", true),
            ("[::1]", true),
            ("::1", true),
            ("[::ffff:127.0.0.1]", true),
            ("localhost", true),
            ("LocalHost", true),
            ("128.0.0.1", false),
            ("10.0.0.1", false),
            ("0.0.0.0", false),
            ("[::2]", false),
            ("[::ffff:10.0.0.1]", false),
            ("localhost.example", false),
            ("notlocalhost", false),
            ("a.example", false),
        ] {
            assert_eq!(is_loopback(host), loopback, "{host}");
        }
    }

    /// What reqwest reads back from the URL handed to it is the proxy and the
    /// credentials the matcher picked, whatever characters the credentials hold.
    #[test]
    fn the_matchers_pick_reaches_reqwest_with_its_credentials() {
        let matcher = Matcher::builder()
            .http("http://us%3Aer:p%40ss%25@proxy.example:3128")
            .https("socks5h://sock:pw@socks.example:1080")
            .no("skip.example")
            .build();
        // (target, goes through the matcher's proxy)
        for (target, proxied) in [
            ("http://a.example/", true),
            ("https://a.example/", true),
            ("http://skip.example/", false),
            ("http://127.0.0.1:9/", false),
            ("http://localhost/", false),
            ("http://[::1]:9/", false),
        ] {
            let picked = proxy_for(&matcher, &reqwest::Url::parse(target).unwrap());
            assert_eq!(picked.is_some(), proxied, "{target}");
            let Some(picked) = picked else { continue };

            let wanted = matcher.intercept(&target.parse().unwrap()).unwrap();
            let read = Matcher::builder()
                .all(picked.as_str())
                .build()
                .intercept(&target.parse().unwrap())
                .unwrap();
            assert!(
                wanted.basic_auth().is_some() || wanted.raw_auth().is_some(),
                "{target}: the test proxies carry credentials"
            );
            assert_eq!(read.uri(), wanted.uri(), "{target}");
            assert_eq!(read.basic_auth(), wanted.basic_auth(), "{target}");
            assert_eq!(read.raw_auth(), wanted.raw_auth(), "{target}");
        }
    }
}
