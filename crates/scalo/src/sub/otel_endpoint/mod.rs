// Project:   scalo
// File:      crates/scalo/src/sub/otel_endpoint/mod.rs
// Purpose:   OTLP default endpoint, protocol ports and per-signal HTTP paths
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The default OTLP endpoint, the port each protocol adds to it, and the
//! OTLP/HTTP signal path, so metrics, tracing and the OTLP transport build an
//! export URL one way.

use std::borrow::Cow;
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
use std::net::{IpAddr, SocketAddr, ToSocketAddrs};

/// Default OTLP endpoint, the one every config struct starts from. It names no
/// port, so the protocol's port applies.
pub(crate) const DEFAULT_ENDPOINT: &str = "http://localhost";

/// The OTLP gRPC port.
const GRPC_PORT: u16 = 4317;

/// The OTLP/HTTP port.
const HTTP_PORT: u16 = 4318;

/// The endpoint a protocol exports to: an `http://` endpoint naming no port
/// takes 4317 under gRPC and 4318 under HTTP.
///
/// An endpoint naming a port is used as given, and an `https://` one naming
/// none keeps 443, where hosted collectors behind a TLS gateway listen.
pub(crate) fn endpoint_for_protocol(configured: &str, protocol_is_http: bool) -> Cow<'_, str> {
    let endpoint = configured.trim();
    let Some(rest) = endpoint
        .get(..7)
        .filter(|scheme| scheme.eq_ignore_ascii_case("http://"))
        .and(endpoint.get(7..))
    else {
        return Cow::Borrowed(endpoint);
    };
    let (authority, path) = rest.split_at(rest.find(['/', '?', '#']).unwrap_or(rest.len()));
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    // An IPv6 host is bracketed, so only a colon after the bracket starts a port.
    let names_a_port = host
        .rfind(']')
        .map_or(host.contains(':'), |end| host[end..].contains(':'));
    if host.is_empty() || names_a_port {
        return Cow::Borrowed(endpoint);
    }
    let port = if protocol_is_http {
        HTTP_PORT
    } else {
        GRPC_PORT
    };
    Cow::Owned(format!("{}{authority}:{port}{path}", &endpoint[..7]))
}

/// `OTEL_EXPORTER_OTLP_<SIGNAL>_<KEY>` when set, else `OTEL_EXPORTER_OTLP_<KEY>`,
/// trimmed. A blank value is returned, as a blank endpoint turns export off.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
pub(crate) fn signal_env(signal: &str, key: &str) -> Option<String> {
    [
        format!("OTEL_EXPORTER_OTLP_{signal}_{key}"),
        format!("OTEL_EXPORTER_OTLP_{key}"),
    ]
    .into_iter()
    .find_map(|name| std::env::var(name).ok())
    .map(|value| value.trim().to_owned())
}

/// The protocol the OTLP env names for `signal`: `Some(true)` for HTTP
/// (`http/protobuf`, `http/json`, `http`), `Some(false)` for `grpc`, and
/// `None` for anything else, which keeps the configured protocol.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
pub(crate) fn env_protocol_is_http(signal: &str) -> Option<bool> {
    match signal_env(signal, "PROTOCOL")?.as_str() {
        "grpc" => Some(false),
        "http/protobuf" | "http/json" | "http" => Some(true),
        _ => None,
    }
}

/// Where the app itself receives OTLP, set before its first exporter is built.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
static OWN_LISTENERS: std::sync::OnceLock<Vec<SocketAddr>> = std::sync::OnceLock::new();

/// Record the app's own OTLP listeners. The first call holds.
#[cfg(all(
    feature = "cli-service",
    any(feature = "otel-metrics", feature = "otel-tracing")
))]
pub(crate) fn set_own_listeners(listeners: Vec<SocketAddr>) {
    let _ = OWN_LISTENERS.set(listeners);
}

/// The host and port of `endpoint`, as [`endpoint_for_protocol`] resolves it,
/// when it is one of the app's own OTLP listeners, which would send it its own
/// telemetry for ever. A path can hold a key, so it is left out.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
pub(crate) fn own_listener(endpoint: &str) -> Option<String> {
    let listeners = OWN_LISTENERS.get()?;
    reaches(endpoint, listeners).then(|| shown(endpoint))
}

/// `text` with `endpoint`, where an exporter's error quotes it, cut to what
/// [`shown`] gives. The exporter quotes it as [`append_signal_path`] builds it,
/// with the signal path before a query, or with no slash at its end.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
pub(crate) fn without_path(text: &str, endpoint: &str) -> String {
    let quoted = endpoint.trim_end_matches('/');
    if quoted.is_empty() {
        return text.to_owned();
    }
    let shown = shown(endpoint);
    ["v1/traces", "v1/metrics"]
        .iter()
        .map(|signal| append_signal_path(endpoint, signal))
        .chain([quoted.to_owned()])
        .fold(text.to_owned(), |text, url| text.replace(&url, &shown))
}

/// `endpoint` as a log line shows it: its host and port, because a path can
/// hold a key.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
pub(crate) fn shown(endpoint: &str) -> String {
    host_and_port(endpoint).map_or_else(
        || "an endpoint with no host".to_owned(),
        |(host, port)| {
            if host.contains(':') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            }
        },
    )
}

/// Resolves the host only when a listener has the endpoint's port.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
fn reaches(endpoint: &str, listeners: &[SocketAddr]) -> bool {
    let Some((host, port)) = host_and_port(endpoint) else {
        return false;
    };
    let listeners: Vec<IpAddr> = listeners
        .iter()
        .filter(|listener| listener.port() == port)
        .map(SocketAddr::ip)
        .collect();
    if listeners.is_empty() {
        return false;
    }
    let Ok(targets) = (host, port).to_socket_addrs() else {
        return false;
    };
    // A connection to `0.0.0.0` or `[::]` goes to this host's loopback.
    let to_loopback = |ip: IpAddr| match ip {
        IpAddr::V4(v4) if v4.is_unspecified() => std::net::Ipv4Addr::LOCALHOST.into(),
        IpAddr::V6(v6) if v6.is_unspecified() => std::net::Ipv6Addr::LOCALHOST.into(),
        ip => ip,
    };
    targets
        .map(|target| to_loopback(target.ip()))
        .any(|target| {
            listeners.iter().any(|listener| {
                *listener == target
                // `[::]` takes IPv4 too, and `0.0.0.0` takes nothing else.
                || (listener.is_unspecified()
                    && (listener.is_ipv6() || target.is_ipv4())
                    && is_this_host(target))
            })
        })
}

/// A host reaches its own address from that address. Connecting a UDP socket
/// picks the source and sends nothing.
#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
fn is_this_host(ip: IpAddr) -> bool {
    let any: IpAddr = match ip {
        IpAddr::V4(_) => std::net::Ipv4Addr::UNSPECIFIED.into(),
        IpAddr::V6(_) => std::net::Ipv6Addr::UNSPECIFIED.into(),
    };
    let source = || {
        let socket = std::net::UdpSocket::bind((any, 0))?;
        socket.connect((ip, GRPC_PORT))?;
        socket.local_addr()
    };
    ip.is_loopback() || source().is_ok_and(|source| source.ip() == ip)
}

#[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
fn host_and_port(endpoint: &str) -> Option<(&str, u16)> {
    // The gRPC exporters take a bare `host:port`, which `http://` is put before.
    let (scheme, rest) = endpoint.split_once("://").unwrap_or(("http", endpoint));
    let authority = rest.split(['/', '?', '#']).next()?;
    let authority = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    let default = if scheme.eq_ignore_ascii_case("https") {
        443
    } else {
        80
    };
    // An IPv6 host is bracketed, and its own colons are inside.
    let (host, port) = match authority.strip_prefix('[') {
        Some(v6) => {
            let (host, after) = v6.split_once(']')?;
            (host, after.strip_prefix(':'))
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host, Some(port)),
            None => (authority, None),
        },
    };
    let port = port.map_or(Some(default), |port| port.parse().ok())?;
    (!host.is_empty()).then_some((host, port))
}

/// Append an OTLP signal path to a base endpoint, for the HTTP protocol.
///
/// scalo's `endpoint` and `OTEL_EXPORTER_OTLP_ENDPOINT` are base URLs that each
/// signal appends its own path to, and the exporter POSTs to whatever endpoint
/// its builder is handed, unchanged. An endpoint already ending in the signal
/// path is returned as it is, so a full signal URL is never doubled and a
/// gateway can take that URL as a query parameter.
///
/// gRPC has no per-signal path, so this applies to the HTTP protocol only.
pub(crate) fn append_signal_path(endpoint: &str, signal_path: &str) -> String {
    let (base, query) = split_query(endpoint);
    let trimmed = base.trim_end_matches('/');
    if strip_signal_path(trimmed, signal_path).is_some() {
        format!("{trimmed}{query}")
    } else if strip_signal_path(query, signal_path).is_some() {
        endpoint.to_owned()
    } else {
        format!("{trimmed}/{signal_path}{query}")
    }
}

/// `endpoint` up to its query, and the query with its `?`.
pub(crate) fn split_query(endpoint: &str) -> (&str, &str) {
    endpoint.split_at(endpoint.find('?').unwrap_or(endpoint.len()))
}

/// `endpoint` up to its trailing `signal_path`, or `None` when it does not end
/// in that path: the base another signal appends its own path to.
pub(crate) fn strip_signal_path<'a>(endpoint: &'a str, signal_path: &str) -> Option<&'a str> {
    endpoint
        .trim_end_matches('/')
        .strip_suffix(signal_path)
        .filter(|base| base.ends_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Four rules per protocol: the default and an `http://` endpoint naming no
    /// port take the protocol's port, a named port is kept, and `https://`
    /// naming none keeps 443.
    #[test]
    fn each_endpoint_takes_its_port_by_protocol() {
        // (case, endpoint, under gRPC, under HTTP)
        let cases = [
            (
                "the default",
                DEFAULT_ENDPOINT,
                "http://localhost:4317",
                "http://localhost:4318",
            ),
            (
                "http naming no port",
                "http://collector",
                "http://collector:4317",
                "http://collector:4318",
            ),
            (
                "http naming no port, with a path",
                "HTTP://gateway/otlp/",
                "HTTP://gateway:4317/otlp/",
                "HTTP://gateway:4318/otlp/",
            ),
            (
                "an IPv6 host naming no port",
                "http://[::1]",
                "http://[::1]:4317",
                "http://[::1]:4318",
            ),
            (
                "a user and password naming no port",
                " http://user:pw@collector ",
                "http://user:pw@collector:4317",
                "http://user:pw@collector:4318",
            ),
            (
                "a named port, even the other protocol's",
                "http://localhost:4317",
                "http://localhost:4317",
                "http://localhost:4317",
            ),
            (
                "a named port on IPv6",
                "http://[::1]:9000",
                "http://[::1]:9000",
                "http://[::1]:9000",
            ),
            (
                "https naming no port keeps 443",
                "https://gateway.example/otlp",
                "https://gateway.example/otlp",
                "https://gateway.example/otlp",
            ),
            (
                "https naming a port",
                "https://collector:4317",
                "https://collector:4317",
                "https://collector:4317",
            ),
            ("blank", "  ", "", ""),
            ("no host", "http://", "http://", "http://"),
        ];
        for (case, endpoint, grpc, http) in cases {
            assert_eq!(endpoint_for_protocol(endpoint, false), grpc, "{case}: grpc");
            assert_eq!(endpoint_for_protocol(endpoint, true), http, "{case}: http");
        }
    }

    #[test]
    fn a_base_endpoint_gets_the_signal_path() {
        assert_eq!(
            append_signal_path("http://collector:4318", "v1/traces"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            append_signal_path("http://collector:4318/", "v1/metrics"),
            "http://collector:4318/v1/metrics"
        );
    }

    #[test]
    fn a_base_path_prefix_is_kept_and_extended() {
        // The spec appends the signal path to a base URL that carries a path of its own.
        assert_eq!(
            append_signal_path("https://gateway.example/otlp/", "v1/traces"),
            "https://gateway.example/otlp/v1/traces"
        );
    }

    #[test]
    fn an_endpoint_naming_the_signal_is_used_as_given() {
        assert_eq!(
            append_signal_path("http://collector:4318/v1/traces", "v1/traces"),
            "http://collector:4318/v1/traces"
        );
        assert_eq!(
            append_signal_path("http://collector:4318/v1/metrics/", "v1/metrics"),
            "http://collector:4318/v1/metrics"
        );
    }

    /// The exporter quotes the URL it was given, a key in its query included.
    #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
    #[test]
    fn a_quoted_signal_url_is_cut_to_its_host() {
        let endpoint = "https://gateway.example/otlp?token=s3cr3t";
        for signal in ["v1/traces", "v1/metrics"] {
            let quoted = format!("invalid '{}': no", append_signal_path(endpoint, signal));
            assert_eq!(
                without_path(&quoted, endpoint),
                "invalid 'gateway.example:443': no"
            );
        }
    }

    #[test]
    fn the_signal_path_goes_before_a_query() {
        for (endpoint, want) in [
            (
                "https://gateway.example/otlp/?tenant=a/b",
                "https://gateway.example/otlp/v1/traces?tenant=a/b",
            ),
            (
                "https://gateway.example/v1/traces?tenant=a",
                "https://gateway.example/v1/traces?tenant=a",
            ),
            (
                "https://gateway.example/forward?url=http://collector:4318/v1/traces",
                "https://gateway.example/forward?url=http://collector:4318/v1/traces",
            ),
            (
                "https://gateway.example/v1/traces/?url=http://collector:4318/v1/traces/",
                "https://gateway.example/v1/traces?url=http://collector:4318/v1/traces/",
            ),
        ] {
            assert_eq!(append_signal_path(endpoint, "v1/traces"), want);
        }
    }

    #[test]
    fn a_lookalike_suffix_is_not_the_signal_path() {
        assert_eq!(
            append_signal_path("http://collector:4318/xv1/traces", "v1/traces"),
            "http://collector:4318/xv1/traces/v1/traces"
        );
        assert_eq!(
            append_signal_path("http://collector:4318/v1/traces", "v1/metrics"),
            "http://collector:4318/v1/traces/v1/metrics"
        );
    }

    /// A log line and an exporter's quoted error show the host and port alone.
    #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
    #[test]
    fn a_shown_endpoint_leaves_out_the_path_and_credentials() {
        for (endpoint, want) in [
            (
                "https://user:pw@collector.example/v1/key",
                "collector.example:443",
            ),
            ("http://[::1]:4318/key", "[::1]:4318"),
            ("collector:4317/key", "collector:4317"),
            ("https:///key", "an endpoint with no host"),
        ] {
            assert_eq!(shown(endpoint), want);
            assert_eq!(
                without_path(&format!("invalid endpoint '{endpoint}': no"), endpoint),
                format!("invalid endpoint '{want}': no")
            );
        }
        let endpoint = "http://collector:4318/key/v1/metrics/";
        let quoted = append_signal_path(endpoint, "v1/metrics");
        assert_eq!(without_path(&quoted, endpoint), "collector:4318");
    }

    /// Loopback, and an address of this host, reach a listener on every
    /// address. Another host, port or bound address doesn't.
    #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
    #[test]
    fn an_endpoint_reaches_only_a_listener_here() {
        let every = "0.0.0.0:4317";
        let cases = [
            ("http://localhost:4317", every, true),
            ("http://127.0.0.1:4317", every, true),
            ("http://[::1]:4317/v1/metrics", "[::]:4317", true),
            ("http://127.0.0.1:4317", "[::]:4317", true),
            ("http://[::1]:4317", every, false),
            ("http://user@0.0.0.0:4317", "127.0.0.1:4317", true),
            ("http://127.0.0.1:4317", "127.0.0.1:4317", true),
            ("http://0.0.0.0:4317", "10.1.2.3:4317", false),
            ("http://127.0.0.1:4317", "10.1.2.3:4317", false),
            ("http://localhost:4318", every, false),
            ("https://localhost", every, false),
            ("https://localhost", "0.0.0.0:443", true),
            // TEST-NET-1, which no host has.
            ("http://192.0.2.1:4317", every, false),
            ("http://no-such-host.invalid:4317", every, false),
            ("not a url", every, false),
            ("localhost:4317", every, true),
        ];
        for (endpoint, listener, want) in cases {
            let listener: SocketAddr = listener.parse().unwrap();
            assert_eq!(
                reaches(endpoint, &[listener]),
                want,
                "{endpoint} to {listener}"
            );
        }
    }
}
