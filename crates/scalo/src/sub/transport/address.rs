// Project:   scalo
// File:      crates/scalo/src/sub/transport/address.rs
// Purpose:   The host and port of an address to send to
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::net::SocketAddrV6;

/// The host and the port of `host:port` or `[v6]:port`.
pub(super) fn split(address: &str) -> Option<(&str, u16)> {
    let (host, port) = match address.strip_prefix('[') {
        // A lookup takes nothing else in brackets.
        Some(rest) if address.parse::<SocketAddrV6>().is_ok() => rest.split_once("]:")?,
        Some(_) => return None,
        None => address
            .rsplit_once(':')
            .filter(|(host, _)| !host.contains(':'))?,
    };
    // `parse` takes a `+` too, which a lookup doesn't.
    let is_number = port.bytes().all(|byte| byte.is_ascii_digit());
    let port = port.parse().ok().filter(|_| is_number)?;
    (!host.is_empty()).then_some((host, port))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_is_a_host_and_a_port() {
        for (address, want) in [
            ("host:7400", Some(("host", 7400))),
            ("10.0.0.1:0", Some(("10.0.0.1", 0))),
            ("[::1]:7400", Some(("::1", 7400))),
            ("::1", None),
            ("::1:7400", None),
            ("[::1:7400", None),
            ("[::1]", None),
            ("[]:7400", None),
            ("[[::1]]:7400", None),
            ("[::1]]:7400", None),
            ("[host]:7400", None),
            ("host:+7400", None),
            ("[::1]:+7400", None),
            (":7400", None),
            ("host", None),
            ("host:", None),
            ("host:70000", None),
            ("", None),
        ] {
            assert_eq!(split(address), want, "{address}");
        }
    }
}
