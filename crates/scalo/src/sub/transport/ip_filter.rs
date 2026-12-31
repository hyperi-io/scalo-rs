// Project:   scalo
// File:      crates/scalo/src/sub/transport/ip_filter.rs
// Purpose:   A listener's IP filter: allowlist or denylist of CIDRs
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::net::IpAddr;

use grippo::ip::{IpSet, IpSetError};
use serde::{Deserialize, Serialize};

use crate::transport::error::{TransportError, TransportResult};

/// Which senders a listener takes traffic from.
///
/// ```yaml
/// ip_filter:
///   mode: allowlist
///   cidrs: ["10.0.0.0/8", "fd00::/8", "192.0.2.7", "loopback"]
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct IpFilterConfig {
    /// `disabled` (default), `allowlist` or `denylist`.
    pub mode: IpFilterMode,
    /// IPv4 and IPv6 CIDRs such as `10.0.0.0/8`, bare addresses, and range
    /// names such as `private` or `loopback` (grippo's `IpSet` lists them).
    pub cidrs: Vec<String>,
}

/// How [`IpFilterConfig::cidrs`] is read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum IpFilterMode {
    /// Every sender is taken, and `cidrs` is not read.
    #[default]
    Disabled,
    /// Only a sender inside one of `cidrs` is taken.
    Allowlist,
    /// Every sender but those inside one of `cidrs` is taken.
    Denylist,
}

/// [`IpFilterConfig`] compiled into a sorted range set, one lookup per
/// connection or datagram.
pub(crate) struct IpFilter {
    /// The mode and its CIDRs, `None` when disabled.
    rule: Option<(IpFilterMode, IpSet)>,
}

impl IpFilter {
    /// Compile `config`, whose `cidrs` aren't read while it is disabled.
    ///
    /// # Errors
    ///
    /// `TransportError::Config`, naming `listener`, for an entry that is not a
    /// CIDR, an address or a range name, for a prefix length on an IPv4-mapped
    /// IPv6 address, and for an allowlist with none, which would take no sender.
    pub(crate) fn new(config: &IpFilterConfig, listener: &str) -> TransportResult<Self> {
        if config.mode == IpFilterMode::Disabled {
            return Ok(Self { rule: None });
        }
        let fail = |what: String| TransportError::Config(format!("{listener}: ip_filter: {what}"));
        if config.mode == IpFilterMode::Allowlist && config.cidrs.is_empty() {
            return Err(fail(
                "an allowlist with no cidrs takes no sender: list them, or set mode: disabled"
                    .into(),
            ));
        }
        let set = IpSet::new(config.cidrs.iter().map(|cidr| cidr.trim())).map_err(|e| {
            let index = match e {
                IpSetError::Entry { index, .. } | IpSetError::MappedPrefix { index } => index,
                _ => 0,
            };
            let cidr = config.cidrs.get(index).map_or("", String::as_str);
            fail(format!("`{cidr}`: {e}"))
        })?;
        Ok(Self {
            rule: Some((config.mode, set)),
        })
    }

    /// Whether traffic from `ip` is taken. An IPv4-mapped IPv6 address, as a
    /// dual-stack listener sees an IPv4 sender, is checked as the IPv4 one.
    #[must_use]
    pub(crate) fn admits(&self, ip: IpAddr) -> bool {
        let Some((mode, set)) = &self.rule else {
            return true;
        };
        set.contains(ip) == (*mode == IpFilterMode::Allowlist)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn filter(mode: IpFilterMode, cidrs: &[&str]) -> TransportResult<IpFilter> {
        let cidrs = cidrs.iter().map(ToString::to_string).collect();
        IpFilter::new(&IpFilterConfig { mode, cidrs }, "a listener")
    }

    /// Each mode takes the senders it should, IPv4 and IPv6, an IPv4-mapped
    /// IPv6 sender checked as its IPv4 address.
    #[test]
    fn each_mode_takes_the_senders_it_lists() {
        let cidrs = [
            "10.0.0.0/8",
            "fd00::/8",
            " 192.0.2.7/32 ",
            "198.51.100.9",
            "loopback",
        ];
        // (sender, taken by allowlist)
        let senders = [
            ("10.1.2.3", true),
            ("192.0.2.7", true),
            ("192.0.2.8", false),
            ("::ffff:10.9.9.9", true),
            ("::ffff:11.0.0.1", false),
            ("fd12::1", true),
            ("2001:db8::1", false),
            ("198.51.100.9", true),
            ("198.51.100.10", false),
            ("127.0.0.1", true),
            ("::1", true),
        ];
        let allow = filter(IpFilterMode::Allowlist, &cidrs).unwrap();
        let deny = filter(IpFilterMode::Denylist, &cidrs).unwrap();
        let off = filter(IpFilterMode::Disabled, &cidrs).unwrap();
        for (sender, listed) in senders {
            let ip: IpAddr = sender.parse().unwrap();
            assert_eq!(
                (allow.admits(ip), deny.admits(ip), off.admits(ip)),
                (listed, !listed, true),
                "{sender}"
            );
        }
    }

    /// An entry that is no CIDR, address or range name, a prefix on an
    /// IPv4-mapped address, and an allowlist with none, are refused naming the
    /// fault. A disabled filter reads none.
    #[test]
    fn a_filter_that_cannot_work_is_refused() {
        // (mode, cidrs, error text, or None when it builds)
        let cases: [(IpFilterMode, &[&str], Option<&str>); 7] = [
            (
                IpFilterMode::Allowlist,
                &[],
                Some("a listener: ip_filter: an allowlist with no cidrs"),
            ),
            (
                IpFilterMode::Allowlist,
                &["10.0.0/8"],
                Some("`10.0.0/8`: entry 0 is not a range name, an address or a network"),
            ),
            (
                IpFilterMode::Denylist,
                &["10.0.0.0/8", "::ffff:10.0.0.0/104"],
                Some("`::ffff:10.0.0.0/104`: entry 1 puts a prefix length"),
            ),
            (IpFilterMode::Denylist, &["10.0.0.1"], None),
            (IpFilterMode::Denylist, &[], None),
            (IpFilterMode::Disabled, &[], None),
            (IpFilterMode::Disabled, &["10.0.0/8"], None),
        ];
        for (mode, cidrs, want) in cases {
            let got = filter(mode, cidrs).err().map(|e| e.to_string());
            match want {
                Some(want) => assert!(
                    got.as_deref().is_some_and(|e| e.contains(want)),
                    "{mode:?} {cidrs:?}: {got:?}"
                ),
                None => assert_eq!(got, None, "{mode:?} {cidrs:?}"),
            }
        }
    }
}
