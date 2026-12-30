// Project:   scalo
// File:      crates/scalo/src/sub/tls/refusal.rs
// Purpose:   What a listener logs about a handshake that failed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A listener's log of failed handshakes.
//!
//! Each kind of failure has its own 10 s slot for a security event, so a scan
//! that fails one way doesn't hide a refused client certificate. A client with
//! nothing in common with the listener has what it offered logged, because
//! rustls says only which list failed.

use std::collections::HashMap;
use std::fmt::Debug;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use rustls::server::ClientHello;
use rustls::{CipherSuite, NamedGroup, SignatureScheme};

/// Items kept of each list a client sent, which can hold thousands.
const MAX_OFFERED: usize = 32;

/// How long an address's offer isn't logged again.
const OFFER_INTERVAL: Duration = Duration::from_hours(1);

/// Addresses logged in one [`OFFER_INTERVAL`], so a scan can't fill the log.
const OFFER_ADDRESSES: usize = 256;

/// Shortest gap between two security events for one [`Refusal`], in ms.
#[cfg(feature = "logger")]
const EVENT_INTERVAL_MS: u64 = 10_000;

/// Why a handshake failed, as far as the log needs to tell.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refusal {
    Timeout,
    /// The client offered no version, suite, group or signature we take.
    Offer,
    ClientCertificate,
    Other,
}

impl Refusal {
    pub(super) fn of(error: &std::io::Error) -> Self {
        match super::rustls_error(error) {
            Some(rustls::Error::PeerIncompatible(_)) => Self::Offer,
            Some(rustls::Error::InvalidCertificate(_) | rustls::Error::NoCertificatesPresented) => {
                Self::ClientCertificate
            }
            _ => Self::Other,
        }
    }
}

/// The lists a client sent in its hello.
#[derive(Debug)]
pub(super) struct Offer {
    suites: Vec<CipherSuite>,
    groups: Vec<NamedGroup>,
    signatures: Vec<SignatureScheme>,
}

impl Offer {
    pub(super) fn of(hello: &ClientHello<'_>) -> Self {
        fn head<T: Copy>(items: &[T]) -> Vec<T> {
            items.iter().take(MAX_OFFERED).copied().collect()
        }
        Self {
            suites: head(hello.cipher_suites()),
            groups: head(hello.named_groups().unwrap_or_default()),
            signatures: head(hello.signature_schemes()),
        }
    }
}

/// The names of `items`, a code rustls doesn't know as its number.
fn names<T: Debug>(items: &[T]) -> String {
    let names: Vec<String> = items.iter().map(|item| format!("{item:?}")).collect();
    names.join(", ")
}

/// When one listener last logged each kind of failure.
#[derive(Default)]
pub(super) struct RefusalLog {
    #[cfg(feature = "logger")]
    events: [std::sync::atomic::AtomicU64; 4],
    offers: Mutex<HashMap<IpAddr, Instant>>,
}

impl RefusalLog {
    /// Count a failed handshake, and log its security event for the first of
    /// its kind in 10 s.
    #[cfg_attr(
        not(feature = "logger"),
        expect(clippy::unused_self, reason = "the slots are the logger's")
    )]
    pub(super) fn record(&self, refusal: Refusal, peer: Option<SocketAddr>, detail: &str) {
        tracing::debug!(peer = ?peer, ?refusal, error = detail, "TLS handshake failed");
        #[cfg(feature = "metrics-core")]
        {
            let reason = match refusal {
                Refusal::Timeout => "timeout",
                Refusal::Offer | Refusal::ClientCertificate | Refusal::Other => "error",
            };
            metrics::counter!("tls_handshake_failures_total", "reason" => reason).increment(1);
        }
        #[cfg(feature = "logger")]
        if crate::logger::log_debounced(&self.events[refusal as usize], EVENT_INTERVAL_MS) {
            crate::logger::security::tls_event(
                "handshake",
                crate::logger::security::SecurityOutcome::Failure,
                Some(detail),
                peer.map(|p| p.ip()),
            );
        }
    }

    /// Log what `peer` offered, once an hour for each address.
    pub(super) fn log_offer(&self, connection: &str, peer: SocketAddr, offer: &Offer, why: &str) {
        if !self.admits(peer.ip(), Instant::now()) {
            return;
        }
        tracing::warn!(
            connection,
            peer = %peer.ip(),
            reason = why,
            cipher_suites = names(&offer.suites),
            groups = names(&offer.groups),
            signatures = names(&offer.signatures),
            "TLS client offers nothing this listener accepts"
        );
    }

    fn admits(&self, address: IpAddr, now: Instant) -> bool {
        let mut logged = self.offers.lock().unwrap_or_else(PoisonError::into_inner);
        let is_recent = |at: &Instant| now.saturating_duration_since(*at) < OFFER_INTERVAL;
        if logged.get(&address).is_some_and(is_recent) {
            return false;
        }
        if logged.len() >= OFFER_ADDRESSES {
            logged.retain(|_, at| is_recent(at));
            if logged.len() >= OFFER_ADDRESSES {
                return false;
            }
        }
        logged.insert(address, now);
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An address is logged once an hour, and a scan from many stops at the cap
    /// until the hour is over.
    #[test]
    fn an_offer_is_logged_once_an_hour_an_address_up_to_a_cap() {
        let log = RefusalLog::default();
        let start = Instant::now();
        let address = |n: usize| IpAddr::from(u32::try_from(n).unwrap().to_be_bytes());
        for n in 0..OFFER_ADDRESSES {
            assert!(log.admits(address(n), start), "{n}");
            assert!(!log.admits(address(n), start), "{n} again");
        }
        assert!(!log.admits(address(OFFER_ADDRESSES), start), "over the cap");
        let later = start + OFFER_INTERVAL;
        assert!(log.admits(address(OFFER_ADDRESSES), later));
        assert!(log.admits(address(0), later), "an hour on");
    }
}
