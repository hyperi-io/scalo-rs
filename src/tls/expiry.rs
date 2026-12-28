// Project:   scalo
// File:      src/tls/expiry.rs
// Purpose:   When a listener's certificates expire, as a gauge and a daily warning
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! When a listener's certificates expire.
//!
//! The gauge has one series for the chain served and one for the client CAs,
//! each the earliest expiry among them. A series for each certificate would
//! outlive a renewal and report the old one as expired.

use std::sync::{Mutex, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use rustls_pki_types::CertificateDer;
use sha2::Digest as _;

const DAY: i64 = 24 * 60 * 60;

/// How long before an expiry the daily warning starts.
const WARN_FROM: i64 = 30 * DAY;

/// What a certificate does for the listener.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Role {
    /// The chain the listener serves.
    Server,
    /// The CAs a client certificate is checked against.
    ClientCa,
}

impl Role {
    const ALL: [Self; 2] = [Self::Server, Self::ClientCa];

    fn label(self) -> &'static str {
        match self {
            Self::Server => "server",
            Self::ClientCa => "client_ca",
        }
    }
}

/// One certificate's expiry, in seconds since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Expiry {
    at: i64,
    subject: String,
    /// The first 4 bytes of its SHA-256, as hex.
    sha256: String,
}

impl Expiry {
    fn of(cert: &CertificateDer<'_>) -> Option<Self> {
        let (_, parsed) = x509_parser::parse_x509_certificate(cert).ok()?;
        let digest = sha2::Sha256::digest(cert);
        Some(Self {
            at: parsed.validity().not_after.timestamp(),
            subject: parsed.subject().to_string(),
            sha256: format!("{:08x}", u32::from_be_bytes(*digest.first_chunk()?)),
        })
    }
}

/// The certificates in one [`Role`], the first to expire first.
#[derive(Debug, Default)]
struct Held {
    expiries: Vec<Expiry>,
    /// When the last warning was, and the certificates it was about.
    warned: Option<(i64, Vec<Expiry>)>,
}

impl Held {
    /// Hold these instead.
    fn replace(&mut self, mut expiries: Vec<Expiry>) {
        expiries.sort_by_key(|e| e.at);
        self.expiries = expiries;
    }

    /// The first to expire and how many are within [`WARN_FROM`], when a
    /// warning is due at `now`: a day after the last, or for one that wasn't in
    /// it.
    fn warning(&mut self, now: i64) -> Option<(&Expiry, usize)> {
        let near = |e: &&Expiry| e.at.saturating_sub(now) < WARN_FROM;
        let near: Vec<Expiry> = self.expiries.iter().take_while(near).cloned().collect();
        // A warning from after `now` was before the clock was set back.
        let is_told = self.warned.as_ref().is_some_and(|(at, told)| {
            (0..DAY).contains(&now.saturating_sub(*at)) && near.iter().all(|e| told.contains(e))
        });
        if near.is_empty() || is_told {
            return None;
        }
        let count = near.len();
        self.warned = Some((now, near));
        self.expiries.first().map(|first| (first, count))
    }
}

/// The expiries of one listener's certificates.
#[derive(Debug)]
pub(super) struct ExpiryWatch {
    listener: String,
    held: Mutex<[Held; 2]>,
}

impl ExpiryWatch {
    pub(super) fn new(listener: Option<&str>) -> Self {
        Self {
            listener: listener.unwrap_or_default().to_string(),
            held: Mutex::default(),
        }
    }

    /// Replaces the certificates held for `role`. The next
    /// [`report`](Self::report) warns about one it hasn't yet.
    pub(super) fn hold(&self, role: Role, certs: &[CertificateDer<'_>]) {
        let expiries: Vec<Expiry> = certs.iter().filter_map(Expiry::of).collect();
        let unread = certs.len() - expiries.len();
        if unread > 0 {
            tracing::warn!(
                listener = self.listener,
                role = role.label(),
                unread,
                "Can't read when a TLS certificate expires"
            );
        }
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        if expiries.is_empty() {
            // Under the lock, so a report can't put the last certificate's date back.
            self.publish(role, f64::NAN);
        }
        held[role as usize].replace(expiries);
    }

    #[cfg_attr(
        not(feature = "metrics-core"),
        expect(clippy::unused_self, reason = "the listener labels the gauge")
    )]
    fn publish(&self, role: Role, at: f64) {
        #[cfg(feature = "metrics-core")]
        metrics::gauge!(
            "tls_certificate_expiry_timestamp_seconds",
            "listener" => self.listener.clone(),
            "certificate" => role.label()
        )
        .set(at);
        #[cfg(not(feature = "metrics-core"))]
        let _ = (role, at);
    }

    /// Sets the gauge, and warns once a day about a certificate within 30 days
    /// of its expiry or past it.
    pub(super) fn report(&self, now: SystemTime) {
        let now = now.duration_since(UNIX_EPOCH).map_or(0, |since| {
            i64::try_from(since.as_secs()).unwrap_or(i64::MAX)
        });
        let mut held = self.held.lock().unwrap_or_else(PoisonError::into_inner);
        for role in Role::ALL {
            let held = &mut held[role as usize];
            if let Some(first) = held.expiries.first() {
                self.publish(role, first.at as f64);
            }
            if let Some((first, count)) = held.warning(now) {
                let days_left = first.at.saturating_sub(now).div_euclid(DAY);
                let message = if days_left < 0 {
                    "TLS certificate has expired"
                } else {
                    "TLS certificate expires within 30 days"
                };
                tracing::warn!(
                    listener = self.listener,
                    role = role.label(),
                    subject = first.subject,
                    sha256 = first.sha256,
                    days_left,
                    count,
                    "{message}"
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expiry(day: i64) -> Expiry {
        Expiry {
            at: day * DAY,
            subject: format!("CN=day {day}"),
            sha256: String::new(),
        }
    }

    /// Certificates that expire on day 100 and day 110 warn once a day from
    /// day 70, name the first of them, and go on after it expires, whichever way
    /// the clock is set.
    #[test]
    fn a_warning_comes_once_a_day_from_thirty_days_out() {
        let mut held = Held::default();
        held.replace(vec![expiry(110), expiry(100)]);
        for (now, want) in [
            (70 * DAY, None),
            (70 * DAY + 1, Some(1)),
            (71 * DAY, None),
            (71 * DAY + 1, Some(1)),
            (81 * DAY, Some(2)),
            (101 * DAY, Some(2)),
            (75 * DAY, Some(1)),
            (75 * DAY + 1, None),
        ] {
            let warned = held.warning(now).map(|(first, count)| {
                assert_eq!(first.subject, "CN=day 100", "{now}");
                count
            });
            assert_eq!(warned, want, "at {now}");
        }
    }

    /// A reload warns again only about another certificate.
    #[test]
    fn a_reload_warns_again_about_a_new_certificate() {
        let now = 95 * DAY;
        let mut held = Held::default();
        for (days, want) in [
            (vec![100], true),
            (vec![100], false),
            // Day 125 is still 30 days off.
            (vec![125, 100], false),
            (vec![120, 100], true),
            (vec![100, 120], false),
            (vec![99, 100], true),
            (vec![], false),
            (vec![99], false),
        ] {
            held.replace(days.iter().copied().map(expiry).collect());
            assert_eq!(held.warning(now).is_some(), want, "{days:?}");
        }
    }
}
