// Project:   scalo
// File:      crates/scalo/src/sub/tls/expiry.rs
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
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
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

/// The certificates in one [`Role`], each once, the first to expire first.
#[derive(Debug, Default)]
struct Held {
    expiries: Vec<Expiry>,
    /// The certificates warned about in the last day, and when.
    warned: Vec<(Expiry, i64)>,
}

impl Held {
    /// Hold these instead.
    fn replace(&mut self, mut expiries: Vec<Expiry>) {
        expiries.sort();
        expiries.dedup();
        self.expiries = expiries;
    }

    /// The certificates within [`WARN_FROM`] that no warning has named in the
    /// last day, and how many are within it.
    fn due(&mut self, now: i64) -> (Vec<Expiry>, usize) {
        // A warning from after `now` was before the clock was set back.
        self.warned
            .retain(|(_, at)| (0..DAY).contains(&now.saturating_sub(*at)));
        let near = |e: &&Expiry| e.at.saturating_sub(now) < WARN_FROM;
        let (mut due, mut count) = (Vec::new(), 0);
        for cert in self.expiries.iter().take_while(near) {
            count += 1;
            if !self.warned.iter().any(|(told, _)| told == cert) {
                self.warned.push((cert.clone(), now));
                due.push(cert.clone());
            }
        }
        (due, count)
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

    /// Replaces the certificates held for `role`.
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

    /// Sets the gauge, and warns once a day about each certificate within 30
    /// days of its expiry or past it.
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
            let (due, count) = held.due(now);
            for cert in due {
                let days_left = cert.at.saturating_sub(now).div_euclid(DAY);
                let message = if days_left < 0 {
                    "TLS certificate has expired"
                } else {
                    "TLS certificate expires within 30 days"
                };
                tracing::warn!(
                    listener = self.listener,
                    role = role.label(),
                    subject = cert.subject,
                    sha256 = cert.sha256,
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

    /// The days of the certificates warned about at `now`, and how many are near.
    fn due(held: &mut Held, now: i64) -> (Vec<i64>, usize) {
        let (due, count) = held.due(now);
        (due.iter().map(|e| e.at / DAY).collect(), count)
    }

    /// Each certificate is warned about once a day from thirty days before it
    /// expires, and goes on after, whichever way the clock is set.
    #[test]
    fn a_warning_comes_once_a_day_from_thirty_days_out() {
        let mut held = Held::default();
        held.replace(vec![expiry(110), expiry(100)]);
        for (now, want, near) in [
            (70 * DAY, vec![], 0),
            (70 * DAY + 1, vec![100], 1),
            (71 * DAY, vec![], 1),
            (71 * DAY + 1, vec![100], 1),
            (81 * DAY, vec![100, 110], 2),
            (81 * DAY + 1, vec![], 2),
            (101 * DAY, vec![100, 110], 2),
            (75 * DAY, vec![100], 1),
            (75 * DAY + 1, vec![], 1),
        ] {
            assert_eq!(due(&mut held, now), (want, near), "at {now}");
        }
    }

    /// A reload warns at once about a certificate not yet named, and about no
    /// other again that day.
    #[test]
    fn a_reload_warns_about_a_new_certificate() {
        let now = 95 * DAY;
        let mut held = Held::default();
        for (days, want, near) in [
            (vec![100, 105], vec![100, 105], 2),
            (vec![105], vec![], 1),
            // Day 125 is still 30 days off.
            (vec![125, 100], vec![], 1),
            (vec![120, 100], vec![120], 2),
            // As two chains with the same intermediate give it.
            (vec![99, 100, 99], vec![99], 2),
            (vec![], vec![], 0),
            (vec![99], vec![], 1),
        ] {
            held.replace(days.iter().copied().map(expiry).collect());
            assert_eq!(due(&mut held, now), (want, near), "{days:?}");
        }
    }
}
