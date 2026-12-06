// Project:   scalo
// File:      src/tls/failure.rs
// Purpose:   Typed reasons a TLS handshake failed, read from any error chain
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! [`TlsFailure`] read from rustls: why a handshake failed, in words that
//! name the fix.
//!
//! The reasons come from the rustls error or alert in an error chain, so they
//! are found the same way under reqwest, tonic and a raw stream. A client
//! never sees the server's offer, only the alert it sent, so a refusal of
//! every suite and group is worded from that alert.

use super::profile::ProfileSettings;
use crate::tls_config::{TlsFailure, Whose};

/// The error the key pin check fails a chain with, found by [`TlsFailure`].
#[derive(Debug, thiserror::Error)]
#[error("the server's public key matches no configured pin")]
pub(crate) struct PinMismatch;

impl TlsFailure {
    /// The failure behind the rustls error in `error` or its causes, for a
    /// connection on `settings`. `None` when there is none, or the error is
    /// not one of these.
    #[must_use]
    pub fn find(
        error: &(dyn std::error::Error + 'static),
        settings: ProfileSettings,
    ) -> Option<Self> {
        super::rustls_error(error).and_then(|tls| Self::of(tls, settings))
    }

    /// The failure `error` is, for a connection on `settings`.
    #[must_use]
    pub fn of(error: &rustls::Error, settings: ProfileSettings) -> Option<Self> {
        use rustls::{AlertDescription as A, CertificateError as C, PeerIncompatible as P};

        let profile = settings.profile;
        let no_shared = || Self::NoSharedParameters {
            profile,
            wider: profile.wider(),
        };
        let version = || Self::VersionMismatch {
            profile,
            tls12_offered: settings.allow_tls12,
        };
        Some(match error {
            rustls::Error::InvalidCertificate(certificate) => match certificate {
                C::NotValidForName | C::NotValidForNameContext { .. } => Self::NameMismatch,
                C::Expired | C::ExpiredContext { .. } => Self::Expired { whose: Whose::Peer },
                C::NotValidYet | C::NotValidYetContext { .. } => {
                    Self::NotYetValid { whose: Whose::Peer }
                }
                C::Other(other) if other.0.downcast_ref::<PinMismatch>().is_some() => {
                    Self::PinMismatch
                }
                _ => Self::UntrustedChain,
            },
            rustls::Error::AlertReceived(alert) => match alert {
                A::ProtocolVersion => version(),
                A::HandshakeFailure | A::InsufficientSecurity => no_shared(),
                A::CertificateExpired => Self::Expired { whose: Whose::Ours },
                A::BadCertificate
                | A::UnknownCA
                | A::CertificateRequired
                | A::CertificateUnknown
                | A::CertificateRevoked
                | A::UnsupportedCertificate
                | A::AccessDenied => Self::ClientCertRejected,
                _ => return None,
            },
            rustls::Error::PeerIncompatible(incompatible) => match incompatible {
                P::ServerDoesNotSupportTls12Or13
                | P::ServerTlsVersionIsDisabledByOurConfig
                | P::SupportedVersionsExtensionRequired
                | P::Tls12NotOffered
                | P::Tls12NotOfferedOrEnabled => version(),
                P::NoCipherSuitesInCommon
                | P::NoKxGroupsInCommon
                | P::NoSignatureSchemesInCommon
                | P::NoCertificateRequestSignatureSchemesInCommon => no_shared(),
                _ => return None,
            },
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;

    /// Each rustls error and alert maps to its reason, found bare and inside
    /// an `io::Error`, and the hints name the fix.
    #[test]
    fn rustls_errors_map_to_their_reason() {
        use rustls::{AlertDescription as A, CertificateError as C, Error as E};

        use crate::crypto::{CryptoProfile, KeyShare, TlsProfiles};

        let settings =
            |profile| ProfileSettings::new(profile, &TlsProfiles::default(), KeyShare::Profile);
        let standard = CryptoProfile::Standard;
        let cases: Vec<(E, Option<TlsFailure>)> = vec![
            (
                E::AlertReceived(A::ProtocolVersion),
                Some(TlsFailure::VersionMismatch {
                    profile: standard,
                    tls12_offered: false,
                }),
            ),
            (
                E::AlertReceived(A::HandshakeFailure),
                Some(TlsFailure::NoSharedParameters {
                    profile: standard,
                    wider: None,
                }),
            ),
            (
                E::InvalidCertificate(C::UnknownIssuer),
                Some(TlsFailure::UntrustedChain),
            ),
            (
                E::InvalidCertificate(C::NotValidForName),
                Some(TlsFailure::NameMismatch),
            ),
            (
                E::InvalidCertificate(C::Expired),
                Some(TlsFailure::Expired { whose: Whose::Peer }),
            ),
            (
                E::AlertReceived(A::CertificateExpired),
                Some(TlsFailure::Expired { whose: Whose::Ours }),
            ),
            (
                E::InvalidCertificate(C::NotValidYet),
                Some(TlsFailure::NotYetValid { whose: Whose::Peer }),
            ),
            (
                E::InvalidCertificate(C::Other(rustls::OtherError(Arc::new(PinMismatch)))),
                Some(TlsFailure::PinMismatch),
            ),
            (
                E::AlertReceived(A::CertificateRequired),
                Some(TlsFailure::ClientCertRejected),
            ),
            (E::AlertReceived(A::CloseNotify), None),
            (E::DecryptError, None),
        ];
        for (error, want) in cases {
            let name = format!("{error:?}");
            assert_eq!(TlsFailure::of(&error, settings(standard)), want, "{name}");
            let wrapped = std::io::Error::new(std::io::ErrorKind::InvalidData, error);
            assert_eq!(
                TlsFailure::find(&wrapped, settings(standard)),
                want,
                "{name} in an io::Error"
            );
        }

        let tls12_on = ProfileSettings::new(
            standard,
            &TlsProfiles::default().with_tls12(standard, true),
            KeyShare::Profile,
        );
        let cases = [
            (
                E::AlertReceived(A::ProtocolVersion),
                settings(standard),
                "peer supports only TLS 1.2: enable allow_tls12 on profile standard",
            ),
            (
                E::AlertReceived(A::ProtocolVersion),
                tls12_on,
                "the peer has neither TLS 1.3 nor 1.2, which profile standard offers",
            ),
            (
                E::AlertReceived(A::HandshakeFailure),
                settings(standard),
                "the peer refused every suite and group profile `standard` offers",
            ),
            (
                E::AlertReceived(A::ProtocolVersion),
                settings(CryptoProfile::Cnsa2),
                "the peer has no TLS 1.3, and profile cnsa2 has no TLS 1.2",
            ),
            (
                E::AlertReceived(A::HandshakeFailure),
                settings(CryptoProfile::Cnsa2),
                "the peer refused every suite and group profile `cnsa2` offers: try profile \
                 `standard`",
            ),
            (
                E::AlertReceived(A::ProtocolVersion),
                settings(CryptoProfile::Cnsa2Strict),
                "the peer has no TLS 1.3, and profile cnsa2-strict has no TLS 1.2",
            ),
            (
                E::AlertReceived(A::HandshakeFailure),
                settings(CryptoProfile::Cnsa2Strict),
                "the peer refused every suite and group profile `cnsa2-strict` offers: try \
                 profile `cnsa2`",
            ),
        ];
        for (error, settings, want) in cases {
            assert_eq!(TlsFailure::of(&error, settings).unwrap().to_string(), want);
        }
    }
}
