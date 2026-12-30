// Project:   scalo
// File:      crates/scalo/src/sub/tls/failure.rs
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
use crate::crypto::ExceptionAxis;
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
        settings: &ProfileSettings,
    ) -> Option<Self> {
        super::rustls_error(error).and_then(|tls| Self::of(tls, settings))
    }

    /// The failure `error` is, for a connection on `settings`.
    #[must_use]
    pub fn of(error: &rustls::Error, settings: &ProfileSettings) -> Option<Self> {
        use rustls::{AlertDescription as A, CertificateError as C, PeerIncompatible as P};

        let profile = settings.profile();
        let no_shared = |axis| Self::NoSharedParameters { profile, axis };
        let version = || Self::VersionMismatch {
            profile,
            tls12_offered: settings.allow_tls12(),
        };
        Some(match error {
            rustls::Error::InvalidCertificate(certificate) => match certificate {
                C::NotValidForName | C::NotValidForNameContext { .. } => Self::NameMismatch,
                C::Expired | C::ExpiredContext { .. } => Self::Expired { whose: Whose::Peer },
                C::NotValidYet | C::NotValidYetContext { .. } => {
                    Self::NotYetValid { whose: Whose::Peer }
                }
                C::UnsupportedSignatureAlgorithmContext { .. }
                | C::UnsupportedSignatureAlgorithmForPublicKeyContext { .. } => {
                    no_shared(Some(ExceptionAxis::Signatures))
                }
                C::Other(other) if other.0.downcast_ref::<PinMismatch>().is_some() => {
                    Self::PinMismatch
                }
                _ => Self::UntrustedChain,
            },
            rustls::Error::AlertReceived(alert) => match alert {
                A::ProtocolVersion => version(),
                A::HandshakeFailure | A::InsufficientSecurity => no_shared(None),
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
                P::NoCipherSuitesInCommon => no_shared(Some(ExceptionAxis::Ciphers)),
                P::NoKxGroupsInCommon => no_shared(Some(ExceptionAxis::Groups)),
                P::NoSignatureSchemesInCommon | P::NoCertificateRequestSignatureSchemesInCommon => {
                    no_shared(Some(ExceptionAxis::Signatures))
                }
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
    use crate::crypto::{CryptoProfile, KeyShare, TlsException};

    /// No message repeats what the peer sent, so an app can log it as it is.
    #[test]
    fn a_failure_never_repeats_what_the_peer_sent() {
        use rustls::{CertificateError as C, Error as E};

        const SENT: &str = "peer-said-this";
        let settings = ProfileSettings::new(CryptoProfile::Cnsa2, KeyShare::Profile);
        let wrong_name = C::NotValidForNameContext {
            expected: rustls::pki_types::ServerName::try_from("ours.example").unwrap(),
            presented: vec![SENT.to_string()],
        };
        let bad_signature = C::UnsupportedSignatureAlgorithmContext {
            signature_algorithm_id: SENT.as_bytes().to_vec(),
            supported_algorithms: Vec::new(),
        };
        let other = C::Other(rustls::OtherError(Arc::new(std::io::Error::other(SENT))));
        let found = [wrong_name, bad_signature, other]
            .map(|error| TlsFailure::of(&E::InvalidCertificate(error), &settings).unwrap());
        let kafka = TlsFailure::from_openssl(
            &format!("{SENT}: tlsv1 alert protocol version"),
            CryptoProfile::Cnsa2,
        )
        .expect("a protocol alert");
        for failure in found.into_iter().chain([kafka]) {
            for text in [failure.to_string(), format!("{failure:?}")] {
                assert!(!text.contains(SENT), "{text}");
            }
        }
    }

    /// Each rustls error and alert maps to its reason, found bare and inside
    /// an `io::Error`, and each message names the exception axis that would
    /// let the handshake through.
    #[test]
    fn rustls_errors_map_to_their_reason() {
        use rustls::{
            AlertDescription as A, CertificateError as C, Error as E, PeerIncompatible as P,
        };

        let cnsa2 = CryptoProfile::Cnsa2;
        let settings = |profile| ProfileSettings::new(profile, KeyShare::Profile);
        let shared = |axis| {
            Some(TlsFailure::NoSharedParameters {
                profile: cnsa2,
                axis,
            })
        };
        let cases: Vec<(E, Option<TlsFailure>)> = vec![
            (
                E::AlertReceived(A::ProtocolVersion),
                Some(TlsFailure::VersionMismatch {
                    profile: cnsa2,
                    tls12_offered: false,
                }),
            ),
            (E::AlertReceived(A::HandshakeFailure), shared(None)),
            (
                E::PeerIncompatible(P::NoCipherSuitesInCommon),
                shared(Some(ExceptionAxis::Ciphers)),
            ),
            (
                E::PeerIncompatible(P::NoKxGroupsInCommon),
                shared(Some(ExceptionAxis::Groups)),
            ),
            (
                E::PeerIncompatible(P::NoSignatureSchemesInCommon),
                shared(Some(ExceptionAxis::Signatures)),
            ),
            (
                E::InvalidCertificate(C::UnsupportedSignatureAlgorithmContext {
                    signature_algorithm_id: Vec::new(),
                    supported_algorithms: Vec::new(),
                }),
                shared(Some(ExceptionAxis::Signatures)),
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
            assert_eq!(TlsFailure::of(&error, &settings(cnsa2)), want, "{name}");
            let wrapped = std::io::Error::new(std::io::ErrorKind::InvalidData, error);
            assert_eq!(
                TlsFailure::find(&wrapped, &settings(cnsa2)),
                want,
                "{name} in an io::Error"
            );
        }

        let tls12_on = settings(cnsa2)
            .with_exception(&TlsException::new("old", "TLS 1.2 peer").versions(["tls12"]))
            .unwrap();
        let strict = settings(CryptoProfile::Cnsa2Strict);
        let cases = [
            (
                E::AlertReceived(A::ProtocolVersion),
                settings(cnsa2),
                "the peer has no TLS 1.3, which profile cnsa2 needs: add `versions: tls12` in \
                 this connection's TLS exception",
            ),
            (
                E::AlertReceived(A::ProtocolVersion),
                tls12_on,
                "the peer has neither TLS 1.3 nor 1.2, which this connection offers",
            ),
            (
                E::AlertReceived(A::HandshakeFailure),
                settings(cnsa2),
                "the peer shares no suite, group or signature scheme with profile `cnsa2`: add \
                 the peer's suite to `ciphers`, group to `groups` or scheme to `signatures` \
                 (`public_pki` for a public CA chain) in this connection's TLS exception",
            ),
            (
                E::PeerIncompatible(P::NoKxGroupsInCommon),
                settings(cnsa2),
                "the peer shares no key-exchange group with profile `cnsa2`: add the peer's \
                 group to `groups` in this connection's TLS exception",
            ),
            (
                E::InvalidCertificate(C::UnsupportedSignatureAlgorithmContext {
                    signature_algorithm_id: Vec::new(),
                    supported_algorithms: Vec::new(),
                }),
                settings(cnsa2),
                "the peer shares no signature scheme with profile `cnsa2`: add the peer's scheme \
                 to `signatures` (`public_pki` for a public CA chain) in this connection's TLS \
                 exception",
            ),
            (
                E::PeerIncompatible(P::NoCipherSuitesInCommon),
                strict.clone(),
                "the peer shares no cipher suite with profile `cnsa2-strict`: profile \
                 cnsa2-strict takes no exception, so name cnsa2 and add the peer's suite to \
                 `ciphers` in a TLS exception",
            ),
            (
                E::AlertReceived(A::ProtocolVersion),
                strict,
                "the peer has no TLS 1.3, which profile cnsa2-strict needs: profile cnsa2-strict \
                 takes no exception, so name cnsa2 and add `versions: tls12` in a TLS exception",
            ),
        ];
        for (error, settings, want) in cases {
            assert_eq!(TlsFailure::of(&error, &settings).unwrap().to_string(), want);
        }
    }
}
