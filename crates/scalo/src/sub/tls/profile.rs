// Project:   scalo
// File:      crates/scalo/src/sub/tls/profile.rs
// Purpose:   A connection's TLS lists, the profile's with its exception's after, as a rustls provider
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A connection's lists are its [`CryptoProfile`]'s with its
//! [`TlsException`]'s additions after them, rendered to an aws-lc-rs
//! provider by one function whatever the profile.

use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use rustls::crypto::{CryptoProvider, SupportedKxGroup, WebPkiSupportedAlgorithms};
use rustls::pki_types::SignatureVerificationAlgorithm;
use rustls::{NamedGroup, SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion};

use super::exception::Widening;
use super::lists::{Lists, profile_lists, profile_schemes, provider_signatures};
use crate::crypto::{CryptoProfile, ExceptionError, KeyShare, TlsException};

/// The profile, with a connection's exception when it has one: what one
/// config is built on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileSettings {
    profile: CryptoProfile,
    /// The key share a client sends first.
    pub key_share: KeyShare,
    exception: Option<Arc<Widening>>,
}

impl ProfileSettings {
    /// `profile`, sending `key_share` first.
    #[must_use]
    pub fn new(profile: CryptoProfile, key_share: KeyShare) -> Self {
        Self {
            profile,
            key_share,
            exception: None,
        }
    }

    /// These settings widened by `exception`, each entry after the profile's
    /// own.
    ///
    /// # Errors
    ///
    /// The exception fails [`TlsException::validate`], is set on a profile
    /// that takes none, names something the TLS stack doesn't have, names an
    /// item the profile already has, names a TLS 1.2 suite without enabling
    /// TLS 1.2, or enables TLS 1.2 with no TLS 1.2 suite.
    pub fn with_exception(mut self, exception: &TlsException) -> Result<Self, ExceptionError> {
        let widening = Widening::resolve(self.profile, exception)?;
        self.exception = Some(Arc::new(widening));
        Ok(self)
    }

    /// The profile.
    #[must_use]
    pub fn profile(&self) -> CryptoProfile {
        self.profile
    }

    /// The exception's name, or `None` on the profile alone.
    #[must_use]
    pub fn exception_name(&self) -> Option<&str> {
        self.exception.as_deref().map(Widening::name)
    }

    /// The profile's lists with the exception's after them.
    fn lists(&self) -> Lists {
        let own = profile_lists(self.profile);
        match &self.exception {
            Some(widening) => own.extended(widening.added()),
            None => own.clone(),
        }
    }

    /// Whether TLS 1.2 is offered beside TLS 1.3, which only an exception
    /// adds.
    #[must_use]
    pub fn allow_tls12(&self) -> bool {
        self.lists().versions.contains(&&rustls::version::TLS12)
    }

    /// The protocol versions offered.
    #[must_use]
    pub fn versions(&self) -> Vec<&'static SupportedProtocolVersion> {
        self.lists().versions
    }

    /// The cipher suites offered, most preferred first.
    #[must_use]
    pub fn cipher_suites(&self) -> Vec<SupportedCipherSuite> {
        self.lists().suites
    }

    /// The key-exchange groups offered, the first one shared. A classical
    /// key share reorders the profile's own groups, and an exception's stay
    /// after them.
    #[must_use]
    pub fn kx_groups(&self) -> Vec<&'static dyn SupportedKxGroup> {
        let mut groups = profile_lists(self.profile).groups.clone();
        if self.key_share == KeyShare::Classical {
            // Stable, so each half keeps the list's order.
            groups.sort_by_key(|group| is_post_quantum(group.name()));
        }
        if let Some(widening) = &self.exception {
            groups.extend(widening.added().groups.iter().copied());
        }
        groups
    }

    /// The certificate and handshake signatures accepted. The profile's named
    /// schemes are held to the key each names, and its preset's and an
    /// exception's take the algorithms aws-lc-rs maps to them on that key's
    /// curve or a larger one.
    #[must_use]
    pub fn signatures(&self) -> WebPkiSupportedAlgorithms {
        let (held, open) = profile_schemes(self.profile);
        let added = self
            .exception
            .as_deref()
            .map_or(&[][..], |widening| widening.added().schemes.as_slice());
        signature_set(held, &[open, added].concat())
    }

    /// The aws-lc-rs provider holding these settings' suites, groups and
    /// signatures.
    #[must_use]
    pub fn provider(&self) -> Arc<CryptoProvider> {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.cipher_suites = self.cipher_suites();
        provider.kx_groups = self.kx_groups();
        provider.signature_verification_algorithms = self.signatures();
        Arc::new(provider)
    }

    /// The exception's additions in OpenSSL 3.5's names, empty with none.
    ///
    /// # Errors
    ///
    /// A TLS 1.2 suite OpenSSL has no name for.
    #[cfg(feature = "transport-kafka-config")]
    pub(crate) fn openssl_additions(&self) -> Result<super::OpenSslAdditions, ExceptionError> {
        self.exception
            .as_deref()
            .map_or_else(|| Ok(super::OpenSslAdditions::default()), Widening::openssl)
    }

    /// Log the lists the exception gives `connection`, once per process for
    /// each connection and exception.
    pub(crate) fn log_exception(&self, connection: Option<&str>) {
        let Some(widening) = &self.exception else {
            return;
        };
        widening.log_once(self.profile, connection, &self.lists());
    }
}

/// Whether `group` carries an ML-KEM key exchange, alone or in a hybrid.
#[must_use]
pub fn is_post_quantum(group: NamedGroup) -> bool {
    matches!(
        group,
        NamedGroup::X25519MLKEM768
            | NamedGroup::secp256r1MLKEM768
            | NamedGroup::MLKEM768
            | NamedGroup::MLKEM1024
    ) || super::hybrid::is_secp384r1mlkem1024(group)
}

/// The `key_exchange` label `tls_handshakes_total` counts `group` under:
/// `mlkem1024` for ML-KEM-1024 alone, `post_quantum` for the hybrids and
/// ML-KEM-768, and `classical` for the rest and for no group.
#[cfg(any(test, feature = "metrics-core"))]
pub(crate) fn key_exchange_label(group: Option<NamedGroup>) -> &'static str {
    match group {
        Some(NamedGroup::MLKEM1024) => "mlkem1024",
        Some(group) if is_post_quantum(group) => "post_quantum",
        _ => "classical",
    }
}

type Algorithms = &'static [&'static dyn SignatureVerificationAlgorithm];

/// The size of an ECDSA key's curve, `None` for any other key.
fn ecdsa_curve_bits(algorithm: &dyn SignatureVerificationAlgorithm) -> Option<u16> {
    use rustls::pki_types::alg_id;

    let key = algorithm.public_key_alg_id();
    [
        (alg_id::ECDSA_P256, 256),
        (alg_id::ECDSA_P384, 384),
        (alg_id::ECDSA_P521, 521),
    ]
    .into_iter()
    .find_map(|(id, bits)| (id == key).then_some(bits))
}

/// `algorithms` without an ECDSA key on a smaller curve than the first one's,
/// the key the scheme names.
fn no_smaller_curve(algorithms: Algorithms) -> Algorithms {
    let Some(named) = algorithms.first().and_then(|a| ecdsa_curve_bits(*a)) else {
        return algorithms;
    };
    let kept: Vec<_> = algorithms
        .iter()
        .copied()
        .filter(|a| ecdsa_curve_bits(*a).is_none_or(|bits| bits >= named))
        .collect();
    if kept.len() == algorithms.len() {
        algorithms
    } else {
        Box::leak(kept.into_boxed_slice())
    }
}

/// The signature set with `held` schemes on the first algorithm aws-lc-rs
/// maps each to, the one whose key the scheme names, and `open` schemes on
/// each of theirs whose ECDSA curve is no smaller than that key's. rustls
/// takes `'static` slices, so each distinct set is built once and kept, which
/// the profiles and configured exceptions bound.
fn signature_set(held: &[SignatureScheme], open: &[SignatureScheme]) -> WebPkiSupportedAlgorithms {
    type Key = (Vec<SignatureScheme>, Vec<SignatureScheme>);
    static SETS: LazyLock<Mutex<Vec<(Key, WebPkiSupportedAlgorithms)>>> =
        LazyLock::new(Mutex::default);

    let key: Key = (held.to_vec(), open.to_vec());
    let mut sets = SETS.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some((_, set)) = sets.iter().find(|(k, _)| *k == key) {
        return *set;
    }
    let provider = provider_signatures();
    let mapped = |scheme: &SignatureScheme| -> Algorithms {
        provider
            .mapping
            .iter()
            .find(|(s, _)| s == scheme)
            .map_or(&[], |(_, algorithms)| *algorithms)
    };
    let mapping: Vec<(SignatureScheme, Algorithms)> = held
        .iter()
        .map(|scheme| (*scheme, mapped(scheme).get(..1).unwrap_or_default()))
        .chain(
            open.iter()
                .map(|scheme| (*scheme, no_smaller_curve(mapped(scheme)))),
        )
        .collect();
    let mut all: Vec<&'static dyn SignatureVerificationAlgorithm> = Vec::new();
    let id = |a: &dyn SignatureVerificationAlgorithm| (a.public_key_alg_id(), a.signature_alg_id());
    for algorithm in mapping.iter().flat_map(|(_, algorithms)| algorithms.iter()) {
        if !all.iter().any(|a| id(*a) == id(*algorithm)) {
            all.push(*algorithm);
        }
    }
    let set = WebPkiSupportedAlgorithms {
        all: Box::leak(all.into_boxed_slice()),
        mapping: Box::leak(mapping.into_boxed_slice()),
    };
    sets.push((key, set));
    set
}

#[cfg(test)]
mod tests {
    use rustls::pki_types::alg_id;

    use super::*;

    /// Each profile offers its own suites, groups and schemes, in order, a
    /// classical key share moves the classical groups first, and the
    /// profile's schemes take only the key each names.
    #[test]
    fn each_profile_offers_its_own_lists() {
        use rustls::CipherSuite as C;
        use rustls::NamedGroup as G;

        let hybrid = super::super::hybrid::name();
        let aes256 = vec![C::TLS13_AES_256_GCM_SHA384];
        // (case, settings, suites, groups, certificate key and signature algorithms)
        let cases = [
            (
                "cnsa2",
                ProfileSettings::new(CryptoProfile::Cnsa2, KeyShare::Profile),
                aes256.clone(),
                vec![G::MLKEM1024, hybrid, G::secp384r1],
                vec![
                    (alg_id::ECDSA_P384, alg_id::ECDSA_SHA384),
                    (alg_id::ML_DSA_87, alg_id::ML_DSA_87),
                ],
            ),
            (
                "cnsa2, classical share first",
                ProfileSettings::new(CryptoProfile::Cnsa2, KeyShare::Classical),
                aes256.clone(),
                vec![G::secp384r1, G::MLKEM1024, hybrid],
                vec![
                    (alg_id::ECDSA_P384, alg_id::ECDSA_SHA384),
                    (alg_id::ML_DSA_87, alg_id::ML_DSA_87),
                ],
            ),
            (
                "cnsa2-strict",
                ProfileSettings::new(CryptoProfile::Cnsa2Strict, KeyShare::Classical),
                aes256,
                vec![G::MLKEM1024],
                vec![(alg_id::ML_DSA_87, alg_id::ML_DSA_87)],
            ),
        ];
        for (case, p, suites, groups, algorithms) in cases {
            let got_suites: Vec<C> = p.cipher_suites().iter().map(|s| s.suite()).collect();
            let got_groups: Vec<G> = p.kx_groups().iter().map(|g| g.name()).collect();
            assert_eq!((got_suites, got_groups), (suites, groups), "{case}");
            assert!(!p.allow_tls12(), "{case}");
            assert_eq!(p.versions(), [&rustls::version::TLS13], "{case}");
            assert_eq!(p.exception_name(), None, "{case}");
            let got: Vec<_> = p
                .signatures()
                .all
                .iter()
                .map(|a| (a.public_key_alg_id(), a.signature_alg_id()))
                .collect();
            assert_eq!(got, algorithms, "{case}");
        }
    }

    /// public-web offers TLS 1.2 and the classical groups after cnsa2's, a
    /// classical key share moves its classical groups first, its named schemes
    /// keep their key, and its preset's take a key on that curve or a larger
    /// one, as an exception's do.
    #[test]
    fn public_web_widens_cnsa2_for_public_sites() {
        use rustls::NamedGroup as G;
        use rustls::SignatureScheme as S;

        let hybrid = super::super::hybrid::name();
        let settings = |share| ProfileSettings::new(CryptoProfile::PublicWeb, share);
        let p = settings(KeyShare::Profile);
        assert!(p.allow_tls12());
        assert_eq!(
            p.versions(),
            [&rustls::version::TLS13, &rustls::version::TLS12]
        );
        // (key share, the groups offered in order)
        let cases = [
            (
                KeyShare::Profile,
                vec![
                    G::MLKEM1024,
                    hybrid,
                    G::secp384r1,
                    G::X25519MLKEM768,
                    G::X25519,
                    G::secp256r1,
                ],
            ),
            (
                KeyShare::Classical,
                vec![
                    G::secp384r1,
                    G::X25519,
                    G::secp256r1,
                    G::MLKEM1024,
                    hybrid,
                    G::X25519MLKEM768,
                ],
            ),
        ];
        for (share, want) in cases {
            let got: Vec<G> = settings(share)
                .kx_groups()
                .iter()
                .map(|g| g.name())
                .collect();
            assert_eq!(got, want, "{share:?}");
        }
        let set = p.signatures();
        let keys = |scheme: S| -> Vec<_> {
            set.mapping
                .iter()
                .find(|(s, _)| *s == scheme)
                .map_or_default(|(_, algorithms)| {
                    algorithms.iter().map(|a| a.public_key_alg_id()).collect()
                })
        };
        assert_eq!(keys(S::ECDSA_NISTP384_SHA384), [alg_id::ECDSA_P384]);
        assert_eq!(
            keys(S::ECDSA_NISTP256_SHA256),
            [alg_id::ECDSA_P256, alg_id::ECDSA_P384, alg_id::ECDSA_P521]
        );
        assert!(keys(S::RSA_PKCS1_SHA256).contains(&alg_id::RSA_ENCRYPTION));
        assert!(keys(S::ED25519).is_empty(), "public_pki has no Ed25519");
    }

    /// An exception's ECDSA scheme verifies on the curve it names or a larger
    /// one, never a smaller one, an RSA scheme keeps every key aws-lc-rs maps
    /// to it, and an exception's groups stay after the profile's whatever
    /// the key share.
    #[test]
    fn an_exception_keeps_its_curve_and_its_place() {
        use rustls::NamedGroup as G;
        use rustls::SignatureScheme as S;

        let widened = |exception: &TlsException, share| {
            ProfileSettings::new(CryptoProfile::Cnsa2, share)
                .with_exception(exception)
                .unwrap()
        };
        let keys = |set: WebPkiSupportedAlgorithms, scheme: S| -> Vec<_> {
            set.mapping
                .iter()
                .find(|(s, _)| *s == scheme)
                .map_or_default(|(_, algorithms)| {
                    algorithms.iter().map(|a| a.public_key_alg_id()).collect()
                })
        };
        // (scheme named, the certificate keys its signatures verify on)
        let cases = [
            (
                "ecdsa_secp521r1_sha512",
                S::ECDSA_NISTP521_SHA512,
                vec![alg_id::ECDSA_P521],
            ),
            (
                "ecdsa_secp256r1_sha256",
                S::ECDSA_NISTP256_SHA256,
                vec![alg_id::ECDSA_P256, alg_id::ECDSA_P384, alg_id::ECDSA_P521],
            ),
            (
                "rsa_pkcs1_sha256",
                S::RSA_PKCS1_SHA256,
                keys(provider_signatures(), S::RSA_PKCS1_SHA256),
            ),
        ];
        for (name, scheme, want) in cases {
            let exception = TlsException::new("edge", "a reason").signatures([name]);
            let got = keys(widened(&exception, KeyShare::Profile).signatures(), scheme);
            assert!(!got.is_empty(), "{name}");
            assert_eq!(got, want, "{name}");
        }

        let hybrid = super::super::hybrid::name();
        let x25519 = TlsException::new("edge", "a reason").groups(["x25519"]);
        // (key share, the groups offered in order)
        let cases = [
            (
                KeyShare::Profile,
                vec![G::MLKEM1024, hybrid, G::secp384r1, G::X25519],
            ),
            (
                KeyShare::Classical,
                vec![G::secp384r1, G::MLKEM1024, hybrid, G::X25519],
            ),
        ];
        for (share, want) in cases {
            let got: Vec<G> = widened(&x25519, share)
                .kx_groups()
                .iter()
                .map(|g| g.name())
                .collect();
            assert_eq!(got, want, "{share:?}");
        }
    }

    /// Each group rustls names counts under its own `key_exchange` label, and
    /// every ML-KEM group stays post-quantum for share ordering.
    #[test]
    fn each_group_has_its_key_exchange_label() {
        use rustls::NamedGroup as G;

        let cases = [
            (Some(G::MLKEM1024), "mlkem1024", true),
            (Some(G::MLKEM768), "post_quantum", true),
            (Some(G::X25519MLKEM768), "post_quantum", true),
            (Some(G::secp256r1MLKEM768), "post_quantum", true),
            (Some(super::super::hybrid::name()), "post_quantum", true),
            (Some(G::secp384r1), "classical", false),
            (Some(G::secp256r1), "classical", false),
            (Some(G::X25519), "classical", false),
            (None, "classical", false),
        ];
        for (group, label, post_quantum) in cases {
            assert_eq!(key_exchange_label(group), label, "{group:?}");
            assert_eq!(
                group.is_some_and(is_post_quantum),
                post_quantum,
                "{group:?}"
            );
        }
    }
}
