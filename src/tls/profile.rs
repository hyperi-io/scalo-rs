// Project:   scalo
// File:      src/tls/profile.rs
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
use super::lists::{Lists, profile_lists, provider_signatures};
use crate::crypto::{CryptoProfile, ExceptionError, KeyShare, TlsException};

/// The profile, with a connection's exception when it has one: what one
/// config is built on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProfileSettings {
    /// The profile.
    pub profile: CryptoProfile,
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
    /// own. The first time a process sees an exception, it logs its name,
    /// reason and the lists it gives.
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
        self.log_exception();
        Ok(self)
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

    /// The key-exchange groups offered, the first one shared.
    #[must_use]
    pub fn kx_groups(&self) -> Vec<&'static dyn SupportedKxGroup> {
        let mut groups = self.lists().groups;
        if self.key_share == KeyShare::Classical {
            // Stable, so each half keeps the list's order.
            groups.sort_by_key(|group| is_post_quantum(group.name()));
        }
        groups
    }

    /// The certificate and handshake signatures accepted. The profile's own
    /// schemes are held to the key each names, and an exception's take every
    /// algorithm aws-lc-rs maps to them.
    #[must_use]
    pub fn signatures(&self) -> WebPkiSupportedAlgorithms {
        let added = self
            .exception
            .as_deref()
            .map_or(&[][..], |widening| widening.added().schemes.as_slice());
        signature_set(&profile_lists(self.profile).schemes, added)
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

    /// Log the lists an exception gives, once per process for each exception.
    fn log_exception(&self) {
        let Some(widening) = &self.exception else {
            return;
        };
        widening.log_once(self.profile, &self.lists());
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

/// The signature set with `held` schemes on the first algorithm aws-lc-rs
/// maps each to, the one whose key the scheme names, and `open` schemes on
/// all of theirs. rustls takes `'static` slices, so each distinct set is
/// built once and kept, which the profiles and configured exceptions bound.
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
        .chain(open.iter().map(|scheme| (*scheme, mapped(scheme))))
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
