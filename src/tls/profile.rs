// Project:   scalo
// File:      src/tls/profile.rs
// Purpose:   The rustls versions, suites, groups and signature schemes of each TLS profile
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each [`CryptoProfile`] as a rustls provider over aws-lc-rs.
//!
//! Suites and groups are named from rustls's constants, never its defaults, so
//! a rustls release that changes its defaults changes no suite or group. cnsa2
//! and cnsa2-strict name their signature schemes too. standard verifies
//! aws-lc-rs's signature set less Ed25519, which a rustls release can change.

use std::sync::{Arc, LazyLock};

use rustls::crypto::aws_lc_rs::{cipher_suite as cs, kx_group as kx};
use rustls::crypto::{CryptoProvider, SupportedKxGroup, WebPkiSupportedAlgorithms};
use rustls::pki_types::SignatureVerificationAlgorithm;
use rustls::pki_types::alg_id;
use rustls::{NamedGroup, SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion};

use super::hybrid::SECP384R1MLKEM1024;
use crate::crypto::{CryptoProfile, KeyShare, TlsProfiles};

/// A profile with its cascade settings applied: what one config is built on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProfileSettings {
    /// The profile.
    pub profile: CryptoProfile,
    /// Whether TLS 1.2 is offered beside TLS 1.3.
    pub allow_tls12: bool,
    /// The key share a client sends first.
    pub key_share: KeyShare,
}

impl ProfileSettings {
    /// `profile` with its `profiles` settings, sending `key_share` first.
    #[must_use]
    pub fn new(profile: CryptoProfile, profiles: &TlsProfiles, key_share: KeyShare) -> Self {
        Self {
            profile,
            allow_tls12: profile.has_tls12() && profiles.options(profile).allow_tls12,
            key_share,
        }
    }

    /// The protocol versions offered.
    #[must_use]
    pub fn versions(self) -> &'static [&'static SupportedProtocolVersion] {
        static TLS13: [&SupportedProtocolVersion; 1] = [&rustls::version::TLS13];
        static TLS13_AND_12: [&SupportedProtocolVersion; 2] =
            [&rustls::version::TLS13, &rustls::version::TLS12];
        if self.allow_tls12 {
            &TLS13_AND_12
        } else {
            &TLS13
        }
    }

    /// The cipher suites offered, most preferred first.
    #[must_use]
    pub fn cipher_suites(self) -> Vec<SupportedCipherSuite> {
        let tls12: &[SupportedCipherSuite] = match self.profile {
            CryptoProfile::Standard => &[
                cs::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
                cs::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
            ],
            CryptoProfile::Cnsa2 | CryptoProfile::Cnsa2Strict => &[],
        };
        let mut suites = vec![cs::TLS13_AES_256_GCM_SHA384];
        if self.allow_tls12 {
            suites.extend_from_slice(tls12);
        }
        suites
    }

    /// The key-exchange groups offered, the first one shared.
    #[must_use]
    pub fn kx_groups(self) -> Vec<&'static dyn SupportedKxGroup> {
        let mut groups: Vec<&'static dyn SupportedKxGroup> = match self.profile {
            CryptoProfile::Standard => vec![
                kx::X25519MLKEM768,
                kx::SECP256R1MLKEM768,
                kx::MLKEM1024,
                kx::SECP384R1,
                kx::SECP256R1,
            ],
            CryptoProfile::Cnsa2 => {
                vec![kx::MLKEM1024, SECP384R1MLKEM1024, kx::SECP384R1]
            }
            CryptoProfile::Cnsa2Strict => vec![kx::MLKEM1024],
        };
        if self.key_share == KeyShare::Classical {
            // Stable, so each half keeps the profile's order.
            groups.sort_by_key(|group| is_post_quantum(group.name()));
        }
        groups
    }

    /// The certificate and handshake signatures accepted.
    #[must_use]
    pub fn signatures(self) -> WebPkiSupportedAlgorithms {
        match self.profile {
            CryptoProfile::Standard => STANDARD.supported(),
            CryptoProfile::Cnsa2 => CNSA2.supported(),
            CryptoProfile::Cnsa2Strict => CNSA2_STRICT.supported(),
        }
    }

    /// The aws-lc-rs provider holding these settings' suites, groups and
    /// signatures.
    #[must_use]
    pub fn provider(self) -> Arc<CryptoProvider> {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.cipher_suites = self.cipher_suites();
        provider.kx_groups = self.kx_groups();
        provider.signature_verification_algorithms = self.signatures();
        Arc::new(provider)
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

/// One CNSA 2.0 signature scheme and the certificate algorithms it accepts.
struct Cnsa2Scheme {
    scheme: SignatureScheme,
    algorithms: LazyLock<Vec<&'static dyn SignatureVerificationAlgorithm>>,
}

/// The aws-lc-rs algorithms with `key` and `signature` identifiers.
fn algorithms(
    key: rustls::pki_types::AlgorithmIdentifier,
    signature: rustls::pki_types::AlgorithmIdentifier,
) -> Vec<&'static dyn SignatureVerificationAlgorithm> {
    aws_lc_rs_signatures()
        .all
        .iter()
        .copied()
        .filter(|alg| alg.public_key_alg_id() == key && alg.signature_alg_id() == signature)
        .collect()
}

/// ECDSA P-384 with SHA-384, and ML-DSA-87 last, so `cnsa2-strict` takes the
/// tail.
static CNSA2_SCHEMES: [Cnsa2Scheme; 2] = [
    Cnsa2Scheme {
        scheme: SignatureScheme::ECDSA_NISTP384_SHA384,
        algorithms: LazyLock::new(|| algorithms(alg_id::ECDSA_P384, alg_id::ECDSA_SHA384)),
    },
    Cnsa2Scheme {
        scheme: SignatureScheme::ML_DSA_87,
        algorithms: LazyLock::new(|| algorithms(alg_id::ML_DSA_87, alg_id::ML_DSA_87)),
    },
];

type SchemeAlgorithms = (
    SignatureScheme,
    &'static [&'static dyn SignatureVerificationAlgorithm],
);

/// A profile's signature set, in rustls's form.
struct SchemeSet {
    all: LazyLock<Vec<&'static dyn SignatureVerificationAlgorithm>>,
    mapping: LazyLock<Vec<SchemeAlgorithms>>,
}

impl SchemeSet {
    fn supported(&'static self) -> WebPkiSupportedAlgorithms {
        WebPkiSupportedAlgorithms {
            all: self.all.as_slice(),
            mapping: self.mapping.as_slice(),
        }
    }
}

fn all_of(schemes: &'static [Cnsa2Scheme]) -> Vec<&'static dyn SignatureVerificationAlgorithm> {
    schemes
        .iter()
        .flat_map(|scheme| scheme.algorithms.iter().copied())
        .collect()
}

fn mapping_of(schemes: &'static [Cnsa2Scheme]) -> Vec<SchemeAlgorithms> {
    schemes
        .iter()
        .map(|scheme| (scheme.scheme, scheme.algorithms.as_slice()))
        .collect()
}

/// aws-lc-rs's verification set, which rustls can change.
fn aws_lc_rs_signatures() -> WebPkiSupportedAlgorithms {
    rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms
}

/// aws-lc-rs's set less every Ed25519 algorithm.
static STANDARD: SchemeSet = SchemeSet {
    all: LazyLock::new(|| {
        aws_lc_rs_signatures()
            .all
            .iter()
            .copied()
            .filter(|alg| alg.public_key_alg_id() != alg_id::ED25519)
            .collect()
    }),
    mapping: LazyLock::new(|| {
        aws_lc_rs_signatures()
            .mapping
            .iter()
            .copied()
            .filter(|(scheme, _)| *scheme != SignatureScheme::ED25519)
            .collect()
    }),
};

static CNSA2: SchemeSet = SchemeSet {
    all: LazyLock::new(|| all_of(&CNSA2_SCHEMES)),
    mapping: LazyLock::new(|| mapping_of(&CNSA2_SCHEMES)),
};

static CNSA2_STRICT: SchemeSet = SchemeSet {
    all: LazyLock::new(|| all_of(&CNSA2_SCHEMES[1..])),
    mapping: LazyLock::new(|| mapping_of(&CNSA2_SCHEMES[1..])),
};

#[cfg(test)]
mod tests {
    use super::*;

    fn profile_settings(
        profile: CryptoProfile,
        allow_tls12: bool,
        key_share: KeyShare,
    ) -> ProfileSettings {
        ProfileSettings::new(
            profile,
            &TlsProfiles::default().with_tls12(CryptoProfile::Standard, allow_tls12),
            key_share,
        )
    }

    /// Each profile offers its own suites, groups and schemes, in order, and
    /// a classical key share moves the classical groups first.
    #[test]
    fn each_profile_offers_its_own_lists() {
        use rustls::CipherSuite as C;
        use rustls::NamedGroup as G;

        let names = |p: ProfileSettings| {
            let suites: Vec<C> = p.cipher_suites().iter().map(|s| s.suite()).collect();
            let groups: Vec<G> = p.kx_groups().iter().map(|g| g.name()).collect();
            (suites, groups)
        };
        let aes256 = vec![C::TLS13_AES_256_GCM_SHA384];
        let standard_groups = vec![
            G::X25519MLKEM768,
            G::secp256r1MLKEM768,
            G::MLKEM1024,
            G::secp384r1,
            G::secp256r1,
        ];
        let cases: Vec<(&str, ProfileSettings, Vec<C>, Vec<G>)> = vec![
            (
                "standard",
                profile_settings(CryptoProfile::Standard, false, KeyShare::Profile),
                aes256.clone(),
                standard_groups.clone(),
            ),
            (
                "standard with allow_tls12",
                profile_settings(CryptoProfile::Standard, true, KeyShare::Profile),
                vec![
                    C::TLS13_AES_256_GCM_SHA384,
                    C::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
                    C::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
                ],
                standard_groups,
            ),
            (
                "standard, classical share first",
                profile_settings(CryptoProfile::Standard, false, KeyShare::Classical),
                aes256.clone(),
                vec![
                    G::secp384r1,
                    G::secp256r1,
                    G::X25519MLKEM768,
                    G::secp256r1MLKEM768,
                    G::MLKEM1024,
                ],
            ),
            (
                "cnsa2",
                profile_settings(CryptoProfile::Cnsa2, false, KeyShare::Profile),
                aes256.clone(),
                vec![G::MLKEM1024, super::super::hybrid::name(), G::secp384r1],
            ),
            (
                "cnsa2, classical share first",
                profile_settings(CryptoProfile::Cnsa2, false, KeyShare::Classical),
                aes256.clone(),
                vec![G::secp384r1, G::MLKEM1024, super::super::hybrid::name()],
            ),
            (
                "cnsa2-strict",
                profile_settings(CryptoProfile::Cnsa2Strict, false, KeyShare::Profile),
                aes256.clone(),
                vec![G::MLKEM1024],
            ),
            (
                "cnsa2-strict, classical share first, which it has none of",
                profile_settings(CryptoProfile::Cnsa2Strict, false, KeyShare::Classical),
                aes256,
                vec![G::MLKEM1024],
            ),
        ];
        for (name, p, suites, groups) in cases {
            assert_eq!(names(p), (suites, groups), "{name}");
        }

        let schemes = |profile| {
            let signatures = profile_settings(profile, false, KeyShare::Profile).signatures();
            let mapped: Vec<SignatureScheme> = signatures
                .mapping
                .iter()
                .map(|(scheme, _)| *scheme)
                .collect();
            (mapped, signatures.all.len())
        };
        assert_eq!(
            schemes(CryptoProfile::Cnsa2),
            (
                vec![
                    SignatureScheme::ECDSA_NISTP384_SHA384,
                    SignatureScheme::ML_DSA_87
                ],
                2
            ),
            "cnsa2 verifies ECDSA P-384 with SHA-384 and ML-DSA-87 certificates only"
        );
        assert_eq!(
            schemes(CryptoProfile::Cnsa2Strict),
            (vec![SignatureScheme::ML_DSA_87], 1),
            "cnsa2-strict verifies ML-DSA-87 certificates only"
        );
        let aws_lc_rs = aws_lc_rs_signatures();
        let standard = profile_settings(CryptoProfile::Standard, false, KeyShare::Profile);
        let (mapped, all) = schemes(CryptoProfile::Standard);
        let wanted: Vec<SignatureScheme> = aws_lc_rs
            .mapping
            .iter()
            .map(|(scheme, _)| *scheme)
            .filter(|scheme| *scheme != SignatureScheme::ED25519)
            .collect();
        assert_eq!(mapped, wanted, "standard is aws-lc-rs's set less Ed25519");
        assert_eq!(
            all,
            aws_lc_rs.all.len() - 1,
            "one Ed25519 algorithm dropped"
        );
        assert!(
            standard
                .signatures()
                .all
                .iter()
                .all(|alg| alg.public_key_alg_id() != alg_id::ED25519)
        );
        assert!(
            mapped.contains(&SignatureScheme::RSA_PKCS1_SHA256),
            "standard verifies RSA chains, such as AD CS RSA-2048"
        );
    }

    /// cnsa2 and cnsa2-strict never offer TLS 1.2, whatever the settings say.
    #[test]
    fn cnsa2_has_no_tls12() {
        let profiles = TlsProfiles::default()
            .with_tls12(CryptoProfile::Cnsa2, true)
            .with_tls12(CryptoProfile::Cnsa2Strict, true);
        for profile in [CryptoProfile::Cnsa2, CryptoProfile::Cnsa2Strict] {
            let p = ProfileSettings::new(profile, &profiles, KeyShare::Profile);
            assert!(!p.allow_tls12, "{profile}");
            assert_eq!(p.versions(), [&rustls::version::TLS13], "{profile}");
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
