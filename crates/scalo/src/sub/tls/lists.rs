// Project:   scalo
// File:      crates/scalo/src/sub/tls/lists.rs
// Purpose:   Each TLS profile as per-axis name lists, and the one lookup every name goes through
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A profile and an exception are the same data: per axis, a list of names.
//! Every name, a profile's or an exception's, resolves through [`find`]
//! against the items aws-lc-rs implements, plus scalo's SecP384r1MLKEM1024
//! hybrid. A name matches an item's rustls name, its IANA name or its code
//! point, case ignored and `-` matching `_`. No name table is kept, so every
//! item a rustls release adds is accepted with it.

use std::sync::LazyLock;

use rustls::crypto::aws_lc_rs::{ALL_CIPHER_SUITES, ALL_KX_GROUPS};
use rustls::crypto::{SupportedKxGroup, WebPkiSupportedAlgorithms};
use rustls::{SignatureScheme, SupportedCipherSuite, SupportedProtocolVersion};

use super::hybrid::SECP384R1MLKEM1024;
use crate::crypto::iana::{self, Registry};
use crate::crypto::presets;
use crate::crypto::{CryptoProfile, ExceptionAxis};

/// Each profile, per axis, most preferred first. Every profile's contents
/// are here.
const PROFILES: [(CryptoProfile, Names); 3] = [
    (
        CryptoProfile::Cnsa2,
        Names {
            versions: &["TLSv1_3"],
            ciphers: &["TLS_AES_256_GCM_SHA384"],
            groups: &["MLKEM1024", "SecP384r1MLKEM1024", "secp384r1"],
            signatures: &["ecdsa_secp384r1_sha384", "mldsa87"],
            signature_presets: &[],
        },
    ),
    (
        CryptoProfile::Cnsa2Strict,
        Names {
            versions: &["TLSv1_3"],
            ciphers: &["TLS_AES_256_GCM_SHA384"],
            groups: &["MLKEM1024"],
            signatures: &["mldsa87"],
            signature_presets: &[],
        },
    ),
    (
        CryptoProfile::PublicWeb,
        Names {
            versions: &["TLSv1_3", "TLSv1_2"],
            ciphers: &[
                "TLS_AES_256_GCM_SHA384",
                "TLS_AES_128_GCM_SHA256",
                "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
                "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
                "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
            ],
            groups: &[
                "MLKEM1024",
                "SecP384r1MLKEM1024",
                "secp384r1",
                "X25519MLKEM768",
                "x25519",
                "secp256r1",
            ],
            signatures: &["ecdsa_secp384r1_sha384", "mldsa87"],
            signature_presets: &["public_pki"],
        },
    ),
];

/// One profile's names.
struct Names {
    versions: &'static [&'static str],
    ciphers: &'static [&'static str],
    groups: &'static [&'static str],
    /// Schemes held to the key each names.
    signatures: &'static [&'static str],
    /// Presets whose schemes are added after, each on its key's curve or a
    /// larger one, as an exception's are.
    signature_presets: &'static [&'static str],
}

/// Resolved items per axis, most preferred first.
#[derive(Debug, Clone, Default)]
pub(crate) struct Lists {
    pub(crate) versions: Vec<&'static SupportedProtocolVersion>,
    pub(crate) suites: Vec<SupportedCipherSuite>,
    pub(crate) groups: Vec<&'static dyn SupportedKxGroup>,
    pub(crate) schemes: Vec<SignatureScheme>,
}

impl PartialEq for Lists {
    fn eq(&self, other: &Self) -> bool {
        let groups = |l: &Self| l.groups.iter().map(|g| g.name()).collect::<Vec<_>>();
        self.versions == other.versions
            && self.suites == other.suites
            && groups(self) == groups(other)
            && self.schemes == other.schemes
    }
}

impl Eq for Lists {}

impl Lists {
    /// The items on `axis`, by IANA name, else rustls's, else code point.
    pub(crate) fn labels(&self, axis: ExceptionAxis) -> Vec<String> {
        match axis {
            ExceptionAxis::Versions => self
                .versions
                .iter()
                .map(|v| version_item(v).label())
                .collect(),
            ExceptionAxis::Ciphers => self.suites.iter().map(|s| suite_item(*s).label()).collect(),
            ExceptionAxis::Groups => self.groups.iter().map(|g| group_item(*g).label()).collect(),
            ExceptionAxis::Signatures => self
                .schemes
                .iter()
                .map(|s| scheme_item(*s).label())
                .collect(),
        }
    }

    /// Whether `name` resolves to an item already on `axis`.
    pub(crate) fn has(&self, axis: ExceptionAxis, name: &str) -> bool {
        match axis {
            ExceptionAxis::Versions => self.versions.iter().any(|v| version_item(v).is(name)),
            ExceptionAxis::Ciphers => self.suites.iter().any(|s| suite_item(*s).is(name)),
            ExceptionAxis::Groups => self.groups.iter().any(|g| group_item(*g).is(name)),
            ExceptionAxis::Signatures => self.schemes.iter().any(|s| scheme_item(*s).is(name)),
        }
    }

    /// Whether `found` is already on its axis.
    pub(crate) fn holds(&self, found: Found) -> bool {
        match found {
            Found::Version(v) => self.versions.contains(&v),
            Found::Suite(s) => self.suites.contains(&s),
            Found::Group(g) => self.groups.iter().any(|have| have.name() == g.name()),
            Found::Scheme(s) => self.schemes.contains(&s),
        }
    }

    /// Add `found` on its axis unless it is already there.
    pub(crate) fn push(&mut self, found: Found) {
        if self.holds(found) {
            return;
        }
        match found {
            Found::Version(v) => self.versions.push(v),
            Found::Suite(s) => self.suites.push(s),
            Found::Group(g) => self.groups.push(g),
            Found::Scheme(s) => self.schemes.push(s),
        }
    }

    /// Every entry of `more` after this list's own.
    pub(crate) fn extended(&self, more: &Self) -> Self {
        let mut lists = self.clone();
        more.versions
            .iter()
            .for_each(|v| lists.push(Found::Version(v)));
        more.suites
            .iter()
            .for_each(|s| lists.push(Found::Suite(*s)));
        more.groups
            .iter()
            .for_each(|g| lists.push(Found::Group(*g)));
        more.schemes
            .iter()
            .for_each(|s| lists.push(Found::Scheme(*s)));
        lists
    }
}

/// One item [`find`] resolved a name to.
#[derive(Clone, Copy)]
pub(crate) enum Found {
    Version(&'static SupportedProtocolVersion),
    Suite(SupportedCipherSuite),
    Group(&'static dyn SupportedKxGroup),
    Scheme(SignatureScheme),
}

/// The item on `axis` that `name` names, from what the TLS stack has.
pub(crate) fn find(axis: ExceptionAxis, name: &str) -> Option<Found> {
    match axis {
        ExceptionAxis::Versions => versions()
            .find(|v| version_item(v).is(name))
            .map(Found::Version),
        ExceptionAxis::Ciphers => suites().find(|s| suite_item(*s).is(name)).map(Found::Suite),
        ExceptionAxis::Groups => groups().find(|g| group_item(*g).is(name)).map(Found::Group),
        ExceptionAxis::Signatures => schemes()
            .find(|s| scheme_item(*s).is(name))
            .map(Found::Scheme),
    }
}

/// Every version the TLS stack has.
pub(crate) fn versions() -> impl Iterator<Item = &'static SupportedProtocolVersion> {
    rustls::ALL_VERSIONS.iter().copied()
}

/// Every cipher suite the TLS stack has.
pub(crate) fn suites() -> impl Iterator<Item = SupportedCipherSuite> {
    ALL_CIPHER_SUITES.iter().copied()
}

/// Every key-exchange group the TLS stack has.
pub(crate) fn groups() -> impl Iterator<Item = &'static dyn SupportedKxGroup> {
    ALL_KX_GROUPS
        .iter()
        .copied()
        .chain(std::iter::once(SECP384R1MLKEM1024))
}

/// Every signature scheme the TLS stack verifies.
pub(crate) fn schemes() -> impl Iterator<Item = SignatureScheme> {
    provider_signatures()
        .mapping
        .iter()
        .map(|(scheme, _)| *scheme)
}

/// aws-lc-rs's verification set, which every scheme comes from.
pub(crate) fn provider_signatures() -> WebPkiSupportedAlgorithms {
    rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms
}

/// One profile resolved: its lists, and how many of its schemes are held to
/// the key each names.
struct Resolved {
    profile: CryptoProfile,
    lists: Lists,
    held_schemes: usize,
}

static RESOLVED: LazyLock<Vec<Resolved>> = LazyLock::new(|| {
    PROFILES
        .iter()
        .map(|(profile, names)| {
            let mut lists = Lists::default();
            for (axis, names) in [
                (ExceptionAxis::Versions, names.versions),
                (ExceptionAxis::Ciphers, names.ciphers),
                (ExceptionAxis::Groups, names.groups),
                (ExceptionAxis::Signatures, names.signatures),
            ] {
                for name in names {
                    let found = find(axis, name).unwrap_or_else(|| {
                        panic!("profile {profile} names {axis} `{name}`, which the TLS stack lacks")
                    });
                    lists.push(found);
                }
            }
            let held_schemes = lists.schemes.len();
            for name in names.signature_presets {
                let preset = presets::find(ExceptionAxis::Signatures, name)
                    .unwrap_or_else(|| panic!("profile {profile} names no preset `{name}`"));
                schemes()
                    .filter(|s| scheme_item(*s).iana.is_some_and(|n| preset.rule.matches(n)))
                    .for_each(|s| lists.push(Found::Scheme(s)));
            }
            Resolved {
                profile: *profile,
                lists,
                held_schemes,
            }
        })
        .collect()
});

/// `profile`'s row.
fn resolved(profile: CryptoProfile) -> &'static Resolved {
    RESOLVED
        .iter()
        .find(|r| r.profile == profile)
        .unwrap_or_else(|| panic!("profile {profile} has no row in the profile table"))
}

/// The lists of `profile`.
pub(crate) fn profile_lists(profile: CryptoProfile) -> &'static Lists {
    &resolved(profile).lists
}

/// `profile`'s schemes held to the key each names, and those after, which
/// take that key's curve or a larger one.
pub(crate) fn profile_schemes(
    profile: CryptoProfile,
) -> (&'static [SignatureScheme], &'static [SignatureScheme]) {
    let row = resolved(profile);
    row.lists.schemes.split_at(row.held_schemes)
}

/// One item's names and code point.
pub(crate) struct Item {
    pub(crate) rustls: Option<&'static str>,
    pub(crate) iana: Option<&'static str>,
    pub(crate) code: u16,
}

impl Item {
    pub(crate) fn is(&self, name: &str) -> bool {
        self.rustls.is_some_and(|n| iana::same_name(n, name))
            || self.iana.is_some_and(|n| iana::same_name(n, name))
            || iana::parse_code(name) == Some(self.code)
    }

    /// The IANA name, else rustls's, else the code point.
    pub(crate) fn label(&self) -> String {
        self.iana
            .or(self.rustls)
            .map_or_else(|| iana::format_code(self.code), str::to_string)
    }
}

pub(crate) fn version_item(version: &SupportedProtocolVersion) -> Item {
    Item {
        rustls: version.version.as_str(),
        iana: None,
        code: version.version.into(),
    }
}

pub(crate) fn suite_item(suite: SupportedCipherSuite) -> Item {
    let code = suite.suite().into();
    Item {
        rustls: suite.suite().as_str(),
        iana: iana::name(Registry::Ciphers, code),
        code,
    }
}

pub(crate) fn group_item(group: &dyn SupportedKxGroup) -> Item {
    let code = group.name().into();
    Item {
        rustls: group.name().as_str(),
        iana: iana::name(Registry::Groups, code),
        code,
    }
}

pub(crate) fn scheme_item(scheme: SignatureScheme) -> Item {
    let code = scheme.into();
    Item {
        rustls: scheme.as_str(),
        iana: iana::name(Registry::Signatures, code),
        code,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every profile's names resolve, in order, to the items the profile
    /// offers.
    #[test]
    fn each_profile_resolves_to_its_lists() {
        use ExceptionAxis::{Ciphers, Groups, Signatures, Versions};

        // (profile, versions, ciphers, groups, signatures)
        let cases = [
            (
                CryptoProfile::Cnsa2,
                vec!["TLSv1_3"],
                vec!["TLS_AES_256_GCM_SHA384"],
                vec!["MLKEM1024", "SecP384r1MLKEM1024", "secp384r1"],
                vec!["ecdsa_secp384r1_sha384", "mldsa87"],
            ),
            (
                CryptoProfile::Cnsa2Strict,
                vec!["TLSv1_3"],
                vec!["TLS_AES_256_GCM_SHA384"],
                vec!["MLKEM1024"],
                vec!["mldsa87"],
            ),
            (
                CryptoProfile::PublicWeb,
                vec!["TLSv1_3", "TLSv1_2"],
                vec![
                    "TLS_AES_256_GCM_SHA384",
                    "TLS_AES_128_GCM_SHA256",
                    "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                    "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
                    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
                    "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
                ],
                vec![
                    "MLKEM1024",
                    "SecP384r1MLKEM1024",
                    "secp384r1",
                    "X25519MLKEM768",
                    "x25519",
                    "secp256r1",
                ],
                vec![
                    "ecdsa_secp384r1_sha384",
                    "mldsa87",
                    "ecdsa_secp256r1_sha256",
                    "ecdsa_secp521r1_sha512",
                    "rsa_pss_rsae_sha512",
                    "rsa_pss_rsae_sha384",
                    "rsa_pss_rsae_sha256",
                    "rsa_pkcs1_sha512",
                    "rsa_pkcs1_sha384",
                    "rsa_pkcs1_sha256",
                ],
            ),
        ];
        for (profile, versions, ciphers, groups, signatures) in cases {
            let lists = profile_lists(profile);
            for (axis, want) in [
                (Versions, versions),
                (Ciphers, ciphers),
                (Groups, groups),
                (Signatures, signatures),
            ] {
                assert_eq!(lists.labels(axis), want, "{profile} {axis}");
            }
        }
        assert_eq!(PROFILES.map(|(p, _)| p), CryptoProfile::ALL);
        for profile in CryptoProfile::ALL {
            let lists = profile.openssl_lists();
            let own = profile_lists(profile);
            assert_eq!(
                own.labels(Groups).join(":"),
                lists.groups,
                "{profile} groups"
            );
            assert_eq!(
                own.labels(Signatures).join(":"),
                lists.sigalgs,
                "{profile} sigalgs"
            );
            let (held, open) = profile_schemes(profile);
            assert_eq!(held.len(), 2.min(own.schemes.len()), "{profile}");
            assert_eq!(
                open.is_empty(),
                profile != CryptoProfile::PublicWeb,
                "{profile}"
            );
        }
    }

    /// The code point of the item `found` is.
    fn code_of(found: Found) -> u16 {
        match found {
            Found::Version(version) => version.version.into(),
            Found::Suite(suite) => suite.suite().into(),
            Found::Group(group) => group.name().into(),
            Found::Scheme(scheme) => scheme.into(),
        }
    }

    /// The names each axis takes are the rustls aws-lc-rs provider's items,
    /// plus the hybrid group, and [`find`] resolves each one by its IANA name,
    /// its rustls name and its code point.
    #[test]
    fn the_accepted_items_are_the_providers() {
        use ExceptionAxis::{Ciphers, Groups, Signatures, Versions};

        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let suite_codes: Vec<u16> = suites().map(|s| suite_item(s).code).collect();
        let group_codes: Vec<u16> = groups().map(|g| group_item(g).code).collect();
        for suite in &provider.cipher_suites {
            let code = suite_item(*suite).code;
            assert!(suite_codes.contains(&code), "{:?}", suite.suite());
        }
        for group in &provider.kx_groups {
            let code = group_item(*group).code;
            assert!(group_codes.contains(&code), "{:?}", group.name());
        }
        let all_suites: Vec<u16> = ALL_CIPHER_SUITES
            .iter()
            .map(|s| suite_item(*s).code)
            .collect();
        assert_eq!(suite_codes, all_suites);
        let mut all_groups: Vec<u16> = ALL_KX_GROUPS.iter().map(|g| group_item(*g).code).collect();
        all_groups.push(super::super::hybrid::name().into());
        assert_eq!(group_codes, all_groups);
        assert_eq!(
            schemes().collect::<Vec<_>>(),
            provider
                .signature_verification_algorithms
                .supported_schemes()
        );
        assert_eq!(versions().count(), rustls::ALL_VERSIONS.len());

        let items = versions()
            .map(|v| (Versions, version_item(v)))
            .chain(suites().map(|s| (Ciphers, suite_item(s))))
            .chain(groups().map(|g| (Groups, group_item(g))))
            .chain(schemes().map(|s| (Signatures, scheme_item(s))));
        for (axis, item) in items {
            assert!(
                axis == Versions || item.iana.is_some(),
                "{axis} {} has no IANA name",
                iana::format_code(item.code)
            );
            let forms = [
                item.iana.map(str::to_string),
                item.rustls.map(str::to_string),
                Some(iana::format_code(item.code)),
            ];
            for name in forms.into_iter().flatten() {
                assert_eq!(
                    find(axis, &name).map(code_of),
                    Some(item.code),
                    "{axis} `{name}`"
                );
            }
        }
    }

    /// A name matches by IANA name, rustls name or code point, case and `-`
    /// aside, and nothing else.
    #[test]
    fn a_name_matches_each_of_its_forms() {
        use ExceptionAxis::{Ciphers, Groups, Signatures, Versions};

        // (axis, name, the IANA name it finds)
        let cases = [
            (
                Ciphers,
                "TLS_AES_128_GCM_SHA256",
                Some("TLS_AES_128_GCM_SHA256"),
            ),
            (
                Ciphers,
                "TLS13_AES_128_GCM_SHA256",
                Some("TLS_AES_128_GCM_SHA256"),
            ),
            (
                Ciphers,
                "tls-aes-128-gcm-sha256",
                Some("TLS_AES_128_GCM_SHA256"),
            ),
            (Ciphers, "0x1301", Some("TLS_AES_128_GCM_SHA256")),
            (Ciphers, "TLS_RSA_WITH_RC4_128_MD5", None),
            (Groups, "x25519", Some("x25519")),
            (Groups, "0x11ed", Some("SecP384r1MLKEM1024")),
            (Groups, "secp384r1mlkem1024", Some("SecP384r1MLKEM1024")),
            (Groups, "brainpoolP256r1", None),
            (
                Signatures,
                "ECDSA_NISTP256_SHA256",
                Some("ecdsa_secp256r1_sha256"),
            ),
            (
                Signatures,
                "rsa-pss-rsae-sha256",
                Some("rsa_pss_rsae_sha256"),
            ),
            (Signatures, "rsa_pkcs1_sha1", None),
            (Versions, "TLSv1_2", Some("TLSv1_2")),
            (Versions, "0x0303", Some("TLSv1_2")),
            (Versions, "TLSv1_1", None),
        ];
        for (axis, name, want) in cases {
            let mut lists = Lists::default();
            if let Some(found) = find(axis, name) {
                lists.push(found);
            }
            assert_eq!(
                lists.labels(axis).first().map(String::as_str),
                want,
                "{axis} {name}"
            );
        }
    }
}
