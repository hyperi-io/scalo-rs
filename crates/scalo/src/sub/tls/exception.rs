// Project:   scalo
// File:      crates/scalo/src/sub/tls/exception.rs
// Purpose:   A TLS exception resolved to the items it adds to the profile
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each exception name resolves through [`find`], the lookup a profile's own
//! names go through, so an exception takes any item the TLS stack has.

use std::collections::BTreeSet;
use std::sync::{LazyLock, Mutex, PoisonError};

use super::lists::{Found, Lists, find, profile_lists, scheme_item, schemes, suite_item, suites};
use crate::crypto::catalogue::{self, Entry};
use crate::crypto::presets::{self, Preset};
use crate::crypto::{
    CryptoProfile, ExceptionAxis, ExceptionError, TlsException, built_in_exceptions,
};

/// A [`TlsException`] resolved to the items it adds to a profile.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Widening {
    name: String,
    reason: String,
    added: Lists,
}

/// What an exception adds, in OpenSSL 3.5's names.
#[cfg_attr(
    not(feature = "transport-kafka-config"),
    allow(
        dead_code,
        reason = "used only with the `transport-kafka-config` feature"
    )
)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct OpenSslAdditions {
    /// Whether it enables TLS 1.2.
    pub(crate) tls12: bool,
    /// Its TLS 1.2 suites, for `SSL_CTX_set_cipher_list`.
    pub(crate) tls12_ciphers: Vec<&'static str>,
    /// Its TLS 1.3 suites, for `SSL_CTX_set_ciphersuites`.
    pub(crate) tls13_ciphers: Vec<String>,
    /// Its groups, for `SSL_CTX_set1_groups_list`.
    pub(crate) groups: Vec<String>,
    /// Its signature schemes, for `SSL_CTX_set1_sigalgs_list`.
    pub(crate) sigalgs: Vec<String>,
}

/// OpenSSL's name for each TLS 1.2 suite the TLS stack has, by IANA name.
/// OpenSSL takes IANA names for groups, signatures and TLS 1.3 suites, but
/// not in a TLS 1.2 cipher list.
#[cfg_attr(
    not(feature = "transport-kafka-config"),
    allow(
        dead_code,
        reason = "used only with the `transport-kafka-config` feature"
    )
)]
const OPENSSL_TLS12: [(&str, &str); 6] = [
    (
        "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
        "ECDHE-ECDSA-AES256-GCM-SHA384",
    ),
    (
        "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
        "ECDHE-ECDSA-AES128-GCM-SHA256",
    ),
    (
        "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256",
        "ECDHE-ECDSA-CHACHA20-POLY1305",
    ),
    (
        "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
        "ECDHE-RSA-AES256-GCM-SHA384",
    ),
    (
        "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
        "ECDHE-RSA-AES128-GCM-SHA256",
    ),
    (
        "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256",
        "ECDHE-RSA-CHACHA20-POLY1305",
    ),
];

/// One exception being resolved against one profile.
struct Resolver<'a> {
    profile: CryptoProfile,
    own: &'static Lists,
    exception: &'a TlsException,
}

impl Resolver<'_> {
    fn error(&self, axis: ExceptionAxis, what: &str) -> ExceptionError {
        ExceptionError(format!(
            "TLS exception `{}` {axis}: {what}",
            self.exception.name()
        ))
    }

    /// The item `name` names on `axis`, refusing an unknown name or one the
    /// profile has.
    fn item(&self, axis: ExceptionAxis, name: &str) -> Result<Found, ExceptionError> {
        if self.own.has(axis, name) {
            return Err(self.error(
                axis,
                &format!(
                    "`{name}` is already in profile {}, and an exception only adds",
                    self.profile
                ),
            ));
        }
        find(axis, name).ok_or_else(|| {
            self.error(
                axis,
                &format!("`{name}` is not one this build has: `tls names` lists them"),
            )
        })
    }

    /// The items of `entry` the profile lacks and the TLS stack has.
    fn entry(&self, entry: &Entry, added: &mut Lists) -> Result<(), ExceptionError> {
        let mut adds = false;
        for axis in ExceptionAxis::ALL {
            for found in entry.names(axis).iter().filter_map(|name| find(axis, name)) {
                if !self.own.holds(found) {
                    added.push(found);
                    adds = true;
                }
            }
        }
        if adds {
            return Ok(());
        }
        Err(ExceptionError(format!(
            "TLS exception `{}` extends `{}`: it adds nothing to profile {} that this build has",
            self.exception.name(),
            entry.name(),
            self.profile
        )))
    }

    /// The exception's additions: its `extends` entries, then axis by axis.
    fn resolve(&self) -> Result<Lists, ExceptionError> {
        let mut added = Lists::default();
        for name in self.exception.extended() {
            let entry = catalogue::find(name).ok_or_else(|| {
                ExceptionError(format!(
                    "TLS exception `{}` extends `{name}`: not a configuration scalo has: use {}",
                    self.exception.name(),
                    catalogue::names()
                ))
            })?;
            self.entry(entry, &mut added)?;
        }
        let mut cipher_rules: Vec<&Preset> = Vec::new();
        for axis in ExceptionAxis::ALL {
            for name in self.exception.names(axis) {
                match presets::find(axis, name) {
                    Some(preset) => {
                        let found = self.preset(preset)?;
                        if found.is_empty() && preset.rule.axis == axis {
                            return Err(self.error(
                                axis,
                                &format!(
                                    "preset `{name}` adds nothing to profile {}",
                                    self.profile
                                ),
                            ));
                        }
                        for f in found {
                            added.push(f);
                        }
                        if preset.rule.axis != axis {
                            cipher_rules.push(preset);
                        }
                    }
                    None => added.push(self.item(axis, name)?),
                }
            }
        }
        let tls12 = added.versions.contains(&&rustls::version::TLS12);
        let has_tls12 = tls12 || self.own.versions.contains(&&rustls::version::TLS12);
        if let Some(suite) = added.suites.iter().find(|s| s.tls13().is_none())
            && !has_tls12
        {
            let name = suite_item(*suite).label();
            return Err(self.error(
                ExceptionAxis::Ciphers,
                &format!(
                    "`{name}` is a TLS 1.2 suite, and the exception doesn't enable TLS 1.2: add \
                     `versions: tls12`"
                ),
            ));
        }
        let named_tls12 = added.suites.iter().any(|s| s.tls13().is_none());
        for preset in cipher_rules {
            if preset.rule.only_if_none_named && named_tls12 {
                continue;
            }
            suites()
                .filter(|s| s.tls13().is_none())
                .filter(|s| suite_item(*s).iana.is_some_and(|n| preset.rule.matches(n)))
                .for_each(|s| added.push(Found::Suite(s)));
        }
        if tls12 && !added.suites.iter().any(|s| s.tls13().is_none()) {
            return Err(self.error(
                ExceptionAxis::Versions,
                "TLS 1.2 needs a TLS 1.2 suite: name one in `ciphers`, or write `versions: tls12`",
            ));
        }
        Ok(added)
    }

    /// The items `preset` adds on its own axis: its versions, or the schemes
    /// its rule picks that the profile lacks. A rule on another axis is
    /// applied once every name is read.
    fn preset(&self, preset: &Preset) -> Result<Vec<Found>, ExceptionError> {
        let mut found = Vec::new();
        for version in preset.versions() {
            found.push(self.item(ExceptionAxis::Versions, &format!("{version:#06x}"))?);
        }
        if preset.rule.axis == ExceptionAxis::Signatures {
            found.extend(
                schemes()
                    .filter(|s| !self.own.schemes.contains(s))
                    .filter(|s| scheme_item(*s).iana.is_some_and(|n| preset.rule.matches(n)))
                    .map(Found::Scheme),
            );
        }
        Ok(found)
    }
}

impl Widening {
    /// What `exception` adds to `profile`.
    ///
    /// # Errors
    ///
    /// See [`ProfileSettings::with_exception`](super::ProfileSettings::with_exception).
    pub(crate) fn resolve(
        profile: CryptoProfile,
        exception: &TlsException,
    ) -> Result<Self, ExceptionError> {
        exception.validate()?;
        if !profile.takes_exceptions() {
            let takers = crate::crypto::profile_list(
                CryptoProfile::ALL
                    .into_iter()
                    .filter(|p| p.takes_exceptions() && !p.client_only()),
            );
            return Err(ExceptionError(format!(
                "TLS exception `{}`: profile {profile} takes no exception: name {takers} for a \
                 connection that needs one",
                exception.name(),
            )));
        }
        let resolver = Resolver {
            profile,
            own: profile_lists(profile),
            exception,
        };
        Ok(Self {
            name: exception.name().to_string(),
            reason: exception.reason().to_string(),
            added: resolver.resolve()?,
        })
    }

    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The items the exception adds, per axis.
    pub(crate) fn added(&self) -> &Lists {
        &self.added
    }

    /// The additions in OpenSSL 3.5's names.
    ///
    /// # Errors
    ///
    /// A TLS 1.2 suite with no entry in [`OPENSSL_TLS12`].
    #[cfg_attr(
        not(feature = "transport-kafka-config"),
        allow(
            dead_code,
            reason = "used only with the `transport-kafka-config` feature"
        )
    )]
    pub(crate) fn openssl(&self) -> Result<OpenSslAdditions, ExceptionError> {
        let mut additions = OpenSslAdditions {
            tls12: self.added.versions.contains(&&rustls::version::TLS12),
            groups: self.added.labels(ExceptionAxis::Groups),
            sigalgs: self.added.labels(ExceptionAxis::Signatures),
            ..OpenSslAdditions::default()
        };
        for suite in &self.added.suites {
            let iana = suite_item(*suite).label();
            if suite.tls13().is_some() {
                additions.tls13_ciphers.push(iana);
                continue;
            }
            let openssl = OPENSSL_TLS12
                .iter()
                .find(|(name, _)| *name == iana)
                .ok_or_else(|| {
                    ExceptionError(format!(
                        "TLS exception `{}` ciphers: `{iana}` has no OpenSSL name scalo knows",
                        self.name
                    ))
                })?;
            additions.tls12_ciphers.push(openssl.1);
        }
        Ok(additions)
    }

    /// Log the exception and the `lists` it gives the first time this process
    /// builds `connection` on it, blank when the caller has no name.
    pub(crate) fn log_once(&self, profile: CryptoProfile, connection: Option<&str>, lists: &Lists) {
        static LOGGED: LazyLock<Mutex<BTreeSet<String>>> = LazyLock::new(Mutex::default);
        let [versions, ciphers, groups, signatures] =
            ExceptionAxis::ALL.map(|axis| lists.labels(axis).join(","));
        let connection = connection.unwrap_or("");
        let key = format!(
            "{connection}|{}|{}|{profile}|{versions}|{ciphers}|{groups}|{signatures}",
            self.name, self.reason
        );
        let first = LOGGED
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key);
        if first {
            tracing::warn!(
                connection,
                exception = %self.name,
                reason = %self.reason,
                profile = profile.as_str(),
                versions,
                ciphers,
                groups,
                signatures,
                "TLS exception widens the profile for the connections that name it"
            );
        }
    }
}

/// What `tls names` prints: each profile's lists, then every name each
/// exception axis takes and what each preset and `extends` entry gives the
/// default profile.
#[must_use]
pub fn names_report() -> String {
    use std::fmt::Write as _;

    use super::lists::{Item, group_item, groups, version_item, versions};

    let mut out = String::new();
    let line = |out: &mut String, item: &Item| {
        let _ = writeln!(
            out,
            "  {:<48} {:<40} {}",
            item.iana.unwrap_or("-"),
            item.rustls.unwrap_or("-"),
            crate::crypto::iana::format_code(item.code)
        );
    };
    for profile in CryptoProfile::ALL {
        let lists = profile_lists(profile);
        let takes = if profile.takes_exceptions() {
            "takes exceptions"
        } else {
            "takes no exception"
        };
        let clients = if profile.client_only() {
            ", clients only"
        } else {
            ""
        };
        let _ = writeln!(out, "profile {profile} ({takes}{clients})");
        for axis in ExceptionAxis::ALL {
            let _ = writeln!(out, "  {axis}: {}", lists.labels(axis).join(", "));
        }
        let _ = writeln!(out);
    }
    let _ = writeln!(
        out,
        "An exception names an item by IANA name, rustls name or code point, case ignored and \
         - matching _."
    );
    for axis in ExceptionAxis::ALL {
        let _ = writeln!(out, "\n{axis}  (IANA name, rustls name, code point)");
        let items: Vec<Item> = match axis {
            ExceptionAxis::Versions => versions().map(version_item).collect(),
            ExceptionAxis::Ciphers => suites().map(suite_item).collect(),
            ExceptionAxis::Groups => groups().map(group_item).collect(),
            ExceptionAxis::Signatures => schemes().map(scheme_item).collect(),
        };
        for item in &items {
            line(&mut out, item);
        }
        for preset in presets::all().iter().filter(|p| p.axis == axis) {
            let _ = writeln!(out, "  preset {}: {}", preset.name, expansion(preset));
        }
    }
    let _ = writeln!(
        out,
        "\nextends  (what each published configuration gives profile {})",
        CryptoProfile::default()
    );
    for entry in catalogue::all() {
        let exception = TlsException::new("extends", "r").extends([entry.name()]);
        let _ = writeln!(out, "  {}: {}", entry.name(), gives(&exception));
    }
    let _ = writeln!(
        out,
        "\nbuilt-in exceptions  (written `exception: <name>`, what each gives profile {})",
        CryptoProfile::default()
    );
    for exception in built_in_exceptions() {
        let _ = writeln!(out, "  {}: {}", exception.name(), gives(&exception));
    }
    out
}

/// What `preset` gives the default profile, axis by axis.
fn expansion(preset: &Preset) -> String {
    let exception = match preset.axis {
        ExceptionAxis::Versions => TlsException::new("preset", "r").versions([&preset.name]),
        ExceptionAxis::Ciphers => TlsException::new("preset", "r").ciphers([&preset.name]),
        ExceptionAxis::Groups => TlsException::new("preset", "r").groups([&preset.name]),
        ExceptionAxis::Signatures => TlsException::new("preset", "r").signatures([&preset.name]),
    };
    gives(&exception)
}

/// What `exception` gives the default profile, axis by axis.
fn gives(exception: &TlsException) -> String {
    match Widening::resolve(CryptoProfile::default(), exception) {
        Ok(widening) => ExceptionAxis::ALL
            .into_iter()
            .filter_map(|axis| {
                let labels = widening.added.labels(axis);
                (!labels.is_empty()).then(|| format!("{axis} {}", labels.join(", ")))
            })
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => e.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::KeyShare;
    use crate::tls::ProfileSettings;

    /// Per axis: an accepted entry, a rejected name, and the refusals for a
    /// TLS 1.2 suite without TLS 1.2, TLS 1.2 without a suite, an item the
    /// profile has, and a profile that takes no exception.
    #[expect(clippy::too_many_lines, reason = "one row per case")]
    #[test]
    fn each_axis_accepts_known_names_and_refuses_the_rest() {
        let base = || TlsException::new("edge", "a reason");
        let added = |e: &TlsException| {
            Widening::resolve(CryptoProfile::Cnsa2, e)
                .map(|w| ExceptionAxis::ALL.map(|axis| w.added.labels(axis)))
                .map_err(|e| e.to_string())
        };
        let none = Vec::<String>::new;
        let names = |names: &[&str]| names.iter().map(|n| (*n).to_string()).collect::<Vec<_>>();
        // (case, exception, what each axis adds, or the error)
        let cases: Vec<(&str, TlsException, Result<[Vec<String>; 4], &str>)> = vec![
            (
                "versions: tls12 adds the ECDHE AES-256-GCM suites",
                base().versions(["tls12"]),
                Ok([
                    names(&["TLSv1_2"]),
                    names(&[
                        "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384",
                        "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
                    ]),
                    none(),
                    none(),
                ]),
            ),
            (
                "a version by code point, with a suite named",
                base()
                    .versions(["0x0303"])
                    .ciphers(["tls-ecdhe-rsa-with-aes-128-gcm-sha256"]),
                Ok([
                    names(&["TLSv1_2"]),
                    names(&["TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"]),
                    none(),
                    none(),
                ]),
            ),
            (
                "tls12 with a named TLS 1.2 suite takes only that suite",
                base()
                    .versions(["tls12"])
                    .ciphers(["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"]),
                Ok([
                    names(&["TLSv1_2"]),
                    names(&["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"]),
                    none(),
                    none(),
                ]),
            ),
            (
                "a TLS 1.3 cipher by rustls name",
                base().ciphers(["TLS13_AES_128_GCM_SHA256"]),
                Ok([none(), names(&["TLS_AES_128_GCM_SHA256"]), none(), none()]),
            ),
            (
                "groups by IANA name and code point",
                base().groups(["X25519MLKEM768", "0x0017"]),
                Ok([
                    none(),
                    none(),
                    names(&["X25519MLKEM768", "secp256r1"]),
                    none(),
                ]),
            ),
            (
                "a signature by IANA name",
                base().signatures(["ecdsa_secp256r1_sha256"]),
                Ok([none(), none(), none(), names(&["ecdsa_secp256r1_sha256"])]),
            ),
            (
                "public_pki",
                base().signatures(["public_pki"]),
                Ok([
                    none(),
                    none(),
                    none(),
                    names(&[
                        "ecdsa_secp256r1_sha256",
                        "ecdsa_secp521r1_sha512",
                        "rsa_pss_rsae_sha512",
                        "rsa_pss_rsae_sha384",
                        "rsa_pss_rsae_sha256",
                        "rsa_pkcs1_sha512",
                        "rsa_pkcs1_sha384",
                        "rsa_pkcs1_sha256",
                    ]),
                ]),
            ),
            (
                "the public-rest built-in",
                TlsException::built_in("public-rest").unwrap(),
                Ok([
                    none(),
                    none(),
                    names(&["x25519"]),
                    names(&[
                        "ecdsa_secp256r1_sha256",
                        "ecdsa_secp521r1_sha512",
                        "rsa_pss_rsae_sha512",
                        "rsa_pss_rsae_sha384",
                        "rsa_pss_rsae_sha256",
                        "rsa_pkcs1_sha512",
                        "rsa_pkcs1_sha384",
                        "rsa_pkcs1_sha256",
                    ]),
                ]),
            ),
            (
                "an unknown version",
                base().versions(["tls11"]),
                Err("TLS exception `edge` versions: `tls11` is not one this build has"),
            ),
            (
                "TLS 1.3 is the profile's",
                base().versions(["TLSv1_3"]),
                Err("`TLSv1_3` is already in profile cnsa2, and an exception only adds"),
            ),
            (
                "an unknown cipher",
                base().ciphers(["TLS_RSA_WITH_RC4_128_MD5"]),
                Err("ciphers: `TLS_RSA_WITH_RC4_128_MD5` is not one this build has"),
            ),
            (
                "a TLS 1.2 suite without TLS 1.2",
                base().ciphers(["TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"]),
                Err("is a TLS 1.2 suite, and the exception doesn't enable TLS 1.2"),
            ),
            (
                "TLS 1.2 with only a TLS 1.3 suite",
                base()
                    .versions(["TLSv1_2"])
                    .ciphers(["TLS_AES_128_GCM_SHA256"]),
                Err("versions: TLS 1.2 needs a TLS 1.2 suite"),
            ),
            (
                "the profile's own cipher",
                base().ciphers(["TLS_AES_256_GCM_SHA384"]),
                Err("`TLS_AES_256_GCM_SHA384` is already in profile cnsa2"),
            ),
            (
                "an unknown group",
                base().groups(["brainpoolP256r1"]),
                Err("groups: `brainpoolP256r1` is not one this build has"),
            ),
            (
                "the profile's own group",
                base().groups(["secp384r1"]),
                Err("`secp384r1` is already in profile cnsa2"),
            ),
            (
                "an unknown signature",
                base().signatures(["rsa_pkcs1_sha1"]),
                Err("signatures: `rsa_pkcs1_sha1` is not one this build has"),
            ),
            (
                "the profile's own signature",
                base().signatures(["mldsa87"]),
                Err("`mldsa87` is already in profile cnsa2"),
            ),
            (
                "no reason",
                TlsException::new("edge", "").groups(["x25519"]),
                Err("TLS exception `edge`: `reason` is required"),
            ),
        ];
        for (case, exception, want) in cases {
            match (added(&exception), want) {
                (Ok(got), Ok(want)) => assert_eq!(got, want, "{case}"),
                (Err(error), Err(want)) => assert!(error.contains(want), "{case}: {error}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
        }
        let strict = Widening::resolve(
            CryptoProfile::Cnsa2Strict,
            &base().signatures(["public_pki"]),
        )
        .unwrap_err()
        .to_string();
        assert_eq!(
            strict,
            "TLS exception `edge`: profile cnsa2-strict takes no exception: name cnsa2 for a \
             connection that needs one"
        );
        let web = |e: &TlsException| {
            Widening::resolve(CryptoProfile::PublicWeb, e)
                .map(|w| w.added.labels(ExceptionAxis::Ciphers))
                .map_err(|e| e.to_string())
        };
        assert_eq!(
            web(&base().ciphers(["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"])).unwrap(),
            ["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"],
            "public-web takes a TLS 1.2 suite with no versions, having TLS 1.2"
        );
        assert!(
            web(&base().signatures(["public_pki"]))
                .unwrap_err()
                .contains("preset `public_pki` adds nothing to profile public-web"),
        );
        let public_rest = TlsException::built_in("public-rest").unwrap();
        assert!(
            web(&public_rest)
                .unwrap_err()
                .contains("`x25519` is already in profile public-web, and an exception only adds"),
            "public-rest adds nothing public-web lacks, and says so rather than skip"
        );
        assert!(
            Widening::resolve(CryptoProfile::Cnsa2Strict, &public_rest)
                .unwrap_err()
                .to_string()
                .contains("profile cnsa2-strict takes no exception"),
        );
    }

    /// The settings put an exception's items after the profile's own, take
    /// each key aws-lc-rs maps to an added scheme on its curve or a larger
    /// one, and build one signature set per distinct exception.
    #[test]
    fn the_settings_append_the_exception_after_the_profile() {
        use rustls::pki_types::alg_id;

        let exception = TlsException::new("pki", "public CA chain")
            .versions(["tls12"])
            .groups(["x25519"])
            .signatures(["ecdsa_secp256r1_sha256"]);
        let settings = || {
            ProfileSettings::new(CryptoProfile::Cnsa2, KeyShare::Profile)
                .with_exception(&exception)
                .unwrap()
        };
        let (one, two) = (settings(), settings());
        assert_eq!(one.exception_name(), Some("pki"));
        assert!(one.allow_tls12());
        assert_eq!(
            one.versions(),
            [&rustls::version::TLS13, &rustls::version::TLS12]
        );
        let groups: Vec<_> = one.kx_groups().iter().map(|g| g.name()).collect();
        assert_eq!(
            groups,
            [
                rustls::NamedGroup::MLKEM1024,
                rustls::NamedGroup::secp384r1MLKEM1024,
                rustls::NamedGroup::secp384r1,
                rustls::NamedGroup::X25519,
            ]
        );
        let all: Vec<_> = one
            .signatures()
            .all
            .iter()
            .map(|a| a.public_key_alg_id())
            .collect();
        assert_eq!(
            all,
            [
                alg_id::ECDSA_P384,
                alg_id::ML_DSA_87,
                alg_id::ECDSA_P256,
                alg_id::ECDSA_P384,
                alg_id::ECDSA_P521,
            ],
            "cnsa2's own P-384 SHA-384 alone, then P-256 and the larger curves for the added scheme"
        );
        assert!(
            std::ptr::eq(one.signatures().all, two.signatures().all),
            "one set per distinct exception"
        );
        assert_eq!(one, two);
    }

    /// Every TLS 1.2 suite the TLS stack has has an OpenSSL name, and an
    /// exception renders to OpenSSL's names axis by axis.
    #[test]
    fn an_exception_renders_to_openssl_names() {
        let tls12_suites: Vec<String> = suites()
            .filter(|s| s.tls13().is_none())
            .map(|s| suite_item(s).label())
            .collect();
        let mapped: Vec<String> = OPENSSL_TLS12
            .iter()
            .map(|(iana, _)| (*iana).to_string())
            .collect();
        assert_eq!(
            BTreeSet::from_iter(tls12_suites),
            BTreeSet::from_iter(mapped)
        );

        let base = || TlsException::new("edge", "a reason");
        let render = |e: TlsException| {
            Widening::resolve(CryptoProfile::Cnsa2, &e)
                .unwrap()
                .openssl()
                .unwrap()
        };
        let public_rest = || OpenSslAdditions {
            groups: vec!["x25519".to_string()],
            sigalgs: [
                "ecdsa_secp256r1_sha256",
                "ecdsa_secp521r1_sha512",
                "rsa_pss_rsae_sha512",
                "rsa_pss_rsae_sha384",
                "rsa_pss_rsae_sha256",
                "rsa_pkcs1_sha512",
                "rsa_pkcs1_sha384",
                "rsa_pkcs1_sha256",
            ]
            .map(str::to_string)
            .to_vec(),
            ..OpenSslAdditions::default()
        };
        // (case, exception, what it renders to)
        let cases = [
            (
                "tls12",
                base().versions(["tls12"]),
                OpenSslAdditions {
                    tls12: true,
                    tls12_ciphers: vec![
                        "ECDHE-ECDSA-AES256-GCM-SHA384",
                        "ECDHE-RSA-AES256-GCM-SHA384",
                    ],
                    ..OpenSslAdditions::default()
                },
            ),
            (
                "tls12 with a named suite",
                base()
                    .versions(["tls12"])
                    .ciphers(["TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256"]),
                OpenSslAdditions {
                    tls12: true,
                    tls12_ciphers: vec!["ECDHE-RSA-CHACHA20-POLY1305"],
                    ..OpenSslAdditions::default()
                },
            ),
            (
                "a TLS 1.3 suite",
                base().ciphers(["TLS_AES_128_GCM_SHA256"]),
                OpenSslAdditions {
                    tls13_ciphers: vec!["TLS_AES_128_GCM_SHA256".to_string()],
                    ..OpenSslAdditions::default()
                },
            ),
            (
                "groups and public_pki",
                base().groups(["x25519"]).signatures(["public_pki"]),
                public_rest(),
            ),
            (
                "the public-rest built-in",
                TlsException::built_in("public-rest").unwrap(),
                public_rest(),
            ),
        ];
        for (case, exception, want) in cases {
            assert_eq!(render(exception), want, "{case}");
        }
    }

    /// `extends` adds an entry's items the profile lacks, in the entry's order,
    /// drops the ones the TLS stack lacks, and refuses an unknown entry or one
    /// that adds nothing.
    #[test]
    fn extends_adds_what_the_profile_lacks() {
        let base = || TlsException::new("edge", "a reason");
        let added = |profile, e: &TlsException| {
            Widening::resolve(profile, e)
                .map(|w| ExceptionAxis::ALL.map(|axis| w.added.labels(axis)))
                .map_err(|e| e.to_string())
        };
        assert_eq!(
            added(CryptoProfile::Cnsa2, &base().extends(["mozilla-modern"])).unwrap(),
            [
                vec![],
                vec!["TLS_AES_128_GCM_SHA256", "TLS_CHACHA20_POLY1305_SHA256"],
                vec!["X25519MLKEM768", "x25519", "secp256r1"],
                vec!["ecdsa_secp256r1_sha256"],
            ]
        );
        let lacking = |entry: &str| -> Vec<&str> {
            let entry = catalogue::find(entry).unwrap();
            ExceptionAxis::ALL
                .into_iter()
                .flat_map(|axis| entry.names(axis).iter().map(move |name| (axis, name)))
                .filter(|(axis, name)| find(*axis, name).is_none())
                .map(|(_, name)| name.as_str())
                .collect()
        };
        assert_eq!(lacking("mozilla-modern"), Vec::<&str>::new());
        assert_eq!(lacking("mozilla-intermediate"), Vec::<&str>::new());
        assert_eq!(
            lacking("iana-recommended"),
            [
                "TLS_AES_128_CCM_SHA256",
                "TLS_ECDHE_PSK_WITH_CHACHA20_POLY1305_SHA256",
                "TLS_ECDHE_PSK_WITH_AES_128_GCM_SHA256",
                "TLS_ECDHE_PSK_WITH_AES_256_GCM_SHA384",
                "TLS_ECDHE_PSK_WITH_AES_128_CCM_SHA256",
                "x448",
                "ed448",
                "rsa_pss_pss_sha256",
                "rsa_pss_pss_sha384",
                "rsa_pss_pss_sha512",
            ]
        );

        let intermediate = Widening::resolve(
            CryptoProfile::Cnsa2,
            &base().extends(["Mozilla_Intermediate"]).groups(["x25519"]),
        )
        .unwrap()
        .openssl()
        .unwrap();
        assert!(intermediate.tls12);
        assert_eq!(
            intermediate.tls12_ciphers,
            [
                "ECDHE-ECDSA-AES128-GCM-SHA256",
                "ECDHE-RSA-AES128-GCM-SHA256",
                "ECDHE-ECDSA-AES256-GCM-SHA384",
                "ECDHE-RSA-AES256-GCM-SHA384",
                "ECDHE-ECDSA-CHACHA20-POLY1305",
                "ECDHE-RSA-CHACHA20-POLY1305",
            ],
            "every suite intermediate adds has an OpenSSL name, and a named item it holds is kept once"
        );
        assert_eq!(
            intermediate.groups,
            ["X25519MLKEM768", "x25519", "secp256r1"]
        );

        // (case, profile, exception, the error it holds)
        let refusals = [
            (
                "an unknown entry",
                CryptoProfile::Cnsa2,
                base().extends(["mozilla-old"]),
                "TLS exception `edge` extends `mozilla-old`: not a configuration scalo has: use \
                 `mozilla-modern`, `mozilla-intermediate`, `iana-recommended`",
            ),
            (
                "a named item the profile holds, after extends",
                CryptoProfile::Cnsa2,
                base().extends(["mozilla-modern"]).groups(["secp384r1"]),
                "`secp384r1` is already in profile cnsa2",
            ),
        ];
        for (case, profile, exception, want) in refusals {
            let error = added(profile, &exception).unwrap_err();
            assert!(error.contains(want), "{case}: {error}");
        }
        assert_eq!(
            added(
                CryptoProfile::PublicWeb,
                &base().extends(["mozilla-modern"])
            )
            .unwrap(),
            [vec![], vec!["TLS_CHACHA20_POLY1305_SHA256"], vec![], vec![]],
            "public-web lacks only modern's ChaCha20 suite"
        );
        let resolver = Resolver {
            profile: CryptoProfile::Cnsa2,
            own: profile_lists(CryptoProfile::Cnsa2),
            exception: &base(),
        };
        let held = Entry::of(
            "held",
            [
                vec![],
                vec![
                    "TLS_AES_256_GCM_SHA384".to_string(),
                    "TLS_AES_128_CCM_SHA256".to_string(),
                ],
                vec![],
                vec![],
            ],
        );
        assert_eq!(
            resolver
                .entry(&held, &mut Lists::default())
                .unwrap_err()
                .to_string(),
            "TLS exception `edge` extends `held`: it adds nothing to profile cnsa2 that this build has"
        );
    }

    /// `tls names` lists each profile's lists, every accepted name and what
    /// each preset gives.
    #[test]
    fn tls_names_lists_profiles_names_and_presets() {
        let report = names_report();
        for part in [
            "profile cnsa2 (takes exceptions)",
            "  groups: MLKEM1024, SecP384r1MLKEM1024, secp384r1",
            "profile cnsa2-strict (takes no exception)",
            "  signatures: mldsa87",
            "profile public-web (takes exceptions, clients only)",
            "  versions: TLSv1_3, TLSv1_2",
            "TLS_CHACHA20_POLY1305_SHA256",
            "X25519MLKEM768",
            "rsa_pss_rsae_sha256",
            "preset tls12: versions TLSv1_2; ciphers TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384, \
             TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384",
            "preset public_pki: signatures ecdsa_secp256r1_sha256,",
            "extends  (what each published configuration gives profile cnsa2)",
            "  mozilla-modern: ciphers TLS_AES_128_GCM_SHA256, TLS_CHACHA20_POLY1305_SHA256; \
             groups X25519MLKEM768, x25519, secp256r1; signatures ecdsa_secp256r1_sha256",
            "  iana-recommended: versions TLSv1_2;",
            "built-in exceptions  (written `exception: <name>`, what each gives profile cnsa2)",
            "  public-rest: groups x25519; signatures ecdsa_secp256r1_sha256,",
        ] {
            assert!(report.contains(part), "{part}\n{report}");
        }
    }
}
