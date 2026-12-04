// Project:   scalo
// File:      src/crypto.rs
// Purpose:   TLS profiles, which every TLS client and server selects by name
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # TLS profiles
//!
//! A connection names a [`CryptoProfile`] and inherits its protocol versions,
//! cipher suites, key-exchange groups and signature schemes. It never
//! assembles a cipher or curve list itself. The `tls` module builds every
//! client and server config from the profile, and Kafka maps it onto
//! librdkafka's OpenSSL lists.
//!
//! Every profile offers TLS_AES_256_GCM_SHA384 alone on TLS 1.3.
//!
//! | Profile | TLS | Key exchange |
//! | --- | --- | --- |
//! | `standard` (default) | 1.3, and 1.2 only with `allow_tls12` | X25519MLKEM768, SecP256r1MLKEM768, ML-KEM-1024, then P-384 and P-256 |
//! | `cnsa2` | 1.3 only | ML-KEM-1024, SecP384r1MLKEM1024, then P-384 |
//! | `cnsa2-strict` | 1.3 only | ML-KEM-1024 alone |
//!
//! TLS 1.2 is a profile setting, set through the cascade for every connection
//! that names the profile, never per connection. Only `standard` takes it:
//!
//! ```yaml
//! tls:
//!   profiles:
//!     standard:
//!       allow_tls12: true
//! ```
//!
//! The retired names `strong`, `commercial`, `prod` and `devtest` load as
//! `standard`, and `highsec` as `cnsa2`, each with one warning per process.
//! `docs/tls-profiles.md` lists each profile's suites, groups and schemes and
//! what each connects to. FIPS 140-3 is a build mode, not a profile: `fips`
//! fails at config load on a build without it, and no scalo build has it yet.

use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::{Deserialize, Serialize};

/// A named TLS profile. `standard` is the default.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum CryptoProfile {
    /// TLS 1.3, and TLS 1.2 only with `allow_tls12`, AES-256-GCM, hybrid
    /// post-quantum key exchange first with a classical fallback.
    #[default]
    Standard,
    /// TLS 1.3 only, AES-256-GCM, ML-KEM-1024 then SecP384r1MLKEM1024 then
    /// P-384, ECDSA P-384 and ML-DSA-87 signatures. The CNSA 2.0 shape.
    Cnsa2,
    /// TLS 1.3 only, AES-256-GCM, ML-KEM-1024 and ML-DSA-87 signatures, with
    /// no classical fallback. The CNSA 2.0 TLS 1.3 profile.
    #[serde(rename = "cnsa2-strict")]
    Cnsa2Strict,
}

impl CryptoProfile {
    /// Every profile, in the order the docs list them.
    pub const ALL: [Self; 3] = [Self::Standard, Self::Cnsa2, Self::Cnsa2Strict];

    /// The name config uses.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::Cnsa2 => "cnsa2",
            Self::Cnsa2Strict => "cnsa2-strict",
        }
    }

    /// The profile to try when a peer refuses every suite and group this one
    /// offers, or `None` when no wider profile exists.
    #[must_use]
    pub fn wider(self) -> Option<Self> {
        match self {
            Self::Cnsa2Strict => Some(Self::Cnsa2),
            Self::Cnsa2 => Some(Self::Standard),
            Self::Standard => None,
        }
    }

    /// Whether the profile can turn TLS 1.2 on at all.
    #[must_use]
    pub fn has_tls12(self) -> bool {
        self == Self::Standard
    }

    /// The profile in OpenSSL 3.5's names, with TLS 1.2 on where
    /// `allow_tls12` asks and the profile has it: the algorithms `scalo::tls`
    /// offers, in its order, for a tool that configures OpenSSL from a
    /// profile name.
    #[must_use]
    pub fn openssl_lists(self, allow_tls12: bool) -> OpenSslLists {
        const AES256: &str = "TLS_AES_256_GCM_SHA384";
        let tls12 = allow_tls12 && self.has_tls12();
        let (groups, sigalgs) = match self {
            Self::Standard => (
                "X25519MLKEM768:SecP256r1MLKEM768:MLKEM1024:secp384r1:prime256v1",
                "ecdsa_secp384r1_sha384:ecdsa_secp256r1_sha256:ecdsa_secp521r1_sha512:\
                 rsa_pss_rsae_sha512:rsa_pss_rsae_sha384:rsa_pss_rsae_sha256:\
                 rsa_pkcs1_sha512:rsa_pkcs1_sha384:rsa_pkcs1_sha256:\
                 mldsa44:mldsa65:mldsa87",
            ),
            Self::Cnsa2 => (
                "MLKEM1024:SecP384r1MLKEM1024:secp384r1",
                "ecdsa_secp384r1_sha384:mldsa87",
            ),
            Self::Cnsa2Strict => ("MLKEM1024", "mldsa87"),
        };
        OpenSslLists {
            apply_groups_and_sigalgs: self != Self::Standard,
            min_protocol: if tls12 { "TLSv1.2" } else { "TLSv1.3" },
            tls13_ciphersuites: AES256,
            tls12_ciphers: if tls12 {
                "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384"
            } else {
                ""
            },
            groups,
            sigalgs,
        }
    }
}

/// A profile in OpenSSL 3.5's names, from [`CryptoProfile::openssl_lists`].
/// OpenSSL before 3.5 refuses a group list naming an ML-KEM group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OpenSslLists {
    /// Whether scalo's Kafka clients set `groups` and `sigalgs` on OpenSSL.
    /// False for `standard`, which takes OpenSSL's defaults, led by
    /// X25519MLKEM768 on 3.5, and so runs on an OpenSSL before 3.5. True for
    /// the cnsa2 profiles, which fail closed there.
    pub apply_groups_and_sigalgs: bool,
    /// The lowest version, as OpenSSL's `MinProtocol` takes it: `TLSv1.3`,
    /// or `TLSv1.2` with TLS 1.2 on.
    pub min_protocol: &'static str,
    /// The TLS 1.3 suites, for OpenSSL's `Ciphersuites`.
    pub tls13_ciphersuites: &'static str,
    /// The TLS 1.2 suites, for OpenSSL's cipher list. Empty with TLS 1.2 off.
    pub tls12_ciphers: &'static str,
    /// The key-exchange groups, most preferred first, for OpenSSL's `Groups`.
    pub groups: &'static str,
    /// The signature algorithms by their TLS 1.3 names, for OpenSSL's
    /// `SignatureAlgorithms`.
    pub sigalgs: &'static str,
}

/// A retired profile name, the profile it loads as, and what a peer it cuts
/// off needs.
struct Retired {
    name: &'static str,
    loads_as: CryptoProfile,
    #[cfg_attr(not(feature = "tracing"), allow(dead_code))]
    escape: &'static str,
}

const TLS12_ESCAPE: &str = "a TLS 1.2 peer needs tls.profiles.standard.allow_tls12: true";

static RETIRED: [Retired; 5] = [
    Retired {
        name: "strong",
        loads_as: CryptoProfile::Standard,
        escape: TLS12_ESCAPE,
    },
    Retired {
        name: "commercial",
        loads_as: CryptoProfile::Standard,
        escape: TLS12_ESCAPE,
    },
    Retired {
        name: "prod",
        loads_as: CryptoProfile::Standard,
        escape: TLS12_ESCAPE,
    },
    Retired {
        name: "devtest",
        loads_as: CryptoProfile::Standard,
        escape: TLS12_ESCAPE,
    },
    Retired {
        name: "highsec",
        loads_as: CryptoProfile::Cnsa2,
        escape: "a peer without a P-384 certificate needs profile standard on that connection",
    },
];

/// Whether each [`RETIRED`] name has logged its warning in this process.
static RETIRED_WARNED: [AtomicBool; 5] = [const { AtomicBool::new(false) }; 5];

/// Every retired name and the profile it loads as.
#[cfg(test)]
pub(crate) fn retired_names() -> impl Iterator<Item = (&'static str, CryptoProfile)> {
    RETIRED
        .iter()
        .map(|retired| (retired.name, retired.loads_as))
}

/// The profile retired `name` loads as, warning the first time the process
/// reads it. `None` for a name that was never retired.
fn load_retired(name: &str) -> Option<CryptoProfile> {
    let index = RETIRED.iter().position(|retired| retired.name == name)?;
    let retired = &RETIRED[index];
    if !RETIRED_WARNED[index].swap(true, Ordering::Relaxed) {
        #[cfg(feature = "tracing")]
        tracing::warn!(
            retired = retired.name,
            loads_as = retired.loads_as.as_str(),
            "TLS profile `{}` is retired and loads as `{}`: name `{}` instead, and {}",
            retired.name,
            retired.loads_as,
            retired.loads_as,
            retired.escape
        );
    }
    Some(retired.loads_as)
}

impl std::fmt::Display for CryptoProfile {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A profile name that is not one this build has.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProfileNameError {
    /// `fips` names a build mode this build lacks.
    #[error(
        "TLS profile `fips` needs a FIPS 140-3 build of scalo, and this build is not one: \
         choose standard, cnsa2 or cnsa2-strict"
    )]
    NoFipsBuild,
    /// No profile has this name.
    #[error("unknown TLS profile `{0}`: choose standard, cnsa2 or cnsa2-strict")]
    Unknown(String),
}

impl std::str::FromStr for CryptoProfile {
    type Err = ProfileNameError;

    /// A profile's own name, or a retired name, which loads as its successor
    /// and warns once.
    fn from_str(name: &str) -> Result<Self, Self::Err> {
        match name {
            "standard" => Ok(Self::Standard),
            "cnsa2" => Ok(Self::Cnsa2),
            "cnsa2-strict" => Ok(Self::Cnsa2Strict),
            "fips" => Err(ProfileNameError::NoFipsBuild),
            other => {
                load_retired(other).ok_or_else(|| ProfileNameError::Unknown(other.to_string()))
            }
        }
    }
}

impl<'de> Deserialize<'de> for CryptoProfile {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
    }
}

/// Which key share a client sends first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum KeyShare {
    /// The profile's order: a post-quantum group first where it has one.
    #[default]
    Profile,
    /// A classical group first, with the post-quantum groups listed but not
    /// shared, for a receiver behind a middlebox that drops the larger
    /// ClientHello. A server that prefers a post-quantum group asks for it in
    /// a second round trip.
    Classical,
}

/// Settings one profile takes from the `tls.profiles` cascade section.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
pub struct ProfileOptions {
    /// Negotiate TLS 1.2 with a peer that has no TLS 1.3, using only the
    /// profile's own TLS 1.2 suites and groups. Each TLS 1.2 handshake counts
    /// `tls_tls12_handshakes_total`, and a warning is logged once an hour per
    /// role and profile.
    pub allow_tls12: bool,
}

/// The `tls.profiles` cascade section: per-profile settings for every
/// connection that names the profile.
///
/// Both default to TLS 1.3 only. `cnsa2` refuses `allow_tls12`, and
/// `cnsa2-strict` has no entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct TlsProfiles {
    /// The `standard` profile.
    pub standard: ProfileOptions,
    /// The `cnsa2` profile.
    pub cnsa2: ProfileOptions,
}

impl Default for TlsProfiles {
    fn default() -> Self {
        Self {
            standard: ProfileOptions { allow_tls12: false },
            cnsa2: ProfileOptions { allow_tls12: false },
        }
    }
}

/// The app default, set once by [`TlsProfiles::set_app_default`].
static APP_DEFAULT: OnceLock<TlsProfiles> = OnceLock::new();

/// Why [`TlsProfiles::set_app_default`] refused its settings.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AppDefaultError {
    /// The app default was already set, and the first call stands.
    #[error("TLS profiles app default is already set")]
    AlreadySet,
    /// The settings fail [`TlsProfiles::validate`].
    #[error("{0}")]
    Invalid(String),
}

/// The `tls` cascade section, of which `profiles` is the only key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
struct TlsSection {
    profiles: SiteProfiles,
}

/// The profiles a `tls.profiles` section sets. A profile it leaves out keeps the app default.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct SiteProfiles {
    standard: Option<ProfileOptions>,
    cnsa2: Option<ProfileOptions>,
    /// Retired: read as `standard` when `standard` is not set.
    strong: Option<ProfileOptions>,
    /// Retired: read as `standard` when neither `standard` nor `strong` is set.
    commercial: Option<ProfileOptions>,
}

impl SiteProfiles {
    /// `base` with each profile this section sets replaced.
    fn over(self, base: TlsProfiles) -> TlsProfiles {
        for (name, set) in [("strong", self.strong), ("commercial", self.commercial)] {
            if set.is_some() {
                load_retired(name);
            }
        }
        TlsProfiles {
            standard: self
                .standard
                .or(self.strong)
                .or(self.commercial)
                .unwrap_or(base.standard),
            cnsa2: self.cnsa2.unwrap_or(base.cnsa2),
        }
    }
}

impl TlsProfiles {
    /// The settings under the `tls` cascade key, over the app default. The
    /// app default applies when the cascade is not set up or the key is absent.
    ///
    /// # Errors
    ///
    /// The section does not parse, or sets `allow_tls12` on `cnsa2`.
    pub fn from_cascade() -> Result<Self, String> {
        let section: TlsSection =
            crate::cascade::section("tls").map_err(|e| format!("TLS profiles: {e}"))?;
        let profiles = section.profiles.over(Self::app_default());
        profiles.validate()?;
        Ok(profiles)
    }

    /// Set the settings the cascade falls back to for every profile the
    /// `tls.profiles` section leaves out. The built-in defaults apply where
    /// this is never called.
    ///
    /// Call it once, before any TLS config or transport is built: a config
    /// built earlier keeps the settings it read. A site's `tls.profiles`
    /// still wins over these.
    ///
    /// # Errors
    ///
    /// [`AppDefaultError::Invalid`] when [`validate`](Self::validate) refuses
    /// the settings, and [`AppDefaultError::AlreadySet`] on a second call.
    /// Neither leaves the app default changed.
    pub fn set_app_default(profiles: Self) -> Result<(), AppDefaultError> {
        profiles.validate().map_err(AppDefaultError::Invalid)?;
        APP_DEFAULT
            .set(profiles)
            .map_err(|_| AppDefaultError::AlreadySet)
    }

    /// The app default, or the built-in defaults when none was set.
    pub(crate) fn app_default() -> Self {
        APP_DEFAULT.get().copied().unwrap_or_default()
    }

    /// Refuse settings no profile can honour.
    ///
    /// # Errors
    ///
    /// `allow_tls12` on `cnsa2`, which has no TLS 1.2 suite.
    pub fn validate(&self) -> Result<(), String> {
        if self.cnsa2.allow_tls12 {
            return Err(
                "TLS profiles: cnsa2 is TLS 1.3 only, so it takes no allow_tls12".to_string(),
            );
        }
        Ok(())
    }

    /// The settings of `profile`. `cnsa2-strict` takes none, so its TLS 1.2
    /// stays off.
    #[must_use]
    pub fn options(&self, profile: CryptoProfile) -> ProfileOptions {
        match profile {
            CryptoProfile::Standard => self.standard,
            CryptoProfile::Cnsa2 => self.cnsa2,
            CryptoProfile::Cnsa2Strict => ProfileOptions { allow_tls12: false },
        }
    }

    /// These settings with `allow_tls12` set on `profile`. `cnsa2-strict`
    /// has no settings to set, so it leaves these unchanged.
    #[must_use]
    pub fn with_tls12(mut self, profile: CryptoProfile, allow: bool) -> Self {
        let options = ProfileOptions { allow_tls12: allow };
        match profile {
            CryptoProfile::Standard => self.standard = options,
            CryptoProfile::Cnsa2 => self.cnsa2 = options,
            CryptoProfile::Cnsa2Strict => {}
        }
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each name reads as its profile, a retired name as its successor,
    /// `fips` and any other name fail with the reason, and the default is
    /// standard with TLS 1.3 only.
    #[test]
    fn profile_names_read_and_fips_fails_at_load() {
        use serde::de::value::{Error, StrDeserializer};

        let read = |name: &str| CryptoProfile::deserialize(StrDeserializer::<Error>::new(name));
        for profile in CryptoProfile::ALL {
            assert_eq!(read(profile.as_str()).unwrap(), profile);
            #[cfg(feature = "serde_json")]
            assert_eq!(
                serde_json::to_string(&profile).unwrap(),
                format!("\"{profile}\""),
                "config writes the name it reads"
            );
        }
        let retired: Vec<(&str, CryptoProfile)> = retired_names().collect();
        assert_eq!(
            retired,
            [
                ("strong", CryptoProfile::Standard),
                ("commercial", CryptoProfile::Standard),
                ("prod", CryptoProfile::Standard),
                ("devtest", CryptoProfile::Standard),
                ("highsec", CryptoProfile::Cnsa2),
            ]
        );
        for (name, profile) in retired {
            assert_eq!(read(name).unwrap(), profile, "{name}");
            assert_eq!(profile.to_string(), profile.as_str(), "prints the new name");
        }
        for (name, reason) in [
            ("fips", "needs a FIPS 140-3 build"),
            (
                "Strong",
                "unknown TLS profile `Strong`: choose standard, cnsa2 or cnsa2-strict",
            ),
            ("hybrid", "unknown TLS profile `hybrid`"),
        ] {
            let error = read(name).unwrap_err().to_string();
            assert!(error.contains(reason), "{name}: {error}");
        }
        assert_eq!(CryptoProfile::default(), CryptoProfile::Standard);
        let defaults = TlsProfiles::default();
        assert!(!defaults.options(CryptoProfile::Standard).allow_tls12);
        assert!(!defaults.options(CryptoProfile::Cnsa2).allow_tls12);
        let strict = TlsProfiles::default().with_tls12(CryptoProfile::Cnsa2Strict, true);
        assert_eq!(strict, defaults, "cnsa2-strict has no setting to change");
        assert!(!strict.options(CryptoProfile::Cnsa2Strict).allow_tls12);
        assert_eq!(
            CryptoProfile::ALL.map(CryptoProfile::has_tls12),
            [true, false, false]
        );
    }

    /// Each profile's OpenSSL lists, for each allow_tls12 value it takes,
    /// equal the shared fixture's, and a profile without TLS 1.2 ignores
    /// allow_tls12.
    #[cfg(feature = "serde_json")]
    #[test]
    fn openssl_lists_match_the_shared_fixture() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        let cases = fixture["cases"].as_array().unwrap();
        assert_eq!(cases.len(), CryptoProfile::ALL.len());
        for (profile, case) in CryptoProfile::ALL.into_iter().zip(cases) {
            assert_eq!(case["name"], profile.as_str());
            for row in case["settings"].as_array().unwrap() {
                let allow = row["allow_tls12"].as_bool().unwrap();
                let lists = profile.openssl_lists(allow);
                for (field, got) in [
                    ("min_protocol", lists.min_protocol),
                    ("tls13_ciphersuites", lists.tls13_ciphersuites),
                    ("tls12_ciphers", lists.tls12_ciphers),
                    ("groups", lists.groups),
                    ("sigalgs", lists.sigalgs),
                ] {
                    assert_eq!(
                        row["openssl_lists"][field], got,
                        "{profile} allow_tls12={allow} {field}"
                    );
                }
                assert_eq!(
                    row["openssl_lists"]["apply_groups_and_sigalgs"],
                    lists.apply_groups_and_sigalgs,
                    "{profile}"
                );
            }
            if !profile.has_tls12() {
                assert_eq!(profile.openssl_lists(true), profile.openssl_lists(false));
            }
        }
    }

    /// A retired name logs one warning per process, naming what it loads as
    /// and how a cut-off peer gets back.
    #[cfg(feature = "logger")]
    #[test]
    fn a_retired_name_warns_once() {
        use std::sync::{Arc, Mutex};

        #[derive(Clone)]
        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let sink = Sink(Arc::default());
        let writer = sink.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            for _ in 0..3 {
                assert_eq!("devtest".parse(), Ok(CryptoProfile::Standard));
            }
        });
        let logged = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
        assert_eq!(logged.matches("is retired").count(), 1, "{logged}");
        for part in [
            "`devtest` is retired and loads as `standard`",
            "tls.profiles.standard.allow_tls12: true",
        ] {
            assert!(logged.contains(part), "{part}: {logged}");
        }
    }

    /// A `tls.profiles` entry for cnsa2-strict fails the load, so its TLS 1.2
    /// can't be turned on.
    #[cfg(feature = "config")]
    #[test]
    fn cnsa2_strict_takes_no_cascade_settings() {
        setup_cascade("tls:\n  profiles:\n    cnsa2-strict:\n      allow_tls12: true\n");
        let error = TlsProfiles::from_cascade().unwrap_err();
        assert!(error.contains("cnsa2-strict"), "{error}");
    }

    /// Load a `settings.yaml` holding `yaml` as the cascade. The config is
    /// read here, so the temporary directory can go. A test that sets a
    /// process global runs in its own process under nextest.
    #[cfg(feature = "config")]
    fn setup_cascade(yaml: &str) {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("settings.yaml"), yaml).unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            env_prefix: "TLSPROFILECFG".to_string(),
            config_paths: vec![dir.path().to_path_buf()],
            search_standard_paths: false,
            load_dotenv: false,
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
    }

    /// `allow_tls12` reaches a profile through the cascade, the others keep
    /// their defaults, and cnsa2 refuses it.
    #[cfg(feature = "config")]
    #[test]
    fn allow_tls12_reaches_a_profile_through_the_cascade() {
        setup_cascade("tls:\n  profiles:\n    standard:\n      allow_tls12: true\n");
        let profiles = TlsProfiles::from_cascade().unwrap();
        assert_eq!(
            profiles,
            TlsProfiles::default().with_tls12(CryptoProfile::Standard, true)
        );

        let refused = TlsProfiles::default().with_tls12(CryptoProfile::Cnsa2, true);
        assert!(
            refused
                .validate()
                .unwrap_err()
                .contains("cnsa2 is TLS 1.3 only")
        );
    }

    /// The app default is set once, settings no profile can honour are
    /// refused without taking the slot, and a second call names the error.
    #[test]
    fn app_default_is_set_once_and_refuses_invalid_settings() {
        let refused = TlsProfiles::default().with_tls12(CryptoProfile::Cnsa2, true);
        assert!(matches!(
            TlsProfiles::set_app_default(refused),
            Err(AppDefaultError::Invalid(_))
        ));

        let allow = TlsProfiles::default().with_tls12(CryptoProfile::Standard, true);
        assert_eq!(TlsProfiles::set_app_default(allow), Ok(()));
        assert_eq!(
            TlsProfiles::set_app_default(TlsProfiles::default()),
            Err(AppDefaultError::AlreadySet)
        );
        assert_eq!(TlsProfiles::app_default(), allow);
    }

    /// The app default fills each profile a `tls.profiles` section leaves
    /// out, and the section's own setting for a profile it sets.
    #[cfg(feature = "config")]
    #[test]
    fn the_cascade_section_wins_over_the_app_default_per_profile() {
        TlsProfiles::set_app_default(
            TlsProfiles::default().with_tls12(CryptoProfile::Standard, true),
        )
        .unwrap();
        setup_cascade("tls:\n  profiles:\n    cnsa2:\n      allow_tls12: false\n");

        // standard from the app default, cnsa2 from the section.
        let profiles = TlsProfiles::from_cascade().unwrap();
        assert_eq!(
            profiles,
            TlsProfiles::default().with_tls12(CryptoProfile::Standard, true)
        );
    }

    /// A retired `strong` or `commercial` section sets `standard`, and
    /// `standard`'s own section wins over both.
    #[test]
    fn a_retired_section_sets_standard() {
        let on = Some(ProfileOptions { allow_tls12: true });
        let off = Some(ProfileOptions { allow_tls12: false });
        let base = TlsProfiles::default();
        for (name, section, allow) in [
            (
                "strong",
                SiteProfiles {
                    strong: on,
                    ..SiteProfiles::default()
                },
                true,
            ),
            (
                "commercial",
                SiteProfiles {
                    commercial: on,
                    ..SiteProfiles::default()
                },
                true,
            ),
            (
                "standard over strong",
                SiteProfiles {
                    standard: off,
                    strong: on,
                    ..SiteProfiles::default()
                },
                false,
            ),
        ] {
            assert_eq!(section.over(base).standard.allow_tls12, allow, "{name}");
        }
    }
}
