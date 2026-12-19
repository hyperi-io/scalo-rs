// Project:   scalo
// File:      src/crypto.rs
// Purpose:   The TLS profile every connection runs on, and the named exception that widens one
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # TLS profiles and exceptions
//!
//! Every TLS client and server runs on a [`CryptoProfile`], and never
//! assembles a cipher or group list itself. The `tls` module builds every
//! client and server config from the profile, and Kafka maps it onto
//! librdkafka's OpenSSL lists. The two CNSA 2.0 profiles are TLS 1.3 only on
//! TLS_AES_256_GCM_SHA384.
//!
//! | Profile | Key exchange | Signatures |
//! | --- | --- | --- |
//! | `cnsa2` (default) | ML-KEM-1024, SecP384r1MLKEM1024, then P-384 | ECDSA P-384, ML-DSA-87 |
//! | `cnsa2-strict` | ML-KEM-1024 | ML-DSA-87 |
//! | `public-web` (clients only) | `cnsa2`'s, then X25519MLKEM768, X25519, P-256 | `cnsa2`'s, then RSA and ECDSA |
//!
//! `public-web` is for a client reaching any public site: TLS 1.3 and 1.2,
//! AES-GCM only, and the schemes public CAs sign with. A server or Kafka
//! connection naming it fails at load.
//!
//! A peer that can't meet `cnsa2` is reached through a [`TlsException`] on
//! that one connection: a name, a required reason, and the versions,
//! ciphers, groups and signatures it adds after the profile's own. It is set
//! in config or in code, logged once at startup, and labels the handshakes it
//! carries on `tls_handshakes_total{exception}`. `cnsa2-strict` takes none.
//!
//! ```yaml
//! tls:
//!   exception:
//!     name: object-store
//!     reason: the object store serves an RSA-2048 chain
//!     signatures: public_pki
//! ```
//!
//! `exception: public-rest` is the built-in for a public REST API: the
//! `public_pki` signatures and the `x25519` group, added to `cnsa2`.
//!
//! Retired profile names fail at config load. FIPS 140-3 is a build mode,
//! not a profile: `fips` fails at config load on a build without it, and no
//! scalo build has it yet. `docs/tls-profiles.md` has the lists and
//! `docs/tls-profiles-peers.md` what each connects to.

#[cfg(feature = "tls")]
pub(crate) mod catalogue;
#[cfg(feature = "tls")]
pub(crate) mod iana;
#[cfg(feature = "tls")]
pub(crate) mod presets;

use serde::{Deserialize, Deserializer, Serialize};

/// The TLS profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum CryptoProfile {
    /// TLS 1.3 only, AES-256-GCM, ML-KEM-1024 then SecP384r1MLKEM1024 then
    /// P-384, ECDSA P-384 and ML-DSA-87 signatures. CNSA 2.0 post-quantum key
    /// exchange with a classical fallback.
    Cnsa2,
    /// TLS 1.3 only, AES-256-GCM, ML-KEM-1024 and ML-DSA-87 alone: the IETF
    /// CNSA 2.0 TLS profile, draft-becker-cnsa2-tls-profile. Takes no
    /// exception.
    #[serde(rename = "cnsa2-strict")]
    Cnsa2Strict,
    /// Clients only: `cnsa2`, then TLS 1.2, AES-128-GCM, the ECDHE AES-GCM
    /// TLS 1.2 suites, X25519MLKEM768, X25519 and P-256, and the RSA and
    /// ECDSA schemes public CAs sign with.
    #[serde(rename = "public-web")]
    PublicWeb,
}

impl Default for CryptoProfile {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl CryptoProfile {
    /// The profile a connection that names none runs on.
    pub const DEFAULT: Self = Self::Cnsa2;

    /// Every profile.
    pub const ALL: [Self; 3] = [Self::Cnsa2, Self::Cnsa2Strict, Self::PublicWeb];

    /// The name config uses.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Cnsa2 => "cnsa2",
            Self::Cnsa2Strict => "cnsa2-strict",
            Self::PublicWeb => "public-web",
        }
    }

    /// Whether a connection on this profile can take a [`TlsException`].
    #[must_use]
    pub fn takes_exceptions(self) -> bool {
        self != Self::Cnsa2Strict
    }

    /// Whether only a client can run on this profile, so a server or Kafka
    /// connection naming it fails.
    #[must_use]
    pub fn client_only(self) -> bool {
        self == Self::PublicWeb
    }

    /// The profile in OpenSSL 3.5's names: the algorithms `scalo::tls`
    /// offers, in its order, for a tool that configures OpenSSL from a
    /// profile name.
    #[must_use]
    pub fn openssl_lists(self) -> OpenSslLists {
        let cnsa2 = OpenSslLists {
            min_protocol: "TLSv1.3",
            tls13_ciphersuites: "TLS_AES_256_GCM_SHA384",
            tls12_ciphers: "",
            groups: "MLKEM1024:SecP384r1MLKEM1024:secp384r1",
            sigalgs: "ecdsa_secp384r1_sha384:mldsa87",
        };
        match self {
            Self::Cnsa2 => cnsa2,
            Self::Cnsa2Strict => OpenSslLists {
                groups: "MLKEM1024",
                sigalgs: "mldsa87",
                ..cnsa2
            },
            Self::PublicWeb => OpenSslLists {
                min_protocol: "TLSv1.2",
                tls13_ciphersuites: "TLS_AES_256_GCM_SHA384:TLS_AES_128_GCM_SHA256",
                tls12_ciphers: "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:\
                                ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256",
                groups: "MLKEM1024:SecP384r1MLKEM1024:secp384r1:X25519MLKEM768:x25519:secp256r1",
                sigalgs: "ecdsa_secp384r1_sha384:mldsa87:ecdsa_secp256r1_sha256:\
                          ecdsa_secp521r1_sha512:rsa_pss_rsae_sha512:rsa_pss_rsae_sha384:\
                          rsa_pss_rsae_sha256:rsa_pkcs1_sha512:rsa_pkcs1_sha384:rsa_pkcs1_sha256",
            },
        }
    }

    /// Refuse a client-only profile for a server or Kafka connection.
    ///
    /// # Errors
    ///
    /// [`ProfileNameError::ClientOnly`] for a profile only a client runs on.
    pub fn for_server(self) -> Result<Self, ProfileNameError> {
        if self.client_only() {
            return Err(ProfileNameError::ClientOnly(self));
        }
        Ok(self)
    }
}

/// Read a profile for a server or Kafka connection, refusing a client-only
/// one at load.
#[cfg(any(feature = "tls", feature = "http-server"))]
pub(crate) fn server_profile<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<CryptoProfile, D::Error> {
    CryptoProfile::deserialize(deserializer)?
        .for_server()
        .map_err(serde::de::Error::custom)
}

/// A profile in OpenSSL 3.5's names, from [`CryptoProfile::openssl_lists`].
/// OpenSSL before 3.5 refuses a group list naming an ML-KEM group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OpenSslLists {
    /// The lowest version, as OpenSSL's `MinProtocol` takes it.
    pub min_protocol: &'static str,
    /// The TLS 1.3 suites, for OpenSSL's `Ciphersuites`.
    pub tls13_ciphersuites: &'static str,
    /// The TLS 1.2 suites, for OpenSSL's `CipherString`, empty where the
    /// profile has no TLS 1.2.
    pub tls12_ciphers: &'static str,
    /// The key-exchange groups, most preferred first, for OpenSSL's `Groups`.
    pub groups: &'static str,
    /// The signature algorithms by their TLS 1.3 names, for OpenSSL's
    /// `SignatureAlgorithms`.
    pub sigalgs: &'static str,
}

/// Every retired profile name. Each fails config load.
pub(crate) const RETIRED: [&str; 6] = [
    "standard",
    "strong",
    "commercial",
    "prod",
    "devtest",
    "highsec",
];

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
         name {}",
        profile_names()
    )]
    NoFipsBuild,
    /// The name was a profile once, and fails now.
    #[error(
        "TLS profile `{0}` is retired: name {default}, and give a peer that can't do {default} \
         a TLS exception on its connection",
        default = CryptoProfile::default()
    )]
    Retired(String),
    /// No profile has this name.
    #[error("unknown TLS profile `{0}`: name {names}", names = profile_names())]
    Unknown(String),
    /// A server or Kafka connection named a profile only a client runs on.
    #[error(
        "TLS profile `{0}` is for clients only: a server or Kafka connection names {names}",
        names = profile_list(CryptoProfile::ALL.into_iter().filter(|p| !p.client_only()))
    )]
    ClientOnly(CryptoProfile),
}

/// Every profile name, for an error that lists them.
fn profile_names() -> String {
    profile_list(CryptoProfile::ALL.into_iter())
}

/// `profiles` as `a, b or c`.
pub(crate) fn profile_list(profiles: impl Iterator<Item = CryptoProfile>) -> String {
    let names: Vec<&str> = profiles.map(CryptoProfile::as_str).collect();
    match names.split_last() {
        Some((last, rest)) if !rest.is_empty() => format!("{} or {last}", rest.join(", ")),
        _ => names.join(""),
    }
}

impl std::str::FromStr for CryptoProfile {
    type Err = ProfileNameError;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        if let Some(profile) = Self::ALL.into_iter().find(|p| p.as_str() == name) {
            return Ok(profile);
        }
        if name == "fips" {
            return Err(ProfileNameError::NoFipsBuild);
        }
        if RETIRED.contains(&name) {
            return Err(ProfileNameError::Retired(name.to_string()));
        }
        Err(ProfileNameError::Unknown(name.to_string()))
    }
}

impl<'de> Deserialize<'de> for CryptoProfile {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        name.parse().map_err(serde::de::Error::custom)
    }
}

/// Which key share a client sends first.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum KeyShare {
    /// The profile's order: a post-quantum group first.
    #[default]
    Profile,
    /// A classical group first, with the post-quantum groups listed but not
    /// shared, for a receiver behind a middlebox that drops the larger
    /// ClientHello. A server that prefers a post-quantum group asks for it in
    /// a second round trip.
    Classical,
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
pub(crate) use section::check_tls_section;

/// The `tls.profiles` cascade section, which only names the profile now.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
mod section {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer, Serialize};

    use super::CryptoProfile;

    /// Settings the profile takes from `tls.profiles`.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(default, deny_unknown_fields)]
    pub(super) struct ProfileOptions {
        pub(super) allow_tls12: bool,
    }

    /// The `tls` cascade section, of which `profiles` is the only key read.
    #[derive(Debug, Clone, Default, Serialize, Deserialize)]
    #[serde(default)]
    pub(super) struct TlsSection {
        #[serde(deserialize_with = "profile_sections")]
        pub(super) profiles: BTreeMap<String, ProfileOptions>,
    }

    /// The `tls.profiles` entries, each keyed by a profile this build has.
    fn profile_sections<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<String, ProfileOptions>, D::Error> {
        let sections = BTreeMap::<String, ProfileOptions>::deserialize(deserializer)?;
        for name in sections.keys() {
            name.parse::<CryptoProfile>()
                .map_err(|e| serde::de::Error::custom(format!("tls.profiles.{name}: {e}")))?;
        }
        Ok(sections)
    }

    /// Check the `tls` cascade section: every `tls.profiles` key names this
    /// build's profile, and none turns on TLS 1.2, which only an exception
    /// adds. A cascade that is not set up passes.
    ///
    /// # Errors
    ///
    /// The section does not parse, names a retired or unknown profile, or
    /// sets `allow_tls12: true`.
    pub(crate) fn check_tls_section() -> Result<(), String> {
        let section: TlsSection =
            crate::cascade::section("tls").map_err(|e| format!("TLS profiles: {e}"))?;
        check_profile_options(&section.profiles)
    }

    /// Refuse `allow_tls12: true` on any profile.
    pub(super) fn check_profile_options(
        profiles: &BTreeMap<String, ProfileOptions>,
    ) -> Result<(), String> {
        let Some((name, _)) = profiles.iter().find(|(_, options)| options.allow_tls12) else {
            return Ok(());
        };
        let has_tls12 = name
            .parse::<CryptoProfile>()
            .is_ok_and(|p| !p.openssl_lists().tls12_ciphers.is_empty());
        Err(if has_tls12 {
            format!("TLS profiles: {name} offers TLS 1.2 already, so it takes no allow_tls12")
        } else {
            format!(
                "TLS profiles: {name} is TLS 1.3 only, so it takes no allow_tls12: give a peer \
                 that has only TLS 1.2 `versions: tls12` in its connection's TLS exception"
            )
        })
    }
}

/// One axis a [`TlsException`] widens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExceptionAxis {
    /// Protocol versions.
    Versions,
    /// Cipher suites, TLS 1.3 and TLS 1.2.
    Ciphers,
    /// Key-exchange groups.
    Groups,
    /// Signature schemes, for certificates and handshake signatures.
    Signatures,
}

impl ExceptionAxis {
    /// Every axis, in the order config and logs list them.
    pub const ALL: [Self; 4] = [
        Self::Versions,
        Self::Ciphers,
        Self::Groups,
        Self::Signatures,
    ];

    /// The key config uses.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Versions => "versions",
            Self::Ciphers => "ciphers",
            Self::Groups => "groups",
            Self::Signatures => "signatures",
        }
    }
}

impl std::fmt::Display for ExceptionAxis {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Why a [`TlsException`] was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct ExceptionError(pub(crate) String);

/// The longest exception name, which labels `tls_handshakes_total`.
const NAME_MAX: usize = 63;

/// The exception label on a connection with none, so no exception takes it.
pub(crate) const NO_EXCEPTION: &str = "none";

/// An exception built into scalo, written `exception: <name>` in config. Its
/// definition is `exception.named` in `tests/fixtures/crypto_profiles_parity.json`,
/// which a test holds this table to.
struct BuiltIn {
    name: &'static str,
    reason: &'static str,
    versions: &'static [&'static str],
    ciphers: &'static [&'static str],
    groups: &'static [&'static str],
    signatures: &'static [&'static str],
}

impl BuiltIn {
    fn exception(&self) -> TlsException {
        TlsException::new(self.name, self.reason)
            .versions(self.versions.iter().copied())
            .ciphers(self.ciphers.iter().copied())
            .groups(self.groups.iter().copied())
            .signatures(self.signatures.iter().copied())
    }
}

const BUILT_IN: [BuiltIn; 1] = [BuiltIn {
    name: "public-rest",
    reason: "a public REST API's CA chain and its x25519 key exchange are outside cnsa2, so \
             this widens cnsa2 with the public_pki signatures and the x25519 group",
    versions: &[],
    ciphers: &[],
    groups: &["x25519"],
    signatures: &["public_pki"],
}];

/// Every built-in exception.
pub(crate) fn built_in_exceptions() -> impl Iterator<Item = TlsException> {
    BUILT_IN.iter().map(BuiltIn::exception)
}

/// The names no exception takes in any case: [`NO_EXCEPTION`], every
/// profile's, because a client-only profile labels its handshakes with its
/// own name, and every built-in exception's.
pub(crate) fn reserved_exception_names() -> impl Iterator<Item = &'static str> {
    std::iter::once(NO_EXCEPTION)
        .chain(CryptoProfile::ALL.map(CryptoProfile::as_str))
        .chain(BUILT_IN.iter().map(|built_in| built_in.name))
}

/// A named, reasoned widening of the profile for one connection.
///
/// Each axis takes names the TLS stack has, or a code point such as
/// `0x1301`, or a preset: `versions: tls12` adds TLS 1.2 and, unless `ciphers`
/// names a TLS 1.2 suite, the ECDHE AES-256-GCM suites, and
/// `signatures: public_pki` adds the RSA and ECDSA schemes public CAs sign
/// with. `extends` names a published configuration, `mozilla-modern`,
/// `mozilla-intermediate` or `iana-recommended`, and adds every item of it
/// the profile lacks and the TLS stack has. Every entry goes after the
/// profile's own, so the profile's choices stay preferred, and nothing
/// removes one. `scalo tls names` lists what this build takes.
///
/// Config and code build it the same way:
///
/// ```rust
/// use scalo::crypto::{ExceptionAxis, TlsException};
///
/// let exception = TlsException::new("object-store", "the object store serves an RSA-2048 chain")
///     .signatures(["public_pki"]);
/// assert!(exception.validate().is_ok());
/// assert_eq!(exception.names(ExceptionAxis::Signatures), ["public_pki"]);
/// ```
///
/// A built-in exception is written by its name alone, `exception: public-rest`,
/// or in code with [`TlsException::built_in`]. `public-rest` adds the
/// `public_pki` signatures and the `x25519` group, for a public REST API.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsException {
    name: String,
    reason: String,
    extends: Vec<String>,
    versions: Vec<String>,
    ciphers: Vec<String>,
    groups: Vec<String>,
    signatures: Vec<String>,
}

impl TlsException {
    /// An exception named `name`, which labels its handshakes, for `reason`,
    /// which the startup log carries. It widens nothing until an axis is set.
    #[must_use]
    pub fn new(name: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            reason: reason.into(),
            extends: Vec::new(),
            versions: Vec::new(),
            ciphers: Vec::new(),
            groups: Vec::new(),
            signatures: Vec::new(),
        }
    }

    /// The built-in exception `name`, matched exactly: `public-rest`.
    ///
    /// # Errors
    ///
    /// `name` is not a built-in exception's.
    pub fn built_in(name: &str) -> Result<Self, ExceptionError> {
        BUILT_IN
            .iter()
            .find(|built_in| built_in.name == name)
            .map(BuiltIn::exception)
            .ok_or_else(|| {
                let names: Vec<String> = BUILT_IN
                    .iter()
                    .map(|built_in| format!("`{}`", built_in.name))
                    .collect();
                ExceptionError(format!(
                    "TLS exception `{name}` is not a built-in one: name {}, or spell the \
                     exception with a `name`, a `reason` and the axes it widens",
                    names.join(" or ")
                ))
            })
    }

    /// Add the published configurations `names`, such as
    /// `mozilla-intermediate`.
    #[must_use]
    pub fn extends<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.extends.extend(names.into_iter().map(Into::into));
        self
    }

    /// Add `names` to the versions.
    #[must_use]
    pub fn versions<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.versions.extend(names.into_iter().map(Into::into));
        self
    }

    /// Add `names` to the cipher suites.
    #[must_use]
    pub fn ciphers<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.ciphers.extend(names.into_iter().map(Into::into));
        self
    }

    /// Add `names` to the key-exchange groups.
    #[must_use]
    pub fn groups<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.groups.extend(names.into_iter().map(Into::into));
        self
    }

    /// Add `names` to the signature schemes.
    #[must_use]
    pub fn signatures<I: IntoIterator<Item = S>, S: Into<String>>(mut self, names: I) -> Self {
        self.signatures.extend(names.into_iter().map(Into::into));
        self
    }

    /// The name, which labels the exception's handshakes.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Why the connection needs the exception.
    #[must_use]
    pub fn reason(&self) -> &str {
        &self.reason
    }

    /// The published configurations given, as written.
    #[must_use]
    pub fn extended(&self) -> &[String] {
        &self.extends
    }

    /// The names given for `axis`, as written.
    #[must_use]
    pub fn names(&self, axis: ExceptionAxis) -> &[String] {
        match axis {
            ExceptionAxis::Versions => &self.versions,
            ExceptionAxis::Ciphers => &self.ciphers,
            ExceptionAxis::Groups => &self.groups,
            ExceptionAxis::Signatures => &self.signatures,
        }
    }

    /// Refuse an exception with no usable name, no reason, or no axis set.
    /// Whether each name is one the TLS stack has is checked where the
    /// connection is built.
    ///
    /// # Errors
    ///
    /// The name is empty, longer than 63 characters, holds anything but
    /// letters, digits, `.`, `_` and `-`, or is `none` in any case, a profile's
    /// or a built-in exception's other than the built-in itself, the
    /// reason is blank, or neither `extends` nor any axis names anything.
    pub fn validate(&self) -> Result<(), ExceptionError> {
        let name = &self.name;
        if name.is_empty() {
            return Err(ExceptionError(
                "TLS exception: `name` is required, and labels the exception's handshakes"
                    .to_string(),
            ));
        }
        if name.len() > NAME_MAX
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
        {
            return Err(ExceptionError(format!(
                "TLS exception name `{name}`: use at most {NAME_MAX} letters, digits, `.`, `_` \
                 and `-`"
            )));
        }
        if reserved_exception_names().any(|reserved| name.eq_ignore_ascii_case(reserved))
            && !built_in_exceptions().any(|built_in| built_in == *self)
        {
            return Err(ExceptionError(format!(
                "TLS exception name `{name}` is reserved: `{NO_EXCEPTION}` and the profile names \
                 label the handshakes of a connection with no exception, and a built-in \
                 exception's name labels its own"
            )));
        }
        if self.reason.trim().is_empty() {
            return Err(ExceptionError(format!(
                "TLS exception `{name}`: `reason` is required: say why this peer can't do \
                 profile {}",
                CryptoProfile::default()
            )));
        }
        if self.extends.is_empty()
            && ExceptionAxis::ALL
                .iter()
                .all(|axis| self.names(*axis).is_empty())
        {
            return Err(ExceptionError(format!(
                "TLS exception `{name}` widens nothing: set extends, versions, ciphers, groups \
                 or signatures"
            )));
        }
        Ok(())
    }
}

/// A [`TlsException`] as config writes it. Each axis takes a list, or one
/// string of comma-separated names, which is how an env var sets it.
#[derive(Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
struct RawException {
    /// Labels the exception's handshakes on `tls_handshakes_total`: letters,
    /// digits, `.`, `_` and `-`, at most 63, and not `none`.
    name: String,
    /// Why this peer can't do the profile, logged once at startup.
    reason: String,
    /// Published configurations to add: `mozilla-modern`,
    /// `mozilla-intermediate` or `iana-recommended`.
    #[serde(deserialize_with = "name_list")]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "name_list_schema"))]
    extends: Vec<String>,
    /// Versions to add, such as `tls12`.
    #[serde(deserialize_with = "name_list")]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "name_list_schema"))]
    versions: Vec<String>,
    /// Cipher suites to add.
    #[serde(deserialize_with = "name_list")]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "name_list_schema"))]
    ciphers: Vec<String>,
    /// Key-exchange groups to add.
    #[serde(deserialize_with = "name_list")]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "name_list_schema"))]
    groups: Vec<String>,
    /// Signature schemes to add, such as `public_pki`.
    #[serde(deserialize_with = "name_list")]
    #[cfg_attr(feature = "config-schema", schemars(schema_with = "name_list_schema"))]
    signatures: Vec<String>,
}

impl TryFrom<RawException> for TlsException {
    type Error = ExceptionError;

    fn try_from(raw: RawException) -> Result<Self, Self::Error> {
        let exception = Self::new(raw.name, raw.reason)
            .extends(raw.extends)
            .versions(raw.versions)
            .ciphers(raw.ciphers)
            .groups(raw.groups)
            .signatures(raw.signatures);
        exception.validate()?;
        Ok(exception)
    }
}

impl From<TlsException> for RawException {
    fn from(exception: TlsException) -> Self {
        Self {
            name: exception.name,
            reason: exception.reason,
            extends: exception.extends,
            versions: exception.versions,
            ciphers: exception.ciphers,
            groups: exception.groups,
            signatures: exception.signatures,
        }
    }
}

/// A built-in exception writes as its name, and any other as its keys.
impl Serialize for TlsException {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match BUILT_IN
            .iter()
            .find(|built_in| built_in.exception() == *self)
        {
            Some(built_in) => serializer.serialize_str(built_in.name),
            None => RawException::from(self.clone()).serialize(serializer),
        }
    }
}

/// Reads a built-in exception's name, or an exception's keys.
impl<'de> Deserialize<'de> for TlsException {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Reader;

        impl<'de> serde::de::Visitor<'de> for Reader {
            type Value = TlsException;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(
                    "a built-in exception's name, or a map with a `name`, a `reason` and axes",
                )
            }

            fn visit_str<E: serde::de::Error>(self, name: &str) -> Result<TlsException, E> {
                TlsException::built_in(name).map_err(E::custom)
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<TlsException, A::Error> {
                let raw =
                    RawException::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                TlsException::try_from(raw).map_err(serde::de::Error::custom)
            }
        }

        deserializer.deserialize_any(Reader)
    }
}

#[cfg(feature = "config-schema")]
impl schemars::JsonSchema for TlsException {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "TlsException".into()
    }

    fn json_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        let spelt = RawException::json_schema(generator);
        let built_in: Vec<&str> = BUILT_IN.iter().map(|built_in| built_in.name).collect();
        schemars::json_schema!({
            "anyOf": [
                { "type": "string", "enum": built_in },
                spelt
            ],
            "description": "A built-in exception's name, or an exception spelt out with a name, a reason and the axes it widens."
        })
    }
}

/// One entry of an axis: a name, or a code point YAML read as a number.
#[derive(Deserialize)]
#[serde(untagged)]
enum Name {
    Text(String),
    Code(u16),
}

impl Name {
    fn into_text(self) -> String {
        match self {
            Self::Text(text) => text,
            Self::Code(code) => format!("0x{code:04x}"),
        }
    }
}

/// A list of names, or one string of them separated by commas.
#[derive(Deserialize)]
#[serde(untagged)]
enum NameList {
    One(String),
    Many(Vec<Name>),
}

/// The names in a list or a comma-separated string, trimmed, with empty
/// entries dropped.
fn name_list<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<String>, D::Error> {
    let names: Vec<String> = match NameList::deserialize(deserializer)? {
        NameList::One(text) => text.split(',').map(str::to_string).collect(),
        NameList::Many(names) => names.into_iter().map(Name::into_text).collect(),
    };
    Ok(names
        .iter()
        .map(|name| name.trim())
        .filter(|name| !name.is_empty())
        .map(str::to_string)
        .collect())
}

#[cfg(feature = "config-schema")]
fn name_list_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "anyOf": [
            { "type": "string" },
            { "type": "array", "items": { "type": ["string", "integer"] } }
        ],
        "description": "Names or code points the TLS stack has, or a preset: a list, or one comma-separated string. `tls names` lists them."
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each profile's name reads and writes, and every retired name, `fips`
    /// and any other name fail with the reason.
    #[test]
    fn profile_names_read_and_retired_names_fail_at_load() {
        use serde::de::value::{Error, StrDeserializer};

        let read = |name: &str| CryptoProfile::deserialize(StrDeserializer::<Error>::new(name));
        for profile in CryptoProfile::ALL {
            assert_eq!(read(profile.as_str()).unwrap(), profile);
            assert_eq!(profile.to_string(), profile.as_str());
            #[cfg(feature = "serde_json")]
            assert_eq!(
                serde_json::to_string(&profile).unwrap(),
                format!("\"{profile}\""),
                "config writes the name it reads"
            );
        }
        let default = CryptoProfile::default();
        assert_eq!(default, CryptoProfile::DEFAULT);
        for name in RETIRED {
            assert_eq!(
                read(name).unwrap_err().to_string(),
                format!(
                    "TLS profile `{name}` is retired: name {default}, and give a peer that can't \
                     do {default} a TLS exception on its connection"
                ),
            );
        }
        let names = "cnsa2, cnsa2-strict or public-web";
        for (name, error) in [
            (
                "fips",
                format!(
                    "TLS profile `fips` needs a FIPS 140-3 build of scalo, and this build is not \
                     one: name {names}"
                ),
            ),
            (
                "Cnsa2",
                format!("unknown TLS profile `Cnsa2`: name {names}"),
            ),
            (
                "cnsa2-high",
                format!("unknown TLS profile `cnsa2-high`: name {names}"),
            ),
        ] {
            assert_eq!(read(name).unwrap_err().to_string(), error, "{name}");
        }
        assert_eq!(
            CryptoProfile::ALL.map(CryptoProfile::takes_exceptions),
            [true, false, true]
        );
        for profile in CryptoProfile::ALL {
            match profile.for_server() {
                Ok(p) => assert!(!p.client_only(), "{profile}"),
                Err(error) => assert_eq!(
                    error.to_string(),
                    format!(
                        "TLS profile `{profile}` is for clients only: a server or Kafka \
                         connection names cnsa2 or cnsa2-strict"
                    )
                ),
            }
        }
        assert_eq!(
            CryptoProfile::ALL.map(CryptoProfile::client_only),
            [false, false, true]
        );
    }

    /// The profile's OpenSSL lists equal the shared fixture's.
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
            let lists = profile.openssl_lists();
            for (field, got) in [
                ("min_protocol", lists.min_protocol),
                ("tls13_ciphersuites", lists.tls13_ciphersuites),
                ("tls12_ciphers", lists.tls12_ciphers),
                ("groups", lists.groups),
                ("sigalgs", lists.sigalgs),
            ] {
                assert_eq!(case["openssl_lists"][field], got, "{profile} {field}");
            }
        }
    }

    /// A `tls.profiles` section for a retired profile, or one turning TLS 1.2
    /// on, fails, naming the profile and the exception that replaces it.
    #[cfg(all(
        feature = "serde_json",
        any(feature = "tls", feature = "transport-kafka-config")
    ))]
    #[test]
    fn a_tls_profiles_section_takes_only_the_profile_with_tls12_off() {
        let profile = CryptoProfile::default().to_string();
        // (key, allow_tls12, the error holds)
        let cases = [
            (profile.as_str(), false, None),
            (
                profile.as_str(),
                true,
                Some(format!(
                    "{profile} is TLS 1.3 only, so it takes no allow_tls12: give a peer that \
                     has only TLS 1.2 `versions: tls12`"
                )),
            ),
            (
                "standard",
                true,
                Some(format!(
                    "tls.profiles.standard: TLS profile `standard` is retired: name {profile}"
                )),
            ),
            ("cnsa2-strict", false, None),
            ("public-web", false, None),
            (
                "public-web",
                true,
                Some("public-web offers TLS 1.2 already, so it takes no allow_tls12".into()),
            ),
            (
                "cnsa2-strict",
                true,
                Some("cnsa2-strict is TLS 1.3 only, so it takes no allow_tls12".into()),
            ),
            (
                "strong",
                false,
                Some("tls.profiles.strong: TLS profile `strong` is retired".into()),
            ),
        ];
        for (key, allow, want) in cases {
            let json = serde_json::json!({ "profiles": { key: { "allow_tls12": allow } } });
            let result = serde_json::from_value::<section::TlsSection>(json)
                .map_err(|e| e.to_string())
                .and_then(|section| section::check_profile_options(&section.profiles));
            match (result, want) {
                (Ok(()), None) => {}
                (Err(error), Some(want)) => assert!(error.contains(&want), "{key}: {error}"),
                (got, want) => panic!("{key} allow_tls12={allow}: wanted {want:?}, got {got:?}"),
            }
        }
    }

    /// The cascade's `tls` section is checked as it loads. A test that sets
    /// a process global runs in its own process under nextest.
    #[cfg(all(
        feature = "config",
        any(feature = "tls", feature = "transport-kafka-config")
    ))]
    #[test]
    fn a_retired_profile_section_fails_through_the_cascade() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "tls:\n  profiles:\n    standard:\n      allow_tls12: true\n",
        )
        .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            env_prefix: "TLSPROFILECFG".to_string(),
            config_paths: vec![dir.path().to_path_buf()],
            search_standard_paths: false,
            load_dotenv: false,
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
        let error = check_tls_section().unwrap_err();
        assert!(error.contains("tls.profiles.standard"), "{error}");
    }

    /// An exception reads from a list or a comma-separated string, through
    /// the builder, and one with no name, a bad or reserved name, no reason or no axis
    /// fails at load, naming what is wrong.
    // One row per accepted and refused config, so the table is the length.
    #[allow(clippy::too_many_lines)]
    #[cfg(feature = "serde_json")]
    #[test]
    fn an_exception_reads_through_the_builder_and_fails_when_incomplete() {
        let read = |json: serde_json::Value| {
            serde_json::from_value::<TlsException>(json).map_err(|e| e.to_string())
        };
        let built = TlsException::new("s3", "RSA-2048 chain")
            .versions(["tls12"])
            .ciphers(["TLS_AES_128_GCM_SHA256", "0x1303"])
            .groups(["x25519", "secp256r1"])
            .signatures(["public_pki"]);
        let extended =
            TlsException::new("s3", "r").extends(["mozilla-intermediate", "iana-recommended"]);
        let public_rest = TlsException::built_in("public-rest").unwrap();
        // (case, config, the exception or the error it holds)
        let cases: Vec<(&str, serde_json::Value, Result<&TlsException, &str>)> = vec![
            (
                "lists, a code point as a number",
                serde_json::json!({
                    "name": "s3", "reason": "RSA-2048 chain", "versions": ["tls12"],
                    "ciphers": ["TLS_AES_128_GCM_SHA256", 0x1303], "groups": ["x25519", "secp256r1"],
                    "signatures": ["public_pki"]
                }),
                Ok(&built),
            ),
            (
                "comma-separated strings",
                serde_json::json!({
                    "name": "s3", "reason": "RSA-2048 chain", "versions": "tls12",
                    "ciphers": "TLS_AES_128_GCM_SHA256,0x1303", "groups": " x25519 ,secp256r1,",
                    "signatures": "public_pki"
                }),
                Ok(&built),
            ),
            (
                "no name",
                serde_json::json!({"reason": "r", "groups": "x25519"}),
                Err("`name` is required"),
            ),
            (
                "a name with a space",
                serde_json::json!({"name": "a b", "reason": "r", "groups": "x25519"}),
                Err("TLS exception name `a b`: use at most 63"),
            ),
            (
                "a name of 64",
                serde_json::json!({"name": "a".repeat(64), "reason": "r", "groups": "x25519"}),
                Err("use at most 63"),
            ),
            (
                "the no-exception label",
                serde_json::json!({"name": "none", "reason": "r", "groups": "x25519"}),
                Err("TLS exception name `none` is reserved"),
            ),
            (
                "the no-exception label in capitals",
                serde_json::json!({"name": "NONE", "reason": "r", "groups": "x25519"}),
                Err("is reserved"),
            ),
            (
                "a client-only profile's label",
                serde_json::json!({"name": "Public-Web", "reason": "r", "groups": "x25519"}),
                Err("TLS exception name `Public-Web` is reserved"),
            ),
            (
                "a profile name",
                serde_json::json!({"name": "cnsa2-strict", "reason": "r", "groups": "x25519"}),
                Err("is reserved"),
            ),
            (
                "a built-in exception by name",
                serde_json::json!("public-rest"),
                Ok(&public_rest),
            ),
            (
                "a built-in exception's keys, as it writes them",
                serde_json::json!({
                    "name": "public-rest", "reason": BUILT_IN[0].reason,
                    "groups": "x25519", "signatures": "public_pki"
                }),
                Ok(&public_rest),
            ),
            (
                "a built-in exception's name with other axes",
                serde_json::json!({
                    "name": "public-rest", "reason": BUILT_IN[0].reason, "groups": "secp256r1"
                }),
                Err("TLS exception name `public-rest` is reserved"),
            ),
            (
                "a built-in exception's name with another reason",
                serde_json::json!({
                    "name": "public-rest", "reason": "mine",
                    "groups": "x25519", "signatures": "public_pki"
                }),
                Err("TLS exception name `public-rest` is reserved"),
            ),
            (
                "a built-in exception's name in capitals",
                serde_json::json!({"name": "Public-Rest", "reason": "r", "groups": "x25519"}),
                Err("TLS exception name `Public-Rest` is reserved"),
            ),
            (
                "an unknown built-in name",
                serde_json::json!("public-rests"),
                Err("TLS exception `public-rests` is not a built-in one: name `public-rest`"),
            ),
            (
                "a built-in name in capitals",
                serde_json::json!("Public-Rest"),
                Err("TLS exception `Public-Rest` is not a built-in one"),
            ),
            (
                "a built-in name with an underscore",
                serde_json::json!("public_rest"),
                Err("TLS exception `public_rest` is not a built-in one"),
            ),
            (
                "a profile name for an exception",
                serde_json::json!("cnsa2"),
                Err("TLS exception `cnsa2` is not a built-in one"),
            ),
            (
                "an empty name",
                serde_json::json!(""),
                Err("TLS exception `` is not a built-in one"),
            ),
            (
                "a list",
                serde_json::json!(["public-rest"]),
                Err("invalid type: sequence"),
            ),
            (
                "no reason",
                serde_json::json!({"name": "s3", "groups": "x25519"}),
                Err("TLS exception `s3`: `reason` is required"),
            ),
            (
                "a blank reason",
                serde_json::json!({"name": "s3", "reason": "  ", "groups": "x25519"}),
                Err("`reason` is required"),
            ),
            (
                "no axis",
                serde_json::json!({"name": "s3", "reason": "r"}),
                Err("TLS exception `s3` widens nothing"),
            ),
            (
                "extends alone, as a list",
                serde_json::json!({
                    "name": "s3", "reason": "r", "extends": ["mozilla-intermediate", "iana-recommended"]
                }),
                Ok(&extended),
            ),
            (
                "extends alone, comma-separated",
                serde_json::json!({
                    "name": "s3", "reason": "r", "extends": "mozilla-intermediate, iana-recommended"
                }),
                Ok(&extended),
            ),
            (
                "an empty extends",
                serde_json::json!({"name": "s3", "reason": "r", "extends": ""}),
                Err("widens nothing: set extends"),
            ),
            (
                "an axis of empty names",
                serde_json::json!({"name": "s3", "reason": "r", "groups": " , "}),
                Err("widens nothing"),
            ),
            (
                "an unknown axis",
                serde_json::json!({"name": "s3", "reason": "r", "curves": "x25519"}),
                Err("unknown field `curves`"),
            ),
        ];
        for (case, json, want) in cases {
            match (read(json), want) {
                (Ok(got), Ok(want)) => assert_eq!(&got, want, "{case}"),
                (Err(error), Err(want)) => assert!(error.contains(want), "{case}: {error}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
        }
        for exception in [&built, &extended, &public_rest] {
            let written = serde_json::to_value(exception).unwrap();
            assert_eq!(
                &read(written).unwrap(),
                exception,
                "config reads what it writes"
            );
        }
        assert_eq!(
            extended.extended(),
            ["mozilla-intermediate", "iana-recommended"]
        );
        assert_eq!(built.name(), "s3");
        assert_eq!(built.reason(), "RSA-2048 chain");
        assert_eq!(
            serde_json::to_value(&public_rest).unwrap(),
            "public-rest",
            "a built-in exception writes as its name"
        );
        assert_eq!(public_rest.name(), "public-rest");
        assert!(public_rest.reason().contains("widens cnsa2"));
        assert!(public_rest.validate().is_ok());
    }

    /// Each exception key reaches the exception from YAML and from env, where
    /// a list is one comma-separated string or the cascade's `[a, b]` form.
    #[cfg(feature = "config")]
    #[test]
    fn each_exception_key_reads_from_yaml_and_env() {
        #[derive(Deserialize)]
        struct Section {
            exception: TlsException,
        }
        let load = |prefix: &str, dir: &std::path::Path| {
            crate::config::Config::new(crate::config::ConfigOptions {
                env_prefix: prefix.to_string(),
                config_paths: vec![dir.to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap()
            .unmarshal_key::<Section>("edge.tls")
            .unwrap()
            .exception
        };
        let want = TlsException::new("s3", "RSA-2048 chain")
            .extends(["mozilla-modern"])
            .versions(["tls12"])
            .ciphers(["TLS_AES_128_GCM_SHA256", "0x1303"])
            .groups(["x25519"])
            .signatures(["public_pki"]);

        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "edge:\n  tls:\n    exception:\n      name: s3\n      reason: RSA-2048 chain\n      \
             extends: mozilla-modern\n      versions: [tls12]\n      ciphers: [TLS_AES_128_GCM_SHA256, 0x1303]\n      \
             groups: x25519\n      signatures: public_pki\n",
        )
        .unwrap();
        assert_eq!(load("TLSEXCYAML", dir.path()), want, "yaml");

        let empty = tempfile::tempdir().unwrap();
        let env = [
            ("NAME", "s3"),
            ("REASON", "RSA-2048 chain"),
            ("EXTENDS", "mozilla-modern"),
            ("VERSIONS", "tls12"),
            ("CIPHERS", "TLS_AES_128_GCM_SHA256,0x1303"),
            ("GROUPS", "[x25519]"),
            ("SIGNATURES", "public_pki"),
        ]
        .map(|(key, value)| {
            (
                format!("TLSEXCENV__EDGE__TLS__EXCEPTION__{key}"),
                Some(value),
            )
        });
        let from_env = temp_env::with_vars(env, || load("TLSEXCENV", empty.path()));
        assert_eq!(from_env, want, "env");

        let public_rest = TlsException::built_in("public-rest").unwrap();
        let named = tempfile::tempdir().unwrap();
        std::fs::write(
            named.path().join("settings.yaml"),
            "edge:\n  tls:\n    exception: public-rest\n",
        )
        .unwrap();
        assert_eq!(
            load("TLSEXCNAMEYAML", named.path()),
            public_rest,
            "a built-in name in yaml"
        );
        let from_env = temp_env::with_vars(
            [("TLSEXCNAMEENV__EDGE__TLS__EXCEPTION", Some("public-rest"))],
            || load("TLSEXCNAMEENV", empty.path()),
        );
        assert_eq!(from_env, public_rest, "a built-in name in env");
    }
}
