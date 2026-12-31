// Project:   scalo
// File:      crates/scalo/src/sub/tls_config/mod.rs
// Purpose:   The one client and one server TLS config section every transport reads
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `tls:` sections, as plain data.
//!
//! Every TLS client reads a `ClientTlsConfig` and every TLS server a
//! `ServerTlsConfig`. They compile without rustls, so a build that parses
//! Kafka or HTTP-server config with no TLS stack still reads and refuses the
//! same keys. `scalo::tls` re-exports them and builds the configs.
//!
//! ```yaml
//! tls:
//!   profile: cnsa2             # cnsa2 | cnsa2-strict | public-web
//!   exception:                 # optional, cnsa2 only
//!     name: object-store
//!     reason: the object store serves an RSA-2048 chain
//!     signatures: public_pki
//!   trust: native              # native | platform | bundle
//!   ca_paths: [/etc/tls/ca.pem]
//!   client_cert_path: /etc/tls/client.pem
//!   client_key_path: /etc/tls/client.key
//!   pin_sha256: ["47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="]
//!   server_name: logs.example.net
//!   key_share: profile         # profile | classical
//! ```
//!
//! A CA list takes a single path in place of the list.

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
use std::fmt;
use std::path::PathBuf;

use serde::{Deserialize, Deserializer, Serialize};

use crate::crypto::{CryptoProfile, TlsException};
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
use crate::crypto::{ExceptionAxis, KeyShare};

/// A removed config key. Any value for it fails the load, naming the key that
/// replaced it, so a config written for the old shape can't load with its TLS
/// settings dropped.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct Removed;

/// One private deserialiser per removed key, each failing with the key's
/// replacement: `name: "old_key" => "what to set";`.
macro_rules! removed_keys {
    ($($name:ident: $old:literal => $new:literal;)*) => {$(
        fn $name<'de, D: serde::Deserializer<'de>>(
            _: D,
        ) -> Result<$crate::tls_config::Removed, D::Error> {
            Err(serde::de::Error::custom(concat!(
                "`", $old, "` is removed: set ", $new, " (docs/migrations.md)"
            )))
        }
    )*};
}
pub(crate) use removed_keys;

/// One path or a list of them.
#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany {
    One(PathBuf),
    Many(Vec<PathBuf>),
}

/// A CA list read from a single path or a list.
fn one_or_many<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<PathBuf>, D::Error> {
    let paths = match OneOrMany::deserialize(deserializer)? {
        OneOrMany::One(path) => vec![path],
        OneOrMany::Many(paths) => paths,
    };
    paths.into_iter().map(checked).collect()
}

#[cfg(feature = "config-schema")]
fn one_or_many_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
    schemars::json_schema!({
        "anyOf": [
            { "type": "string" },
            { "type": "array", "items": { "type": "string" } }
        ],
        "description": "A PEM file path, or a list of them."
    })
}

/// Which certificates a client accepts a server's certificate from.
///
/// Every choice trusts the CA files given beside it, and `bundle` trusts
/// nothing else.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
#[non_exhaustive]
pub enum TrustChoice {
    /// The OS root store, read through `rustls-native-certs` and checked by
    /// rustls.
    #[default]
    Native,
    /// The OS verifier, through `rustls-platform-verifier`, so Windows and
    /// macOS apply their own policy and revocation checks.
    Platform,
    /// Only the CA files given: an exclusive pin, with no OS root trusted.
    Bundle,
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl TrustChoice {
    /// The name config uses for this choice.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Platform => "platform",
            Self::Bundle => "bundle",
        }
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl fmt::Display for TrustChoice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A key pin that is not a SHA-256 in base64 or hex.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("TLS: key pin {pin:?} is not a SHA-256 in base64 or 64 hex digits")]
pub struct InvalidPin {
    /// The pin as written, unless it holds PEM text or a line break, which can
    /// be a private key.
    pub pin: String,
}

/// The SHA-256 of a certificate's SubjectPublicKeyInfo: a pin on the key, so a
/// certificate re-issued on the same key keeps it.
///
/// Written in base64 or as 64 hex digits. `docs/api/tls.md` has the openssl
/// line that prints a certificate's pin.
///
/// ```rust
/// let pin: scalo::tls_config::SpkiPin = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=".parse()?;
/// assert_eq!(pin.to_string(), "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=");
/// # Ok::<(), scalo::tls_config::InvalidPin>(())
/// ```
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub struct SpkiPin(pub(crate) [u8; 32]);

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl std::str::FromStr for SpkiPin {
    type Err = InvalidPin;

    fn from_str(text: &str) -> Result<Self, InvalidPin> {
        use base64::Engine as _;

        let bytes: Option<Vec<u8>> =
            if text.len() == 64 && text.bytes().all(|b| b.is_ascii_hexdigit()) {
                text.as_bytes()
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| {
                        std::str::from_utf8(pair)
                            .ok()
                            .and_then(|pair| u8::from_str_radix(pair, 16).ok())
                    })
                    .collect()
            } else {
                base64::engine::general_purpose::STANDARD.decode(text).ok()
            };
        bytes
            .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
            .map(Self)
            .ok_or_else(|| InvalidPin {
                pin: if crate::sensitive::is_pasted_text(text.as_bytes()) {
                    crate::sensitive::PASTED.to_string()
                } else {
                    text.to_string()
                },
            })
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl fmt::Display for SpkiPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        use base64::Engine as _;

        f.write_str(&base64::engine::general_purpose::STANDARD.encode(self.0))
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl fmt::Debug for SpkiPin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SpkiPin").field(&self.to_string()).finish()
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl Serialize for SpkiPin {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl<'de> Deserialize<'de> for SpkiPin {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

#[cfg(all(
    feature = "config-schema",
    any(feature = "tls", feature = "transport-kafka-config")
))]
impl schemars::JsonSchema for SpkiPin {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SpkiPin".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "pattern": "^([0-9A-Fa-f]{64}|[A-Za-z0-9+/]{43}=)$",
            "description": "SHA-256 of a server certificate's SubjectPublicKeyInfo, in base64 or 64 hex digits."
        })
    }
}

/// The `tls:` section every TLS client reads: a profile, a trust choice, CA
/// files, an optional client certificate, key pins, the name the server's
/// certificate is checked against, and the key share sent first.
///
/// A transport that cannot honour a key says so at config load: Kafka takes no
/// pin, server name or key share, and `platform` trust only on Windows.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ClientTlsConfig {
    /// `cnsa2` (default), `cnsa2-strict`, or `public-web` for an HTTP client
    /// reaching public sites. A Kafka connection rejects `public-web`.
    pub profile: CryptoProfile,
    /// What this connection adds to `cnsa2` for a peer that can't meet it,
    /// with the reason, as in [`TlsException`]. Kafka takes groups, signatures
    /// and TLS 1.2 suites, never TLS 1.3 suites.
    pub exception: Option<TlsException>,
    /// `native` (default), `platform` or `bundle`, as in [`TrustChoice`].
    pub trust: TrustChoice,
    /// CA PEM files, trusted beside the OS store under `native` and
    /// `platform`, and alone under `bundle`. One path or a list.
    #[serde(deserialize_with = "one_or_many")]
    #[cfg_attr(
        feature = "config-schema",
        schemars(schema_with = "one_or_many_schema")
    )]
    pub ca_paths: Vec<PathBuf>,
    /// Client certificate PEM for mutual TLS, with `client_key_path`.
    #[serde(deserialize_with = "one_path")]
    pub client_cert_path: Option<PathBuf>,
    /// Client private key PEM for mutual TLS, with `client_cert_path`. May
    /// name the same file when it holds both.
    #[serde(deserialize_with = "one_path")]
    pub client_key_path: Option<PathBuf>,
    /// The client certificate and key as PEM bytes the app already read, in
    /// place of the two paths. Set in code only: config never reads it and a
    /// dump never writes it.
    #[serde(skip)]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub client_identity_pem: Option<ClientIdentityPem>,
    /// SHA-256 pins on the server's public key, as in [`SpkiPin`]. Once the
    /// chain verifies, the key must match one. Empty checks no key.
    pub pin_sha256: Vec<SpkiPin>,
    /// The name checked against the server's certificate and sent as SNI.
    /// Default the endpoint's host.
    pub server_name: Option<String>,
    /// `profile` (default) sends the profile's first group, a post-quantum
    /// one. `classical` sends a classical share first.
    pub key_share: KeyShare,
    /// Removed: `ca_paths`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_ca_path")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ca_path: Removed,
    /// Removed, from the Vector compat section: `trust`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_native_roots")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub native_roots: Removed,
    /// Removed, from the Vector compat section: `ca_paths`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_extra_roots")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub extra_roots: Removed,
    /// Removed, from the Vector compat section: `trust: bundle`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_exclusive")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub exclusive: Removed,
    /// Removed, from the Vector compat section: `server_name`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_domain")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub domain: Removed,
    /// Removed, from the Vector compat section: `client_cert_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_client_cert")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub client_cert: Removed,
    /// Removed, from the Vector compat section: `client_key_path`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_client_key")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub client_key: Removed,
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
crate::tls_config::removed_keys! {
    removed_ca_path: "ca_path" => "ca_paths, one path or a list";
    removed_native_roots: "native_roots" => "trust: native, or trust: bundle to leave the OS store out";
    removed_extra_roots: "extra_roots" => "ca_paths";
    removed_exclusive: "exclusive" => "trust: bundle";
    removed_domain: "domain" => "server_name";
    removed_client_cert: "client_cert" => "client_cert_path";
    removed_client_key: "client_key" => "client_key_path";
}

/// A client certificate chain and its private key as PEM bytes, for mutual
/// TLS from bytes an app read and checked itself.
///
/// The key's buffer is wiped when the last clone drops. `Debug` shows the
/// certificate's length and never the key, and the type has no `Serialize`.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Clone, PartialEq, Eq)]
pub struct ClientIdentityPem {
    cert_pem: std::sync::Arc<[u8]>,
    key_pem: std::sync::Arc<zeroize::Zeroizing<Vec<u8>>>,
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl ClientIdentityPem {
    /// The certificate, followed by any intermediates the server needs, and
    /// the private key (PKCS#8, PKCS#1 or SEC1), both PEM. The key's buffer
    /// moves in, so no copy of it is left behind here.
    #[must_use]
    pub fn new(cert_pem: impl Into<Vec<u8>>, key_pem: Vec<u8>) -> Self {
        let cert_pem: Vec<u8> = cert_pem.into();
        Self {
            cert_pem: std::sync::Arc::from(cert_pem),
            key_pem: std::sync::Arc::new(zeroize::Zeroizing::new(key_pem)),
        }
    }

    /// The certificate chain, PEM.
    #[must_use]
    pub fn cert_pem(&self) -> &[u8] {
        &self.cert_pem
    }

    /// The private key, PEM, for the builders that hand it to a TLS stack.
    pub(crate) fn key_pem(&self) -> &[u8] {
        &self.key_pem
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl fmt::Debug for ClientIdentityPem {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientIdentityPem")
            .field("cert_pem_bytes", &self.cert_pem.len())
            .field("key_pem", &crate::sensitive::REDACTED)
            .finish()
    }
}

/// Where a client's certificate and key come from.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ClientIdentitySource<'a> {
    /// Two PEM files, which may be one.
    Paths { cert: &'a PathBuf, key: &'a PathBuf },
    /// PEM bytes the app read.
    Pem(&'a ClientIdentityPem),
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl ClientTlsConfig {
    /// The client certificate and key paths, both or neither.
    ///
    /// # Errors
    ///
    /// When only one is set, or the identity is set as PEM bytes, which a
    /// caller reading only the paths would drop.
    pub fn identity_paths(&self) -> Result<Option<(&PathBuf, &PathBuf)>, String> {
        match self.identity()? {
            None => Ok(None),
            Some(ClientIdentitySource::Paths { cert, key }) => Ok(Some((cert, key))),
            Some(ClientIdentitySource::Pem(_)) => Err(
                "the client identity is set as client_identity_pem, which has no paths".to_string(),
            ),
        }
    }

    /// The client identity: the two paths, the PEM bytes, or none.
    ///
    /// # Errors
    ///
    /// When only one path is set, or the paths and the PEM bytes are both set.
    pub(crate) fn identity(&self) -> Result<Option<ClientIdentitySource<'_>>, String> {
        let paths = match (&self.client_cert_path, &self.client_key_path) {
            (Some(cert), Some(key)) => Some(ClientIdentitySource::Paths { cert, key }),
            (None, None) => None,
            _ => {
                return Err(
                    "mutual TLS needs both client_cert_path and client_key_path".to_string()
                );
            }
        };
        match (paths, &self.client_identity_pem) {
            (Some(_), Some(_)) => Err(
                "mutual TLS takes client_cert_path and client_key_path or client_identity_pem, \
                 not both"
                    .to_string(),
            ),
            (paths, None) => Ok(paths),
            (None, Some(pem)) => Ok(Some(ClientIdentitySource::Pem(pem))),
        }
    }
}

pub(crate) use crate::sensitive::NOT_A_PATH;

/// Whether `path` is PEM text or has a line break.
pub(crate) fn is_pasted_text(path: &std::path::Path) -> bool {
    crate::sensitive::is_pasted_text(path.as_os_str().as_encoded_bytes())
}

/// `path`, or an error that doesn't show it. Refused as the config loads, so no
/// dump of a loaded config can show it either.
fn checked<T: AsRef<std::path::Path>, E: serde::de::Error>(path: T) -> Result<T, E> {
    if is_pasted_text(path.as_ref()) {
        return Err(E::custom(NOT_A_PATH));
    }
    Ok(path)
}

/// An optional path field.
pub(crate) fn one_path<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + AsRef<std::path::Path>,
{
    Option::<T>::deserialize(deserializer)?
        .map(checked)
        .transpose()
}

/// Whose certificate a failure is about.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Whose {
    /// The certificate the other end presented.
    Peer,
    /// The certificate this end presented, refused by the other end.
    Ours,
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl fmt::Display for Whose {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Peer => "the peer's",
            Self::Ours => "our",
        })
    }
}

/// Why a TLS handshake failed, worded to name the fix. `scalo::tls` reads it
/// from a rustls error chain, and the Kafka transport from librdkafka's
/// OpenSSL text.
///
/// A message holds fixed text and the profile in use, and nothing the peer
/// sent, so it can be logged as it is.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum TlsFailure {
    /// The peer has no TLS version the profile offers.
    #[error("{}", version_hint(*profile, *tls12_offered))]
    VersionMismatch {
        /// The profile in use.
        profile: CryptoProfile,
        /// Whether TLS 1.2 was offered beside TLS 1.3.
        tls12_offered: bool,
    },
    /// A Kafka broker has no TLS 1.3, which only a TLS 1.2 exception under an
    /// operator's OpenSSL config reaches.
    #[error(
        "the broker has no TLS 1.3, which profile {profile} needs: give the broker TLS 1.3, or \
         set tls.exception `versions: tls12` with OPENSSL_CONF naming an OpenSSL config of \
         your own"
    )]
    BrokerNeedsTls13 {
        /// The profile in use.
        profile: CryptoProfile,
    },
    /// The peer shares no suite, group or signature scheme with the
    /// connection.
    #[error("{}", no_shared_hint(*profile, *axis))]
    NoSharedParameters {
        /// The profile in use.
        profile: CryptoProfile,
        /// The exception axis that would let the handshake through, where the
        /// failure names one.
        axis: Option<ExceptionAxis>,
    },
    /// The peer's certificate does not chain to a trusted CA, or a signature
    /// in the chain does not verify.
    #[error("the peer's certificate does not chain to a trusted CA")]
    UntrustedChain,
    /// The peer's certificate does not name the host it was reached at.
    #[error("the peer's certificate does not name the host it was reached at")]
    NameMismatch,
    /// A certificate is past its `notAfter` time.
    #[error("{whose} certificate has expired")]
    Expired {
        /// The peer's, or ours as the peer reported.
        whose: Whose,
    },
    /// A certificate is before its `notBefore` time.
    #[error("{whose} certificate is not valid yet")]
    NotYetValid {
        /// The peer's.
        whose: Whose,
    },
    /// The peer's key matches no configured `pin_sha256`.
    #[error("the peer's public key matches no configured pin_sha256")]
    PinMismatch,
    /// The peer refused our client certificate, or wanted one and got none.
    #[error("the peer refused our client certificate, or wanted one and got none")]
    ClientCertRejected,
}

/// The version mismatch message: the fix when TLS 1.2 was held back, else
/// the versions the peer lacks.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
fn version_hint(profile: CryptoProfile, tls12_offered: bool) -> String {
    if tls12_offered {
        "the peer has neither TLS 1.3 nor 1.2, which this connection offers".to_string()
    } else {
        format!(
            "the peer has no TLS 1.3, which profile {profile} needs{}",
            exception_hint(profile, "`versions: tls12`")
        )
    }
}

/// The no-shared-parameters message, naming the exception axis to widen.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
fn no_shared_hint(profile: CryptoProfile, axis: Option<ExceptionAxis>) -> String {
    let (what, add) = match axis {
        Some(ExceptionAxis::Ciphers) => ("no cipher suite", "the peer's suite to `ciphers`"),
        Some(ExceptionAxis::Groups) => ("no key-exchange group", "the peer's group to `groups`"),
        Some(ExceptionAxis::Signatures) => (
            "no signature scheme",
            "the peer's scheme to `signatures` (`public_pki` for a public CA chain)",
        ),
        Some(ExceptionAxis::Versions) => ("no TLS version", "`versions: tls12`"),
        None => (
            "no suite, group or signature scheme",
            "the peer's suite to `ciphers`, group to `groups` or scheme to `signatures` \
             (`public_pki` for a public CA chain)",
        ),
    };
    format!(
        "the peer shares {what} with profile `{profile}`{}",
        exception_hint(profile, add)
    )
}

/// How to add `add` to the connection: its TLS exception, or a profile that
/// takes one.
#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
fn exception_hint(profile: CryptoProfile, add: &str) -> String {
    if profile.takes_exceptions() {
        format!(": add {add} in this connection's TLS exception")
    } else {
        let takers = crate::crypto::profile_list(
            CryptoProfile::ALL
                .into_iter()
                .filter(|p| p.takes_exceptions() && !p.client_only()),
        );
        format!(
            ": profile {profile} takes no exception, so name {takers} and add {add} in a TLS \
             exception"
        )
    }
}

#[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
impl TlsFailure {
    /// The version mismatch in librdkafka's OpenSSL error text `detail`, for
    /// a Kafka connection on `profile`. `None` for any other failure.
    #[must_use]
    pub fn from_openssl(detail: &str, profile: CryptoProfile) -> Option<Self> {
        let detail = detail.to_ascii_lowercase();
        ["alert protocol version", "unsupported protocol"]
            .iter()
            .any(|marker| detail.contains(marker))
            .then_some(Self::BrokerNeedsTls13 { profile })
    }
}

/// Whether a server asks clients for a certificate.
#[cfg(any(feature = "tls", feature = "http-server"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(rename_all = "lowercase")]
pub enum ClientAuth {
    /// No client certificate is asked for.
    #[default]
    None,
    /// A client certificate is checked against the CA when one is presented.
    #[serde(alias = "request")]
    Optional,
    /// Every client presents a certificate that chains to the CA.
    #[serde(alias = "require")]
    Required,
}

#[cfg(any(feature = "tls", feature = "http-server"))]
impl std::fmt::Display for ClientAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::None => "none",
            Self::Optional => "optional",
            Self::Required => "required",
        })
    }
}

/// The `tls:` section every TLS server reads: a profile, and where its
/// certificate, key and client CA come from.
///
/// The certificate and key each take a `*_file` path or a `*_secret` spec,
/// never both, and the client CA takes `ca_files` or `ca_secret`. A spec is
/// anything `scalo::secrets::resolve` reads (`vault:`, `file:`, `aws:`,
/// `env:`) and needs the `secrets` feature.
///
/// ```yaml
/// tls:
///   profile: cnsa2
///   cert_file: /etc/tls/tls.crt       # or cert_secret: vault:kv/app/tls:cert
///   key_file: /etc/tls/tls.key        # or key_secret
///   ca_files: /etc/tls/ca.crt         # or a list, or ca_secret
///   client_auth: none                 # none | optional | required
///   reload_interval_secs: 30
///   handshake_timeout_ms: 10000
/// ```
#[cfg(any(feature = "tls", feature = "http-server"))]
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct ServerTlsConfig {
    /// `cnsa2` (default) or `cnsa2-strict`. `public-web` is for clients
    /// only and fails here.
    #[serde(deserialize_with = "crate::crypto::server_profile")]
    pub profile: CryptoProfile,
    /// What this listener adds to `cnsa2` for clients that can't meet it,
    /// with the reason, as in [`TlsException`].
    pub exception: Option<TlsException>,
    /// PEM certificate chain, leaf first.
    #[serde(deserialize_with = "one_path")]
    pub cert_file: Option<PathBuf>,
    /// Secret spec for the PEM certificate chain.
    pub cert_secret: Option<String>,
    /// PEM private key.
    #[serde(deserialize_with = "one_path")]
    pub key_file: Option<PathBuf>,
    /// Secret spec for the PEM private key.
    pub key_secret: Option<String>,
    /// PEM CA files client certificates must chain to. One path or a list.
    #[serde(deserialize_with = "one_or_many")]
    #[cfg_attr(
        feature = "config-schema",
        schemars(schema_with = "one_or_many_schema")
    )]
    pub ca_files: Vec<PathBuf>,
    /// Secret spec for the PEM CA bundle.
    pub ca_secret: Option<String>,
    /// Whether clients are asked for a certificate. Default `none`.
    pub client_auth: ClientAuth,
    /// How often the sources are re-read, in seconds. `0` turns reload off.
    /// Default 30.
    pub reload_interval_secs: u64,
    /// How long a client has to finish its handshake, in milliseconds.
    /// Default 10,000.
    pub handshake_timeout_ms: u64,
    /// Removed: `ca_files`.
    #[doc(hidden)]
    #[serde(skip_serializing, deserialize_with = "removed_ca_file")]
    #[cfg_attr(feature = "config-schema", schemars(skip))]
    pub ca_file: Removed,
}

#[cfg(any(feature = "tls", feature = "http-server"))]
crate::tls_config::removed_keys! {
    removed_ca_file: "ca_file" => "ca_files, one path or a list";
}

#[cfg(any(feature = "tls", feature = "http-server"))]
impl Default for ServerTlsConfig {
    fn default() -> Self {
        Self {
            profile: CryptoProfile::default(),
            exception: None,
            cert_file: None,
            cert_secret: None,
            key_file: None,
            key_secret: None,
            ca_files: Vec::new(),
            ca_secret: None,
            client_auth: ClientAuth::None,
            reload_interval_secs: 30,
            handshake_timeout_ms: 10_000,
            ca_file: Removed,
        }
    }
}

#[cfg(any(feature = "tls", feature = "http-server"))]
impl std::fmt::Debug for ServerTlsConfig {
    /// Secret specs print as set or unset: a literal spec is the secret.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let set = |spec: &Option<String>| spec.as_ref().map(|_| "<set>");
        f.debug_struct("ServerTlsConfig")
            .field("profile", &self.profile)
            .field("exception", &self.exception)
            .field("cert_file", &self.cert_file)
            .field("cert_secret", &set(&self.cert_secret))
            .field("key_file", &self.key_file)
            .field("key_secret", &set(&self.key_secret))
            .field("ca_files", &self.ca_files)
            .field("ca_secret", &set(&self.ca_secret))
            .field("client_auth", &self.client_auth)
            .field("reload_interval_secs", &self.reload_interval_secs)
            .field("handshake_timeout_ms", &self.handshake_timeout_ms)
            .finish_non_exhaustive()
    }
}

#[cfg(any(feature = "tls", feature = "http-server"))]
impl ServerTlsConfig {
    /// A config serving the certificate and key at these paths.
    #[must_use]
    pub fn from_files(cert_file: impl Into<PathBuf>, key_file: impl Into<PathBuf>) -> Self {
        Self {
            cert_file: Some(cert_file.into()),
            key_file: Some(key_file.into()),
            ..Self::default()
        }
    }
}

/// Each `(document, replacement)` row fails to load into `T`, through the
/// YAML parser and through figment, with an error naming the replacement.
/// Each document is a JSON object, which is YAML too.
#[cfg(all(test, feature = "yaml", feature = "figment"))]
pub(crate) fn assert_removed<T: serde::de::DeserializeOwned>(rows: &[(&str, &str)]) {
    for (document, replacement) in rows {
        let errors = [
            crate::yaml::from_str::<T>(document, "removed", crate::yaml::Profile::Config)
                .err()
                .map(|e| e.to_string()),
            figment::Figment::from(
                <figment::providers::Json as figment::providers::Format>::string(document),
            )
            .extract::<T>()
            .err()
            .map(|e| e.to_string()),
        ];
        for (reader, error) in ["yaml", "figment"].iter().zip(errors) {
            let Some(error) = error else {
                panic!("{reader} loaded {document}");
            };
            assert!(
                error.contains("is removed") && error.contains(replacement),
                "{reader}, {document}: {error}"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::de::value::{Error, StrDeserializer};

    use super::*;

    /// Key text pasted where another value belongs. It's in two parts, because
    /// the secret scan reads it and a later key line as one key.
    #[cfg(feature = "yaml")]
    const PASTED_KEY: &str = concat!("-----BEGIN PRIVATE", " KEY-----c2VjcmV0");

    /// A removed key in a `tls` section fails the load, naming its
    /// replacement, where it was dropped.
    #[cfg(all(feature = "yaml", feature = "figment"))]
    #[test]
    fn a_removed_tls_key_fails_the_load() {
        #[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
        assert_removed::<ClientTlsConfig>(&[
            (r#"{"ca_path": "/ca.pem"}"#, "ca_paths"),
            (r#"{"native_roots": false}"#, "trust: bundle"),
            (r#"{"extra_roots": ["/ca.pem"]}"#, "ca_paths"),
            (r#"{"exclusive": true}"#, "trust: bundle"),
            (r#"{"domain": "source"}"#, "server_name"),
            (r#"{"client_cert": "/c.pem"}"#, "client_cert_path"),
            (r#"{"client_key": "/k.pem"}"#, "client_key_path"),
        ]);
        #[cfg(any(feature = "tls", feature = "http-server"))]
        assert_removed::<ServerTlsConfig>(&[(r#"{"ca_file": "/ca.pem"}"#, "ca_files")]);
    }

    /// PEM text or a line break in a path field fails the load. The error
    /// names the field, and neither it nor the YAML snippet shows the text. A
    /// name with the marker inside it is a path.
    #[cfg(all(feature = "yaml", feature = "figment"))]
    #[test]
    fn a_path_field_refuses_pasted_text() {
        use crate::yaml::Profile;
        use figment::Figment;
        use figment::providers::Serialized;

        fn check<T: serde::de::DeserializeOwned>(fields: &[&str]) {
            for field in fields {
                for pasted in [PASTED_KEY, "c2VjcmV0\n", "a\rc2VjcmV0"] {
                    let layer = Figment::from(Serialized::default(field, pasted));
                    let error = layer.extract::<T>().err().expect(field).to_string();
                    assert!(error.contains("takes a file path"), "{field}: {error}");
                    assert!(error.contains(field), "{field}: {error}");
                    assert!(!error.contains("c2VjcmV0"), "{field}: {error}");

                    let text = format!("{field}: {pasted:?}\n");
                    let error = crate::yaml::from_str::<T>(&text, "pasted", Profile::Config);
                    let error = error.err().expect(field);
                    let shown = format!("{error} {}", error.render_snippet(&text));
                    assert!(shown.contains("takes a file path"), "{field}: {shown}");
                    assert!(!shown.contains("c2VjcmV0"), "{field}: {shown}");
                }
                let path = Serialized::default(field, "/etc/old-----BEGIN -1.pem");
                assert!(Figment::from(path).extract::<T>().is_ok(), "{field}");
            }
        }
        #[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
        check::<ClientTlsConfig>(&["ca_paths", "client_cert_path", "client_key_path"]);
        #[cfg(any(feature = "tls", feature = "http-server"))]
        check::<ServerTlsConfig>(&["cert_file", "key_file", "ca_files"]);
    }

    /// Base64 and hex of the same 32 bytes read as one pin, which prints as
    /// base64. Any other text fails to parse, from text and from config.
    #[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
    #[test]
    fn a_pin_reads_base64_or_hex_and_nothing_else() {
        use base64::Engine as _;
        use base64::engine::general_purpose::STANDARD;

        let base64 = "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=";
        let hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let from_base64: SpkiPin = base64.parse().unwrap();
        for text in [hex, hex.to_uppercase().as_str()] {
            assert_eq!(text.parse::<SpkiPin>().unwrap(), from_base64, "{text}");
        }
        assert_eq!(from_base64.to_string(), base64);

        let bad = [
            ("empty", String::new()),
            (
                "base64 without its padding",
                base64.trim_end_matches('=').to_string(),
            ),
            ("base64 of 31 bytes", STANDARD.encode([0u8; 31])),
            // 48 zero bytes are 64 `A`s, which read as hex, so use 0xff.
            (
                "base64 of 48 bytes, a SHA-384",
                STANDARD.encode([0xffu8; 48]),
            ),
            ("63 hex digits", hex[1..].to_string()),
            ("64 characters, one not hex", format!("{}g", &hex[1..])),
            ("hex with a leading plus", format!("+{}", &hex[1..])),
            ("a pin with spaces around it", format!(" {base64} ")),
        ];
        for (name, text) in bad {
            let error = text.parse::<SpkiPin>().unwrap_err().to_string();
            assert!(
                error.contains("is not a SHA-256 in base64 or 64 hex digits"),
                "{name}: {error}"
            );
            let from_config = SpkiPin::deserialize(StrDeserializer::<Error>::new(&text));
            assert!(from_config.is_err(), "{name} must not load from config");
        }
        assert!(crate::sensitive::NOT_A_PATH.contains(crate::sensitive::PASTED));
    }

    /// A private key pasted where a pin belongs shows in neither the error nor
    /// the line it renders.
    #[cfg(feature = "yaml")]
    #[test]
    fn a_key_pasted_into_a_pin_is_not_shown() {
        #[derive(Debug, Deserialize)]
        #[allow(dead_code, reason = "only its error is read")]
        struct Tls {
            pin_sha256: Vec<SpkiPin>,
        }
        for pin in [PASTED_KEY, r"c2VjcmV0\nc2VjcmV0"] {
            let source = &format!(r#"pin_sha256: ["{pin}"]"#);
            let profile = crate::yaml::Profile::Config;
            let error = crate::yaml::from_str::<Tls>(source, "tls.yaml", profile).unwrap_err();
            let shown = format!("{error} {error:?} {}", error.render_snippet(source));
            assert!(!shown.contains("c2VjcmV0"), "{shown}");
        }
    }

    /// A client and a listener read a built-in exception by its name, and a
    /// name that is not one, in another case or in a list fails the load.
    #[cfg(feature = "tls")]
    #[test]
    fn a_tls_section_reads_a_built_in_exception_by_name() {
        let public_rest = TlsException::built_in("public-rest").unwrap();
        let client: ClientTlsConfig =
            serde_json::from_str(r#"{"exception": "public-rest"}"#).unwrap();
        assert_eq!(client.exception.as_ref(), Some(&public_rest));
        let server: ServerTlsConfig =
            serde_json::from_str(r#"{"exception": "public-rest"}"#).unwrap();
        assert_eq!(server.exception.as_ref(), Some(&public_rest));
        // (case, the exception key's value, what the refusal holds)
        let refused = [
            (
                "a misspelt name",
                r#""public-rests""#,
                "is not a built-in one",
            ),
            ("another case", r#""Public-Rest""#, "is not a built-in one"),
            ("a profile name", r#""cnsa2""#, "is not a built-in one"),
            ("a list", r#"["public-rest"]"#, "invalid type: sequence"),
        ];
        for (case, value, want) in refused {
            let text = format!(r#"{{"exception": {value}}}"#);
            let client = serde_json::from_str::<ClientTlsConfig>(&text).unwrap_err();
            let server = serde_json::from_str::<ServerTlsConfig>(&text).unwrap_err();
            for error in [client.to_string(), server.to_string()] {
                assert!(error.contains(want), "{case}: {error}");
            }
        }
    }

    /// A CA list reads from one path or a list, and is empty when absent.
    #[test]
    fn a_ca_list_reads_from_one_path_or_a_list() {
        use serde::de::value::SeqDeserializer;

        let one = one_or_many(StrDeserializer::<Error>::new("/etc/tls/ca.pem")).unwrap();
        assert_eq!(one, [PathBuf::from("/etc/tls/ca.pem")]);
        let many = SeqDeserializer::<_, Error>::new(vec!["/a.pem", "/b.pem"].into_iter());
        assert_eq!(
            one_or_many(many).unwrap(),
            [PathBuf::from("/a.pem"), PathBuf::from("/b.pem")]
        );
    }

    /// The identity is the two paths, the PEM bytes or none, and paths with
    /// bytes, or one path alone, is refused. The key bytes never show in
    /// `Debug` or a serialised dump.
    #[cfg(any(feature = "tls", feature = "transport-kafka-config"))]
    #[test]
    fn the_client_identity_is_paths_or_pem_bytes_never_both() {
        const KEY: &str = "-----BEGIN PRIVATE KEY-----\nS3CR3TK3YB1TS\n-----END PRIVATE KEY-----\n";
        let pem = ClientIdentityPem::new(
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
            KEY.as_bytes().to_vec(),
        );
        let (cert, key) = (PathBuf::from("/c.pem"), PathBuf::from("/k.pem"));
        let with = |cert_path: Option<&PathBuf>, key_path: Option<&PathBuf>, bytes: bool| {
            ClientTlsConfig {
                client_cert_path: cert_path.cloned(),
                client_key_path: key_path.cloned(),
                client_identity_pem: bytes.then(|| pem.clone()),
                ..ClientTlsConfig::default()
            }
        };
        let paths = Ok(Some(ClientIdentitySource::Paths {
            cert: &cert,
            key: &key,
        }));
        // (case, config, identity, identity_paths)
        let cases = [
            (
                "paths only",
                with(Some(&cert), Some(&key), false),
                "paths",
                Ok(true),
            ),
            (
                "bytes only",
                with(None, None, true),
                "pem",
                Err("has no paths"),
            ),
            ("neither", with(None, None, false), "none", Ok(false)),
            (
                "both",
                with(Some(&cert), Some(&key), true),
                "not both",
                Err("not both"),
            ),
            (
                "one path",
                with(Some(&cert), None, false),
                "needs both",
                Err("needs both"),
            ),
            (
                "one path and bytes",
                with(None, Some(&key), true),
                "needs both",
                Err("needs both"),
            ),
        ];
        for (case, config, identity, by_paths) in cases {
            match (identity, config.identity()) {
                ("paths", found) => assert_eq!(found, paths, "{case}"),
                ("pem", Ok(Some(ClientIdentitySource::Pem(found)))) => {
                    assert_eq!(found.key_pem(), KEY.as_bytes(), "{case}");
                }
                ("none", Ok(None)) => {}
                (want, Err(error)) => assert!(error.contains(want), "{case}: {error}"),
                (want, found) => panic!("{case}: wanted {want}, got {found:?}"),
            }
            match (by_paths, config.identity_paths()) {
                (Ok(set), Ok(found)) => assert_eq!(found.is_some(), set, "{case}"),
                (Err(want), Err(error)) => assert!(error.contains(want), "{case}: {error}"),
                (want, found) => panic!("{case}: wanted {want:?}, got {found:?}"),
            }
            #[allow(unused_mut, reason = "the dump is shown only with serde_json")]
            let mut shown_forms = vec![format!("{config:?}"), format!("{config:#?}")];
            #[cfg(feature = "serde_json")]
            shown_forms.push(serde_json::to_string(&config).unwrap());
            for shown in shown_forms {
                assert!(!shown.contains("S3CR3TK3YB1TS"), "{case}: {shown}");
            }
        }
        assert!(format!("{pem:?}").contains("***REDACTED***"));
    }
}
