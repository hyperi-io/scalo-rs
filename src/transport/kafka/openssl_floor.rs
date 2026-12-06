// Project:   scalo
// File:      src/transport/kafka/openssl_floor.rs
// Purpose:   The TLS version floor for librdkafka's OpenSSL, set through OPENSSL_CONF
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! librdkafka has no property for a TLS version or for TLS 1.3 suites, so the
//! profile's floor and TLS 1.3 suites reach its OpenSSL through the config
//! file `OPENSSL_CONF` names, with the groups and signature algorithms of the
//! cnsa2 profiles beside them. OpenSSL reads the file when it creates its first
//! TLS context, once per process, so every Kafka client in a process takes the
//! first one's.
//!
//! scalo writes that file before its first Kafka TLS client. It treats the
//! file as its own when it does not exist yet or starts with the line scalo
//! marks its files with, and leaves an operator's file alone. An app that runs
//! librdkafka in a child process writes the same file with
//! [`write_openssl_floor`](super::write_openssl_floor). With `OPENSSL_CONF` unset the floor
//! is not set: the deployment sets the variable, or a binary calls
//! [`set_openssl_conf`] first thing in `main`.
//!
//! The floor fails closed: every Kafka TLS client is refused when scalo owns
//! the file but cannot write it, and so is a later client needing a higher
//! `MinProtocol` or other TLS 1.3 `Ciphersuites` than the file written.

use std::path::PathBuf;
use std::sync::OnceLock;

#[cfg(test)]
use super::types::tls_settings::FIRST_LINE;
use super::types::tls_settings::{config_text, is_ours, write_new, write_whole};
use crate::crypto::{CryptoProfile, OpenSslLists};
use crate::tls_config::TlsFailure;
use crate::transport::error::{TransportError, TransportResult};

/// What the first Kafka TLS client found.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Held {
    /// The file `OPENSSL_CONF` names holds this floor.
    Written(&'static str),
    /// `OPENSSL_CONF` names the operator's own file.
    Operator(PathBuf),
    /// `OPENSSL_CONF` is unset, so OpenSSL keeps its own floor.
    Unset,
    /// The file is scalo's but could not be written: its path and the OS error.
    Failed(String),
}

/// The profile and TLS 1.2 setting the process's Kafka clients run on, and
/// what the first of them found.
struct Floor {
    profile: CryptoProfile,
    tls12: bool,
    held: Held,
}

static FLOOR: OnceLock<Floor> = OnceLock::new();

/// OpenSSL's TLS 1.3 suites when no config sets them.
const OPENSSL_TLS13_DEFAULT: &str =
    "TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256";

/// What Kafka takes beyond the profile while the floor file is not written,
/// or `None` when the difference is only suite order.
fn unenforced(profile: CryptoProfile, tls12: bool) -> Option<String> {
    let mut gaps = Vec::new();
    if !tls12 {
        gaps.push("TLS 1.2, on the profile's TLS 1.2 suites".to_string());
    }
    let suites = profile.openssl_lists(tls12).tls13_ciphersuites;
    if suites.split(':').count() < OPENSSL_TLS13_DEFAULT.split(':').count() {
        gaps.push(format!(
            "OpenSSL's TLS 1.3 suites {OPENSSL_TLS13_DEFAULT}, where the profile allows {suites}"
        ));
    }
    (!gaps.is_empty()).then(|| gaps.join(", and "))
}

/// Set the floor for `profile` before the first Kafka TLS client, and admit
/// each client on it.
///
/// # Errors
///
/// `TransportError::Config` when scalo owns the file `OPENSSL_CONF` names but
/// could not write it, for every client in the process, or when this client
/// needs more of the floor than the file written: see [`needs_more`].
pub(super) fn apply(profile: CryptoProfile, tls12: bool) -> TransportResult<()> {
    FLOOR
        .get_or_init(|| {
            first(
                profile,
                tls12,
                std::env::var_os("OPENSSL_CONF").map(PathBuf::from),
            )
        })
        .admit(profile, tls12)
}

/// Set the floor for the process's first Kafka TLS client, with
/// `OPENSSL_CONF` naming `conf`.
fn first(profile: CryptoProfile, tls12: bool, conf: Option<PathBuf>) -> Floor {
    let held = match conf {
        None => Held::Unset,
        Some(path) if !is_ours(&path) => Held::Operator(path),
        Some(path) => {
            let min = profile.openssl_lists(tls12).min_protocol;
            match write_whole(&path, &config_text(profile, tls12)) {
                Ok(()) => Held::Written(min),
                Err(e) => Held::Failed(format!("{}: {e}", path.display())),
            }
        }
    };
    report(profile, tls12, &held);
    if tls12 && !matches!(held, Held::Failed(_)) {
        tracing::warn!(
            profile = profile.as_str(),
            "kafka: TLS 1.2 is allowed, and librdkafka does not report the version a \
             broker agrees, so Kafka's TLS 1.2 handshakes are not logged or counted in \
             tls_tls12_handshakes_total"
        );
    }
    Floor {
        profile,
        tls12,
        held,
    }
}

/// OpenSSL's `MinProtocol` values a profile sets, lowest first.
const MIN_PROTOCOLS: [&str; 2] = ["TLSv1.2", "TLSv1.3"];

/// Whether a client on `client` needs more than the floor file `written`
/// gives it: a higher `MinProtocol`, or other TLS 1.3 `Ciphersuites`. Groups
/// and signature algorithms don't count, because the cnsa2 profiles set
/// theirs on each client through `ssl.curves.list` and `ssl.sigalgs.list`.
fn needs_more(client: OpenSslLists, written: OpenSslLists) -> bool {
    let rank = |min: &str| MIN_PROTOCOLS.iter().position(|p| *p == min);
    rank(client.min_protocol) > rank(written.min_protocol)
        || client.tls13_ciphersuites != written.tls13_ciphersuites
}

impl Floor {
    /// Admit a Kafka TLS client on `profile`, warning when it keeps a floor
    /// other than its own.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the file could not be written, or the
    /// client needs more than the file written: see [`needs_more`].
    fn admit(&self, profile: CryptoProfile, tls12: bool) -> TransportResult<()> {
        if let Held::Failed(why) = &self.held {
            return Err(TransportError::Config(format!(
                "kafka: OPENSSL_CONF names a TLS floor file scalo could not write ({why}), so \
                 librdkafka's OpenSSL would run without profile {}'s floor: point OPENSSL_CONF \
                 at a writable path",
                self.profile
            )));
        }
        if (self.profile, self.tls12) == (profile, tls12) {
            return Ok(());
        }
        let (client, written) = (
            profile.openssl_lists(tls12),
            self.profile.openssl_lists(self.tls12),
        );
        if matches!(self.held, Held::Written(_)) && needs_more(client, written) {
            return Err(TransportError::Config(format!(
                "kafka: profile {profile} with allow_tls12={tls12} needs MinProtocol {} and TLS \
                 1.3 Ciphersuites {}, and OpenSSL keeps the floor file the process's first Kafka \
                 TLS client wrote, for profile {} with allow_tls12={}: MinProtocol {} and \
                 Ciphersuites {}. Run every Kafka TLS client in the process on one MinProtocol \
                 and one set of TLS 1.3 suites",
                client.min_protocol,
                client.tls13_ciphersuites,
                self.profile,
                self.tls12,
                written.min_protocol,
                written.tls13_ciphersuites,
            )));
        }
        tracing::warn!(
            profile = profile.as_str(),
            allow_tls12 = tls12,
            first_profile = self.profile.as_str(),
            first_allow_tls12 = self.tls12,
            "kafka: OpenSSL takes one TLS floor per process, so this client keeps the first \
             Kafka client's"
        );
        Ok(())
    }
}

/// Log what the first Kafka TLS client found, once.
fn report(profile: CryptoProfile, tls12: bool, held: &Held) {
    match held {
        Held::Written(min) => {
            tracing::info!(
                profile = profile.as_str(),
                min,
                "kafka: OpenSSL TLS floor set"
            );
        }
        Held::Operator(path) => tracing::info!(
            path = %path.display(),
            "kafka: OPENSSL_CONF names a file scalo did not write, so its TLS floor is the \
             operator's"
        ),
        Held::Unset => {
            if let Some(gaps) = unenforced(profile, tls12) {
                tracing::warn!(
                    profile = profile.as_str(),
                    "kafka: OPENSSL_CONF is unset, so librdkafka's OpenSSL also takes {gaps}. \
                     Set OPENSSL_CONF to a writable path in the deployment, or call \
                     scalo::transport::kafka::set_openssl_conf first thing in main"
                );
            }
        }
        // Every client gets this as its error, logged where the caller handles it.
        Held::Failed(_) => {}
    }
}

/// The version mismatch in librdkafka's error text `detail`, named on the
/// process's Kafka profile. `None` for any other failure, or before the first
/// TLS client.
pub(super) fn version_failure(detail: &str) -> Option<TlsFailure> {
    let floor = FLOOR.get()?;
    TlsFailure::from_openssl(detail, floor.profile, floor.tls12)
}

/// Point `OPENSSL_CONF` at a file scalo writes the Kafka TLS floor into, for
/// a binary whose deployment does not set it. Returns the path it names: a
/// new file in the temp directory under a name no other process can guess.
///
/// Call it first thing in `main`, before the async runtime or any other
/// thread starts: it changes the process environment. A variable already set
/// is kept and its path returned.
///
/// # Errors
///
/// More than one thread runs, or the thread count cannot be read (any OS but
/// Linux), or the file cannot be written.
pub fn set_openssl_conf() -> Result<PathBuf, String> {
    if let Some(path) = std::env::var_os("OPENSSL_CONF") {
        return Ok(PathBuf::from(path));
    }
    if !single_threaded() {
        return Err(
            "set_openssl_conf runs only while the process has one thread: call it first in \
             main, or set OPENSSL_CONF in the deployment"
                .to_string(),
        );
    }
    let path = new_conf_file()?;
    // SAFETY: the process has one thread, checked above, so nothing reads the
    // environment while it changes.
    #[allow(unsafe_code, reason = "a one-thread process, checked above")]
    unsafe {
        std::env::set_var("OPENSSL_CONF", &path);
    }
    Ok(path)
}

/// The new floor file [`set_openssl_conf`] points `OPENSSL_CONF` at, holding
/// the default profile's floor until the first Kafka TLS client rewrites it.
fn new_conf_file() -> Result<PathBuf, String> {
    write_new(&config_text(CryptoProfile::default(), false))
        .map_err(|e| format!("{}: {e}", std::env::temp_dir().display()))
}

/// Whether this process runs one thread.
fn single_threaded() -> bool {
    #[cfg(target_os = "linux")]
    {
        std::fs::read_dir("/proc/self/task").is_ok_and(|tasks| tasks.count() == 1)
    }
    #[cfg(not(target_os = "linux"))]
    {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// OpenSSL's name for a suite a profile offers.
    #[cfg(feature = "tls")]
    fn openssl_suite(suite: rustls::CipherSuite) -> &'static str {
        use rustls::CipherSuite as C;

        match suite {
            C::TLS13_AES_256_GCM_SHA384 => "TLS_AES_256_GCM_SHA384",
            C::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384 => "ECDHE-ECDSA-AES256-GCM-SHA384",
            C::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384 => "ECDHE-RSA-AES256-GCM-SHA384",
            other => panic!("no OpenSSL name for {other:?}"),
        }
    }

    /// OpenSSL's name for a group a profile offers.
    #[cfg(feature = "tls")]
    fn openssl_group(group: rustls::NamedGroup) -> &'static str {
        use rustls::NamedGroup as G;

        match group {
            G::X25519MLKEM768 => "X25519MLKEM768",
            G::secp256r1MLKEM768 => "SecP256r1MLKEM768",
            G::MLKEM1024 => "MLKEM1024",
            G::secp384r1 => "secp384r1",
            G::secp256r1 => "prime256v1",
            other if crate::tls::hybrid::is_secp384r1mlkem1024(other) => "SecP384r1MLKEM1024",
            other => panic!("no OpenSSL name for {other:?}"),
        }
    }

    /// The name rustls gives a group, and the RFC 10024 name for the hybrid it
    /// has no name for.
    #[cfg(feature = "tls")]
    fn rustls_group(group: rustls::NamedGroup) -> String {
        if crate::tls::hybrid::is_secp384r1mlkem1024(group) {
            "SecP384r1MLKEM1024".to_string()
        } else {
            format!("{group:?}")
        }
    }

    /// OpenSSL's TLS 1.3 name for a signature scheme a profile accepts.
    #[cfg(feature = "tls")]
    fn openssl_scheme(scheme: rustls::SignatureScheme) -> &'static str {
        use rustls::SignatureScheme as S;

        match scheme {
            S::ECDSA_NISTP384_SHA384 => "ecdsa_secp384r1_sha384",
            S::ECDSA_NISTP256_SHA256 => "ecdsa_secp256r1_sha256",
            S::ECDSA_NISTP521_SHA512 => "ecdsa_secp521r1_sha512",
            S::RSA_PSS_SHA512 => "rsa_pss_rsae_sha512",
            S::RSA_PSS_SHA384 => "rsa_pss_rsae_sha384",
            S::RSA_PSS_SHA256 => "rsa_pss_rsae_sha256",
            S::RSA_PKCS1_SHA512 => "rsa_pkcs1_sha512",
            S::RSA_PKCS1_SHA384 => "rsa_pkcs1_sha384",
            S::RSA_PKCS1_SHA256 => "rsa_pkcs1_sha256",
            S::ML_DSA_44 => "mldsa44",
            S::ML_DSA_65 => "mldsa65",
            S::ML_DSA_87 => "mldsa87",
            other => panic!("no OpenSSL name for {other:?}"),
        }
    }

    /// OpenSSL's name for a protocol version.
    #[cfg(feature = "tls")]
    fn openssl_version(version: rustls::ProtocolVersion) -> &'static str {
        match version {
            rustls::ProtocolVersion::TLSv1_3 => "TLSv1.3",
            rustls::ProtocolVersion::TLSv1_2 => "TLSv1.2",
            other => panic!("no OpenSSL name for {other:?}"),
        }
    }

    /// `profile` as the shared fixture writes it, in rustls's names and
    /// OpenSSL's, with the lists Kafka sets and the floor file for each
    /// allow_tls12 value, which must all agree.
    #[cfg(feature = "tls")]
    fn profile_case(profile: CryptoProfile) -> serde_json::Value {
        use serde_json::{Value, json};

        use crate::crypto::{KeyShare, TlsProfiles};
        use crate::tls::ProfileSettings;

        let settable = profile.has_tls12();
        let on = |tls12: bool| {
            let profiles = TlsProfiles::default().with_tls12(profile, tls12);
            ProfileSettings::new(profile, &profiles, KeyShare::Profile)
        };
        let (tls13, tls12): (Vec<_>, Vec<_>) = on(true)
            .cipher_suites()
            .into_iter()
            .partition(|s| s.tls13().is_some());
        let suites = |suites: &[rustls::SupportedCipherSuite]| -> (Vec<String>, String) {
            let rustls_names = suites.iter().map(|s| format!("{:?}", s.suite())).collect();
            let openssl: Vec<&str> = suites.iter().map(|s| openssl_suite(s.suite())).collect();
            (rustls_names, openssl.join(":"))
        };
        let ((rustls13, openssl13), (rustls12, openssl12)) = (suites(&tls13), suites(&tls12));
        let groups: Vec<rustls::NamedGroup> =
            on(false).kx_groups().iter().map(|g| g.name()).collect();
        let openssl_groups: Vec<&str> = groups.iter().copied().map(openssl_group).collect();
        let schemes: Vec<rustls::SignatureScheme> = on(false)
            .signatures()
            .mapping
            .iter()
            .map(|(s, _)| *s)
            .collect();
        let openssl_schemes: Vec<&str> = schemes.iter().copied().map(openssl_scheme).collect();

        let lists = profile.openssl_lists(true);
        assert_eq!(
            openssl13, lists.tls13_ciphersuites,
            "{profile}: TLS 1.3 suites"
        );
        assert_eq!(openssl12, lists.tls12_ciphers, "{profile}: TLS 1.2 suites");
        assert_eq!(openssl_groups.join(":"), lists.groups, "{profile}: groups");
        assert_eq!(
            openssl_schemes.join(":"),
            lists.sigalgs,
            "{profile}: sigalgs"
        );

        let settings: Vec<Value> = [false, true]
            .into_iter()
            .filter(|tls12| !tls12 || settable)
            .map(|tls12| {
                let versions: Vec<&str> = on(tls12)
                    .versions()
                    .iter()
                    .map(|v| openssl_version(v.version))
                    .collect();
                let lists = profile.openssl_lists(tls12);
                let kafka = super::super::librdkafka_tls_settings(profile, tls12);
                let applied = |key: &str| {
                    kafka
                        .iter()
                        .find(|(k, _)| *k == key)
                        .map(|(_, value)| value.to_string())
                };
                assert_eq!(
                    kafka.len(),
                    1 + 2 * usize::from(lists.apply_groups_and_sigalgs),
                    "{profile}: only the three lists are set"
                );
                json!({
                    "allow_tls12": tls12,
                    "versions": versions,
                    "openssl_lists": {
                        "apply_groups_and_sigalgs": lists.apply_groups_and_sigalgs,
                        "min_protocol": lists.min_protocol,
                        "tls13_ciphersuites": lists.tls13_ciphersuites,
                        "tls12_ciphers": lists.tls12_ciphers,
                        "groups": lists.groups,
                        "sigalgs": lists.sigalgs,
                    },
                    "kafka": {
                        "ssl.cipher.suites": applied("ssl.cipher.suites"),
                        "ssl.curves.list": applied("ssl.curves.list"),
                        "ssl.sigalgs.list": applied("ssl.sigalgs.list"),
                    },
                    "config_text": config_text(profile, tls12),
                })
            })
            .collect();
        let rustls_groups: Vec<String> = groups.into_iter().map(rustls_group).collect();
        let rustls_schemes: Vec<String> = schemes.iter().map(|s| format!("{s:?}")).collect();
        json!({
            "name": profile.as_str(),
            "is_default": profile == CryptoProfile::default(),
            "allow_tls12_default": TlsProfiles::default().options(profile).allow_tls12,
            "allow_tls12_settable": settable,
            "fails_closed": !settable,
            "rustls": {
                "tls13_suites": rustls13,
                "tls12_suites": rustls12,
                "groups": rustls_groups,
                "signatures": rustls_schemes,
            },
            "settings": settings,
            "wider": profile.wider().map(CryptoProfile::as_str),
        })
    }

    /// Each profile in rustls's and OpenSSL's names, its Kafka lists, floor
    /// file and fallback, and the rules for profile names, built from the code
    /// here and in `scalo::tls`, match the shared fixture scalo-py asserts.
    #[cfg(feature = "tls")]
    #[test]
    fn the_profiles_match_the_shared_fixture() {
        use serde_json::{Value, json};

        use crate::crypto::{ProfileNameError, TlsProfiles};

        let cases: Vec<Value> = CryptoProfile::ALL.into_iter().map(profile_case).collect();
        let refused: Vec<&str> = CryptoProfile::ALL
            .into_iter()
            .filter(|p| !p.has_tls12())
            .map(CryptoProfile::as_str)
            .collect();
        let retired: serde_json::Map<String, Value> = crate::crypto::retired_names()
            .map(|(name, profile)| (name.to_string(), json!(profile.as_str())))
            .collect();
        let rules = json!({
            "default": CryptoProfile::default().as_str(),
            "retired": retired,
            "unknown_name_error": ProfileNameError::Unknown("<name>".to_string()).to_string(),
            "fips_error": ProfileNameError::NoFipsBuild.to_string(),
            "allow_tls12_key": "tls.profiles.<name>.allow_tls12",
            "allow_tls12_default": TlsProfiles::default()
                .options(CryptoProfile::default())
                .allow_tls12,
            "allow_tls12_refused": refused,
        });

        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        assert_eq!(fixture["rules"], rules);
        assert_eq!(fixture["cases"], Value::Array(cases));
        for (name, profile) in crate::crypto::retired_names() {
            assert_eq!(name.parse::<CryptoProfile>(), Ok(profile), "{name}");
        }
        assert_eq!(
            "nope".parse::<CryptoProfile>(),
            Err(ProfileNameError::Unknown("nope".to_string()))
        );
        assert_eq!(
            "fips".parse::<CryptoProfile>(),
            Err(ProfileNameError::NoFipsBuild)
        );
    }

    /// The file sets the floor and the TLS 1.3 suites through OpenSSL's system
    /// default section, where `ssl.cipher.suites` leaves TLS 1.3 on OpenSSL's
    /// defaults, and the groups and signature algorithms for the cnsa2 profiles.
    #[test]
    fn the_floor_file_sets_the_floor_suites_groups_and_sigalgs() {
        for (profile, tls12, min, lists) in [
            (CryptoProfile::Standard, false, "TLSv1.3", ""),
            (CryptoProfile::Standard, true, "TLSv1.2", ""),
            (
                CryptoProfile::Cnsa2,
                false,
                "TLSv1.3",
                "Groups = MLKEM1024:SecP384r1MLKEM1024:secp384r1\n\
                 SignatureAlgorithms = ecdsa_secp384r1_sha384:mldsa87\n",
            ),
            (
                CryptoProfile::Cnsa2Strict,
                false,
                "TLSv1.3",
                "Groups = MLKEM1024\nSignatureAlgorithms = mldsa87\n",
            ),
        ] {
            let text = config_text(profile, tls12);
            let tail = format!(
                "[scalo_tls]\nMinProtocol = {min}\nCiphersuites = TLS_AES_256_GCM_SHA384\n{lists}"
            );
            assert!(text.starts_with(FIRST_LINE), "{profile}");
            assert!(text.contains("system_default = scalo_tls"), "{profile}");
            assert!(text.ends_with(&tail), "{profile}: {text}");
        }
    }

    /// With no floor file, the warning names what Kafka takes beyond the
    /// profile: TLS 1.2 unless it is allowed, and OpenSSL's three TLS 1.3
    /// suites where every profile allows one.
    #[test]
    fn an_unwritten_floor_names_what_kafka_takes_beyond_the_profile() {
        let tls12 = "TLS 1.2, on the profile's TLS 1.2 suites";
        let suites = "OpenSSL's TLS 1.3 suites TLS_AES_256_GCM_SHA384:\
                      TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256, where the profile \
                      allows TLS_AES_256_GCM_SHA384";
        let both = format!("{tls12}, and {suites}");
        for (profile, allow_tls12, expected) in [
            (CryptoProfile::Standard, false, both.as_str()),
            (CryptoProfile::Standard, true, suites),
            (CryptoProfile::Cnsa2, false, both.as_str()),
            (CryptoProfile::Cnsa2Strict, false, both.as_str()),
        ] {
            assert_eq!(
                unenforced(profile, allow_tls12).as_deref(),
                Some(expected),
                "{profile} allow_tls12={allow_tls12}"
            );
        }
    }

    /// Only a missing file or one scalo wrote is taken as scalo's.
    #[test]
    fn the_floor_file_is_scalos_or_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.cnf");
        let ours = dir.path().join("ours.cnf");
        let theirs = dir.path().join("theirs.cnf");
        std::fs::write(&ours, config_text(CryptoProfile::Standard, true)).unwrap();
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        assert!(is_ours(&missing));
        assert!(is_ours(&ours));
        assert!(!is_ours(&theirs));
        write_whole(&ours, &config_text(CryptoProfile::Cnsa2Strict, false)).unwrap();
        assert!(
            std::fs::read_to_string(&ours)
                .unwrap()
                .ends_with("Groups = MLKEM1024\nSignatureAlgorithms = mldsa87\n")
        );
    }

    /// The file `set_openssl_conf` makes never goes through a link planted at
    /// the name it once used or that name's staged file. The first client
    /// then rewrites it in place, and an operator's file is left alone.
    #[cfg(unix)]
    #[test]
    fn set_openssl_conf_never_writes_through_a_planted_link() {
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim");
        let operator = dir.path().join("operator.cnf");
        std::fs::write(&operator, "openssl_conf = site\n").unwrap();
        let old = std::env::temp_dir().join(format!("scalo-openssl-{}.cnf", std::process::id()));
        // (case, the planted link)
        let cases = [
            ("a link at the old name", old.clone()),
            (
                "a link at the old staged name",
                old.with_extension("staged"),
            ),
        ];
        for (case, planted) in cases {
            std::fs::write(&victim, "victim\n").unwrap();
            std::os::unix::fs::symlink(&victim, &planted).unwrap();

            let path = new_conf_file().unwrap();
            assert_ne!(path, planted, "{case}");
            assert!(
                std::fs::symlink_metadata(&path).unwrap().is_file(),
                "{case}"
            );
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config_text(CryptoProfile::default(), false),
                "{case}"
            );

            let floor = first(CryptoProfile::Standard, true, Some(path.clone()));
            assert!(matches!(floor.held, Held::Written(_)), "{case}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config_text(CryptoProfile::Standard, true),
                "{case}"
            );
            assert!(
                floor.admit(CryptoProfile::Standard, false).is_err(),
                "{case}"
            );

            let left = first(CryptoProfile::Standard, false, Some(operator.clone()));
            assert!(matches!(left.held, Held::Operator(_)), "{case}");
            assert_eq!(
                std::fs::read_to_string(&victim).unwrap(),
                "victim\n",
                "{case}"
            );
            assert_eq!(
                std::fs::read_to_string(&operator).unwrap(),
                "openssl_conf = site\n",
                "{case}"
            );
            std::fs::remove_file(&planted).unwrap();
            std::fs::remove_file(&path).unwrap();
        }
    }

    /// Each floor a Kafka client can ask, in config's names.
    const FLOORS: [(CryptoProfile, bool); 4] = [
        (CryptoProfile::Standard, true),
        (CryptoProfile::Standard, false),
        (CryptoProfile::Cnsa2, false),
        (CryptoProfile::Cnsa2Strict, false),
    ];

    /// A file scalo owns but can't write refuses every Kafka TLS client,
    /// naming the path and the OS error, whatever floor each asks.
    #[test]
    fn an_unwritable_floor_file_refuses_every_client() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("no-such-dir").join("floor.cnf");
        assert!(is_ours(&path), "a missing file is scalo's to write");
        for (first_profile, first_tls12) in FLOORS {
            let floor = first(first_profile, first_tls12, Some(path.clone()));
            assert!(
                matches!(&floor.held, Held::Failed(why) if why.starts_with(&*path.to_string_lossy())),
                "{first_profile}: {:?}",
                floor.held
            );
            for (profile, tls12) in FLOORS {
                let refusal =
                    super::super::client_gate::config_refusal(floor.admit(profile, tls12))
                        .unwrap_or_else(|| {
                            panic!("{first_profile} then {profile} allow_tls12={tls12} admitted")
                        });
                assert!(
                    refusal.contains(&*path.to_string_lossy())
                        && refusal.contains("os error")
                        && refusal.contains(&format!("profile {first_profile}'s floor")),
                    "{refusal}"
                );
            }
        }
    }

    /// Only a higher `MinProtocol` or other TLS 1.3 suites need more than the
    /// written file: groups and signature algorithms don't count.
    #[test]
    fn a_client_needs_more_only_for_a_higher_min_protocol_or_other_suites() {
        let standard = |tls12| CryptoProfile::Standard.openssl_lists(tls12);
        let strict = CryptoProfile::Cnsa2Strict.openssl_lists(false);
        let chacha = OpenSslLists {
            tls13_ciphersuites: "TLS_CHACHA20_POLY1305_SHA256",
            ..standard(false)
        };
        // (case, client, written, needs more)
        let cases = [
            ("equal", standard(false), standard(false), false),
            ("TLS 1.3 over 1.2", standard(false), standard(true), true),
            ("TLS 1.2 under 1.3", standard(true), standard(false), false),
            ("other groups and sigalgs", strict, standard(false), false),
            ("other TLS 1.3 suites", chacha, standard(false), true),
            ("other suites, lower floor", chacha, strict, true),
        ];
        for (case, client, written, more) in cases {
            assert_eq!(needs_more(client, written), more, "{case}");
        }
    }

    /// Once scalo has written the floor, a later client needing a higher
    /// `MinProtocol` is refused, naming both, and any other keeps the floor:
    /// cnsa2's groups and signature algorithms go on each client. With the
    /// floor left to OpenSSL or the operator, none is refused.
    #[test]
    fn a_higher_later_floor_is_refused_once_written() {
        use CryptoProfile::{Cnsa2, Cnsa2Strict, Standard};

        let dir = tempfile::tempdir().unwrap();
        let theirs = dir.path().join("theirs.cnf");
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        // (first, later, refused once written)
        let cases = [
            ((Standard, true), (Standard, true), false),
            ((Standard, true), (Standard, false), true),
            ((Standard, false), (Standard, true), false),
            ((Standard, true), (Cnsa2, false), true),
            ((Standard, true), (Cnsa2Strict, false), true),
            ((Standard, false), (Cnsa2, false), false),
            ((Standard, false), (Cnsa2Strict, false), false),
            ((Cnsa2, false), (Cnsa2Strict, false), false),
            ((Cnsa2, false), (Cnsa2, false), false),
            ((Cnsa2, false), (Standard, false), false),
            ((Cnsa2Strict, false), (Cnsa2, false), false),
            ((Cnsa2Strict, false), (Standard, true), false),
        ];
        for (n, ((first_profile, first_tls12), (profile, tls12), refused)) in
            cases.into_iter().enumerate()
        {
            let case = format!(
                "{first_profile} allow_tls12={first_tls12} then {profile} allow_tls12={tls12}"
            );
            let ours = dir.path().join(format!("floor-{n}.cnf"));
            let written = first(first_profile, first_tls12, Some(ours));
            assert!(matches!(written.held, Held::Written(_)), "{case}");
            let refusal = super::super::client_gate::config_refusal(written.admit(profile, tls12));
            assert_eq!(refusal.is_some(), refused, "{case}: {refusal:?}");
            if let Some(refusal) = refusal {
                assert!(
                    refusal.contains(&format!("profile {profile} with allow_tls12={tls12}"))
                        && refusal.contains(&format!(
                            "profile {first_profile} with allow_tls12={first_tls12}"
                        ))
                        && refusal.contains("needs MinProtocol TLSv1.3")
                        && refusal.contains(": MinProtocol TLSv1.2"),
                    "{case}: {refusal}"
                );
            }
            for (held, conf) in [("unset", None), ("the operator's", Some(theirs.clone()))] {
                let left = first(first_profile, first_tls12, conf);
                assert!(
                    left.admit(profile, tls12).is_ok(),
                    "{case}, with OPENSSL_CONF {held}"
                );
            }
        }
    }

    /// librdkafka's text for a peer with no version the floor allows maps to
    /// the version mismatch, and other failures to nothing.
    #[test]
    fn openssl_version_text_maps_to_the_mismatch() {
        let standard = |detail| TlsFailure::from_openssl(detail, CryptoProfile::Standard, false);
        let refused = standard(
            "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A00042E:SSL \
             routines::tlsv1 alert protocol version",
        );
        assert_eq!(
            refused.map(|f| f.to_string()).as_deref(),
            Some("peer supports only TLS 1.2: enable allow_tls12 on profile standard")
        );
        assert!(standard("SSL handshake failed: certificate verify failed").is_none());
    }
}
