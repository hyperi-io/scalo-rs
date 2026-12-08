// Project:   scalo
// File:      src/transport/kafka/openssl_floor.rs
// Purpose:   The TLS version floor for librdkafka's OpenSSL, set through OPENSSL_CONF
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! librdkafka has no property for a TLS version or for TLS 1.3 suites, so the
//! profile's floor and TLS 1.3 suites reach its OpenSSL through the config
//! file `OPENSSL_CONF` names, with the profile's groups and signature
//! algorithms beside them. OpenSSL reads the file when it creates its first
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
//! the file but cannot write it.

use std::path::PathBuf;
use std::sync::OnceLock;

#[cfg(test)]
use super::types::tls_settings::FIRST_LINE;
use super::types::tls_settings::{config_text, is_ours, write_new, write_whole};
use crate::crypto::CryptoProfile;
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

/// The profile the process's Kafka clients run on, and what the first of
/// them found.
struct Floor {
    profile: CryptoProfile,
    held: Held,
}

static FLOOR: OnceLock<Floor> = OnceLock::new();

/// OpenSSL's TLS 1.3 suites when no config sets them.
const OPENSSL_TLS13_DEFAULT: &str =
    "TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256";

/// What Kafka takes beyond `profile` while the floor file is not written.
fn unenforced(profile: CryptoProfile) -> String {
    let lists = profile.openssl_lists();
    format!(
        "TLS 1.2, on the TLS 1.2 suites librdkafka's cipher list allows, and OpenSSL's TLS 1.3 \
         suites {OPENSSL_TLS13_DEFAULT}, where the profile allows {}",
        lists.tls13_ciphersuites
    )
}

/// Set the floor for `profile` before the first Kafka TLS client, and admit
/// each client on it.
///
/// # Errors
///
/// `TransportError::Config` when scalo owns the file `OPENSSL_CONF` names but
/// could not write it, for every client in the process.
pub(super) fn apply(profile: CryptoProfile) -> TransportResult<()> {
    FLOOR
        .get_or_init(|| first(profile, std::env::var_os("OPENSSL_CONF").map(PathBuf::from)))
        .admit(profile)
}

/// Set the floor for the process's first Kafka TLS client, with
/// `OPENSSL_CONF` naming `conf`.
fn first(profile: CryptoProfile, conf: Option<PathBuf>) -> Floor {
    let held = match conf {
        None => Held::Unset,
        Some(path) if !is_ours(&path) => Held::Operator(path),
        Some(path) => {
            let min = profile.openssl_lists().min_protocol;
            match write_whole(&path, &config_text(profile)) {
                Ok(()) => Held::Written(min),
                Err(e) => Held::Failed(format!("{}: {e}", path.display())),
            }
        }
    };
    report(profile, &held);
    Floor { profile, held }
}

impl Floor {
    /// Admit a Kafka TLS client on `profile`, warning when it keeps another
    /// profile's floor.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the file could not be written.
    fn admit(&self, profile: CryptoProfile) -> TransportResult<()> {
        if let Held::Failed(why) = &self.held {
            return Err(TransportError::Config(format!(
                "kafka: OPENSSL_CONF names a TLS floor file scalo could not write ({why}), so \
                 librdkafka's OpenSSL would run without profile {}'s floor: point OPENSSL_CONF \
                 at a writable path",
                self.profile
            )));
        }
        if profile != self.profile {
            tracing::warn!(
                profile = profile.as_str(),
                first_profile = self.profile.as_str(),
                "kafka: OpenSSL takes one TLS floor per process, so this client keeps the first \
                 Kafka client's groups and signature algorithms in the floor file, beside its own \
                 on the client"
            );
        }
        Ok(())
    }
}

/// Log what the first Kafka TLS client found, once.
fn report(profile: CryptoProfile, held: &Held) {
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
        Held::Unset => tracing::warn!(
            profile = profile.as_str(),
            "kafka: OPENSSL_CONF is unset, so librdkafka's OpenSSL also takes {}. Set \
             OPENSSL_CONF to a writable path in the deployment, or call \
             scalo::transport::kafka::set_openssl_conf first thing in main",
            unenforced(profile)
        ),
        // Every client gets this as its error, logged where the caller handles it.
        Held::Failed(_) => {}
    }
}

/// The version mismatch in librdkafka's error text `detail`, named on the
/// process's Kafka profile. `None` for any other failure, or before the first
/// TLS client.
pub(super) fn version_failure(detail: &str) -> Option<TlsFailure> {
    let floor = FLOOR.get()?;
    TlsFailure::from_openssl(detail, floor.profile)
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
    write_new(&config_text(CryptoProfile::default()))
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

    /// `profile` as the shared fixture writes it: its lists by IANA name, its
    /// OpenSSL lists, the lists Kafka sets and the floor file, which must all
    /// agree.
    #[cfg(feature = "tls")]
    fn profile_case(profile: CryptoProfile) -> serde_json::Value {
        use serde_json::json;

        use crate::crypto::iana::{Registry, name};
        use crate::crypto::{ExceptionAxis, KeyShare};
        use crate::tls::ProfileSettings;

        let settings = ProfileSettings::new(profile, KeyShare::Profile);
        let iana = |registry, code: u16| name(registry, code).unwrap().to_string();
        let lists = |axis: ExceptionAxis| -> Vec<String> {
            match axis {
                ExceptionAxis::Versions => settings
                    .versions()
                    .iter()
                    .map(|v| format!("{:?}", v.version))
                    .collect(),
                ExceptionAxis::Ciphers => settings
                    .cipher_suites()
                    .iter()
                    .map(|s| iana(Registry::Ciphers, s.suite().into()))
                    .collect(),
                ExceptionAxis::Groups => settings
                    .kx_groups()
                    .iter()
                    .map(|g| iana(Registry::Groups, g.name().into()))
                    .collect(),
                ExceptionAxis::Signatures => settings
                    .signatures()
                    .mapping
                    .iter()
                    .map(|(s, _)| iana(Registry::Signatures, (*s).into()))
                    .collect(),
            }
        };
        let [versions, ciphers, groups, signatures] = ExceptionAxis::ALL.map(lists);
        let openssl = profile.openssl_lists();
        // OpenSSL 3.5 names the profile's groups, signatures and TLS 1.3
        // suites by their IANA names.
        assert_eq!(versions, ["TLSv1_3"], "{profile}: versions");
        assert_eq!(openssl.min_protocol, "TLSv1.3", "{profile}: MinProtocol");
        assert_eq!(
            ciphers.join(":"),
            openssl.tls13_ciphersuites,
            "{profile}: suites"
        );
        assert_eq!(openssl.tls12_ciphers, "", "{profile}: no TLS 1.2");
        assert_eq!(groups.join(":"), openssl.groups, "{profile}: groups");
        assert_eq!(signatures.join(":"), openssl.sigalgs, "{profile}: sigalgs");
        let kafka = super::super::librdkafka_tls_settings(profile);
        let applied = |key: &str| {
            kafka
                .iter()
                .find(|(k, _)| *k == key)
                .map(|(_, value)| value.to_string())
        };
        assert_eq!(kafka.len(), 3, "{profile}: only the three lists are set");
        json!({
            "name": profile.as_str(),
            "is_default": profile == CryptoProfile::default(),
            "takes_exceptions": profile.takes_exceptions(),
            "lists": {
                "versions": versions,
                "ciphers": ciphers,
                "groups": groups,
                "signatures": signatures,
            },
            "openssl_lists": {
                "min_protocol": openssl.min_protocol,
                "tls13_ciphersuites": openssl.tls13_ciphersuites,
                "tls12_ciphers": openssl.tls12_ciphers,
                "groups": openssl.groups,
                "sigalgs": openssl.sigalgs,
            },
            "kafka": {
                "ssl.cipher.suites": applied("ssl.cipher.suites"),
                "ssl.curves.list": applied("ssl.curves.list"),
                "ssl.sigalgs.list": applied("ssl.sigalgs.list"),
            },
            "config_text": config_text(profile),
        })
    }

    /// Each profile's lists, OpenSSL lists, Kafka lists and floor file, the
    /// rules for profile names and the exception's shape, built from the code
    /// here and in `scalo::tls`, match the shared fixture scalo-py asserts.
    #[cfg(feature = "tls")]
    #[test]
    fn the_profiles_match_the_shared_fixture() {
        use serde_json::{Value, json};

        use crate::crypto::{ExceptionAxis, ProfileNameError, RETIRED};

        let cases: Vec<Value> = CryptoProfile::ALL.into_iter().map(profile_case).collect();
        let rules = json!({
            "default": CryptoProfile::default().as_str(),
            "profiles": CryptoProfile::ALL.map(CryptoProfile::as_str),
            "retired": RETIRED,
            "retired_error": ProfileNameError::Retired("<name>".to_string()).to_string(),
            "unknown_name_error": ProfileNameError::Unknown("<name>".to_string()).to_string(),
            "fips_error": ProfileNameError::NoFipsBuild.to_string(),
            "allow_tls12_key": "tls.profiles.<name>.allow_tls12",
            "allow_tls12_refused": true,
        });

        let fixture: Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        let generated = json!({ "rules": rules, "cases": cases });
        assert!(
            fixture["rules"] == generated["rules"] && fixture["cases"] == generated["cases"],
            "the fixture's rules and cases differ from the code's:\n{}",
            serde_json::to_string_pretty(&generated).unwrap()
        );
        let exception = &fixture["exception"];
        assert_eq!(
            exception["axes"],
            json!(ExceptionAxis::ALL.map(ExceptionAxis::as_str))
        );
        assert_eq!(exception["name_max"], 63);
        assert_eq!(exception["name_chars"], "A-Za-z0-9._-");
        assert_eq!(
            exception["name_reserved_any_case"],
            json!([crate::crypto::NO_EXCEPTION])
        );
    }

    /// The file sets the floor, the TLS 1.3 suites, the groups and the
    /// signature algorithms through OpenSSL's system default section, where
    /// `ssl.cipher.suites` leaves TLS 1.3 on OpenSSL's defaults.
    #[test]
    fn the_floor_file_sets_the_floor_suites_groups_and_sigalgs() {
        for (profile, lists) in [
            (
                CryptoProfile::Cnsa2,
                "Groups = MLKEM1024:SecP384r1MLKEM1024:secp384r1\n\
                 SignatureAlgorithms = ecdsa_secp384r1_sha384:mldsa87\n",
            ),
            (
                CryptoProfile::Cnsa2Strict,
                "Groups = MLKEM1024\nSignatureAlgorithms = mldsa87\n",
            ),
        ] {
            let text = config_text(profile);
            let tail = format!(
                "[scalo_tls]\nMinProtocol = TLSv1.3\nCiphersuites = TLS_AES_256_GCM_SHA384\n{lists}"
            );
            assert!(text.starts_with(FIRST_LINE), "{profile}");
            assert!(text.contains("system_default = scalo_tls"), "{profile}");
            assert!(text.ends_with(&tail), "{profile}: {text}");
        }
    }

    /// With no floor file, the warning names what Kafka takes beyond the
    /// profile: TLS 1.2 and OpenSSL's three TLS 1.3 suites.
    #[test]
    fn an_unwritten_floor_names_what_kafka_takes_beyond_the_profile() {
        for profile in CryptoProfile::ALL {
            assert_eq!(
                unenforced(profile),
                "TLS 1.2, on the TLS 1.2 suites librdkafka's cipher list allows, and OpenSSL's \
                 TLS 1.3 suites TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:\
                 TLS_AES_128_GCM_SHA256, where the profile allows TLS_AES_256_GCM_SHA384",
                "{profile}"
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
        std::fs::write(&ours, config_text(CryptoProfile::Cnsa2)).unwrap();
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        assert!(is_ours(&missing));
        assert!(is_ours(&ours));
        assert!(!is_ours(&theirs));
        write_whole(&ours, &config_text(CryptoProfile::Cnsa2Strict)).unwrap();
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
                config_text(CryptoProfile::default()),
                "{case}"
            );

            let floor = first(CryptoProfile::Cnsa2Strict, Some(path.clone()));
            assert!(matches!(floor.held, Held::Written(_)), "{case}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config_text(CryptoProfile::Cnsa2Strict),
                "{case}"
            );
            assert!(floor.admit(CryptoProfile::Cnsa2).is_ok(), "{case}");

            let left = first(CryptoProfile::Cnsa2, Some(operator.clone()));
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

    /// A file scalo owns but can't write refuses every Kafka TLS client,
    /// naming the path and the OS error, whatever profile each asks.
    #[test]
    fn an_unwritable_floor_file_refuses_every_client() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("no-such-dir").join("floor.cnf");
        assert!(is_ours(&path), "a missing file is scalo's to write");
        for first_profile in CryptoProfile::ALL {
            let floor = first(first_profile, Some(path.clone()));
            assert!(
                matches!(&floor.held, Held::Failed(why) if why.starts_with(&*path.to_string_lossy())),
                "{first_profile}: {:?}",
                floor.held
            );
            for profile in CryptoProfile::ALL {
                let refusal = super::super::client_gate::config_refusal(floor.admit(profile))
                    .unwrap_or_else(|| panic!("{first_profile} then {profile} admitted"));
                assert!(
                    refusal.contains(&*path.to_string_lossy())
                        && refusal.contains("os error")
                        && refusal.contains(&format!("profile {first_profile}'s floor")),
                    "{refusal}"
                );
            }
        }
    }

    /// librdkafka's text for a peer with no version the floor allows maps to
    /// the version mismatch, and other failures to nothing.
    #[test]
    fn openssl_version_text_maps_to_the_mismatch() {
        let cnsa2 = |detail| TlsFailure::from_openssl(detail, CryptoProfile::Cnsa2);
        let refused = cnsa2(
            "ssl://127.0.0.1:9093/bootstrap: SSL handshake failed: error:0A00042E:SSL \
             routines::tlsv1 alert protocol version",
        );
        assert_eq!(
            refused.map(|f| f.to_string()).as_deref(),
            Some(
                "the broker has no TLS 1.3, which profile cnsa2 needs, and a Kafka connection \
                 takes no TLS exception yet"
            )
        );
        assert!(cnsa2("SSL handshake failed: certificate verify failed").is_none());
    }
}
