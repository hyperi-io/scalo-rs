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
//! [`write_openssl_floor`](super::write_openssl_floor).
//!
//! The floor fails closed. A client is refused when scalo owns the file but
//! can't read or write it, when `OPENSSL_CONF` is unset and its exception
//! doesn't enable TLS 1.2, and when its exception enables TLS 1.2 under a
//! floor scalo wrote. The deployment sets the variable, or a binary calls
//! [`set_openssl_conf`] first thing in `main`.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex, OnceLock, PoisonError};

#[cfg(test)]
use super::types::tls_settings::FIRST_LINE;
use super::types::tls_settings::{
    KafkaLists, TLS_LIST_KEYS, config_text, is_ours, write_new, write_whole,
};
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
    /// The file can't be read, or is scalo's and can't be written: its path
    /// and the OS error.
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

/// What a TLS 1.2 client takes beyond `profile` while no floor file holds
/// it: OpenSSL's default TLS 1.3 suites.
fn unenforced(profile: CryptoProfile) -> String {
    let lists = profile.openssl_lists();
    format!(
        "OpenSSL's TLS 1.3 suites {OPENSSL_TLS13_DEFAULT}, where the profile allows {}",
        lists.tls13_ciphersuites
    )
}

/// Set the floor for `profile` before the first Kafka TLS client, and admit
/// each client on it. `tls12` names the client's exception when it enables
/// TLS 1.2.
///
/// # Errors
///
/// `TransportError::Config` when the file `OPENSSL_CONF` names can't be read,
/// or is scalo's and can't be written, for every client in the process. Also
/// for a client with no TLS 1.2 exception while `OPENSSL_CONF` is unset, and
/// one with a TLS 1.2 exception under a floor scalo wrote.
pub(super) fn apply(profile: CryptoProfile, tls12: Option<&str>) -> TransportResult<()> {
    FLOOR
        .get_or_init(|| first(profile, std::env::var_os("OPENSSL_CONF").map(PathBuf::from)))
        .admit(profile, tls12)
}

/// Set the floor for the process's first Kafka TLS client, with
/// `OPENSSL_CONF` naming `conf`.
fn first(profile: CryptoProfile, conf: Option<PathBuf>) -> Floor {
    let held = match conf {
        None => Held::Unset,
        Some(path) => match is_ours(&path) {
            Err(e) => Held::Failed(format!("{}: {e}", path.display())),
            Ok(false) => Held::Operator(path),
            Ok(true) => {
                let min = profile.openssl_lists().min_protocol;
                match write_whole(&path, &config_text(profile)) {
                    Ok(()) => Held::Written(min),
                    Err(e) => Held::Failed(format!("{}: {e}", path.display())),
                }
            }
        },
    };
    report(profile, &held);
    Floor { profile, held }
}

impl Floor {
    /// Admit a Kafka TLS client on `profile`, whose exception `tls12` enables
    /// TLS 1.2, warning when it keeps another profile's floor.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the file could not be read or written,
    /// when nothing sets a floor and the client has no TLS 1.2 exception, and
    /// when the client has one under a floor scalo wrote.
    fn admit(&self, profile: CryptoProfile, tls12: Option<&str>) -> TransportResult<()> {
        static UNSET_WARNED: AtomicBool = AtomicBool::new(false);
        match (&self.held, tls12) {
            (Held::Failed(why), _) => {
                return Err(TransportError::Config(format!(
                    "kafka: OPENSSL_CONF names a TLS floor file scalo could not read or write \
                     ({why}), so librdkafka's OpenSSL would run without profile {}'s floor: \
                     point OPENSSL_CONF at a writable path",
                    self.profile
                )));
            }
            (Held::Unset, None) => {
                return Err(TransportError::Config(format!(
                    "kafka: OPENSSL_CONF is unset, so nothing holds librdkafka's OpenSSL to \
                     profile {profile}'s TLS 1.3 floor: set OPENSSL_CONF to a writable path in \
                     the deployment, or call scalo::transport::kafka::set_openssl_conf first \
                     thing in main. A broker with no TLS 1.3 takes tls.exception \
                     `versions: tls12`"
                )));
            }
            (Held::Unset, Some(exception)) => {
                if !UNSET_WARNED.swap(true, Ordering::Relaxed) {
                    tracing::warn!(
                        profile = profile.as_str(),
                        exception,
                        "kafka: OPENSSL_CONF is unset and a TLS exception enables TLS 1.2, so \
                         librdkafka's OpenSSL also takes {}",
                        unenforced(profile)
                    );
                }
            }
            (Held::Written(_), Some(exception)) => {
                return Err(TransportError::Config(format!(
                    "kafka: tls.exception `{exception}` enables TLS 1.2, but the floor file scalo \
                     wrote at OPENSSL_CONF holds every Kafka client in the process to TLS 1.3: \
                     turn the floor off by leaving OPENSSL_CONF unset (`openssl_conf: \"\"` in \
                     the deployment contract), or point it at an OpenSSL config of your own, \
                     which scalo leaves alone"
                )));
            }
            (Held::Operator(path), Some(exception)) => tracing::info!(
                path = %path.display(),
                exception,
                "kafka: a TLS exception enables TLS 1.2, which the operator's OpenSSL config \
                 at OPENSSL_CONF allows or refuses"
            ),
            (Held::Written(_) | Held::Operator(_), None) => {}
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
        // Each client gets its admission or refusal, logged where the caller handles it.
        Held::Unset | Held::Failed(_) => {}
    }
}

/// Check librdkafka's OpenSSL takes `lists`, which exception `exception`
/// widened, on a client that is built and dropped without connecting. Each
/// distinct set is checked once a process, after the floor is in place.
///
/// # Errors
///
/// `TransportError::Config` naming the exception and the list OpenSSL
/// refused.
pub(super) fn check_lists(lists: &KafkaLists, exception: &str) -> TransportResult<()> {
    static CHECKED: LazyLock<Mutex<HashMap<KafkaLists, Result<(), String>>>> =
        LazyLock::new(Mutex::default);
    let checked = CHECKED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(lists.clone())
        .or_insert_with(|| refusal(lists))
        .clone();
    checked
        .map_err(|why| TransportError::Config(format!("kafka: tls.exception `{exception}`: {why}")))
}

/// The list librdkafka's OpenSSL refuses in `lists`, with its reason. Any
/// other failure is left to the client itself.
fn refusal(lists: &KafkaLists) -> Result<(), String> {
    use rdkafka::config::{ClientConfig, RDKafkaLogLevel};
    use rdkafka::error::KafkaError;
    use rdkafka::producer::BaseProducer;

    let mut config = ClientConfig::new();
    config
        .set("security.protocol", "ssl")
        .set_log_level(RDKafkaLogLevel::Emerg);
    for (key, value) in lists.settings() {
        config.set(key, value);
    }
    let Err(KafkaError::ClientCreation(reason)) = config.create::<BaseProducer>() else {
        return Ok(());
    };
    match TLS_LIST_KEYS
        .iter()
        .find(|(key, _)| reason.contains(&format!("{key} failed")))
    {
        Some((key, axis)) => Err(format!(
            "librdkafka's OpenSSL refused the {axis} in {key}: {reason}"
        )),
        None => Ok(()),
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

    /// With no floor file, the warning names what a TLS 1.2 client takes
    /// beyond the profile: OpenSSL's three TLS 1.3 suites.
    #[test]
    fn an_unwritten_floor_names_what_kafka_takes_beyond_the_profile() {
        for profile in CryptoProfile::ALL {
            assert_eq!(
                unenforced(profile),
                "OpenSSL's TLS 1.3 suites TLS_AES_256_GCM_SHA384:TLS_CHACHA20_POLY1305_SHA256:\
                 TLS_AES_128_GCM_SHA256, where the profile allows TLS_AES_256_GCM_SHA384",
                "{profile}"
            );
        }
    }

    /// Only a missing file or one scalo wrote is taken as scalo's, and one
    /// that can't be read is neither.
    #[test]
    fn the_floor_file_is_scalos_or_left_alone() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("missing.cnf");
        let ours = dir.path().join("ours.cnf");
        let theirs = dir.path().join("theirs.cnf");
        std::fs::write(&ours, config_text(CryptoProfile::Cnsa2)).unwrap();
        std::fs::write(&theirs, "openssl_conf = site\n").unwrap();
        assert!(is_ours(&missing).unwrap());
        assert!(is_ours(&ours).unwrap());
        assert!(!is_ours(&theirs).unwrap());
        assert!(is_ours(dir.path()).is_err(), "a directory can't be read");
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
            assert!(floor.admit(CryptoProfile::Cnsa2, None).is_ok(), "{case}");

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

    /// A file scalo owns but can't write, or one it can't read, refuses
    /// every Kafka TLS client, naming the path and the OS error, whatever
    /// profile and exception each asks.
    #[test]
    fn an_unwritable_or_unreadable_floor_file_refuses_every_client() {
        let dir = tempfile::tempdir().unwrap();
        let unwritable = dir.path().join("no-such-dir").join("floor.cnf");
        assert!(
            is_ours(&unwritable).unwrap(),
            "a missing file is scalo's to write"
        );
        let unreadable = dir.path().to_path_buf();
        for path in [unwritable, unreadable] {
            for first_profile in CryptoProfile::ALL {
                let floor = first(first_profile, Some(path.clone()));
                assert!(
                    matches!(&floor.held, Held::Failed(why) if why.starts_with(&*path.to_string_lossy())),
                    "{first_profile}: {:?}",
                    floor.held
                );
                for (profile, tls12) in CryptoProfile::ALL.into_iter().zip([None, Some("old")]) {
                    let refusal =
                        super::super::client_gate::config_refusal(floor.admit(profile, tls12))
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
    }

    /// Each floor admits or refuses a client by whether its exception enables
    /// TLS 1.2: unset needs it, a file scalo wrote refuses it, and an
    /// operator's file takes either.
    #[test]
    fn each_floor_admits_a_client_by_its_tls12_exception() {
        let floor = |held| Floor {
            profile: CryptoProfile::Cnsa2,
            held,
        };
        let operator = || Held::Operator(PathBuf::from("/etc/ssl/site.cnf"));
        // (case, floor, the client's TLS 1.2 exception, None when admitted or what the refusal names)
        let cases: [(&str, Held, Option<&str>, Option<&str>); 6] = [
            (
                "unset, no TLS 1.2",
                Held::Unset,
                None,
                Some(
                    "kafka: OPENSSL_CONF is unset, so nothing holds librdkafka's OpenSSL to \
                     profile cnsa2's TLS 1.3 floor: set OPENSSL_CONF to a writable path in the \
                     deployment, or call scalo::transport::kafka::set_openssl_conf first thing \
                     in main. A broker with no TLS 1.3 takes tls.exception `versions: tls12`",
                ),
            ),
            ("unset, TLS 1.2", Held::Unset, Some("old"), None),
            ("written, no TLS 1.2", Held::Written("TLSv1.3"), None, None),
            (
                "written, TLS 1.2",
                Held::Written("TLSv1.3"),
                Some("old"),
                Some(
                    "tls.exception `old` enables TLS 1.2, but the floor file scalo wrote at \
                     OPENSSL_CONF holds every Kafka client in the process to TLS 1.3: turn the \
                     floor off by leaving OPENSSL_CONF unset (`openssl_conf: \"\"` in the \
                     deployment contract), or point it at an OpenSSL config of your own",
                ),
            ),
            ("operator's, no TLS 1.2", operator(), None, None),
            ("operator's, TLS 1.2", operator(), Some("old"), None),
        ];
        for (case, held, tls12, want) in cases {
            let refusal = super::super::client_gate::config_refusal(
                floor(held).admit(CryptoProfile::Cnsa2, tls12),
            );
            match (refusal, want) {
                (None, None) => {}
                (Some(why), Some(want)) => assert!(why.contains(want), "{case}: {why}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
        }
    }

    /// librdkafka's OpenSSL takes the lists an exception widens, and a list it
    /// refuses is named by its axis.
    #[cfg(feature = "tls")]
    #[test]
    fn openssl_takes_the_widened_lists_and_names_a_refused_one() {
        use crate::crypto::TlsException;

        let widened = KafkaLists::resolve(
            CryptoProfile::Cnsa2,
            Some(
                &TlsException::new("public-ca", "an RSA chain from a public CA")
                    .groups(["x25519", "X25519MLKEM768"])
                    .signatures(["public_pki", "ed25519"]),
            ),
        )
        .unwrap();
        assert_eq!(refusal(&widened), Ok(()));
        let profile = CryptoProfile::Cnsa2.openssl_lists();
        // (case, ssl.cipher.suites, ssl.curves.list, ssl.sigalgs.list, what the refusal names)
        let cases = [
            (
                "a group",
                TLS12,
                "secp384r1:nosuchgroup",
                profile.sigalgs,
                "groups in ssl.curves.list",
            ),
            (
                "a signature",
                TLS12,
                profile.groups,
                "ecdsa_secp384r1_sha384:nosuchalg",
                "signatures in ssl.sigalgs.list",
            ),
            (
                "a TLS 1.2 suite",
                "NO-SUCH-SUITE",
                profile.groups,
                profile.sigalgs,
                "ciphers in ssl.cipher.suites",
            ),
        ];
        for (case, ciphers, curves, sigalgs, names) in cases {
            let why = refusal(&KafkaLists::given(ciphers, curves, sigalgs)).unwrap_err();
            assert!(
                why.starts_with("librdkafka's OpenSSL refused the "),
                "{case}: {why}"
            );
            assert!(why.contains(names), "{case}: {why}");
        }
        let why = check_lists(
            &KafkaLists::given(TLS12, "nosuchgroup", profile.sigalgs),
            "edge",
        )
        .unwrap_err()
        .to_string();
        assert!(
            why.contains("kafka: tls.exception `edge`: librdkafka's OpenSSL refused the groups"),
            "{why}"
        );
    }

    /// The TLS 1.2 suites a client sets with no TLS 1.2 exception.
    const TLS12: &str = "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384";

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
                "the broker has no TLS 1.3, which profile cnsa2 needs: give the broker TLS 1.3, \
                 or set tls.exception `versions: tls12` with OPENSSL_CONF unset or naming an \
                 OpenSSL config of your own"
            )
        );
        assert!(cnsa2("SSL handshake failed: certificate verify failed").is_none());
    }
}
