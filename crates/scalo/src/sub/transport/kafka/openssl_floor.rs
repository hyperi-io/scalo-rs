// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/openssl_floor.rs
// Purpose:   The TLS version floor for librdkafka's OpenSSL, set through OPENSSL_CONF
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! librdkafka has no property for a TLS version or for TLS 1.3 suites, so the
//! floor and TLS 1.3 suites reach its OpenSSL through the config file
//! `OPENSSL_CONF` names. OpenSSL reads that file once, when the process first
//! initialises it, and skips a file missing then for good. A SASL client's
//! HMAC, or another library in the app, can initialise it before any Kafka
//! TLS client.
//!
//! So scalo writes the file at start: [`config::setup`](crate::config::setup)
//! writes it before loading config, and [`set_openssl_conf`] when it sets the
//! variable. Both profiles share the floor and the TLS 1.3 suites, and each
//! client sets its own groups and signature algorithms, so the file holds the
//! default profile's. scalo treats the file as its own when it doesn't exist
//! yet or starts with the line scalo marks its files with. Any other file is
//! the operator's and left alone, when this process's user or root owns it and
//! neither group nor others can write it. An app that runs librdkafka in a
//! child process writes the same file with
//! [`write_openssl_floor`](super::write_openssl_floor).
//!
//! The floor fails closed. A client is refused when the file can't be read,
//! is scalo's and can't be written, or is neither scalo's nor an operator's,
//! when `OPENSSL_CONF` is unset and its exception doesn't enable TLS 1.2, and
//! when its exception enables TLS 1.2 under a floor scalo wrote.
//!
//! Under a file, scalo's or an operator's, the process's first Kafka TLS
//! client reads what librdkafka's OpenSSL offers a loopback listener (see
//! `floor_probe`). A TLS 1.3 suite outside the profile refuses every client,
//! TLS 1.2 refuses a client with no exception enabling it, and no ClientHello
//! read refuses every client.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, OnceLock, PoisonError};

use super::floor_probe::{Offered, probe};
#[cfg(test)]
use super::types::tls_settings::FIRST_LINE;
use super::types::tls_settings::{
    KafkaLists, TLS_LIST_KEYS, config_text, is_ours, write_new, write_whole,
};
use crate::crypto::CryptoProfile;
use crate::tls_config::TlsFailure;
use crate::transport::error::{TransportError, TransportResult};

/// The floor file `OPENSSL_CONF` names, as scalo found it at start.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Held {
    /// scalo wrote the floor into it.
    Written,
    /// It is the operator's own.
    Operator(PathBuf),
    /// `OPENSSL_CONF` is unset, so OpenSSL keeps its own floor.
    Unset,
    /// It can't be read, is scalo's and can't be written, or is another
    /// user's: its path and why.
    Failed(String),
}

impl Held {
    /// The `state` label of `kafka_tls_floor`.
    #[cfg_attr(
        not(feature = "metrics"),
        allow(dead_code, reason = "used only with the `metrics` feature")
    )]
    fn state(&self) -> &'static str {
        match self {
            Self::Written => "written",
            Self::Operator(_) => "operator",
            Self::Unset => "unset",
            Self::Failed(_) => "failed",
        }
    }
}

static FLOOR: OnceLock<Held> = OnceLock::new();

/// The profile of the process's first Kafka TLS client, which names a
/// version mismatch.
static PROFILE: OnceLock<CryptoProfile> = OnceLock::new();

/// What librdkafka's OpenSSL offered the probe, or why it read nothing.
static OFFERED: OnceLock<Result<Offered, String>> = OnceLock::new();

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

/// The path `OPENSSL_CONF` names. Empty reads as unset, since a pod can only
/// override an image's variable, not remove it.
fn openssl_conf() -> Option<PathBuf> {
    std::env::var_os("OPENSSL_CONF")
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
}

/// The floor, resolved on the first call in the process.
fn held() -> &'static Held {
    FLOOR.get_or_init(|| {
        let held = resolve(openssl_conf());
        report(&held);
        publish(&held);
        held
    })
}

/// Write the floor file `OPENSSL_CONF` names when it is scalo's, before
/// anything in the process initialises OpenSSL. Only the first call in a
/// process writes.
///
/// # Errors
///
/// The file can't be read, is scalo's and can't be written, or is another
/// user's, so nothing in the process may start OpenSSL on it.
pub(crate) fn write_at_start() -> Result<(), String> {
    at_start(held())
}

/// [`write_at_start`] for a command that never runs the service, which goes on
/// when the file can't be written and none is there, since OpenSSL skips a
/// missing file. A Kafka TLS client is still refused.
///
/// # Errors
///
/// As [`write_at_start`], when a file is there.
#[cfg(feature = "cli-service")]
pub(crate) fn write_if_possible() -> Result<(), String> {
    write_at_start().or_else(|why| {
        let missing = openssl_conf().is_some_and(|path| {
            std::fs::symlink_metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
        });
        if missing { Ok(()) } else { Err(why) }
    })
}

/// [`write_at_start`]'s answer on `held`.
fn at_start(held: &Held) -> Result<(), String> {
    match held {
        Held::Failed(why) => Err(format!(
            "OPENSSL_CONF names a TLS floor file scalo can't use, and OpenSSL would load it: \
             {why}"
        )),
        Held::Written | Held::Operator(_) | Held::Unset => Ok(()),
    }
}

/// Admit a Kafka TLS client on `profile` on the floor written at start, or
/// resolve the floor now when nothing wrote it. `tls12` names the client's
/// exception when it enables TLS 1.2.
///
/// # Errors
///
/// `TransportError::Config` when the file `OPENSSL_CONF` names can't be read,
/// is scalo's and can't be written, or is another user's, for every client in
/// the process. Also for any client while `OPENSSL_CONF` is unset, one with a
/// TLS 1.2 exception under a floor scalo wrote, and as [`held_by`] refuses.
pub(super) fn apply(profile: CryptoProfile, tls12: Option<&str>) -> TransportResult<()> {
    let held = held();
    let _ = PROFILE.set(profile);
    // Again on each client, since a gauge set before the recorder existed is lost.
    publish(held);
    admit(held, profile, tls12)?;
    let offered = grippo::tokio::off_worker(|| OFFERED.get_or_init(|| offered(profile)));
    held_by(
        held,
        offered.as_ref().map_err(String::as_str),
        profile,
        tls12,
    )
}

/// What librdkafka's OpenSSL offers a client on `profile`'s own lists, logged
/// once.
fn offered(profile: CryptoProfile) -> Result<Offered, String> {
    let offered = KafkaLists::resolve(profile, None).and_then(|lists| probe(&lists))?;
    tracing::info!(
        tls12 = offered.tls12,
        tls13 = %offered.tls13.join(":"),
        "kafka: librdkafka's OpenSSL offers these TLS versions and TLS 1.3 suites"
    );
    Ok(offered)
}

/// The floor for `OPENSSL_CONF` naming `conf`, writing the file when it is
/// scalo's.
fn resolve(conf: Option<PathBuf>) -> Held {
    let Some(path) = conf else {
        return Held::Unset;
    };
    let failed = |why: &dyn std::fmt::Display| Held::Failed(format!("{}: {why}", path.display()));
    match is_ours(&path) {
        Err(e) => failed(&e),
        Ok(true) => match write_whole(&path, &config_text(CryptoProfile::default())) {
            Ok(()) => Held::Written,
            Err(e) => failed(&e),
        },
        Ok(false) => match foreign(&path) {
            Some(why) => failed(&why),
            None => Held::Operator(path.clone()),
        },
    }
}

/// Why the file at `path` isn't an operator's. `None` when it is: this
/// process's user or root owns the file, any link to it and the directories
/// both sit in, and no one else can change any of them.
#[cfg(unix)]
fn foreign(path: &Path) -> Option<String> {
    use std::os::unix::fs::MetadataExt as _;

    let me = rustix::process::geteuid().as_raw();
    let check = || -> std::io::Result<Option<String>> {
        let named = std::fs::symlink_metadata(path)?;
        if named.file_type().is_symlink()
            && let Some(why) = untrusted(Part::Link, named.uid(), named.mode(), me)
        {
            return Ok(Some(why));
        }
        let target = std::fs::canonicalize(path)?;
        let file = std::fs::metadata(&target)?;
        if let Some(why) = untrusted(Part::File, file.uid(), file.mode(), me) {
            return Ok(Some(format!("{}: {why}", target.display())));
        }
        for dir in [path.parent(), target.parent()].into_iter().flatten() {
            let dir = if dir.as_os_str().is_empty() {
                Path::new(".")
            } else {
                dir
            };
            let meta = std::fs::metadata(dir)?;
            if let Some(why) = untrusted(Part::Dir, meta.uid(), meta.mode(), me) {
                return Ok(Some(format!("{}: {why}", dir.display())));
            }
        }
        Ok(None)
    };
    check().unwrap_or_else(|e| Some(e.to_string()))
}

/// Any file is the operator's where file modes don't say who can change it.
#[cfg(not(unix))]
fn foreign(_: &Path) -> Option<String> {
    None
}

/// What an operator's file is checked through.
#[cfg(unix)]
#[derive(Debug, Clone, Copy)]
enum Part {
    /// The config file itself.
    File,
    /// A link `OPENSSL_CONF` names, whose own mode never matters.
    Link,
    /// A directory the file or link sits in.
    Dir,
}

/// Why `part`, owned by `uid` with `mode`, lets someone other than a process
/// running as `me` or root change the operator's file. `None` when it doesn't.
#[cfg(unix)]
fn untrusted(part: Part, uid: u32, mode: u32, me: u32) -> Option<String> {
    let mode = mode & 0o7777;
    let open = mode & 0o022 != 0;
    let (what, closed, rule) = match part {
        Part::File => ("the file", !open, "not writable by group or others"),
        Part::Link => ("the link", true, "whatever its mode"),
        Part::Dir => (
            "the directory",
            !open || mode & 0o1000 != 0,
            "not writable by group or others unless sticky",
        ),
    };
    (!(closed && (uid == me || uid == 0))).then(|| {
        format!(
            "{what} is owned by uid {uid} with mode {mode:o}, where it must be owned by uid \
             {me} or root, {rule}"
        )
    })
}

/// Admit a Kafka TLS client on `profile`, whose exception `tls12` enables
/// TLS 1.2, on `held`.
///
/// # Errors
///
/// `TransportError::Config` when the file is failed, when nothing sets a
/// floor, and when the client has a TLS 1.2 exception under a floor scalo
/// wrote. Only an operator's file admits a TLS 1.2 exception.
fn admit(held: &Held, profile: CryptoProfile, tls12: Option<&str>) -> TransportResult<()> {
    match (held, tls12) {
        (Held::Failed(why), _) => Err(TransportError::Config(format!(
            "kafka: OPENSSL_CONF names a TLS floor file scalo can't use ({why}), so \
             librdkafka's OpenSSL would run without profile {profile}'s floor: point \
             OPENSSL_CONF at a path scalo can write, or at an OpenSSL config of your own"
        ))),
        (Held::Unset, None) => Err(TransportError::Config(format!(
            "kafka: OPENSSL_CONF is unset, so nothing holds librdkafka's OpenSSL to profile \
             {profile}'s TLS 1.3 floor: set OPENSSL_CONF to a writable path in the deployment, \
             or call scalo::transport::kafka::set_openssl_conf first thing in main. A broker \
             with no TLS 1.3 takes tls.exception `versions: tls12` and an OpenSSL config of \
             your own at OPENSSL_CONF"
        ))),
        (Held::Unset, Some(exception)) => Err(TransportError::Config(format!(
            "kafka: tls.exception `{exception}` enables TLS 1.2, but OPENSSL_CONF is unset, so \
             librdkafka's OpenSSL would also take {}: point OPENSSL_CONF at an OpenSSL config \
             of your own, which sets the TLS 1.3 suites",
            unenforced(profile)
        ))),
        (Held::Written, Some(exception)) => Err(TransportError::Config(format!(
            "kafka: tls.exception `{exception}` enables TLS 1.2, but the floor file scalo \
             wrote at OPENSSL_CONF holds every Kafka client in the process to TLS 1.3: point \
             OPENSSL_CONF at an OpenSSL config of your own, which scalo leaves alone"
        ))),
        (Held::Operator(_), _) | (Held::Written, None) => Ok(()),
    }
}

/// Admit a Kafka TLS client on `profile`, whose exception `tls12` enables
/// TLS 1.2, on what librdkafka's OpenSSL `offered` under `held`, a floor
/// [`admit`] took.
///
/// # Errors
///
/// `TransportError::Config` when the probe read no ClientHello, when OpenSSL
/// offers a TLS 1.3 suite outside the profile, and when it offers TLS 1.2 to
/// a client with no TLS 1.2 exception.
fn held_by(
    held: &Held,
    offered: Result<&Offered, &str>,
    profile: CryptoProfile,
    tls12: Option<&str>,
) -> TransportResult<()> {
    let offered = offered.map_err(|why| {
        TransportError::Config(format!(
            "kafka: the TLS floor self-test read no ClientHello from librdkafka on loopback \
             ({why}), so profile {profile}'s floor can't be shown to hold"
        ))
    })?;
    let fix = |setting: &str| match held {
        Held::Operator(path) => {
            format!("set {setting} in the OpenSSL config at {}", path.display())
        }
        _ => "OpenSSL started before scalo wrote the floor file at OPENSSL_CONF: build Kafka \
              clients after config::setup, or call scalo::transport::kafka::set_openssl_conf \
              first thing in main"
            .to_string(),
    };
    let allowed = profile.openssl_lists().tls13_ciphersuites;
    let outside: Vec<&str> = offered
        .tls13
        .iter()
        .map(String::as_str)
        .filter(|suite| !allowed.split(':').any(|ok| ok == *suite))
        .collect();
    if !outside.is_empty() {
        return Err(TransportError::Config(format!(
            "kafka: librdkafka's OpenSSL offers TLS 1.3 suites {}, where profile {profile} allows \
             {allowed}: {}",
            outside.join(":"),
            fix(&format!("Ciphersuites = {allowed}"))
        )));
    }
    match (offered.tls12, tls12) {
        (true, None) => {
            let or = if matches!(held, Held::Operator(_)) {
                ", or give the client tls.exception `versions: tls12`"
            } else {
                ""
            };
            Err(TransportError::Config(format!(
                "kafka: librdkafka's OpenSSL offers TLS 1.2, which profile {profile} takes only \
                 with a tls.exception enabling it: {}{or}",
                fix("MinProtocol = TLSv1.3")
            )))
        }
        (true, Some(exception)) => {
            tracing::info!(
                exception,
                "kafka: a TLS exception enables TLS 1.2, which the operator's OpenSSL config at \
                 OPENSSL_CONF allows"
            );
            Ok(())
        }
        (false, Some(exception)) => {
            tracing::warn!(
                exception,
                "kafka: a TLS exception enables TLS 1.2, which the operator's OpenSSL config at \
                 OPENSSL_CONF refuses, so a broker with no TLS 1.3 fails the handshake"
            );
            Ok(())
        }
        (false, None) => Ok(()),
    }
}

/// Log the floor found at start, once.
fn report(held: &Held) {
    match held {
        Held::Written => tracing::info!(
            min = CryptoProfile::default().openssl_lists().min_protocol,
            "kafka: OpenSSL TLS floor set"
        ),
        Held::Operator(path) => tracing::info!(
            path = %path.display(),
            "kafka: OPENSSL_CONF names a file scalo did not write, so its TLS floor is the \
             operator's"
        ),
        // Each client gets its admission or refusal, logged where the caller handles it.
        Held::Unset | Held::Failed(_) => {}
    }
}

/// Set `kafka_tls_floor` to 1 on `held`'s state.
#[cfg_attr(
    not(feature = "metrics"),
    allow(unused_variables, reason = "read only with the `metrics` feature")
)]
fn publish(held: &Held) {
    #[cfg(feature = "metrics")]
    ::metrics::gauge!("kafka_tls_floor", "state" => held.state()).set(1.0);
}

/// Check librdkafka's OpenSSL takes `lists`, which exception `exception`
/// widened, on a client that is built and dropped without connecting. Each
/// distinct set is checked once a process.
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
        .or_insert_with(|| grippo::tokio::off_worker(|| refusal(lists)))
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
/// process's first Kafka TLS client's profile. `None` for any other failure,
/// or before that client.
pub(super) fn version_failure(detail: &str) -> Option<TlsFailure> {
    TlsFailure::from_openssl(detail, *PROFILE.get()?)
}

/// Point `OPENSSL_CONF` at a file scalo writes the Kafka TLS floor into, for
/// a binary whose deployment does not set it, and write the floor. Returns
/// the path it names: a new file in the temp directory under a name no other
/// process can guess. A variable already set is kept, the floor written into
/// it when the file is scalo's, and its path returned.
///
/// Call it first thing in `main`, before the async runtime or any other
/// thread starts: it changes the process environment.
///
/// # Errors
///
/// More than one thread runs, or the thread count cannot be read (any OS but
/// Linux), or the floor was resolved before this call with `OPENSSL_CONF`
/// unset, or the file can't be read, is scalo's and can't be written, or is
/// another user's.
pub fn set_openssl_conf() -> Result<PathBuf, String> {
    let path = if let Some(path) = openssl_conf() {
        path
    } else {
        if !single_threaded() {
            return Err(
                "set_openssl_conf runs only while the process has one thread: call it first in \
                 main, or set OPENSSL_CONF in the deployment"
                    .to_string(),
            );
        }
        let path = new_conf_file()?;
        // SAFETY: the process has one thread, checked above, so nothing reads
        // the environment while it changes.
        #[allow(unsafe_code, reason = "a one-thread process, checked above")]
        unsafe {
            std::env::set_var("OPENSSL_CONF", &path);
        }
        path
    };
    match held() {
        Held::Unset => Err(
            "set_openssl_conf ran after the TLS floor was resolved with OPENSSL_CONF unset: \
             call it first thing in main, before config::setup"
                .to_string(),
        ),
        held => at_start(held).map(|()| path),
    }
}

/// The new floor file [`set_openssl_conf`] points `OPENSSL_CONF` at, holding
/// the default profile's floor.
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

    /// A temp dir only this user can change, as an operator's file needs,
    /// whatever the umask.
    fn private_dir() -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        std::fs::set_permissions(
            dir.path(),
            std::os::unix::fs::PermissionsExt::from_mode(0o700),
        )
        .unwrap();
        dir
    }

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
        // suites by their IANA names, and its TLS 1.2 suites by its own.
        let (tls12, tls13): (Vec<&String>, Vec<&String>) =
            ciphers.iter().partition(|c| c.contains("_WITH_"));
        let floor = if tls12.is_empty() {
            "TLSv1.3"
        } else {
            "TLSv1.2"
        };
        assert_eq!(
            versions.len(),
            1 + usize::from(!tls12.is_empty()),
            "{profile}"
        );
        assert_eq!(openssl.min_protocol, floor, "{profile}: MinProtocol");
        assert_eq!(
            tls13
                .iter()
                .map(|c| c.as_str())
                .collect::<Vec<_>>()
                .join(":"),
            openssl.tls13_ciphersuites,
            "{profile}: suites"
        );
        assert_eq!(
            openssl
                .tls12_ciphers
                .split(':')
                .filter(|c| !c.is_empty())
                .count(),
            tls12.len(),
            "{profile}: TLS 1.2 suites"
        );
        assert_eq!(groups.join(":"), openssl.groups, "{profile}: groups");
        assert_eq!(signatures.join(":"), openssl.sigalgs, "{profile}: sigalgs");
        let kafka = super::super::librdkafka_tls_settings(profile, None);
        let (kafka, config_text) = match kafka {
            Ok(kafka) => {
                let applied = |key: &str| {
                    kafka
                        .iter()
                        .find(|(k, _)| *k == key)
                        .map(|(_, value)| value.clone())
                };
                assert_eq!(kafka.len(), 3, "{profile}: only the three lists are set");
                (
                    json!({
                        "ssl.cipher.suites": applied("ssl.cipher.suites"),
                        "ssl.curves.list": applied("ssl.curves.list"),
                        "ssl.sigalgs.list": applied("ssl.sigalgs.list"),
                    }),
                    json!(config_text(profile)),
                )
            }
            Err(refused) => {
                assert!(profile.client_only(), "{profile}: {refused}");
                (json!(null), json!(null))
            }
        };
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
            "client_only": profile.client_only(),
            "kafka": kafka,
            "config_text": config_text,
        })
    }

    /// The Kafka lists an exception gives `cnsa2`, as the shared fixture
    /// writes them: its TLS 1.2 suites replace `ssl.cipher.suites`, and a
    /// TLS 1.3 suite fails the load.
    #[cfg(feature = "tls")]
    fn kafka_exception_cases() -> serde_json::Value {
        use serde_json::json;

        use crate::crypto::TlsException;

        let profile = CryptoProfile::Cnsa2;
        // (case, versions, ciphers)
        let cases: [(&str, &[&str], &[&str]); 3] = [
            ("tls12 alone", &["tls12"], &[]),
            (
                "tls12 and a named suite",
                &["tls12"],
                &["TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256"],
            ),
            ("a TLS 1.3 suite", &[], &["TLS_CHACHA20_POLY1305_SHA256"]),
        ];
        let cases: Vec<_> = cases
            .into_iter()
            .map(|(case, versions, ciphers)| {
                let exception = TlsException::new("fixture", "the parity fixture")
                    .versions(versions.iter().copied())
                    .ciphers(ciphers.iter().copied());
                let outcome = match KafkaLists::resolve(profile, Some(&exception)) {
                    Ok(lists) => {
                        let settings = lists.settings();
                        json!({
                            "kafka": {
                                "ssl.cipher.suites": settings[0].1,
                                "ssl.curves.list": settings[1].1,
                                "ssl.sigalgs.list": settings[2].1,
                            },
                            "enables_tls12": lists.tls12.is_some(),
                        })
                    }
                    Err(refused) => json!({ "refused": refused }),
                };
                json!({
                    "case": case,
                    "profile": profile.as_str(),
                    "versions": versions,
                    "ciphers": ciphers,
                    "outcome": outcome,
                })
            })
            .collect();
        json!(cases)
    }

    /// Whether each floor admits a `cnsa2` client with and without a TLS 1.2
    /// exception, and the refusal, as the shared fixture writes them.
    #[cfg(feature = "tls")]
    fn kafka_floor_admission() -> serde_json::Value {
        use serde_json::json;

        let floors = [
            ("unset", Held::Unset),
            ("written", Held::Written),
            ("operator", Held::Operator(PathBuf::from("<path>"))),
            ("failed", Held::Failed("<why>".to_string())),
        ];
        let rows: Vec<_> = floors
            .iter()
            .flat_map(|(floor, held)| {
                [None, Some("<exception>")].map(|tls12| {
                    let refusal = super::super::client_gate::config_refusal(admit(
                        held,
                        CryptoProfile::Cnsa2,
                        tls12,
                    ));
                    json!({ "floor": floor, "tls12": tls12.is_some(), "refusal": refusal })
                })
            })
            .collect();
        json!(rows)
    }

    /// Whether a `cnsa2` client with and without a TLS 1.2 exception is
    /// admitted on what librdkafka's OpenSSL offers the probe under each floor
    /// it runs on, and the refusal, as the shared fixture writes them. A null
    /// offer is a probe that read no ClientHello.
    #[cfg(feature = "tls")]
    fn kafka_probe_admission() -> serde_json::Value {
        use serde_json::json;

        let floors = [
            ("written", Held::Written),
            ("operator", Held::Operator(PathBuf::from("<path>"))),
        ];
        let offer = |tls12: bool, tls13: &[&str]| {
            Some(Offered {
                tls12,
                tls13: tls13.iter().map(ToString::to_string).collect(),
            })
        };
        let offers = [
            offer(false, &["TLS_AES_256_GCM_SHA384"]),
            offer(true, &["TLS_AES_256_GCM_SHA384"]),
            offer(
                false,
                &[
                    "TLS_AES_256_GCM_SHA384",
                    "TLS_CHACHA20_POLY1305_SHA256",
                    "TLS_AES_128_GCM_SHA256",
                ],
            ),
            None,
        ];
        let mut rows = Vec::new();
        for (floor, held) in &floors {
            for offered in &offers {
                for tls12 in [None, Some("<exception>")] {
                    let read = offered.as_ref().ok_or("<why>");
                    let refusal = super::super::client_gate::config_refusal(
                        admit(held, CryptoProfile::Cnsa2, tls12)
                            .and_then(|()| held_by(held, read, CryptoProfile::Cnsa2, tls12)),
                    );
                    rows.push(json!({
                        "floor": floor,
                        "offered": offered.as_ref().map(|o| json!({ "tls12": o.tls12, "tls13": o.tls13 })),
                        "tls12": tls12.is_some(),
                        "refusal": refusal,
                    }));
                }
            }
        }
        json!(rows)
    }

    /// Each profile's lists, OpenSSL lists, Kafka lists and floor file, the
    /// Kafka lists an exception gives, the rules for profile names and the
    /// exception's shape, built from the code here and in `scalo::tls`, match
    /// the shared fixture scalo-py asserts.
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
            "client_only_error": ProfileNameError::ClientOnly(CryptoProfile::PublicWeb).to_string(),
            "allow_tls12_key": "tls.profiles.<name>.allow_tls12",
            "allow_tls12_refused": true,
        });

        let fixture: Value = serde_json::from_str(include_str!(
            "../../../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        let generated = json!({
            "rules": rules,
            "cases": cases,
            "kafka_exceptions": kafka_exception_cases(),
            "kafka_floor_admission": kafka_floor_admission(),
            "kafka_probe_admission": kafka_probe_admission(),
        });
        assert!(
            [
                "rules",
                "cases",
                "kafka_exceptions",
                "kafka_floor_admission",
                "kafka_probe_admission"
            ]
            .iter()
            .all(|key| fixture[key] == generated[key]),
            "the fixture's rules, cases, kafka_exceptions, kafka_floor_admission and \
             kafka_probe_admission differ from the code's:\n{}",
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
            json!(crate::crypto::reserved_exception_names().collect::<Vec<_>>())
        );
        let named: Vec<Value> = crate::crypto::built_in_exceptions()
            .map(|built_in| {
                let axes: serde_json::Map<String, Value> = ExceptionAxis::ALL
                    .into_iter()
                    .map(|axis| (axis.as_str().to_string(), json!(built_in.names(axis))))
                    .collect();
                json!({
                    "name": built_in.name(),
                    "reason": built_in.reason(),
                    "axes": axes,
                })
            })
            .collect();
        assert_eq!(
            exception["named"],
            json!(named),
            "the fixture's built-in exceptions differ from the code's"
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

    /// With no floor file, the refusal names what a TLS 1.2 client would take
    /// beyond the profile: OpenSSL's three TLS 1.3 suites.
    #[test]
    fn an_unwritten_floor_names_what_kafka_takes_beyond_the_profile() {
        for profile in CryptoProfile::ALL.into_iter().filter(|p| !p.client_only()) {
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
    /// the name it once used or that name's staged file. The floor rewrites a
    /// file scalo wrote with the default profile's, and leaves an operator's
    /// alone.
    #[cfg(unix)]
    #[test]
    fn set_openssl_conf_never_writes_through_a_planted_link() {
        let dir = private_dir();
        let victim = dir.path().join("victim");
        let operator = dir.path().join("operator.cnf");
        std::fs::write(&operator, "openssl_conf = site\n").unwrap();
        std::fs::set_permissions(
            &operator,
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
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

            std::fs::write(&path, config_text(CryptoProfile::Cnsa2Strict)).unwrap();
            let held = resolve(Some(path.clone()));
            assert_eq!(held, Held::Written, "{case}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config_text(CryptoProfile::default()),
                "{case}"
            );
            assert!(
                admit(&held, CryptoProfile::Cnsa2Strict, None).is_ok(),
                "{case}"
            );

            let left = resolve(Some(operator.clone()));
            assert_eq!(left, Held::Operator(operator.clone()), "{case}");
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

    /// A file scalo owns but can't write, one it can't read, and an
    /// operator's file others can write refuse every Kafka TLS client, naming
    /// the path and why, whatever profile and exception each asks.
    #[test]
    fn an_unusable_floor_file_refuses_every_client() {
        let dir = tempfile::tempdir().unwrap();
        let unwritable = dir.path().join("no-such-dir").join("floor.cnf");
        assert!(
            is_ours(&unwritable).unwrap(),
            "a missing file is scalo's to write"
        );
        // (case, the path, what the refusal names)
        #[cfg_attr(not(unix), allow(unused_mut, reason = "only Unix adds a case"))]
        let mut cases = vec![
            ("scalo's, unwritable", unwritable, "os error"),
            ("unreadable", dir.path().to_path_buf(), "os error"),
        ];
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;

            let open = dir.path().join("open.cnf");
            std::fs::write(&open, "openssl_conf = site\n").unwrap();
            std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o666)).unwrap();
            cases.push((
                "an operator's, writable by others",
                open,
                "the file is owned by uid",
            ));
            let shared = dir.path().join("shared");
            std::fs::create_dir(&shared).unwrap();
            std::fs::set_permissions(&shared, std::fs::Permissions::from_mode(0o777)).unwrap();
            let inside = shared.join("site.cnf");
            std::fs::write(&inside, "openssl_conf = site\n").unwrap();
            std::fs::set_permissions(&inside, std::fs::Permissions::from_mode(0o600)).unwrap();
            cases.push((
                "an operator's, in a directory others can write",
                inside,
                "the directory is owned by uid",
            ));
        }
        for (case, path, names) in cases {
            let held = resolve(Some(path.clone()));
            std::assert_matches!(&held, Held::Failed(why) if why.starts_with(&*path.to_string_lossy()),
                "{case}: {held:?}");
            for (profile, tls12) in CryptoProfile::ALL.into_iter().zip([None, Some("old")]) {
                let refusal =
                    super::super::client_gate::config_refusal(admit(&held, profile, tls12))
                        .unwrap_or_else(|| panic!("{case}: {profile} admitted"));
                assert!(
                    refusal.contains(&*path.to_string_lossy())
                        && refusal.contains(names)
                        && refusal.contains(&format!("profile {profile}'s floor")),
                    "{case}: {refusal}"
                );
            }
        }
    }

    /// A file scalo didn't write is an operator's only when this process's
    /// user or root owns it, any link to it, and the directories both sit in,
    /// and no one else can change the file or the directories. A link through
    /// those to an operator's file is the operator's.
    #[cfg(unix)]
    #[test]
    fn an_operator_file_is_owned_here_and_closed_to_others() {
        use std::os::unix::fs::PermissionsExt as _;

        // (case, part, owner, mode, an operator's)
        let cases = [
            ("file: this user, 0600", Part::File, 1000, 0o100_600, true),
            ("file: this user, 0644", Part::File, 1000, 0o100_644, true),
            ("file: root, 0644", Part::File, 0, 0o100_644, true),
            ("file: group-writable", Part::File, 1000, 0o100_664, false),
            (
                "file: root, world-writable",
                Part::File,
                0,
                0o100_646,
                false,
            ),
            (
                "file: another user, 0600",
                Part::File,
                1001,
                0o100_600,
                false,
            ),
            ("link: this user", Part::Link, 1000, 0o120_777, true),
            ("link: root", Part::Link, 0, 0o120_777, true),
            ("link: another user", Part::Link, 1001, 0o120_777, false),
            ("dir: this user, 0700", Part::Dir, 1000, 0o040_700, true),
            ("dir: root, sticky 1777", Part::Dir, 0, 0o041_777, true),
            (
                "dir: this user, sticky 1777",
                Part::Dir,
                1000,
                0o041_777,
                true,
            ),
            ("dir: root, 0777", Part::Dir, 0, 0o040_777, false),
            (
                "dir: group-writable 0770",
                Part::Dir,
                1000,
                0o040_770,
                false,
            ),
            ("dir: another user, 0755", Part::Dir, 1001, 0o040_755, false),
            (
                "dir: another user, sticky",
                Part::Dir,
                1001,
                0o041_777,
                false,
            ),
        ];
        for (case, part, uid, mode, operator) in cases {
            let why = untrusted(part, uid, mode, 1000);
            assert_eq!(why.is_none(), operator, "{case}: {why:?}");
            if let Some(why) = why {
                assert!(
                    why.contains(&format!("owned by uid {uid} with mode {:o}", mode & 0o7777)),
                    "{case}: {why}"
                );
            }
        }

        let dir = private_dir();
        let site = dir.path().join("site.cnf");
        std::fs::write(&site, "openssl_conf = site\n").unwrap();
        std::fs::set_permissions(&site, std::fs::Permissions::from_mode(0o600)).unwrap();
        let link = dir.path().join("link.cnf");
        std::os::unix::fs::symlink(&site, &link).unwrap();
        for path in [site, link] {
            assert_eq!(foreign(&path), None, "{}", path.display());
        }
    }

    #[test]
    fn an_empty_openssl_conf_reads_as_unset() {
        // (OPENSSL_CONF, the path the floor reads)
        let cases = [
            (None, None),
            (Some(""), None),
            (
                Some("/run/scalo/floor.cnf"),
                Some(PathBuf::from("/run/scalo/floor.cnf")),
            ),
        ];
        for (value, want) in cases {
            let got = temp_env::with_var("OPENSSL_CONF", value, openssl_conf);
            assert_eq!(got, want, "OPENSSL_CONF={value:?}");
        }
    }

    /// Only a failed floor stops `config::setup` and `set_openssl_conf`.
    #[test]
    fn the_start_up_write_fails_only_on_a_failed_floor() {
        // (floor, what the failure names, or None when start-up carries on)
        let cases = [
            (Held::Written, None),
            (Held::Operator(PathBuf::from("/etc/ssl/site.cnf")), None),
            (Held::Unset, None),
            (
                Held::Failed("/tmp/x.cnf: the file is owned by uid 1001".to_string()),
                Some(
                    "OPENSSL_CONF names a TLS floor file scalo can't use, and OpenSSL would \
                     load it: /tmp/x.cnf: the file is owned by uid 1001",
                ),
            ),
        ];
        for (held, want) in cases {
            assert_eq!(at_start(&held).err().as_deref(), want, "{held:?}");
        }
    }

    /// Every floor file scalo writes is readable and writable by this user
    /// alone, whatever the umask: a new one, and one rewritten in place.
    #[cfg(unix)]
    #[test]
    fn scalo_writes_its_floor_files_for_this_user_alone() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let named = dir.path().join("openssl.cnf");
        assert_eq!(resolve(Some(named.clone())), Held::Written);
        let fresh = new_conf_file().unwrap();
        for path in [&named, &fresh] {
            let mode = std::fs::metadata(path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "{}: {mode:o}", path.display());
        }
        std::fs::remove_file(&fresh).unwrap();
    }

    /// The text every event emitted inside `body` writes at INFO and above,
    /// beside `body`'s value. `None` for the text in a build with no
    /// subscriber to take it.
    fn logged<T>(body: impl FnOnce() -> T) -> (T, Option<String>) {
        #[cfg(feature = "logger")]
        {
            use std::sync::Arc;
            use tracing_subscriber::layer::SubscriberExt as _;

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

            let buf = Arc::new(Mutex::new(Vec::new()));
            let writer = Arc::clone(&buf);
            let subscriber = tracing_subscriber::registry()
                .with(tracing_subscriber::filter::LevelFilter::INFO)
                .with(
                    tracing_subscriber::fmt::layer()
                        .with_ansi(false)
                        .with_writer(move || Sink(Arc::clone(&writer))),
                );
            let value = tracing::subscriber::with_default(subscriber, body);
            let text = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
            (value, Some(text))
        }
        #[cfg(not(feature = "logger"))]
        {
            (body(), None)
        }
    }

    /// Each floor admits or refuses a client by whether its exception enables
    /// TLS 1.2, logging nothing: unset refuses both, a file scalo wrote
    /// refuses the TLS 1.2 one, and an operator's file takes either.
    #[test]
    fn each_floor_admits_a_client_by_its_tls12_exception() {
        let operator = || Held::Operator(PathBuf::from("/etc/ssl/site.cnf"));
        let unset_refused = "kafka: OPENSSL_CONF is unset, so nothing holds librdkafka's \
                             OpenSSL to profile cnsa2's TLS 1.3 floor: set OPENSSL_CONF to a \
                             writable path in the deployment, or call \
                             scalo::transport::kafka::set_openssl_conf first thing in main. A \
                             broker with no TLS 1.3 takes tls.exception `versions: tls12` and \
                             an OpenSSL config of your own at OPENSSL_CONF";
        let unset_tls12_refused = "kafka: tls.exception `old` enables TLS 1.2, but OPENSSL_CONF \
                                   is unset, so librdkafka's OpenSSL would also take OpenSSL's \
                                   TLS 1.3 suites TLS_AES_256_GCM_SHA384:\
                                   TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256, where \
                                   the profile allows TLS_AES_256_GCM_SHA384: point OPENSSL_CONF \
                                   at an OpenSSL config of your own, which sets the TLS 1.3 \
                                   suites";
        let written_refused = "tls.exception `old` enables TLS 1.2, but the floor file scalo \
                               wrote at OPENSSL_CONF holds every Kafka client in the process to \
                               TLS 1.3: point OPENSSL_CONF at an OpenSSL config of your own, \
                               which scalo leaves alone";
        // (case, floor, the client's TLS 1.2 exception, what the refusal
        // names or None when admitted)
        let cases: [(&str, Held, Option<&str>, Option<&str>); 6] = [
            ("unset, no TLS 1.2", Held::Unset, None, Some(unset_refused)),
            (
                "unset, TLS 1.2",
                Held::Unset,
                Some("old"),
                Some(unset_tls12_refused),
            ),
            ("written, no TLS 1.2", Held::Written, None, None),
            (
                "written, TLS 1.2",
                Held::Written,
                Some("old"),
                Some(written_refused),
            ),
            ("operator's, no TLS 1.2", operator(), None, None),
            ("operator's, TLS 1.2", operator(), Some("old"), None),
        ];
        for (case, held, tls12, want) in cases {
            let (admitted, text) = logged(|| admit(&held, CryptoProfile::Cnsa2, tls12));
            match (super::super::client_gate::config_refusal(admitted), want) {
                (None, None) => {}
                (Some(why), Some(want)) => assert!(why.contains(want), "{case}: {why}"),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
            if let Some(text) = text {
                assert!(text.is_empty(), "{case} logged: {text}");
            }
        }
    }

    /// A TLS 1.2 exception under an operator's file logs whether the file
    /// lets TLS 1.2 through: info when it does, warn when it doesn't.
    #[test]
    fn a_tls12_exception_logs_what_the_operators_file_offers() {
        let held = Held::Operator(PathBuf::from("/etc/ssl/site.cnf"));
        // (OpenSSL offers TLS 1.2, the level and what the log names)
        let cases = [(true, "INFO", "allows"), (false, "WARN", "refuses")];
        for (tls12, level, names) in cases {
            let offered = Offered {
                tls12,
                tls13: vec!["TLS_AES_256_GCM_SHA384".to_string()],
            };
            let (admitted, text) =
                logged(|| held_by(&held, Ok(&offered), CryptoProfile::Cnsa2, Some("old")));
            assert!(admitted.is_ok(), "{level}: {admitted:?}");
            if let Some(text) = text {
                assert!(
                    text.contains(level)
                        && text.contains(&format!("OPENSSL_CONF {names}"))
                        && text.contains("exception=\"old\""),
                    "{level}: {text}"
                );
            }
        }
    }

    /// An OpenSSL config at `OPENSSL_CONF` in a directory only this user can
    /// change, and the private directory holding it.
    #[cfg(unix)]
    fn operator_file(tls: &str) -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = private_dir();
        let path = dir.path().join("site.cnf");
        let text = format!(
            "openssl_conf = site\n[site]\nssl_conf = site_ssl\n[site_ssl]\n\
             system_default = site_tls\n[site_tls]\n{tls}"
        );
        std::fs::write(&path, text).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        (dir, path)
    }

    // The tests below start librdkafka's OpenSSL on the config they name, which
    // OpenSSL reads once a process, so each needs a process of its own, as
    // nextest gives every test.

    /// librdkafka's OpenSSL offers TLS 1.3 alone and the profile's suite
    /// under the floor scalo writes, so a client on the profile is admitted.
    #[test]
    fn the_probe_reads_scalos_floor_from_librdkafka() {
        let dir = tempfile::tempdir().unwrap();
        temp_env::with_var("OPENSSL_CONF", Some(dir.path().join("openssl.cnf")), || {
            apply(CryptoProfile::Cnsa2, None).unwrap();
            assert_eq!(FLOOR.get(), Some(&Held::Written));
            assert_eq!(
                OFFERED.get(),
                Some(&Ok(Offered {
                    tls12: false,
                    tls13: vec!["TLS_AES_256_GCM_SHA384".to_string()],
                }))
            );
        });
    }

    /// An operator's file that lets TLS 1.2 through admits only a client
    /// with a TLS 1.2 exception.
    #[cfg(unix)]
    #[test]
    fn an_operator_file_offering_tls12_admits_only_a_tls12_client() {
        let (_dir, path) =
            operator_file("MinProtocol = TLSv1.2\nCiphersuites = TLS_AES_256_GCM_SHA384\n");
        temp_env::with_var("OPENSSL_CONF", Some(&path), || {
            let refused =
                super::super::client_gate::config_refusal(apply(CryptoProfile::Cnsa2, None))
                    .unwrap();
            assert!(
                refused.starts_with("kafka: librdkafka's OpenSSL offers TLS 1.2,")
                    && refused.contains(&*path.to_string_lossy()),
                "{refused}"
            );
            apply(CryptoProfile::Cnsa2, Some("old")).unwrap();
        });
    }

    /// An operator's file that leaves OpenSSL's default TLS 1.3 suites refuses
    /// every client, naming the two the profile lacks.
    #[cfg(unix)]
    #[test]
    fn an_operator_file_offering_weaker_tls13_suites_refuses_every_client() {
        let (_dir, path) = operator_file("MinProtocol = TLSv1.3\n");
        temp_env::with_var("OPENSSL_CONF", Some(&path), || {
            for tls12 in [None, Some("old")] {
                let refused =
                    super::super::client_gate::config_refusal(apply(CryptoProfile::Cnsa2, tls12))
                        .unwrap();
                assert!(
                    refused.starts_with(
                        "kafka: librdkafka's OpenSSL offers TLS 1.3 suites \
                         TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256, where profile \
                         cnsa2 allows TLS_AES_256_GCM_SHA384"
                    ),
                    "{tls12:?}: {refused}"
                );
            }
        });
    }

    /// The floor's state labels `kafka_tls_floor` with one of four values.
    #[cfg(feature = "metrics")]
    #[test]
    fn the_floor_state_is_a_gauge_with_four_labels() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let cases = [
            (Held::Written, "written"),
            (
                Held::Operator(PathBuf::from("/etc/ssl/site.cnf")),
                "operator",
            ),
            (Held::Unset, "unset"),
            (Held::Failed("/tmp/x: denied".to_string()), "failed"),
        ];
        for (held, state) in cases {
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || publish(&held));
            let set: Vec<_> = snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| key.key().name() == "kafka_tls_floor")
                .map(|(key, _, _, value)| {
                    let labels: Vec<_> = key
                        .key()
                        .labels()
                        .map(|l| (l.key().to_string(), l.value().to_string()))
                        .collect();
                    (labels, value)
                })
                .collect();
            assert_eq!(
                set,
                [(
                    vec![("state".to_string(), state.to_string())],
                    DebugValue::Gauge(1.0.into())
                )],
                "{state}"
            );
        }
    }

    /// `config::setup` writes the floor file before it loads config, so the
    /// file is in place before any Kafka client exists. A file it can't use
    /// fails the load, naming the path, owner and mode.
    #[cfg(feature = "config")]
    #[test]
    fn config_setup_writes_the_floor_before_any_client() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("openssl.cnf");
        temp_env::with_var("OPENSSL_CONF", Some(&path), || {
            assert!(FLOOR.get().is_none() && PROFILE.get().is_none());
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "FLOORSTART".to_string(),
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap();
            assert_eq!(FLOOR.get(), Some(&Held::Written));
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                config_text(CryptoProfile::default())
            );
            assert!(PROFILE.get().is_none(), "no Kafka client was built");
        });
    }

    #[cfg(all(feature = "config", unix))]
    #[test]
    fn config_setup_refuses_a_floor_file_it_cant_use() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("site.cnf");
        std::fs::write(&path, "openssl_conf = site\n").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o666)).unwrap();
        temp_env::with_var("OPENSSL_CONF", Some(&path), || {
            let why = crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "FLOORSTART".to_string(),
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap_err()
            .to_string();
            assert!(
                why.starts_with("invalid config value for 'OPENSSL_CONF': OPENSSL_CONF names a")
                    && why.contains(&*path.to_string_lossy())
                    && why.contains("the file is owned by uid")
                    && why.contains("with mode 666"),
                "{why}"
            );
            assert!(crate::config::loaded().is_none(), "config never loaded");
        });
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
        let public_rest = KafkaLists::resolve(
            CryptoProfile::Cnsa2,
            Some(&TlsException::built_in("public-rest").unwrap()),
        )
        .unwrap();
        let profile = CryptoProfile::Cnsa2.openssl_lists();
        // (case, the lists, what the refusal names or None when OpenSSL takes them)
        let cases = [
            ("widened by public_pki and x25519", widened, None),
            ("widened by public-rest", public_rest, None),
            (
                "a group",
                KafkaLists::given(TLS12, "secp384r1:nosuchgroup", profile.sigalgs),
                Some("groups in ssl.curves.list"),
            ),
            (
                "a signature",
                KafkaLists::given(TLS12, profile.groups, "ecdsa_secp384r1_sha384:nosuchalg"),
                Some("signatures in ssl.sigalgs.list"),
            ),
            (
                "a TLS 1.2 suite",
                KafkaLists::given("NO-SUCH-SUITE", profile.groups, profile.sigalgs),
                Some("ciphers in ssl.cipher.suites"),
            ),
        ];
        for (case, lists, names) in cases {
            match (refusal(&lists), names) {
                (Ok(()), None) => {}
                (Err(why), Some(names)) => assert!(
                    why.starts_with("librdkafka's OpenSSL refused the ") && why.contains(names),
                    "{case}: {why}"
                ),
                (got, want) => panic!("{case}: wanted {want:?}, got {got:?}"),
            }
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
    #[cfg(feature = "tls")]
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
                 or set tls.exception `versions: tls12` with OPENSSL_CONF naming an OpenSSL \
                 config of your own"
            )
        );
        assert!(cnsa2("SSL handshake failed: certificate verify failed").is_none());
    }
}
