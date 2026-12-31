// Project:   scalo
// File:      crates/scalo/tests/kafka_tls_floor.rs
// Purpose:   The profile's TLS version floor and a Kafka TLS exception reach librdkafka's OpenSSL, against a real broker
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! librdkafka has no version property, so scalo writes the floor into the
//! file `OPENSSL_CONF` names and OpenSSL reads it when it starts.
//! That is once per process, so each row re-runs this binary as a probe in a
//! process of its own, with the environment a deployment would give it, and
//! sends one record to Apache Kafka in Docker:
//!
//! - `cnsa2` against a TLS 1.2-only listener is refused, naming TLS 1.3.
//! - `cnsa2` reaches a TLS 1.3-only listener.
//! - With `OPENSSL_CONF` unset or empty the client fails to load, unless its exception
//!   enables TLS 1.2. Then it reaches the TLS 1.2-only listener: the floor,
//!   and nothing else, refused row one.
//! - A TLS 1.2 exception under a floor scalo wrote fails to load, and under
//!   an operator's file that lets TLS 1.2 through reaches the TLS 1.2-only
//!   listener. A client with no exception fails to load under that file, and
//!   every client under a file leaving OpenSSL's default TLS 1.3 suites.
//! - `config::setup` writes the floor file before any Kafka client.
//! - A `public_pki` exception reaches a TLS 1.3 listener on an RSA-2048 chain
//!   with AES-128 and AES-256 suites, which the profile alone is refused.
//!
//! Skips when Docker is absent, and fails instead of skipping under CI.

#![cfg(all(feature = "transport-kafka-test-support", feature = "config", unix))]

mod common;

use std::process::Command;
use std::time::Duration;

use scalo::crypto::TlsException;
use scalo::transport::kafka::test_support::{TlsBroker, require_docker, skip_or_fail};
use scalo::transport::kafka::{KafkaAdmin, KafkaConfig, KafkaTransport};
use scalo::transport::{TransportBase, TransportSender};

/// Set only in the re-run: the broker address the probe sends to.
const PROBE_BROKER: &str = "KAFKA_TLS_FLOOR_PROBE_BROKER";
/// The CA file the probe trusts.
const PROBE_CA: &str = "KAFKA_TLS_FLOOR_PROBE_CA";
/// The probe's exception: `tls12`, `public_pki`, or unset for none.
const PROBE_EXCEPTION: &str = "KAFKA_TLS_FLOOR_PROBE_EXCEPTION";
/// The cascade prefix the probe reads its settings under.
const PREFIX: &str = "KTLSFLOOR";
const TOPIC: &str = "tls-floor";
const TEST: &str = "the_profile_floor_reaches_librdkafka";

/// The line the probe prints its outcome on.
const MARKER: &str = "probe outcome: ";

/// The exception `name` stands for in [`PROBE_EXCEPTION`].
fn exception(name: &str) -> TlsException {
    let exception = TlsException::new(name.replace('_', "-"), "the broker can't do the profile");
    match name {
        "tls12" => exception.versions(["tls12"]),
        "public_pki" => exception.signatures(["public_pki"]),
        other => panic!("no probe exception {other}"),
    }
}

/// In the re-run, send one record and print the outcome. Anywhere else, do
/// nothing.
fn ran_as_probe() -> bool {
    let (Ok(broker), Ok(ca)) = (std::env::var(PROBE_BROKER), std::env::var(PROBE_CA)) else {
        return false;
    };
    scalo::config::setup(scalo::config::ConfigOptions {
        env_prefix: PREFIX.to_string(),
        search_standard_paths: false,
        load_dotenv: false,
        ..scalo::config::ConfigOptions::default()
    })
    .expect("the probe's cascade");
    let missing_at_start = std::env::var_os("OPENSSL_CONF")
        .is_some_and(|path| !path.is_empty() && !std::path::Path::new(&path).exists());
    let outcome = if missing_at_start {
        "the floor file was missing after config::setup".to_string()
    } else {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("a runtime for the probe")
            .block_on(async {
                let mut config = KafkaConfig {
                    brokers: vec![broker],
                    group: String::new(),
                    ..KafkaConfig::default()
                }
                .with_tls(Some(ca.as_str()))
                .with_override("message.timeout.ms", "8000");
                config.tls.exception = std::env::var(PROBE_EXCEPTION)
                    .ok()
                    .map(|name| exception(&name));
                let transport = match KafkaTransport::new(&config).await {
                    Ok(transport) => transport,
                    Err(e) => return format!("load refused: {e}"),
                };
                let sent = tokio::time::timeout(
                    Duration::from_secs(40),
                    transport.send(TOPIC, bytes::Bytes::from_static(b"{\"floor\":true}")),
                )
                .await
                .expect("the send settles");
                if sent.is_ok() {
                    "delivered".to_string()
                } else {
                    let health = transport.healthcheck().await;
                    format!("refused: {sent:?}, health {health:?}")
                }
            })
    };
    println!("{MARKER}{outcome}");
    true
}

/// One probe run's settings.
struct Probe<'a> {
    broker: &'a str,
    ca: &'a str,
    openssl_conf: Option<&'a std::path::Path>,
    exception: Option<&'a str>,
}

/// Re-run this binary as `probe`. Returns the probe's outcome line.
fn probe(probe: &Probe<'_>) -> String {
    let mut command = Command::new(std::env::current_exe().expect("the test binary"));
    command
        .args([TEST, "--exact", "--nocapture", "--test-threads=1"])
        .env(PROBE_BROKER, probe.broker)
        .env(PROBE_CA, probe.ca)
        .env_remove("OPENSSL_CONF")
        .env_remove(PROBE_EXCEPTION);
    if let Some(path) = probe.openssl_conf {
        command.env("OPENSSL_CONF", path);
    }
    if let Some(name) = probe.exception {
        command.env(PROBE_EXCEPTION, name);
    }
    let output = command.output().expect("the test binary re-runs");
    let stdout = String::from_utf8_lossy(&output.stdout);
    stdout
        .lines()
        .find_map(|line| line.split_once(MARKER).map(|(_, rest)| rest.to_string()))
        .unwrap_or_else(|| {
            panic!(
                "no outcome line:\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            )
        })
}

#[test]
fn the_profile_floor_reaches_librdkafka() {
    if ran_as_probe() {
        return;
    }
    // The admin that creates the topic runs on a floor of its own.
    let dir = tempfile::tempdir().expect("temp dir");
    temp_env::with_var("OPENSSL_CONF", Some(dir.path().join("admin.cnf")), || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("a runtime")
            .block_on(the_floor_holds_on_each_row());
    });
}

/// (row, listener, CA, OPENSSL_CONF, exception, the outcome starts with, and names)
type Row<'a> = (
    &'a str,
    &'a str,
    &'a str,
    Option<&'a std::path::Path>,
    Option<&'a str>,
    &'a str,
    &'a str,
);

async fn create_topic(broker: &str, ca: &str) {
    let admin = KafkaConfig {
        brokers: vec![broker.to_string()],
        group: String::new(),
        ..KafkaConfig::default()
    }
    .with_tls(Some(ca));
    KafkaAdmin::new(&admin)
        .expect("admin")
        .create_topics(&[(TOPIC, 1, 1)])
        .await
        .expect("create the topic");
}

/// An operator's OpenSSL config `name` in `dir`, which only this user may
/// change whatever the umask, setting `tls` as the system default.
fn operator_file(dir: &std::path::Path, name: &str, tls: &str) -> std::path::PathBuf {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
        .expect("the temp dir's mode");
    let operator = dir.join(name);
    let text = format!(
        "openssl_conf = site\n[site]\nssl_conf = site_ssl\n[site_ssl]\n\
         system_default = site_tls\n[site_tls]\n{tls}"
    );
    std::fs::write(&operator, text).expect("the operator's file");
    std::fs::set_permissions(&operator, std::fs::Permissions::from_mode(0o600))
        .expect("the operator's file mode");
    operator
}

async fn the_floor_holds_on_each_row() {
    if !require_docker() {
        return;
    }
    let broker = match TlsBroker::start(&common::SUITE, scalo::test_name!()).await {
        Ok(broker) => broker,
        Err(e) => {
            skip_or_fail(&format!("the TLS broker would not start ({e})"));
            return;
        }
    };
    let ca = broker.pki.file("ca.crt");
    let rsa_ca = broker.pki.file("rsa-ca.crt");
    create_topic(&broker.tls, &ca).await;

    let dir = tempfile::tempdir().expect("temp dir");
    let floor = dir.path().join("openssl.cnf");
    let written = Some(floor.as_path());
    // TLS 1.2 beside the profile's one TLS 1.3 suite, and OpenSSL's default suites.
    let operator = operator_file(
        dir.path(),
        "tls12.cnf",
        "MinProtocol = TLSv1.2\nCiphersuites = TLS_AES_256_GCM_SHA384\n",
    );
    let defaults = operator_file(dir.path(), "defaults.cnf", "MinProtocol = TLSv1.3\n");
    // A pod can override an image's OPENSSL_CONF but not remove it.
    let empty = std::path::Path::new("");
    let rows: [Row<'_>; 12] = [
        (
            "cnsa2 against TLS 1.2 only",
            &broker.tls12_only,
            &ca,
            written,
            None,
            "refused",
            "the broker has no TLS 1.3, which profile cnsa2 needs",
        ),
        (
            "cnsa2 against TLS 1.3 only",
            &broker.tls13_only,
            &ca,
            written,
            None,
            "delivered",
            "",
        ),
        (
            "cnsa2 with OPENSSL_CONF unset",
            &broker.tls13_only,
            &ca,
            None,
            None,
            "load refused",
            "OPENSSL_CONF is unset",
        ),
        (
            "tls12 with OPENSSL_CONF unset",
            &broker.tls12_only,
            &ca,
            None,
            Some("tls12"),
            "load refused",
            "enables TLS 1.2, but OPENSSL_CONF is unset",
        ),
        (
            "cnsa2 with OPENSSL_CONF empty",
            &broker.tls13_only,
            &ca,
            Some(empty),
            None,
            "load refused",
            "OPENSSL_CONF is unset",
        ),
        (
            "tls12 with OPENSSL_CONF empty",
            &broker.tls12_only,
            &ca,
            Some(empty),
            Some("tls12"),
            "load refused",
            "enables TLS 1.2, but OPENSSL_CONF is unset",
        ),
        (
            "tls12 under a floor scalo wrote",
            &broker.tls12_only,
            &ca,
            written,
            Some("tls12"),
            "load refused",
            "holds every Kafka client in the process to TLS 1.3",
        ),
        (
            "tls12 under an operator's file against TLS 1.2 only",
            &broker.tls12_only,
            &ca,
            Some(operator.as_path()),
            Some("tls12"),
            "delivered",
            "",
        ),
        (
            "cnsa2 under an operator's file that lets TLS 1.2 through",
            &broker.tls13_only,
            &ca,
            Some(operator.as_path()),
            None,
            "load refused",
            "librdkafka's OpenSSL offers TLS 1.2",
        ),
        (
            "tls12 under an operator's file with OpenSSL's default TLS 1.3 suites",
            &broker.tls12_only,
            &ca,
            Some(defaults.as_path()),
            Some("tls12"),
            "load refused",
            "offers TLS 1.3 suites TLS_CHACHA20_POLY1305_SHA256:TLS_AES_128_GCM_SHA256",
        ),
        (
            "cnsa2 and public_pki against an RSA chain on TLS 1.3",
            &broker.rsa_tls13,
            &rsa_ca,
            written,
            Some("public_pki"),
            "delivered",
            "",
        ),
        (
            "cnsa2 alone against an RSA chain on TLS 1.3",
            &broker.rsa_tls13,
            &rsa_ca,
            written,
            None,
            "refused",
            "",
        ),
    ];
    each_row_holds(&rows, &floor);
}

/// Probe each row with no floor file left from the row before.
fn each_row_holds(rows: &[Row<'_>], floor: &std::path::Path) {
    let mut failures = Vec::new();
    for &(row, listener, ca, openssl_conf, exception, starts, names) in rows {
        let _ = std::fs::remove_file(floor);
        let outcome = probe(&Probe {
            broker: listener,
            ca,
            openssl_conf,
            exception,
        });
        eprintln!("{row}: {outcome}");
        if !outcome.starts_with(starts) || !outcome.contains(names) {
            failures.push(format!(
                "{row}: want {starts} naming {names:?}, got {outcome}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
