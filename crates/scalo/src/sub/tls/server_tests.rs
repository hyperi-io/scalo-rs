// Project:   scalo
// File:      crates/scalo/src/sub/tls/server_tests.rs
// Purpose:   Server TLS tests: real handshakes, reload, client auth, timeouts
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use rustls_pki_types::CertificateDer;
use tempfile::{NamedTempFile, TempDir};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsConnector;

use super::{ClientAuth, HandshakeError, Reloaded, ServerTls, ServerTlsConfig, certificates};
use crate::tls::TlsError;
use crate::tls::test_pki::{KEY_HEADER, Leaf, TestCa, connect, connector, pasted_key, write};

/// A directory holding `cert.pem`, `key.pem` and `ca.pem`.
struct Files {
    dir: TempDir,
}

impl Files {
    fn new(leaf: &Leaf, ca_pem: &str) -> Self {
        let files = Self {
            dir: TempDir::new().unwrap(),
        };
        files.serve(leaf);
        write(&files.ca(), ca_pem);
        files
    }

    fn cert(&self) -> PathBuf {
        self.dir.path().join("cert.pem")
    }

    fn key(&self) -> PathBuf {
        self.dir.path().join("key.pem")
    }

    fn ca(&self) -> PathBuf {
        self.dir.path().join("ca.pem")
    }

    fn serve(&self, leaf: &Leaf) {
        write(&self.cert(), &leaf.cert_pem);
        write(&self.key(), &leaf.key_pem);
    }

    fn config(&self) -> ServerTlsConfig {
        ServerTlsConfig {
            reload_interval_secs: 0,
            ..ServerTlsConfig::from_files(self.cert(), self.key())
        }
    }
}

/// What one handshake against a `ServerTls` showed each side.
struct Handshake {
    /// The leaf the client was served, when its side completed.
    served: Option<CertificateDer<'static>>,
    server: Result<(), HandshakeError>,
}

async fn handshake(tls: &ServerTls, client: &TlsConnector) -> Handshake {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_tls = tls.clone();
    let server_side = tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        server_tls.accept(stream, Some(peer)).await.map(drop)
    });
    // The client stream stays open until the server side has finished.
    let client_side = connect(client, addr).await;
    let served = client_side.as_ref().ok().and_then(|stream| {
        let (_, connection) = stream.get_ref();
        connection
            .peer_certificates()
            .and_then(|chain| chain.first().cloned())
    });
    let server_result = server_side.await.unwrap();
    drop(client_side);
    Handshake {
        served,
        server: server_result,
    }
}

fn temp_file(contents: &str) -> NamedTempFile {
    let file = NamedTempFile::new().unwrap();
    write(file.path(), contents);
    file
}

/// A short name for the kind of `e`, for a table to expect.
fn kind(e: &TlsError) -> String {
    match e {
        TlsError::MissingSource { file, .. } => format!("missing {file}"),
        TlsError::ConflictingSource { file, .. } => format!("conflicting {file}"),
        TlsError::ClientCaRequired { mode } => format!("no CA for {mode}"),
        TlsError::InvalidPem { what, .. } => format!("invalid {what}"),
        TlsError::SecretsUnsupported { field } => format!("unsupported {field}"),
        TlsError::SecretRead { field, .. } => format!("not read {field}"),
        TlsError::PemRead { .. } => "unreadable".to_string(),
        TlsError::Build(_) => "build".to_string(),
        other => format!("unexpected: {other}"),
    }
}

#[tokio::test]
async fn load_refuses_a_config_it_cannot_serve() {
    let ca = TestCa::new("load ca");
    let files = Files::new(&ca.server("load"), &ca.pem());
    let empty_ca = temp_file("not a certificate\n");
    let wrong_key = temp_file(&ca.server("other").key_pem);
    let garbage_cert =
        temp_file("-----BEGIN CERTIFICATE-----\nnot base64 !!\n-----END CERTIFICATE-----\n");
    let cert_spec = Some(format!("file:{}", files.cert().display()));
    let base = files.config();
    let secret_spec = if cfg!(feature = "secrets") {
        Ok(())
    } else {
        Err("unsupported cert_secret")
    };

    let cases: Vec<(&str, ServerTlsConfig, Result<(), &str>)> = vec![
        ("files, no client auth", base.clone(), Ok(())),
        (
            "key text in the path field",
            ServerTlsConfig {
                key_file: Some(pasted_key().into()),
                ..base.clone()
            },
            Err("not read key_file"),
        ),
        (
            "key text in the CA field, with no client auth",
            ServerTlsConfig {
                ca_files: vec![pasted_key().into()],
                ..base.clone()
            },
            Err("not read ca_files"),
        ),
        (
            "client auth required with a CA",
            ServerTlsConfig {
                client_auth: ClientAuth::Required,
                ca_files: vec![files.ca()],
                ..base.clone()
            },
            Ok(()),
        ),
        (
            "client auth required with two CA files",
            ServerTlsConfig {
                client_auth: ClientAuth::Required,
                ca_files: vec![files.ca(), files.ca()],
                ..base.clone()
            },
            Ok(()),
        ),
        (
            "client CA from files and a secret",
            ServerTlsConfig {
                client_auth: ClientAuth::Required,
                ca_files: vec![files.ca()],
                ca_secret: cert_spec.clone(),
                ..base.clone()
            },
            Err("conflicting ca_files"),
        ),
        (
            "no certificate",
            ServerTlsConfig {
                cert_file: None,
                ..base.clone()
            },
            Err("missing cert_file"),
        ),
        (
            "no key",
            ServerTlsConfig {
                key_file: None,
                ..base.clone()
            },
            Err("missing key_file"),
        ),
        (
            "certificate from a file and a secret",
            ServerTlsConfig {
                cert_secret: cert_spec.clone(),
                ..base.clone()
            },
            Err("conflicting cert_file"),
        ),
        (
            "client auth required with no CA",
            ServerTlsConfig {
                client_auth: ClientAuth::Required,
                ..base.clone()
            },
            Err("no CA for required"),
        ),
        (
            "client auth optional with no CA",
            ServerTlsConfig {
                client_auth: ClientAuth::Optional,
                ..base.clone()
            },
            Err("no CA for optional"),
        ),
        (
            "CA file with no certificate",
            ServerTlsConfig {
                client_auth: ClientAuth::Required,
                ca_files: vec![empty_ca.path().to_path_buf()],
                ..base.clone()
            },
            Err("invalid client CA"),
        ),
        (
            "key from another certificate",
            ServerTlsConfig {
                key_file: Some(wrong_key.path().to_path_buf()),
                ..base.clone()
            },
            Err("build"),
        ),
        (
            "certificate that is not base64",
            ServerTlsConfig {
                cert_file: Some(garbage_cert.path().to_path_buf()),
                ..base.clone()
            },
            Err("invalid certificate"),
        ),
        (
            "certificate path that does not exist",
            ServerTlsConfig {
                cert_file: Some(files.dir.path().join("missing.pem")),
                ..base.clone()
            },
            Err("unreadable"),
        ),
        (
            "certificate from a secret spec",
            ServerTlsConfig {
                cert_file: None,
                cert_secret: cert_spec.clone(),
                ..base.clone()
            },
            secret_spec,
        ),
    ];

    for (name, config, expected) in cases {
        let result = ServerTls::load(&config)
            .await
            .map(drop)
            .map_err(|e| kind(&e));
        assert_eq!(result, expected.map_err(str::to_string), "{name}");
    }
}

/// A certificate file that also holds the key, on one line, is refused with
/// none of the key in the error.
#[tokio::test]
async fn a_key_beside_the_certificate_never_reaches_an_error() {
    let ca = TestCa::new("one line ca");
    let leaf = ca.server("one line");
    let files = Files::new(&leaf, &ca.pem());
    let one_line = leaf.key_pem.replace(['\r', '\n'], "");
    let both = temp_file(&format!("{}\n{one_line}\n", leaf.cert_pem));
    let config = ServerTlsConfig {
        cert_file: Some(both.path().to_path_buf()),
        ..files.config()
    };
    let error = ServerTls::load(&config).await.map(drop).unwrap_err();
    let body = &one_line.as_bytes()[KEY_HEADER.len()..][..8];
    let numbers = format!("{body:?}");
    for text in [error.to_string(), format!("{error:?}")] {
        assert!(text.contains("certificate"), "{text}");
        assert!(!text.contains(numbers.trim_matches(['[', ']'])), "{text}");
    }
}

/// What a step does to the files before the reload.
enum Change<'a> {
    Nothing,
    Serve(&'a Leaf),
    Cert(&'a str),
    RemoveCert,
}

#[tokio::test]
async fn reload_swaps_the_certificate_and_keeps_it_through_bad_sources() {
    let ca = TestCa::new("reload ca");
    let (a, b, c) = (ca.server("a"), ca.server("b"), ca.server("c"));
    let files = Files::new(&a, &ca.pem());
    let tls = ServerTls::load(&files.config()).await.unwrap();
    let client = connector(&ca.pem(), None, &[]);
    assert_eq!(handshake(&tls, &client).await.served, Some(a.der.clone()));

    let swapped = Ok(Reloaded {
        certificate: true,
        client_ca: false,
    });
    let unchanged = Ok(Reloaded::default());
    let refused = Err(());
    let steps: Vec<(&str, Change<'_>, Result<Reloaded, ()>, &Leaf)> = vec![
        ("rotate to b", Change::Serve(&b), swapped, &b),
        ("nothing changed", Change::Nothing, unchanged, &b),
        (
            "garbage certificate",
            Change::Cert("garbage\n"),
            refused,
            &b,
        ),
        // Mid-rotation: the certificate is written before its key.
        (
            "c's certificate, b's key",
            Change::Cert(&c.cert_pem),
            refused,
            &b,
        ),
        ("certificate removed", Change::RemoveCert, refused, &b),
        ("rotate to c", Change::Serve(&c), swapped, &c),
    ];

    for (name, change, expected, served) in steps {
        match change {
            Change::Nothing => {}
            Change::Serve(leaf) => files.serve(leaf),
            Change::Cert(pem) => write(&files.cert(), pem),
            Change::RemoveCert => tokio::fs::remove_file(files.cert()).await.unwrap(),
        }
        let result = tls.reload().await.map_err(drop);
        assert_eq!(result, expected, "{name}");
        let outcome = handshake(&tls, &client).await;
        assert!(outcome.server.is_ok(), "{name}: {:?}", outcome.server);
        assert_eq!(outcome.served.as_ref(), Some(&served.der), "{name}");
        assert_eq!(&tls.resolver().current().cert[0], &served.der, "{name}");
    }
}

#[tokio::test]
async fn the_reload_task_serves_a_rotated_file_with_no_call() {
    let ca = TestCa::new("poll ca");
    let (a, b) = (ca.server("a"), ca.server("b"));
    let files = Files::new(&a, &ca.pem());
    let config = ServerTlsConfig {
        reload_interval_secs: 1,
        ..files.config()
    };
    let tls = ServerTls::load(&config).await.unwrap();
    let client = connector(&ca.pem(), None, &[]);

    files.serve(&b);
    // The task re-reads once a second, so five seconds is several polls.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let outcome = handshake(&tls, &client).await;
        if outcome.served.as_ref() == Some(&b.der) {
            break;
        }
        assert_eq!(outcome.served.as_ref(), Some(&a.der));
        assert!(Instant::now() < deadline, "b was never served");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn the_reload_task_holds_no_strong_reference() {
    let ca = TestCa::new("task ca");
    let files = Files::new(&ca.server("a"), &ca.pem());
    let config = ServerTlsConfig {
        reload_interval_secs: 1,
        ..files.config()
    };
    let tls = ServerTls::load(&config).await.unwrap();
    let inner = Arc::downgrade(&tls.inner);
    drop(tls);
    assert!(
        inner.upgrade().is_none(),
        "the reload task kept the ServerTls alive"
    );
}

#[tokio::test]
async fn client_auth_modes_admit_the_clients_they_should() {
    let ca = TestCa::new("mtls ca");
    let stranger = TestCa::new("stranger ca");
    let files = Files::new(&ca.server("server"), &ca.pem());
    let trusted = ca.client("trusted");
    let untrusted = stranger.client("untrusted");

    let cases = [
        ("none, no certificate", ClientAuth::None, None, true),
        ("optional, no certificate", ClientAuth::Optional, None, true),
        (
            "optional, trusted",
            ClientAuth::Optional,
            Some(&trusted),
            true,
        ),
        (
            "optional, untrusted",
            ClientAuth::Optional,
            Some(&untrusted),
            false,
        ),
        (
            "required, no certificate",
            ClientAuth::Required,
            None,
            false,
        ),
        (
            "required, trusted",
            ClientAuth::Required,
            Some(&trusted),
            true,
        ),
        (
            "required, untrusted",
            ClientAuth::Required,
            Some(&untrusted),
            false,
        ),
    ];
    for (name, mode, identity, admitted) in cases {
        let config = ServerTlsConfig {
            client_auth: mode,
            ca_files: if mode == ClientAuth::None {
                Vec::new()
            } else {
                vec![files.ca()]
            },
            ..files.config()
        };
        let tls = ServerTls::load(&config).await.unwrap();
        let client = connector(&ca.pem(), identity, &[]);
        let outcome = handshake(&tls, &client).await;
        assert_eq!(outcome.server.is_ok(), admitted, "{name}");
        if !admitted {
            std::assert_matches!(outcome.server, Err(HandshakeError::Failed(_)), "{name}");
        }
    }
}

#[tokio::test]
async fn a_rotated_client_ca_admits_the_new_clients() {
    let server_ca = TestCa::new("server ca");
    let (old_ca, new_ca) = (TestCa::new("old client ca"), TestCa::new("new client ca"));
    let files = Files::new(&server_ca.server("server"), &old_ca.pem());
    let config = ServerTlsConfig {
        client_auth: ClientAuth::Required,
        ca_files: vec![files.ca()],
        ..files.config()
    };
    let tls = ServerTls::load(&config).await.unwrap();
    let new_client = connector(&server_ca.pem(), Some(&new_ca.client("new")), &[]);
    assert!(handshake(&tls, &new_client).await.server.is_err());

    write(&files.ca(), &new_ca.pem());
    let reloaded = tls.reload().await.unwrap();
    assert_eq!(
        reloaded,
        Reloaded {
            certificate: false,
            client_ca: true
        }
    );
    let outcome = handshake(&tls, &new_client).await;
    assert!(outcome.server.is_ok(), "{:?}", outcome.server);
}

/// The app's CAs replace the ones in the config for good. A refused set and a
/// reload both leave them in service.
#[tokio::test]
async fn an_app_sets_the_client_ca() {
    let server_ca = TestCa::new("server ca");
    let (files_ca, app_ca) = (TestCa::new("files ca"), TestCa::new("app ca"));
    let files = Files::new(&server_ca.server("server"), &files_ca.pem());
    let from_files = connector(&server_ca.pem(), Some(&files_ca.client("files")), &[]);
    let from_app = connector(&server_ca.pem(), Some(&app_ca.client("app")), &[]);
    let anyone = connector(&server_ca.pem(), None, &[]);
    let cas = |pem: &str| certificates("client CA", pem.as_bytes()).unwrap();

    for client_auth in [ClientAuth::None, ClientAuth::Required] {
        write(&files.ca(), &files_ca.pem());
        files.serve(&server_ca.server("server"));
        let config = ServerTlsConfig {
            client_auth,
            ca_files: match client_auth {
                ClientAuth::None => Vec::new(),
                _ => vec![files.ca()],
            },
            ..files.config()
        };
        let tls = ServerTls::load(&config).await.unwrap();
        let admits = async |step: &str, expected: [bool; 3]| {
            let mut admitted = [false; 3];
            for (admitted, client) in admitted.iter_mut().zip([&from_files, &from_app, &anyone]) {
                *admitted = handshake(&tls, client).await.server.is_ok();
            }
            assert_eq!(admitted, expected, "{client_auth}: {step}");
        };

        let app = cas(&app_ca.pem());
        tls.set_client_ca(ClientAuth::Required, app.clone())
            .unwrap();
        admits("set", [false, true, false]).await;

        let in_service = tls.server_config();
        tls.set_client_ca(ClientAuth::Required, app.clone())
            .unwrap();
        assert!(
            Arc::ptr_eq(&in_service, &tls.server_config()),
            "the same again"
        );

        for (bad, error) in [
            (Vec::new(), "no CA for required"),
            (
                vec![CertificateDer::from(b"junk".to_vec())],
                "invalid client CA",
            ),
        ] {
            let refused = tls.set_client_ca(ClientAuth::Required, bad).unwrap_err();
            assert_eq!(kind(&refused), error);
        }
        assert!(Arc::ptr_eq(&in_service, &tls.server_config()), "refused");

        // A CA file that goes away holds up no renewal of the certificate.
        tokio::fs::remove_file(files.ca()).await.unwrap();
        files.serve(&server_ca.server("renewed"));
        let reloaded = tls.reload().await.unwrap();
        assert_eq!(
            reloaded,
            Reloaded {
                certificate: true,
                client_ca: false
            }
        );
        admits("reloaded", [false, true, false]).await;

        tls.set_client_ca(ClientAuth::Optional, app).unwrap();
        admits("optional", [false, true, true]).await;
        tls.set_client_ca(ClientAuth::None, Vec::new()).unwrap();
        admits("none", [true, true, true]).await;
    }
}

/// CAs given at the load are in service from the first handshake. A mode that
/// needs one and gets none fails the load, whatever the config names.
#[tokio::test]
async fn a_load_takes_the_client_ca_from_the_app() {
    let server_ca = TestCa::new("server ca");
    let app_ca = TestCa::new("app ca");
    let files = Files::new(&server_ca.server("server"), &server_ca.pem());
    let from_app = connector(&server_ca.pem(), Some(&app_ca.client("app")), &[]);
    let anyone = connector(&server_ca.pem(), None, &[]);
    let cas = certificates("client CA", app_ca.pem().as_bytes()).unwrap();

    for ca_files in [Vec::new(), vec![files.dir.path().join("missing.pem")]] {
        files.serve(&server_ca.server("server"));
        let config = ServerTlsConfig {
            client_auth: ClientAuth::Required,
            ca_files,
            ..files.config()
        };
        let load =
            |cas| ServerTls::load_with_client_ca(&config, super::ServerTlsOptions::default(), cas);
        let refused = load(Vec::new()).await.unwrap_err();
        assert_eq!(kind(&refused), "no CA for required");

        let tls = load(cas.clone()).await.unwrap();
        assert!(handshake(&tls, &from_app).await.server.is_ok());
        assert!(handshake(&tls, &anyone).await.server.is_err());

        let in_service = tls.server_config();
        tls.set_client_ca(ClientAuth::Required, cas.clone())
            .unwrap();
        assert!(Arc::ptr_eq(&in_service, &tls.server_config()));
        files.serve(&server_ca.server("renewed"));
        assert!(tls.reload().await.unwrap().certificate);
        assert!(handshake(&tls, &anyone).await.server.is_err());
    }
}

/// The app takes the CA over while a reload waits on the config's, here a pipe.
/// What the pipe then holds can't stop the certificate's renewal.
#[cfg(unix)]
#[tokio::test]
async fn a_set_during_a_reload_keeps_the_renewal() {
    let ca = TestCa::new("server ca");
    let files = Files::new(&ca.server("server"), &ca.pem());
    let config = ServerTlsConfig {
        client_auth: ClientAuth::Required,
        ca_files: vec![files.ca()],
        ..files.config()
    };
    let tls = ServerTls::load(&config).await.unwrap();
    files.serve(&ca.server("renewed"));
    tokio::fs::remove_file(files.ca()).await.unwrap();
    let mut mkfifo = tokio::process::Command::new("mkfifo");
    assert!(mkfifo.arg(files.ca()).status().await.unwrap().success());

    let reloading = tokio::spawn({
        let tls = tls.clone();
        async move { tls.reload().await }
    });
    // Opens once the reload has the other end open.
    let mut pipe = tokio::fs::File::create(files.ca()).await.unwrap();
    let cas = certificates("client CA", ca.pem().as_bytes()).unwrap();
    tls.set_client_ca(ClientAuth::Required, cas).unwrap();
    let junk = b"-----BEGIN CERTIFICATE-----junk";
    tokio::io::AsyncWriteExt::write_all(&mut pipe, junk)
        .await
        .unwrap();
    tokio::io::AsyncWriteExt::flush(&mut pipe).await.unwrap();
    drop(pipe);
    assert!(reloading.await.unwrap().unwrap().certificate);
}

#[tokio::test]
async fn a_silent_client_times_out() {
    let ca = TestCa::new("timeout ca");
    let files = Files::new(&ca.server("server"), &ca.pem());
    let config = ServerTlsConfig {
        handshake_timeout_ms: 200,
        ..files.config()
    };
    let tls = ServerTls::load(&config).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let silent = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (stream, peer) = listener.accept().await.unwrap();
    let result = tls.accept(stream, Some(peer)).await;
    std::assert_matches!(result, Err(HandshakeError::Timeout(t)) if t == Duration::from_millis(200),
        "{result:?}");
    drop(silent);
}

#[test]
fn config_debug_hides_secret_specs() {
    let config = ServerTlsConfig {
        key_secret: Some(KEY_HEADER.to_string()),
        ..ServerTlsConfig::default()
    };
    let shown = format!("{config:?}");
    assert!(!shown.contains("BEGIN"), "{shown}");
    assert!(shown.contains("<set>"), "{shown}");
}

#[cfg(feature = "serde_json")]
#[test]
fn client_auth_reads_its_spellings() {
    let cases = [
        ("none", Some(ClientAuth::None)),
        ("optional", Some(ClientAuth::Optional)),
        ("request", Some(ClientAuth::Optional)),
        ("required", Some(ClientAuth::Required)),
        ("require", Some(ClientAuth::Required)),
        ("requried", None),
    ];
    for (text, mode) in cases {
        let parsed: Option<ClientAuth> = serde_json::from_value(serde_json::json!(text)).ok();
        assert_eq!(parsed, mode, "{text}");
    }
}

/// A log file and a subscriber that writes to it.
#[cfg(feature = "logger")]
fn log_file() -> (NamedTempFile, impl tracing::Subscriber + Send + Sync) {
    let file = NamedTempFile::new().expect("a log file");
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Arc::new(file.reopen().expect("a log file")))
        .finish();
    (file, subscriber)
}

/// A flood of failed handshakes is one security event for each kind of
/// failure, and counted in full.
#[cfg(all(feature = "logger", feature = "metrics"))]
#[test]
fn a_flood_of_failed_handshakes_logs_one_event_a_kind() {
    use crate::tls::refusal::{Refusal, RefusalLog};

    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let peer = Some("192.0.2.1:4433".parse().expect("an address"));
    let refusals = RefusalLog::default();
    let (log, subscriber) = log_file();
    tracing::subscriber::with_default(subscriber, || {
        metrics::with_local_recorder(&recorder, || {
            for _ in 0..3 {
                refusals.record(Refusal::Other, peer, "not TLS");
                refusals.record(Refusal::ClientCertificate, peer, "unknown issuer");
            }
        });
    });
    let log = std::fs::read_to_string(log.path()).expect("read");
    for detail in ["not TLS", "unknown issuer"] {
        assert_eq!(log.matches(detail).count(), 1, "{detail}: {log}");
    }
    let counted = recorder.handle().render();
    let want = "tls_handshake_failures_total{reason=\"error\"} 6";
    assert!(counted.contains(want), "{counted}");
}

/// A key the listener's profile doesn't take is served, with a warning that
/// names the listener, at start and when it comes with a reload.
#[cfg(feature = "logger")]
#[tokio::test]
async fn a_key_outside_the_profile_is_warned_of() {
    let sound = TestCa::new("sound ca");
    let takes = |scheme: &str| {
        let exception = crate::tls::TlsException::new("agents", "they hold older certificates");
        Some(exception.signatures([scheme]))
    };
    for (ca, exception, is_warned) in [
        (TestCa::p256("p256 ca"), None, true),
        (TestCa::rsa_2048("rsa ca"), None, true),
        (TestCa::new("another ca"), None, false),
        // A CA can sign with the first on TLS 1.3, and a server only with the second.
        (TestCa::rsa_2048("rsa ca"), takes("rsa_pkcs1_sha256"), true),
        (
            TestCa::rsa_2048("rsa ca"),
            takes("rsa_pkcs1_sha256").map(|too| too.versions(["tls12"])),
            true,
        ),
        (
            TestCa::rsa_2048("rsa ca"),
            takes("rsa_pss_rsae_sha256"),
            false,
        ),
    ] {
        let leaf = ca.server("outside");
        let (log, subscriber) = log_file();
        let guard = tracing::subscriber::set_default(subscriber);
        let files = Files::new(&leaf, &ca.pem());
        let options = super::ServerTlsOptions::default().with_connection("the listener");
        let with = |files: &Files| ServerTlsConfig {
            exception: exception.clone(),
            ..files.config()
        };
        ServerTls::load_with(&with(&files), options.clone())
            .await
            .unwrap();
        let later = Files::new(&sound.server("sound"), &sound.pem());
        let tls = ServerTls::load_with(&with(&later), options).await.unwrap();
        later.serve(&leaf);
        tls.reload().await.unwrap();
        drop(guard);
        let log = tokio::fs::read_to_string(log.path()).await.expect("read");
        let warned = log
            .lines()
            .filter(|line| line.contains("not one the TLS profile takes"))
            .filter(|line| line.contains("WARN") && line.contains("the listener"));
        assert_eq!(warned.count(), if is_warned { 2 } else { 0 }, "{log}");
    }
}

/// A client with nothing in common has its lists logged with the reason, once
/// for its address.
#[cfg(feature = "logger")]
#[tokio::test]
async fn a_refused_offer_is_logged_once_an_address() {
    use rustls::crypto::CryptoProvider;
    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
    use rustls::version::{TLS12, TLS13};

    let ca = TestCa::new("offer ca");
    let files = Files::new(&ca.server("offer"), &ca.pem());
    let x25519 = CryptoProvider {
        kx_groups: vec![kx_group::X25519],
        ..default_provider()
    };
    let rows = [
        (
            "TLS 1.2 alone",
            default_provider(),
            &TLS12,
            ["has no TLS 1.3", "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384"],
        ),
        (
            "X25519 alone",
            x25519,
            &TLS13,
            ["key-exchange group", "groups=\"X25519\""],
        ),
    ];
    for (name, provider, version, logged) in rows {
        let options = super::ServerTlsOptions::default().with_connection("the listener");
        let tls = ServerTls::load_with(&files.config(), options)
            .await
            .unwrap();
        let client = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[version])
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
        let client = TlsConnector::from(Arc::new(client));
        let (log, subscriber) = log_file();
        let guard = tracing::subscriber::set_default(subscriber);
        for _ in 0..2 {
            let server = handshake(&tls, &client).await.server;
            assert!(server.is_err(), "{name}");
        }
        drop(guard);
        let log = tokio::fs::read_to_string(log.path()).await.expect("read");
        let mut lines = log.lines().filter(|l| l.contains("offers nothing"));
        let line = lines.next().unwrap_or_default();
        assert_eq!(lines.count(), 0, "{name}, twice: {log}");
        for want in logged.iter().chain(&["the listener", "peer=127.0.0.1"]) {
            assert!(line.contains(want), "{name}, {want}: {log}");
        }
    }
}

/// The gauge has one series for each role. A renewal moves it, and the log
/// names a certificate that has expired.
#[cfg(all(feature = "logger", feature = "metrics"))]
#[tokio::test]
async fn a_renewal_moves_the_expiry_gauge() {
    let ca = TestCa::new("expiry ca");
    let files = Files::new(&ca.server_until("old", 2020), &ca.pem());
    let config = ServerTlsConfig {
        client_auth: ClientAuth::Required,
        ca_files: vec![files.ca()],
        ..files.config()
    };
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let (log, subscriber) = log_file();
    let _logging = tracing::subscriber::set_default(subscriber);
    let expiry = |role: &str| -> Option<f64> {
        let text = recorder.handle().render();
        let series = format!(
            "tls_certificate_expiry_timestamp_seconds{{listener=\"the listener\",certificate=\"{role}\"}} "
        );
        let mut values = text.lines().filter_map(|line| line.strip_prefix(&series));
        let value = values.next().and_then(|value| value.parse().ok());
        assert_eq!(values.count(), 0, "one series for {role}: {text}");
        value
    };

    let options = super::ServerTlsOptions::default().with_connection("the listener");
    let tls = ServerTls::load_with(&config, options).await.unwrap();
    assert_eq!(expiry("server"), Some(1_577_836_800.0), "2020");
    assert!(expiry("client_ca").is_some_and(|at| at > 4_000_000_000.0));

    files.serve(&ca.server_until("new", 2090));
    tls.reload().await.unwrap();
    assert_eq!(expiry("server"), Some(3_786_912_000.0), "2090");

    // A CA that checks nobody has no expiry to report.
    let cas = certificates("client CA", ca.pem().as_bytes()).unwrap();
    tls.set_client_ca(ClientAuth::None, cas).unwrap();
    assert!(expiry("client_ca").is_some_and(f64::is_nan));

    let log = tokio::fs::read_to_string(log.path()).await.expect("read");
    let warned: Vec<&str> = log.lines().filter(|l| l.contains("has expired")).collect();
    assert_eq!(warned.len(), 1, "{log}");
    assert!(warned[0].contains("CN=old"), "{log}");
    assert!(warned[0].contains("role=\"server\""), "{log}");
}
