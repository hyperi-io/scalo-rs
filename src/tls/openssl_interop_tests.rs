// Project:   scalo
// File:      src/tls/openssl_interop_tests.rs
// Purpose:   The cnsa2 profile against OpenSSL on SecP384r1MLKEM1024, as client and server
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! scalo's SecP384r1MLKEM1024 against OpenSSL's, so both read the other's
//! shares and agree the same secret. OpenSSL has the group from 3.5, so each
//! test runs `openssl` from the pinned image the Kafka fixtures use, and the
//! host needs Docker but no `openssl`. `#[ignore]` for the Docker need:
//!
//! ```text
//! cargo nextest run --all-features --run-ignored only -E 'test(openssl_interop)'
//! ```

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::io::AsyncReadExt as _;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::test_pki::{TestCa, server_tls};
use super::{ClientTls, build_client_tls};
use crate::crypto::{CryptoProfile, TlsProfiles};
use crate::deployment::test_support::mirror_image;
use crate::transport::kafka::test_support::{OPENSSL_IMAGE, require_docker};

/// A port nothing listens on, for `openssl s_server`.
fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// `contents` written to `name` under `dir`.
fn file(dir: &Path, name: &str, contents: &str) -> String {
    let path = dir.join(name);
    std::fs::write(&path, contents).unwrap();
    path.to_string_lossy().into_owned()
}

/// Removes the named container on drop, so a failed test leaves no server running.
struct Container(String);

impl Drop for Container {
    fn drop(&mut self) {
        // Best effort: the container is already gone when `--rm` reaped it.
        drop(
            std::process::Command::new("docker")
                .args(["rm", "-f", &self.0])
                .output(),
        );
    }
}

/// The pinned OpenSSL image, pulled before a test starts its clock.
fn openssl_image() -> String {
    let image = mirror_image(OPENSSL_IMAGE);
    let pulled = std::process::Command::new("docker")
        .args(["pull", "--quiet", &image])
        .output()
        .unwrap();
    assert!(
        pulled.status.success(),
        "docker pull {image}: {}",
        String::from_utf8_lossy(&pulled.stderr)
    );
    image
}

/// `openssl` in `image` on the host network, with `dir` mounted read-only at
/// the same path, so host paths and 127.0.0.1 mean the same inside.
fn openssl(image: &str, dir: &Path, container: &Container) -> tokio::process::Command {
    let dir = dir.to_string_lossy();
    let mut command = tokio::process::Command::new("docker");
    command
        .args(["run", "--rm", "-i", "--name", &container.0])
        .args(["--network", "host", "-v", &format!("{dir}:{dir}:ro")])
        .args(["--entrypoint", "openssl", image]);
    command
}

/// A scalo client on cnsa2 agrees SecP384r1MLKEM1024 with `openssl s_server`
/// that offers it alone.
#[tokio::test]
#[ignore = "needs Docker: --run-ignored only -E 'test(openssl_interop)'"]
async fn openssl_interop_scalo_client_against_openssl_server() {
    if !require_docker() {
        return;
    }
    let image = openssl_image();
    let ca = TestCa::new("interop ca");
    let leaf = ca.server("openssl server");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = file(dir.path(), "ca.pem", &ca.pem());
    let cert = file(dir.path(), "cert.pem", &leaf.cert_pem);
    let key = file(dir.path(), "key.pem", &leaf.key_pem);
    let port = free_port();
    let container = Container(format!(
        "scalo-interop-s-server-{}-{port}",
        std::process::id()
    ));
    let _server = openssl(&image, dir.path(), &container)
        .args(["s_server", "-accept", &format!("127.0.0.1:{port}")])
        .args(["-cert", &cert, "-key", &key, "-tls1_3"])
        .args(["-groups", "SecP384r1MLKEM1024", "-quiet"])
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("docker on PATH");

    let config = build_client_tls(
        &ClientTls::pinned(&ca_file)
            .with_profile(CryptoProfile::Cnsa2)
            .with_profiles(TlsProfiles::default()),
    )
    .unwrap();
    let mut tcp = None;
    for _ in 0..600 {
        if let Ok(stream) = TcpStream::connect(("127.0.0.1", port)).await {
            tcp = Some(stream);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let tls = TlsConnector::from(config)
        .connect(
            rustls_pki_types::ServerName::try_from("localhost").unwrap(),
            tcp.expect("openssl s_server listens within 30 s"),
        )
        .await
        .unwrap();
    let group = tls.get_ref().1.negotiated_key_exchange_group().unwrap();
    assert!(
        super::hybrid::is_secp384r1mlkem1024(group.name()),
        "{:?}",
        group.name()
    );
}

/// `openssl s_client` offering SecP384r1MLKEM1024 alone agrees it with a
/// scalo server on cnsa2, and both ends report it.
#[tokio::test]
#[ignore = "needs Docker: --run-ignored only -E 'test(openssl_interop)'"]
async fn openssl_interop_openssl_client_against_scalo_server() {
    if !require_docker() {
        return;
    }
    let image = openssl_image();
    let ca = TestCa::new("interop ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = file(dir.path(), "ca.pem", &ca.pem());
    let (tls, _files) = server_tls(&ca, CryptoProfile::Cnsa2, &[]).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = tokio::spawn(async move {
        let (stream, peer) = listener.accept().await.unwrap();
        let mut stream = tls.accept(stream, Some(peer)).await.unwrap();
        let group = stream.get_ref().1.negotiated_key_exchange_group();
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest).await;
        group.map(|g| g.name())
    });

    let container = Container(format!(
        "scalo-interop-s-client-{}-{port}",
        std::process::id()
    ));
    let output = openssl(&image, dir.path(), &container)
        .args(["s_client", "-connect", &format!("127.0.0.1:{port}")])
        .args(["-servername", "localhost", "-tls1_3"])
        .args(["-groups", "SecP384r1MLKEM1024", "-CAfile", &ca_file])
        .args(["-verify_return_error", "-brief"])
        .stdin(Stdio::null())
        .output()
        .await
        .expect("docker on PATH");
    let printed = String::from_utf8_lossy(&output.stderr).into_owned()
        + &String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{printed}");
    assert!(
        printed.contains("Negotiated TLS1.3 group: SecP384r1MLKEM1024"),
        "{printed}"
    );
    let group = accepted.await.unwrap().unwrap();
    assert!(super::hybrid::is_secp384r1mlkem1024(group), "{group:?}");
}
