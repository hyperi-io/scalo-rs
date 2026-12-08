// Project:   scalo
// File:      src/tls/matrix_tests.rs
// Purpose:   Profile and exception handshake matrix: scalo client against scalo or rustls server
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each profile against each server it meets, each built through the one
//! builder on each side, and each exception axis letting through a peer the
//! profile refuses.

use std::sync::Arc;

use rustls::{CipherSuite as C, ClientConnection, NamedGroup as G, ServerConnection};
use rustls_pki_types::ServerName;
use rustls_pki_types::pem::PemObject;

use super::test_pki::{Agreed, Leaf, TestCa, pump, server_tls, server_tls_on};
use super::{ClientAuth, ClientTls, TlsFailure, build_client_tls};
use crate::crypto::{CryptoProfile, ExceptionAxis, TlsException};

/// What a client's handshake came to: what it agreed, or why it failed.
type Outcome = Result<Agreed, Option<TlsFailure>>;

/// Run `client`'s handshake against `server` in memory.
fn handshake(client: &ClientTls, server: Arc<rustls::ServerConfig>) -> Outcome {
    let settings = client.profile_settings().unwrap();
    let config = build_client_tls(client).unwrap();
    let mut client =
        ClientConnection::new(config, ServerName::try_from("localhost").unwrap()).unwrap();
    let mut server = ServerConnection::new(server).unwrap();
    match pump(&mut client, &mut server) {
        Ok(()) => Ok(Agreed::of(&client)),
        Err(e) => {
            // The client's own error names the failure: the server's arrives as an alert.
            let mut sink = Vec::new();
            while server.wants_write() {
                server.write_tls(&mut sink).unwrap();
            }
            let mut rd: &[u8] = &sink;
            while !rd.is_empty() && client.read_tls(&mut rd).is_ok() {}
            let seen = client.process_new_packets().err().unwrap_or(e);
            Err(TlsFailure::of(&seen, &settings))
        }
    }
}

fn client(ca: &std::path::Path, profile: CryptoProfile) -> ClientTls {
    ClientTls::pinned(ca).with_profile(profile)
}

/// A rustls server on its default provider presenting `leaf` on `versions`.
fn plain_server(
    leaf: &Leaf,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> Arc<rustls::ServerConfig> {
    let config = rustls::ServerConfig::builder_with_provider(
        rustls::crypto::aws_lc_rs::default_provider().into(),
    )
    .with_protocol_versions(versions)
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![leaf.der.clone()],
        rustls_pki_types::PrivateKeyDer::from_pem_slice(leaf.key_pem.as_bytes()).unwrap(),
    )
    .unwrap();
    Arc::new(config)
}

/// `ca`'s certificate in a file under `dir`.
async fn ca_file(dir: &tempfile::TempDir, ca: &TestCa, name: &str) -> std::path::PathBuf {
    let path = dir.path().join(name);
    tokio::fs::write(&path, ca.pem()).await.unwrap();
    path
}

/// A cnsa2 client and a cnsa2 server on a P-384 chain agree TLS 1.3,
/// AES-256-GCM and ML-KEM-1024.
#[tokio::test]
async fn a_cnsa2_client_agrees_ml_kem_1024_with_a_cnsa2_server() {
    let ca = TestCa::new("matrix ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = ca_file(&dir, &ca, "ca.pem").await;
    let (server, _files) = server_tls(&ca, CryptoProfile::Cnsa2, &[]).await;
    assert_eq!(
        handshake(
            &client(&ca_file, CryptoProfile::Cnsa2),
            server.server_config()
        ),
        Ok(Agreed::tls13(C::TLS13_AES_256_GCM_SHA384, G::MLKEM1024))
    );
}

/// A cnsa2 client agrees SecP384r1MLKEM1024 with a scalo server whose only
/// group is the hybrid, as a Go 1.26 or OpenSSL 3.5 peer offers it.
#[tokio::test]
async fn cnsa2_agrees_the_hybrid_with_a_peer_that_has_only_it() {
    let ca = TestCa::new("hybrid ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = ca_file(&dir, &ca, "ca.pem").await;
    let leaf = ca.server("hybrid");
    let mut provider = Arc::unwrap_or_clone(
        super::ProfileSettings::new(CryptoProfile::Cnsa2, crate::crypto::KeyShare::Profile)
            .provider(),
    );
    provider.kx_groups = vec![super::hybrid::SECP384R1MLKEM1024];
    let server = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der.clone()],
            rustls_pki_types::PrivateKeyDer::from_pem_slice(leaf.key_pem.as_bytes()).unwrap(),
        )
        .unwrap();

    assert_eq!(
        handshake(&client(&ca_file, CryptoProfile::Cnsa2), Arc::new(server)),
        Ok(Agreed::tls13(
            C::TLS13_AES_256_GCM_SHA384,
            super::hybrid::name()
        ))
    );
}

/// An ML-DSA-87 CA and server certificate carry a handshake between a scalo
/// client and server on cnsa2-strict, which agree ML-KEM-1024 and AES-256. A
/// cnsa2 client agrees the same, and cnsa2-strict refuses a P-384 server.
#[tokio::test]
async fn cnsa2_strict_handshakes_on_an_ml_dsa_87_chain() {
    use CryptoProfile::{Cnsa2, Cnsa2Strict};

    let mlkem1024 = || -> Outcome { Ok(Agreed::tls13(C::TLS13_AES_256_GCM_SHA384, G::MLKEM1024)) };
    let ml_dsa = TestCa::ml_dsa_87("ml-dsa-87 ca");
    let p384 = TestCa::new("p384 ca");
    let dir = tempfile::tempdir().unwrap();
    let ml_dsa_file = ca_file(&dir, &ml_dsa, "ml-dsa.pem").await;
    let p384_file = ca_file(&dir, &p384, "p384.pem").await;
    let leaf = ml_dsa.server_ml_dsa_87("ml-dsa-87 front");
    let (strict, _files) = server_tls_on(&ml_dsa, &leaf, Cnsa2Strict, &[], ClientAuth::None).await;
    let (cnsa2, _p384_files) = server_tls(&p384, Cnsa2, &[]).await;

    let refused = Err(Some(TlsFailure::NoSharedParameters {
        profile: Cnsa2Strict,
        axis: None,
    }));
    let cases: [(CryptoProfile, &std::path::Path, &super::ServerTls, Outcome); 3] = [
        (Cnsa2Strict, &ml_dsa_file, &strict, mlkem1024()),
        (Cnsa2, &ml_dsa_file, &strict, mlkem1024()),
        (Cnsa2Strict, &p384_file, &cnsa2, refused),
    ];
    for (client_profile, ca_file, server, want) in cases {
        let got = handshake(&client(ca_file, client_profile), server.server_config());
        assert_eq!(got, want, "{client_profile} client, {}", ca_file.display());
    }
}

/// `signatures: public_pki` lets a cnsa2 client verify an RSA-2048 chain and
/// a P-256 chain, as a public CA issues them, and cnsa2 refuses both without
/// it.
#[tokio::test]
async fn public_pki_verifies_rsa_2048_and_p256_chains() {
    let public_pki =
        TlsException::new("public-ca", "the API has a public CA chain").signatures(["public_pki"]);
    let dir = tempfile::tempdir().unwrap();
    for (name, ca) in [
        ("rsa-2048", TestCa::rsa_2048("rsa-2048 ca")),
        ("p-256", TestCa::p256("p-256 ca")),
    ] {
        let ca_file = ca_file(&dir, &ca, &format!("{name}.pem")).await;
        let server = plain_server(&ca.server(name), &[&rustls::version::TLS13]);

        let refused = handshake(&client(&ca_file, CryptoProfile::Cnsa2), Arc::clone(&server));
        assert_eq!(
            refused,
            Err(Some(TlsFailure::NoSharedParameters {
                profile: CryptoProfile::Cnsa2,
                axis: None,
            })),
            "{name} without the exception"
        );
        let widened = client(&ca_file, CryptoProfile::Cnsa2).with_exception(public_pki.clone());
        assert_eq!(
            handshake(&widened, server),
            Ok(Agreed::tls13(C::TLS13_AES_256_GCM_SHA384, G::secp384r1)),
            "{name} with public_pki"
        );
    }
}

/// A TLS 1.2-only server is refused by a cnsa2 client with the typed error
/// that names `versions: tls12`, and agreed with once the connection's
/// exception adds it, on the preset's TLS 1.2 suite and P-384.
#[tokio::test]
async fn a_tls12_server_is_reached_only_with_the_tls12_exception() {
    let ca = TestCa::new("tls12 ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = ca_file(&dir, &ca, "ca.pem").await;
    let server = plain_server(&ca.server("tls12"), &[&rustls::version::TLS12]);

    let refused = handshake(&client(&ca_file, CryptoProfile::Cnsa2), Arc::clone(&server));
    let failure = refused.expect_err("cnsa2 is TLS 1.3 only");
    assert_eq!(
        failure.as_ref().map(ToString::to_string).as_deref(),
        Some(
            "the peer has no TLS 1.3, which profile cnsa2 needs: add `versions: tls12` in this \
             connection's TLS exception"
        )
    );

    let tls12 = TlsException::new("old-api", "the server has only TLS 1.2").versions(["tls12"]);
    let agreed = handshake(
        &client(&ca_file, CryptoProfile::Cnsa2).with_exception(tls12),
        server,
    );
    assert_eq!(
        agreed,
        Ok(Agreed {
            version: Some(rustls::ProtocolVersion::TLSv1_2),
            suite: Some(C::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384),
            group: Some(G::secp384r1),
        })
    );
}

/// A scalo listener on cnsa2 refuses a TLS 1.2-only client, and takes it once
/// the listener's exception adds `versions: tls12`.
#[tokio::test]
async fn a_cnsa2_listener_takes_tls12_only_with_the_tls12_exception() {
    let ca = TestCa::new("server tls12 ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = ca_file(&dir, &ca, "ca.pem").await;
    let tls12_client = || {
        let mut roots = rustls::RootCertStore::empty();
        roots.add_parsable_certificates(super::client::read_certs(&ca_file).unwrap());
        Arc::new(
            rustls::ClientConfig::builder_with_provider(
                rustls::crypto::aws_lc_rs::default_provider().into(),
            )
            .with_protocol_versions(&[&rustls::version::TLS12])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
        )
    };

    let leaf = ca.server("cnsa2 server");
    let (cert, key) = (dir.path().join("cert.pem"), dir.path().join("key.pem"));
    tokio::fs::write(&cert, &leaf.cert_pem).await.unwrap();
    tokio::fs::write(&key, &leaf.key_pem).await.unwrap();
    let tls12 = TlsException::new("old-agent", "the agent has only TLS 1.2").versions(["tls12"]);
    for exception in [None, Some(tls12)] {
        let config = super::ServerTlsConfig {
            reload_interval_secs: 0,
            exception: exception.clone(),
            ..super::ServerTlsConfig::from_files(cert.clone(), key.clone())
        };
        let server = super::ServerTls::load(&config).await.unwrap();
        let mut client =
            ClientConnection::new(tls12_client(), ServerName::try_from("localhost").unwrap())
                .unwrap();
        let mut conn = ServerConnection::new(server.server_config()).unwrap();
        let result = pump(&mut client, &mut conn);
        assert_eq!(
            result.is_ok(),
            exception.is_some(),
            "{exception:?}: {result:?}"
        );
        if exception.is_some() {
            assert_eq!(
                conn.protocol_version(),
                Some(rustls::ProtocolVersion::TLSv1_2)
            );
        }
    }
}

/// The ciphers and groups axes each take one entry that lets through a peer
/// with only that suite or group, which cnsa2 refuses without it.
#[tokio::test]
async fn each_axis_lets_through_the_peer_it_names() {
    use rustls::crypto::aws_lc_rs::{cipher_suite as cs, kx_group as kx};

    let ca = TestCa::new("axis ca");
    let dir = tempfile::tempdir().unwrap();
    let ca_file = ca_file(&dir, &ca, "ca.pem").await;
    let leaf = ca.server("axis");
    let only = |suite, group| {
        let mut provider = rustls::crypto::aws_lc_rs::default_provider();
        provider.cipher_suites = vec![suite];
        provider.kx_groups = vec![group];
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![leaf.der.clone()],
                rustls_pki_types::PrivateKeyDer::from_pem_slice(leaf.key_pem.as_bytes()).unwrap(),
            )
            .unwrap();
        Arc::new(config)
    };
    let base = || TlsException::new("peer", "the peer lacks the profile's choice");
    // (axis, a server with one suite and one group, the exception that reaches it, what it agrees)
    let cases = [
        (
            ExceptionAxis::Ciphers,
            only(cs::TLS13_AES_128_GCM_SHA256, kx::SECP384R1),
            base().ciphers(["TLS_AES_128_GCM_SHA256"]),
            Agreed::tls13(C::TLS13_AES_128_GCM_SHA256, G::secp384r1),
        ),
        (
            ExceptionAxis::Groups,
            only(cs::TLS13_AES_256_GCM_SHA384, kx::X25519),
            base().groups(["x25519"]),
            Agreed::tls13(C::TLS13_AES_256_GCM_SHA384, G::X25519),
        ),
    ];
    for (axis, server, exception, agreed) in cases {
        let plain = client(&ca_file, CryptoProfile::Cnsa2);
        assert_eq!(
            handshake(&plain, Arc::clone(&server)),
            Err(Some(TlsFailure::NoSharedParameters {
                profile: CryptoProfile::Cnsa2,
                axis: None,
            })),
            "{axis} without"
        );
        assert_eq!(
            handshake(&plain.with_exception(exception), server),
            Ok(agreed),
            "{axis} with"
        );
    }
}
