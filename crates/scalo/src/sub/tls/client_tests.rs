// Project:   scalo
// File:      crates/scalo/src/sub/tls/client_tests.rs
// Purpose:   Client TLS tests: each trust choice, the pin and mutual TLS
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::PathBuf;
use std::sync::Arc;

use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConnection, NamedGroup, RootCertStore, ServerConfig, ServerConnection};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tempfile::TempDir;

use super::{ClientTls, TrustChoice, build_client_tls, read_certs};
use crate::crypto::{CryptoProfile, KeyShare};
use crate::tls::TlsError;
use crate::tls::profile::ProfileSettings;
use crate::tls::test_pki::{KEY_HEADER, Leaf, TestCa, pasted_key, pump};

/// The default profile with no exception.
fn default_profile() -> ProfileSettings {
    ProfileSettings::new(CryptoProfile::DEFAULT, KeyShare::Profile)
}

/// What building a client and running its handshake came to.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Connects,
    /// The handshake failed, or the build failed because nothing is trusted.
    Refused,
    /// The build failed with this error text.
    BuildFails(String),
}

/// A build failure whose error holds `text`.
fn build_fails(text: &str) -> Outcome {
    Outcome::BuildFails(text.to_string())
}

/// Whether `got` is `expected`, where a `BuildFails` expectation matches any
/// build error holding its text.
fn is(expected: &Outcome, got: &Outcome) -> bool {
    match (expected, got) {
        (Outcome::BuildFails(want), Outcome::BuildFails(have)) => have.contains(want.as_str()),
        _ => expected == got,
    }
}

/// Two CAs, a server certificate from each, and their files on disk.
struct Pki {
    dir: TempDir,
    ca_a: TestCa,
    server_a: Leaf,
    server_b: Leaf,
}

impl Pki {
    fn new() -> Self {
        let ca_a = TestCa::new("client test CA a");
        let ca_b = TestCa::new("client test CA b");
        let pki = Self {
            dir: TempDir::new().unwrap(),
            server_a: ca_a.server("server a"),
            server_b: ca_b.server("server b"),
            ca_a,
        };
        pki.write("ca_a.pem", &pki.ca_a.pem());
        pki.write("ca_b.pem", &ca_b.pem());
        pki.write("junk.pem", "not a certificate\n");
        pki
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn write(&self, name: &str, text: &str) -> PathBuf {
        let path = self.path(name);
        std::fs::write(&path, text).unwrap();
        path
    }
}

/// A server presenting `leaf`, asking for a client certificate from
/// `client_ca` when one is given.
fn server_config(leaf: &Leaf, client_ca: Option<&TestCa>) -> Arc<ServerConfig> {
    let builder = ServerConfig::builder_with_provider(default_profile().provider())
        .with_protocol_versions(&default_profile().versions())
        .unwrap();
    let builder = match client_ca {
        Some(ca) => {
            let mut roots = RootCertStore::empty();
            roots
                .add(CertificateDer::from_pem_slice(ca.pem().as_bytes()).unwrap())
                .unwrap();
            let verifier = WebPkiClientVerifier::builder_with_provider(
                Arc::new(roots),
                default_profile().provider(),
            )
            .build()
            .unwrap();
            builder.with_client_cert_verifier(verifier)
        }
        None => builder.with_no_client_auth(),
    };
    Arc::new(
        builder
            .with_single_cert(
                vec![leaf.der.clone()],
                PrivateKeyDer::from_pem_slice(leaf.key_pem.as_bytes()).unwrap(),
            )
            .unwrap(),
    )
}

/// Build a client from `tls` and run its handshake against `server`.
fn connect(tls: &ClientTls, server: Arc<ServerConfig>) -> Outcome {
    let config = match build_client_tls(tls) {
        Ok(config) => config,
        Err(TlsError::EmptyTrustStore) => return Outcome::Refused,
        Err(e) => return Outcome::BuildFails(e.to_string()),
    };
    let mut client =
        ClientConnection::new(config, ServerName::try_from("localhost").unwrap()).unwrap();
    let mut server = ServerConnection::new(server).unwrap();
    match pump(&mut client, &mut server) {
        Ok(()) => Outcome::Connects,
        Err(_) => Outcome::Refused,
    }
}

/// Each trust choice and the pin, against a server from the CA given and one
/// from a CA nothing names. The test CAs are in no OS store, so `native` and
/// `platform` with no CA file refuse both.
#[test]
fn each_trust_choice_trusts_what_it_names_and_nothing_else() {
    let pki = Pki::new();
    let ca_a = pki.path("ca_a.pem");
    let mut store = RootCertStore::empty();
    store.add_parsable_certificates(read_certs(&ca_a).unwrap());
    let in_memory = store.roots;
    let native = || ClientTls::new(TrustChoice::Native);
    let platform = || ClientTls::new(TrustChoice::Platform);
    let cases: Vec<(&str, ClientTls, &Leaf, Outcome)> = vec![
        (
            "native with the CA",
            native().with_ca(&ca_a),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "native with the CA, server from another CA",
            native().with_ca(&ca_a),
            &pki.server_b,
            Outcome::Refused,
        ),
        ("native alone", native(), &pki.server_a, Outcome::Refused),
        (
            "platform with the CA",
            platform().with_ca(&ca_a),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "platform with the CA, server from another CA",
            platform().with_ca(&ca_a),
            &pki.server_b,
            Outcome::Refused,
        ),
        (
            "platform alone",
            platform(),
            &pki.server_a,
            Outcome::Refused,
        ),
        (
            "the pin",
            ClientTls::pinned(&ca_a),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "the pin, server from another CA",
            ClientTls::pinned(&ca_a),
            &pki.server_b,
            Outcome::Refused,
        ),
        (
            "the pin over two CA files",
            ClientTls::pinned(pki.path("ca_b.pem")).with_ca(&ca_a),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "roots in memory alone",
            ClientTls::new(TrustChoice::Bundle).with_roots(in_memory.clone()),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "roots in memory alone, server from another CA",
            ClientTls::new(TrustChoice::Bundle).with_roots(in_memory.clone()),
            &pki.server_b,
            Outcome::Refused,
        ),
        (
            "roots in memory beside a CA file",
            ClientTls::pinned(pki.path("ca_b.pem")).with_roots(in_memory.clone()),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "roots in memory beside a CA file, server from the file's CA",
            ClientTls::pinned(pki.path("ca_b.pem")).with_roots(in_memory.clone()),
            &pki.server_b,
            Outcome::Connects,
        ),
        (
            "roots in memory beside the OS store, server from another CA",
            ClientTls::new(TrustChoice::Native).with_roots(in_memory.clone()),
            &pki.server_b,
            Outcome::Refused,
        ),
        (
            "roots in memory beside the OS store",
            ClientTls::new(TrustChoice::Native).with_roots(in_memory.clone()),
            &pki.server_a,
            Outcome::Connects,
        ),
        (
            "platform with roots in memory",
            platform().with_roots(in_memory),
            &pki.server_a,
            build_fails("takes no roots from memory"),
        ),
        (
            "a bundle with no CA file",
            ClientTls::new(TrustChoice::Bundle),
            &pki.server_a,
            Outcome::Refused,
        ),
        (
            "a CA file with no certificate",
            ClientTls::pinned(pki.path("junk.pem")),
            &pki.server_a,
            build_fails("no certificates parsed from"),
        ),
        (
            "a CA file that is not there",
            platform().with_ca(pki.path("missing.pem")),
            &pki.server_a,
            build_fails("missing.pem"),
        ),
        (
            "a CA path that is a directory",
            ClientTls::pinned(pki.dir.path()),
            &pki.server_a,
            build_fails("cannot read certificate file"),
        ),
    ];
    for (name, tls, leaf, expected) in cases {
        let got = connect(&tls, server_config(leaf, None));
        assert!(
            is(&expected, &got),
            "{name}: expected {expected:?}, got {got:?}"
        );
    }
}

/// `cert` and `key` as an identity held in memory.
fn pem(cert: &str, key: &str) -> crate::tls::ClientIdentityPem {
    crate::tls::ClientIdentityPem::new(cert, key.as_bytes().to_vec())
}

/// A server that asks for a client certificate from CA a, against each trust
/// choice presenting each kind of identity.
#[test]
fn mutual_tls_presents_the_identity_under_every_trust_choice() {
    let pki = Pki::new();
    let other_ca = TestCa::new("client test CA c");
    let good = pki.ca_a.client("client a");
    let foreign = other_ca.client("client c");
    let cert = pki.write("cert.pem", &good.cert_pem);
    let key = pki.write("key.pem", &good.key_pem);
    let both = pki.write("both.pem", &format!("{}{}", good.cert_pem, good.key_pem));
    let foreign_cert = pki.write("foreign_cert.pem", &foreign.cert_pem);
    let foreign_key = pki.write("foreign_key.pem", &foreign.key_pem);
    let ca_a = pki.path("ca_a.pem");

    for trust in [
        TrustChoice::Native,
        TrustChoice::Platform,
        TrustChoice::Bundle,
    ] {
        let base = || ClientTls::new(trust).with_ca(&ca_a);
        let cases: Vec<(&str, ClientTls, Outcome)> = vec![
            (
                "the identity",
                base().with_identity(&cert, &key),
                Outcome::Connects,
            ),
            (
                "certificate and key in one file",
                base().with_identity(&both, &both),
                Outcome::Connects,
            ),
            ("no identity", base(), Outcome::Refused),
            (
                "an identity from another CA",
                base().with_identity(&foreign_cert, &foreign_key),
                Outcome::Refused,
            ),
            (
                "a key that does not match the certificate",
                base().with_identity(&cert, &foreign_key),
                build_fails("client certificate"),
            ),
            (
                "a key file holding no key",
                base().with_identity(&cert, &cert),
                build_fails("client key"),
            ),
            (
                "a certificate file that is not there",
                base().with_identity(pki.path("gone.pem"), &key),
                build_fails("gone.pem"),
            ),
            (
                "the identity as PEM bytes",
                base().with_identity_pem(pem(&good.cert_pem, &good.key_pem)),
                Outcome::Connects,
            ),
            (
                "PEM bytes from another CA",
                base().with_identity_pem(pem(&foreign.cert_pem, &foreign.key_pem)),
                Outcome::Refused,
            ),
            (
                "PEM bytes holding no key",
                base().with_identity_pem(pem(&good.cert_pem, &good.cert_pem)),
                build_fails("client key"),
            ),
            (
                "PEM bytes holding no certificate",
                base().with_identity_pem(pem(&good.key_pem, &good.key_pem)),
                build_fails("holds no certificate"),
            ),
            (
                "files and PEM bytes both",
                base()
                    .with_identity(&cert, &key)
                    .with_identity_pem(pem(&good.cert_pem, &good.key_pem)),
                build_fails("not both"),
            ),
        ];
        for (name, tls, expected) in cases {
            let server = server_config(&pki.server_a, Some(&pki.ca_a));
            let got = connect(&tls, server);
            assert!(
                is(&expected, &got),
                "{trust} {name}: expected {expected:?}, got {got:?}"
            );
        }
    }
}

/// The profile reaches the built config under every trust choice: against a
/// standard server, cnsa2 agrees AES-256 and ML-KEM-1024, the first of its groups the server has.
#[test]
fn the_profile_applies_under_every_trust_choice() {
    let pki = Pki::new();
    for trust in [
        TrustChoice::Native,
        TrustChoice::Platform,
        TrustChoice::Bundle,
    ] {
        let tls = ClientTls::new(trust)
            .with_ca(pki.path("ca_a.pem"))
            .with_profile(CryptoProfile::Cnsa2);
        let config = build_client_tls(&tls).unwrap();
        let mut client =
            ClientConnection::new(config, ServerName::try_from("localhost").unwrap()).unwrap();
        let mut server = ServerConnection::new(server_config(&pki.server_a, None)).unwrap();
        pump(&mut client, &mut server).unwrap();
        assert_eq!(
            client.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3),
            "{trust}"
        );
        assert_eq!(
            client.negotiated_cipher_suite().map(|s| s.suite()),
            Some(rustls::CipherSuite::TLS13_AES_256_GCM_SHA384),
            "{trust}"
        );
        assert_eq!(
            client.negotiated_key_exchange_group().map(|g| g.name()),
            Some(rustls::NamedGroup::MLKEM1024),
            "{trust}"
        );
    }
}

/// Key pins under each trust choice: the pinned key connects, a leaf re-keyed
/// under the same CA is refused, and a pinned key still needs a trusted chain.
#[test]
fn a_key_pin_accepts_its_key_and_refuses_a_rekeyed_leaf() {
    let pki = Pki::new();
    let ca_a = pki.path("ca_a.pem");
    let rekeyed = pki.ca_a.server("server a");
    let pin_a = pki.server_a.pin();
    let pin_rekeyed = rekeyed.pin();
    assert_ne!(pin_a, pin_rekeyed, "a fresh key has a fresh pin");

    for trust in [
        TrustChoice::Native,
        TrustChoice::Platform,
        TrustChoice::Bundle,
    ] {
        let base = || ClientTls::new(trust).with_ca(&ca_a);
        let cases: Vec<(&str, ClientTls, &Leaf, Outcome)> = vec![
            ("no pin", base(), &rekeyed, Outcome::Connects),
            (
                "the key pinned",
                base().with_pin(pin_a),
                &pki.server_a,
                Outcome::Connects,
            ),
            (
                "the leaf re-keyed under the same CA",
                base().with_pin(pin_a),
                &rekeyed,
                Outcome::Refused,
            ),
            (
                "the re-keyed leaf beside the old pin",
                base().with_pin(pin_a).with_pin(pin_rekeyed),
                &rekeyed,
                Outcome::Connects,
            ),
            (
                "the key pinned, its chain not trusted",
                base().with_pin(pki.server_b.pin()),
                &pki.server_b,
                Outcome::Refused,
            ),
        ];
        for (name, tls, leaf, expected) in cases {
            let got = connect(&tls, server_config(leaf, None));
            assert!(
                is(&expected, &got),
                "{trust} {name}: expected {expected:?}, got {got:?}"
            );
        }
    }
}

/// Config spells the choices in lower case and refuses any other word.
#[test]
fn trust_choice_reads_its_three_names_and_refuses_others() {
    use serde::Deserialize;
    use serde::de::value::{Error, StrDeserializer};

    let read = |text: &str| {
        TrustChoice::deserialize(StrDeserializer::<Error>::new(text)).map_err(|e| e.to_string())
    };
    for choice in [
        TrustChoice::Native,
        TrustChoice::Platform,
        TrustChoice::Bundle,
    ] {
        assert_eq!(read(&choice.to_string()), Ok(choice));
    }
    for word in ["system", "Native", ""] {
        assert!(read(word).is_err(), "{word:?} must not parse");
    }
    assert_eq!(TrustChoice::default(), TrustChoice::Native);
}

/// A bundle keeps its certificates and skips a key and the text around them.
#[test]
fn a_bundle_file_yields_its_certificates_and_skips_the_rest() {
    let pki = Pki::new();
    let leaf = pki.ca_a.client("bundled");
    let path = pki.write(
        "mixed.pem",
        &format!(
            "comment line\n{}{}{}trailer\n",
            pki.ca_a.pem(),
            leaf.key_pem,
            leaf.cert_pem
        ),
    );
    let certs = read_certs(&path).unwrap();
    assert_eq!(certs.len(), 2, "the CA and the leaf, not the key");
}

/// The warning for a native root shows nothing a root file holds, nor a key
/// pasted where its path belongs, and names any other path.
#[test]
fn a_native_root_warning_shows_no_key_text() {
    let pki = Pki::new();
    let key = pki.write("key.pem", &pasted_key());
    let pasted = std::path::PathBuf::from(pasted_key());
    for (path, want) in [
        (key.as_path(), "malformed PEM"),
        (pasted.as_path(), "takes a file path"),
        (std::path::Path::new("/no/such/ca.pem"), "/no/such/ca.pem"),
    ] {
        let found = rustls_native_certs::load_certs_from_paths(Some(path), None);
        let shown = super::native_root_error(found.errors.first().expect(want));
        assert!(shown.contains(want), "{shown}");
        assert!(!shown.contains("c2VjcmV0"), "{shown}");
    }
}

/// With the OS root store empty, `native` with no CA file fails the build,
/// and the HTTP client's mode builds a config whose handshakes all fail as
/// untrusted. `SSL_CERT_FILE` replaces the OS store on every OS.
#[cfg(feature = "http")]
#[test]
fn an_empty_os_store_fails_the_build_or_refuses_every_server() {
    let pki = Pki::new();
    let empty = pki.write("empty.pem", "");
    temp_env::with_vars(
        [
            ("SSL_CERT_FILE", Some(empty.as_os_str())),
            ("SSL_CERT_DIR", None),
        ],
        || {
            let tls = ClientTls::new(TrustChoice::Native);
            let error = build_client_tls(&tls).unwrap_err();
            std::assert_matches!(error, TlsError::EmptyTrustStore);
            assert!(error.to_string().contains("SSL_CERT_FILE"), "{error}");
            let unset = temp_env::with_var("SSL_CERT_FILE", Some(""), || {
                build_client_tls(&tls).unwrap_err().to_string()
            });
            assert!(unset.contains("SSL_CERT_FILE is set"), "{unset}");
            let config = super::build_client_tls_with(&tls, super::NoRoots::RefuseEveryServer)
                .expect("built with no roots");
            let mut client =
                ClientConnection::new(config, ServerName::try_from("localhost").unwrap()).unwrap();
            let mut server = ServerConnection::new(server_config(&pki.server_a, None)).unwrap();
            assert_eq!(
                pump(&mut client, &mut server).err(),
                Some(rustls::Error::InvalidCertificate(
                    rustls::CertificateError::UnknownIssuer
                ))
            );
        },
    );
}

/// PEM text pasted into a path field is refused by the field's name, and no
/// part of it reaches the error.
#[test]
fn pasted_key_text_never_reaches_an_error() {
    const PASTED: &str = "-----BEGIN PRIVATE KEY-----\nc2VjcmV0\n-----END PRIVATE KEY-----";
    let pki = Pki::new();
    let good = pki.path("ca_a.pem");
    let bundle = || ClientTls::new(TrustChoice::Bundle).with_ca(&good);
    for (field, tls) in [
        (
            "ca_paths",
            ClientTls::new(TrustChoice::Bundle).with_ca(PASTED),
        ),
        (
            "ca_paths",
            ClientTls::new(TrustChoice::Native).with_ca("two\nlines"),
        ),
        (
            "ca_paths",
            ClientTls::new(TrustChoice::Platform).with_ca("two\rlines"),
        ),
        ("client_cert_path", bundle().with_identity(PASTED, &good)),
        ("client_key_path", bundle().with_identity(&good, PASTED)),
        (
            "client_key_path",
            bundle().with_identity(&good, PASTED.replace('\n', "")),
        ),
    ] {
        let error = build_client_tls(&tls).unwrap_err();
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(text.contains(field), "{text}");
            assert!(
                !text.contains("c2VjcmV0") && !text.contains("lines"),
                "{text}"
            );
        }
    }
}

/// A key whose line breaks were stripped is refused with none of its bytes in
/// the error, as text or as numbers.
#[test]
fn a_key_on_one_line_never_reaches_an_error() {
    let pki = Pki::new();
    let good = pki.path("ca_a.pem");
    let one_line = pki.server_a.key_pem.replace(['\r', '\n'], "");
    pki.write("one_line.pem", &one_line);
    let bundle = || ClientTls::new(TrustChoice::Bundle).with_ca(&good);
    let from_bytes = ClientTls {
        identity_pem: Some(pem(&pki.server_a.cert_pem, &one_line)),
        ..bundle()
    };
    let from_file = bundle().with_identity(&good, pki.path("one_line.pem"));
    // The key's first bytes, as text and as `Debug` prints a byte list.
    let body = &one_line.as_bytes()[KEY_HEADER.len()..][..8];
    let numbers = format!("{body:?}");
    let numbers = numbers.trim_matches(['[', ']']);
    for tls in [from_bytes, from_file] {
        let error = build_client_tls(&tls).unwrap_err();
        for text in [error.to_string(), format!("{error:?}")] {
            assert!(text.contains("client key"), "{text}");
            assert!(!text.contains(numbers), "{text}");
            assert!(!text.contains(str::from_utf8(body).unwrap()), "{text}");
        }
    }
}

/// Roots in memory add to the OS store and never replace it.
#[test]
fn roots_in_memory_keep_the_os_store() {
    let pki = Pki::new();
    let mut store = RootCertStore::empty();
    store.add_parsable_certificates(read_certs(&pki.path("ca_a.pem")).unwrap());
    let tls = ClientTls::new(TrustChoice::Native).with_roots(store.roots);
    temp_env::with_vars(
        [
            ("SSL_CERT_FILE", Some(pki.path("ca_b.pem").as_os_str())),
            ("SSL_CERT_DIR", None),
        ],
        || {
            for (name, server) in [("memory", &pki.server_a), ("OS store", &pki.server_b)] {
                let got = connect(&tls, server_config(server, None));
                assert!(is(&Outcome::Connects, &got), "{name}: {got:?}");
            }
        },
    );
}

/// The groups that the ClientHello in `record` has a key share for.
fn shares_in(record: &[u8]) -> Vec<NamedGroup> {
    let two = |at: usize| u16::from_be_bytes([record[at], record[at + 1]]);
    let len = |at: usize| usize::from(two(at));
    // Behind the headers of the record and the handshake, a version and a random.
    let mut at = 5 + 4 + 2 + 32;
    // The session's id, the suites and the compressions.
    at += 1 + usize::from(record[at]);
    at += 2 + len(at);
    at += 1 + usize::from(record[at]);
    let end = at + 2 + len(at);
    at += 2;
    let mut groups = Vec::new();
    while at < end {
        if two(at) == 51 {
            let mut share = at + 6;
            while share < at + 4 + len(at + 2) {
                groups.push(NamedGroup::from(two(share)));
                share += 4 + len(share + 2);
            }
        }
        at += 4 + len(at + 2);
    }
    groups
}

/// One share goes out, for the group last agreed with the server if there is one,
/// and `classical` never sends a post-quantum one.
#[test]
fn a_client_sends_one_key_share() {
    use NamedGroup::{MLKEM1024, X25519, secp384r1};
    use rustls::client::{ClientSessionMemoryCache, ClientSessionStore as _, Resumption};

    let pki = Pki::new();
    // `cnsa2` doesn't offer X25519.
    for (profile, after_x25519) in [
        (CryptoProfile::Cnsa2, secp384r1),
        (CryptoProfile::PublicWeb, X25519),
    ] {
        for (key_share, agreed, want) in [
            (KeyShare::Profile, None, MLKEM1024),
            (KeyShare::Profile, Some(secp384r1), secp384r1),
            (KeyShare::Classical, None, secp384r1),
            (KeyShare::Classical, Some(MLKEM1024), secp384r1),
            (KeyShare::Classical, Some(X25519), after_x25519),
        ] {
            let tls = ClientTls::pinned(pki.path("ca_a.pem"))
                .with_profile(profile)
                .with_key_share(key_share);
            let name = ServerName::try_from("localhost").unwrap();
            let mut config = Arc::unwrap_or_clone(build_client_tls(&tls).unwrap());
            if let Some(group) = agreed {
                let seen = ClientSessionMemoryCache::new(8);
                seen.set_kx_hint(name.clone(), group);
                config.resumption = Resumption::store(Arc::new(seen));
            }
            let mut client = ClientConnection::new(Arc::new(config), name).unwrap();
            let mut hello = Vec::new();
            client.write_tls(&mut hello).unwrap();
            let name = format!("{profile:?} {key_share:?} after {agreed:?}");
            assert_eq!(shares_in(&hello), [want], "{name}");
        }
    }
}

/// A connection named by a URL keeps its host and port and drops the
/// scheme, credentials and path, so none of them reach the log.
#[test]
fn a_connection_name_drops_credentials_and_path() {
    // (name given, name kept)
    let cases = [
        (
            "https://user:secret@api.example:8443/v1?token=x",
            "api.example:8443",
        ),
        ("https://collector:4318/v1/logs", "collector:4318"),
        ("https://gateway.example#frag", "gateway.example"),
        ("https://[::1]:443/", "[::1]:443"),
        ("grpc listener 0.0.0.0:6000", "grpc listener 0.0.0.0:6000"),
        ("https://svc:ab/cd@collector:4317/v1", "<not shown>"),
        ("https://svc:ab#cd@collector:4317/v1", "<not shown>"),
        ("https://svc:a@b/cd@collector:4317/v1", "<not shown>"),
        ("https:///collector/v1?token=x", "<not shown>"),
        ("user:secret@collector:4317", "<not shown>"),
        ("https:/hooks.example/secret?token=x", "<not shown>"),
        ("HTTPS:hooks.example/secret", "<not shown>"),
        (r"https:\\hooks.example\secret", "<not shown>"),
    ];
    for (name, want) in cases {
        let tls = ClientTls::default().with_connection(name);
        assert_eq!(tls.connection.as_deref(), Some(want), "{name}");
    }
}
