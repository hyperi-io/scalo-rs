// Project:   scalo
// File:      benches/tls_profiles.rs
// Purpose:   Criterion benchmarks for TLS handshake and bulk cost per profile, group, certificate and suite
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What each TLS profile costs: full handshakes per key-exchange group,
//! certificate type and profile, and bulk throughput per cipher suite.
//!
//! Client and server run in one thread over memory, so a result is CPU time
//! for both ends with no network. Resumption is off, so every handshake is a
//! full one. Bytes on the wire per handshake, and the median CPU time on each
//! side, print to stderr once per case.

use std::io::Read as _;
use std::io::Write as _;
use std::sync::Arc;
use std::time::{Duration, Instant};

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, SignatureAlgorithm,
};
use rustls::client::Resumption;
use rustls::crypto::aws_lc_rs::{cipher_suite as cs, kx_group as kx};
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::server::NoServerSessionStorage;
use rustls::{ClientConfig, Connection, RootCertStore, ServerConfig, SupportedCipherSuite};

use scalo::crypto::{CryptoProfile, KeyShare, TlsProfiles};
use scalo::tls::ProfileSettings;

/// A CA root and a `localhost` leaf signed by it, both on `algorithm`.
struct Pki {
    root: CertificateDer<'static>,
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
}

impl Pki {
    fn new(algorithm: &'static SignatureAlgorithm) -> Self {
        let mut ca = CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca.distinguished_name.push(DnType::CommonName, "bench ca");
        let issuer =
            CertifiedIssuer::self_signed(ca, KeyPair::generate_for(algorithm).unwrap()).unwrap();

        let leaf_key = KeyPair::generate_for(algorithm).unwrap();
        let leaf = CertificateParams::new(vec!["localhost".to_string()])
            .unwrap()
            .signed_by(&leaf_key, &issuer)
            .unwrap();
        Self {
            root: issuer.der().clone(),
            chain: vec![leaf.der().clone(), issuer.der().clone()],
            key: PrivateKeyDer::try_from(leaf_key.serialize_der()).unwrap(),
        }
    }
}

/// An aws-lc-rs provider offering only `suite` and `group`.
fn provider(
    suite: SupportedCipherSuite,
    group: &'static dyn SupportedKxGroup,
) -> Arc<CryptoProvider> {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.cipher_suites = vec![suite];
    provider.kx_groups = vec![group];
    Arc::new(provider)
}

/// TLS 1.3 client and server configs on `provider` with resumption off.
fn configs(provider: &Arc<CryptoProvider>, pki: &Pki) -> (Arc<ClientConfig>, Arc<ServerConfig>) {
    let mut roots = RootCertStore::empty();
    roots.add(pki.root.clone()).unwrap();
    let mut client = ClientConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.resumption = Resumption::disabled();

    let mut server = ServerConfig::builder_with_provider(Arc::clone(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(pki.chain.clone(), pki.key.clone_key())
        .unwrap();
    server.session_storage = Arc::new(NoServerSessionStorage {});
    server.send_tls13_tickets = 0;
    (Arc::new(client), Arc::new(server))
}

/// Move every pending record from `from` to `to`, returning the bytes moved.
fn transfer(from: &mut Connection, to: &mut Connection, wire: &mut Vec<u8>) -> usize {
    let mut moved = 0;
    while from.wants_write() {
        wire.clear();
        from.write_tls(wire).unwrap();
        moved += wire.len();
        let mut pending: &[u8] = wire;
        while !pending.is_empty() {
            to.read_tls(&mut pending).unwrap();
            to.process_new_packets().unwrap();
        }
    }
    moved
}

/// A connected client and server, and the bytes their handshake took.
fn connect(
    client: &Arc<ClientConfig>,
    server: &Arc<ServerConfig>,
) -> (Connection, Connection, usize) {
    let name = ServerName::try_from("localhost").unwrap();
    let mut c =
        Connection::Client(rustls::ClientConnection::new(Arc::clone(client), name).unwrap());
    let mut s = Connection::Server(rustls::ServerConnection::new(Arc::clone(server)).unwrap());
    let mut wire = Vec::with_capacity(32 * 1024);
    let mut bytes = 0;
    while c.is_handshaking() || s.is_handshaking() {
        let sent = transfer(&mut c, &mut s, &mut wire) + transfer(&mut s, &mut c, &mut wire);
        assert!(sent > 0, "handshake stalled");
        bytes += sent;
    }
    (c, s, bytes)
}

/// Time spent on each side of one handshake.
#[derive(Default)]
struct Split {
    client: Duration,
    server: Duration,
}

impl Split {
    fn add(&mut self, side: &Connection, took: Duration) {
        match side {
            Connection::Client(_) => self.client += took,
            Connection::Server(_) => self.server += took,
        }
    }
}

/// As [`transfer`], with each call's time charged to the side that ran it.
fn transfer_split(
    from: &mut Connection,
    to: &mut Connection,
    wire: &mut Vec<u8>,
    split: &mut Split,
) {
    while from.wants_write() {
        wire.clear();
        let start = Instant::now();
        from.write_tls(wire).unwrap();
        split.add(from, start.elapsed());
        let start = Instant::now();
        let mut pending: &[u8] = wire;
        while !pending.is_empty() {
            to.read_tls(&mut pending).unwrap();
            to.process_new_packets().unwrap();
        }
        split.add(to, start.elapsed());
    }
}

/// One handshake's time on each side. Nothing blocks in one thread over
/// memory, so each side's time is its CPU time.
fn connect_split(client: &Arc<ClientConfig>, server: &Arc<ServerConfig>) -> Split {
    let mut split = Split::default();
    let name = ServerName::try_from("localhost").unwrap();
    let start = Instant::now();
    let mut c =
        Connection::Client(rustls::ClientConnection::new(Arc::clone(client), name).unwrap());
    split.client += start.elapsed();
    let start = Instant::now();
    let mut s = Connection::Server(rustls::ServerConnection::new(Arc::clone(server)).unwrap());
    split.server += start.elapsed();
    let mut wire = Vec::with_capacity(32 * 1024);
    while c.is_handshaking() || s.is_handshaking() {
        transfer_split(&mut c, &mut s, &mut wire, &mut split);
        transfer_split(&mut s, &mut c, &mut wire, &mut split);
    }
    split
}

/// Handshakes timed per side for each printed median.
const SPLIT_RUNS: usize = 2_000;

/// The median server and client time over [`SPLIT_RUNS`] handshakes.
fn median_split(client: &Arc<ClientConfig>, server: &Arc<ServerConfig>) -> (Duration, Duration) {
    let (mut clients, mut servers): (Vec<Duration>, Vec<Duration>) = (0..SPLIT_RUNS)
        .map(|_| {
            let split = connect_split(client, server);
            (split.client, split.server)
        })
        .unzip();
    clients.sort_unstable();
    servers.sort_unstable();
    (servers[SPLIT_RUNS / 2], clients[SPLIT_RUNS / 2])
}

/// One named client and server pair to time.
type Case = (String, Arc<ClientConfig>, Arc<ServerConfig>);

fn bench_handshakes(c: &mut Criterion, group_name: &str, cases: &[Case]) {
    let mut group = c.benchmark_group(group_name);
    group.throughput(Throughput::Elements(1));
    for (name, client, server) in cases {
        let (_, _, bytes) = connect(client, server);
        eprintln!("{group_name}/{name}: {bytes} bytes on the wire per handshake");
        let (server_cpu, client_cpu) = median_split(client, server);
        eprintln!(
            "{group_name}/{name}: server {} us, client {} us CPU per handshake (median of {SPLIT_RUNS})",
            server_cpu.as_micros(),
            client_cpu.as_micros()
        );
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter(|| std::hint::black_box(connect(client, server)));
        });
    }
    group.finish();
}

const GROUPS: [(&str, &dyn SupportedKxGroup); 6] = [
    ("X25519MLKEM768", kx::X25519MLKEM768),
    ("SecP256r1MLKEM768", kx::SECP256R1MLKEM768),
    ("MLKEM1024", kx::MLKEM1024),
    ("P-384", kx::SECP384R1),
    ("P-256", kx::SECP256R1),
    ("X25519", kx::X25519),
];

const CERTS: [(&str, &SignatureAlgorithm); 3] = [
    ("ECDSA-P256", &rcgen::PKCS_ECDSA_P256_SHA256),
    ("ECDSA-P384", &rcgen::PKCS_ECDSA_P384_SHA384),
    ("ML-DSA-87", &rcgen::PKCS_ML_DSA_87),
];

const SUITES: [(&str, SupportedCipherSuite); 3] = [
    ("AES-256-GCM", cs::TLS13_AES_256_GCM_SHA384),
    ("AES-128-GCM", cs::TLS13_AES_128_GCM_SHA256),
    ("ChaCha20-Poly1305", cs::TLS13_CHACHA20_POLY1305_SHA256),
];

/// Each key-exchange group on an ECDSA P-384 certificate and AES-256-GCM.
fn by_group(c: &mut Criterion) {
    let pki = Pki::new(&rcgen::PKCS_ECDSA_P384_SHA384);
    let cases: Vec<Case> = GROUPS
        .iter()
        .map(|(name, group)| {
            let (client, server) = configs(&provider(cs::TLS13_AES_256_GCM_SHA384, *group), &pki);
            ((*name).to_string(), client, server)
        })
        .collect();
    bench_handshakes(c, "tls_handshake_group", &cases);
}

/// Each certificate type on X25519MLKEM768 and AES-256-GCM.
fn by_cert(c: &mut Criterion) {
    let tls = provider(cs::TLS13_AES_256_GCM_SHA384, kx::X25519MLKEM768);
    let cases: Vec<Case> = CERTS
        .iter()
        .map(|(name, algorithm)| {
            let (client, server) = configs(&tls, &Pki::new(algorithm));
            ((*name).to_string(), client, server)
        })
        .collect();
    bench_handshakes(c, "tls_handshake_cert", &cases);
}

/// Each scalo profile as shipped, on an ECDSA P-384 certificate, or ML-DSA-87
/// for cnsa2-strict, which refuses every other certificate.
fn by_profile(c: &mut Criterion) {
    let p384 = Pki::new(&rcgen::PKCS_ECDSA_P384_SHA384);
    let ml_dsa = Pki::new(&rcgen::PKCS_ML_DSA_87);
    let cases: Vec<Case> = CryptoProfile::ALL
        .iter()
        .map(|profile| {
            let settings =
                ProfileSettings::new(*profile, &TlsProfiles::default(), KeyShare::Profile);
            let pki = if *profile == CryptoProfile::Cnsa2Strict {
                &ml_dsa
            } else {
                &p384
            };
            let (client, server) = configs(&settings.provider(), pki);
            (profile.as_str().to_string(), client, server)
        })
        .collect();
    bench_handshakes(c, "tls_handshake_profile", &cases);
}

/// 1 MiB from client to server per iteration, per TLS 1.3 suite, sent in
/// full-size records.
fn bulk(c: &mut Criterion) {
    const PAYLOAD: usize = 1024 * 1024;
    // TLS's largest record, which also stays under rustls's received-plaintext limit.
    const RECORD: usize = 16 * 1024;
    let pki = Pki::new(&rcgen::PKCS_ECDSA_P384_SHA384);
    let record = vec![0x5a_u8; RECORD];
    let mut sink = vec![0_u8; RECORD];
    let mut group = c.benchmark_group("tls_bulk");
    group.throughput(Throughput::Bytes(PAYLOAD as u64));
    for (name, suite) in SUITES {
        let (client, server) = configs(&provider(suite, kx::X25519MLKEM768), &pki);
        let (mut tx, mut rx, _) = connect(&client, &server);
        let mut wire = Vec::with_capacity(2 * RECORD);
        group.bench_function(BenchmarkId::from_parameter(name), |b| {
            b.iter(|| {
                for _ in 0..PAYLOAD / RECORD {
                    tx.writer().write_all(&record).unwrap();
                    transfer(&mut tx, &mut rx, &mut wire);
                    rx.reader().read_exact(&mut sink).unwrap();
                }
            });
        });
    }
    group.finish();
}

criterion_group!(benches, by_group, by_cert, by_profile, bulk);
criterion_main!(benches);
