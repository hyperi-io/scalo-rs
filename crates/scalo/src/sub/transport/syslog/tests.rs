// Project:   scalo
// File:      crates/scalo/src/sub/transport/syslog/tests.rs
// Purpose:   Syslog transport tests against local receivers and a RELP peer
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::Notify;

use super::relp::{encode_frame, parse_frame};
use super::*;
use crate::framing::{DecodeLimits, Frame, StreamDecoder};
use crate::tls::test_pki::{TestCa, write};
use crate::tls::{ClientAuth, ClientTlsConfig, ServerTls, ServerTlsConfig, SpkiPin, TrustChoice};

/// 2026-10-11T22:14:15.003Z
const WHEN: i64 = 1_791_756_855_003;
const STAMP: &str = "2026-10-11T22:14:15.003000Z";

fn record(payload: &str) -> Record {
    Record {
        payload: Bytes::from(payload.to_string()),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: Some(WHEN),
            format: PayloadFormat::Json,
        },
    }
}

fn records(payloads: &[&str]) -> Vec<Record> {
    payloads.iter().map(|p| record(p)).collect()
}

/// The RFC 5424 message the test config writes for `payload`.
fn message(payload: &str) -> String {
    format!("<14>1 {STAMP} host1 app 42 - - {payload}")
}

fn config(address: SocketAddr, protocol: SyslogProtocol) -> SyslogConfig {
    SyslogConfig {
        hostname: Some("host1".into()),
        app_name: Some("app".into()),
        proc_id: Some("42".into()),
        connect_timeout_ms: 2_000,
        send_timeout_ms: 5_000,
        ..SyslogConfig::new(address.to_string(), protocol)
    }
}

// ---------------------------------------------------------------------------
// Receivers
// ---------------------------------------------------------------------------

trait Conn: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Conn for T {}

/// What a stream receiver does with each connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StreamMode {
    /// Read until the sender closes, or `close` is notified.
    Keep,
    /// Close as soon as the first bytes arrive, leaving the rest unread.
    CloseOnFirstRead,
}

/// A TCP or TLS receiver keeping the bytes of each connection.
struct StreamPeer {
    addr: SocketAddr,
    received: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    /// Closes the open connection.
    close: Arc<Notify>,
    /// Notified once a connection is dropped.
    closed: Arc<Notify>,
}

impl StreamPeer {
    async fn start(tls: Option<ServerTls>, mode: StreamMode) -> Self {
        Self::start_on("127.0.0.1:0".parse().unwrap(), tls, mode).await
    }

    async fn start_on(bind: SocketAddr, tls: Option<ServerTls>, mode: StreamMode) -> Self {
        let listener = TcpListener::bind(bind).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let close = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let (store, on_close, on_closed) = (received.clone(), close.clone(), closed.clone());
        tokio::spawn(async move {
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut conn: Box<dyn Conn> = match &tls {
                    None => Box::new(tcp),
                    Some(tls) => match tls.accept(tcp, None).await {
                        Ok(stream) => Box::new(stream),
                        Err(_) => continue,
                    },
                };
                let index = {
                    let mut all = store.lock().unwrap();
                    all.push(Vec::new());
                    all.len() - 1
                };
                let mut buf = vec![0u8; 64 * 1024];
                loop {
                    tokio::select! {
                        read = conn.read(&mut buf) => match read {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                store.lock().unwrap()[index].extend_from_slice(&buf[..n]);
                                if mode == StreamMode::CloseOnFirstRead {
                                    break;
                                }
                            }
                        },
                        () = on_close.notified() => break,
                    }
                }
                drop(conn);
                on_closed.notify_one();
            }
        });
        Self {
            addr,
            received,
            close,
            closed,
        }
    }

    /// Wait until `count` messages arrived over all connections, decoded with
    /// `framing`, and return them by connection.
    async fn messages(&self, framing: SyslogFraming, count: usize) -> Vec<Vec<String>> {
        let until = Instant::now() + Duration::from_secs(5);
        loop {
            let decoded: Vec<Vec<String>> = self
                .received
                .lock()
                .unwrap()
                .iter()
                .map(|bytes| decode(framing, bytes))
                .collect();
            if decoded.iter().map(Vec::len).sum::<usize>() >= count || Instant::now() > until {
                return decoded;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// The messages in one connection's bytes, decoded by scalo's stream framing.
fn decode(framing: SyslogFraming, bytes: &[u8]) -> Vec<String> {
    let framing: Arc<dyn Framing> = match framing {
        SyslogFraming::OctetCounting => Arc::new(OctetCounting::default()),
        SyslogFraming::Lf => Arc::new(Lf),
    };
    let mut decoder = StreamDecoder::new(framing, DecodeLimits::UNBOUNDED);
    decoder.push(bytes);
    decoder.finish();
    let mut out = Vec::new();
    while let Some(frame) = decoder.next_frame().unwrap() {
        if let Frame::Record(record) = frame {
            out.push(String::from_utf8(record.to_vec()).unwrap());
        }
    }
    out
}

/// How the RELP test peer answers.
#[derive(Debug, Clone, Copy)]
enum RelpMode {
    /// `200 OK` to every message.
    AckAll,
    /// `500` to a message holding this text, `200` otherwise.
    Nack(&'static str),
    /// On the first connection, answer `answered` messages, read `read` in
    /// all, then close. Later connections answer everything.
    DropFirst { read: usize, answered: usize },
    /// Answer `batch` messages, then send `serverclose` and close.
    ServerClose { batch: usize },
    /// Take the session, never answer a message.
    Silent,
}

/// A RELP receiver keeping each connection's messages.
struct RelpPeer {
    addr: SocketAddr,
    received: Arc<std::sync::Mutex<Vec<Vec<String>>>>,
}

impl RelpPeer {
    async fn start(tls: Option<ServerTls>, mode: RelpMode) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let store = received.clone();
        tokio::spawn(async move {
            let mut connection = 0usize;
            loop {
                let (tcp, _) = listener.accept().await.unwrap();
                let conn: Box<dyn Conn> = match &tls {
                    None => Box::new(tcp),
                    Some(tls) => match tls.accept(tcp, None).await {
                        Ok(stream) => Box::new(stream),
                        Err(_) => continue,
                    },
                };
                let index = {
                    let mut all = store.lock().unwrap();
                    all.push(Vec::new());
                    all.len() - 1
                };
                relp_session(conn, mode, connection == 0, index, store.clone()).await;
                connection += 1;
            }
        });
        Self { addr, received }
    }

    fn messages(&self) -> Vec<Vec<String>> {
        self.received.lock().unwrap().clone()
    }
}

async fn relp_session(
    mut conn: Box<dyn Conn>,
    mode: RelpMode,
    first: bool,
    index: usize,
    store: Arc<std::sync::Mutex<Vec<Vec<String>>>>,
) {
    let mut inbound = Vec::new();
    let mut buf = vec![0u8; 64 * 1024];
    let mut messages = 0usize;
    loop {
        let (frame, len) = loop {
            if let Some(found) = parse_frame(&inbound).unwrap() {
                break found;
            }
            match conn.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => inbound.extend_from_slice(&buf[..n]),
            }
        };
        inbound.drain(..len);
        let mut out = Vec::new();
        match frame.command.as_str() {
            "open" => encode_frame(
                frame.txnr,
                "rsp",
                b"200 OK\nrelp_version=0\nrelp_software=test\ncommands=syslog",
                &mut out,
            ),
            "close" => {
                encode_frame(frame.txnr, "rsp", b"", &mut out);
                let _ = conn.write_all(&out).await;
                return;
            }
            "syslog" => {
                messages += 1;
                let text = String::from_utf8(frame.data).unwrap();
                store.lock().unwrap()[index].push(text.clone());
                let answer: Option<&[u8]> = match mode {
                    RelpMode::Nack(marker) if text.contains(marker) => Some(b"500 refused"),
                    RelpMode::DropFirst { read, answered } if first => {
                        if messages == read {
                            return;
                        }
                        (messages <= answered).then_some(b"200 OK")
                    }
                    RelpMode::Silent => None,
                    RelpMode::AckAll
                    | RelpMode::ServerClose { .. }
                    | RelpMode::Nack(_)
                    | RelpMode::DropFirst { .. } => Some(b"200 OK"),
                };
                if let Some(answer) = answer {
                    encode_frame(frame.txnr, "rsp", answer, &mut out);
                }
                if let RelpMode::ServerClose { batch } = mode
                    && messages == batch
                {
                    encode_frame(0, "serverclose", b"", &mut out);
                    let _ = conn.write_all(&out).await;
                    return;
                }
            }
            other => panic!("RELP peer got `{other}`"),
        }
        if conn.write_all(&out).await.is_err() {
            return;
        }
    }
}

/// A CA, a server certificate for `localhost`, the same server re-keyed, and
/// a client certificate, written under `dir`, and a server requiring a client
/// certificate.
struct Pki {
    dir: tempfile::TempDir,
    /// The pin of the server's key.
    pin: SpkiPin,
}

impl Pki {
    async fn start() -> (Self, ServerTls) {
        let dir = tempfile::tempdir().unwrap();
        let ca = TestCa::new("syslog test CA");
        let server = ca.server("receiver");
        let rekeyed = ca.server("receiver");
        let client = ca.client("sender");
        let path = |name: &str| dir.path().join(name);
        write(&path("ca.pem"), &ca.pem());
        write(&path("server.pem"), &server.cert_pem);
        write(&path("server.key"), &server.key_pem);
        write(&path("rekeyed.pem"), &rekeyed.cert_pem);
        write(&path("rekeyed.key"), &rekeyed.key_pem);
        write(&path("client.pem"), &client.cert_pem);
        write(&path("client.key"), &client.key_pem);
        let other = TestCa::new("unrelated CA");
        write(&path("other.pem"), &other.pem());
        let pki = Self {
            dir,
            pin: server.pin(),
        };
        let server_tls = pki.server("server").await;
        (pki, server_tls)
    }

    /// A server presenting the certificate and key named `name` under the dir.
    async fn server(&self, name: &str) -> ServerTls {
        let path = |file: String| self.dir.path().join(file);
        ServerTls::load(&ServerTlsConfig {
            ca_files: vec![path("ca.pem".into())],
            client_auth: ClientAuth::Required,
            reload_interval_secs: 0,
            ..ServerTlsConfig::from_files(path(format!("{name}.pem")), path(format!("{name}.key")))
        })
        .await
        .unwrap()
    }

    /// Client TLS trusting `ca` (a file under the dir), with the client cert,
    /// pinned to the server's key.
    fn client(&self, ca: &str) -> ClientTlsConfig {
        let path = |name: &str| self.dir.path().join(name);
        ClientTlsConfig {
            trust: TrustChoice::Bundle,
            ca_paths: vec![path(ca)],
            client_cert_path: Some(path("client.pem")),
            client_key_path: Some(path("client.key")),
            pin_sha256: vec![self.pin],
            server_name: Some("localhost".into()),
            ..ClientTlsConfig::default()
        }
    }
}

// ---------------------------------------------------------------------------
// Round trips
// ---------------------------------------------------------------------------

#[tokio::test]
async fn each_stream_protocol_and_framing_round_trips() {
    let (pki, server_tls) = Pki::start().await;
    // (case, protocol, framing, TLS, payloads, messages the receiver decodes)
    let cases: Vec<(
        &str,
        SyslogProtocol,
        SyslogFraming,
        bool,
        Vec<&str>,
        Vec<String>,
    )> = vec![
        (
            "tcp octet counting",
            SyslogProtocol::Tcp,
            SyslogFraming::OctetCounting,
            false,
            vec!["{\"a\":1}", "two\nlines"],
            vec![message("{\"a\":1}"), message("two\nlines")],
        ),
        (
            "tcp lf",
            SyslogProtocol::Tcp,
            SyslogFraming::Lf,
            false,
            vec!["one", "two\nlines\n"],
            vec![message("one"), message("two#012lines")],
        ),
        (
            "tls with a client certificate",
            SyslogProtocol::Tls,
            SyslogFraming::OctetCounting,
            true,
            vec!["secret", "x"],
            vec![message("secret"), message("x")],
        ),
    ];
    for (case, protocol, framing, tls, payloads, want) in cases {
        let peer = StreamPeer::start(tls.then(|| server_tls.clone()), StreamMode::Keep).await;
        let mut cfg = config(peer.addr, protocol);
        cfg.framing = framing;
        cfg.tls = tls.then(|| pki.client("ca.pem"));
        let sender = SyslogTransport::new(&cfg).unwrap();
        let result = sender.send_batch(&records(&payloads)).await;
        assert!(result.is_ok(), "{case}: {result:?}");
        let got = peer.messages(framing, want.len()).await.concat();
        assert_eq!(got, want, "{case}");
        sender.close().await.unwrap();
    }
}

/// The `tls` section reaches the handshake: a cnsa2 client against a
/// standard receiver agrees ML-KEM-1024, where the default standard client
/// would agree X25519MLKEM768.
#[tokio::test]
async fn the_tls_section_reaches_the_handshake() {
    use crate::crypto::CryptoProfile;
    use crate::tls::test_pki::{Agreed, Front, server_tls};

    let peer = StreamPeer::start(None, StreamMode::Keep).await;
    let ca = TestCa::new("syslog handshake ca");
    let (tls, files) = server_tls(&ca, CryptoProfile::Cnsa2, &[]).await;
    let front = Front::start(tls, peer.addr).await;
    let ca_file = files.path().join("ca.pem");
    write(&ca_file, &ca.pem());
    let mut cfg = config(front.addr, SyslogProtocol::Tls);
    cfg.tls = Some(ClientTlsConfig {
        profile: CryptoProfile::Cnsa2,
        trust: TrustChoice::Bundle,
        ca_paths: vec![ca_file],
        server_name: Some("localhost".into()),
        ..ClientTlsConfig::default()
    });
    let sender = SyslogTransport::new(&cfg).unwrap();
    let result = sender.send_batch(&records(&["x"])).await;
    assert!(result.is_ok(), "{result:?}");
    // The message reaching the receiver means the front finished its side.
    assert_eq!(
        peer.messages(SyslogFraming::OctetCounting, 1).await.len(),
        1
    );
    assert_eq!(
        front.agreed(),
        [Agreed::tls13(
            rustls::CipherSuite::TLS13_AES_256_GCM_SHA384,
            rustls::NamedGroup::MLKEM1024
        )]
    );
    sender.close().await.unwrap();
}

/// `tcp`, `tls` and `relp` go through a real Squid's CONNECT tunnel, TLS inside
/// it. The target name resolves only inside Squid, so a message that arrives
/// went through it.
#[cfg(all(feature = "transport-proxy-test-support", unix))]
#[tokio::test]
async fn sends_go_through_a_connect_proxy() {
    use crate::transport::ProxyConfig;
    use crate::transport::proxy::squid::{Squid, TARGET_HOST};
    use crate::transport::proxy::test_front::plain_front;

    let Some(squid) = Squid::shared().await else {
        return;
    };

    let (pki, server_tls) = Pki::start().await;
    // (case, protocol, TLS)
    let cases = [
        ("tcp", SyslogProtocol::Tcp, false),
        ("tls", SyslogProtocol::Tls, true),
        ("relp", SyslogProtocol::Relp, false),
    ];
    for (case, protocol, tls) in cases {
        let server = tls.then(|| server_tls.clone());
        let (addr, check): (SocketAddr, Box<dyn Fn() -> Vec<String>>) =
            if protocol == SyslogProtocol::Relp {
                let peer = Arc::new(RelpPeer::start(server, RelpMode::AckAll).await);
                let seen = Arc::clone(&peer);
                (peer.addr, Box::new(move || seen.messages().concat()))
            } else {
                let peer = Arc::new(StreamPeer::start(server, StreamMode::Keep).await);
                let seen = Arc::clone(&peer);
                (
                    peer.addr,
                    Box::new(move || {
                        let bytes = seen.received.lock().unwrap().concat();
                        decode(SyslogFraming::OctetCounting, &bytes)
                    }),
                )
            };
        let front = plain_front(addr).await;
        let mut cfg = config(addr, protocol);
        cfg.address = format!("{TARGET_HOST}:{}", front.port());
        cfg.tls = tls.then(|| pki.client("ca.pem"));
        cfg.proxy = ProxyConfig::Url(crate::sensitive::SensitiveString::new(squid.open()));
        let sender = SyslogTransport::new(&cfg).unwrap();
        let result = sender.send_batch(&records(&["through"])).await;
        std::assert_matches!(result, SendResult::Ok, "{case}: got {result:?}");
        let until = Instant::now() + Duration::from_secs(5);
        while check().is_empty() && Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(check(), vec![message("through")], "{case}");
        sender.close().await.unwrap();
    }
}

#[tokio::test]
async fn relp_round_trips_plain_and_over_tls() {
    let (pki, server_tls) = Pki::start().await;
    for (case, tls) in [("plain", false), ("tls", true)] {
        let peer = RelpPeer::start(tls.then(|| server_tls.clone()), RelpMode::AckAll).await;
        let mut cfg = config(peer.addr, SyslogProtocol::Relp);
        cfg.relp_window = 2;
        cfg.tls = tls.then(|| pki.client("ca.pem"));
        let sender = SyslogTransport::new(&cfg).unwrap();
        assert_eq!(sender.delivery_guarantee(), DeliveryGuarantee::Acknowledged);
        let payloads = ["a", "b", "c", "d", "e"];
        assert!(
            sender.send_batch(&records(&payloads)).await.is_ok(),
            "{case}"
        );
        assert!(sender.send_batch(&records(&["f"])).await.is_ok(), "{case}");
        let want: Vec<String> = ["a", "b", "c", "d", "e", "f"].map(message).to_vec();
        assert_eq!(peer.messages(), vec![want], "{case}: one session");
        sender.close().await.unwrap();
    }
}

#[tokio::test]
async fn udp_sends_one_datagram_per_message_and_cuts_long_ones() {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = config(socket.local_addr().unwrap(), SyslogProtocol::Udp);
    cfg.max_message_bytes = Some(480);
    let sender = SyslogTransport::new(&cfg).unwrap();
    assert_eq!(
        sender.delivery_guarantee(),
        DeliveryGuarantee::FireAndForget
    );
    // A 51-byte header, so the 2-byte character sits at bytes 479 and 480.
    let long = format!("{}\u{e9}{}", "x".repeat(428), "y".repeat(200));
    // Counted through metrics-core alone, as syslog always has been.
    let capture = crate::transport::core::capture::Capture::default();
    let guard = metrics::set_default_local_recorder(&capture);
    let result = sender.send_batch(&records(&["short", &long])).await;
    drop(guard);
    assert!(result.is_ok(), "{result:?}");
    let counted: Vec<String> = capture.series().into_iter().collect();
    assert_eq!(
        counted,
        [
            "transport_send_duration_seconds{transport=\"syslog\"}",
            "transport_sent_bytes_total{transport=\"syslog\"}",
            "transport_sent_total{transport=\"syslog\"}",
            "transport_truncated_total{transport=\"syslog\"}",
        ]
    );
    assert!(
        sender.dead_letter_reason(&record(&long)).is_none(),
        "UDP cuts, never dead-letters"
    );
    let mut buf = vec![0u8; 2048];
    let n = socket.recv(&mut buf).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&buf[..n]), message("short"));
    let n = socket.recv(&mut buf).await.unwrap();
    let cut = std::str::from_utf8(&buf[..n]).expect("cut on a character boundary");
    assert_eq!(n, 479, "the 2-byte character at byte 479 is left out whole");
    assert!(cut.starts_with(&message("xxx")));
}

// ---------------------------------------------------------------------------
// Connect resolver and per-record header values
// ---------------------------------------------------------------------------

/// Answers one host with an address the test moves between sends.
struct Answer {
    host: &'static str,
    addr: std::sync::Mutex<Option<SocketAddr>>,
}

impl Answer {
    fn new(host: &'static str, addr: &str) -> Arc<Self> {
        Arc::new(Self {
            host,
            addr: std::sync::Mutex::new(Some(addr.parse().unwrap())),
        })
    }

    fn point(&self, addr: Option<&str>) {
        *self.addr.lock().unwrap() = addr.map(|a| a.parse().unwrap());
    }
}

impl ConnectResolver for Answer {
    fn resolve(&self, host: &str) -> Option<SocketAddr> {
        (host == self.host)
            .then(|| *self.addr.lock().unwrap())
            .flatten()
    }
}

/// A TLS receiver on `bind` whose certificate from `ca` names `host` alone.
async fn named_receiver(ca: &TestCa, host: &str, dir: &std::path::Path, bind: &str) -> StreamPeer {
    let leaf = ca.server_for("syslog receiver", host);
    let (cert, key) = (
        dir.join(format!("{host}.pem")),
        dir.join(format!("{host}.key")),
    );
    write(&cert, &leaf.cert_pem);
    write(&key, &leaf.key_pem);
    let tls = ServerTls::load(&ServerTlsConfig {
        reload_interval_secs: 0,
        ..ServerTlsConfig::from_files(cert, key)
    })
    .await
    .unwrap();
    StreamPeer::start_on(bind.parse().unwrap(), Some(tls), StreamMode::Keep).await
}

/// A send to `named.example` over TLS dials where the resolver says, at the
/// address's port, and checks the certificate against `named.example`. The
/// connection is kept while the answer holds. No answer is a retry that ends
/// the kept connection, and a moved answer takes the next batch.
#[tokio::test]
async fn tls_dials_where_the_resolver_says_and_checks_the_name() {
    let ca = TestCa::new("syslog resolver CA");
    let dir = tempfile::tempdir().unwrap();
    let ca_path = dir.path().join("ca.pem");
    write(&ca_path, &ca.pem());
    let named = named_receiver(&ca, "named.example", dir.path(), "127.0.0.1:0").await;
    let other = named_receiver(&ca, "other.example", dir.path(), "127.0.0.1:0").await;
    let answer = Answer::new("named.example", "127.0.0.1:0");
    let resolver: Arc<dyn ConnectResolver> = answer.clone();
    let sender_to = |port: u16| {
        let cfg = SyslogConfig {
            address: format!("named.example:{port}"),
            tls: Some(ClientTlsConfig {
                trust: TrustChoice::Bundle,
                ca_paths: vec![ca_path.clone()],
                ..ClientTlsConfig::default()
            }),
            ..config(named.addr, SyslogProtocol::Tls)
        };
        SyslogTransport::builder(&cfg)
            .resolver(Arc::clone(&resolver))
            .build()
            .unwrap()
    };
    let sender = sender_to(named.addr.port());
    let octets = SyslogFraming::OctetCounting;

    for payload in ["one", "two"] {
        let result = sender.send_batch(&records(&[payload])).await;
        assert!(result.is_ok(), "{payload}: {result:?}");
    }
    assert_eq!(
        named.messages(octets, 2).await,
        vec![vec![message("one"), message("two")]],
        "one connection while the answer holds"
    );

    answer.point(None);
    let unanswered = sender.send_batch(&records(&["lost"])).await;
    assert!(unanswered.is_backpressured(), "{unanswered:?}");
    let ended = || tokio::time::timeout(Duration::from_secs(5), named.closed.notified());
    assert!(ended().await.is_ok(), "no answer ends the kept connection");

    answer.point(Some("127.0.0.1:0"));
    assert!(sender.send_batch(&records(&["three"])).await.is_ok());
    assert_eq!(
        named.messages(octets, 3).await,
        vec![vec![message("one"), message("two")], vec![message("three")]],
        "a new connection once the answer is back"
    );

    // Any 127/8 address is loopback on Linux, so a second receiver can sit at
    // the same port.
    #[cfg(target_os = "linux")]
    {
        let bind = format!("127.0.0.2:{}", named.addr.port());
        let moved = named_receiver(&ca, "named.example", dir.path(), &bind).await;
        answer.point(Some("127.0.0.2:0"));
        assert!(sender.send_batch(&records(&["four"])).await.is_ok());
        assert_eq!(moved.messages(octets, 1).await, vec![vec![message("four")]]);
        assert!(
            ended().await.is_ok(),
            "a moved answer ends the old connection"
        );
    }

    answer.point(Some("127.0.0.1:0"));
    let refused = sender_to(other.addr.port())
        .send_batch(&records(&["x"]))
        .await;
    std::assert_matches!(&refused, SendResult::Fatal(e) if e.to_string().contains("TLS refused"),
        "other.example's certificate fails the check against named.example: {refused:?}");
}

/// TCP, RELP and UDP dial where the resolver says, the healthcheck too, and
/// each message takes HOSTNAME and MSGID from its record's headers. An IP
/// address is dialled as written, and a proxy beside a resolver fails the
/// build.
#[tokio::test]
async fn each_protocol_dials_where_the_resolver_says_with_per_record_headers() {
    let answer = Answer::new("named.example", "127.0.0.1:0");
    let resolver: Arc<dyn ConnectResolver> = answer.clone();
    let tcp = StreamPeer::start(None, StreamMode::Keep).await;
    let relp = RelpPeer::start(None, RelpMode::AckAll).await;
    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let cfg = |addr: SocketAddr, protocol| SyslogConfig {
        address: format!("named.example:{}", addr.port()),
        hostname_header: Some("host.name".into()),
        msg_id_header: Some("source.kind".into()),
        proc_id: Some("-".into()),
        ..config(addr, protocol)
    };
    let mut tagged = record("{\"a\":1}");
    tagged.headers = vec![
        ("host.name".into(), bytes::Bytes::from_static(b"edge-7")),
        ("source.kind".into(), bytes::Bytes::from_static(b"journald")),
    ];
    let want = format!("<14>1 {STAMP} edge-7 app - journald - {{\"a\":1}}");
    let cases = [
        (SyslogProtocol::Tcp, tcp.addr),
        (SyslogProtocol::Relp, relp.addr),
        (SyslogProtocol::Udp, udp.local_addr().unwrap()),
    ];
    for (protocol, addr) in cases {
        let sender = SyslogTransport::builder(&cfg(addr, protocol))
            .resolver(Arc::clone(&resolver))
            .build()
            .unwrap();
        sender.healthcheck().await.unwrap();
        let result = sender.send_batch(std::slice::from_ref(&tagged)).await;
        assert!(result.is_ok(), "{protocol:?}: {result:?}");
    }
    assert_eq!(
        tcp.messages(SyslogFraming::OctetCounting, 1).await,
        vec![vec![want.clone()]]
    );
    assert_eq!(relp.messages(), vec![vec![want.clone()]]);
    let mut buf = vec![0u8; 2048];
    let n = udp.recv(&mut buf).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&buf[..n]), want);

    answer.point(None);
    let by_ip = SyslogTransport::builder(&config(tcp.addr, SyslogProtocol::Tcp))
        .resolver(Arc::clone(&resolver))
        .build()
        .unwrap();
    assert!(by_ip.send_batch(&records(&["ip"])).await.is_ok());

    let proxied = SyslogConfig {
        proxy: crate::transport::ProxyConfig::System,
        ..cfg(tcp.addr, SyslogProtocol::Tcp)
    };
    let error = SyslogTransport::builder(&proxied)
        .resolver(resolver)
        .build()
        .err()
        .map(|e| e.to_string());
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("proxy system") && e.contains("proxy: none")),
        "{error:?}"
    );
}

// ---------------------------------------------------------------------------
// Failures
// ---------------------------------------------------------------------------

#[tokio::test]
async fn a_peer_close_between_batches_reconnects_and_loses_nothing() {
    for protocol in [SyslogProtocol::Tcp, SyslogProtocol::Relp] {
        let (first, second) = (records(&["one"]), records(&["two"]));
        let result = if protocol == SyslogProtocol::Relp {
            let peer = RelpPeer::start(None, RelpMode::ServerClose { batch: 1 }).await;
            let sender = SyslogTransport::new(&config(peer.addr, protocol)).unwrap();
            assert!(sender.send_batch(&first).await.is_ok());
            tokio::time::sleep(Duration::from_millis(50)).await;
            let result = sender.send_batch(&second).await;
            assert_eq!(
                peer.messages(),
                vec![vec![message("one")], vec![message("two")]]
            );
            result
        } else {
            let peer = StreamPeer::start(None, StreamMode::Keep).await;
            let sender = SyslogTransport::new(&config(peer.addr, protocol)).unwrap();
            assert!(sender.send_batch(&first).await.is_ok());
            peer.messages(SyslogFraming::OctetCounting, 1).await;
            peer.close.notify_one();
            peer.closed.notified().await;
            tokio::time::sleep(Duration::from_millis(50)).await;
            let result = sender.send_batch(&second).await;
            let got = peer.messages(SyslogFraming::OctetCounting, 2).await;
            assert_eq!(got, vec![vec![message("one")], vec![message("two")]]);
            result
        };
        assert!(result.is_ok(), "{protocol:?}: {result:?}");
    }
}

#[tokio::test]
async fn a_peer_close_mid_write_is_a_retry_never_ok() {
    let peer = StreamPeer::start(None, StreamMode::CloseOnFirstRead).await;
    let sender = SyslogTransport::new(&config(peer.addr, SyslogProtocol::Tcp)).unwrap();
    // 32 MiB, past what the socket buffers on both ends hold.
    let payload = "z".repeat(8_000);
    let batch: Vec<Record> = (0..4_096).map(|_| record(&payload)).collect();
    let result = sender.send_batch(&batch).await;
    assert!(result.is_backpressured(), "{result:?}");
}

#[tokio::test]
async fn relp_resends_only_the_unanswered_after_a_drop_mid_batch() {
    // Every frame is read before the close, so it is a FIN and not a reset.
    let peer = RelpPeer::start(
        None,
        RelpMode::DropFirst {
            read: 4,
            answered: 2,
        },
    )
    .await;
    let mut cfg = config(peer.addr, SyslogProtocol::Relp);
    cfg.relp_window = 8;
    let sender = SyslogTransport::new(&cfg).unwrap();
    let result = sender.send_batch(&records(&["a", "b", "c", "d"])).await;
    assert!(result.is_ok(), "{result:?}");
    let got = peer.messages();
    assert_eq!(
        got[0][..2],
        [message("a"), message("b")],
        "answered on the first session"
    );
    assert_eq!(
        got[1],
        ["c", "d"].map(message).to_vec(),
        "only the unanswered went again"
    );
}

#[tokio::test]
async fn sends_answer_each_failure_with_the_result_the_caller_acts_on() {
    let (pki, server_tls) = Pki::start().await;
    let closed_port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    };
    let nack = RelpPeer::start(None, RelpMode::Nack("refuse-me")).await;
    let silent = RelpPeer::start(None, RelpMode::Silent).await;
    let tls_peer = StreamPeer::start(Some(server_tls), StreamMode::Keep).await;
    let rekeyed_peer = StreamPeer::start(Some(pki.server("rekeyed").await), StreamMode::Keep).await;
    let big = "q".repeat(9_000);

    let mut untrusted = config(tls_peer.addr, SyslogProtocol::Tls);
    untrusted.tls = Some(pki.client("other.pem"));
    let mut rekeyed = config(rekeyed_peer.addr, SyslogProtocol::Tls);
    rekeyed.tls = Some(pki.client("ca.pem"));
    // (case, config, payloads, deadline, result as text)
    let cases: Vec<(&str, SyslogConfig, Vec<&str>, Duration, &str)> = vec![
        (
            "nobody listening",
            config(closed_port, SyslogProtocol::Tcp),
            vec!["x"],
            Duration::from_secs(5),
            "Backpressured",
        ),
        (
            "receiver certificate from another CA",
            untrusted,
            vec!["x"],
            Duration::from_secs(5),
            "Fatal(Config(",
        ),
        (
            "receiver re-keyed under the same CA, off the pin",
            rekeyed,
            vec!["x"],
            Duration::from_secs(5),
            "Fatal(Config(",
        ),
        (
            "RELP nack is a retry",
            config(nack.addr, SyslogProtocol::Relp),
            vec!["ok", "refuse-me", "after"],
            Duration::from_secs(5),
            "Backpressured",
        ),
        (
            "RELP never answers by the deadline",
            config(silent.addr, SyslogProtocol::Relp),
            vec!["x"],
            Duration::from_millis(300),
            "Backpressured",
        ),
        (
            "only an oversize record sends nothing",
            config(closed_port, SyslogProtocol::Tcp),
            vec![big.as_str()],
            Duration::from_secs(5),
            "FilteredDlq",
        ),
    ];
    for (case, cfg, payloads, budget, want) in cases {
        let sender = SyslogTransport::new(&cfg).unwrap();
        let result = sender
            .send_batch_by(&records(&payloads), tokio::time::Instant::now() + budget)
            .await;
        assert!(
            format!("{result:?}").starts_with(want),
            "{case}: {result:?}"
        );
    }
    assert_eq!(
        nack.messages()[0].len(),
        3,
        "the batch is sent whole, then refused"
    );
}

#[tokio::test]
async fn an_oversize_record_is_dead_lettered_and_the_rest_sent() {
    let peer = StreamPeer::start(None, StreamMode::Keep).await;
    let sender = SyslogTransport::new(&config(peer.addr, SyslogProtocol::Tcp)).unwrap();
    let big = "q".repeat(9_000);
    let reason = sender.dead_letter_reason(&record(&big));
    std::assert_matches!(
        reason,
        Some(DeadLetterReason::TooLarge { limit: 8192, .. }),
        "{reason:?}"
    );
    assert!(sender.dead_letter_reason(&record("small")).is_none());
    let result = sender.send_batch(&records(&["a", &big, "b"])).await;
    assert!(result.is_filtered_dlq(), "{result:?}");
    let got = peer
        .messages(SyslogFraming::OctetCounting, 2)
        .await
        .concat();
    assert_eq!(got, vec![message("a"), message("b")]);
}

#[tokio::test]
async fn a_closed_sender_is_fatal_and_healthcheck_connects() {
    let peer = RelpPeer::start(None, RelpMode::AckAll).await;
    let sender = SyslogTransport::new(&config(peer.addr, SyslogProtocol::Relp)).unwrap();
    sender.healthcheck().await.unwrap();
    assert!(sender.send("login", Bytes::from_static(b"m")).await.is_ok());
    assert_eq!(
        peer.messages(),
        vec![vec![format!(
            "<14>1 {} host1 app 42 login - m",
            peer_stamp(&peer)
        )]]
    );
    sender.close().await.unwrap();
    assert!(!sender.is_healthy());
    assert!(sender.send("", Bytes::from_static(b"m")).await.is_fatal());

    let nobody = config("127.0.0.1:9".parse().unwrap(), SyslogProtocol::Tcp);
    let sender = SyslogTransport::new(&nobody).unwrap();
    assert!(sender.healthcheck().await.is_err());
}

/// A syslog sender reports to readiness as `transport:syslog`: healthy while
/// open, unhealthy once closed, and gone from the registry once dropped.
#[cfg(feature = "health")]
#[tokio::test]
async fn a_sender_reports_to_readiness_until_dropped() {
    use crate::health::{HealthRegistry, HealthStatus};

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sender =
        SyslogTransport::new(&config(socket.local_addr().unwrap(), SyslogProtocol::Udp)).unwrap();
    let id = sender.lifecycle.registration_id();
    let entry = |status| Some(("transport:syslog".to_string(), status));
    assert_eq!(HealthRegistry::entry(id), entry(HealthStatus::Healthy));
    sender.close().await.unwrap();
    assert_eq!(HealthRegistry::entry(id), entry(HealthStatus::Unhealthy));
    drop(sender);
    assert_eq!(HealthRegistry::entry(id), None);
}

/// The timestamp the peer's one message carries, taken from the message.
fn peer_stamp(peer: &RelpPeer) -> String {
    peer.messages()[0][0]
        .split(' ')
        .nth(1)
        .unwrap_or_default()
        .to_string()
}

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

#[test]
fn configs_that_cannot_send_are_refused_at_build() {
    let base = || SyslogConfig::new("logs.example:514", SyslogProtocol::Tcp);
    // (case, config, error contains)
    let cases: Vec<(&str, SyslogConfig, &str)> = vec![
        ("no address", SyslogConfig::default(), "address"),
        (
            "no port",
            SyslogConfig::new("logs.example", SyslogProtocol::Tcp),
            "address",
        ),
        (
            "tls on tcp",
            SyslogConfig {
                tls: Some(ClientTlsConfig::default()),
                ..base()
            },
            "use protocol tls",
        ),
        (
            "tiny max",
            SyslogConfig {
                max_message_bytes: Some(100),
                ..base()
            },
            "under 480",
        ),
        (
            "udp over a datagram",
            SyslogConfig {
                max_message_bytes: Some(70_000),
                ..SyslogConfig::new("logs.example:514", SyslogProtocol::Udp)
            },
            "largest UDP",
        ),
        (
            "udp through a proxy",
            SyslogConfig {
                proxy: crate::transport::ProxyConfig::System,
                ..SyslogConfig::new("logs.example:514", SyslogProtocol::Udp)
            },
            "UDP can't go through",
        ),
        (
            "window 0",
            SyslogConfig {
                relp_window: 0,
                ..base()
            },
            "relp_window",
        ),
        (
            "empty header key",
            SyslogConfig {
                msg_id_header: Some(String::new()),
                ..base()
            },
            "msg_id_header is empty",
        ),
        (
            "bad sd id",
            SyslogConfig {
                structured_data: [("has space".to_string(), BTreeMap::default())].into(),
                ..base()
            },
            "structured_data id",
        ),
        (
            "tls file missing",
            SyslogConfig {
                tls: Some(ClientTlsConfig {
                    trust: TrustChoice::Bundle,
                    ca_paths: vec!["/nonexistent/ca.pem".into()],
                    ..ClientTlsConfig::default()
                }),
                ..SyslogConfig::new("logs.example:6514", SyslogProtocol::Tls)
            },
            "ca.pem",
        ),
        (
            "half a client identity",
            SyslogConfig {
                tls: Some(ClientTlsConfig {
                    client_cert_path: Some("/etc/tls/client.pem".into()),
                    ..ClientTlsConfig::default()
                }),
                ..SyslogConfig::new("logs.example:6514", SyslogProtocol::Tls)
            },
            "mutual TLS needs both",
        ),
    ];
    for (case, cfg, want) in cases {
        let err = SyslogTransport::new(&cfg).err().map(|e| e.to_string());
        assert!(
            err.as_deref().is_some_and(|e| e.contains(want)),
            "{case}: {err:?}"
        );
    }
    for address in ["logs.example:514", "10.0.0.5:514", "[2001:db8::1]:6514"] {
        assert!(
            SyslogTransport::new(&SyslogConfig::new(address, SyslogProtocol::Udp)).is_ok(),
            "{address}"
        );
    }
}

/// Every key reaches the config through the cascade, from YAML and from the
/// environment, which wins.
#[cfg(feature = "config")]
#[test]
fn every_key_reaches_the_config_through_the_cascade() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("settings.yaml"),
        "transport:\n  syslog:\n    address: logs.example:6514\n    protocol: relp\n    \
         framing: lf\n    format: rfc3164\n    passthrough: true\n    facility: local3\n    \
         severity: warning\n    hostname: h1\n    hostname_header: host.name\n    \
         app_name: a1\n    proc_id: p1\n    msg_id: m1\n    msg_id_header: source.kind\n    \
         structured_data:\n      meta@1:\n        k: v\n    \
         max_message_bytes: 4096\n    connect_timeout_ms: 7\n    send_timeout_ms: 8\n    \
         relp_window: 9\n    proxy: system\n    tls:\n      trust: bundle\n      ca_paths: /etc/tls/ca.pem\n      \
         client_cert_path: /etc/tls/c.pem\n      client_key_path: /etc/tls/c.key\n      \
         pin_sha256: [\"47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=\"]\n      \
         server_name: logs.internal\n    filters_out:\n      - expression: 'level == \"debug\"'\n        \
         action: drop\n",
    )
    .unwrap();
    temp_env::with_vars(
        [
            ("SYSLOGT__TRANSPORT__SYSLOG__SEVERITY", Some("err")),
            ("SYSLOGT__TRANSPORT__SYSLOG__TLS__TRUST", Some("platform")),
        ],
        || {
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "SYSLOGT".to_string(),
                config_paths: vec![dir.path().to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap();
        },
    );
    let cfg = SyslogConfig::from_cascade().unwrap();
    let want = SyslogConfig {
        address: "logs.example:6514".into(),
        protocol: SyslogProtocol::Relp,
        framing: SyslogFraming::Lf,
        format: SyslogFormat::Rfc3164,
        passthrough: true,
        facility: Facility::Local3,
        severity: Severity::Err,
        hostname: Some("h1".into()),
        hostname_header: Some("host.name".into()),
        app_name: Some("a1".into()),
        proc_id: Some("p1".into()),
        msg_id: Some("m1".into()),
        msg_id_header: Some("source.kind".into()),
        structured_data: [(
            "meta@1".to_string(),
            [("k".to_string(), "v".to_string())].into(),
        )]
        .into(),
        max_message_bytes: Some(4096),
        connect_timeout_ms: 7,
        send_timeout_ms: 8,
        relp_window: 9,
        proxy: crate::transport::ProxyConfig::System,
        tls: Some(ClientTlsConfig {
            trust: TrustChoice::Platform,
            ca_paths: vec!["/etc/tls/ca.pem".into()],
            client_cert_path: Some("/etc/tls/c.pem".into()),
            client_key_path: Some("/etc/tls/c.key".into()),
            pin_sha256: vec![
                "47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
                    .parse()
                    .unwrap(),
            ],
            server_name: Some("logs.internal".into()),
            ..ClientTlsConfig::default()
        }),
        filters_out: cfg.filters_out.clone(),
        listen: None,
    };
    assert_eq!(cfg, want);
    assert_eq!(cfg.filters_out.len(), 1);
}

/// `hostname_header` and `msg_id_header` load from YAML alone and from the
/// environment alone.
#[cfg(feature = "config")]
#[test]
fn the_header_keys_load_from_yaml_and_from_the_environment() {
    let yaml = tempfile::tempdir().unwrap();
    std::fs::write(
        yaml.path().join("settings.yaml"),
        "transport:\n  syslog:\n    hostname_header: host.name\n    msg_id_header: source.kind\n",
    )
    .unwrap();
    let bare = tempfile::tempdir().unwrap();
    let env = [
        (
            "SYSLOGH__TRANSPORT__SYSLOG__HOSTNAME_HEADER",
            Some("host.name"),
        ),
        (
            "SYSLOGH__TRANSPORT__SYSLOG__MSG_ID_HEADER",
            Some("source.kind"),
        ),
    ];
    // (source, config folder, variables set)
    let cases = [
        ("yaml", yaml.path(), &env[..0]),
        ("env", bare.path(), &env[..]),
    ];
    for (source, folder, vars) in cases {
        let loaded: SyslogConfig = temp_env::with_vars(vars, || {
            crate::config::Config::new(crate::config::ConfigOptions {
                env_prefix: "SYSLOGH".to_string(),
                config_paths: vec![folder.to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap()
            .unmarshal_key("transport.syslog")
            .unwrap()
        });
        assert_eq!(
            loaded.hostname_header.as_deref(),
            Some("host.name"),
            "{source}"
        );
        assert_eq!(
            loaded.msg_id_header.as_deref(),
            Some("source.kind"),
            "{source}"
        );
    }
}

#[tokio::test]
async fn the_factory_builds_syslog_and_holds_it_to_the_delivery_key() {
    use crate::transport::{
        AnyReceiver, AnySender, DeliveryRequirement, TransportConfig, TransportType,
    };
    let peer = RelpPeer::start(None, RelpMode::AckAll).await;
    let section = |protocol| Some(config(peer.addr, protocol));
    // (case, protocol, delivery, builds)
    let cases = [
        (
            "relp meets ack",
            SyslogProtocol::Relp,
            DeliveryRequirement::Ack,
            true,
        ),
        (
            "tcp is below ack",
            SyslogProtocol::Tcp,
            DeliveryRequirement::Ack,
            false,
        ),
        (
            "tcp meets flush",
            SyslogProtocol::Tcp,
            DeliveryRequirement::Flush,
            true,
        ),
        (
            "udp is below flush",
            SyslogProtocol::Udp,
            DeliveryRequirement::Flush,
            false,
        ),
        (
            "udp meets none",
            SyslogProtocol::Udp,
            DeliveryRequirement::None,
            true,
        ),
    ];
    for (case, protocol, delivery, builds) in cases {
        let cfg = TransportConfig {
            transport_type: TransportType::Syslog,
            delivery,
            syslog: section(protocol),
            ..TransportConfig::default()
        };
        let sender = AnySender::from_transport_config(&cfg).await;
        assert_eq!(sender.is_ok(), builds, "{case}");
        if let Ok(sender) = sender {
            assert_eq!(sender.name(), "syslog", "{case}");
        }
    }
    let cfg = TransportConfig {
        transport_type: TransportType::Syslog,
        syslog: section(SyslogProtocol::Relp),
        ..TransportConfig::default()
    };
    let err = AnyReceiver::from_transport_config(&cfg)
        .await
        .err()
        .map(|e| e.to_string());
    assert!(
        err.as_deref()
            .is_some_and(|e| e.contains("set syslog.listen")),
        "a receiver needs the listen section: {err:?}"
    );
    let missing = TransportConfig {
        transport_type: TransportType::Syslog,
        ..TransportConfig::default()
    };
    assert!(AnySender::from_transport_config(&missing).await.is_err());
}

#[test]
fn utf8_floor_never_ends_inside_a_character() {
    let text = "a\u{e9}\u{1f600}b".as_bytes(); // 1 + 2 + 4 + 1
    let cases = [
        (0, 0),
        (1, 1),
        (2, 1),
        (3, 3),
        (4, 3),
        (6, 3),
        (7, 7),
        (8, 8),
        (99, 8),
    ];
    for (limit, want) in cases {
        assert_eq!(utf8_floor(text, limit), want, "limit {limit}");
    }
}
