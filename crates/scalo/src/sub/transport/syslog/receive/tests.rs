// Project:   scalo
// File:      crates/scalo/src/sub/transport/syslog/receive/tests.rs
// Purpose:   Syslog receiver tests: the framing table, timeouts and real sockets
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::time::Instant;

use tokio::io::AsyncWriteExt;
use tokio::net::{TcpStream, UdpSocket};

use super::tcp::{self, Closed, Connection};
use super::*;
use crate::framing::{CarriageReturns, Frame, StreamDecoder};
use crate::tls::test_pki::{TestCa, connector, write};
use crate::tls_config::ServerTlsConfig;

fn keep_cr() -> SyslogListenConfig {
    SyslogListenConfig {
        carriage_returns: CarriageReturns::Keep,
        ..SyslogListenConfig::default()
    }
}

/// The records `data` frames into on a connection under `config`, fed
/// `chunk` bytes at a time and read to the end of the stream when `eof`,
/// with the count of messages dropped: oversize, or cut off by the end.
fn decode_chunked(
    config: &SyslogListenConfig,
    data: &[u8],
    chunk: usize,
    eof: bool,
) -> (Vec<Bytes>, u64) {
    let connection = Connection::new(config);
    let mut decoder = StreamDecoder::new(connection.framing, connection.limits);
    let (mut records, mut dropped) = (Vec::new(), 0);
    let mut take = |decoder: &mut StreamDecoder| {
        loop {
            match decoder.next_frame() {
                Ok(Some(Frame::Record(record))) => records.push(record),
                Ok(Some(Frame::Oversize { .. })) | Err(_) => dropped += 1,
                Ok(None) => break,
            }
        }
    };
    for piece in data.chunks(chunk.max(1)) {
        decoder.push(piece);
        take(&mut decoder);
    }
    if eof {
        decoder.finish();
        take(&mut decoder);
    }
    (records, dropped)
}

/// The bytes sent, whether the stream then ends, the records expected and
/// how many messages are dropped.
struct Case {
    name: &'static str,
    data: Vec<u8>,
    eof: bool,
    records: &'static [&'static [u8]],
    dropped: u64,
}

fn case(
    name: &'static str,
    data: impl Into<Vec<u8>>,
    eof: bool,
    records: &'static [&'static [u8]],
    dropped: u64,
) -> Case {
    Case {
        name,
        data: data.into(),
        eof,
        records,
        dropped,
    }
}

/// The framing table with the default limits, 65536-byte messages and counts
/// trusted to 262144: the cases on an open stream.
fn stream_cases() -> Vec<Case> {
    let big_octet = format!("70000 <14>{}", "a".repeat(70_000 - 4));
    let big_line = format!("<14>{}\n", "b".repeat(70_000));
    vec![
        case("lf", *b"<14>hello world\n", false, &[b"<14>hello world"], 0),
        case("octet", *b"11 <14>hello w", false, &[b"<14>hello w"], 0),
        case(
            "octet_pair",
            *b"11 <14>msg one11 <14>msg two",
            false,
            &[b"<14>msg one", b"<14>msg two"],
            0,
        ),
        case(
            "blank_lines",
            *b"\n\n<14>hello\n\n",
            false,
            &[b"<14>hello"],
            0,
        ),
        case(
            "lf_not_utf8",
            *b"<14>caf\xe9\n<14>next\n",
            false,
            &[b"<14>caf\xe9", b"<14>next"],
            0,
        ),
        case(
            "octet_not_utf8",
            *b"9 <14>caf\xe9!9 <14>next1",
            false,
            &[b"<14>caf\xe9!", b"<14>next1"],
            0,
        ),
        case(
            "line_opens_with_a_year",
            *b"2026 Oct 11 22:14:15 host app: no PRI\n<14>next\n",
            false,
            &[b"2026 Oct 11 22:14:15 host app: no PRI", b"<14>next"],
            0,
        ),
        case(
            "line_opens_with_a_sequence_number",
            *b"123456: Mar  1 18:46:11.407: %SYS-5-CONFIG_I\n<14>next\n",
            false,
            &[b"123456: Mar  1 18:46:11.407: %SYS-5-CONFIG_I", b"<14>next"],
            0,
        ),
        case(
            "digits_space_no_pri",
            *b"11 hello world\n<14>x\n",
            false,
            &[b"11 hello world", b"<14>x"],
            0,
        ),
        case(
            "digits_two_spaces",
            *b"11  <14>hello\n",
            false,
            &[b"11  <14>hello"],
            0,
        ),
        case("zero_count", *b"0 <14>x\n", false, &[b"0 <14>x"], 0),
        case(
            "oversize_octet_is_skipped",
            format!("{big_octet}11 <14>hello w"),
            false,
            &[b"<14>hello w"],
            1,
        ),
        case(
            "oversize_line_is_skipped",
            format!("{big_line}<14>ok\n"),
            false,
            &[b"<14>ok"],
            1,
        ),
        case(
            "two_oversize_lines",
            format!("{big_line}{big_line}<14>ok\n"),
            false,
            &[b"<14>ok"],
            2,
        ),
        case(
            "untrusted_count_is_a_line",
            *b"9999999 <14>hello\n<14>next\n",
            false,
            &[b"9999999 <14>hello", b"<14>next"],
            0,
        ),
        case(
            "overflowing_count_is_a_line",
            *b"99999999999999999999999 <14>x\n",
            false,
            &[b"99999999999999999999999 <14>x"],
            0,
        ),
    ]
}

/// The cases that end the stream, then the carriage returns kept.
fn eof_and_cr_cases() -> Vec<Case> {
    vec![
        case(
            "last_line_no_lf",
            *b"<14>one\n<14>last",
            true,
            &[b"<14>one", b"<14>last"],
            0,
        ),
        case(
            "last_line_no_pri",
            *b"2026-10-31T10:00:00Z host app: no PRI",
            true,
            &[b"2026-10-31T10:00:00Z host app: no PRI"],
            0,
        ),
        case(
            "partial_octet_at_eof",
            *b"<14>one\n20 <14>cut",
            true,
            &[b"<14>one"],
            1,
        ),
        case(
            "trailing_whitespace_at_eof",
            *b"<14>one\n\n \t",
            true,
            &[b"<14>one"],
            0,
        ),
        case(
            "lone_number_at_eof",
            *b"<14>one\n2026",
            true,
            &[b"<14>one", b"2026"],
            0,
        ),
        case(
            "oversize_line_cut_by_eof",
            format!("<14>{}", "c".repeat(70_000)),
            true,
            &[],
            1,
        ),
        // A CR before LF stays in the record, and a line of one CR is a record.
        case(
            "crlf_lines",
            *b"<14>one\r\n<14>two\r\n",
            false,
            &[b"<14>one\r", b"<14>two\r"],
            0,
        ),
        case(
            "cr_only_line",
            *b"<14>one\n\r\n<14>two\n",
            false,
            &[b"<14>one", b"\r", b"<14>two"],
            0,
        ),
    ]
}

/// Each case frames the same whether its bytes arrive at once, in small
/// pieces or one at a time.
#[test]
fn records_match_the_framing_table_in_any_pieces() {
    let config = keep_cr();
    let mut failures = Vec::new();
    let mut runs = 0;
    for c in stream_cases().into_iter().chain(eof_and_cr_cases()) {
        for chunk in [c.data.len(), 7, 1] {
            runs += 1;
            let (records, dropped) = decode_chunked(&config, &c.data, chunk, c.eof);
            let records: Vec<&[u8]> = records.iter().map(|r| &r[..]).collect();
            if records != c.records || dropped != c.dropped {
                failures.push(format!(
                    "{} (chunk {chunk}): got {:?}, dropped {dropped}",
                    c.name,
                    records
                        .iter()
                        .map(|r| String::from_utf8_lossy(&r[..r.len().min(40)]))
                        .collect::<Vec<_>>(),
                ));
            }
        }
    }
    assert_eq!(runs, 72);
    assert!(failures.is_empty(), "\n{}", failures.join("\n"));

    // The frame limit is never below the message limit, so every count a
    // message may carry is trusted.
    let small = SyslogListenConfig {
        max_message_bytes: 100,
        max_frame_bytes: 10,
        ..keep_cr()
    };
    let message = format!("<14>{}", "x".repeat(96));
    let (records, dropped) = decode_chunked(&small, format!("100 {message}").as_bytes(), 3, false);
    assert_eq!((records, dropped), (vec![Bytes::from(message)], 0));

    assert_eq!(decode_chunked(&config, b"", 1, false), (Vec::new(), 0));
}

/// What a sender does next: send bytes, or wait.
enum Step {
    Send(&'static [u8]),
    Wait(Duration),
}

const LIMIT: Duration = Duration::from_millis(500);
const PEER: &str = "192.0.2.1:514";

/// Run `steps` against one connection's reader under `config`, with a record
/// already queued ahead and the queue (room for one) taken one record per
/// `hold`. The records read, and why the reader closed the connection.
async fn run(
    config: &SyslogListenConfig,
    steps: Vec<Step>,
    hold: Duration,
) -> (Vec<String>, Option<Closed>) {
    let (mut client, server) = tokio::io::duplex(1024);
    let (tx, mut rx) = mpsc::channel(1);
    let inbox = Inbox::new(tx, Arc::new(Budget::new(0)));
    let peer: SocketAddr = PEER.parse().unwrap();
    inbox
        .tx
        .try_send(inbox.message(Bytes::from_static(b"ahead"), peer, 0))
        .unwrap();
    let consumer = tokio::spawn(async move {
        let mut got = Vec::new();
        loop {
            tokio::time::sleep(hold).await;
            match rx.recv().await {
                Some(m) => got.push(String::from_utf8_lossy(&m.payload).into_owned()),
                None => return got,
            }
        }
    });
    let sender = tokio::spawn(async move {
        for step in steps {
            match step {
                Step::Send(bytes) => {
                    if client.write_all(bytes).await.is_err() {
                        return;
                    }
                }
                Step::Wait(wait) => tokio::time::sleep(wait).await,
            }
        }
    });
    let connection = Connection::new(config);
    let closed = tcp::read(server, peer, &connection, &inbox, &CancellationToken::new()).await;
    sender.abort();
    drop(inbox);
    let mut got = consumer.await.unwrap();
    assert_eq!(got.remove(0), "ahead");
    (got, closed)
}

/// A frame that stops part way, or trickles in slower than the frame timeout,
/// closes the connection. Waiting between whole frames, after a blank line,
/// or while the queue is full does not count. A connection with no frame for
/// the idle timeout closes.
#[tokio::test(start_paused = true)]
async fn only_a_frame_in_progress_runs_the_frame_clock() {
    let config = SyslogListenConfig {
        frame_timeout_ms: 500,
        idle_timeout_ms: 10_000,
        ..keep_cr()
    };
    let quiet = LIMIT * 3;
    let trickle = |first: &'static [u8], each: &'static [u8]| -> Vec<Step> {
        std::iter::once(Step::Send(first))
            .chain((0..12).flat_map(|_| [Step::Send(each), Step::Wait(LIMIT / 4)]))
            .collect()
    };
    let long_line: &'static [u8] = Box::leak(vec![b'b'; 70_000].into_boxed_slice());
    let frame_timeout = Some(Closed::FrameTimeout);
    // (case, steps, hold, records, why the connection closed)
    let cases: [(&str, Vec<Step>, Duration, &[&str], Option<Closed>); 8] = [
        (
            "an oversize octet frame trickled in while it is skipped",
            trickle(b"70000 <", b"x"),
            Duration::ZERO,
            &[],
            frame_timeout,
        ),
        (
            "an oversize line trickled in while it is skipped",
            trickle(long_line, b"b"),
            Duration::ZERO,
            &[],
            frame_timeout,
        ),
        (
            "a frame that stops part way",
            vec![Step::Send(b"a\npar"), Step::Wait(quiet)],
            Duration::ZERO,
            &["a"],
            frame_timeout,
        ),
        (
            "a frame trickled in slower than the limit",
            trickle(b"x", b"x"),
            Duration::ZERO,
            &[],
            frame_timeout,
        ),
        (
            "quiet between whole frames",
            vec![Step::Send(b"a\n"), Step::Wait(quiet), Step::Send(b"b\n")],
            Duration::ZERO,
            &["a", "b"],
            None,
        ),
        (
            "quiet after a blank line",
            vec![
                Step::Send(b"a\n"),
                Step::Wait(quiet),
                Step::Send(b"\n"),
                Step::Wait(quiet),
                Step::Send(b"b\n"),
            ],
            Duration::ZERO,
            &["a", "b"],
            None,
        ),
        (
            "the next frame begun while the queue is full",
            vec![
                Step::Send(b"a\nb"),
                Step::Wait(quiet + LIMIT / 5),
                Step::Send(b"\n"),
            ],
            quiet,
            &["a", "b"],
            None,
        ),
        (
            "no frame for the idle timeout",
            vec![Step::Send(b"a\n"), Step::Wait(Duration::from_secs(30))],
            Duration::ZERO,
            &["a"],
            Some(Closed::Idle),
        ),
    ];
    let mut failed = Vec::new();
    for (name, steps, hold, records, closed) in cases {
        let got = run(&config, steps, hold).await;
        if got.0 != records || got.1 != closed {
            failed.push(format!("{name}: got {got:?}, want {records:?} {closed:?}"));
        }
    }
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}

/// A counted frame the end of the stream cuts short counts as `cut_off`.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn a_frame_cut_off_by_the_end_of_the_stream_is_counted() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    // A current-thread runtime runs the reader on this thread, which sees the recorder.
    let _local = metrics::set_default_local_recorder(&recorder);
    let steps = vec![Step::Send(b"a\n20 <14>cut")];
    let got = run(&keep_cr(), steps, Duration::ZERO).await;
    assert_eq!(got, (vec!["a".to_string()], None));
    let rendered = handle.render();
    assert!(
        rendered
            .lines()
            .any(|line| line.starts_with("transport_dropped_total")
                && line.contains(r#"reason="cut_off""#)
                && line.ends_with(" 1")),
        "{rendered}"
    );
}

/// Records queued so far, waiting until `count` arrive or 5 s pass.
async fn take(receiver: &SyslogReceiver, count: usize) -> Vec<(Bytes, SyslogToken)> {
    let until = Instant::now() + Duration::from_secs(5);
    let mut got = Vec::new();
    while got.len() < count && Instant::now() < until {
        let batch = receiver.recv(count).await.unwrap();
        got.extend(
            batch
                .records
                .into_iter()
                .map(|r| r.payload)
                .zip(batch.commit_tokens),
        );
    }
    got
}

/// Octet-counted frames and LF lines share a TCP connection, a datagram is
/// one record and an empty one none, each as sent and tagged with its
/// sender, and close hands over what is queued then reports `Closed`.
#[tokio::test]
async fn tcp_and_udp_records_arrive_as_sent() {
    let receiver = SyslogReceiver::new(&SyslogListenConfig {
        tcp_address: Some("127.0.0.1:0".into()),
        udp_address: Some("127.0.0.1:0".into()),
        ..keep_cr()
    })
    .await
    .unwrap();
    assert_eq!(
        receiver.delivery_guarantee(),
        DeliveryGuarantee::FireAndForget
    );

    let mut tcp = TcpStream::connect(receiver.tcp_addr().unwrap())
        .await
        .unwrap();
    tcp.write_all(b"11 <14>hello w<14>line\r\n\r\n<14>last")
        .await
        .unwrap();
    tcp.shutdown().await.unwrap();
    let from = take(&receiver, 4).await;
    let records: Vec<&[u8]> = from.iter().map(|(r, _)| &r[..]).collect();
    assert_eq!(
        records,
        [&b"<14>hello w"[..], b"<14>line\r", b"\r", b"<14>last"]
    );
    let sender = tcp.local_addr().unwrap();
    assert!(from.iter().all(|(_, token)| token.peer == sender));

    let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let to = receiver.udp_addr().unwrap();
    for datagram in [&b""[..], b"<14>one datagram", b"<14>two\r\n"] {
        udp.send_to(datagram, to).await.unwrap();
    }
    let from = take(&receiver, 2).await;
    let records: Vec<&[u8]> = from.iter().map(|(r, _)| &r[..]).collect();
    assert_eq!(records, [&b"<14>one datagram"[..], b"<14>two\r\n"]);
    let sender = udp.local_addr().unwrap();
    assert!(from.iter().all(|(_, token)| token.peer == sender));

    udp.send_to(b"<14>queued", to).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    receiver.close().await.unwrap();
    let queued = receiver.recv(10).await.unwrap();
    assert_eq!(queued.records.len(), 1, "queued before close, handed over");
    std::assert_matches!(receiver.recv(10).await, Err(TransportError::Closed));
    assert!(!receiver.is_healthy());
}

/// Which listener a row of the byte bound and gate table sends to.
#[cfg(all(feature = "governor", feature = "metrics"))]
#[derive(Clone, Copy)]
enum Via {
    Tcp,
    Udp,
}

/// A client of one listener, sending the table's messages in order.
#[cfg(all(feature = "governor", feature = "metrics"))]
enum Sender {
    Tcp(TcpStream),
    Udp(UdpSocket, SocketAddr),
}

#[cfg(all(feature = "governor", feature = "metrics"))]
impl Sender {
    async fn connect(receiver: &SyslogReceiver, via: Via) -> Self {
        match via {
            Via::Tcp => Self::Tcp(
                TcpStream::connect(receiver.tcp_addr().unwrap())
                    .await
                    .unwrap(),
            ),
            Via::Udp => Self::Udp(
                UdpSocket::bind("127.0.0.1:0").await.unwrap(),
                receiver.udp_addr().unwrap(),
            ),
        }
    }

    /// Send messages `first` to `first + count`, a line or a datagram each.
    async fn send(&mut self, first: usize, count: usize) {
        for n in first..first + count {
            let line = message_of_60(n);
            match self {
                Self::Tcp(stream) => stream
                    .write_all(format!("{line}\n").as_bytes())
                    .await
                    .unwrap(),
                Self::Udp(socket, to) => {
                    socket.send_to(line.as_bytes(), *to).await.unwrap();
                }
            }
        }
    }
}

/// Messages the byte bound and governor gate table sends before it reads.
#[cfg(all(feature = "governor", feature = "metrics"))]
const SENT: usize = 3;

/// One row of the byte bound and governor gate table.
#[cfg(all(feature = "governor", feature = "metrics"))]
struct Bounded {
    name: &'static str,
    via: Via,
    max_queued_bytes: u64,
    /// Built with a pressure governor whose latch starts held.
    held: bool,
    /// How many of the `SENT` messages are queued when `recv` first runs.
    queued: usize,
    /// The `transport_dropped_total` counts for `bytes`, `gate` and `queue_full`.
    dropped: [u64; 3],
    /// What the first `recv` returns, and what arrives after the latch is
    /// released and one more message is sent.
    first: &'static [usize],
    then: &'static [usize],
}

/// A message of 60 payload bytes, the `n`th.
#[cfg(all(feature = "governor", feature = "metrics"))]
fn message_of_60(n: usize) -> String {
    format!("<14>m{n}{}", "x".repeat(54))
}

/// The `transport_dropped_total` count with `reason` in a Prometheus render.
#[cfg(all(feature = "governor", feature = "metrics"))]
fn dropped_for(rendered: &str, reason: &str) -> u64 {
    let reason = format!(r#"reason="{reason}""#);
    rendered
        .lines()
        .filter(|l| l.starts_with("transport_dropped_total{") && l.contains(&reason))
        .filter_map(|l| l.rsplit(' ').next()?.parse::<u64>().ok())
        .sum()
}

/// The queue's byte bound stops a TCP read and drops a UDP datagram, counted
/// `bytes`. A held governor does the same, counted `gate` for UDP, and both
/// let go when the queue frees or the latch releases. With no bound and no
/// hold, the count of records is the only limit.
#[cfg(all(feature = "governor", feature = "metrics"))]
#[tokio::test]
async fn the_byte_bound_and_the_governor_gate_stop_reads_and_drop_datagrams() {
    use crate::governor::{AckHeldSource, Hysteresis, PressureSource, UnifiedPressure};

    // The defaults are a queue with no byte bound and a governor not holding.
    let base = |name, via| Bounded {
        name,
        via,
        max_queued_bytes: 0,
        held: false,
        queued: SENT,
        dropped: [0; 3],
        first: &[0, 1, 2],
        then: &[3],
    };
    let cases = [
        Bounded {
            max_queued_bytes: 100,
            queued: 1,
            first: &[0],
            then: &[1, 2, 3],
            ..base("tcp: bytes stop the read", Via::Tcp)
        },
        Bounded {
            max_queued_bytes: 100,
            queued: 1,
            dropped: [2, 0, 0],
            first: &[0],
            ..base("udp: bytes drop a datagram", Via::Udp)
        },
        Bounded {
            held: true,
            queued: 0,
            first: &[],
            then: &[0, 1, 2, 3],
            ..base("tcp: the gate stops the read", Via::Tcp)
        },
        Bounded {
            held: true,
            queued: 0,
            dropped: [0, 3, 0],
            first: &[],
            ..base("udp: the gate drops a datagram", Via::Udp)
        },
        base("tcp: no bound, no hold", Via::Tcp),
        base("udp: no bound, no hold", Via::Udp),
    ];
    let payloads = |indexes: &[usize]| -> Vec<Bytes> {
        indexes
            .iter()
            .map(|&n| Bytes::from(message_of_60(n)))
            .collect()
    };
    let mut failed = Vec::new();
    for case in cases {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let render = recorder.handle();
        // A current-thread runtime runs the listeners on this thread, which sees the recorder.
        let _local = metrics::set_default_local_recorder(&recorder);
        let local = Some("127.0.0.1:0".to_string());
        let config = SyslogListenConfig {
            tcp_address: local.clone().filter(|_| matches!(case.via, Via::Tcp)),
            udp_address: local.filter(|_| matches!(case.via, Via::Udp)),
            max_queued_bytes: case.max_queued_bytes,
            recv_timeout_ms: 150,
            ..keep_cr()
        };
        let latch = Arc::new(AtomicU64::new(if case.held { 100 } else { 0 }));
        let source = AckHeldSource::new(Arc::clone(&latch), 100);
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::new(source) as Arc<dyn PressureSource>],
            Hysteresis::new(0.8, 0.5).unwrap(),
        ));
        let governed = case.held || case.max_queued_bytes == 0;
        let receiver = if governed {
            SyslogReceiver::with_pressure(&config, Some(pressure)).await
        } else {
            SyslogReceiver::new(&config).await
        }
        .unwrap();
        let mut sender = Sender::connect(&receiver, case.via).await;
        sender.send(0, SENT).await;

        let counts = || {
            let rendered = render.render();
            ["bytes", "gate", "queue_full"].map(|reason| dropped_for(&rendered, reason))
        };
        let until = Instant::now() + Duration::from_secs(5);
        while Instant::now() < until
            && (receiver.receiver.lock().await.len() != case.queued || counts() != case.dropped)
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let first: Vec<Bytes> = receiver
            .recv(10)
            .await
            .unwrap()
            .records
            .into_iter()
            .map(|r| r.payload)
            .collect();
        latch.store(0, Ordering::Relaxed);
        sender.send(SENT, 1).await;
        let then: Vec<Bytes> = take(&receiver, case.then.len())
            .await
            .into_iter()
            .map(|(payload, _)| payload)
            .collect();
        let left = receiver.recv(10).await.unwrap().records.len();
        let dropped = counts();
        if first != payloads(case.first)
            || then != payloads(case.then)
            || left != 0
            || dropped != case.dropped
        {
            failed.push(format!(
                "{}: first {} of {:?}, then {} of {:?}, {left} left, dropped {dropped:?} of {:?}",
                case.name,
                first.len(),
                case.first,
                then.len(),
                case.then,
                case.dropped
            ));
        }
        receiver.close().await.unwrap();
    }
    assert!(failed.is_empty(), "\n{}", failed.join("\n"));
}

/// A listener whose task ends reads not ready: the receiver's `transport:syslog`
/// entry and that listener's `transport:syslog:<name>` entry go `Unhealthy`, the
/// other listeners' entries stay `Healthy`, and every entry leaves the registry
/// with the receiver.
#[cfg(feature = "health")]
#[tokio::test]
async fn a_listener_whose_task_ends_reads_not_ready() {
    use crate::health::{
        HealthRegistry,
        HealthStatus::{Healthy, Unhealthy},
    };

    let both = || SyslogListenConfig {
        tcp_address: Some("127.0.0.1:0".into()),
        udp_address: Some("127.0.0.1:0".into()),
        ..keep_cr()
    };
    let udp_only = || SyslogListenConfig {
        udp_address: Some("127.0.0.1:0".into()),
        ..keep_cr()
    };
    let (tcp, udp) = ("transport:syslog:tcp", "transport:syslog:udp");
    // (case, config, listeners whose task is aborted, the receiver healthy after,
    // each listener's entry after)
    let cases = [
        (
            "no task ended",
            both(),
            vec![],
            true,
            vec![(tcp, Healthy), (udp, Healthy)],
        ),
        (
            "the TCP accept task aborted",
            both(),
            vec![0],
            false,
            vec![(tcp, Unhealthy), (udp, Healthy)],
        ),
        (
            "the UDP task aborted",
            both(),
            vec![1],
            false,
            vec![(tcp, Healthy), (udp, Unhealthy)],
        ),
        (
            "both aborted",
            both(),
            vec![0, 1],
            false,
            vec![(tcp, Unhealthy), (udp, Unhealthy)],
        ),
        (
            "a lone UDP listener aborted",
            udp_only(),
            vec![0],
            false,
            vec![(udp, Unhealthy)],
        ),
    ];
    for (name, config, aborted, healthy, entries) in cases {
        let receiver = SyslogReceiver::new(&config).await.unwrap();
        assert_eq!(receiver.listeners.len(), entries.len(), "{name}: listeners");
        for index in aborted {
            let task = receiver.listeners[index].task.clone();
            task.abort();
            tokio::time::timeout(Duration::from_secs(5), async {
                while !task.is_finished() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{name}: the aborted task never ended"));
        }

        assert_eq!(receiver.is_healthy(), healthy, "{name}: receiver");
        let ids: Vec<u64> = receiver.listeners.iter().map(Listener::health_id).collect();
        let overall = receiver.lifecycle.registration_id();
        let status = if healthy { Healthy } else { Unhealthy };
        assert_eq!(
            HealthRegistry::entry(overall),
            Some(("transport:syslog".to_string(), status)),
            "{name}: transport:syslog"
        );
        for (id, (entry, status)) in ids.iter().zip(&entries) {
            assert_eq!(
                HealthRegistry::entry(*id),
                Some(((*entry).to_string(), *status)),
                "{name}: {entry}"
            );
        }

        drop(receiver);
        for id in ids.iter().chain([&overall]) {
            assert_eq!(
                HealthRegistry::entry(*id),
                None,
                "{name}: left the registry"
            );
        }
    }
}

/// A TLS connection frames as TCP does, behind the handshake.
#[tokio::test]
async fn tls_records_arrive_after_the_handshake() {
    let dir = tempfile::tempdir().unwrap();
    let ca = TestCa::new("syslog receiver test CA");
    let server = ca.server("receiver");
    let (cert, key) = (dir.path().join("server.pem"), dir.path().join("server.key"));
    write(&cert, &server.cert_pem);
    write(&key, &server.key_pem);
    let receiver = SyslogReceiver::new(&SyslogListenConfig {
        tls_address: Some("127.0.0.1:0".into()),
        tls: Some(ServerTlsConfig {
            reload_interval_secs: 0,
            ..ServerTlsConfig::from_files(cert, key)
        }),
        ..SyslogListenConfig::default()
    })
    .await
    .unwrap();
    assert_eq!(receiver.delivery_guarantee(), DeliveryGuarantee::Written);

    let tcp = TcpStream::connect(receiver.tls_addr().unwrap())
        .await
        .unwrap();
    let name = rustls_pki_types::ServerName::try_from("localhost").unwrap();
    let mut tls = connector(&ca.pem(), None, &[])
        .connect(name, tcp)
        .await
        .unwrap();
    tls.write_all(b"6 <14>ab<14>cd\r\n").await.unwrap();
    tls.shutdown().await.unwrap();
    let records: Vec<Bytes> = take(&receiver, 2)
        .await
        .into_iter()
        .map(|(r, _)| r)
        .collect();
    assert_eq!(records, [&b"<14>ab"[..], b"<14>cd"], "CRs strip by default");
}

/// Whether the server closes `stream` within 5 s, reading and keeping anything
/// it sends first.
async fn closed_by_server(stream: &mut TcpStream) -> bool {
    use tokio::io::AsyncReadExt;
    let mut buf = [0_u8; 64];
    loop {
        match tokio::time::timeout(Duration::from_secs(5), stream.read(&mut buf)).await {
            Ok(Ok(0) | Err(_)) => return true,
            Ok(Ok(_)) => {}
            Err(_elapsed) => return false,
        }
    }
}

/// The IP filter closes a TCP connection from a sender it does not take as
/// it is accepted, and drops its datagrams, queueing nothing of either. A
/// sender it takes is read as usual.
#[tokio::test]
async fn the_ip_filter_turns_away_senders_it_does_not_take() {
    let listen = |mode, cidr: &str| SyslogListenConfig {
        tcp_address: Some("127.0.0.1:0".into()),
        udp_address: Some("127.0.0.1:0".into()),
        ip_filter: IpFilterConfig {
            mode,
            cidrs: vec![cidr.into()],
        },
        recv_timeout_ms: 50,
        ..SyslogListenConfig::default()
    };
    // (mode, cidr, whether loopback is taken)
    let cases = [
        (IpFilterMode::Allowlist, "10.0.0.0/8", false),
        (IpFilterMode::Allowlist, "127.0.0.0/8", true),
        (IpFilterMode::Denylist, "127.0.0.1/32", false),
        (IpFilterMode::Denylist, "::1/128", true),
    ];
    for (mode, cidr, taken) in cases {
        let receiver = SyslogReceiver::new(&listen(mode, cidr)).await.unwrap();
        let mut tcp = TcpStream::connect(receiver.tcp_addr().unwrap())
            .await
            .unwrap();
        if taken {
            tcp.write_all(b"<14>tcp\n").await.unwrap();
        } else {
            assert!(
                closed_by_server(&mut tcp).await,
                "{mode:?} {cidr}: TCP left open"
            );
            let _ = tcp.write_all(b"<14>tcp\n").await;
        }
        let udp = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        udp.send_to(b"<14>udp", receiver.udp_addr().unwrap())
            .await
            .unwrap();
        let got = if taken {
            take(&receiver, 2).await.len()
        } else {
            tokio::time::sleep(Duration::from_millis(300)).await;
            receiver.recv(10).await.unwrap().records.len()
        };
        assert_eq!(got, if taken { 2 } else { 0 }, "{mode:?} {cidr}");
        receiver.close().await.unwrap();
    }
}

/// Past `max_connections` a connection is closed as it is accepted, and the
/// place a closed one held is taken by the next. Each TCP and TLS listener
/// has its own cap.
#[tokio::test]
async fn a_listener_holds_at_most_max_connections() {
    let receiver = SyslogReceiver::new(&SyslogListenConfig {
        tcp_address: Some("127.0.0.1:0".into()),
        max_connections: 1,
        recv_timeout_ms: 50,
        ..SyslogListenConfig::default()
    })
    .await
    .unwrap();
    let addr = receiver.tcp_addr().unwrap();
    let mut first = TcpStream::connect(addr).await.unwrap();
    first.write_all(b"<14>first\n").await.unwrap();
    assert_eq!(take(&receiver, 1).await.len(), 1, "the first is read");
    let mut second = TcpStream::connect(addr).await.unwrap();
    assert!(
        closed_by_server(&mut second).await,
        "the second is over the cap"
    );
    drop(first);
    let mut third = None;
    let until = Instant::now() + Duration::from_secs(5);
    while third.is_none() && Instant::now() < until {
        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"<14>third\n").await.unwrap();
        stream.shutdown().await.unwrap();
        if take(&receiver, 1).await.len() == 1 {
            third = Some(stream);
        }
    }
    assert!(third.is_some(), "the first's place was never given back");
}

/// A connection that sends nothing within `first_byte_timeout_ms` is closed,
/// and one whose first byte comes in time is read.
#[tokio::test]
async fn a_connection_that_sends_nothing_is_closed() {
    let receiver = SyslogReceiver::new(&SyslogListenConfig {
        tcp_address: Some("127.0.0.1:0".into()),
        first_byte_timeout_ms: 200,
        recv_timeout_ms: 50,
        ..SyslogListenConfig::default()
    })
    .await
    .unwrap();
    let addr = receiver.tcp_addr().unwrap();
    let started = Instant::now();
    let mut silent = TcpStream::connect(addr).await.unwrap();
    assert!(
        closed_by_server(&mut silent).await,
        "a silent connection kept"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(200),
        "closed early"
    );

    let mut prompt = TcpStream::connect(addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    prompt.write_all(b"<14>a\n").await.unwrap();
    tokio::time::sleep(Duration::from_millis(400)).await;
    prompt.write_all(b"<14>b\n").await.unwrap();
    assert_eq!(
        take(&receiver, 2).await.len(),
        2,
        "a prompt sender is read on"
    );
}

/// A config with nothing to listen on, or a TLS listener without its TLS, is
/// refused naming what to set.
#[tokio::test]
async fn a_config_that_cannot_listen_is_refused() {
    let tls = Some(ServerTlsConfig::from_files("/nowhere.pem", "/nowhere.key"));
    let local = Some("127.0.0.1:0".to_string());
    // (case, config, error text)
    let cases = [
        (
            "no listener",
            SyslogListenConfig::default(),
            "set tcp_address",
        ),
        (
            "tls address alone",
            SyslogListenConfig {
                tls_address: local.clone(),
                ..SyslogListenConfig::default()
            },
            "go together",
        ),
        (
            "tls section alone",
            SyslogListenConfig {
                tcp_address: local.clone(),
                tls,
                ..SyslogListenConfig::default()
            },
            "go together",
        ),
        (
            "not an address",
            SyslogListenConfig {
                udp_address: Some("logs:514".into()),
                ..SyslogListenConfig::default()
            },
            "udp_address `logs:514` is not ip:port",
        ),
        (
            "an allowlist of nothing",
            SyslogListenConfig {
                tcp_address: local.clone(),
                ip_filter: IpFilterConfig {
                    mode: IpFilterMode::Allowlist,
                    cidrs: Vec::new(),
                },
                ..SyslogListenConfig::default()
            },
            "an allowlist with no cidrs",
        ),
        (
            "no queue",
            SyslogListenConfig {
                tcp_address: local.clone(),
                recv_buffer_size: 0,
                ..SyslogListenConfig::default()
            },
            "must be above 0",
        ),
        (
            "a UDP batch past recvmmsg's limit",
            SyslogListenConfig {
                tcp_address: local,
                udp_batch_size: 1025,
                ..SyslogListenConfig::default()
            },
            "at most 1024",
        ),
    ];
    for (case, config, want) in cases {
        let err = SyslogReceiver::new(&config)
            .await
            .err()
            .map(|e| e.to_string());
        assert!(
            err.as_deref().is_some_and(|e| e.contains(want)),
            "{case}: {err:?}"
        );
    }
}

/// `type: syslog` with a `listen` section builds the receiver.
#[tokio::test]
async fn the_factory_builds_a_syslog_receiver_from_listen() {
    use crate::transport::{AnyReceiver, SyslogConfig, TransportConfig, TransportType};
    let config = TransportConfig {
        transport_type: TransportType::Syslog,
        syslog: Some(SyslogConfig {
            listen: Some(SyslogListenConfig {
                tcp_address: Some("127.0.0.1:0".into()),
                ..SyslogListenConfig::default()
            }),
            ..SyslogConfig::default()
        }),
        ..TransportConfig::default()
    };
    let receiver = AnyReceiver::from_transport_config(&config).await.unwrap();
    assert_eq!(
        (receiver.name(), receiver.delivery_guarantee()),
        ("syslog", DeliveryGuarantee::Written)
    );
    receiver.close().await.unwrap();
}

/// Every key reaches the config through the cascade, from YAML and from the
/// environment, which wins.
#[cfg(feature = "config")]
#[test]
fn every_listen_key_reaches_the_config_through_the_cascade() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("settings.yaml"),
        "transport:\n  syslog:\n    listen:\n      tcp_address: 0.0.0.0:1514\n      \
         tls_address: 0.0.0.0:6514\n      udp_address: 0.0.0.0:514\n      tls:\n        \
         cert_file: /etc/tls/s.pem\n        key_file: /etc/tls/s.key\n      \
         max_message_bytes: 1000\n      max_frame_bytes: 2000\n      carriage_returns: keep\n      \
         tcp_keepalive_secs: 3\n      idle_timeout_ms: 4\n      frame_timeout_ms: 5\n      \
         udp_recv_buffer_bytes: 6\n      udp_batch_size: 7\n      recv_buffer_size: 8\n      \
         max_queued_bytes: 12\n      recv_timeout_ms: 9\n      first_byte_timeout_ms: 10\n      max_connections: 11\n      tcp_recv_buffer_bytes: 13\n      \
         ip_filter:\n        mode: denylist\n        cidrs: [\"10.0.0.0/8\"]\n      \
         filters_in:\n        - expression: 'level == \"debug\"'\n          action: drop\n",
    )
    .unwrap();
    temp_env::with_vars(
        [
            (
                "SYSLOGR__TRANSPORT__SYSLOG__LISTEN__UDP_BATCH_SIZE",
                Some("70"),
            ),
            (
                "SYSLOGR__TRANSPORT__SYSLOG__LISTEN__CARRIAGE_RETURNS",
                Some("strip"),
            ),
            (
                "SYSLOGR__TRANSPORT__SYSLOG__LISTEN__FIRST_BYTE_TIMEOUT_MS",
                Some("100"),
            ),
            (
                "SYSLOGR__TRANSPORT__SYSLOG__LISTEN__MAX_CONNECTIONS",
                Some("110"),
            ),
            (
                "SYSLOGR__TRANSPORT__SYSLOG__LISTEN__IP_FILTER__MODE",
                Some("allowlist"),
            ),
        ],
        || {
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "SYSLOGR".to_string(),
                config_paths: vec![dir.path().to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap();
        },
    );
    let cfg = SyslogListenConfig::from_cascade().unwrap();
    let want = SyslogListenConfig {
        tcp_address: Some("0.0.0.0:1514".into()),
        tls_address: Some("0.0.0.0:6514".into()),
        udp_address: Some("0.0.0.0:514".into()),
        tls: Some(ServerTlsConfig::from_files(
            "/etc/tls/s.pem",
            "/etc/tls/s.key",
        )),
        max_message_bytes: 1000,
        max_frame_bytes: 2000,
        carriage_returns: CarriageReturns::Strip,
        tcp_keepalive_secs: 3,
        idle_timeout_ms: 4,
        frame_timeout_ms: 5,
        udp_recv_buffer_bytes: 6,
        udp_batch_size: 70,
        recv_buffer_size: 8,
        max_queued_bytes: 12,
        recv_timeout_ms: 9,
        first_byte_timeout_ms: 100,
        max_connections: 110,
        tcp_recv_buffer_bytes: Some(13),
        ip_filter: IpFilterConfig {
            mode: IpFilterMode::Allowlist,
            cidrs: vec!["10.0.0.0/8".into()],
        },
        filters_in: cfg.filters_in.clone(),
    };
    assert_eq!(cfg, want);
    assert_eq!(cfg.filters_in.len(), 1);
    let section = crate::transport::SyslogConfig::from_cascade().unwrap();
    assert_eq!(section.listen, Some(want));
}
