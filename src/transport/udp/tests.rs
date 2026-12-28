// Project:   scalo
// File:      src/transport/udp/tests.rs
// Purpose:   One-way UDP over links that lose packets, and past every limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::time::Instant;

use super::assemble::{Assembler, Limits, MESSAGE_BYTES, Records, write_message};
use super::packet::{Heartbeat, Repair, Session, write_heartbeat};
use super::send::Packets;
use super::{SENDER_HEADER, UdpConfig, UdpListenConfig, UdpReceiver, UdpTransport};
use crate::transport::factory::{AnyReceiver, AnySender};
use crate::transport::in_flight::InFlightBudget;
use crate::transport::traits::{TransportBase, TransportReceiver, TransportSender};
use crate::transport::types::{SendResult, TransportConfig, TransportType};
use crate::transport::work_batch::{Record, RecordMeta};
use crate::transport::{DeadLetterReason, DeliveryRequirement, PayloadFormat, TransportError};

const REPAIR: Repair = Repair {
    percent: 20,
    burst: 100,
};
const IDLE: Duration = Duration::from_secs(1);
/// Bytes of a message in each datagram of the default 1,400.
const PIECE: usize = 1354;
const BUDGET: usize = 256 << 20;

/// Numbers that look random and are the same every run (splitmix64).
struct Dice(u64);

impl Dice {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, most: usize) -> usize {
        usize::try_from(self.next() % most as u64).unwrap()
    }

    fn payload(&mut self, len: usize) -> Bytes {
        (0..len).map(|_| self.next().to_le_bytes()[7]).collect()
    }
}

fn record(payload: impl Into<Bytes>) -> Record {
    Record {
        payload: payload.into(),
        key: Some(Arc::from("topic")),
        headers: vec![(Arc::from("h"), Bytes::from_static(b"v"))],
        metadata: RecordMeta {
            timestamp_ms: Some(5),
            format: PayloadFormat::Auto,
        },
    }
}

/// A message's data packets, then its repair packets.
type Sent = (Vec<Vec<u8>>, Vec<Vec<u8>>);

/// A sender with no socket.
struct Source {
    session: Session,
    next: u64,
    records: u64,
}

impl Source {
    fn new(session: u8) -> Self {
        Self {
            session: [session; 16],
            next: 0,
            records: 0,
        }
    }

    fn message(&mut self, payloads: &[Bytes]) -> Sent {
        let frame = |payload: &Bytes| record(payload.clone()).encode();
        let frames: Vec<Vec<u8>> = payloads.iter().map(frame).collect();
        let text = write_message(self.records, "name", &frames);
        let packets = Packets::of(&text, 1400, REPAIR, self.session, self.next).unwrap();
        self.next += 1;
        self.records += payloads.len() as u64;
        let split = |all: &[u8]| all.chunks(packets.size).map(<[u8]>::to_vec).collect();
        (split(&packets.data), split(&packets.repair))
    }

    /// The six packets of a message of one short record.
    fn one(&mut self, payload: &'static str) -> Vec<Vec<u8>> {
        let (data, repair) = self.message(&[Bytes::from_static(payload.as_bytes())]);
        data.into_iter().chain(repair).collect()
    }

    fn beat(&self, is_last: bool) -> Vec<u8> {
        write_heartbeat(&Heartbeat {
            session: self.session,
            next: self.next,
            records: self.records,
            is_last,
            name: "name",
        })
    }
}

/// A receiver with no socket, on a clock the test moves.
struct Sink {
    assembler: Assembler,
    budget: InFlightBudget,
    now: Instant,
    got: Vec<Bytes>,
    /// The records whose room `recv` hasn't given back, when a test `keeps` them.
    held: Vec<Records>,
    keeps: bool,
}

impl Sink {
    fn new(limits: Limits, in_flight: usize) -> Self {
        let budget = InFlightBudget::new(in_flight).unwrap();
        Self {
            assembler: Assembler::new(limits, budget.clone()),
            budget,
            now: Instant::now(),
            got: Vec::new(),
            held: Vec::new(),
            keeps: false,
        }
    }

    fn take(&mut self, packets: &[Vec<u8>]) {
        for packet in packets {
            self.packet(packet, false);
        }
    }

    fn packet(&mut self, packet: &[u8], is_held: bool) {
        let Some(whole) = self.assembler.packet(packet, is_held, self.now) else {
            return;
        };
        let (finished, records) = whole.read(100);
        self.assembler.finish(&finished, self.now);
        if let Some(records) = records {
            assert_eq!(&*records.sender, "name");
            let payloads = records.list.iter().map(|r| r.payload.clone());
            self.got.extend(payloads);
            if self.keeps {
                self.held.push(records);
            }
        }
    }

    /// Move the clock on by `time`, looking things over as a receiver does.
    fn wait(&mut self, time: Duration) {
        let end = self.now + time;
        while self.now < end {
            self.now += IDLE / 4;
            self.assembler.tick(self.now);
        }
    }

    fn count(&self, name: &str) -> u64 {
        let counts = &self.assembler.tally.counts;
        counts.get(name).copied().unwrap_or_default()
    }
}

fn limits() -> Limits {
    UdpListenConfig::default().limits()
}

/// Every message is made whole through random loss, a gap, and both at once. A
/// gap takes the data or half the repair packets, which go apart in time.
#[test]
fn a_link_that_loses_packets_loses_no_message() {
    // (percent lost at random, packets lost in a row)
    for (percent, gap) in [(1, 0), (3, 0), (5, 0), (0, 20), (0, 100), (5, 100)] {
        // (data packets, messages)
        for (data, messages) in [(1, 400), (2, 200), (3, 200), (10, 50), (100, 20), (775, 3)] {
            let mut dice = Dice(percent * 1000 + (gap + data) as u64);
            // The largest here is a little over the default 1 MiB.
            let limits = Limits {
                max_message: 2 << 20,
                ..limits()
            };
            let (mut source, mut sink) = (Source::new(1), Sink::new(limits, BUDGET));
            let mut sent = Vec::new();
            for _ in 0..messages {
                let shorter = dice.below(PIECE / 2).min((data - 1) * PIECE);
                let payload = dice.payload(data * PIECE - 200 - shorter);
                sent.push(payload.clone());
                let (first, mut repair) = source.message(&[payload]);
                assert_eq!(first.len(), data);
                let second = repair.split_off(repair.len().div_ceil(2));
                let hit = dice.below(3);
                for (at, packets) in [first, repair, second].iter().enumerate() {
                    let from = dice.below(packets.len());
                    let gone = if at == hit { from..from + gap } else { 0..0 };
                    for (place, packet) in packets.iter().enumerate() {
                        let is_lost = gone.contains(&place) || dice.next() % 100 < percent;
                        if !is_lost {
                            sink.packet(packet, false);
                        }
                    }
                }
            }
            let what = format!("{percent}% and {gap} in a row, {data} data packets");
            sink.wait(IDLE * 3);
            assert_eq!(sink.count("incomplete") + sink.count("lost"), 0, "{what}");
            assert!(sink.got == sent, "{what}: {} records", sink.got.len());
            assert_eq!(sink.budget.available(), BUDGET, "{what}");
        }
    }
}

/// The bytes on the wire are the same with every version of the repair code, so
/// a receiver reads a newer sender.
#[test]
fn the_packets_do_not_change() {
    let mut got = Vec::new();
    for data in [1, 3, 775] {
        let byte = |at: usize| u8::try_from(at * 7 % 251).unwrap();
        let payload: Bytes = (0..data * PIECE - 100).map(byte).collect();
        let (first, repair) = Source::new(3).message(&[payload]);
        assert_eq!(first.len(), data);
        let all: Vec<u8> = first.into_iter().chain(repair).flatten().collect();
        got.push(crc32c::crc32c(&all));
    }
    assert_eq!(got, [2_073_209_822, 2_281_963_812, 2_238_876_998]);
}

/// What each message comes to, and what is missing.
#[test]
fn each_message_is_counted_once() {
    let mut source = Source::new(1);
    let messages: Vec<_> = (0..6).map(|_| source.one("x")).collect();
    let (large, _) = source.message(&[Bytes::from(vec![7; 5 * PIECE])]);
    let after = source.one("last");
    let mut sink = Sink::new(limits(), BUDGET);
    // The first by its data packet, and again, the second by a repair packet.
    sink.take(&messages[0][..1]);
    sink.take(&messages[0]);
    sink.take(&messages[1][3..4]);
    // One wrong byte in the only packet of the third, the fifth before the
    // fourth, and nothing of the sixth.
    let mut wrong = messages[2][0].clone();
    wrong[60] ^= 1;
    sink.packet(&wrong, false);
    sink.take(&messages[4]);
    sink.take(&messages[3]);
    sink.take(&large[..3]);
    sink.take(&large[..1]);
    sink.take(&after);
    sink.packet(&source.beat(false), false);
    assert_eq!(sink.got, ["x", "x", "x", "x", "last"]);
    sink.wait(IDLE * 2);
    for (name, want) in [
        ("received", 4),
        ("repaired", 1),
        ("incomplete", 1),
        ("lost", 2),
        ("crc", 1),
        ("repeat", 1),
        ("udp_records_lost_total", 3),
    ] {
        assert_eq!(sink.count(name), want, "{name}");
    }
    // Nothing starts again for a message given up on.
    let late = sink.count("late");
    sink.take(&large);
    assert_eq!(sink.count("late"), late + large.len() as u64);
    assert_eq!(sink.budget.available(), BUDGET);
}

/// Senders begin late, end, come back and are told apart.
#[test]
fn sessions_come_and_go() {
    let mut sink = Sink::new(limits(), BUDGET);
    let (mut first, mut second) = (Source::new(1), Source::new(2));
    sink.take(&first.one("a"));
    sink.take(&second.one("b"));
    assert_eq!(sink.assembler.sessions(), 2);
    // One says it is closing, and the other goes quiet.
    sink.packet(&first.beat(true), false);
    sink.wait(IDLE * 3);
    assert_eq!((sink.assembler.sessions(), sink.count("known")), (1, 1));
    sink.packet(&first.beat(true), false);
    assert_eq!(sink.assembler.sessions(), 1, "a last heartbeat sent again");
    sink.wait(Duration::from_mins(1));
    assert_eq!((sink.assembler.sessions(), sink.count("unknown")), (0, 1));
    // It comes back, with two messages lost in between.
    let missed = [second.one("c"), second.one("d")];
    sink.take(&second.one("e"));
    sink.wait(IDLE * 2);
    let late = sink.count("late");
    sink.take(&missed[0]);
    assert_eq!((sink.count("lost"), sink.count("late")), (2, late + 6));
    assert_eq!(sink.got, ["a", "b", "e"]);
    // A receiver that starts now wasn't there for the first thousand.
    let mut sink = Sink::new(limits(), BUDGET);
    (second.next, second.records) = (1000, 4000);
    sink.take(&second.one("f"));
    second.next += 1;
    sink.take(&second.one("g"));
    sink.wait(IDLE * 2);
    assert_eq!(sink.count("udp_sessions_joined_late_total"), 1);
    assert_eq!((sink.count("lost"), sink.got.len()), (1, 2));
}

/// A full table lets go of a sender that has gone quiet, never one in use.
#[test]
fn a_full_table_keeps_the_senders_in_use() {
    let limits = Limits {
        max_sessions: 2,
        ..limits()
    };
    let mut sink = Sink::new(limits, BUDGET);
    let mut sources = [Source::new(1), Source::new(2), Source::new(3)];
    let (unfinished, _) = sources[0].message(&[Bytes::from(vec![7; 5 * PIECE])]);
    sink.take(&unfinished[..1]);
    sink.take(&sources[1].one("a"));
    sink.take(&sources[2].one("b"));
    assert_eq!((sink.count("sessions_full"), sink.got.len()), (6, 1));
    sink.now += IDLE;
    sink.take(&unfinished[1..2]);
    sink.take(&sources[2].one("c"));
    assert_eq!((sink.assembler.sessions(), sink.got.len()), (2, 2));
    assert_eq!(sink.count("unknown"), 1);
    // Its message is whole and being read, however long that takes.
    let whole = unfinished[2..].iter().find_map(|packet| {
        let now = sink.now;
        sink.assembler.packet(packet, false, now)
    });
    sink.now += IDLE;
    sink.take(&sources[2].one("d"));
    sink.take(&sources[1].one("e"));
    let (finished, _) = whole.unwrap().read(100);
    sink.assembler.finish(&finished, sink.now);
    assert_eq!((sink.count("received"), sink.got.len()), (4, 3));
}

/// A message with no room is refused whole, and one sender's share leaves the
/// rest of the budget to the others.
#[test]
fn messages_past_the_budget_are_refused() {
    let limits = Limits {
        max_session_bytes: 8 * MESSAGE_BYTES,
        ..limits()
    };
    let mut sink = Sink::new(limits, 12 * MESSAGE_BYTES);
    sink.keeps = true;
    let mut greedy = Source::new(1);
    for _ in 0..50 {
        sink.take(&greedy.one("x"));
    }
    let taken = sink.got.len();
    assert!((4..=8).contains(&taken), "{taken} messages");
    assert_eq!(sink.count("refused"), 50 - taken as u64);
    let mut other = Source::new(2);
    for _ in 0..50 {
        sink.take(&other.one("y"));
    }
    assert!(sink.got.len() > taken, "the other sender had no room");
    assert!(sink.budget.available() < 2 * MESSAGE_BYTES);
    // What was refused isn't lost as well, and room comes back with `recv`.
    sink.wait(IDLE * 2);
    assert_eq!(sink.count("lost"), 0);
    let refused = sink.count("refused");
    sink.held.clear();
    assert_eq!(sink.budget.available(), 12 * MESSAGE_BYTES);
    let before = sink.got.len();
    sink.take(&greedy.one("z"));
    assert_eq!(sink.got.len(), before + 1);
    // Small records take more room than the message they came in.
    let (small, _) = Source::new(3).message(&vec![Bytes::new(); 100]);
    sink.take(&small);
    assert_eq!(sink.got.len(), before + 1);
    assert_eq!(sink.count("refused"), 1 + refused);
}

/// While intake is held a message under way goes on, and a new one is refused.
#[test]
fn a_held_receiver_finishes_what_it_began() {
    let mut sink = Sink::new(limits(), BUDGET);
    let mut source = Source::new(1);
    let payload = Bytes::from(vec![7; 5 * PIECE]);
    let (first, _) = source.message(std::slice::from_ref(&payload));
    sink.packet(&first[0], false);
    for packet in first[1..].iter().chain(&source.one("new")) {
        sink.packet(packet, true);
    }
    assert_eq!(sink.got, [payload]);
    assert_eq!((sink.count("refused"), sink.count("late")), (1, 5));
}

/// Passes datagrams on to `to`, but those `loses` says.
async fn relay(to: SocketAddr, mut loses: impl FnMut() -> bool + Send + 'static) -> SocketAddr {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let address = socket.local_addr().unwrap();
    tokio::spawn(async move {
        let mut buf = vec![0; 64 * 1024];
        while let Ok((len, _)) = socket.recv_from(&mut buf).await {
            if !loses() {
                socket.send_to(&buf[..len], to).await.unwrap();
            }
        }
    });
    address
}

async fn receive(receiver: &UdpReceiver, count: usize) -> Vec<Record> {
    let mut got = Vec::new();
    let all = async {
        while got.len() < count {
            got.extend(receiver.recv(64).await.unwrap().records);
        }
    };
    let ended = tokio::time::timeout(Duration::from_secs(20), all).await;
    ended.expect("not received in 20 seconds");
    got
}

fn listen() -> UdpListenConfig {
    UdpListenConfig {
        address: "127.0.0.1:0".into(),
        ..UdpListenConfig::default()
    }
}

fn to(receiver: &UdpReceiver) -> UdpConfig {
    UdpConfig {
        address: receiver.local_addr().unwrap().to_string(),
        ..UdpConfig::default()
    }
}

/// Records of every size cross a real socket and a link that loses one packet in
/// twenty, each as it was sent and with its sender's name.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn records_cross_a_link_that_loses_packets() {
    let receiver = UdpReceiver::new(&listen()).unwrap();
    let mut dice = Dice(11);
    let through = relay(receiver.local_addr().unwrap(), move || dice.below(20) == 0).await;
    let sender = UdpTransport::new(&UdpConfig {
        address: through.to_string(),
        sender: Some("edge-7".into()),
        max_message_bytes: 300_000,
        ..UdpConfig::default()
    })
    .unwrap();
    sender.healthcheck().await.unwrap();
    let sizes = [1, 10, 1300, 1400, 20_000, 200_000, 250_000];
    let large = |len| {
        let mut record = record(vec![b'p'; len]);
        record.headers.push((SENDER_HEADER.into(), "forged".into()));
        record
    };
    let sent = sizes.map(large);
    std::assert_matches!(sender.send_batch(&sent).await, SendResult::Ok);
    std::assert_matches!(sender.send_record(&sent[0]).await, SendResult::Ok);
    sender.close().await.unwrap();
    std::assert_matches!(
        sender.send_batch(&sent).await,
        SendResult::Fatal(TransportError::Closed)
    );
    let mut got = receive(&receiver, sent.len() + 1).await;
    got.sort_by_key(|record| record.payload.len());
    let mut lens: Vec<usize> = got.iter().map(|record| record.payload.len()).collect();
    lens.dedup();
    assert_eq!(lens, sizes);
    for record in &got {
        assert_eq!(record.key.as_deref(), Some("topic"));
        assert_eq!(record.metadata.timestamp_ms, Some(5));
        assert_eq!(record.headers.len(), 2, "the forged name is gone");
        let headers = record.headers.iter().map(|(k, v)| (&**k, &**v));
        let headers: HashMap<&str, &[u8]> = headers.collect();
        let want: [(&str, &[u8]); 2] = [(SENDER_HEADER, b"edge-7"), ("h", b"v")];
        assert_eq!(headers, HashMap::from(want));
    }
    receiver.close().await.unwrap();
    std::assert_matches!(receiver.recv(1).await, Err(TransportError::Closed));
}

/// A sender whose link is cut is dropped once it has been quiet for
/// `session_idle_ms`, with no other packet to prompt it, and a closed receiver's
/// address is free.
#[tokio::test]
async fn a_session_ends_by_itself() {
    let capture = crate::transport::core::capture::Capture::default();
    let _recording = metrics::set_default_local_recorder(&capture);
    let config = UdpListenConfig {
        message_idle_ms: 100,
        session_idle_ms: 1500,
        ..listen()
    };
    let receiver = UdpReceiver::new(&config).unwrap();
    let is_cut = Arc::new(AtomicBool::new(false));
    let cut = is_cut.clone();
    let lose = move || cut.load(Ordering::Relaxed);
    let through = relay(receiver.local_addr().unwrap(), lose).await;
    let sender = UdpTransport::new(&UdpConfig {
        address: through.to_string(),
        heartbeat_ms: 100,
        ..UdpConfig::default()
    })
    .unwrap();
    std::assert_matches!(sender.send_record(&record("a")).await, SendResult::Ok);
    assert_eq!(receive(&receiver, 1).await.len(), 1);
    let ended = "udp_sessions_ended_total{tail=\"known\"}";
    // Its heartbeats alone keep it, and say how much it sent.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert!(!capture.series().contains(ended), "it is still in use");
    is_cut.store(true, Ordering::Relaxed);
    let ending = async {
        while !capture.series().contains(ended) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let ending = tokio::time::timeout(Duration::from_secs(10), ending).await;
    ending.expect("the session ends");

    let address = receiver.local_addr().unwrap().to_string();
    receiver.close().await.unwrap();
    UdpReceiver::new(&UdpListenConfig { address, ..config }).expect("the address is free");
}

/// A record no message can hold is dead-lettered, and the rest of its block goes.
#[tokio::test]
async fn a_record_too_large_is_dead_lettered() {
    let receiver = UdpReceiver::new(&listen()).unwrap();
    let sender = UdpTransport::new(&UdpConfig {
        max_message_bytes: 1000,
        ..to(&receiver)
    })
    .unwrap();
    let block = [record("a"), record(vec![0; 1000]), record("b")];
    std::assert_matches!(sender.send_batch(&block).await, SendResult::FilteredDlq);
    let got = receive(&receiver, 2).await;
    assert_eq!(
        (&got[0].payload[..], &got[1].payload[..]),
        (&b"a"[..], &b"b"[..])
    );
    assert_eq!(sender.dead_letter_reason(&block[0]), None);
    std::assert_matches!(
        sender.dead_letter_reason(&block[1]),
        Some(DeadLetterReason::TooLarge { .. })
    );
}

/// The rate holds, and a sender with nowhere to send hands its records back.
#[tokio::test]
async fn a_sender_keeps_to_its_rate() {
    let receiver = UdpReceiver::new(&listen()).unwrap();
    let sender = UdpTransport::new(&UdpConfig {
        rate_bytes_per_sec: 1_000_000,
        ..to(&receiver)
    })
    .unwrap();
    let started = Instant::now();
    let large = record(vec![0; 200_000]);
    std::assert_matches!(sender.send_record(&large).await, SendResult::Ok);
    let took = started.elapsed();
    assert!(took >= Duration::from_millis(170), "200 kB took {took:?}");
    receive(&receiver, 1).await;

    // Sixteen of the largest datagrams are more than one send takes.
    let jumbo = UdpTransport::new(&UdpConfig {
        datagram_bytes: 8972,
        ..to(&receiver)
    })
    .unwrap();
    std::assert_matches!(jumbo.send_record(&large).await, SendResult::Ok);
    receive(&receiver, 1).await;

    let nowhere = UdpTransport::new(&UdpConfig {
        address: "no-such-host.invalid:7400".into(),
        ..UdpConfig::default()
    })
    .unwrap();
    let sent = nowhere.send_record(&record("x")).await;
    std::assert_matches!(sent, SendResult::Backpressured);
    assert!(nowhere.healthcheck().await.is_err());
    assert!(nowhere.is_healthy());
}

/// The factory builds both ends, and a sender only where the config says that
/// nothing is confirmed.
#[tokio::test]
async fn the_factory_wants_delivery_none() {
    let config = |delivery, udp| TransportConfig {
        transport_type: TransportType::Udp,
        delivery,
        udp: Some(udp),
        ..TransportConfig::default()
    };
    let listening = UdpConfig {
        listen: Some(listen()),
        ..UdpConfig::default()
    };
    let listening = config(DeliveryRequirement::default(), listening);
    let receiver = AnyReceiver::from_transport_config(&listening).await;
    let AnyReceiver::Udp(receiver) = receiver.unwrap() else {
        panic!("not a UDP receiver");
    };
    for asked in [DeliveryRequirement::Ack, DeliveryRequirement::Flush] {
        let sending = config(asked, to(&receiver));
        let built = AnySender::from_transport_config(&sending).await;
        assert!(built.is_err(), "{asked:?}");
    }
    let sending = config(DeliveryRequirement::None, to(&receiver));
    let sender = AnySender::from_transport_config(&sending).await.unwrap();
    let sent = sender.send("topic", "x".into()).await;
    std::assert_matches!(sent, SendResult::Ok);
    let got = receive(&receiver, 1).await;
    assert_eq!(got[0].key.as_deref(), Some("topic"));
}
