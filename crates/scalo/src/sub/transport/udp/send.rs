// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/send.rs
// Purpose:   One-way UDP sender: paced packets, repair packets behind them, heartbeats
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use quinn_udp::{Transmit, UdpSocketState};
use reed_solomon_simd::ReedSolomonEncoder;
use tokio::io::Interest;
use tokio::net::UdpSocket;
use tokio::sync::{Mutex, OwnedMutexGuard, mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, sleep_until};
use tokio_util::sync::CancellationToken;

use super::assemble::write_message;
use super::config::{UdpConfig, UdpListenConfig};
use super::packet::{
    Heartbeat, Layout, MIN_MESSAGE, PIECE_HEAD, Piece, Repair, Session, WIRE_BYTES,
    write_heartbeat, write_piece,
};
use crate::transport::ack::DeadLetterReason;
use crate::transport::core::{Lifecycle, Meter};
use crate::transport::delivery::DeliveryGuarantee;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::{TransportFilterEngine, TransportFilterTierConfig};
use crate::transport::traits::{TransportBase, TransportSender};
use crate::transport::types::{BlockOutcome, PayloadFormat, SendResult};
use crate::transport::work_batch::{Record, RecordMeta};

/// Bytes of repair packets waiting for their time, past which a send waits.
const MOST_WAITING: usize = 32 * 1024 * 1024;

/// The most datagrams handed to the kernel at once.
const MOST_SEGMENTS: usize = 16;

/// The most bytes in those, which is what one UDP send takes.
const MOST_SENT: usize = 65_000;

/// How far a late wake may let the rate catch up.
const CATCH_UP: Duration = Duration::from_millis(5);

/// Times a run of packets is tried, over 62 ms in all.
const TRIES: u32 = 6;

/// Repair packets that fail this many times in a row take the rest with them, as
/// each would try for as long, with sends and a close waiting behind.
const MOST_FAILED: u32 = 3;

/// Parts of a second in the longest run of packets, so a low rate sends few at
/// once and what falls due in between can go.
const RUNS_A_SECOND: u64 = 100;

/// The last heartbeats and the time between them.
const LAST_BEATS: u32 = 3;
const LAST_BEAT_GAP: Duration = Duration::from_millis(50);

/// A message longer than this is cut and coded on another thread.
const INLINE_BYTES: usize = 64 * 1024;

/// Sends records one way to a [`UdpReceiver`](super::UdpReceiver), with packets
/// to spare for those lost on the way. Build it from a [`UdpConfig`].
///
/// `Ok` means the kernel took the packets. Nothing says they arrived.
pub struct UdpTransport {
    address: String,
    datagram: usize,
    repair: Repair,
    /// The most one record's frame has, beside its length.
    longest_frame: usize,
    setup: Setup,
    filter_engine: TransportFilterEngine,
    /// Held for a whole send, so blocks don't mix.
    link: Mutex<Option<Link>>,
    sent: Arc<Mutex<Sent>>,
    lifecycle: Lifecycle,
}

/// What a [`Link`] is started with.
#[derive(Clone)]
struct Setup {
    address: String,
    name: Arc<str>,
    session: Session,
    rate: u64,
    repair_delay: Duration,
    heartbeat: Duration,
}

/// What has gone out. Whoever makes or sends a message holds it, whether or not
/// the caller still waits, so there's one at a time and a number that never left
/// goes to the next.
#[derive(Default)]
struct Sent {
    /// The next message's number.
    next: u64,
    /// The records in every message before it.
    records: u64,
}

/// The task that owns the socket, started at the first send.
struct Link {
    jobs: mpsc::Sender<Job>,
    closing: CancellationToken,
    task: JoinHandle<()>,
}

impl Drop for Link {
    fn drop(&mut self) {
        self.closing.cancel();
    }
}

/// One message as packets of the same size, back to back.
pub(super) struct Packets {
    pub(super) size: usize,
    pub(super) data: Vec<u8>,
    pub(super) repair: Vec<u8>,
}

struct Job {
    packets: Packets,
    /// How many records are in it.
    count: u64,
    sent: OwnedMutexGuard<Sent>,
    done: oneshot::Sender<SendResult>,
}

impl UdpTransport {
    /// A sender for `config`. The address is looked up at the first send.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a setting out of range or an outbound
    /// filter that does not compile.
    pub fn new(config: &UdpConfig) -> TransportResult<Self> {
        config.validate()?;
        let name = config.sender_name();
        let filter_engine = TransportFilterEngine::new(
            &[],
            &config.filters_out,
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let delay = config.repair_delay();
        if delay * 5 >= Duration::from_millis(UdpListenConfig::default().message_idle_ms) {
            tracing::warn!(
                repair_delay = ?delay,
                "one-way UDP: at this rate the receiver's message_idle_ms must be over 5 times the repair delay"
            );
        }
        tracing::info!(
            address = %config.address,
            sender = %name,
            datagram_bytes = config.datagram_bytes,
            rate_bytes_per_sec = config.rate_bytes_per_sec,
            repair_percent = config.repair_percent,
            burst_packets = config.burst_packets,
            "one-way UDP sender built"
        );
        Ok(Self {
            address: config.address.clone(),
            datagram: config.datagram_bytes,
            repair: config.repair(),
            longest_frame: config.max_message_bytes - MIN_MESSAGE - name.len(),
            setup: Setup {
                address: config.address.clone(),
                name: name.into(),
                session: *uuid::Uuid::now_v7().as_bytes(),
                rate: config.rate_bytes_per_sec,
                repair_delay: delay,
                heartbeat: Duration::from_millis(config.heartbeat_ms),
            },
            filter_engine,
            link: Mutex::new(None),
            sent: Arc::default(),
            lifecycle: Lifecycle::new::<Self>(|| true),
        })
    }

    /// Load the config from the cascade under `transport.udp` and build.
    ///
    /// # Errors
    ///
    /// As [`UdpConfig::from_cascade`] and [`new`](Self::new).
    pub fn from_cascade() -> TransportResult<Self> {
        Self::new(&UdpConfig::from_cascade()?)
    }

    /// Send `frames` as one message.
    async fn send_message(&self, link: &Link, frames: Vec<Vec<u8>>) -> SendResult {
        let sent = Arc::clone(&self.sent).lock_owned().await;
        let count = frames.len() as u64;
        let len: usize = frames.iter().map(|frame| 4 + frame.len()).sum();
        let (name, session) = (Arc::clone(&self.setup.name), self.setup.session);
        let (datagram, repair) = (self.datagram, self.repair);
        let encode = move || {
            let text = write_message(sent.records, &name, &frames);
            let packets = Packets::of(&text, datagram, repair, session, sent.next);
            (packets, sent)
        };
        let made = if len > INLINE_BYTES {
            tokio::task::spawn_blocking(encode).await.ok()
        } else {
            Some(encode())
        };
        let Some((Some(packets), sent)) = made else {
            let what = format!("a message doesn't fit packets of {datagram} bytes");
            return misfit(&self.address, &what);
        };
        let (done, answer) = oneshot::channel();
        let job = Job {
            packets,
            count,
            sent,
            done,
        };
        if link.jobs.send(job).await.is_err() {
            Self::count_send_error();
            return SendResult::Fatal(TransportError::Closed);
        }
        answer.await.unwrap_or_else(|_| {
            Self::count_send_error();
            SendResult::Fatal(TransportError::Closed)
        })
    }

    /// Send one message of a block, with `bytes` of payload, and count it. `Some`
    /// when the block ends there.
    async fn send_one(
        &self,
        link: &Link,
        frames: Vec<Vec<u8>>,
        bytes: u64,
        outcome: &mut BlockOutcome,
    ) -> Option<SendResult> {
        let count = frames.len() as u64;
        let result = self.send_message(link, frames).await;
        if matches!(result, SendResult::Ok) {
            Self::count_sent(count, bytes);
        }
        outcome.add(result)
    }
}

fn misfit(address: &str, what: &str) -> SendResult {
    UdpTransport::count_send_error();
    tracing::error!(address, "one-way UDP: {what}");
    SendResult::Fatal(TransportError::Config(format!("udp {address}: {what}")))
}

/// Count and log a message the socket didn't take whole.
fn not_sent(address: &str, packet_bytes: usize, error: &io::Error) -> SendResult {
    if is_too_long(error) {
        let what = format!(
            "the path doesn't take a packet of {packet_bytes} bytes, so lower datagram_bytes"
        );
        return misfit(address, &what);
    }
    tracing::warn!(address, error = %error, "one-way UDP can't send");
    UdpTransport::count_backpressured();
    SendResult::Backpressured
}

impl Packets {
    /// `text` cut into data packets, and the repair packets for them.
    pub(super) fn of(
        text: &[u8],
        datagram: usize,
        repair: Repair,
        session: Session,
        number: u64,
    ) -> Option<Self> {
        let layout = Layout::of(text, datagram, repair)?;
        let size = PIECE_HEAD + layout.piece;
        let write = |out: &mut Vec<u8>, place: usize, bytes: &[u8]| {
            let piece = Piece {
                session,
                number,
                layout,
                place,
                bytes,
            };
            write_piece(out, &piece);
        };
        let mut data = Vec::with_capacity(size * layout.data);
        for (place, bytes) in text.chunks(layout.piece).enumerate() {
            write(&mut data, place, bytes);
        }
        let mut encoder = ReedSolomonEncoder::new(layout.data, layout.repair, layout.piece).ok()?;
        for packet in data.chunks_exact(size) {
            encoder.add_original_shard(&packet[PIECE_HEAD..]).ok()?;
        }
        let coded = encoder.encode().ok()?;
        let mut spare = Vec::with_capacity(size * layout.repair);
        for (place, bytes) in coded.recovery_iter().enumerate() {
            write(&mut spare, layout.data + place, bytes);
        }
        Some(Self {
            size,
            data,
            repair: spare,
        })
    }
}

impl Link {
    fn start(setup: &Setup) -> Self {
        let (jobs, arrivals) = mpsc::channel(1);
        let closing = CancellationToken::new();
        let task = Task::new(setup.clone(), arrivals, closing.clone());
        Self {
            jobs,
            closing,
            task: tokio::spawn(task.run()),
        }
    }
}

/// Keeps what is sent to a rate.
struct Pace {
    /// Bytes a second.
    rate: u64,
    /// When the next byte may go.
    next: Instant,
}

impl Pace {
    /// Wait until `bytes` may go.
    async fn wait(&mut self, bytes: usize) {
        let now = Instant::now();
        if self.next > now {
            sleep_until(self.next).await;
        } else if let Some(oldest) = now.checked_sub(CATCH_UP) {
            self.next = self.next.max(oldest);
        }
        let nanos = (bytes as u64).saturating_mul(1_000_000_000) / self.rate;
        self.next += Duration::from_nanos(nanos);
    }
}

/// An unconnected socket and where it sends: a connected one would report what
/// happened to an earlier packet as the error of the next.
struct Socket {
    io: UdpSocket,
    state: UdpSocketState,
    peer: SocketAddr,
}

impl Socket {
    async fn open(address: &str) -> io::Result<Self> {
        let peer = look_up(address).await?;
        let any = if peer.is_ipv4() {
            "0.0.0.0:0"
        } else {
            "[::]:0"
        };
        let io = UdpSocket::bind(any).await?;
        let state = UdpSocketState::new((&io).into())?;
        tracing::info!(address, %peer, "one-way UDP socket ready");
        Ok(Self { io, state, peer })
    }

    /// Hand the kernel the first of `packets`, `size` bytes each, and return how
    /// many bytes it took.
    async fn send(&self, packets: &[u8], size: usize) -> io::Result<usize> {
        let mut tries = 0;
        loop {
            // Down to 1 once the kernel or the network card won't split them.
            let segments = self.state.max_gso_segments();
            let most = segments.min(MOST_SEGMENTS).min(MOST_SENT / size).max(1);
            let contents = &packets[..packets.len().min(most * size)];
            let transmit = Transmit {
                destination: self.peer,
                ecn: None,
                contents,
                segment_size: (contents.len() > size).then_some(size),
                src_ip: None,
            };
            self.io.writable().await?;
            let sent = self.io.try_io(Interest::WRITABLE, || {
                self.state.try_send((&self.io).into(), &transmit)
            });
            match sent {
                Ok(()) => return Ok(contents.len()),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(_) if self.state.max_gso_segments() < segments => {}
                Err(e) if is_too_long(&e) => return Err(e),
                // A full queue on the network card passes in milliseconds.
                Err(e) => {
                    tries += 1;
                    if tries == TRIES {
                        return Err(e);
                    }
                    sleep(Duration::from_millis(1 << tries)).await;
                }
            }
        }
    }
}

async fn look_up(address: &str) -> io::Result<SocketAddr> {
    let mut found = tokio::net::lookup_host(address).await?;
    let nothing = || io::Error::other("the address resolved to nothing");
    found.next().ok_or_else(nothing)
}

/// The OS error for a datagram over what the path takes.
#[cfg(unix)]
const TOO_LONG: i32 = libc::EMSGSIZE;
/// `WSAEMSGSIZE`.
#[cfg(not(unix))]
const TOO_LONG: i32 = 10_040;

fn is_too_long(error: &io::Error) -> bool {
    error.raw_os_error() == Some(TOO_LONG)
}

/// A message's repair packets, or the second half of them.
struct Waiting {
    size: usize,
    packets: Bytes,
    /// Goes the repair delay after `packets` did.
    second: Option<Bytes>,
}

struct Task {
    setup: Setup,
    jobs: mpsc::Receiver<Job>,
    closing: CancellationToken,
    /// None before the first send, and after one that failed.
    socket: Option<Socket>,
    pace: Pace,
    /// By when they go. The message's number keeps two of a time apart.
    waiting: BTreeMap<(Instant, u64), Waiting>,
    waiting_bytes: usize,
    /// Repair sends that failed since one that didn't.
    failed_repairs: u32,
    /// What a heartbeat says: the next message's number, and the records in
    /// those before it.
    next: u64,
    records: u64,
}

impl Task {
    fn new(setup: Setup, jobs: mpsc::Receiver<Job>, closing: CancellationToken) -> Self {
        let pace = Pace {
            rate: setup.rate,
            next: Instant::now(),
        };
        Self {
            setup,
            jobs,
            closing,
            socket: None,
            pace,
            waiting: BTreeMap::new(),
            waiting_bytes: 0,
            failed_repairs: 0,
            next: 0,
            records: 0,
        }
    }

    async fn run(mut self) {
        let mut beats = interval(self.setup.heartbeat);
        beats.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let closing = self.closing.clone();
        loop {
            let due = self.next_due();
            tokio::select! {
                biased;
                () = closing.cancelled() => break,
                () = sleep_until(due.unwrap_or_else(Instant::now)), if due.is_some() => {
                    self.repair().await;
                }
                _ = beats.tick() => {
                    self.beat(false).await;
                    // From now, or a beat the rate held back is due again at once
                    // and no job has its turn.
                    beats.reset();
                }
                Some(job) = self.jobs.recv(), if self.waiting_bytes < MOST_WAITING => {
                    self.take(job).await;
                }
            }
        }
        self.jobs.close();
        while let Some(job) = self.jobs.recv().await {
            self.take(job).await;
        }
        // At once too, for a process that isn't given the time to wait.
        self.beat(true).await;
        while let Some(due) = self.next_due() {
            sleep_until(due).await;
            self.repair().await;
        }
        for _ in 0..LAST_BEATS {
            self.beat(true).await;
            sleep(LAST_BEAT_GAP).await;
        }
    }

    /// When the next repair packets go.
    fn next_due(&self) -> Option<Instant> {
        self.waiting.first_key_value().map(|(&(due, ..), _)| due)
    }

    /// Send a message's data packets, and keep its repair packets for later.
    async fn take(&mut self, job: Job) {
        // Its caller gave up before it began, and sends the records again.
        if job.done.is_closed() {
            return;
        }
        let Packets { size, data, repair } = job.packets;
        let mut sent = job.sent;
        let number = sent.next;
        let mut has_begun = false;
        let result = self.send_data(&data, size, &mut has_begun).await;
        if has_begun {
            sent.next = number + 1;
            sent.records += job.count;
            (self.next, self.records) = (sent.next, sent.records);
        }
        if result.is_ok() {
            // In halves, so one gap in the link leaves the data or a half.
            self.waiting_bytes += repair.len();
            let half = (repair.len() / size).div_ceil(2) * size;
            let mut packets = Bytes::from(repair);
            let second = Some(packets.split_off(half));
            let waiting = Waiting {
                size,
                packets,
                second,
            };
            self.wait_to_send(number, waiting);
        }
        drop(sent);
        // Counted here, since a caller that went away counts nothing.
        let result = result.map_or_else(
            |error| not_sent(&self.setup.address, size, &error),
            |()| SendResult::Ok,
        );
        let _ = job.done.send(result);
    }

    /// Send a message's data packets, and among them the repair packets of
    /// earlier ones as they fall due: at a low rate the receiver would have given
    /// those messages up by the end. Data waits a repair delay for them at most,
    /// or it would give this one up.
    async fn send_data(
        &mut self,
        data: &[u8],
        size: usize,
        has_begun: &mut bool,
    ) -> io::Result<()> {
        for run in data.chunks(self.run_bytes(size)) {
            let until = Instant::now() + self.setup.repair_delay;
            loop {
                let now = Instant::now();
                if now >= until || self.next_due().is_none_or(|due| due > now) {
                    break;
                }
                self.repair().await;
            }
            self.send(run, size, has_begun).await?;
        }
        Ok(())
    }

    /// The bytes of packets of `size` that go in one run.
    fn run_bytes(&self, size: usize) -> usize {
        let most = self.setup.rate / RUNS_A_SECOND / (size + WIRE_BYTES) as u64;
        size * usize::try_from(most).map_or(MOST_SEGMENTS, |most| most.clamp(1, MOST_SEGMENTS))
    }

    fn wait_to_send(&mut self, number: u64, waiting: Waiting) {
        let due = Instant::now() + self.setup.repair_delay;
        self.waiting.insert((due, number), waiting);
    }

    /// Send a run of the repair packets that are due first.
    async fn repair(&mut self) {
        let Some(size) = self.waiting.first_key_value().map(|(_, first)| first.size) else {
            return;
        };
        let most = self.run_bytes(size);
        let Some(mut entry) = self.waiting.first_entry() else {
            return;
        };
        let packets = &mut entry.get_mut().packets;
        let run = packets.split_to(most.min(packets.len()));
        self.waiting_bytes -= run.len();
        let result = self.send(&run, size, &mut false).await;
        if let Err(error) = result {
            self.drop_repairs(&error);
            return;
        }
        self.failed_repairs = 0;
        let Some(entry) = self.waiting.first_entry() else {
            return;
        };
        if !entry.get().packets.is_empty() {
            return;
        }
        let ((_, number), Waiting { size, second, .. }) = entry.remove_entry();
        if let Some(packets) = second.filter(|second| !second.is_empty()) {
            let waiting = Waiting {
                size,
                packets,
                second: None,
            };
            self.wait_to_send(number, waiting);
        }
    }

    /// Repair packets of the message due first didn't go, so its others don't
    /// either, nor anyone's once that has happened a few times running.
    fn drop_repairs(&mut self, error: &io::Error) {
        self.failed_repairs += 1;
        let count = if self.failed_repairs < MOST_FAILED {
            1
        } else {
            self.waiting.len()
        };
        for _ in 0..count {
            let Some((_, waiting)) = self.waiting.pop_first() else {
                break;
            };
            let second = waiting.second.map_or(0, |second| second.len());
            self.waiting_bytes -= waiting.packets.len() + second;
        }
        UdpTransport::count_send_error();
        tracing::warn!(error = %error, messages = count, "one-way UDP repair packets not sent");
    }

    /// Tell the receiver what was sent so far.
    async fn beat(&mut self, is_last: bool) {
        let packet = write_heartbeat(&Heartbeat {
            session: self.setup.session,
            next: self.next,
            records: self.records,
            is_last,
            name: &self.setup.name,
        });
        if let Err(error) = self.send(&packet, packet.len(), &mut false).await {
            tracing::debug!(error = %error, "one-way UDP heartbeat not sent");
        }
    }

    /// Send `packets` at the rate set, noting in `has_begun` once any have gone.
    /// After a failure the address is looked up again.
    async fn send(&mut self, packets: &[u8], size: usize, has_begun: &mut bool) -> io::Result<()> {
        for run in packets.chunks(size * MOST_SEGMENTS) {
            let count = run.len().div_ceil(size);
            self.pace.wait(run.len() + count * WIRE_BYTES).await;
            let mut left = run;
            while !left.is_empty() {
                let socket = match self.socket.take() {
                    Some(socket) => socket,
                    None => Socket::open(&self.setup.address).await?,
                };
                let sent = socket.send(left, size).await?;
                self.socket = Some(socket);
                *has_begun = true;
                left = &left[sent..];
            }
        }
        Ok(())
    }
}

impl Meter for UdpTransport {
    const TRANSPORT: &'static str = "udp";
    const CORE_COUNTS: bool = true;
}

impl TransportBase for UdpTransport {
    /// Stop sending, once what waits is out: the repair packets at their time,
    /// then a last word on how much was sent. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        let mut link = self.link.lock().await;
        if let Some(running) = link.as_mut() {
            running.closing.cancel();
            if let Err(e) = (&mut running.task).await {
                tracing::error!(error = %e, "the one-way UDP sender stopped");
            }
            *link = None;
        }
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::FireAndForget
    }

    /// Look up the address. Nothing can say whether a receiver is there.
    async fn healthcheck(&self) -> TransportResult<()> {
        let fail = |e| TransportError::Connection(format!("udp {}: {e}", self.address));
        look_up(&self.address).await.map(|_| ()).map_err(fail)
    }
}

impl TransportSender for UdpTransport {
    async fn send(&self, destination: &str, payload: Bytes) -> SendResult {
        let format = PayloadFormat::detect(&payload);
        let record = Record {
            payload,
            key: (!destination.is_empty()).then(|| Arc::from(destination)),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format,
            },
        };
        self.send_batch(std::slice::from_ref(&record)).await
    }

    async fn send_record(&self, record: &Record) -> SendResult {
        self.send_batch(std::slice::from_ref(record)).await
    }

    /// Send the block, in as many messages as it needs. `Ok` once the kernel has
    /// every data packet.
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        let timer = Self::send_timer();
        let mut link = self.link.lock().await;
        // Looked at with the link held, or a send could start one after a close.
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let mut outcome = BlockOutcome::default();
        let (mut message, mut bytes) = (Vec::new(), 0_u64);
        let mut room = self.longest_frame;
        for record in records {
            if let Some(settled) = self.filter_engine.outbound_one(&record.payload) {
                let _ = outcome.add(settled);
                continue;
            }
            // The payload alone tells most of them, with nothing copied.
            let frame = (record.payload.len() < self.longest_frame).then(|| record.encode());
            let Some(frame) = frame.filter(|frame| 4 + frame.len() <= self.longest_frame) else {
                Self::count_too_large();
                tracing::warn!(
                    bytes = record.payload.len(),
                    limit = self.longest_frame,
                    "one-way UDP: record over max_message_bytes dead-lettered"
                );
                let _ = outcome.add(SendResult::FilteredDlq);
                continue;
            };
            let len = 4 + frame.len();
            if len > room {
                let full = std::mem::take(&mut message);
                let running = link.get_or_insert_with(|| Link::start(&self.setup));
                if let Some(ended) = self.send_one(running, full, bytes, &mut outcome).await {
                    return ended;
                }
                (room, bytes) = (self.longest_frame, 0);
            }
            room -= len;
            bytes += record.payload.len() as u64;
            message.push(frame);
        }
        if message.is_empty() {
            return outcome.finish();
        }
        let running = link.get_or_insert_with(|| Link::start(&self.setup));
        let ended = self.send_one(running, message, bytes, &mut outcome).await;
        drop(link);
        if let Some(ended) = ended {
            return ended;
        }
        timer.record();
        outcome.finish()
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record an outbound `dlq` filter matches, or one no message can hold.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        if self.filter_engine.outbound_dead_letter(&record.payload) {
            return Some(DeadLetterReason::OutboundFilter);
        }
        let bytes = 4 + record.encode().len();
        (bytes > self.longest_frame).then_some(DeadLetterReason::TooLarge {
            bytes,
            limit: self.longest_frame,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::core::capture::Capture;

    /// Repair packets that can't go cost their own message's, and everyone's once
    /// it happens a few times running.
    #[tokio::test]
    async fn repair_packets_that_fail_are_dropped_one_message_at_a_time() {
        let config = UdpConfig {
            address: "255.255.255.255:9".into(),
            ..UdpConfig::default()
        };
        let sender = UdpTransport::new(&config).unwrap();
        let mut task = Task::new(
            sender.setup.clone(),
            mpsc::channel(1).1,
            CancellationToken::new(),
        );
        for number in 0..10 {
            let waiting = Waiting {
                size: 100,
                packets: Bytes::from(vec![0; 300]),
                second: Some(Bytes::from(vec![0; 200])),
            };
            task.waiting_bytes += 500;
            task.wait_to_send(number, waiting);
        }
        let mut left = Vec::new();
        while !task.waiting.is_empty() {
            task.repair().await;
            left.push((task.waiting.len(), task.waiting_bytes));
        }
        assert_eq!(left, [(9, 4500), (8, 4000), (0, 0)]);
    }

    /// A send that can't be tried again counts once, as an error.
    #[tokio::test]
    async fn a_send_that_fails_for_good_counts_one_error() {
        let counted = |capture: &Capture| {
            let of =
                |name| capture.counted(&format!("transport_{name}_total{{transport=\"udp\"}}"));
            (of("send_errors"), of("backpressured"))
        };
        let sender = UdpTransport::new(&UdpConfig {
            address: "127.0.0.1:9".into(),
            ..UdpConfig::default()
        })
        .unwrap();
        let capture = Capture::default();
        let recording = metrics::set_default_local_recorder(&capture);
        let too_long = io::Error::from_raw_os_error(TOO_LONG);
        let answer = not_sent(&sender.address, 1200, &too_long);
        assert!(matches!(answer, SendResult::Fatal(_)), "{answer:?}");
        let answer = format!("{answer:?}");
        assert!(answer.contains("a packet of 1200 bytes"), "{answer}");
        assert_eq!(counted(&capture), (1, 0));
        // No task takes the message.
        let link = Link {
            jobs: mpsc::channel(1).0,
            closing: CancellationToken::new(),
            task: tokio::spawn(async {}),
        };
        let sent = sender.send_message(&link, vec![b"a".to_vec()]).await;
        std::assert_matches!(sent, SendResult::Fatal(TransportError::Closed));
        assert_eq!(counted(&capture), (2, 0));
        // The caller of one that fails gives up while it waits for its turn.
        let mut task = Task::new(
            Setup {
                address: "255.255.255.255:9".into(),
                ..sender.setup.clone()
            },
            mpsc::channel(1).1,
            CancellationToken::new(),
        );
        task.pace.next = Instant::now() + Duration::from_millis(50);
        let (done, answer) = oneshot::channel();
        let job = Job {
            packets: Packets {
                size: 100,
                data: vec![0; 100],
                repair: Vec::new(),
            },
            count: 1,
            sent: Arc::clone(&sender.sent).lock_owned().await,
            done,
        };
        tokio::join!(biased; task.take(job), async { drop(answer) });
        assert_eq!(counted(&capture), (2, 1));
        drop(recording);
    }

    /// A message none of which left keeps no number, or the receiver would count
    /// it as lost.
    #[tokio::test]
    async fn a_message_that_never_left_uses_no_number() {
        // The kernel takes no broadcast from a socket that didn't ask for it.
        let config = UdpConfig {
            address: "255.255.255.255:9".into(),
            ..UdpConfig::default()
        };
        let sender = UdpTransport::new(&config).unwrap();
        let record = Record {
            payload: Bytes::from_static(b"a"),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        };
        let sent = sender.send_record(&record).await;
        assert!(!sent.is_ok(), "{sent:?}");
        let sent = sender.sent.lock().await;
        assert_eq!((sent.next, sent.records), (0, 0));
    }
}
