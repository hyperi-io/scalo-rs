// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/receive.rs
// Purpose:   One-way UDP receiver: one task reads the packets, recv returns the records
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::VecDeque;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;

use super::assemble::{Assembler, Finished, MESSAGE_BYTES, Records, Room, Whole};
use super::config::UdpListenConfig;
use crate::transport::core::{Lifecycle, Meter, spawn_socket};
use crate::transport::delivery::DeliveryGuarantee;
use crate::transport::error::{TransportError, TransportResult, queue_capacity};
use crate::transport::filter::{TransportFilterEngine, TransportFilterTierConfig};
use crate::transport::in_flight::InFlightBudget;
use crate::transport::inbox::{Inbox, Queued};
use crate::transport::ip_filter::IpFilter;
use crate::transport::traits::{
    CommitToken, RecvBatch, RecvLimits, TransportBase, TransportReceiver,
};
use crate::transport::types::Message;
use crate::transport::udp_socket::{Batch, LogEvery, bind, kernel_drops};
use crate::transport::work_batch::WorkBatch;

/// The header a record's sender name arrives in.
pub const SENDER_HEADER: &str = "sender";

/// The wait after a receive error, so one that persists does not spin the loop.
const ERROR_PAUSE: Duration = Duration::from_secs(1);

/// The least time between two logged receive errors.
const LOG_EVERY: Duration = Duration::from_secs(5);

/// How many times in `message_idle_ms` the messages are looked over.
const TICKS: u32 = 4;

/// Where a received record is in the order of arrival. Nothing is committed
/// back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UdpToken {
    /// Local sequence number, rising per receiver.
    pub seq: u64,
}

impl CommitToken for UdpToken {}

impl std::fmt::Display for UdpToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "udp:{}", self.seq)
    }
}

/// Receives what [`UdpTransport`](super::UdpTransport)s send one way. Build it
/// from a [`UdpListenConfig`].
///
/// A message is whole or not returned at all, in no promised order, and one
/// that can't be made whole is counted lost. Each record has its sender's name
/// in a `sender` header, which nothing proves.
pub struct UdpReceiver {
    inbox: tokio::sync::Mutex<Inbox<UdpToken, Room>>,
    address: Option<SocketAddr>,
    recv_timeout: Duration,
    filter_engine: TransportFilterEngine,
    shutdown: CancellationToken,
    /// Cancelled once the socket is closed.
    socket_gone: CancellationToken,
    lifecycle: Lifecycle,
}

impl UdpReceiver {
    /// Bind the address in `config` and start taking packets.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a setting out of range or an inbound filter
    /// that does not compile, and `TransportError::Connection` for an address
    /// that cannot be bound.
    ///
    /// # Panics
    ///
    /// Outside a Tokio runtime.
    pub fn new(config: &UdpListenConfig) -> TransportResult<Self> {
        Self::start(
            config,
            #[cfg(feature = "governor")]
            None,
        )
    }

    /// Like [`new`](Self::new), with `pressure` consulted (`governor` feature):
    /// while [`should_hold`](crate::governor::UnifiedPressure::should_hold)
    /// holds, a message whose first packet comes is lost, and counted `refused`.
    /// One already begun goes on.
    ///
    /// # Errors
    ///
    /// As [`new`](Self::new).
    #[cfg(feature = "governor")]
    pub fn with_pressure(
        config: &UdpListenConfig,
        pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    ) -> TransportResult<Self> {
        Self::start(config, pressure)
    }

    fn start(
        config: &UdpListenConfig,
        #[cfg(feature = "governor")] pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    ) -> TransportResult<Self> {
        let address = config.validate()?;
        let filter = IpFilter::new(&config.ip_filter, "udp listen")?;
        let filter_engine = TransportFilterEngine::new(
            &config.filters_in,
            &[],
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let budget = InFlightBudget::new(config.max_in_flight_bytes)?;
        // Each message holds that much at least, so the queue is never full.
        let most_queued = config.max_in_flight_bytes / MESSAGE_BYTES;
        let (queue, inbox) = mpsc::channel(queue_capacity("max_in_flight_bytes", most_queued)?);
        let socket = bind(address, config.recv_buffer_bytes, Self::TRANSPORT)?;
        let batch = Batch::new(&socket, config.batch_size).map_err(|e| {
            TransportError::Connection(format!("udp {address}: socket options: {e}"))
        })?;
        let bound = socket.local_addr().ok();
        let shutdown = CancellationToken::new();
        kernel_drops::watch(&socket, Self::TRANSPORT, shutdown.clone());
        let limits = config.limits();
        let reader = Reader {
            socket,
            batch,
            filter,
            assembler: Assembler::new(limits, budget),
            tick: limits.message_idle / TICKS,
            queue,
            sequence: 0,
            decoding: JoinSet::new(),
            decoders: config.decoders,
            waiting: VecDeque::new(),
            #[cfg(feature = "governor")]
            pressure,
        };
        let (task, socket_gone) = spawn_socket(reader.run(shutdown.clone()));
        tracing::info!(
            address = ?bound,
            max_message_bytes = config.max_message_bytes,
            max_in_flight_bytes = config.max_in_flight_bytes,
            max_sessions = config.max_sessions,
            ip_filter = ?config.ip_filter.mode,
            "one-way UDP receiver listening"
        );
        Ok(Self {
            inbox: tokio::sync::Mutex::new(Inbox::new(inbox)),
            address: bound,
            recv_timeout: Duration::from_millis(config.recv_timeout_ms),
            filter_engine,
            shutdown,
            socket_gone,
            lifecycle: Lifecycle::new::<Self>(move || !task.is_finished()),
        })
    }

    /// Load the config from the cascade under `transport.udp.listen` and build.
    ///
    /// # Errors
    ///
    /// As [`UdpListenConfig::from_cascade`] and [`new`](Self::new).
    pub fn from_cascade() -> TransportResult<Self> {
        Self::new(&UdpListenConfig::from_cascade()?)
    }

    /// The address it bound, with a port 0 resolved.
    #[must_use]
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.address
    }
}

/// Owns the socket and every session.
struct Reader {
    socket: UdpSocket,
    batch: Batch,
    filter: IpFilter,
    assembler: Assembler,
    tick: Duration,
    queue: mpsc::Sender<Queued<UdpToken, Room>>,
    sequence: u64,
    /// The large messages being read, at most `decoders` at once.
    decoding: JoinSet<(Finished, Option<Records>)>,
    decoders: usize,
    /// The large messages behind them, within the byte budget.
    waiting: VecDeque<Whole>,
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
}

impl Reader {
    async fn run(mut self, shutdown: CancellationToken) {
        let mut ticks = interval(self.tick);
        ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let mut errors = LogEvery::new(LOG_EVERY);
        loop {
            let read = tokio::select! {
                biased;
                () = shutdown.cancelled() => break,
                Some(done) = self.decoding.join_next() => {
                    self.decoded(done);
                    Ok(())
                }
                _ = ticks.tick() => {
                    self.assembler.tick(Instant::now());
                    Ok(())
                }
                ready = self.socket.readable() => ready.and_then(|()| self.read()),
            };
            if let Err(e) = read {
                if errors.due() {
                    tracing::warn!(error = %e, "one-way UDP: receive failed, pausing");
                }
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    () = tokio::time::sleep(ERROR_PAUSE) => {}
                }
            }
        }
        while let Some(done) = self.decoding.join_next().await {
            self.decoded(done);
        }
        self.assembler.close(Instant::now());
    }

    /// Queue a large message that was read, and start on the next.
    fn decoded(&mut self, done: Result<(Finished, Option<Records>), JoinError>) {
        match done {
            Ok((finished, records)) => self.finish(finished, records),
            Err(e) => tracing::error!(error = %e, "a one-way UDP message wasn't read"),
        }
        self.decode();
    }

    /// Take the packets that are ready.
    fn read(&mut self) -> io::Result<()> {
        #[cfg(feature = "governor")]
        let is_held = self.pressure.as_ref().is_some_and(|p| p.should_hold());
        #[cfg(not(feature = "governor"))]
        let is_held = false;
        let now = Instant::now();
        let mut whole = Vec::new();
        let read = self.batch.receive(&self.socket, |data, peer| {
            if self.filter.admits(peer.ip()) {
                whole.extend(self.assembler.packet(data, is_held, now));
            } else {
                self.assembler.tally.dropped("ip_filter");
            }
        });
        for message in whole {
            if message.is_large() {
                self.waiting.push_back(message);
            } else {
                let (finished, records) = message.read(size_of::<Message<UdpToken>>());
                self.finish(finished, records);
            }
        }
        self.decode();
        read
    }

    /// Start reading the large messages there is a decoder for.
    fn decode(&mut self) {
        while self.decoding.len() < self.decoders
            && let Some(message) = self.waiting.pop_front()
        {
            self.decoding
                .spawn_blocking(move || message.read(size_of::<Message<UdpToken>>()));
        }
    }

    /// Queue a message's records, and settle its number.
    fn finish(&mut self, mut finished: Finished, records: Option<Records>) {
        if let Some(records) = records {
            let (count, bytes) = (records.list.len() as u64, records.bytes as u64);
            let queued = self.messages(records);
            if self.queue.try_send(queued).is_ok() {
                UdpReceiver::count_received(count, bytes);
            } else {
                finished = finished.refused();
            }
        }
        self.assembler.finish(&finished, Instant::now());
    }

    fn messages(&mut self, records: Records) -> Queued<UdpToken, Room> {
        let name: Arc<str> = SENDER_HEADER.into();
        let sender = Bytes::copy_from_slice(records.sender.as_bytes());
        let each = records.list.into_iter().map(|mut record| {
            record.headers.retain(|(header, _)| **header != *name);
            // Not double, which the room it holds doesn't cover.
            record.headers.reserve_exact(1);
            record.headers.push((Arc::clone(&name), sender.clone()));
            let seq = self.sequence;
            self.sequence += 1;
            Message {
                key: record.key,
                payload: record.payload,
                token: UdpToken { seq },
                timestamp_ms: record.metadata.timestamp_ms,
                format: record.metadata.format,
                headers: record.headers,
            }
        });
        Queued::new(each.collect(), records.room)
    }
}

impl Meter for UdpReceiver {
    const TRANSPORT: &'static str = "udp";
    const CORE_COUNTS: bool = true;
}

impl TransportBase for UdpReceiver {
    /// Stop taking packets, keeping every whole message's records for
    /// [`recv`](TransportReceiver::recv) and counting the rest as lost. The
    /// address is free once it returns. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        self.shutdown.cancel();
        self.socket_gone.cancelled().await;
        self.inbox.lock().await.close();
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
}

impl TransportReceiver for UdpReceiver {
    type Token = UdpToken;

    /// Up to `max` queued records, waiting `recv_timeout_ms` for the first.
    ///
    /// After [`close`](TransportBase::close) this returns the records still
    /// queued, then [`TransportError::Closed`].
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        self.recv_limited(RecvLimits {
            max_records: max,
            max_bytes: u64::MAX,
        })
        .await
    }

    /// [`recv`](Self::recv), ending at the record that takes the payloads to
    /// `max_bytes`.
    async fn recv_limited(&self, limits: RecvLimits) -> TransportResult<WorkBatch<Self::Token>> {
        let mut inbox = self.inbox.lock().await;
        let messages = inbox.take(limits, self.recv_timeout).await?;
        drop(inbox);
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token,
        );
        Ok(RecvBatch {
            messages: batch.messages,
            dlq_entries: batch.dlq_entries,
            filtered_tokens: batch.filtered_tokens,
        }
        .into())
    }

    async fn commit(&self, _tokens: &[Self::Token]) -> TransportResult<()> {
        Ok(())
    }
}

impl Drop for UdpReceiver {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}
