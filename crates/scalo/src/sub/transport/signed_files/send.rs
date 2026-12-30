// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/send.rs
// Purpose:   Signed file sender: blocks to files, lists on a clock, copies for pickup
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::{Mutex, Notify};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{MissedTickBehavior, interval, sleep, timeout};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::config::SignedFilesConfig;
use super::format::write_line;
use super::keys::SigningKey;
use super::outbox::{Outbox, Stop};
use super::pickup::Pickup;
use crate::backoff::Backoff;
use crate::transport::ack::{DeadLetterReason, SinkConfirmation};
use crate::transport::core::{Lifecycle, Meter};
use crate::transport::delivery::DeliveryGuarantee;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::{TransportFilterEngine, TransportFilterTierConfig};
use crate::transport::traits::{TransportBase, TransportSender};
use crate::transport::types::{BlockOutcome, PayloadFormat, SendResult};
use crate::transport::work_batch::{Record, RecordMeta};

/// How long to wait for room on a full disk.
const NO_ROOM_WAIT: Duration = Duration::from_secs(10);

/// Between looks at whether a disk or a limit that stopped a send has room.
const ROOM_CHECK: Duration = Duration::from_secs(if cfg!(test) { 1 } else { 5 });

/// How long a close waits for the last pickup copies.
const LAST_COPIES: Duration = Duration::from_secs(10);

/// Waits between tries at a pickup folder that fails, such as a medium that is out.
const PICKUP_WAITS: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_mins(1));

/// The files, until a close. Whoever works on them holds it to the end, whether
/// or not a caller still waits, so a number is never worked on twice.
type Files = Arc<Mutex<Option<Outbox>>>;

/// Writes records to numbered, signed files. Build it from a
/// [`SignedFilesConfig`].
///
/// `Ok` means every record is in a file that is synced to this disk, or was
/// dropped by a rule in `filters_out`.
pub struct SignedFileSender {
    files: Files,
    max_record: usize,
    filter_engine: TransportFilterEngine,
    /// Set by a block that could not be written, until one is or would be.
    failing: Arc<AtomicBool>,
    lifecycle: Lifecycle,
    clock: Mutex<Option<Task>>,
    pickup: Mutex<Option<Task>>,
    /// Wakes the pickup copies.
    written: Arc<Notify>,
}

/// A task that ends once told to, or when this is dropped.
struct Task {
    task: JoinHandle<()>,
    stop: DropGuard,
}

impl Task {
    fn start<F>(run: impl FnOnce(CancellationToken) -> F) -> Self
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let stop = CancellationToken::new();
        Self {
            task: tokio::spawn(run(stop.clone())),
            stop: stop.drop_guard(),
        }
    }

    async fn end(self) {
        drop(self.stop);
        if let Err(e) = self.task.await {
            tracing::error!(error = %e, "signed files: a task stopped");
        }
    }
}

impl Meter for SignedFileSender {
    const TRANSPORT: &'static str = "signed-files";
}

impl SignedFileSender {
    pub(crate) const GUARANTEE: DeliveryGuarantee = DeliveryGuarantee::Written;

    /// Open the directory in `config` and finish what a stop cut short.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a setting out of range, a key that can't be
    /// read, a directory another sender has, or files its state doesn't know.
    pub async fn open(config: &SignedFilesConfig) -> TransportResult<Self> {
        let settings = config.settings()?;
        let filter_engine = TransportFilterEngine::new(
            &[],
            &config.filters_out,
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let key_file = config.signing_key_file.clone();
        let to = config.pickup_path.clone();
        let open = move || {
            let fail = |what: String| TransportError::Config(format!("signed files: {what}"));
            let pem = std::fs::read(&key_file) // allow-sync-in-async: inside spawn_blocking
                .map(zeroize::Zeroizing::new)
                .map_err(|e| fail(format!("{}: {e}", key_file.display())))?;
            let key = SigningKey::from_pem(&pem)?;
            let picked_up = Arc::new(AtomicU64::new(u64::MAX));
            let outbox = Outbox::open(settings, key, picked_up)?;
            let pickup = to
                .map(|to| outbox.pickup(to))
                .transpose()
                .map_err(|e| fail(e.to_string()))?;
            TransportResult::Ok((outbox, pickup))
        };
        let opened = spawn_blocking(open).await;
        let (outbox, pickup) =
            opened.map_err(|e| TransportError::Internal(format!("signed files: {e}")))??;
        tracing::info!(
            path = %config.path.display(),
            site = %config.site,
            generation = %outbox.generation(),
            last = outbox.last(),
            "signed file sender opened"
        );

        let files: Files = Arc::new(Mutex::new(Some(outbox)));
        let failing = Arc::new(AtomicBool::new(false));
        let written = Arc::new(Notify::new());
        let every = Duration::from_millis(config.list_interval_ms);
        let clock = {
            let (files, written) = (Arc::clone(&files), Arc::clone(&written));
            let failing = Arc::clone(&failing);
            Task::start(|stop| tend(files, written, failing, every, stop))
        };
        let pickup = pickup.map(|pickup| {
            let written = Arc::clone(&written);
            Task::start(|stop| copy_out(pickup, written, stop))
        });
        let is_failing = Arc::clone(&failing);
        Ok(Self {
            files,
            max_record: usize::try_from(config.max_unpacked_bytes)
                .map_or(config.max_record_bytes, |most| {
                    most.min(config.max_record_bytes)
                }),
            filter_engine,
            failing,
            lifecycle: Lifecycle::new::<Self>(move || !is_failing.load(Ordering::Relaxed)),
            clock: Mutex::new(Some(clock)),
            pickup: Mutex::new(pickup),
            written,
        })
    }

    /// The bytes of `record` as a line, when that is over the limit.
    fn too_large(&self, record: &Record) -> Option<usize> {
        let headers = record.headers.iter();
        let headers: usize = headers
            .map(|(name, value)| 32 + name.len() + value.len())
            .sum();
        let key = record.key.as_ref().map_or(0, |key| key.len());
        // JSON writes one byte as six at most.
        let most = 256 + 6 * (record.payload.len() + key + headers);
        if most <= self.max_record {
            return None;
        }
        let mut line = Length(0);
        write_line(record, &mut line).ok()?;
        (line.0 > self.max_record).then_some(line.0)
    }

    async fn write(&self, records: Vec<Record>) -> SendResult {
        let mut files = Arc::clone(&self.files).lock_owned().await;
        let (failing, wake) = (Arc::clone(&self.failing), Arc::clone(&self.written));
        // It ends the same where nobody waits for it any more.
        let write = move || {
            let written = files.as_mut()?.put(&records);
            failing.store(written.is_err(), Ordering::Relaxed);
            // Some of a block's files can be written before it fails.
            wake.notify_one();
            Some(written)
        };
        let written = match spawn_blocking(write).await {
            Ok(Some(written)) => written,
            Ok(None) => return SendResult::Fatal(TransportError::Closed),
            Err(e) => Err(Stop::Transport(TransportError::Internal(e.to_string()))),
        };
        let Err(stop) = written else {
            return SendResult::Ok;
        };
        tracing::warn!(error = %stop, "signed files: a block could not be written");
        match stop {
            Stop::NoRoom(_) | Stop::NotPickedUp => SendResult::RetryAfter(NO_ROOM_WAIT),
            Stop::Disk(_) => SendResult::Backpressured,
            Stop::Transport(e) if e.is_undeliverable() => SendResult::Reject(e),
            Stop::Transport(e) => SendResult::Fatal(e),
        }
    }
}

/// Counts the bytes written to it.
struct Length(usize);

impl std::io::Write for Length {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Write a list at the start and on each tick, and remove old files. After a
/// send that failed, see when one would do: a service that isn't ready may get
/// no other send.
async fn tend(
    files: Files,
    written: Arc<Notify>,
    failing: Arc<AtomicBool>,
    every: Duration,
    stop: CancellationToken,
) {
    let mut ticks = interval(every);
    let mut checks = interval(ROOM_CHECK);
    for each in [&mut ticks, &mut checks] {
        each.set_missed_tick_behavior(MissedTickBehavior::Delay);
    }
    loop {
        let is_list = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            _ = ticks.tick() => true,
            _ = checks.tick() => false,
        };
        if !is_list && !failing.load(Ordering::Relaxed) {
            continue;
        }
        let mut files = Arc::clone(&files).lock_owned().await;
        if !is_list {
            let failing = Arc::clone(&failing);
            let check = move || {
                let is_failing = files.as_mut().is_some_and(|f| f.takes_a_block().is_err());
                failing.store(is_failing, Ordering::Relaxed);
            };
            let _ = spawn_blocking(check).await;
            // It can finish a file.
            written.notify_one();
            continue;
        }
        let list = move || {
            let outbox = files.as_mut()?;
            // A list says what is kept even where old files can't be removed.
            let pruned = outbox.prune().map_err(Stop::from);
            Some(outbox.list().and(pruned))
        };
        if let Ok(Some(Err(e))) = spawn_blocking(list).await {
            tracing::warn!(error = %e, "signed files: a list could not be written");
        }
        written.notify_one();
    }
}

/// Copy each file for pickup as it comes, and what is left once told to stop.
async fn copy_out(mut pickup: Pickup, written: Arc<Notify>, stop: CancellationToken) {
    let mut failures = 0;
    loop {
        let is_last = stop.is_cancelled();
        let copy = move || {
            let copied = pickup.run();
            (pickup, copied)
        };
        let Ok((back, copied)) = spawn_blocking(copy).await else {
            tracing::error!("signed files: the pickup copies stopped");
            return;
        };
        pickup = back;
        if let Err(e) = &copied {
            tracing::warn!(error = %e, "signed files: a file could not be copied for pickup");
        }
        if is_last {
            return;
        }
        if copied.is_ok() {
            failures = 0;
            stop.run_until_cancelled(written.notified()).await;
        } else {
            failures += 1;
            stop.run_until_cancelled(sleep(PICKUP_WAITS.delay(failures)))
                .await;
        }
    }
}

impl TransportBase for SignedFileSender {
    /// Finish the file being written, sign a last list and make the last pickup
    /// copies, for up to 10 seconds. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        if let Some(clock) = self.clock.lock().await.take() {
            clock.end().await;
        }
        let mut files = Arc::clone(&self.files).lock_owned().await;
        let last_list = move || files.take().map(|mut outbox| outbox.list());
        if let Ok(Some(Err(e))) = spawn_blocking(last_list).await {
            tracing::warn!(error = %e, "signed files: the last list could not be written");
        }
        if let Some(pickup) = self.pickup.lock().await.take()
            && timeout(LAST_COPIES, pickup.end()).await.is_err()
        {
            tracing::warn!("signed files: closed with pickup copies left for the next start");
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
        Self::GUARANTEE
    }
}

impl TransportSender for SignedFileSender {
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

    /// Write the block to files, in as many as it needs.
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let timer = Self::send_timer();
        let mut outcome = BlockOutcome::default();
        let mut block = Vec::with_capacity(records.len());
        for record in records {
            if let Some(settled) = self.filter_engine.outbound_one(&record.payload) {
                let _ = outcome.add(settled);
            } else if let Some(bytes) = self.too_large(record) {
                Self::count_too_large();
                tracing::warn!(
                    bytes,
                    limit = self.max_record,
                    "signed files: a record over the limit is dead-lettered"
                );
                let _ = outcome.add(SendResult::FilteredDlq);
            } else {
                block.push(record.clone());
            }
        }
        if block.is_empty() {
            return outcome.finish();
        }
        let count = block.len() as u64;
        let bytes: usize = block.iter().map(|record| record.payload.len()).sum();
        let result = self.write(block).await;
        match result {
            SendResult::Ok => {
                Self::count_sent(count, bytes as u64);
                timer.record();
            }
            SendResult::Backpressured | SendResult::RetryAfter(_) => Self::count_backpressured(),
            _ => Self::count_send_error(),
        }
        outcome.add(result).unwrap_or_else(|| outcome.finish())
    }

    fn confirms_delivery(&self) -> SinkConfirmation {
        SinkConfirmation::Local
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record an outbound `dlq` filter matches, or one no file can hold.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        if self.filter_engine.outbound_dead_letter(&record.payload) {
            return Some(DeadLetterReason::OutboundFilter);
        }
        let limit = self.max_record;
        let bytes = self.too_large(record)?;
        let is_dropped = self.filter_engine.drops_outbound(&record.payload);
        (!is_dropped).then_some(DeadLetterReason::TooLarge { bytes, limit })
    }
}
