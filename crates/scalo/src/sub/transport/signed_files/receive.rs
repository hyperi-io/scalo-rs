// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/receive.rs
// Purpose:   Signed file receiver: records out, and a file done once all are released
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::io;
use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::{Notify, mpsc};
use tokio::task::{JoinHandle, spawn_blocking};
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::config::SignedFilesListenConfig;
use super::format::Hash;
use super::keys::SiteKeys;
use super::ledger::Runs;
use super::reader::{Checked, Lines, Origin, Reader, SignedFileGap, SignedFileSite};
use crate::transport::ack::{
    AckControl, AckKind, AcknowledgementsConfig, AcknowledgingReceiver, HeldAcks, HeldSource,
    register_held,
};
use crate::transport::core::{Lifecycle, Meter};
use crate::transport::delivery::DeliveryGuarantee;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::{TransportFilterEngine, TransportFilterTierConfig};
use crate::transport::finalizer::DeliveryStatus;
use crate::transport::inbox::{Inbox, Queued};
use crate::transport::traits::{
    CommitToken, RecvBatch, RecvLimits, TransportBase, TransportReceiver,
};
use crate::transport::types::Message;
use crate::transport::work_batch::WorkBatch;

/// Lines queued together, by their bytes and their count.
const GROUP_BYTES: usize = 1024 * 1024;
const GROUP_RECORDS: usize = 1024;

/// Readings of files since the process started. A token kept from a receiver
/// that has closed names no reading of the next one.
static ATTEMPTS: AtomicU64 = AtomicU64::new(0);

/// Commit token of a [`SignedFileReceiver`]: one record of one reading of a file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SignedFileToken {
    /// Counts the readings of files in this process, one read again included.
    attempt: u64,
    line: u64,
}

impl CommitToken for SignedFileToken {}

impl std::fmt::Display for SignedFileToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "signed-file:{}:{}", self.attempt, self.line)
    }
}

/// A file whose records are out.
struct Hand {
    file: (Origin, u64),
    sha384: Hash,
    records: u64,
    /// Records `recv` has returned, which it does in order.
    returned: u64,
    released: u64,
    /// The lines released, so one released twice counts once.
    lines: Runs,
    /// Ends the reading.
    stop: CancellationToken,
}

/// A file that is out no more.
struct Ended {
    file: (Origin, u64),
    /// Its hash when every record was released, `None` when it goes again.
    finished: Option<Hash>,
}

/// The files that are out, and those that have ended since the task last looked.
struct Hands {
    config: AcknowledgementsConfig,
    armed: AtomicBool,
    out: Mutex<BTreeMap<u64, Hand>>,
    ended: Mutex<Vec<Ended>>,
    /// Wakes the task for `ended`.
    has_ended: Notify,
}

impl Hands {
    /// Note what `recv` returns. Records of a reading that has ended are left out,
    /// since their file goes again whole.
    fn note_returned(&self, messages: &mut Vec<Message<SignedFileToken>>) {
        let mut out = self.out.lock();
        messages.retain(|message| {
            let hand = out.get_mut(&message.token.attempt);
            hand.map(|hand| hand.returned = message.token.line)
                .is_some()
        });
    }

    /// Take the files `tokens` complete, or fail, out of hand. A token of a
    /// reading that has ended changes nothing.
    fn release(&self, tokens: &[SignedFileToken], is_delivered: bool) {
        let mut out = self.out.lock();
        let mut ended = Vec::new();
        for token in tokens {
            let Some(hand) = out.get_mut(&token.attempt) else {
                continue;
            };
            if is_delivered {
                if hand.lines.contains(token.line) {
                    continue;
                }
                hand.lines.insert(token.line, token.line);
                hand.released += 1;
                if hand.released < hand.records {
                    continue;
                }
            }
            if let Some(hand) = out.remove(&token.attempt) {
                hand.stop.cancel();
                ended.push(Ended {
                    file: hand.file,
                    finished: is_delivered.then_some(hand.sha384),
                });
            }
        }
        drop(out);
        self.note_ended(ended);
    }

    fn note_ended(&self, mut ended: Vec<Ended>) {
        if !ended.is_empty() {
            self.ended.lock().append(&mut ended);
            self.has_ended.notify_one();
        }
    }
}

impl AckControl for Hands {
    fn enabled(&self) -> bool {
        self.config.enabled
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn is_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }

    fn kind(&self) -> AckKind {
        AckKind::Pull
    }

    fn held(&self) -> HeldAcks {
        let out = self.out.lock();
        let held = out
            .values()
            .map(|hand| hand.returned.saturating_sub(hand.released))
            .sum();
        HeldAcks::new(held, 0, None, None)
    }
}

impl HeldSource for Hands {
    fn held_label(&self) -> &'static str {
        SignedFileReceiver::TRANSPORT
    }

    fn held_now(&self) -> HeldAcks {
        self.held()
    }
}

/// The reader until a close, for the task and the questions beside it.
type Shared = Arc<Mutex<Option<Reader>>>;

/// Reads the records in signed files that arrive in a folder. Build it from a
/// [`SignedFilesListenConfig`].
///
/// A file's records come out only once the whole file is what its site signed,
/// each with the site's name in a [`SITE_HEADER`](super::SITE_HEADER) header.
/// The file is finished once every record is released. A record released as
/// failed sends the whole file again, so delivery is at least once.
pub struct SignedFileReceiver {
    reader: Shared,
    hands: Arc<Hands>,
    inbox: tokio::sync::Mutex<Inbox<SignedFileToken, ()>>,
    recv_timeout: Duration,
    filter_engine: TransportFilterEngine,
    lifecycle: Lifecycle,
    stop: CancellationToken,
    task: tokio::sync::Mutex<Option<JoinHandle<()>>>,
}

impl Meter for SignedFileReceiver {
    const TRANSPORT: &'static str = "signed-files";
}

impl SignedFileReceiver {
    /// Open the state in `config` and start reading its folder.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a setting out of range, a key that can't be
    /// read, a `state_path` another reader has or that can't be read, or with
    /// `delete_finished` a `path` nothing can be deleted from.
    pub async fn open(config: &SignedFilesListenConfig) -> TransportResult<Self> {
        Self::open_with(config, AcknowledgementsConfig::default()).await
    }

    /// [`open`](Self::open) with the app's `acknowledgements` section.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open), and `TransportError::Config` with
    /// acknowledgements off: a file is finished only by its records' release.
    pub async fn open_with(
        config: &SignedFilesListenConfig,
        acknowledgements: AcknowledgementsConfig,
    ) -> TransportResult<Self> {
        check_acknowledgements(acknowledgements)?;
        let settings = config.settings()?;
        let max_open_files = settings.max_open_files;
        let filter_engine = TransportFilterEngine::new(
            &config.filters_in,
            &[],
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let sites = config.sites.clone();
        let open = move || {
            let mut pems = Vec::with_capacity(sites.len());
            for (site, file) in &sites {
                let pem = std::fs::read(file); // allow-sync-in-async: inside spawn_blocking
                let pem = pem.map_err(|e| {
                    TransportError::Config(format!("signed files: {}: {e}", file.display()))
                })?;
                pems.push((site.as_str(), pem));
            }
            let keys = SiteKeys::from_pem(pems.iter().map(|(site, pem)| (*site, &pem[..])))?;
            Reader::open(settings, keys)
        };
        let opened = spawn_blocking(open).await;
        let reader =
            opened.map_err(|e| TransportError::Internal(format!("signed files: {e}")))??;
        tracing::info!(
            path = %config.path.display(),
            state_path = %config.state_path.display(),
            sites = config.sites.len(),
            "signed file receiver opened"
        );
        let reader = Arc::new(Mutex::new(Some(reader)));
        let hands = Arc::new(Hands {
            config: acknowledgements,
            armed: AtomicBool::new(false),
            out: Mutex::default(),
            ended: Mutex::default(),
            has_ended: Notify::new(),
        });
        register_held(&hands);
        let (queue, inbox) = mpsc::channel(max_open_files);
        let failing = Arc::new(AtomicBool::new(false));
        let stop = CancellationToken::new();
        let task = Task {
            reader: Arc::clone(&reader),
            hands: Arc::clone(&hands),
            queue,
            failing: Arc::clone(&failing),
        };
        let every = Duration::from_millis(config.scan_interval_ms);
        let task = tokio::spawn(task.run(every, stop.clone()));
        let watched = task.abort_handle();
        let is_healthy = move || !failing.load(Ordering::Relaxed) && !watched.is_finished();
        Ok(Self {
            reader,
            hands,
            inbox: tokio::sync::Mutex::new(Inbox::new(inbox)),
            recv_timeout: Duration::from_millis(config.recv_timeout_ms),
            filter_engine,
            lifecycle: Lifecycle::new::<Self>(is_healthy),
            stop,
            task: tokio::sync::Mutex::new(Some(task)),
        })
    }

    /// The files that sites signed for and that haven't been read `settle_ms`
    /// after this side heard of them. The site copies those again from its `outbox/`, or a person closes
    /// the gap.
    ///
    /// # Errors
    ///
    /// `TransportError::Closed` after a close.
    pub async fn gaps(&self) -> TransportResult<Vec<SignedFileGap>> {
        self.ask(|reader| Ok(reader.gaps())).await
    }

    /// What is known of each start of each site's sender.
    ///
    /// # Errors
    ///
    /// `TransportError::Closed` after a close.
    pub async fn sites(&self) -> TransportResult<Vec<SignedFileSite>> {
        self.ask(|reader| Ok(reader.sites())).await
    }

    /// The first and last number of each run of files read, which an operator
    /// can remove from the folder. One is left out while another file under its
    /// number is still to be read.
    ///
    /// # Errors
    ///
    /// `TransportError::Closed` after a close.
    pub async fn finished(&self, site: &str, generation: Uuid) -> TransportResult<Vec<(u64, u64)>> {
        let origin = (site.to_owned(), generation);
        self.ask(move |reader| Ok(reader.finished(&origin))).await
    }

    /// Stop waiting for the files of `gap` that haven't been read, and record
    /// `why`. One that comes after all is still read.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for numbers the site hasn't signed for,
    /// `TransportError::Internal` when the disk fails, and
    /// `TransportError::Closed` after a close.
    pub async fn close_gap(&self, gap: &SignedFileGap, why: &str) -> TransportResult<()> {
        let origin = (gap.site.clone(), gap.generation);
        let (range, why) = ((gap.first, gap.last), why.to_owned());
        self.ask(move |reader| reader.close_gap(&origin, range, why))
            .await
    }

    /// Say that a site's sender was meant to start again as `generation`.
    ///
    /// # Errors
    ///
    /// As [`close_gap`](Self::close_gap).
    pub async fn accept_generation(&self, site: &str, generation: Uuid) -> TransportResult<()> {
        let origin = (site.to_owned(), generation);
        self.ask(move |reader| reader.accept(&origin)).await
    }

    async fn ask<T: Send + 'static>(
        &self,
        ask: impl FnOnce(&mut Reader) -> io::Result<T> + Send + 'static,
    ) -> TransportResult<T> {
        let reader = Arc::clone(&self.reader);
        let asked = spawn_blocking(move || reader.lock().as_mut().map(ask)).await;
        let asked = asked.map_err(|e| TransportError::Internal(format!("signed files: {e}")))?;
        asked.ok_or(TransportError::Closed)?.map_err(|e| {
            let what = format!("signed files: {e}");
            match e.kind() {
                io::ErrorKind::InvalidInput => TransportError::Config(what),
                _ => TransportError::Internal(what),
            }
        })
    }
}

/// Looks at the folder, starts each file's reading and finishes those released.
struct Task {
    reader: Shared,
    hands: Arc<Hands>,
    queue: mpsc::Sender<Queued<SignedFileToken, ()>>,
    /// Set while the folder or this side's disk fails, a file has no room here, or a
    /// finished one can't be deleted.
    failing: Arc<AtomicBool>,
}

impl Task {
    async fn run(self, every: Duration, stop: CancellationToken) {
        let mut looks = interval(every);
        looks.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                _ = looks.tick() => {}
                () = self.hands.has_ended.notified() => {}
            }
            let mut is_first = true;
            while !stop.is_cancelled() {
                let looked = self.step(std::mem::take(&mut is_first)).await;
                match looked {
                    Ok(Continue(Some(checked))) => self.start(checked),
                    Ok(Continue(None)) => {}
                    Ok(Break(())) => break,
                    Err(e) => {
                        self.failing.store(true, Ordering::Relaxed);
                        tracing::warn!(error = %e, "signed files: the folder or state_path can't be used now");
                        break;
                    }
                }
            }
        }
        // What was released before the close stays read.
        if let Err(e) = self.settle().await {
            tracing::warn!(error = %e, "signed files: closed with files to read again");
        }
    }

    /// Finish the files released, look at the folder on the `is_first` of a
    /// round, and check the next file. It breaks once there is no more.
    async fn step(&self, is_first: bool) -> io::Result<ControlFlow<(), Option<Checked>>> {
        if is_first {
            // Before what can fail, so a folder that is away can't hide what is missing.
            let report = |reader: &mut Reader| {
                reader.report();
                Ok(())
            };
            self.with(report).await?;
        }
        self.settle().await?;
        let failing = Arc::clone(&self.failing);
        self.with(move |reader| {
            if is_first {
                reader.scan()?;
            }
            let next = reader.next()?;
            if next.is_some() || !reader.is_done() {
                return Ok(Continue(next));
            }
            let is_failing = reader.is_short() || reader.has_undeleted();
            failing.store(is_failing, Ordering::Relaxed);
            Ok(Break(()))
        })
        .await
        .map(|step| step.unwrap_or(Break(())))
    }

    async fn settle(&self) -> io::Result<()> {
        let hands = Arc::clone(&self.hands);
        let settled = self.with(move |reader| {
            loop {
                let Some(ended) = hands.ended.lock().pop() else {
                    return Ok(());
                };
                match ended.finished {
                    None => reader.give_up(&ended.file),
                    Some(sha384) => {
                        if let Err(e) = reader.finish(&ended.file, sha384) {
                            hands.ended.lock().push(ended);
                            return Err(e);
                        }
                    }
                }
            }
        });
        settled.await.map(|_| ())
    }

    async fn with<T: Send + 'static>(
        &self,
        run: impl FnOnce(&mut Reader) -> io::Result<T> + Send + 'static,
    ) -> io::Result<Option<T>> {
        let reader = Arc::clone(&self.reader);
        let ran = spawn_blocking(move || reader.lock().as_mut().map(run).transpose());
        ran.await.map_err(io::Error::other)?
    }

    /// Give out the records of a file, as `recv` makes room for them.
    fn start(&self, checked: Checked) {
        let attempt = ATTEMPTS.fetch_add(1, Ordering::Relaxed) + 1;
        let file = (checked.origin, checked.number);
        if checked.records == 0 {
            self.hands.note_ended(vec![Ended {
                file,
                finished: Some(checked.sha384),
            }]);
            return;
        }
        let stop = CancellationToken::new();
        let hand = Hand {
            file,
            sha384: checked.sha384,
            records: checked.records,
            returned: 0,
            released: 0,
            lines: Runs::default(),
            stop: stop.clone(),
        };
        self.hands.out.lock().insert(attempt, hand);
        let (queue, hands) = (self.queue.clone(), Arc::clone(&self.hands));
        tokio::spawn(async move {
            let gave = give_out(checked.lines, attempt, &queue);
            if let Some(Err(e)) = stop.run_until_cancelled(gave).await {
                tracing::warn!(error = %e, "signed files: the copy of a file can't be read");
                let any = SignedFileToken { attempt, line: 1 };
                hands.release(&[any], false);
            }
        });
    }
}

/// Queue each record of `lines` until the end or a close. Only the reading
/// takes a thread, never the wait for room.
async fn give_out(
    mut lines: Lines,
    attempt: u64,
    queue: &mpsc::Sender<Queued<SignedFileToken, ()>>,
) -> io::Result<()> {
    let mut before = 0;
    while let Ok(room) = queue.reserve().await {
        let read = move || {
            let group = group(&mut lines, attempt, before);
            (lines, group)
        };
        let (rest, group) = spawn_blocking(read).await.map_err(io::Error::other)?;
        let group = group?;
        let Some(last) = group.last() else {
            break;
        };
        (lines, before) = (rest, last.token.line);
        room.send(Queued::new(group, ()));
    }
    Ok(())
}

/// The next records of `lines`, after the `line` before. None at the end.
fn group(
    lines: &mut Lines,
    attempt: u64,
    mut line: u64,
) -> io::Result<Vec<Message<SignedFileToken>>> {
    let mut group = Vec::new();
    let mut bytes = 0;
    while bytes < GROUP_BYTES && group.len() < GROUP_RECORDS {
        let Some((record, len)) = lines.next()? else {
            break;
        };
        line += 1;
        bytes += len;
        group.push(Message {
            key: record.key,
            payload: record.payload,
            token: SignedFileToken { attempt, line },
            timestamp_ms: record.metadata.timestamp_ms,
            format: record.metadata.format,
            headers: record.headers,
        });
    }
    Ok(group)
}

/// Only a record's release finishes a file, so acknowledgements are never off.
pub(crate) fn check_acknowledgements(
    acknowledgements: AcknowledgementsConfig,
) -> TransportResult<()> {
    if acknowledgements.enabled {
        return Ok(());
    }
    let why = "signed_files: acknowledgements must be on to receive";
    Err(TransportError::Config(why.into()))
}

impl TransportBase for SignedFileReceiver {
    /// Stop reading, and finish the files whose records are all released. The
    /// rest are read again at the next start. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        self.stop.cancel();
        self.inbox.lock().await.close();
        if let Some(task) = self.task.lock().await.take()
            && let Err(e) = task.await
        {
            tracing::error!(error = %e, "signed files: the reading stopped");
        }
        let reader = Arc::clone(&self.reader);
        // Lets go of `state_path`.
        let _ = spawn_blocking(move || reader.lock().take()).await;
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::Written
    }
}

impl TransportReceiver for SignedFileReceiver {
    type Token = SignedFileToken;

    /// Up to `max` records, waiting `recv_timeout_ms` for the first.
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
        if self.lifecycle.is_closed() {
            return Err(TransportError::Closed);
        }
        let mut inbox = self.inbox.lock().await;
        let mut messages = inbox.take(limits, self.recv_timeout).await?;
        self.hands.note_returned(&mut messages);
        drop(inbox);
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token,
        );
        Self::count_received_messages(&batch.messages);
        Ok(RecvBatch {
            messages: batch.messages,
            dlq_entries: batch.dlq_entries,
            filtered_tokens: batch.filtered_tokens,
        }
        .into())
    }

    /// Release `tokens` as delivered.
    async fn commit(&self, tokens: &[Self::Token]) -> TransportResult<()> {
        self.release(tokens, DeliveryStatus::Delivered).await
    }

    fn ack_control(&self) -> Option<&dyn AckControl> {
        Some(&*self.hands)
    }

    /// Count `tokens` towards their files. A file is finished soon after its last
    /// record, and one with a record released `Errored` is read again whole.
    async fn release(
        &self,
        tokens: &[Self::Token],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        self.hands.release(tokens, outcome.should_commit());
        Ok(())
    }
}

impl AcknowledgingReceiver for SignedFileReceiver {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.hands.config
    }
}

impl Drop for SignedFileReceiver {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}
