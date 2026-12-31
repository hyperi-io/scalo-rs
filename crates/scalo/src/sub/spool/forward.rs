// Project:   scalo
// File:      crates/scalo/src/sub/spool/forward.rs
// Purpose:   Records synced to disk before their caller is answered, then sent on
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Store and forward: a relay's records reach the disk before their sender is
//! answered, and leave it once the far end has stored them.
//!
//! ```text
//! store(records) -> spool -> sync -> Ok
//!                     |
//!                     +-> oldest synced entries -> send_batch -> Ok -> removed
//! ```
//!
//! A link that is down holds the records on disk and never fails readiness, so
//! a relay keeps taking records through an outage. A disk that takes no more
//! does fail it.

use std::collections::VecDeque;
use std::panic::AssertUnwindSafe;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::backoff::Backoff;
use crate::io::is_full;
use crate::spool::kept::{Kept, SetAside};
use crate::spool::{CorruptionPolicy, Spool, SpoolConfig, SpoolError};
use crate::spool_codec::now_ms;
use crate::transport::{
    DeadLetterReason, Record, SendResult, SinkConfirmation, TransportError,
    TransportSender as Sender,
};

mod gather;
mod reserve;
mod status;

pub use gather::Gather;
use gather::Gathering;
pub use status::StoreForwardStatus;
use status::{AGE_EVERY, Progress};

/// Calls to [`StoreForward::store`] waiting for one sync.
const MAX_WAITING: usize = 1024;

/// Encoded blocks those calls may hold at once, in full ones.
const WAITING_BLOCKS: usize = 4;

/// Between checks of a disk that has stopped taking records.
const DISK_CHECK: Duration = Duration::from_secs(1);

/// Between tries to hold the reserve again once some of it was used.
const RESERVE_CHECK: Duration = Duration::from_secs(30);

/// How long the disk has to fail to read an entry before the entry is taken as
/// damaged. A path or volume that fails over is back well inside it.
const UNREADABLE: Duration = Duration::from_mins(1);

/// Blocks stored in a row before the next is twice as large.
const GROW_AFTER: u32 = 16;

/// Tries in a row that hold a block before it goes on in halves.
const HALVE_AFTER: u32 = 10;

/// The most `max_block_bytes` can be, well under what one spool entry can.
const LARGEST_BLOCK: u64 = 32 * 1024 * 1024;

/// How many times `send_timeout_ms` one record that keeps missing it gets.
const LONGEST_TRY: u32 = 4;

/// Written, synced and removed to see whether the disk takes a block again.
const PROBE: &str = "disk-check";

/// Settings for a [`StoreForward`].
#[derive(Debug, Clone, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
#[non_exhaustive]
pub struct StoreForwardConfig {
    /// The directory the records are kept in.
    pub path: PathBuf,

    /// Compress the records on disk with zstd. Default true.
    pub compress: bool,

    /// Stored bytes past which `store` fails, at least twice `max_block_bytes`.
    /// Default unlimited, so the disk is the limit.
    pub max_size_bytes: Option<u64>,

    /// Encoded bytes sent as one block, and the most one `store` takes. Default
    /// 4 MiB, at most 32 MiB. A file in `path` holds as much disk space again.
    pub max_block_bytes: u64,

    /// Milliseconds one block has to be stored at the far end before it's sent
    /// again. Default 60000. A block that runs out of them goes again as half,
    /// and one record by itself with twice as long, up to 4 times this.
    pub send_timeout_ms: u64,

    /// Milliseconds before a block the far end didn't take is sent again,
    /// doubled each time up to `max_retry_ms`. Default 200.
    pub retry_ms: u64,

    /// The longest wait between tries, in milliseconds, whatever the far end
    /// asks for. Default 30000.
    pub max_retry_ms: u64,
}

impl Default for StoreForwardConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::from("store-forward"),
            compress: true,
            max_size_bytes: None,
            max_block_bytes: 4 * 1024 * 1024,
            send_timeout_ms: 60_000,
            retry_ms: 200,
            max_retry_ms: 30_000,
        }
    }
}

impl StoreForwardConfig {
    /// The defaults, in the directory `path`.
    #[must_use]
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            ..Self::default()
        }
    }

    /// Whether every setting is one the queue can work with.
    fn validate(&self) -> Result<(), SpoolError> {
        let fail = |what: &str| Err(SpoolError::Queue(format!("store and forward: {what}")));
        if !(1..=LARGEST_BLOCK).contains(&self.max_block_bytes) {
            return fail("max_block_bytes must be from 1 to 33554432");
        }
        if self.send_timeout_ms == 0 || self.retry_ms == 0 {
            return fail("send_timeout_ms and retry_ms must be above 0");
        }
        let least = (2 * self.max_block_bytes).max(stored_len(self.max_block_bytes));
        if self.max_size_bytes.is_some_and(|max| max < least) {
            return fail(&format!(
                "max_size_bytes must be at least {least} for this max_block_bytes"
            ));
        }
        Ok(())
    }

    fn spool(&self) -> SpoolConfig {
        let mut spool = SpoolConfig::new(&self.path)
            .compress(self.compress)
            .on_corruption(CorruptionPolicy::Hold)
            // Every write is synced before it's answered.
            .sync_interval_ms(0);
        spool.max_size_bytes = self.max_size_bytes;
        spool
    }
}

/// Why records weren't stored. The caller still has them and answers its own
/// sender with an error.
#[derive(Debug, Clone, thiserror::Error)]
#[non_exhaustive]
pub enum StoreForwardError {
    /// The records encode to more than `max_block_bytes`.
    #[error("{bytes} encoded bytes are over the {max}-byte block limit")]
    TooLarge {
        /// What they encode to.
        bytes: u64,
        /// The limit.
        max: u64,
    },
    /// The disk is full, or didn't write or sync them.
    #[error("not stored: {0}")]
    Disk(#[source] Arc<SpoolError>),
    /// It's closed.
    #[error("store and forward is closed")]
    Closed,
}

/// Records to write, already encoded, and who waits for them.
struct Waiting {
    entry: Vec<u8>,
    stored: oneshot::Sender<Result<(), StoreForwardError>>,
    room: OwnedSemaphorePermit,
}

/// Keeps records on disk until a sender's `Ok`.
///
/// [`store`](Self::store) answers once its records are synced, and calls that
/// arrive together share a sync. One block at a time goes to the sender, in the
/// order stored. Delivery is at least once: a restart sends again what the far
/// end stored and this side hadn't removed.
///
/// A rejected block goes again in halves until one record is left. One the
/// sender finds too large goes to a `corrupt-*` subdirectory of the path, and so
/// does an entry that is damaged on disk. Any other refusal holds the queue where
/// it is.
pub struct StoreForward {
    waiting: mpsc::Sender<Waiting>,
    /// Bytes that calls may still encode.
    room: Arc<Semaphore>,
    max_block_bytes: u64,
    disk: Arc<AtomicBool>,
    /// Asserted unwind-safe so the relay stays `UnwindSafe` as it was: each lock
    /// writes plain numbers.
    progress: AssertUnwindSafe<Arc<Mutex<Progress>>>,
    closing: CancellationToken,
    task: tokio::sync::Mutex<Option<JoinHandle<Result<(), SpoolError>>>>,
    #[cfg(feature = "health")]
    _health: crate::health::HealthRegistration,
}

/// The most a block of `bytes` takes on disk: what zstd adds to bytes it can't
/// shrink, and the entry's header.
const fn stored_len(bytes: u64) -> u64 {
    bytes + bytes / 256 + 96
}

/// Remove the file a kill during a disk check leaves, then fill the reserve.
fn prepare(path: &Path, most: u64) -> std::io::Result<()> {
    let _ = std::fs::remove_file(path.join(PROBE));
    reserve::fill(path, most)
}

impl StoreForward {
    /// Open the queue at `config.path` and send what it holds to `sender`.
    ///
    /// # Errors
    ///
    /// As [`Spool::open`], or the first sync's error. `SpoolError::Queue` for a
    /// setting out of range, or a sender whose filters pick dead letters.
    pub async fn open<S: Sender + 'static>(
        config: &StoreForwardConfig,
        sender: Arc<S>,
    ) -> Result<Self, SpoolError> {
        Self::open_with(config, sender, None, UNREADABLE).await
    }

    /// Like [`open`](Self::open), with each block held until it has filled or
    /// waited as `gather` says. What the queue holds at open goes at once.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open), and `SpoolError::Queue` for a `gather` out of
    /// range.
    pub async fn open_gathering<S: Sender + 'static>(
        config: &StoreForwardConfig,
        sender: Arc<S>,
        gather: Gather,
    ) -> Result<Self, SpoolError> {
        gather.validate(config)?;
        Self::open_with(config, sender, Some(gather), UNREADABLE).await
    }

    async fn open_with<S: Sender + 'static>(
        config: &StoreForwardConfig,
        sender: Arc<S>,
        gather: Option<Gather>,
        unreadable: Duration,
    ) -> Result<Self, SpoolError> {
        config.validate()?;
        if sender.has_dead_letter_filter() {
            return Err(SpoolError::Queue(format!(
                "store and forward has no dead-letter queue: take the `dlq` rules out of the \
                 {} sender's filters_out",
                sender.name()
            )));
        }
        // 128 MiB at most, as `validate` says.
        let room = usize::try_from(config.max_block_bytes).unwrap_or(0) * WAITING_BLOCKS;
        if sender.confirms_delivery() == SinkConfirmation::None {
            tracing::warn!(
                transport = sender.name(),
                "this sender's Ok doesn't confirm a store, so records can leave the disk and be lost"
            );
        }
        let mut spool = Spool::open(config.spool()).await?;
        // The last run may have ended between a write and its sync.
        spool.sync().await?;
        let (path, most) = (config.path.clone(), config.max_block_bytes);
        let held = tokio::task::spawn_blocking(move || prepare(&path, most));
        let is_reserve_short = !matches!(held.await, Ok(Ok(())));
        let disk = Arc::new(AtomicBool::new(true));
        let progress = Arc::new(Mutex::new(Progress::default()));
        let closing = CancellationToken::new();
        let (waiting, arrivals) = mpsc::channel(MAX_WAITING);
        let most_bytes = gather.map_or(config.max_block_bytes, |gather| gather.bytes);
        let mut task = Task {
            progress: Arc::clone(&progress),
            written: VecDeque::new(),
            gathering: Gathering::new(gather),
            most_bytes,
            unsynced_from: None,
            is_drained: false,
            loaded: Loaded::default(),
            search: None,
            streak: 0,
            unreadable,
            unreadable_since: None,
            is_reserve_short,
            spool,
            sender,
            arrivals,
            block_bytes: most_bytes,
            send_limit: Duration::from_millis(config.send_timeout_ms),
            unkept: None,
            config: config.clone(),
            disk: Disk {
                takes: true,
                gives: true,
                is_ok: Arc::clone(&disk),
            },
            closing: closing.clone(),
            sending: JoinSet::new(),
            retry_at: None,
            failures: 0,
            holds: 0,
            is_link_up: true,
            check_at: Instant::now(),
        };
        task.report();
        #[cfg(feature = "health")]
        let health = {
            let disk = Arc::clone(&disk);
            crate::health::HealthRegistry::register_scoped("store_forward", move || {
                if disk.load(Ordering::Relaxed) {
                    crate::health::HealthStatus::Healthy
                } else {
                    crate::health::HealthStatus::Unhealthy
                }
            })
        };
        Ok(Self {
            waiting,
            room: Arc::new(Semaphore::new(room)),
            max_block_bytes: config.max_block_bytes,
            disk,
            progress: AssertUnwindSafe(progress),
            closing,
            task: tokio::sync::Mutex::new(Some(tokio::spawn(task.run()))),
            #[cfg(feature = "health")]
            _health: health,
        })
    }

    /// Keep `records` until the sender has delivered them. `Ok` once they are
    /// synced to disk. Calls wait while those before them hold four full blocks.
    ///
    /// Cancelled, the records may be stored and sent.
    ///
    /// # Errors
    ///
    /// [`StoreForwardError`]. After a failed sync the records may still be
    /// sent, so a caller that tries again can deliver them twice.
    pub async fn store(&self, records: &[Record]) -> Result<(), StoreForwardError> {
        if records.is_empty() {
            return Ok(());
        }
        let len: usize = records.iter().map(encoded_len).sum();
        let bytes = len as u64;
        if bytes > self.max_block_bytes {
            return Err(StoreForwardError::TooLarge {
                bytes,
                max: self.max_block_bytes,
            });
        }
        // Under the block limit, which is far under 4 GiB.
        let len = u32::try_from(len).unwrap_or(u32::MAX);
        let room = Arc::clone(&self.room).acquire_many_owned(len);
        let room = room.await.map_err(|_| StoreForwardError::Closed)?;
        let (stored, answer) = oneshot::channel();
        let closed = |_| StoreForwardError::Closed;
        let waiting = Waiting {
            entry: encode(records),
            stored,
            room,
        };
        self.waiting
            .send(waiting)
            .await
            .map_err(|_| StoreForwardError::Closed)?;
        answer.await.map_err(closed)?
    }

    /// False from a failed write until the disk check passes, and while the front
    /// entry can't be read. It's what readiness goes by, and a link that is down
    /// doesn't change it.
    #[must_use]
    pub fn takes_records(&self) -> bool {
        self.disk.load(Ordering::Relaxed)
    }

    /// How far behind the far end is, for a health report or an operator's page.
    /// Readiness goes by [`takes_records`](Self::takes_records).
    #[must_use]
    pub fn status(&self) -> StoreForwardStatus {
        self.progress.lock().status()
    }

    /// Stop. A block being sent is dropped and goes again after a restart.
    ///
    /// The queue can be opened again once this returns. After a drop alone it
    /// stays locked until the disk call under way ends.
    ///
    /// # Errors
    ///
    /// The last sync's error.
    pub async fn close(&self) -> Result<(), SpoolError> {
        self.closing.cancel();
        let mut task = self.task.lock().await;
        let Some(running) = task.as_mut() else {
            return Ok(());
        };
        let ended = running.await;
        *task = None;
        ended.map_err(|e| SpoolError::Queue(format!("the store and forward task: {e}")))?
    }
}

impl Drop for StoreForward {
    fn drop(&mut self) {
        self.closing.cancel();
    }
}

/// What a block came back as.
enum Sent {
    Stored,
    /// Send it again, after this long where the far end said.
    Held(Option<Duration>),
    /// One of its records can't be taken, or all of them are too much at once.
    /// The error of a record by itself, `None` for a `FilteredDlq`, which is over
    /// a size limit the sender can't name.
    Refused(Option<TransportError>),
}

struct Block {
    records: Vec<Record>,
    /// Encoded bytes in them.
    bytes: u64,
    took: Duration,
    sent: Sent,
}

/// The records of the front entries that are still to be stored.
#[derive(Default)]
struct Loaded {
    records: VecDeque<Record>,
    /// How many of them, sent or not, each entry has left.
    entries: VecDeque<usize>,
}

impl Loaded {
    /// The first `records` are done with. Returns how many entries end there.
    fn finish(&mut self, mut records: usize) -> usize {
        let mut ended = 0;
        while let Some(left) = self.entries.front_mut() {
            if *left > records {
                *left -= records;
                break;
            }
            records -= *left;
            self.entries.pop_front();
            ended += 1;
        }
        ended
    }

    fn put_back(&mut self, records: Vec<Record>) {
        for record in records.into_iter().rev() {
            self.records.push_front(record);
        }
    }
}

/// The hunt for what a block was refused for, from its front so that no record
/// passes another.
struct Search {
    /// It's in this many records.
    left: usize,
    /// How many go next.
    next: usize,
    /// Half of the last block refused for its size, or the most bytes stored since.
    /// `None` where none was refused.
    fits: Option<u64>,
}

/// What the disk last did.
struct Disk {
    /// Whether it took a write.
    takes: bool,
    /// Whether it gave the front entry back.
    gives: bool,
    /// Both, for readiness.
    is_ok: Arc<AtomicBool>,
}

impl Disk {
    fn report(&self) {
        self.is_ok
            .store(self.takes && self.gives, Ordering::Relaxed);
    }
}

/// Owns the queue. Nothing else reads or writes it.
struct Task<S> {
    spool: Spool,
    /// What the handle's `status` says.
    progress: Arc<Mutex<Progress>>,
    /// When the blocks at the front were written, in Unix milliseconds, as far as
    /// they were read.
    written: VecDeque<u64>,
    /// How many entries were synced when a sync last failed. The ones behind
    /// them aren't sent until a sync covers them.
    unsynced_from: Option<usize>,
    /// Whether the last read found nothing. The spool's own count leaves out
    /// what is behind a damaged length.
    is_drained: bool,
    sender: Arc<S>,
    arrivals: mpsc::Receiver<Waiting>,
    config: StoreForwardConfig,
    gathering: Gathering,
    /// The most encoded bytes in one block.
    most_bytes: u64,
    loaded: Loaded,
    search: Option<Search>,
    /// The encoded bytes in the next block, fewer after one that was too slow.
    block_bytes: u64,
    /// Blocks stored in a row at that size.
    streak: u32,
    /// How long the next block has, longer after one record that timed out.
    send_limit: Duration,
    /// The front record, encoded, while it's still to be set aside.
    unkept: Option<Vec<u8>>,
    /// How long reads of the front entry must fail before it's taken as damaged.
    unreadable: Duration,
    /// Since when the disk fails to read the front entry.
    unreadable_since: Option<Instant>,
    /// Whether the reserve is less than a full block.
    is_reserve_short: bool,
    disk: Disk,
    closing: CancellationToken,
    /// The one block out, in a task of its own so a sync doesn't hold it up.
    sending: JoinSet<Block>,
    /// When a held block goes again.
    retry_at: Option<Instant>,
    failures: u32,
    /// How often in a row the far end held a block.
    holds: u32,
    is_link_up: bool,
    /// When a disk that takes no records is looked at next.
    check_at: Instant,
}

impl<S: Sender + 'static> Task<S> {
    async fn run(mut self) -> Result<(), SpoolError> {
        let closing = self.closing.clone();
        report_link(true);
        loop {
            if self.is_due(Instant::now()) {
                self.send_next().await;
            }
            // One `now` for both, or a block due between them would wait for more.
            let now = Instant::now();
            // An entry was set aside or held no records, so the next is due.
            let is_due = self.is_due(now);
            let checking = self.is_reserve_short || !self.disk.takes;
            let retry_at = self.retry_at;
            self.report();
            let is_waiting = !self.spool.is_empty();
            // One in the past waits for something else.
            let due_at = self.gathering.due_at().filter(|at| *at > now);
            tokio::select! {
                () = closing.cancelled() => break,
                arrived = self.arrivals.recv() => match arrived {
                    Some(first) => self.write(first).await,
                    None => break,
                },
                Some(block) = self.sending.join_next() => match block {
                    Ok(block) => self.settle(block).await,
                    Err(e) => {
                        tracing::error!(error = %e, "a store and forward send stopped");
                        self.reload();
                        self.note_link(false);
                        self.wait(None);
                    }
                },
                () = async { tokio::time::sleep_until(retry_at.unwrap_or_else(Instant::now)).await },
                    if retry_at.is_some() => self.retry_at = None,
                () = async { tokio::time::sleep_until(due_at.unwrap_or_else(Instant::now)).await },
                    if due_at.is_some() => {}
                () = tokio::time::sleep_until(self.check_at), if checking => {
                    self.check_disk().await;
                    let next = if self.disk.takes { RESERVE_CHECK } else { DISK_CHECK };
                    self.check_at = Instant::now() + next;
                }
                () = tokio::time::sleep(AGE_EVERY), if is_waiting => {}
                () = std::future::ready(()), if is_due => {}
            }
        }
        self.sending.shutdown().await;
        // Answers whoever is waiting with `Closed`.
        self.arrivals.close();
        let ended = self.spool.close().await;
        if let Err(e) = &ended {
            tracing::error!(error = %e, "store and forward's last sync failed");
        }
        ended
    }

    /// Says how far behind the queue is.
    fn report(&mut self) {
        if self.spool.is_empty() {
            self.written.clear();
        } else if self.written.is_empty() {
            // One that can't be read is 0, so it's asked for once.
            self.written.push_back(self.spool.front_ms().unwrap_or(0));
        }
        let age = {
            let mut progress = self.progress.lock();
            progress.bytes = self.spool.queued_bytes();
            progress.blocks = self.spool.len();
            progress.oldest_ms = self.written.front().copied();
            progress.is_link_down = !self.is_link_up;
            progress.age()
        };
        // 0 would say that nothing waits.
        if age.is_some() || self.spool.is_empty() {
            report_oldest(age);
        }
    }

    /// Whether an entry can be read and sent at `now`.
    fn is_due(&self, now: Instant) -> bool {
        self.sending.is_empty()
            && self.retry_at.is_none()
            && !self.is_drained
            && self.unsynced_from != Some(0)
            && (self.unkept.is_some()
                || !self.loaded.records.is_empty()
                // Only a send frees a disk this queue fills.
                || !self.disk.takes
                || self.gathering.is_due(now))
    }

    /// Everything in the queue is synced.
    fn note_synced(&mut self) {
        self.unsynced_from = None;
        self.is_drained = false;
        self.gathering.note_synced();
    }

    /// Writes `first` and what waits behind it, then syncs once and answers them
    /// all. A write that fails ends the round, so callers that try again at once
    /// can't keep it going.
    async fn write(&mut self, first: Waiting) {
        let before = self.unsynced_from.unwrap_or(self.spool.len());
        let mut written = Vec::new();
        let mut next = Some(first);
        while let Some(waiting) = next {
            if let Err(e) = self.spool.push(&waiting.entry).await {
                self.note_disk(Some(&e));
                // A caller that went away has nobody to tell.
                let _ = waiting
                    .stored
                    .send(Err(StoreForwardError::Disk(Arc::new(e))));
                break;
            }
            self.gathering.wrote(waiting.entry.len());
            if self.spool.len() == 1 {
                self.written.clear();
                self.written.push_back(now_ms());
            }
            // Its room goes back with the answer, so a round has an end.
            written.push((waiting.stored, waiting.room));
            tokio::task::yield_now().await;
            next = self.arrivals.try_recv().ok();
        }
        if written.is_empty() {
            return;
        }
        let synced = self.spool.sync().await.map_err(Arc::new);
        match &synced {
            // Readiness waits for the disk check: a small block fits where a
            // full one didn't.
            Ok(()) => self.note_synced(),
            Err(e) => {
                self.unsynced_from = Some(before);
                self.note_disk(Some(e));
            }
        }
        self.report();
        for (stored, _room) in written {
            let answer = synced.clone().map_err(StoreForwardError::Disk);
            let _ = stored.send(answer);
        }
    }

    /// Whether the disk takes records, logged when that changes.
    fn note_disk(&mut self, error: Option<&SpoolError>) {
        let was_ok = std::mem::replace(&mut self.disk.takes, error.is_none());
        self.disk.report();
        match error {
            Some(e) if was_ok => {
                self.check_at = Instant::now() + DISK_CHECK;
                tracing::error!(error = %e, "store and forward can't store, so it isn't ready");
            }
            None if !was_ok => tracing::info!("store and forward stores again"),
            _ => {}
        }
    }

    /// Whether the disk gives the front entry back. A failed read is logged where
    /// it happens.
    fn note_read(&mut self, gives: bool) {
        self.disk.gives = gives;
        self.disk.report();
    }

    /// Whether a disk that stopped taking records takes them again. No caller
    /// comes while the relay isn't ready, so nothing else would find out. A
    /// short reserve is filled first, because it takes room a block may need.
    async fn check_disk(&mut self) {
        let most = self.config.max_block_bytes;
        let mut held = Ok(());
        if self.is_reserve_short {
            let path = self.config.path.clone();
            let filled = tokio::task::spawn_blocking(move || reserve::fill(&path, most)).await;
            held = filled.unwrap_or_else(|e| Err(std::io::Error::other(e)));
            self.is_reserve_short = held.is_err();
        }
        if !self.disk.takes {
            if self.takes_a_block().await {
                self.note_disk(None);
            }
        } else if let Err(e) = held
            && !self.probe(stored_len(most)).await
        {
            // No caller has to fail first to show that the disk is full.
            self.note_disk(Some(&SpoolError::Io(e)));
        }
    }

    async fn takes_a_block(&mut self) -> bool {
        // What isn't synced isn't sent, so it would keep its room.
        let was_unsynced = self.unsynced_from.is_some();
        if was_unsynced && !self.sync_again().await {
            return false;
        }
        let most = stored_len(self.config.max_block_bytes);
        let needed = self.spool.queued_bytes() + most;
        if self.config.max_size_bytes.is_some_and(|max| needed > max) {
            return false;
        }
        self.probe(most).await && (was_unsynced || self.sync_again().await)
    }

    /// Whether the disk has room for `bytes` more.
    async fn probe(&self, bytes: u64) -> bool {
        let probe = self.config.path.join(PROBE);
        let written = tokio::task::spawn_blocking(move || probe_disk(&probe, bytes)).await;
        matches!(written, Ok(Ok(())))
    }

    /// Whether the queue's own files sync. A failed sync is reported again until
    /// something more is written, so an empty entry goes first.
    async fn sync_again(&mut self) -> bool {
        let before = self.spool.len();
        if self.spool.push_empty().await.is_err() {
            return false;
        }
        if self.spool.sync().await.is_err() {
            self.unsynced_from.get_or_insert(before);
            return false;
        }
        self.note_synced();
        // The empty entry holds nothing to gather, and would age as if it did.
        self.gathering.restart();
        true
    }

    /// Starts sending the oldest synced records.
    async fn send_next(&mut self) {
        if let Some(record) = self.unkept.take() {
            return self.leave(record).await;
        }
        if self.loaded.records.is_empty() {
            self.load().await;
        }
        let Some(front) = self.loaded.records.front() else {
            return;
        };
        match self.sender.dead_letter_reason(front) {
            None => {}
            Some(DeadLetterReason::OutboundFilter) => {
                tracing::error!("the sender's filter picks a record, which holds the queue");
                self.note_link(false);
                return self.wait(None);
            }
            Some(_) => {
                let record = encode(std::slice::from_ref(front));
                self.loaded.records.pop_front();
                return self.leave(record).await;
            }
        }
        let (count, bytes) = self.next_block();
        let records: Vec<Record> = self.loaded.records.drain(..count).collect();
        let sender = Arc::clone(&self.sender);
        let limit = self.send_limit;
        self.sending.spawn(async move {
            let started = Instant::now();
            let sent = send(&*sender, &records, started + limit).await;
            Block {
                records,
                bytes,
                took: started.elapsed(),
                sent,
            }
        });
    }

    /// How many records go next and their encoded bytes: the first whatever its
    /// size, up to one the sender won't send.
    fn next_block(&self) -> (usize, u64) {
        let most = self.search.as_ref().map_or(usize::MAX, |s| s.next);
        let (mut count, mut bytes) = (0, 0);
        for record in self.loaded.records.iter().take(most) {
            let with = bytes + encoded_len(record) as u64;
            let ends = with > self.block_bytes || self.sender.dead_letter_reason(record).is_some();
            if count > 0 && ends {
                break;
            }
            count += 1;
            bytes = with;
        }
        (count, bytes)
    }

    /// Reads the oldest synced entries, and sets the first aside when it can't
    /// be read or isn't records.
    async fn load(&mut self) {
        let synced = self.unsynced_from.unwrap_or(usize::MAX);
        let read = self.spool.peek_many(synced, self.most_bytes);
        let entries = match read.await {
            Ok(entries) => entries,
            Err(e) => {
                tracing::error!(error = %e, "can't read the store and forward queue");
                if may_pass(&e) {
                    let since = *self.unreadable_since.get_or_insert_with(Instant::now);
                    if since.elapsed() < self.unreadable {
                        self.note_read(false);
                        self.note_link(false);
                        return self.wait(None);
                    }
                }
                return self.set_front_aside().await;
            }
        };
        self.unreadable_since = None;
        self.note_read(true);
        self.written.clear();
        self.written.extend(self.spool.peeked_ms());
        if entries.is_empty() {
            self.is_drained = true;
            self.gathering.drained();
            return;
        }
        let bytes = entries.iter().map(|entry| entry.len() as u64).sum();
        self.gathering
            .loaded(bytes, entries.len() == self.spool.len());
        let mut records = Vec::new();
        for entry in entries {
            let before = records.len();
            if let Err(e) = decode(&entry, &mut records) {
                records.truncate(before);
                // It and those behind it were counted as loaded.
                self.gathering.restart();
                // Those before it go first, then it's at the front.
                if self.loaded.entries.is_empty() {
                    tracing::error!(error = %e, "a store and forward entry isn't records");
                    if self.keep(entry, "undecodable").await {
                        self.remove(1).await;
                    } else {
                        self.wait(None);
                    }
                }
                break;
            }
            self.loaded.entries.push_back(records.len() - before);
        }
        self.loaded.records = records.into();
        // Entries a disk check wrote.
        self.finish(0).await;
    }

    async fn settle(&mut self, block: Block) {
        let Block {
            records,
            bytes,
            took,
            sent,
        } = block;
        let count = records.len();
        self.holds = match sent {
            Sent::Held(_) => self.holds.saturating_add(1),
            // Part of a block, whose rest goes on in halves at the next hold.
            Sent::Stored if self.search.is_some() => self.holds,
            Sent::Stored | Sent::Refused(_) => 0,
        };
        match sent {
            Sent::Stored => {
                let now = SystemTime::now();
                self.progress.lock().last_stored = Some(now);
                report_stored(now);
                self.note_link(true);
                self.failures = 0;
                self.note_stored(count, bytes, took);
                if self.search.is_none() {
                    self.holds = 0;
                }
                self.finish(count).await;
            }
            Sent::Held(asked) => {
                self.loaded.put_back(records);
                self.note_link(false);
                if asked.is_none() {
                    self.note_slow(count, bytes, took);
                }
                self.wait(asked);
                // A sender that posts each record by itself stores those before a
                // refused one again at every try.
                if count > 1 && self.holds >= HALVE_AFTER {
                    self.search = Some(Search {
                        left: count,
                        next: count.div_ceil(2),
                        fits: self.search.as_ref().and_then(|search| search.fits),
                    });
                }
            }
            Sent::Refused(_) if count > 1 => {
                self.loaded.put_back(records);
                self.search = Some(Search {
                    left: count,
                    next: count / 2,
                    // Holds can make the next ones smaller than the limit does.
                    fits: Some(bytes / 2),
                });
            }
            Sent::Refused(None | Some(TransportError::MessageTooLarge { .. })) => {
                self.search = None;
                self.leave(encode(&records)).await;
            }
            Sent::Refused(Some(e)) => {
                tracing::error!(error = %e, "the far end refuses a record, which holds the queue");
                self.loaded.put_back(records);
                // By itself until it's taken, and its size was not the reason.
                self.search = Some(Search {
                    left: 1,
                    next: 1,
                    fits: None,
                });
                self.note_link(false);
                self.wait(None);
            }
        }
    }

    /// Sizes the next block after one of `count` records was stored.
    fn note_stored(&mut self, count: usize, bytes: u64, took: Duration) {
        let least = self.send_timeout();
        self.send_limit = (took * 2).clamp(least, self.send_limit.max(least));
        if let Some(search) = &mut self.search {
            search.left = search.left.saturating_sub(count);
            search.next = (search.left / 2).max(1);
            search.fits = search.fits.map(|fits| fits.max(bytes));
            if search.left == 0 {
                // Each record was taken, so they were too much at once.
                self.block_bytes = self.block_bytes.min(search.fits.unwrap_or(u64::MAX));
                self.streak = 0;
                self.search = None;
            }
            return;
        }
        self.streak += 1;
        if self.streak == GROW_AFTER {
            self.streak = 0;
            self.block_bytes = (self.block_bytes * 2).min(self.most_bytes);
        }
    }

    /// Sizes the next block after one that wasn't stored. A sender can have a
    /// shorter limit of its own, so any that took a while was too slow. A link
    /// that is down mostly says so at once.
    fn note_slow(&mut self, count: usize, bytes: u64, took: Duration) {
        let least = self.send_timeout();
        if took < least / 60 {
            return;
        }
        if count > 1 {
            self.block_bytes = (bytes / 2).max(1);
            self.streak = 0;
        } else if took >= self.send_limit {
            self.send_limit = (self.send_limit * 2).min(least * LONGEST_TRY);
        }
    }

    fn send_timeout(&self) -> Duration {
        Duration::from_millis(self.config.send_timeout_ms)
    }

    /// Sets the front `record` aside, then goes on past it. Nothing else is sent
    /// until it's kept.
    async fn leave(&mut self, record: Vec<u8>) {
        if self.keep(record.clone(), "refused").await {
            self.finish(1).await;
        } else {
            self.unkept = Some(record);
            self.wait(None);
        }
    }

    /// The first `records` are stored or set aside. Removes the entries that end
    /// there.
    async fn finish(&mut self, records: usize) {
        let ended = self.loaded.finish(records);
        if ended > 0 {
            self.remove(ended).await;
        }
    }

    /// Reads the front entries again, records of them stored already included.
    fn reload(&mut self) {
        self.loaded = Loaded::default();
        self.search = None;
        self.gathering.restart();
    }

    /// Removes the first `entries`, which a `peek_many` returned.
    async fn remove(&mut self, entries: usize) {
        let before = self.spool.len();
        let removed = self.spool.pop_many(entries).await;
        self.count_gone(before.saturating_sub(self.spool.len()));
        if let Err(e) = removed {
            tracing::error!(error = %e, "can't remove sent records, so they go again");
            self.reload();
            self.wait(None);
        }
    }

    /// Writes one entry or record to the set-aside folder, synced. False when it
    /// can't, which is the disk's fault.
    async fn keep(&mut self, bytes: Vec<u8>, reason: &'static str) -> bool {
        let path = self.config.path.clone();
        let kept = tokio::task::spawn_blocking(move || keep_copy(&path, &bytes)).await;
        let (kept, used_reserve) = kept.unwrap_or_else(|e| (Err(std::io::Error::other(e)), false));
        self.is_reserve_short |= used_reserve;
        match kept {
            Ok(kept) => {
                tracing::warn!(reason, path = %kept.path.display(), "kept records aside");
                self.count_kept(1, reason);
                true
            }
            Err(e) => {
                tracing::error!(error = %e, reason, "can't keep records aside");
                self.note_disk(Some(&SpoolError::Io(e)));
                false
            }
        }
    }

    /// Moves a damaged front entry out of the way. One the host only failed to
    /// read is tried again.
    async fn set_front_aside(&mut self) {
        let before = self.spool.len();
        match self.spool.set_front_aside().await {
            Ok(None) => self.wait(None),
            Ok(Some(_)) => {
                self.unreadable_since = None;
                self.gathering.restart();
                let gone = before.saturating_sub(self.spool.len());
                self.count_gone(gone);
                self.count_kept(gone.max(1), "damaged");
            }
            Err(e) => {
                tracing::error!(error = %e, "can't set a damaged entry aside");
                if matches!(&e, SpoolError::Io(e) if is_full(e)) {
                    let path = self.config.path.clone();
                    let gave = tokio::task::spawn_blocking(move || reserve::give(&path, 0)).await;
                    self.is_reserve_short |= !matches!(gave, Ok(Ok(false)));
                }
                self.note_read(false);
                self.note_link(false);
                self.wait(None);
            }
        }
    }

    /// `records` were kept aside, or entries.
    fn count_kept(&self, records: usize, reason: &'static str) {
        self.progress.lock().set_aside += records as u64;
        count_kept(records, reason);
    }

    /// `entries` left the front of the queue.
    fn count_gone(&mut self, entries: usize) {
        self.written.drain(..entries.min(self.written.len()));
        if let Some(synced) = &mut self.unsynced_from {
            *synced = synced.saturating_sub(entries);
        }
    }

    /// Waits before the next try: `asked`, or longer after each failure.
    fn wait(&mut self, asked: Option<Duration>) {
        let least = Duration::from_millis(self.config.retry_ms);
        let most = Duration::from_millis(self.config.max_retry_ms).max(least);
        self.failures = self.failures.saturating_add(1);
        let wait = Backoff::new(least, most).next_delay(self.failures, asked);
        self.retry_at = Some(Instant::now() + wait.max(least));
    }

    fn note_link(&mut self, is_up: bool) {
        if self.is_link_up == is_up {
            return;
        }
        self.is_link_up = is_up;
        report_link(is_up);
        let queued = self.spool.len();
        if is_up {
            tracing::info!(queued, "store and forward sends again");
        } else {
            tracing::warn!(queued, "store and forward can't send, records stay on disk");
        }
    }
}

async fn send<S: Sender>(sender: &S, records: &[Record], deadline: Instant) -> Sent {
    match sender.send_batch_by(records, deadline).await {
        SendResult::Ok => Sent::Stored,
        SendResult::Backpressured => Sent::Held(None),
        SendResult::RetryAfter(wait) => Sent::Held(Some(wait)),
        SendResult::Fatal(e) => {
            tracing::error!(error = %e, "the store and forward sender can't go on");
            Sent::Held(None)
        }
        SendResult::Reject(e) => Sent::Refused(Some(e)),
        SendResult::FilteredDlq => Sent::Refused(None),
    }
}

/// Whether a read failed in a way that can pass, such as a volume that is away
/// for a moment. A segment that is gone, or bytes that make no sense, stay so.
fn may_pass(error: &SpoolError) -> bool {
    matches!(error, SpoolError::Io(e)
        if e.raw_os_error().is_some() && e.kind() != std::io::ErrorKind::NotFound)
}

/// Copies `bytes` to a set-aside folder in `path`, with space from the reserve
/// when the disk has none. Says too whether it took any, which a second copy
/// that fails has done as well.
fn keep_copy(path: &Path, bytes: &[u8]) -> (std::io::Result<SetAside>, bool) {
    let copy = || Kept::write(path, "records.entry", bytes).map(|k| k.set_aside(0, 0, false));
    match copy() {
        Err(e) if is_full(&e) => match reserve::give(path, bytes.len() as u64) {
            Ok(true) => (copy(), true),
            Ok(false) => (Err(e), false),
            // It may have shrunk before it failed.
            Err(e) => (Err(e), true),
        },
        kept => (kept, false),
    }
}

/// Write, sync and remove a file as large as a block. Room for less would have
/// the relay ready until the next block failed.
fn probe_disk(probe: &Path, bytes: u64) -> std::io::Result<()> {
    let written = std::fs::File::create(probe).and_then(|mut file| {
        reserve::write_noise(&mut file, bytes)?;
        file.sync_all()
    });
    let removed = std::fs::remove_file(probe);
    written.and(removed)
}

/// What [`encode`] makes of `record`.
fn encoded_len(record: &Record) -> usize {
    // The length, version, format, and what says a key or timestamp follows.
    const FIXED: usize = 4 + 1 + 1 + 2;
    let key = record.key.as_ref().map_or(0, |key| 4 + key.len());
    let headers = record.headers.iter().map(|(k, v)| 8 + k.len() + v.len());
    let timestamp = record.metadata.timestamp_ms.map_or(0, |_| 8);
    FIXED + 4 + record.payload.len() + key + 4 + headers.sum::<usize>() + timestamp
}

/// `records` as one entry: each one's length, then its frame.
fn encode(records: &[Record]) -> Vec<u8> {
    let mut entry = Vec::with_capacity(records.iter().map(encoded_len).sum());
    for record in records {
        let frame = record.encode();
        // A frame past 4 GiB is over every block limit, which `store` checks.
        let len = u32::try_from(frame.len()).unwrap_or(u32::MAX);
        entry.extend_from_slice(&len.to_le_bytes());
        entry.extend_from_slice(&frame);
    }
    entry
}

/// Adds the records in `entry` to `records`.
fn decode(mut entry: &[u8], records: &mut Vec<Record>) -> Result<(), String> {
    while !entry.is_empty() {
        let (len, rest) = entry
            .split_first_chunk()
            .ok_or("the entry ends inside a length")?;
        let len = usize::try_from(u32::from_le_bytes(*len)).map_err(|e| e.to_string())?;
        let (frame, rest) = rest
            .split_at_checked(len)
            .ok_or("the entry ends inside a record")?;
        records.push(Record::decode(frame).map_err(|e| e.to_string())?);
        entry = rest;
    }
    Ok(())
}

fn report_link(is_up: bool) {
    #[cfg(feature = "metrics")]
    ::metrics::gauge!("store_forward_link_up").set(f64::from(u8::from(is_up)));
    #[cfg(not(feature = "metrics"))]
    let _ = is_up;
}

/// The age of the oldest block, 0 for none.
fn report_oldest(age: Option<Duration>) {
    #[cfg(feature = "metrics")]
    ::metrics::gauge!("store_forward_oldest_seconds").set(age.unwrap_or_default().as_secs_f64());
    #[cfg(not(feature = "metrics"))]
    let _ = age;
}

fn report_stored(now: SystemTime) {
    #[cfg(feature = "metrics")]
    {
        let since = now
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();
        ::metrics::gauge!("store_forward_last_stored_timestamp_seconds").set(since.as_secs_f64());
    }
    #[cfg(not(feature = "metrics"))]
    let _ = now;
}

fn count_kept(records: usize, reason: &'static str) {
    #[cfg(feature = "metrics")]
    ::metrics::counter!("store_forward_set_aside_total", "reason" => reason)
        .increment(records as u64);
    #[cfg(not(feature = "metrics"))]
    let _ = (records, reason);
}

#[cfg(test)]
mod tests;
