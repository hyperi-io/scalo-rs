// Project:   scalo
// File:      crates/scalo/src/sub/concurrency/sink.rs
// Purpose:   BackgroundSink -- generic fire-and-forget durable sink
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Generic fire-and-forget durable sink built on bounded `mpsc` +
//! background actor. Consumer hot path is sync-shaped and never blocks
//! the tokio runtime -- `try_push` only pushes to an mpsc queue.
//!
//! See the `concurrency` module documentation for the design
//! rationale and canonical usage of these three primitives.
//!
//! # The contract
//!
//! - [`BackgroundSink::try_push`] returns immediately.
//!   `Err(SinkError::Overflow)` if the queue is full (Drop mode).
//! - [`BackgroundSink::push_blocking`] is `async` and awaits queue
//!   space. Use when the caller can yield.
//! - [`BackgroundSink::flush`] is `async` and resolves only after every
//!   message accepted before this call is durably written by the drain.
//!   It returns `Err` if any batch written since the previous flush
//!   failed, whether that write was size-, tick- or barrier-triggered.
//! - [`BackgroundSink::write_confirmed`] is `async` and writes the caller's
//!   own messages as a batch of their own, then reports that batch's
//!   outcome to that caller alone, so concurrent callers never take each
//!   other's refusal.
//!
//! # Shape
//!
//! ```text
//! consumer (many) --try_push--> mpsc bounded --> actor task --> drain.write_batch
//! ```
//!
//! The actor batches messages by count (`batch_size`), by bytes
//! (`max_bytes`) or by interval (`flush_interval`), whichever fires
//! first, then hands the batch to the drain. Drain implementations supply
//! backend-specific async I/O.
//!
//! # Shutdown
//!
//! When the [`tokio_util::sync::CancellationToken`] is cancelled, the actor
//! writes out what the queue holds, calls `drain.close()` and exits. Await
//! the returned [`BackgroundSinkHandle::join`] to wait for that.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::{MissedTickBehavior, interval};
use tokio_util::sync::CancellationToken;
use tracing::warn;

use super::error::{DrainError, SinkError};

/// Configuration for a [`BackgroundSink`].
#[derive(Debug, Clone)]
pub struct BackgroundSinkConfig {
    /// Maximum queued messages before overflow policy kicks in.
    /// Default 10_000. 0 counts as 1.
    pub queue_capacity: usize,

    /// Coalesce up to this many messages into one drain call.
    /// Default 256.
    pub batch_size: usize,

    /// Cap on the bytes one drain call receives, sized by
    /// [`SinkDrain::byte_size`]. An item that would take the batch past
    /// the cap is written with the batch before it, so a batch exceeds
    /// the cap only by one item larger than the cap, which goes out
    /// alone. The items of one [`BackgroundSink::write_confirmed`] go out in
    /// one call whatever their size. `None` (the default) puts no byte bound on a batch.
    pub max_bytes: Option<usize>,

    /// Flush a partial batch after this duration even if it's not full.
    /// Default 100 ms. 0 counts as 1 ms.
    pub flush_interval: Duration,

    /// What `try_push` does when the queue is full.
    /// Default `Overflow::Drop`.
    pub overflow: Overflow,

    /// Optional Prometheus metric prefix. When `Some("dlq_file")`,
    /// the sink auto-registers and emits:
    ///   - `<prefix>_pushed_total`         (counter)
    ///   - `<prefix>_dropped_total`        (counter, `reason="overflow"`, only `Overflow::Drop`)
    ///   - `<prefix>_writes_total`         (counter, per batch)
    ///   - `<prefix>_write_errors_total`   (counter, per failed batch)
    ///   - `<prefix>_pending`              (gauge, current queue depth)
    ///
    /// When `None`, the sink tracks `dropped()` / `pending()` via
    /// internal atomics only -- callers can read them but nothing is
    /// published.
    pub metric_prefix: Option<&'static str>,
}

impl Default for BackgroundSinkConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 10_000,
            batch_size: 256,
            max_bytes: None,
            flush_interval: Duration::from_millis(100),
            overflow: Overflow::Drop,
            metric_prefix: None,
        }
    }
}

/// Overflow policy for [`BackgroundSink::try_push`].
///
/// `push_blocking` and `flush` always wait for queue space regardless
/// of this setting -- overflow only governs the sync `try_push` path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    /// `try_push` returns `Err(Overflow)` immediately and increments
    /// the dropped counter. Default for hot paths.
    Drop,
    /// `try_push` is rejected -- callers in this mode MUST use
    /// `push_blocking` or `flush`. Documents intent: "this sink may
    /// not be used from a sync context."
    Block,
}

/// Internal channel message. Tagged so flush() barriers and data
/// messages share the queue and are processed in FIFO order.
///
/// `Barrier` ack carries `Result<(), DrainError>` so flush() reports
/// every write and flush_durable failure since the previous barrier
/// instead of claiming that everything before the barrier was durable.
/// `Confirmed` carries one caller's messages and the ack for their own write.
enum SinkMsg<T> {
    Data(T),
    Barrier(oneshot::Sender<Result<(), DrainError>>),
    Confirmed(Vec<T>, oneshot::Sender<Result<(), DrainError>>),
}

/// A drain consumes batches of messages and writes them to the backend.
///
/// Implementations are captured by [`BackgroundSink::spawn`] and live
/// inside the actor task. They run only on the actor -- never on
/// consumer hot paths.
///
/// **CRITICAL:** drain methods may take time (disk fsync, network
/// roundtrip). Use true-async I/O (`tokio::fs`, async clients like
/// `rdkafka` / `reqwest`) or `tokio::task::spawn_blocking`
/// for unavoidable sync work. **NEVER** put `std::fs::*` /
/// `std::io::Write::*` / `std::thread::sleep` directly in `write_batch`
/// -- that pins the actor task's tokio worker, and `tests/sync_in_async.rs`
/// will fail the lint.
pub trait SinkDrain<T: Send>: Send + 'static {
    /// Flush a batch. Implementer chooses the async I/O strategy.
    /// Returned `Err` is logged + counted by the actor and reported by
    /// the next [`BackgroundSink::flush`]; the actor continues draining
    /// subsequent batches.
    ///
    /// Takes `&mut self` -- drains typically own mutable I/O state
    /// (file handles, connection pools, write buffers). The actor
    /// holds the only reference. This method is never called
    /// concurrently for a given drain instance.
    fn write_batch(&mut self, batch: Vec<T>)
    -> impl Future<Output = Result<(), DrainError>> + Send;

    /// Block until every entry written to this drain so far is durable
    /// (synced to disk for file backends, acked by the broker for
    /// network backends). Called by the actor when it processes a
    /// `BackgroundSink::flush()` barrier -- BEFORE acking the barrier
    /// -- so callers of `flush()` see real durability, not just "the
    /// bytes were handed to the kernel".
    ///
    /// Default: no-op (the trait stays additive -- non-durable drains
    /// pay nothing). Implementers with durability semantics
    /// (fsync, Kafka producer flush, etc.) override.
    fn flush_durable(&mut self) -> impl Future<Output = Result<(), DrainError>> + Send {
        std::future::ready(Ok(()))
    }

    /// Whether every message written so far has a known fate once
    /// `flush_durable` returns. A [`BackgroundSink::write_confirmed`] caller
    /// is told its write failed when this is `false`, since what it wrote may
    /// be among the unknown.
    ///
    /// Default: `true`. A drain whose durable flush can end with writes still
    /// unreported (a producer purged but not yet heard from) overrides it.
    fn settled(&self) -> bool {
        true
    }

    /// Set to `true` before a [`BackgroundSink::write_confirmed`] caller's own
    /// write and durable flush, and back to `false` after them. That caller
    /// hears what became of its messages and keeps any lost, so a drain that
    /// counts losses leaves those out. Default: no-op.
    fn set_confirming(&mut self, _confirming: bool) {}

    /// Bytes `item` counts for against [`BackgroundSinkConfig::max_bytes`].
    ///
    /// Default: 0, so `max_bytes` never splits a batch for a drain that
    /// does not override this.
    fn byte_size(&self, _item: &T) -> usize {
        0
    }

    /// One-shot close at actor shutdown. Default: no-op.
    /// Typical implementations flush remaining state, close file
    /// handles, return network connections to a pool.
    fn close(&mut self) -> impl Future<Output = Result<(), DrainError>> + Send {
        std::future::ready(Ok(()))
    }
}

/// Cloneable handle for pushing messages. Hot-path consumers clone
/// freely and push from many tasks concurrently.
#[derive(Debug)]
pub struct BackgroundSink<T: Send + 'static> {
    tx: mpsc::Sender<SinkMsg<T>>,
    dropped: Arc<AtomicU64>,
    pending: Arc<AtomicUsize>,
    overflow: Overflow,
    metric_prefix: Option<&'static str>,
}

// Written out because a derive would ask for `T: Clone`.
impl<T: Send + 'static> Clone for BackgroundSink<T> {
    fn clone(&self) -> Self {
        Self {
            tx: self.tx.clone(),
            dropped: Arc::clone(&self.dropped),
            pending: Arc::clone(&self.pending),
            overflow: self.overflow,
            metric_prefix: self.metric_prefix,
        }
    }
}

/// Messages counted as pending before their send, taken off again unless it
/// went through: a caller can drop the send while it waits for a place.
struct Counted<'a> {
    pending: &'a AtomicUsize,
    count: usize,
}

impl<'a> Counted<'a> {
    fn new(pending: &'a AtomicUsize, count: usize) -> Self {
        pending.fetch_add(count, Ordering::Relaxed);
        Self { pending, count }
    }

    /// The actor has them, and counts them off once they are written.
    fn sent(mut self) {
        self.count = 0;
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.pending.fetch_sub(self.count, Ordering::Relaxed);
    }
}

/// Single-owner handle for awaiting actor shutdown.
///
/// Held by the orchestrator that called [`BackgroundSink::spawn`]. The
/// actor task is detached. The handle exists to let the owner join it
/// after cancelling the shutdown token.
pub struct BackgroundSinkHandle {
    join: JoinHandle<()>,
}

impl BackgroundSinkHandle {
    /// Await the actor's clean exit. Use after signalling shutdown via
    /// the `CancellationToken` passed to `spawn`.
    ///
    /// Returns `Err(JoinError)` only if the actor panicked.
    pub async fn join(self) -> Result<(), tokio::task::JoinError> {
        self.join.await
    }
}

impl<T: Send + 'static> BackgroundSink<T> {
    /// Spawn the actor task. Returns a cloneable sink + single-owner
    /// join handle.
    pub fn spawn<D: SinkDrain<T>>(
        drain: D,
        config: BackgroundSinkConfig,
        shutdown: CancellationToken,
    ) -> (Self, BackgroundSinkHandle) {
        let (tx, rx) = mpsc::channel(config.queue_capacity.max(1));
        let dropped = Arc::new(AtomicU64::new(0));
        let pending = Arc::new(AtomicUsize::new(0));
        let metric_prefix = config.metric_prefix;
        let overflow = config.overflow;

        if let Some(prefix) = metric_prefix {
            metrics::describe_counter!(
                format!("{prefix}_pushed_total"),
                "Messages successfully enqueued by the background sink"
            );
            metrics::describe_counter!(
                format!("{prefix}_dropped_total"),
                "Messages dropped, by reason; this sink adds reason=overflow"
            );
            metrics::describe_counter!(
                format!("{prefix}_writes_total"),
                "Batch writes attempted by the drain"
            );
            metrics::describe_counter!(
                format!("{prefix}_write_errors_total"),
                "Batch writes that returned an error"
            );
            metrics::describe_gauge!(
                format!("{prefix}_pending"),
                "Current background sink queue depth"
            );
        }

        let actor_pending = Arc::clone(&pending);
        let join = tokio::spawn(actor_loop(
            rx,
            drain,
            config,
            shutdown,
            actor_pending,
            metric_prefix,
        ));

        (
            Self {
                tx,
                dropped,
                pending,
                overflow,
                metric_prefix,
            },
            BackgroundSinkHandle { join },
        )
    }

    /// Sync-shaped fire-and-forget push. Never
    /// awaits, never blocks the runtime, never holds a lock.
    ///
    /// - `Overflow::Drop` (default): returns `Err(Overflow)` immediately
    ///   when the queue is full and increments the dropped counter.
    /// - `Overflow::Block`: returns `Err(Overflow)` unconditionally --
    ///   callers in Block mode must use `push_blocking`. This makes the
    ///   policy decision explicit at the call site.
    pub fn try_push(&self, msg: T) -> Result<(), SinkError> {
        match self.overflow {
            Overflow::Drop => {
                // Increment BEFORE sending. The actor's
                // `write_batch_with_metrics` subtracts from `pending`
                // when it processes a message. If we incremented AFTER
                // send, a fast actor could receive + process + subtract
                // before our add landed -- underflowing `pending` to a
                // huge wrap-around value.
                self.pending.fetch_add(1, Ordering::Relaxed);
                match self.tx.try_send(SinkMsg::Data(msg)) {
                    Ok(()) => {
                        if let Some(p) = self.metric_prefix {
                            metrics::counter!(format!("{p}_pushed_total")).increment(1);
                        }
                        Ok(())
                    }
                    Err(mpsc::error::TrySendError::Full(_)) => {
                        // Send refused -- give the slot back.
                        self.pending.fetch_sub(1, Ordering::Relaxed);
                        self.dropped.fetch_add(1, Ordering::Relaxed);
                        if let Some(p) = self.metric_prefix {
                            metrics::counter!(format!("{p}_dropped_total"), "reason" => "overflow")
                                .increment(1);
                        }
                        Err(SinkError::Overflow)
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        self.pending.fetch_sub(1, Ordering::Relaxed);
                        Err(SinkError::Closed)
                    }
                }
            }
            Overflow::Block => Err(SinkError::Overflow),
        }
    }

    /// Async push that awaits queue space. Returns when queued (NOT
    /// yet durably written -- use [`Self::flush`] for that).
    pub async fn push_blocking(&self, msg: T) -> Result<(), SinkError> {
        // Increment before send, same race avoidance as `try_push`. The
        // .await yield point makes the race window wider than the sync
        // case. The same fix applies.
        let counted = Counted::new(&self.pending, 1);
        let sent = self.tx.send(SinkMsg::Data(msg)).await;
        sent.map_err(|_| SinkError::Closed)?;
        counted.sent();
        if let Some(p) = self.metric_prefix {
            metrics::counter!(format!("{p}_pushed_total")).increment(1);
        }
        Ok(())
    }

    /// Await durability of every message accepted before this call.
    /// Returns when the actor has processed past a barrier inserted at
    /// the back of the queue.
    ///
    /// In `Overflow::Drop` mode, "every message accepted" excludes
    /// messages that were dropped via overflow -- those were never in
    /// the queue. If you need lossless flush semantics, use
    /// `Overflow::Block` + `push_blocking`.
    ///
    /// A failure is reported once: the first barrier the actor processes
    /// after it returns the error, and the next barrier starts clean. With
    /// concurrent callers, the other barriers return `Ok`. If the caller
    /// dropped its `flush()` future (a timeout, say) before the actor acked
    /// the barrier, the failure carries to the next barrier instead.
    ///
    /// # Errors
    ///
    /// `Drain` with the first failure since the previous barrier: a
    /// size- or tick-triggered batch write, the barrier's own batch
    /// write, or the drain's `flush_durable`. `Closed` if the actor
    /// exited before processing the barrier.
    pub async fn flush(&self) -> Result<(), SinkError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.tx
            .send(SinkMsg::Barrier(ack_tx))
            .await
            .map_err(|_| SinkError::Closed)?;
        // Two layers of failure: the actor dropped before processing
        // (Closed), or the drain returned an error (Drain).
        ack_rx
            .await
            .map_err(|_| SinkError::Closed)?
            .map_err(SinkError::Drain)
    }

    /// Write `items` as a batch of their own, run the drain's durable flush,
    /// and report the outcome of that write to this caller alone.
    ///
    /// Messages queued before this call are written and durably flushed
    /// first, and a failure of theirs stays for the next
    /// [`flush`](Self::flush), so a concurrent caller's refusal never reaches
    /// this one and this one's never reaches theirs.
    ///
    /// # Errors
    ///
    /// `Drain` when the drain refused `items`, the durable flush after them
    /// failed, or the drain could not say what became of them
    /// ([`SinkDrain::settled`]). `Closed` if the actor exited first.
    pub async fn write_confirmed(&self, items: Vec<T>) -> Result<(), SinkError> {
        let count = items.len();
        let (ack_tx, ack_rx) = oneshot::channel();
        // Counted before the send, for the reason `try_push` gives.
        let counted = Counted::new(&self.pending, count);
        let sent = self.tx.send(SinkMsg::Confirmed(items, ack_tx)).await;
        sent.map_err(|_| SinkError::Closed)?;
        counted.sent();
        if let Some(p) = self.metric_prefix {
            metrics::counter!(format!("{p}_pushed_total")).increment(count as u64);
        }
        ack_rx
            .await
            .map_err(|_| SinkError::Closed)?
            .map_err(SinkError::Drain)
    }

    /// Total messages dropped due to overflow since spawn.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    /// Current queue depth (approximate -- actor may be mid-recv).
    #[must_use]
    pub fn pending(&self) -> usize {
        self.pending.load(Ordering::Relaxed)
    }
}

/// The items queued for the next write, with the bytes they count for.
struct Batch<T> {
    items: Vec<T>,
    bytes: usize,
}

impl<T> Batch<T> {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            items: Vec::with_capacity(capacity),
            bytes: 0,
        }
    }

    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    /// Whether `size` more bytes would take the batch past `max_bytes`.
    fn would_exceed(&self, size: usize, max_bytes: Option<usize>) -> bool {
        max_bytes.is_some_and(|max| self.bytes.saturating_add(size) > max)
    }

    fn push(&mut self, item: T, size: usize) {
        self.items.push(item);
        self.bytes = self.bytes.saturating_add(size);
    }

    /// Whether the batch has reached `batch_size` items or `max_bytes`.
    fn is_full(&self, config: &BackgroundSinkConfig) -> bool {
        self.items.len() >= config.batch_size
            || config.max_bytes.is_some_and(|max| self.bytes >= max)
    }

    /// Hand the queued items out for a write and start an empty batch.
    fn take(&mut self) -> Vec<T> {
        self.bytes = 0;
        std::mem::take(&mut self.items)
    }
}

/// Queue `item` on `batch`. A batch that `item` would push past `max_bytes`
/// is written first, so a batch exceeds the bound only by a single item
/// larger than the bound, which goes out alone.
async fn admit<T, D: SinkDrain<T>>(
    drain: &mut D,
    batch: &mut Batch<T>,
    item: T,
    config: &BackgroundSinkConfig,
    unreported: &mut Option<DrainError>,
    pending: &AtomicUsize,
    metric_prefix: Option<&'static str>,
) where
    T: Send,
{
    let size = drain.byte_size(&item);
    if !batch.is_empty() && batch.would_exceed(size, config.max_bytes) {
        let result = write_batch_with_metrics(drain, batch.take(), pending, metric_prefix).await;
        hold_first_failure(unreported, result);
    }
    batch.push(item, size);
    if batch.is_full(config) {
        let result = write_batch_with_metrics(drain, batch.take(), pending, metric_prefix).await;
        hold_first_failure(unreported, result);
    }
}

async fn actor_loop<T, D>(
    mut rx: mpsc::Receiver<SinkMsg<T>>,
    mut drain: D,
    config: BackgroundSinkConfig,
    shutdown: CancellationToken,
    pending: Arc<AtomicUsize>,
    metric_prefix: Option<&'static str>,
) where
    T: Send + 'static,
    D: SinkDrain<T>,
{
    let mut batch = Batch::with_capacity(config.batch_size);
    // First write failure since the last barrier. The next barrier reports it.
    let mut unreported: Option<DrainError> = None;
    let mut tick = interval(config.flush_interval.max(Duration::from_millis(1)));
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // Consume the immediate first tick. Otherwise interval fires at t=0.
    tick.tick().await;

    loop {
        tokio::select! {
            biased;

            () = shutdown.cancelled() => {
                // Refuse new sends BEFORE we drain. Producers that race
                // shutdown will see `Closed` instead of having their
                // message sit in a channel we observed as empty.
                rx.close();

                if !batch.is_empty() {
                    let result = write_batch_with_metrics(
                        &mut drain, batch.take(),
                        &pending, metric_prefix,
                    ).await;
                    hold_first_failure(&mut unreported, result);
                }
                // Waits for a send that has its slot and not yet its message in.
                while let Some(msg) = rx.recv().await {
                    match msg {
                        SinkMsg::Data(t) => {
                            admit(
                                &mut drain, &mut batch, t, &config, &mut unreported,
                                &pending, metric_prefix,
                            ).await;
                        }
                        SinkMsg::Barrier(ack) => {
                            let result = barrier_drain(
                                &mut drain, batch.take(),
                                unreported.take(), &pending, metric_prefix,
                            ).await;
                            ack_barrier(ack, result, &mut unreported);
                        }
                        SinkMsg::Confirmed(items, ack) => {
                            let result = confirmed_write(
                                &mut drain, batch.take(), items,
                                &mut unreported, &pending, metric_prefix,
                            ).await;
                            // A caller gone before its answer took nobody else's refusal with it.
                            let _ = ack.send(result);
                        }
                    }
                }
                // No barrier can follow this write. Its failure is logged and counted.
                if !batch.is_empty() {
                    let _ = write_batch_with_metrics(
                        &mut drain, batch.take(),
                        &pending, metric_prefix,
                    ).await;
                }
                if let Err(e) = drain.close().await {
                    warn!(error = %e, "sink drain close failed");
                }
                return;
            }

            msg = rx.recv() => match msg {
                Some(SinkMsg::Data(t)) => {
                    admit(
                        &mut drain, &mut batch, t, &config, &mut unreported,
                        &pending, metric_prefix,
                    ).await;
                }
                Some(SinkMsg::Barrier(ack)) => {
                    let result = barrier_drain(
                        &mut drain, batch.take(),
                        unreported.take(), &pending, metric_prefix,
                    ).await;
                    ack_barrier(ack, result, &mut unreported);
                }
                Some(SinkMsg::Confirmed(items, ack)) => {
                    let result = confirmed_write(
                        &mut drain, batch.take(), items,
                        &mut unreported, &pending, metric_prefix,
                    ).await;
                    // A caller gone before its answer took nobody else's refusal with it.
                    let _ = ack.send(result);
                }
                None => {
                    // No barrier can follow this write. Its failure is logged and counted.
                    if !batch.is_empty() {
                        let _ = write_batch_with_metrics(
                            &mut drain, batch.take(),
                            &pending, metric_prefix,
                        ).await;
                    }
                    if let Err(e) = drain.close().await {
                        warn!(error = %e, "sink drain close failed");
                    }
                    return;
                }
            },

            _ = tick.tick() => {
                if !batch.is_empty() {
                    let result = write_batch_with_metrics(
                        &mut drain, batch.take(),
                        &pending, metric_prefix,
                    ).await;
                    hold_first_failure(&mut unreported, result);
                }
            }
        }
    }
}

/// Keep the first failure. Later ones are already logged and counted by the write.
fn hold_first_failure(held: &mut Option<DrainError>, result: Result<(), DrainError>) {
    if let Err(e) = result
        && held.is_none()
    {
        *held = Some(e);
    }
}

/// Ack a barrier. A failure its caller stopped waiting for stays held for the next barrier.
fn ack_barrier(
    ack: oneshot::Sender<Result<(), DrainError>>,
    result: Result<(), DrainError>,
    held: &mut Option<DrainError>,
) {
    if let Err(unreceived) = ack.send(result) {
        hold_first_failure(held, unreceived);
    }
}

/// Write the barrier's batch and run `flush_durable`, then ack the first
/// failure since the previous barrier: `prior`, the write, or the flush.
async fn barrier_drain<T, D: SinkDrain<T>>(
    drain: &mut D,
    batch: Vec<T>,
    prior: Option<DrainError>,
    pending: &AtomicUsize,
    metric_prefix: Option<&'static str>,
) -> Result<(), DrainError>
where
    T: Send,
{
    let write_result = if batch.is_empty() {
        Ok(())
    } else {
        write_batch_with_metrics(drain, batch, pending, metric_prefix).await
    };
    let durable_result = drain.flush_durable().await;
    match prior {
        Some(e) => Err(e),
        None => write_result.and(durable_result),
    }
}

/// Write the batch already queued and settle it with `flush_durable`, then
/// write `own` and flush again, and return the outcome of `own` alone.
///
/// The first flush settles every earlier write, so the second finds only what
/// `own` lost. Earlier failures are held for the next barrier, since they
/// belong to whoever wrote them.
async fn confirmed_write<T, D: SinkDrain<T>>(
    drain: &mut D,
    queued: Vec<T>,
    own: Vec<T>,
    held: &mut Option<DrainError>,
    pending: &AtomicUsize,
    metric_prefix: Option<&'static str>,
) -> Result<(), DrainError>
where
    T: Send,
{
    if !queued.is_empty() {
        let result = write_batch_with_metrics(drain, queued, pending, metric_prefix).await;
        hold_first_failure(held, result);
    }
    let earlier = drain.flush_durable().await;
    hold_first_failure(held, earlier);
    drain.set_confirming(true);
    let written = if own.is_empty() {
        Ok(())
    } else {
        write_batch_with_metrics(drain, own, pending, metric_prefix).await
    };
    let durable = drain.flush_durable().await;
    drain.set_confirming(false);
    let settled = if drain.settled() {
        Ok(())
    } else {
        Err(DrainError::Backend(
            "the drain has not heard what became of every write yet".into(),
        ))
    };
    written.and(durable).and(settled)
}

async fn write_batch_with_metrics<T, D: SinkDrain<T>>(
    drain: &mut D,
    batch: Vec<T>,
    pending: &AtomicUsize,
    metric_prefix: Option<&'static str>,
) -> Result<(), DrainError>
where
    T: Send,
{
    let count = batch.len();
    pending.fetch_sub(count, Ordering::Relaxed);
    if let Some(p) = metric_prefix {
        metrics::counter!(format!("{p}_writes_total")).increment(1);
        metrics::gauge!(format!("{p}_pending")).set(pending.load(Ordering::Relaxed) as f64);
    }
    match drain.write_batch(batch).await {
        Ok(()) => Ok(()),
        Err(e) => {
            warn!(error = %e, count, "sink drain write_batch failed");
            if let Some(p) = metric_prefix {
                metrics::counter!(format!("{p}_write_errors_total")).increment(1);
            }
            Err(e)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Instant;

    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    /// Counts written messages. Used as the trivial drain in fast tests.
    struct CountingDrain {
        count: Arc<AtomicU64>,
    }

    impl SinkDrain<u32> for CountingDrain {
        async fn write_batch(&mut self, batch: Vec<u32>) -> Result<(), DrainError> {
            self.count.fetch_add(batch.len() as u64, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Drain that blocks each call on a Notify. Used to simulate slow
    /// backends and verify the consumer hot path is unaffected.
    struct ThrottledDrain {
        release: Arc<Notify>,
        count: Arc<AtomicU64>,
    }

    impl SinkDrain<u32> for ThrottledDrain {
        async fn write_batch(&mut self, batch: Vec<u32>) -> Result<(), DrainError> {
            self.release.notified().await;
            self.count.fetch_add(batch.len() as u64, Ordering::SeqCst);
            Ok(())
        }
    }

    fn fast_config() -> BackgroundSinkConfig {
        BackgroundSinkConfig {
            queue_capacity: 1024,
            batch_size: 16,
            max_bytes: None,
            flush_interval: Duration::from_millis(20),
            overflow: Overflow::Drop,
            metric_prefix: None,
        }
    }

    /// A send dropped while it waits for a place no longer counts as pending.
    #[tokio::test]
    async fn a_cancelled_send_is_not_pending() {
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: Arc::default(),
            },
            BackgroundSinkConfig {
                queue_capacity: 1,
                ..fast_config()
            },
            CancellationToken::new(),
        );
        sink.try_push(0).expect("the one place");
        // `biased` polls each send once, and the actor hasn't run yet.
        tokio::select! {
            biased;
            _ = sink.push_blocking(1) => panic!("the queue is full"),
            _ = sink.write_confirmed(vec![2, 3]) => panic!("the queue is full"),
            () = std::future::ready(()) => {}
        }
        sink.flush().await.expect("flush");
        assert_eq!(sink.pending(), 0);
    }

    #[tokio::test]
    async fn try_push_succeeds_when_queue_has_space() {
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            fast_config(),
            shutdown.clone(),
        );

        for i in 0..10 {
            sink.try_push(i).expect("queue has space");
        }
        sink.flush().await.expect("flush ok");
        assert_eq!(count.load(Ordering::SeqCst), 10);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn try_push_returns_overflow_when_full() {
        let count = Arc::new(AtomicU64::new(0));
        let release = Arc::new(Notify::new());
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            queue_capacity: 4,
            batch_size: 16,
            max_bytes: None,
            flush_interval: Duration::from_mins(1),
            overflow: Overflow::Drop,
            metric_prefix: None,
        };
        let (sink, _handle) = BackgroundSink::spawn(
            ThrottledDrain {
                release: release.clone(),
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );

        // Fill the queue without releasing the actor's first write.
        let mut accepted: u64 = 0;
        let mut overflowed: u64 = 0;
        for i in 0..20 {
            match sink.try_push(i) {
                Ok(()) => accepted += 1,
                Err(SinkError::Overflow) => overflowed += 1,
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        assert!(overflowed > 0, "expected at least one overflow");
        assert_eq!(sink.dropped(), overflowed);
        // Queue cap is 4 -- once filled, every push past that overflows.
        assert!(accepted >= 4, "should accept at least queue_capacity");
        let _ = (accepted, count); // silence unused
        shutdown.cancel();
        release.notify_waiters();
    }

    #[tokio::test]
    async fn try_push_in_block_mode_always_errors() {
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            overflow: Overflow::Block,
            ..fast_config()
        };
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );
        // try_push in Block mode is rejected regardless of queue state.
        match sink.try_push(1) {
            Err(SinkError::Overflow) => {}
            other => panic!("expected Overflow, got {other:?}"),
        }
        // push_blocking still works.
        sink.push_blocking(1)
            .await
            .expect("push_blocking ok in Block mode");
        sink.flush().await.expect("flush ok");
        assert_eq!(count.load(Ordering::SeqCst), 1);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn flush_waits_for_pre_flush_messages() {
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            fast_config(),
            shutdown.clone(),
        );

        for i in 0..100 {
            sink.try_push(i).expect("queue has space");
        }
        sink.flush().await.expect("flush ok");
        // Every pushed message must be drained before flush returns.
        assert_eq!(count.load(Ordering::SeqCst), 100);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn shutdown_drains_remaining_queue() {
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let (sink, handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            fast_config(),
            shutdown.clone(),
        );
        for i in 0..50 {
            sink.try_push(i).expect("queue has space");
        }
        shutdown.cancel();
        handle.join().await.expect("clean exit");
        assert_eq!(count.load(Ordering::SeqCst), 50);
    }

    #[tokio::test]
    async fn dropped_counter_reflects_overflow_count() {
        let count = Arc::new(AtomicU64::new(0));
        let release = Arc::new(Notify::new());
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            queue_capacity: 2,
            batch_size: 16,
            max_bytes: None,
            flush_interval: Duration::from_mins(1),
            overflow: Overflow::Drop,
            metric_prefix: None,
        };
        let (sink, _handle) = BackgroundSink::spawn(
            ThrottledDrain {
                release: release.clone(),
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );
        for i in 0..100 {
            let _ = sink.try_push(i);
        }
        // Most pushes overflowed since drain is throttled and queue cap is 2.
        assert!(sink.dropped() >= 90, "dropped={}", sink.dropped());
        shutdown.cancel();
        release.notify_waiters();
    }

    // ---------------------------------------------------------------
    // NON-BLOCKING-UNDER-LOAD TESTS
    //
    // A push stays cheap while a slow drain holds the actor up.
    // ---------------------------------------------------------------

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn try_push_stays_fast_under_load() {
        let count = Arc::new(AtomicU64::new(0));
        let release = Arc::new(Notify::new());
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            queue_capacity: 100_000,
            batch_size: 256,
            max_bytes: None,
            flush_interval: Duration::from_mins(1),
            overflow: Overflow::Drop,
            metric_prefix: None,
        };
        let (sink, _handle) = BackgroundSink::spawn(
            ThrottledDrain {
                release: release.clone(),
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );

        // Push 10_000 messages back-to-back. Drain is gated -- actor is
        // blocked on `notified()`. The hot path MUST stay fast anyway.
        let start = Instant::now();
        for i in 0..10_000_u32 {
            sink.try_push(i).expect("queue has space");
        }
        let elapsed = start.elapsed();
        // 50us a push is loose enough for a busy runner. The bench measures the
        // real cost.
        let avg_us = elapsed.as_micros() as f64 / 10_000.0;
        assert!(
            avg_us < 50.0,
            "try_push p_avg = {avg_us}us (expected <50us under load with throttled drain)",
        );
        shutdown.cancel();
        release.notify_waiters();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn many_concurrent_producers_dont_block_each_other() {
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            queue_capacity: 100_000,
            batch_size: 1024,
            max_bytes: None,
            flush_interval: Duration::from_millis(5),
            overflow: Overflow::Drop,
            metric_prefix: None,
        };
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );

        // 8 concurrent producers, each pushing 1000 messages.
        let mut handles = Vec::new();
        for _ in 0..8 {
            let s = sink.clone();
            handles.push(tokio::spawn(async move {
                for i in 0..1_000_u32 {
                    s.try_push(i).expect("queue has space");
                }
            }));
        }
        for h in handles {
            h.await.expect("producer exit");
        }
        sink.flush().await.expect("flush ok");
        assert_eq!(count.load(Ordering::SeqCst), 8_000);
        shutdown.cancel();
    }

    #[tokio::test(start_paused = true)]
    async fn flush_completes_quickly_when_queue_is_already_empty() {
        const TICK: Duration = Duration::from_mins(1);
        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(
            CountingDrain {
                count: count.clone(),
            },
            BackgroundSinkConfig {
                flush_interval: TICK,
                ..fast_config()
            },
            shutdown.clone(),
        );
        // Paused time jumps straight to the next timer, so a flush that waited for the tick reads a whole TICK.
        let start = tokio::time::Instant::now();
        sink.flush().await.expect("flush ok");
        let elapsed = start.elapsed();
        assert!(
            elapsed < TICK,
            "empty flush waited {elapsed:?} for the tick"
        );
        shutdown.cancel();
    }

    /// Verify a slow drain doesn't propagate latency back to the
    /// consumer: try_push must remain fast while the actor is blocked
    /// inside write_batch.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn slow_drain_doesnt_block_consumer() {
        const DRAIN: Duration = Duration::from_millis(50);
        struct SlowDrain {
            count: Arc<AtomicU64>,
        }
        impl SinkDrain<u32> for SlowDrain {
            async fn write_batch(&mut self, batch: Vec<u32>) -> Result<(), DrainError> {
                tokio::time::sleep(DRAIN).await;
                self.count.fetch_add(batch.len() as u64, Ordering::SeqCst);
                Ok(())
            }
        }

        let count = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            queue_capacity: 10_000,
            batch_size: 16,
            max_bytes: None,
            flush_interval: Duration::from_millis(5),
            overflow: Overflow::Drop,
            metric_prefix: None,
        };
        let (sink, _handle) = BackgroundSink::spawn(
            SlowDrain {
                count: count.clone(),
            },
            cfg,
            shutdown.clone(),
        );

        // A drain that leaked back would cost a whole batch drain per push. Half of one
        // separates that from scheduler noise on a loaded runner.
        let mut max = Duration::ZERO;
        for i in 0..200_u32 {
            let t0 = Instant::now();
            sink.try_push(i).expect("queue has space");
            max = max.max(t0.elapsed());
        }
        assert!(
            max < DRAIN / 2,
            "max try_push latency was {max:?} against a {DRAIN:?} drain -- slow drain leaked back to consumer",
        );
        shutdown.cancel();
    }

    /// Regression: drain returning Err means flush() returns
    /// Err. The ack must carry the drain error, not silently `Ok(())`.
    #[tokio::test]
    async fn flush_surfaces_drain_write_failure() {
        struct FailingDrain;
        impl SinkDrain<u32> for FailingDrain {
            async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
                Err(DrainError::Io(std::io::Error::other("simulated")))
            }
        }
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(FailingDrain, fast_config(), shutdown.clone());
        sink.try_push(1).unwrap();
        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        shutdown.cancel();
    }

    /// Regression: drain accepts writes but flush_durable
    /// fails -- flush() must surface the durable failure.
    #[tokio::test]
    async fn flush_surfaces_flush_durable_failure() {
        struct WriteOkFlushFail;
        impl SinkDrain<u32> for WriteOkFlushFail {
            async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
                Ok(())
            }
            async fn flush_durable(&mut self) -> Result<(), DrainError> {
                Err(DrainError::Io(std::io::Error::other("durable-fail")))
            }
        }
        let shutdown = CancellationToken::new();
        let (sink, _handle) =
            BackgroundSink::spawn(WriteOkFlushFail, fast_config(), shutdown.clone());
        sink.try_push(1).unwrap();
        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        shutdown.cancel();
    }

    /// Refuses every batch and counts the attempts.
    struct RefusingDrain {
        attempts: Arc<AtomicU64>,
    }

    impl SinkDrain<u32> for RefusingDrain {
        async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Err(DrainError::Io(std::io::Error::other("refused")))
        }
    }

    async fn wait_for_attempts(attempts: &AtomicU64, want: u64) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while attempts.load(Ordering::SeqCst) < want {
            assert!(
                Instant::now() < deadline,
                "drain saw {} of {want} writes",
                attempts.load(Ordering::SeqCst)
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn flush_reports_a_refused_tick_write_once() {
        let attempts = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            batch_size: 1024,
            ..fast_config()
        };
        let (sink, _handle) = BackgroundSink::spawn(
            RefusingDrain {
                attempts: attempts.clone(),
            },
            cfg,
            shutdown.clone(),
        );
        sink.try_push(1).expect("queue has space");
        // batch_size is out of reach, so only the tick can have written it.
        wait_for_attempts(&attempts, 1).await;

        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        sink.flush()
            .await
            .expect("a loss is reported by one flush only");
        shutdown.cancel();
    }

    #[tokio::test]
    async fn flush_reports_a_refused_size_write_once() {
        let attempts = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            batch_size: 2,
            flush_interval: Duration::from_mins(1),
            ..fast_config()
        };
        let (sink, _handle) = BackgroundSink::spawn(
            RefusingDrain {
                attempts: attempts.clone(),
            },
            cfg,
            shutdown.clone(),
        );
        sink.try_push(1).expect("queue has space");
        sink.try_push(2).expect("queue has space");
        // The tick is a minute away, so only the size trigger can have written it.
        wait_for_attempts(&attempts, 1).await;

        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        sink.flush()
            .await
            .expect("a loss is reported by one flush only");
        shutdown.cancel();
    }

    /// Lets the first write through once `gate` fires, then refuses every later batch.
    struct FailAfterFirstDrain {
        gate: Arc<Notify>,
        attempts: Arc<AtomicU64>,
    }

    impl SinkDrain<u32> for FailAfterFirstDrain {
        async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
            if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                self.gate.notified().await;
                return Ok(());
            }
            Err(DrainError::Io(std::io::Error::other("refused")))
        }
    }

    #[tokio::test]
    async fn flush_reports_a_write_refused_during_shutdown_drain() {
        let gate = Arc::new(Notify::new());
        let attempts = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            batch_size: 1,
            flush_interval: Duration::from_mins(1),
            ..fast_config()
        };
        let (sink, handle) = BackgroundSink::spawn(
            FailAfterFirstDrain {
                gate: gate.clone(),
                attempts: attempts.clone(),
            },
            cfg,
            shutdown.clone(),
        );
        sink.try_push(1).expect("queue has space");
        // The actor is now parked inside the first write.
        wait_for_attempts(&attempts, 1).await;
        sink.try_push(2).expect("queue has space");
        let flusher = sink.clone();
        let barrier = tokio::spawn(async move { flusher.flush().await });
        let deadline = Instant::now() + Duration::from_secs(5);
        while sink.tx.max_capacity() - sink.tx.capacity() < 2 {
            assert!(Instant::now() < deadline, "barrier never queued");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        // Message 2 and the barrier are now handled by the shutdown drain.
        shutdown.cancel();
        gate.notify_one();

        let err = barrier.await.expect("flush task").unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        handle.join().await.expect("clean exit");
    }

    /// Refuses every batch. The first `flush_durable` waits for `gate`.
    struct RefusingSlowBarrierDrain {
        gate: Arc<Notify>,
        attempts: Arc<AtomicU64>,
        durable_calls: u64,
    }

    impl SinkDrain<u32> for RefusingSlowBarrierDrain {
        async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
            self.attempts.fetch_add(1, Ordering::SeqCst);
            Err(DrainError::Io(std::io::Error::other("refused")))
        }

        async fn flush_durable(&mut self) -> Result<(), DrainError> {
            self.durable_calls += 1;
            if self.durable_calls == 1 {
                self.gate.notified().await;
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn flush_after_an_abandoned_flush_still_reports_the_refused_write() {
        let gate = Arc::new(Notify::new());
        let attempts = Arc::new(AtomicU64::new(0));
        let shutdown = CancellationToken::new();
        let cfg = BackgroundSinkConfig {
            batch_size: 1024,
            ..fast_config()
        };
        let (sink, _handle) = BackgroundSink::spawn(
            RefusingSlowBarrierDrain {
                gate: gate.clone(),
                attempts: attempts.clone(),
                durable_calls: 0,
            },
            cfg,
            shutdown.clone(),
        );
        sink.try_push(1).expect("queue has space");
        // batch_size is out of reach, so only the tick can have written it.
        wait_for_attempts(&attempts, 1).await;

        // The caller gives up while the barrier is parked in flush_durable.
        let abandoned = tokio::time::timeout(Duration::from_millis(50), sink.flush()).await;
        assert!(abandoned.is_err(), "barrier finished early: {abandoned:?}");
        gate.notify_one();

        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        shutdown.cancel();
    }

    /// The message [`PoisonDrain`] refuses.
    const POISON: u32 = 13;

    /// Refuses every batch holding [`POISON`] and takes the rest.
    struct PoisonDrain;

    impl SinkDrain<u32> for PoisonDrain {
        async fn write_batch(&mut self, batch: Vec<u32>) -> Result<(), DrainError> {
            if batch.contains(&POISON) {
                return Err(DrainError::Io(std::io::Error::other("poison")));
            }
            Ok(())
        }
    }

    /// No size or tick write, so only a barrier or a confirmed write writes.
    fn quiet_config() -> BackgroundSinkConfig {
        BackgroundSinkConfig {
            batch_size: 1024,
            flush_interval: Duration::from_mins(1),
            ..fast_config()
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_confirmed_write_reports_only_its_own_refusal() {
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(PoisonDrain, quiet_config(), shutdown.clone());
        // Two tasks on four workers race to the queue, so either may land first.
        for round in 0..50 {
            let refused = tokio::spawn({
                let sink = sink.clone();
                async move { sink.write_confirmed(vec![POISON]).await }
            });
            let taken = tokio::spawn({
                let sink = sink.clone();
                async move { sink.write_confirmed(vec![1, 2]).await }
            });
            let (refused, taken) = (refused.await, taken.await);
            let refused = refused.expect("refused task");
            std::assert_matches!(
                refused,
                Err(SinkError::Drain(_)),
                "round {round}: the refused caller was told {refused:?}"
            );
            taken.expect("taken task").unwrap_or_else(|e| {
                panic!("round {round}: the other caller took a refusal that was not its own: {e}")
            });
        }
        sink.flush()
            .await
            .expect("a refusal a confirmed caller was told is not reported again");
        shutdown.cancel();
    }

    #[tokio::test]
    async fn a_refusal_queued_before_a_confirmed_write_stays_for_the_next_flush() {
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(PoisonDrain, quiet_config(), shutdown.clone());
        sink.try_push(POISON).expect("queue has space");

        sink.write_confirmed(vec![1])
            .await
            .expect("the confirmed caller's own write was taken");
        let err = sink.flush().await.unwrap_err();
        std::assert_matches!(err, SinkError::Drain(_), "got: {err:?}");
        sink.flush()
            .await
            .expect("a loss is reported by one flush only");
        shutdown.cancel();
    }

    /// Takes every write, and fails durable flush number `fail_on`.
    struct DurableFailsOn {
        fail_on: u64,
        durable_calls: u64,
    }

    impl SinkDrain<u32> for DurableFailsOn {
        async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
            Ok(())
        }

        async fn flush_durable(&mut self) -> Result<(), DrainError> {
            self.durable_calls += 1;
            if self.durable_calls == self.fail_on {
                return Err(DrainError::Io(std::io::Error::other("durable-fail")));
            }
            Ok(())
        }
    }

    /// `write_confirmed` flushes the earlier writes, then its own: a failure of
    /// the first goes to the next `flush`, of the second to the caller alone.
    #[tokio::test]
    async fn a_durable_failure_reaches_only_the_writer_it_covers() {
        for (fail_on, caller_hears, flush_hears) in [(1, false, true), (2, true, false)] {
            let shutdown = CancellationToken::new();
            let drain = DurableFailsOn {
                fail_on,
                durable_calls: 0,
            };
            let (sink, _handle) = BackgroundSink::spawn(drain, quiet_config(), shutdown.clone());
            let confirmed = sink.write_confirmed(vec![1]).await;
            assert_eq!(
                matches!(confirmed, Err(SinkError::Drain(_))),
                caller_hears,
                "flush {fail_on} fails, confirmed caller got {confirmed:?}"
            );
            let flushed = sink.flush().await;
            assert_eq!(
                matches!(flushed, Err(SinkError::Drain(_))),
                flush_hears,
                "flush {fail_on} fails, next flush got {flushed:?}"
            );
            sink.flush().await.expect("a loss is reported once");
            shutdown.cancel();
        }
    }

    /// Zeros in the config queue one message at a time and flush every 1 ms.
    #[tokio::test]
    async fn a_zero_queue_or_interval_still_writes() {
        let shutdown = CancellationToken::new();
        let drain = SizedDrain::default();
        let batches = Arc::clone(&drain.batches);
        let config = BackgroundSinkConfig {
            queue_capacity: 0,
            batch_size: 0,
            flush_interval: Duration::ZERO,
            ..fast_config()
        };
        let (sink, handle) = BackgroundSink::spawn(drain, config, shutdown.clone());
        sink.push_blocking(7).await.expect("queued");
        sink.flush().await.expect("written");
        assert_eq!(*batches.lock().unwrap(), vec![vec![7]]);
        shutdown.cancel();
        handle.join().await.expect("a clean exit");
    }

    /// Takes every write, but never learns what became of them.
    struct Unsettled;

    impl SinkDrain<u32> for Unsettled {
        async fn write_batch(&mut self, _batch: Vec<u32>) -> Result<(), DrainError> {
            Ok(())
        }

        fn settled(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn a_confirmed_write_the_drain_cannot_vouch_for_fails() {
        let shutdown = CancellationToken::new();
        let (sink, _handle) = BackgroundSink::spawn(Unsettled, quiet_config(), shutdown.clone());
        let confirmed = sink.write_confirmed(vec![1]).await;
        std::assert_matches!(confirmed, Err(SinkError::Drain(_)), "{confirmed:?}");
        assert_eq!(
            sink.pending(),
            0,
            "the written messages left the queue count"
        );
        shutdown.cancel();
    }

    /// Records every batch it is handed. An item's byte size is its value.
    #[derive(Clone, Default)]
    struct SizedDrain {
        batches: Arc<std::sync::Mutex<Vec<Vec<u32>>>>,
    }

    impl SinkDrain<u32> for SizedDrain {
        async fn write_batch(&mut self, batch: Vec<u32>) -> Result<(), DrainError> {
            self.batches.lock().unwrap().push(batch);
            Ok(())
        }

        fn byte_size(&self, item: &u32) -> usize {
            *item as usize
        }
    }

    /// A batch never exceeds `max_bytes` unless one item alone is larger, and
    /// that item goes out alone. Each case is (item sizes, expected batches).
    #[tokio::test]
    async fn a_batch_never_exceeds_max_bytes() {
        let cases: &[(&str, &[u32], &[&[u32]])] = &[
            ("exact fill", &[5, 5, 5, 5], &[&[5, 5], &[5, 5]]),
            ("fits before push", &[3, 3, 3, 3], &[&[3, 3, 3], &[3]]),
            (
                "oversized item goes alone",
                &[3, 20, 3],
                &[&[3], &[20], &[3]],
            ),
            (
                "mixed sizes",
                &[4, 7, 2, 9, 1, 1, 8],
                &[&[4], &[7, 2], &[9, 1], &[1, 8]],
            ),
        ];

        for (name, sizes, want) in cases {
            let batches: Arc<std::sync::Mutex<Vec<Vec<u32>>>> = Arc::default();
            let drain = SizedDrain {
                batches: Arc::clone(&batches),
            };
            let cfg = BackgroundSinkConfig {
                queue_capacity: 64,
                batch_size: 1024,
                max_bytes: Some(10),
                // Only the barrier writes, so the batch boundaries are the bound's alone.
                flush_interval: Duration::from_mins(1),
                overflow: Overflow::Drop,
                metric_prefix: None,
            };
            let shutdown = CancellationToken::new();
            let (sink, _handle) = BackgroundSink::spawn(drain, cfg, shutdown.clone());

            for &size in *sizes {
                sink.try_push(size).unwrap();
            }
            sink.flush().await.unwrap();

            let got = batches.lock().unwrap().clone();
            let want: Vec<Vec<u32>> = want.iter().map(|batch| batch.to_vec()).collect();
            assert_eq!(got, want, "case: {name}");
            shutdown.cancel();
        }
    }
}
