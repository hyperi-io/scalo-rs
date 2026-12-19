// Project:   scalo
// File:      src/dlq/orchestrator.rs
// Purpose:   Dlq orchestrator over BackgroundSink<DlqEntry>
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Dlq orchestrator.
//!
//! Wraps a [`BackgroundSink<DlqEntry>`] whose drain (`DlqDrain`)
//! dispatches batches across one or more [`super::DlqBackend`]
//! variants using the configured [`DlqMode`].
//!
//! ## Hot path
//!
//! `try_send` / `send` queue an entry onto the in-memory mpsc and
//! return. The drain task -- the only place that touches backends --
//! coalesces queued entries into batches and writes to backends. The
//! caller never blocks on disk, Kafka, or HTTP I/O.
//!
//! ## Modes
//!
//! - `Cascade` / `FileOnly` / `KafkaOnly` -- try backends in order;
//!   each entry goes to the first backend that takes it. In `Cascade`, an
//!   entry Kafka queued that the broker refused or never acked goes on to
//!   the backend after Kafka.
//! - `FanOut` -- send to all backends, succeed if any succeed.
//!
//! ## Shutdown
//!
//! On `CancellationToken::cancel()` the drain finishes its in-flight
//! batch, drains the queue, waits for the Kafka backend's acks as a
//! `flush` would, counts in [`Dlq::dropped`] what nothing confirmed, then
//! exits. Use [`Dlq::shutdown`] for graceful join. Dropping all `Dlq`
//! handles also triggers a clean exit (channel closes, drain drains,
//! then exits).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

#[cfg(feature = "transport")]
use crate::backoff::Backoff;
use crate::concurrency::{
    BackgroundSink, BackgroundSinkConfig, BackgroundSinkHandle, DrainError, Overflow, SinkDrain,
    SinkError,
};

use super::backend::DlqBackend;
use super::config::{DlqConfig, DlqMode};
use super::entry::DlqEntry;
use super::error::DlqError;
use super::file::FileDlqInner;

/// Unified DLQ. Caller queues entries from any task. The orchestrator
/// drains them off-runtime via the configured backends.
///
/// Clone is cheap (`mpsc::Sender` clone). The single-owner shutdown
/// handle stays inside `Arc<AsyncMutex<Option<...>>>` so `Dlq` itself
/// is `Clone`.
#[derive(Clone)]
pub struct Dlq {
    sink: Option<BackgroundSink<DlqEntry>>,
    join: Arc<AsyncMutex<Option<BackgroundSinkHandle>>>,
    enabled: bool,
    /// Enabled by config, but no backend started: a confirmed write fails, so
    /// a caller holding a source acknowledgement keeps it.
    unavailable: bool,
    mode: DlqMode,
    /// Child of the user-supplied shutdown token. The drain task runs
    /// on this child, so [`Dlq::shutdown`] can cancel only the DLQ
    /// without affecting the caller's broader shutdown plan. When the
    /// caller cancels their own token, the child fires too (normal
    /// child-token semantics), so the drain still exits on global
    /// shutdown.
    cancel: CancellationToken,
    /// Dead letters that had nowhere to go: sends into a disabled DLQ
    /// plus batches every backend refused. Shared with the drain and
    /// across clones so [`Dlq::dropped`] surfaces the full loss.
    lost: Arc<AtomicU64>,
    /// Debounce clock (epoch ms) for the dead-letter-drop ERROR log.
    lost_log_ms: Arc<AtomicU64>,
    /// The largest serialised entry any backend can hold, when every backend
    /// has a ceiling.
    #[cfg_attr(
        not(feature = "transport"),
        allow(dead_code, reason = "read by `refusal` only")
    )]
    ceiling: Option<usize>,
    /// Bytes an entry's payload and copied header keep, see [`DlqConfig::max_payload_bytes`].
    max_payload_bytes: Option<usize>,
}

/// Counts the bytes written to it, to size an entry without keeping its body.
#[cfg(feature = "transport")]
#[derive(Default)]
struct ByteCount(usize);

#[cfg(feature = "transport")]
impl std::io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Dead letters split by [`Dlq::screen`], each with the tag it came in with.
#[cfg(feature = "transport")]
#[derive(Debug)]
pub struct Screened<T> {
    /// Capped entries some backend can hold, ready for
    /// [`Dlq::write_confirmed`].
    pub writable: Vec<(DlqEntry, T)>,
    /// Entries no backend can ever hold, so no retry lands them.
    pub refused: Vec<Refused<T>>,
}

/// A capped dead letter no backend of the DLQ can hold, and why.
#[cfg(feature = "transport")]
#[derive(Debug)]
pub struct Refused<T> {
    /// The entry after [`Dlq::cap`].
    pub entry: DlqEntry,
    /// Why every backend refuses it.
    pub reason: crate::transport::DeadLetterReason,
    /// The caller's tag.
    pub tag: T,
}

/// How [`Dlq::place_confirmed`] ended.
#[cfg(feature = "transport")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum PlacementEnd {
    /// Every entry is in [`Placement::placed`] or [`Placement::dropped`].
    Settled,
    /// The hold deadline came first. The entries not in
    /// [`Placement::dropped`] are not placed.
    GaveUp,
    /// The abandon future resolved first. The entries not in
    /// [`Placement::dropped`] are not placed.
    Abandoned,
    /// The DLQ's drain has exited. The entries not in
    /// [`Placement::dropped`] are not placed.
    Closed,
}

/// Why a dead letter was dropped rather than placed.
#[cfg(feature = "transport")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DropReason {
    /// Over what every backend takes: judged by [`Dlq::refusal`] before the
    /// write, or refused by the broker for its size after it.
    TooLarge,
    /// The DLQ is disabled. It counted the entry in [`Dlq::dropped`].
    Disabled,
}

/// A dead letter [`Dlq::place_confirmed`] dropped, with its tag.
#[cfg(feature = "transport")]
#[derive(Debug)]
pub struct Dropped<T> {
    /// The entry after [`Dlq::cap`].
    pub entry: DlqEntry,
    /// Why it was dropped.
    pub reason: DropReason,
    /// The caller's tag.
    pub tag: T,
}

/// What [`Dlq::place_confirmed`] did with its entries, each with its tag.
#[cfg(feature = "transport")]
#[derive(Debug)]
#[non_exhaustive]
pub struct Placement<T> {
    /// Capped entries a backend holds. Empty unless `end` is
    /// [`PlacementEnd::Settled`].
    pub placed: Vec<(DlqEntry, T)>,
    /// Entries no retry lands, which the caller releases as dropped.
    pub dropped: Vec<Dropped<T>>,
    /// How the call ended.
    pub end: PlacementEnd,
}

/// Minimum interval between dead-letter-drop ERROR logs. The counters
/// still move for every dropped entry.
const DROP_LOG_INTERVAL_MS: u64 = 5_000;

/// Log at most once per interval. Local copy of the atomic pattern in
/// `logger::log_debounced`, which sits behind the `logger` feature the
/// `dlq` feature does not require.
fn drop_log_due(last_epoch_ms: &AtomicU64, min_interval_ms: u64) -> bool {
    let now = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
    )
    .unwrap_or(u64::MAX);
    let last = last_epoch_ms.load(Ordering::Relaxed);
    // A racer that read the same `last` fails the exchange, so one caller claims the window.
    now.saturating_sub(last) >= min_interval_ms
        && last_epoch_ms
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
}

impl std::fmt::Debug for Dlq {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Dlq")
            .field("enabled", &self.enabled)
            .field("mode", &self.mode)
            .field(
                "pending",
                &self.sink.as_ref().map_or_default(BackgroundSink::pending),
            )
            .field("dropped", &self.dropped())
            .finish_non_exhaustive()
    }
}

impl Dlq {
    /// Build a disabled DLQ. All `send` / `try_send` calls succeed as
    /// no-ops, but every entry that would have been routed is counted in
    /// [`Dlq::dropped`], emitted as `dlq_dropped_total{reason="disabled"}`,
    /// and shouted with a rate-limited ERROR -- a lost dead letter must
    /// never be silent.
    #[must_use]
    pub fn disabled() -> Self {
        Self {
            sink: None,
            join: Arc::new(AsyncMutex::new(None)),
            enabled: false,
            unavailable: false,
            mode: DlqMode::default(),
            cancel: CancellationToken::new(),
            lost: Arc::new(AtomicU64::new(0)),
            lost_log_ms: Arc::new(AtomicU64::new(0)),
            ceiling: None,
            max_payload_bytes: None,
        }
    }

    /// Spawn the DLQ with whatever backends the config enables.
    ///
    /// `kafka_config` is required if the config has `kafka.enabled =
    /// true` (or the mode demands Kafka). Pass `None` if the service
    /// has no Kafka transport.
    ///
    /// An enabled backend that does not start (no `kafka_config`, a file
    /// path that cannot be created) is left out with a WARN and a count in
    /// `dlq_backend_start_failures_total{backend}`, and the others run. With
    /// none running the DLQ is [`disabled`](Self::disabled) and counts what
    /// it drops.
    ///
    /// # Errors
    ///
    /// None: the `Result` keeps room for a refusal that is not a
    /// backend's.
    pub fn spawn(
        config: &DlqConfig,
        service_name: &str,
        #[cfg(feature = "dlq-kafka")] kafka_config: Option<&crate::transport::KafkaConfig>,
        #[cfg(not(feature = "dlq-kafka"))] _kafka_config: Option<&()>,
        shutdown: CancellationToken,
    ) -> Result<Self, DlqError> {
        if !config.enabled {
            return Ok(Self::disabled());
        }

        let backends = build_backends(
            config,
            service_name,
            #[cfg(feature = "dlq-kafka")]
            kafka_config,
        );

        if backends.is_empty() {
            error!(
                "DLQ enabled but no backend started -- confirmed dead letters stay unacknowledged \
                 at their source until a restart finds a backend"
            );
            return Ok(Self {
                enabled: true,
                unavailable: true,
                mode: config.mode,
                ..Self::disabled()
            });
        }

        let names: Vec<&'static str> = backends.iter().map(DlqBackend::name).collect();
        debug!(mode = ?config.mode, backends = ?names, "DLQ initialised");
        // An entry is refused for good only when every backend would refuse it.
        let ceiling = backends
            .iter()
            .map(DlqBackend::entry_ceiling)
            .collect::<Option<Vec<usize>>>()
            .and_then(|ceilings| ceilings.into_iter().max());

        let lost = Arc::new(AtomicU64::new(0));
        let lost_log_ms = Arc::new(AtomicU64::new(0));
        let drain = DlqDrain {
            mode: config.mode,
            backends,
            lost: Arc::clone(&lost),
            lost_log_ms: Arc::clone(&lost_log_ms),
            confirming: false,
        };

        let sink_config = BackgroundSinkConfig {
            queue_capacity: config.queue_capacity,
            batch_size: config.batch_size,
            max_bytes: None,
            flush_interval: std::time::Duration::from_millis(config.flush_interval_ms),
            overflow: Overflow::Drop,
            metric_prefix: Some("dlq"),
        };

        // Derive a child token so `Dlq::shutdown` can stop the drain
        // without forcing the caller to cancel their broader shutdown
        // plan. The child fires automatically when the parent fires,
        // so global shutdown still drains the DLQ.
        let cancel = shutdown.child_token();
        let (sink, handle) = BackgroundSink::spawn(drain, sink_config, cancel.clone());

        Ok(Self {
            sink: Some(sink),
            join: Arc::new(AsyncMutex::new(Some(handle))),
            enabled: true,
            unavailable: false,
            mode: config.mode,
            cancel,
            lost,
            lost_log_ms,
            ceiling,
            max_payload_bytes: config.max_payload_bytes,
        })
    }

    /// Count and shout dead letters that had nowhere to go. Callers still
    /// return `Ok` -- this is visibility, not a new failure mode.
    fn note_dropped(&self, count: u64) {
        if count == 0 {
            return;
        }
        let total = self.lost.fetch_add(count, Ordering::Relaxed) + count;
        ::metrics::counter!("dlq_dropped_total", "reason" => "disabled").increment(count);
        if drop_log_due(&self.lost_log_ms, DROP_LOG_INTERVAL_MS) {
            error!(
                count,
                total, "DLQ is disabled or failed to start -- dead letters are being DROPPED"
            );
        }
    }

    /// Whether the DLQ is accepting entries.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Configured routing mode (informational).
    #[must_use]
    pub fn mode(&self) -> DlqMode {
        self.mode
    }

    /// Approximate queue depth (drain may be mid-recv).
    #[must_use]
    pub fn pending(&self) -> usize {
        self.sink.as_ref().map_or_default(BackgroundSink::pending)
    }

    /// Total entries dropped since spawn: queue overflow, sends into a
    /// disabled DLQ, batches every backend refused, and entries only Kafka
    /// held that a flush or the shutdown found lost or never acked. Entries a
    /// [`write_confirmed`](Self::write_confirmed) call reports lost are not
    /// counted: that caller still holds them.
    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.sink.as_ref().map_or_default(BackgroundSink::dropped)
            + self.lost.load(Ordering::Relaxed)
    }

    /// Sync-shaped queue submission. Returns immediately. On a full
    /// queue, returns `Err(DlqError::QueueFull)` and increments the
    /// drop counter -- caller decides whether to log, escalate, or
    /// proceed.
    ///
    /// # Errors
    ///
    /// `QueueFull` if the in-memory queue is full. `Closed` if the
    /// drain has exited.
    pub fn try_send(&self, entry: DlqEntry) -> Result<(), DlqError> {
        let Some(sink) = self.sink.as_ref() else {
            self.note_dropped(1);
            return Ok(());
        };
        sink.try_push(self.cap(entry)).map_err(map_sink_err)
    }

    /// Async submission that awaits queue space.
    ///
    /// Successful return means the entry is queued, NOT that it is
    /// durably written. Use [`Self::flush`] for that.
    ///
    /// # Errors
    ///
    /// `Closed` if the drain has exited.
    pub async fn send(&self, entry: DlqEntry) -> Result<(), DlqError> {
        let Some(sink) = self.sink.as_ref() else {
            self.note_dropped(1);
            return Ok(());
        };
        sink.push_blocking(self.cap(entry))
            .await
            .map_err(map_sink_err)
    }

    /// Async batch submission. Each entry is queued individually. The
    /// drain decides how to coalesce.
    ///
    /// # Errors
    ///
    /// `Closed` if the drain has exited mid-batch.
    pub async fn send_batch(&self, entries: Vec<DlqEntry>) -> Result<(), DlqError> {
        let Some(sink) = self.sink.as_ref() else {
            self.note_dropped(entries.len() as u64);
            return Ok(());
        };
        for entry in entries {
            sink.push_blocking(self.cap(entry))
                .await
                .map_err(map_sink_err)?;
        }
        Ok(())
    }

    /// Block until the drain has written every entry queued before this
    /// call, and report whether any of those writes was refused.
    ///
    /// `Ok` means every batch the drain wrote since the previous flush was
    /// accepted by a backend. For the Kafka backend accepted means acked by
    /// the broker: the flush waits up to `kafka.send_timeout_ms` for that,
    /// off the runtime. In cascade mode an entry the broker refused or never
    /// acked goes on to the backend after Kafka and counts as accepted once
    /// that backend takes it. Otherwise it counts as refused. A refused batch
    /// is reported by the first flush after it and not again. It is also
    /// counted in [`Dlq::dropped`]. What "accepted" means per backend is in
    /// `docs/pipeline/dlq.md`.
    ///
    /// # Errors
    ///
    /// `File` if every backend refused a batch written since the previous
    /// flush, whether the write was size-, tick- or barrier-triggered, or
    /// refused the entries Kafka handed on. `Kafka` if the Kafka backend lost
    /// entries no other backend holds and none after it could take.
    /// `Refused` instead when Kafka is the only backend and each of those
    /// entries is one the broker refused for its size.
    /// `Closed` if the drain has exited before this barrier was processed.
    pub async fn flush(&self) -> Result<(), DlqError> {
        let Some(sink) = self.sink.as_ref() else {
            return Ok(());
        };
        sink.flush().await.map_err(map_sink_err)
    }

    /// Write `entries` and confirm them: `Ok` only once a backend holds every
    /// one, in the sense [`flush`](Self::flush) gives "accepted".
    ///
    /// The entries are written as one batch of their own, and the answer is
    /// about that batch, so a concurrent caller's refusal never reaches this
    /// call and this call's refusal never reaches another caller's `flush`.
    /// Earlier writes are settled by a durable flush (the Kafka ack wait)
    /// before these entries go out, so a loss found after them is theirs. A
    /// loss reported here is not counted in [`dropped`](Self::dropped). A
    /// disabled DLQ counts the entries in `dropped` and returns `Ok`, as
    /// `send` does.
    ///
    /// # Errors
    ///
    /// `File` or `Kafka` when no backend holds the entries, the durable flush
    /// after them found a loss, or the Kafka backend purged entries it has
    /// not yet heard back about. `Refused` when the only loss the durable
    /// flush found is entries the broker of a Kafka-only DLQ refused for their
    /// size: [`RefusedEntries::contains`](super::RefusedEntries::contains)
    /// names which of these entries they are, and a backend holds the rest.
    /// `AllBackendsFailed` when the DLQ is enabled but no backend started.
    /// `Closed` if the drain has exited.
    pub async fn write_confirmed(&self, entries: Vec<DlqEntry>) -> Result<(), DlqError> {
        let Some(sink) = self.sink.as_ref() else {
            if self.unavailable {
                return Err(DlqError::AllBackendsFailed(
                    "no DLQ backend started".to_string(),
                ));
            }
            self.note_dropped(entries.len() as u64);
            return Ok(());
        };
        let entries = entries.into_iter().map(|entry| self.cap(entry)).collect();
        sink.write_confirmed(entries).await.map_err(map_sink_err)
    }

    /// `entry` as this DLQ writes it: its payload and copied header held
    /// within [`DlqConfig::max_payload_bytes`] by
    /// [`DlqEntry::truncate_to`], and `dlq_payload_truncated_total` counted
    /// for a cut payload. Every send applies it. Apply it before `refusal`
    /// (`transport` feature), which judges the entry it is given.
    #[must_use]
    pub fn cap(&self, entry: DlqEntry) -> DlqEntry {
        let Some(max) = self.max_payload_bytes else {
            return entry;
        };
        if entry.payload.len() > max {
            #[cfg(feature = "metrics")]
            ::metrics::counter!("dlq_payload_truncated_total").increment(1);
            tracing::debug!(
                bytes = entry.payload.len(),
                max,
                reason = %entry.reason,
                "DLQ entry payload truncated"
            );
        }
        entry.truncate_to(max)
    }

    /// Why no backend of this DLQ can ever hold `entry`, or `None` when one
    /// can, or the DLQ is disabled.
    ///
    /// Only a Kafka backend has a ceiling: `message.max.bytes`, measured
    /// against the entry as it is written, payload included. A file or
    /// HTTP backend beside it takes what Kafka refuses, so the DLQ refuses an
    /// entry only when every backend does. A caller holding a source
    /// acknowledgement leaves such an entry out of
    /// [`write_confirmed`](Self::write_confirmed) and releases it `Dropped`:
    /// no retry can land it. A broker or topic ceiling below the producer's is
    /// not seen here: `write_confirmed` answers `DlqError::Refused` for an
    /// entry the broker refuses for it, which that caller releases `Dropped`
    /// the same way. Every other `write_confirmed` error can clear, so that
    /// caller holds the block and writes again. Pass the entry through
    /// [`cap`](Self::cap) first.
    #[cfg(feature = "transport")]
    #[must_use]
    pub fn refusal(&self, entry: &DlqEntry) -> Option<crate::transport::DeadLetterReason> {
        let limit = self.ceiling?;
        let mut size = ByteCount::default();
        serde_json::to_writer(&mut size, entry).ok()?;
        (size.0 > limit).then_some(crate::transport::DeadLetterReason::TooLarge {
            bytes: size.0,
            limit,
        })
    }

    /// Each entry passed through [`cap`](Self::cap) and then
    /// [`refusal`](Self::refusal), split into those a backend can hold and
    /// those none ever can. The tag rides with its entry, so a caller can
    /// settle a source offset or count a refusal its own way.
    #[cfg(feature = "transport")]
    #[must_use]
    pub fn screen<T>(&self, entries: impl IntoIterator<Item = (DlqEntry, T)>) -> Screened<T> {
        let mut screened = Screened {
            writable: Vec::new(),
            refused: Vec::new(),
        };
        for (entry, tag) in entries {
            let entry = self.cap(entry);
            match self.refusal(&entry) {
                Some(reason) => screened.refused.push(Refused { entry, reason, tag }),
                None => screened.writable.push((entry, tag)),
            }
        }
        screened
    }

    /// Place `entries` in the DLQ and wait until it holds them: the call a
    /// hand-rolled loop of [`screen`](Self::screen), [`write_confirmed`](Self::write_confirmed)
    /// and a retry becomes.
    ///
    /// Each entry is capped and one no backend can ever hold is dropped, not
    /// written ([`refusal`](Self::refusal)). The rest are written as one
    /// confirmed batch. A write that fails is retried with backoff, counted in
    /// `pipeline_retries_total{stage="dlq"}`, until it lands, `give_up` comes
    /// (`None` is never), or `abandon` resolves (pass
    /// `std::future::pending()` for never). A write whose only loss is entries
    /// the broker refuses for their size drops those and places the rest. A
    /// disabled DLQ drops every entry. The caller releases each placed entry
    /// as rejected (dead-lettered) and each dropped one as dropped.
    ///
    /// Waiting on `give_up` and `abandon` cancels a write still in flight.
    #[cfg(feature = "transport")]
    pub async fn place_confirmed<T>(
        &self,
        entries: impl IntoIterator<Item = (DlqEntry, T)>,
        give_up: Option<tokio::time::Instant>,
        abandon: impl std::future::Future<Output = ()>,
    ) -> Placement<T> {
        let (writable, refused) = if self.enabled {
            let screened = self.screen(entries);
            (screened.writable, screened.refused)
        } else {
            let capped = entries
                .into_iter()
                .map(|(entry, tag)| (self.cap(entry), tag));
            (capped.collect(), Vec::new())
        };
        let mut dropped: Vec<Dropped<T>> = refused
            .into_iter()
            .map(|refused| {
                warn!(
                    reason = refused.reason.as_str(),
                    "No DLQ backend can hold this dead letter; it is dropped"
                );
                Dropped {
                    entry: refused.entry,
                    reason: DropReason::TooLarge,
                    tag: refused.tag,
                }
            })
            .collect();
        let finish = |placed, dropped, end| Placement {
            placed,
            dropped,
            end,
        };
        if writable.is_empty() {
            return finish(Vec::new(), dropped, PlacementEnd::Settled);
        }

        let mut abandon = std::pin::pin!(abandon);
        let mut failures = 0_u32;
        loop {
            let batch: Vec<DlqEntry> = writable.iter().map(|(entry, _)| entry.clone()).collect();
            let written = tokio::select! {
                biased;
                written = self.write_confirmed(batch) => written,
                () = until(give_up) => return finish(Vec::new(), dropped, PlacementEnd::GaveUp),
                () = &mut abandon => return finish(Vec::new(), dropped, PlacementEnd::Abandoned),
            };
            match written {
                Ok(()) if self.enabled => {
                    note_recovered(failures);
                    return finish(writable, dropped, PlacementEnd::Settled);
                }
                Ok(()) => {
                    dropped.extend(writable.into_iter().map(|(entry, tag)| Dropped {
                        entry,
                        reason: DropReason::Disabled,
                        tag,
                    }));
                    return finish(Vec::new(), dropped, PlacementEnd::Settled);
                }
                Err(e @ DlqError::Closed) => {
                    warn!(error = %e, "The DLQ has shut down; its entries are not placed");
                    return finish(Vec::new(), dropped, PlacementEnd::Closed);
                }
                Err(DlqError::Refused(refused)) => {
                    note_recovered(failures);
                    let (gone, kept): (Vec<_>, Vec<_>) = writable
                        .into_iter()
                        .partition(|(entry, _)| refused.contains(entry));
                    if !gone.is_empty() {
                        warn!(
                            dropped = gone.len(),
                            "The DLQ's broker refused a dead letter for its size; it is dropped"
                        );
                    }
                    dropped.extend(gone.into_iter().map(|(entry, tag)| Dropped {
                        entry,
                        reason: DropReason::TooLarge,
                        tag,
                    }));
                    return finish(kept, dropped, PlacementEnd::Settled);
                }
                Err(e) => {
                    failures = failures.saturating_add(1);
                    note_transient(&e, failures);
                    tokio::select! {
                        biased;
                        () = &mut abandon => return finish(Vec::new(), dropped, PlacementEnd::Abandoned),
                        () = until(give_up) => return finish(Vec::new(), dropped, PlacementEnd::GaveUp),
                        () = tokio::time::sleep(Backoff::TRANSIENT.delay(failures)) => {}
                    }
                }
            }
        }
    }

    /// Cancel the internal child token (drain flushes its batch and
    /// exits), then await the drain. Cancelling here rather than only
    /// awaiting the join is what stops `shutdown` hanging when the
    /// caller has not separately cancelled the token passed to `spawn`.
    ///
    /// Before it exits the drain waits for the Kafka backend's acks, up to
    /// `kafka.send_timeout_ms` plus 5 s when it has to purge. In cascade mode
    /// the entries only Kafka held that were never acked go on to the backend
    /// after Kafka. What no backend takes is counted in [`Dlq::dropped`]. A
    /// caller that needs that loss as an `Err` calls [`Self::flush`] first.
    ///
    /// Idempotent across clones: the join happens once. Later calls see
    /// an empty join slot and return Ok.
    ///
    /// # Errors
    ///
    /// Returns `Err(DlqError::Closed)` if the drain task panicked.
    pub async fn shutdown(&self) -> Result<(), DlqError> {
        self.cancel.cancel();
        let mut guard = self.join.lock().await;
        let Some(handle) = guard.take() else {
            return Ok(());
        };
        handle
            .join()
            .await
            .map_err(|e| DlqError::File(format!("DLQ drain join failed: {e}")))?;
        Ok(())
    }
}

/// Sleep until `at`, or forever when there is none.
#[cfg(feature = "transport")]
async fn until(at: Option<tokio::time::Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}

/// Count and log one failed attempt to place dead letters: a warning for the
/// first of a run, a debug line after.
#[cfg(feature = "transport")]
fn note_transient(error: &DlqError, failures: u32) {
    #[cfg(feature = "metrics")]
    ::metrics::counter!("pipeline_retries_total", "stage" => "dlq").increment(1);
    if failures == 1 {
        warn!(error = %error, "placing dead letters failed on a transient condition; retrying with backoff");
    } else {
        debug!(error = %error, failures, "placing dead letters is still failing");
    }
}

/// Log the first success after a run of failed attempts.
#[cfg(feature = "transport")]
fn note_recovered(failures: u32) {
    if failures > 0 {
        tracing::info!(failures, "placing dead letters recovered");
    }
}

fn map_sink_err(e: SinkError) -> DlqError {
    match e {
        SinkError::Overflow => DlqError::QueueFull,
        SinkError::Closed => DlqError::Closed,
        SinkError::Drain(d) => map_drain_err(d),
    }
}

/// A Kafka or HTTP backend's own loss, and a refusal for good, keep their
/// variant. Every other drain failure reads as `File`, as it always has.
fn map_drain_err(d: DrainError) -> DlqError {
    let source = match d {
        DrainError::Backend(source) => source,
        io @ DrainError::Io(_) => return DlqError::File(io.to_string()),
    };
    match source.downcast::<DlqError>() {
        Ok(own) => match *own {
            #[cfg(feature = "dlq-kafka")]
            DlqError::Kafka(msg) => DlqError::Kafka(msg),
            DlqError::BackendError(msg) => DlqError::BackendError(msg),
            DlqError::Refused(entries) => DlqError::Refused(entries),
            other @ (DlqError::Io(_)
            | DlqError::Serialization(_)
            | DlqError::File(_)
            | DlqError::AllBackendsFailed(_)
            | DlqError::NotConfigured
            | DlqError::QueueFull
            | DlqError::Closed) => DlqError::File(DrainError::Backend(Box::new(other)).to_string()),
        },
        Err(foreign) => DlqError::File(DrainError::Backend(foreign).to_string()),
    }
}

/// Keep a backend that started, and warn about one that did not, so one bad
/// backend never stops the DLQ or the service that spawns it.
fn keep_started(backends: &mut Vec<DlqBackend>, name: &str, built: Result<DlqBackend, DlqError>) {
    match built {
        Ok(backend) => backends.push(backend),
        Err(e) => {
            warn!(backend = name, error = %e, "DLQ backend did not start, running without it");
            ::metrics::counter!("dlq_backend_start_failures_total", "backend" => name.to_string())
                .increment(1);
        }
    }
}

fn build_backends(
    config: &DlqConfig,
    service_name: &str,
    #[cfg(feature = "dlq-kafka")] kafka_config: Option<&crate::transport::KafkaConfig>,
) -> Vec<DlqBackend> {
    let mut backends: Vec<DlqBackend> = Vec::new();
    let mode = config.mode;

    // Kafka first (primary in cascade) -- feature-gated.
    #[cfg(feature = "dlq-kafka")]
    {
        let want_kafka = matches!(
            mode,
            DlqMode::Cascade | DlqMode::FanOut | DlqMode::KafkaOnly
        );
        if want_kafka && config.kafka.enabled {
            let built = kafka_config
                .ok_or_else(|| {
                    DlqError::Kafka(
                        "DLQ Kafka backend enabled but no KafkaConfig provided to Dlq::spawn"
                            .into(),
                    )
                })
                .and_then(|kc| super::kafka::KafkaDlqInner::new(kc, &config.kafka, service_name))
                .map(DlqBackend::Kafka);
            keep_started(&mut backends, "kafka", built);
        }
    }

    // File second (fallback in cascade) -- always available.
    let want_file = matches!(mode, DlqMode::Cascade | DlqMode::FanOut | DlqMode::FileOnly);
    if want_file && config.file.enabled {
        let built = FileDlqInner::new(&config.file, service_name).map(DlqBackend::File);
        keep_started(&mut backends, "file", built);
    }

    // HTTP -- feature-gated, added when explicitly enabled.
    #[cfg(feature = "dlq-http")]
    {
        if config.http.enabled {
            let built = super::http::HttpDlqInner::new(&config.http).map(DlqBackend::Http);
            keep_started(&mut backends, "http", built);
        }
    }

    // A backend after Kafka takes what the broker never acks, so that is no loss.
    #[cfg(feature = "dlq-kafka")]
    if mode == DlqMode::Cascade
        && backends.len() > 1
        && let Some(DlqBackend::Kafka(kafka)) = backends.first_mut()
    {
        kafka.hand_on_unacked();
    }

    // With no backend beside it, nothing takes what the broker refuses for its size.
    #[cfg(feature = "dlq-kafka")]
    if let [DlqBackend::Kafka(kafka)] = backends.as_mut_slice() {
        kafka.mark_alone();
    }

    backends
}

/// Where entries falling through the cascade came from, for
/// `dlq_cascade_fallthrough_total`.
#[derive(Debug, Clone, Copy)]
struct Fallthrough {
    /// The backend that gave them up.
    from: &'static str,
    /// Why: `write_refused`, `delivery_failed` or `ack_timeout`.
    reason: &'static str,
}

/// The `reason` for entries a backend refused to take at the write.
const WRITE_REFUSED: &str = "write_refused";

/// Count `count` entries `to` took after `fell.from` gave them up.
fn count_fallthrough(fell: Fallthrough, to: &'static str, count: usize) {
    if count == 0 {
        return;
    }
    ::metrics::counter!(
        "dlq_cascade_fallthrough_total",
        "from" => fell.from,
        "to" => to,
        "reason" => fell.reason
    )
    .increment(count as u64);
}

/// Drain task -- owns the backends and implements cascade / fan-out
/// dispatch. Lives inside the actor task spawned by `BackgroundSink`.
struct DlqDrain {
    mode: DlqMode,
    backends: Vec<DlqBackend>,
    /// Shared with [`Dlq`] so backend-refused batches surface in `dropped()`.
    lost: Arc<AtomicU64>,
    /// Shared debounce clock for the dead-letter-drop ERROR log.
    lost_log_ms: Arc<AtomicU64>,
    /// Set while a `write_confirmed` caller's entries are written and
    /// flushed. Their losses go back to that caller, so they are not drops.
    confirming: bool,
}

impl DlqDrain {
    /// Count and shout dead letters no backend holds: a batch every backend
    /// refused, or entries a barrier found only Kafka held and lost.
    fn note_lost(&self, count: u64) {
        if count == 0 || self.confirming {
            return;
        }
        let total = self.lost.fetch_add(count, Ordering::Relaxed) + count;
        ::metrics::counter!("dlq_dropped_total", "reason" => "backends_failed").increment(count);
        if drop_log_due(&self.lost_log_ms, DROP_LOG_INTERVAL_MS) {
            error!(
                count,
                total, "no DLQ backend holds these entries -- dead letters are being DROPPED"
            );
        }
    }

    /// Offer `entries` to the backends from index `start` on, each entry to
    /// the first that takes it, so a backend that queued part of them before
    /// failing hands on only the rest. `fell` names where the entries came
    /// from when they are already falling through. Returns how many no
    /// backend took, and the last refusal.
    async fn cascade(
        &mut self,
        start: usize,
        entries: &[DlqEntry],
        mut fell: Option<Fallthrough>,
    ) -> (usize, Option<DlqError>) {
        let mut rest = entries;
        let mut last_err: Option<DlqError> = None;
        for backend in self.backends.iter_mut().skip(start) {
            match backend.send_batch(rest).await {
                Ok(()) => {
                    if let Some(fell) = fell {
                        count_fallthrough(fell, backend.name(), rest.len());
                    }
                    return (0, None);
                }
                Err(e) => {
                    let taken = backend.queued_before_failure().min(rest.len());
                    if let Some(fell) = fell {
                        count_fallthrough(fell, backend.name(), taken);
                    }
                    rest = &rest[taken..];
                    warn!(
                        backend = backend.name(),
                        error = %e,
                        count = rest.len(),
                        "DLQ backend failed in cascade, trying next"
                    );
                    fell.get_or_insert(Fallthrough {
                        from: backend.name(),
                        reason: WRITE_REFUSED,
                    });
                    last_err = Some(e);
                }
            }
        }
        (rest.len(), last_err)
    }

    /// Each entry goes to the first backend that takes it. What the broker
    /// refused or never acked since the last write then goes on to the
    /// backends after Kafka.
    async fn write_cascade(&mut self, batch: &[DlqEntry]) -> Result<(), DrainError> {
        let (lost, last_err) = self.cascade(0, batch, None).await;
        let mut handed = Ok(());
        for from in 0..self.backends.len() {
            if let Err(e) = self.hand_on_returned(from).await {
                handed = handed.and(Err(e));
            }
        }
        if lost > 0 {
            // The actor discards the batch on Err -- count the loss.
            self.note_lost(lost as u64);
            let msg =
                last_err.map_or_else(|| "no backends configured".to_string(), |e| e.to_string());
            return Err(DrainError::Backend(Box::new(DlqError::AllBackendsFailed(
                msg,
            ))));
        }
        handed.map_err(|e| DrainError::Backend(Box::new(e)))
    }

    /// Offer what the broker behind backend `from` refused or never acked to
    /// the backends after it. What none of them takes is lost.
    async fn hand_on_returned(&mut self, from: usize) -> Result<(), DlqError> {
        let Some(backend) = self.backends.get_mut(from) else {
            return Ok(());
        };
        let name = backend.name();
        let mut first_err: Option<DlqError> = None;
        for (reason, entries) in backend.take_returned() {
            let fell = Fallthrough { from: name, reason };
            let (lost, last_err) = self.cascade(from + 1, &entries, Some(fell)).await;
            if lost > 0 {
                self.note_lost(lost as u64);
                let cause =
                    last_err.map_or_else(|| "no backend after it".to_string(), |e| e.to_string());
                first_err.get_or_insert(DlqError::AllBackendsFailed(format!(
                    "{lost} entries {name} did not deliver ({reason}) found no backend to take them: {cause}"
                )));
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    /// Every backend gets the whole batch. An entry is safe while any holds it.
    async fn write_fan_out(&mut self, batch: &[DlqEntry]) -> Result<(), DrainError> {
        // Per backend: entries it holds, and whether it took the whole batch.
        let mut outcomes: Vec<(usize, bool)> = Vec::with_capacity(self.backends.len());
        let mut errs: Vec<String> = Vec::new();
        for backend in &mut self.backends {
            match backend.send_batch(batch).await {
                Ok(()) => outcomes.push((batch.len(), true)),
                Err(e) => {
                    warn!(
                        backend = backend.name(),
                        error = %e,
                        count = batch.len(),
                        "DLQ backend failed in fan-out"
                    );
                    errs.push(format!("{}:{}", backend.name(), e));
                    outcomes.push((backend.queued_before_failure(), false));
                }
            }
        }
        let whole = outcomes
            .iter()
            .filter(|(_, took_whole)| *took_whole)
            .count();
        if whole > 0 {
            for (backend, &(held, took_whole)) in self.backends.iter_mut().zip(&outcomes) {
                if whole > usize::from(took_whole) {
                    backend.share_custody(held);
                }
            }
            return Ok(());
        }
        // Entries a backend queued before failing stay in its custody.
        let kept = outcomes.iter().map(|(held, _)| *held).max().unwrap_or(0);
        // The actor discards the batch on Err -- count the loss.
        self.note_lost(batch.len().saturating_sub(kept) as u64);
        Err(DrainError::Backend(Box::new(DlqError::AllBackendsFailed(
            errs.join("; "),
        ))))
    }
}

impl SinkDrain<DlqEntry> for DlqDrain {
    async fn write_batch(&mut self, batch: Vec<DlqEntry>) -> Result<(), DrainError> {
        if batch.is_empty() {
            return Ok(());
        }
        match self.mode {
            DlqMode::Cascade | DlqMode::FileOnly | DlqMode::KafkaOnly => {
                self.write_cascade(&batch).await
            }
            DlqMode::FanOut => self.write_fan_out(&batch).await,
        }
    }

    /// Run every backend's durable flush and count what they found lost. What
    /// a backend's broker never acked goes on to the backends after it before
    /// they flush, so this barrier covers it.
    async fn flush_durable(&mut self) -> Result<(), DrainError> {
        let mut first_err: Option<DlqError> = None;
        let mut lost = 0;
        for from in 0..self.backends.len() {
            let Some(backend) = self.backends.get_mut(from) else {
                break;
            };
            let result = backend.flush_durable().await;
            lost += backend.take_durable_losses();
            if let Err(e) = result {
                warn!(backend = backend.name(), error = %e, "DLQ backend durable flush failed");
                first_err.get_or_insert(e);
            }
            if let Err(e) = self.hand_on_returned(from).await {
                first_err.get_or_insert(e);
            }
        }
        self.note_lost(lost);
        first_err.map_or(Ok(()), |e| Err(DrainError::Backend(Box::new(e))))
    }

    /// Settled once no backend holds entries whose fate it has not heard.
    fn settled(&self) -> bool {
        self.backends.iter().all(|b| b.unsettled() == 0)
    }

    fn set_confirming(&mut self, confirming: bool) {
        self.confirming = confirming;
    }

    /// Settle every backend before the drain drops it, and count what no
    /// backend confirmed: dropping the Kafka producer discards what it holds.
    async fn close(&mut self) -> Result<(), DrainError> {
        let settled = self.flush_durable().await;
        let unconfirmed: u64 = self
            .backends
            .iter_mut()
            .map(DlqBackend::take_unconfirmed)
            .sum();
        if unconfirmed > 0 {
            warn!(
                unconfirmed,
                "DLQ entries had no delivery report when the drain closed; counted as dropped"
            );
            self.note_lost(unconfirmed);
        }
        settled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dlq::config::{FileDlqConfig, RotationPeriod};
    use crate::dlq::entry::DlqSource;

    fn tmp_config(dir: &std::path::Path) -> DlqConfig {
        DlqConfig {
            file: FileDlqConfig {
                enabled: true,
                path: dir.to_path_buf(),
                rotation: RotationPeriod::Daily,
                max_age_days: Some(1),
                compress_rotated: crate::compression::Compression::NONE,
                ..FileDlqConfig::default()
            },
            mode: DlqMode::FileOnly,
            queue_capacity: 1024,
            batch_size: 16,
            flush_interval_ms: 20,
            ..DlqConfig::default()
        }
    }

    fn test_entry(reason: &str) -> DlqEntry {
        DlqEntry::new("test", reason, b"payload".to_vec())
            .with_destination("acme.auth")
            .with_source(DlqSource::kafka("events", 1, 42))
    }

    fn spawn_dlq(cfg: &DlqConfig, shutdown: &CancellationToken) -> Dlq {
        Dlq::spawn(
            cfg,
            "svc",
            #[cfg(feature = "dlq-kafka")]
            None,
            #[cfg(not(feature = "dlq-kafka"))]
            None,
            shutdown.clone(),
        )
        .expect("spawn")
    }

    /// Replace the service directory with a regular file so every file-backend write fails.
    fn break_file_backend(dir: &std::path::Path) {
        std::fs::remove_dir_all(dir.join("svc")).expect("remove dlq dir");
        std::fs::write(dir.join("svc"), b"not a directory").expect("plant file");
    }

    async fn wait_until(what: &str, done: impl Fn() -> bool) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !done() {
            assert!(std::time::Instant::now() < deadline, "timed out: {what}");
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }

    fn dlq_lines(dir: &std::path::Path) -> usize {
        crate::dlq::test_files::written_lines(dir, "svc").len()
    }

    /// The `reason` of every entry the file backend wrote, oldest first.
    fn file_reasons(dir: &std::path::Path) -> Vec<String> {
        crate::dlq::test_files::written_lines(dir, "svc")
            .iter()
            .map(|line| {
                serde_json::from_str::<DlqEntry>(line)
                    .expect("a whole DLQ entry per line")
                    .reason
            })
            .collect()
    }

    /// Every way into the DLQ cuts a payload over `max_payload_bytes` to it,
    /// and the entry that lands says how long the payload was. One within the
    /// cap, and every payload under `None`, lands whole.
    #[tokio::test]
    async fn every_send_lands_an_oversize_payload_truncated() {
        const VIA: [&str; 4] = ["send", "try_send", "send_batch", "write_confirmed"];
        // (case, cap, payload length, kept, original_bytes)
        let cases = [
            ("one byte over", Some(8), 9, 8, Some(9)),
            ("at the cap", Some(8), 8, 8, None),
            ("no cap", None, 64, 64, None),
        ];
        for (name, cap, len, kept, original) in cases {
            for via in VIA {
                let dir = tempfile::tempdir().expect("tempdir");
                let shutdown = CancellationToken::new();
                let dlq = spawn_dlq(
                    &DlqConfig {
                        max_payload_bytes: cap,
                        ..tmp_config(dir.path())
                    },
                    &shutdown,
                );
                let entry = DlqEntry::new("test", via, vec![b'x'; len]);
                match via {
                    "send" => dlq.send(entry).await.expect("queued"),
                    "try_send" => dlq.try_send(entry).expect("queued"),
                    "send_batch" => dlq.send_batch(vec![entry]).await.expect("queued"),
                    _ => dlq.write_confirmed(vec![entry]).await.expect("written"),
                }
                dlq.flush().await.expect("flush");
                let lines = crate::dlq::test_files::written_lines(dir.path(), "svc");
                let landed: DlqEntry =
                    serde_json::from_str(&lines[0]).expect("a whole DLQ entry per line");
                assert_eq!(landed.payload.len(), kept, "{name} via {via}");
                assert_eq!(landed.original_bytes, original, "{name} via {via}");
                assert_eq!(landed.truncated, original.is_some(), "{name} via {via}");
                dlq.shutdown().await.expect("shutdown");
            }
        }
    }

    #[test]
    fn the_default_cap_lands_under_a_default_kafka_ceiling() {
        use base64::Engine;
        let cap = DlqConfig::default()
            .max_payload_bytes
            .expect("a default cap");
        assert_eq!(cap, crate::dlq::DEFAULT_MAX_PAYLOAD_BYTES);
        let entry = DlqEntry::new("svc", "too_large", vec![0xff; cap + 1])
            .with_destination("a.destination")
            .truncate_to(cap);
        let written = serde_json::to_vec(&entry).expect("serialise").len();
        assert_eq!(
            base64::engine::general_purpose::STANDARD
                .encode(&entry.payload)
                .len(),
            699_052
        );
        // librdkafka's own default `message.max.bytes`, the lower of the two.
        assert!(written < 1_000_000, "{written} bytes");
    }

    /// A write that rotates the file moves what it held aside. The readers
    /// above still return every entry, oldest first, in whichever file it landed.
    #[tokio::test]
    async fn the_file_readers_see_entries_a_rotation_moved_aside() {
        let dir = tempfile::tempdir().expect("tempdir");
        let svc = dir.path().join("svc");
        std::fs::create_dir(&svc).expect("create dir");
        let mut earlier = serde_json::to_vec(&test_entry("earlier")).expect("serialise");
        earlier.push(b'\n');
        std::fs::write(svc.join("dlq.ndjson"), earlier).expect("write the earlier entry");
        // Last written two days ago, so the next write crosses the daily boundary.
        std::fs::File::options()
            .write(true)
            .open(svc.join("dlq.ndjson"))
            .and_then(|file| {
                file.set_modified(
                    std::time::SystemTime::now() - std::time::Duration::from_hours(48),
                )
            })
            .expect("age the file");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);

        dlq.send(test_entry("later")).await.expect("queued");
        dlq.flush().await.expect("flush");

        let files = std::fs::read_dir(&svc).expect("list dir").count();
        assert_eq!(files, 2, "the write rotated the earlier entry aside");
        assert_eq!(file_reasons(dir.path()), ["earlier", "later"]);
        assert_eq!(dlq_lines(dir.path()), 2);
        shutdown.cancel();
    }

    #[tokio::test]
    async fn disabled_dlq_accepts_silently() {
        let dlq = Dlq::disabled();
        dlq.send(test_entry("err")).await.expect("noop");
        dlq.send_batch(vec![test_entry("err")]).await.expect("noop");
        dlq.flush().await.expect("noop flush");
        dlq.shutdown().await.expect("noop shutdown");
    }

    /// Issue #22: a disabled DLQ must surface every entry it drops --
    /// sends stay `Ok` but the drop counter moves.
    #[tokio::test]
    async fn disabled_dlq_counts_dropped_entries() {
        let dlq = Dlq::disabled();
        assert_eq!(dlq.dropped(), 0);
        dlq.send(test_entry("a")).await.expect("noop send");
        dlq.try_send(test_entry("b")).expect("noop try_send");
        dlq.send_batch(vec![test_entry("c"), test_entry("d")])
            .await
            .expect("noop batch");
        dlq.write_confirmed(vec![test_entry("e")])
            .await
            .expect("noop confirmed write");
        assert_eq!(dlq.dropped(), 5, "every routed entry counts as dropped");
        // Clones share the counter, matching the shared drain contract.
        assert_eq!(dlq.clone().dropped(), 5);
    }

    /// With no backend that starts (its directory is a file, as on a read-only
    /// root filesystem), the service still starts. A confirmed write is refused,
    /// so a caller holding a source acknowledgement keeps it, and a
    /// fire-and-forget send is counted as dropped.
    #[tokio::test]
    async fn a_dlq_whose_only_backend_cannot_start_holds_confirmed_writes() {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::write(dir.path().join("svc"), b"not a directory").expect("plant file");
        let dlq = spawn_dlq(&tmp_config(dir.path()), &CancellationToken::new());
        assert!(dlq.is_enabled(), "the config enables it");

        let written = dlq.write_confirmed(vec![test_entry("held")]).await;
        std::assert_matches!(written, Err(DlqError::AllBackendsFailed(_)), "{written:?}");
        assert_eq!(dlq.dropped(), 0, "a held entry is not a dropped one");

        dlq.send(test_entry("a")).await.expect("noop send");
        assert_eq!(dlq.dropped(), 1, "the unconfirmed send counts as dropped");
    }

    /// A placement lands what a backend holds, drops what a disabled DLQ
    /// takes, holds the rest of an unplaced write back at the deadline or on
    /// abandon, retries a failing write until it lands, and reports a DLQ whose
    /// drain has exited.
    #[cfg(feature = "transport")]
    #[tokio::test]
    async fn place_confirmed_ends_as_its_hold_and_the_dlq_decide() {
        use std::time::Duration;
        use tokio::time::Instant;

        // (scenario, end, entries placed, entries dropped as disabled)
        let rows = [
            ("lands", PlacementEnd::Settled, 2, 0),
            ("disabled", PlacementEnd::Settled, 0, 2),
            ("gives up", PlacementEnd::GaveUp, 0, 0),
            ("abandoned", PlacementEnd::Abandoned, 0, 0),
            ("retries until mended", PlacementEnd::Settled, 2, 0),
            ("closed", PlacementEnd::Closed, 0, 0),
        ];
        for (scenario, want_end, want_placed, want_disabled) in rows {
            let dir = tempfile::tempdir().expect("tempdir");
            let shutdown = CancellationToken::new();
            let dlq = if scenario == "disabled" {
                Dlq::disabled()
            } else {
                spawn_dlq(&tmp_config(dir.path()), &shutdown)
            };
            let entries = || vec![(test_entry("a"), 1_u8), (test_entry("b"), 2)];
            let hold = Instant::now() + Duration::from_secs(10);
            if matches!(scenario, "gives up" | "abandoned" | "retries until mended") {
                break_file_backend(dir.path());
            }
            if scenario == "retries until mended" {
                let path = dir.path().to_path_buf();
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    mend_file_backend(&path);
                });
            }
            if scenario == "closed" {
                dlq.shutdown().await.expect("shutdown");
            }

            let placement = match scenario {
                "gives up" => {
                    let soon = Instant::now() + Duration::from_millis(300);
                    dlq.place_confirmed(entries(), Some(soon), std::future::pending())
                        .await
                }
                "abandoned" => {
                    dlq.place_confirmed(entries(), Some(hold), std::future::ready(()))
                        .await
                }
                _ => {
                    dlq.place_confirmed(entries(), Some(hold), std::future::pending())
                        .await
                }
            };

            let disabled = placement
                .dropped
                .iter()
                .filter(|d| d.reason == DropReason::Disabled)
                .count();
            assert_eq!(placement.end, want_end, "{scenario}");
            assert_eq!(placement.placed.len(), want_placed, "{scenario}");
            assert_eq!(disabled, want_disabled, "{scenario}");
            assert_eq!(placement.dropped.len(), want_disabled, "{scenario}");
            if want_placed > 0 {
                assert_eq!(dlq_lines(dir.path()), want_placed, "{scenario}");
                let tags: Vec<u8> = placement.placed.iter().map(|(_, tag)| *tag).collect();
                assert_eq!(tags, [1, 2], "{scenario}: each entry keeps its tag");
            }
            shutdown.cancel();
        }
    }

    /// Put back the service directory [`break_file_backend`] replaced.
    fn mend_file_backend(dir: &std::path::Path) {
        std::fs::remove_file(dir.join("svc")).expect("remove planted file");
        std::fs::create_dir(dir.join("svc")).expect("recreate dlq dir");
    }

    #[tokio::test]
    async fn a_confirmed_write_no_backend_holds_is_refused_to_its_caller_alone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);
        break_file_backend(dir.path());
        dlq.send(test_entry("theirs")).await.expect("queued");

        let refused = dlq.write_confirmed(vec![test_entry("mine")]).await;
        std::assert_matches!(refused, Err(DlqError::File(_)), "got: {refused:?}");
        assert_eq!(
            dlq.dropped(),
            1,
            "the sent entry is lost, the confirmed one is still its caller's"
        );
        assert!(dlq.flush().await.is_err(), "the sender hears of its loss");
        dlq.flush()
            .await
            .expect("the confirmed write's refusal went to its caller alone");

        mend_file_backend(dir.path());
        // The file backend reopens on a write once its 250 ms backoff has run.
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        dlq.write_confirmed(vec![test_entry("mine")])
            .await
            .expect("the retry lands");
        assert_eq!(dlq_lines(dir.path()), 1);
        assert_eq!(
            dlq.dropped(),
            1,
            "an entry whose retry landed was never dropped"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    async fn another_writers_refusal_never_reaches_a_confirmed_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);
        break_file_backend(dir.path());
        dlq.send(test_entry("queued")).await.expect("queued");
        // The 20 ms tick writes it, and the broken backend refuses it.
        wait_until("tick write refused", || dlq.dropped() >= 1).await;

        mend_file_backend(dir.path());
        // The file backend reopens on a write once its 250 ms backoff has run.
        tokio::time::sleep(std::time::Duration::from_millis(600)).await;
        dlq.write_confirmed(vec![test_entry("mine")])
            .await
            .expect("a backend holds this caller's entry");
        assert_eq!(dlq_lines(dir.path()), 1);
        let flush = dlq.flush().await;
        std::assert_matches!(
            flush,
            Err(DlqError::File(_)),
            "the writer whose entry was refused still hears of it: {flush:?}"
        );
        shutdown.cancel();
    }

    /// Issue #22: a file backend whose writes fail (the read-only-rootfs
    /// shape) must surface the loss in the drop counter, not vanish
    /// behind a startup fallback.
    #[tokio::test]
    async fn failed_writer_surfaces_drop_counter() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);
        break_file_backend(dir.path());

        dlq.send(test_entry("err")).await.expect("queued");
        let flush = dlq.flush().await;
        assert!(flush.is_err(), "flush must surface the drain failure");
        assert!(
            dlq.dropped() >= 1,
            "drop counter must surface the lost entry"
        );

        shutdown.cancel();
    }

    /// Issue #187: a batch the backend refused on a tick write must fail
    /// the flush that covers it, and only that flush.
    #[tokio::test]
    async fn flush_fails_when_a_tick_write_was_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tmp_config(dir.path());
        cfg.batch_size = 1024;
        cfg.flush_interval_ms = 20;
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&cfg, &shutdown);
        break_file_backend(dir.path());

        dlq.send(test_entry("err")).await.expect("queued");
        // batch_size is out of reach, so only the tick can have written it.
        wait_until("tick write refused", || dlq.dropped() >= 1).await;

        let flush = dlq.flush().await;
        std::assert_matches!(flush, Err(DlqError::File(_)), "got: {flush:?}");
        dlq.flush()
            .await
            .expect("a loss is reported by one flush only");
        shutdown.cancel();
    }

    /// Issue #187: a batch the backend refused on a size-triggered write
    /// must fail the flush that covers it.
    #[tokio::test]
    async fn flush_fails_when_a_size_write_was_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tmp_config(dir.path());
        cfg.batch_size = 2;
        cfg.flush_interval_ms = 60_000;
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&cfg, &shutdown);
        break_file_backend(dir.path());

        dlq.send(test_entry("a")).await.expect("queued");
        dlq.send(test_entry("b")).await.expect("queued");
        // The tick is a minute away, so only the size trigger can have written it.
        wait_until("size write refused", || dlq.dropped() >= 2).await;

        let flush = dlq.flush().await;
        std::assert_matches!(flush, Err(DlqError::File(_)), "got: {flush:?}");
        dlq.flush()
            .await
            .expect("a loss is reported by one flush only");
        shutdown.cancel();
    }

    /// Size and tick writes that land must not fail the flush that covers them.
    #[tokio::test]
    async fn flush_is_ok_when_tick_and_size_writes_landed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tmp_config(dir.path());
        cfg.batch_size = 2;
        cfg.flush_interval_ms = 20;
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&cfg, &shutdown);

        for i in 0..3 {
            dlq.send(test_entry(&format!("err_{i}")))
                .await
                .expect("send");
        }
        // Two entries go on the size trigger, the third waits for the tick.
        wait_until("all three entries written", || dlq_lines(dir.path()) == 3).await;

        dlq.flush().await.expect("every write landed");
        assert_eq!(dlq.dropped(), 0);
        shutdown.cancel();
        dlq.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test]
    async fn file_only_writes_and_flushes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);

        for i in 0..5 {
            dlq.send(test_entry(&format!("err_{i}")))
                .await
                .expect("send");
        }
        dlq.flush().await.expect("flush");

        assert_eq!(dlq_lines(dir.path()), 5);

        shutdown.cancel();
        dlq.shutdown().await.expect("clean shutdown");
    }

    #[tokio::test]
    async fn try_send_returns_queue_full_when_saturated() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tmp_config(dir.path());
        cfg.queue_capacity = 2;
        cfg.batch_size = 1024;
        cfg.flush_interval_ms = 60_000; // drain rarely fires
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&cfg, &shutdown);

        let mut full_count = 0;
        for i in 0..50 {
            if let Err(DlqError::QueueFull) = dlq.try_send(test_entry(&format!("err_{i}"))) {
                full_count += 1;
            }
        }
        assert!(full_count > 0, "expected at least one QueueFull");
        shutdown.cancel();
    }

    /// Keeps every counter written on the thread it is the local recorder of.
    #[derive(Default)]
    struct Counters(std::sync::Mutex<Vec<(::metrics::Key, Arc<AtomicU64>)>>);

    impl Counters {
        /// The value of the `name` series carrying exactly `labels`.
        fn value(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
            let held = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            held.iter()
                .filter(|(key, _)| {
                    key.name() == name
                        && key.labels().count() == labels.len()
                        && labels
                            .iter()
                            .all(|(k, v)| key.labels().any(|l| l.key() == *k && l.value() == *v))
                })
                .map(|(_, cell)| cell.load(Ordering::Relaxed))
                .sum()
        }

        /// Every value of the `name` series, whatever its labels.
        fn total(&self, name: &str) -> u64 {
            let held = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            held.iter()
                .filter(|(key, _)| key.name() == name)
                .map(|(_, cell)| cell.load(Ordering::Relaxed))
                .sum()
        }
    }

    impl ::metrics::Recorder for Counters {
        fn describe_counter(
            &self,
            _: ::metrics::KeyName,
            _: Option<::metrics::Unit>,
            _: ::metrics::SharedString,
        ) {
        }
        fn describe_gauge(
            &self,
            _: ::metrics::KeyName,
            _: Option<::metrics::Unit>,
            _: ::metrics::SharedString,
        ) {
        }
        fn describe_histogram(
            &self,
            _: ::metrics::KeyName,
            _: Option<::metrics::Unit>,
            _: ::metrics::SharedString,
        ) {
        }

        fn register_counter(
            &self,
            key: &::metrics::Key,
            _: &::metrics::Metadata<'_>,
        ) -> ::metrics::Counter {
            let mut held = self
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some((_, cell)) = held.iter().find(|(k, _)| k == key) {
                return ::metrics::Counter::from_arc(Arc::clone(cell));
            }
            let cell = Arc::new(AtomicU64::new(0));
            held.push((key.clone(), Arc::clone(&cell)));
            ::metrics::Counter::from_arc(cell)
        }

        fn register_gauge(
            &self,
            _: &::metrics::Key,
            _: &::metrics::Metadata<'_>,
        ) -> ::metrics::Gauge {
            ::metrics::Gauge::noop()
        }

        fn register_histogram(
            &self,
            _: &::metrics::Key,
            _: &::metrics::Metadata<'_>,
        ) -> ::metrics::Histogram {
            ::metrics::Histogram::noop()
        }
    }

    /// A full queue counts its refusals under the `reason` label every other
    /// DLQ drop carries, so `dlq_dropped_total` never splits into an
    /// unlabelled series beside the labelled ones.
    #[tokio::test]
    async fn a_full_queue_counts_its_refusals_as_overflow() {
        let counters = Counters::default();
        let _local = ::metrics::set_default_local_recorder(&counters);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut cfg = tmp_config(dir.path());
        cfg.queue_capacity = 2;
        cfg.batch_size = 1024;
        cfg.flush_interval_ms = 60_000;
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&cfg, &shutdown);

        let mut full_count = 0;
        for i in 0..50 {
            if let Err(DlqError::QueueFull) = dlq.try_send(test_entry(&format!("err_{i}"))) {
                full_count += 1;
            }
        }

        assert!(full_count > 0, "expected at least one QueueFull");
        let overflow = [("reason", "overflow")];
        assert_eq!(counters.value("dlq_dropped_total", &overflow), full_count);
        assert_eq!(
            counters.total("dlq_dropped_total"),
            full_count,
            "no series without the reason label"
        );
        shutdown.cancel();
    }

    /// `file-rotate` drops a write to a file it could not open and reports
    /// `Ok`; the loss must still reach `flush()` and `dropped()`.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_write_to_a_dlq_file_it_cannot_open_is_counted_lost() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("svc/dlq.ndjson");
        std::fs::create_dir(dir.path().join("svc")).expect("create dir");
        std::fs::write(&file, b"").expect("create file");
        std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o400)).expect("chmod");
        if std::fs::OpenOptions::new().append(true).open(&file).is_ok() {
            eprintln!("skipping: this process writes files regardless of their mode");
            return;
        }
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);

        dlq.send(test_entry("err")).await.expect("queued");
        let flush = dlq.flush().await;
        assert!(flush.is_err(), "the write reached no file: {flush:?}");
        assert_eq!(dlq.dropped(), 1);
        assert_eq!(dlq_lines(dir.path()), 0);
        shutdown.cancel();
    }

    /// The Kafka backend against a broker that never acks an entry.
    #[cfg(feature = "dlq-kafka")]
    mod no_broker {
        use super::*;
        use crate::dlq::config::{DlqRouting, KafkaDlqConfig};
        use crate::dlq::kafka::unreachable_broker;

        /// Kafka alone, with only the barrier and shutdown writing.
        fn kafka_only(send_timeout_ms: u64) -> DlqConfig {
            DlqConfig {
                mode: DlqMode::KafkaOnly,
                queue_capacity: 1024,
                batch_size: 1024,
                flush_interval_ms: 600_000,
                file: FileDlqConfig {
                    enabled: false,
                    ..FileDlqConfig::default()
                },
                kafka: KafkaDlqConfig {
                    enabled: true,
                    routing: DlqRouting::Common,
                    common_topic: Some("dlq.unreachable".to_string()),
                    send_timeout_ms,
                    ..KafkaDlqConfig::default()
                },
                ..DlqConfig::default()
            }
        }

        fn spawn(send_timeout_ms: u64) -> Dlq {
            Dlq::spawn(
                &kafka_only(send_timeout_ms),
                "svc",
                Some(&unreachable_broker()),
                CancellationToken::new(),
            )
            .expect("spawn")
        }

        /// Shutdown drops the producer, which discards what it holds. What no
        /// broker acked by then must be counted, not lost silently.
        #[tokio::test]
        async fn shutdown_counts_the_entries_no_broker_acked() {
            let dlq = spawn(300);
            for i in 0..3 {
                dlq.send(test_entry(&format!("err_{i}")))
                    .await
                    .expect("queued");
            }
            dlq.shutdown().await.expect("shutdown");
            assert_eq!(dlq.dropped(), 3, "every unacked entry counted");
        }

        /// Only an entry every backend would refuse is refused: Kafka alone
        /// refuses one over its ceiling, and a file backend beside it takes it.
        #[tokio::test]
        async fn an_entry_over_the_only_backends_ceiling_is_refused() {
            let mut kafka = unreachable_broker();
            // librdkafka's own default.
            kafka.sizing.producer.message_max_bytes = Some(1_000_000);
            // Within the ceiling as bytes, over it once base64 grows the binary payload by a third.
            let over = DlqEntry::new("svc", "err", vec![0xff; 800_000]);
            let under = DlqEntry::new("svc", "err", vec![b'x'; 100]);
            // Under the default cap, over the ceiling once `_tags` is copied beside it.
            let heavy = DlqEntry::new(
                "svc",
                "err",
                format!(r#"{{"_org_id":"acme","_tags":"{}"}}"#, "x".repeat(520_000)).into_bytes(),
            );

            let alone = Dlq::spawn(
                &kafka_only(300),
                "svc",
                Some(&kafka),
                CancellationToken::new(),
            )
            .expect("spawn");
            let refused = alone.refusal(&over);
            std::assert_matches!(
                    refused,
                    Some(crate::transport::DeadLetterReason::TooLarge { bytes, limit })
                        if limit == 1_000_000 - 128 && bytes > limit,
                "base64 grows the payload past the ceiling: {refused:?}");
            assert_eq!(alone.refusal(&under), None);

            let dir = tempfile::tempdir().expect("tempdir");
            let mut both = kafka_only(300);
            both.mode = DlqMode::Cascade;
            both.file = tmp_config(dir.path()).file;
            let cascade =
                Dlq::spawn(&both, "svc", Some(&kafka), CancellationToken::new()).expect("spawn");
            assert_eq!(
                cascade.refusal(&over),
                None,
                "the file backend takes what Kafka refuses"
            );
            assert_eq!(Dlq::disabled().refusal(&over), None);
            assert_eq!(
                alone.refusal(&alone.cap(over)),
                None,
                "the default payload cap brings it under the ceiling"
            );
            assert!(
                alone.refusal(&heavy).is_some(),
                "the copied header doubles it"
            );
            let capped = alone.cap(heavy);
            assert_eq!(
                alone.refusal(&capped),
                None,
                "the cap leaves the header copy out"
            );
            let written = serde_json::to_value(&capped).expect("json");
            assert_eq!(written["header_dropped"], serde_json::json!(["_tags"]));
            assert!(written.get("_json").is_some() && written.get("truncated").is_none());
        }

        /// An entry no backend can hold is dropped before the write, and stays
        /// dropped when the write for the rest runs to the deadline.
        #[tokio::test]
        async fn place_confirmed_drops_the_too_large_and_keeps_them_when_it_gives_up() {
            use std::time::Duration;

            let mut kafka = unreachable_broker();
            kafka.sizing.producer.message_max_bytes = Some(2_000);
            let dlq = Dlq::spawn(
                &kafka_only(300),
                "svc",
                Some(&kafka),
                CancellationToken::new(),
            )
            .expect("spawn");
            let big = || DlqEntry::new("svc", "err", vec![b'x'; 4_000]);
            let small = || DlqEntry::new("svc", "err", vec![b'x'; 100]);

            let only_big = dlq
                .place_confirmed(vec![(big(), 1)], None, std::future::pending())
                .await;
            assert_eq!(only_big.end, PlacementEnd::Settled);
            assert!(only_big.placed.is_empty());
            assert_eq!(
                only_big
                    .dropped
                    .iter()
                    .map(|d| (d.tag, d.reason))
                    .collect::<Vec<_>>(),
                [(1, DropReason::TooLarge)]
            );

            let hold = tokio::time::Instant::now() + Duration::from_millis(600);
            let both = dlq
                .place_confirmed(
                    vec![(big(), 1), (small(), 2)],
                    Some(hold),
                    std::future::pending(),
                )
                .await;
            assert_eq!(
                both.end,
                PlacementEnd::GaveUp,
                "no broker holds the small one"
            );
            assert_eq!(both.dropped.len(), 1, "the large one is still dropped");
            assert!(both.placed.is_empty());
        }

        /// `screen` caps each entry before judging it and keeps each tag with
        /// its entry.
        #[tokio::test]
        async fn screen_caps_then_splits_on_refusal() {
            let spawn_with_ceiling = |max: i32| {
                let mut kafka = unreachable_broker();
                kafka.sizing.producer.message_max_bytes = Some(max);
                Dlq::spawn(
                    &kafka_only(300),
                    "svc",
                    Some(&kafka),
                    CancellationToken::new(),
                )
                .expect("spawn")
            };
            let entries = || {
                vec![
                    // Over a 1 MB ceiling as written, under it once capped.
                    (DlqEntry::new("svc", "err", vec![0xff; 800_000]), 1),
                    (DlqEntry::new("svc", "err", vec![b'x'; 100]), 2),
                    (DlqEntry::new("svc", "err", vec![b'x'; 4_000]), 3),
                ]
            };
            let tags = |s: &Screened<i32>| -> (Vec<i32>, Vec<i32>) {
                (
                    s.writable.iter().map(|(_, t)| *t).collect(),
                    s.refused.iter().map(|r| r.tag).collect(),
                )
            };

            let roomy = spawn_with_ceiling(1_000_000).screen(entries());
            assert_eq!(tags(&roomy), (vec![1, 2, 3], vec![]));
            assert!(
                roomy.writable[0].0.payload.len() < 800_000,
                "writable entries come back capped"
            );

            let tight = spawn_with_ceiling(2_000).screen(entries());
            assert_eq!(tags(&tight), (vec![2], vec![1, 3]));
            assert!(tight.refused.iter().all(|r| matches!(
                r.reason,
                crate::transport::DeadLetterReason::TooLarge { limit, .. } if limit == 2_000 - 128
            )));

            let off = Dlq::disabled().screen(entries());
            assert_eq!(tags(&off), (vec![1, 2, 3], vec![]));
        }

        #[tokio::test]
        async fn a_kafka_loss_fails_the_flush_as_a_kafka_error() {
            let dlq = spawn(300);
            dlq.send(test_entry("err")).await.expect("queued");
            let flush = dlq.flush().await;
            std::assert_matches!(flush, Err(DlqError::Kafka(_)), "got: {flush:?}");
            assert_eq!(dlq.dropped(), 1);
            dlq.shutdown().await.expect("shutdown");
        }

        /// Kafka first and the file backend after it, the cascade default.
        fn cascade_to(dir: &std::path::Path) -> DlqConfig {
            DlqConfig {
                mode: DlqMode::Cascade,
                file: tmp_config(dir).file,
                ..kafka_only(300)
            }
        }

        fn spawn_cascade(dir: &std::path::Path, kafka: &crate::transport::KafkaConfig) -> Dlq {
            Dlq::spawn(
                &cascade_to(dir),
                "svc",
                Some(kafka),
                CancellationToken::new(),
            )
            .expect("spawn")
        }

        /// A file backend that cannot start (its directory is a file here, as
        /// it is unwritable on a read-only root filesystem) is dropped, and the
        /// cascade runs on Kafka.
        #[tokio::test]
        async fn a_cascade_runs_on_kafka_when_its_file_backend_cannot_start() {
            let dir = tempfile::tempdir().expect("tempdir");
            std::fs::write(dir.path().join("svc"), b"not a directory").expect("plant file");
            let dlq = spawn_cascade(dir.path(), &unreachable_broker());
            assert!(dlq.is_enabled(), "the Kafka backend still runs");
            dlq.shutdown().await.expect("shutdown");
        }

        const FALLTHROUGH: &str = "dlq_cascade_fallthrough_total";

        /// Issue #213: the broker never acks, so every entry goes on to the file
        /// backend, none is lost, and the fallthrough counter counts each one.
        /// The drain runs on this current-thread runtime, so the local recorder
        /// sees its counters.
        #[tokio::test]
        async fn cascade_lands_what_an_unreachable_broker_never_acks_in_the_file() {
            let counters = Counters::default();
            let _local = ::metrics::set_default_local_recorder(&counters);
            let dir = tempfile::tempdir().expect("tempdir");
            let dlq = spawn_cascade(dir.path(), &unreachable_broker());
            for i in 0..5 {
                dlq.send(test_entry(&format!("err_{i}")))
                    .await
                    .expect("queued");
            }

            dlq.flush()
                .await
                .expect("the file backend holds what the broker never acked");

            let mut landed = file_reasons(dir.path());
            landed.sort();
            assert_eq!(landed, ["err_0", "err_1", "err_2", "err_3", "err_4"]);
            assert_eq!(dlq.dropped(), 0, "nothing was lost");
            let labels = [("from", "kafka"), ("to", "file"), ("reason", "ack_timeout")];
            assert_eq!(counters.value(FALLTHROUGH, &labels), 5);
            assert_eq!(counters.total(FALLTHROUGH), 5, "no other fallthrough");
            assert_eq!(counters.total("dlq_dropped_total"), 0);

            dlq.shutdown().await.expect("shutdown");
            assert_eq!(dlq.dropped(), 0, "the shutdown found nothing left to lose");
            assert_eq!(dlq_lines(dir.path()), 5, "each entry landed once");
        }

        /// A confirmed write is `Ok` once the file backend holds what the broker
        /// never acked, and `Err` when the file refuses it too, so a caller
        /// holding a source acknowledgement retries only a real loss.
        #[tokio::test]
        async fn a_confirmed_write_holds_once_the_file_takes_what_kafka_never_delivered() {
            let dir = tempfile::tempdir().expect("tempdir");
            let dlq = spawn_cascade(dir.path(), &unreachable_broker());

            dlq.write_confirmed(vec![test_entry("held")])
                .await
                .expect("the file backend holds it");
            assert_eq!(file_reasons(dir.path()), ["held"]);
            assert_eq!(dlq.dropped(), 0);

            break_file_backend(dir.path());
            let refused = dlq.write_confirmed(vec![test_entry("nowhere")]).await;
            std::assert_matches!(
                refused,
                Err(DlqError::File(_)),
                "no backend holds it: {refused:?}"
            );
            assert_eq!(dlq.dropped(), 0, "the refused entry is still its caller's");
            dlq.shutdown().await.expect("shutdown");
        }

        /// With no flush at all, the shutdown still hands the file backend what
        /// the broker never acked before it drops the producer.
        #[tokio::test]
        async fn shutdown_lands_what_an_unreachable_broker_never_acked_in_the_file() {
            let dir = tempfile::tempdir().expect("tempdir");
            let dlq = spawn_cascade(dir.path(), &unreachable_broker());
            for i in 0..3 {
                dlq.send(test_entry(&format!("err_{i}")))
                    .await
                    .expect("queued");
            }

            dlq.shutdown().await.expect("shutdown");

            assert_eq!(dlq.dropped(), 0);
            assert_eq!(dlq_lines(dir.path()), 3);
        }

        /// An entry the producer refuses to queue and entries the broker never
        /// acks both fall through to the file, each counted under its reason.
        #[tokio::test]
        async fn the_fallthrough_counter_names_why_each_entry_fell_through() {
            let counters = Counters::default();
            let _local = ::metrics::set_default_local_recorder(&counters);
            let dir = tempfile::tempdir().expect("tempdir");
            let mut kafka = unreachable_broker();
            kafka.sizing.producer.message_max_bytes = Some(262_144);
            let dlq = spawn_cascade(dir.path(), &kafka);

            dlq.send(test_entry("queued")).await.expect("queued");
            // Over the producer's ceiling.
            dlq.send(DlqEntry::new("svc", "oversize", vec![b'x'; 300_000]))
                .await
                .expect("queued");
            dlq.send(test_entry("after")).await.expect("queued");
            dlq.flush().await.expect("the file backend holds all three");

            let mut landed = file_reasons(dir.path());
            landed.sort();
            assert_eq!(landed, ["after", "oversize", "queued"]);
            assert_eq!(dlq.dropped(), 0);
            let refused = [
                ("from", "kafka"),
                ("to", "file"),
                ("reason", "write_refused"),
            ];
            let unacked = [("from", "kafka"), ("to", "file"), ("reason", "ack_timeout")];
            assert_eq!(
                counters.value(FALLTHROUGH, &refused),
                2,
                "the oversize entry and the one after it were never queued"
            );
            assert_eq!(counters.value(FALLTHROUGH, &unacked), 1);
            dlq.shutdown().await.expect("shutdown");
        }
    }

    #[tokio::test]
    async fn dlq_clone_shares_state() {
        let dir = tempfile::tempdir().expect("tempdir");
        let shutdown = CancellationToken::new();
        let dlq = spawn_dlq(&tmp_config(dir.path()), &shutdown);

        let dlq2 = dlq.clone();
        dlq.send(test_entry("a")).await.expect("send a");
        dlq2.send(test_entry("b")).await.expect("send b");
        dlq.flush().await.expect("flush");

        assert_eq!(dlq_lines(dir.path()), 2);

        shutdown.cancel();
        dlq.shutdown().await.expect("shutdown");
    }
}
