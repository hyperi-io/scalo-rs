// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/acks.rs
// Purpose:   Kafka source acknowledgement state: config, arming, held offsets
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Kafka's side of the at-least-once acknowledgement contract.
//!
//! A Kafka commit is cumulative: committing offset N for a partition says every
//! offset below N is done. Releases can arrive out of order -- a hand-rolled
//! loop may hold several blocks at once -- so once armed, the transport records
//! every offset `recv` hands out and commits each partition only up to its
//! lowest offset not yet released. An offset released `Errored` stays held, so
//! the commit never passes it: it is read again after a restart or rebalance.
//!
//! A partition a rebalance takes away is its next owner's to commit. From the
//! revoke until an assignment gives it back, nothing of it is held or
//! committed here. Each revoke, assign and consumer rebuild starts a new
//! assignment of the partition, and every token records the assignment that
//! read it, so a release from an older one commits and withholds nothing,
//! whichever copy of an offset is released first.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

use crate::transport::ack::{AckControl, AckKind, AcknowledgementsConfig, HeldAcks, HeldSource};
use crate::transport::finalizer::DeliveryStatus;

use super::KafkaToken;
use super::metrics::Rebalanced;

/// A partition, keyed as the tokens carry it.
type PartitionKey = (Arc<str>, i32);

/// A set of offsets, kept as half-open ranges that neither overlap nor touch, the
/// end of each by its start. Taking one out of millions costs a lookup, whatever
/// order they go in.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Offsets {
    ranges: BTreeMap<i64, i64>,
    len: u64,
}

/// The count of offsets in `start..end`.
fn span_len(start: i64, end: i64) -> u64 {
    u64::try_from(end.saturating_sub(start)).unwrap_or(0)
}

impl Offsets {
    fn len(&self) -> u64 {
        self.len
    }

    fn is_empty(&self) -> bool {
        self.ranges.is_empty()
    }

    fn first(&self) -> Option<i64> {
        self.ranges.first_key_value().map(|(&start, _)| start)
    }

    /// Add `start..end`, which starts at or above every offset in the set.
    fn push(&mut self, start: i64, end: i64) {
        if start >= end {
            return;
        }
        match self.ranges.last_entry() {
            Some(mut last) if *last.get() == start => *last.get_mut() = end,
            _ => drop(self.ranges.insert(start, end)),
        }
        self.len += span_len(start, end);
    }

    /// The last range that starts below `end`.
    fn before(&self, end: i64) -> Option<(i64, i64)> {
        let (&from, &to) = self.ranges.range(..end).next_back()?;
        Some((from, to))
    }

    fn contains(&self, offset: i64) -> bool {
        self.before(offset + 1).is_some_and(|(_, to)| to > offset)
    }

    /// Add `offset`. `true` when it was not in the set.
    fn insert(&mut self, offset: i64) -> bool {
        let below = self.before(offset + 1);
        if below.is_some_and(|(_, to)| to > offset) {
            return false;
        }
        let start = below
            .filter(|&(_, to)| to == offset)
            .map_or(offset, |(from, _)| from);
        let end = self.ranges.remove(&(offset + 1)).unwrap_or(offset + 1);
        self.ranges.insert(start, end);
        self.len += 1;
        true
    }

    /// Take out every offset in `start..end`.
    fn remove(&mut self, start: i64, end: i64) {
        while let Some((from, to)) = self.before(end).filter(|&(_, to)| to > start) {
            if from < start {
                self.ranges.insert(from, start);
            } else {
                self.ranges.remove(&from);
            }
            if to > end {
                self.ranges.insert(end, to);
            }
            self.len -= span_len(from.max(start), to.min(end));
        }
    }
}

/// Offsets of one partition that `recv` handed out across one or more
/// receives, each one starting at or above where the one before it ended.
#[derive(Debug)]
struct Run {
    start: i64,
    /// One past the last offset handed out.
    end: i64,
    /// Offsets in `start..end` no receive handed out: compaction and
    /// transaction markers leave them.
    gaps: Offsets,
    unreleased: Offsets,
    /// Offsets released `Errored` and not released since, all unreleased.
    withheld: Offsets,
    /// Payload bytes of the offsets in `start..end` outside `gaps`.
    bytes: u64,
    /// When the receive that handed out `start` arrived.
    received: Instant,
    /// Each later receive taken into the run: its first offset less `start`,
    /// and the milliseconds it arrived after `received`.
    merged: Vec<(u32, u32)>,
}

impl Run {
    /// One receive's offsets of one partition, ascending and distinct, with
    /// their payload bytes. `None` when there are none.
    fn new(offsets: &[i64], bytes: u64, received: Instant) -> Option<Self> {
        let (&first, &last) = (offsets.first()?, offsets.last()?);
        let mut run = Self {
            start: first,
            end: last + 1,
            gaps: Offsets::default(),
            unreleased: Offsets::default(),
            withheld: Offsets::default(),
            bytes,
            received,
            merged: Vec::new(),
        };
        let mut from = first;
        for pair in offsets.windows(2) {
            if pair[1] != pair[0] + 1 {
                run.unreleased.push(from, pair[0] + 1);
                run.gaps.push(pair[0] + 1, pair[1]);
                from = pair[1];
            }
        }
        run.unreleased.push(from, last + 1);
        Some(run)
    }

    fn first(&self) -> i64 {
        self.start
    }

    fn last(&self) -> i64 {
        self.end - 1
    }

    /// Offsets in `start..end` a receive handed out.
    fn handed_out(&self) -> u64 {
        span_len(self.start, self.end) - self.gaps.len()
    }

    /// The payload bytes still held, as the unreleased share of the run's.
    fn unreleased_bytes(&self) -> u64 {
        let (held, all) = (self.unreleased.len(), self.handed_out());
        if held == all {
            return self.bytes;
        }
        share(self.bytes, held, all)
    }

    /// When the receive that handed out `offset` arrived.
    fn received_at(&self, offset: i64) -> Instant {
        let after = self
            .merged
            .partition_point(|&(from, _)| self.start + i64::from(from) <= offset);
        match after.checked_sub(1).map(|at| self.merged[at].1) {
            Some(ms) => self.received + std::time::Duration::from_millis(u64::from(ms)),
            None => self.received,
        }
    }

    fn release(&mut self, start: i64, end: i64) {
        self.unreleased.remove(start, end);
        self.withheld.remove(start, end);
    }

    /// Mark `offset` released `Errored`: it stays held.
    fn withhold(&mut self, offset: i64) {
        if self.unreleased.contains(offset) {
            self.withheld.insert(offset);
        }
    }

    fn first_unreleased(&self) -> Option<i64> {
        self.unreleased.first()
    }

    /// Drop every offset at or above `from`.
    fn truncate_from(&mut self, from: i64) {
        if from >= self.end {
            return;
        }
        let before = self.handed_out();
        self.end = from.max(self.start);
        for offsets in [&mut self.gaps, &mut self.unreleased, &mut self.withheld] {
            offsets.remove(from, i64::MAX);
        }
        self.bytes = share(self.bytes, self.handed_out(), before);
        let start = self.start;
        self.merged
            .retain(|&(first, _)| start + i64::from(first) < from);
    }

    /// Drop the released offsets below the first unreleased one, so a run
    /// that keeps taking receives holds no more than what is unreleased.
    fn trim_released(&mut self) {
        let Some(first) = self.first_unreleased().filter(|&f| f > self.start) else {
            return;
        };
        let before = self.handed_out();
        let received = self.received_at(first);
        let cut = first - self.start;
        let gone = self
            .merged
            .partition_point(|&(from, _)| i64::from(from) <= cut);
        let base_ms = gone.checked_sub(1).map_or_default(|at| self.merged[at].1);
        self.merged.drain(..gone);
        for (from, ms) in &mut self.merged {
            *from = u32::try_from(i64::from(*from) - cut).unwrap_or(u32::MAX);
            *ms -= base_ms;
        }
        self.gaps.remove(i64::MIN, first);
        self.start = first;
        self.received = received;
        self.bytes = share(self.bytes, self.handed_out(), before);
    }

    /// Take `next`, which starts at or above this run's end, into this run.
    /// `Err` gives it back when its start or arrival is past what `merged`
    /// can record.
    fn absorb(&mut self, next: Self) -> Result<(), Self> {
        self.trim_released();
        let from = u32::try_from(next.start - self.start);
        let ms = u32::try_from(
            next.received
                .saturating_duration_since(self.received)
                .as_millis(),
        );
        let (Ok(from), Ok(ms)) = (from, ms) else {
            return Err(next);
        };
        self.gaps.push(self.end, next.start);
        for (&start, &end) in &next.gaps.ranges {
            self.gaps.push(start, end);
        }
        for (&start, &end) in &next.unreleased.ranges {
            self.unreleased.push(start, end);
        }
        self.end = next.end;
        self.bytes = self.bytes.saturating_add(next.bytes);
        self.merged.push((from, ms));
        Ok(())
    }
}

/// `total` times `part` over `whole`, rounded down: 0 when `whole` is 0.
fn share(total: u64, part: u64, whole: u64) -> u64 {
    if whole == 0 {
        return 0;
    }
    u64::try_from(u128::from(total) * u128::from(part) / u128::from(whole)).unwrap_or(u64::MAX)
}

/// Held offsets of one partition, and where its commit stands.
#[derive(Debug, Default)]
struct PartitionHold {
    runs: VecDeque<Run>,
    /// Highest offset released, held here or not.
    highest_released: Option<i64>,
    /// The next-to-read offset last committed. Commits never go below it.
    committed_next: Option<i64>,
    /// Revoked and not assigned again: nothing is held or committed for it.
    unowned: bool,
    /// Revokes, assigns and rebuilds that started a new assignment of it.
    resets: u64,
}

impl PartitionHold {
    /// The current assignment, which every token read under it records:
    /// above [`KafkaToken::RETIRED_ASSIGNMENT`] and below
    /// [`KafkaToken::ANY_ASSIGNMENT`].
    fn assignment(&self) -> u64 {
        self.resets.saturating_add(1)
    }

    /// Whether `token` was read under an assignment before the current one.
    fn is_older(&self, token: &KafkaToken) -> bool {
        token.assignment < self.assignment()
    }

    /// Start a new assignment: nothing of the old one is held, and its next
    /// owner, this member or another, reads again from the committed offset.
    fn reset(&mut self, unowned: bool) {
        *self = Self {
            unowned,
            resets: self.resets.saturating_add(1),
            ..Self::default()
        };
    }

    /// Record a run `recv` handed out. A run that starts at or below an offset
    /// already held means the consumer read again from there, so the held
    /// offsets from there on are replaced. One that starts at or above the
    /// last run's end is taken into that run.
    fn register(&mut self, run: Run) {
        let first = run.first();
        // The consumer reads from its committed offset, so nothing below the
        // first offset handed out needs committing.
        self.committed_next.get_or_insert(first);
        while self.runs.back().is_some_and(|r| r.first() >= first) {
            self.runs.pop_back();
        }
        if let Some(back) = self.runs.back_mut()
            && back.last() >= first
        {
            back.truncate_from(first);
        }
        // A released run tells the commit nothing.
        if self.runs.back().is_some_and(|r| r.unreleased.is_empty()) {
            self.runs.pop_back();
        }
        let run = match self.runs.back_mut() {
            Some(back) => back.absorb(run).err(),
            None => Some(run),
        };
        self.runs.extend(run);
    }

    /// The held runs with an offset in `start..end`. Runs are sorted and don't
    /// overlap.
    fn runs_in(&mut self, start: i64, end: i64) -> impl Iterator<Item = &mut Run> {
        let at = self.runs.partition_point(|r| r.last() < start);
        let runs = self.runs.range_mut(at..);
        runs.take_while(move |r| r.first() < end)
    }

    /// Release `start..end`, and return when the oldest of those held arrived.
    fn release(&mut self, start: i64, end: i64) -> Option<Instant> {
        self.highest_released = self.highest_released.max(Some(end - 1));
        let mut oldest = None;
        for run in self.runs_in(start, end) {
            // Later offsets arrived later.
            oldest = oldest.or(Some(run.received_at(start.max(run.first()))));
            run.release(start, end);
        }
        oldest
    }

    /// The next-to-read offset every held offset below has been released
    /// for, when it is past the last commit.
    fn commit_target(&mut self) -> Option<i64> {
        while self.runs.front().is_some_and(|r| r.unreleased.is_empty()) {
            self.runs.pop_front();
        }
        let target = match self.runs.front() {
            Some(front) => front.first_unreleased()?,
            None => self.highest_released? + 1,
        };
        (self.committed_next.is_none_or(|c| target > c)).then_some(target)
    }
}

/// Tokens released under one lock. A receive, and the worker's other tasks, have
/// a turn after each lot.
const RELEASED_AT_ONCE: usize = 4096;

/// The acknowledgement state a [`KafkaTransport`](super::KafkaTransport) holds.
#[derive(Debug, Default)]
pub(super) struct KafkaAcks {
    config: parking_lot::Mutex<AcknowledgementsConfig>,
    armed: AtomicBool,
    partitions: parking_lot::Mutex<HashMap<PartitionKey, PartitionHold>>,
    /// Serialises commits so a lower target never lands after a higher one.
    commit_serial: tokio::sync::Mutex<()>,
}

impl KafkaAcks {
    /// An empty ledger, counted in the held gauges.
    pub(super) fn shared() -> Arc<Self> {
        let acks = Arc::new(Self::default());
        crate::transport::ack::register_held(&acks);
        acks
    }

    pub(super) fn set_config(&self, config: AcknowledgementsConfig) {
        *self.config.lock() = config;
    }

    pub(super) fn config(&self) -> AcknowledgementsConfig {
        *self.config.lock()
    }

    /// Record in each of `tokens` its partition's current assignment. Call it
    /// after [`rebalanced`](Self::rebalanced) applies the poll's changes and
    /// before the records are handed out.
    pub(super) fn stamp<'t>(&self, tokens: impl IntoIterator<Item = &'t mut KafkaToken>) {
        let partitions = self.partitions.lock();
        // A poll returns each partition's records together, so one lookup a run.
        let mut last: Option<(PartitionKey, u64)> = None;
        for token in tokens {
            let assignment = match &last {
                Some(((topic, partition), assignment))
                    if *partition == token.partition && *topic == token.topic =>
                {
                    *assignment
                }
                _ => {
                    let key = (Arc::clone(&token.topic), token.partition);
                    let assignment = partitions.get(&key).map_or_else(
                        || PartitionHold::default().assignment(),
                        PartitionHold::assignment,
                    );
                    last = Some((key, assignment));
                    assignment
                }
            };
            token.assignment = assignment;
        }
    }

    /// Hold the offsets of one `recv`: `(token, payload bytes)` per record.
    pub(super) fn register<'t>(&self, handed_out: impl IntoIterator<Item = (&'t KafkaToken, u64)>) {
        let now = Instant::now();
        let mut by_partition: HashMap<PartitionKey, Vec<(i64, u64)>> = HashMap::new();
        for (token, bytes) in handed_out {
            by_partition
                .entry((Arc::clone(&token.topic), token.partition))
                .or_default()
                .push((token.offset, bytes));
        }
        if by_partition.is_empty() {
            return;
        }
        let mut partitions = self.partitions.lock();
        for (key, mut held) in by_partition {
            held.sort_unstable_by_key(|&(offset, _)| offset);
            held.dedup_by_key(|&mut (offset, _)| offset);
            let hold = partitions.entry(key).or_default();
            // A partition this member lost holds nothing: its next owner reads it.
            if hold.unowned {
                continue;
            }
            let bytes = held.iter().map(|&(_, bytes)| bytes).sum();
            let offsets: Vec<i64> = held.into_iter().map(|(offset, _)| offset).collect();
            if let Some(run) = Run::new(&offsets, bytes, now) {
                hold.register(run);
            }
        }
    }

    /// Wait for any commit in progress. Hold the guard across the next commit.
    pub(super) async fn serialise_commit(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.commit_serial.lock().await
    }

    /// Release `tokens` and return the next-to-read offset each partition may
    /// now commit to. A rebalance between two slices voids the partition's old
    /// offsets, so what to commit is worked out after the last.
    pub(super) async fn release(
        &self,
        tokens: &[KafkaToken],
        outcome: DeliveryStatus,
    ) -> Vec<(PartitionKey, i64)> {
        let mut touched = BTreeSet::new();
        for some in tokens.chunks(RELEASED_AT_ONCE) {
            self.release_some(some, outcome, &mut touched);
            if some.len() == RELEASED_AT_ONCE {
                tokio::task::yield_now().await;
            }
        }
        let mut partitions = self.partitions.lock();
        touched
            .into_iter()
            .filter_map(|key| {
                let target = partitions.get_mut(&key)?.commit_target()?;
                Some((key, target))
            })
            .collect()
    }

    #[cfg(test)]
    pub(super) fn release_now(
        &self,
        tokens: &[KafkaToken],
        outcome: DeliveryStatus,
    ) -> Vec<(PartitionKey, i64)> {
        let mut release = std::pin::pin!(self.release(tokens, outcome));
        let mut context = std::task::Context::from_waker(std::task::Waker::noop());
        loop {
            if let std::task::Poll::Ready(targets) = release.as_mut().poll(&mut context) {
                return targets;
            }
        }
    }

    /// Release `tokens`, adding their partitions to `touched`.
    fn release_some(
        &self,
        tokens: &[KafkaToken],
        outcome: DeliveryStatus,
        touched: &mut BTreeSet<PartitionKey>,
    ) {
        let mut partitions = self.partitions.lock();
        let mut oldest: Option<Instant> = None;
        for tokens in tokens.chunk_by(|a, b| a.partition == b.partition && a.topic == b.topic) {
            let key = (Arc::clone(&tokens[0].topic), tokens[0].partition);
            let hold = partitions.entry(key.clone()).or_default();
            // Offsets in a row go in one step.
            let in_a_row = |a: &KafkaToken, b: &KafkaToken| {
                a.offset + 1 == b.offset && a.assignment == b.assignment
            };
            let mut is_touched = false;
            for row in tokens.chunk_by(in_a_row) {
                // A lost partition commits nothing, nor a copy an older assignment read.
                if hold.unowned || hold.is_older(&row[0]) {
                    continue;
                }
                let received = hold.release(row[0].offset, row[row.len() - 1].offset + 1);
                oldest = [oldest, received].into_iter().flatten().min();
                is_touched = true;
            }
            if is_touched {
                touched.insert(key);
            }
        }
        drop(partitions);
        Self::note_released(tokens.len(), outcome, oldest);
    }

    /// Record an `Errored` release: the offsets stay held. It never waits, because
    /// an abandoned block's release is polled once.
    pub(super) fn withhold(&self, tokens: &[KafkaToken]) {
        for some in tokens.chunks(RELEASED_AT_ONCE) {
            self.withhold_some(some);
        }
    }

    fn withhold_some(&self, tokens: &[KafkaToken]) {
        let oldest = {
            let mut partitions = self.partitions.lock();
            tokens
                .iter()
                .filter_map(|t| {
                    let hold = partitions.get_mut(&(Arc::clone(&t.topic), t.partition))?;
                    if hold.unowned || hold.is_older(t) {
                        return None;
                    }
                    let run = hold.runs_in(t.offset, t.offset + 1).next()?;
                    run.withhold(t.offset);
                    Some(run.received_at(t.offset))
                })
                .min()
        };
        Self::note_released(tokens.len(), DeliveryStatus::Errored, oldest);
    }

    /// Offsets released `Errored` and still held: each pins its partition's
    /// commit until a restart or a revoke.
    #[cfg_attr(
        not(feature = "metrics"),
        allow(dead_code, reason = "published as a gauge only")
    )]
    fn withheld(&self) -> u64 {
        self.partitions
            .lock()
            .values()
            .flat_map(|p| p.runs.iter())
            .map(|r| r.withheld.len())
            .sum()
    }

    /// Apply ownership changes in the order librdkafka served them, and return
    /// the number of each revoked partition's last revoke.
    ///
    /// A revoke ends this member's claim on the partition: its next owner
    /// reads it again from the committed offset, which is below every offset
    /// held here. So the held offsets and the commit floor go, and the
    /// partition holds and commits nothing until an assignment gives it back.
    /// Revoke and assign each start a new assignment of the partition.
    pub(super) fn rebalanced(&self, changes: Vec<(u64, Rebalanced)>) -> HashMap<PartitionKey, u64> {
        let mut revoked_at = HashMap::new();
        if changes.is_empty() {
            return revoked_at;
        }
        let mut partitions = self.partitions.lock();
        for (number, change) in changes {
            let (keys, unowned) = match change {
                Rebalanced::Revoked(lost) => (lost, true),
                Rebalanced::Assigned(given) => (given, false),
            };
            for (topic, partition) in keys {
                let key = (Arc::<str>::from(topic), partition);
                partitions.entry(key.clone()).or_default().reset(unowned);
                if unowned {
                    revoked_at.insert(key, number);
                }
            }
        }
        revoked_at
    }

    /// Start a new assignment of every partition, unowned until the client
    /// that replaced the consumer is assigned it. The replaced client read
    /// from the committed offset, as the new one does, so nothing it held is
    /// held any more.
    pub(super) fn rebuilt(&self) {
        for hold in self.partitions.lock().values_mut() {
            hold.reset(true);
        }
    }

    /// Record the commits that landed.
    pub(super) fn committed(&self, targets: &[(PartitionKey, i64)]) {
        let mut partitions = self.partitions.lock();
        for (key, next) in targets {
            let hold = partitions.entry(key.clone()).or_default();
            let next = hold.committed_next.map_or(*next, |c| c.max(*next));
            hold.committed_next = Some(next);
        }
    }

    /// Count a release, never while unwinding: a recorder that panics then
    /// aborts the process, and an abandoned block is released from a drop.
    fn note_released(count: usize, outcome: DeliveryStatus, oldest: Option<Instant>) {
        #[cfg(feature = "metrics")]
        if !std::thread::panicking() {
            let label = outcome_label(outcome);
            ::metrics::counter!(
                "transport_ack_released_total",
                "transport" => "kafka",
                "outcome" => label
            )
            .increment(count as u64);
            if let Some(oldest) = oldest {
                ::metrics::histogram!(
                    "transport_ack_latency_seconds",
                    "transport" => "kafka",
                    "outcome" => label
                )
                .record(oldest.elapsed().as_secs_f64());
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (count, outcome, oldest);
    }
}

/// The `outcome` label of a release.
#[cfg(feature = "metrics")]
fn outcome_label(outcome: DeliveryStatus) -> &'static str {
    match outcome {
        DeliveryStatus::Delivered => "delivered",
        DeliveryStatus::Dropped => "dropped",
        DeliveryStatus::Rejected => "rejected",
        DeliveryStatus::Errored => "errored",
    }
}

impl HeldSource for KafkaAcks {
    fn held_label(&self) -> &'static str {
        "kafka"
    }

    fn held_now(&self) -> HeldAcks {
        self.held()
    }

    fn is_holding(&self) -> bool {
        self.enabled() && self.is_armed()
    }

    fn withheld_now(&self) -> Option<u64> {
        Some(self.withheld())
    }
}

impl AckControl for KafkaAcks {
    fn enabled(&self) -> bool {
        self.config().enabled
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
        let now = Instant::now();
        let partitions = self.partitions.lock();
        let mut count = 0_u64;
        let mut bytes = 0_u64;
        let mut oldest: Option<Instant> = None;
        for run in partitions.values().flat_map(|p| p.runs.iter()) {
            let Some(first) = run.first_unreleased() else {
                continue;
            };
            count += run.unreleased.len();
            bytes = bytes.saturating_add(run.unreleased_bytes());
            let received = run.received_at(first);
            oldest = Some(oldest.map_or(received, |o| o.min(received)));
        }
        HeldAcks::new(
            count,
            bytes,
            oldest.map(|o| now.saturating_duration_since(o)),
            None,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(partition: i32, offset: i64) -> KafkaToken {
        KafkaToken::new(Arc::from("events"), partition, offset)
    }

    /// Stamp and hold `offsets` of `partition`, as `recv` does.
    fn register(
        acks: &KafkaAcks,
        partition: i32,
        offsets: std::ops::Range<i64>,
    ) -> Vec<KafkaToken> {
        let mut tokens: Vec<_> = offsets.map(|o| token(partition, o)).collect();
        acks.stamp(tokens.iter_mut());
        acks.register(tokens.iter().map(|t| (t, 10)));
        tokens
    }

    fn targets(acks: &KafkaAcks, tokens: &[KafkaToken]) -> Vec<i64> {
        let targets = acks.release_now(tokens, DeliveryStatus::Delivered);
        acks.committed(&targets);
        targets.into_iter().map(|(_, next)| next).collect()
    }

    #[test]
    fn out_of_order_release_never_commits_past_an_unreleased_offset() {
        let acks = KafkaAcks::default();
        let first = register(&acks, 0, 0..10);
        let second = register(&acks, 0, 10..20);
        let third = register(&acks, 0, 20..30);

        assert!(
            targets(&acks, &third).is_empty(),
            "the newest block released first must not commit past 0..20"
        );
        assert!(targets(&acks, &second).is_empty(), "0..10 is still held");
        assert_eq!(
            targets(&acks, &first),
            vec![30],
            "once the oldest is released, the commit covers all three"
        );
        assert_eq!(acks.held().count, 0);
    }

    #[test]
    fn an_errored_offset_holds_the_commit_below_it() {
        let acks = KafkaAcks::default();
        let first = register(&acks, 0, 0..5);
        let second = register(&acks, 0, 5..10);
        acks.withhold(&first);
        assert!(
            targets(&acks, &second).is_empty(),
            "a later block delivered must not skip an Errored one"
        );
        assert_eq!(acks.held().count, 5);
    }

    #[test]
    fn a_partly_released_block_commits_its_released_prefix() {
        let acks = KafkaAcks::default();
        let tokens = register(&acks, 0, 0..4);
        assert_eq!(targets(&acks, &tokens[..2]), vec![2]);
        assert!(targets(&acks, &tokens[3..]).is_empty(), "offset 2 is held");
        assert_eq!(targets(&acks, &tokens[2..3]), vec![4]);
    }

    #[test]
    fn partitions_commit_independently() {
        let acks = KafkaAcks::default();
        let p0 = register(&acks, 0, 0..3);
        let p1 = register(&acks, 1, 100..103);
        assert_eq!(targets(&acks, &p1), vec![103]);
        assert_eq!(targets(&acks, &p0), vec![3]);
    }

    #[test]
    fn a_reread_replaces_the_offsets_from_where_it_starts() {
        let acks = KafkaAcks::default();
        let _lost = register(&acks, 0, 0..10);
        let reread = register(&acks, 0, 5..10);
        assert_eq!(acks.held().count, 10, "0..5 still held, 5..10 held once");
        assert!(targets(&acks, &reread).is_empty(), "0..5 not released yet");
    }

    #[test]
    fn a_commit_never_goes_back() {
        let acks = KafkaAcks::default();
        let tokens = register(&acks, 0, 0..5);
        assert_eq!(targets(&acks, &tokens), vec![5]);
        assert!(
            targets(&acks, &tokens[..2]).is_empty(),
            "a repeat release below the commit asks for nothing"
        );
    }

    fn change(number: u64, revoked: bool, partition: i32) -> (u64, Rebalanced) {
        let partitions = vec![("events".to_string(), partition)];
        let change = if revoked {
            Rebalanced::Revoked(partitions)
        } else {
            Rebalanced::Assigned(partitions)
        };
        (number, change)
    }

    /// An Errored block on a partition that is revoked, committed past by the
    /// member that took it, then handed back: the old hold must not block the
    /// commits of what is read after.
    #[test]
    fn a_revoked_partition_holds_nothing_when_it_comes_back() {
        let acks = KafkaAcks::default();
        let withheld = register(&acks, 0, 0..10);
        acks.withhold(&withheld);
        let other = register(&acks, 1, 0..5);

        let revoked_at = acks.rebalanced(vec![change(1, true, 0)]);
        assert_eq!(revoked_at.get(&(Arc::from("events"), 0)), Some(&1));
        assert_eq!(acks.held().count, 5, "only partition 1 is still held");
        acks.rebalanced(vec![change(2, false, 0)]);

        // Another member committed partition 0 up to 20 while it had it.
        let reread = register(&acks, 0, 20..30);
        assert_eq!(targets(&acks, &reread), vec![30]);
        assert_eq!(targets(&acks, &other), vec![5], "partition 1 is untouched");
    }

    /// The Errored floor of a revoked partition is gone, so records of it
    /// released after the revoke -- read in the same poll as the revoke, or
    /// held by a loop across it -- must commit nothing: a commit past the
    /// Errored offsets, landing before the next owner fetches its start,
    /// loses them.
    #[test]
    fn a_revoked_partition_commits_nothing_until_it_is_assigned_again() {
        let acks = KafkaAcks::default();
        let withheld = register(&acks, 0, 0..10);
        acks.withhold(&withheld);
        let read_before_the_revoke = register(&acks, 0, 10..15);
        let other = register(&acks, 1, 0..5);

        acks.rebalanced(vec![change(1, true, 0)]);
        assert!(
            targets(&acks, &read_before_the_revoke).is_empty(),
            "no commit past the Errored floor"
        );
        let served_after = register(&acks, 0, 15..20);
        assert_eq!(acks.held().count, 5, "a lost partition holds nothing");
        assert_eq!(targets(&acks, &served_after), [] as [i64; 0]);
        assert_eq!(targets(&acks, &other), vec![5], "partition 1 commits");

        acks.rebalanced(vec![change(2, false, 0)]);
        let reread = register(&acks, 0, 0..20);
        assert_eq!(
            targets(&acks, &reread),
            vec![20],
            "assigned again, it commits what it reads again: the old copies of 10..15 \
             were released while it was lost, so they take no release from the new ones"
        );
    }

    /// Revoked and assigned back in one rebalance, as the eager protocol does:
    /// a block handed out before holds offsets the consumer reads again, and
    /// its release must not release the copies read again.
    #[test]
    fn a_block_held_across_a_revoke_and_reassign_never_releases_the_copy_read_again() {
        let acks = KafkaAcks::default();
        let in_flight = register(&acks, 0, 10..15);
        acks.rebalanced(vec![change(1, true, 0), change(2, false, 0)]);
        let read_again = register(&acks, 0, 5..20);

        assert_eq!(targets(&acks, &in_flight), [] as [i64; 0]);
        assert_eq!(
            targets(&acks, &read_again[..5]),
            vec![10],
            "10..15 read again are still held: the old copies' release did not release them"
        );
        assert_eq!(targets(&acks, &read_again[5..]), vec![20]);
    }

    /// A release of many offsets lets other work in between. What a rebalance there
    /// voids is no longer committed, and a partition it leaves alone is.
    #[tokio::test]
    async fn a_rebalance_part_way_through_a_release_voids_what_went_before() {
        let end = 2 * i64::try_from(RELEASED_AT_ONCE).expect("small") + 9;
        for is_rebalanced in [false, true] {
            let acks = KafkaAcks::default();
            let mut both = register(&acks, 0, 0..end);
            both.extend(register(&acks, 1, 0..end));
            let rebalance = async {
                if is_rebalanced {
                    acks.rebalanced(vec![change(1, true, 0), change(2, false, 0)]);
                    acks.withhold(&register(&acks, 0, 0..1));
                }
            };
            let (targets, ()) =
                tokio::join!(biased; acks.release(&both, DeliveryStatus::Delivered), rebalance);
            let mut targets: Vec<_> = targets.iter().map(|((_, p), next)| (*p, *next)).collect();
            targets.sort_unstable();
            let want = if is_rebalanced { 1..2 } else { 0..2 };
            assert_eq!(targets, want.map(|p| (p, end)).collect::<Vec<_>>());
        }
    }

    /// How one copy of a block is released.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Outcome {
        Delivered,
        Errored,
        /// The first half delivered, the rest `Errored`.
        Split,
    }

    /// Release `tokens` as `outcome` and return the commits that asks for.
    fn settle(acks: &KafkaAcks, tokens: &[KafkaToken], outcome: Outcome) -> Vec<i64> {
        let half = tokens.len() / 2;
        let (delivered, errored) = match outcome {
            Outcome::Delivered => (tokens, &[][..]),
            Outcome::Errored => (&[][..], tokens),
            Outcome::Split => tokens.split_at(half),
        };
        acks.withhold(errored);
        if delivered.is_empty() {
            return Vec::new();
        }
        targets(acks, delivered)
    }

    /// A block read, then read again from the committed offset after a
    /// rebalance or a consumer rebuild, its two copies released in both orders
    /// with every mix of outcomes. Only the copy read again moves the commit:
    /// the old copy neither pins it nor commits past an offset the new copy
    /// released `Errored`.
    #[test]
    fn only_the_copy_read_again_moves_the_commit() {
        #[derive(Debug, Clone, Copy)]
        enum Event {
            /// Revoked and assigned back, as the eager protocol does.
            Rebalance,
            /// The consumer replaced, and the new client assigned the partition.
            Rebuild,
        }
        let outcomes = [Outcome::Delivered, Outcome::Errored, Outcome::Split];
        for event in [Event::Rebalance, Event::Rebuild] {
            for old_outcome in outcomes {
                for new_outcome in outcomes {
                    for old_first in [true, false] {
                        let case = format!(
                            "{event:?}: old {old_outcome:?}, new {new_outcome:?}, \
                             old released first {old_first}"
                        );
                        let acks = KafkaAcks::default();
                        acks.rebalanced(vec![change(1, false, 0)]);
                        let old = register(&acks, 0, 0..10);
                        match event {
                            Event::Rebalance => {
                                acks.rebalanced(vec![change(2, true, 0), change(3, false, 0)]);
                            }
                            Event::Rebuild => {
                                acks.rebuilt();
                                acks.rebalanced(vec![change(1, false, 0)]);
                            }
                        }
                        let new = register(&acks, 0, 0..10);

                        let mut commits = Vec::new();
                        if old_first {
                            commits.extend(settle(&acks, &old, old_outcome));
                            commits.extend(settle(&acks, &new, new_outcome));
                        } else {
                            commits.extend(settle(&acks, &new, new_outcome));
                            commits.extend(settle(&acks, &old, old_outcome));
                        }
                        let (want, withheld): (&[i64], u64) = match new_outcome {
                            Outcome::Delivered => (&[10], 0),
                            Outcome::Errored => (&[], 10),
                            Outcome::Split => (&[5], 5),
                        };
                        assert_eq!(commits, want, "{case}");
                        assert_eq!(acks.withheld(), withheld, "{case}: withheld");
                    }
                }
            }
        }
    }

    /// Read by a client a rebuild replaced, a token is older than every
    /// assignment. One built from a stored offset is taken as the current
    /// assignment's.
    #[test]
    fn a_retired_token_commits_nothing_and_a_rebuilt_one_releases_the_current_copy() {
        let acks = KafkaAcks::default();
        acks.rebalanced(vec![change(1, false, 0)]);
        let held = register(&acks, 0, 0..4);

        let mut retired = token(0, 0);
        retired.assignment = KafkaToken::RETIRED_ASSIGNMENT;
        assert_eq!(targets(&acks, &[retired]), [] as [i64; 0]);
        acks.withhold(&[{
            let mut t = token(0, 1);
            t.assignment = KafkaToken::RETIRED_ASSIGNMENT;
            t
        }]);
        assert_eq!(acks.withheld(), 0, "a retired release withholds nothing");

        let rebuilt: Vec<_> = held.iter().map(|t| token(0, t.offset)).collect();
        assert_eq!(targets(&acks, &rebuilt), vec![4]);
    }

    /// A token rebuilt from an offset and the assignment stored beside it keeps
    /// the stale check: the old copy commits nothing after a rebalance, and the
    /// copy read again commits.
    #[test]
    fn a_token_rebuilt_with_its_assignment_keeps_the_stale_check() {
        let acks = KafkaAcks::default();
        acks.rebalanced(vec![change(1, false, 0)]);
        let old = register(&acks, 0, 0..4);
        let stored = old[0].assignment();
        acks.rebalanced(vec![change(2, true, 0), change(3, false, 0)]);
        let new = register(&acks, 0, 0..4);
        assert_ne!(new[0].assignment(), stored);

        let rebuild = |tokens: &[KafkaToken], assignment| -> Vec<KafkaToken> {
            tokens
                .iter()
                .map(|t| {
                    KafkaToken::with_assignment(
                        Arc::clone(&t.topic),
                        t.partition,
                        t.offset,
                        assignment,
                    )
                })
                .collect()
        };
        assert_eq!(targets(&acks, &rebuild(&old, stored)), [] as [i64; 0]);
        assert_eq!(targets(&acks, &rebuild(&new, new[0].assignment())), vec![4]);
    }

    /// Releases the tokens it holds `Errored` when dropped, as the pipeline's
    /// guard does for a block abandoned by a panic.
    #[cfg(feature = "metrics")]
    struct ReleasedOnDrop<'a> {
        acks: &'a KafkaAcks,
        tokens: Vec<KafkaToken>,
    }

    #[cfg(feature = "metrics")]
    impl Drop for ReleasedOnDrop<'_> {
        fn drop(&mut self) {
            self.acks.withhold(&self.tokens);
            let _ = self
                .acks
                .release_now(&self.tokens, DeliveryStatus::Delivered);
            self.acks.rebalanced(vec![change(9, true, 0)]);
        }
    }

    /// A metric recorder that panics while a release runs from a drop during
    /// an unwind would abort the process: nothing records then.
    #[cfg(feature = "metrics")]
    #[test]
    fn a_release_during_an_unwind_records_no_metric() {
        let acks = KafkaAcks::default();
        let tokens = register(&acks, 0, 0..3);
        let _local = ::metrics::set_default_local_recorder(
            &crate::metrics::test_recorder::PanickingRecorder::ALL,
        );
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = ReleasedOnDrop {
                acks: &acks,
                tokens,
            };
            panic!("the block's process panicked");
        }));
        assert!(caught.is_err(), "the first panic is caught, not aborted on");
        assert_eq!(acks.held().count, 0, "the revoke in the drop still applied");
    }

    /// A Kafka source counts in the held gauges once armed, and a config given
    /// after that keeps what is held.
    #[test]
    fn a_config_given_after_arming_keeps_the_ledger() {
        let acks = KafkaAcks::shared();
        assert!(
            !acks.is_holding(),
            "a send-only transport has no held gauges"
        );
        acks.arm();
        register(&acks, 0, 0..10);
        acks.set_config(AcknowledgementsConfig::new(true));
        assert!(acks.is_holding());
        assert_eq!((acks.held_now().count, acks.withheld_now()), (10, Some(0)));
        acks.set_config(AcknowledgementsConfig::new(false));
        assert!(!acks.is_holding());
    }

    /// An `Errored` release pins its partition's commit, so the gauge an
    /// alert watches counts it until a revoke drops it.
    #[test]
    fn a_withheld_offset_is_counted_until_its_partition_goes() {
        let acks = KafkaAcks::default();
        let block = register(&acks, 0, 0..10);
        acks.withhold(&block[3..5]);
        assert_eq!(acks.withheld(), 2, "two offsets withheld");

        assert_eq!(targets(&acks, &block[..3]), vec![3]);
        let later = register(&acks, 0, 10..20);
        assert_eq!(targets(&acks, &block[5..]), [] as [i64; 0]);
        assert!(
            targets(&acks, &later).is_empty(),
            "the commit is pinned at the withheld offset"
        );
        assert_eq!(acks.withheld(), 2, "still pinned after later releases");

        acks.rebalanced(vec![change(1, true, 0)]);
        assert_eq!(acks.withheld(), 0, "a revoke hands them to the next owner");
    }

    #[test]
    fn without_a_revoke_the_withheld_block_holds_the_commit() {
        let acks = KafkaAcks::default();
        let withheld = register(&acks, 0, 0..10);
        acks.withhold(&withheld);
        let reread = register(&acks, 0, 20..30);
        assert!(
            targets(&acks, &reread).is_empty(),
            "an Errored offset this member still owns holds the commit below it"
        );
    }

    #[test]
    fn unregistered_tokens_commit_as_before() {
        let acks = KafkaAcks::default();
        let tokens = [token(0, 7), token(0, 3)];
        assert_eq!(targets(&acks, &tokens), vec![8]);
    }

    /// `Offsets` against a `BTreeSet` doing the same operations.
    #[test]
    fn offsets_match_a_set_of_single_offsets() {
        use std::collections::BTreeSet;
        /// The operations a case applies, in this order, to `{0, 1, 2, 5, 6, 9}`.
        struct Case {
            name: &'static str,
            insert: &'static [i64],
            remove: &'static [i64],
            from: i64,
            below: i64,
        }
        let of = |set: &BTreeSet<i64>| -> Offsets {
            let mut offsets = Offsets::default();
            for &o in set {
                offsets.push(o, o + 1);
            }
            offsets
        };
        let start: BTreeSet<i64> = [0, 1, 2, 5, 6, 9].into();
        let none = Case {
            name: "",
            insert: &[],
            remove: &[],
            from: 100,
            below: -1,
        };
        let cases = [
            Case {
                name: "joins two ranges",
                insert: &[3, 4],
                ..none
            },
            Case {
                name: "splits a range",
                remove: &[0, 1, 6],
                ..none
            },
            Case {
                name: "cuts at both ends",
                insert: &[7],
                from: 6,
                below: 1,
                ..none
            },
            Case {
                name: "already in, already out",
                insert: &[0, 9],
                remove: &[3, 42],
                below: -100,
                ..none
            },
        ];
        for Case {
            name: case,
            insert,
            remove,
            from,
            below,
        } in cases
        {
            let (mut want, mut got) = (start.clone(), of(&start));
            for &o in insert {
                assert_eq!(got.insert(o), want.insert(o), "{case}: insert {o}");
            }
            for &o in remove {
                got.remove(o, o + 1);
                want.remove(&o);
            }
            got.remove(from, i64::MAX);
            want.retain(|&o| o < from);
            got.remove(i64::MIN, below);
            want.retain(|&o| o >= below);
            assert_eq!(got, of(&want), "{case}");
            assert_eq!(got.len(), want.len() as u64, "{case}: len");
            assert!(want.iter().all(|&o| got.contains(o)), "{case}: contains");
        }
    }

    fn register_offsets(acks: &KafkaAcks, offsets: &[i64]) -> Vec<KafkaToken> {
        let mut tokens: Vec<_> = offsets.iter().map(|&o| token(0, o)).collect();
        acks.stamp(tokens.iter_mut());
        acks.register(tokens.iter().map(|t| (t, 10)));
        tokens
    }

    /// Compaction and transaction markers leave offsets no receive hands out,
    /// inside one receive and between two. The commit steps over them, and
    /// never past an offset still held.
    #[test]
    fn a_gap_in_the_offsets_is_never_held() {
        let acks = KafkaAcks::default();
        let first = register_offsets(&acks, &[0, 1, 2, 5, 6]);
        let second = register_offsets(&acks, &[8, 9]);
        assert_eq!(acks.held().count, 7);
        assert_eq!(acks.held().bytes, 70);

        assert_eq!(
            targets(&acks, &first[..3]),
            vec![5],
            "3 and 4 were never handed out"
        );
        assert!(targets(&acks, &second).is_empty(), "5 and 6 are still held");
        assert_eq!(targets(&acks, &first[3..]), vec![10]);
        assert_eq!(acks.held().count, 0);
    }

    /// Released out of order inside one receive, with one record released
    /// `Errored` in the middle: the commit stops below it for good.
    #[test]
    fn a_withheld_record_mid_run_pins_the_commit_below_it() {
        let acks = KafkaAcks::default();
        let block = register(&acks, 0, 0..10);
        acks.withhold(&block[4..5]);
        assert!(targets(&acks, &block[5..]).is_empty(), "0..5 still held");
        assert_eq!(targets(&acks, &block[..4]), vec![4]);
        assert_eq!(acks.held().count, 1);
        assert_eq!(acks.withheld(), 1);

        let later = register(&acks, 0, 10..20);
        assert!(targets(&acks, &later).is_empty(), "pinned at 4");
        acks.rebalanced(vec![change(1, true, 0)]);
        assert_eq!(acks.withheld(), 0);
        assert_eq!(acks.held().count, 0);
    }

    /// Receives with gaps, released in a scrambled order: after every release
    /// the commit is at or below the lowest offset still held.
    #[test]
    fn the_commit_never_passes_an_unreleased_offset() {
        let acks = KafkaAcks::default();
        let mut tokens = Vec::new();
        for recv in 0..8_i64 {
            // Every seventh offset is a transaction marker.
            let offsets: Vec<i64> = (recv * 20..recv * 20 + 20).filter(|o| o % 7 != 6).collect();
            tokens.extend(register_offsets(&acks, &offsets));
        }
        // A fixed scramble: 37 is coprime to the 138 tokens, so this is a permutation.
        let mut order: Vec<usize> = (0..tokens.len()).collect();
        order.sort_by_key(|&i| (i * 37) % tokens.len());
        let mut held: std::collections::BTreeSet<i64> = tokens.iter().map(|t| t.offset).collect();
        let mut committed = 0;
        for i in order {
            held.remove(&tokens[i].offset);
            if let Some(&next) = targets(&acks, &tokens[i..=i]).last() {
                committed = next;
            }
            let floor = held.first().copied().unwrap_or(i64::MAX);
            assert!(
                committed <= floor,
                "committed {committed} past held {floor}"
            );
        }
        assert_eq!(committed, 160);
    }

    /// `tokens` in an order made from `seed`.
    fn shuffled(mut tokens: Vec<KafkaToken>, mut seed: usize) -> Vec<KafkaToken> {
        for at in (1..tokens.len()).rev() {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            tokens.swap(at, (seed >> 33) % (at + 1));
        }
        tokens
    }

    /// Owners release their own records in any order, some twice and some first as
    /// failed, across receives with gaps. The commit is what a plain set of the
    /// offsets still held gives.
    #[test]
    fn owners_in_any_order_commit_what_a_set_of_offsets_does() {
        const OWNERS: usize = 7;
        for seed in 1..40_usize {
            let acks = KafkaAcks::default();
            let mut owned = vec![Vec::new(); OWNERS];
            let mut held = BTreeSet::new();
            let mut offset = 0;
            for recv in 0..5 {
                let mut offsets = Vec::new();
                for at in 0..60 {
                    // A gap now and then, and rows of one owner's as well.
                    offset += if (at * seed + recv) % 11 == 0 { 3 } else { 1 };
                    offsets.push(offset);
                }
                held.extend(offsets.iter().copied());
                for (at, token) in register_offsets(&acks, &offsets).into_iter().enumerate() {
                    owned[(at / (1 + seed % 3)) % OWNERS].push(token);
                }
            }
            let mut committed = *held.first().expect("offsets");
            for (owner, tokens) in owned.into_iter().enumerate() {
                if owner % 3 == 0 {
                    acks.withhold(&tokens);
                    assert_eq!(acks.withheld(), tokens.len() as u64);
                }
                let again = tokens.iter().step_by(4).cloned().collect::<Vec<_>>();
                let tokens = shuffled([tokens, again].concat(), seed);
                for token in &tokens {
                    held.remove(&token.offset);
                }
                let want = held.first().copied().unwrap_or(offset + 1);
                let want = (want > committed).then_some(want);
                let got = acks.release_now(&tokens, DeliveryStatus::Delivered);
                let next: Vec<_> = got.iter().map(|(_, next)| *next).collect();
                assert_eq!(next, Vec::from_iter(want), "seed {seed}, owner {owner}");
                acks.committed(&got);
                committed = want.unwrap_or(committed);
                assert_eq!(acks.held().count, held.len() as u64);
                assert_eq!(acks.withheld(), 0);
            }
        }
    }

    /// Records of many files on one partition, a file released at a time and every
    /// second file first, so half way through no two held offsets are in a row.
    #[test]
    fn a_file_among_many_is_released_in_seconds() {
        const FILES: usize = 32;
        let end = 1_i64 << 21;
        let acks = KafkaAcks::default();
        let tokens = register_offsets(&acks, &(0..end).collect::<Vec<_>>());
        let started = Instant::now();
        let [even, odd] = [0, 1].map(|n| (0..FILES).rev().filter(move |f| f % 2 == n));
        for file in odd.chain(even) {
            let of_file = tokens.iter().skip(file).step_by(FILES);
            let of_file: Vec<_> = of_file.cloned().collect();
            let want = if file == 0 { vec![end] } else { vec![] };
            assert_eq!(targets(&acks, &of_file), want, "file {file}");
        }
        let took = started.elapsed();
        assert!(took.as_secs() < 30, "{took:?}");
    }

    /// A run that keeps taking receives drops its released prefix, along with
    /// the arrival times of the receives in it.
    #[test]
    fn a_run_keeps_only_what_is_unreleased() {
        let at = Instant::now();
        let ms = |n: u64| at + std::time::Duration::from_millis(n);
        let offsets = |range: std::ops::Range<i64>| -> Vec<i64> { range.collect() };
        let mut run = Run::new(&offsets(0..10), 100, at).expect("a run");
        run.absorb(Run::new(&offsets(10..20), 100, ms(5)).expect("a run"))
            .expect("fits");
        assert_eq!(run.received_at(9), at);
        assert_eq!(run.received_at(15), ms(5));

        for offset in 0..12 {
            run.release(offset, offset + 1);
        }
        run.absorb(Run::new(&offsets(22..30), 80, ms(9)).expect("a run"))
            .expect("fits");
        assert_eq!((run.start, run.end), (12, 30));
        assert_eq!(run.received, ms(5), "12 arrived with the second receive");
        assert_eq!(run.merged, vec![(10, 4)]);
        assert_eq!(run.gaps.ranges, BTreeMap::from([(20, 22)]));
        assert_eq!(run.unreleased.len(), 16);
        assert_eq!(
            run.unreleased_bytes(),
            160,
            "8 of 10 of the second's, all of the third's"
        );
    }

    /// Heap and inline bytes of a partition's hold.
    fn footprint(hold: &PartitionHold) -> usize {
        // A tree's nodes are half full at least.
        let offsets = |o: &Offsets| 2 * o.ranges.len() * std::mem::size_of::<(i64, i64)>();
        std::mem::size_of::<PartitionHold>()
            + hold.runs.capacity() * std::mem::size_of::<Run>()
            + hold
                .runs
                .iter()
                .map(|r| {
                    offsets(&r.gaps)
                        + offsets(&r.unreleased)
                        + offsets(&r.withheld)
                        + r.merged.capacity() * std::mem::size_of::<(u32, u32)>()
                })
                .sum::<usize>()
    }

    /// An hour at 10k records/s on one partition, received 1000 at a time and
    /// all held, as an archiver holds an open file's records. Then the same
    /// hour released one receive behind, as a pipeline keeps a block in flight.
    #[test]
    fn an_hour_of_held_offsets_costs_kilobytes() {
        const RECEIVES: i64 = 36_000;
        const PER_RECEIVE: i64 = 1_000;
        let mut held = PartitionHold::default();
        let at = Instant::now();
        for recv in 0..RECEIVES {
            let offsets: Vec<i64> = (recv * PER_RECEIVE..(recv + 1) * PER_RECEIVE).collect();
            let received =
                at + std::time::Duration::from_millis(u64::try_from(recv * 100).expect("positive"));
            held.register(Run::new(&offsets, 1_000_000, received).expect("a run"));
        }
        let all_held = footprint(&held);
        let records = RECEIVES * PER_RECEIVE;
        eprintln!(
            "held: {records} offsets in {} run(s), {all_held} bytes, {:.4} bytes a record",
            held.runs.len(),
            all_held as f64 / records as f64
        );
        assert!(all_held < 1024 * 1024, "{all_held} bytes for an hour held");

        let mut pipelined = PartitionHold::default();
        for recv in 0..RECEIVES / 10 {
            let offsets: Vec<i64> = (recv * PER_RECEIVE..(recv + 1) * PER_RECEIVE).collect();
            pipelined.register(Run::new(&offsets, 1_000_000, at).expect("a run"));
            for offset in (recv - 1).max(0) * PER_RECEIVE..recv * PER_RECEIVE {
                pipelined.release(offset, offset + 1);
            }
            pipelined.commit_target();
        }
        let in_flight = footprint(&pipelined);
        eprintln!("one receive in flight: {in_flight} bytes");
        assert!(in_flight < 4096, "{in_flight} bytes with one receive held");
    }
}
