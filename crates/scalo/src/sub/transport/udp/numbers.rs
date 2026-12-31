// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/numbers.rs
// Purpose:   Which of a sender's messages arrived, and how many never will
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each number of a session is unseen, started or settled, and is settled once.
//! An unseen one is lost when the sender has been past it for the idle time.
//!
//! The numbers come from packets nobody signed, so nothing here loops over a
//! gap or grows with one.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use tokio::time::Instant;

/// The most settled stretches kept apart by unseen numbers.
const MAX_STRETCHES: usize = 4096;
/// A session first heard of at this number or below it began at 0: the messages
/// before are lost or late, not from before the receiver was there.
const EARLY: u64 = 64;
/// The sender's progress is noted this many times in an idle time.
const MARKS: u32 = 8;

/// The records a received message says it has, and says came before it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Counts {
    pub(super) before: u64,
    pub(super) records: u64,
}

/// What is newly known to be lost.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Lost {
    pub(super) messages: u64,
    pub(super) records: u64,
}

/// A stretch of settled numbers from its key up to `end`.
#[derive(Debug, Clone, Copy)]
struct Stretch {
    end: u64,
    /// Records that arrived in it.
    arrived: u64,
    /// The records sent up to its last number that says, and those that arrived
    /// up to there.
    known: Option<(u64, u64)>,
}

impl Stretch {
    /// Up to `end`, with nothing known of its records.
    const fn blank(end: u64) -> Self {
        Self {
            end,
            arrived: 0,
            known: None,
        }
    }

    /// `self` with `next` right after it.
    fn then(self, next: Self) -> Self {
        Self {
            end: next.end,
            arrived: self.arrived.saturating_add(next.arrived),
            known: next
                .known
                .map(|(sent, arrived)| (sent, self.arrived.saturating_add(arrived)))
                .or(self.known),
        }
    }
}

/// The sender was past every number below `below` by `since`.
#[derive(Debug, Clone, Copy)]
struct Mark {
    below: u64,
    since: Instant,
}

/// One session's numbers.
#[derive(Debug)]
pub(super) struct Numbers {
    idle: Duration,
    /// Every number from here on is unseen, started or settled.
    start: u64,
    /// The settled ones, by the first of each stretch.
    settled: BTreeMap<u64, Stretch>,
    started: BTreeSet<u64>,
    marks: VecDeque<Mark>,
    /// The records sent before `start`, once known.
    joined_at: Option<u64>,
    /// The newest heartbeat's next number and record count.
    heartbeat: Option<(u64, u64)>,
    /// Lost records already reported.
    reported: u64,
}

impl Numbers {
    /// Where the numbers of a session first heard of at `first` begin.
    pub(super) const fn start_from(first: u64) -> u64 {
        if first <= EARLY { 0 } else { first }
    }

    /// The numbers of a session from `start` on.
    pub(super) fn new(start: u64, idle: Duration) -> Self {
        Self {
            idle,
            start,
            settled: BTreeMap::new(),
            started: BTreeSet::new(),
            marks: VecDeque::new(),
            joined_at: (start == 0).then_some(0),
            heartbeat: None,
            reported: 0,
        }
    }

    /// Whether the receiver missed the session's beginning.
    pub(super) const fn has_joined_late(&self) -> bool {
        self.start > 0
    }

    /// Whether `number` needs nothing more: it is settled, or from before the
    /// session was seen.
    pub(super) fn is_settled(&self, number: u64) -> bool {
        let stretch = self.settled.range(..=number).next_back();
        number < self.start || stretch.is_some_and(|(_, stretch)| number < stretch.end)
    }

    /// A first piece of `number`, which isn't settled, was taken.
    pub(super) fn start_message(&mut self, number: u64, now: Instant) {
        self.started.insert(number);
        self.mark(number, now);
    }

    /// `number` is done, with what it says about records when it was read.
    pub(super) fn settle(&mut self, number: u64, counts: Option<Counts>, now: Instant) {
        self.started.remove(&number);
        self.mark(number, now);
        let mut added = Stretch::blank(number.saturating_add(1));
        if let Some(Counts { before, records }) = counts {
            if self.has_joined_late() {
                self.joined_at = Some(self.joined_at.map_or(before, |at| at.min(before)));
            }
            added.arrived = records;
            added.known = Some((before.saturating_add(records), records));
        }
        self.join(number, added);
    }

    /// The sender has sent every number below `next`, with `records` in them.
    pub(super) fn heartbeat(&mut self, next: u64, records: u64, now: Instant) {
        self.mark(next, now);
        if next == self.start && self.joined_at.is_none() {
            self.joined_at = Some(records);
        }
        if self.heartbeat.is_none_or(|(newest, _)| newest <= next) {
            self.heartbeat = Some((next, records));
        }
    }

    /// Whether a heartbeat has covered every number seen.
    pub(super) fn is_tail_known(&self) -> bool {
        let settled = self.settled.last_key_value().map_or(0, |(_, s)| s.end);
        let started = self.started.last().map_or(0, |last| last.saturating_add(1));
        self.heartbeat
            .is_some_and(|(next, _)| next >= settled.max(started))
    }

    /// Settle what is lost by `now`, and count it.
    pub(super) fn expire(&mut self, now: Instant) -> Lost {
        let mut below = 0;
        while let Some(mark) = self.marks.front()
            && now.saturating_duration_since(mark.since) >= self.idle
        {
            below = mark.below;
            self.marks.pop_front();
        }
        if let Some(over) = self.settled.len().checked_sub(MAX_STRETCHES)
            && over > 0
        {
            // Losing the gaps under a stretch joins it to the first.
            let kept = self.settled.keys().nth(over).copied();
            below = below.max(kept.unwrap_or(0));
        }
        Lost {
            messages: self.lose_below(below),
            records: self.lost_records(),
        }
    }

    /// The session is over: every unseen number under the highest heard of is
    /// lost. The numbers stay right for a session that comes back.
    pub(super) fn end(&mut self) -> Lost {
        self.marks.clear();
        let seen = self.settled.last_key_value().map_or(0, |(_, s)| s.end);
        let told = self.heartbeat.map_or(0, |(next, _)| next);
        Lost {
            messages: self.lose_below(seen.max(told)),
            records: self.lost_records(),
        }
    }

    /// Settle every unseen number under `below` as lost, and count them.
    fn lose_below(&mut self, below: u64) -> u64 {
        let mut gaps = Vec::new();
        let mut at = self.start;
        for (&start, stretch) in self.settled.range(..below) {
            gaps.push((at, start));
            at = stretch.end;
        }
        gaps.push((at, below));
        let mut lost = 0_u64;
        for (mut from, to) in gaps.into_iter().filter(|(from, to)| from < to) {
            let started: Vec<u64> = self.started.range(from..to).copied().collect();
            for end in started.into_iter().chain([to]) {
                if from < end {
                    lost = lost.saturating_add(end - from);
                    self.join(from, Stretch::blank(end));
                }
                from = end.saturating_add(1);
            }
        }
        lost
    }

    /// Add a stretch that overlaps none, joined to those it touches.
    fn join(&mut self, start: u64, mut added: Stretch) {
        if let Some(next) = self.settled.remove(&added.end) {
            added = added.then(next);
        }
        match self.settled.range_mut(..start).next_back() {
            Some((_, previous)) if previous.end == start => *previous = previous.then(added),
            _ => {
                self.settled.insert(start, added);
            }
        }
    }

    /// The records lost and not reported yet, up to the last number of the settled
    /// stretch from the start that says what came before it.
    fn lost_records(&mut self) -> u64 {
        let first = self.settled.get(&self.start).copied();
        let first = first.unwrap_or(Stretch::blank(self.start));
        let told = self.heartbeat.filter(|&(next, _)| next == first.end);
        let known = told.map(|(_, records)| (records, first.arrived));
        let (Some((sent, arrived)), Some(joined_at)) = (known.or(first.known), self.joined_at)
        else {
            return 0;
        };
        let lost = sent.saturating_sub(joined_at).saturating_sub(arrived);
        let new = lost.saturating_sub(self.reported);
        self.reported = self.reported.max(lost);
        new
    }

    /// The sender is past every number below `below`.
    fn mark(&mut self, below: u64, now: Instant) {
        let newest = self.marks.back().map_or(self.start, |last| last.below);
        if below <= newest {
            return;
        }
        match self.marks.back_mut() {
            Some(last) if last.since > now => last.below = below,
            _ => self.marks.push_back(Mark {
                below,
                since: now + self.idle / MARKS,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const IDLE: Duration = Duration::from_secs(1);

    #[derive(Clone, Copy)]
    enum Step {
        /// A message, whole: its number, its records and those before it.
        Got(u64, u64, u64),
        Start(u64),
        /// Settled with nothing known of its records.
        Refuse(u64),
        Beat(u64, u64),
        /// After these milliseconds, this many messages and records are lost.
        After(u64, u64, u64),
    }
    use Step::{After, Beat, Got, Refuse, Start};

    fn run(what: &str, first: u64, steps: &[Step]) -> Numbers {
        let mut now = Instant::now();
        let mut numbers = Numbers::new(first, IDLE);
        for (at, step) in steps.iter().enumerate() {
            match *step {
                Got(number, records, before) => {
                    assert!(!numbers.is_settled(number), "{what}: step {at}");
                    numbers.settle(number, Some(Counts { before, records }), now);
                    assert!(numbers.is_settled(number), "{what}: step {at}");
                }
                Start(number) => numbers.start_message(number, now),
                Refuse(number) => numbers.settle(number, None, now),
                Beat(next, records) => numbers.heartbeat(next, records, now),
                After(ms, messages, records) => {
                    now += Duration::from_millis(ms);
                    let got = numbers.expire(now);
                    assert_eq!(got, Lost { messages, records }, "{what}: step {at}");
                }
            }
        }
        numbers
    }

    #[test]
    fn a_number_is_counted_lost_once_and_only_when_it_is() {
        for (what, first, steps) in [
            (
                "none lost",
                0,
                &[Got(0, 5, 0), Got(1, 5, 5), Beat(2, 10), After(9000, 0, 0)][..],
            ),
            (
                "one lost, not before the idle time",
                0,
                &[
                    Got(0, 5, 0),
                    Got(2, 5, 8),
                    After(900, 0, 0),
                    After(300, 1, 3),
                    After(9000, 0, 0),
                ],
            ),
            (
                "reordered",
                0,
                &[Got(1, 1, 1), Got(0, 1, 0), After(9000, 0, 0)],
            ),
            (
                "a tail a heartbeat tells of",
                0,
                &[Got(0, 5, 0), Beat(4, 11), After(1200, 3, 6)],
            ),
            (
                "everything lost but the heartbeat",
                0,
                &[Beat(3, 30), After(1200, 3, 30)],
            ),
            (
                "a started one is never lost, and the ones round it are",
                0,
                &[
                    Got(0, 1, 0),
                    Start(2),
                    Got(4, 1, 4),
                    After(1200, 2, 0),
                    Got(2, 1, 2),
                    After(10, 0, 2),
                ],
            ),
            (
                "a refused one is settled, and its records are lost",
                0,
                &[Got(0, 5, 0), Refuse(1), Got(2, 5, 12), After(1200, 0, 7)],
            ),
            (
                "records lost before one that says nothing of its own",
                0,
                &[
                    Got(0, 5, 0),
                    Got(2, 5, 8),
                    Refuse(3),
                    After(1200, 1, 3),
                    Got(4, 5, 15),
                    After(1200, 0, 2),
                ],
            ),
            (
                "joined late",
                1000,
                &[Got(1000, 5, 700), Got(1002, 5, 710), After(1200, 1, 5)],
            ),
            (
                "joined late, out of order",
                1000,
                &[
                    Start(1000),
                    Got(1001, 5, 705),
                    Got(1000, 5, 700),
                    After(1200, 0, 0),
                ],
            ),
            (
                "joined late at a heartbeat",
                1000,
                &[Beat(1000, 700), Got(1001, 5, 703), After(1200, 1, 3)],
            ),
            (
                "a false heartbeat",
                0,
                &[
                    Got(0, 5, 0),
                    Beat(u64::MAX, u64::MAX),
                    After(1200, u64::MAX - 1, u64::MAX - 5),
                    After(1200, 0, 0),
                ],
            ),
        ] {
            let numbers = run(what, first, steps);
            assert!(numbers.settled.len() <= 2, "{what}: {numbers:?}");
        }
    }

    /// Every other number arrives, and more of them than are kept apart, so the
    /// lowest gaps are lost early.
    #[test]
    fn gaps_past_the_limit_are_lost_at_once() {
        let mut numbers = Numbers::new(0, IDLE);
        let now = Instant::now();
        let mut lost = 0;
        for number in 0..10_000 {
            let counts = Counts {
                before: number * 2,
                records: 1,
            };
            numbers.settle(number * 2, Some(counts), now);
            lost += numbers.expire(now).messages;
            assert!(numbers.settled.len() <= MAX_STRETCHES);
        }
        assert_eq!(lost, 10_000 - MAX_STRETCHES as u64);
        let rest = numbers.expire(now + IDLE * 2);
        assert_eq!(lost + rest.messages, 9_999);
    }

    /// Progress noted all the time still ends in a loss.
    #[test]
    fn steady_traffic_does_not_put_a_loss_off() {
        let mut numbers = Numbers::new(0, IDLE);
        let mut now = Instant::now();
        let mut lost_at = None;
        for number in 1..3000_u64 {
            numbers.settle(number, None, now);
            if numbers.expire(now).messages > 0 {
                lost_at = Some(number);
                break;
            }
            assert!(numbers.marks.len() <= 10, "{}", numbers.marks.len());
            now += Duration::from_millis(1);
        }
        assert!(
            lost_at.is_some_and(|ms| (1000..1200).contains(&ms)),
            "{lost_at:?}"
        );
    }

    #[test]
    fn a_tail_is_known_once_a_heartbeat_covers_it() {
        for (steps, want) in [
            (&[Got(0, 1, 0)][..], false),
            (&[Got(0, 1, 0), Beat(1, 1)], true),
            (&[Got(0, 1, 0), Beat(1, 1), Got(1, 1, 1)], false),
            (&[Beat(1, 1), Start(1)], false),
            (&[Beat(2, 2), Got(0, 1, 0)], true),
        ] {
            assert_eq!(run("tail", 0, steps).is_tail_known(), want);
        }
    }
}
