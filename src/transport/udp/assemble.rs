// Project:   scalo
// File:      src/transport/udp/assemble.rs
// Purpose:   Puts messages together from one-way UDP packets, within its limits
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every sender's session and the messages it has under way. One task owns it
//! all and calls in with each packet, each finished message and a tick.
//!
//! No packet is signed, so each thing one can make it hold is charged to a
//! budget first, or is one of a fixed number.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use reed_solomon_simd::ReedSolomonDecoder;
use tokio::time::Instant;

use super::numbers::{Counts, Lost, Numbers};
use super::packet::{Bad, Heartbeat, Layout, MIN_MESSAGE, Packet, Piece, Session, fit, write_name};
use crate::transport::in_flight::{InFlight, InFlightBudget};
use crate::transport::work_batch::Record;

/// Charged for each message beside its pieces, whatever its size, so a byte
/// budget also bounds their number.
pub(super) const MESSAGE_BYTES: usize = 1024;
/// Charged for each stored piece beside its bytes.
const PIECE_BYTES: usize = 16;
/// Ended sessions whose numbers are kept, so one that comes back goes on.
pub(super) const MAX_ENDED: usize = 8192;
/// The least time between two log lines about one sender's losses.
const LOG_EVERY: Duration = Duration::from_secs(10);

/// What the receiver holds at most, and for how long.
#[derive(Debug, Clone, Copy)]
pub(super) struct Limits {
    pub(super) max_message: usize,
    pub(super) max_session_bytes: usize,
    pub(super) max_sessions: usize,
    /// A message with no new piece for this long is given up, and an unseen one
    /// is lost.
    pub(super) message_idle: Duration,
    /// A message is given up this long after its first piece.
    pub(super) message_max: Duration,
    pub(super) session_idle: Duration,
}

/// What a message is charged once its first packet is in.
pub(super) const fn message_cost(layout: &Layout) -> usize {
    layout.stored() + layout.data * PIECE_BYTES + MESSAGE_BYTES
}

/// How a message ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Outcome {
    /// Every data piece came.
    Received,
    /// Repair pieces stood in for lost ones.
    Repaired,
    Incomplete,
    Refused,
    /// All there, and it doesn't read as records.
    Corrupt,
    Lost,
}

impl Outcome {
    const fn label(self) -> &'static str {
        match self {
            Self::Received => "received",
            Self::Repaired => "repaired",
            Self::Incomplete => "incomplete",
            Self::Refused => "refused",
            Self::Corrupt => "corrupt",
            Self::Lost => "lost",
        }
    }
}

/// The metrics, and in tests what they add up to.
#[derive(Debug, Default)]
pub(super) struct Tally {
    #[cfg(test)]
    pub(super) counts: std::collections::BTreeMap<&'static str, u64>,
}

impl Tally {
    #[cfg_attr(
        not(test),
        allow(clippy::unused_self, reason = "only tests read the totals back")
    )]
    fn add(&mut self, metric: &'static str, label: Option<(&'static str, &'static str)>, by: u64) {
        match label {
            None => metrics::counter!(metric).increment(by),
            Some((key, value)) => metrics::counter!(metric, key => value).increment(by),
        }
        #[cfg(test)]
        {
            let name = label.map_or(metric, |(_, value)| value);
            *self.counts.entry(name).or_default() += by;
        }
    }

    fn message(&mut self, outcome: Outcome, count: u64) {
        if count > 0 {
            let label = Some(("outcome", outcome.label()));
            self.add("udp_messages_total", label, count);
        }
    }

    #[cfg_attr(
        not(test),
        allow(clippy::unused_self, reason = "only tests read the totals back")
    )]
    pub(super) fn dropped(&mut self, reason: &'static str) {
        metrics::counter!(
            "transport_dropped_total",
            "transport" => "udp",
            "reason" => reason
        )
        .increment(1);
        #[cfg(test)]
        {
            *self.counts.entry(reason).or_default() += 1;
        }
    }
}

/// Room for one message, in the whole budget and in its sender's share.
#[derive(Debug)]
pub(super) struct Room {
    total: InFlight,
    share: InFlight,
}

impl Room {
    /// Hold `bytes` from now on. `false` when they don't fit.
    fn resize(&mut self, bytes: usize) -> bool {
        let bytes = bytes.max(MESSAGE_BYTES);
        [&mut self.total, &mut self.share].into_iter().all(|held| {
            held.shrink_to(bytes);
            bytes == held.bytes() || held.try_grow(bytes - held.bytes())
        })
    }
}

/// A message's pieces so far, in the order they came.
#[derive(Debug)]
struct Gather {
    layout: Layout,
    stored: Vec<u8>,
    places: Vec<usize>,
    /// A bit for each place that has come.
    seen: Vec<u64>,
    first: Instant,
    newest: Instant,
    room: Room,
}

impl Gather {
    fn new(layout: Layout, room: Room, now: Instant) -> Self {
        Self {
            layout,
            stored: Vec::with_capacity(layout.stored()),
            places: Vec::with_capacity(layout.data),
            seen: vec![0; layout.pieces().div_ceil(64)],
            first: now,
            newest: now,
            room,
        }
    }

    /// Store the piece at `place`. `false` when it came before.
    fn add(&mut self, place: usize, bytes: &[u8], now: Instant) -> bool {
        let Some(bits) = self.seen.get_mut(place / 64) else {
            return false;
        };
        let bit = 1 << (place % 64);
        if *bits & bit != 0 {
            return false;
        }
        *bits |= bit;
        self.places.push(place);
        self.stored.extend_from_slice(bytes);
        self.newest = now;
        true
    }

    fn is_whole(&self) -> bool {
        self.places.len() == self.layout.data
    }
}

/// A message with enough pieces to make it.
#[derive(Debug)]
pub(super) struct Whole {
    session: Session,
    number: u64,
    gather: Gather,
}

/// A message's records and the room they hold.
#[derive(Debug)]
pub(super) struct Records {
    pub(super) sender: Arc<str>,
    pub(super) list: Vec<Record>,
    pub(super) bytes: usize,
    pub(super) room: Room,
}

/// What became of a [`Whole`], for the session it is from.
#[derive(Debug)]
pub(super) struct Finished {
    session: Session,
    number: u64,
    outcome: Outcome,
    counts: Option<Counts>,
}

impl Whole {
    /// Whether making the message is work for another thread.
    pub(super) fn is_large(&self) -> bool {
        self.needs_repair() || self.gather.layout.len > 64 * 1024
    }

    fn needs_repair(&self) -> bool {
        let data = self.gather.layout.data;
        self.gather.places.iter().any(|&place| place >= data)
    }

    /// Make the message and read its records. `cost` is what a record takes
    /// besides its bytes.
    pub(super) fn read(self, cost: usize) -> (Finished, Option<Records>) {
        let Self {
            session,
            number,
            ref gather,
        } = self;
        let whole = if self.needs_repair() {
            Outcome::Repaired
        } else {
            Outcome::Received
        };
        let finished = |outcome, counts| Finished {
            session,
            number,
            outcome,
            counts,
        };
        let Some(text) = rebuild(gather) else {
            return (finished(Outcome::Corrupt, None), None);
        };
        match read_message(&text, cost, self.gather.room) {
            Ok((counts, records)) => (finished(whole, Some(counts)), Some(records)),
            Err(outcome) => (finished(outcome, None), None),
        }
    }
}

impl Finished {
    /// The same message, not queued after all.
    pub(super) fn refused(self) -> Self {
        Self {
            outcome: Outcome::Refused,
            counts: None,
            ..self
        }
    }
}

/// The message its pieces make. `None` when its checksum says otherwise.
fn rebuild(gather: &Gather) -> Option<Vec<u8>> {
    let Layout {
        len,
        crc,
        data,
        repair,
        piece,
    } = gather.layout;
    let mut text = vec![0; data * piece];
    let mut is_missing = false;
    let pieces = || gather.places.iter().zip(gather.stored.chunks_exact(piece));
    for (&place, bytes) in pieces() {
        match text.chunks_exact_mut(piece).nth(place) {
            Some(at) => at.copy_from_slice(bytes),
            None => is_missing = true,
        }
    }
    if is_missing {
        let mut decoder = ReedSolomonDecoder::new(data, repair, piece).ok()?;
        for (&place, bytes) in pieces() {
            match place.checked_sub(data) {
                None => decoder.add_original_shard(place, bytes),
                Some(place) => decoder.add_recovery_shard(place, bytes),
            }
            .ok()?;
        }
        let restored = decoder.decode().ok()?;
        for (place, bytes) in restored.restored_original_iter() {
            text.chunks_exact_mut(piece)
                .nth(place)?
                .copy_from_slice(bytes);
        }
    }
    text.truncate(len);
    (crc32c::crc32c(&text) == crc).then_some(text)
}

/// A message's bytes: the records before it, their count, the sender's name,
/// then each record's length and frame.
pub(super) fn write_message(before: u64, sender: &str, frames: &[Vec<u8>]) -> Vec<u8> {
    let len: usize = frames.iter().map(|frame| 4 + frame.len()).sum();
    let mut out = Vec::with_capacity(MIN_MESSAGE + sender.len() + len);
    out.extend_from_slice(&before.to_be_bytes());
    out.extend_from_slice(&fit(frames.len()).to_be_bytes());
    write_name(&mut out, sender);
    for frame in frames {
        out.extend_from_slice(&fit(frame.len()).to_be_bytes());
        out.extend_from_slice(frame);
    }
    out
}

/// Read a message's records, each charged to `room` before the next is made:
/// small ones take more memory than the message did.
fn read_message(text: &[u8], cost: usize, mut room: Room) -> Result<(Counts, Records), Outcome> {
    let (count, before, sender, mut rest) = message_head(text).ok_or(Outcome::Corrupt)?;
    let mut list = Vec::new();
    let mut held = 0;
    while !rest.is_empty() {
        let (record, after) = next_record(rest).ok_or(Outcome::Corrupt)?;
        held += cost + record_bytes(&record);
        if held > room.total.bytes() && !room.resize(held) {
            return Err(Outcome::Refused);
        }
        list.push(record);
        rest = after;
    }
    let records = list.len() as u64;
    if records == 0 || records != u64::from(count) {
        return Err(Outcome::Corrupt);
    }
    if !room.resize(held) {
        return Err(Outcome::Refused);
    }
    let records_read = Records {
        sender,
        list,
        bytes: text.len(),
        room,
    };
    Ok((Counts { before, records }, records_read))
}

/// The record count, the records before them, the sender, and the rest.
fn message_head(text: &[u8]) -> Option<(u32, u64, Arc<str>, &[u8])> {
    let (before, rest) = text.split_first_chunk()?;
    let (count, rest) = rest.split_first_chunk()?;
    let (&len, rest) = rest.split_first()?;
    let (sender, rest) = rest.split_at_checked(usize::from(len))?;
    let sender = std::str::from_utf8(sender).ok()?.into();
    Some((
        u32::from_be_bytes(*count),
        u64::from_be_bytes(*before),
        sender,
        rest,
    ))
}

fn next_record(text: &[u8]) -> Option<(Record, &[u8])> {
    let (len, rest) = text.split_first_chunk()?;
    let len = usize::try_from(u32::from_be_bytes(*len)).ok()?;
    let (frame, rest) = rest.split_at_checked(len)?;
    Some((Record::decode(frame).ok()?, rest))
}

/// The bytes a record holds beside its own struct.
fn record_bytes(record: &Record) -> usize {
    const FIELD: usize = size_of::<crate::transport::work_batch::Header>() + 32;
    let headers = record
        .headers
        .iter()
        .map(|(k, v)| FIELD + k.len() + v.len());
    let key = record.key.as_ref().map_or(0, |key| 32 + key.len());
    record.payload.len() + key + FIELD + headers.sum::<usize>()
}

/// A message of a live session.
#[derive(Debug)]
enum Started {
    Gathering(Box<Gather>),
    /// Handed over, and not [`Finished`] yet.
    Reading,
}

#[derive(Debug)]
struct Live {
    numbers: Numbers,
    started: HashMap<u64, Started>,
    share: InFlightBudget,
    newest: Instant,
    /// Its last heartbeat says it has closed.
    is_closed: bool,
    sender: Option<Arc<str>>,
    /// Lost since they were last logged.
    lost: Lost,
    logged: Option<Instant>,
}

/// Sessions that ended, oldest first.
#[derive(Debug, Default)]
struct Ended {
    order: VecDeque<Session>,
    numbers: HashMap<Session, Numbers>,
}

/// Every session, and the budget their messages share.
#[derive(Debug)]
pub(super) struct Assembler {
    limits: Limits,
    budget: InFlightBudget,
    live: HashMap<Session, Live>,
    ended: Ended,
    pub(super) tally: Tally,
}

impl Assembler {
    pub(super) fn new(limits: Limits, budget: InFlightBudget) -> Self {
        Self {
            limits,
            budget,
            live: HashMap::new(),
            ended: Ended::default(),
            tally: Tally::default(),
        }
    }

    /// Take one datagram, and return the message it completes. While `is_held`
    /// no message is started, and those under way go on.
    pub(super) fn packet(&mut self, data: &[u8], is_held: bool, now: Instant) -> Option<Whole> {
        match Packet::read(data, self.limits.max_message) {
            Err(bad) => {
                self.tally.dropped(Bad::reason(bad));
                None
            }
            Ok(Packet::Heartbeat(heartbeat)) => {
                self.heartbeat(&heartbeat, now);
                None
            }
            Ok(Packet::Piece(piece)) => self.piece(&piece, is_held, now),
        }
    }

    fn heartbeat(&mut self, heartbeat: &Heartbeat<'_>, now: Instant) {
        // A last one is sent again after the session ended here.
        if heartbeat.is_last && self.ended.numbers.contains_key(&heartbeat.session) {
            return;
        }
        // A sender's first says 0, so one that says more was missed until now. A
        // last one can be all that came of a short sender, with repair packets
        // still to come.
        let start = if heartbeat.is_last {
            Numbers::start_from(heartbeat.next)
        } else {
            heartbeat.next
        };
        let Some(live) = self.session(heartbeat.session, start, now) else {
            return;
        };
        live.newest = now;
        live.is_closed = heartbeat.is_last;
        live.numbers
            .heartbeat(heartbeat.next, heartbeat.records, now);
        if live.sender.as_deref() != Some(heartbeat.name) {
            live.sender = Some(heartbeat.name.into());
        }
    }

    fn piece(&mut self, piece: &Piece<'_>, is_held: bool, now: Instant) -> Option<Whole> {
        let budget = self.budget.clone();
        let start = Numbers::start_from(piece.number);
        let live = self.session(piece.session, start, now)?;
        live.newest = now;
        if live.numbers.is_settled(piece.number) {
            self.tally.dropped("late");
            return None;
        }
        let layout = piece.layout;
        let started = match live.started.entry(piece.number) {
            std::collections::hash_map::Entry::Occupied(started) => started.into_mut(),
            std::collections::hash_map::Entry::Vacant(unseen) => {
                let cost = message_cost(&layout);
                let room = (!is_held)
                    .then(|| {
                        Some(Room {
                            total: budget.try_reserve(cost)?,
                            share: live.share.try_reserve(cost)?,
                        })
                    })
                    .flatten();
                let Some(room) = room else {
                    live.numbers.settle(piece.number, None, now);
                    self.tally.message(Outcome::Refused, 1);
                    return None;
                };
                live.numbers.start_message(piece.number, now);
                unseen.insert(Started::Gathering(Box::new(Gather::new(layout, room, now))))
            }
        };
        let Started::Gathering(gather) = started else {
            self.tally.dropped("late");
            return None;
        };
        if gather.layout != layout {
            self.tally.dropped("mismatch");
            return None;
        }
        if !gather.add(piece.place, piece.bytes, now) {
            self.tally.dropped("repeat");
            return None;
        }
        if !gather.is_whole() {
            return None;
        }
        let whole = std::mem::replace(started, Started::Reading);
        let Started::Gathering(gather) = whole else {
            return None;
        };
        Some(Whole {
            session: piece.session,
            number: piece.number,
            gather: *gather,
        })
    }

    /// A message from [`packet`](Self::packet) was read, or refused after that.
    pub(super) fn finish(&mut self, finished: &Finished, now: Instant) {
        self.tally.message(finished.outcome, 1);
        if let Some(live) = self.live.get_mut(&finished.session) {
            live.started.remove(&finished.number);
            live.numbers.settle(finished.number, finished.counts, now);
        }
    }

    /// Give up what has waited too long, count what is lost, and end the
    /// sessions that are over.
    pub(super) fn tick(&mut self, now: Instant) {
        let limits = self.limits;
        let mut over = Vec::new();
        for (session, live) in &mut self.live {
            let is_late = |gather: &Gather| {
                now.duration_since(gather.newest) >= limits.message_idle
                    || now.duration_since(gather.first) >= limits.message_max
            };
            live.give_up(is_late, &mut self.tally, now);
            let lost = live.numbers.expire(now);
            live.note_lost(lost, &mut self.tally, now);
            let idle = now.duration_since(live.newest);
            let is_over =
                idle >= limits.session_idle || (live.is_closed && idle >= limits.message_idle * 2);
            if is_over && live.started.is_empty() {
                over.push(*session);
            }
        }
        for session in over {
            self.end(session, now);
        }
        self.gauge();
    }

    /// Give up every message under way and end every session.
    pub(super) fn close(&mut self, now: Instant) {
        let sessions: Vec<Session> = self.live.keys().copied().collect();
        for session in sessions {
            if let Some(live) = self.live.get_mut(&session) {
                live.give_up(|_| true, &mut self.tally, now);
            }
            self.end(session, now);
        }
        self.gauge();
    }

    fn gauge(&self) {
        #[allow(
            clippy::cast_precision_loss,
            reason = "a session count is far under 2^52"
        )]
        metrics::gauge!("udp_sessions").set(self.live.len() as f64);
    }

    /// The live session, made or brought back for a packet of its own. A new one's
    /// numbers begin at `start`. `None` when there is no room for it.
    fn session(&mut self, session: Session, start: u64, now: Instant) -> Option<&mut Live> {
        if !self.live.contains_key(&session) {
            if self.live.len() >= self.limits.max_sessions && !self.make_room(now) {
                self.tally.dropped("sessions_full");
                return None;
            }
            let numbers = self.ended.take(&session).unwrap_or_else(|| {
                let numbers = Numbers::new(start, self.limits.message_idle);
                if numbers.has_joined_late() {
                    self.tally.add("udp_sessions_joined_late_total", None, 1);
                }
                numbers
            });
            // The config holds the share under a semaphore's limit.
            let share = InFlightBudget::new(self.limits.max_session_bytes).ok()?;
            let live = Live {
                numbers,
                started: HashMap::new(),
                share,
                newest: now,
                is_closed: false,
                sender: None,
                lost: Lost::default(),
                logged: None,
            };
            self.live.insert(session, live);
        }
        self.live.get_mut(&session)
    }

    /// End the session that has been quiet longest, for a new one. `false` when
    /// each is in use.
    fn make_room(&mut self, now: Instant) -> bool {
        let quiet = |live: &&Live| {
            live.started.is_empty() && now.duration_since(live.newest) >= self.limits.message_idle
        };
        let longest = self
            .live
            .iter()
            .filter(|(_, live)| quiet(live))
            .min_by_key(|(_, live)| live.newest)
            .map(|(&session, _)| session);
        longest.inspect(|&session| self.end(session, now)).is_some()
    }

    fn end(&mut self, session: Session, now: Instant) {
        let Some(mut live) = self.live.remove(&session) else {
            return;
        };
        let tail = if live.numbers.is_tail_known() {
            "known"
        } else {
            "unknown"
        };
        let lost = live.numbers.end();
        live.logged = None;
        live.note_lost(lost, &mut self.tally, now);
        let label = Some(("tail", tail));
        self.tally.add("udp_sessions_ended_total", label, 1);
        self.ended.keep(session, live.numbers);
    }

    #[cfg(test)]
    pub(super) fn sessions(&self) -> usize {
        self.live.len()
    }

    /// How many ended sessions are kept, in each of the two places.
    #[cfg(test)]
    pub(super) fn ended(&self) -> (usize, usize) {
        (self.ended.order.len(), self.ended.numbers.len())
    }
}

impl Live {
    /// Give up the part messages `is_over` names.
    fn give_up(&mut self, is_over: impl Fn(&Gather) -> bool, tally: &mut Tally, now: Instant) {
        let Self {
            started, numbers, ..
        } = self;
        let over = started.extract_if(
            |_, message| matches!(message, Started::Gathering(gather) if is_over(gather)),
        );
        let mut given_up = 0;
        for (number, _) in over {
            given_up += 1;
            numbers.settle(number, None, now);
        }
        tally.message(Outcome::Incomplete, given_up);
    }

    /// Count what was lost, and log it now and then.
    fn note_lost(&mut self, lost: Lost, tally: &mut Tally, now: Instant) {
        tally.message(Outcome::Lost, lost.messages);
        if lost.records > 0 {
            tally.add("udp_records_lost_total", None, lost.records);
        }
        self.lost.messages = self.lost.messages.saturating_add(lost.messages);
        self.lost.records = self.lost.records.saturating_add(lost.records);
        let is_due = self
            .logged
            .is_none_or(|at| now.duration_since(at) >= LOG_EVERY);
        if self.lost != Lost::default() && is_due {
            let Lost { messages, records } = std::mem::take(&mut self.lost);
            self.logged = Some(now);
            tracing::warn!(
                sender = self.sender.as_deref().unwrap_or("unknown"),
                messages,
                records,
                "one-way UDP lost messages from a sender"
            );
        }
    }
}

impl Ended {
    fn take(&mut self, session: &Session) -> Option<Numbers> {
        let numbers = self.numbers.remove(session)?;
        self.order.retain(|kept| kept != session);
        Some(numbers)
    }

    fn keep(&mut self, session: Session, numbers: Numbers) {
        if self.order.len() >= MAX_ENDED
            && let Some(oldest) = self.order.pop_front()
        {
            self.numbers.remove(&oldest);
        }
        self.order.push_back(session);
        self.numbers.insert(session, numbers);
    }
}
