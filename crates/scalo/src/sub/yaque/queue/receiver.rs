// Copied from yaque 0.6.6, src/queue/receiver.rs: https://github.com/tokahuke/yaque
// Copyright 2020 Pedro Bittencourt Arruda. Apache License 2.0, see /NOTICE.
// Modified for scalo.

//! The receiving half: reads whole entries in transactions, deleting each
//! segment once every entry in it is committed.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
#[cfg(feature = "spool")]
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::{Options, SHAPE_BYTES, Shape, scan, segment_filename, segments};
use crate::spool_codec::is_environmental;
use crate::yaque::header::{EOF, Header};
#[cfg(feature = "spool")]
use crate::yaque::state::Unsaved;
use crate::yaque::state::{Persistence, QueueState, RECV_METADATA, write_position_durable};
use crate::yaque::sync::{FileGuard, Follower, Home, Limit, Shared};
use crate::yaque::{MIN_READ_BUFFER, MemoryGuard, count};

/// The receiver saves its committed position after this many records, an
/// entry counting as the records its shape names...
const SAVE_EVERY_RECORDS: u64 = 250;
/// ...or this long after the last save, whichever comes first. A crash
/// replays at most what was committed since.
const SAVE_EVERY: Duration = Duration::from_millis(350);

/// What is queued after the committed position.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Queued {
    pub(crate) entries: u64,
    /// The records the entries hold, by their shape.
    pub(crate) records: u64,
    /// Their payload bytes.
    pub(crate) bytes: u64,
}

/// What one [`Receiver::read`] took.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Taken {
    /// Entries added to the open transaction.
    pub(crate) entries: usize,
    /// The memory guard refused the next entry, so the read stopped short.
    pub(crate) held_back: bool,
}

/// The receiving half of a queue.
pub(crate) struct Receiver {
    base: PathBuf,
    follower: Follower,
    /// Where the next read starts.
    state: QueueState,
    /// Where the open transaction started.
    committed: QueueState,
    /// Segments passed over because their files were gone, from the committed
    /// position on. A transaction given up brings the read back over them.
    lost: BTreeSet<u64>,
    /// Whether one was found gone, or there again, since the last look.
    #[cfg(feature = "spool")]
    has_changed: bool,
    /// The open transaction's entries, the position after each, and the
    /// records each holds.
    taken: Vec<Vec<u8>>,
    ends: Vec<QueueState>,
    records: Vec<u64>,
    /// Bytes the open transaction reserved with the memory guard.
    reserved: u64,
    spare: Spare,
    shape: Option<fn(&[u8]) -> Shape>,
    strict: Option<u64>,
    records_since_save: u64,
    saved_at: Instant,
    shared: Arc<Shared>,
    store: &'static str,
    home: Home,
    lock: FileGuard,
}

impl Receiver {
    /// Opens the receiving half at its saved position.
    pub(crate) fn open(
        base: &Path,
        options: Options,
        shared: Arc<Shared>,
        home: Home,
        lock: FileGuard,
    ) -> io::Result<Self> {
        let (persistence, saved) = Persistence::open(base)?;
        let state = start_at(saved.unwrap_or_default(), &shared);
        let saved = match saved {
            // A kill would otherwise find the old position past newer entries.
            Some(old) if old != state => {
                match write_position_durable(&base.join(RECV_METADATA), state) {
                    Ok(()) => Some(state),
                    Err(e) => {
                        tracing::warn!(error = %e, "cannot save the spool's read position at open");
                        // The next entry then starts a segment the old position isn't in.
                        shared.request_roll();
                        None
                    }
                }
            }
            saved => saved,
        };
        shared.set_persistence(persistence, state, saved);
        Ok(Self {
            base: base.to_path_buf(),
            follower: Follower::new(
                segment_filename(base, state.segment),
                state.position,
                options.read_buffer_bytes,
            ),
            state,
            committed: state,
            lost: BTreeSet::new(),
            #[cfg(feature = "spool")]
            has_changed: false,
            taken: Vec::new(),
            ends: Vec::new(),
            records: Vec::new(),
            reserved: 0,
            spare: Spare {
                buffers: Vec::new(),
                held: 0,
                cap: options.recycle_bytes,
            },
            shape: options.shape,
            strict: options.strict,
            records_since_save: 0,
            saved_at: Instant::now(),
            shared,
            store: options.store,
            home,
            lock,
        })
    }

    /// The entries, records and payload bytes queued after the committed
    /// position, read from the segments' headers and each entry's leading
    /// bytes. A strict queue leaves out a segment too damaged to read.
    ///
    /// # Errors
    ///
    /// The directory read's error, or a segment's.
    pub(crate) fn queued(&self) -> io::Result<Queued> {
        let mut queued = Queued::default();
        for number in segments(&self.base)? {
            if number < self.committed.segment {
                continue;
            }
            let from = if number == self.committed.segment {
                self.committed.position
            } else {
                0
            };
            match scan(
                &segment_filename(&self.base, number),
                from,
                None,
                self.shape,
                self.strict.unwrap_or(0),
            ) {
                Ok(found) => {
                    queued.entries += found.entries;
                    queued.records += found.records;
                    queued.bytes += found.bytes;
                }
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) if self.strict.is_none() || is_environmental(&e) => return Err(e),
                Err(e) => tracing::warn!(
                    segment = number,
                    error = %e,
                    "cannot count a spool segment's entries"
                ),
            }
        }
        Ok(queued)
    }

    /// Reads whole entries into the open transaction while they hold up to
    /// `max_records` records and `max_bytes` of payload, taking the first
    /// whatever it holds. Never waits: an empty queue reads none.
    ///
    /// With a memory guard, each entry's decoded length, or its stored length
    /// where it names none, is reserved before its buffer is filled. A refusal
    /// stops the read after the first entry, never before it, so a pressed
    /// process drains in smaller reads and still drains.
    ///
    /// # Errors
    ///
    /// A damaged header or a read error at the first entry. Past the first,
    /// the read stops there and the next one meets it.
    pub(crate) fn read(
        &mut self,
        max_records: usize,
        max_bytes: u64,
        guard: Option<&MemoryGuard>,
    ) -> io::Result<Taken> {
        let mut taken = Taken::default();
        let mut bytes = 0;
        let mut records = 0_u64;
        let max_records = u64::try_from(max_records).unwrap_or(u64::MAX);
        while records < max_records {
            match self.next(bytes, max_bytes, records, max_records, guard) {
                Ok(Next::Entry(len, held)) => {
                    taken.entries += 1;
                    bytes += len;
                    records += held;
                }
                Ok(Next::Empty) => break,
                Ok(Next::HeldBack) => {
                    taken.held_back = true;
                    break;
                }
                Err(e) => {
                    self.follower.reopen_at(self.state.position);
                    if taken.entries == 0 {
                        return Err(e);
                    }
                    break;
                }
            }
        }
        Ok(taken)
    }

    /// The open transaction's entries, oldest first.
    pub(crate) fn taken(&self) -> &[Vec<u8>] {
        &self.taken
    }

    /// Where each of the open transaction's entries ends, oldest first.
    #[cfg(feature = "tiered-sink")]
    pub(crate) fn ends(&self) -> &[QueueState] {
        &self.ends
    }

    /// Bytes the open transaction holds reserved with the memory guard.
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reserved
    }

    /// Commits the first `entries` of the open transaction and returns the
    /// rest to the queue, so the next read meets them again. `commit(0, ..)`
    /// rolls the whole transaction back. Segments every committed entry has
    /// left are deleted.
    ///
    /// The committed position is saved every few hundred entries, or sooner
    /// once some time has passed. A save that fails is logged: a crash then
    /// replays more, and loses nothing.
    pub(crate) fn commit(&mut self, entries: usize, guard: Option<&MemoryGuard>) {
        let entries = entries.min(self.taken.len());
        let target = match entries.checked_sub(1) {
            Some(last) => self.ends[last],
            None => self.committed,
        };
        let records: u64 = self.records[..entries].iter().sum();
        if let Some(guard) = guard
            && self.reserved > 0
        {
            guard.release(self.reserved);
        }
        self.reserved = 0;
        for buffer in self.taken.drain(..) {
            self.spare.put(buffer);
        }
        self.ends.clear();
        self.records.clear();
        if target != self.state {
            self.go_to(target);
        }
        let from = self.committed.segment;
        self.committed = target;
        self.shared.commit(target);
        if entries == 0 {
            return;
        }
        self.records_since_save += records;
        let crossed = target.segment > from;
        if crossed
            || self.records_since_save >= SAVE_EVERY_RECORDS
            || self.saved_at.elapsed() >= SAVE_EVERY
        {
            self.save();
        }
        if crossed {
            self.remove_segments(from, target.segment);
        }
    }

    /// Crosses any end-of-segment markers at the read position, deleting each
    /// finished segment, while no transaction is open.
    pub(crate) fn sweep(&mut self) -> io::Result<()> {
        while self.taken.is_empty() {
            let limit = self.shared.limit(self.state.segment);
            if limit == Limit::NotYet {
                break;
            }
            let end = self.follower.end(limit)?;
            let left = end.saturating_sub(self.state.position);
            let sealed = limit == Limit::Sealed;
            if left < 4 || self.follower.peek4(end)? != EOF || !self.ends_here(left, end, sealed)? {
                break;
            }
            self.end_of_segment(false);
        }
        Ok(())
    }

    /// Where the next read starts once the open transaction is rolled back.
    #[cfg(feature = "spool")]
    pub(crate) fn front(&self) -> QueueState {
        self.committed
    }

    /// Fails reads of these offsets in the segment being read with the OS
    /// error `code`.
    #[cfg(all(test, feature = "spool"))]
    pub(crate) fn break_reads(&mut self, offsets: std::ops::Range<u64>, code: i32) {
        self.follower.unreadable = (offsets, code);
    }

    /// The position the next read starts from.
    pub(crate) fn position(&self) -> QueueState {
        self.state
    }

    /// Bytes the queue's segment files hold.
    #[cfg(feature = "tiered-sink")]
    pub(crate) fn disk_bytes(&self) -> u64 {
        self.shared.disk_bytes()
    }

    /// Ready once a whole entry or a segment's end lies past the read
    /// position. Registers the task to wake on the sender's next publish.
    #[cfg(feature = "spool")]
    pub(crate) fn poll_ready(&mut self, cx: &Context<'_>) -> Poll<()> {
        self.shared.register(cx);
        let ready = match self.shared.limit(self.state.segment) {
            Limit::NotYet => false,
            Limit::Sealed => true,
            Limit::Open(end) => end > self.state.position,
        };
        if ready {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }

    /// The next whole entry, if one is readable.
    fn next(
        &mut self,
        bytes: u64,
        max_bytes: u64,
        records: u64,
        max_records: u64,
        guard: Option<&MemoryGuard>,
    ) -> io::Result<Next> {
        loop {
            let limit = self.shared.limit(self.state.segment);
            if limit == Limit::NotYet {
                return Ok(Next::Empty);
            }
            let sealed = limit == Limit::Sealed;
            let end = match self.follower.end(limit) {
                Err(e) if sealed && e.kind() == io::ErrorKind::NotFound && self.is_lost()? => {
                    if self.lost.insert(self.state.segment) {
                        #[cfg(feature = "spool")]
                        {
                            self.has_changed = true;
                        }
                        count("spool_segments_lost_total", self.store);
                        tracing::warn!(
                            segment = self.state.segment,
                            "a spool segment's file is gone; reading on from the next"
                        );
                    }
                    self.end_of_segment(false);
                    continue;
                }
                end => end?,
            };
            if !self.lost.is_empty() && self.lost.remove(&self.state.segment) {
                #[cfg(feature = "spool")]
                {
                    self.has_changed = true;
                }
            }
            let left = end.saturating_sub(self.state.position);
            // The sender publishes whole entries, so a cut one in the open
            // segment is damage, and any push behind it would never be read.
            let strict = !sealed || self.strict.is_some();
            if left < 4 {
                if left == 0 && !sealed {
                    return Ok(Next::Empty);
                }
                // A position past the end was saved once every entry here was read.
                if strict && self.state.position <= end {
                    return Err(self.damage("ends without its marker"));
                }
                self.end_of_segment(left > 0);
                continue;
            }
            let word = self.follower.peek4(end)?;
            if word == EOF {
                if !self.ends_here(left, end, sealed)? {
                    return Err(self.damage("has an end marker before its end"));
                }
                self.end_of_segment(false);
                continue;
            }
            let len = u64::from(Header::decode(word)?.len());
            if self.strict.is_some_and(|shortest| len < shortest) {
                return Err(self.damage("has an entry too short to be one"));
            }
            if left - 4 < len {
                if strict {
                    return Err(self.damage("ends inside the entry"));
                }
                self.end_of_segment(true);
                continue;
            }
            let shape = match self.shape {
                Some(read) => {
                    let peek = usize::try_from(len).unwrap_or(usize::MAX).min(SHAPE_BYTES);
                    read(&self.follower.peek(4 + peek, end)?[4..])
                }
                None => Shape::ONE,
            };
            if !self.taken.is_empty()
                && (bytes + len > max_bytes || records + shape.records > max_records)
            {
                return Ok(Next::Empty);
            }
            let reserve = shape.decoded.map_or(len, |decoded| decoded.max(len));
            let reserved = match guard {
                Some(guard) => guard.try_reserve(reserve),
                None => false,
            };
            if guard.is_some() && !reserved && !self.taken.is_empty() {
                return Ok(Next::HeldBack);
            }
            let read = self.spare.take(len).and_then(|mut buffer| {
                self.follower.consume(4);
                match self.follower.read_into(&mut buffer) {
                    Ok(()) => Ok(buffer),
                    Err(e) => {
                        self.spare.put(buffer);
                        Err(e)
                    }
                }
            });
            if let (Err(_), Some(guard), true) = (&read, guard, reserved) {
                guard.release(reserve);
            }
            let buffer = read?;
            if reserved {
                self.reserved += reserve;
            }
            self.state.position += 4 + len;
            self.taken.push(buffer);
            self.ends.push(self.state);
            self.records.push(shape.records);
            return Ok(Next::Entry(len, shape.records));
        }
    }

    /// Whether the segment is over at the marker the reader is at. The open
    /// segment has nothing behind it. A strict queue allows more markers, which
    /// releases before 2.14.87 wrote when the next segment wouldn't open.
    fn ends_here(&mut self, left: u64, end: u64, sealed: bool) -> io::Result<bool> {
        if left == 4 {
            return Ok(true);
        }
        if !sealed || self.strict.is_none() {
            return Ok(sealed);
        }
        let ended = self.markers_alone(left, end);
        if !matches!(ended, Ok(true)) {
            self.follower.seek(self.state.position)?;
        }
        ended
    }

    /// Whether the `left` bytes up to `end` are all marker bytes. It reads them.
    fn markers_alone(&mut self, mut left: u64, end: u64) -> io::Result<bool> {
        while left > 0 {
            let part =
                usize::try_from(left).map_or(MIN_READ_BUFFER, |left| left.min(MIN_READ_BUFFER));
            let bytes = self.follower.peek(part, end)?;
            if bytes.iter().any(|&byte| byte != EOF[0]) {
                return Ok(false);
            }
            self.follower.consume(part);
            left -= part as u64;
        }
        Ok(true)
    }

    /// Whether the directory has lost the segment being read and holds a later
    /// one. A directory that lost them all, or isn't the queue's own, is a disk
    /// that went away. It can come back at any time, so the directory is checked
    /// on both sides of the listing. One another open has taken is that open's.
    pub(super) fn is_lost(&self) -> io::Result<bool> {
        let is_ours = || Ok::<_, io::Error>(self.home.in_place()? && !self.lock.is_replaced()?);
        if !is_ours()? {
            return Ok(false);
        }
        // Its `InvalidData`, for a stray `.q` file, would read as a damaged queue.
        let held = segments(&self.base).map_err(io::Error::other)?;
        let front = self.state.segment;
        let is_lost = !held.contains(&front) && held.last() > Some(&front);
        Ok(is_lost && is_ours()?)
    }

    /// The error for damage at the read position.
    fn damage(&self, what: &str) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "spool segment {} {what} at byte {}",
                self.state.segment, self.state.position
            ),
        )
    }

    /// Where a read that skips the next entry goes on, and the bytes stored
    /// for that entry, by its header. That's the next segment when a closed one
    /// ends right behind the entry, with no marker. `None` when the header is
    /// damaged.
    ///
    /// # Errors
    ///
    /// The header's read error.
    #[cfg(feature = "spool")]
    pub(crate) fn after_front(&mut self) -> io::Result<Option<(QueueState, u64)>> {
        let limit = self.shared.limit(self.state.segment);
        let end = self.follower.end(limit)?;
        let left = end.saturating_sub(self.state.position);
        if left < 4 {
            return Ok(None);
        }
        let Ok(header) = Header::decode(self.follower.peek4(end)?) else {
            return Ok(None);
        };
        let len = u64::from(header.len());
        if left - 4 < len || len < self.strict.unwrap_or(0) {
            return Ok(None);
        }
        let next = if limit == Limit::Sealed && left - 4 == len {
            self.state.next_segment()
        } else {
            QueueState {
                position: self.state.position + 4 + len,
                ..self.state
            }
        };
        Ok(Some((next, len)))
    }

    /// Reads on from `target`, with no transaction open. The position is saved
    /// and synced first, so a failed save moves nothing. Segments left behind
    /// are deleted.
    ///
    /// # Errors
    ///
    /// The save's error.
    #[cfg(feature = "spool")]
    pub(crate) fn skip_to(&mut self, target: QueueState) -> Result<(), Unsaved> {
        self.shared.save_position_durable(target)?;
        self.move_to(target);
        Ok(())
    }

    /// As [`skip_to`](Self::skip_to) without the save, which the next timed
    /// one makes.
    #[cfg(feature = "spool")]
    pub(crate) fn move_to(&mut self, target: QueueState) {
        let from = self.committed.segment;
        self.go_to(target);
        self.committed = target;
        self.shared.commit(target);
        self.records_since_save = 0;
        self.saved_at = Instant::now();
        self.remove_segments(from, target.segment);
    }

    /// Moves to the next segment. With no transaction open, the finished one
    /// is committed and deleted at once.
    fn end_of_segment(&mut self, torn: bool) {
        if torn {
            tracing::warn!(
                segment = self.state.segment,
                position = self.state.position,
                "a closed spool segment ends without its marker; reading on from the next"
            );
        }
        let finished = self.state.segment;
        let next = self.state.next_segment();
        self.go_to(next);
        if self.taken.is_empty() {
            self.committed = next;
            self.shared.commit(next);
            self.save();
            self.remove_segments(finished, next.segment);
        }
    }

    fn go_to(&mut self, target: QueueState) {
        if target.segment == self.state.segment {
            if let Err(e) = self.follower.seek(target.position) {
                tracing::warn!(error = %e, "cannot seek the spool reader; reopening its segment");
                self.follower.retarget(
                    segment_filename(&self.base, target.segment),
                    target.position,
                );
            }
        } else {
            self.follower.retarget(
                segment_filename(&self.base, target.segment),
                target.position,
            );
        }
        self.state = target;
    }

    /// Saves the committed position now.
    pub(crate) fn save(&mut self) {
        match self.shared.save_position() {
            Ok(()) => {
                self.records_since_save = 0;
                self.saved_at = Instant::now();
            }
            Err(e) => {
                count("spool_position_save_failures_total", self.store);
                tracing::warn!(
                    error = %e,
                    "cannot save the spool's read position; a restart replays from the last one saved"
                );
            }
        }
    }

    /// Whether a segment was found gone, or there again, since this was last
    /// asked.
    #[cfg(feature = "spool")]
    pub(crate) fn take_changed(&mut self) -> bool {
        std::mem::take(&mut self.has_changed)
    }

    /// Delete what was read. A lost segment's file wasn't, so one put back since
    /// stays.
    fn remove_segments(&mut self, from: u64, to: u64) {
        let lost = std::mem::take(&mut self.lost);
        for number in (from..to).filter(|number| !lost.contains(number)) {
            let path = segment_filename(&self.base, number);
            let size = std::fs::metadata(&path).map_or_default(|m| m.len());
            match std::fs::remove_file(&path) {
                Ok(()) => self.shared.remove_disk(size),
                Err(e) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => {
                    count("spool_segment_delete_failures_total", self.store);
                    tracing::warn!(
                        segment = %path.display(),
                        error = %e,
                        "cannot delete a consumed spool segment"
                    );
                }
            }
        }
        self.lost = lost.into_iter().filter(|&lost| lost >= to).collect();
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.save();
    }
}

/// Where to start reading: the saved position, unless it lies past what the
/// sender holds, as after a torn tail was cut off. Everything past the
/// sender's end was consumed or cut.
fn start_at(saved: QueueState, shared: &Shared) -> QueueState {
    match shared.limit(saved.segment) {
        Limit::Open(end) if saved.position > end => {
            tracing::warn!(
                segment = saved.segment,
                saved = saved.position,
                end,
                "the spool's saved read position lies past its end; reading on from the end"
            );
            QueueState {
                position: end,
                ..saved
            }
        }
        _ => saved,
    }
}

enum Next {
    /// An entry of this many payload bytes, holding this many records.
    Entry(u64, u64),
    Empty,
    HeldBack,
}

/// Buffers of committed entries, kept to read the next ones into.
struct Spare {
    buffers: Vec<Vec<u8>>,
    held: usize,
    /// Most bytes of buffers kept.
    cap: usize,
}

impl Spare {
    /// A buffer of `len` zeroed bytes, reusing a kept one.
    fn take(&mut self, len: u64) -> io::Result<Vec<u8>> {
        let len = usize::try_from(len).map_err(io::Error::other)?;
        let mut buffer = match self.buffers.pop() {
            Some(buffer) => {
                self.held -= buffer.capacity();
                buffer
            }
            None => Vec::new(),
        };
        buffer.clear();
        buffer
            .try_reserve_exact(len)
            .map_err(|e| io::Error::new(io::ErrorKind::OutOfMemory, e))?;
        buffer.resize(len, 0);
        Ok(buffer)
    }

    fn put(&mut self, buffer: Vec<u8>) {
        let capacity = buffer.capacity();
        if capacity > 0 && self.held + capacity <= self.cap {
            self.held += capacity;
            self.buffers.push(buffer);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::yaque::queue::channel;

    /// The position is saved once the records committed reach 250, counting
    /// each entry as the records its shape names, not as one. The timed save
    /// is pushed out of the test's reach.
    #[test]
    fn the_position_save_counts_records() {
        for (shape, saved) in [
            (None, false),
            (
                Some(super::super::tests::first_byte_records as fn(&[u8]) -> Shape),
                true,
            ),
        ] {
            let (_dir, path) = crate::yaque::test_queue_dir();
            let options = Options {
                segment_bytes: 1 << 20,
                read_buffer_bytes: 4096,
                recycle_bytes: 1 << 16,
                whole: None,
                damaged_tail: None,
                failed_tail: None,
                strict: None,
                shape,
                store: "test",
            };
            let (mut sender, mut receiver) = channel(&path, options).unwrap();
            receiver.saved_at = Instant::now() + Duration::from_secs(3600);
            for _ in 0..3 {
                sender.send(&[100], b"an entry of 100 records").unwrap();
            }
            assert_eq!(receiver.read(1000, u64::MAX, None).unwrap().entries, 3);
            receiver.commit(3, None);
            let on_disk = std::fs::read(path.join(crate::yaque::RECV_METADATA))
                .ok()
                .and_then(|saved| saved.get(8..16).and_then(|at| at.try_into().ok()))
                .map(u64::from_be_bytes);
            assert_eq!(
                on_disk == Some(receiver.position().position),
                saved,
                "shape {}: saved at {on_disk:?}",
                shape.is_some()
            );
        }
    }
}
