// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/ledger.rs
// Purpose:   Which files of a site have been read, and which should have come
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a reader remembers of one start of a site, in a directory of its own:
//!
//! - `book.json`: what the site says it sent and since when, the files being
//!   read, and the numbers a person closed
//! - `finished`: a slot of 64 bytes for each number, with the hash of its file
//! - `conflicts`: other files read under a number that was finished already
//!
//! A slot that is lost has its file read twice. No loss here leaves a file unread.

use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead as _, BufReader, ErrorKind, Read as _, Write as _};
use std::os::unix::fs::FileExt as _;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha384};

use super::format::Hash;
use super::outbox::step;
use crate::io::{sync_dir, sync_file, write_durable};

const BOOK: &str = "book.json";
const FINISHED: &str = "finished";
const CONFLICTS: &str = "conflicts";

/// The highest number read. A slot has a place for each number up to it, and a
/// file a minute takes 8,000 years to get there.
pub(super) const HIGHEST: u64 = 1 << 32;

const SLOT_BYTES: usize = 64;

/// What the first byte of a slot says.
const IS_FINISHED: u8 = 1;

/// Numbers in runs, `first` to `last`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Runs(BTreeMap<u64, u64>);

impl Runs {
    pub(super) fn insert(&mut self, mut first: u64, mut last: u64) {
        // Every run that touches this one becomes part of it.
        while let Some((&from, &to)) = self.0.range(..=last.saturating_add(1)).next_back() {
            if to.saturating_add(1) < first {
                break;
            }
            first = first.min(from);
            last = last.max(to);
            self.0.remove(&from);
        }
        self.0.insert(first, last);
    }

    pub(super) fn contains(&self, number: u64) -> bool {
        let run = self.0.range(..=number).next_back();
        run.is_some_and(|(_, &last)| number <= last)
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (u64, u64)> {
        self.0.iter().map(|(&first, &last)| (first, last))
    }

    /// The runs from 1 to `last` that aren't here.
    fn gaps(&self, last: u64) -> Vec<(u64, u64)> {
        let mut gaps = Vec::new();
        let mut next = 1;
        for (first, to) in self.iter() {
            if next > last {
                return gaps;
            }
            if first > next {
                gaps.push((next, last.min(first - 1)));
            }
            next = to.saturating_add(1);
        }
        if next <= last {
            gaps.push((next, last));
        }
        gaps
    }
}

/// What a file is to its number.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Standing {
    New,
    Finished,
    /// The number has other content, read or being read.
    Conflict,
}

/// The newest list of a site.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Heard {
    pub(super) count: u64,
    /// The site's own time.
    pub(super) time_ms: i64,
    /// This host's.
    pub(super) read_ms: i64,
}

/// From when files up to `last` should be here.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
struct Expected {
    last: u64,
    since_ms: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Closed {
    first: u64,
    last: u64,
    why: String,
    time_ms: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct Book {
    list: Option<Heard>,
    /// By `last`, each later than the one before.
    expected: Vec<Expected>,
    closed: Vec<Closed>,
    /// Whether a person said that this start replaces the one before.
    is_accepted: bool,
    /// Files that may have records out and aren't finished.
    begun: BTreeMap<u64, Vec<Hash>>,
}

#[derive(Serialize, Deserialize)]
struct Other {
    number: u64,
    sha384: Hash,
}

pub(super) struct Ledger {
    dir: PathBuf,
    /// How long a file has to come before it is missing.
    settle_ms: i64,
    book: Book,
    slots: File,
    others: File,
    finished: Runs,
    /// Finished or closed.
    settled: Runs,
    other: HashSet<(u64, Hash)>,
}

impl Ledger {
    /// Open the ledger in `dir`, or start one.
    pub(super) fn open(dir: PathBuf, settle: Duration) -> io::Result<Self> {
        fs::create_dir_all(&dir)?;
        let mut options = OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        let slots = options.open(dir.join(FINISHED))?;
        let book = match fs::read(dir.join(BOOK)) {
            Ok(text) => serde_json::from_slice(&text).map_err(|e| unreadable(&dir, &e))?,
            Err(e) if e.kind() == ErrorKind::NotFound && slots.metadata()?.len() == 0 => {
                let book = Book::default();
                save(&dir, &book)?;
                book
            }
            Err(e) if e.kind() == ErrorKind::NotFound => return Err(unreadable(&dir, &e)),
            Err(e) => return Err(e),
        };
        // Each time, since the open that made the directory can have failed here.
        if let Some(parent) = dir.parent() {
            sync_dir(parent)?;
        }
        let finished = read_slots(&dir, &slots)?;
        let mut settled = finished.clone();
        for closed in &book.closed {
            settled.insert(closed.first, closed.last);
        }
        let (others, other) = read_others(&dir)?;
        // This open can have made it, and no later sync covers its name.
        sync_dir(&dir)?;
        let mut this = Self {
            dir,
            settle_ms: i64::try_from(settle.as_millis()).unwrap_or(i64::MAX),
            book,
            slots,
            others,
            finished,
            settled,
            other,
        };
        // A finish is saved in the book with the change after it.
        let mut begun = std::mem::take(&mut this.book.begun);
        for (&number, files) in &mut begun {
            let mut left = Vec::with_capacity(files.len());
            for &sha384 in files.iter() {
                if !this.is_read(number, sha384)? {
                    left.push(sha384);
                }
            }
            *files = left;
        }
        begun.retain(|_, files| !files.is_empty());
        this.book.begun = begun;
        Ok(this)
    }

    /// Change the book, on disk first.
    fn change(&mut self, change: impl FnOnce(&mut Book)) -> io::Result<()> {
        let mut book = self.book.clone();
        change(&mut book);
        save(&self.dir, &book)?;
        self.book = book;
        Ok(())
    }

    /// Whether every record of this file has been released.
    fn is_read(&self, number: u64, sha384: Hash) -> io::Result<bool> {
        Ok(self.finished.contains(number)
            && (self.other.contains(&(number, sha384)) || self.slot(number)? == Some(sha384)))
    }

    pub(super) fn standing(&self, number: u64, sha384: Hash) -> io::Result<Standing> {
        if self.finished.contains(number) {
            return Ok(if self.is_read(number, sha384)? {
                Standing::Finished
            } else {
                Standing::Conflict
            });
        }
        let begun = self.book.begun.get(&number);
        Ok(if begun.is_none_or(|begun| begun.contains(&sha384)) {
            Standing::New
        } else {
            Standing::Conflict
        })
    }

    /// Remember a file before its first record goes out. Whether that is news.
    pub(super) fn begin(&mut self, number: u64, sha384: Hash) -> io::Result<bool> {
        let begun = self.book.begun.get(&number);
        if begun.is_some_and(|begun| begun.contains(&sha384)) {
            return Ok(false);
        }
        self.change(|book| book.begun.entry(number).or_default().push(sha384))?;
        Ok(true)
    }

    /// Remember a file whose every record is released. After an error it isn't,
    /// and a second try writes it again.
    pub(super) fn finish(&mut self, number: u64, sha384: Hash) -> io::Result<()> {
        if self.finished.contains(number) {
            if !self.is_read(number, sha384)? {
                // The newline before it ends a line that a full disk cut short.
                let other = serde_json::to_string(&Other { number, sha384 })?;
                self.others.write_all(format!("\n{other}\n").as_bytes())?;
                step()?;
                sync_file(&self.others, &self.dir.join(CONFLICTS))?;
                self.other.insert((number, sha384));
            }
            self.end(number, sha384);
            return Ok(());
        }
        let place = place(number).ok_or(ErrorKind::InvalidInput)?;
        self.slots.write_all_at(&slot(number, sha384), place)?;
        step()?;
        sync_file(&self.slots, &self.dir.join(FINISHED))?;
        self.finished.insert(number, number);
        self.settled.insert(number, number);
        self.end(number, sha384);
        Ok(())
    }

    /// Forget that a file is begun. It's saved with the next change, and worked
    /// out again at an open before that.
    fn end(&mut self, number: u64, sha384: Hash) {
        if let Some(files) = self.book.begun.get_mut(&number) {
            files.retain(|file| *file != sha384);
            if files.is_empty() {
                self.book.begun.remove(&number);
            }
        }
    }

    /// The file in the folder under `number` is a finished one, and the folder has
    /// one file a number, so no other is still to be read.
    pub(super) fn forget_others(&mut self, number: u64) -> io::Result<()> {
        if !self.book.begun.contains_key(&number) {
            return Ok(());
        }
        self.change(|book| {
            book.begun.remove(&number);
        })
    }

    /// Take the site's word that files up to `last` exist, and time their arrival
    /// from `now_ms`.
    pub(super) fn expect(&mut self, last: u64, now_ms: i64) -> io::Result<()> {
        // A clock set back leaves times to come, which would hide what is missing
        // until then. They are from now at the latest.
        let is_ahead = |expected: &Expected| expected.since_ms > now_ms;
        let was_set_back = self.book.expected.last().is_some_and(is_ahead);
        if last <= self.highest() {
            return if was_set_back {
                self.change(|book| set_back(book, now_ms))
            } else {
                Ok(())
            };
        }
        let ripe = self.ripe(now_ms);
        self.change(|book| {
            set_back(book, now_ms);
            book.expected.drain(..ripe.saturating_sub(1));
            book.expected.push(Expected {
                last,
                since_ms: now_ms,
            });
        })
    }

    /// Take in a list, unless one as new has been read.
    pub(super) fn hear(&mut self, heard: Heard, last: u64) -> io::Result<bool> {
        if self
            .book
            .list
            .is_some_and(|newest| newest.count >= heard.count)
        {
            return Ok(false);
        }
        self.expect(last, heard.read_ms)?;
        self.change(|book| book.list = Some(heard))?;
        Ok(true)
    }

    /// The highest number the site signed for.
    pub(super) fn highest(&self) -> u64 {
        self.book
            .expected
            .last()
            .map_or(0, |expected| expected.last)
    }

    /// How many of `expected` have had their time.
    fn ripe(&self, now_ms: i64) -> usize {
        // A clock set back makes a file late, never early.
        let before = now_ms.saturating_sub(self.settle_ms);
        let expected = &self.book.expected;
        expected.partition_point(|expected| expected.since_ms <= before)
    }

    /// The numbers that should be here by now and aren't finished or closed.
    pub(super) fn missing(&self, now_ms: i64) -> Vec<(u64, u64)> {
        let ripe = self.ripe(now_ms).checked_sub(1);
        ripe.map_or_else(Vec::new, |ripe| {
            self.settled.gaps(self.book.expected[ripe].last)
        })
    }

    /// Stop waiting for what isn't finished of `first` to `last`. A file that
    /// comes after all is still read.
    pub(super) fn close(
        &mut self,
        (first, last): (u64, u64),
        why: String,
        time_ms: i64,
    ) -> io::Result<()> {
        if first == 0 || first > last || last > self.highest() {
            let what = format!("the site has not signed for files {first} to {last}");
            return Err(io::Error::new(ErrorKind::InvalidInput, what));
        }
        self.change(|book| {
            book.closed.push(Closed {
                first,
                last,
                why,
                time_ms,
            });
        })?;
        self.settled.insert(first, last);
        Ok(())
    }

    pub(super) const fn list(&self) -> Option<Heard> {
        self.book.list
    }

    pub(super) const fn finished(&self) -> &Runs {
        &self.finished
    }

    /// The runs of finished numbers that have no other file still to be read.
    pub(super) fn removable(&self) -> Vec<(u64, u64)> {
        let mut runs = Vec::new();
        for (mut first, last) in self.finished.iter() {
            for (&number, _) in self.book.begun.range(first..=last) {
                if number > first {
                    runs.push((first, number - 1));
                }
                first = number + 1;
            }
            if first <= last {
                runs.push((first, last));
            }
        }
        runs
    }

    pub(super) const fn is_accepted(&self) -> bool {
        self.book.is_accepted
    }

    pub(super) fn accept(&mut self) -> io::Result<()> {
        self.change(|book| book.is_accepted = true)
    }

    fn slot(&self, number: u64) -> io::Result<Option<Hash>> {
        let place = place(number).ok_or(ErrorKind::InvalidInput)?;
        let mut bytes = [0; SLOT_BYTES];
        self.slots.read_exact_at(&mut bytes, place)?;
        Ok(read_slot(number, &bytes))
    }
}

/// Where the slot of `number` is.
fn place(number: u64) -> Option<u64> {
    let index = number.checked_sub(1).filter(|_| number <= HIGHEST)?;
    Some(index * SLOT_BYTES as u64)
}

/// A slot: what it says, the hash, and a checksum of both and the number.
fn slot(number: u64, sha384: Hash) -> [u8; SLOT_BYTES] {
    let mut slot = [0; SLOT_BYTES];
    slot[0] = IS_FINISHED;
    slot[1..49].copy_from_slice(&sha384.0);
    let sum = Sha384::new()
        .chain_update(number.to_be_bytes())
        .chain_update(&slot[..49])
        .finalize();
    slot[49..].copy_from_slice(&sum[..SLOT_BYTES - 49]);
    slot
}

fn read_slot(number: u64, bytes: &[u8; SLOT_BYTES]) -> Option<Hash> {
    let sha384 = Hash(bytes[1..49].try_into().ok()?);
    (*bytes == slot(number, sha384)).then_some(sha384)
}

/// The numbers `slots` says are finished. A damaged slot is a file to read again.
fn read_slots(dir: &Path, slots: &File) -> io::Result<Runs> {
    let mut finished = Runs::default();
    let mut reader = BufReader::with_capacity(1 << 20, slots);
    let mut bytes = [0; SLOT_BYTES];
    let mut damaged = 0_u64;
    for number in 1.. {
        // A slot cut short is one that was never synced.
        match reader.read_exact(&mut bytes) {
            Err(e) if e.kind() == ErrorKind::UnexpectedEof => break,
            read => read?,
        }
        // Numbers a site skipped can be billions, too many to hash.
        if bytes == [0; SLOT_BYTES] {
            continue;
        }
        if read_slot(number, &bytes).is_some() {
            finished.insert(number, number);
        } else {
            damaged += 1;
        }
    }
    if damaged > 0 {
        tracing::warn!(
            path = %dir.display(),
            damaged,
            "signed files: the ledger has damaged entries, so their files are read again"
        );
    }
    Ok(finished)
}

/// The conflicts file, open to append, and what it holds.
fn read_others(dir: &Path) -> io::Result<(File, HashSet<(u64, Hash)>)> {
    let mut options = OpenOptions::new();
    options.read(true).append(true).create(true);
    let file = options.open(dir.join(CONFLICTS))?;
    let mut others = HashSet::new();
    for line in BufReader::new(&file).split(b'\n') {
        // One cut short was never synced, so its file is read again.
        let other = serde_json::from_slice::<Other>(&line?).ok();
        others.extend(other.map(|other| (other.number, other.sha384)));
    }
    Ok((file, others))
}

fn unreadable(dir: &Path, error: &dyn std::fmt::Display) -> io::Error {
    let book = dir.join(BOOK);
    let what = format!("{} can't be read: {error}. Put it back", book.display());
    let what = format!("{what}, or remove the directory to read its files again");
    io::Error::new(ErrorKind::InvalidData, what)
}

/// Make no time in `book` later than `now_ms`.
fn set_back(book: &mut Book, now_ms: i64) {
    for expected in &mut book.expected {
        expected.since_ms = expected.since_ms.min(now_ms);
    }
}

fn save(dir: &Path, book: &Book) -> io::Result<()> {
    write_durable(&dir.join(BOOK), &serde_json::to_vec(book)?)?;
    step()
}

#[cfg(test)]
mod tests {
    use super::super::outbox::steps::stop_after;
    use super::*;
    use crate::io::power;

    const HOUR: Duration = Duration::from_hours(1);
    const HOUR_MS: i64 = 3_600_000;
    const A: Hash = Hash([1; 48]);
    const B: Hash = Hash([2; 48]);

    fn open(dir: &Path) -> Ledger {
        Ledger::open(dir.join("north-1.x"), HOUR).unwrap()
    }

    #[test]
    fn numbers_join_into_runs() {
        for (put, runs, gaps) in [
            (&[][..], &[][..], &[(1, 9)][..]),
            (&[(1, 1), (2, 2)], &[(1, 2)], &[(3, 9)]),
            (&[(3, 3), (1, 1), (2, 2)], &[(1, 3)], &[(4, 9)]),
            (
                &[(5, 6), (2, 3)],
                &[(2, 3), (5, 6)],
                &[(1, 1), (4, 4), (7, 9)],
            ),
            (
                &[(2, 3), (5, 6), (8, 8), (3, 7)],
                &[(2, 8)],
                &[(1, 1), (9, 9)],
            ),
            (&[(2, 8), (4, 5)], &[(2, 8)], &[(1, 1), (9, 9)]),
            (&[(1, 4), (9, 30)], &[(1, 4), (9, 30)], &[(5, 8)]),
            (&[(1, u64::MAX), (7, 7)], &[(1, u64::MAX)], &[]),
        ] {
            let mut all = Runs::default();
            for &(first, last) in put {
                all.insert(first, last);
            }
            assert_eq!(all.iter().collect::<Vec<_>>(), runs, "{put:?}");
            assert_eq!(all.gaps(9), gaps, "{put:?}");
            for number in 1..12 {
                let is_in = runs.iter().any(|&(f, l)| (f..=l).contains(&number));
                assert_eq!(all.contains(number), is_in, "{number} of {put:?}");
            }
        }
    }

    /// Each answer is the same after a restart.
    #[test]
    fn a_file_is_new_until_it_is_finished_and_its_number_has_one_content() {
        let dir = tempfile::tempdir().unwrap();
        let check = |what: &str, wants: [(u64, Hash, Standing); 3]| {
            let ledger = open(dir.path());
            for (number, sha384, want) in wants {
                let got = ledger.standing(number, sha384).unwrap();
                assert_eq!(got, want, "{what}: {number}");
            }
        };
        let (new, finished, conflict) = (Standing::New, Standing::Finished, Standing::Conflict);
        check("empty", [(1, A, new), (1, B, new), (3, A, new)]);
        open(dir.path()).begin(3, A).unwrap();
        check("begun", [(3, A, new), (3, B, conflict), (1, B, new)]);
        open(dir.path()).finish(3, A).unwrap();
        check(
            "finished",
            [(3, A, finished), (3, B, conflict), (2, A, new)],
        );
        open(dir.path()).finish(3, B).unwrap();
        check("both", [(3, A, finished), (3, B, finished), (4, A, new)]);
        // Two contents begun, and the second is finished.
        let mut ledger = open(dir.path());
        ledger.begin(5, A).unwrap();
        ledger.begin(5, B).unwrap();
        ledger.finish(5, B).unwrap();
        assert_eq!(ledger.standing(5, A).unwrap(), conflict);
        let runs: Vec<_> = ledger.finished().iter().collect();
        assert_eq!(runs, [(3, 3), (5, 5)]);
        // The first is still to be read, so its number isn't for removal.
        assert_eq!(ledger.removable(), [(3, 3)]);
        drop(ledger);
        let mut ledger = open(dir.path());
        assert_eq!(ledger.removable(), [(3, 3)]);
        ledger.finish(5, A).unwrap();
        assert_eq!(ledger.removable(), [(3, 3), (5, 5)]);
        drop(ledger);
        let mut ledger = open(dir.path());
        assert_eq!(ledger.removable(), [(3, 3), (5, 5)]);
        ledger.finish(4, A).unwrap();
        ledger.begin(4, B).unwrap();
        assert_eq!(ledger.removable(), [(3, 3), (5, 5)]);
        ledger.forget_others(4).unwrap();
        assert_eq!(ledger.removable(), [(3, 5)]);
        drop(ledger);
        let mut ledger = open(dir.path());
        assert_eq!(ledger.removable(), [(3, 5)]);
        assert!(ledger.finish(HIGHEST + 1, A).is_err());
        assert!(ledger.finish(0, A).is_err());
    }

    /// A stop at any step leaves a file as it was or as it was to be, and the
    /// same call then ends as it should.
    #[test]
    fn a_stop_part_way_never_finishes_a_file_that_was_not() {
        type Call = fn(&mut Ledger) -> io::Result<()>;
        let calls: [(&str, Call); 5] = [
            ("begin", |ledger| ledger.begin(1, A).map(drop)),
            ("finish", |ledger| ledger.finish(1, A)),
            ("other", |ledger| ledger.finish(1, B)),
            ("expect", |ledger| ledger.expect(4, 0)),
            ("close", |ledger| ledger.close((2, 3), "lost".into(), 0)),
        ];
        let dir = tempfile::tempdir().unwrap();
        for (what, call) in calls {
            let mut ledger = open(dir.path());
            stop_after(Some(0));
            assert!(call(&mut ledger).is_err(), "{what}");
            call(&mut ledger).unwrap();
            drop(ledger);
            call(&mut open(dir.path())).unwrap();
        }
        let ledger = open(dir.path());
        for sha384 in [A, B] {
            assert_eq!(ledger.standing(1, sha384).unwrap(), Standing::Finished);
        }
        assert_eq!(ledger.missing(HOUR_MS), [(4, 4)]);
    }

    /// What a call has answered for is there after a power cut.
    #[test]
    fn a_power_cut_loses_nothing_that_was_answered() {
        type Call = fn(&mut Ledger) -> io::Result<()>;
        type Holds = fn(&Ledger) -> bool;
        let calls: [(&str, Call, Holds); 5] = [
            // The first two come before a saved book syncs the directory.
            (
                "finish",
                |l| l.finish(1, A),
                |l| l.standing(1, A).unwrap() == Standing::Finished,
            ),
            (
                "other",
                |l| l.finish(1, B),
                |l| l.standing(1, B).unwrap() == Standing::Finished,
            ),
            ("expect", |l| l.expect(4, 0), |l| l.highest() == 4),
            (
                "begin",
                |l| l.begin(9, A).map(drop),
                |l| l.standing(9, B).unwrap() == Standing::Conflict,
            ),
            (
                "close",
                |l| l.close((2, 3), "lost".into(), 0),
                |l| l.missing(HOUR_MS) == [(4, 4)],
            ),
        ];
        let dir = tempfile::tempdir().unwrap();
        let disk = dir.path().join("disk");
        fs::create_dir(&disk).unwrap();
        power::watch(&disk);
        let mut ledger = open(&disk);
        for (at, (what, call, _)) in calls.iter().enumerate() {
            call(&mut ledger).unwrap();
            let left = dir.path().join(what);
            power::cut(&left);
            let left = open(&left);
            for (before, _, holds) in &calls[..=at] {
                assert!(holds(&left), "{before} after {what}");
            }
        }
    }

    #[test]
    fn a_damaged_ledger_reads_a_file_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join("north-1.x").join(name);
        let mut ledger = open(dir.path());
        for number in 1..=4 {
            ledger.finish(number, A).unwrap();
        }
        ledger.finish(4, B).unwrap();
        drop(ledger);
        // Damage 2, swap in 1 for 3, and cut 4 short.
        let mut bytes = fs::read(path(FINISHED)).unwrap();
        bytes[SLOT_BYTES + 20] ^= 1;
        bytes.copy_within(0..SLOT_BYTES, 2 * SLOT_BYTES);
        fs::write(path(FINISHED), &bytes[..4 * SLOT_BYTES - 1]).unwrap();
        let mut file = OpenOptions::new()
            .append(true)
            .open(path(CONFLICTS))
            .unwrap();
        file.write_all(b"{\"number\":4,").unwrap();

        let mut ledger = open(dir.path());
        assert_eq!(ledger.finished().iter().collect::<Vec<_>>(), [(1, 1)]);
        ledger.finish(1, B).unwrap();
        ledger.finish(4, A).unwrap();
        drop(ledger);
        let ledger = open(dir.path());
        for (number, sha384) in [(1, A), (1, B), (4, A), (4, B)] {
            let standing = ledger.standing(number, sha384).unwrap();
            assert_eq!(standing, Standing::Finished, "{number}");
        }
        drop(ledger);
        for break_it in [
            |book: &Path| fs::write(book, "{").unwrap(),
            |book: &Path| fs::remove_file(book).unwrap(),
        ] {
            break_it(&path(BOOK));
            let error = Ledger::open(dir.path().join("north-1.x"), HOUR).err();
            let error = error.map_or_default(|e| e.to_string());
            assert!(error.contains("book.json can't be read"), "{error}");
        }
    }

    /// A clock set back holds off no number for longer than its hour.
    #[test]
    fn a_clock_set_back_hides_nothing_missing() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path());
        ledger.expect(3, 90 * HOUR_MS).unwrap();
        assert_eq!(ledger.missing(HOUR_MS), []);
        // What the site signs for next may be nothing later.
        ledger.expect(2, 0).unwrap();
        for ledger in [ledger, open(dir.path())] {
            assert_eq!(ledger.missing(HOUR_MS - 1), []);
            assert_eq!(ledger.missing(HOUR_MS), [(1, 3)]);
        }
    }

    /// A number is missing an hour after the site first signed for it, whatever
    /// comes later, until its file is read or a person closes it.
    #[test]
    fn a_number_is_missing_once_its_time_is_up() {
        let dir = tempfile::tempdir().unwrap();
        let mut ledger = open(dir.path());
        ledger.expect(3, 0).unwrap();
        ledger.finish(2, A).unwrap();
        let heard = |count, read_ms| Heard {
            count,
            time_ms: 5,
            read_ms,
        };
        let half = HOUR_MS / 2;
        assert!(ledger.hear(heard(7, half), 6).unwrap());
        for old in [6, 7] {
            assert!(!ledger.hear(heard(old, half), 90).unwrap(), "{old}");
        }
        ledger.expect(5, HOUR_MS).unwrap();
        ledger = open(dir.path());
        assert_eq!(ledger.list(), Some(heard(7, half)));
        assert_eq!(ledger.highest(), 6);
        for (now, want) in [
            (-HOUR_MS, &[][..]),
            (HOUR_MS - 1, &[]),
            (HOUR_MS, &[(1, 1), (3, 3)]),
            (HOUR_MS + half, &[(1, 1), (3, 6)]),
        ] {
            assert_eq!(ledger.missing(now), want, "{now}");
        }
        // Those whose time is up are kept as one.
        ledger.expect(9, HOUR_MS * 2).unwrap();
        assert_eq!(ledger.book.expected.len(), 2);
        assert_eq!(ledger.missing(HOUR_MS * 2), [(1, 1), (3, 6)]);

        ledger
            .close((1, 4), "the disk was wiped".into(), 0)
            .unwrap();
        for bad in [(0, 1), (4, 3), (8, 10)] {
            assert!(ledger.close(bad, String::new(), 0).is_err(), "{bad:?}");
        }
        ledger = open(dir.path());
        assert_eq!(ledger.missing(HOUR_MS * 2), [(5, 6)]);
        assert_eq!(ledger.standing(3, A).unwrap(), Standing::New);
        ledger.finish(3, A).unwrap();
        assert_eq!(ledger.finished().iter().collect::<Vec<_>>(), [(2, 3)]);
        assert!(!ledger.is_accepted());
        ledger.accept().unwrap();
        assert!(open(dir.path()).is_accepted());
    }
}
