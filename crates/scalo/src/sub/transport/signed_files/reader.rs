// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/reader.rs
// Purpose:   Signed files in: find, check and copy each one, and name what is missing
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The folder is anyone's to write, so nothing in it is believed before a key of
//! the site signed for it. A file is copied once to this side's disk and checked
//! there, and its records come from that copy. Nothing is written to the folder, and
//! files go from it only with `delete_finished`.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File};
use std::io::{self, BufRead as _, BufReader, ErrorKind, Read, Seek as _, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use rustix::fs::{CWD, Mode, OFlags, openat};
use sha2::{Digest as _, Sha384};
use uuid::Uuid;

use super::clear::{Leaving, check_deletes};
use super::format::{Flaw, Hash, List, Manifest, Name, Part, read_line};
use super::keys::SiteKeys;
use super::ledger::{HIGHEST, Heard, Ledger, Standing};
use super::outbox::hold_space;
use crate::backoff::Backoff;
use crate::capped_read;
use crate::clock::epoch_millis;
use crate::compression::{Codec, Compression, Decoder};
use crate::io::{is_full, lock_dir, sync_dir, sync_to_root};
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::work_batch::Record;

/// The largest manifest or list read.
const MOST_ENVELOPE_BYTES: usize = 64 * 1024;

/// Files of one start of a site taken from one look at the folder.
const MOST_FROM_ONE: usize = 64;

/// The same where finished ones are deleted, which a folder can have many of.
const MOST_DELETED: usize = 512;

/// Names of starts nobody has signed for yet, tried from one look.
const MOST_UNKNOWN: usize = 1024;

/// The longest finished files are compared and deleted before others have a turn at
/// the reader.
const TURN: Duration = Duration::from_secs(1);

/// Files that failed and are remembered, for each start of a site.
const MOST_TROUBLED: usize = 1024;

/// Waits before a file that failed is tried again. One that changes goes sooner.
pub(super) const AGAIN: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_mins(10));

/// The same for a file with no room here, which nothing done to it can change.
const ROOM_AGAIN: Backoff = Backoff::new(Duration::from_secs(1), Duration::from_mins(1));

/// Why a number of a site is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SignedFileState {
    /// No manifest of it has come that the site signed.
    Absent,
    /// The manifest is here, and the data isn't or isn't whole yet.
    Incomplete,
    /// The data isn't what the site signed, or the manifest isn't signed.
    Damaged,
    /// The site signed it, and it isn't in a format this version reads.
    Invalid,
    /// Its records were released as failed, or this side's copy of it couldn't be
    /// read. It is to be read again.
    Failed,
    /// Its records are out and not all released.
    InHand,
    /// The disk of `state_path` has no room for a copy of it, with no other copy
    /// there to wait for.
    NoRoom,
}

impl SignedFileState {
    /// The `reason` label value.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Absent => "absent",
            Self::Incomplete => "incomplete",
            Self::Damaged => "damaged",
            Self::Invalid => "invalid",
            Self::Failed => "failed",
            Self::NoRoom => "no_room",
            Self::InHand => "in_hand",
        }
    }
}

/// Files a site signed for that haven't been read in the time they had.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SignedFileGap {
    /// The site.
    pub site: String,
    /// The start of the site's sender these numbers are of.
    pub generation: Uuid,
    /// The first number missing.
    pub first: u64,
    /// The last number missing.
    pub last: u64,
    /// What is known of them.
    pub state: SignedFileState,
}

/// What is known of one start of a site's sender.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SignedFileSite {
    /// The site.
    pub site: String,
    /// The start of its sender.
    pub generation: Uuid,
    /// The highest number it signed for.
    pub highest: u64,
    /// The time in its newest list, by its own clock, in ms since 1970.
    pub listed_ms: Option<i64>,
    /// When that list was read, by this host's clock.
    pub list_read_ms: Option<i64>,
    /// Whether it follows another start and nobody has accepted it.
    pub is_unaccepted: bool,
}

pub(super) struct Settings {
    pub(super) folder: PathBuf,
    pub(super) state_path: PathBuf,
    pub(super) settle: Duration,
    /// How old a site's newest list can be.
    pub(super) quiet: Duration,
    pub(super) max_open_files: usize,
    pub(super) max_record_bytes: usize,
    pub(super) delete_finished: bool,
}

/// One start of a site's sender.
pub(super) type Origin = (String, Uuid);

/// A file as it was when it failed, so a change shows.
pub(super) type Stamp = [Option<(u64, i64, i64, u64)>; 2];

#[derive(Debug, Clone, Copy)]
struct Trouble {
    state: SignedFileState,
    tries: u32,
    due: Instant,
    stamp: Stamp,
}

struct Start {
    ledger: Ledger,
    in_hand: BTreeSet<u64>,
    /// Files that failed, a list by its count.
    trouble: BTreeMap<(bool, u64), Trouble>,
    /// Finished files whose manifest is the one that was read.
    compared: BTreeMap<u64, Stamp>,
    leaving: Leaving,
    /// The count of missing files last logged.
    logged: u64,
    /// The highest file that failed since the mark last started over, so the
    /// files behind the bad ones get a turn.
    failed: Option<(bool, u64)>,
    /// The highest finished file compared, or file that failed, for the same reason.
    seen: Option<(bool, u64)>,
}

/// The files of one start to take from one look.
#[derive(Default)]
struct Turn {
    after: BTreeSet<(bool, u64)>,
    before: BTreeSet<(bool, u64)>,
}

impl Turn {
    /// Add `file`, of which the `most` lowest stay.
    fn add(&mut self, file: (bool, u64), mark: Option<(bool, u64)>, most: usize) {
        let is_before = mark.is_some_and(|mark| file <= mark);
        let into = if is_before {
            &mut self.before
        } else {
            &mut self.after
        };
        keep_lowest(into, file, most);
    }

    /// Whether the mark has gone past every file, so it starts over.
    fn is_past_all(&self) -> bool {
        self.after.is_empty()
    }

    /// Those before the mark and those after it by turns, so neither waits for all
    /// of the other. One before goes first, or it would never get a single place.
    fn into_files(self) -> impl Iterator<Item = (bool, u64)> {
        by_turns(self.before.into_iter(), self.after.into_iter())
    }
}

/// One of each in turn, and then what is left of the longer.
fn by_turns<T>(
    mut first: impl Iterator<Item = T>,
    mut second: impl Iterator<Item = T>,
) -> impl Iterator<Item = T> {
    let pairs = std::iter::from_fn(move || match (first.next(), second.next()) {
        (None, None) => None,
        pair => Some(pair),
    });
    pairs.flat_map(|(first, second)| first.into_iter().chain(second))
}

/// A file that is what its site signed, its records not out yet.
pub(super) struct Checked {
    pub(super) origin: Origin,
    pub(super) number: u64,
    pub(super) sha384: Hash,
    pub(super) records: u64,
    pub(super) lines: Lines,
}

/// Why a file can't be read now.
enum Fault {
    File(SignedFileState, String),
    /// This side's disk has no room for a copy of it, or to note it down.
    NoRoom(io::Error),
    /// This side's disk.
    Disk(io::Error),
}

impl From<io::Error> for Fault {
    fn from(error: io::Error) -> Self {
        if is_full(&error) {
            Self::NoRoom(error)
        } else {
            Self::Disk(error)
        }
    }
}

pub(super) struct Reader {
    settings: Settings,
    keys: SiteKeys,
    starts: BTreeMap<Origin, Start>,
    /// What the last look at the folder found to read.
    queue: VecDeque<Name>,
    /// The sites it found new files of, by their manifests.
    waiting: BTreeSet<String>,
    /// The site of the last file given out, so the next look begins behind it.
    last: Option<String>,
    /// The file the copies in hand are to make room for. It goes first in the next
    /// look, or smaller ones would keep taking what those free.
    room_for: Option<Name>,
    /// The files in the folder with no room here, by start and number.
    short: BTreeSet<(Origin, u64)>,
    /// The last name tried of a start nobody has signed for, so each gets a turn.
    tried: Option<(String, Uuid, u64, bool)>,
    /// The sites with no list of late.
    quiet: BTreeSet<String>,
    /// Why files of a site's unknown starts were rejected, each reason logged once
    /// until a new start of the site is accepted.
    told: BTreeSet<(String, String)>,
    /// Sites with a start that the disk had no room to note down.
    unwritten: BTreeSet<String>,
    /// Since when a site's first list has been looked for.
    opened_ms: i64,
    /// When finished files are compared again.
    compare_again: Instant,
    /// The directory's own lock.
    _lock: File,
}

impl Reader {
    pub(super) fn open(settings: Settings, keys: SiteKeys) -> TransportResult<Self> {
        if settings.delete_finished {
            check_deletes(&settings.folder).map_err(|e| {
                let folder = settings.folder.display();
                let why = format!("delete_finished: files can't be deleted from {folder}: {e}");
                TransportError::Config(format!("signed_files.listen.{why}"))
            })?;
        }
        let state = settings.state_path.clone();
        let fail = |what: String| {
            TransportError::Config(format!("signed files: {}: {what}", state.display()))
        };
        let disk = |e: io::Error| fail(e.to_string());
        fs::create_dir_all(&state).map_err(disk)?;
        sync_to_root(&state, sync_dir).map_err(disk)?;
        let lock = lock_dir(&state).map_err(disk)?;
        let lock = lock.ok_or_else(|| fail("another reader has this directory".into()))?;
        let mut starts = BTreeMap::new();
        for entry in fs::read_dir(&state).map_err(disk)? {
            let name = entry.map_err(disk)?.file_name();
            let origin = name.to_str().and_then(|name| name.split_once('.'));
            let origin = origin.and_then(|(site, id)| Some((site, Uuid::try_parse(id).ok()?)));
            if let Some((site, id)) = origin.filter(|(site, _)| keys.has(site)) {
                let ledger = Ledger::open(state.join(&name), settings.settle).map_err(disk)?;
                starts.insert((site.to_owned(), id), Start::new(ledger));
            }
        }
        Ok(Self {
            compare_again: Instant::now() + settings.settle,
            quiet: BTreeSet::new(),
            told: BTreeSet::new(),
            unwritten: BTreeSet::new(),
            opened_ms: epoch_millis(),
            settings,
            keys,
            starts,
            queue: VecDeque::new(),
            waiting: BTreeSet::new(),
            last: None,
            room_for: None,
            short: BTreeSet::new(),
            tried: None,
            _lock: lock,
        })
    }

    /// Look at the folder for files to read, each site and start in turn and the
    /// lowest numbers first. New files and finished ones, which are compared, go by
    /// turns, so neither keeps the other out.
    pub(super) fn scan(&mut self) -> io::Result<()> {
        let now = Instant::now();
        if now >= self.compare_again {
            self.compare_again = now + self.settings.settle;
            for start in self.starts.values_mut() {
                start.compared.clear();
            }
        }
        let folder = &self.settings.folder;
        let most = if self.settings.delete_finished {
            MOST_DELETED
        } else {
            MOST_FROM_ONE
        };
        let mut left: BTreeMap<Origin, BTreeSet<u64>> = BTreeMap::new();
        // Files to read, and finished ones to compare.
        let mut found: BTreeMap<&Origin, [Turn; 2]> = BTreeMap::new();
        let mut unknown = BTreeSet::new();
        let mut unknown_before = BTreeSet::new();
        let mut short = BTreeSet::new();
        let mut waiting = BTreeSet::new();
        for entry in fs::read_dir(folder)? {
            let name = entry?.file_name();
            let Some(name) = name.to_str().and_then(Name::parse) else {
                continue;
            };
            if name.part == Part::Data || !self.keys.has(&name.site) {
                continue;
            }
            let file = (name.part == Part::Manifest, name.number);
            let Some((origin, start)) = self
                .starts
                .get_key_value(&(name.site.clone(), name.generation))
            else {
                let name = (name.site, name.generation, file.1, file.0);
                let is_before = self.tried.as_ref().is_some_and(|tried| name <= *tried);
                let into = if is_before {
                    &mut unknown_before
                } else {
                    &mut unknown
                };
                // Anyone can put a site's name on a file, so one rejected ends its wait.
                if name.3
                    && !self.unwritten.contains(&name.0)
                    && !self.told.iter().any(|(of, _)| *of == name.0)
                {
                    waiting.insert(name.0.clone());
                }
                keep_lowest(into, name, MOST_UNKNOWN);
                continue;
            };
            let trouble = start.trouble.get(&file);
            if trouble.is_some_and(|trouble| trouble.state == SignedFileState::NoRoom) {
                short.insert((origin.clone(), name.number));
            }
            let waits = (start.leaving).waits(name.number, now, || stamp(folder, &name));
            if file.0 && waits.is_some() {
                left.entry(origin.clone()).or_default().insert(name.number);
            }
            if start.wants(folder, &name, now) {
                let [new, done] = found.entry(origin).or_default();
                if start.is_finished(&name) {
                    done.add(file, start.seen, most);
                } else {
                    new.add(file, start.failed, MOST_FROM_ONE);
                    if name.part == Part::Manifest {
                        waiting.insert(name.site);
                    }
                }
            }
        }
        let mut queue: Vec<(usize, Name)> = Vec::new();
        let mut marks = Vec::new();
        for (origin, [new, done]) in found {
            marks.push((origin.clone(), new.is_past_all(), done.is_past_all()));
            let (site, generation) = origin;
            let files = by_turns(new.into_files(), done.into_files());
            // A list needs no place, so the file after it goes in the same turn.
            let mut next = 0;
            queue.extend(files.take(most).map(|(is_manifest, number)| {
                let turn = next;
                next += usize::from(is_manifest);
                let name = Name {
                    site: site.clone(),
                    generation: *generation,
                    number,
                    part: part(is_manifest),
                };
                (turn, name)
            }));
        }
        let unknown = unknown.into_iter().chain(unknown_before);
        // One site's rejected names mustn't put another's first file behind them.
        let mut turns: BTreeMap<String, usize> = BTreeMap::new();
        queue.extend(
            unknown
                .take(MOST_UNKNOWN)
                .map(|(site, generation, number, is_manifest)| {
                    let next = turns.entry(site.clone()).or_default();
                    let turn = std::mem::replace(next, *next + 1);
                    let name = Name {
                        site,
                        generation,
                        number,
                        part: part(is_manifest),
                    };
                    (turn, name)
                }),
        );
        let is_before = |site: &String| self.last.as_ref().is_some_and(|last| site <= last);
        queue.sort_by_cached_key(|(turn, name)| (*turn, is_before(&name.site), name.site.clone()));
        self.queue = queue.into_iter().map(|(_, name)| name).collect();
        if let Some(first) = self.room_for.take()
            && let Some(at) = self.queue.iter().position(|name| *name == first)
            && let Some(first) = self.queue.remove(at)
        {
            self.queue.push_front(first);
        }
        self.short = short;
        self.waiting = waiting;
        for (origin, start) in &mut self.starts {
            start
                .leaving
                .keep(left.get(origin).unwrap_or(&BTreeSet::new()));
        }
        for (origin, is_past_new, is_past_done) in marks {
            if let Some(start) = self.starts.get_mut(&origin) {
                start.failed = start.failed.filter(|_| !is_past_new);
                start.seen = start.seen.filter(|_| !is_past_done);
            }
        }
        Ok(())
    }

    /// Whether the last look at the folder has no more.
    pub(super) fn is_done(&self) -> bool {
        self.queue.is_empty()
    }

    /// The next file whose records can go out. `None` when the last look at the
    /// folder has no more, or after a while of deletes, since whoever waits for the
    /// reader has a turn first. An error is this side's disk.
    pub(super) fn next(&mut self) -> io::Result<Option<Checked>> {
        let until = Instant::now() + TURN;
        while !self.queue.is_empty()
            && Instant::now() < until
            && let Some(name) = self.queue.pop_front()
        {
            let origin = (name.site.clone(), name.generation);
            if !self.starts.contains_key(&origin) {
                let is_manifest = name.part == Part::Manifest;
                self.tried = Some((name.site.clone(), name.generation, name.number, is_manifest));
            }
            // From before the read, so a file that changes meanwhile is read again.
            let stamp = stamp(&self.settings.folder, &name);
            let taken = if name.part == Part::List {
                self.take_list(&name, &origin).map(|()| None)
            } else {
                self.take_file(&name, &origin, stamp)
            };
            match taken {
                Ok(None) => {}
                Ok(Some(checked)) => {
                    self.short.remove(&(origin, name.number));
                    return Ok(Some(checked));
                }
                Err(Fault::Disk(e)) => return Err(e),
                // A start that can't be noted down holds up its site alone.
                Err(Fault::NoRoom(_)) if self.has_copies() && self.starts.contains_key(&origin) => {
                    self.room_for = Some(name);
                    self.queue.clear();
                }
                Err(Fault::NoRoom(e)) => {
                    let why = format!("no room in state_path for a copy of it: {e}");
                    self.short.insert((origin.clone(), name.number));
                    self.note_trouble(&name, &origin, stamp, SignedFileState::NoRoom, &why);
                }
                // One that went since the look at the folder is absent.
                Err(Fault::File(..)) if is_gone(&self.settings.folder, &name) => {}
                Err(Fault::File(state, why)) => {
                    self.note_trouble(&name, &origin, stamp, state, &why);
                }
            }
        }
        Ok(None)
    }

    /// Whether a file waits that has no room here.
    pub(super) fn is_short(&self) -> bool {
        !self.short.is_empty()
    }

    /// Whether a finished file can't be deleted.
    pub(super) fn has_undeleted(&self) -> bool {
        self.starts.values().any(|start| start.leaving.has_failed())
    }

    /// Whether files are out, whose copies here go once they are read.
    fn has_copies(&self) -> bool {
        self.starts.values().any(|start| !start.in_hand.is_empty())
    }

    fn take_list(&mut self, name: &Name, origin: &Origin) -> Result<(), Fault> {
        let list = List::open(name, &self.envelope(name)?, &self.keys).map_err(flawed)?;
        let heard = Heard {
            count: list.count,
            time_ms: list.time_ms,
            read_ms: epoch_millis(),
        };
        let start = self.start(origin)?;
        start.ledger.hear(heard, list.last)?;
        // A list before this one is never read again.
        let is_after = |&(is_manifest, number): &(bool, u64)| is_manifest || number > name.number;
        start.trouble.retain(|file, _| is_after(file));
        Ok(())
    }

    fn take_file(
        &mut self,
        name: &Name,
        origin: &Origin,
        stamp: Stamp,
    ) -> Result<Option<Checked>, Fault> {
        let is_finished = |start: &Start| start.ledger.finished().contains(name.number);
        // One that is finished is compared, which takes no place.
        let is_compared = self.starts.get(origin).is_some_and(is_finished);
        if !is_compared && !self.has_place(&name.site) {
            return Ok(None);
        }
        let manifest = Manifest::open(name, &self.envelope(name)?, &self.keys).map_err(flawed)?;
        let number = manifest.number;
        if number > HIGHEST {
            let why = format!("numbers go up to {HIGHEST}");
            return Err(Fault::File(SignedFileState::Invalid, why));
        }
        let has_place = self.has_place(&name.site);
        let start = self.start(origin)?;
        start.ledger.expect(number, epoch_millis())?;
        let mut is_conflict = false;
        let standing = start.ledger.standing(number, manifest.sha384)?;
        if standing == Standing::Conflict && start.ledger.finished().contains(number) {
            // Before its data is here, so the number isn't for removal meanwhile.
            let is_new = start.ledger.begin(number, manifest.sha384)?;
            count_conflict(&name.site, is_new);
        }
        match standing {
            Standing::Finished => {
                start.ledger.forget_others(number)?;
                start.compared.insert(number, stamp);
                start.seen = start.seen.max(Some((true, number)));
                start.trouble.remove(&(true, number));
                if self.settings.delete_finished {
                    self.clear(name, origin, &manifest, stamp);
                }
                return Ok(None);
            }
            _ if !has_place => return Ok(None),
            Standing::New => {}
            Standing::Conflict => {
                is_conflict = true;
                tracing::warn!(
                    %name,
                    "signed files: the site signed other content under a number it had used, so \
                     its sender went back to an old copy of its state. It is read too"
                );
            }
        }
        if !start.follows(&manifest)? {
            tracing::warn!(
                %name,
                "signed files: the file does not follow the one read before it, so the site's \
                 sender went back to an old copy of its state"
            );
        }
        let lines = self.copy(name, &manifest)?;
        let start = self.start(origin)?;
        let is_new = start.ledger.begin(number, manifest.sha384)?;
        count_conflict(&name.site, is_conflict && is_new);
        start.in_hand.insert(number);
        let file = (true, number);
        let trouble = start.trouble.get(&file);
        if trouble.is_some_and(|trouble| trouble.state == SignedFileState::NoRoom) {
            start.trouble.remove(&file);
        }
        self.last = Some(name.site.clone());
        Ok(Some(Checked {
            origin: origin.clone(),
            number,
            sha384: manifest.sha384,
            records: manifest.records,
            lines,
        }))
    }

    /// Delete a finished file whose manifest was just read, as it was at `read`.
    fn clear(&mut self, name: &Name, origin: &Origin, manifest: &Manifest, read: Stamp) {
        let Settings { folder, settle, .. } = &self.settings;
        if let Some(start) = self.starts.get_mut(origin)
            && start.leaving.clear(folder, name, manifest, read, *settle)
        {
            start.compared.remove(&name.number);
        }
    }

    /// Failed files remembered, over every start.
    #[cfg(test)]
    pub(super) fn trouble(&self) -> usize {
        self.starts.values().map(|start| start.trouble.len()).sum()
    }

    /// Whether another file of `site` may be out. Past its first, one site takes
    /// half of the places at most, and leaves one for each other that waits with
    /// none and one for a site still to come.
    fn has_place(&self, site: &str) -> bool {
        let most = self.settings.max_open_files;
        let taken: usize = self.starts.values().map(|start| start.in_hand.len()).sum();
        if taken >= most {
            return false;
        }
        let mut out: BTreeMap<&str, usize> = BTreeMap::new();
        for ((of, _), start) in &self.starts {
            if !start.in_hand.is_empty() {
                *out.entry(of).or_default() += start.in_hand.len();
            }
        }
        let Some(&of_site) = out.get(site) else {
            return true;
        };
        let has_none = |of: &&String| !out.contains_key(of.as_str());
        let others = self.waiting.iter().filter(has_none).count() + 1;
        of_site < most.div_ceil(2) && taken + others < most
    }

    /// The start `origin`, which something signed has named.
    fn start(&mut self, origin: &Origin) -> io::Result<&mut Start> {
        if !self.starts.contains_key(origin) {
            let (site, generation) = origin;
            let dir = self
                .settings
                .state_path
                .join(format!("{site}.{generation}"));
            let mut ledger = Ledger::open(dir, self.settings.settle)?;
            let before = self.starts.keys().rfind(|(of, _)| of == site);
            if let Some((_, before)) = before {
                tracing::warn!(
                    %site,
                    %generation,
                    %before,
                    "signed files: the site's sender started again. Its files are read, and those \
                     of the start before stay expected until its gaps are closed"
                );
            } else {
                ledger.accept()?;
            }
            self.starts.insert(origin.clone(), Start::new(ledger));
            self.told.retain(|(of, _)| of != site);
            self.unwritten.remove(site);
        }
        self.starts
            .get_mut(origin)
            .ok_or_else(|| io::Error::other("a start was just added"))
    }

    fn note_trouble(
        &mut self,
        name: &Name,
        origin: &Origin,
        stamp: Stamp,
        state: SignedFileState,
        why: &str,
    ) {
        let Some(start) = self.starts.get_mut(origin) else {
            if state == SignedFileState::NoRoom {
                // It is signed, and this side couldn't note it down.
                if self.unwritten.insert(origin.0.clone()) {
                    count_rejected(state);
                    tracing::warn!(%name, why, "signed files: a file can't be used and is tried again");
                }
                return;
            }
            // Nothing more is kept for a start that nothing signed has named.
            count_rejected(state);
            if self.told.insert((origin.0.clone(), why.to_owned())) {
                tracing::warn!(
                    %name,
                    why,
                    "signed files: a file of a start that nothing signed has named is rejected. \
                     More like it from this site are only counted"
                );
            }
            return;
        };
        if start.fail((name.part == Part::Manifest, name.number), state, stamp) {
            count_rejected(state);
            if state == SignedFileState::Incomplete {
                tracing::debug!(%name, why, "signed files: not whole yet");
            } else {
                tracing::warn!(%name, why, "signed files: a file can't be used and is tried again");
            }
        }
    }

    /// Every record of a file is released. An error leaves it in hand, to be
    /// said again.
    pub(super) fn finish(&mut self, (origin, number): &(Origin, u64), sha: Hash) -> io::Result<()> {
        if let Some(start) = self.starts.get_mut(origin) {
            start.ledger.finish(*number, sha)?;
            start.in_hand.remove(number);
            start.trouble.remove(&(true, *number));
            metrics::counter!("signed_files_read_total", "site" => origin.0.clone()).increment(1);
        }
        Ok(())
    }

    /// A file's records can't all be released, so the whole of it goes again.
    pub(super) fn give_up(&mut self, (origin, number): &(Origin, u64)) {
        let name = Name {
            site: origin.0.clone(),
            generation: origin.1,
            number: *number,
            part: Part::Manifest,
        };
        if let Some(start) = self.starts.get_mut(origin) {
            start.in_hand.remove(number);
        }
        let why = "its records were released as failed, or its copy here couldn't be read";
        let stamp = stamp(&self.settings.folder, &name);
        self.note_trouble(&name, origin, stamp, SignedFileState::Failed, why);
    }

    /// The bytes of a manifest or a list.
    fn envelope(&self, name: &Name) -> Result<Vec<u8>, Fault> {
        let file = open_file(&self.settings.folder, name).map_err(unread)?;
        let bytes = capped_read::read_from(file, MOST_ENVELOPE_BYTES).map_err(unread)?;
        let too_large = || "too large for a manifest".into();
        bytes.ok_or_else(|| Fault::File(SignedFileState::Damaged, too_large()))
    }

    /// Copy the data `manifest` signs to a file nobody else can open, and check
    /// all of it there.
    fn copy(&self, name: &Name, manifest: &Manifest) -> Result<Lines, Fault> {
        let incomplete = |why: &str| Fault::File(SignedFileState::Incomplete, why.into());
        let damaged = |why: &str| Fault::File(SignedFileState::Damaged, why.into());
        let data = Name {
            part: Part::Data,
            ..name.clone()
        };
        let from = match open_file(&self.settings.folder, &data) {
            Err(e) if e.kind() == ErrorKind::NotFound => return Err(incomplete("no data yet")),
            opened => opened.map_err(unread)?,
        };
        let len = from.metadata().map_err(unread)?.len();
        if len < manifest.bytes {
            return Err(incomplete("the data is short"));
        }
        if len > manifest.bytes {
            return Err(damaged("the data is longer than the site signed"));
        }
        let mut ours = tempfile::tempfile_in(&self.settings.state_path)?;
        #[cfg(test)]
        super::outbox::steps::room(&self.settings.state_path, manifest.bytes)?;
        hold_space(&ours, manifest.bytes)?;
        // One byte more shows a file that grows while it is read.
        let from = from.take(manifest.bytes + 1);
        let copied = hash(from, unread, |part| Ok(ours.write_all(part)?))?;
        if copied != (manifest.bytes, manifest.sha384) {
            return Err(damaged("the data is not what the site signed"));
        }
        let invalid = |e: io::Error| match e.raw_os_error() {
            // Reading the copy back failed, which says nothing of the site's file.
            Some(_) => Fault::Disk(e),
            None => Fault::File(SignedFileState::Invalid, e.to_string()),
        };
        let open = |mut file: File| -> io::Result<Lines> {
            file.rewind()?;
            Lines::new(file, manifest, &name.site, self.settings.max_record_bytes)
        };
        let mut lines = open(ours.try_clone()?).map_err(invalid)?;
        let mut records = 0;
        while lines.next().map_err(invalid)?.is_some() {
            records += 1;
        }
        if records != manifest.records || lines.left > 0 {
            let why = "it doesn't have the records its manifest says";
            return Err(Fault::File(SignedFileState::Invalid, why.into()));
        }
        // The two share a place in the file.
        drop(lines);
        Ok(open(ours)?)
    }

    /// What is missing by now, by site and start.
    pub(super) fn gaps(&self) -> Vec<SignedFileGap> {
        let now = epoch_millis();
        let mut gaps = Vec::new();
        for ((site, generation), start) in &self.starts {
            for (first, last) in start.ledger.missing(now) {
                for (first, last, state) in start.split(first, last) {
                    gaps.push(SignedFileGap {
                        site: site.clone(),
                        generation: *generation,
                        first,
                        last,
                        state,
                    });
                }
            }
        }
        gaps
    }

    /// Set the gauges, and log files that have become missing and sites that have
    /// become quiet.
    pub(super) fn report(&mut self) {
        let now = epoch_millis();
        let mut by_site: BTreeMap<&str, u64> = BTreeMap::new();
        for ((site, generation), start) in &mut self.starts {
            let gaps = start.ledger.missing(now);
            let missing = gaps.iter().map(|(first, last)| last - first + 1).sum();
            if missing > start.logged {
                let (first, last) = gaps.first().copied().unwrap_or_default();
                tracing::warn!(
                    %site,
                    %generation,
                    missing,
                    first,
                    last,
                    "signed files: files the site signed for have not been read. `gaps` names \
                     each, for the site to copy again from its outbox"
                );
            }
            start.logged = missing;
            let of_site = by_site.entry(site).or_default();
            *of_site = of_site.saturating_add(missing);
        }
        for (site, missing) in by_site {
            #[allow(clippy::cast_precision_loss, reason = "a gauge")]
            metrics::gauge!("signed_files_missing", "site" => site.to_owned()).set(missing as f64);
        }
        for site in self.keys.sites() {
            // A start can take a while to send its first list, and a list's own time
            // shows an old one.
            let starts = self.starts.iter().filter(|((of, _), _)| of == site);
            let lists = starts.filter_map(|(_, start)| start.ledger.list());
            // By this clock at most, or a list from one set ahead would hide the rest.
            let newest_ms = lists.map(|heard| heard.time_ms.min(heard.read_ms)).max();
            let last = newest_ms.unwrap_or(self.opened_ms);
            let quiet_ms = i64::try_from(self.settings.quiet.as_millis()).unwrap_or(i64::MAX);
            let is_quiet = now.saturating_sub(last) > quiet_ms;
            metrics::gauge!("signed_files_site_quiet", "site" => site.to_owned())
                .set(f64::from(u8::from(is_quiet)));
            if !is_quiet {
                self.quiet.remove(site);
            } else if self.quiet.insert(site.to_owned()) {
                tracing::warn!(
                    %site,
                    newest_list_ms = newest_ms,
                    "signed files: no list of late, so files of the site can be missing without \
                     a sign of it"
                );
            }
        }
    }

    pub(super) fn sites(&self) -> Vec<SignedFileSite> {
        let starts = self.starts.iter();
        let sites = starts.map(|((site, generation), start)| {
            let heard = start.ledger.list();
            SignedFileSite {
                site: site.clone(),
                generation: *generation,
                highest: start.ledger.highest(),
                listed_ms: heard.map(|heard| heard.time_ms),
                list_read_ms: heard.map(|heard| heard.read_ms),
                is_unaccepted: !start.ledger.is_accepted(),
            }
        });
        sites.collect()
    }

    /// The first and last number of each run of files read. A number with another
    /// file that isn't read yet is left out, since that file has the same name.
    pub(super) fn finished(&self, origin: &Origin) -> Vec<(u64, u64)> {
        let start = self.starts.get(origin);
        start.map_or_else(Vec::new, |start| start.ledger.removable())
    }

    pub(super) fn close_gap(
        &mut self,
        origin: &Origin,
        range: (u64, u64),
        why: String,
    ) -> io::Result<()> {
        let start = self.starts.get_mut(origin).ok_or_else(unknown_start)?;
        start.ledger.close(range, why, epoch_millis())
    }

    pub(super) fn accept(&mut self, origin: &Origin) -> io::Result<()> {
        let start = self.starts.get_mut(origin).ok_or_else(unknown_start)?;
        start.ledger.accept()
    }
}

fn unknown_start() -> io::Error {
    io::Error::new(
        ErrorKind::InvalidInput,
        "no file of that start of the site has come",
    )
}

impl Start {
    fn new(ledger: Ledger) -> Self {
        Self {
            ledger,
            in_hand: BTreeSet::new(),
            trouble: BTreeMap::new(),
            compared: BTreeMap::new(),
            leaving: Leaving::default(),
            logged: 0,
            failed: None,
            seen: None,
        }
    }

    /// Whether the manifest or list `name` is to be read now.
    fn wants(&self, folder: &Path, name: &Name, now: Instant) -> bool {
        let is_manifest = name.part == Part::Manifest;
        let is_done = if is_manifest {
            self.in_hand.contains(&name.number)
                || (self.leaving.waits(name.number, now, || stamp(folder, name))).unwrap_or_else(
                    || {
                        let compared = self.compared.get(&name.number);
                        compared.is_some_and(|compared| *compared == stamp(folder, name))
                    },
                )
        } else {
            let heard = self.ledger.list();
            heard.is_some_and(|heard| heard.count >= name.number)
        };
        let trouble = self.trouble.get(&(is_manifest, name.number));
        !is_done
            && trouble
                .is_none_or(|trouble| now >= trouble.due || trouble.stamp != stamp(folder, name))
    }

    /// Whether `name` is the manifest of a finished file.
    fn is_finished(&self, name: &Name) -> bool {
        name.part == Part::Manifest && self.ledger.finished().contains(name.number)
    }

    /// Whether `manifest` names the file read before it, or that one isn't read.
    fn follows(&self, manifest: &Manifest) -> io::Result<bool> {
        let before = manifest.number - 1;
        let Some(previous) = manifest.previous else {
            return Ok(true);
        };
        Ok(!self.ledger.finished().contains(before)
            || self.ledger.standing(before, previous)? == Standing::Finished)
    }

    /// Remember a file that failed. Whether that is news.
    fn fail(&mut self, file: (bool, u64), state: SignedFileState, stamp: Stamp) -> bool {
        let before = self.trouble.get(&file).copied();
        let same = before.filter(|before| before.stamp == stamp && before.state == state);
        let tries = same.map_or(1, |same| same.tries.saturating_add(1));
        let wait = if state == SignedFileState::NoRoom {
            ROOM_AGAIN
        } else {
            AGAIN
        };
        let trouble = Trouble {
            state,
            tries,
            due: Instant::now() + wait.delay(tries),
            stamp,
        };
        self.failed = self.failed.max(Some(file));
        self.seen = self.seen.max(Some(file));
        self.trouble.insert(file, trouble);
        if self.trouble.len() > MOST_TROUBLED {
            // One whose records failed, or that has no room, goes last: with no wait
            // remembered it would be read again at once.
            let keeps = [SignedFileState::Failed, SignedFileState::NoRoom];
            let mut others = self.trouble.iter();
            let other = others.rfind(|(_, trouble)| !keeps.contains(&trouble.state));
            match other.map(|(&file, _)| file) {
                Some(file) => self.trouble.remove(&file),
                None => self.trouble.pop_last().map(|(_, trouble)| trouble),
            };
        }
        before.is_none_or(|before| before.state != state)
    }

    /// The missing numbers `first` to `last` by what is known of them.
    fn split(&self, first: u64, last: u64) -> Vec<(u64, u64, SignedFileState)> {
        let troubled = self.trouble.range((true, first)..=(true, last));
        let mut known: BTreeMap<u64, SignedFileState> = troubled
            .map(|(&(_, number), trouble)| (number, trouble.state))
            .collect();
        let in_hand = self.in_hand.range(first..=last);
        known.extend(in_hand.map(|&number| (number, SignedFileState::InHand)));
        let mut runs: Vec<(u64, u64, SignedFileState)> = Vec::new();
        let mut add = |first: u64, last: u64, state| match runs.last_mut() {
            Some((_, to, of)) if *of == state && *to + 1 == first => *to = last,
            _ if first > last => {}
            _ => runs.push((first, last, state)),
        };
        let mut next = first;
        for (number, state) in known {
            if number > next {
                add(next, number - 1, SignedFileState::Absent);
            }
            add(number, number, state);
            next = number + 1;
        }
        add(next, last, SignedFileState::Absent);
        runs
    }
}

/// The records of a checked file, in order.
pub(super) struct Lines {
    from: BufReader<Decoder<File>>,
    /// Unpacked bytes the manifest says are to come.
    left: u64,
    line: Vec<u8>,
    max_record_bytes: usize,
    site: bytes::Bytes,
}

/// The header with the site a record came from.
pub const SITE_HEADER: &str = "site";

impl Lines {
    fn new(file: File, manifest: &Manifest, site: &str, max: usize) -> io::Result<Self> {
        let from = Compression::new(Codec::Zstd).decoder(file)?;
        Ok(Self {
            from: BufReader::with_capacity(64 * 1024, from),
            left: manifest.unpacked_bytes,
            line: Vec::new(),
            max_record_bytes: max,
            site: bytes::Bytes::copy_from_slice(site.as_bytes()),
        })
    }

    /// The next record and the bytes its line took.
    pub(super) fn next(&mut self) -> io::Result<Option<(Record, usize)>> {
        let bad = |why: String| io::Error::new(ErrorKind::InvalidData, why);
        self.line.clear();
        let most = self.max_record_bytes as u64 + 1;
        let read = self
            .from
            .by_ref()
            .take(most)
            .read_until(b'\n', &mut self.line)?;
        if read == 0 {
            return Ok(None);
        }
        if self.line.pop() != Some(b'\n') {
            return Err(bad(if read as u64 == most {
                format!(
                    "a record is over max_record_bytes {}",
                    self.max_record_bytes
                )
            } else {
                "its last line is cut short".into()
            }));
        }
        let left = self.left.checked_sub(read as u64);
        self.left = left.ok_or_else(|| bad("it unpacks to more than the site signed".into()))?;
        let mut record = read_line(&self.line).map_err(|flaw| bad(format!("a line: {flaw}")))?;
        // The signature says who sent it, not a header.
        record.headers.retain(|(name, _)| &**name != SITE_HEADER);
        record.headers.push((SITE_HEADER.into(), self.site.clone()));
        Ok(Some((record, read)))
    }
}

const fn part(is_manifest: bool) -> Part {
    if is_manifest {
        Part::Manifest
    } else {
        Part::List
    }
}

/// Add `one` to `all`, of which the `most` lowest stay.
fn keep_lowest<T: Ord>(all: &mut BTreeSet<T>, one: T, most: usize) {
    all.insert(one);
    if all.len() > most {
        all.pop_last();
    }
}

fn unread(error: io::Error) -> Fault {
    Fault::File(SignedFileState::Damaged, error.to_string())
}

fn flawed(flaw: Flaw) -> Fault {
    Fault::File(SignedFileState::Damaged, flaw.to_string())
}

/// Open the regular file `name`. A link, a pipe or a device is anyone's to leave
/// there, and none is waited for or followed.
fn open_file(folder: &Path, name: &Name) -> io::Result<File> {
    let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC;
    let file = File::from(openat(
        CWD,
        folder.join(name.to_string()),
        flags,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(io::Error::new(ErrorKind::InvalidData, "not a regular file"));
    }
    Ok(file)
}

/// How many bytes `from` has and their hash, each part given to `each` as it's read.
fn hash<E>(
    mut from: impl Read,
    unread: impl Fn(io::Error) -> E,
    mut each: impl FnMut(&[u8]) -> Result<(), E>,
) -> Result<(u64, Hash), E> {
    let mut sha = Sha384::new();
    let mut bytes = 0;
    let mut buffer = vec![0; 256 * 1024];
    loop {
        let read = match from.read(&mut buffer) {
            Ok(0) => break,
            Ok(read) => read,
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(unread(e)),
        };
        sha.update(&buffer[..read]);
        each(&buffer[..read])?;
        bytes += read as u64;
    }
    Ok((bytes, Hash(sha.finalize().into())))
}

/// Whether the file `data` is what `manifest` signed.
pub(super) fn is_signed(folder: &Path, data: &Name, manifest: &Manifest) -> io::Result<bool> {
    let from = open_file(folder, data)?.take(manifest.bytes + 1);
    Ok(hash(from, |e| e, |_| Ok(()))? == (manifest.bytes, manifest.sha384))
}

/// The size, time and inode of `name`, and of a manifest's data.
pub(super) fn stamp(folder: &Path, name: &Name) -> Stamp {
    let data = (name.part == Part::Manifest).then_some(Part::Data);
    [Some(name.part), data].map(|part| {
        let part = part?;
        let name = Name {
            part,
            ..name.clone()
        };
        let there = fs::symlink_metadata(folder.join(name.to_string())).ok()?;
        Some((there.len(), there.mtime(), there.mtime_nsec(), there.ino()))
    })
}

fn is_gone(folder: &Path, name: &Name) -> bool {
    let there = fs::symlink_metadata(folder.join(name.to_string()));
    there.is_err_and(|e| e.kind() == ErrorKind::NotFound)
}

/// Count a second content of a number the first time it's seen.
fn count_conflict(site: &str, is_new: bool) {
    if is_new {
        metrics::counter!("signed_files_conflicts_total", "site" => site.to_owned()).increment(1);
    }
}

fn count_rejected(state: SignedFileState) {
    metrics::counter!("signed_files_rejected_total", "reason" => state.as_str()).increment(1);
}
