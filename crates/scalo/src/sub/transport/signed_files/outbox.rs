// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/outbox.rs
// Purpose:   Records to numbered, signed files on disk, and how long they stay
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A site's files, on disk under one directory:
//!
//! - `state.json`: the last number given out, and the hash of its file
//! - `staged/`: files being made, which nothing outside reads
//! - `outbox/`: finished files, for a copy job to read
//! - `reserve`: disk space held for the next file
//! - `picked_up.json`: the last number copied to `pickup_path`
//!
//! A number has one content, ever. A file is whole and synced in `staged/`
//! first, then `state.json` takes its number and hash, then it moves to
//! `outbox/`. A restart finishes a move that was cut short.

use std::collections::BTreeMap;
use std::fs::{self, File, Metadata, OpenOptions};
use std::io::{self, ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, UNIX_EPOCH};

use rustix::fs::{FallocateFlags, StatVfs, fallocate, fstatvfs, statvfs};
use rustix::io::Errno;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha384};
use uuid::Uuid;

use super::format::{Hash, List, Manifest, Name, Part, write_line};
use super::keys::SigningKey;
use super::ledger::{HIGHEST, Runs};
use super::pickup::Pickup;
use crate::clock::epoch_millis;
use crate::compression::{Codec, Compression};
use crate::io::{lock_dir, sync_dir, sync_file, sync_to_root, write_durable};
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::work_batch::Record;

const STATE: &str = "state.json";
const STAGED: &str = "staged";
const OUTBOX: &str = "outbox";
const RESERVE: &str = "reserve";

/// How far this host's clock and the time that passed can differ before the clock
/// was set.
const CLOCK_STEP_MS: i64 = 60_000;

/// Lists that stay in `outbox/`.
const KEPT_LISTS: u64 = 48;

/// Why a block didn't become files.
#[derive(Debug, thiserror::Error)]
pub(super) enum Stop {
    #[error("the disk has no room for the next file")]
    NoRoom(ErrorKind),
    #[error("`max_kept_bytes` is full of files not yet copied to `pickup_path`")]
    NotPickedUp,
    #[error(transparent)]
    Disk(io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
}

impl From<io::Error> for Stop {
    fn from(error: io::Error) -> Self {
        if is_full(&error) {
            Self::NoRoom(error.kind())
        } else {
            Self::Disk(error)
        }
    }
}

fn is_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        ErrorKind::StorageFull | ErrorKind::QuotaExceeded
    )
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct State {
    site: String,
    pub(super) generation: Uuid,
    pub(super) last: u64,
    last_sha384: Option<Hash>,
    lists: u64,
}

/// A file in `outbox/`.
#[derive(Debug, Clone, Copy)]
struct Kept {
    /// The bytes of its data and of its manifest.
    data: u64,
    manifest: u64,
    time_ms: i64,
}

impl Kept {
    fn bytes(&self) -> u64 {
        self.data + self.manifest
    }
}

pub(super) struct Settings {
    pub(super) root: PathBuf,
    pub(super) site: String,
    pub(super) max_unpacked_bytes: u64,
    pub(super) keep: Duration,
    pub(super) max_kept_bytes: Option<u64>,
    pub(super) drop_sent_when_full: bool,
}

pub(super) struct Outbox {
    settings: Settings,
    key: SigningKey,
    state: State,
    /// A file that has its number and may not be in `outbox/` yet.
    unfinished: Option<(State, Kept)>,
    kept: BTreeMap<u64, Kept>,
    /// The bytes of `kept`.
    held: u64,
    /// Records of a block that failed that have files: how many, their hash and
    /// the first file. Its sender was told it failed, so the next block that
    /// starts with the same ones takes the files as its own, once.
    filed: Option<(usize, Hash, u64)>,
    /// This host's clock at the last look, and when that was.
    clock: (i64, Instant),
    /// The last number copied for pickup, `u64::MAX` where nothing copies.
    picked_up: Arc<AtomicU64>,
    /// The directory's own lock, which a deleted lock file can't let go of. The
    /// pickup copies share it.
    lock: Arc<File>,
}

/// The hash of `records` as lines of a file.
fn hash_of(records: &[Record]) -> io::Result<Hash> {
    let mut sha = Sha384::new();
    let mut line = Vec::new();
    for record in records {
        line.clear();
        write_line(record, &mut line)?;
        sha.update(&line);
    }
    Ok(Hash(sha.finalize().into()))
}

impl Outbox {
    pub(super) fn open(
        settings: Settings,
        key: SigningKey,
        picked_up: Arc<AtomicU64>,
    ) -> TransportResult<Self> {
        let root = settings.root.clone();
        let fail = |what: String| {
            TransportError::Config(format!("signed files: {}: {what}", root.display()))
        };
        let disk = |e: io::Error| fail(e.to_string());
        for dir in [STAGED, OUTBOX] {
            fs::create_dir_all(root.join(dir)).map_err(disk)?;
        }
        sync_to_root(&root, sync_dir).map_err(disk)?;
        let lock = lock_dir(&root).map_err(disk)?;
        let lock = lock.ok_or_else(|| fail("another sender has this directory".into()))?;
        let there = names(&root.join(OUTBOX)).map_err(disk)?;
        let state = match fs::read(root.join(STATE)) {
            Ok(text) => serde_json::from_slice(&text)
                .map_err(|e| fail(format!("{STATE} can't be read: {e}")))?,
            Err(e) if e.kind() == ErrorKind::NotFound && there.is_empty() => {
                let state = State {
                    site: settings.site.clone(),
                    generation: Uuid::now_v7(),
                    last: 0,
                    last_sha384: None,
                    lists: 0,
                };
                save(&root, &state).map_err(disk)?;
                state
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                let what = format!("{OUTBOX}/ has files and there is no {STATE}. Put it back, or");
                return Err(fail(format!("{what} move the files away to start again")));
            }
            Err(e) => return Err(disk(e)),
        };
        if state.site != settings.site {
            let what = format!("its files are of site `{}`", state.site);
            return Err(fail(format!("{what}, not `{}`", settings.site)));
        }
        let is_later = |name: &Name| match name.part {
            Part::List => name.number > state.lists,
            Part::Data | Part::Manifest => name.number > state.last,
        };
        let is_ours = |name: &Name| name.site == state.site && name.generation == state.generation;
        if let Some(name) = there.iter().find(|name| !is_ours(name) || is_later(name)) {
            let what = format!("{OUTBOX}/{name} is later than {STATE} or of another start");
            return Err(fail(format!(
                "{what}. Numbers would be used twice: move {STATE} and the files away to start again"
            )));
        }
        let mut this = Self {
            settings,
            key,
            state,
            unfinished: None,
            kept: BTreeMap::new(),
            held: 0,
            filed: None,
            clock: (epoch_millis(), Instant::now()),
            picked_up,
            lock: Arc::new(lock),
        };
        this.recover(&there).map_err(disk)?;
        this.hold_space();
        Ok(this)
    }

    /// Finish the last file's move, remove what was never given a number, and
    /// count what is kept.
    fn recover(&mut self, there: &[Name]) -> io::Result<()> {
        let last = self.state.last;
        for name in names(&self.dir(STAGED))? {
            let from = self.dir(STAGED).join(name.to_string());
            if name.part == Part::List || name.number != last {
                remove(&from)?;
            }
        }
        self.publish(last)?;
        self.prune_lists()?;
        let has = |number, part| -> io::Result<Option<Metadata>> {
            let path = self.dir(OUTBOX).join(self.name(number, part).to_string());
            match path.metadata() {
                Ok(there) => Ok(Some(there)),
                Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                Err(e) => Err(e),
            }
        };
        let mut numbers: Vec<u64> = there
            .iter()
            .filter(|name| name.part != Part::List)
            .map(|name| name.number)
            .collect();
        numbers.extend((last > 0).then_some(last));
        numbers.sort_unstable();
        numbers.dedup();
        let (mut kept, mut held) = (BTreeMap::new(), 0);
        for number in numbers {
            match (has(number, Part::Data)?, has(number, Part::Manifest)?) {
                (Some(data), Some(manifest)) => {
                    let time = data.modified()?.duration_since(UNIX_EPOCH);
                    let time_ms = time.map_or(0, |t| i64::try_from(t.as_millis()).unwrap_or(0));
                    let file = Kept {
                        data: data.len(),
                        manifest: manifest.len(),
                        time_ms,
                    };
                    held += file.bytes();
                    kept.insert(number, file);
                }
                // Its manifest went first.
                (Some(_), None) => {
                    let name = self.name(number, Part::Data).to_string();
                    remove(&self.dir(OUTBOX).join(name))?;
                }
                (None, Some(_)) => tracing::warn!(
                    site = %self.state.site,
                    number,
                    "signed files: a file's data is gone, so the reader will report the number missing"
                ),
                (None, None) => {}
            }
        }
        (self.kept, self.held) = (kept, held);
        Ok(())
    }

    fn dir(&self, dir: &str) -> PathBuf {
        self.settings.root.join(dir)
    }

    fn name(&self, number: u64, part: Part) -> Name {
        Name {
            site: self.state.site.clone(),
            generation: self.state.generation,
            number,
            part,
        }
    }

    /// Write `records` as files. A block that failed part way and comes again goes
    /// on after the records that have a file.
    pub(super) fn put(&mut self, records: &[Record]) -> Result<(), Stop> {
        // Before the first file and not between them, so none of the block goes.
        self.make_room()?;
        let (mut filed, mut first) = (0, self.state.last + 1);
        if let Some((count, hash, number)) = self.filed.take()
            && self.is_here_or_copied(number)
            && let Some(records) = records.get(..count)
            && hash_of(records)? == hash
        {
            (filed, first) = (count, number);
        }
        while filed < records.len() {
            let written = self.write_file(&records[filed..]);
            filed += *written.as_ref().unwrap_or(&0);
            if let Err(stop) = written.and_then(|_| Ok(self.with_room(0, Self::finish)?)) {
                if filed > 0 {
                    self.filed = Some((filed, hash_of(&records[..filed])?, first));
                }
                return Err(stop);
            }
        }
        self.hold_space();
        Ok(())
    }

    /// Whether a disk or a limit that stopped a block would take one now.
    pub(super) fn takes_a_block(&mut self) -> Result<(), Stop> {
        self.make_room()?;
        Ok(self.reserve_or_drop()?)
    }

    /// Finish the last file and remove old ones. They go before it too, or a disk
    /// they fill has no room to give it its number.
    fn make_room(&mut self) -> Result<(), Stop> {
        self.prune()?;
        self.with_room(0, Self::finish)?;
        self.prune()?;
        if self.is_over() {
            return Err(Stop::NotPickedUp);
        }
        Ok(())
    }

    /// Move the files' times with a clock that was set, here and on disk, where a
    /// restart reads them. No file is taken for older than it is, or a host that
    /// starts days behind and is put right would remove files minutes old.
    fn follow_clock(&mut self) -> io::Result<()> {
        let (now_ms, now) = (epoch_millis(), Instant::now());
        let (then_ms, then) = self.clock;
        self.clock = (now_ms, now);
        let passed = i64::try_from(now.duration_since(then).as_millis()).unwrap_or(i64::MAX);
        let step = now_ms.saturating_sub(then_ms).saturating_sub(passed);
        if step.saturating_abs() <= CLOCK_STEP_MS {
            return Ok(());
        }
        self.move_times(|time_ms| time_ms.saturating_add(step.max(0)).min(now_ms))
    }

    /// Give each file the time `to` makes of its own.
    fn move_times(&mut self, to: impl Fn(i64) -> i64) -> io::Result<()> {
        let unfinished = self.unfinished.iter_mut();
        let unfinished = unfinished.map(|(state, kept)| (state.last, kept));
        let kept = self.kept.iter_mut().map(|(&number, kept)| (number, kept));
        let mut moved = Vec::new();
        for (number, kept) in kept.chain(unfinished) {
            let time_ms = to(kept.time_ms);
            if time_ms != kept.time_ms {
                kept.time_ms = time_ms;
                moved.push((number, time_ms));
            }
        }
        for (number, time_ms) in moved {
            let data = self.name(number, Part::Data).to_string();
            let since = Duration::from_millis(u64::try_from(time_ms).unwrap_or(0));
            for path in [STAGED, OUTBOX].map(|dir| self.dir(dir).join(&data)) {
                match OpenOptions::new().write(true).open(path) {
                    Ok(file) => file.set_modified(UNIX_EPOCH + since)?,
                    Err(e) if e.kind() == ErrorKind::NotFound => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Ok(())
    }

    /// Set the clock by `hours`, with the files stamped by the wrong clock or by
    /// a right one.
    #[cfg(test)]
    pub(super) fn set_clock(&mut self, hours: i64, is_stamped_wrong: bool) {
        let by = hours * 3_600_000;
        self.clock.0 -= by;
        if is_stamped_wrong {
            self.move_times(|time_ms| time_ms - by).unwrap();
        }
    }

    /// Whether what is kept is over `max_kept_bytes`. After a prune it is where
    /// the oldest file isn't copied for pickup yet.
    fn is_over(&self) -> bool {
        let max = self.settings.max_kept_bytes;
        max.is_some_and(|max| self.held > max)
    }

    /// Make the next file from as many records as fit it, up to where it has
    /// its number. Returns how many it took.
    fn write_file(&mut self, records: &[Record]) -> Result<usize, Stop> {
        let number = self.state.last + 1;
        if number > HIGHEST {
            let what =
                format!("signed files: numbers go up to {HIGHEST}, so start a new directory");
            return Err(TransportError::Config(what).into());
        }
        self.reserve_or_drop()?;
        let paths = [Part::Data, Part::Manifest].map(|part| {
            let name = self.name(number, part).to_string();
            self.dir(STAGED).join(name)
        });
        let staged = self.stage(number, &paths, records).inspect_err(|_| {
            // They hold the disk space until they are gone.
            for path in &paths {
                let _ = remove(path);
            }
        });
        let (unfinished, taken) = staged?;
        // From here the number may be on disk as this file's, so it stays its.
        self.unfinished = Some(unfinished);
        Ok(taken)
    }

    /// Write and sync the data and the manifest of file `number` at `paths`.
    fn stage(
        &self,
        number: u64,
        [data, manifest]: &[PathBuf; 2],
        records: &[Record],
    ) -> Result<((State, Kept), usize), Stop> {
        fs::rename(self.settings.root.join(RESERVE), data)?;
        step()?;
        let (body, taken) = self.write_data(data, records)?;
        step()?;
        let time_ms = epoch_millis();
        let sealed = Manifest {
            site: self.state.site.clone(),
            generation: self.state.generation,
            number,
            previous: self.state.last_sha384,
            bytes: body.bytes,
            unpacked_bytes: body.unpacked,
            records: taken as u64,
            sha384: body.sha384,
            time_ms,
        }
        .seal(&self.key)?;
        write_synced(manifest, &sealed)?;
        sync_dir(&self.dir(STAGED))?;
        step()?;
        let state = State {
            last: number,
            last_sha384: Some(body.sha384),
            ..self.state.clone()
        };
        let kept = Kept {
            data: body.bytes,
            manifest: sealed.len() as u64,
            time_ms,
        };
        Ok(((state, kept), taken))
    }

    /// Fill the file at `path`, the reserve until now, and sync it.
    fn write_data(&self, path: &Path, records: &[Record]) -> Result<(Body, usize), Stop> {
        let file = OpenOptions::new().write(true).open(path)?;
        let mut unpacked = 0;
        let mut taken = 0;
        let mut line = Vec::new();
        let hashed = Hashed {
            file,
            sha: Sha384::new(),
            bytes: 0,
        };
        let mut encoder = Compression::new(Codec::Zstd).encoder(hashed)?;
        for record in records {
            line.clear();
            write_line(record, &mut line)?;
            let len = line.len() as u64;
            if unpacked + len > self.settings.max_unpacked_bytes {
                if taken > 0 {
                    break;
                }
                // The sender looks for these first.
                return Err(too_large(line.len()).into());
            }
            encoder.write_all(&line)?;
            unpacked += len;
            taken += 1;
        }
        let Hashed { file, sha, bytes } = encoder.finish()?;
        // The rest of the reserve.
        file.set_len(bytes)?;
        sync_file(&file, path)?;
        let body = Body {
            bytes,
            unpacked,
            sha384: Hash(sha.finalize().into()),
        };
        Ok((body, taken))
    }

    /// Give the file that has a number to whoever reads `outbox/`.
    fn finish(&mut self) -> io::Result<()> {
        let Some((state, kept)) = self.unfinished.clone() else {
            return Ok(());
        };
        save(&self.settings.root, &state)?;
        step()?;
        self.publish(state.last)?;
        self.held += kept.bytes();
        self.kept.insert(state.last, kept);
        self.state = state;
        self.unfinished = None;
        Ok(())
    }

    /// Move what `staged/` has of a number to `outbox/`, the data first.
    fn publish(&self, number: u64) -> io::Result<()> {
        let (staged, outbox) = (self.dir(STAGED), self.dir(OUTBOX));
        for part in [Part::Data, Part::Manifest] {
            let name = self.name(number, part).to_string();
            match fs::rename(staged.join(&name), outbox.join(&name)) {
                Ok(()) => step()?,
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
        }
        sync_dir(&outbox)?;
        sync_dir(&staged)
    }

    /// Reserve for the next file. That file asks again, and answers for a disk
    /// with no room.
    fn hold_space(&self) {
        let _ = self.reserve();
    }

    /// Hold disk space for the largest file, so what else writes to the disk
    /// can't take it. A filesystem that can't hold space gets an empty file.
    fn reserve(&self) -> io::Result<()> {
        let bytes = self.largest_file();
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let file = options.open(self.settings.root.join(RESERVE))?;
        if file.metadata()?.len() >= bytes {
            return Ok(());
        }
        // What a smaller one held counts as free.
        file.set_len(0)?;
        hold_space(&file, bytes)
    }

    /// With what zstd adds to bytes it can't shrink, and its frame.
    const fn largest_file(&self) -> u64 {
        let unpacked = self.settings.max_unpacked_bytes;
        unpacked + unpacked / 128 + 64 * 1024
    }

    fn reserve_or_drop(&mut self) -> io::Result<()> {
        self.with_room(self.largest_file(), |this| this.reserve())
    }

    /// Do `work`, which writes up to `bytes`. With `drop_sent_when_full`, a full
    /// disk loses its oldest files copied for pickup until the work is done.
    pub(super) fn with_room(
        &mut self,
        bytes: u64,
        work: impl Fn(&mut Self) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut freed = 0;
        loop {
            match work(self) {
                Err(e) if is_full(&e) && self.drop_for(bytes, e.kind(), &mut freed)? => {}
                done => return done,
            }
        }
    }

    /// With `drop_sent_when_full`, remove files copied for pickup to make room for
    /// `bytes`. `why` is what stopped the write, and `freed` what the tries before
    /// it freed. False when none went.
    fn drop_for(&mut self, bytes: u64, why: ErrorKind, freed: &mut u64) -> io::Result<bool> {
        if !self.settings.drop_sent_when_full {
            return Ok(false);
        }
        let files = self.to_drop(bytes, why, *freed);
        let mut gone = Vec::new();
        let mut dropped = Ok(());
        for (number, bytes) in files {
            dropped = self.drop_file(number);
            if dropped.is_err() {
                break;
            }
            *freed = freed.saturating_add(bytes);
            gone.push(number);
        }
        self.note_early(&gone, "the disk is full");
        dropped.map(|()| !gone.is_empty())
    }

    /// The oldest files copied for pickup and the room each takes, as many as it
    /// takes for `bytes` to fit in whole blocks of the disk. None where all of them,
    /// with what is `freed`, are too few.
    fn to_drop(&self, bytes: u64, why: ErrorKind, freed: u64) -> Vec<(u64, u64)> {
        let disk = statvfs(&self.settings.root).ok();
        let block = disk.as_ref().map_or(1, |disk| disk.f_frsize.max(1));
        let in_blocks = |len: u64| len.checked_next_multiple_of(block).unwrap_or(u64::MAX);
        let needed = in_blocks(bytes.max(1));
        // What a disk has free says nothing of a quota.
        let free = disk
            .filter(|_| why != ErrorKind::QuotaExceeded)
            .and_then(|disk| free_bytes(&disk));
        let mut room = free.unwrap_or(freed);
        let mut files = Vec::new();
        let picked_up = self.picked_up.load(Ordering::Acquire);
        for (&number, kept) in self.kept.range(..=picked_up) {
            let bytes = in_blocks(kept.data) + in_blocks(kept.manifest);
            files.push((number, bytes));
            room = room.saturating_add(bytes);
            if room >= needed {
                // One at a time where nothing says how much is free.
                files.truncate(free.map_or(1, |_| files.len()));
                return files;
            }
        }
        Vec::new()
    }

    /// Whether file `number` is kept, or went once it was copied for pickup.
    fn is_here_or_copied(&self, number: u64) -> bool {
        let picked_up = self.picked_up.load(Ordering::Acquire);
        self.kept.contains_key(&number) || (picked_up != u64::MAX && number <= picked_up)
    }

    fn oldest_picked_up(&self) -> Option<u64> {
        let (&number, _) = self.kept.first_key_value()?;
        (number <= self.picked_up.load(Ordering::Acquire)).then_some(number)
    }

    fn drop_file(&mut self, number: u64) -> io::Result<()> {
        // The manifest first: data alone is a file nobody uses.
        for part in [Part::Manifest, Part::Data] {
            let name = self.name(number, part).to_string();
            remove(&self.dir(OUTBOX).join(name))?;
        }
        if let Some(kept) = self.kept.remove(&number) {
            self.held -= kept.bytes();
        }
        Ok(())
    }

    /// The files `numbers`, oldest first, went before `keep_hours`.
    fn note_early(&self, numbers: &[u64], why: &str) {
        let (Some(first), Some(last)) = (numbers.first(), numbers.last()) else {
            return;
        };
        let files = numbers.len();
        metrics::counter!("signed_files_dropped_early_total").increment(files as u64);
        tracing::warn!(
            site = %self.state.site,
            files,
            first,
            last,
            why,
            "signed files: files went before keep_hours"
        );
    }

    /// Remove files past their time, then the oldest over `max_kept_bytes`. One
    /// not copied for pickup stays.
    pub(super) fn prune(&mut self) -> io::Result<()> {
        self.follow_clock()?;
        let keep_ms = i64::try_from(self.settings.keep.as_millis()).unwrap_or(i64::MAX);
        let before = epoch_millis().saturating_sub(keep_ms);
        while let Some(number) = self.oldest_picked_up() {
            let is_old = self.kept.get(&number).is_some_and(|k| k.time_ms < before);
            if !(is_old || self.is_over()) {
                break;
            }
            self.drop_file(number)?;
            if !is_old {
                self.note_early(&[number], "over max_kept_bytes");
            }
        }
        Ok(())
    }

    /// Sign and write the next list. It takes room as a file does.
    pub(super) fn list(&mut self) -> Result<(), Stop> {
        let (mut bytes, mut freed) = (0, 0);
        loop {
            match self.write_list(&mut bytes) {
                Err(Stop::NoRoom(why)) if self.drop_for(bytes, why, &mut freed)? => {}
                written => return written,
            }
        }
    }

    /// Sets `bytes` to the list's size once that is known.
    fn write_list(&mut self, bytes: &mut u64) -> Result<(), Stop> {
        self.finish()?;
        let state = State {
            lists: self.state.lists + 1,
            ..self.state.clone()
        };
        save(&self.settings.root, &state)?;
        self.state = state;
        step()?;
        let count = self.state.lists;
        let mut kept = Runs::default();
        for &number in self.kept.keys() {
            kept.insert(number, number);
        }
        let list = List {
            site: self.state.site.clone(),
            generation: self.state.generation,
            count,
            time_ms: epoch_millis(),
            last: self.state.last,
            kept: kept.iter().collect(),
            not_picked_up: self.not_picked_up(),
        };
        let (staged, outbox) = (self.dir(STAGED), self.dir(OUTBOX));
        let name = self.name(count, Part::List).to_string();
        let staged = staged.join(&name);
        let sealed = list.seal(&self.key)?;
        *bytes = sealed.len() as u64;
        let publish = || {
            write_synced(&staged, &sealed)?;
            step()?;
            fs::rename(&staged, outbox.join(&name))
        };
        publish().inspect_err(|_| {
            // Its count is used, so no later list takes its place.
            let _ = remove(&staged);
        })?;
        sync_dir(&outbox)?;
        self.prune_lists()?;
        Ok(())
    }

    /// Remove every list before the newest [`KEPT_LISTS`], one a stop left
    /// included.
    fn prune_lists(&self) -> io::Result<()> {
        let outbox = self.dir(OUTBOX);
        for name in names(&outbox)? {
            if name.part == Part::List && name.number.saturating_add(KEPT_LISTS) <= self.state.lists
            {
                remove(&outbox.join(name.to_string()))?;
            }
        }
        Ok(())
    }

    pub(super) fn generation(&self) -> Uuid {
        self.state.generation
    }

    /// The last number given to a file, 0 before the first.
    pub(super) fn last(&self) -> u64 {
        self.state.last
    }

    /// The job that copies this outbox to the folder `to`.
    pub(super) fn pickup(&self, to: PathBuf) -> io::Result<Pickup> {
        let root = &self.settings.root;
        let last = Arc::clone(&self.picked_up);
        let lock = Arc::clone(&self.lock);
        Pickup::open(
            root,
            [self.dir(OUTBOX), self.dir(STAGED), root.clone()],
            to,
            &self.state,
            last,
            lock,
        )
    }

    /// Files here that a pickup copy has not been made of.
    pub(super) fn not_picked_up(&self) -> u64 {
        let picked_up = self.picked_up.load(Ordering::Acquire);
        let after = picked_up.checked_add(1);
        after.map_or(0, |after| self.kept.range(after..).count() as u64)
    }
}

fn too_large(bytes: usize) -> TransportError {
    TransportError::MessageTooLarge {
        bytes,
        detail: "over max_unpacked_bytes".into(),
    }
}

/// What a data file turned out to hold.
struct Body {
    bytes: u64,
    unpacked: u64,
    sha384: Hash,
}

/// Hashes and counts what is written to a file.
struct Hashed {
    file: File,
    sha: Sha384,
    bytes: u64,
}

impl Write for Hashed {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let written = self.file.write(bytes)?;
        self.sha.update(&bytes[..written]);
        self.bytes += written as u64;
        Ok(written)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// The names in `dir` this would write. The rest is not ours.
pub(super) fn names(dir: &Path) -> io::Result<Vec<Name>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        names.extend(entry?.file_name().to_str().and_then(Name::parse));
    }
    Ok(names)
}

fn save(root: &Path, state: &State) -> io::Result<()> {
    write_durable(&root.join(STATE), &serde_json::to_vec(state)?)
}

fn write_synced(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = File::create(path)?;
    file.write_all(bytes)?;
    sync_file(&file, path)
}

pub(super) fn remove(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// A place where a test can stop the work, as a kill would.
#[cfg(not(test))]
#[inline]
#[allow(
    clippy::unnecessary_wraps,
    reason = "the signature the test build needs"
)]
pub(super) fn step() -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
pub(super) use steps::step;

/// What a user can still write. Some mounts name no size at all.
fn free_bytes(disk: &StatVfs) -> Option<u64> {
    (disk.f_blocks > 0).then(|| disk.f_bavail.saturating_mul(disk.f_frsize))
}

/// Have `bytes` of space for the empty `file` before they come, on a disk that
/// can. After an error it holds none.
pub(super) fn hold_space(file: &File, bytes: u64) -> io::Result<()> {
    if bytes == 0 {
        return Ok(());
    }
    // Asked before the probe takes a block, and before the hold, since one that
    // fails can fill the disk until it's undone.
    let disk = fstatvfs(file).ok();
    let free = disk.and_then(|disk| free_bytes(&disk));
    let is_short = free.is_some_and(|free| free < bytes);
    let hold = |bytes| fallocate(file, FallocateFlags::empty(), 0, bytes);
    // The first two are one number on Linux and not on macOS.
    let cannot_hold = [Errno::NOTSUP, Errno::OPNOTSUPP, Errno::NOSYS];
    let probe = hold(1);
    if probe.is_err_and(|e| cannot_hold.contains(&e)) {
        return Ok(());
    }
    probe?;
    let result = if is_short {
        Err(Errno::NOSPC)
    } else {
        hold(bytes)
    };
    if result.is_err() {
        // A part of it can be held.
        file.set_len(0)?;
    }
    Ok(result?)
}

#[cfg(test)]
pub(super) mod steps {
    use std::cell::Cell;
    use std::collections::BTreeMap;
    use std::io;
    use std::path::{Path, PathBuf};

    use parking_lot::Mutex;

    /// The largest file each directory has room for, for the readers of any thread.
    static ROOM: Mutex<BTreeMap<PathBuf, u64>> = Mutex::new(BTreeMap::new());

    /// Give `dir` room for no file over `bytes`.
    pub(in crate::transport::signed_files) fn set_room(dir: &Path, bytes: u64) {
        ROOM.lock().insert(dir.to_owned(), bytes);
    }

    pub(in crate::transport::signed_files) fn room(dir: &Path, bytes: u64) -> io::Result<()> {
        match ROOM.lock().get(dir) {
            Some(&most) if bytes > most => Err(io::ErrorKind::StorageFull.into()),
            _ => Ok(()),
        }
    }

    thread_local! {
        static LEFT: Cell<Option<u32>> = const { Cell::new(None) };
        static KIND: Cell<io::ErrorKind> = const { Cell::new(io::ErrorKind::Other) };
    }

    /// [`stop_after`], as a disk or a quota of `kind` stops it.
    pub(crate) fn full_after(left: u32, kind: io::ErrorKind) {
        KIND.set(kind);
        LEFT.set(Some(left));
    }

    /// Fail the step after `left` more, on this thread.
    pub(crate) fn stop_after(left: Option<u32>) {
        LEFT.set(left);
    }

    pub(in crate::transport::signed_files) fn step() -> io::Result<()> {
        match LEFT.get() {
            Some(0) => {
                LEFT.set(None);
                Err(io::Error::new(
                    KIND.replace(io::ErrorKind::Other),
                    "stopped by a test",
                ))
            }
            Some(left) => {
                LEFT.set(Some(left - 1));
                Ok(())
            }
            None => Ok(()),
        }
    }
}
