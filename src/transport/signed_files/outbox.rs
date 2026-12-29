// Project:   scalo
// File:      src/transport/signed_files/outbox.rs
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
use std::time::{Duration, UNIX_EPOCH};

use rustix::fs::{FallocateFlags, fallocate};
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

/// Lists that stay in `outbox/`.
const KEPT_LISTS: u64 = 48;

/// Why a block didn't become files.
#[derive(Debug, thiserror::Error)]
pub(super) enum Stop {
    #[error("the disk has no room for the next file")]
    NoRoom,
    #[error("`max_kept_bytes` is full of files not yet copied to `pickup_path`")]
    NotPickedUp,
    #[error(transparent)]
    Disk(io::Error),
    #[error(transparent)]
    Transport(#[from] TransportError),
}

impl From<io::Error> for Stop {
    fn from(error: io::Error) -> Self {
        match error.kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Self::NoRoom,
            _ => Self::Disk(error),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct State {
    site: String,
    generation: Uuid,
    last: u64,
    last_sha384: Option<Hash>,
    lists: u64,
}

/// A file in `outbox/`.
#[derive(Debug, Clone, Copy)]
struct Kept {
    /// Its data and its manifest.
    bytes: u64,
    time_ms: i64,
}

pub(super) struct Settings {
    pub(super) root: PathBuf,
    pub(super) site: String,
    pub(super) max_unpacked_bytes: u64,
    pub(super) keep: Duration,
    pub(super) max_kept_bytes: Option<u64>,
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
    /// The last number copied for pickup, `u64::MAX` where nothing copies.
    picked_up: Arc<AtomicU64>,
    /// The directory's own lock, which a deleted lock file can't let go of. The
    /// pickup copies share it.
    lock: Arc<File>,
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
            picked_up,
            lock: Arc::new(lock),
        };
        this.recover(&there).map_err(disk)?;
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
                    let bytes = data.len() + manifest.len();
                    held += bytes;
                    kept.insert(number, Kept { bytes, time_ms });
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

    /// Write `records` as files. Those of a file that isn't finished go again
    /// under another number.
    pub(super) fn put(&mut self, mut records: &[Record]) -> Result<(), Stop> {
        self.finish()?;
        // Before the first file and not between them, so none of the block goes.
        self.prune()?;
        if self.is_over() {
            return Err(Stop::NotPickedUp);
        }
        while !records.is_empty() {
            let written = self.write_file(records)?;
            records = &records[written..];
            self.finish()?;
        }
        Ok(())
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
        self.reserve()?;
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
        let bytes = body.bytes + sealed.len() as u64;
        Ok(((state, Kept { bytes, time_ms }), taken))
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
        self.held += kept.bytes;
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

    /// Hold disk space for the largest file, so what else writes to the disk
    /// can't take it. A filesystem that can't hold space gets an empty file.
    fn reserve(&self) -> io::Result<()> {
        let unpacked = self.settings.max_unpacked_bytes;
        // What zstd adds to bytes it can't shrink, and its frame.
        let bytes = unpacked + unpacked / 128 + 64 * 1024;
        let mut options = OpenOptions::new();
        options.write(true).create(true).truncate(false);
        let file = options.open(self.settings.root.join(RESERVE))?;
        if file.metadata()?.len() >= bytes {
            return Ok(());
        }
        match fallocate(&file, FallocateFlags::empty(), 0, bytes) {
            Ok(()) | Err(Errno::OPNOTSUPP | Errno::NOSYS) => Ok(()),
            Err(e) => {
                // A part of it can be held.
                file.set_len(0)?;
                Err(e.into())
            }
        }
    }

    /// Remove files past their time, then the oldest over `max_kept_bytes`. One
    /// not copied for pickup stays.
    pub(super) fn prune(&mut self) -> io::Result<()> {
        let picked_up = self.picked_up.load(Ordering::Acquire);
        let keep_ms = i64::try_from(self.settings.keep.as_millis()).unwrap_or(i64::MAX);
        let before = epoch_millis().saturating_sub(keep_ms);
        while let Some((&number, &kept)) = self.kept.first_key_value() {
            let is_old = kept.time_ms < before;
            if number > picked_up || !(is_old || self.is_over()) {
                break;
            }
            // The manifest first: data alone is a file nobody uses.
            for part in [Part::Manifest, Part::Data] {
                let name = self.name(number, part).to_string();
                remove(&self.dir(OUTBOX).join(name))?;
            }
            self.kept.remove(&number);
            self.held -= kept.bytes;
            if !is_old {
                metrics::counter!("signed_files_dropped_early_total").increment(1);
                tracing::warn!(
                    site = %self.state.site,
                    number,
                    "signed files: over max_kept_bytes, so a file went before keep_hours"
                );
            }
        }
        Ok(())
    }

    /// Sign and write the next list.
    pub(super) fn list(&mut self) -> Result<(), Stop> {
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
            self.dir(OUTBOX),
            to,
            self.state.generation,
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

#[cfg(test)]
pub(super) mod steps {
    use std::cell::Cell;
    use std::io;

    thread_local! {
        static LEFT: Cell<Option<u32>> = const { Cell::new(None) };
    }

    /// Fail the step after `left` more, on this thread.
    pub(crate) fn stop_after(left: Option<u32>) {
        LEFT.set(left);
    }

    pub(in crate::transport::signed_files) fn step() -> io::Result<()> {
        match LEFT.get() {
            Some(0) => {
                LEFT.set(None);
                Err(io::Error::other("stopped by a test"))
            }
            Some(left) => {
                LEFT.set(Some(left - 1));
                Ok(())
            }
            None => Ok(()),
        }
    }
}
