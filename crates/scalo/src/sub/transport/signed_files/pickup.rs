// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/pickup.rs
// Purpose:   Copies of the outbox for a tool that takes its files away
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A folder for a tool that removes what it has sent. Files are copied there in
//! order and each once, so what the tool removes doesn't come back.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, mpsc};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::format::{Name, Part};
use super::outbox::{State, names, remove, step};
use crate::io::{same_file, sync_dir, sync_file, write_durable};

const MARK: &str = "picked_up.json";

/// How long the start waits for the mount to say what `pickup_path` is.
const MOUNT_ANSWERS: Duration = Duration::from_secs(5);

#[derive(Serialize, Deserialize)]
struct Mark {
    generation: Uuid,
    last: u64,
}

pub(super) struct Pickup {
    /// The sender's folders, `outbox` the first.
    ours: [PathBuf; 3],
    to: PathBuf,
    mark_file: PathBuf,
    generation: Uuid,
    /// The last number copied, which the outbox reads before it removes a file.
    last: Arc<AtomicU64>,
    /// Whether the mark on disk has `last`.
    is_marked: bool,
    /// The newest list copied since the start.
    list: u64,
    /// The sender's lock, so nobody else opens the directory while a copy runs on.
    _lock: Arc<File>,
}

impl Pickup {
    /// Go on from the mark in `root`. A lost or wrong one copies again what is kept.
    pub(super) fn open(
        root: &Path,
        ours: [PathBuf; 3],
        to: PathBuf,
        state: &State,
        last: Arc<AtomicU64>,
        lock: Arc<File>,
    ) -> io::Result<Self> {
        let mark_file = root.join(MARK);
        let mark = match fs::read(&mark_file) {
            Ok(text) => serde_json::from_slice(&text)
                .inspect_err(|e| {
                    tracing::warn!(
                        file = %mark_file.display(),
                        error = %e,
                        "signed files: the pickup mark can't be read, so files are copied again"
                    );
                })
                .ok(),
            Err(e) if e.kind() == ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        // One ahead of the files would count the next ones as copied.
        let is_ours = |mark: &Mark| mark.generation == state.generation && mark.last <= state.last;
        let mark = mark.filter(is_ours);
        if mark.is_none() {
            // Left there, the files to come would catch up with it.
            remove(&mark_file)?;
            sync_dir(root)?;
        }
        last.store(mark.map_or(0, |mark| mark.last), Ordering::Release);
        let pickup = Self {
            ours,
            to,
            mark_file,
            generation: state.generation,
            last,
            is_marked: true,
            list: 0,
            _lock: lock,
        };
        // A dead mount answers never, and each run asks again.
        let (tell, told) = mpsc::channel();
        let (ours, to) = (pickup.ours.clone(), pickup.to.clone());
        std::thread::Builder::new().spawn(move || tell.send(is_apart(&ours, &to)))?;
        if let Ok(answer) = told.recv_timeout(MOUNT_ANSWERS) {
            answer?;
        } else {
            let to = pickup.to.display();
            tracing::warn!(%to, "signed files: pickup_path doesn't answer, so no file goes there");
        }
        Ok(pickup)
    }

    /// Copy every file after the mark, then the newest list. A mark that can't be
    /// written stops neither: each file copied is one a full disk can lose.
    pub(super) fn run(&mut self) -> io::Result<()> {
        is_apart(&self.ours, &self.to)?;
        let mut marked = if self.is_marked { Ok(()) } else { self.mark() };
        let last = self.last.load(Ordering::Acquire);
        let (files, newest_list) = look(last, || names(&self.ours[0]))?;
        for manifest in &files {
            let data = Name {
                part: Part::Data,
                ..manifest.clone()
            };
            self.copy(&data)?;
            self.copy(manifest)?;
            self.last.store(manifest.number, Ordering::Release);
            marked = self.mark();
        }
        if let Some(name) = newest_list.filter(|name| name.number > self.list) {
            self.copy(&name)?;
            self.list = name.number;
        }
        marked
    }

    fn mark(&mut self) -> io::Result<()> {
        self.is_marked = false;
        let mark = Mark {
            generation: self.generation,
            last: self.last.load(Ordering::Acquire),
        };
        write_durable(&self.mark_file, &serde_json::to_vec(&mark)?)?;
        self.is_marked = true;
        Ok(())
    }

    fn copy(&self, name: &Name) -> io::Result<()> {
        let name = name.to_string();
        let temp = self.to.join(format!(".{name}.tmp"));
        let copy = || {
            let mut from = File::open(self.ours[0].join(&name))?;
            // Made new, since another user can put a link here for the write to follow.
            remove(&temp)?;
            let mut to = File::create_new(&temp)?;
            io::copy(&mut from, &mut to)?;
            sync_file(&to, &temp)?;
            step()?;
            fs::rename(&temp, self.to.join(&name))
        };
        copy().inspect_err(|_| {
            // It holds room on a medium that may have none.
            let _ = fs::remove_file(&temp);
        })?;
        match sync_dir(&self.to) {
            // A network share can have no way to sync a folder.
            Err(e) if !matches!(e.kind(), ErrorKind::InvalidInput | ErrorKind::Unsupported) => {
                Err(e)
            }
            _ => step(),
        }
    }
}

/// The manifests after `last` whose data is there too, in order, and the newest
/// list.
///
/// A folder read while files come can show one and not another that was there
/// first. So where the first look has a hole, a second has every file up to it.
pub(super) fn look(
    last: u64,
    mut names: impl FnMut() -> io::Result<Vec<Name>>,
) -> io::Result<(Vec<Name>, Option<Name>)> {
    let mut there = names()?;
    let manifests = there.iter().filter(|name| name.part == Part::Manifest);
    let newest = manifests.map(|name| name.number).max().unwrap_or(0);
    let whole = |there: &[Name]| -> BTreeMap<u64, Name> {
        let data = there.iter().filter(|name| name.part == Part::Data);
        let data: BTreeSet<u64> = data.map(|name| name.number).collect();
        let is_next = |name: &&Name| {
            name.part == Part::Manifest
                && (last + 1..=newest).contains(&name.number)
                && data.contains(&name.number)
        };
        let next = there.iter().filter(is_next);
        next.map(|name| (name.number, name.clone())).collect()
    };
    let mut files = whole(&there);
    if (files.len() as u64) < newest.saturating_sub(last) {
        there = names()?;
        files = whole(&there);
    }
    let lists = there.into_iter().filter(|name| name.part == Part::List);
    let newest_list = lists.max_by_key(|name| name.number);
    Ok((files.into_values().collect(), newest_list))
}
/// Refuse a `to` that is one of the sender's folders `ours`, by any path: a file
/// copied onto itself counts as a copy, which lets a full disk drop it.
fn is_apart(ours: &[PathBuf], to: &Path) -> io::Result<()> {
    // One that isn't there yet can be mounted later.
    let Ok(to) = fs::metadata(to) else {
        return Ok(());
    };
    for ours in ours {
        if same_file(&fs::metadata(ours)?, &to) {
            let why = format!("pickup_path is {}, the sender's folder", ours.display());
            return Err(io::Error::new(ErrorKind::InvalidInput, why));
        }
    }
    Ok(())
}
