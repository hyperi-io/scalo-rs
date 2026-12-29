// Project:   scalo
// File:      src/transport/signed_files/pickup.rs
// Purpose:   Copies of the outbox for a tool that takes its files away
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A folder for a tool that removes what it has sent. Files are copied there in
//! order and each once, so what the tool removes doesn't come back.

use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::format::{Name, Part};
use super::outbox::{names, step};
use crate::io::{sync_dir, sync_file, write_durable};

const MARK: &str = "picked_up.json";

#[derive(Serialize, Deserialize)]
struct Mark {
    generation: Uuid,
    last: u64,
}

pub(super) struct Pickup {
    outbox: PathBuf,
    to: PathBuf,
    mark_file: PathBuf,
    generation: Uuid,
    /// The last number copied, which the outbox reads before it removes a file.
    last: Arc<AtomicU64>,
    /// The newest list copied since the start.
    list: u64,
    /// The sender's lock, so nobody else opens the directory while a copy runs on.
    _lock: Arc<File>,
}

impl Pickup {
    /// Go on from the mark in `root`. A lost one copies again what is kept.
    pub(super) fn open(
        root: &Path,
        outbox: PathBuf,
        to: PathBuf,
        generation: Uuid,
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
        let mark = mark.filter(|mark: &Mark| mark.generation == generation);
        last.store(mark.map_or(0, |mark| mark.last), Ordering::Release);
        Ok(Self {
            outbox,
            to,
            mark_file,
            generation,
            last,
            list: 0,
            _lock: lock,
        })
    }

    /// Copy every file after the mark, then the newest list.
    pub(super) fn run(&mut self) -> io::Result<()> {
        let last = self.last.load(Ordering::Acquire);
        let mut there = names(&self.outbox)?;
        let manifests = there.iter().filter(|name| name.part == Part::Manifest);
        let numbers = manifests.map(|name| name.number);
        let later: Vec<u64> = numbers.filter(|&number| number > last).collect();
        let newest = later.iter().copied().max().unwrap_or(last);
        if (later.len() as u64) < newest - last {
            // A folder read while files come can show one and not the one before
            // it, which was there first. A second look has every one up to it.
            there = names(&self.outbox)?;
        }
        let of = |part: Part| there.iter().filter(move |name| name.part == part);
        let data: BTreeSet<u64> = of(Part::Data).map(|name| name.number).collect();
        let is_next = |name: &&Name| {
            (last + 1..=newest).contains(&name.number) && data.contains(&name.number)
        };
        let mut files: Vec<&Name> = of(Part::Manifest).filter(is_next).collect();
        files.sort_unstable_by_key(|name| name.number);
        for manifest in files {
            let data = Name {
                part: Part::Data,
                ..manifest.clone()
            };
            self.copy(&data)?;
            self.copy(manifest)?;
            let mark = Mark {
                generation: self.generation,
                last: manifest.number,
            };
            write_durable(&self.mark_file, &serde_json::to_vec(&mark)?)?;
            self.last.store(mark.last, Ordering::Release);
        }
        let newest = of(Part::List).max_by_key(|name| name.number);
        if let Some(list) = newest.filter(|list| list.number > self.list) {
            self.copy(list)?;
            self.list = list.number;
        }
        Ok(())
    }

    fn copy(&self, name: &Name) -> io::Result<()> {
        let name = name.to_string();
        let temp = self.to.join(format!(".{name}.tmp"));
        let copy = || {
            let mut from = File::open(self.outbox.join(&name))?;
            let mut to = File::create(&temp)?;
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
