// Project:   scalo
// File:      src/transport/signed_files/clear.rs
// Purpose:   Delete finished files from the folder they arrived in
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A finished number says nothing of the file now in the folder under it. So one is
//! deleted only right after its manifest was read again and found the finished one.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::fs::{Access, access};
use rustix::io::Errno;

use super::format::{Name, Part};
use super::outbox::remove;
use super::reader::{AGAIN, Stamp, stamp};

/// A finished file that is still in the folder.
#[derive(Debug, Clone, Copy)]
struct Left {
    stamp: Stamp,
    /// Since when it has been as it is.
    since: Instant,
    due: Instant,
    /// Deletes that failed in a row.
    tries: u32,
}

/// The finished files of one start that couldn't go yet, by number.
#[derive(Default)]
pub(super) struct Leaving(BTreeMap<u64, Left>);

impl Leaving {
    pub(super) fn has(&self, number: u64) -> bool {
        self.0.contains_key(&number)
    }

    /// Whether the file is to be read again and deleted now.
    pub(super) fn is_due(&self, number: u64, now: Instant) -> bool {
        self.0.get(&number).is_some_and(|left| now >= left.due)
    }

    /// Whether a delete failed that hasn't worked since.
    pub(super) fn has_failed(&self) -> bool {
        self.0.values().any(|left| left.tries > 0)
    }

    /// Forget the files that aren't in the folder.
    pub(super) fn keep(&mut self, here: &BTreeSet<u64>) {
        self.0.retain(|number, _| here.contains(number));
    }

    /// Delete the file `name`, whose manifest is the finished one and says its data
    /// has `bytes` bytes, unless it has changed since `read`. Whether it has gone.
    pub(super) fn clear(
        &mut self,
        folder: &Path,
        name: &Name,
        bytes: u64,
        read: Stamp,
        settle: Duration,
    ) -> bool {
        let now = Instant::now();
        let before = self.0.remove(&name.number);
        if stamp(folder, name) != read {
            return false;
        }
        let before = before.filter(|left| left.stamp == read);
        let (since, tries) = before.map_or((now, 0), |left| (left.since, left.tries));
        let data = Name {
            part: Part::Data,
            ..name.clone()
        };
        let data = folder.join(data.to_string());
        let there = fs::symlink_metadata(&data).ok();
        if there.as_ref().is_some_and(|there| !there.is_file()) {
            return false;
        }
        // Its data can still be on the way, and would stay for ever without it.
        let is_whole = there.is_some_and(|there| there.len() == bytes);
        let due = since + settle;
        if !is_whole && tries == 0 && now < due {
            let left = Left {
                stamp: read,
                since,
                due,
                tries,
            };
            self.0.insert(name.number, left);
            return false;
        }
        // The manifest last, since it is what shows the rest was finished.
        let gone = remove(&data).and_then(|()| remove(&folder.join(name.to_string())));
        match gone {
            Ok(()) => {
                let site = name.site.clone();
                metrics::counter!("signed_files_deleted_total", "site" => site).increment(1);
                true
            }
            Err(e) => {
                if !self.has_failed() {
                    tracing::warn!(
                        %name,
                        error = %e,
                        "signed files: a finished file can't be deleted and is tried again. \
                         No other is logged until this works"
                    );
                }
                let left = Left {
                    // Its data can have gone.
                    stamp: stamp(folder, name),
                    since,
                    due: now + AGAIN.delay(tries.saturating_add(1)),
                    tries: tries.saturating_add(1),
                };
                self.0.insert(name.number, left);
                false
            }
        }
    }
}

/// An error when this process may not delete from `folder`. One that is full, or
/// away for now, is none.
pub(super) fn check_deletes(folder: &Path) -> io::Result<()> {
    match access(folder, Access::WRITE_OK | Access::EXEC_OK) {
        Err(e @ (Errno::ACCESS | Errno::PERM | Errno::ROFS)) => Err(e.into()),
        _ => Ok(()),
    }
}
