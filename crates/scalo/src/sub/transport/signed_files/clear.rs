// Project:   scalo
// File:      src/transport/signed_files/clear.rs
// Purpose:   Delete finished files from the folder they arrived in
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A finished number says nothing of the file now in the folder under it. So one is
//! deleted only right after its manifest was read again and found the finished one,
//! and its data is what that manifest signed or has had its time to come.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, ErrorKind};
use std::path::Path;
use std::time::{Duration, Instant};

use rustix::fs::{Access, AtFlags, CWD, accessat};
use rustix::io::Errno;

use super::format::{Manifest, Name, Part};
use super::outbox::{remove, step};
use super::reader::{AGAIN, Stamp, is_signed, stamp};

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

/// What became of a finished file.
enum Cleared {
    Gone,
    /// Its data can still be on the way, and would stay for ever without it.
    Waits,
    /// Not a file, or not the one whose manifest was read.
    Stays,
}

/// The finished files of one start that couldn't go yet, by number.
#[derive(Default)]
pub(super) struct Leaving(BTreeMap<u64, Left>);

impl Leaving {
    /// Whether the file is left alone for now, `None` for one that isn't here as it
    /// is at `stamp`.
    pub(super) fn waits(
        &self,
        number: u64,
        now: Instant,
        stamp: impl FnOnce() -> Stamp,
    ) -> Option<bool> {
        let left = self.0.get(&number)?;
        (left.stamp == stamp()).then(|| now < left.due)
    }

    /// Whether a delete failed that hasn't worked since.
    pub(super) fn has_failed(&self) -> bool {
        self.0.values().any(|left| left.tries > 0)
    }

    /// Forget every file but those `here`.
    pub(super) fn keep(&mut self, here: &BTreeSet<u64>) {
        self.0.retain(|number, _| here.contains(number));
    }

    /// Delete the file `name`, whose `manifest` is the finished one, unless it has
    /// changed since `read`. Whether it has gone.
    pub(super) fn clear(
        &mut self,
        folder: &Path,
        name: &Name,
        manifest: &Manifest,
        read: Stamp,
        settle: Duration,
    ) -> bool {
        let now = Instant::now();
        let is_logged = self.has_failed();
        let before = self.0.remove(&name.number);
        let before = before.filter(|left| left.stamp == read);
        let (since, tries) = before.map_or((now, 0), |left| (left.since, left.tries));
        let due = since + settle;
        let left = match delete(folder, name, manifest, read, now < due, tries > 0) {
            Ok(Cleared::Gone) => {
                metrics::counter!("signed_files_deleted_total", "site" => name.site.clone())
                    .increment(1);
                return true;
            }
            Ok(Cleared::Stays) => return false,
            Ok(Cleared::Waits) => Left {
                stamp: read,
                since,
                due,
                tries: 0,
            },
            Err(e) => {
                if !is_logged {
                    tracing::warn!(
                        %name,
                        error = %e,
                        "signed files: a finished file can't be deleted and is tried again. \
                         No other is logged until this works"
                    );
                }
                let tries = tries.saturating_add(1);
                Left {
                    // Its data can have gone.
                    stamp: stamp(folder, name),
                    since,
                    due: now + AGAIN.delay(tries),
                    tries,
                }
            }
        };
        self.0.insert(name.number, left);
        false
    }
}

/// Delete the data of `name` and then `name`, its manifest. Data that isn't what was
/// signed waits while `may_wait`. So does a manifest with none, unless `has_failed`
/// says a delete got that far.
fn delete(
    folder: &Path,
    name: &Name,
    manifest: &Manifest,
    read: Stamp,
    may_wait: bool,
    has_failed: bool,
) -> io::Result<Cleared> {
    let data = Name {
        part: Part::Data,
        ..name.clone()
    };
    let path = folder.join(data.to_string());
    let is_ready = match fs::symlink_metadata(&path) {
        Ok(there) if !there.is_file() => return Ok(Cleared::Stays),
        // New data can come before the manifest that signs it.
        Ok(there) if may_wait => {
            there.len() == manifest.bytes && is_signed(folder, &data, manifest)?
        }
        Ok(_) => true,
        Err(e) if e.kind() == ErrorKind::NotFound => has_failed,
        Err(e) => return Err(e),
    };
    if !is_ready && may_wait {
        return Ok(Cleared::Waits);
    }
    if stamp(folder, name) != read {
        return Ok(Cleared::Stays);
    }
    remove(&path)?;
    step()?;
    // Last, since it is what shows the rest was finished.
    remove(&folder.join(name.to_string()))?;
    Ok(Cleared::Gone)
}

/// An error when this process may not delete from `folder`. One that is full, or
/// away for now, is none.
pub(super) fn check_deletes(folder: &Path) -> io::Result<()> {
    let to_delete = Access::WRITE_OK | Access::EXEC_OK;
    match accessat(CWD, folder, to_delete, AtFlags::EACCESS) {
        Err(e @ (Errno::ACCESS | Errno::PERM | Errno::ROFS)) => Err(e.into()),
        _ => Ok(()),
    }
}
