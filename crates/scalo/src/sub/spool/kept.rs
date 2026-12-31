// Project:   scalo
// File:      crates/scalo/src/sub/spool/kept.rs
// Purpose:   Copies of the entries a caller sets aside
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Copies of the entries a caller sets aside, each in a `corrupt-*`
//! subdirectory of its own.

use std::ffi::OsStr;
use std::io;
use std::path::{Path, PathBuf};

use crate::spool::SpoolError;
use crate::spool_codec::{QuarantineTrigger, create_quarantine_dir, quarantined, sync_directory};
use crate::yaque::Unsaved;

/// What [`Spool::set_front_aside`](super::Spool::set_front_aside) moved past.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SetAside {
    /// The file that has the bytes, in a `corrupt-*` subdirectory of the spool
    /// path. A `.entry` file is one item as stored. A `.q` file is a whole
    /// segment, kept because the item could not be read out of it.
    pub path: PathBuf,
    /// Where in the segment the item starts. A `.q` file also has the items
    /// before it, which the queue delivered.
    pub offset: u64,
    /// The stored bytes that left the queue: the item's, or the segment's from
    /// the item on when `whole_segment` is set.
    pub stored_bytes: u64,
    /// Whether the rest of the segment left the queue too. The items behind
    /// this one in it are in `path` and are not delivered.
    pub whole_segment: bool,
}

/// A synced copy. Dropped, it stays on disk.
pub(super) struct Kept {
    path: PathBuf,
    /// The segment `path` was renamed from, when it was not linked.
    renamed_from: Option<PathBuf>,
}

impl Kept {
    /// Writes `bytes` to `name`.
    ///
    /// # Errors
    ///
    /// The subdirectory create's, the write's or a sync's error. Nothing is
    /// left behind.
    pub(super) fn write(base: &Path, name: &str, bytes: &[u8]) -> io::Result<Self> {
        Self::make(base, name.as_ref(), None, |path| {
            crate::io::write_durable(path, bytes)
        })
    }

    /// Hard-links `segment`, so the queue can go on reading it. `None` on a
    /// filesystem with no hard links.
    ///
    /// # Errors
    ///
    /// As [`write`](Self::write), and the link's.
    pub(super) fn link(base: &Path, segment: &Path) -> io::Result<Option<Self>> {
        let mut no_links = false;
        let kept = Self::make(base, name_of(segment), None, |path| {
            #[cfg(test)]
            let linked = fault::check(fault::Fault::NoLinks)
                .and_then(|()| std::fs::hard_link(segment, path));
            #[cfg(not(test))]
            let linked = std::fs::hard_link(segment, path);
            linked.inspect_err(|e| no_links = has_no_links(e))?;
            sync_file(path)
        });
        match kept {
            Err(_) if no_links => Ok(None),
            kept => kept.map(Some),
        }
    }

    /// Renames `segment`, which the queue must have finished with.
    ///
    /// # Errors
    ///
    /// As [`write`](Self::write). The segment is then where it was.
    pub(super) fn rename(base: &Path, segment: &Path) -> io::Result<Self> {
        Self::make(base, name_of(segment), Some(segment), |path| {
            std::fs::rename(segment, path)?;
            sync_file(path)
        })
    }

    fn make(
        base: &Path,
        name: &OsStr,
        renamed_from: Option<&Path>,
        fill: impl FnOnce(&Path) -> io::Result<()>,
    ) -> io::Result<Self> {
        let dir = create_quarantine_dir(base)?;
        let kept = Self {
            path: dir.join(name),
            renamed_from: renamed_from.map(Path::to_path_buf),
        };
        let filled = fill(&kept.path);
        #[cfg(test)]
        let filled = filled
            .and_then(|()| fault::check(fault::Fault::Full))
            .and_then(|()| fault::check(fault::Fault::FullOnce));
        let filled = filled
            .and_then(|()| sync_directory(&dir))
            .and_then(|()| sync_directory(base));
        match filled {
            Ok(()) => Ok(kept),
            Err(e) => {
                kept.undo();
                Err(e)
            }
        }
    }

    /// Removes the copy, or puts a renamed segment back.
    pub(super) fn undo(self) {
        let undone = match &self.renamed_from {
            Some(segment) => std::fs::rename(&self.path, segment),
            None => std::fs::remove_file(&self.path),
        };
        let undone = match undone {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            // The copy may never have been made. Its directory was.
            _ => self.path.parent().map_or(Ok(()), std::fs::remove_dir),
        };
        if let Err(e) = undone {
            tracing::warn!(
                path = %self.path.display(),
                error = %e,
                "cannot remove an unfinished spool copy"
            );
        }
    }

    /// The error of a read position that wasn't saved. The copy goes only when
    /// a restart is sure to find the item.
    pub(super) fn unsaved(self, unsaved: Unsaved) -> SpoolError {
        if unsaved.unmoved {
            self.undo();
        }
        SpoolError::Io(unsaved.error)
    }

    /// Counts and logs the item as set aside.
    pub(super) fn set_aside(self, offset: u64, stored_bytes: u64, whole_segment: bool) -> SetAside {
        quarantined(QuarantineTrigger::SetAside);
        tracing::warn!(
            quarantined = %self.path.display(),
            offset,
            stored_bytes,
            whole_segment,
            "set the spool's front entry aside"
        );
        SetAside {
            path: self.path,
            offset,
            stored_bytes,
            whole_segment,
        }
    }
}

/// Whether a link failed because the filesystem has none, or no more for this
/// file. Linux reports the first as a permission error.
fn has_no_links(error: &io::Error) -> bool {
    // Windows: ERROR_INVALID_FUNCTION and ERROR_NOT_SUPPORTED.
    let unsupported = cfg!(windows) && matches!(error.raw_os_error(), Some(1 | 50));
    unsupported
        || matches!(
            error.kind(),
            io::ErrorKind::PermissionDenied
                | io::ErrorKind::Unsupported
                | io::ErrorKind::TooManyLinks
        )
}

/// Syncs a segment that may hold records pushed since the last timed sync.
/// Windows flushes only a handle opened to write.
fn sync_file(path: &Path) -> io::Result<()> {
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .sync_all()
}

/// A segment path's file name.
fn name_of(segment: &Path) -> &OsStr {
    segment.file_name().unwrap_or(segment.as_os_str())
}

/// Failures a test gives the copies made on its thread.
#[cfg(test)]
pub(crate) mod fault {
    use std::cell::Cell;
    use std::io;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Fault {
        None,
        /// A filesystem with no hard links, as Linux reports one.
        NoLinks,
        /// The disk fills once the copy is made.
        Full,
        /// As `Full`, for one copy.
        FullOnce,
    }

    thread_local! {
        static SET: Cell<Fault> = const { Cell::new(Fault::None) };
    }

    pub(crate) fn set(fault: Fault) {
        SET.set(fault);
    }

    pub(crate) fn check(fault: Fault) -> io::Result<()> {
        if SET.get() != fault {
            return Ok(());
        }
        if fault == Fault::FullOnce {
            set(Fault::None);
        }
        Err(match fault {
            Fault::Full | Fault::FullOnce => io::ErrorKind::StorageFull.into(),
            _ => io::ErrorKind::PermissionDenied.into(),
        })
    }
}
