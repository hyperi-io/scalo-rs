// Project:   scalo
// File:      crates/scalo/src/sub/io/power.rs
// Purpose:   What a power cut leaves on disk, for tests
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A cut keeps a file's bytes from its last sync and a directory's names from
//! the directory's last sync, and nothing else.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

struct Disk {
    root: PathBuf,
    /// By inode, so a rename keeps what was synced under the old name.
    files: BTreeMap<u64, Vec<u8>>,
    /// Each name's inode, and whether it is a directory.
    dirs: BTreeMap<u64, BTreeMap<OsString, (u64, bool)>>,
}

thread_local! {
    static DISK: RefCell<Option<Disk>> = const { RefCell::new(None) };
}

/// Watch this thread's syncs under `root`, whose names are on disk already.
pub(crate) fn watch(root: &Path) {
    DISK.set(Some(Disk {
        root: fs::canonicalize(root).unwrap(),
        files: BTreeMap::new(),
        dirs: BTreeMap::new(),
    }));
    synced(root);
}

/// The file or directory at `path` was synced.
pub(crate) fn synced(path: &Path) {
    DISK.with_borrow_mut(|disk| {
        let Some(disk) = disk else { return };
        let path = fs::canonicalize(path).unwrap();
        if !path.starts_with(&disk.root) {
            return;
        }
        let there = fs::metadata(&path).unwrap();
        if there.is_dir() {
            let entries = fs::read_dir(&path).unwrap().map(Result::unwrap);
            let names = entries.map(|entry| {
                let there = entry.metadata().unwrap();
                (entry.file_name(), (there.ino(), there.is_dir()))
            });
            disk.dirs.insert(there.ino(), names.collect());
        } else {
            disk.files.insert(there.ino(), fs::read(&path).unwrap());
        }
    });
}

/// Write what a cut now would leave to `to`, a directory it makes.
pub(crate) fn cut(to: &Path) {
    DISK.with_borrow(|disk| {
        let disk = disk.as_ref().unwrap();
        let root = fs::metadata(&disk.root).unwrap().ino();
        disk.leave(root, to);
    });
}

impl Disk {
    fn leave(&self, dir: u64, to: &Path) {
        fs::create_dir(to).unwrap();
        // One never synced is there with nothing in it.
        for (name, (ino, is_dir)) in self.dirs.get(&dir).into_iter().flatten() {
            let to = to.join(name);
            if *is_dir {
                self.leave(*ino, &to);
            } else {
                // A name can get there without the bytes.
                let bytes = self.files.get(ino);
                fs::write(to, bytes.map_or(&[][..], |bytes| bytes)).unwrap();
            }
        }
    }
}
