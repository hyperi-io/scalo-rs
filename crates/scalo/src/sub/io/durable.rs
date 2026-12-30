// Project:   scalo
// File:      crates/scalo/src/sub/io/durable.rs
// Purpose:   Replace a whole file so a crash leaves the old contents or the new
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Durable whole-file writes.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use super::rotating::{parent_of, sync_dir, sync_file};

/// Replaces `path` with `bytes`, so a crash or power loss leaves the old
/// contents or the new, never a torn file.
///
/// The bytes go to a temporary file beside `path`, which is synced and renamed
/// over `path`. On Unix the directory is then synced, so the rename itself
/// survives. The temporary file is removed when the write fails, and the parent
/// directory must exist.
///
/// # Errors
///
/// The create's, write's, sync's or rename's error, `NotFound` for a missing
/// parent directory and `InvalidInput` for a path with no file name.
pub fn write_durable(path: &Path, bytes: &[u8]) -> io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);

    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} names no file", path.display()),
        )
    })?;
    let mut temp_name = std::ffi::OsString::from(".");
    temp_name.push(name);
    temp_name.push(format!(
        ".{}.{}.tmp",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let temp = path.with_file_name(temp_name);

    let written = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temp)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            sync_file(&file, &temp)
        })
        .and_then(|()| fs::rename(&temp, path));
    if let Err(e) = written {
        let _ = fs::remove_file(&temp);
        return Err(e);
    }
    sync_dir(parent_of(path))
}

/// Whether a write failed for want of space: a full disk, a quota, or a file
/// size limit.
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
pub(crate) fn is_full(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded | io::ErrorKind::FileTooLarge
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_durable_replaces_the_file_whole() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("old"), b"previous, longer contents").unwrap();
        std::fs::create_dir(dir.path().join("subdir")).unwrap();
        std::fs::write(dir.path().join("subdir").join("held"), b"x").unwrap();
        let cases: [(&str, &[u8], bool); 5] = [
            ("new", b"fresh", true),
            ("old", b"short", true),
            ("empty", b"", true),
            ("missing/parent/file", b"x", false),
            ("subdir", b"x", false),
        ];
        for (name, bytes, ok) in cases {
            let path = dir.path().join(name);
            let result = write_durable(&path, bytes);
            assert_eq!(result.is_ok(), ok, "{name}: {result:?}");
            if ok {
                assert_eq!(std::fs::read(&path).unwrap(), bytes, "{name}");
            }
        }
        let missing = write_durable(&dir.path().join("missing/parent/file"), b"x");
        assert_eq!(missing.unwrap_err().kind(), io::ErrorKind::NotFound);

        let mut left: Vec<String> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        left.sort();
        assert_eq!(
            left,
            ["empty", "new", "old", "subdir"],
            "a failed write leaves no temporary file"
        );
    }

    #[test]
    fn write_durable_refuses_a_path_with_no_file_name() {
        let err = write_durable(Path::new("/"), b"x").unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
}
