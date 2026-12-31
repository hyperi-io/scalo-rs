// Project:   scalo
// File:      crates/scalo/src/sub/spool/forward/reserve.rs
// Purpose:   Disk space kept for records set aside while the disk is full
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A file that holds disk space. A front record the far end can never take is
//! copied before the queue goes on, and a full disk gets no space back until it
//! does.

use std::fs::{File, OpenOptions};
use std::io::{self, Seek as _, SeekFrom, Write as _};
use std::path::Path;

const NAME: &str = "reserve";
const CHUNK: usize = 64 * 1024;

/// What a copy takes beside its bytes: a folder, and the blocks of both.
const OVERHEAD: u64 = 64 * 1024;

/// Not opened to append: Windows can't shorten a file opened that way.
fn open(dir: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false);
    options.open(dir.join(NAME))
}

/// Hold space for a copy of `bytes`. With no room for all of it, what was held
/// before stays.
pub(super) fn fill(dir: &Path, bytes: u64) -> io::Result<()> {
    let mut file = open(dir)?;
    let held = file.seek(SeekFrom::End(0))?;
    let missing = (bytes + OVERHEAD).saturating_sub(held);
    let filled = write_noise(&mut file, missing).and_then(|()| file.sync_all());
    if filled.is_err() {
        file.set_len(held)?;
    }
    filled
}

/// Not zeros, which a filesystem can store as nothing.
pub(super) fn write_noise(file: &mut File, mut bytes: u64) -> io::Result<()> {
    let mut chunk = vec![0; CHUNK];
    let mut word = 1_u64;
    while bytes > 0 {
        for place in chunk.as_chunks_mut().0 {
            word ^= word << 13;
            word ^= word >> 7;
            word ^= word << 17;
            *place = word.to_le_bytes();
        }
        let len = usize::try_from(bytes).map_or(CHUNK, |left| left.min(CHUNK));
        file.write_all(&chunk[..len])?;
        bytes -= len as u64;
    }
    Ok(())
}

/// Give back the space a copy of `bytes` takes. `false` when none is held.
pub(super) fn give(dir: &Path, bytes: u64) -> io::Result<bool> {
    let file = open(dir)?;
    let held = file.metadata()?.len();
    if held == 0 {
        return Ok(false);
    }
    file.set_len(held.saturating_sub(bytes + OVERHEAD))?;
    file.sync_all()?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn space_is_held_given_and_held_again() {
        let dir = tempfile::tempdir().unwrap();
        let held = || std::fs::metadata(dir.path().join(NAME)).unwrap().len();
        assert!(!give(dir.path(), 10).unwrap(), "none held yet");
        for _ in 0..2 {
            fill(dir.path(), 100_000).unwrap();
            assert_eq!(held(), 100_000 + OVERHEAD);
        }
        let bytes = std::fs::read(dir.path().join(NAME)).unwrap();
        let zeros = bytes.split(|byte| *byte == 0).count() - 1;
        assert!(zeros < bytes.len() / 64, "{zeros} zeros, stored as nothing");
        assert!(give(dir.path(), 60_000).unwrap());
        assert_eq!(held(), 40_000);
        fill(dir.path(), 100_000).unwrap();
        assert_eq!(held(), 100_000 + OVERHEAD, "filled up from part");
        assert!(give(dir.path(), 60_000).unwrap());
        assert!(give(dir.path(), 60_000).unwrap());
        assert_eq!(held(), 0);
        fill(dir.path(), 100_000).unwrap();
        assert_eq!(held(), 100_000 + OVERHEAD);
    }
}
