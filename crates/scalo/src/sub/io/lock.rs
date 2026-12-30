// Project:   scalo
// File:      crates/scalo/src/sub/io/lock.rs
// Purpose:   Locking a directory against another process or open
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

#[cfg(all(feature = "transport-signed-files", unix))]
use std::fs::{File, TryLockError};
use std::io;
use std::time::Duration;

/// Waits between tries at a lock another holder has, a quarter of a second in all.
const RETRY_MS: [u64; 8] = [1, 2, 4, 8, 16, 32, 64, 128];

/// Tries `attempt` until it gives a lock. A process spawned anywhere in this one
/// holds a copy of every open file until it execs, so a lock just released can
/// read as held for that long.
pub(crate) fn retried<T>(
    mut attempt: impl FnMut() -> io::Result<Option<T>>,
) -> io::Result<Option<T>> {
    for wait in RETRY_MS {
        if let Some(locked) = attempt()? {
            return Ok(Some(locked));
        }
        std::thread::sleep(Duration::from_millis(wait));
    }
    attempt()
}

/// The lock of the directory `dir` itself, held until the file drops, or `None`
/// where something else holds it.
#[cfg(all(feature = "transport-signed-files", unix))]
pub(crate) fn lock_dir(dir: &std::path::Path) -> io::Result<Option<File>> {
    let dir = File::open(dir)?;
    let locked = retried(|| match dir.try_lock() {
        Ok(()) => Ok(Some(())),
        Err(TryLockError::WouldBlock) => Ok(None),
        Err(TryLockError::Error(e)) => {
            let why = format!("the filesystem can't lock a directory: {e}");
            Err(io::Error::new(e.kind(), why))
        }
    })?;
    Ok(locked.map(|()| dir))
}
