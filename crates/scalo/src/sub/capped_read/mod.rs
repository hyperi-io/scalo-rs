// Project:   scalo
// File:      crates/scalo/src/sub/capped_read/mod.rs
// Purpose:   Read a file whole, refused past a byte limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Reads that stop at a limit rather than trusting the file's reported size,
//! so a FIFO, a `/proc` file or one growing under the read can't be read whole.

use std::io::{self, Read};

/// `path`'s bytes, or `None` once it holds more than `limit`.
///
/// # Errors
///
/// The open or read failing.
#[cfg(any(test, feature = "wasm", feature = "yaml", feature = "secrets"))]
pub(crate) fn read(path: &std::path::Path, limit: usize) -> io::Result<Option<Vec<u8>>> {
    read_from(std::fs::File::open(path)?, limit)
}

/// An open file's bytes, or `None` once it holds more than `limit`.
///
/// # Errors
///
/// The read failing.
pub(crate) fn read_from(source: impl Read, limit: usize) -> io::Result<Option<Vec<u8>>> {
    let mut bytes = Vec::new();
    source.take(past(limit)).read_to_end(&mut bytes)?;
    Ok((bytes.len() <= limit).then_some(bytes))
}

/// [`read`] on the async runtime.
///
/// # Errors
///
/// The open or read failing.
#[cfg(any(feature = "secrets", feature = "directory-config"))]
pub(crate) async fn read_async(
    path: &std::path::Path,
    limit: usize,
) -> io::Result<Option<Vec<u8>>> {
    use tokio::io::AsyncReadExt as _;

    let mut bytes = Vec::new();
    tokio::fs::File::open(path)
        .await?
        .take(past(limit))
        .read_to_end(&mut bytes)
        .await?;
    Ok((bytes.len() <= limit).then_some(bytes))
}

/// The error a caller with no too-large variant of its own returns.
#[cfg(any(feature = "secrets", feature = "directory-config"))]
pub(crate) fn too_large(path: &std::path::Path, limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{} is over {limit} bytes", path.display()),
    )
}

/// One byte past `limit`, which tells a file at the limit from one over it.
fn past(limit: usize) -> u64 {
    u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_file_up_to_the_limit_is_read_and_one_past_it_is_refused() {
        let dir = tempfile::tempdir().expect("a temp dir");
        let path = dir.path().join("f");
        std::fs::write(&path, b"12345").expect("write the file");
        for (limit, whole) in [(5, true), (6, true), (4, false), (0, false)] {
            let read = read(&path, limit).expect("the read succeeds");
            assert_eq!(read.is_some(), whole, "limit {limit}");
        }
    }
}
