// Project:   scalo
// File:      src/compression/limited.rs
// Purpose:   Read a decoder to its end within a byte limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io::{self, Read};

/// The first buffer for a body whose size isn't known.
const FIRST_BYTES: usize = 4096;

/// The error for output past a decompression limit, `FileTooLarge` so a
/// caller can tell it from bytes that are not the codec's.
pub(super) fn over_limit(limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        format!("decompressed past the {limit}-byte limit"),
    )
}

/// Reads `reader` into `dst`, refusing more than `limit` bytes. `dst` grows to
/// `limit` and the one byte that shows there is more, so a caller that reserved
/// `limit` bytes has reserved what it takes.
pub(crate) fn read_limited(
    mut reader: impl Read,
    dst: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    let most = limit.saturating_add(1);
    loop {
        let left = most.saturating_sub(dst.len());
        if dst.len() == dst.capacity() {
            dst.try_reserve_exact(dst.len().max(FIRST_BYTES).min(left))?;
        }
        let room = left.min(dst.capacity() - dst.len());
        let up_to = u64::try_from(room).unwrap_or(u64::MAX);
        let read = reader.by_ref().take(up_to).read_to_end(dst)?;
        if dst.len() > limit {
            return Err(over_limit(limit));
        }
        if read < room {
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A body up to the limit is read whole, one past it is refused, and
    /// neither takes a buffer over the limit and a byte.
    #[test]
    fn a_buffer_stays_within_the_limit() {
        const LIMIT: usize = 100_000;
        for reserved in [0, 1, LIMIT + 1] {
            for len in [0, 1, FIRST_BYTES, 70_000, LIMIT, LIMIT + 1, 3 * LIMIT] {
                let body: Vec<u8> = (0..=u8::MAX).cycle().take(len).collect();
                let mut dst = Vec::new();
                dst.reserve_exact(reserved);
                let read = read_limited(&*body, &mut dst, LIMIT);
                if len <= LIMIT {
                    read.unwrap();
                    assert_eq!(dst, body, "{len} into {reserved}");
                } else {
                    let error = read.unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::FileTooLarge, "{len}");
                }
                assert!(dst.capacity() <= LIMIT + 1, "{len}: {}", dst.capacity());
            }
        }
    }
}
