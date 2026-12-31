// Project:   scalo
// File:      crates/scalo/src/sub/compression/limited.rs
// Purpose:   Read a decoder to its end within a byte limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io::{self, Read};

/// Decoded bytes per input byte that a body's own claim of its size may reserve
/// up front. The buffer of one claiming more grows with what it decodes.
pub(crate) const RESERVE_PER_BYTE: usize = 64;

/// The least first buffer for a body whose size isn't known.
const FIRST_BYTES: usize = 256;

/// What is read past a full buffer to see whether there is more, before it grows.
const PROBE_BYTES: usize = 32;

/// The error for output past a decompression limit, `FileTooLarge` so a
/// caller can tell it from bytes that are not the codec's.
pub(super) fn over_limit(limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        format!("decompressed past the {limit}-byte limit"),
    )
}

/// The buffer for `bytes` of a body held to `limit`: the least that holds them of
/// `limit`, its half, half of that and so on. The last move is then from half of
/// `limit`, so the old buffer and the new take one and a half times `limit` at most.
pub(crate) fn buffer_for(bytes: usize, limit: usize) -> usize {
    let bytes = bytes.max(FIRST_BYTES).min(limit);
    let mut size = limit;
    while size.div_ceil(2) >= bytes && size > 1 {
        size = size.div_ceil(2);
    }
    size
}

/// Reads `reader` into `dst`, refusing more than `limit` bytes. An empty `dst`
/// grows as [`buffer_for`] says.
pub(crate) fn read_limited(
    mut reader: impl Read,
    dst: &mut Vec<u8>,
    limit: usize,
) -> io::Result<()> {
    let most = limit.saturating_add(1);
    loop {
        let left = most.saturating_sub(dst.len());
        if dst.len() == dst.capacity() {
            let mut probe = [0; PROBE_BYTES];
            let probe = &mut probe[..PROBE_BYTES.min(left)];
            let read = match reader.read(probe) {
                Ok(0) => return Ok(()),
                Ok(read) => read,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if read > limit.saturating_sub(dst.len()) {
                return Err(over_limit(limit));
            }
            let larger = buffer_for(dst.len() + read, limit);
            dst.try_reserve_exact(larger - dst.len())?;
            dst.extend_from_slice(&probe[..read]);
        }
        let left = most - dst.len();
        let room = left.min(dst.capacity() - dst.len());
        if room == 0 {
            continue;
        }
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
        const FIRST: usize = LIMIT.div_ceil(256);
        for reserved in [0, 1, LIMIT + 1] {
            for len in [0, 1, FIRST, 70_000, LIMIT, LIMIT + 1, 3 * LIMIT] {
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
                if reserved == 0 && len <= LIMIT {
                    let want = if len == 0 { 0 } else { buffer_for(len, LIMIT) };
                    assert_eq!(dst.capacity(), want, "{len}");
                }
                if len == FIRST && reserved == 0 {
                    assert_eq!(dst.capacity(), len, "a buffer it fills doesn't grow");
                }
            }
        }
    }

    /// Each buffer is at most twice the one before, and no two are over one and a
    /// half limits.
    #[test]
    fn a_buffer_moves_within_one_and_a_half_limits() {
        for limit in [
            1,
            255,
            256,
            257,
            1000,
            65_536,
            65_537,
            100_000,
            16 << 20,
            17 << 20,
        ] {
            let mut size = buffer_for(0, limit);
            assert!(size <= 2 * FIRST_BYTES, "{limit}: {size} first");
            while size < limit {
                let larger = buffer_for(size + 1, limit);
                assert!(
                    larger > size && larger <= 2 * size,
                    "{limit}: {size} to {larger}"
                );
                assert!(
                    size + larger <= limit + limit.div_ceil(2),
                    "{limit}: {size}"
                );
                size = larger;
            }
            assert_eq!(size, limit);
        }
    }
}
