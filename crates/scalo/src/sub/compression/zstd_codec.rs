// Project:   scalo
// File:      crates/scalo/src/sub/compression/zstd_codec.rs
// Purpose:   Zstandard blocks with a reused context, and the stream encoder
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io::{self, Write};

use ::zstd::bulk;

use super::engine::invalid;
use super::limited::{over_limit, read_limited};

/// Decoded bytes per input byte a frame's size claim may reserve up front.
/// A frame claiming more is streamed, so its buffer grows with what it decodes.
pub(crate) const RESERVE_PER_BYTE: usize = 64;

/// A level and the contexts, each made on first use.
pub(super) struct Block {
    level: i32,
    compressor: Option<bulk::Compressor<'static>>,
    decompressor: Option<bulk::Decompressor<'static>>,
}

impl Block {
    pub(super) fn new(level: i32) -> Self {
        Self {
            level,
            compressor: None,
            decompressor: None,
        }
    }

    pub(super) fn compress_into(&mut self, src: &[u8], dst: &mut Vec<u8>) -> io::Result<()> {
        let compressor = match &mut self.compressor {
            Some(compressor) => compressor,
            empty => empty.insert(bulk::Compressor::new(self.level)?),
        };
        dst.try_reserve(::zstd::zstd_safe::compress_bound(src.len()))?;
        compressor.compress_to_buffer(src, dst).map(drop)
    }

    /// A frame that records its size, within [`RESERVE_PER_BYTE`] of its
    /// input, is read in one call into a buffer of that size. Any other is
    /// streamed.
    pub(super) fn decompress_into(
        &mut self,
        src: &[u8],
        dst: &mut Vec<u8>,
        limit: usize,
    ) -> io::Result<()> {
        let size = bulk::Decompressor::upper_bound(src);
        if size.is_some_and(|size| size > limit) {
            return Err(over_limit(limit));
        }
        let Some(size) = size.filter(|&size| size <= src.len().saturating_mul(RESERVE_PER_BYTE))
        else {
            return read_limited(decoder(src, limit)?, dst, limit);
        };
        let decompressor = match &mut self.decompressor {
            Some(decompressor) => decompressor,
            empty => empty.insert(bulk::Decompressor::new()?),
        };
        dst.try_reserve(size)?;
        decompressor
            .decompress_to_buffer(src, dst)
            .map(drop)
            .map_err(invalid)
    }
}

/// The window RFC 8878 asks every decoder to support, and the largest zstd
/// takes unless told otherwise.
const WINDOWS: std::ops::RangeInclusive<usize> = 8 << 20..=128 << 20;

/// A stream reader of `src` that refuses a window past both `limit` and
/// 8 MiB. zstd allocates the window a frame names in one piece, and 9 bytes
/// of input can name 128 MiB.
pub(super) fn decoder<R: io::BufRead>(
    src: R,
    limit: usize,
) -> io::Result<::zstd::stream::read::Decoder<'static, R>> {
    let mut decoder = ::zstd::stream::read::Decoder::with_buffer(src)?;
    decoder.window_log_max(largest_window(limit).ilog2())?;
    Ok(decoder)
}

/// The largest window a [`decoder`] with this limit takes.
pub(crate) fn largest_window(limit: usize) -> usize {
    let window = limit.clamp(*WINDOWS.start(), *WINDOWS.end());
    window.next_power_of_two()
}

/// A zstd stream writer at `level` whose frames end with a content checksum.
pub(super) fn encoder<W: Write>(
    inner: W,
    level: i32,
) -> io::Result<::zstd::stream::write::Encoder<'static, W>> {
    let mut encoder = ::zstd::stream::write::Encoder::new(inner, level)?;
    encoder.include_checksum(true)?;
    // Above 19 a level's own window is past what `decoder` takes under any limit.
    if level > 19 {
        encoder.window_log(WINDOWS.start().ilog2())?;
    }
    Ok(encoder)
}
