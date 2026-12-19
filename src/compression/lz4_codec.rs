// Project:   scalo
// File:      src/compression/lz4_codec.rs
// Purpose:   LZ4 blocks with a 4-byte length in front, and a writer and reader for frames
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io::{self, BufRead, BufReader, Read, Write};

use lz4_flex::block;
use lz4_flex::frame::{FrameDecoder, FrameEncoder, FrameInfo};

use super::engine::{invalid, over_limit};

/// Bytes of the little-endian length `lz4_flex::compress_prepend_size` writes.
const LEN: usize = 4;

/// The first four bytes of an LZ4 frame, `0x184D2204` little-endian.
const FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];

/// The hash table, kept between blocks.
#[derive(Default)]
pub(super) struct Block {
    table: block::CompressTable,
}

impl Block {
    /// The format of `lz4_flex::compress_prepend_size`.
    pub(super) fn compress_into(&mut self, src: &[u8], dst: &mut Vec<u8>) -> io::Result<()> {
        let len = u32::try_from(src.len())
            .map_err(|_| io::Error::other("an lz4 block holds at most 4 GiB"))?;
        let bound = LEN + block::get_maximum_output_size(src.len());
        dst.try_reserve(bound).map_err(io::Error::other)?;
        dst.extend_from_slice(&len.to_le_bytes());
        dst.resize(bound, 0);
        let written = block::compress_into_with_table(src, &mut dst[LEN..], &mut self.table)
            .map_err(io::Error::other)?;
        dst.truncate(LEN + written);
        Ok(())
    }
}

/// A block [`Block::compress_into`] wrote. Decompression keeps no state.
pub(super) fn decompress_into(src: &[u8], dst: &mut Vec<u8>, limit: usize) -> io::Result<()> {
    // A frame's magic reads as a 407 MB length, so a smaller limit would report `FileTooLarge`.
    if src.starts_with(&FRAME_MAGIC) {
        return Err(invalid("an lz4 frame, where a block was expected"));
    }
    let (size, body) = block::uncompressed_size(src).map_err(invalid)?;
    if size > limit {
        return Err(over_limit(limit));
    }
    // LZ4 expands at most 255 to 1, so a larger claim is not an LZ4 block,
    // and is refused before `dst` is zero-filled to it.
    if size > body.len().saturating_mul(255).saturating_add(16) {
        return Err(invalid(format!(
            "lz4 block of {} bytes cannot hold the {size} its header says",
            body.len()
        )));
    }
    dst.try_reserve(size).map_err(io::Error::other)?;
    dst.resize(size, 0);
    let written = block::decompress_into(body, dst).map_err(invalid)?;
    if written != size {
        return Err(invalid(format!(
            "lz4 block holds {written} bytes, its header says {size}"
        )));
    }
    Ok(())
}

/// A frame writer whose frames end with an xxHash32 of their content.
pub(super) fn encoder<W: Write>(inner: W) -> FrameEncoder<W> {
    FrameEncoder::with_frame_info(FrameInfo::new().content_checksum(true), inner)
}

/// Reads every frame of the source. `FrameDecoder` reads 0 at the end of each
/// frame, which `read_to_end` takes for the end of the stream, so this reads
/// on while the source has bytes. It also reads 0 where the source ends at a
/// block boundary or inside a block header, so [`Source`] notes that read and
/// a stream cut short is `UnexpectedEof`.
pub(super) struct Frames<R: Read>(FrameDecoder<Source<R>>);

impl<R: Read> Frames<R> {
    pub(super) fn new(inner: R) -> Self {
        Self(FrameDecoder::new(Source {
            inner: BufReader::new(inner),
            in_frame: false,
            ran_dry: false,
        }))
    }
}

impl<R: Read> Read for Frames<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        loop {
            let read = self.0.read(buf)?;
            if read > 0 {
                return Ok(read);
            }
            let source = self.0.get_mut();
            let more = !source.inner.fill_buf()?.is_empty();
            if !more && source.in_frame && source.ran_dry {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "the lz4 stream ends inside a frame",
                ));
            }
            source.in_frame = false;
            if !more {
                return Ok(0);
            }
        }
    }
}

/// The input of [`Frames`], which notes what the decoder does to it.
struct Source<R> {
    inner: BufReader<R>,
    /// The decoder has read bytes since the last frame it finished.
    in_frame: bool,
    /// The decoder asked for bytes and the input had none.
    ran_dry: bool,
}

impl<R: Read> Read for Source<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let read = self.inner.read(buf)?;
        if read > 0 {
            self.in_frame = true;
        } else if !buf.is_empty() {
            self.ran_dry = true;
        }
        Ok(read)
    }
}
