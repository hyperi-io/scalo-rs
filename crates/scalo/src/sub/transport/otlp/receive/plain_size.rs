// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/plain_size.rs
// Purpose:   What a compressed body says it needs before it is decompressed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io;

use crate::compression::Codec;

/// The size `body` says it has once decompressed, which can be a lie.
pub(super) fn named_size(codec: Codec, body: &[u8]) -> Option<usize> {
    match codec {
        // The size of its last part.
        Codec::Gzip => usize::try_from(u32::from_le_bytes(*body.last_chunk()?)).ok(),
        #[cfg(feature = "compression")]
        Codec::Zstd => zstd::bulk::Decompressor::upper_bound(body),
        _ => None,
    }
}

/// Whether `body`, which names `size`, is decompressed into one buffer of it.
/// zstd takes one in steps when it is far larger than the body.
pub(super) fn takes_one_buffer(codec: Codec, body: &[u8], size: usize) -> bool {
    match codec {
        #[cfg(feature = "compression")]
        Codec::Zstd => {
            size <= body
                .len()
                .saturating_mul(crate::compression::zstd_codec::RESERVE_PER_BYTE)
        }
        _ => {
            let _ = (body, size);
            true
        }
    }
}

/// The most a gzip decoder takes: its read buffer and its own state.
const GZIP_BYTES: usize = 80 * 1024;
/// The most it takes for a header's three fields, of 64 KiB each, one of which
/// has just moved.
const GZIP_HEADER_BYTES: usize = 256 * 1024;

/// What the decoder of a body needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DecoderNeeds {
    /// The bytes it takes beside the text.
    pub bytes: usize,
    /// The least limit under which it takes the window the body names.
    pub limit: usize,
}

/// What the decoder of `body` needs, with the text held to `limit`.
///
/// # Errors
///
/// `InvalidData` for a zstd format from before 1.0, whose decoders take a window
/// no limit holds.
#[cfg_attr(
    not(feature = "compression"),
    allow(clippy::unnecessary_wraps, reason = "gzip takes no window")
)]
pub(super) fn decoder_needs(codec: Codec, body: &[u8], limit: usize) -> io::Result<DecoderNeeds> {
    match codec {
        #[cfg(feature = "compression")]
        Codec::Zstd => frames::decoder_needs(body, limit),
        _ => {
            let _ = limit;
            // A field is in the body, and its buffer doubles.
            let header = body.len().saturating_mul(2).min(GZIP_HEADER_BYTES);
            let bytes = GZIP_BYTES + header;
            Ok(DecoderNeeds { bytes, limit: 0 })
        }
    }
}

#[cfg(feature = "compression")]
mod frames {
    use std::io;

    use zstd::zstd_safe::{find_frame_compressed_size, get_frame_content_size};

    use super::DecoderNeeds;
    use crate::compression::zstd_codec::largest_window;

    /// The largest block zstd has. A decoder keeps one, and two past its window.
    const BLOCK_BYTES: usize = 128 * 1024;
    /// The decoder itself.
    const STATE_BYTES: usize = 192 * 1024;

    pub(super) fn decoder_needs(mut body: &[u8], limit: usize) -> io::Result<DecoderNeeds> {
        let (mut most, mut block, mut widest) = (0, 0, 0);
        while !body.is_empty() {
            let (named, content) = window(body)?;
            widest = widest.max(named);
            most = most.max(named.min(content));
            // Its content is no limit for a block.
            block = block.max(named.min(BLOCK_BYTES));
            // Nothing is read past a frame that is cut off or damaged.
            let Ok(frame) = find_frame_compressed_size(body) else {
                break;
            };
            body = body.get(frame.max(1)..).unwrap_or_default();
        }
        let window = most.min(largest_window(limit));
        Ok(DecoderNeeds {
            bytes: window + 2 * window.min(BLOCK_BYTES) + block + STATE_BYTES,
            // zstd looks at the window that is named, not at what is kept of it.
            limit: if widest > largest_window(0) {
                widest
            } else {
                0
            },
        })
    }

    /// The window and the content that the frame at the start of `body` names.
    fn window(body: &[u8]) -> io::Result<(usize, usize)> {
        let Some((magic, header)) = body.split_first_chunk() else {
            return Ok((0, 0));
        };
        match u32::from_le_bytes(*magic) {
            0xFD2F_B528 => {}
            // One to skip.
            0x184D_2A50..=0x184D_2A5F => return Ok((0, 0)),
            _ => {
                let what = "not a zstd frame, or one from before 1.0";
                return Err(io::Error::new(io::ErrorKind::InvalidData, what));
            }
        }
        let content = get_frame_content_size(body).ok().flatten();
        let content = content.map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
        // A frame of one segment has its content for a window, and names none.
        let named = match header {
            [flags, window, ..] if flags & 0x20 == 0 => {
                let base = 1_u64 << (10 + (window >> 3));
                let named = base + base / 8 * u64::from(window & 7);
                usize::try_from(named).unwrap_or(usize::MAX)
            }
            _ => content,
        };
        Ok((named, content))
    }

    #[cfg(test)]
    mod tests {
        use std::io::Write as _;

        use zstd::zstd_safe::{DCtx, DParameter, InBuffer, OutBuffer};

        use super::*;

        const LIMIT: usize = 16 << 20;

        /// `len` bytes as one frame, with no size in it unless `is_sized`.
        fn frame(len: usize, window_log: u32, is_sized: bool) -> Vec<u8> {
            let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).unwrap();
            encoder.window_log(window_log).unwrap();
            if is_sized {
                encoder.set_pledged_src_size(Some(len as u64)).unwrap();
            }
            encoder.include_contentsize(is_sized).unwrap();
            encoder.write_all(&vec![b'x'; len]).unwrap();
            encoder.finish().unwrap()
        }

        /// What zstd's own decoder has after it read `body` through a small buffer.
        fn taken(body: &[u8]) -> usize {
            let mut decoder = DCtx::create();
            let most = largest_window(LIMIT).ilog2();
            decoder
                .set_parameter(DParameter::WindowLogMax(most))
                .unwrap();
            let mut input = InBuffer::around(body);
            let mut text = vec![0; 1000];
            while input.pos() < body.len() {
                let mut output = OutBuffer::around(&mut text[..]);
                if decoder.decompress_stream(&mut output, &mut input).is_err() {
                    break;
                }
            }
            decoder.sizeof()
        }

        #[test]
        fn a_decoder_takes_no_more_than_was_said() {
            let small = frame(1000, 10, false);
            let skipped = [&[0x50, 0x2a, 0x4d, 0x18, 2, 0, 0, 0, 9, 9][..], &small].concat();
            // 8 MiB and no content.
            let empty = vec![0x28, 0xb5, 0x2f, 0xfd, 0, 0x68, 1, 0, 0];
            // 8 MiB and 1300 times one byte.
            let short = vec![
                0x28, 0xb5, 0x2f, 0xfd, 0x40, 0x68, 0x14, 4, 0xa3, 0x28, 0, b'x',
            ];
            let cases = [
                ("small", small.clone(), 1 << 10),
                ("a content under its window", frame(1000, 23, true), 1000),
                ("a block over its content", short, 1300),
                ("8 MiB window", frame(9 << 20, 23, false), 8 << 20),
                ("16 MiB window", frame(17 << 20, 24, false), 16 << 20),
                (
                    "a window over the limit",
                    frame(33 << 20, 25, false),
                    16 << 20,
                ),
                ("a window for no content", empty.clone(), 8 << 20),
                (
                    "a larger one behind",
                    [small, empty.clone()].concat(),
                    8 << 20,
                ),
                ("one to skip first", skipped, 1 << 10),
                ("cut off", empty[..7].to_vec(), 8 << 20),
                ("only a magic number", empty[..4].to_vec(), 0),
            ];
            for (name, body, window) in cases {
                let said = decoder_needs(&body, LIMIT).unwrap().bytes;
                let block = match name {
                    "a block over its content" => BLOCK_BYTES,
                    _ => window.min(BLOCK_BYTES),
                };
                let blocks = 2 * window.min(BLOCK_BYTES) + block;
                if name != "only a magic number" {
                    assert_eq!(said, window + blocks + STATE_BYTES, "{name}");
                }
                let taken = taken(&body);
                assert!(taken <= said, "{name}: {taken} taken, {said} said");
            }
        }

        #[test]
        fn a_window_past_8_mib_names_the_limit_it_takes() {
            for (window, limit) in [(0x68, 0), (0x69, 9 << 20), (0x70, 16 << 20)] {
                for body in [
                    vec![0x28, 0xb5, 0x2f, 0xfd, 0, window, 1, 0, 0],
                    vec![0x28, 0xb5, 0x2f, 0xfd, 0x40, window, 0, 0, 1, 0, 0],
                ] {
                    assert_eq!(decoder_needs(&body, LIMIT).unwrap().limit, limit);
                }
            }
        }

        #[test]
        fn a_format_from_before_1_0_is_no_zstd() {
            for first in [0x22_u8, 0x25, 0x27, 0x1e] {
                let body = [first, 0xb5, 0x2f, 0xfd, 0, 0x68, 1, 0, 0];
                let error = decoder_needs(&body, LIMIT).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{first:x}");
            }
        }
    }
}
