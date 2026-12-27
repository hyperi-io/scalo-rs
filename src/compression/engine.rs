// Project:   scalo
// File:      src/compression/engine.rs
// Purpose:   Block compressor and stream encoder/decoder over every codec
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The engines: [`Compressor`] for blocks, [`Encoder`] and [`Decoder`] for streams.

use std::io::{self, Read, Write};
use std::sync::{Mutex, PoisonError};

use super::{Codec, Compression, CompressionError, gzip_codec, lz4_codec, zstd_codec};

#[cfg(feature = "compression-snappy")]
use super::snappy_codec;

/// Compresses and decompresses blocks, reusing its codec context between
/// calls, so a loop of blocks allocates nothing beyond what `dst` grows by.
///
/// ```
/// use scalo::compression::{Codec, Compression, Compressor};
///
/// let mut compressor = Compressor::new(Compression::new(Codec::Zstd))?;
/// let (mut packed, mut unpacked) = (Vec::new(), Vec::new());
/// compressor.compress_into(b"aaaaaaaaaaaaaaaaaaaaaaaa", &mut packed)?;
/// compressor.decompress_into(&packed, &mut unpacked, 1024)?;
/// assert_eq!(unpacked, b"aaaaaaaaaaaaaaaaaaaaaaaa");
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct Compressor {
    compression: Compression,
    state: State,
}

enum State {
    None,
    Zstd(zstd_codec::Block),
    Lz4(lz4_codec::Block),
    Gzip(gzip_codec::Block),
    #[cfg(feature = "compression-snappy")]
    Snappy(Box<snappy_codec::Block>),
}

impl Compressor {
    /// A compressor for `compression`.
    ///
    /// # Errors
    ///
    /// A level the codec does not take, or a codec this build lacks.
    pub fn new(compression: Compression) -> Result<Self, CompressionError> {
        let compression = compression.validate()?;
        let level = compression.effective_level().unwrap_or_default();
        let state = match compression.codec {
            Codec::None => State::None,
            Codec::Zstd => State::Zstd(zstd_codec::Block::new(level)),
            Codec::Lz4 => State::Lz4(lz4_codec::Block::default()),
            Codec::Gzip => State::Gzip(gzip_codec::Block::new(level)),
            #[cfg(feature = "compression-snappy")]
            Codec::Snappy => State::Snappy(Box::new(snappy_codec::Block::new())),
            #[cfg(not(feature = "compression-snappy"))]
            Codec::Snappy => return Err(not_compiled(Codec::Snappy)),
        };
        Ok(Self { compression, state })
    }

    /// The setting it runs.
    #[must_use]
    pub fn compression(&self) -> Compression {
        self.compression
    }

    /// Replaces `dst` with `src` compressed.
    ///
    /// # Errors
    ///
    /// The codec's own error, or a block too large for its format.
    pub fn compress_into(&mut self, src: &[u8], dst: &mut Vec<u8>) -> io::Result<()> {
        dst.clear();
        match &mut self.state {
            State::None => {
                dst.try_reserve(src.len())?;
                dst.extend_from_slice(src);
                Ok(())
            }
            State::Zstd(block) => block.compress_into(src, dst),
            State::Lz4(block) => block.compress_into(src, dst),
            State::Gzip(block) => block.compress_into(src, dst),
            #[cfg(feature = "compression-snappy")]
            State::Snappy(block) => block.compress_into(src, dst),
        }
    }

    /// Replaces `dst` with `src` decompressed, refusing more than `limit`
    /// bytes of output. An empty `src` decompresses to nothing, whatever the
    /// codec.
    ///
    /// # Errors
    ///
    /// `InvalidData` for bytes that are not this codec's block, and
    /// `FileTooLarge` for bytes that decompress past `limit`.
    pub fn decompress_into(
        &mut self,
        src: &[u8],
        dst: &mut Vec<u8>,
        limit: usize,
    ) -> io::Result<()> {
        dst.clear();
        if src.is_empty() {
            return Ok(());
        }
        match &mut self.state {
            State::None => {
                if src.len() > limit {
                    return Err(over_limit(limit));
                }
                dst.try_reserve(src.len())?;
                dst.extend_from_slice(src);
                Ok(())
            }
            State::Zstd(block) => block.decompress_into(src, dst, limit),
            State::Lz4(_) => lz4_codec::decompress_into(src, dst, limit),
            State::Gzip(_) => gzip_codec::decompress_into(src, dst, limit),
            #[cfg(feature = "compression-snappy")]
            State::Snappy(block) => block.decompress_into(src, dst, limit),
        }
    }
}

impl std::fmt::Debug for Compressor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Compressor")
            .field("compression", &self.compression)
            .finish_non_exhaustive()
    }
}

/// Compressors for callers that compress at the same time. Each call takes an
/// idle one, or makes one when every one is busy, and gives it back, so the
/// pool holds at most as many as were ever in use at once.
///
/// ```
/// use scalo::compression::{Codec, Compression, CompressorPool};
///
/// let pool = CompressorPool::new(Compression::new(Codec::Gzip))?;
/// let mut packed = Vec::new();
/// pool.compress_into(b"aaaaaaaaaaaaaaaaaaaaaaaa", &mut packed)?;
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
pub struct CompressorPool {
    compression: Compression,
    idle: Mutex<Vec<Compressor>>,
}

impl CompressorPool {
    /// A pool for `compression`, holding one idle compressor.
    ///
    /// # Errors
    ///
    /// As [`Compressor::new`].
    pub fn new(compression: Compression) -> Result<Self, CompressionError> {
        let first = Compressor::new(compression)?;
        Ok(Self {
            compression: first.compression(),
            idle: Mutex::new(vec![first]),
        })
    }

    /// The setting it runs.
    #[must_use]
    pub fn compression(&self) -> Compression {
        self.compression
    }

    /// [`Compressor::compress_into`] on an idle compressor.
    ///
    /// # Errors
    ///
    /// As [`Compressor::compress_into`].
    pub fn compress_into(&self, src: &[u8], dst: &mut Vec<u8>) -> io::Result<()> {
        self.with(|c| c.compress_into(src, dst))
    }

    /// [`Compressor::decompress_into`] on an idle compressor.
    ///
    /// # Errors
    ///
    /// As [`Compressor::decompress_into`].
    pub fn decompress_into(&self, src: &[u8], dst: &mut Vec<u8>, limit: usize) -> io::Result<()> {
        self.with(|c| c.decompress_into(src, dst, limit))
    }

    /// Idle compressors, for tests.
    #[cfg(test)]
    fn idle(&self) -> usize {
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }

    fn with(&self, run: impl FnOnce(&mut Compressor) -> io::Result<()>) -> io::Result<()> {
        let taken = self
            .idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop();
        let mut compressor = match taken {
            Some(compressor) => compressor,
            None => Compressor::new(self.compression).map_err(io::Error::other)?,
        };
        let result = run(&mut compressor);
        self.idle
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(compressor);
        result
    }
}

impl std::fmt::Debug for CompressorPool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompressorPool")
            .field("compression", &self.compression)
            .finish_non_exhaustive()
    }
}

impl Compression {
    /// `src` compressed in one call, with a context made for it.
    ///
    /// A loop of blocks holds a [`Compressor`] instead.
    ///
    /// # Errors
    ///
    /// As [`Compressor::new`] and [`Compressor::compress_into`].
    pub fn compress(self, src: &[u8]) -> io::Result<Vec<u8>> {
        let mut dst = Vec::new();
        Compressor::new(self)
            .map_err(io::Error::other)?
            .compress_into(src, &mut dst)?;
        Ok(dst)
    }

    /// `src` decompressed in one call, refusing more than `limit` bytes.
    ///
    /// # Errors
    ///
    /// As [`Compressor::new`] and [`Compressor::decompress_into`].
    pub fn decompress(self, src: &[u8], limit: usize) -> io::Result<Vec<u8>> {
        let mut dst = Vec::new();
        Compressor::new(self)
            .map_err(io::Error::other)?
            .decompress_into(src, &mut dst, limit)?;
        Ok(dst)
    }

    /// A stream that writes `inner` compressed, in the codec's framed format.
    /// Call [`Encoder::finish`] to write the trailer. LZ4 and zstd frames end
    /// with a content checksum, which a decoder checks.
    ///
    /// # Errors
    ///
    /// As [`Compressor::new`], or the codec failing to start.
    pub fn encoder<W: Write>(self, inner: W) -> io::Result<Encoder<W>> {
        let compression = self.validate().map_err(io::Error::other)?;
        let level = compression.effective_level().unwrap_or_default();
        Ok(Encoder(match compression.codec {
            Codec::None => EncoderKind::None(inner),
            Codec::Zstd => EncoderKind::Zstd(zstd_codec::encoder(inner, level)?),
            Codec::Lz4 => EncoderKind::Lz4(lz4_codec::encoder(inner)),
            Codec::Gzip => EncoderKind::Gzip(gzip_codec::encoder(inner, level)),
            #[cfg(feature = "compression-snappy")]
            Codec::Snappy => EncoderKind::Snappy(Box::new(snap::write::FrameEncoder::new(inner))),
            #[cfg(not(feature = "compression-snappy"))]
            Codec::Snappy => return Err(io::Error::other(not_compiled(Codec::Snappy))),
        }))
    }

    /// `src` decoded from the codec's framed format, as [`Encoder`] writes it,
    /// reading every appended frame and refusing more than `limit` bytes.
    /// [`Compression::decompress`] reads blocks, which for LZ4 and snappy are
    /// not this format.
    ///
    /// # Errors
    ///
    /// `FileTooLarge` for output past `limit`, and an error for bytes that are
    /// not whole frames of this codec, `UnexpectedEof` where the stream is cut
    /// short. Empty `src` decodes to nothing. A zstd frame is an error too when
    /// its window is past 8 MiB and past `limit` rounded up to a power of two,
    /// however little it decodes to.
    pub fn decode_limited(self, src: &[u8], limit: usize) -> io::Result<Vec<u8>> {
        if src.is_empty() {
            return Ok(Vec::new());
        }
        let mut dst = Vec::new();
        read_limited(self.decoder_within(src, limit)?, &mut dst, limit)?;
        Ok(dst)
    }

    /// A stream that reads `inner` decompressed, from the codec's framed
    /// format, through every appended frame to the end. Wrap it in
    /// [`Read::take`] to bound what untrusted input inflates to. That doesn't
    /// bound the up to 128 MiB a zstd frame can ask for as its window, which
    /// [`decode_limited`](Self::decode_limited) and
    /// [`decode_async`](Self::decode_async) do.
    ///
    /// # Errors
    ///
    /// A codec this build lacks, or the codec failing to start.
    pub fn decoder<R: Read>(self, inner: R) -> io::Result<Decoder<R>> {
        Ok(Decoder(match self.codec {
            Codec::None => DecoderKind::None(inner),
            Codec::Zstd => DecoderKind::Zstd(::zstd::stream::read::Decoder::new(inner)?),
            Codec::Lz4 => DecoderKind::Lz4(lz4_codec::Frames::new(inner)),
            Codec::Gzip => DecoderKind::Gzip(flate2::read::MultiGzDecoder::new(inner)),
            #[cfg(feature = "compression-snappy")]
            Codec::Snappy => DecoderKind::Snappy(snap::read::FrameDecoder::new(inner)),
            #[cfg(not(feature = "compression-snappy"))]
            Codec::Snappy => return Err(io::Error::other(not_compiled(Codec::Snappy))),
        }))
    }

    /// [`decoder`](Self::decoder), refusing a zstd window that `limit` bytes of
    /// output don't need, as [`decode_limited`](Self::decode_limited) does.
    pub(super) fn decoder_within<R: Read>(self, inner: R, limit: usize) -> io::Result<Decoder<R>> {
        if self.codec != Codec::Zstd {
            return self.decoder(inner);
        }
        let inner = zstd_codec::decoder(io::BufReader::new(inner), limit)?;
        Ok(Decoder(DecoderKind::Zstd(inner)))
    }
}

/// Writes compressed into an inner writer. [`finish`](Self::finish) writes
/// the trailer and returns the writer: dropping it unfinished leaves a
/// truncated stream.
pub struct Encoder<W: Write>(EncoderKind<W>);

enum EncoderKind<W: Write> {
    None(W),
    Zstd(::zstd::stream::write::Encoder<'static, W>),
    Lz4(lz4_flex::frame::FrameEncoder<W>),
    Gzip(flate2::write::GzEncoder<W>),
    #[cfg(feature = "compression-snappy")]
    Snappy(Box<snap::write::FrameEncoder<W>>),
}

impl<W: Write> Encoder<W> {
    /// Writes the trailer and returns the inner writer.
    ///
    /// # Errors
    ///
    /// The inner writer's error.
    pub fn finish(self) -> io::Result<W> {
        match self.0 {
            EncoderKind::None(w) => Ok(w),
            EncoderKind::Zstd(e) => e.finish(),
            EncoderKind::Lz4(e) => e.finish().map_err(io::Error::other),
            EncoderKind::Gzip(e) => e.finish(),
            #[cfg(feature = "compression-snappy")]
            EncoderKind::Snappy(e) => e
                .into_inner()
                .map_err(|e| io::Error::new(e.error().kind(), e.error().to_string())),
        }
    }
}

impl<W: Write> Write for Encoder<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.0 {
            EncoderKind::None(w) => w.write(buf),
            EncoderKind::Zstd(e) => e.write(buf),
            EncoderKind::Lz4(e) => e.write(buf),
            EncoderKind::Gzip(e) => e.write(buf),
            #[cfg(feature = "compression-snappy")]
            EncoderKind::Snappy(e) => e.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.0 {
            EncoderKind::None(w) => w.flush(),
            EncoderKind::Zstd(e) => e.flush(),
            EncoderKind::Lz4(e) => e.flush(),
            EncoderKind::Gzip(e) => e.flush(),
            #[cfg(feature = "compression-snappy")]
            EncoderKind::Snappy(e) => e.flush(),
        }
    }
}

/// Reads decompressed from an inner reader.
pub struct Decoder<R: Read>(DecoderKind<R>);

enum DecoderKind<R: Read> {
    None(R),
    Zstd(::zstd::stream::read::Decoder<'static, io::BufReader<R>>),
    Lz4(lz4_codec::Frames<R>),
    Gzip(flate2::read::MultiGzDecoder<R>),
    #[cfg(feature = "compression-snappy")]
    Snappy(snap::read::FrameDecoder<R>),
}

impl<R: Read> Read for Decoder<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.0 {
            DecoderKind::None(r) => r.read(buf),
            DecoderKind::Zstd(d) => d.read(buf),
            DecoderKind::Lz4(d) => d.read(buf),
            DecoderKind::Gzip(d) => d.read(buf),
            #[cfg(feature = "compression-snappy")]
            DecoderKind::Snappy(d) => d.read(buf),
        }
    }
}

/// The error for output past a decompression limit, `FileTooLarge` so a
/// caller can tell it from bytes that are not the codec's.
pub(super) fn over_limit(limit: usize) -> io::Error {
    io::Error::new(
        io::ErrorKind::FileTooLarge,
        format!("decompressed past the {limit}-byte limit"),
    )
}

/// A codec error as `InvalidData`.
pub(super) fn invalid(e: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e.to_string())
}

/// Reads `reader` into `dst`, refusing more than `limit` bytes.
pub(super) fn read_limited(reader: impl Read, dst: &mut Vec<u8>, limit: usize) -> io::Result<()> {
    let cap = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    reader.take(cap).read_to_end(dst)?;
    if dst.len() > limit {
        return Err(over_limit(limit));
    }
    Ok(())
}

#[cfg(not(feature = "compression-snappy"))]
fn not_compiled(codec: Codec) -> CompressionError {
    CompressionError::NotCompiled {
        surface: "compression",
        codec,
        feature: codec.feature().unwrap_or("compression"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compiled() -> Vec<Codec> {
        Codec::ALL.into_iter().filter(|c| c.is_compiled()).collect()
    }

    fn sample() -> Vec<u8> {
        br#"{"host":"web-01","level":"info","msg":"GET /index.html 200"}"#.repeat(64)
    }

    /// Bytes no codec shrinks (xorshift output), so gzip outgrows its first
    /// reservation.
    fn incompressible(len: usize) -> Vec<u8> {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        (0..len)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    }

    /// Block and stream round trips, for every compiled codec and level edge,
    /// with one reused compressor across sizes.
    #[test]
    fn every_codec_round_trips_block_and_stream() {
        let data = sample();
        for codec in compiled() {
            let levels: Vec<Option<i32>> = match codec.levels() {
                Some(range) => vec![None, Some(*range.start()), Some(*range.end())],
                None => vec![None],
            };
            for level in levels {
                let compression = Compression { codec, level };
                let mut compressor = Compressor::new(compression).unwrap();
                let (mut packed, mut unpacked) = (Vec::new(), Vec::new());
                let noise = incompressible(70_000);
                for input in [&b""[..], b"x", &data[..], &noise[..], &data[..10]] {
                    compressor.compress_into(input, &mut packed).unwrap();
                    compressor
                        .decompress_into(&packed, &mut unpacked, input.len())
                        .unwrap();
                    assert_eq!(unpacked, input, "{compression} block");
                }
                if codec != Codec::None {
                    compressor.compress_into(&data, &mut packed).unwrap();
                    assert!(packed.len() < data.len() / 4, "{compression} shrinks");
                }

                let mut encoder = compression.encoder(Vec::new()).unwrap();
                encoder.write_all(&data).unwrap();
                let framed = encoder.finish().unwrap();
                let mut read = Vec::new();
                compression
                    .decoder(&framed[..])
                    .unwrap()
                    .read_to_end(&mut read)
                    .unwrap();
                assert_eq!(read, data, "{compression} stream");
            }
        }
    }

    /// The one-shot forms, and zstd and gzip blocks reading as their streams.
    #[test]
    fn one_shot_and_block_stream_agree() {
        let data = sample();
        for codec in [Codec::Zstd, Codec::Gzip] {
            let packed = Compression::new(codec).compress(&data).unwrap();
            let mut read = Vec::new();
            Compression::new(codec)
                .decoder(&packed[..])
                .unwrap()
                .read_to_end(&mut read)
                .unwrap();
            assert_eq!(read, data, "{codec}");
            assert_eq!(
                Compression::new(codec)
                    .decompress(&packed, data.len())
                    .unwrap(),
                data,
                "{codec}"
            );
        }
        let mut gz = Vec::new();
        flate2::read::GzDecoder::new(&Compression::new(Codec::Gzip).compress(&data).unwrap()[..])
            .read_to_end(&mut gz)
            .unwrap();
        assert_eq!(gz, data, "flate2 reads our gzip block");
    }

    /// Yields one byte a read, so a frame boundary falls between reads.
    struct Trickle<'a>(&'a [u8]);

    impl Read for Trickle<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let Some((&first, rest)) = self.0.split_first() else {
                return Ok(0);
            };
            let Some(slot) = buf.first_mut() else {
                return Ok(0);
            };
            *slot = first;
            self.0 = rest;
            Ok(1)
        }
    }

    /// `plain` as one finished stream, the frame a flush writes.
    fn frame(compression: Compression, plain: &[u8]) -> Vec<u8> {
        let mut encoder = compression.encoder(Vec::new()).unwrap();
        encoder.write_all(plain).unwrap();
        encoder.finish().unwrap()
    }

    /// Frames appended one after another, as an object flushed several times
    /// holds them, read back as the inputs joined, with an empty frame between.
    #[test]
    fn a_stream_decoder_reads_every_appended_frame() {
        let (first, last) = (sample(), b"the last frame".to_vec());
        let expected = [&first[..], &last[..]].concat();
        for codec in compiled() {
            let compression = Compression::new(codec);
            let object = [
                frame(compression, &first),
                frame(compression, b""),
                frame(compression, &last),
            ]
            .concat();

            let mut whole = Vec::new();
            compression
                .decoder(&object[..])
                .unwrap()
                .read_to_end(&mut whole)
                .unwrap();
            assert!(
                whole == expected,
                "{codec} whole reads: {} of {} bytes",
                whole.len(),
                expected.len()
            );

            let mut trickled = Vec::new();
            compression
                .decoder(Trickle(&object))
                .unwrap()
                .read_to_end(&mut trickled)
                .unwrap();
            assert!(
                trickled == expected,
                "{codec} one-byte reads: {} of {} bytes",
                trickled.len(),
                expected.len()
            );
        }
    }

    /// What `decode_limited` must do with one input.
    enum Want {
        Whole,
        Nothing,
        Kind(io::ErrorKind),
        AnyError,
        Anything,
    }

    /// Two appended frames cut, corrupted and inflated: each case ends in the
    /// error pinned for it, and no output passes its limit or panics.
    #[test]
    fn decode_limited_bounds_hostile_streams() {
        use io::ErrorKind::{FileTooLarge, UnexpectedEof};

        let (first, last) = (sample(), b"the last frame".to_vec());
        let expected = [&first[..], &last[..]].concat();
        let bomb = vec![0; 4 << 20];
        for codec in compiled() {
            let compression = Compression::new(codec);
            let object = [frame(compression, &first), frame(compression, &last)].concat();
            let mid = object.len() / 2;
            let (mut flipped, mut bad_header) = (object.clone(), object.clone());
            bad_header[0] ^= 0xff;
            // The last frame's text sits in the stream whole, so a flip in it
            // changes the output without breaking the frame, unless a checksum
            // catches it.
            let checked = matches!(codec, Codec::Lz4 | Codec::Zstd);
            let payload = object.windows(last.len()).position(|w| w == last);
            assert!(
                payload.is_some() || !checked,
                "{codec} stores the last frame's text"
            );
            flipped[payload.map_or(mid, |at| at + 3)] ^= 0xff;
            // `none` passes bytes through, so none of these is malformed to it.
            let framed = codec != Codec::None;
            let cut = || {
                if framed {
                    Want::Kind(UnexpectedEof)
                } else {
                    Want::Anything
                }
            };
            let broken = || {
                if framed {
                    Want::AnyError
                } else {
                    Want::Anything
                }
            };
            let cases: [(&str, &[u8], usize, Want); 11] = [
                ("whole", &object, expected.len(), Want::Whole),
                (
                    "one byte over",
                    &object,
                    expected.len() - 1,
                    Want::Kind(FileTooLarge),
                ),
                ("empty", &[], 1 << 20, Want::Nothing),
                ("cut in the first frame", &object[..1], 1 << 20, cut()),
                ("cut at half", &object[..mid], 1 << 20, cut()),
                (
                    "cut in the last frame",
                    &object[..object.len() - 5],
                    1 << 20,
                    cut(),
                ),
                (
                    "flipped payload byte",
                    &flipped,
                    1 << 20,
                    if checked {
                        Want::AnyError
                    } else {
                        Want::Anything
                    },
                ),
                ("flipped header", &bad_header, 1 << 20, broken()),
                (
                    "trailing zeros",
                    &[&object[..], &[0u8; 4][..]].concat(),
                    1 << 20,
                    Want::Anything,
                ),
                ("noise", &incompressible(300), 1 << 20, broken()),
                (
                    "inflates 64 times the limit",
                    &frame(compression, &bomb),
                    64 << 10,
                    Want::Kind(FileTooLarge),
                ),
            ];
            for (name, input, limit, want) in cases {
                let result = compression.decode_limited(input, limit);
                let met = match (&want, &result) {
                    (Want::Whole, Ok(got)) => *got == expected,
                    (Want::Nothing, Ok(got)) => got.is_empty(),
                    (Want::Kind(kind), Err(e)) => e.kind() == *kind,
                    (Want::AnyError, result) => result.is_err(),
                    (Want::Anything, _) => true,
                    _ => false,
                };
                let outcome = result.as_ref().map(Vec::len);
                assert!(met, "{codec} {name}: {outcome:?}");
                if let Ok(got) = &result {
                    assert!(
                        got.len() <= limit,
                        "{codec} {name}: {} past {limit}",
                        got.len()
                    );
                }
            }

            // Snappy has no end marker, so a cut on a chunk boundary is a
            // shorter stream.
            if matches!(codec, Codec::Lz4 | Codec::Zstd | Codec::Gzip) {
                let boundary = frame(compression, &first).len();
                for n in 1..object.len() {
                    let result = compression.decode_limited(&object[..n], 1 << 20);
                    if n == boundary {
                        assert_eq!(result.unwrap(), first, "{codec} whole first frame");
                    } else {
                        let kind = result.as_ref().err().map(io::Error::kind);
                        let outcome = result.map(|got| got.len());
                        assert_eq!(kind, Some(UnexpectedEof), "{codec} cut at {n}: {outcome:?}");
                    }
                }
            }

            let unchecked = match codec {
                Codec::Lz4 => {
                    let mut encoder = lz4_flex::frame::FrameEncoder::new(Vec::new());
                    encoder.write_all(&first).unwrap();
                    Some(encoder.finish().unwrap())
                }
                Codec::Zstd => Some(::zstd::stream::encode_all(&first[..], 0).unwrap()),
                _ => None,
            };
            // Byte 4 of an lz4 or zstd frame holds the flags, and bit 2 is the
            // content checksum.
            if let Some(old) = unchecked {
                assert_ne!(frame(compression, &first)[4] & 0b100, 0, "{codec} checksum");
                assert_eq!(old[4] & 0b100, 0, "{codec} old frame");
                assert_eq!(
                    compression.decode_limited(&old, 1 << 20).unwrap(),
                    first,
                    "{codec} frame without a checksum"
                );
            }
        }
    }

    /// 9 bytes of zstd can name any window, which is allocated whole. One past
    /// both the limit and 8 MiB is refused, by the block and the stream reader.
    #[test]
    fn a_zstd_window_past_the_limit_is_refused() {
        // Magic, no content size, a window of 2^(10 + log) and an empty last block.
        let frame = |log: u8| [0x28, 0xB5, 0x2F, 0xFD, 0, (log - 10) << 3, 1, 0, 0];
        let zstd = Compression::new(Codec::Zstd);
        for (log, limit, reads) in [
            (23, 1 << 20, true),
            (24, 1 << 20, false),
            (27, 1 << 20, false),
            (24, (8 << 20) + 1, true),
            (27, 128 << 20, true),
            (27, usize::MAX, true),
        ] {
            let frame = frame(log);
            let mut out = Vec::new();
            let block = Compressor::new(zstd)
                .unwrap()
                .decompress_into(&frame, &mut out, limit);
            assert_eq!(block.is_ok(), reads, "2^{log} under {limit}: {block:?}");
            let stream = zstd.decode_limited(&frame, limit);
            assert_eq!(stream.is_ok(), reads, "2^{log} under {limit}: {stream:?}");
        }
        for level in [19, 20, 22] {
            let mut stream = zstd.with_level(level).encoder(Vec::new()).unwrap();
            stream.write_all(b"small").unwrap();
            let read = zstd.decode_limited(&stream.finish().unwrap(), 5);
            assert_eq!(read.unwrap(), b"small", "level {level}");
        }
    }

    /// Output past the limit, bytes of the wrong codec and a cut block are
    /// refused, and empty input is empty output.
    #[test]
    fn limit_and_garbage_are_refused() {
        let data = sample();
        for codec in compiled() {
            let mut compressor = Compressor::new(Compression::new(codec)).unwrap();
            let (mut packed, mut unpacked) = (Vec::new(), Vec::new());
            compressor.compress_into(&data, &mut packed).unwrap();
            let err = compressor
                .decompress_into(&packed, &mut unpacked, data.len() - 1)
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::FileTooLarge, "{codec}: {err}");
            unpacked.extend_from_slice(b"stale");
            compressor
                .decompress_into(&[], &mut unpacked, 1 << 20)
                .unwrap();
            assert!(unpacked.is_empty(), "{codec} empty input");
            if codec != Codec::None {
                assert!(
                    compressor
                        .decompress_into(b"\x00not a block at all", &mut unpacked, 1 << 20)
                        .is_err(),
                    "{codec}"
                );
                assert!(
                    compressor
                        .decompress_into(&packed[..packed.len() - 1], &mut unpacked, 1 << 20)
                        .is_err(),
                    "{codec} cut"
                );
            }
            if codec == Codec::Lz4 {
                let framed = frame(Compression::new(codec), &data);
                for limit in [64, 1 << 20] {
                    let err = compressor
                        .decompress_into(&framed, &mut unpacked, limit)
                        .unwrap_err();
                    assert_eq!(
                        err.kind(),
                        io::ErrorKind::InvalidData,
                        "lz4 frame under {limit}: {err}"
                    );
                }
            }
        }
    }

    /// Overlapping callers each get a compressor, and the pool keeps them all
    /// for the next calls rather than making one per call.
    #[test]
    fn a_pool_reuses_compressors_across_overlapping_calls() {
        let pool = CompressorPool::new(Compression::new(Codec::Gzip)).unwrap();
        let data = sample();
        let mut packed = Vec::new();
        pool.with(|outer| {
            pool.compress_into(&data, &mut packed).unwrap();
            outer.compress_into(&data, &mut Vec::new())
        })
        .unwrap();
        assert_eq!(pool.idle(), 2, "the overlapping call's compressor is kept");
        for _ in 0..5 {
            pool.compress_into(&data, &mut packed).unwrap();
        }
        assert_eq!(pool.idle(), 2, "serial calls make none");
        let mut unpacked = Vec::new();
        pool.decompress_into(&packed, &mut unpacked, data.len())
            .unwrap();
        assert_eq!(unpacked, data);
        assert!(CompressorPool::new(Compression::new(Codec::Gzip).with_level(0)).is_err());
    }

    #[test]
    fn an_invalid_setting_builds_nothing() {
        assert!(Compressor::new(Compression::new(Codec::Zstd).with_level(40)).is_err());
        assert!(
            Compression::new(Codec::Lz4)
                .with_level(2)
                .encoder(Vec::new())
                .is_err()
        );
        let snappy = Compressor::new(Compression::new(Codec::Snappy));
        assert_eq!(snappy.is_ok(), cfg!(feature = "compression-snappy"));
    }
}
