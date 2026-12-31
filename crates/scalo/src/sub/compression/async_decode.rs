// Project:   scalo
// File:      crates/scalo/src/sub/compression/async_decode.rs
// Purpose:   An async reader that sniffs the codec and decodes with the checked decoders
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! [`sniff_decode`] and [`Compression::decode_async`]: an [`AsyncRead`] over a
//! compressed [`AsyncRead`], decoded on a blocking thread by the same
//! [`Decoder`](super::Decoder) the sync callers use, so a cut frame and a bad
//! content checksum fail the same way.

use std::io::{self, Read};
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio::runtime::Handle;
use tokio::sync::mpsc;

use super::limited::over_limit;
use super::{Codec, Compression, MAGICS};

/// Bytes the decoder thread sends at a time.
const CHUNK: usize = 64 * 1024;

/// Chunks the decoder thread may run ahead of the reader.
const QUEUED: usize = 4;

/// The longest magic number, snappy's stream identifier.
const SNIFF: usize = 10;

type Chunk = io::Result<Vec<u8>>;

/// Decompressed bytes, read as the blocking decoder produces them.
///
/// An error from the decoder (a cut frame, a bad checksum, output past the
/// limit) comes out of `read` after the bytes decoded before it. Dropping the
/// reader stops the decoder at its next chunk, though a read of the source
/// already in flight holds its blocking thread until it returns.
#[derive(Debug)]
pub struct AsyncDecoder {
    chunks: mpsc::Receiver<Chunk>,
    pending: Vec<u8>,
    taken: usize,
    ended: bool,
}

impl AsyncRead for AsyncDecoder {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            if this.taken < this.pending.len() {
                let end = this.pending.len().min(this.taken + buf.remaining());
                buf.put_slice(&this.pending[this.taken..end]);
                this.taken = end;
                return Poll::Ready(Ok(()));
            }
            if this.ended {
                return Poll::Ready(Ok(()));
            }
            match this.chunks.poll_recv(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Ok(chunk))) if chunk.is_empty() => this.ended = true,
                Poll::Ready(Some(Ok(chunk))) => {
                    this.pending = chunk;
                    this.taken = 0;
                }
                Poll::Ready(Some(Err(e))) => {
                    this.ended = true;
                    return Poll::Ready(Err(e));
                }
                Poll::Ready(None) => {
                    this.ended = true;
                    return Poll::Ready(Err(io::Error::other(
                        "the decoder stopped before the end of the stream",
                    )));
                }
            }
        }
    }
}

/// An async source read from a blocking thread.
struct Bridge<R> {
    source: R,
    runtime: Handle,
}

impl<R: AsyncRead + Unpin> Read for Bridge<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.runtime.block_on(self.source.read(buf))
    }
}

impl Compression {
    /// `source` decoded from the codec's framed format, as
    /// [`decoder`](Self::decoder) reads it, on a blocking thread of the current
    /// Tokio runtime. Output past `limit` bytes is `FileTooLarge`, and a zstd
    /// window past it is refused as [`decode_limited`](Self::decode_limited)
    /// refuses one.
    ///
    /// # Errors
    ///
    /// No Tokio runtime to run the decoder on. A codec this build lacks, and
    /// errors in the stream, come out of the reader.
    pub fn decode_async<R>(self, source: R, limit: usize) -> io::Result<AsyncDecoder>
    where
        R: AsyncRead + Send + Unpin + 'static,
    {
        let runtime = Handle::try_current().map_err(io::Error::other)?;
        let bridge = Bridge {
            source,
            runtime: runtime.clone(),
        };
        let (sender, chunks) = mpsc::channel(QUEUED);
        runtime.spawn_blocking(move || {
            // Built here because a decoder may read its source as it starts.
            let last = self
                .decoder_within(bridge, limit)
                .and_then(|mut decoder| pump(&mut decoder, limit, &sender))
                .map(|()| Vec::new());
            // A reader already dropped has no one to tell.
            let _ = sender.blocking_send(last);
        });
        Ok(AsyncDecoder {
            chunks,
            pending: Vec::new(),
            taken: 0,
            ended: false,
        })
    }
}

/// Sends what `decoder` reads, a chunk at a time, until its end, the limit or
/// a dropped reader.
fn pump(decoder: &mut impl Read, limit: usize, sender: &mpsc::Sender<Chunk>) -> io::Result<()> {
    let mut buf = vec![0_u8; CHUNK];
    let mut total = 0_usize;
    loop {
        let read = decoder.read(&mut buf)?;
        if read == 0 {
            return Ok(());
        }
        total = total.saturating_add(read);
        if total > limit {
            let within = read - (total - limit);
            if within > 0 && sender.blocking_send(Ok(buf[..within].to_vec())).is_err() {
                return Ok(());
            }
            return Err(over_limit(limit));
        }
        if sender.blocking_send(Ok(buf[..read].to_vec())).is_err() {
            return Ok(());
        }
    }
}

/// `source` decoded as whichever codec its first bytes name, and that codec.
///
/// A stream with none of the four magic numbers is read as it is and reported
/// as [`Codec::None`], still bounded by `limit`. One that stops inside a magic
/// number, after two bytes or more, is `UnexpectedEof`. A single byte is
/// plain, because `(` is the first byte of the zstd magic.
///
/// # Errors
///
/// The source failing while its first bytes are read, a stream cut inside a
/// header, or no Tokio runtime. A codec this build lacks, and errors later in
/// the stream, come out of the reader.
pub async fn sniff_decode<R>(mut source: R, limit: usize) -> io::Result<(Codec, AsyncDecoder)>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    let mut head = vec![0_u8; SNIFF];
    let mut filled = 0;
    while filled < SNIFF {
        let read = source.read(&mut head[filled..]).await?;
        if read == 0 {
            break;
        }
        filled += read;
    }
    head.truncate(filled);
    let codec = Codec::detect(&head);
    if codec.is_none() && cut_in_magic(&head) {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "the stream ends inside a compression header",
        ));
    }
    let codec = codec.unwrap_or(Codec::None);
    let rejoined = AsyncReadExt::chain(io::Cursor::new(head), source);
    Ok((
        codec,
        Compression::new(codec).decode_async(rejoined, limit)?,
    ))
}

/// Whether `head` is two bytes or more of a magic number and stops short of it.
fn cut_in_magic(head: &[u8]) -> bool {
    head.len() >= 2
        && MAGICS
            .iter()
            .any(|(_, magic)| head.len() < magic.len() && magic.starts_with(head))
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tokio::io::AsyncReadExt;

    use super::*;

    fn sample() -> Vec<u8> {
        br#"{"host":"web-01","level":"info","msg":"GET /index.html 200"}"#.repeat(2000)
    }

    fn compiled() -> Vec<Codec> {
        [Codec::Zstd, Codec::Lz4, Codec::Gzip, Codec::Snappy]
            .into_iter()
            .filter(|codec| codec.is_compiled())
            .collect()
    }

    fn framed(codec: Codec, data: &[u8]) -> Vec<u8> {
        let mut encoder = Compression::new(codec).encoder(Vec::new()).unwrap();
        encoder.write_all(data).unwrap();
        encoder.finish().unwrap()
    }

    async fn read_all(decoder: &mut AsyncDecoder) -> io::Result<Vec<u8>> {
        let mut out = Vec::new();
        decoder.read_to_end(&mut out).await?;
        Ok(out)
    }

    /// A zstd frame naming a window past the limit is refused, and one inside
    /// it reads.
    #[tokio::test]
    async fn a_zstd_window_past_the_limit_is_refused() {
        // Magic, no content size, a window of 2^27 and an empty last block.
        let frame = [0x28, 0xB5, 0x2F, 0xFD, 0, (27 - 10) << 3, 1, 0, 0];
        for (limit, reads) in [(1 << 20, false), (128 << 20, true), (usize::MAX, true)] {
            let source = std::io::Cursor::new(frame);
            let (codec, mut decoder) = sniff_decode(source, limit).await.unwrap();
            assert_eq!(codec, Codec::Zstd);
            assert_eq!(read_all(&mut decoder).await.is_ok(), reads, "{limit}");
        }
    }

    /// The first bytes name each codec, and nothing else, whole or cut.
    #[test]
    fn detect_names_each_magic_number() {
        let magic: [(&[u8], Option<Codec>); 12] = [
            (&[0x1f, 0x8b, 0x08], Some(Codec::Gzip)),
            (&[0x28, 0xb5, 0x2f, 0xfd, 0], Some(Codec::Zstd)),
            (&[0x04, 0x22, 0x4d, 0x18, 0x64], Some(Codec::Lz4)),
            (b"\xff\x06\x00\x00sNaPpY\x01\x00", Some(Codec::Snappy)),
            (b"", None),
            (b"plain text", None),
            (&[0x1f], None),
            (&[0x28, 0xb5, 0x2f], None),
            (&[0x04, 0x22, 0x4d, 0x19], None),
            (b"\xff\x06\x00\x00sNaPp", None),
            (b"\xff\x06\x00\x00sNaPpX", None),
            (&[0x8b, 0x1f], None),
        ];
        for (head, want) in magic {
            assert_eq!(Codec::detect(head), want, "{head:02x?}");
        }
    }

    /// Every codec round trips through the sniff, in one source read a byte at
    /// a time and in one read, with the limit exactly the output.
    #[tokio::test]
    async fn every_codec_is_sniffed_and_decoded() {
        let data = sample();
        for codec in compiled() {
            let packed = framed(codec, &data);
            for (name, source) in [
                ("whole", tokio_test_source(&packed, usize::MAX)),
                ("byte at a time", tokio_test_source(&packed, 1)),
            ] {
                let (sniffed, mut decoder) = sniff_decode(source, data.len()).await.unwrap();
                assert_eq!(sniffed, codec, "{codec} {name}");
                assert_eq!(
                    read_all(&mut decoder).await.unwrap(),
                    data,
                    "{codec} {name}"
                );
            }
        }
    }

    /// A source that hands back at most `step` bytes per read.
    fn tokio_test_source(bytes: &[u8], step: usize) -> impl AsyncRead + Send + Unpin + 'static {
        struct Steps {
            bytes: Vec<u8>,
            at: usize,
            step: usize,
        }
        impl AsyncRead for Steps {
            fn poll_read(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                buf: &mut ReadBuf<'_>,
            ) -> Poll<io::Result<()>> {
                let this = &mut *self;
                let end = this
                    .bytes
                    .len()
                    .min(this.at.saturating_add(this.step.min(buf.remaining())));
                buf.put_slice(&this.bytes[this.at..end]);
                this.at = end;
                Poll::Ready(Ok(()))
            }
        }
        Steps {
            bytes: bytes.to_vec(),
            at: 0,
            step,
        }
    }

    /// Bytes with no magic number come out as they went in, and a stream cut
    /// inside a magic number is an error.
    #[tokio::test]
    async fn plain_bytes_pass_and_a_cut_header_fails() {
        for plain in [
            &b""[..],
            b"(",
            b"plain text, a good deal longer than ten bytes",
        ] {
            let (codec, mut decoder) = sniff_decode(plain, 1024).await.unwrap();
            assert_eq!(codec, Codec::None);
            assert_eq!(read_all(&mut decoder).await.unwrap(), plain);
        }
        for cut in [
            &[0x28_u8, 0xb5][..],
            &[0x04, 0x22, 0x4d],
            b"\xff\x06\x00\x00sNa",
        ] {
            let error = sniff_decode(cut, 1024).await.map(|(c, _)| c).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof, "{cut:02x?}");
        }
    }

    /// What the sync decoders refuse, the async one refuses after the good
    /// bytes: a cut frame, a flipped content byte, and output past the limit.
    #[tokio::test]
    async fn the_checks_of_the_sync_decoders_reach_the_reader() {
        let data = sample();
        for codec in compiled() {
            let packed = framed(codec, &data);
            let mut flipped = packed.clone();
            let last = flipped.len() - 1;
            flipped[last] ^= 0xff;
            // (case, bytes, limit, the error kind, or `None` for any error)
            let cases = [
                (
                    "cut",
                    packed[..packed.len() / 2].to_vec(),
                    data.len(),
                    Some(io::ErrorKind::UnexpectedEof),
                ),
                ("flipped", flipped, data.len(), None),
                (
                    "limit",
                    packed.clone(),
                    data.len() - 1,
                    Some(io::ErrorKind::FileTooLarge),
                ),
            ];
            for (case, bytes, limit, kind) in cases {
                let (_, mut decoder) = sniff_decode(io::Cursor::new(bytes), limit).await.unwrap();
                let error = read_all(&mut decoder).await.unwrap_err();
                if let Some(kind) = kind {
                    assert_eq!(error.kind(), kind, "{codec} {case}: {error:?}");
                }
            }
        }
    }

    /// A reader dropped half way stops the decoder, and a stream of two
    /// frames reads through both.
    #[tokio::test]
    async fn two_frames_read_through_and_a_dropped_reader_stops() {
        let data = sample();
        for codec in compiled() {
            let mut two = framed(codec, &data);
            two.extend(framed(codec, &data));
            let (_, mut decoder) = sniff_decode(io::Cursor::new(two.clone()), usize::MAX)
                .await
                .unwrap();
            assert_eq!(read_all(&mut decoder).await.unwrap().len(), 2 * data.len());

            let (_, mut decoder) = sniff_decode(io::Cursor::new(two), usize::MAX)
                .await
                .unwrap();
            let mut first = [0_u8; 16];
            decoder.read_exact(&mut first).await.unwrap();
            drop(decoder);
        }
    }
}
