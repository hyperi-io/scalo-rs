// Project:   scalo
// File:      src/transport/grpc/bounded.rs
// Purpose:   The native gRPC service's codec: prost, behind an entry count
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The codec the native gRPC service decodes with.
//!
//! prost builds a struct of about 100 bytes for a record that takes 2 bytes on
//! the wire, so a 16 MiB `Batch` of empty records decodes to about 800 MiB.
//! This codec walks the wire format first and refuses a message holding more
//! records and headers than `max_batch_records`, before prost allocates.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Buf;
use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use tonic::Status;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic_prost::{ProstDecoder, ProstEncoder};

use super::proto;

/// The `max_batch_records` default.
pub(crate) const DEFAULT_MAX_BATCH_RECORDS: usize = 1_000_000;

/// The cap every receiver in the process decodes with: the lowest any has
/// set, 0 until one starts.
static MAX_ENTRIES: AtomicUsize = AtomicUsize::new(0);

/// Lower the process's cap to a receiver's `max_batch_records`, `0` being no
/// cap. The generated service builds its codec with `Default`, so the cap
/// can't be per receiver, and the lowest wins so no receiver loosens another's.
pub(crate) fn lower_max_entries(max_batch_records: usize) {
    let max = if max_batch_records == 0 {
        usize::MAX
    } else {
        max_batch_records
    };
    let _ = MAX_ENTRIES.try_update(Ordering::Relaxed, Ordering::Relaxed, |cap| {
        Some(if cap == 0 { max } else { cap.min(max) })
    });
}

fn max_entries() -> usize {
    match MAX_ENTRIES.load(Ordering::Relaxed) {
        0 => DEFAULT_MAX_BATCH_RECORDS,
        max => max,
    }
}

/// The structs prost builds for a message beyond the message itself, counted
/// from its wire bytes. `None` when the bytes don't parse.
pub(crate) trait Entries {
    fn entries(_wire: &[u8]) -> Option<usize> {
        Some(0)
    }
}

impl Entries for proto::Batch {
    /// Each record, and each header in it.
    fn entries(wire: &[u8]) -> Option<usize> {
        count(wire, 1, |record| count(record, 3, |_| Some(0)))
    }
}

impl Entries for proto::PushRequest {
    /// Each metadata entry.
    fn entries(wire: &[u8]) -> Option<usize> {
        count(wire, 3, |_| Some(0))
    }
}

impl Entries for proto::PushResponse {}
impl Entries for proto::BatchAck {}
impl Entries for proto::HealthCheckRequest {}
impl Entries for proto::HealthCheckResponse {}

/// The length-delimited `field`s in a message's `wire` bytes, each with the
/// entries `inner` counts in its bytes.
fn count(mut wire: &[u8], field: u32, inner: impl Fn(&[u8]) -> Option<usize>) -> Option<usize> {
    let mut entries = 0usize;
    while wire.has_remaining() {
        let (tag, wire_type) = decode_key(&mut wire).ok()?;
        if tag == field && wire_type == WireType::LengthDelimited {
            let len = usize::try_from(decode_varint(&mut wire).ok()?).ok()?;
            let body = wire.get(..len)?;
            wire.advance(len);
            entries = entries.checked_add(1)?.checked_add(inner(body)?)?;
        } else {
            skip_field(wire_type, tag, &mut wire, DecodeContext::default()).ok()?;
        }
    }
    Some(entries)
}

/// prost's codec, decoding through [`BoundedDecoder`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct BoundedCodec<T, U>(PhantomData<(T, U)>);

impl<T, U> Default for BoundedCodec<T, U> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T, U> Codec for BoundedCodec<T, U>
where
    T: Message + Send + 'static,
    U: Message + Default + Entries + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = BoundedDecoder<U>;

    fn encoder(&mut self) -> ProstEncoder<T> {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> BoundedDecoder<U> {
        BoundedDecoder(ProstDecoder::default())
    }
}

/// prost's decoder, run once a message's entries are counted within the cap.
#[derive(Debug, Clone)]
pub(crate) struct BoundedDecoder<U>(ProstDecoder<U>);

impl<U: Message + Default + Entries> Decoder for BoundedDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        refuse_over(U::entries, buf.chunk(), buf.remaining(), max_entries())?;
        self.0.decode(buf)
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.0.buffer_settings()
    }
}

/// `ResourceExhausted` for a message of more than `max` entries, `Internal`
/// (prost's code) for one that doesn't parse. `chunk` is the whole message,
/// as tonic decodes from one contiguous buffer.
fn refuse_over(
    entries: fn(&[u8]) -> Option<usize>,
    chunk: &[u8],
    len: usize,
    max: usize,
) -> Result<(), Status> {
    if chunk.len() < len {
        return Err(Status::internal("gRPC message split across buffers"));
    }
    match entries(chunk) {
        None => Err(Status::internal("failed to decode gRPC message")),
        Some(n) if n > max => Err(Status::resource_exhausted(format!(
            "gRPC message holds {n} records and headers, over max_batch_records ({max})"
        ))),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn batch(records: usize, headers: usize) -> Vec<u8> {
        proto::Batch {
            records: (0..records)
                .map(|_| proto::Record {
                    headers: vec![proto::Header::default(); headers],
                    ..proto::Record::default()
                })
                .collect(),
        }
        .encode_to_vec()
    }

    #[test]
    fn counts_records_headers_and_metadata() {
        let push = proto::PushRequest {
            payload: bytes::Bytes::from_static(b"x"),
            metadata: [("a", "1"), ("b", "")]
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .into(),
            ..proto::PushRequest::default()
        }
        .encode_to_vec();
        // An empty group in field 15, which prost skips.
        let mut with_group = batch(2, 0);
        with_group.extend([0x7b, 0x7c]);
        for (what, entries, want) in [
            ("empty batch", proto::Batch::entries(&[]), Some(0)),
            ("3 records", proto::Batch::entries(&batch(3, 0)), Some(3)),
            (
                "2 records x 4 headers",
                proto::Batch::entries(&batch(2, 4)),
                Some(10),
            ),
            ("group skipped", proto::Batch::entries(&with_group), Some(2)),
            ("push metadata", proto::PushRequest::entries(&push), Some(2)),
            ("ack", proto::BatchAck::entries(&[0xff]), Some(0)),
            (
                "truncated record",
                proto::Batch::entries(&[0x0a, 0x05, 0x00]),
                None,
            ),
            ("bad varint", proto::Batch::entries(&[0x0a, 0xff]), None),
            ("unmatched group end", proto::Batch::entries(&[0x7c]), None),
        ] {
            assert_eq!(entries, want, "{what}");
        }
    }

    /// The lowest cap any receiver sets wins, and `0` sets none.
    #[test]
    fn the_lowest_receiver_cap_wins() {
        assert_eq!(max_entries(), DEFAULT_MAX_BATCH_RECORDS);
        for (set, want) in [(0, usize::MAX), (20, 20), (30, 20), (0, 20), (10, 10)] {
            lower_max_entries(set);
            assert_eq!(max_entries(), want, "after {set}");
        }
    }

    #[test]
    fn refuses_past_the_cap_before_decoding() {
        let wire = batch(4, 1);
        let entries: fn(&[u8]) -> Option<usize> = proto::Batch::entries;
        for (max, code) in [
            (8, None),
            (7, Some(tonic::Code::ResourceExhausted)),
            (usize::MAX, None),
        ] {
            let got = refuse_over(entries, &wire, wire.len(), max).err();
            assert_eq!(got.map(|s| s.code()), code, "max {max}");
        }
        let split = refuse_over(entries, &wire[..2], wire.len(), 100).err();
        assert_eq!(split.map(|s| s.code()), Some(tonic::Code::Internal));
        let bad = refuse_over(entries, &[0x0a, 0xff], 2, 100).err();
        assert_eq!(bad.map(|s| s.code()), Some(tonic::Code::Internal));
    }

    /// 16 MiB of empty records, which prost would build about 800 MiB for, is
    /// refused at the default cap.
    #[test]
    fn a_message_of_empty_records_is_refused_at_the_default() {
        let wire = [0x0a, 0x00].repeat(8 * 1024 * 1024);
        assert_eq!(proto::Batch::entries(&wire), Some(8 * 1024 * 1024));
        let refused = refuse_over(
            proto::Batch::entries,
            &wire,
            wire.len(),
            DEFAULT_MAX_BATCH_RECORDS,
        );
        assert_eq!(
            refused.err().map(|s| s.code()),
            Some(tonic::Code::ResourceExhausted)
        );
    }
}
