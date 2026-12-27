// Project:   scalo
// File:      src/transport/grpc/bounded.rs
// Purpose:   The gRPC services' codec: prost, behind an entry count
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The codec the native and Vector-compat gRPC services decode with.
//!
//! prost builds a struct of about 100 bytes for a record that takes 2 bytes on
//! the wire, so a 16 MiB `Batch` of empty records decodes to about 800 MiB.
//! This codec walks the wire format first and refuses a message holding more
//! repeated entries than `max_batch_records`, before prost allocates. An entry
//! is an element prost puts in a `Vec` or map: a record, a header, a metadata
//! entry, a Vector event, a log field, a list item or a metric tag.

use std::marker::PhantomData;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Buf;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
use prost::{Message, Name};
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic::{Code, Status};
use tonic_prost::{ProstDecoder, ProstEncoder};

use super::proto;

/// The fields of every message the services carry, written by build.rs from
/// the proto descriptors.
mod schema {
    include!(concat!(env!("OUT_DIR"), "/wire_schema.rs"));
}

/// The `max_batch_records` default.
pub(crate) const DEFAULT_MAX_BATCH_RECORDS: usize = 1_000_000;

/// How the refusal of a message over the cap starts.
pub(crate) const OVER_CAP: &str = "gRPC message holds";

/// prost's nesting limit below the root, past which it refuses a message anyway.
const MAX_DEPTH: u32 = 100;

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

/// The repeated entries in the `wire` bytes of `schema::MESSAGES[message]`,
/// nested messages included. `None` when the bytes don't parse or nest more
/// than `depth` levels below it.
fn entries(message: usize, mut wire: &[u8], depth: u32) -> Option<usize> {
    let fields = schema::MESSAGES.get(message)?;
    let mut total = 0usize;
    while wire.has_remaining() {
        let (tag, wire_type) = decode_key(&mut wire).ok()?;
        let field = fields
            .binary_search_by_key(&tag, |&(number, _, _)| number)
            .ok()
            .and_then(|at| fields.get(at))
            .filter(|_| wire_type == WireType::LengthDelimited);
        let Some(&(_, counted, nested)) = field else {
            skip_field(wire_type, tag, &mut wire, DecodeContext::default()).ok()?;
            continue;
        };
        let len = usize::try_from(decode_varint(&mut wire).ok()?).ok()?;
        let body = wire.get(..len)?;
        wire.advance(len);
        total = total.checked_add(usize::from(counted))?;
        if let Some(nested) = nested {
            total = total.checked_add(entries(nested, body, depth.checked_sub(1)?)?)?;
        }
    }
    Some(total)
}

/// The repeated entries in `wire`, a message of type `M`.
#[cfg(test)]
pub(crate) fn entries_of<M: Name>(wire: &[u8]) -> Option<usize> {
    entries(schema::message_index(M::PACKAGE, M::NAME)?, wire, MAX_DEPTH)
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
    U: Message + Default + Name + Send + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = BoundedDecoder<U>;

    fn encoder(&mut self) -> ProstEncoder<T> {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> BoundedDecoder<U> {
        BoundedDecoder {
            prost: ProstDecoder::default(),
            message: schema::message_index(U::PACKAGE, U::NAME),
            over_cap: over_cap::<U>(),
        }
    }
}

/// The code for an `M` over the cap. A scalo sender goes on record by record
/// after `OutOfRange`. A Vector client drops the whole push after it, though each
/// event may fit, so a Vector message gets the code that client sends again.
fn over_cap<M: Name>() -> Code {
    if M::PACKAGE == proto::Batch::PACKAGE {
        Code::OutOfRange
    } else {
        Code::ResourceExhausted
    }
}

/// prost's decoder, run once a message's entries are counted within the cap.
#[derive(Debug, Clone)]
pub(crate) struct BoundedDecoder<U> {
    prost: ProstDecoder<U>,
    /// `U` in `schema::MESSAGES`, which holds every message the services carry.
    message: Option<usize>,
    /// The code for a message over the cap.
    over_cap: Code,
}

impl<U: Message + Default> Decoder for BoundedDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        if let Some(message) = self.message {
            let (wire, len) = (buf.chunk(), buf.remaining());
            refuse_over(message, wire, len, max_entries(), self.over_cap)?;
        }
        self.prost.decode(buf)
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.prost.buffer_settings()
    }
}

/// `over_cap` for a message of more than `max` entries, and `Internal` (prost's
/// code) for one that doesn't parse. `chunk` is the whole message, as tonic
/// decodes from one contiguous buffer.
fn refuse_over(
    message: usize,
    chunk: &[u8],
    len: usize,
    max: usize,
    over_cap: Code,
) -> Result<(), Status> {
    if chunk.len() < len {
        return Err(Status::internal("gRPC message split across buffers"));
    }
    match entries(message, chunk, MAX_DEPTH) {
        None => Err(Status::internal("failed to decode gRPC message")),
        Some(n) if n > max => Err(Status::new(
            over_cap,
            format!("{OVER_CAP} {n} repeated entries, over max_batch_records ({max})"),
        )),
        Some(_) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn index<M: Name>() -> usize {
        schema::message_index(M::PACKAGE, M::NAME).unwrap()
    }

    /// Whether `M` has a row, without which it would go uncounted.
    fn has_row<M: Name>() -> bool {
        schema::message_index(M::PACKAGE, M::NAME).is_some()
    }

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
            ("empty batch", entries_of::<proto::Batch>(&[]), Some(0)),
            (
                "3 records",
                entries_of::<proto::Batch>(&batch(3, 0)),
                Some(3),
            ),
            (
                "2 records x 4 headers",
                entries_of::<proto::Batch>(&batch(2, 4)),
                Some(10),
            ),
            (
                "group skipped",
                entries_of::<proto::Batch>(&with_group),
                Some(2),
            ),
            (
                "push metadata",
                entries_of::<proto::PushRequest>(&push),
                Some(2),
            ),
            ("ack", entries_of::<proto::BatchAck>(&[0x08, 0x05]), Some(0)),
            (
                "truncated record",
                entries_of::<proto::Batch>(&[0x0a, 0x05, 0x00]),
                None,
            ),
            (
                "bad varint",
                entries_of::<proto::Batch>(&[0x0a, 0xff]),
                None,
            ),
            (
                "unmatched group end",
                entries_of::<proto::Batch>(&[0x7c]),
                None,
            ),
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
        let batch = index::<proto::Batch>();
        let over = over_cap::<proto::Batch>();
        assert_eq!(over, Code::OutOfRange);
        for (max, code) in [(8, None), (7, Some(over)), (usize::MAX, None)] {
            let got = refuse_over(batch, &wire, wire.len(), max, over).err();
            assert_eq!(got.map(|s| s.code()), code, "max {max}");
        }
        let split = refuse_over(batch, &wire[..2], wire.len(), 100, over).err();
        assert_eq!(split.map(|s| s.code()), Some(Code::Internal));
        let bad = refuse_over(batch, &[0x0a, 0xff], 2, 100, over).err();
        assert_eq!(bad.map(|s| s.code()), Some(Code::Internal));
    }

    /// 16 MiB of empty records, which prost would build about 800 MiB for, is
    /// refused at the default cap.
    #[test]
    fn a_message_of_empty_records_is_refused_at_the_default() {
        let wire = [0x0a, 0x00].repeat(8 * 1024 * 1024);
        assert_eq!(entries_of::<proto::Batch>(&wire), Some(8 * 1024 * 1024));
        let refused = refuse_over(
            index::<proto::Batch>(),
            &wire,
            wire.len(),
            DEFAULT_MAX_BATCH_RECORDS,
            Code::OutOfRange,
        );
        assert_eq!(refused.err().map(|s| s.code()), Some(Code::OutOfRange));
    }

    #[test]
    fn every_native_message_has_a_row() {
        for (what, found) in [
            ("Batch", has_row::<proto::Batch>()),
            ("BatchAck", has_row::<proto::BatchAck>()),
            ("PushRequest", has_row::<proto::PushRequest>()),
            ("PushResponse", has_row::<proto::PushResponse>()),
            ("HealthCheckRequest", has_row::<proto::HealthCheckRequest>()),
            (
                "HealthCheckResponse",
                has_row::<proto::HealthCheckResponse>(),
            ),
        ] {
            assert!(found, "{what}");
        }
    }

    #[cfg(feature = "transport-grpc-vector-compat")]
    mod vector_compat {
        use std::collections::HashMap;

        use super::*;
        use crate::transport::vector_compat::proto::event;
        use crate::transport::vector_compat::proto::vector::{
            HealthCheckRequest, HealthCheckResponse, PushEventsRequest, PushEventsResponse,
        };

        /// Field `tag` holding `body`, length-delimited.
        fn len_field(tag: u32, body: &[u8]) -> Vec<u8> {
            let mut out = Vec::with_capacity(body.len() + 10);
            prost::encoding::encode_key(tag, WireType::LengthDelimited, &mut out);
            prost::encoding::encode_varint(u64::try_from(body.len()).unwrap(), &mut out);
            out.extend_from_slice(body);
            out
        }

        fn value(kind: event::value::Kind) -> event::Value {
            event::Value { kind: Some(kind) }
        }

        /// A log of 3 fields: an integer, a map of 2 and a list of 4.
        fn log() -> event::EventWrapper {
            let map: HashMap<String, event::Value> = ["a", "b"]
                .map(|k| (k.to_string(), value(event::value::Kind::Integer(1))))
                .into();
            let items = vec![value(event::value::Kind::Boolean(true)); 4];
            let fields: HashMap<String, event::Value> = [
                ("n", value(event::value::Kind::Integer(7))),
                (
                    "m",
                    value(event::value::Kind::Map(event::ValueMap { fields: map })),
                ),
                (
                    "l",
                    value(event::value::Kind::Array(event::ValueArray { items })),
                ),
            ]
            .map(|(k, v)| (k.to_string(), v))
            .into();
            event::EventWrapper {
                event: Some(event::event_wrapper::Event::Log(event::Log {
                    fields,
                    ..event::Log::default()
                })),
            }
        }

        #[test]
        fn every_vector_message_has_a_row() {
            for (what, found) in [
                ("PushEventsRequest", has_row::<PushEventsRequest>()),
                ("PushEventsResponse", has_row::<PushEventsResponse>()),
                ("HealthCheckRequest", has_row::<HealthCheckRequest>()),
                ("HealthCheckResponse", has_row::<HealthCheckResponse>()),
            ] {
                assert!(found, "{what}");
            }
        }

        /// Each event, log field, map entry and list item, at any depth.
        #[test]
        fn counts_events_fields_and_nested_values() {
            let two = PushEventsRequest {
                events: vec![log(), log()],
            }
            .encode_to_vec();
            assert_eq!(
                entries_of::<PushEventsRequest>(&two),
                Some(2 * (1 + 3 + 2 + 4))
            );
            assert_eq!(entries_of::<PushEventsRequest>(&[]), Some(0));
        }

        /// One event of empty log fields is counted field by field, so it's
        /// refused at the cap however few events carry them. The code is one a
        /// Vector client sends the push again after.
        #[test]
        fn one_event_of_empty_fields_is_refused_past_the_cap() {
            let fields = [0x0a, 0x00].repeat(600_000);
            let wire = len_field(1, &len_field(1, &fields));
            assert_eq!(entries_of::<PushEventsRequest>(&wire), Some(600_001));
            let request = index::<PushEventsRequest>();
            let over = over_cap::<PushEventsRequest>();
            let refused = refuse_over(request, &wire, wire.len(), 600_000, over);
            assert_eq!(
                refused.err().map(|s| s.code()),
                Some(Code::ResourceExhausted)
            );
            assert!(refuse_over(request, &wire, wire.len(), 600_001, over).is_ok());
        }

        /// Lists nested past prost's limit fail to parse, not overflow the stack.
        #[test]
        fn values_nested_past_the_limit_do_not_parse() {
            let nest = |levels: usize| {
                // Value.array (8) holding ValueArray.items (1), `levels` deep.
                let mut value = Vec::new();
                for _ in 0..levels {
                    value = len_field(8, &len_field(1, &value));
                }
                let entry = [len_field(1, b"k"), len_field(2, &value)].concat();
                let wrapper = len_field(1, &len_field(1, &entry));
                len_field(1, &wrapper)
            };
            assert_eq!(entries_of::<PushEventsRequest>(&nest(20)), Some(1 + 1 + 20));
            assert_eq!(entries_of::<PushEventsRequest>(&nest(200)), None);
            // The innermost value sits 4 + 2 x levels deep: the walk and prost
            // agree on either side of prost's limit.
            for levels in 47..=50 {
                let wire = nest(levels);
                let decodes = PushEventsRequest::decode(wire.as_slice()).is_ok();
                assert_eq!(decodes, levels <= 48, "{levels} levels");
                let counted = entries_of::<PushEventsRequest>(&wire);
                assert_eq!(counted.is_some(), decodes, "{levels} levels");
            }
        }
    }
}
