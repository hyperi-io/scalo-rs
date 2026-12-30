// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/batch.rs
// Purpose:   Native batch transport -- WorkBatch <-> proto Batch wire mapper
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # Native batch transport wire mapper
//!
//! Serde-less scalo<->scalo transfer of a whole
//! [`WorkBatch`](crate::transport::WorkBatch) over the existing gRPC mesh. One
//! `WorkBatch` maps to one proto [`Batch`](super::proto::Batch) and travels in a
//! single `RouteBatch` RPC -- batch-at-a-time, NOT record-by-record streaming.
//!
//! ## Payloads are OPAQUE in transit
//!
//! Each [`Record`] payload maps straight onto the proto `Record.payload`
//! `bytes` field. prost decodes that field ZERO-COPY into [`bytes::Bytes`]
//! (`.bytes(".")` in `build.rs`), so the receive-side payload is a refcounted
//! view of the decode buffer. The JSON / MsgPack codec
//! ([`crate::transport::codec`]) is NEVER invoked here -- non-JSON/MsgPack
//! bytes survive a round-trip byte-identical.
//!
//! ## Swappable wire
//!
//! The mapping is isolated to this module. The sender frames records straight
//! into a `Batch` body (`frame_all`, `BodyCodec`) with no proto copy of
//! their keys or headers. The receiver decodes with prost and maps back with
//! [`proto_batch_to_records`].
//!
//! ## What does NOT cross the wire
//!
//! `commit_tokens` and `dlq_entries` are left off the proto `Batch`. Commit
//! tokens are the SENDER's source acks -- fired locally after send
//! (at-least-once), meaningless on the receiver. Inline-DLQ entries are a local
//! no-silent-drop concern. So the mapper takes / returns records, not the whole
//! `WorkBatch<T>` -- which also keeps the `CommitToken` generic off the wire.

use std::hash::{Hash, Hasher};
use std::sync::Arc;

use super::proto;
use crate::transport::types::PayloadFormat;
use crate::transport::work_batch::{Record, RecordMeta};
use bytes::{BufMut, Bytes, BytesMut};
use prost::encoding::{WireType, encode_key, encode_varint, encoded_len_varint, key_len};

/// Map a scalo [`PayloadFormat`] onto the proto [`Format`](proto::Format).
fn format_to_proto(format: PayloadFormat) -> proto::Format {
    match format {
        PayloadFormat::Auto => proto::Format::Auto,
        PayloadFormat::Json => proto::Format::Json,
        PayloadFormat::MsgPack => proto::Format::Msgpack,
    }
}

/// Map a proto [`Format`](proto::Format) back onto a scalo [`PayloadFormat`].
///
/// `FORMAT_ARROW_IPC` has no scalo equivalent yet, so it collapses to
/// [`PayloadFormat::Auto`] (the safe "detect later" default). An out-of-range
/// enum value (forward-compat from a newer peer) likewise maps to `Auto`.
pub(crate) fn format_from_proto(format: i32) -> PayloadFormat {
    match proto::Format::try_from(format) {
        Ok(proto::Format::Json) => PayloadFormat::Json,
        Ok(proto::Format::Msgpack) => PayloadFormat::MsgPack,
        // FORMAT_AUTO, FORMAT_ARROW_IPC, or an unknown future value.
        _ => PayloadFormat::Auto,
    }
}

/// Map one scalo [`Record`] onto a proto [`Record`](proto::Record).
///
/// The payload and header value `Bytes` handles are MOVED onto the proto
/// fields (no copy). Each header name is copied into the proto's `String`. `key` `None` becomes the empty string. `Some(k)` carries the key
/// text.
pub(crate) fn record_to_proto(record: Record) -> proto::Record {
    let headers = record
        .headers
        .into_iter()
        .map(|(key, value)| proto::Header {
            key: key.to_string(),
            value,
        })
        .collect();
    proto_record(
        record.payload,
        record.key.as_deref(),
        headers,
        &record.metadata,
    )
}

/// Map a borrowed scalo [`Record`] onto a proto [`Record`](proto::Record): the
/// payload is shared by refcount and the headers are copied.
#[cfg(test)]
pub(crate) fn record_ref_to_proto(record: &Record) -> proto::Record {
    let headers = record
        .headers
        .iter()
        .map(|(key, value)| proto::Header {
            key: key.to_string(),
            value: value.clone(),
        })
        .collect();
    proto_record(
        record.payload.clone(),
        record.key.as_deref(),
        headers,
        &record.metadata,
    )
}

/// The bytes `record` adds to a `Batch` body as its field 1, as prost counts
/// them for the same proto record, without building one.
pub(crate) fn record_field_len(record: &Record) -> usize {
    let body = record_body_len(record);
    key_len(1) + encoded_len_varint(body as u64) + body
}

/// A length-delimited field's encoded length: its key, its length, then its
/// bytes. Proto3 leaves out an empty one.
fn delimited_len(tag: u32, len: usize) -> usize {
    if len == 0 {
        0
    } else {
        key_len(tag) + encoded_len_varint(len as u64) + len
    }
}

/// The encoded length of a `Header` body.
fn header_body_len(key: &str, value: &[u8]) -> usize {
    delimited_len(1, key.len()) + delimited_len(2, value.len())
}

/// The encoded length of `record` as a proto `Record` body.
fn record_body_len(record: &Record) -> usize {
    let headers: usize = record
        .headers
        .iter()
        .map(|(key, value)| {
            let header = header_body_len(key, value);
            key_len(3) + encoded_len_varint(header as u64) + header
        })
        .sum();
    let timestamp = match record.metadata.timestamp_ms {
        Some(0) => key_len(5) + 1,
        Some(ts) => key_len(4) + encoded_len_varint(ts.cast_unsigned()) + key_len(5) + 1,
        None => 0,
    };
    let format = format_number(record);
    let format = if format == 0 {
        0
    } else {
        key_len(6) + encoded_len_varint(format)
    };
    delimited_len(1, record.payload.len())
        + delimited_len(2, record.key.as_deref().map_or_default(str::len))
        + headers
        + timestamp
        + format
}

/// `record`'s format as prost writes the enum's varint.
fn format_number(record: &Record) -> u64 {
    i64::from(format_to_proto(record.metadata.format) as i32).cast_unsigned()
}

/// Write a length-delimited field, left out when empty as proto3 leaves it.
fn put_delimited(buf: &mut BytesMut, tag: u32, bytes: &[u8]) {
    if !bytes.is_empty() {
        encode_key(tag, WireType::LengthDelimited, buf);
        encode_varint(bytes.len() as u64, buf);
        buf.put_slice(bytes);
    }
}

/// A record framed as field 1 of a `Batch` body, without a proto copy of its
/// key or headers.
///
/// `head` and `tail` are slices of one buffer shared by the records framed
/// together, and `payload` shares the record's payload by refcount.
#[derive(Debug, Clone)]
pub(crate) struct Framed {
    /// The record's field key and length, then the payload's key and length.
    head: Bytes,
    payload: Bytes,
    /// The key, headers, timestamp and format fields.
    tail: Bytes,
    /// The record and its headers, as the receiver counts them against
    /// `max_batch_records`.
    entries: usize,
}

impl Framed {
    /// The bytes this record adds to a `Batch` body.
    pub(crate) fn len(&self) -> usize {
        self.head.len() + self.payload.len() + self.tail.len()
    }

    /// The record and its headers.
    pub(crate) fn entries(&self) -> usize {
        self.entries
    }
}

/// What a block is known by across its retries, however many requests carry
/// it: its first record, because a retry can carry more after it. A record alone
/// is another block than one it leads, because `send_batch_each` sends those of a
/// failed block one at a time.
#[derive(Debug)]
pub(crate) struct BlockId {
    first: Option<Framed>,
    is_alone: bool,
}

impl BlockId {
    pub(crate) fn of(records: &[Framed]) -> Self {
        Self {
            first: records.first().cloned(),
            is_alone: records.len() == 1,
        }
    }

    /// The block that `bodies` carry.
    pub(crate) fn of_bodies(bodies: &[Body]) -> Self {
        let first = bodies.first().map_or(&[][..], |body| &body.records);
        let id = Self::of(first);
        Self {
            is_alone: id.is_alone && bodies.len() == 1,
            ..id
        }
    }
}

impl Hash for BlockId {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.is_alone.hash(state);
        if let Some(first) = &self.first {
            Sample(&first.head).hash(state);
            Sample(&first.payload).hash(state);
            Sample(&first.tail).hash(state);
        }
    }
}

/// Bytes hashed by their length and up to 1 KiB at each end, so hashing a large
/// record doesn't hold up the runtime.
pub(crate) struct Sample<'a>(pub(crate) &'a [u8]);

impl Hash for Sample<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        const END: usize = 1024;
        let bytes = self.0;
        bytes.len().hash(state);
        if bytes.len() <= 2 * END {
            bytes.hash(state);
        } else {
            bytes[..END].hash(state);
            bytes[bytes.len() - END..].hash(state);
        }
    }
}

/// `record` and its headers, as the receiver counts them against
/// `max_batch_records`.
pub(crate) fn record_entries(record: &Record) -> usize {
    1 + record.headers.len()
}

/// `records` framed into one shared buffer. Each comes with its length as
/// [`record_field_len`] counts it, which sizes the buffer.
pub(crate) fn frame_all(records: &[(&Record, usize)]) -> Vec<Framed> {
    let outside_payloads = records
        .iter()
        .map(|&(record, len)| len - record.payload.len())
        .sum();
    let mut buf = BytesMut::with_capacity(outside_payloads);
    records
        .iter()
        .map(|&(record, _)| {
            encode_key(1, WireType::LengthDelimited, &mut buf);
            encode_varint(record_body_len(record) as u64, &mut buf);
            if !record.payload.is_empty() {
                encode_key(1, WireType::LengthDelimited, &mut buf);
                encode_varint(record.payload.len() as u64, &mut buf);
            }
            let head = buf.split().freeze();

            put_delimited(&mut buf, 2, record.key.as_deref().unwrap_or("").as_bytes());
            for (key, value) in &record.headers {
                encode_key(3, WireType::LengthDelimited, &mut buf);
                encode_varint(header_body_len(key, value) as u64, &mut buf);
                put_delimited(&mut buf, 1, key.as_bytes());
                put_delimited(&mut buf, 2, value);
            }
            if let Some(ts) = record.metadata.timestamp_ms {
                if ts != 0 {
                    encode_key(4, WireType::Varint, &mut buf);
                    encode_varint(ts.cast_unsigned(), &mut buf);
                }
                encode_key(5, WireType::Varint, &mut buf);
                encode_varint(1, &mut buf);
            }
            let format = format_number(record);
            if format != 0 {
                encode_key(6, WireType::Varint, &mut buf);
                encode_varint(format, &mut buf);
            }
            Framed {
                head,
                payload: record.payload.clone(),
                tail: buf.split().freeze(),
                entries: record_entries(record),
            }
        })
        .collect()
}

/// A `Batch` body of framed records, sent through [`BodyCodec`].
#[derive(Debug, Default)]
pub(crate) struct Body {
    pub(crate) records: Vec<Framed>,
}

impl Body {
    /// The body's encoded length.
    pub(crate) fn encoded_len(&self) -> usize {
        self.records.iter().map(Framed::len).sum()
    }

    /// The payload bytes the body carries.
    #[cfg(feature = "metrics")]
    pub(crate) fn payload_len(&self) -> usize {
        self.records.iter().map(|r| r.payload.len()).sum()
    }

    /// Write the body as prost writes the same `proto::Batch`.
    fn write_to(&self, buf: &mut impl BufMut) {
        for record in &self.records {
            buf.put_slice(&record.head);
            buf.put_slice(&record.payload);
            buf.put_slice(&record.tail);
        }
    }

    /// The body's bytes on the wire.
    #[cfg(test)]
    pub(crate) fn to_vec(&self) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(self.encoded_len());
        self.write_to(&mut bytes);
        bytes
    }
}

/// The `RouteBatch` codec: a framed [`Body`] out, a prost `BatchAck` back.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct BodyCodec;

/// Writes a [`Body`] into tonic's encode buffer.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct BodyEncoder;

impl tonic::codec::Encoder for BodyEncoder {
    type Item = Arc<Body>;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: Arc<Body>,
        buf: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), tonic::Status> {
        // Grown once, where doubling holds the old copy and the new one.
        buf.reserve(item.encoded_len());
        item.write_to(buf);
        Ok(())
    }
}

impl tonic::codec::Codec for BodyCodec {
    type Encode = Arc<Body>;
    type Decode = proto::BatchAck;
    type Encoder = BodyEncoder;
    type Decoder = tonic_prost::ProstDecoder<proto::BatchAck>;

    fn encoder(&mut self) -> BodyEncoder {
        BodyEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        tonic_prost::ProstDecoder::default()
    }
}

/// The proto [`Record`](proto::Record) of its parts.
fn proto_record(
    payload: Bytes,
    key: Option<&str>,
    headers: Vec<proto::Header>,
    metadata: &RecordMeta,
) -> proto::Record {
    let (timestamp_ms, has_timestamp_ms) = match metadata.timestamp_ms {
        Some(ts) => (ts, true),
        None => (0, false),
    };
    proto::Record {
        payload,
        key: key.unwrap_or("").to_string(),
        headers,
        timestamp_ms,
        has_timestamp_ms,
        format: format_to_proto(metadata.format).into(),
    }
}

/// Map a proto [`Record`](proto::Record) back onto a scalo [`Record`].
///
/// The payload is the prost-decoded [`Bytes`] handle MOVED across (zero-copy --
/// a refcounted view of the decode buffer). An empty `key` string maps back to
/// `None`.
fn record_from_proto(record: proto::Record) -> Record {
    let key = if record.key.is_empty() {
        None
    } else {
        Some(Arc::from(record.key.as_str()))
    };

    Record {
        payload: record.payload,
        key,
        headers: record
            .headers
            .into_iter()
            .map(|h| (Arc::from(h.key), h.value))
            .collect(),
        metadata: RecordMeta {
            timestamp_ms: if record.has_timestamp_ms {
                Some(record.timestamp_ms)
            } else {
                None
            },
            format: format_from_proto(record.format),
        },
    }
}

/// Map a slice of scalo [`Record`]s onto a proto [`Batch`](proto::Batch).
///
/// SEND-side mapper. Takes records, not the whole `WorkBatch<T>` (commit
/// tokens and DLQ entries do not cross the wire -- see module docs). Payloads
/// are moved, not copied.
#[must_use]
pub fn records_to_proto(records: Vec<Record>) -> proto::Batch {
    proto::Batch {
        records: records.into_iter().map(record_to_proto).collect(),
    }
}

/// Map a proto [`Batch`](proto::Batch) back onto a `Vec<Record>`.
///
/// RECEIVE-side mapper. The caller wraps the returned records in a fresh
/// [`WorkBatch`](crate::transport::WorkBatch) (attaching its own commit
/// tokens). Payloads are zero-copy [`Bytes`] views of the decode buffer.
#[must_use]
pub fn proto_batch_to_records(batch: proto::Batch) -> Vec<Record> {
    batch.records.into_iter().map(record_from_proto).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a record with all fields populated (incl. non-UTF8 payload).
    fn full_record() -> Record {
        Record {
            // Deliberately NOT valid JSON or MsgPack, and includes non-UTF8
            // bytes -- proves no codec runs on the payload in transit.
            payload: Bytes::from_static(&[0x00, 0xff, 0xfe, b'{', 0x80, b'a']),
            key: Some(Arc::from("events.land")),
            headers: vec![
                (Arc::from("trace"), Bytes::from_static(&[0x01, 0x02, 0x03])),
                (Arc::from("source"), Bytes::from_static(b"loader")),
            ],
            metadata: RecordMeta {
                timestamp_ms: Some(1_717_000_000_123),
                format: PayloadFormat::Json,
            },
        }
    }

    /// `record_field_len` counts, and `frame_all` writes, what prost encodes for
    /// every field shape: empty and set, a zero, negative and absent
    /// timestamp, each format, an empty header key or value, and a payload past
    /// one varint byte of length. Framed together, the records' bytes outside
    /// their payloads sit end to end in one buffer.
    #[test]
    fn record_field_len_matches_what_prost_encodes() {
        use prost::Message as _;
        let with = |f: &dyn Fn(&mut Record)| {
            let mut record = full_record();
            f(&mut record);
            record
        };
        let cases = [
            ("full", full_record()),
            (
                "empty",
                Record {
                    payload: Bytes::new(),
                    key: None,
                    headers: Vec::new(),
                    metadata: RecordMeta {
                        timestamp_ms: None,
                        format: PayloadFormat::Auto,
                    },
                },
            ),
            (
                "zero timestamp",
                with(&|r| r.metadata.timestamp_ms = Some(0)),
            ),
            (
                "negative timestamp",
                with(&|r| r.metadata.timestamp_ms = Some(-5)),
            ),
            (
                "msgpack",
                with(&|r| r.metadata.format = PayloadFormat::MsgPack),
            ),
            ("auto", with(&|r| r.metadata.format = PayloadFormat::Auto)),
            ("empty key", with(&|r| r.key = Some(Arc::from("")))),
            (
                "empty header parts",
                with(&|r| {
                    r.headers = vec![
                        (Arc::from(""), Bytes::new()),
                        (Arc::from("k"), Bytes::new()),
                    ];
                }),
            ),
            (
                "large payload",
                with(&|r| r.payload = Bytes::from(vec![7_u8; 70_000])),
            ),
        ];
        for (case, record) in &cases {
            let want = prost::encoding::message::encoded_len(1, &record_ref_to_proto(record));
            assert_eq!(record_field_len(record), want, "{case}");
            let body = Body {
                records: frame_all(&[(record, want)]),
            };
            let prost = records_to_proto(vec![record.clone()]).encode_to_vec();
            assert_eq!(body.to_vec(), prost, "{case}");
        }

        let sized: Vec<_> = cases
            .iter()
            .map(|(_, record)| (record, record_field_len(record)))
            .collect();
        let body = Body {
            records: frame_all(&sized),
        };
        let all: Vec<Record> = cases.iter().map(|(_, record)| record.clone()).collect();
        assert_eq!(body.to_vec(), records_to_proto(all).encode_to_vec());
        let end = |b: &Bytes| b.as_ptr().wrapping_add(b.len());
        for (i, framed) in body.records.iter().enumerate() {
            assert_eq!(end(&framed.head), framed.tail.as_ptr(), "record {i}");
            if let Some(next) = body.records.get(i + 1) {
                assert_eq!(end(&framed.tail), next.head.as_ptr(), "record {i}");
            }
        }
    }

    /// Round-trip ONE record through proto and back, asserting byte-equality on
    /// every field. `proto::Record::payload` must be `Bytes` (typed below).
    #[test]
    fn record_round_trips_byte_identical() {
        let original = full_record();
        let p = record_to_proto(original.clone());
        assert_eq!(
            record_ref_to_proto(&original),
            p,
            "borrowed and owned map alike"
        );

        // The proto payload field is `bytes::Bytes` (zero-copy config). This
        // line would not compile if prost emitted `Vec<u8>` here.
        let _: &Bytes = &p.payload;

        let back = record_from_proto(p);
        assert_eq!(back, original);
    }

    /// Whole-batch round-trip with several records, including binary payloads
    /// with non-UTF8 bytes, keys, headers, and timestamps. Asserts every field
    /// is byte-identical after a real prost encode/decode cycle.
    #[test]
    fn batch_round_trips_through_prost_encode_decode() {
        use prost::Message as _;

        let records = vec![
            full_record(),
            Record {
                payload: Bytes::from_static(b"plain text not json"),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Auto,
                },
            },
            Record {
                // MsgPack fixmap byte lead.
                payload: Bytes::from_static(&[0x81, 0xa1, b'a', 0x01]),
                key: Some(Arc::from("metrics")),
                headers: vec![(Arc::from("k"), Bytes::new())],
                metadata: RecordMeta {
                    timestamp_ms: Some(0), // genuine zero, must survive as Some(0)
                    format: PayloadFormat::MsgPack,
                },
            },
        ];

        // Map -> encode (prost) -> decode (prost) -> map back.
        let proto_batch = records_to_proto(records.clone());
        let encoded = proto_batch.encode_to_vec();
        let decoded = proto::Batch::decode(Bytes::from(encoded)).expect("prost decode");
        let back = proto_batch_to_records(decoded);

        assert_eq!(back.len(), records.len());
        for (a, b) in back.iter().zip(records.iter()) {
            assert_eq!(a, b, "record mismatch after wire round-trip");
        }
        // The genuine zero timestamp survived as Some(0), not None.
        assert_eq!(back[2].metadata.timestamp_ms, Some(0));
    }

    /// A payload that is NEITHER valid JSON NOR valid MsgPack survives the wire
    /// round-trip byte-for-byte. If any codec ran on the payload in transit it
    /// would fail to parse or mutate the bytes -- proving the payload is opaque.
    #[test]
    fn non_codec_payload_survives_round_trip_opaque() {
        use prost::Message as _;

        // Random binary: not parseable as JSON or MsgPack.
        let raw: Vec<u8> = (0u8..=255).cycle().take(777).collect();
        let payload = Bytes::from(raw.clone());

        let records = vec![Record {
            payload,
            key: Some(Arc::from("k")),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        }];

        let encoded = records_to_proto(records).encode_to_vec();
        let decoded = proto::Batch::decode(Bytes::from(encoded)).expect("prost decode");
        let back = proto_batch_to_records(decoded);

        assert_eq!(back.len(), 1);
        assert_eq!(back[0].payload.as_ref(), raw.as_slice());
    }

    /// An empty batch round-trips to an empty batch.
    #[test]
    fn empty_batch_round_trips() {
        use prost::Message as _;

        let encoded = records_to_proto(Vec::new()).encode_to_vec();
        let decoded = proto::Batch::decode(Bytes::from(encoded)).expect("prost decode");
        let back = proto_batch_to_records(decoded);
        assert_eq!(back, [] as [crate::transport::work_batch::Record; 0]);
    }

    /// A large-ish batch (1000 small records) round-trips intact.
    #[test]
    fn large_batch_round_trips() {
        use prost::Message as _;

        let records: Vec<Record> = (0..1000u32)
            .map(|i| Record {
                payload: Bytes::from(format!("{{\"i\":{i}}}").into_bytes()),
                key: Some(Arc::from("bulk")),
                headers: vec![(Arc::from("seq"), Bytes::copy_from_slice(&i.to_le_bytes()))],
                metadata: RecordMeta {
                    timestamp_ms: Some(i64::from(i)),
                    format: PayloadFormat::Json,
                },
            })
            .collect();

        let encoded = records_to_proto(records.clone()).encode_to_vec();
        let decoded = proto::Batch::decode(Bytes::from(encoded)).expect("prost decode");
        let back = proto_batch_to_records(decoded);

        assert_eq!(back.len(), 1000);
        assert_eq!(back, records);
    }

    /// The proto `Record.payload` field is `bytes::Bytes` (not `Vec<u8>`).
    /// This is the build.rs `.bytes(".")` config taking effect. A regression to
    /// the default `Vec<u8>` would fail to compile this assignment.
    #[test]
    fn proto_payload_field_is_bytes_type() {
        let r = proto::Record {
            payload: Bytes::from_static(b"x"),
            ..Default::default()
        };
        let p: Bytes = r.payload;
        assert_eq!(p.as_ref(), b"x");
    }

    /// Empty key string maps to `None`, and `None` maps back to empty string.
    #[test]
    fn empty_key_maps_to_none() {
        let r = Record {
            payload: Bytes::from_static(b"x"),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        };
        let p = record_to_proto(r);
        assert_eq!(p.key, "");
        let back = record_from_proto(p);
        assert_eq!(back.key, None);
    }

    /// FORMAT_ARROW_IPC (no scalo equivalent) maps back to `Auto`.
    #[test]
    fn arrow_format_collapses_to_auto() {
        let p = proto::Record {
            payload: Bytes::from_static(b"x"),
            format: proto::Format::ArrowIpc.into(),
            ..Default::default()
        };
        let back = record_from_proto(p);
        assert_eq!(back.metadata.format, PayloadFormat::Auto);
    }
}
