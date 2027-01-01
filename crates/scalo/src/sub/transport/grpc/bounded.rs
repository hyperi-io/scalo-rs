// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/bounded.rs
// Purpose:   The gRPC services' codec: prost, behind an entry count and a memory budget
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
//!
//! A service with a budget then reserves what the message takes decoded, before
//! prost runs. Each call brings its own [`Limits`].

use std::cell::Cell;
use std::marker::PhantomData;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Buf;
use prost::{Message, Name};
use tokio::task::futures::TaskLocalFuture;
use tonic::codec::{BufferSettings, Codec, DecodeBuf, Decoder};
use tonic::{Code, Status};
use tonic_prost::{ProstDecoder, ProstEncoder};

use super::proto;
use crate::http_server::whole::{reserve, too_large};
use crate::http_server::{Cause, Refusal};
use crate::transport::in_flight::{BytesKind, InFlight, InFlightBudget};
use crate::transport::wire_entries::{Entries, MAX_DEPTH, entries, widest};

/// The fields of every message the services carry, written by build.rs from
/// the proto descriptors.
#[allow(clippy::identity_op, reason = "generated code")]
mod schema {
    include!(concat!(env!("OUT_DIR"), "/wire_schema.rs"));
}

/// The `max_batch_records` default.
pub(crate) const DEFAULT_MAX_BATCH_RECORDS: usize = 1_000_000;

/// The most bytes an entry is longer as JSON than as protobuf: a float is 11 there and
/// 25 in JSON.
const JSON_ENTRY: usize = 16;

/// How the refusal of a message over the cap starts.
pub(crate) const OVER_CAP: &str = "gRPC message holds";

/// The most fields a message of the services has in the schema.
const FIELDS: usize = widest(schema::MESSAGES);

/// What a service's calls may decode. Each call carries it to its decoder, as
/// the generated service builds the codec with `Default`.
#[derive(Debug, Clone)]
pub(crate) struct Limits {
    max_entries: usize,
    budget: Option<InFlightBudget>,
}

impl Limits {
    /// `max_entries` a message, `0` being no cap, reserved from `budget`.
    pub(crate) fn new(max_entries: usize, budget: Option<InFlightBudget>) -> Self {
        let max_entries = match max_entries {
            0 => usize::MAX,
            max => max,
        };
        Self {
            max_entries,
            budget,
        }
    }
}

impl<S> tower::Layer<S> for Limits {
    type Service = Limited<S>;

    fn layer(&self, inner: S) -> Limited<S> {
        Limited {
            inner,
            limits: self.clone(),
        }
    }
}

/// A service whose calls decode within [`Limits`].
#[derive(Debug, Clone)]
pub(crate) struct Limited<S> {
    inner: S,
    limits: Limits,
}

impl<S: tower::Service<R>, R> tower::Service<R> for Limited<S> {
    type Response = S::Response;
    type Error = S::Error;
    type Future = TaskLocalFuture<Call, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), S::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: R) -> Self::Future {
        let call = Call {
            limits: Cell::new(Some(self.limits.clone())),
            held: Cell::new(None),
        };
        CALL.scope(call, self.inner.call(request))
    }
}

/// One call to a [`Limited`] service.
pub(crate) struct Call {
    /// Taken as the request's decoder is made, so a client the handler calls
    /// doesn't decode its answers within them.
    limits: Cell<Option<Limits>>,
    held: Cell<Option<Decoded>>,
}

/// The memory a request's message was decoded in.
#[derive(Debug)]
pub(crate) struct Decoded {
    pub(crate) in_flight: InFlight,
    /// The message's length.
    pub(crate) len: usize,
    /// The most its strings and numbers take as JSON with nothing to escape.
    #[cfg(feature = "transport-grpc-vector-compat")]
    json: usize,
    /// The code for one that can never fit.
    over_cap: Code,
}

impl Decoded {
    /// Reserve up to `kept` bytes, and give back all past them.
    pub(crate) fn keep(mut self, kept: usize) -> Result<InFlight, Status> {
        let more = kept.saturating_sub(self.in_flight.bytes());
        reserve(&mut self.in_flight, more, BytesKind::Arrived)
            .map_err(|refusal| turned_down(refusal, self.over_cap))?;
        self.in_flight.shrink_to(kept);
        Ok(self.in_flight)
    }
}

tokio::task_local! {
    static CALL: Call;
}

/// What the call's message was decoded in, once. `None` with no budget.
pub(crate) fn take_decoded() -> Option<Decoded> {
    CALL.try_with(|call| call.held.take()).ok().flatten()
}

/// The most the call's message takes as JSON when it is valid text with nothing to escape, 0
/// with no budget.
#[cfg(feature = "transport-grpc-vector-compat")]
pub(crate) fn json_len() -> usize {
    let len = CALL.try_with(|call| {
        let held = call.held.take();
        let len = held.as_ref().map_or(0, |held| held.json);
        call.held.set(held);
        len
    });
    len.unwrap_or(0)
}

/// `refusal` as a status, one that can never be taken having `over_cap`. It says so
/// to a sender when nothing in front of the service reads the refusal.
fn turned_down(refusal: Refusal, over_cap: Code) -> Status {
    if refusal.cause() != Cause::TooLarge {
        return refusal.into();
    }
    let mut status = Status::new(over_cap, refusal.message());
    status.set_source(Arc::new(refusal));
    status
}

/// The repeated entries in `wire`, a message of type `M`.
#[cfg(test)]
pub(crate) fn entries_of<M: Name>(wire: &[u8]) -> Option<usize> {
    let message = schema::message_index(M::PACKAGE, M::NAME)?;
    entries::<0>(schema::MESSAGES, message, wire, MAX_DEPTH, usize::MAX)
        .map(|counted| counted.count)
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
        let limits = CALL.try_with(|call| call.limits.take()).ok().flatten();
        BoundedDecoder {
            limits: limits.unwrap_or_else(|| Limits::new(DEFAULT_MAX_BATCH_RECORDS, None)),
            prost: ProstDecoder::default(),
            message: schema::message_index(U::PACKAGE, U::NAME),
            over_cap: over_cap::<U>(),
            json_entry: if U::PACKAGE == proto::Batch::PACKAGE {
                0
            } else {
                JSON_ENTRY
            },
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
    /// For each message: tonic decodes a second before it turns the call down.
    limits: Limits,
    /// `U` in `schema::MESSAGES`, which holds every message the services carry.
    message: Option<usize>,
    /// The code for a message over the cap.
    over_cap: Code,
    /// [`JSON_ENTRY`] for a message that becomes JSON.
    json_entry: usize,
}

impl<U: Message + Default> Decoder for BoundedDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        let Some(message) = self.message else {
            return self.prost.decode(buf);
        };
        let (max, len) = (self.limits.max_entries, buf.remaining());
        let Some(budget) = &self.limits.budget else {
            count::<0>(message, buf.chunk(), len, max, self.over_cap)?;
            return self.prost.decode(buf);
        };
        let counted = count::<FIELDS>(message, buf.chunk(), len, max, self.over_cap)?;
        let over_cap = self.over_cap;
        let json = len.saturating_add(counted.count.saturating_mul(self.json_entry));
        let in_flight =
            hold(budget, len, json, counted).map_err(|refusal| turned_down(refusal, over_cap))?;
        let decoded = self.prost.decode(buf)?;
        let held = Decoded {
            in_flight,
            len,
            #[cfg(feature = "transport-grpc-vector-compat")]
            json,
            over_cap,
        };
        let _ = CALL.try_with(|call| call.held.set(Some(held)));
        Ok(decoded)
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.prost.buffer_settings()
    }
}

/// Reserve what a message of `len` bytes takes while it is decoded and turned into
/// records: the message, its strings or the `json` they become, its lists and half as
/// much again for the records' own, and one string that is copied.
fn hold(
    budget: &InFlightBudget,
    len: usize,
    json: usize,
    counted: Entries,
) -> Result<InFlight, Refusal> {
    let lists = counted.held.saturating_add(counted.held / 2);
    let copied = counted.moved.max(counted.longest);
    let more = lists.saturating_add(copied).saturating_add(json);
    let (whole, most) = (len.saturating_add(more), budget.max_bytes());
    // Before any is asked for, or a full budget would have it sent again.
    if whole > most {
        let text = format!("it needs {whole} bytes in memory, over the {most} for every request");
        return Err(too_large("in_flight_bytes", &text));
    }
    let mut in_flight = budget.try_reserve(0).unwrap_or_else(InFlight::uncounted);
    reserve(&mut in_flight, len, BytesKind::Arrived)?;
    reserve(&mut in_flight, more, BytesKind::ToAllocate)?;
    Ok(in_flight)
}

/// What a message holds, or `over_cap` for one of more than `max` entries, and
/// `Internal` (prost's code) for one that doesn't parse. `chunk` is the whole
/// message, as tonic decodes from one contiguous buffer.
fn count<const FIELDS: usize>(
    message: usize,
    chunk: &[u8],
    len: usize,
    max: usize,
    over_cap: Code,
) -> Result<Entries, Status> {
    if chunk.len() < len {
        return Err(Status::internal("gRPC message split across buffers"));
    }
    match entries::<FIELDS>(schema::MESSAGES, message, chunk, MAX_DEPTH, max) {
        None => Err(Status::internal("failed to decode gRPC message")),
        Some(counted) if counted.count > max => Err(Status::new(
            over_cap,
            format!(
                "{OVER_CAP} more repeated entries than max_batch_records, or with_max_entries, allows ({max})"
            ),
        )),
        Some(counted) => Ok(counted),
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

    #[test]
    fn refuses_past_the_cap_before_decoding() {
        let wire = batch(4, 1);
        let batch = index::<proto::Batch>();
        let over = over_cap::<proto::Batch>();
        assert_eq!(over, Code::OutOfRange);
        for (max, code) in [(8, None), (7, Some(over)), (usize::MAX, None)] {
            let got = count::<0>(batch, &wire, wire.len(), max, over).err();
            assert_eq!(got.map(|s| s.code()), code, "max {max}");
        }
        let split = count::<0>(batch, &wire[..2], wire.len(), 100, over).err();
        assert_eq!(split.map(|s| s.code()), Some(Code::Internal));
        let bad = count::<0>(batch, &[0x0a, 0xff], 2, 100, over).err();
        assert_eq!(bad.map(|s| s.code()), Some(Code::Internal));
    }

    /// The count ends at the cap, so what follows isn't read.
    #[test]
    fn counting_ends_at_the_cap() {
        let bad = [0x0a, 0xff];
        let mut record = proto::Record {
            headers: vec![proto::Header::default(); 20],
            ..proto::Record::default()
        }
        .encode_to_vec();
        record.extend(bad);
        let in_a_record = [vec![0x0a, u8::try_from(record.len()).unwrap()], record].concat();
        let after_records = [batch(20, 0), bad.to_vec()].concat();
        let index = index::<proto::Batch>();
        for (what, wire) in [("in a record", in_a_record), ("after", after_records)] {
            for (max, code) in [(10, Code::OutOfRange), (100, Code::Internal)] {
                let got = count::<0>(index, &wire, wire.len(), max, Code::OutOfRange).err();
                assert_eq!(got.map(|s| s.code()), Some(code), "{what}, max {max}");
            }
        }
    }

    /// 16 MiB of empty records, which prost would build about 800 MiB for, is
    /// refused at the default cap.
    #[test]
    fn a_message_of_empty_records_is_refused_at_the_default() {
        let wire = [0x0a, 0x00].repeat(8 * 1024 * 1024);
        assert_eq!(entries_of::<proto::Batch>(&wire), Some(8 * 1024 * 1024));
        let refused = count::<0>(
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

        use prost::encoding::WireType;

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
            let refused = count::<0>(request, &wire, wire.len(), 600_000, over);
            assert_eq!(
                refused.err().map(|s| s.code()),
                Some(Code::ResourceExhausted)
            );
            assert!(count::<0>(request, &wire, wire.len(), 600_001, over).is_ok());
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
