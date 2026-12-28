// Project:   scalo
// File:      src/transport/wire_entries.rs
// Purpose:   Count a protobuf message's repeated entries before it is decoded
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A repeated entry costs two bytes on the wire and a whole struct once prost
//! decodes it, so a size limit alone doesn't bound what a message takes in
//! memory. The entries are counted from the wire bytes first.

use prost::bytes::Buf;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

/// Per message, `(field number, counted, nested message)` sorted by number. A
/// nested [`PACKED`] is a list of varints.
pub(crate) type Schema = [&'static [(u32, bool, Option<usize>)]];

/// In a [`Schema`], numbers packed into one field. Each takes 8 bytes decoded
/// and as little as one on the wire, so 32 of them count as an entry.
#[cfg(all(feature = "transport-otlp", feature = "http-server"))]
pub(crate) const PACKED: usize = usize::MAX;
#[cfg(not(all(feature = "transport-otlp", feature = "http-server")))]
const PACKED: usize = usize::MAX;

/// prost's nesting limit below the root, past which it refuses a message anyway.
pub(crate) const MAX_DEPTH: u32 = 100;

/// What a message holds, nested messages included.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Entries {
    /// Its repeated entries.
    pub(crate) entries: usize,
    /// The lists they are in, each a `Vec` once decoded.
    pub(crate) lists: usize,
}

/// The repeated entries in the `wire` bytes of `schema[message]`. `None` when
/// the bytes don't parse or nest more than `depth` levels below it. The count
/// ends past `max`, whatever follows, so a message far over it costs no more to
/// refuse than one just over.
pub(crate) fn entries(
    schema: &Schema,
    message: usize,
    mut wire: &[u8],
    depth: u32,
    max: usize,
) -> Option<Entries> {
    let fields = schema.get(message)?;
    let (mut total, mut lists) = (0_usize, 0_usize);
    // A bit for each field whose list has begun.
    let mut begun = 0_u32;
    while wire.has_remaining() && total <= max {
        let (tag, wire_type) = decode_key(&mut wire).ok()?;
        let place = fields
            .binary_search_by_key(&tag, |&(number, _, _)| number)
            .ok();
        let field = place.and_then(|at| Some((at, *fields.get(at)?)));
        let nesting = field.filter(|_| wire_type == WireType::LengthDelimited);
        let Some((at, (_, counted, nested))) = nesting else {
            // A packed field's number can come by itself.
            let is_number = field.is_some_and(|(_, (_, _, nested))| nested == Some(PACKED));
            total = total.checked_add(usize::from(is_number))?;
            skip_field(wire_type, tag, &mut wire, DecodeContext::default()).ok()?;
            continue;
        };
        let len = usize::try_from(decode_varint(&mut wire).ok()?).ok()?;
        let body = wire.get(..len)?;
        wire.advance(len);
        total = total.checked_add(usize::from(counted))?;
        let bit = 1_u32.checked_shl(u32::try_from(at).ok()?)?;
        if counted && begun & bit == 0 {
            begun |= bit;
            lists = lists.checked_add(1)?;
        }
        if nested == Some(PACKED) {
            total = total.checked_add(len.div_ceil(32))?;
        } else if let Some(nested) = nested {
            let left = max.saturating_sub(total);
            let inner = entries(schema, nested, body, depth.checked_sub(1)?, left)?;
            total = total.checked_add(inner.entries)?;
            lists = lists.checked_add(inner.lists)?;
        }
    }
    Some(Entries {
        entries: total,
        lists,
    })
}
