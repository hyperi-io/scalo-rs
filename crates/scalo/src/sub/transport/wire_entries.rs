// Project:   scalo
// File:      crates/scalo/src/sub/transport/wire_entries.rs
// Purpose:   Count a protobuf message's repeated entries before it is decoded
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A repeated entry costs two bytes on the wire and a whole struct once prost
//! decodes it, so a size limit alone doesn't bound what a message takes in
//! memory. The entries are counted from the wire bytes first, and what their lists
//! take where a caller reserves it.

use prost::bytes::Buf;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};

/// Per message, `(field number, entry size, nested message)` sorted by number.
/// The entry size is what one entry of the list takes decoded, in bytes, and 0
/// for a field that isn't a list. A nested [`PACKED`] or [`FIXED`] is a list of
/// numbers.
pub(crate) type Schema = [&'static [(u32, usize, Option<usize>)]];

/// In a [`Schema`], varints packed into one field. Each takes 8 bytes decoded
/// and as little as one on the wire, so 32 of them count as an entry.
pub(crate) const PACKED: usize = usize::MAX;

/// In a [`Schema`], 8-byte numbers packed into one field. They count as no
/// entry, since each takes as much on the wire.
pub(crate) const FIXED: usize = usize::MAX - 1;

/// prost's nesting limit below the root, past which it refuses a message anyway.
pub(crate) const MAX_DEPTH: u32 = 100;

/// The most fields a message of `schema` has.
pub(crate) const fn widest(schema: &Schema) -> usize {
    let (mut most, mut at) = (0, 0);
    while at < schema.len() {
        if schema[at].len() > most {
            most = schema[at].len();
        }
        at += 1;
    }
    most
}

/// What a message holds, nested messages included.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Entries {
    /// Its repeated entries.
    pub(crate) count: usize,
    /// The bytes its lists take once decoded, each as large as it grew to.
    pub(crate) held: usize,
    /// The most bytes held beside those while it decodes: the old buffer of a
    /// list or a string as it moves to a larger one.
    pub(crate) moved: usize,
    /// The longest string or bytes field, in bytes.
    pub(crate) longest: usize,
}

/// The entries a `Vec` that grew to `len` one push at a time has room for.
pub(crate) const fn room_for(len: usize) -> usize {
    match len {
        0 => 0,
        1..=4 => 4,
        _ => match len.checked_next_power_of_two() {
            Some(room) => room,
            None => usize::MAX,
        },
    }
}

/// One field of the message being walked.
#[derive(Clone, Copy, Default)]
struct Field {
    /// The entries of a list.
    len: usize,
    /// How often a message that isn't in a list came.
    times: usize,
    /// The longest of those, in bytes.
    longest: usize,
    /// What the nested messages hold.
    held: usize,
    moved: usize,
}

impl Field {
    /// What the field holds and moves, `size` being an entry's.
    fn total(self, size: usize) -> (usize, usize) {
        if self.times > 1 {
            // The parts go into one message, whose lists and strings grow on from
            // part to part. A list has room for at most twice its entries.
            let held = self.held.saturating_mul(2);
            return (held, held.max(self.longest));
        }
        let list = room_for(self.len).saturating_mul(size);
        (self.held.saturating_add(list), self.moved.max(list / 2))
    }
}

/// The repeated entries in the `wire` bytes of `schema[message]`, and what they
/// take where `FIELDS` is the most fields a message of the schema has, 0 leaving
/// that out. `None` when the bytes don't parse or nest more than
/// `depth` levels below it. The count ends past `max`, whatever follows, so a
/// message far over it costs no more to refuse than one just over.
pub(crate) fn entries<const FIELDS: usize>(
    schema: &Schema,
    message: usize,
    mut wire: &[u8],
    depth: u32,
    max: usize,
) -> Option<Entries> {
    let fields = schema.get(message)?;
    let is_sized = const { FIELDS > 0 };
    let mut sizes = [Field::default(); FIELDS];
    let (mut total, mut moved, mut longest) = (0_usize, 0_usize, 0_usize);
    let mut last_skipped = 0;
    while wire.has_remaining() && total <= max {
        let (tag, wire_type) = decode_key(&mut wire).ok()?;
        let place = fields
            .binary_search_by_key(&tag, |&(number, _, _)| number)
            .ok();
        let field = place.and_then(|at| Some((at, *fields.get(at)?)));
        let nesting = field.filter(|_| wire_type == WireType::LengthDelimited);
        let Some((at, (_, size, nested))) = nesting else {
            let left = wire.len();
            skip_field(wire_type, tag, &mut wire, DecodeContext::default()).ok()?;
            // A packed field's number can come by itself.
            if let Some((at, (_, _, Some(kind @ (PACKED | FIXED))))) = field {
                total = total.checked_add(usize::from(kind == PACKED))?;
                if is_sized {
                    sizes.get_mut(at)?.len += 1;
                }
            } else if is_sized && wire_type == WireType::LengthDelimited {
                let string = left - wire.len();
                longest = longest.max(string);
                // A string that comes again can move to a larger buffer.
                if tag <= last_skipped {
                    moved = moved.max(string);
                }
                last_skipped = last_skipped.max(tag);
            }
            continue;
        };
        let len = usize::try_from(decode_varint(&mut wire).ok()?).ok()?;
        let body = wire.get(..len)?;
        wire.advance(len);
        let list = match nested {
            Some(PACKED) => {
                total = total.checked_add(len.div_ceil(32))?;
                // A varint ends in its one byte without the high bit.
                if is_sized {
                    body.iter().filter(|byte| byte.is_ascii()).count()
                } else {
                    0
                }
            }
            Some(FIXED) => len / 8,
            _ => usize::from(size > 0),
        };
        let mut inner = Entries::default();
        if !matches!(nested, Some(PACKED | FIXED)) {
            total = total.checked_add(list)?;
            if let Some(nested) = nested {
                let left = max.saturating_sub(total);
                inner = entries::<FIELDS>(schema, nested, body, depth.checked_sub(1)?, left)?;
                total = total.checked_add(inner.count)?;
            }
        }
        if is_sized {
            let field = sizes.get_mut(at)?;
            field.len += list;
            field.times += usize::from(size == 0);
            field.longest = field.longest.max(len);
            field.held = field.held.saturating_add(inner.held);
            field.moved = field.moved.max(inner.moved);
            longest = longest.max(inner.longest);
        }
    }
    let mut held = 0_usize;
    if is_sized {
        for (field, &(_, size, _)) in sizes.iter().zip(*fields) {
            let (more, old) = field.total(size);
            held = held.saturating_add(more);
            moved = moved.max(old);
        }
    }
    Some(Entries {
        count: total,
        held,
        moved,
        longest,
    })
}
