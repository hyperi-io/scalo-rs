// Project:   scalo
// File:      crates/scalo/src/sub/framing/mod.rs
// Purpose:   Batch framing: many encoded records in one unit, and back
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Where one encoded record ends and the next begins, in a unit that holds
//! many: a request body, a file, a message, a byte stream.
//!
//! A [`Framing`] takes records the record codec already turned into bytes and
//! never looks inside one. Each framing says whether its units append (two
//! units back to back decode as the records of both, so a file can grow) and
//! whether it decodes as a stream (a `StreamDecoder` hands records out before
//! the input ends).
//!
//! | Name | One unit | Appends | Streams |
//! |---|---|---|---|
//! | `ndjson` | each record then `\n`, unless it ends in one | yes | yes |
//! | `lf` | each record then `\n` | yes | yes |
//! | `octet_counting` | each record as `<length> <record>`, RFC 6587 | yes | yes |
//! | `json_concat` | the records back to back, each any JSON value | yes | no |
//! | `json_array` | `[r1,r2]` | no | no |
//! | `json_wrapped` | `{"<key>":[r1,r2]}` | no | no |
//! | `single` | one record as it is | no | no |
//!
//! [`FramingConfig`] builds one by name, and [`register_framing`] adds an app's
//! own under a name config can then select. The guide is `docs/transport/framing.md`.
//!
//! ```
//! use scalo::framing::{DecodeLimits, Framing, Ndjson};
//!
//! let records: [&[u8]; 2] = [br#"{"a":1}"#, br#"{"b":2}"#];
//! let mut unit = Vec::new();
//! assert_eq!(Ndjson.encode(&records, &mut unit), 2);
//! assert_eq!(unit, b"{\"a\":1}\n{\"b\":2}\n");
//!
//! let decoded = Ndjson.decode(&unit, &DecodeLimits::UNBOUNDED).unwrap();
//! assert_eq!(decoded.records, records);
//! ```

use std::fmt::{NumBuffer, Write as _};
use std::ops::Range;
use std::sync::Arc;

pub use grippo::framing::CarriageReturns;
use grippo::framing::{ScanStep, Scanner, StreamConfig, StreamSplit};
use serde::{Deserialize, Serialize};

use crate::registry::{Registry, RegistryError};

/// Why a unit did not decode.
///
/// Structure only: a JSON framing finds where each value ends but never
/// parses one, so `[1,nul]` frames as two records and the parser downstream
/// refuses the second.
#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum FramingError {
    /// The value under the wrapping key is not an array.
    #[error("json-array framing: expected opening '[', found {0}")]
    NotAnArray(String),

    /// The unit did not start, after whitespace, with `{`.
    #[error("json framing: expected opening '{{', found {0}")]
    NotAnObject(String),

    /// The wrapping object has no member of this name.
    #[error("json framing: no '{0}' member holds the records")]
    MissingKey(String),

    /// The unit ended inside an array, a string, or a frame its framing could not end.
    #[error("framing: unexpected end of input (unterminated array, string or frame)")]
    UnexpectedEof,

    /// A value position held nothing (leading, trailing, or doubled comma).
    #[error("json framing: empty element at byte offset {0} (stray comma)")]
    EmptyElement(usize),

    /// A container closed that was never opened.
    #[error("json framing: unbalanced closing bracket at byte offset {0}")]
    Unbalanced(usize),

    /// Bytes other than whitespace followed the last value.
    #[error("json framing: trailing garbage after the closing bracket at byte offset {0}")]
    TrailingGarbage(usize),

    /// A byte the structure has no place for.
    #[error("json framing: unexpected byte at offset {0}")]
    UnexpectedByte(usize),

    /// The unit is over [`DecodeLimits::max_decoded_bytes`].
    #[error("framing: a unit of {len} bytes is over max_decoded_bytes {max}")]
    TooLarge {
        /// The unit's length.
        len: usize,
        /// The limit.
        max: usize,
    },

    /// The unit holds more records than [`DecodeLimits::max_records`].
    #[error("framing: a unit of more than max_records {max} records")]
    TooManyRecords {
        /// The limit.
        max: usize,
    },

    /// `StreamDecoder` was given a framing that decodes whole units only.
    #[error("framing: this framing decodes whole units, not a stream")]
    NotAStream,

    /// [`FramingConfig::build`] was given a name nothing is registered under.
    #[error(
        "framing: no framing is named '{name}': built-in are {builtin}, registered are [{registered}]"
    )]
    Unknown {
        /// The name asked for.
        name: String,
        /// The built-in names.
        builtin: String,
        /// The names apps registered.
        registered: String,
    },
}

/// Bounds on what decoding takes in.
///
/// There is no default: set them from config for input this process did not
/// write, or use [`UNBOUNDED`](Self::UNBOUNDED) for input it did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecodeLimits {
    /// Largest unit [`Framing::decode`] takes, counted after any content
    /// decoding: a gzip body is held to this once inflated, and to the
    /// transport's own body limit as it arrives.
    pub max_decoded_bytes: usize,
    /// Largest record. A longer one is left out of the records and reported
    /// as oversize. An LF line counts the carriage returns before its `\n`.
    pub max_record_bytes: usize,
    /// Largest octet count taken as a frame. A frame between
    /// `max_record_bytes` and this is skipped whole. A count over it is not
    /// trusted, and the bytes from it to the next `\n` are read as an LF line.
    /// Read as at least `max_record_bytes`.
    pub max_frame_bytes: usize,
    /// Most records [`Framing::decode`] takes from one unit, those over
    /// `max_record_bytes` and malformed items included. A unit with more is
    /// refused whole at the first one past the limit, so its sender can retry
    /// it smaller and nothing past the limit is held. A `StreamDecoder` has no
    /// unit and does not read it.
    pub max_records: usize,
}

impl DecodeLimits {
    /// No bound, for bytes this process wrote itself.
    pub const UNBOUNDED: Self = Self {
        max_decoded_bytes: usize::MAX,
        max_record_bytes: usize::MAX,
        max_frame_bytes: usize::MAX,
        max_records: usize::MAX,
    };

    /// The usual `max_records` for input from outside: 100000.
    pub const DEFAULT_MAX_RECORDS: usize = 100_000;

    /// Refuse a unit over `max_decoded_bytes`.
    ///
    /// # Errors
    ///
    /// [`FramingError::TooLarge`].
    pub fn check(&self, unit: &[u8]) -> Result<(), FramingError> {
        if unit.len() > self.max_decoded_bytes {
            return Err(FramingError::TooLarge {
                len: unit.len(),
                max: self.max_decoded_bytes,
            });
        }
        Ok(())
    }

    /// Refuse one more record in a unit that holds `held`, when `held` is
    /// already `max_records`.
    ///
    /// # Errors
    ///
    /// [`FramingError::TooManyRecords`].
    pub fn check_records(&self, held: usize) -> Result<(), FramingError> {
        if held >= self.max_records {
            return Err(FramingError::TooManyRecords {
                max: self.max_records,
            });
        }
        Ok(())
    }
}

/// The records of one unit, borrowed from it.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Decoded<'a> {
    /// The records, in order.
    pub records: Vec<&'a [u8]>,
    /// Records over `max_record_bytes`, whole and in order, left out of `records`.
    pub oversize: Vec<&'a [u8]>,
    /// The bytes of each item the framing could not read, in order, left out of
    /// `records` while the items around it decode. Only the JSON framings
    /// report one: bytes no value starts with, and in an array a stray comma,
    /// bytes before the `[` or after the `]`. None is empty.
    pub malformed: Vec<&'a [u8]>,
}

impl<'a> Decoded<'a> {
    /// `records` sorted into those within `limits.max_record_bytes` and those over it.
    #[must_use]
    pub fn from_records(
        records: impl IntoIterator<Item = &'a [u8]>,
        limits: &DecodeLimits,
    ) -> Self {
        let mut decoded = Self::default();
        for record in records {
            if record.len() > limits.max_record_bytes {
                decoded.oversize.push(record);
            } else {
                decoded.records.push(record);
            }
        }
        decoded
    }
}

/// The frame at the front of a stream buffer, as [`Framing::split`] finds it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Split {
    /// `len` bytes are one frame, and `record` is where its record sits.
    Record {
        /// The record, as a range of the buffer.
        record: Range<usize>,
        /// The frame's bytes, from the front of the buffer.
        len: usize,
    },
    /// `len` bytes are a frame with no record, such as a blank line.
    Skip {
        /// The frame's bytes, from the front of the buffer.
        len: usize,
    },
    /// `len` bytes start a frame whose record is over `max_record_bytes`.
    Oversize {
        /// The record, or as much of it as the buffer holds, as a range of it.
        record: Range<usize>,
        /// The frame's bytes in the buffer, from its front.
        len: usize,
        /// What of the frame is still to come, `None` when it ends in the buffer.
        rest: Option<Rest>,
    },
    /// The buffer holds no whole frame yet.
    More,
}

/// The part of an oversize frame still to come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rest {
    /// This many bytes more.
    Bytes(u64),
    /// Everything to the next `\n`, inclusive, or to the end of input.
    Line,
}

/// Puts many encoded records in one unit, and splits a unit back into them.
///
/// An app's own framing implements [`encode`](Self::encode), and either
/// [`decode`](Self::decode) for whole units, or [`streams`](Self::streams) and
/// [`split`](Self::split) for a stream, which the default `decode` then uses.
/// [`register_framing`] has a worked example.
pub trait Framing: Send + Sync + std::fmt::Debug {
    /// The MIME type of a unit, for an HTTP `Content-Type`.
    fn content_type(&self) -> &'static str;

    /// Whether a unit appended to another decodes as the records of both.
    fn appends(&self) -> bool;

    /// Whether [`split`](Self::split) takes frames off the front of a stream.
    fn streams(&self) -> bool {
        false
    }

    /// Frame the leading records of `records` as one unit, appended to `out`,
    /// and return how many it took: all of them, unless the framing holds
    /// fewer in a unit, and never none of a non-empty slice.
    #[must_use]
    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize;

    /// The records of one whole unit. The default splits it with
    /// [`split`](Self::split), the end of the unit ending its last frame.
    ///
    /// # Errors
    ///
    /// [`FramingError`] when the unit is over `limits.max_decoded_bytes`,
    /// holds more than `limits.max_records` records, or is not well framed. An
    /// app's own `decode` refuses the record past the limit with
    /// [`DecodeLimits::check_records`].
    fn decode<'a>(
        &self,
        unit: &'a [u8],
        limits: &DecodeLimits,
    ) -> Result<Decoded<'a>, FramingError> {
        if let Some(LineSplit(lines)) = self.lines() {
            return decode_lines(lines, unit, limits);
        }
        limits.check(unit)?;
        let mut decoded = Decoded::default();
        let mut at = 0;
        while let Some(rest) = unit.get(at..).filter(|rest| !rest.is_empty()) {
            let held = decoded.records.len() + decoded.oversize.len();
            let len = match self.split(rest, 0, limits, true)? {
                Split::Record { record, len } => {
                    limits.check_records(held)?;
                    decoded.records.push(&rest[record]);
                    len
                }
                Split::Oversize {
                    record,
                    len,
                    rest: None,
                } => {
                    limits.check_records(held)?;
                    decoded.oversize.push(&rest[record]);
                    len
                }
                Split::Skip { len } => len,
                Split::Oversize { rest: Some(_), .. } | Split::More => 0,
            };
            if len == 0 {
                return Err(FramingError::UnexpectedEof);
            }
            at += len;
        }
        Ok(decoded)
    }

    /// Find the frame at the front of `buf`. `seen` bytes of it were there at
    /// the last call, which answered [`Split::More`], so a search for a
    /// delimiter can start there. `at_end` says nothing follows `buf`.
    ///
    /// # Errors
    ///
    /// [`FramingError::NotAStream`], the default, from a framing that does
    /// not stream. A stream framing errs only at the end of input, on a frame
    /// it cannot end.
    fn split(
        &self,
        buf: &[u8],
        seen: usize,
        limits: &DecodeLimits,
        at_end: bool,
    ) -> Result<Split, FramingError> {
        let _ = (buf, seen, limits, at_end);
        Err(FramingError::NotAStream)
    }

    /// The line split a built-in framing decodes and streams with. Only
    /// scalo's own framings can name one, so an app's leaves it `None`.
    #[doc(hidden)]
    fn lines(&self) -> Option<LineSplit> {
        None
    }
}

/// A built-in line split, as [`Framing::lines`] names it.
#[doc(hidden)]
#[derive(Debug, Clone, Copy)]
pub struct LineSplit(Lines);

/// The splits of grippo's scanner that scalo's built-in framings read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Lines {
    Lf,
    Ndjson,
    Octets(CarriageReturns),
    JsonConcat,
    JsonArray,
}

impl Lines {
    /// Whether the split reads JSON values, which the scanner can report
    /// malformed and cut short, as a line split can't.
    const fn is_json(self) -> bool {
        matches!(self, Self::JsonConcat | Self::JsonArray)
    }

    /// grippo's scanner settings for this split, keeping `keep_head` bytes of
    /// an oversize frame.
    fn config(self, limits: &DecodeLimits, keep_head: usize) -> StreamConfig {
        let mut config = StreamConfig::default();
        config.split = match self {
            Self::Octets(_) => StreamSplit::OctetCounted,
            Self::Lf | Self::Ndjson => StreamSplit::Lf,
            Self::JsonConcat => StreamSplit::JsonConcat,
            Self::JsonArray => StreamSplit::JsonArray,
        };
        config.max_bytes = limits.max_record_bytes;
        config.max_frame_bytes = limits.max_frame_bytes;
        config.carriage_returns = match self {
            Self::Octets(carriage_returns) => carriage_returns,
            Self::Lf | Self::Ndjson | Self::JsonConcat | Self::JsonArray => CarriageReturns::Strip,
        };
        config.strip_bom = self.is_json();
        config.keep_head = keep_head;
        config
    }

    /// The record in `buf[record]`: an ndjson line, and an octet-counting
    /// line the end of input cut off, lose the ASCII whitespace around them.
    fn trim(self, buf: &[u8], record: Range<usize>, consume: usize, at_end: bool) -> Range<usize> {
        let trim = match self {
            Self::Lf | Self::JsonConcat | Self::JsonArray => false,
            Self::Ndjson => true,
            Self::Octets(_) => {
                let counted = record.start >= 2
                    && buf[record.start - 1] == b' '
                    && buf[record.start - 2].is_ascii_digit();
                at_end && consume == buf.len() && buf.last() != Some(&b'\n') && !counted
            }
        };
        if !trim {
            return record;
        }
        let inner = without_whitespace(&buf[record.clone()]);
        record.start + inner.start..record.start + inner.end
    }

    /// The record of the oversize frame in `frame`, which the scanner gave
    /// `len` bytes: a JSON value is the last `len` bytes, a counted frame's
    /// bytes after its header, else the last line without its `\n`.
    fn oversize<'a>(self, frame: &'a [u8], len: u64, limits: &DecodeLimits) -> &'a [u8] {
        if self.is_json() {
            let len = usize::try_from(len).unwrap_or(usize::MAX);
            return &frame[frame.len().saturating_sub(len)..];
        }
        if matches!(self, Self::Octets(_))
            && let Some(at) = counted_record(frame, limits)
        {
            return &frame[at..];
        }
        let line = frame.trim_suffix(b"\n");
        let from = line
            .iter()
            .rposition(|&b| b == b'\n')
            .map_or_default(|i| i + 1);
        &line[from..]
    }
}

/// Where the record of the counted frame in `frame` starts, after any blank
/// lines before its header, or `None` when the frame is not counted.
fn counted_record(frame: &[u8], limits: &DecodeLimits) -> Option<usize> {
    let start = frame.iter().position(|b| !b.is_ascii_whitespace())?;
    let header = &frame[start..];
    if !matches!(header.first(), Some(b'1'..=b'9')) {
        return None;
    }
    let digits = header.iter().take_while(|b| b.is_ascii_digit()).count();
    let count: usize = std::str::from_utf8(&header[..digits]).ok()?.parse().ok()?;
    let trusted = count <= limits.max_frame_bytes.max(limits.max_record_bytes);
    (trusted && header.get(digits..digits + 2) == Some(b" <")).then_some(start + digits + 1)
}

/// The records of `unit` under a built-in split. The bytes of each item the
/// scanner reports malformed go to `Decoded::malformed`. Elements a missing
/// comma separates are one malformed item, from the first one's start to the
/// last one's end, so no half of a broken pair loads.
///
/// # Errors
///
/// [`FramingError`] for a unit over a limit, and for a JSON value or array
/// the end of the unit cut short.
fn decode_lines<'a>(
    lines: Lines,
    unit: &'a [u8],
    limits: &DecodeLimits,
) -> Result<Decoded<'a>, FramingError> {
    limits.check(unit)?;
    let mut scanner = Scanner::new(&lines.config(limits, 0));
    let mut decoded = Decoded::default();
    // Where the frame being read began, so an oversize one is handed back whole.
    let (mut at, mut start) = (0, 0);
    // The record just pushed, and the elements missing commas join.
    let mut last: Option<Range<usize>> = None;
    let mut joined: Option<Joined> = None;
    loop {
        let rest = &unit[at..];
        let held = decoded.records.len() + decoded.oversize.len() + decoded.malformed.len();
        let step = scanner.next(rest, true);
        if !matches!(
            step,
            ScanStep::Record { .. } | ScanStep::Malformed { .. } | ScanStep::Skip { .. }
        ) {
            flush_joined(&mut joined, unit, &mut decoded, limits, held)?;
        }
        match step {
            ScanStep::Record { consume, record } => {
                let record = lines.trim(rest, record, consume, true);
                if !record.is_empty() {
                    let span = at + record.start..at + record.end;
                    match joined.as_mut() {
                        Some(run) if run.due => {
                            run.span.end = span.end;
                            run.due = false;
                            run.elements += 1;
                        }
                        _ => {
                            flush_joined(&mut joined, unit, &mut decoded, limits, held)?;
                            limits.check_records(held)?;
                            decoded.records.push(&unit[span.clone()]);
                        }
                    }
                    last = Some(span);
                }
                at += consume;
                start = at;
            }
            ScanStep::Oversize {
                consume, len, cut, ..
            } => {
                last = None;
                limits.check_records(held)?;
                at += consume;
                decoded
                    .oversize
                    .push(lines.oversize(&unit[start..at], len, limits));
                start = at;
                if cut && lines.is_json() {
                    return Err(FramingError::UnexpectedEof);
                }
            }
            // A missing comma is a report with no bytes of its own.
            ScanStep::Malformed {
                consume, offset, ..
            } => {
                at += consume;
                let from = usize::try_from(offset).map_or(at, |offset| offset.min(at));
                let item = &unit[from..at];
                let item = &item[without_whitespace(item)];
                if item.is_empty() {
                    // A missing comma: the element before it joins the next.
                    if let Some(run) = joined.as_mut() {
                        run.due = true;
                    } else if let Some(span) = last.take() {
                        decoded.records.pop();
                        joined = Some(Joined {
                            span,
                            due: true,
                            elements: 1,
                        });
                    }
                } else {
                    flush_joined(&mut joined, unit, &mut decoded, limits, held)?;
                    last = None;
                    limits.check_records(held)?;
                    decoded.malformed.push(item);
                }
                if !scanner.discarding() {
                    start = at;
                }
            }
            ScanStep::Skip { consume } if consume > 0 => {
                at += consume;
                if !scanner.discarding() {
                    start = at;
                }
            }
            // The unit ended inside a JSON value, or inside an array before its `]`.
            ScanStep::Cut { len } if lines.is_json() => {
                if len > 0 {
                    limits.check_records(held)?;
                }
                return Err(FramingError::UnexpectedEof);
            }
            // A counted frame the end of the unit cut short is dropped.
            _ => break,
        }
    }
    let held = decoded.records.len() + decoded.oversize.len() + decoded.malformed.len();
    flush_joined(&mut joined, unit, &mut decoded, limits, held)?;
    Ok(decoded)
}

/// Elements a missing comma separates, from the first one's start to the last one's end.
struct Joined {
    span: Range<usize>,
    /// A missing comma was reported and the next element has not come.
    due: bool,
    elements: usize,
}

/// Report the elements missing commas joined as one malformed item. A lone
/// element, where no second one followed the report, is a record again.
fn flush_joined<'a>(
    joined: &mut Option<Joined>,
    unit: &'a [u8],
    decoded: &mut Decoded<'a>,
    limits: &DecodeLimits,
    held: usize,
) -> Result<(), FramingError> {
    if let Some(run) = joined.take() {
        limits.check_records(held)?;
        let item = &unit[run.span];
        if run.elements == 1 {
            decoded.records.push(item);
        } else {
            decoded.malformed.push(item);
        }
    }
    Ok(())
}

/// Newline-delimited JSON: each record then `\n`, unless it already ends in
/// one. Decoding trims ASCII whitespace from each line and skips blank ones.
#[derive(Debug, Clone, Copy, Default)]
pub struct Ndjson;

impl Framing for Ndjson {
    fn content_type(&self) -> &'static str {
        "application/x-ndjson"
    }

    fn appends(&self) -> bool {
        true
    }

    fn streams(&self) -> bool {
        true
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        for record in records {
            out.extend_from_slice(record);
            if record.last() != Some(&b'\n') {
                out.push(b'\n');
            }
        }
        records.len()
    }

    fn lines(&self) -> Option<LineSplit> {
        Some(LineSplit(Lines::Ndjson))
    }
}

/// Lines: each record then `\n`. Decoding drops the `\n` and every `\r`
/// before it, skips empty lines, and reads a last line cut off by the end of
/// input as a record.
#[derive(Debug, Clone, Copy, Default)]
pub struct Lf;

impl Framing for Lf {
    fn content_type(&self) -> &'static str {
        "text/plain"
    }

    fn appends(&self) -> bool {
        true
    }

    fn streams(&self) -> bool {
        true
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        for record in records {
            out.extend_from_slice(record);
            out.push(b'\n');
        }
        records.len()
    }

    fn lines(&self) -> Option<LineSplit> {
        Some(LineSplit(Lines::Lf))
    }
}

/// RFC 6587 octet counting: each syslog record as its length in ASCII digits,
/// a space, then the record, which starts with its `<PRI>`.
///
/// Decoding reads a frame as counted only when it is a count starting 1 to 9,
/// one space, then `<`. Anything else is an LF line, so a stream can mix the
/// two, and a line such as `2026 Oct 11 ...` never swallows what follows it.
/// An LF line keeps or strips the `\r`s before its `\n` as
/// [`CarriageReturns`] says, stripping by default.
/// A record that is empty or does not start with `<` encodes, but decodes as
/// an LF line. A counted frame over `max_record_bytes` but within
/// `max_frame_bytes` is skipped whole. A count over `max_frame_bytes` is not
/// trusted: the bytes to the next `\n` are read as an LF line and counting
/// resumes after it.
///
/// At the end of input a counted frame cut short is dropped, or reported as
/// oversize when its count is over `max_record_bytes`. A last line with no
/// `\n` loses its ASCII whitespace, and is dropped when nothing is left.
#[derive(Debug, Clone, Copy, Default)]
pub struct OctetCounting {
    carriage_returns: CarriageReturns,
}

impl OctetCounting {
    /// Octet counting whose LF lines keep or strip the `\r`s before their `\n`.
    #[must_use]
    pub const fn new(carriage_returns: CarriageReturns) -> Self {
        Self { carriage_returns }
    }
}

impl Framing for OctetCounting {
    fn content_type(&self) -> &'static str {
        "text/plain"
    }

    fn appends(&self) -> bool {
        true
    }

    fn streams(&self) -> bool {
        true
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        let mut digits = NumBuffer::new();
        for record in records {
            out.extend_from_slice(record.len().format_into(&mut digits).as_bytes());
            out.push(b' ');
            out.extend_from_slice(record);
        }
        records.len()
    }

    fn lines(&self) -> Option<LineSplit> {
        Some(LineSplit(Lines::Octets(self.carriage_returns)))
    }
}

/// JSON values back to back, with optional whitespace between them. A value is
/// an object, an array, a string, a number or a literal, framed and never
/// parsed. Bytes no value starts with are a bad item, reported in
/// [`Decoded::malformed`] with the values around it still decoded, and a value
/// the unit ends inside is [`FramingError::UnexpectedEof`].
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonConcat;

impl Framing for JsonConcat {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn appends(&self) -> bool {
        true
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        for record in records {
            out.extend_from_slice(record);
        }
        records.len()
    }

    fn decode<'a>(
        &self,
        unit: &'a [u8],
        limits: &DecodeLimits,
    ) -> Result<Decoded<'a>, FramingError> {
        decode_lines(Lines::JsonConcat, unit, limits)
    }
}

/// A JSON array of the records: `[r1,r2]`, each element any JSON value, framed
/// and never parsed. A bad item is reported in [`Decoded::malformed`] with the
/// elements around it still decoded: a unit that is not an array, bytes after
/// its `]` and a stray comma. Elements a missing comma separates are one
/// malformed item. A unit that ends before the `]` is
/// [`FramingError::UnexpectedEof`].
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonArray;

impl Framing for JsonArray {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn appends(&self) -> bool {
        false
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        encode_array(records, out);
        records.len()
    }

    fn decode<'a>(
        &self,
        unit: &'a [u8],
        limits: &DecodeLimits,
    ) -> Result<Decoded<'a>, FramingError> {
        decode_lines(Lines::JsonArray, unit, limits)
    }
}

/// A JSON object holding the records' array under one key: `{"key":[r1,r2]}`.
/// Decoding ignores the object's other members.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JsonWrapped {
    /// The key, JSON-escaped.
    key: String,
}

impl JsonWrapped {
    /// Wrap the array under `key`.
    #[must_use]
    pub fn new(key: &str) -> Self {
        let mut escaped = String::with_capacity(key.len());
        for c in key.chars() {
            match c {
                '"' => escaped.push_str("\\\""),
                '\\' => escaped.push_str("\\\\"),
                c if u32::from(c) < 0x20 => {
                    let _ = write!(escaped, "\\u{:04x}", u32::from(c));
                }
                c => escaped.push(c),
            }
        }
        Self { key: escaped }
    }

    /// The members of the object whose `{` is at `open`, the elements of the
    /// array under the key, and the index past its `}`.
    fn members(
        &self,
        unit: &[u8],
        open: usize,
        limits: &DecodeLimits,
    ) -> Result<(Option<Vec<Range<usize>>>, usize), FramingError> {
        let mut elements = None;
        let mut at = skip_whitespace(unit, open + 1);
        if unit.get(at) == Some(&b'}') {
            return Ok((elements, at + 1));
        }
        loop {
            expect(unit, at, b'"')?;
            let key_end = string_end(unit, at)?;
            let key = &unit[at + 1..key_end - 1];
            at = skip_whitespace(unit, key_end);
            expect(unit, at, b':')?;
            at = skip_whitespace(unit, at + 1);
            if key == self.key.as_bytes() && elements.is_none() {
                if unit.get(at) != Some(&b'[') {
                    return Err(FramingError::NotAnArray(found(unit, at)));
                }
                let (array, after) = array_elements(unit, at, limits)?;
                elements = Some(array);
                at = skip_whitespace(unit, after);
            } else {
                let end = value_end(unit, at, b'}')?;
                if end == at {
                    return Err(FramingError::EmptyElement(at));
                }
                at = end;
            }
            match unit.get(at) {
                Some(b',') => at = skip_whitespace(unit, at + 1),
                Some(b'}') => return Ok((elements, at + 1)),
                Some(_) => return Err(FramingError::UnexpectedByte(at)),
                None => return Err(FramingError::UnexpectedEof),
            }
        }
    }
}

impl Framing for JsonWrapped {
    fn content_type(&self) -> &'static str {
        "application/json"
    }

    fn appends(&self) -> bool {
        false
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        out.extend_from_slice(b"{\"");
        out.extend_from_slice(self.key.as_bytes());
        out.extend_from_slice(b"\":");
        encode_array(records, out);
        out.push(b'}');
        records.len()
    }

    fn decode<'a>(
        &self,
        unit: &'a [u8],
        limits: &DecodeLimits,
    ) -> Result<Decoded<'a>, FramingError> {
        limits.check(unit)?;
        let open = skip_leading(unit);
        if unit.get(open) != Some(&b'{') {
            return Err(FramingError::NotAnObject(found(unit, open)));
        }
        let (elements, after) = self.members(unit, open, limits)?;
        end_of_unit(unit, after)?;
        let elements = elements.ok_or_else(|| FramingError::MissingKey(self.key.clone()))?;
        Ok(Decoded::from_records(
            elements.into_iter().map(|range| &unit[range]),
            limits,
        ))
    }
}

/// One record per unit, as it is: an HTTP request, a message, a datagram.
#[derive(Debug, Clone, Copy, Default)]
pub struct Single;

impl Framing for Single {
    fn content_type(&self) -> &'static str {
        "application/octet-stream"
    }

    fn appends(&self) -> bool {
        false
    }

    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        let Some(record) = records.first() else {
            return 0;
        };
        out.extend_from_slice(record);
        1
    }

    fn decode<'a>(
        &self,
        unit: &'a [u8],
        limits: &DecodeLimits,
    ) -> Result<Decoded<'a>, FramingError> {
        limits.check(unit)?;
        limits.check_records(0)?;
        Ok(Decoded::from_records([unit], limits))
    }
}

/// The framings scalo builds by name.
pub const BUILT_IN: &[&str] = &[
    "ndjson",
    "lf",
    "octet_counting",
    "json_concat",
    "json_array",
    "json_wrapped",
    "single",
];

/// Framings apps registered by name.
static FRAMINGS: Registry<dyn Framing> = Registry::new("framing", BUILT_IN);

/// Register `framing` under `name`, so a [`FramingConfig`] naming it builds it.
///
/// Register at startup, before building from config. The name is lowercase
/// letters, digits and `_`, starting with a letter, and not a built-in one.
///
/// A framing of records each ended by the ASCII record separator, 0x1e:
///
/// ```
/// use std::sync::Arc;
/// use scalo::framing::{
///     DecodeLimits, Decoded, Framing, FramingConfig, FramingError, register_framing,
/// };
///
/// #[derive(Debug)]
/// struct RecordSeparated;
///
/// impl Framing for RecordSeparated {
///     fn content_type(&self) -> &'static str {
///         "application/octet-stream"
///     }
///     fn appends(&self) -> bool {
///         true
///     }
///     fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
///         for record in records {
///             out.extend_from_slice(record);
///             out.push(0x1e);
///         }
///         records.len()
///     }
///     fn decode<'a>(
///         &self,
///         unit: &'a [u8],
///         limits: &DecodeLimits,
///     ) -> Result<Decoded<'a>, FramingError> {
///         limits.check(unit)?;
///         let records: Vec<&[u8]> = unit
///             .split(|&b| b == 0x1e)
///             .filter(|r| !r.is_empty())
///             .enumerate()
///             .map(|(held, r)| limits.check_records(held).map(|()| r))
///             .collect::<Result<_, _>>()?;
///         Ok(Decoded::from_records(records, limits))
///     }
/// }
///
/// register_framing("record_separated", Arc::new(RecordSeparated))?;
///
/// let config = FramingConfig {
///     framing_type: "record_separated".into(),
///     ..FramingConfig::default()
/// };
/// let framing = config.build()?;
/// let records: [&[u8]; 2] = [b"one", b"two"];
/// let mut unit = Vec::new();
/// assert_eq!(framing.encode(&records, &mut unit), 2);
/// let decoded = framing.decode(&unit, &DecodeLimits::UNBOUNDED)?;
/// assert_eq!(decoded.records, records);
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Errors
///
/// [`RegistryError`] when the name is malformed, built in, or taken.
pub fn register_framing(name: &str, framing: Arc<dyn Framing>) -> Result<(), RegistryError> {
    FRAMINGS.register(name, framing)
}

/// Which framing to use, as config names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct FramingConfig {
    /// A built-in framing, or one an app registered. Default `ndjson`.
    #[serde(rename = "type")]
    pub framing_type: String,
    /// The key `json_wrapped` puts the records under. Default `records`.
    pub key: String,
}

impl Default for FramingConfig {
    fn default() -> Self {
        Self {
            framing_type: "ndjson".to_string(),
            key: "records".to_string(),
        }
    }
}

impl FramingConfig {
    /// The framing this config names.
    ///
    /// # Errors
    ///
    /// [`FramingError::Unknown`] when nothing is registered under the name.
    pub fn build(&self) -> Result<Arc<dyn Framing>, FramingError> {
        Ok(match self.framing_type.as_str() {
            "ndjson" => Arc::new(Ndjson),
            "lf" => Arc::new(Lf),
            "octet_counting" => Arc::new(OctetCounting::default()),
            "json_concat" => Arc::new(JsonConcat),
            "json_array" => Arc::new(JsonArray),
            "json_wrapped" => Arc::new(JsonWrapped::new(&self.key)),
            "single" => Arc::new(Single),
            name => FRAMINGS.get(name).ok_or_else(|| FramingError::Unknown {
                name: name.to_string(),
                builtin: BUILT_IN.join(", "),
                registered: FRAMINGS.names().join(", "),
            })?,
        })
    }
}

/// A frame taken off a stream by a [`StreamDecoder`].
#[cfg(feature = "bytes")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    /// A record, a slice of the buffer it arrived in.
    Record(bytes::Bytes),
    /// A record over `max_record_bytes`, read past without being held.
    Oversize {
        /// Its first `max_record_bytes` or fewer.
        head: Vec<u8>,
        /// The frame's length in the stream, its header and delimiter included.
        /// A counted frame's is its header and count, however much arrived.
        len: u64,
    },
}

/// Takes records off a byte stream as it arrives, through a framing that
/// [streams](Framing::streams).
///
/// [`push`](Self::push) the bytes read, or [`read_from`](Self::read_from) a
/// socket, then call [`next_frame`](Self::next_frame) until it answers `None`.
/// Each record is a slice of the buffer the bytes arrived in, so taking one
/// copies nothing. It holds the part of a frame still waiting for its end,
/// never more than `max_record_bytes` of one, plus what was read last. Once
/// the input ends, [`finish`](Self::finish) lets `next_frame` take a last line that
/// has no `\n`.
#[cfg(feature = "bytes")]
#[derive(Debug)]
pub struct StreamDecoder {
    framing: Arc<dyn Framing>,
    limits: DecodeLimits,
    /// The bytes after the last frame taken.
    buf: bytes::BytesMut,
    /// Bytes of the next frame the last split saw, when it answered `More`.
    seen: usize,
    /// The oversize frame being read past.
    skipping: Option<Skipping>,
    /// A built-in framing's split, and the scanner that splits it.
    scanner: Option<(Lines, Scanner)>,
    taken: u64,
    at_end: bool,
    /// Whether the last [`read_from`](Self::read_from) filled the room it had.
    #[cfg(feature = "tokio")]
    read_filled: bool,
}

/// An oversize frame partly read past.
#[cfg(feature = "bytes")]
#[derive(Debug)]
struct Skipping {
    head: Vec<u8>,
    len: u64,
    rest: Rest,
}

/// The least room [`StreamDecoder::read_from`] reads into, and what it makes
/// on a stream whose reads come in under it.
#[cfg(all(feature = "bytes", feature = "tokio"))]
const READ_SIZE: usize = 8 * 1024;

/// The room [`StreamDecoder::read_from`] makes once a read filled the last,
/// so a busy stream's records share one allocation per block, not per read.
#[cfg(all(feature = "bytes", feature = "tokio"))]
const READ_BLOCK: usize = 64 * 1024;

#[cfg(feature = "bytes")]
impl StreamDecoder {
    /// A decoder of `framing` under `limits`. Given a framing that does not
    /// stream, [`next_frame`](Self::next_frame) answers [`FramingError::NotAStream`].
    #[must_use]
    pub fn new(framing: Arc<dyn Framing>, limits: DecodeLimits) -> Self {
        let scanner = framing.lines().map(|LineSplit(lines)| {
            let config = lines.config(&limits, limits.max_record_bytes);
            (lines, Scanner::new(&config))
        });
        Self {
            framing,
            limits,
            buf: bytes::BytesMut::new(),
            seen: 0,
            skipping: None,
            scanner,
            taken: 0,
            at_end: false,
            #[cfg(feature = "tokio")]
            read_filled: false,
        }
    }

    /// Add bytes read from the stream.
    pub fn push(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Mark the end of the input.
    pub fn finish(&mut self) {
        self.at_end = true;
    }

    /// Stream bytes in the frames taken so far, blank lines and oversize
    /// frames included: the offset just past the last frame.
    #[must_use]
    pub fn taken(&self) -> u64 {
        self.taken
    }

    /// Whether a frame has begun and not ended: bytes are held past the last
    /// frame taken, or an oversize frame is still being read past. Once
    /// [`next_frame`](Self::next_frame) answers `None`, blank lines between
    /// frames no longer count, so a connection idle between frames is not mid-frame.
    #[must_use]
    pub fn mid_frame(&self) -> bool {
        self.skipping.is_some()
            || !self.buf.is_empty()
            || self.scanner.as_ref().is_some_and(|(_, s)| s.discarding())
    }

    /// The next frame, or `None` until more bytes arrive.
    ///
    /// # Errors
    ///
    /// [`FramingError`] from the framing, and [`FramingError::UnexpectedEof`]
    /// when the input ended inside a frame the framing could not end.
    pub fn next_frame(&mut self) -> Result<Option<Frame>, FramingError> {
        if self.scanner.is_some() {
            return self.next_scanned();
        }
        loop {
            if self.skipping.is_some() {
                return Ok(self.skip());
            }
            if self.buf.is_empty() {
                return Ok(None);
            }
            match self
                .framing
                .split(&self.buf, self.seen, &self.limits, self.at_end)?
            {
                Split::More if self.at_end => return Err(FramingError::UnexpectedEof),
                Split::More => {
                    self.seen = self.buf.len();
                    return Ok(None);
                }
                Split::Skip { len } => self.advance(len),
                Split::Record { record, len } => {
                    let frame = self.buf.split_to(len).freeze();
                    self.taken += len as u64;
                    self.seen = 0;
                    return Ok(Some(Frame::Record(frame.slice(record))));
                }
                Split::Oversize { record, len, rest } => {
                    let record = &self.buf[record];
                    let head = record[..record.len().min(self.limits.max_record_bytes)].to_vec();
                    self.advance(len);
                    let Some(rest) = rest else {
                        return Ok(Some(Frame::Oversize {
                            head,
                            len: len as u64,
                        }));
                    };
                    self.skipping = Some(Skipping {
                        head,
                        len: len as u64,
                        rest,
                    });
                }
            }
        }
    }

    /// The next frame of a built-in line split, read by grippo's scanner.
    fn next_scanned(&mut self) -> Result<Option<Frame>, FramingError> {
        let Self {
            buf,
            scanner,
            taken,
            at_end,
            ..
        } = self;
        let Some((lines, scanner)) = scanner.as_mut() else {
            return Ok(None);
        };
        loop {
            if buf.is_empty() && !(*at_end && scanner.discarding()) {
                return Ok(None);
            }
            let step = scanner.next(buf, *at_end);
            let consume = step.consume(buf);
            *taken += consume as u64;
            match step {
                ScanStep::Record { consume, record } => {
                    let record = lines.trim(buf, record, consume, *at_end);
                    let frame = buf.split_to(consume).freeze();
                    if !record.is_empty() {
                        return Ok(Some(Frame::Record(frame.slice(record))));
                    }
                }
                ScanStep::Oversize { len, head, .. } => {
                    bytes::Buf::advance(buf, consume);
                    let head = head.map_or_default(<[u8]>::into_vec);
                    return Ok(Some(Frame::Oversize { head, len }));
                }
                // The input ended inside a counted frame.
                ScanStep::Cut { .. } => {
                    buf.clear();
                    return Err(FramingError::UnexpectedEof);
                }
                ScanStep::Need => return Ok(None),
                _ => bytes::Buf::advance(buf, consume),
            }
        }
    }

    /// Read on past the oversize frame: `Some` once it ends or the input does,
    /// `None` when the buffer is spent first.
    fn skip(&mut self) -> Option<Frame> {
        let pending = &self.buf[..];
        let skipping = self.skipping.as_mut()?;
        // (frame bytes taken, record bytes among them, whether the frame ends)
        let (len, record, done) = match skipping.rest {
            Rest::Bytes(more) => {
                let len =
                    usize::try_from(more).map_or(pending.len(), |more| more.min(pending.len()));
                skipping.rest = Rest::Bytes(more - len as u64);
                (len, len, len as u64 == more)
            }
            Rest::Line => newline(pending)
                .map_or((pending.len(), pending.len(), self.at_end), |at| {
                    (at + 1, at, true)
                }),
        };
        let room = self
            .limits
            .max_record_bytes
            .saturating_sub(skipping.head.len());
        skipping
            .head
            .extend_from_slice(&pending[..record.min(room)]);
        skipping.len += len as u64;
        self.advance(len);
        // At the end of input a frame cut short still reports as oversize.
        if done || self.at_end {
            return self
                .skipping
                .take()
                .map(|Skipping { head, len, .. }| Frame::Oversize { head, len });
        }
        None
    }

    /// The next frame from `reader`, `None` once it has no more bytes and
    /// the decoder no whole frame. Cancel-safe: bytes read stay in the decoder.
    ///
    /// # Errors
    ///
    /// The reader's error, or a [`FramingError`] as `InvalidData`.
    #[cfg(feature = "tokio")]
    pub async fn read<R>(&mut self, reader: &mut R) -> std::io::Result<Option<Frame>>
    where
        R: tokio::io::AsyncBufRead + Unpin,
    {
        use tokio::io::AsyncBufReadExt as _;
        loop {
            let frame = self
                .next_frame()
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            if frame.is_some() || self.at_end {
                return Ok(frame);
            }
            let chunk = reader.fill_buf().await?;
            if chunk.is_empty() {
                return Ok(None);
            }
            let read = chunk.len();
            self.push(chunk);
            reader.consume(read);
        }
    }

    /// Read once from `reader` straight into the buffer, and return how many
    /// bytes came: 0 at the end of the input. Cancel-safe.
    ///
    /// The buffer starts at 8 KiB and grows to 64 KiB only once a read fills
    /// it, so an idle connection holds no more than 8 KiB.
    ///
    /// # Errors
    ///
    /// The reader's error.
    #[cfg(feature = "tokio")]
    pub async fn read_from<R>(&mut self, reader: &mut R) -> std::io::Result<usize>
    where
        R: tokio::io::AsyncRead + Unpin,
    {
        use tokio::io::AsyncReadExt as _;
        if self.buf.capacity() - self.buf.len() < READ_SIZE {
            self.buf.reserve(if self.read_filled {
                READ_BLOCK
            } else {
                READ_SIZE
            });
        }
        let room = self.buf.capacity() - self.buf.len();
        let read = reader.read_buf(&mut self.buf).await?;
        self.read_filled = read == room;
        Ok(read)
    }

    fn advance(&mut self, len: usize) {
        bytes::Buf::advance(&mut self.buf, len);
        self.taken += len as u64;
        self.seen = 0;
    }
}

/// The line without the ASCII whitespace around it.
fn without_whitespace(line: &[u8]) -> Range<usize> {
    let end = line
        .iter()
        .rposition(|b| !b.is_ascii_whitespace())
        .map_or_default(|i| i + 1);
    let start = line[..end]
        .iter()
        .position(|b| !b.is_ascii_whitespace())
        .unwrap_or(end);
    start..end
}

/// The index of the first `\n` in `bytes`.
#[cfg(feature = "bytes")]
fn newline(bytes: &[u8]) -> Option<usize> {
    #[cfg(feature = "memchr")]
    return memchr::memchr(b'\n', bytes);
    #[cfg(not(feature = "memchr"))]
    bytes.iter().position(|&b| b == b'\n')
}

fn encode_array(records: &[&[u8]], out: &mut Vec<u8>) {
    out.push(b'[');
    for (index, record) in records.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(record);
    }
    out.push(b']');
}

fn skip_whitespace(bytes: &[u8], mut at: usize) -> usize {
    while bytes.get(at).is_some_and(u8::is_ascii_whitespace) {
        at += 1;
    }
    at
}

/// `bytes` without a leading UTF-8 byte-order mark, which JSON parsers refuse
/// and Windows tools write.
pub(crate) fn without_bom(bytes: &[u8]) -> &[u8] {
    bytes.trim_prefix(b"\xEF\xBB\xBF")
}

/// Where a unit's first value starts, past a byte-order mark and whitespace.
fn skip_leading(unit: &[u8]) -> usize {
    skip_whitespace(unit, unit.len() - without_bom(unit).len())
}

/// Whether `payload` opens as a MessagePack map or array and isn't UTF-8
/// text. A 0xDC-0xDF lead also starts a two-byte UTF-8 char, and a map or
/// array whose next byte continues one would hold 32K or more entries, so
/// valid UTF-8 is read as text.
#[must_use]
pub fn looks_like_msgpack(payload: &[u8]) -> bool {
    grippo::format::msgpack_looks_like(payload)
}

/// What sits at `at`, for an error message.
fn found(bytes: &[u8], at: usize) -> String {
    bytes.get(at).map_or_else(
        || "end of input".to_string(),
        |&b| format!("byte {b:#04x} ('{}')", char::from(b)),
    )
}

/// Refuse anything but `byte` at `at`.
fn expect(bytes: &[u8], at: usize, byte: u8) -> Result<(), FramingError> {
    match bytes.get(at) {
        Some(&b) if b == byte => Ok(()),
        Some(_) => Err(FramingError::UnexpectedByte(at)),
        None => Err(FramingError::UnexpectedEof),
    }
}

/// Refuse anything but whitespace from `at` on.
fn end_of_unit(bytes: &[u8], at: usize) -> Result<(), FramingError> {
    let at = skip_whitespace(bytes, at);
    if at < bytes.len() {
        return Err(FramingError::TrailingGarbage(at));
    }
    Ok(())
}

/// The elements of the array whose `[` is at `open`, without the whitespace
/// around them, and the index past its `]`.
fn array_elements(
    bytes: &[u8],
    open: usize,
    limits: &DecodeLimits,
) -> Result<(Vec<Range<usize>>, usize), FramingError> {
    let mut elements = Vec::new();
    let mut at = open + 1;
    loop {
        at = skip_whitespace(bytes, at);
        match bytes.get(at) {
            None => return Err(FramingError::UnexpectedEof),
            Some(b']') if elements.is_empty() => return Ok((elements, at + 1)),
            Some(b']' | b',') => return Err(FramingError::EmptyElement(at)),
            Some(_) => limits.check_records(elements.len())?,
        }
        let end = value_end(bytes, at, b']')?;
        let trimmed = bytes[at..end]
            .iter()
            .rposition(|b| !b.is_ascii_whitespace())
            .map_or(at, |i| at + i + 1);
        elements.push(at..trimmed);
        if bytes[end] == b']' {
            return Ok((elements, end + 1));
        }
        at = end + 1;
    }
}

/// The index of the `,` or `close` that ends the value starting at `at`,
/// skipping strings and nested containers.
fn value_end(bytes: &[u8], mut at: usize, close: u8) -> Result<usize, FramingError> {
    let mut depth = 0_usize;
    while let Some(&byte) = bytes.get(at) {
        match byte {
            b'"' => {
                at = string_end(bytes, at)?;
                continue;
            }
            b'{' | b'[' => depth += 1,
            b'}' | b']' if depth > 0 => depth -= 1,
            b',' if depth == 0 => return Ok(at),
            byte if byte == close => return Ok(at),
            b'}' | b']' => return Err(FramingError::Unbalanced(at)),
            _ => {}
        }
        at += 1;
    }
    Err(FramingError::UnexpectedEof)
}

/// The index past the `"` that closes the string opening at `open`.
fn string_end(bytes: &[u8], open: usize) -> Result<usize, FramingError> {
    let mut escaped = false;
    for (offset, &byte) in bytes[open + 1..].iter().enumerate() {
        match byte {
            _ if escaped => escaped = false,
            b'\\' => escaped = true,
            b'"' => return Ok(open + offset + 2),
            _ => {}
        }
    }
    Err(FramingError::UnexpectedEof)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "bytes")]
    use bytes::Bytes;

    fn wrapped() -> JsonWrapped {
        JsonWrapped::new("records")
    }

    /// Records over 4 bytes are oversize, and counts over 8 are not trusted.
    const SMALL: DecodeLimits = DecodeLimits {
        max_decoded_bytes: usize::MAX,
        max_record_bytes: 4,
        max_frame_bytes: 8,
        max_records: usize::MAX,
    };

    const ANY: DecodeLimits = DecodeLimits::UNBOUNDED;

    const OCTET: OctetCounting = OctetCounting::new(CarriageReturns::Strip);

    #[test]
    fn each_framing_encodes_these_bytes() {
        let quoted_key = JsonWrapped::new("a\"b");
        // (framing, records, unit, records taken)
        let cases: [(&dyn Framing, &[&[u8]], &[u8], usize); 11] = [
            (&Ndjson, &[b"a", b"b\n", b""], b"a\nb\n\n", 3),
            (&Lf, &[b"a", b"b\n", b""], b"a\nb\n\n\n", 3),
            (&OCTET, &[b"<1>a", b"<2>bc"], b"4 <1>a5 <2>bc", 2),
            (&JsonConcat, &[br#"{"a":1}"#, b"[2]"], br#"{"a":1}[2]"#, 2),
            (&JsonArray, &[b"1", b"{}"], b"[1,{}]", 2),
            (&JsonArray, &[], b"[]", 0),
            (&wrapped(), &[b"1", b"2"], br#"{"records":[1,2]}"#, 2),
            (&quoted_key, &[b"1"], br#"{"a\"b":[1]}"#, 1),
            (&Single, &[b"x", b"y"], b"x", 1),
            (&Single, &[], b"", 0),
            (&Ndjson, &[], b"", 0),
        ];
        for (framing, records, unit, taken) in cases {
            let mut out = b"kept".to_vec();
            assert_eq!(framing.encode(records, &mut out), taken, "{framing:?}");
            assert_eq!(&out[..4], b"kept", "{framing:?} appends to out");
            assert_eq!(
                String::from_utf8_lossy(&out[4..]),
                String::from_utf8_lossy(unit),
                "{framing:?}"
            );
        }
    }

    #[test]
    fn each_framing_decodes_these_records() {
        // (framing, unit, records)
        let cases: [(&dyn Framing, &[u8], &[&[u8]]); 18] = [
            (
                &Ndjson,
                b"{\"a\":1}\r\n\n   \n  {\"b\": 2}  \n\t\r\nlast",
                &[br#"{"a":1}"#, br#"{"b": 2}"#, b"last"],
            ),
            (&Ndjson, b"", &[]),
            (
                &Lf,
                b"a\r\n\r\n\nb\r\r\n c \nlast",
                &[b"a", b"b", b" c ", b"last"],
            ),
            (
                &OCTET,
                b"4 <1>a5 <2>bc\n6 <3>def<4>lf line\r\n",
                &[b"<1>a", b"<2>bc", b"<3>def", b"<4>lf line"],
            ),
            // A count starts 1 to 9: a leading 0 makes the frame an LF line.
            (&OCTET, b"05 <1>ab\n0 \n", &[b"05 <1>ab", b"0 "]),
            // A count needs a space then `<` after it, or the frame is an LF line.
            (
                &OCTET,
                b"2026 Oct 11 10:00:00 host msg\n4 <1>a",
                &[b"2026 Oct 11 10:00:00 host msg", b"<1>a"],
            ),
            // The input ends after the space: an LF line, its whitespace trimmed.
            (&OCTET, b"4 ", &[b"4"]),
            // A line keeps its spaces, and the last one with no \n loses them.
            (&OCTET, b"<1>a \n  x  ", &[b"<1>a ", b"x"]),
            // Whitespace left at the end of input is no record.
            (&OCTET, b"4 <1>a \t ", &[b"<1>a"]),
            // A counted frame the end of input cut short is dropped.
            (&OCTET, b"<1>a\n10 <short", &[b"<1>a"]),
            // lf keeps the spaces of its last line, as of every other.
            (&Lf, b"a\n \t ", &[b"a", b" \t "]),
            (&OCTET, b"", &[]),
            (&wrapped(), b"\xEF\xBB\xBF{\"records\":[1]}", &[b"1"]),
            (
                &wrapped(),
                br#"{"count": 2, "records": [1, {"a":[2]}], "more": "x"}"#,
                &[b"1", br#"{"a":[2]}"#],
            ),
            (&wrapped(), br#" { "records" : [] } "#, &[]),
            (&JsonWrapped::new("a\"b"), br#"{"a\"b":[1]}"#, &[b"1"]),
            (&Single, b"any \n bytes", &[b"any \n bytes"]),
            (&Single, b"", &[b""]),
        ];
        for (framing, unit, records) in cases {
            assert_eq!(
                framing.decode(unit, &ANY),
                Ok(Decoded {
                    records: records.to_vec(),
                    oversize: Vec::new(),
                    malformed: Vec::new(),
                }),
                "{framing:?} {:?}",
                String::from_utf8_lossy(unit)
            );
        }
    }

    /// The JSON framings read values off grippo's scanner: a scalar is a
    /// record, and a bad item lands in `malformed` with the good ones around
    /// it still in `records`.
    #[test]
    fn json_framings_report_a_bad_item_and_keep_the_rest() {
        // (framing, unit, records, malformed)
        type Items<'a> = &'a [&'a [u8]];
        let cases: [(&dyn Framing, &[u8], Items<'_>, Items<'_>); 45] = [
            (
                &JsonConcat,
                b" {\"a\":\"}\"} [1,2]\n{}",
                &[br#"{"a":"}"}"#, b"[1,2]", b"{}"],
                &[],
            ),
            // A leading UTF-8 byte-order mark is skipped like whitespace.
            (
                &JsonConcat,
                b"\xEF\xBB\xBF{\"a\":1} {}",
                &[br#"{"a":1}"#, b"{}"],
                &[],
            ),
            // A top-level number, string or literal is a record.
            (&JsonConcat, br#"{"a":1} 2"#, &[br#"{"a":1}"#, b"2"], &[]),
            (
                &JsonConcat,
                br#"1 "two" true null {}"#,
                &[b"1", br#""two""#, b"true", b"null", b"{}"],
                &[],
            ),
            // Framing, not parsing: the parser downstream refuses the `nul`.
            (&JsonConcat, b"[1,nul]", &[b"[1,nul]"], &[]),
            (&JsonConcat, b"", &[], &[]),
            // Bytes no value starts with are one bad item, trimmed of whitespace.
            (
                &JsonConcat,
                br#"{"a":1} xyz {"b":2}"#,
                &[br#"{"a":1}"#, br#"{"b":2}"#],
                &[b"xyz"],
            ),
            (&JsonConcat, b"{} } {}", &[b"{}", b"{}"], &[b"}"]),
            (&JsonConcat, b"[1,2]]", &[b"[1,2]"], &[b"]"]),
            (&JsonConcat, b"{},{}", &[b"{}", b"{}"], &[b","]),
            (&JsonConcat, b"{}x", &[b"{}"], &[b"x"]),
            (&JsonConcat, b"x", &[], &[b"x"]),
            (&JsonArray, b"\xEF\xBB\xBF [1]", &[b"1"], &[]),
            (&JsonArray, b"[]", &[], &[]),
            (&JsonArray, b"  [  ]  ", &[], &[]),
            (&JsonArray, b"", &[], &[]),
            (&JsonArray, b" \n\t ", &[], &[]),
            (&JsonArray, b"[1, 2, 3]", &[b"1", b"2", b"3"], &[]),
            (
                &JsonArray,
                b"\n\t [\n  {\"a\":1}  ,  {\"b\":2}\n] \n",
                &[br#"{"a":1}"#, br#"{"b":2}"#],
                &[],
            ),
            (
                &JsonArray,
                br#"["a,b[c]{d}", "plain"]"#,
                &[br#""a,b[c]{d}""#, br#""plain""#],
                &[],
            ),
            (
                &JsonArray,
                br#"["he said \"hi\", then left", 7]"#,
                &[br#""he said \"hi\", then left""#, b"7"],
                &[],
            ),
            (
                &JsonArray,
                br#"["path\\", 1]"#,
                &[br#""path\\""#, b"1"],
                &[],
            ),
            (
                &JsonArray,
                br#"[[1,2],[3],{"k":[4,5]}]"#,
                &[b"[1,2]", b"[3]", br#"{"k":[4,5]}"#],
                &[],
            ),
            (
                &JsonArray,
                br#"[{"a":{"b":{"c":[1,{"d":2}]}}}]"#,
                &[br#"{"a":{"b":{"c":[1,{"d":2}]}}}"#],
                &[],
            ),
            (
                &JsonArray,
                "[\"caf\u{e9}\", \"na\u{ef}ve\"]".as_bytes(),
                &["\"caf\u{e9}\"".as_bytes(), "\"na\u{ef}ve\"".as_bytes()],
                &[],
            ),
            (&JsonArray, b"[1,nul]", &[b"1", b"nul"], &[]),
            // Not an array at all: the whole unit is one bad item.
            (&JsonArray, br#"{"a":1}"#, &[], &[br#"{"a":1}"#]),
            (&JsonArray, b"[1, 2] junk", &[b"1", b"2"], &[b"junk"]),
            (&JsonArray, b"[1]]", &[b"1"], &[b"]"]),
            (&JsonArray, b"[1][2]", &[b"1"], &[b"[2]"]),
            // The comma before the `]` is reported at the `]`.
            (&JsonArray, b"[1, 2, ]", &[b"1", b"2"], &[b"]"]),
            (&JsonArray, b"[, 1]", &[b"1"], &[b","]),
            (&JsonArray, b"[1,, 2]", &[b"1", b"2"], &[b","]),
            // Elements a missing comma separates are one malformed item.
            (&JsonArray, b"[1 2]", &[], &[b"1 2"]),
            (&JsonArray, br#"["a" "b"]"#, &[], &[br#""a" "b""#]),
            (&JsonArray, b"[{}{}]", &[], &[b"{}{}"]),
            (&JsonArray, b"[1 2 3]", &[], &[b"1 2 3"]),
            (&JsonArray, b"[0, 1 2, 3]", &[b"0", b"3"], &[b"1 2"]),
            (&JsonArray, b"[1 2, 3 4]", &[], &[b"1 2", b"3 4"]),
            (&JsonArray, b"[1 2,, 3]", &[b"3"], &[b"1 2", b","]),
            (&JsonArray, b"[{},,{}]", &[b"{}", b"{}"], &[b","]),
            (&JsonArray, b"[,{}]", &[b"{}"], &[b","]),
            (&JsonArray, b"[{},]", &[b"{}"], &[b"]"]),
            (&JsonArray, b"[1 2}]", &[], &[b"1 2", b"}", b"]"]),
            (&JsonArray, b"[1}]", &[b"1"], &[b"}", b"]"]),
        ];
        for (framing, unit, records, malformed) in cases {
            assert_eq!(
                framing.decode(unit, &ANY),
                Ok(Decoded {
                    records: records.to_vec(),
                    oversize: Vec::new(),
                    malformed: malformed.to_vec(),
                }),
                "{framing:?} {:?}",
                String::from_utf8_lossy(unit)
            );
        }
    }

    #[test]
    fn a_unit_cut_short_or_unframed_is_refused() {
        let tiny = DecodeLimits {
            max_decoded_bytes: 3,
            ..ANY
        };
        let not_an_array = |found: &str| FramingError::NotAnArray(found.to_string());
        let eof = FramingError::UnexpectedEof;
        // (framing, unit, limits, error)
        let cases: [(&dyn Framing, &[u8], DecodeLimits, FramingError); 14] = [
            // The unit ends inside a value, or inside an array before its `]`.
            (&JsonArray, b"[1, 2", ANY, eof.clone()),
            (&JsonArray, br#"["unclosed]"#, ANY, eof.clone()),
            (&JsonArray, b"[", ANY, eof.clone()),
            (&JsonArray, b"[1,", ANY, eof.clone()),
            (&JsonArray, br#"[{"a":1}"#, ANY, eof.clone()),
            (&JsonConcat, br#"{"a":1} {"b":"#, ANY, eof.clone()),
            (&JsonConcat, b"[1,2", ANY, eof.clone()),
            (
                &wrapped(),
                b"[1]",
                ANY,
                FramingError::NotAnObject("byte 0x5b ('[')".to_string()),
            ),
            (
                &wrapped(),
                br#"{"other":[1]}"#,
                ANY,
                FramingError::MissingKey("records".to_string()),
            ),
            (
                &wrapped(),
                br#"{"records": 5}"#,
                ANY,
                not_an_array("byte 0x35 ('5')"),
            ),
            (&wrapped(), br#"{"records":[1]"#, ANY, eof.clone()),
            (
                &wrapped(),
                b"{records:[1]}",
                ANY,
                FramingError::UnexpectedByte(1),
            ),
            (&wrapped(), br#"{"a":}"#, ANY, FramingError::EmptyElement(5)),
            (
                &Ndjson,
                b"1234",
                tiny,
                FramingError::TooLarge { len: 4, max: 3 },
            ),
        ];
        for (framing, unit, limits, error) in cases {
            assert_eq!(
                framing.decode(unit, &limits),
                Err(error),
                "{framing:?} {:?}",
                String::from_utf8_lossy(unit)
            );
        }
        assert_ne!(eof.to_string(), "");
    }

    /// A unit of `max_records` records decodes, and one more refuses it whole,
    /// at the default limit and a small one. Blank lines are no records, an
    /// oversize record and a malformed item each are one, and what follows
    /// the record past the limit is never framed, so a cut tail still answers
    /// `TooManyRecords`.
    #[test]
    fn a_unit_over_max_records_is_refused_whole() {
        let cap = DecodeLimits::DEFAULT_MAX_RECORDS;
        let limited = |max_records| DecodeLimits {
            max_records,
            ..SMALL
        };
        let lines = |n: usize| "1\n".repeat(n).into_bytes();
        let array = |n: usize| format!("[{}]", vec!["1"; n].join(",")).into_bytes();
        let over = |max| Err(FramingError::TooManyRecords { max });
        let wrapped = wrapped();
        // (framing, unit, max_records, records taken or the refusal)
        let cases: Vec<(&dyn Framing, Vec<u8>, usize, Result<usize, FramingError>)> = vec![
            (&Ndjson, lines(cap - 1), cap, Ok(cap - 1)),
            (&Ndjson, lines(cap), cap, Ok(cap)),
            (&Ndjson, lines(cap + 1), cap, over(cap)),
            (&JsonArray, array(cap - 1), cap, Ok(cap - 1)),
            (&JsonArray, array(cap), cap, Ok(cap)),
            (&JsonArray, array(cap + 1), cap, over(cap)),
            (&Ndjson, b"a\nb\n\n\n".to_vec(), 2, Ok(2)),
            (&Ndjson, b"a\nlonger\nb".to_vec(), 2, over(2)),
            (&Lf, b"a\nb\nc".to_vec(), 2, over(2)),
            (&OCTET, b"3 <ab3 <cd3 <ef".to_vec(), 2, over(2)),
            (&JsonArray, b"[1,2,{\"unclosed".to_vec(), 2, over(2)),
            (&JsonConcat, b"{}[]{}".to_vec(), 2, over(2)),
            (&JsonConcat, b"{} x".to_vec(), 2, Ok(2)),
            (&JsonConcat, b"{} x {}".to_vec(), 2, over(2)),
            (&JsonArray, b"[1,,,2]".to_vec(), 2, over(2)),
            (&wrapped, br#"{"records":[1,2,3]}"#.to_vec(), 2, over(2)),
            (&wrapped, br#"{"records":[1,2]}"#.to_vec(), 2, Ok(2)),
            (&Single, b"one".to_vec(), 1, Ok(1)),
            (&Single, b"one".to_vec(), 0, over(0)),
        ];
        for (framing, unit, max_records, want) in cases {
            let got = framing
                .decode(&unit, &limited(max_records))
                .map(|d| d.records.len() + d.oversize.len() + d.malformed.len());
            assert_eq!(got, want, "{framing:?} {} bytes", unit.len());
        }
    }

    #[test]
    fn records_over_the_limit_are_reported_not_returned() {
        // (framing, unit, records, oversize)
        type Records = &'static [&'static [u8]];
        let cases: [(&dyn Framing, &[u8], Records, Records); 10] = [
            (
                &Ndjson,
                b"abc\n abcdef \nxy",
                &[b"abc", b"xy"],
                &[b" abcdef "],
            ),
            (&Lf, b"abc\nabcd\r\nxy", &[b"abc", b"xy"], &[b"abcd\r"]),
            (&OCTET, b"3 <ab6 <abcde2 <x", &[b"<ab", b"<x"], &[b"<abcde"]),
            // A frame over the limit the end of input cut short reports as oversize.
            (&OCTET, b"2 <x6 <ab", &[b"<x"], &[b"<ab"]),
            // A count over max_frame_bytes reads as an LF line, and counting resumes after it.
            (
                &OCTET,
                b"20 <abcdefghi\n2 <o",
                &[b"<o"],
                &[b"20 <abcdefghi"],
            ),
            (
                &JsonArray,
                br#"[1,"long",2]"#,
                &[b"1", b"2"],
                &[br#""long""#],
            ),
            (&JsonArray, b"[1, [2,3,4], 5]", &[b"1", b"5"], &[b"[2,3,4]"]),
            (
                &JsonConcat,
                br#"{} {"long":1} 2"#,
                &[b"{}", b"2"],
                &[br#"{"long":1}"#],
            ),
            // A number the end of input ends is a whole record, over the limit or not.
            (&JsonConcat, b"{} 123456", &[b"{}"], &[b"123456"]),
            (&Single, b"abcde", &[], &[b"abcde"]),
        ];
        for (framing, unit, records, oversize) in cases {
            assert_eq!(
                framing.decode(unit, &SMALL),
                Ok(Decoded {
                    records: records.to_vec(),
                    oversize: oversize.to_vec(),
                    malformed: Vec::new(),
                }),
                "{framing:?} {:?}",
                String::from_utf8_lossy(unit)
            );
        }
    }

    /// Records, then the oversize heads, with lengths left out.
    #[cfg(feature = "bytes")]
    fn sorted(frames: Vec<Frame>) -> Vec<Frame> {
        let (mut records, oversize): (Vec<Frame>, Vec<Frame>) = frames
            .into_iter()
            .partition(|frame| matches!(frame, Frame::Record(_)));
        records.extend(oversize.into_iter().map(|frame| match frame {
            Frame::Oversize { head, .. } => Frame::Oversize { head, len: 0 },
            record @ Frame::Record(_) => record,
        }));
        records
    }

    /// Fed in pieces of every size, a stream gives the records and oversize
    /// heads a whole-unit decode does, and accounts for every byte.
    #[cfg(feature = "bytes")]
    #[test]
    fn a_stream_in_any_pieces_decodes_as_the_whole_unit() {
        let cases: [(Arc<dyn Framing>, &[u8]); 3] = [
            (Arc::new(Ndjson), b"ab\r\n\n  cd \nabcdefgh\nxy"),
            (Arc::new(Lf), b"ab\r\n\ncdefghij\n\nk"),
            (
                Arc::new(OCTET),
                b"2 <a6 <abcde\n20 <abcdefghi\n1 <<5>lf\n3 ab\n0 x\n4 <1>a6 <ab",
            ),
        ];
        for (framing, unit) in cases {
            let whole = framing.decode(unit, &SMALL).unwrap();
            let expected = sorted(
                whole
                    .records
                    .iter()
                    .map(|record| Frame::Record(Bytes::copy_from_slice(record)))
                    .chain(whole.oversize.iter().map(|record| Frame::Oversize {
                        head: record[..record.len().min(4)].to_vec(),
                        len: 0,
                    }))
                    .collect(),
            );
            for piece in 1..=unit.len() {
                let mut decoder = StreamDecoder::new(Arc::clone(&framing), SMALL);
                let mut frames = Vec::new();
                for chunk in unit.chunks(piece) {
                    decoder.push(chunk);
                    while let Some(frame) = decoder.next_frame().unwrap() {
                        frames.push(frame);
                    }
                }
                decoder.finish();
                while let Some(frame) = decoder.next_frame().unwrap() {
                    frames.push(frame);
                }
                assert_eq!(
                    decoder.taken(),
                    unit.len() as u64,
                    "{framing:?} in {piece}s"
                );
                assert_eq!(sorted(frames), expected, "{framing:?} in pieces of {piece}");
            }
        }
    }

    #[cfg(feature = "bytes")]
    #[test]
    fn a_stream_decoder_reports_cut_frames_and_unit_framings() {
        let mut lines = StreamDecoder::new(Arc::new(Lf), ANY);
        lines.push(b"held");
        assert_eq!(lines.next_frame(), Ok(None), "a line waits for its newline");
        lines.finish();
        assert_eq!(
            lines.next_frame(),
            Ok(Some(Frame::Record(Bytes::from_static(b"held"))))
        );
        assert_eq!(lines.taken(), 4);

        // At the end of input a cut oversize frame reports its header and
        // count, and a cut frame within the limit is an error, its bytes
        // counted as taken.
        let mut counted = StreamDecoder::new(Arc::new(OCTET), SMALL);
        counted.push(b"6 <ab");
        assert_eq!(counted.next_frame(), Ok(None));
        counted.finish();
        let head = b"<ab".to_vec();
        assert_eq!(
            counted.next_frame(),
            Ok(Some(Frame::Oversize { head, len: 8 }))
        );
        let mut cut = StreamDecoder::new(Arc::new(OCTET), ANY);
        cut.push(b"10 <short");
        assert_eq!(cut.next_frame(), Ok(None));
        cut.finish();
        assert_eq!(
            (cut.next_frame(), cut.taken()),
            (Err(FramingError::UnexpectedEof), 9)
        );
        assert_eq!(cut.next_frame(), Ok(None));

        // A space at the end of what arrived waits for the byte after it.
        let mut split = StreamDecoder::new(Arc::new(OCTET), ANY);
        let record = |bytes: &[u8]| -> Result<Option<Frame>, FramingError> {
            Ok(Some(Frame::Record(Bytes::copy_from_slice(bytes))))
        };
        split.push(b"4 ");
        assert_eq!(split.next_frame(), Ok(None));
        split.push(b"<1>a3 ");
        assert_eq!(split.next_frame(), record(b"<1>a"));
        assert_eq!(split.next_frame(), Ok(None));
        split.push(b"x\n4 ");
        assert_eq!(split.next_frame(), record(b"3 x"), "no `<`: an LF line");
        assert_eq!(split.next_frame(), Ok(None));
        split.finish();
        assert_eq!(
            split.next_frame(),
            record(b"4"),
            "the input ended after the space"
        );

        let mut whole = StreamDecoder::new(Arc::new(JsonArray), SMALL);
        whole.push(b"[1]");
        assert_eq!(whole.next_frame(), Err(FramingError::NotAStream));
    }

    /// Kept carriage returns stay in an LF line's record, and a line of only
    /// `\r` is a record. A last line with no `\n` still loses its whitespace.
    #[test]
    fn octet_counting_keeps_carriage_returns_when_asked() {
        let unit = b"<1>a\r\n\r\n\n4 <2>b<3>c\r\r\n <4>d\r";
        let keep = OctetCounting::new(CarriageReturns::Keep);
        // (framing, records)
        let cases: [(&dyn Framing, &[&[u8]]); 2] = [
            (&keep, &[b"<1>a\r", b"\r", b"<2>b", b"<3>c\r\r", b"<4>d"]),
            (&OCTET, &[b"<1>a", b"<2>b", b"<3>c", b"<4>d"]),
        ];
        for (framing, records) in cases {
            assert_eq!(
                framing.decode(unit, &ANY).map(|d| d.records),
                Ok(records.to_vec()),
                "{framing:?}"
            );
        }
    }

    /// A fresh decoder reads into 8 KiB, and grows to 64 KiB once a read
    /// fills the room it had.
    #[cfg(all(feature = "bytes", feature = "tokio"))]
    #[tokio::test]
    async fn read_from_starts_small_and_grows_once_reads_fill_it() {
        let mut decoder = StreamDecoder::new(Arc::new(Lf), ANY);
        let mut small: &[u8] = b"<14>one\n";
        assert_eq!(decoder.read_from(&mut small).await.unwrap(), 8);
        assert!(
            decoder.buf.capacity() <= READ_SIZE,
            "{}",
            decoder.buf.capacity()
        );

        let mut decoder = StreamDecoder::new(Arc::new(Lf), ANY);
        let big = vec![b'x'; 3 * READ_SIZE];
        let mut reader: &[u8] = &big;
        assert_eq!(decoder.read_from(&mut reader).await.unwrap(), READ_SIZE);
        let _ = decoder.read_from(&mut reader).await.unwrap();
        assert!(
            decoder.buf.capacity() >= READ_BLOCK,
            "{}",
            decoder.buf.capacity()
        );
    }

    /// Records come out as slices of the buffer they arrived in, back to back,
    /// and a frame part way in, or an oversize one being read past, is mid-frame.
    #[cfg(feature = "bytes")]
    #[test]
    fn a_stream_hands_out_slices_and_says_when_a_frame_is_part_way_in() {
        let mut decoder = StreamDecoder::new(Arc::new(Lf), ANY);
        decoder.push(b"ab\ncd\n\nef");
        let mut records = Vec::new();
        while let Some(Frame::Record(record)) = decoder.next_frame().unwrap() {
            records.push(record);
        }
        assert_eq!(records, [&b"ab"[..], b"cd"]);
        assert_eq!(
            records[1].as_ptr() as usize - records[0].as_ptr() as usize,
            3
        );
        assert!(decoder.mid_frame(), "`ef` waits for its newline");
        decoder.push(b"\n\n");
        assert!(decoder.next_frame().unwrap().is_some());
        assert_eq!(decoder.next_frame(), Ok(None));
        assert!(!decoder.mid_frame(), "a blank line is no frame");

        let mut skipping = StreamDecoder::new(Arc::new(OCTET), SMALL);
        skipping.push(b"7 <abcd");
        assert_eq!(skipping.next_frame(), Ok(None));
        assert!(skipping.mid_frame(), "an oversize frame read past");
        skipping.push(b"ef");
        std::assert_matches!(skipping.next_frame(), Ok(Some(Frame::Oversize { .. })));
        assert!(!skipping.mid_frame());
    }

    /// Each built-in name builds its framing. Two units of one that appends,
    /// end to end, decode as the records of both.
    #[test]
    fn built_in_names_build_framings_that_append_as_they_say() {
        for name in BUILT_IN {
            let records: [&[u8]; 2] = if *name == "octet_counting" {
                [b"<1>a", b"<2>b"]
            } else {
                [br#"{"a":1}"#, b"[2]"]
            };
            let mut twice = records.to_vec();
            twice.extend(records);
            let framing = FramingConfig {
                framing_type: (*name).to_string(),
                ..FramingConfig::default()
            }
            .build()
            .unwrap();
            let mut unit = Vec::new();
            let _ = framing.encode(&records, &mut unit);
            let _ = framing.encode(&records, &mut unit);
            let appended = framing.decode(&unit, &ANY);
            assert_eq!(
                appended.is_ok_and(|decoded| decoded.records == twice),
                framing.appends(),
                "{name}"
            );
            #[cfg(feature = "bytes")]
            {
                let mut decoder = StreamDecoder::new(framing.clone(), ANY);
                decoder.push(&unit);
                decoder.finish();
                match decoder.next_frame() {
                    Ok(Some(_)) => assert!(framing.streams(), "{name}"),
                    Err(FramingError::NotAStream) => assert!(!framing.streams(), "{name}"),
                    other => panic!("{name}: {other:?}"),
                }
            }
        }
    }

    #[test]
    fn config_names_a_framing_an_app_registered() {
        #[derive(Debug)]
        struct Reversed;
        impl Framing for Reversed {
            fn content_type(&self) -> &'static str {
                "text/plain"
            }
            fn appends(&self) -> bool {
                false
            }
            fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
                out.extend(records.iter().rev().flat_map(|r| r.iter()));
                records.len()
            }
            fn decode<'a>(
                &self,
                unit: &'a [u8],
                limits: &DecodeLimits,
            ) -> Result<Decoded<'a>, FramingError> {
                Ok(Decoded::from_records([unit], limits))
            }
        }

        let named = |name: &str| FramingConfig {
            framing_type: name.to_string(),
            ..FramingConfig::default()
        };
        std::assert_matches!(
            named("framing_test_reversed").build(),
            Err(FramingError::Unknown { .. })
        );
        register_framing("framing_test_reversed", Arc::new(Reversed)).unwrap();
        let framing = named("framing_test_reversed").build().unwrap();
        let mut unit = Vec::new();
        assert_eq!(framing.encode(&[b"a", b"b"], &mut unit), 2);
        assert_eq!(unit, b"ba");

        std::assert_matches!(
            register_framing("ndjson", Arc::new(Reversed)),
            Err(RegistryError::Reserved { .. })
        );
        let unknown = named("nope").build().unwrap_err().to_string();
        assert!(
            unknown.contains("ndjson") && unknown.contains("framing_test_reversed"),
            "{unknown}"
        );

        let events = FramingConfig {
            framing_type: "json_wrapped".to_string(),
            key: "events".to_string(),
        };
        let mut unit = Vec::new();
        let _ = events.build().unwrap().encode(&[b"1"], &mut unit);
        assert_eq!(unit, br#"{"events":[1]}"#);
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn framing_config_reads_its_type_and_key() {
        let read = |json: &str| serde_json::from_str::<FramingConfig>(json).unwrap();
        let defaults = read("{}");
        assert_eq!(defaults, FramingConfig::default());
        assert_eq!(
            (defaults.framing_type.as_str(), defaults.key.as_str()),
            ("ndjson", "records")
        );
        let set = read(r#"{"type":"json_wrapped","key":"events"}"#);
        assert_eq!(
            (set.framing_type.as_str(), set.key.as_str()),
            ("json_wrapped", "events")
        );
    }
}
