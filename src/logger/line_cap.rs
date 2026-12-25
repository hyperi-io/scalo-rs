// Project:   scalo
// File:      src/logger/line_cap.rs
// Purpose:   Cut an over-long log line before it is scrubbed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Cuts a line to `logger.max_line_bytes` before the scrub reads it, so the
//! scrub's cost is bounded whatever a caller logs.
//!
//! A cut can leave the front of a secret too short for its rule to match. So
//! each cut string also loses the end of its scrubbed text ([`TAIL`]).

use std::cmp::Reverse;
use std::ops::Range;

use grippo::json::{Kind, read_keys};

/// Stands in for a value the cap left no room for.
pub(crate) const ELIDED: &str = "<elided>";

/// [`ELIDED`] as a JSON string.
const ELIDED_JSON: &str = "\"<elided>\"";

/// What ends the `fields` of a JSON line that was cut.
pub(super) const TRUNCATED_JSON: &str = ",\"truncated\":true";

/// The shortest a string is cut to before the scrub, which leaves half of it
/// once [`TAIL`] is gone.
pub(crate) const SHORTEST: usize = 128;

/// The characters a cut string loses from the end of its scrubbed text, before
/// it goes back to a space. That covers a secret with spaces in it, such as a
/// card number, an IBAN or a private key's short last line.
const TAIL: usize = 64;

/// What [`cap`] cut, for [`Cut::drop_tails`] once the line is scrubbed.
pub(super) enum Cut {
    /// The end of a text line.
    Text,
    /// These string members of a JSON line, by object and place in it.
    Json(Vec<(Object, usize)>),
}

/// The objects of a JSON line that hold what a caller logged.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Object {
    /// The event's own fields, the message first.
    Fields,
    /// The current span's fields.
    Span,
}

impl Object {
    const ALL: [Self; 2] = [Self::Fields, Self::Span];

    fn key(self) -> &'static str {
        match self {
            Self::Fields => "fields",
            Self::Span => "span",
        }
    }
}

/// Cut `line` to about `max` bytes. A line that isn't a JSON object is cut as
/// text, and loses its colour. `None` when it fits without its colour.
pub(super) fn cap(line: &mut Vec<u8>, max: usize, is_json: bool) -> Option<Cut> {
    if is_json && let Some(cut) = cap_json(line, max) {
        return Some(Cut::Json(cut));
    }
    let end = line.split_off(body_len(line));
    let mut plain = Vec::with_capacity(line.len());
    super::masking::strip_ansi(line, &mut plain);
    let keep = cut_at(&plain, max, false);
    let cut = (keep < plain.len()).then_some(Cut::Text);
    plain.truncate(keep);
    plain.extend_from_slice(&end);
    *line = plain;
    cut
}

impl Cut {
    /// Drop the end of each cut string from the scrubbed `line`.
    pub(super) fn drop_tails(&self, line: &mut Vec<u8>) {
        let cut = match self {
            Self::Text => {
                let end = line.split_off(body_len(line));
                line.truncate(without_tail(line, false));
                if line.is_empty() {
                    line.extend_from_slice(ELIDED.as_bytes());
                }
                line.extend_from_slice(&end);
                return;
            }
            Self::Json(cut) => cut,
        };
        let mut edits = Vec::with_capacity(cut.len());
        for object in Object::ALL {
            // A record the scrub masked whole has no members left.
            let values = values(line, object).unwrap_or_default();
            for &(_, index) in cut.iter().filter(|(of, _)| *of == object) {
                let Some(value) = values.get(index).filter(|value| value.is_string) else {
                    continue;
                };
                let text = value.text();
                let keep = without_tail(&line[text.clone()], true);
                edits.push(if keep == 0 {
                    (value.at.clone(), ELIDED_JSON)
                } else {
                    (text.start + keep..text.end, "")
                });
            }
        }
        apply(line, edits);
    }
}

/// `text`, scrubbed after a cut, without its last [`TAIL`] characters.
#[cfg(feature = "otel-tracing")]
pub(crate) fn drop_tail(text: &mut String) {
    text.truncate(without_tail(text.as_bytes(), false));
    if text.is_empty() {
        text.push_str(ELIDED);
    }
}

/// A member's value in a JSON line.
struct Value {
    object: Object,
    index: usize,
    /// The member, its name included.
    member: Range<usize>,
    /// The value, a string's quotes included.
    at: Range<usize>,
    is_string: bool,
    fate: Fate,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    Whole,
    /// Cut to this many bytes.
    Cut(usize),
    Elided,
    Gone,
}

impl Value {
    /// A string's contents.
    fn text(&self) -> Range<usize> {
        self.at.start + 1..self.at.end - 1
    }

    /// The member's name in lower case, without the punctuation it ends in.
    fn key(&self, line: &[u8]) -> String {
        let name = &line[self.member.start..self.at.start];
        let mut parts = name.split(|&byte| byte == b'"');
        let name = parts.nth(1).unwrap_or_default();
        let name = String::from_utf8_lossy(name).to_ascii_lowercase();
        name.trim_end_matches(|c: char| c.is_ascii_punctuation())
            .to_owned()
    }

    /// Its length with a string cut as short as it may be.
    fn floor(&self) -> usize {
        if self.is_string {
            self.at.len().min(SHORTEST + 2)
        } else {
            self.at.len()
        }
    }
}

/// Cut a JSON line, or `None` when `line` isn't an object.
///
/// Values go before any string is cut, while the line is over `max` even with
/// every string at [`SHORTEST`]: the outer spans, then the span's own fields and
/// the event's from the last, the message after all of them. Then the longest
/// strings are cut, or all of them when a value has gone.
fn cap_json(line: &mut Vec<u8>, max: usize) -> Option<Vec<(Object, usize)>> {
    // The mark goes on after the scrub, and nothing is cut to fit it then.
    let max = max.saturating_sub(TRUNCATED_JSON.len());
    let body = body_len(line);
    let spans = read_keys(&line[..body], |members| {
        members
            .first("spans")
            .filter(|spans| spans.kind() == Kind::List)
            .map(|spans| spans.value_span())
    })
    .ok()?;
    let mut values: Vec<Value> = Object::ALL
        .into_iter()
        .filter_map(|object| self::values(line, object))
        .flatten()
        .collect();

    let mut least = body - values.iter().map(|v| v.at.len() - v.floor()).sum::<usize>();
    let mut edits = Vec::new();
    if least > max
        && let Some(spans) = spans
    {
        least -= spans.len() - "[]".len();
        edits.push((spans, "[]"));
    }
    if let Some((message, rest)) = values.split_first_mut() {
        for value in rest.iter_mut().rev() {
            if least > max && value.floor() > ELIDED_JSON.len() {
                least -= value.floor() - ELIDED_JSON.len();
                value.fate = Fate::Elided;
            }
        }
        for value in rest.iter_mut().rev() {
            if least > max {
                let name_and_comma = value.member.len() - value.at.len() + 1;
                least -= name_and_comma + value.floor().min(ELIDED_JSON.len());
                value.fate = Fate::Gone;
            }
        }
        if least > max && message.floor() > ELIDED_JSON.len() {
            message.fate = Fate::Elided;
        }
    }

    let gone = !edits.is_empty() || values.iter().any(|v| v.fate != Fate::Whole);
    let mut over = if gone {
        usize::MAX
    } else {
        body.saturating_sub(max)
    };
    let mut strings: Vec<&mut Value> = values
        .iter_mut()
        .filter(|v| v.is_string && v.fate == Fate::Whole && v.text().len() > SHORTEST)
        .collect();
    strings.sort_by_key(|value| Reverse(value.at.len()));
    for value in strings {
        if over == 0 {
            break;
        }
        // The scrub masks no such pair in a message, whole or cut.
        let is_message = value.object == Object::Fields && value.key(line) == "message";
        if !is_message && holds_json(&line[value.text()], true) {
            over = over.saturating_sub(value.at.len() - ELIDED_JSON.len());
            value.fate = Fate::Elided;
            continue;
        }
        let keep = value.text().len().saturating_sub(over).max(SHORTEST);
        let keep = cut_at(&line[value.text()], keep, true);
        over = over.saturating_sub(value.text().len() - keep);
        value.fate = Fate::Cut(keep);
    }

    elide_unnamed(line, &mut values);

    let mut cut = Vec::new();
    let mut before = 0;
    for value in &values {
        match value.fate {
            Fate::Whole => {}
            Fate::Cut(keep) => {
                edits.push((value.text().start + keep..value.text().end, ""));
                cut.push((value.object, value.index));
            }
            Fate::Elided => edits.push((value.at.clone(), ELIDED_JSON)),
            Fate::Gone if value.index == 0 => edits.push((value.member.clone(), "")),
            // From the end of the member before, to take the comma too.
            Fate::Gone => edits.push((before..value.member.end, "")),
        }
        before = value.member.end;
    }
    apply(line, edits);
    Some(cut)
}

/// Whether `text` opens and closes as a JSON object or list does. Cut, it no
/// longer parses, and the scrub reads what is left as plain text.
pub(crate) fn holds_json(text: &[u8], is_json: bool) -> bool {
    let mut from = 0;
    while is_space(&text[from..], is_json) {
        from += if text[from] == b'\\' { 2 } else { 1 };
    }
    let mut to = text.len();
    while to > from {
        if text[to - 1].is_ascii_whitespace() {
            to -= 1;
        } else if is_json && to >= from + 2 && is_space(&text[to - 2..to], true) {
            to -= 2;
        } else {
            break;
        }
    }
    matches!(text[from..to], [b'{', .., b'}'] | [b'[', .., b']'])
}

/// Elide each value whose name in the same object isn't whole any more: the
/// scrub masks a `value` by the credential its `name` holds, and a `cs1` by its
/// `cs1Label`. Both go by how the key ends, as the scrub pairs `keyValue` too.
fn elide_unnamed(line: &[u8], values: &mut [Value]) {
    const NAMES: [&str; 6] = ["name", "key", "field", "header", "type", "label"];
    const VALUES: [&str; 3] = ["value", "val", "values"];
    let ends = |key: &str, words: &[&str]| words.iter().any(|word| key.ends_with(word));

    let keys: Vec<String> = values.iter().map(|value| value.key(line)).collect();
    for name in 0..values.len() {
        if values[name].fate == Fate::Whole || !ends(&keys[name], &NAMES) {
            continue;
        }
        let object = values[name].object;
        let label_of = keys[name].strip_suffix("label");
        for (at, value) in values.iter_mut().enumerate() {
            let named = ends(&keys[at], &VALUES) || label_of == Some(keys[at].as_str());
            if at != name && named && value.object == object && value.fate != Fate::Gone {
                value.fate = Fate::Elided;
            }
        }
    }
}

/// Every member of `object` in a JSON line, or `None` when it isn't there.
fn values(line: &[u8], object: Object) -> Option<Vec<Value>> {
    let at = object_span(line, object.key())?;
    read_keys(&line[at.clone()], |members| {
        let shift = |span: Range<usize>| at.start + span.start..at.start + span.end;
        members
            .iter()
            .enumerate()
            .map(|(index, member)| Value {
                object,
                index,
                member: shift(member.span()),
                at: shift(member.value_span()),
                is_string: member.kind() == Kind::Str,
                fate: Fate::Whole,
            })
            .collect()
    })
    .ok()
}

/// Where the object a JSON line holds under `key` is, its braces included.
pub(super) fn object_span(line: &[u8], key: &str) -> Option<Range<usize>> {
    read_keys(line, |members| {
        let object = members.first(key)?;
        (object.kind() == Kind::Map).then(|| object.value_span())
    })
    .ok()
    .flatten()
}

/// Replace each range of `line` with its text. No two ranges overlap.
fn apply(line: &mut Vec<u8>, mut edits: Vec<(Range<usize>, &'static str)>) {
    edits.sort_by_key(|(at, _)| at.start);
    let mut out = Vec::with_capacity(line.len());
    let mut from = 0;
    for (at, text) in edits {
        out.extend_from_slice(&line[from..at.start]);
        out.extend_from_slice(text.as_bytes());
        from = at.end;
    }
    out.extend_from_slice(&line[from..]);
    *line = out;
}

/// The length of `line` without the newlines that end it.
fn body_len(line: &[u8]) -> usize {
    line.len() - line.iter().rev().take_while(|&&b| b == b'\n').count()
}

/// The last offset up to `max` where `text` can be cut, never inside a
/// character or, in a JSON string's contents, an escape.
pub(super) fn cut_at(text: &[u8], max: usize, is_json: bool) -> usize {
    if text.len() <= max {
        return text.len();
    }
    characters(text, is_json)
        .take_while(|&at| at <= max)
        .last()
        .unwrap_or(0)
}

/// The length `text` keeps once its last [`TAIL`] characters are gone and it
/// has gone back to a space.
fn without_tail(text: &[u8], is_json: bool) -> usize {
    let starts: Vec<usize> = characters(text, is_json).collect();
    let kept = &starts[..starts.len().saturating_sub(TAIL)];
    kept.iter()
        .rposition(|&at| is_space(&text[at..], is_json))
        .map_or(0, |last| kept[last])
}

fn is_space(text: &[u8], is_json: bool) -> bool {
    match text {
        [b' ' | b'\n' | b'\r' | b'\t', ..] => true,
        [b'\\', b'n' | b'r' | b't', ..] => is_json,
        _ => false,
    }
}

/// Where each character of `text` starts, an escape being one character.
fn characters(text: &[u8], is_json: bool) -> impl Iterator<Item = usize> + '_ {
    let mut next = 0;
    std::iter::from_fn(move || {
        let at = next;
        next += match *text.get(at)? {
            b'\\' if is_json && text.get(at + 1) == Some(&b'u') => 6,
            b'\\' if is_json => 2,
            0xF0.. => 4,
            0xE0.. => 3,
            0xC0.. => 2,
            _ => 1,
        };
        Some(at)
    })
}
