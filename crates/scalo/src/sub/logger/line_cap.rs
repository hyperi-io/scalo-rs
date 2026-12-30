// Project:   scalo
// File:      crates/scalo/src/sub/logger/line_cap.rs
// Purpose:   Cut an over-long log line before it is scrubbed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Cuts a line to `logger.max_line_bytes` before the scrub reads it, so the
//! scrub's cost is bounded whatever a caller logs.
//!
//! The scrub needs what follows a secret: its own end, the end of the list it
//! is in or the name that marks it. So a cut text is scrubbed twice, to its limit
//! and with a [`WINDOW`] past it, and keeps the start the two have in common. Where
//! they differ a mask rested on text past the cut.

use std::cmp::Reverse;
use std::collections::HashSet;
use std::ops::Range;

use grippo::json::{Kind, read_keys};
use serde_json::Value as Json;

/// Stands in for a value the cap left no room for.
pub(crate) const ELIDED: &str = "<elided>";

/// [`ELIDED`] as a JSON string.
const ELIDED_JSON: &str = "\"<elided>\"";

/// What ends the `fields` of a JSON line that was cut.
pub(super) const TRUNCATED_JSON: &str = ",\"truncated\":true";

/// The shortest a string is cut to.
pub(crate) const SHORTEST: usize = 128;

/// The characters the scrub reads past a cut, an escape being one: the longest
/// list it masks whole.
const WINDOW: usize = 4_096;

/// The strings of one JSON line that get a window. One more is elided.
const WINDOWS: usize = 16;

/// Where the window past a cut at `keep` ends.
pub(crate) fn window_end(text: &[u8], keep: usize, is_json: bool) -> usize {
    characters(&text[keep..], is_json)
        .nth(WINDOW)
        .map_or(text.len(), |at| keep + at)
}

/// `keep`, or where a private key opens that has no end before it. With other text
/// before each line the scrub masks a key by its end alone, however far that is.
pub(crate) fn before_open_key(text: &[u8], keep: usize) -> usize {
    let text = &text[..keep];
    let header = |from: usize, open: &[u8]| {
        memchr::memmem::find_iter(&text[from..], open)
            .map(|at| from + at)
            .find(|at| {
                let name = &text[at + open.len()..];
                memchr::memmem::find(&name[..name.len().min(40)], b"PRIVATE KEY").is_some()
            })
    };
    let mut from = 0;
    while let Some(opens) = header(from, b"-----BEGIN ") {
        let Some(ends) = header(opens, b"-----END ") else {
            return opens;
        };
        from = ends;
    }
    keep
}

/// The length the scrubbed `text` keeps, given `short`, the same text scrubbed
/// without its window: their common start, back to a space.
pub(crate) fn common_start(text: &[u8], short: &[u8], is_json: bool) -> usize {
    if text == short {
        return text.len();
    }
    let same = text.iter().zip(short).take_while(|(a, b)| a == b).count();
    characters(text, is_json)
        .take_while(|&at| at < same)
        .filter(|&at| is_space(&text[at..], is_json))
        .last()
        .unwrap_or(0)
}

/// What [`cap`] cut, for [`Cut::close`] once the line is scrubbed.
pub(super) struct Cut {
    /// The line cut to its limit with no window, to scrub as the line is.
    pub(super) short: Vec<u8>,
    /// The string members of a JSON line that were cut, by object and place among
    /// the members left in it.
    /// `None` for a text line, which is cut at its end.
    members: Option<Vec<(Object, usize)>>,
    /// The objects of a JSON line with a member that no longer says what the
    /// others are.
    unkinded: Vec<Object>,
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

/// Cut `line` to about `max` bytes and a window past each cut. A line that isn't
/// a JSON object is cut as text, and loses its colour. `None` when it fits without
/// its colour.
pub(super) fn cap(line: &mut Vec<u8>, max: usize, is_json: bool) -> Option<Cut> {
    if is_json && let Some(cut) = cap_json(line, max) {
        return Some(cut);
    }
    let end = line.split_off(body_len(line));
    let mut plain = Vec::with_capacity(line.len());
    super::masking::strip_ansi(line, &mut plain);
    let mut keep = cut_at(&plain, max, false);
    if keep < plain.len() {
        keep = before_open_key(&plain, keep);
    }
    let cut = (keep < plain.len()).then(|| Cut {
        short: [&plain[..keep], &end].concat(),
        members: None,
        unkinded: Vec::new(),
    });
    plain.truncate(window_end(&plain, keep, false));
    plain.extend_from_slice(&end);
    *line = plain;
    cut
}

impl Cut {
    /// End each cut string of the scrubbed `line` where `short`, scrubbed too,
    /// stops agreeing with it. Then elide the long numbers in the text beside a
    /// lost `type`, once the scrub has read them: a token with its digits gone
    /// matches no rule.
    pub(super) fn close(&self, line: &mut Vec<u8>) {
        let short = &self.short;
        let Some(members) = &self.members else {
            let end = line.split_off(body_len(line));
            line.truncate(common_start(line, &short[..body_len(short)], false));
            if line.is_empty() {
                line.extend_from_slice(ELIDED.as_bytes());
            }
            line.extend_from_slice(&end);
            return;
        };
        let mut edits = Vec::with_capacity(members.len());
        for object in Object::ALL {
            // A record the scrub masked whole has no members left.
            let shorts = values(short, object).unwrap_or_default();
            let values = values(line, object).unwrap_or_default();
            for &(_, index) in members.iter().filter(|(of, _)| *of == object) {
                let Some(value) = values.get(index).filter(|value| value.is_string) else {
                    continue;
                };
                let text = value.text();
                let same = shorts.get(index).filter(|value| value.is_string);
                let keep = same.map_or(0, |same| {
                    common_start(&line[text.clone()], &short[same.text()], true)
                });
                edits.push(if keep == 0 {
                    (value.at.clone(), ELIDED_JSON)
                } else {
                    (text.start + keep..text.end, "")
                });
            }
        }
        apply(line, edits);

        let mut numbers = Vec::new();
        for &object in &self.unkinded {
            for value in values(line, object).unwrap_or_default() {
                let text = serde_json::from_slice::<String>(&line[value.at.clone()]).ok();
                if let Some(safe) = text.and_then(|text| without_numbers(&text)) {
                    numbers.push((value.at, Json::from(safe).to_string()));
                }
            }
        }
        apply(line, numbers);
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

    /// The member's name, as [`plain_key`] gives it.
    fn key(&self, line: &[u8]) -> String {
        let name = &line[self.member.start..self.at.start];
        let mut parts = name.split(|&byte| byte == b'"');
        plain_key(&String::from_utf8_lossy(parts.nth(1).unwrap_or_default()))
    }

    /// What the member and its comma come to once its fate is done.
    fn len_after(&self) -> usize {
        let member = self.member.len() + 1;
        match self.fate {
            Fate::Whole => member,
            Fate::Cut(keep) => member - self.text().len() + keep,
            Fate::Elided => member - self.at.len() + ELIDED_JSON.len(),
            Fate::Gone => 0,
        }
    }

    /// Elide it if any of it is left. Returns whether that changed it.
    fn elide(&mut self) -> bool {
        let left = matches!(self.fate, Fate::Whole | Fate::Cut(_));
        if left {
            self.fate = Fate::Elided;
        }
        left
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
/// every string at [`SHORTEST`]: the outer spans, then the largest values, then
/// whole members from the last, the span's before the event's. The message goes
/// after all of them. Then the longest strings are cut, or all of them when a
/// value has gone.
fn cap_json(line: &mut Vec<u8>, max: usize) -> Option<Cut> {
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
        // The largest first, so a long value can't take a short one after it.
        let mut largest: Vec<&mut Value> = rest.iter_mut().rev().collect();
        largest.sort_by_key(|value| Reverse(value.floor()));
        for value in largest {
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
        if string_holds_json(&line[value.at.clone()]) {
            over = over.saturating_sub(value.at.len() - ELIDED_JSON.len());
            value.fate = Fate::Elided;
            continue;
        }
        let keep = value.text().len().saturating_sub(over).max(SHORTEST);
        let text = &line[value.text()];
        let keep = before_open_key(text, cut_at(text, keep, true));
        over = over.saturating_sub(value.text().len() - keep);
        value.fate = Fate::Cut(keep);
    }

    let is_cut = |value: &&mut Value| matches!(value.fate, Fate::Cut(_));
    for value in values.iter_mut().filter(is_cut).skip(WINDOWS) {
        value.fate = Fate::Elided;
    }
    // One can take a name the other goes by.
    while elide_unnamed(line, &mut values) | elide_unkinded(line, &mut values) {}
    let unkinded = Object::ALL
        .into_iter()
        .filter(|&object| lost_kind(line, &values, object))
        .collect();
    let without_spans = body
        - edits
            .iter()
            .map(|(at, to)| at.len() - to.len())
            .sum::<usize>();
    drop_elided(&mut values, without_spans, max);

    let mut cut = Vec::new();
    let mut windows = Vec::new();
    let mut before = 0;
    let mut kept = 0;
    for (at, value) in values.iter().enumerate() {
        if value.index == 0 {
            kept = 0;
        }
        match value.fate {
            Fate::Whole => {}
            Fate::Cut(keep) => {
                let text = value.text();
                let read = window_end(&line[text.clone()], keep, true);
                windows.push(text.start + read..text.end);
                edits.push((text.start + keep..text.end, ""));
                cut.push((value.object, kept));
            }
            Fate::Elided => edits.push((value.at.clone(), ELIDED_JSON)),
            // Up to the next member, to take the comma with it.
            Fate::Gone if kept == 0 => {
                let next = values.get(at + 1).filter(|next| next.index > 0);
                let end = next.map_or(value.member.end, |next| next.member.start);
                edits.push((value.member.start..end, ""));
            }
            // From the end of the member before, to take the comma too.
            Fate::Gone => edits.push((before..value.member.end, "")),
        }
        before = value.member.end;
        kept += usize::from(value.fate != Fate::Gone);
    }
    let mut short = line.clone();
    apply(&mut short, edits.clone());
    for (at, _) in &mut edits {
        if let Some(window) = windows.iter().find(|window| window.end == at.end) {
            *at = window.clone();
        }
    }
    apply(line, edits);
    Some(Cut {
        short,
        members: Some(cut),
        unkinded,
    })
}

/// Drop elided members from the last while the line, `len` bytes before these
/// values change, comes out over `max`: `<elided>` can be longer than the value.
fn drop_elided(values: &mut [Value], len: usize, max: usize) {
    let others = len
        - values
            .iter()
            .map(|value| value.member.len() + 1)
            .sum::<usize>()
            .min(len);
    let mut len = others + values.iter().map(Value::len_after).sum::<usize>();
    // The message is the first.
    for value in values.iter_mut().skip(1).rev() {
        if len <= max {
            break;
        }
        if value.fate == Fate::Elided {
            len -= value.len_after();
            value.fate = Fate::Gone;
        }
    }
}

/// Whether `text` opens and closes as a JSON object or list does. Cut, it no
/// longer parses, and the scrub reads what is left as plain text.
pub(crate) fn holds_json(text: &str) -> bool {
    matches!(
        text.trim_ascii().as_bytes(),
        [b'{', .., b'}'] | [b'[', .., b']']
    )
}

/// [`holds_json`] of a string as JSON writes it, quotes and all. One that can't
/// be read counts as JSON, and so does a value that isn't a string.
fn string_holds_json(string: &[u8]) -> bool {
    serde_json::from_slice::<String>(string).map_or(true, |text| holds_json(&text))
}

/// Elide each value whose name in the same object isn't whole any more. Returns
/// whether that changed any.
fn elide_unnamed(line: &[u8], values: &mut [Value]) -> bool {
    let mut changed = false;
    let keys: Vec<String> = values.iter().map(|value| value.key(line)).collect();
    for object in Object::ALL {
        let lost = Names::of(
            values
                .iter()
                .zip(&keys)
                .filter(|(value, _)| value.object == object && value.fate != Fate::Whole)
                .map(|(_, key)| key.as_str()),
        );
        for (value, key) in values.iter_mut().zip(&keys) {
            if value.object == object && lost.cover(key) {
                changed |= value.elide();
            }
        }
    }
    changed
}

/// Whether `object` has lost a member that says what the others are.
fn lost_kind(line: &[u8], values: &[Value], object: Object) -> bool {
    values.iter().any(|value| {
        value.object == object && value.fate != Fate::Whole && gives_kind(&value.key(line))
    })
}

/// Elide each number and JSON text that holds a long number, in an object that
/// has lost its `type`: the scrub masks a bare card number beside
/// `"type": "debit card"`. Returns whether that changed any.
fn elide_unkinded(line: &[u8], values: &mut [Value]) -> bool {
    let mut changed = false;
    for object in Object::ALL {
        if !lost_kind(line, values, object) {
            continue;
        }
        for value in values.iter_mut().filter(|value| value.object == object) {
            let text = &line[value.at.clone()];
            if holds_number(text) && string_holds_json(text) {
                changed |= value.elide();
            }
        }
    }
    changed
}

/// The last words of a key that says what its object is.
const KINDS: [&str; 8] = [
    "type", "kind", "scheme", "category", "method", "brand", "object", "class",
];

/// Whether the member at `key`, as [`plain_key`] gives it, says what the others are.
pub(crate) fn gives_kind(key: &str) -> bool {
    KINDS.iter().any(|word| key.ends_with(word))
}

/// Whether `text` holds the digits of a card or an account.
pub(crate) fn holds_number(text: &[u8]) -> bool {
    let text = String::from_utf8_lossy(text);
    text.chars().filter(|c| c.is_numeric()).count() >= 6
}

/// The scrubbed `text` with [`ELIDED`] for each number that may be a card's or an
/// account's, or `None` when it has none. An IPv4 address stays, and so does the
/// hash in a token the scrub wrote. It is never longer than `text`.
pub(crate) fn without_numbers(text: &str) -> Option<String> {
    let mut out = String::with_capacity(text.len());
    let (mut from, mut at) = (0, 0);
    while at < text.len() {
        if let Some(end) = address_end(text.as_bytes(), at).or_else(|| hash_end(text, at)) {
            elide_runs(&text[from..at], &mut out);
            out.push_str(&text[at..end]);
            (from, at) = (end, end);
        } else {
            at = text.ceil_char_boundary(at + 1);
        }
    }
    elide_runs(&text[from..], &mut out);
    (out != text).then_some(out)
}

/// Add `text` to `out` with [`ELIDED`] for each long number.
fn elide_runs(text: &str, out: &mut String) {
    let (mut from, mut at) = (0, 0);
    while let Some(next) = text[at..].find(char::is_numeric) {
        at += next;
        if let Some(len) = long_number(&text[at..]) {
            out.push_str(&text[from..at]);
            out.push_str(ELIDED);
            at += len;
            from = at;
        } else {
            at = text.ceil_char_boundary(at + 1);
        }
    }
    out.push_str(&text[from..]);
}

/// Where the IPv4 address that opens at `at` ends. No digit or dotted digit is
/// beside one.
fn address_end(text: &[u8], at: usize) -> Option<usize> {
    let is_digit = |at: usize| text.get(at).is_some_and(u8::is_ascii_digit);
    let before = at.checked_sub(1);
    if !is_digit(at)
        || before.is_some_and(is_digit)
        || (at > 1 && text[at - 1] == b'.' && is_digit(at - 2))
    {
        return None;
    }
    let mut end = at;
    for octet in 0..4 {
        if octet > 0 {
            if text.get(end) != Some(&b'.') {
                return None;
            }
            end += 1;
        }
        let digits = text[end..]
            .iter()
            .take_while(|b| b.is_ascii_digit())
            .take(4);
        let (len, value) = digits.fold((0, 0), |(len, n), b| {
            (len + 1, n * 10 + u32::from(b - b'0'))
        });
        if !(1..=3).contains(&len) || value > 255 || (len > 2 && value < 100) {
            return None;
        }
        end += len;
    }
    (text.get(end) != Some(&b'.') || !is_digit(end + 1)).then_some(end)
}

/// Where the hash that opens at `at` ends, as in `[EMAIL_<32 hex digits>]`. One
/// with no letter may be an account's number.
fn hash_end(text: &str, at: usize) -> Option<usize> {
    let hash = text[at..].strip_prefix('_')?.as_bytes();
    let digits = hash.get(..32)?;
    let is_hash = hash.get(32) == Some(&b']')
        && digits
            .iter()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && !digits.iter().all(u8::is_ascii_digit);
    if !is_hash {
        return None;
    }
    // Last, because it walks back over the whole label, and only a `]` ends one.
    let label = |c: char| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_';
    let name = text[..at].trim_end_matches(label);
    (name.ends_with('[') && name.len() < at).then_some(at + "_".len() + 32)
}

/// The length of the long number `text` opens with: 8 digits or more, as long as
/// [`ELIDED`], with one space or dash between two at most, or a card's 13 with up
/// to 3 characters of spacing.
fn long_number(text: &str) -> Option<usize> {
    let is_blank = |c: char| (c.is_whitespace() && !c.is_control()) || is_dash(c);
    let is_spacing = |c: char| c.is_whitespace() || matches!(c, '.' | '_') || is_dash(c);
    let (digits, end) = digit_run(text, 3, is_spacing);
    if digits >= 13 {
        return Some(end);
    }
    let (digits, end) = digit_run(text, 1, is_blank);
    (digits >= ELIDED.len()).then_some(end)
}

/// Whether `c` is a dash of any script.
fn is_dash(c: char) -> bool {
    matches!(
        c,
        '-' | '\u{58A}' | '\u{5BE}' | '\u{1400}' | '\u{1806}' | '\u{2010}'
            ..='\u{2015}'
                | '\u{2E17}'
                | '\u{2E1A}'
                | '\u{2E3A}'
                | '\u{2E3B}'
                | '\u{2E40}'
                | '\u{2E5D}'
                | '\u{301C}'
                | '\u{3030}'
                | '\u{30A0}'
                | '\u{FE31}'
                | '\u{FE32}'
                | '\u{FE58}'
                | '\u{FE63}'
                | '\u{FF0D}'
                | '\u{10EAD}'
    )
}

/// How many digits `text` opens with, `gap` characters at most between two, and
/// where they end.
fn digit_run(text: &str, gap: usize, is_gap: impl Fn(char) -> bool) -> (usize, usize) {
    let (mut digits, mut skipped, mut end) = (0, 0, 0);
    for (at, c) in text.char_indices() {
        if c.is_numeric() {
            digits += 1;
            skipped = 0;
            end = at + c.len_utf8();
        } else if skipped < gap && is_gap(c) {
            skipped += 1;
        } else {
            break;
        }
    }
    (digits, end)
}

/// `key` in lower case, without the punctuation it ends in.
pub(crate) fn plain_key(key: &str) -> String {
    key.trim_end_matches(|c: char| c.is_ascii_punctuation())
        .to_ascii_lowercase()
}

/// Members the scrub may read another member's value under: a `value` under
/// what its `name` or `type` holds, and a `cs1` under its `cs1Label`. Both go by
/// how the key ends, as the scrub pairs `keyValue` too.
#[derive(Default)]
pub(crate) struct Names<'a> {
    any: bool,
    labelled: HashSet<&'a str>,
}

impl<'a> Names<'a> {
    /// The ones among `keys`, each as [`plain_key`] gives it.
    pub(crate) fn of(keys: impl Iterator<Item = &'a str>) -> Self {
        const NAMES: [&str; 5] = ["name", "key", "field", "header", "label"];
        let mut names = Self::default();
        for key in keys {
            names.any |= gives_kind(key) || NAMES.iter().any(|word| key.ends_with(word));
            if let Some(of) = key.strip_suffix("label") {
                names
                    .labelled
                    .insert(of.trim_end_matches(|c: char| c.is_ascii_punctuation()));
            }
        }
        names
    }

    /// Whether one of these can name the member at `key`.
    pub(crate) fn cover(&self, key: &str) -> bool {
        const VALUES: [&str; 3] = ["value", "val", "values"];
        (self.any && VALUES.iter().any(|word| key.ends_with(word))) || self.labelled.contains(key)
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
fn apply(line: &mut Vec<u8>, mut edits: Vec<(Range<usize>, impl AsRef<str>)>) {
    edits.sort_by_key(|(at, _)| at.start);
    let mut out = Vec::with_capacity(line.len());
    let mut from = 0;
    for (at, text) in edits {
        out.extend_from_slice(&line[from..at.start]);
        out.extend_from_slice(text.as_ref().as_bytes());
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
