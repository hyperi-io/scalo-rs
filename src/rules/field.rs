// Project:   scalo
// File:      src/rules/field.rs
// Purpose:   How a rule set reads the fields of a record
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A record is anything that implements [`FieldSource`]. scalo provides two:
//! [`JsonPayload`], raw JSON bytes read lazily with no DOM built, and
//! `serde_json::Value`, for a record already parsed.

use std::borrow::Cow;
use std::cell::RefCell;

use grippo::json::{Kind, Paths, Slot, Slots};
use grippo::path::Path;

/// A dotted field path, split once when the rule set compiles.
#[derive(Debug, Clone)]
pub struct FieldPath {
    text: Box<str>,
    segments: Box<[String]>,
    /// The path compiled for a raw JSON read.
    read: Paths,
}

impl PartialEq for FieldPath {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for FieldPath {}

impl std::hash::Hash for FieldPath {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.text.hash(state);
    }
}

impl FieldPath {
    /// Split `text` on `.`. `None` when it is empty or has an empty segment.
    #[must_use]
    pub fn parse(text: &str) -> Option<Self> {
        if text.is_empty() || text.split('.').any(str::is_empty) {
            return None;
        }
        let segments: Box<[String]> = text.split('.').map(str::to_string).collect();
        let read = Paths::new([Path::from_keys(segments.iter()).ok()?]);
        Some(Self {
            text: text.into(),
            segments,
            read,
        })
    }

    /// The path as written.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The path's segments, outermost first.
    #[must_use]
    pub fn segments(&self) -> &[String] {
        &self.segments
    }
}

impl std::fmt::Display for FieldPath {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

/// What a record holds at a path.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lookup<'a> {
    /// Nothing is at the path.
    Missing,
    /// JSON null.
    Null,
    /// A string, decoded, or a boolean as its JSON text.
    Text(Cow<'a, str>),
    /// A number's text as `serde_json` prints it: `1.50` reads `1.5`, `1e2`
    /// reads `100.0`, and an integer reads as written.
    Number(Cow<'a, str>),
    /// An object or an array.
    Composite,
}

impl<'a> Lookup<'a> {
    /// The text, when it is non-empty: what `exists` accepts and an action copies.
    #[must_use]
    pub fn present_text(self) -> Option<Cow<'a, str>> {
        match self {
            Self::Text(text) | Self::Number(text) if !text.is_empty() => Some(text),
            Self::Missing | Self::Null | Self::Text(_) | Self::Number(_) | Self::Composite => None,
        }
    }

    /// The text of a string, boolean or number.
    #[must_use]
    pub fn text(&self) -> Option<&str> {
        match self {
            Self::Text(text) | Self::Number(text) => Some(text),
            Self::Missing | Self::Null | Self::Composite => None,
        }
    }
}

/// A record a rule set reads fields from.
///
/// `Sync`, because a CEL condition reads the record through a resolver the
/// `cel` crate requires to be `Send + Sync`.
pub trait FieldSource: Sync {
    /// What the record holds at `path`.
    fn lookup(&self, path: &FieldPath) -> Lookup<'_>;

    /// The record as JSON bytes, which a `when` condition reads. `None` makes
    /// every `when` condition false.
    fn json(&self) -> Option<Cow<'_, [u8]>>;

    /// What another target's rows read at target field `path` while no row has
    /// assigned that target: one evaluated earlier that no row set, or one not
    /// evaluated yet.
    ///
    /// The target's own rows read [`lookup`](Self::lookup) instead, so a row can
    /// still confirm the value the record carries. Return [`Lookup::Missing`]
    /// for a value in the record that other targets' rows must not act on.
    fn unassigned_target(&self, path: &FieldPath) -> Lookup<'_> {
        self.lookup(path)
    }
}

/// A JSON object payload, read lazily: each lookup walks the bytes to the path
/// and builds no DOM.
#[derive(Debug, Clone, Copy)]
pub struct JsonPayload<'a> {
    bytes: &'a [u8],
}

impl<'a> JsonPayload<'a> {
    /// Wrap `bytes` after the depth check the lazy reader needs.
    ///
    /// `None` when they nest deeper than [`MAX_PARSE_DEPTH`](crate::parse_guard::MAX_PARSE_DEPTH):
    /// the lazy reader has no depth limit of its own, and a deep enough body
    /// overflows the stack.
    #[must_use]
    pub fn new(bytes: &'a [u8]) -> Option<Self> {
        crate::parse_guard::json_depth_within(bytes, crate::parse_guard::MAX_PARSE_DEPTH)
            .then_some(Self { bytes })
    }

    /// Wrap bytes the caller has already passed through
    /// [`json_depth_within`](crate::parse_guard::json_depth_within), or a parser
    /// with its own depth limit.
    #[must_use]
    pub fn trusted(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    /// The wrapped bytes.
    #[must_use]
    pub fn bytes(&self) -> &'a [u8] {
        self.bytes
    }
}

thread_local! {
    /// Scratch for [`JsonPayload`] reads, reused from one lookup to the next.
    static SLOTS: RefCell<Slots> = const { RefCell::new(Slots::new()) };
}

impl FieldSource for JsonPayload<'_> {
    /// The first value at `path`, read by grippo with every value it passes
    /// checked. A malformed one is [`Lookup::Missing`].
    fn lookup(&self, path: &FieldPath) -> Lookup<'_> {
        let slot = SLOTS.with_borrow_mut(|slots| {
            path.read
                .read_with(self.bytes, slots)
                .get(0)
                .unwrap_or(Slot::Malformed)
        });
        let Slot::Found(raw) = slot else {
            return Lookup::Missing;
        };
        match raw.kind() {
            Kind::Null => Lookup::Null,
            Kind::Object | Kind::Array => Lookup::Composite,
            Kind::Bool => Lookup::Text(Cow::Borrowed(raw.text())),
            Kind::Number => Lookup::Number(normalised_number(Cow::Borrowed(raw.text()))),
            Kind::String => raw.to_str().map_or(Lookup::Missing, Lookup::Text),
        }
    }

    fn json(&self) -> Option<Cow<'_, [u8]>> {
        Some(Cow::Borrowed(self.bytes))
    }
}

/// A JSON number's text as serde_json prints it, so the raw and parsed paths
/// agree: `1.50` reads `1.5` and `1e2` reads `100.0`. A plain integer is
/// already in that form and skips the parse.
pub(crate) fn normalised_number(raw: Cow<'_, str>) -> Cow<'_, str> {
    let digits = raw.strip_prefix('-').unwrap_or(&raw);
    let plain_integer = (1..=18).contains(&digits.len())
        && digits.bytes().all(|b| b.is_ascii_digit())
        && (digits == "0" || !digits.starts_with('0'))
        && raw != "-0";
    if plain_integer {
        return raw;
    }
    raw.parse::<serde_json::Number>()
        .map_or(raw, |number| Cow::Owned(number.to_string()))
}

impl FieldSource for serde_json::Value {
    fn lookup(&self, path: &FieldPath) -> Lookup<'_> {
        let mut node = self;
        for segment in path.segments() {
            match node.get(segment.as_str()) {
                Some(next) => node = next,
                None => return Lookup::Missing,
            }
        }
        match node {
            serde_json::Value::Null => Lookup::Null,
            serde_json::Value::Bool(b) => {
                Lookup::Text(Cow::Borrowed(if *b { "true" } else { "false" }))
            }
            serde_json::Value::Number(n) => Lookup::Number(Cow::Owned(n.to_string())),
            serde_json::Value::String(s) => Lookup::Text(Cow::Borrowed(s)),
            serde_json::Value::Array(_) | serde_json::Value::Object(_) => Lookup::Composite,
        }
    }

    /// The value written out, so a `when` condition costs one serialisation.
    fn json(&self) -> Option<Cow<'_, [u8]>> {
        serde_json::to_vec(self).ok().map(Cow::Owned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn path(text: &str) -> FieldPath {
        FieldPath::parse(text).unwrap()
    }

    #[test]
    fn a_path_with_an_empty_segment_is_refused() {
        for bad in ["", ".", "a.", ".a", "a..b"] {
            assert!(FieldPath::parse(bad).is_none(), "{bad:?}");
        }
        assert_eq!(path("a.b.c").segments(), ["a", "b", "c"]);
    }

    /// Both sources read every JSON kind the same way, so a rule set behaves the
    /// same over raw bytes and a parsed value.
    #[test]
    fn json_bytes_and_a_parsed_value_agree_on_every_kind() {
        let text = r#"{"s":"web-1","e":"","n":42,"f":1.5,"b":true,"z":null,"o":{"k":"v"},"a":[1],"esc":"a\"b","f0":1.50,"x":1e2,"xn":-2.5E-3,"nz":-0,"neg":-7,"big":18446744073709551616}"#;
        let bytes = JsonPayload::new(text.as_bytes()).unwrap();
        let value: serde_json::Value = serde_json::from_str(text).unwrap();
        let cases = [
            ("s", Lookup::Text(Cow::Borrowed("web-1"))),
            ("e", Lookup::Text(Cow::Borrowed(""))),
            ("n", Lookup::Number(Cow::Borrowed("42"))),
            ("f", Lookup::Number(Cow::Borrowed("1.5"))),
            ("b", Lookup::Text(Cow::Borrowed("true"))),
            ("z", Lookup::Null),
            ("o", Lookup::Composite),
            ("a", Lookup::Composite),
            ("o.k", Lookup::Text(Cow::Borrowed("v"))),
            ("esc", Lookup::Text(Cow::Borrowed("a\"b"))),
            ("f0", Lookup::Number(Cow::Borrowed("1.5"))),
            ("x", Lookup::Number(Cow::Borrowed("100.0"))),
            ("xn", Lookup::Number(Cow::Borrowed("-0.0025"))),
            ("nz", Lookup::Number(Cow::Borrowed("-0.0"))),
            ("neg", Lookup::Number(Cow::Borrowed("-7"))),
            (
                "big",
                Lookup::Number(Cow::Borrowed("1.8446744073709552e+19")),
            ),
            ("absent", Lookup::Missing),
            ("s.deeper", Lookup::Missing),
        ];
        for (field, expected) in cases {
            assert_eq!(bytes.lookup(&path(field)), expected, "bytes {field}");
            assert_eq!(value.lookup(&path(field)), expected, "value {field}");
        }
    }

    /// The raw read takes the first of duplicate keys, decodes an escaped key,
    /// and finds nothing in a malformed value.
    #[test]
    fn json_bytes_read_the_first_duplicate_and_escaped_keys() {
        let text = br#"{"dup":"first","dup":"second","k\u0065y":"v","bad":"\x"}"#;
        let payload = JsonPayload::new(text).unwrap();
        // (field, what the bytes give)
        let cases = [
            ("dup", Lookup::Text(Cow::Borrowed("first"))),
            ("key", Lookup::Text(Cow::Borrowed("v"))),
            ("bad", Lookup::Missing),
        ];
        for (field, expected) in cases {
            assert_eq!(payload.lookup(&path(field)), expected, "{field}");
        }
    }

    #[test]
    fn an_unescaped_string_is_borrowed_from_the_payload() {
        let text = br#"{"host":"web-1"}"#;
        let payload = JsonPayload::new(text).unwrap();
        assert!(matches!(
            payload.lookup(&path("host")),
            Lookup::Text(Cow::Borrowed("web-1"))
        ));
    }

    #[test]
    fn a_payload_past_the_depth_bound_is_refused() {
        let deep = format!(
            "{}{}",
            "[".repeat(crate::parse_guard::MAX_PARSE_DEPTH + 1),
            "]".repeat(crate::parse_guard::MAX_PARSE_DEPTH + 1)
        );
        assert!(JsonPayload::new(deep.as_bytes()).is_none());
    }

    #[test]
    fn present_text_refuses_empty_null_and_composite() {
        assert_eq!(
            Lookup::Text(Cow::Borrowed("x")).present_text().as_deref(),
            Some("x")
        );
        for absent in [
            Lookup::Text(Cow::Borrowed("")),
            Lookup::Null,
            Lookup::Missing,
            Lookup::Composite,
        ] {
            assert_eq!(absent.present_text(), None);
        }
    }

    #[test]
    fn either_source_hands_over_the_record_as_json() {
        let text = r#"{"n":3,"o":{"k":"v"}}"#;
        let bytes = JsonPayload::new(text.as_bytes()).unwrap();
        let value: serde_json::Value = serde_json::from_str(text).unwrap();
        assert_eq!(bytes.json().as_deref(), Some(text.as_bytes()));
        let written: serde_json::Value = serde_json::from_slice(&value.json().unwrap()).unwrap();
        assert_eq!(written, value);
    }
}
