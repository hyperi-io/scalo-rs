// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/format.rs
// Purpose:   The names, manifests, lists and record lines of signed files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What is on disk: file names, manifests, lists and record lines, written and read.

use std::borrow::Cow;
use std::fmt;
use std::io;
use std::sync::Arc;

use base64::Engine as _;
use base64::prelude::BASE64_STANDARD;
use bytes::Bytes;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;
use uuid::Uuid;

use super::keys::{Kind, SigningKey, SiteKeys};
use super::ledger::HIGHEST;
use crate::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use crate::transport::error::TransportResult;
use crate::transport::types::PayloadFormat;
use crate::transport::work_batch::{Record, RecordMeta};

/// The longest site name.
const MOST_SITE_BYTES: usize = 64;

/// Digits a number has in a file name, so names sort by number.
const DIGITS: usize = 20;

/// Why something read is not used.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum Flaw {
    #[error("it is not in the format")]
    Malformed,
    #[error("no key of the site signed it")]
    Unsigned,
    #[error("it was signed for another file name")]
    OtherFile,
}

/// Whether `site` can name a site in a file name.
pub(super) fn is_site(site: &str) -> bool {
    (1..=MOST_SITE_BYTES).contains(&site.len())
        && site
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum Part {
    Data,
    Manifest,
    List,
}

impl Part {
    const ALL: [Self; 3] = [Self::Data, Self::Manifest, Self::List];

    const fn ending(self) -> &'static str {
        match self {
            Self::Data => "ndjson.zst",
            Self::Manifest => "manifest",
            Self::List => "list",
        }
    }
}

/// A file's name: `<site>.<generation>.<number, 20 digits>.<ending>`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct Name {
    pub(super) site: String,
    pub(super) generation: Uuid,
    /// A list's is its own counter.
    pub(super) number: u64,
    pub(super) part: Part,
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self {
            site,
            generation,
            number,
            part,
        } = self;
        let ending = part.ending();
        write!(f, "{site}.{generation}.{number:0DIGITS$}.{ending}")
    }
}

impl Name {
    /// Read a name, `None` for any text this would not write.
    pub(super) fn parse(text: &str) -> Option<Self> {
        let mut fields = text.splitn(4, '.');
        let site = fields.next().filter(|site| is_site(site))?;
        let generation = Uuid::try_parse(fields.next()?).ok()?;
        let number = fields.next()?.parse().ok().filter(|n| *n > 0)?;
        let ending = fields.next()?;
        let name = Self {
            site: site.to_owned(),
            generation,
            number,
            part: Part::ALL.into_iter().find(|p| p.ending() == ending)?,
        };
        // A UUID and a number each have other spellings, which would be a second name for one file.
        (name.to_string() == text).then_some(name)
    }
}

/// A SHA-384, hex in JSON.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct Hash(pub(super) [u8; 48]);

impl Serialize for Hash {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&crate::hex::encode(&self.0))
    }
}

impl<'de> Deserialize<'de> for Hash {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let bytes = crate::hex::decode(&String::deserialize(deserializer)?);
        bytes
            .and_then(|bytes| bytes.try_into().ok())
            .map(Self)
            .ok_or_else(|| serde::de::Error::custom("not a SHA-384 in hex"))
    }
}

/// What a site signs about one data file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Manifest {
    pub(super) site: String,
    pub(super) generation: Uuid,
    pub(super) number: u64,
    /// The data file before this one, so a sender set back to an old copy shows.
    pub(super) previous: Option<Hash>,
    /// The data file's size as stored.
    pub(super) bytes: u64,
    pub(super) unpacked_bytes: u64,
    pub(super) records: u64,
    /// The data file as stored.
    pub(super) sha384: Hash,
    pub(super) time_ms: i64,
}

impl Manifest {
    pub(super) fn seal(&self, key: &SigningKey) -> TransportResult<Vec<u8>> {
        key.seal(Kind::Manifest, &to_json(self)?)
    }

    /// The manifest in `envelope`, when `name`'s site signed it for `name`.
    pub(super) fn open(name: &Name, envelope: &[u8], keys: &SiteKeys) -> Result<Self, Flaw> {
        Self::read(name, &keys.open(&name.site, Kind::Manifest, envelope)?)
    }

    pub(super) fn read(name: &Name, payload: &[u8]) -> Result<Self, Flaw> {
        let this: Self = serde_json::from_slice(payload).map_err(|_| Flaw::Malformed)?;
        if this.site != name.site
            || this.generation != name.generation
            || this.number != name.number
        {
            return Err(Flaw::OtherFile);
        }
        if this.previous.is_some() != (this.number > 1) {
            return Err(Flaw::Malformed);
        }
        Ok(this)
    }
}

/// What a site signs from time to time about all of its files, so files that
/// never arrive show as missing.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct List {
    pub(super) site: String,
    pub(super) generation: Uuid,
    pub(super) count: u64,
    pub(super) time_ms: i64,
    /// The highest number a file has, 0 before the first.
    pub(super) last: u64,
    /// The first and last number of each run of files the site still has.
    pub(super) kept: Vec<(u64, u64)>,
    /// Files the site has and has not copied for pickup.
    pub(super) not_picked_up: u64,
}

impl List {
    pub(super) fn seal(&self, key: &SigningKey) -> TransportResult<Vec<u8>> {
        key.seal(Kind::List, &to_json(self)?)
    }

    /// The list in `envelope`, when `name`'s site signed it for `name`.
    pub(super) fn open(name: &Name, envelope: &[u8], keys: &SiteKeys) -> Result<Self, Flaw> {
        Self::read(name, &keys.open(&name.site, Kind::List, envelope)?)
    }

    pub(super) fn read(name: &Name, payload: &[u8]) -> Result<Self, Flaw> {
        let this: Self = serde_json::from_slice(payload).map_err(|_| Flaw::Malformed)?;
        if this.site != name.site || this.generation != name.generation || this.count != name.number
        {
            return Err(Flaw::OtherFile);
        }
        if this.last > HIGHEST {
            return Err(Flaw::Malformed);
        }
        let mut below = 0;
        for &(first, last) in &this.kept {
            if first <= below || last < first || last > this.last {
                return Err(Flaw::Malformed);
            }
            below = last;
        }
        Ok(this)
    }
}

fn to_json(value: &impl Serialize) -> TransportResult<Vec<u8>> {
    serde_json::to_vec(value).map_err(|e| {
        crate::transport::error::TransportError::Internal(format!("signed files: {e}"))
    })
}

/// One record as a line of JSON, its payload in `json`, `text` or `base64`.
/// Unknown fields fail, so nothing a site wrote is dropped without a word.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Line<'a> {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timestamp_ms: Option<i64>,
    format: PayloadFormat,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    headers: Vec<HeaderLine<'a>>,
    #[serde(
        default,
        borrow,
        deserialize_with = "raw",
        skip_serializing_if = "Option::is_none"
    )]
    json: Option<&'a RawValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base64: Option<Cow<'a, str>>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HeaderLine<'a> {
    name: Cow<'a, str>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text: Option<Cow<'a, str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base64: Option<Cow<'a, str>>,
}

/// A payload of `null` is a value, where `Option` alone would read it as no payload.
fn raw<'de: 'a, 'a, D: Deserializer<'de>>(de: D) -> Result<Option<&'a RawValue>, D::Error> {
    <&RawValue>::deserialize(de).map(Some)
}

/// `payload` as JSON that comes back byte for byte: valid, on one line, no
/// space around it, and no deeper than a reader of the whole line takes.
fn as_json(payload: &str) -> Option<&RawValue> {
    let is_one_line = !payload.contains(['\n', '\r']);
    if !is_one_line || !json_depth_within(payload.as_bytes(), MAX_PARSE_DEPTH - 1) {
        return None;
    }
    let raw: &RawValue = serde_json::from_str(payload).ok()?;
    (raw.get().len() == payload.len()).then_some(raw)
}

/// `bytes` as text, or as base64 where it isn't UTF-8.
fn as_text(bytes: &[u8]) -> (Option<Cow<'_, str>>, Option<Cow<'_, str>>) {
    match std::str::from_utf8(bytes) {
        Ok(text) => (Some(text.into()), None),
        Err(_) => (None, Some(BASE64_STANDARD.encode(bytes).into())),
    }
}

/// The bytes [`as_text`] made a pair from.
fn from_text(text: Option<Cow<'_, str>>, base64: Option<Cow<'_, str>>) -> Result<Bytes, Flaw> {
    match (text, base64) {
        (Some(text), None) => Ok(text.into_owned().into()),
        (None, Some(base64)) => {
            let bytes = BASE64_STANDARD.decode(base64.as_bytes());
            bytes.map(Bytes::from).map_err(|_| Flaw::Malformed)
        }
        _ => Err(Flaw::Malformed),
    }
}

/// Write `record` to `out` as one line, its newline included.
pub(super) fn write_line(record: &Record, out: &mut impl io::Write) -> io::Result<()> {
    let json = std::str::from_utf8(&record.payload).ok().and_then(as_json);
    let (text, base64) = match json {
        Some(_) => (None, None),
        None => as_text(&record.payload),
    };
    let headers = record.headers.iter().map(|(name, value)| {
        let (text, base64) = as_text(value);
        HeaderLine {
            name: Cow::Borrowed(name),
            text,
            base64,
        }
    });
    let line = Line {
        key: record.key.as_deref().map(Cow::Borrowed),
        timestamp_ms: record.metadata.timestamp_ms,
        format: record.metadata.format,
        headers: headers.collect(),
        json,
        text,
        base64,
    };
    serde_json::to_writer(&mut *out, &line)?;
    out.write_all(b"\n")
}

/// The record in `line`, which has no newline.
pub(super) fn read_line(line: &[u8]) -> Result<Record, Flaw> {
    let line: Line = serde_json::from_slice(line).map_err(|_| Flaw::Malformed)?;
    let payload = match (line.json, line.text, line.base64) {
        (Some(json), None, None) => Bytes::copy_from_slice(json.get().as_bytes()),
        (None, text, base64) => from_text(text, base64)?,
        _ => return Err(Flaw::Malformed),
    };
    let headers = line.headers.into_iter().map(|header| {
        let value = from_text(header.text, header.base64)?;
        Ok((Arc::from(header.name), value))
    });
    Ok(Record {
        payload,
        key: line.key.map(Arc::from),
        headers: headers.collect::<Result<_, Flaw>>()?,
        metadata: RecordMeta {
            timestamp_ms: line.timestamp_ms,
            format: line.format,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::super::keys::tests::pair;
    use super::*;

    const GENERATION: Uuid = Uuid::from_u128(0x0193_f0a1_0000_7000_8000_0000_0000_0001);

    fn name(number: u64, part: Part) -> Name {
        Name {
            site: "north-1".into(),
            generation: GENERATION,
            number,
            part,
        }
    }

    #[test]
    fn a_name_has_one_spelling() {
        let start = "north-1.0193f0a1-0000-7000-8000-000000000001.";
        for (number, part, end) in [
            (1, Part::Data, "00000000000000000001.ndjson.zst"),
            (42, Part::Manifest, "00000000000000000042.manifest"),
            (u64::MAX, Part::List, "18446744073709551615.list"),
        ] {
            let text = format!("{start}{end}");
            assert_eq!(name(number, part).to_string(), text);
            assert_eq!(Name::parse(&text), Some(name(number, part)));
        }
        let good = name(1, Part::List).to_string();
        let id = GENERATION.to_string();
        for bad in [
            String::new(),
            good.replace("north-1", ""),
            good.replace("north-1", "North"),
            good.replace("north-1", "../north"),
            good.replace("north-1", &"n".repeat(MOST_SITE_BYTES + 1)),
            good.replace(&id, &id.to_uppercase()),
            good.replace(&id, &GENERATION.simple().to_string()),
            good.replace(&id, &GENERATION.braced().to_string()),
            good.replace("00001.list", "00000.list"),
            good.replace("00000000000000000001", "1"),
            good.replace("00000000000000000001", "+0000000000000000001"),
            good.replace("00000000000000000001", "18446744073709551616"),
            good.replace(".list", ".lists"),
            good.replace(".list", ""),
            format!("{good}.tmp"),
            format!("{good}\n"),
        ] {
            assert_eq!(Name::parse(&bad), None, "{bad:?}");
        }
    }

    fn keys() -> (SigningKey, SiteKeys) {
        let (private, public) = pair();
        let public = public.as_bytes();
        let keys = SiteKeys::from_pem([("north-1", public), ("south", public)]).unwrap();
        (SigningKey::from_pem(private.as_bytes()).unwrap(), keys)
    }

    #[test]
    fn a_manifest_opens_under_its_own_name_alone() {
        let (key, keys) = keys();
        let manifest = |number: u64, previous| Manifest {
            site: "north-1".into(),
            generation: GENERATION,
            number,
            previous,
            bytes: 10,
            unpacked_bytes: 90,
            records: 3,
            sha384: Hash([7; 48]),
            time_ms: 1_800_000_000_000,
        };
        let open = |name: &Name, manifest: &Manifest| {
            Manifest::open(name, &manifest.seal(&key).unwrap(), &keys)
        };
        let ours = name(2, Part::Manifest);
        let good = manifest(2, Some(Hash([1; 48])));
        assert_eq!(open(&ours, &good), Ok(good.clone()));
        let first = manifest(1, None);
        assert_eq!(open(&name(1, Part::Manifest), &first), Ok(first));

        let mut other_site = ours.clone();
        other_site.site = "south".into();
        let mut other_generation = ours.clone();
        other_generation.generation = Uuid::from_u128(1);
        for (name, manifest, want) in [
            (&name(3, Part::Manifest), &good, Flaw::OtherFile),
            (&other_site, &good, Flaw::OtherFile),
            (&other_generation, &good, Flaw::OtherFile),
            (&ours, &manifest(2, None), Flaw::Malformed),
            (
                &name(1, Part::Manifest),
                &manifest(1, Some(Hash([1; 48]))),
                Flaw::Malformed,
            ),
        ] {
            assert_eq!(open(name, manifest), Err(want), "{name}");
        }
        let short = br#"{"site":"north-1"}"#;
        let short = key.seal(Kind::Manifest, short).unwrap();
        assert_eq!(Manifest::open(&ours, &short, &keys), Err(Flaw::Malformed));
    }

    #[test]
    fn a_list_opens_when_its_runs_are_in_order() {
        let (key, keys) = keys();
        let ours = name(5, Part::List);
        let open = |count: u64, last: u64, kept: &[(u64, u64)]| {
            let list = List {
                site: "north-1".into(),
                generation: GENERATION,
                count,
                time_ms: 1_800_000_000_000,
                last,
                kept: kept.to_vec(),
                not_picked_up: 1,
            };
            let opened = List::open(&ours, &list.seal(&key).unwrap(), &keys);
            opened.map(|opened| assert_eq!(opened, list))
        };
        for (last, kept) in [
            (0, &[][..]),
            (HIGHEST, &[]),
            (9, &[(2, 2), (3, 9)]),
            (9, &[(9, 9)]),
        ] {
            assert_eq!(open(5, last, kept), Ok(()), "{last} {kept:?}");
        }
        assert_eq!(open(6, 0, &[]), Err(Flaw::OtherFile));
        for (last, kept) in [
            (HIGHEST + 1, &[][..]),
            (9, &[(0, 3)][..]),
            (9, &[(4, 3)]),
            (9, &[(2, 10)]),
            (9, &[(2, 5), (5, 6)]),
            (9, &[(5, 6), (2, 3)]),
        ] {
            assert_eq!(open(5, last, kept), Err(Flaw::Malformed), "{last} {kept:?}");
        }
    }

    fn record(payload: &[u8]) -> Record {
        Record {
            payload: Bytes::copy_from_slice(payload),
            key: Some("events".into()),
            headers: vec![
                ("text".into(), Bytes::from_static(b"a\nb")),
                ("bytes".into(), Bytes::from_static(b"\xff\x00")),
            ],
            metadata: RecordMeta {
                timestamp_ms: Some(-1),
                format: PayloadFormat::detect(payload),
            },
        }
    }

    #[test]
    fn a_record_comes_back_byte_for_byte() {
        let deep = "[".repeat(MAX_PARSE_DEPTH) + &"]".repeat(MAX_PARSE_DEPTH);
        for (payload, field) in [
            (&br#"{"a":1.0, "a":"\ud800"}"#[..], "json"),
            (b"null", "json"),
            (b"12345678901234567890.10", "json"),
            (b" {}", "text"),
            (b"{}\n", "text"),
            (b"{\n}", "text"),
            (b"{\"a\":", "text"),
            (b"", "text"),
            ("<13>caf\u{e9} \u{2028}\0".as_bytes(), "text"),
            (deep.as_bytes(), "text"),
            (b"\x82\xa1a\x01", "base64"),
        ] {
            let mut line = Vec::new();
            write_line(&record(payload), &mut line).unwrap();
            let text = std::str::from_utf8(&line).unwrap();
            assert_eq!(text.find('\n'), Some(text.len() - 1), "{text}");
            assert!(json_depth_within(&line, MAX_PARSE_DEPTH), "{text}");
            let fields: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
            // A lone surrogate is valid JSON text that `Value` can't hold.
            assert!(fields.is_null() || fields.get(field).is_some(), "{text}");
            assert_eq!(read_line(&line[..line.len() - 1]), Ok(record(payload)));
        }
        let bare = Record {
            payload: Bytes::from_static(b"{}"),
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        let mut line = Vec::new();
        write_line(&bare, &mut line).unwrap();
        assert_eq!(line, b"{\"format\":\"json\",\"json\":{}}\n");
        assert_eq!(read_line(line.trim_ascii_end()), Ok(bare));
    }

    #[test]
    fn a_line_no_sender_writes_is_malformed() {
        for bad in [
            "",
            "{}",
            r#"{"json":{}}"#,
            r#"{"format":"json"}"#,
            r#"{"format":"json","json":{},"text":""}"#,
            r#"{"format":"json","json":{},"json":{}}"#,
            r#"{"format":"json","text":"","base64":""}"#,
            r#"{"format":"json","base64":"!"}"#,
            r#"{"format":"xml","json":{}}"#,
            r#"{"format":"json","json":{},"partition":3}"#,
            r#"{"format":"json","json":{},"headers":[{"name":"a"}]}"#,
            r#"{"format":"json","json":{},"headers":[["a","b"]]} {}"#,
            r#"{"format":"json","json":{}} {}"#,
        ] {
            assert_eq!(read_line(bad.as_bytes()), Err(Flaw::Malformed), "{bad}");
        }
        assert_eq!(
            read_line(b"{\"format\":\"json\",\"text\":\"\xff\"}"),
            Err(Flaw::Malformed)
        );
    }
}
