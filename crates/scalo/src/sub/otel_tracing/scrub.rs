// Project:   scalo
// File:      crates/scalo/src/sub/otel_tracing/scrub.rs
// Purpose:   Mask credentials and personal data in spans before export
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A span exporter that masks each span as the logger masks a JSON line.

use std::borrow::Cow;
use std::time::Duration;

use grippo::scrub::{Report, ScrubScratch, Scrubber};
use opentelemetry::trace::Status;
use opentelemetry::{Array, KeyValue, StringValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use serde_json::{Value as Json, json};

use crate::logger::line_cap::{
    ELIDED, Names, SHORTEST, before_open_key, common_start, gives_kind, holds_json, holds_number,
    plain_key, window_end, without_numbers,
};
use crate::logger::{REDACTED, SpanScrub};

/// The key a JSON log line holds a span's fields under, so an
/// `except_fields` path covers both.
const SPAN: &str = "span";

/// The key a JSON log line holds an event's fields under.
const EVENT: &str = "fields";

/// Masks every span handed to `inner`. With no `scrub`, spans pass as they are.
#[derive(Debug)]
pub(crate) struct ScrubbedSpanExporter<E> {
    inner: E,
    scrub: Option<SpanScrub>,
}

impl<E> ScrubbedSpanExporter<E> {
    pub(crate) fn new(inner: E, scrub: Option<SpanScrub>) -> Self {
        Self { inner, scrub }
    }
}

impl<E: SpanExporter> SpanExporter for ScrubbedSpanExporter<E> {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        if let Some(scrub) = &self.scrub {
            let scrubber = &*scrub.scrubber;
            scrubber.with_buffers(|scratch, report| {
                let mut masking = Masking {
                    scrubber,
                    scratch,
                    report,
                    left: 0,
                };
                for span in &mut batch {
                    masking.left = match scrub.max_bytes {
                        0 => usize::MAX,
                        max => max,
                    };
                    masking.span(span);
                }
            });
        }
        self.inner.export(batch).await
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &Resource) {
        self.inner.set_resource(resource);
    }
}

struct Masking<'a> {
    scrubber: &'a Scrubber,
    scratch: &'a mut ScrubScratch,
    report: &'a mut Report,
    /// The bytes of text the scrub may still read of this span.
    left: usize,
}

impl Masking<'_> {
    fn span(&mut self, span: &mut SpanData) {
        // The error comes before anything that could use up the limit.
        self.text(&mut span.name);
        if let Status::Error { description } = &mut span.status {
            self.text(description);
        }
        self.attributes(SPAN, &mut span.attributes);
        for event in &mut span.events.events {
            self.text(&mut event.name);
            self.attributes(EVENT, &mut event.attributes);
        }
        for link in &mut span.links.links {
            self.attributes(SPAN, &mut link.attributes);
        }
    }

    /// Cut `text` to what this span has left, or elide it whole when it holds
    /// JSON.
    fn fit(&mut self, text: &mut String) -> Fit {
        if text.len() <= self.left {
            self.left -= text.len();
            return Fit::Whole;
        }
        if text.len() > ELIDED.len() && holds_json(text) {
            self.left = self.left.saturating_sub(ELIDED.len());
            ELIDED.clone_into(text);
            return Fit::Elided;
        }
        let keep = text.floor_char_boundary(std::mem::take(&mut self.left));
        if keep >= SHORTEST {
            let keep = before_open_key(text.as_bytes(), keep);
            text.truncate(window_end(text.as_bytes(), keep, false));
            Fit::Cut(keep)
        } else if text.len() > ELIDED.len() {
            ELIDED.clone_into(text);
            Fit::Elided
        } else {
            Fit::Whole
        }
    }

    fn text(&mut self, text: &mut Cow<'static, str>) {
        let fit = if text.len() > self.left {
            self.fit(text.to_mut())
        } else {
            self.left -= text.len();
            Fit::Whole
        };
        let short = match fit {
            Fit::Cut(keep) => Some(self.scrubbed(&text[..keep]).into_owned()),
            Fit::Whole | Fit::Elided => None,
        };
        if let Cow::Owned(masked) = self.scrubbed(text) {
            *text = Cow::Owned(masked);
        }
        if let Some(short) = short {
            close(text.to_mut(), &short, fit);
        }
    }

    fn scrubbed<'t>(&mut self, text: &'t str) -> Cow<'t, str> {
        self.scrubber
            .scrub_text_with(text.as_bytes(), self.scratch, self.report)
            .map_or(Cow::Borrowed(text), |masked| {
                Cow::Owned(String::from_utf8_lossy_owned(masked))
            })
    }

    /// Mask the attributes as the members of one JSON object under `parent`,
    /// because the scrub masks a `value` by the `name` beside it.
    fn attributes(&mut self, parent: &str, attributes: &mut [KeyValue]) {
        let keys: Vec<String> = attributes
            .iter()
            .map(|attribute| plain_key(attribute.key.as_str()))
            .collect();
        let names: Vec<opentelemetry::Key> = attributes
            .iter()
            .map(|attribute| attribute.key.clone())
            .collect();
        let mut read: Vec<(Json, Vec<Fit>)> = attributes
            .iter()
            .map(|attribute| self.fit_value(to_json(&attribute.value)))
            .collect();
        let shortened = |fits: &[Fit]| fits.iter().any(|&fit| fit != Fit::Whole);
        // A name sent twice is one member, so its first value names nothing.
        let is_lost = |at: usize, read: &[(Json, Vec<Fit>)]| {
            shortened(&read[at].1) || keys[at + 1..].contains(&keys[at])
        };
        let lost_kind = |read: &[(Json, Vec<Fit>)]| {
            keys.iter()
                .zip(read)
                .enumerate()
                .any(|(at, (key, (_, fits)))| {
                    // `Type` and `type` are two members, and either names the kind.
                    let is_sent_again = names[at + 1..].contains(&names[at]);
                    shortened(fits) && gives_kind(key) && !is_sent_again
                })
        };
        // Eliding one can take a name another goes by.
        loop {
            let lost = Names::of(
                (0..keys.len())
                    .filter(|&at| is_lost(at, &read))
                    .map(|at| keys[at].as_str()),
            );
            let unkinded = lost_kind(&read);
            let mut changed = false;
            for (key, (value, fits)) in keys.iter().zip(&mut read) {
                // A string keeps the rest of its text, and loses the number once scrubbed.
                let is_text = value.as_str().is_some_and(|text| !holds_json(text));
                let goes = lost.cover(key)
                    || (unkinded && !is_text && holds_number(value.to_string().as_bytes()));
                if goes && *fits != [Fit::Elided] {
                    *value = ELIDED.into();
                    *fits = vec![Fit::Elided];
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        let unkinded = lost_kind(&read);

        let members: serde_json::Map<String, Json> = attributes
            .iter()
            .zip(&read)
            .map(|(attribute, (value, _))| (attribute.key.to_string(), value.clone()))
            .collect();
        // A key sent twice is one member, with its last value.
        let sent_last = (members.len() < attributes.len()).then(|| members.clone());
        let mut record = json!({ parent: &members });
        let masked = self
            .scrubber
            .scrub_value_with(&mut record, self.scratch, self.report);
        for (attribute, (value, fits)) in attributes.iter_mut().zip(read) {
            if !masked && sent_last.is_none() && !shortened(&fits) && !unkinded {
                continue;
            }
            let key = attribute.key.as_str();
            let sent = sent_last.as_ref().and_then(|members| members.get(key));
            let mut new = match record[parent].get(key) {
                Some(member) if sent.is_none_or(|sent| *sent == value || sent != member) => {
                    member.clone()
                }
                // An earlier value of its key, or a name that was masked too.
                _ => self.alone(parent, attribute, &value, &members),
            };
            // Only a string on its own is cut: a list that has to be is elided.
            if let ([Fit::Cut(keep)], Json::String(sent), Json::String(text)) =
                (fits.as_slice(), &value, &mut new)
            {
                let short = self.alone(parent, attribute, &json!(sent[..*keep]), &members);
                close(text, short.as_str().unwrap_or_default(), fits[0]);
            }
            if unkinded && let Some(safe) = new.as_str().and_then(without_numbers) {
                new = safe.into();
            }
            if shortened(&fits) || new != value {
                attribute.value = from_json(new);
            }
        }
    }

    /// Cut each string of `value` to what this span has left.
    fn fit_value(&mut self, mut value: Json) -> (Json, Vec<Fit>) {
        let mut fits: Vec<Fit> = strings(&mut value).map(|text| self.fit(text)).collect();
        // An item can be masked by the one before it, as after `--password`.
        if value.is_array() && fits.iter().any(|&fit| fit != Fit::Whole) {
            strings(&mut value).for_each(|text| ELIDED.clone_into(text));
            fits.fill(Fit::Elided);
        }
        (value, fits)
    }

    /// `value` masked beside the other `members`, else as the one member under
    /// `parent`, and the attribute's name with it. A record the scrubber can't mask
    /// in part becomes the mask whole.
    fn alone(
        &mut self,
        parent: &str,
        attribute: &mut KeyValue,
        value: &Json,
        members: &serde_json::Map<String, Json>,
    ) -> Json {
        let mut beside = members.clone();
        beside.insert(attribute.key.to_string(), value.clone());
        let mut record = json!({ parent: beside });
        self.scrubber
            .scrub_value_with(&mut record, self.scratch, self.report);
        if let Some(masked) = record[parent].get(attribute.key.as_str()) {
            return masked.clone();
        }
        // Two names masked to one leave the record the mask whole.
        let collided = !record[parent].is_object();
        let mut record = json!({ parent: { attribute.key.as_str(): value } });
        self.scrubber
            .scrub_value_with(&mut record, self.scratch, self.report);
        let (name, masked) =
            only_member(record, parent).unwrap_or_else(|| (REDACTED.into(), REDACTED.into()));
        if name != attribute.key.as_str() {
            attribute.key = name.into();
        }
        if collided { REDACTED.into() } else { masked }
    }
}

/// What [`Masking::fit`] did to a string.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fit {
    Whole,
    /// Cut to this many bytes and a window past them.
    Cut(usize),
    Elided,
}

/// End the scrubbed `text` where `short`, scrubbed without its window, stops
/// agreeing with it, at the bytes `fit` kept at most: a mask can be longer than
/// what it hides.
fn close(text: &mut String, short: &str, fit: Fit) {
    let short = match fit {
        Fit::Cut(keep) => &short[..short.floor_char_boundary(keep)],
        Fit::Whole | Fit::Elided => short,
    };
    text.truncate(common_start(text.as_bytes(), short.as_bytes(), false));
    if text.is_empty() {
        text.push_str(ELIDED);
    }
}

/// The string `value` is, or each one in the list it is.
fn strings(value: &mut Json) -> impl Iterator<Item = &mut String> {
    let items = match value {
        Json::Array(items) => items.as_mut_slice(),
        one => std::slice::from_mut(one),
    };
    items.iter_mut().filter_map(|item| match item {
        Json::String(text) => Some(text),
        _ => None,
    })
}

/// The one member of the object `record` holds under `parent`.
fn only_member(mut record: Json, parent: &str) -> Option<(String, Json)> {
    match record.get_mut(parent)?.take() {
        Json::Object(members) => members.into_iter().next(),
        _ => None,
    }
}

fn to_json(value: &Value) -> Json {
    match value {
        Value::Bool(v) => json!(v),
        Value::I64(v) => json!(v),
        Value::F64(v) => json!(v),
        Value::String(v) => json!(v.as_str()),
        Value::Array(Array::Bool(v)) => json!(v),
        Value::Array(Array::I64(v)) => json!(v),
        Value::Array(Array::F64(v)) => json!(v),
        Value::Array(Array::String(v)) => v.iter().map(StringValue::as_str).collect(),
        other => json!(other.to_string()),
    }
}

/// A masked value as an attribute: a list of strings, else one string.
fn from_json(value: Json) -> Value {
    let text = |value: Json| match value {
        Json::String(text) => text,
        other => other.to_string(),
    };
    match value {
        Json::Array(items) => Value::Array(Array::String(
            items.into_iter().map(|item| text(item).into()).collect(),
        )),
        other => Value::String(text(other).into()),
    }
}

#[cfg(test)]
mod tests {
    use opentelemetry::trace::{Span as _, SpanContext, Tracer as _, TracerProvider as _};
    use opentelemetry_sdk::trace::{InMemorySpanExporter, SdkTracerProvider, Span};

    use super::*;
    use crate::logger::ScrubSettings;

    const PASSWORD: &str = "hunter2-Zq9";

    /// The one span `record` fills in, as it leaves the masking exporter.
    fn exported(settings: &ScrubSettings, name: &str, record: impl FnOnce(&mut Span)) -> SpanData {
        let scrub = crate::logger::default_span_scrub(settings).unwrap();
        exported_through(scrub, name, record)
    }

    fn exported_through(
        scrub: Option<SpanScrub>,
        name: &str,
        record: impl FnOnce(&mut Span),
    ) -> SpanData {
        let sink = InMemorySpanExporter::default();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(ScrubbedSpanExporter::new(sink.clone(), scrub))
            .build();
        let mut span = provider.tracer("masking").start(name.to_owned());
        record(&mut span);
        span.end();
        sink.get_finished_spans().unwrap().remove(0)
    }

    fn attribute(settings: &ScrubSettings, key: &'static str, value: Value) -> KeyValue {
        exported(settings, "work", |span| {
            span.set_attribute(KeyValue::new(key, value));
        })
        .attributes
        .remove(0)
    }

    fn strings(items: &[&str]) -> Value {
        Value::Array(Array::String(
            items.iter().map(|item| (*item).to_owned().into()).collect(),
        ))
    }

    #[test]
    fn an_attribute_that_holds_a_secret_is_masked() {
        let url = format!("https://u:{PASSWORD}@h/");
        let masked_url = format!("https://u:{REDACTED}@h/");
        let rows: [(&str, Value, Value); 6] = [
            ("db.url", url.clone().into(), masked_url.clone().into()),
            (
                "error",
                format!("login failed, token={PASSWORD}").into(),
                format!("login failed, token={REDACTED}").into(),
            ),
            ("db_password", PASSWORD.into(), REDACTED.into()),
            ("pin", 4921_i64.into(), REDACTED.into()),
            (
                "urls",
                strings(&[&url, "https://h/"]),
                strings(&[&masked_url, "https://h/"]),
            ),
            (
                "config",
                format!("Config {{ host: \"db\", password: \"{PASSWORD}\" }}").into(),
                format!("Config {{ host: \"db\", password: \"{REDACTED}\" }}").into(),
            ),
        ];
        for (key, value, want) in rows {
            let got = attribute(&ScrubSettings::default(), key, value);
            assert_eq!((got.key.as_str(), &got.value), (key, &want), "{key}");
        }
    }

    /// Where the mask's own spelling is not the point, the secret is gone.
    #[test]
    fn no_secret_is_left_in_a_nested_value_or_a_name() {
        let nested = format!(r#"{{"db":{{"password":"{PASSWORD}","url":"pg://u:{PASSWORD}@h"}}}}"#);
        let named: &'static str = "https://u:hunter2-Zq9@h/x";
        for (key, value, secret) in [
            ("config", nested.into(), PASSWORD),
            ("api_keys", strings(&[PASSWORD, "other-Kx7"]), PASSWORD),
            (
                "headers",
                strings(&["accept: */*", &format!("authorization: {PASSWORD}")]),
                PASSWORD,
            ),
            (
                "note",
                "sent to jo.citizen@example.com".into(),
                "jo.citizen",
            ),
            (named, 7_i64.into(), PASSWORD),
        ] {
            let got = attribute(&ScrubSettings::default(), key, value);
            assert!(!format!("{got:?}").contains(secret), "{key}: {got:?}");
        }
    }

    #[test]
    fn an_attribute_with_no_secret_keeps_its_value_and_type() {
        for value in [
            Value::from(512_i64),
            0.25.into(),
            f64::INFINITY.into(),
            true.into(),
            "/v1/items/{id}".into(),
            Value::Array(Array::I64(vec![1, 2])),
            strings(&["a", "b"]),
        ] {
            let got = attribute(&ScrubSettings::default(), "records", value.clone());
            assert_eq!((got.key.as_str(), got.value), ("records", value));
        }
    }

    #[test]
    fn names_events_links_and_status_are_masked() {
        let url = format!("https://u:{PASSWORD}@h/x");
        let span = exported(&ScrubSettings::default(), &url, |span| {
            span.add_event(
                format!("retry {url}"),
                vec![KeyValue::new(
                    "exception.message",
                    format!("refused: {url}"),
                )],
            );
            span.add_link(
                SpanContext::empty_context(),
                vec![KeyValue::new("peer_token", PASSWORD)],
            );
            span.set_status(Status::error(format!("password={PASSWORD}")));
        });
        assert_eq!((span.events.len(), span.links.len()), (1, 1));
        let printed = format!("{span:?}");
        assert!(!printed.contains(PASSWORD), "{printed}");
        assert_eq!(printed.matches(REDACTED).count(), 5, "{printed}");
    }

    /// A path excepted for a log line's span fields is left in clear here too.
    #[test]
    fn an_excepted_field_keeps_its_value() {
        let settings = ScrubSettings {
            except_fields: vec!["span.request_token".into()],
            ..ScrubSettings::default()
        };
        for (key, want) in [("request_token", PASSWORD), ("other_token", REDACTED)] {
            let got = attribute(&settings, key, PASSWORD.into());
            assert_eq!(got.value.as_str(), want, "{key}");
        }
    }

    /// A span's text past the limit is cut before the scrub reads it, and no
    /// cut string shows part of the card number it ends in.
    #[test]
    fn a_long_span_is_cut_and_shows_no_half_secret() {
        let card = "4111 1111 1111 1111";
        let settings = ScrubSettings::default();
        for spare in 0..card.len() {
            let room = 16_000 - "work".len() - spare;
            let filler = "word ".repeat(room / 5) + &" ".repeat(room % 5);
            let span = exported(&settings, "work", |span| {
                span.set_attribute(KeyValue::new("body", format!("{filler}{card}")));
                span.set_attribute(KeyValue::new("late", "x".repeat(200)));
                span.set_attribute(KeyValue::new("n", 7));
            });
            let body = span.attributes[0].value.as_str();
            assert!(body.len() > 15_000 && body.len() < 16_000, "{spare}");
            assert!(!body.contains('4'), "{spare}: {}", &body[body.len() - 80..]);
            assert_eq!(span.attributes[1].value.as_str(), ELIDED, "{spare}");
            assert_eq!(span.attributes[2].value, Value::I64(7), "{spare}");
        }
    }

    /// A value is masked by the name beside it in a span and in an event, as in a
    /// log line, and goes when that name was cut. One no credential names stays.
    #[test]
    fn a_value_is_masked_by_the_name_beside_it() {
        let long = "word ".repeat(4_000);
        let cases = [
            ("name", "DB_PASSWORD", "value", false),
            ("env.key", "DB_PASSWORD", "env.value", false),
            ("cs1_label", "password", "cs1", false),
            ("name", long.as_str(), "value", false),
            ("name", "colour", "value", true),
            ("type", "colour", "value", true),
        ];
        for (name, text, value, stays) in cases {
            let pair = || {
                vec![
                    KeyValue::new(value, PASSWORD),
                    KeyValue::new("n", 7),
                    KeyValue::new(name, text.to_owned()),
                ]
            };
            let span = exported(&ScrubSettings::default(), "work", |span| {
                span.set_attributes(pair());
            });
            let event = exported(&ScrubSettings::default(), "work", |span| {
                span.add_event("saved", pair());
            });
            let event = &event.events.events[0].attributes;
            for attributes in [&span.attributes, event] {
                let got = attributes[0].value.as_str();
                assert_eq!(got == PASSWORD, stays, "{name}: {got}");
                assert_eq!(attributes[1].value, Value::I64(7), "{name}");
            }
        }
    }

    /// A card number is masked by the `type` beside it, and goes when that went.
    #[test]
    fn a_card_number_is_masked_by_the_type_beside_it() {
        let card = format!("4111{}", "1".repeat(12));
        for filler in [1, 4_000] {
            let span = exported(&ScrubSettings::default(), "work", |span| {
                span.set_attributes([
                    KeyValue::new("number", card.parse::<i64>().unwrap()),
                    KeyValue::new("body", "word ".repeat(filler)),
                    KeyValue::new("type", "debit card"),
                ]);
            });
            let got = span.attributes[0].value.to_string();
            assert!(!got.contains(&card), "{filler}: {got}");
        }
    }

    /// A short `TYPE` is another member, so it doesn't stand in for a lost `type`.
    #[test]
    fn a_type_in_capitals_does_not_stand_in_for_a_lost_one() {
        let card = format!("4111{}", "1".repeat(12));
        let span = exported(&ScrubSettings::default(), "work", |span| {
            span.set_attributes([
                KeyValue::new("number", card.parse::<i64>().unwrap()),
                KeyValue::new("type", "debit card ".repeat(4_000)),
                KeyValue::new("TYPE", "ok"),
            ]);
        });
        let got = span.attributes[0].value.to_string();
        assert!(!got.contains(&card), "{got}");
    }

    /// Beside a lost `type` a long number goes, and an address stays.
    #[test]
    fn an_address_stays_beside_a_lost_type() {
        let json = format!("{{{}}}", "a".repeat(17_000));
        for lost in [json, "word ".repeat(4_000)] {
            let span = exported(&ScrubSettings::default(), "work", |span| {
                span.set_attributes([
                    KeyValue::new("client", "203.0.113.77"),
                    KeyValue::new("note", "paid 4111.1111.1111.1111 ok"),
                    KeyValue::new("account", 1_234_567),
                    KeyValue::new("port", 12_345),
                    KeyValue::new("content_type", lost),
                ]);
            });
            let got: Vec<_> = span.attributes[..4]
                .iter()
                .map(|attribute| attribute.value.to_string())
                .collect();
            assert_eq!(got, ["203.0.113.77", "paid <elided> ok", ELIDED, "12345"]);
        }
    }

    /// A `type` sent twice in a span that fits takes no number with it.
    #[test]
    fn a_type_sent_twice_keeps_the_numbers_beside_it() {
        let span = exported(&ScrubSettings::default(), "work", |span| {
            span.set_attributes([
                KeyValue::new("note", "order 123456"),
                KeyValue::new("busy_ns", 1_234_567),
                KeyValue::new("error.type", "timeout"),
                KeyValue::new("error.type", "refused"),
            ]);
        });
        assert_eq!(span.attributes[0].value.as_str(), "order 123456");
        assert_eq!(span.attributes[1].value, Value::I64(1_234_567));
    }

    /// A `type` that was cut and then sent whole still says what the others are.
    #[test]
    fn a_type_sent_whole_after_a_cut_one_keeps_the_numbers() {
        let span = exported(&ScrubSettings::default(), "work", |span| {
            span.set_attributes([
                KeyValue::new("busy_ns", 1_234_567),
                KeyValue::new("error.type", "word ".repeat(20_000)),
                KeyValue::new("error.type", "timeout"),
            ]);
        });
        assert_eq!(span.attributes[0].value, Value::I64(1_234_567));
    }

    /// The value goes when the first of two names was the credential's.
    #[test]
    fn a_value_under_a_name_sent_twice_is_elided() {
        let span = exported(&ScrubSettings::default(), "work", |span| {
            span.set_attributes([
                KeyValue::new("name", "DB_PASSWORD"),
                KeyValue::new("name", "colour"),
                KeyValue::new("value", PASSWORD),
            ]);
        });
        assert_eq!(span.attributes[2].value.as_str(), ELIDED);
    }

    /// Two names masked to one text are still both masked, and so is a value
    /// beside them that its name gives away.
    #[test]
    fn names_that_mask_to_the_same_text_are_masked() {
        let pairs = || {
            vec![
                KeyValue::new(format!("https://u:{PASSWORD}-a@h/"), "1"),
                KeyValue::new(format!("https://u:{PASSWORD}-b@h/"), "2"),
                KeyValue::new("name", "DB_PASSWORD"),
                KeyValue::new("value", PASSWORD),
            ]
        };
        let span = exported(&ScrubSettings::default(), "work", |span| {
            span.set_attributes(pairs());
            span.add_event("saved", pairs());
        });
        let event = &span.events.events[0].attributes;
        for attributes in [&span.attributes, event] {
            assert_eq!(attributes.len(), 4);
            assert!(
                !format!("{attributes:?}").contains(PASSWORD),
                "{attributes:?}"
            );
        }
    }

    /// Each value of a key sent twice is masked, and one that needs no mask stays.
    #[test]
    fn a_key_sent_twice_is_masked_both_times() {
        let pair = |first: &'static str, last: &'static str, name: &'static str| {
            exported(&ScrubSettings::default(), "work", |span| {
                span.set_attributes([
                    KeyValue::new("value", first),
                    KeyValue::new("value", last),
                    KeyValue::new("name", name),
                ]);
            })
        };
        let hidden = pair("hunter2-a", "hunter2-b", "DB_PASSWORD").attributes;
        assert!(
            hidden[..2]
                .iter()
                .all(|v| !v.value.as_str().contains("hunter2"))
        );
        let shown = pair("red", "blue", "colour").attributes;
        assert_eq!(shown[0].value.as_str(), "red");
        assert_eq!(shown[1].value.as_str(), "blue");
    }

    /// A list whose flag no longer fits keeps no item the flag masked.
    #[test]
    fn a_list_past_the_limit_is_elided_whole() {
        let args = || strings(&["--db-password", "hunter2"]);
        for (filler, want) in [(1, None), (4_000, Some(strings(&[ELIDED, ELIDED])))] {
            let span = exported(&ScrubSettings::default(), "work", |span| {
                span.set_attribute(KeyValue::new("body", "word ".repeat(filler)));
                span.set_attribute(KeyValue::new("process.command_args", args()));
            });
            let got = &span.attributes[1].value;
            assert!(!got.to_string().contains("hunter2"), "{got}");
            assert!(want.is_none_or(|want| *got == want), "{got}");
        }
    }

    /// `logger.max_line_bytes: 0` cuts nothing, and still masks.
    #[test]
    fn a_zero_limit_cuts_no_span() {
        let mut scrub = crate::logger::default_span_scrub(&ScrubSettings::default()).unwrap();
        scrub.as_mut().unwrap().max_bytes = 0;
        let filler = "word ".repeat(8_000);
        let span = exported_through(scrub, "work", |span| {
            span.set_attribute(KeyValue::new(
                "body",
                format!("{filler}password={PASSWORD} end"),
            ));
        });
        let body = span.attributes[0].value.as_str();
        assert!(body.starts_with(&filler), "{} bytes", body.len());
        assert!(!body.contains(PASSWORD), "{}", &body[filler.len()..]);
    }

    /// A private key the limit cuts far from its end shows no line of it, with
    /// other text before each line.
    #[test]
    fn a_prefixed_key_past_the_limit_shows_no_line() {
        let line = "    | MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC7Vx2Qm9ZrT\n";
        let key = format!(
            "    | -----BEGIN {0} KEY-----\n{1}    | -----END {0} KEY-----\n",
            "PRIVATE",
            line.repeat(110)
        );
        let body = format!("{}{key}", "word ".repeat(2_900));
        let got = attribute(&ScrubSettings::default(), "body", Value::from(body)).value;
        assert!(got.as_str().len() > 14_000);
        assert!(!got.as_str().contains("MIIEvQ"));
    }

    /// The names of a span and its events are cut to the limit too.
    #[test]
    fn a_long_name_is_cut() {
        let long = "word ".repeat(4_800);
        let span = exported(&ScrubSettings::default(), &long, |span| {
            span.add_event(long.clone(), vec![KeyValue::new("late", "x".repeat(200))]);
        });
        assert!(
            span.name.len() > 15_000 && span.name.len() <= 16_000,
            "{}",
            span.name.len()
        );
        assert_eq!(span.events.events[0].name, ELIDED);
        assert_eq!(span.events.events[0].attributes[0].value.as_str(), ELIDED);
    }

    /// JSON text that has to be cut goes whole: cut, a pair in it no longer
    /// parses and its value would show.
    #[test]
    fn json_text_past_the_limit_is_elided() {
        let settings = ScrubSettings::default();
        let pair = r#"{"name": "DB_PASSWORD", "value": "hunter2xyz"}"#;
        for (case, pad) in [("whole", 1), ("past the limit", 4_000)] {
            let body = format!(r#"{{"env": [{pair}], "pad": "{}"}}"#, "word ".repeat(pad));
            let body = attribute(&settings, "body", Value::from(body)).value;
            let body = body.as_str();
            assert!(!body.contains("hunter2xyz"), "{case}: {body}");
            assert_eq!(body == ELIDED, pad > 1, "{case}: {body}");
        }
        // A message in a span is an event's name, and an error is the span's status.
        let body = format!(r#"{{"env": [{pair}], "pad": "{}"}}"#, "word ".repeat(4_000));
        let named = exported(&settings, &body, |_| {});
        assert_eq!(named.name, ELIDED);
        let span = exported(&settings, "s", |span| {
            span.set_status(Status::error(body.clone()));
        });
        assert_eq!(span.status, Status::error(ELIDED));
        let span = exported(&settings, "s", |span| {
            span.add_event(body.clone(), Vec::new());
        });
        assert_eq!(span.events.events[0].name, ELIDED);
    }
}
