// Project:   scalo
// File:      src/otel_tracing/scrub.rs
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

use crate::logger::line_cap::{ELIDED, SHORTEST, drop_tail, holds_json};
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

    /// Cut an attribute's `text` to what this span has left, or elide it whole
    /// when it holds JSON.
    fn fit_attribute(&mut self, text: &mut String) -> Fit {
        if text.len() <= self.left || !holds_json(text.as_bytes(), false) {
            return self.fit(text);
        }
        self.left = self.left.saturating_sub(ELIDED.len());
        ELIDED.clone_into(text);
        Fit::Elided
    }

    /// Cut `text` to what this span has left.
    fn fit(&mut self, text: &mut String) -> Fit {
        if text.len() <= self.left {
            self.left -= text.len();
            return Fit::Whole;
        }
        let keep = text.floor_char_boundary(std::mem::take(&mut self.left));
        if keep >= SHORTEST {
            text.truncate(keep);
            Fit::Cut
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
        let masked = self
            .scrubber
            .scrub_text_with(text.as_bytes(), self.scratch, self.report);
        if let Some(masked) = masked {
            *text = Cow::Owned(String::from_utf8_lossy_owned(masked));
        }
        if fit == Fit::Cut {
            drop_tail(text.to_mut());
        }
    }

    /// Mask each attribute as the JSON member `name: value` under `parent`.
    fn attributes(&mut self, parent: &str, attributes: &mut [KeyValue]) {
        for attribute in attributes {
            let mut value = to_json(&attribute.value);
            let fits: Vec<Fit> = strings(&mut value)
                .map(|text| self.fit_attribute(text))
                .collect();
            let shortened = fits.iter().any(|&fit| fit != Fit::Whole);
            let mut record = json!({ parent: { attribute.key.as_str(): &value } });
            if !self
                .scrubber
                .scrub_value_with(&mut record, self.scratch, self.report)
                && !shortened
            {
                continue;
            }
            // A record the scrubber can't mask in part becomes the mask whole.
            let (name, mut masked) =
                only_member(record, parent).unwrap_or_else(|| (REDACTED.into(), REDACTED.into()));
            if name != attribute.key.as_str() {
                attribute.key = name.into();
            }
            for (text, _) in strings(&mut masked)
                .zip(&fits)
                .filter(|(_, fit)| **fit == Fit::Cut)
            {
                drop_tail(text);
            }
            if shortened || masked != value {
                attribute.value = from_json(masked);
            }
        }
    }
}

/// What [`Masking::fit`] did to a string.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fit {
    Whole,
    /// It lost its end, so it loses more once it's scrubbed.
    Cut,
    Elided,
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
            let filler = "word ".repeat(16_000 / 5);
            let filler = &filler[..16_000 - "work".len() - spare];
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
    }
}
