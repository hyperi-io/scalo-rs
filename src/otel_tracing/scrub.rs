// Project:   scalo
// File:      src/otel_tracing/scrub.rs
// Purpose:   Mask credentials and personal data in spans before export
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A span exporter that masks each span as the logger masks a JSON line.

use std::borrow::Cow;
use std::sync::Arc;
use std::time::Duration;

use grippo::scrub::{Report, ScrubScratch, Scrubber};
use opentelemetry::trace::Status;
use opentelemetry::{Array, KeyValue, StringValue, Value};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::trace::{SpanData, SpanExporter};
use serde_json::{Value as Json, json};

use crate::logger::REDACTED;

/// The key a JSON log line holds a span's fields under, so an
/// `except_fields` path covers both.
const SPAN: &str = "span";

/// The key a JSON log line holds an event's fields under.
const EVENT: &str = "fields";

/// Masks every span handed to `inner`. With no scrubber, spans pass as they are.
#[derive(Debug)]
pub(crate) struct ScrubbedSpanExporter<E> {
    inner: E,
    scrubber: Option<Arc<Scrubber>>,
}

impl<E> ScrubbedSpanExporter<E> {
    pub(crate) fn new(inner: E, scrubber: Option<Arc<Scrubber>>) -> Self {
        Self { inner, scrubber }
    }
}

impl<E: SpanExporter> SpanExporter for ScrubbedSpanExporter<E> {
    async fn export(&self, mut batch: Vec<SpanData>) -> OTelSdkResult {
        if let Some(scrubber) = self.scrubber.as_deref() {
            scrubber.with_buffers(|scratch, report| {
                let mut masking = Masking {
                    scrubber,
                    scratch,
                    report,
                };
                for span in &mut batch {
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
}

impl Masking<'_> {
    fn span(&mut self, span: &mut SpanData) {
        self.text(&mut span.name);
        self.attributes(SPAN, &mut span.attributes);
        for event in &mut span.events.events {
            self.text(&mut event.name);
            self.attributes(EVENT, &mut event.attributes);
        }
        for link in &mut span.links.links {
            self.attributes(SPAN, &mut link.attributes);
        }
        if let Status::Error { description } = &mut span.status {
            self.text(description);
        }
    }

    fn text(&mut self, text: &mut Cow<'static, str>) {
        let masked = self
            .scrubber
            .scrub_text_with(text.as_bytes(), self.scratch, self.report);
        if let Some(masked) = masked {
            *text = Cow::Owned(String::from_utf8_lossy_owned(masked));
        }
    }

    /// Mask each attribute as the JSON member `name: value` under `parent`.
    fn attributes(&mut self, parent: &str, attributes: &mut [KeyValue]) {
        for attribute in attributes {
            let value = to_json(&attribute.value);
            let mut record = json!({ parent: { attribute.key.as_str(): &value } });
            if !self
                .scrubber
                .scrub_value_with(&mut record, self.scratch, self.report)
            {
                continue;
            }
            // A record the scrubber can't mask in part becomes the mask whole.
            let (name, masked) =
                only_member(record, parent).unwrap_or_else(|| (REDACTED.into(), REDACTED.into()));
            if name != attribute.key.as_str() {
                attribute.key = name.into();
            }
            if masked != value {
                attribute.value = from_json(masked);
            }
        }
    }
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
        let sink = InMemorySpanExporter::default();
        let scrubber = crate::logger::default_scrubber(settings).unwrap();
        let provider = SdkTracerProvider::builder()
            .with_simple_exporter(ScrubbedSpanExporter::new(sink.clone(), scrubber))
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
}
