// Project:   scalo
// File:      src/transport/otlp/log_table.rs
// Purpose:   OTLP log records as rows of the OpenTelemetry ClickHouse exporter's logs table
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # Log records as exporter table rows
//!
//! [`log_rows`] maps an OTLP `ExportLogsServiceRequest`, decoded from protobuf
//! or OTLP/JSON, to one [`LogRow`] per log record. A row holds the columns the
//! OpenTelemetry Collector's ClickHouse exporter writes to its logs table, with
//! the values it writes, and serialises to one `JSONEachRow` line.
//!
//! The exporter's rules, which the mapper follows:
//!
//! - `Timestamp` is the record's time, else its observed time when that is
//!   zero, as `YYYY-MM-DD hh:mm:ss.fffffffff` in UTC.
//! - `TraceId` and `SpanId` are lowercase hex, empty when absent, all zero or
//!   not 16 and 8 bytes. `TraceFlags` is the low 8 bits of `flags`.
//! - `ServiceName` is the resource's `service.name`, of any value type.
//! - A body or attribute value is text: bytes as base64, a map or array as
//!   JSON with sorted keys, a missing value as an empty string.
//!
//! Two rules differ, so that one bad value doesn't cost a row or its body:
//!
//! - A NaN or an infinity inside a map or array is `null`, where the exporter
//!   loses the whole value.
//! - A repeated attribute key is written once with its last value, and
//!   `ServiceName` is that value too. ClickHouse can reject a row that repeats one.
//!
//! A row has no `ObservedTimestamp`, and `SeverityText` stays as sent. An app
//! that keeps another mapping, such as a severity name derived from the
//! number, changes the row before it serialises it.
//!
//! ```rust,ignore
//! use scalo::transport::otlp::iter_log_rows;
//!
//! for row in iter_log_rows(&request) {
//!     serde_json::to_writer(&mut insert_body, &row)?;
//!     insert_body.push(b'\n');
//! }
//! ```

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;
use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use serde::Serialize;
use serde::ser::{SerializeMap as _, Serializer};

/// The resource attribute that names the service.
const SERVICE_NAME: &str = "service.name";

/// `DateTime64(9)` text: UTC to the nanosecond.
const TIMESTAMP_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.9f";

const TRACE_ID_BYTES: usize = 16;
const SPAN_ID_BYTES: usize = 8;

/// The longest attribute list checked for a repeated key without a hash set.
const PAIRWISE_KEYS: usize = 16;

/// One log record as a row of the exporter's logs table.
///
/// The fields are the table's columns in order, and a map column keeps its
/// pairs in the order the request sent them. Serialised, the field names are
/// the column names and each map column is a JSON object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "PascalCase")]
pub struct LogRow {
    /// `DateTime64(9)` text in UTC.
    pub timestamp: String,
    pub trace_id: String,
    pub span_id: String,
    pub trace_flags: u8,
    pub severity_text: String,
    pub severity_number: u8,
    #[serde(serialize_with = "shared_text")]
    pub service_name: Arc<str>,
    pub body: String,
    #[serde(serialize_with = "shared_text")]
    pub resource_schema_url: Arc<str>,
    #[serde(serialize_with = "pairs_as_object")]
    pub resource_attributes: Arc<[(String, String)]>,
    #[serde(serialize_with = "shared_text")]
    pub scope_schema_url: Arc<str>,
    #[serde(serialize_with = "shared_text")]
    pub scope_name: Arc<str>,
    #[serde(serialize_with = "shared_text")]
    pub scope_version: Arc<str>,
    #[serde(serialize_with = "pairs_as_object")]
    pub scope_attributes: Arc<[(String, String)]>,
    #[serde(serialize_with = "pairs_as_object")]
    pub log_attributes: Arc<[(String, String)]>,
    pub event_name: String,
}

/// One row for each log record in `request`, in request order.
///
/// The rows of a resource share its text and attribute list, and the rows of a
/// scope share theirs. Each row still writes them in full when serialised.
/// [`iter_log_rows`] builds one row at a time instead.
#[must_use]
pub fn log_rows(request: &ExportLogsServiceRequest) -> Vec<LogRow> {
    let scopes = request.resource_logs.iter().flat_map(|r| &r.scope_logs);
    let mut rows = Vec::with_capacity(scopes.map(|s| s.log_records.len()).sum());
    rows.extend(iter_log_rows(request));
    rows
}

/// [`log_rows`], each row built when the iterator reaches its record, so an app
/// that writes a row and drops it holds one at a time.
pub fn iter_log_rows(request: &ExportLogsServiceRequest) -> impl Iterator<Item = LogRow> {
    request.resource_logs.iter().flat_map(|resource_logs| {
        let resource = ResourceColumns::of(resource_logs);
        resource_logs.scope_logs.iter().flat_map(move |scope_logs| {
            let (resource, scope) = (resource.clone(), ScopeColumns::of(scope_logs));
            let records = scope_logs.log_records.iter();
            records.map(move |record| row_of(record, &resource, &scope))
        })
    })
}

/// What the rows of one resource share.
#[derive(Clone)]
struct ResourceColumns {
    service_name: Arc<str>,
    schema_url: Arc<str>,
    attributes: Arc<[(String, String)]>,
}

impl ResourceColumns {
    fn of(logs: &ResourceLogs) -> Self {
        let resource = logs.resource.as_ref();
        let attributes = attribute_pairs(resource.map_or(&[][..], |r| r.attributes.as_slice()));
        let service_name = attributes
            .iter()
            .find(|(key, _)| key == SERVICE_NAME)
            .map_or("", |(_, value)| value.as_str())
            .into();
        Self {
            service_name,
            schema_url: logs.schema_url.as_str().into(),
            attributes,
        }
    }
}

/// What the rows of one scope share.
struct ScopeColumns {
    schema_url: Arc<str>,
    name: Arc<str>,
    version: Arc<str>,
    attributes: Arc<[(String, String)]>,
}

impl ScopeColumns {
    fn of(logs: &ScopeLogs) -> Self {
        let scope = logs.scope.as_ref();
        Self {
            schema_url: logs.schema_url.as_str().into(),
            name: scope.map_or("", |s| s.name.as_str()).into(),
            version: scope.map_or("", |s| s.version.as_str()).into(),
            attributes: attribute_pairs(scope.map_or(&[][..], |s| s.attributes.as_slice())),
        }
    }
}

fn row_of(record: &LogRecord, resource: &ResourceColumns, scope: &ScopeColumns) -> LogRow {
    let [trace_flags, ..] = record.flags.to_le_bytes();
    let [severity_number, ..] = record.severity_number.to_le_bytes();
    LogRow {
        timestamp: timestamp_text(record.time_unix_nano, record.observed_time_unix_nano),
        trace_id: id_hex(&record.trace_id, TRACE_ID_BYTES),
        span_id: id_hex(&record.span_id, SPAN_ID_BYTES),
        trace_flags,
        severity_text: record.severity_text.clone(),
        severity_number,
        service_name: Arc::clone(&resource.service_name),
        body: as_string(record.body.as_ref()),
        resource_schema_url: Arc::clone(&resource.schema_url),
        resource_attributes: Arc::clone(&resource.attributes),
        scope_schema_url: Arc::clone(&scope.schema_url),
        scope_name: Arc::clone(&scope.name),
        scope_version: Arc::clone(&scope.version),
        scope_attributes: Arc::clone(&scope.attributes),
        log_attributes: attribute_pairs(&record.attributes),
        event_name: record.event_name.clone(),
    }
}

/// The record's time, else its observed time, as `DateTime64(9)` text.
///
/// A count past `i64::MAX` nanoseconds, the column's last instant, stays there.
fn timestamp_text(time_unix_nano: u64, observed_time_unix_nano: u64) -> String {
    let nanos: u64 = if time_unix_nano == 0 {
        observed_time_unix_nano
    } else {
        time_unix_nano
    };
    let nanos: i64 = i64::try_from(nanos).unwrap_or(i64::MAX);
    // Any i64 count of nanoseconds is inside jiff's range.
    let at: jiff::Timestamp =
        jiff::Timestamp::from_nanosecond(i128::from(nanos)).unwrap_or_default();
    at.strftime(TIMESTAMP_FORMAT).to_string()
}

/// Lowercase hex of an id, empty unless it is `len` bytes and not all zero.
pub(super) fn id_hex(id: &[u8], len: usize) -> String {
    if id.len() != len || id.iter().all(|byte| *byte == 0) {
        return String::new();
    }
    let mut text = String::with_capacity(len * 2);
    for byte in id {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

/// Each key once, where it was first sent and with its last value.
fn attribute_pairs(attributes: &[KeyValue]) -> Arc<[(String, String)]> {
    let pair = |attribute: &KeyValue| (attribute.key.clone(), as_string(attribute.value.as_ref()));
    if !repeats_a_key(attributes) {
        return attributes.iter().map(pair).collect();
    }
    let mut kept: Vec<&KeyValue> = Vec::with_capacity(attributes.len());
    let mut place: HashMap<&str, usize> = HashMap::with_capacity(attributes.len());
    for attribute in attributes {
        match place.entry(&attribute.key) {
            Entry::Occupied(at) => kept[*at.get()] = attribute,
            Entry::Vacant(free) => {
                free.insert(kept.len());
                kept.push(attribute);
            }
        }
    }
    kept.into_iter().map(pair).collect()
}

/// A short list is compared pair by pair, which allocates nothing.
fn repeats_a_key(attributes: &[KeyValue]) -> bool {
    if attributes.len() <= PAIRWISE_KEYS {
        return attributes.iter().enumerate().any(|(index, attribute)| {
            attributes[..index]
                .iter()
                .any(|earlier| earlier.key == attribute.key)
        });
    }
    let mut seen: HashSet<&str> = HashSet::with_capacity(attributes.len());
    attributes
        .iter()
        .any(|attribute| !seen.insert(&attribute.key))
}

fn shared_text<S: Serializer>(text: &Arc<str>, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(text)
}

fn pairs_as_object<S: Serializer>(
    pairs: &Arc<[(String, String)]>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    let mut map = serializer.serialize_map(Some(pairs.len()))?;
    for (key, value) in pairs.iter() {
        map.serialize_entry(key, value)?;
    }
    map.end()
}

/// A value as the exporter writes it into a string column.
pub(super) fn as_string(value: Option<&AnyValue>) -> String {
    match value.and_then(|value| value.value.as_ref()) {
        None | Some(Value::StringValueStrindex(_)) => String::new(),
        Some(Value::StringValue(text)) => text.clone(),
        Some(Value::BoolValue(flag)) => flag.to_string(),
        Some(Value::IntValue(number)) => number.to_string(),
        Some(Value::DoubleValue(number)) => float_text(*number),
        Some(Value::BytesValue(bytes)) => STANDARD.encode(bytes),
        Some(nested @ (Value::ArrayValue(_) | Value::KvlistValue(_))) => {
            let mut json = String::with_capacity(json_size(Some(nested)));
            write_json(&mut json, Some(nested));
            json
        }
    }
}

/// A float as the exporter prints it: shortest digits, no exponent from 1e-6
/// up to 1e21, and `e+21` or `e-7` outside that.
fn float_text(number: f64) -> String {
    if number.is_nan() {
        return "NaN".to_string();
    }
    if number.is_infinite() {
        return if number > 0.0 {
            "Infinity"
        } else {
            "-Infinity"
        }
        .to_string();
    }
    let magnitude: f64 = number.abs();
    if magnitude > 0.0 && !(1e-6..1e21).contains(&magnitude) {
        let text: String = format!("{number:e}");
        return match text.split_once('e') {
            Some((mantissa, exponent)) if !exponent.starts_with('-') => {
                format!("{mantissa}e+{exponent}")
            }
            _ => text,
        };
    }
    number.to_string()
}

/// JSON as the exporter's encoder writes a map or array: map keys sorted with
/// the last of a repeated key kept, bytes as base64 strings, an empty value as
/// `null`, and no HTML escaping. JSON has no NaN or infinity, so each is `null`.
fn write_json(out: &mut String, value: Option<&Value>) {
    match value {
        None | Some(Value::StringValueStrindex(_)) => out.push_str("null"),
        Some(Value::StringValue(text)) => write_json_string(out, text),
        Some(Value::BoolValue(flag)) => out.push_str(if *flag { "true" } else { "false" }),
        Some(Value::IntValue(number)) => {
            let _ = write!(out, "{number}");
        }
        Some(Value::DoubleValue(number)) if !number.is_finite() => out.push_str("null"),
        Some(Value::DoubleValue(number)) => out.push_str(&float_text(*number)),
        Some(Value::BytesValue(bytes)) => {
            out.push('"');
            STANDARD.encode_string(bytes, out);
            out.push('"');
        }
        Some(Value::ArrayValue(array)) => {
            out.push('[');
            for (index, element) in array.values.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json(out, element.value.as_ref());
            }
            out.push(']');
        }
        Some(Value::KvlistValue(list)) => {
            let by_key: BTreeMap<&str, Option<&Value>> = list
                .values
                .iter()
                .map(|pair| {
                    let element = pair.value.as_ref().and_then(|value| value.value.as_ref());
                    (pair.key.as_str(), element)
                })
                .collect();
            out.push('{');
            for (index, (key, element)) in by_key.into_iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                write_json_string(out, key);
                out.push(':');
                write_json(out, element);
            }
            out.push('}');
        }
    }
}

/// The most bytes [`write_json`] writes for `value`.
pub(super) fn json_size(value: Option<&Value>) -> usize {
    match value {
        None | Some(Value::StringValueStrindex(_)) => 4,
        Some(Value::StringValue(text)) => json_string_size(text),
        Some(Value::BoolValue(_)) => 5,
        Some(Value::IntValue(number)) => {
            let digits = number.unsigned_abs().checked_ilog10().unwrap_or(0) as usize + 1;
            digits + usize::from(*number < 0)
        }
        // A sign, `0.00000` and 17 digits.
        Some(Value::DoubleValue(_)) => 25,
        Some(Value::BytesValue(bytes)) => {
            let encoded = base64::encoded_len(bytes.len(), true);
            encoded.unwrap_or(usize::MAX).saturating_add(2)
        }
        Some(Value::ArrayValue(array)) => {
            let elements = array.values.iter();
            let sizes = elements.map(|e| json_size(e.value.as_ref()).saturating_add(1));
            sizes.fold(2, usize::saturating_add)
        }
        Some(Value::KvlistValue(list)) => {
            let sizes = list.values.iter().map(|pair| {
                let element = pair.value.as_ref().and_then(|value| value.value.as_ref());
                json_string_size(&pair.key)
                    .saturating_add(json_size(element))
                    .saturating_add(2)
            });
            sizes.fold(2, usize::saturating_add)
        }
    }
}

/// The most bytes [`write_json_string`] writes for `text`.
fn json_string_size(text: &str) -> usize {
    let sizes = text.bytes().map(|byte| match byte {
        b'"' | b'\\' | 8 | 12 | b'\n' | b'\r' | b'\t' => 2,
        0..=0x1f => 6,
        // The first byte of U+2028 and U+2029, whose escape has 6 for its 3.
        0xe2 => 4,
        _ => 1,
    });
    sizes.fold(2, usize::saturating_add)
}

/// A JSON string with Go's escapes: `\b`, `\f`, `\n`, `\r` and `\t` by name,
/// other control characters and U+2028 and U+2029 as `\u` escapes.
fn write_json_string(out: &mut String, text: &str) {
    out.push('"');
    for character in text.chars() {
        match character {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{2028}' => out.push_str("\\u2028"),
            '\u{2029}' => out.push_str("\\u2029"),
            control if control < ' ' => {
                let _ = write!(out, "\\u{:04x}", u32::from(control));
            }
            other => out.push(other),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};
    use serde_json::{Value as Json, json};

    use super::*;

    /// A case: its name, the resource and scope JSON, the record JSON, and the
    /// columns that differ from the row of a bare record.
    type Case = (&'static str, Json, Json, Json, Json);

    /// The exporter's logs table columns, in DDL order.
    const COLUMNS: [&str; 16] = [
        "Timestamp",
        "TraceId",
        "SpanId",
        "TraceFlags",
        "SeverityText",
        "SeverityNumber",
        "ServiceName",
        "Body",
        "ResourceSchemaUrl",
        "ResourceAttributes",
        "ScopeSchemaUrl",
        "ScopeName",
        "ScopeVersion",
        "ScopeAttributes",
        "LogAttributes",
        "EventName",
    ];

    /// The row of a log record with every field unset.
    fn bare_row() -> Json {
        json!({
            "Timestamp": "1970-01-01 00:00:00.000000000",
            "TraceId": "",
            "SpanId": "",
            "TraceFlags": 0,
            "SeverityText": "",
            "SeverityNumber": 0,
            "ServiceName": "",
            "Body": "",
            "ResourceSchemaUrl": "",
            "ResourceAttributes": {},
            "ScopeSchemaUrl": "",
            "ScopeName": "",
            "ScopeVersion": "",
            "ScopeAttributes": {},
            "LogAttributes": {},
            "EventName": "",
        })
    }

    /// `bare_row` with the columns `changes` names replaced.
    fn row_with(changes: &Json) -> Json {
        let mut row = bare_row();
        let (Some(row_map), Some(change_map)) = (row.as_object_mut(), changes.as_object()) else {
            unreachable!("invariant: a row and its changes are JSON objects");
        };
        for (column, value) in change_map {
            assert!(
                COLUMNS.contains(&column.as_str()),
                "{column} is not a column"
            );
            row_map.insert(column.clone(), value.clone());
        }
        row
    }

    /// An OTLP/JSON request of one resource, one scope and `record`.
    fn request_of(resource: &Json, scope: &Json, record: &Json) -> Json {
        let mut scope_logs = scope.clone();
        scope_logs["logRecords"] = json!([record]);
        json!({ "resourceLogs": [{ "resource": resource, "scopeLogs": [scope_logs] }] })
    }

    fn decode(request: Json) -> ExportLogsServiceRequest {
        serde_json::from_value(request).expect("fixture is OTLP/JSON")
    }

    fn line_of(row: &LogRow) -> String {
        serde_json::to_string(row).expect("a row serialises")
    }

    /// The `JSONEachRow` lines of `rows`, parsed back.
    fn lines(rows: &[LogRow]) -> Vec<Json> {
        rows.iter()
            .map(|row| serde_json::from_str(&line_of(row)).expect("a row is JSON"))
            .collect()
    }

    fn one_row(request: Json) -> Json {
        let mut rows = lines(&log_rows(&decode(request)));
        assert_eq!(rows.len(), 1, "one log record, one row");
        rows.remove(0)
    }

    fn check(cases: Vec<Case>) {
        for (case, resource, scope, record, changes) in cases {
            let row = one_row(request_of(&resource, &scope, &record));
            assert_eq!(row, row_with(&changes), "{case}");
        }
    }

    fn string_attribute(key: &str, value: &str) -> Json {
        json!({ "key": key, "value": { "stringValue": value } })
    }

    #[test]
    fn a_log_record_is_the_row_the_exporter_writes() {
        let resource = json!({ "attributes": [
            string_attribute("service.name", "checkout"),
            string_attribute("k8s.pod.name", "checkout-1"),
            { "key": "retries", "value": { "intValue": "-9223372036854775808" } },
        ]});
        let scope = json!({
            "scope": {
                "name": "app.http",
                "version": "1.2.3",
                "attributes": [{ "key": "lib.on", "value": { "boolValue": true } }],
            },
            "schemaUrl": "https://opentelemetry.io/schemas/1.27.0",
        });
        let record = json!({
            "timeUnixNano": "1700000000123456789",
            "observedTimeUnixNano": "1700000001000000000",
            "severityNumber": 17,
            "severityText": "ERROR",
            "body": { "stringValue": "payment failed" },
            "attributes": [
                string_attribute("http.route", "/pay"),
                { "key": "ratio", "value": { "doubleValue": 0.25 } },
                { "key": "payload", "value": { "bytesValue": "/wA=" } },
            ],
            "flags": 1,
            "traceId": "5b8efff798038103d269b633813fc60c",
            "spanId": "eee19b7ec3c1b174",
            "eventName": "payment.failed",
        });
        let mut request = request_of(&resource, &scope, &record);
        request["resourceLogs"][0]["schemaUrl"] = json!("https://opentelemetry.io/schemas/1.26.0");

        let rows = log_rows(&decode(request));
        assert_eq!(rows.len(), 1);
        let text = line_of(&rows[0]);
        let mut at = 0;
        for column in COLUMNS {
            let found = text[at..].find(&format!("\"{column}\":"));
            assert!(
                found.is_some(),
                "{column} is missing or out of order in {text}"
            );
            at += found.unwrap_or_default();
        }
        assert_eq!(
            lines(&rows),
            vec![json!({
                "Timestamp": "2023-11-14 22:13:20.123456789",
                "TraceId": "5b8efff798038103d269b633813fc60c",
                "SpanId": "eee19b7ec3c1b174",
                "TraceFlags": 1,
                "SeverityText": "ERROR",
                "SeverityNumber": 17,
                "ServiceName": "checkout",
                "Body": "payment failed",
                "ResourceSchemaUrl": "https://opentelemetry.io/schemas/1.26.0",
                "ResourceAttributes": {
                    "service.name": "checkout",
                    "k8s.pod.name": "checkout-1",
                    "retries": "-9223372036854775808",
                },
                "ScopeSchemaUrl": "https://opentelemetry.io/schemas/1.27.0",
                "ScopeName": "app.http",
                "ScopeVersion": "1.2.3",
                "ScopeAttributes": { "lib.on": "true" },
                "LogAttributes": { "http.route": "/pay", "ratio": "0.25", "payload": "/wA=" },
                "EventName": "payment.failed",
            })]
        );
    }

    #[test]
    fn time_ids_flags_and_severity_follow_the_exporter() {
        let nothing = json!({});
        let cases: Vec<Case> = vec![
            (
                "an unset record is an epoch row of empty columns",
                nothing.clone(),
                nothing.clone(),
                json!({}),
                json!({}),
            ),
            (
                "a zero time falls back to the observed time",
                nothing.clone(),
                nothing.clone(),
                json!({ "observedTimeUnixNano": "1700000000000000001" }),
                json!({ "Timestamp": "2023-11-14 22:13:20.000000001" }),
            ),
            (
                "a set time wins over the observed time",
                nothing.clone(),
                nothing.clone(),
                json!({ "timeUnixNano": "1700000000000000000", "observedTimeUnixNano": "5" }),
                json!({ "Timestamp": "2023-11-14 22:13:20.000000000" }),
            ),
            (
                "a time past the column's last instant stays at it",
                nothing.clone(),
                nothing.clone(),
                json!({ "timeUnixNano": "18446744073709551615" }),
                json!({ "Timestamp": "2262-04-11 23:47:16.854775807" }),
            ),
            (
                "an all-zero id is empty",
                nothing.clone(),
                nothing.clone(),
                json!({ "traceId": "00000000000000000000000000000000", "spanId": "0000000000000000" }),
                json!({}),
            ),
            (
                "an id of the wrong length is empty",
                nothing.clone(),
                nothing.clone(),
                json!({ "traceId": "5b8e", "spanId": "eee19b7ec3c1b174ff" }),
                json!({}),
            ),
            (
                "trace flags are the low 8 bits of flags",
                nothing.clone(),
                nothing.clone(),
                json!({ "flags": 0x0000_0101 }),
                json!({ "TraceFlags": 1 }),
            ),
            (
                "a severity number keeps no derived text",
                nothing.clone(),
                nothing.clone(),
                json!({ "severityNumber": 13 }),
                json!({ "SeverityNumber": 13 }),
            ),
            (
                "a severity number past 255 keeps its low 8 bits",
                nothing.clone(),
                nothing,
                json!({ "severityNumber": 300 }),
                json!({ "SeverityNumber": 44 }),
            ),
        ];
        check(cases);
    }

    #[test]
    fn service_name_and_scope_follow_the_exporter() {
        let nothing = json!({});
        let cases: Vec<Case> = vec![
            (
                "a resource with no service.name has an empty ServiceName",
                json!({ "attributes": [string_attribute("host.name", "h1")] }),
                nothing.clone(),
                json!({}),
                json!({ "ResourceAttributes": { "host.name": "h1" } }),
            ),
            (
                "a service.name that is a number is its text",
                json!({ "attributes": [{ "key": "service.name", "value": { "intValue": 42 } }] }),
                nothing.clone(),
                json!({}),
                json!({ "ServiceName": "42", "ResourceAttributes": { "service.name": "42" } }),
            ),
            (
                "a service.name that is a bool is its text",
                json!({ "attributes": [{ "key": "service.name", "value": { "boolValue": false } }] }),
                nothing.clone(),
                json!({}),
                json!({ "ServiceName": "false", "ResourceAttributes": { "service.name": "false" } }),
            ),
            (
                "a service.name with no value is empty",
                json!({ "attributes": [{ "key": "service.name" }] }),
                nothing.clone(),
                json!({}),
                json!({ "ResourceAttributes": { "service.name": "" } }),
            ),
            (
                "the last of a repeated service.name is the ServiceName",
                json!({ "attributes": [
                    string_attribute("service.name", "first"),
                    string_attribute("service.name", "second"),
                ]}),
                nothing.clone(),
                json!({}),
                json!({
                    "ServiceName": "second",
                    "ResourceAttributes": { "service.name": "second" },
                }),
            ),
            (
                "an empty scope has empty scope columns",
                nothing.clone(),
                json!({ "scope": {} }),
                json!({}),
                json!({}),
            ),
            (
                "a missing scope still has its schema URL",
                nothing.clone(),
                json!({ "schemaUrl": "https://example.test/s" }),
                json!({}),
                json!({ "ScopeSchemaUrl": "https://example.test/s" }),
            ),
        ];
        check(cases);
    }

    #[test]
    fn bodies_and_attributes_are_the_exporters_text() {
        let nothing = json!({});
        let cases: Vec<Case> = vec![
            (
                "a bytes body is base64",
                nothing.clone(),
                nothing.clone(),
                json!({ "body": { "bytesValue": "/wA=" } }),
                json!({ "Body": "/wA=" }),
            ),
            (
                "a map body is JSON with sorted keys",
                nothing.clone(),
                nothing.clone(),
                json!({ "body": { "kvlistValue": { "values": [
                    { "key": "b", "value": { "intValue": 1 } },
                    { "key": "a", "value": { "stringValue": "x" } },
                ]}}}),
                json!({ "Body": r#"{"a":"x","b":1}"# }),
            ),
            (
                "a nested map attribute is JSON, bytes as base64",
                nothing.clone(),
                nothing.clone(),
                json!({ "attributes": [{ "key": "req", "value": { "kvlistValue": { "values": [
                    { "key": "z", "value": { "arrayValue": { "values": [
                        { "boolValue": true },
                        { "stringValue": "s" },
                        { "doubleValue": 1.5 },
                        { "bytesValue": "AQI=" },
                        {},
                    ]}}},
                    { "key": "a", "value": { "kvlistValue": { "values": [
                        { "key": "n", "value": { "intValue": "7" } },
                    ]}}},
                ]}}}]}),
                json!({ "LogAttributes": {
                    "req": r#"{"a":{"n":7},"z":[true,"s",1.5,"AQI=",null]}"#,
                }}),
            ),
            (
                "the last of a repeated map key is kept",
                nothing.clone(),
                nothing.clone(),
                json!({ "body": { "kvlistValue": { "values": [
                    { "key": "k", "value": { "intValue": 1 } },
                    { "key": "k", "value": { "intValue": 2 } },
                ]}}}),
                json!({ "Body": r#"{"k":2}"# }),
            ),
            (
                "nested strings escape as the exporter's JSON does",
                nothing.clone(),
                nothing.clone(),
                json!({ "body": { "arrayValue": { "values": [
                    { "stringValue": "a\"b\\c\u{8}\u{c}\n\r\t\u{1}<&>\u{2028}\u{2029}\u{7f}" },
                ]}}}),
                json!({ "Body": "[\"a\\\"b\\\\c\\b\\f\\n\\r\\t\\u0001<&>\\u2028\\u2029\u{7f}\"]" }),
            ),
            (
                "a string attribute is left as sent",
                nothing.clone(),
                nothing,
                json!({ "attributes": [string_attribute("msg", "a \"b\" <c>"), { "key": "none" }] }),
                json!({ "LogAttributes": { "msg": "a \"b\" <c>", "none": "" } }),
            ),
        ];
        check(cases);
    }

    #[test]
    fn rows_follow_the_request_and_share_their_scope() {
        let record = |body: &str| json!({ "body": { "stringValue": body } });
        let request = decode(json!({ "resourceLogs": [
            { "resource": { "attributes": [string_attribute("service.name", "one")] },
              "scopeLogs": [
                { "scope": { "name": "s1" }, "logRecords": [record("a"), record("b")] },
                { "scope": { "name": "s2" }, "logRecords": [record("c")] },
              ]},
            { "scopeLogs": [{ "logRecords": [record("d")] }] },
        ]}));
        let rows = log_rows(&request);
        let mut one_by_one = iter_log_rows(&request);
        let first = one_by_one.next().expect("a row");
        // The iterator's copy and the row's: "b" isn't built yet.
        assert_eq!(Arc::strong_count(&first.scope_name), 2);
        assert_eq!(
            (first, one_by_one.collect::<Vec<_>>()),
            (rows[0].clone(), rows[1..].to_vec())
        );
        let seen: Vec<(&str, &str, &str)> = rows
            .iter()
            .map(|row| (row.body.as_str(), &*row.service_name, &*row.scope_name))
            .collect();
        assert_eq!(
            seen,
            [
                ("a", "one", "s1"),
                ("b", "one", "s1"),
                ("c", "one", "s2"),
                ("d", "", "")
            ]
        );
        assert!(Arc::ptr_eq(
            &rows[0].resource_attributes,
            &rows[2].resource_attributes
        ));
        assert!(Arc::ptr_eq(
            &rows[0].scope_attributes,
            &rows[1].scope_attributes
        ));
        for (text, first, second) in [
            ("service_name", &rows[0].service_name, &rows[2].service_name),
            (
                "resource_schema_url",
                &rows[0].resource_schema_url,
                &rows[2].resource_schema_url,
            ),
            (
                "scope_schema_url",
                &rows[0].scope_schema_url,
                &rows[1].scope_schema_url,
            ),
            ("scope_name", &rows[0].scope_name, &rows[1].scope_name),
            (
                "scope_version",
                &rows[0].scope_version,
                &rows[1].scope_version,
            ),
        ] {
            assert!(Arc::ptr_eq(first, second), "{text} is copied per row");
        }
        assert_eq!(
            log_rows(&ExportLogsServiceRequest::default()),
            Vec::<LogRow>::new()
        );
    }

    /// A short list and one past [`PAIRWISE_KEYS`], repeated at each level.
    #[test]
    fn a_repeated_attribute_key_is_written_once_with_its_last_value() {
        for others in [1, PAIRWISE_KEYS + 1] {
            let mut sent = vec![
                string_attribute("k", "1"),
                string_attribute(SERVICE_NAME, "a"),
            ];
            let mut want = vec![("k", "3"), (SERVICE_NAME, "b")];
            let names: Vec<String> = (0..others).map(|index| format!("n{index}")).collect();
            for name in &names {
                sent.push(string_attribute(name, "v"));
                want.push((name, "v"));
            }
            sent.extend([
                string_attribute("k", "2"),
                string_attribute(SERVICE_NAME, "b"),
                string_attribute("k", "3"),
            ]);
            let list = json!({ "attributes": sent });
            let rows = log_rows(&decode(request_of(&list, &json!({ "scope": list }), &list)));
            let row = &rows[0];
            for (level, pairs) in [
                ("resource", &row.resource_attributes),
                ("scope", &row.scope_attributes),
                ("log", &row.log_attributes),
            ] {
                let got: Vec<(&str, &str)> = pairs
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                assert_eq!(got, want, "{level}, {others} others");
            }
            assert_eq!(&*row.service_name, "b", "{others} others");
        }
    }

    #[test]
    fn a_float_prints_as_the_exporter_prints_it() {
        for (number, text) in [
            (0.0, "0"),
            (-0.0, "-0"),
            (1.0, "1"),
            (0.1, "0.1"),
            (-2.5, "-2.5"),
            (100.0, "100"),
            (123_456_789.125, "123456789.125"),
            (1e-6, "0.000001"),
            (1e20, "100000000000000000000"),
            (1e21, "1e+21"),
            (1.5e300, "1.5e+300"),
            (1e-7, "1e-7"),
            (-2.5e-9, "-2.5e-9"),
            (1.5e-10, "1.5e-10"),
            (f64::NAN, "NaN"),
            (f64::INFINITY, "Infinity"),
            (f64::NEG_INFINITY, "-Infinity"),
        ] {
            assert_eq!(float_text(number), text, "{number:?}");
        }
    }

    #[test]
    fn a_non_finite_float_is_text_alone_and_null_in_a_nested_value() {
        let double = |number: f64| AnyValue {
            value: Some(Value::DoubleValue(number)),
        };
        let array = |values: Vec<AnyValue>| AnyValue {
            value: Some(Value::ArrayValue(ArrayValue { values })),
        };
        assert_eq!(as_string(Some(&double(f64::NAN))), "NaN");
        assert_eq!(as_string(Some(&double(f64::NEG_INFINITY))), "-Infinity");
        assert_eq!(
            as_string(Some(&array(vec![double(1.0), double(f64::INFINITY)]))),
            "[1,null]"
        );
        let pair = |key: &str, value: AnyValue| KeyValue {
            key: key.to_string(),
            value: Some(value),
            ..KeyValue::default()
        };
        let map = AnyValue {
            value: Some(Value::KvlistValue(KeyValueList {
                values: vec![
                    pair("rate", double(f64::NAN)),
                    pair("deep", array(vec![double(f64::NEG_INFINITY)])),
                    pair("user", double(7.0)),
                ],
            })),
        };
        assert_eq!(
            as_string(Some(&map)),
            r#"{"deep":[null],"rate":null,"user":7}"#
        );
        assert_eq!(as_string(None), "");
    }

    /// The size a nested value is given is never short of its text, and is near
    /// it but for floats and characters that start as U+2028 does.
    #[test]
    fn a_nested_value_is_never_longer_than_its_size() {
        let whole = |value| json_size(Some(&value));
        let list = |values: Vec<Value>| {
            Value::ArrayValue(ArrayValue {
                values: values
                    .into_iter()
                    .map(|value| AnyValue { value: Some(value) })
                    .collect(),
            })
        };
        let map = Value::KvlistValue(KeyValueList {
            values: vec![
                KeyValue {
                    key: "a\"\u{1}".to_string(),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("\u{2028}\u{2029}\n\\".to_string())),
                    }),
                    ..KeyValue::default()
                },
                KeyValue::default(),
            ],
        });
        // (value, the most its size is over its text by)
        for (value, slack) in [
            (list(vec![]), 0),
            (list(vec![Value::StringValue("\u{1}".repeat(1000))]), 1),
            (list(vec![Value::BytesValue(vec![7; 1000])]), 1),
            (
                list(vec![
                    Value::IntValue(i64::MIN),
                    Value::IntValue(0),
                    Value::IntValue(10),
                    Value::BoolValue(false),
                ]),
                1,
            ),
            (
                list(vec![
                    Value::DoubleValue(-1.234_567_890_123_456_7e-6),
                    Value::DoubleValue(-1.797_693_134_862_315_7e308),
                    Value::DoubleValue(-2.225_073_858_507_201_4e-308),
                    Value::DoubleValue(-123_456_789_012_345_680_000.0),
                ]),
                12,
            ),
            (map, 1),
        ] {
            let size = whole(value.clone());
            let text = as_string(Some(&AnyValue { value: Some(value) }));
            assert!(text.len() <= size, "{} > {size}: {text}", text.len());
            assert!(size - text.len() <= slack, "{size} for {}", text.len());
        }
    }
}
