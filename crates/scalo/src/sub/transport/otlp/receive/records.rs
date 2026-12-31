// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/records.rs
// Purpose:   Received OTLP log records as Records
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::{Arc, LazyLock};

use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::LogRecord;

use std::collections::HashSet;

use super::super::log_table::{as_string, id_hex, json_size};
use super::super::record::{FIELD_HEADERS, SEVERITY_NUMBER_HEADER, severity as severity_of};
use crate::transport::types::PayloadFormat;
use crate::transport::work_batch::{Header, Record, RecordMeta, TIME_UNIX_NANO_HEADER};

/// The most name comparisons a record's resource headers are checked by. Past
/// it a set is quicker.
const SCANNED: usize = 256;

/// The names of the headers a log record's own fields are in, which every record
/// shares.
static FIELD_NAMES: LazyLock<[Arc<str>; FIELD_HEADERS.len()]> =
    LazyLock::new(|| FIELD_HEADERS.map(Arc::from));

/// What one of them takes in a record: its slot, and at most 32 digits.
const FIELD_BYTES: usize = size_of::<Header>() + 32;

const NANOS_PER_MILLI: u64 = 1_000_000;

/// What a log record's body was before [`body_bytes`] made bytes of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OtlpBodyKind {
    /// A string, its UTF-8 bytes as they came.
    Text,
    /// Bytes, as they came.
    Bytes,
    /// A number, boolean, list or map, written as JSON.
    Structured,
    /// No value.
    Empty,
}

/// A log record's body as bytes, and what it was. A string or bytes body moves
/// without a copy.
#[must_use]
pub fn body_bytes(body: Option<AnyValue>) -> (Bytes, OtlpBodyKind) {
    match body.and_then(|body| body.value) {
        // An index names a string of a table that log records don't have.
        None | Some(Value::StringValueStrindex(_)) => (Bytes::new(), OtlpBodyKind::Empty),
        Some(Value::StringValue(text)) => (Bytes::from(text), OtlpBodyKind::Text),
        Some(Value::BytesValue(bytes)) => (Bytes::from(bytes), OtlpBodyKind::Bytes),
        Some(value) => {
            let is_number = !matches!(value, Value::DoubleValue(number) if !number.is_finite());
            let value = AnyValue { value: Some(value) };
            let text = as_string(Some(&value));
            // JSON has no NaN or infinity, and OTLP writes them as strings.
            let json = if is_number {
                text
            } else {
                format!("\"{text}\"")
            };
            (Bytes::from(json), OtlpBodyKind::Structured)
        }
    }
}

/// Whether `request` has any log record.
pub(super) fn has_records(request: &ExportLogsServiceRequest) -> bool {
    let scopes = request.resource_logs.iter().flat_map(|r| &r.scope_logs);
    scopes
        .into_iter()
        .any(|scope| !scope.log_records.is_empty())
}

/// How many records [`log_records`] makes of `request`, and the bytes they take
/// beside the decoded request. Each has its own copy of its resource's headers,
/// and a list or map grows as JSON, so a small request can take a lot.
pub(super) fn records_cost(request: &ExportLogsServiceRequest) -> (usize, usize) {
    let (mut count, mut bytes) = (0_usize, 0_usize);
    for logs in &request.resource_logs {
        let shared = logs
            .resource
            .as_ref()
            .map_or(&[][..], |resource| &resource.attributes);
        let each = shared
            .len()
            .saturating_mul(size_of::<Header>())
            .saturating_add(size_of::<Record>());
        bytes = bytes.saturating_add(attributes_text(shared));
        for log in logs.scope_logs.iter().flat_map(|scope| &scope.log_records) {
            count += 1;
            bytes = bytes.saturating_add(each).saturating_add(own_cost(log));
        }
    }
    (count, bytes)
}

/// What `log` takes for itself: its fields and attributes as headers, and what is
/// JSON.
fn own_cost(log: &LogRecord) -> usize {
    let fields = [
        !log.severity_text.is_empty() || log.severity_number != 0,
        // At most: the text says the number of most.
        log.severity_number != 0,
        // At most: whole milliseconds need the header only beside an attribute
        // of its name.
        time_of(log) != 0,
        !log.trace_id.is_empty(),
        !log.span_id.is_empty(),
    ];
    let set = fields.into_iter().filter(|&is_set| is_set).count();
    let attributes = log.attributes.len().saturating_mul(size_of::<Header>());
    (set * FIELD_BYTES)
        .saturating_add(attributes)
        .saturating_add(text_of(log.body.as_ref()))
        .saturating_add(attributes_text(&log.attributes))
}

fn attributes_text(attributes: &[KeyValue]) -> usize {
    let texts = attributes.iter().map(|a| text_of(a.value.as_ref()));
    texts.fold(0, usize::saturating_add)
}

/// The most bytes [`body_bytes`] writes for a list or map. Any other value
/// moves, or is a short number.
fn text_of(value: Option<&AnyValue>) -> usize {
    match value.and_then(|value| value.value.as_ref()) {
        Some(nested @ (Value::ArrayValue(_) | Value::KvlistValue(_))) => json_size(Some(nested)),
        _ => 0,
    }
}

/// The time of `log`, else when it was observed.
const fn time_of(log: &LogRecord) -> u64 {
    if log.time_unix_nano == 0 {
        log.observed_time_unix_nano
    } else {
        log.time_unix_nano
    }
}

/// The log records in `request` as [`Record`]s, the other way round from what
/// [`OtlpTransport`](super::super::OtlpTransport) sends.
///
/// The body is the payload. The record's own fields come first among the
/// headers, then its attributes, then each attribute of its resource whose name
/// the record doesn't use, so [`Record::header`] finds the record's own. The
/// severity text, else its number, is the
/// [`SEVERITY_HEADER`](super::super::SEVERITY_HEADER). The time, else the
/// observed time, is the timestamp, with
/// [`TIME_UNIX_NANO_HEADER`](super::super::TIME_UNIX_NANO_HEADER) beside it when
/// milliseconds can't hold it, or an attribute has that name and would be read as
/// the time. The severity number is the
/// [`SEVERITY_NUMBER_HEADER`](super::super::SEVERITY_NUMBER_HEADER) likewise, when
/// the text doesn't say it. The scope, the flags and the dropped counts are left out.
#[must_use]
pub fn log_records(request: ExportLogsServiceRequest) -> Vec<Record> {
    let logs = request.resource_logs.iter();
    let count = logs
        .flat_map(|resource| &resource.scope_logs)
        .map(|scope| scope.log_records.len())
        .sum();
    let mut records = Vec::with_capacity(count);
    for logs in request.resource_logs {
        let attributes = logs.resource.unwrap_or_default().attributes;
        let shared: Vec<Header> = attributes.into_iter().map(header).collect();
        let names = |field: &str| shared.iter().any(|(name, _)| **name == *field);
        let clashes = Clashes {
            time: names(TIME_UNIX_NANO_HEADER),
            severity_number: names(SEVERITY_NUMBER_HEADER),
        };
        for scope in logs.scope_logs {
            records.extend(
                scope
                    .log_records
                    .into_iter()
                    .map(|log| record(log, &shared, clashes)),
            );
        }
    }
    records
}

/// The fields a resource has an attribute named after. A record's own header for
/// one that is set is then never left out, or the attribute would be read as the
/// field.
#[derive(Clone, Copy)]
struct Clashes {
    time: bool,
    severity_number: bool,
}

/// `log` as a record, with the resource's attributes `shared` by its block.
fn record(log: LogRecord, shared: &[Header], clashes: Clashes) -> Record {
    let nanos = time_of(&log);
    let names = |field: &str| log.attributes.iter().any(|a| a.key == field);
    let is_said = log.severity_text.is_empty()
        || i32::from(severity_of(&log.severity_text)) == log.severity_number;
    let names_number = clashes.severity_number || names(SEVERITY_NUMBER_HEADER);
    let severity_number = if log.severity_number != 0 && (!is_said || names_number) {
        log.severity_number.to_string()
    } else {
        String::new()
    };
    let severity = if log.severity_text.is_empty() && log.severity_number != 0 {
        log.severity_number.to_string()
    } else {
        log.severity_text
    };
    let names_time = clashes.time || names(TIME_UNIX_NANO_HEADER);
    let has_exact_time = if names_time {
        nanos != 0
    } else {
        !nanos.is_multiple_of(NANOS_PER_MILLI)
    };
    let exact_time = if has_exact_time {
        nanos.to_string()
    } else {
        String::new()
    };
    let fields = [
        severity_number,
        severity,
        exact_time,
        id_hex(&log.trace_id, 16),
        id_hex(&log.span_id, 8),
    ];
    let set = fields.iter().filter(|value| !value.is_empty()).count();
    let mut headers: Vec<Header> = Vec::with_capacity(log.attributes.len() + shared.len() + set);
    for (name, value) in FIELD_NAMES.iter().zip(fields) {
        if !value.is_empty() {
            headers.push((Arc::clone(name), Bytes::from(value)));
        }
    }
    headers.extend(log.attributes.into_iter().map(header));
    let own = headers.len();
    if own.saturating_mul(shared.len()) <= SCANNED {
        for (name, value) in shared {
            if !headers[..own].iter().any(|(taken, _)| taken == name) {
                headers.push((Arc::clone(name), value.clone()));
            }
        }
    } else {
        let names = headers.iter().map(|(name, _)| Arc::clone(name));
        let taken: HashSet<Arc<str>> = names.collect();
        let free = shared.iter().filter(|(name, _)| !taken.contains(name));
        headers.extend(free.cloned());
    }
    let (payload, _) = body_bytes(log.body);
    Record {
        key: None,
        headers,
        metadata: RecordMeta {
            timestamp_ms: (nanos != 0)
                .then(|| i64::try_from(nanos / NANOS_PER_MILLI).unwrap_or(i64::MAX)),
            format: PayloadFormat::detect(&payload),
        },
        payload,
    }
}

fn header(attribute: KeyValue) -> Header {
    let (value, _) = body_bytes(attribute.value);
    (Arc::from(attribute.key), value)
}
