// Project:   scalo
// File:      src/transport/otlp/receive/records.rs
// Purpose:   Received OTLP log records as Records
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::Arc;

use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::logs::v1::LogRecord;

use std::collections::HashSet;

use super::super::log_table::{as_string, id_hex};
use super::super::record::SEVERITY_HEADER;
use crate::transport::types::PayloadFormat;
use crate::transport::work_batch::{Header, Record, RecordMeta, TIME_UNIX_NANO_HEADER};

/// The header a log record's trace id is in, as 32 hex digits.
pub const TRACE_ID_HEADER: &str = "trace_id";
/// The header a log record's span id is in, as 16 hex digits.
pub const SPAN_ID_HEADER: &str = "span_id";

/// The most name comparisons a record's resource headers are checked by. Past
/// it a set is quicker.
const SCANNED: usize = 256;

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
        None => (Bytes::new(), OtlpBodyKind::Empty),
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

/// How many records [`log_records`] makes of `request`, and the bytes they
/// take. Each has its own copy of its resource's headers, so a small request
/// can take a lot.
pub(super) fn records_cost(request: &ExportLogsServiceRequest) -> (usize, usize) {
    let (mut count, mut bytes) = (0_usize, 0_usize);
    for resource in &request.resource_logs {
        let logs = resource.scope_logs.iter();
        let records: usize = logs.map(|scope| scope.log_records.len()).sum();
        let shared = resource
            .resource
            .as_ref()
            .map_or(0, |resource| resource.attributes.len());
        let each = shared
            .saturating_mul(size_of::<Header>())
            .saturating_add(size_of::<Record>());
        count += records;
        bytes = bytes.saturating_add(records.saturating_mul(each));
    }
    (count, bytes)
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
/// milliseconds can't hold it. The scope, the flags and the dropped counts are
/// left out.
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
        for scope in logs.scope_logs {
            records.extend(
                scope
                    .log_records
                    .into_iter()
                    .map(|log| record(log, &shared)),
            );
        }
    }
    records
}

/// `log` as a record, with the resource's attributes `shared` by its block.
fn record(log: LogRecord, shared: &[Header]) -> Record {
    let nanos = if log.time_unix_nano == 0 {
        log.observed_time_unix_nano
    } else {
        log.time_unix_nano
    };
    let severity = if log.severity_text.is_empty() && log.severity_number != 0 {
        log.severity_number.to_string()
    } else {
        log.severity_text
    };
    let sub_millisecond = if nanos % 1_000_000 == 0 {
        String::new()
    } else {
        nanos.to_string()
    };
    let fields = [
        (SEVERITY_HEADER, severity),
        (TIME_UNIX_NANO_HEADER, sub_millisecond),
        (TRACE_ID_HEADER, id_hex(&log.trace_id, 16)),
        (SPAN_ID_HEADER, id_hex(&log.span_id, 8)),
    ];
    let set = fields.iter().filter(|(_, value)| !value.is_empty()).count();
    let mut headers: Vec<Header> = Vec::with_capacity(log.attributes.len() + shared.len() + set);
    for (name, value) in fields {
        if !value.is_empty() {
            headers.push((Arc::from(name), Bytes::from(value)));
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
                .then(|| i64::try_from(nanos / 1_000_000).unwrap_or(i64::MAX)),
            format: PayloadFormat::detect(&payload),
        },
        payload,
    }
}

fn header(attribute: KeyValue) -> Header {
    let (value, _) = body_bytes(attribute.value);
    (Arc::from(attribute.key), value)
}
