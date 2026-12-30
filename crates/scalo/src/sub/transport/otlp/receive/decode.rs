// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/decode.rs
// Purpose:   An OTLP request from its bytes, within an entry limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{AnyValue, EntityRef, KeyValue};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::summary_data_point::ValueAtQuantile;
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogramDataPoint, HistogramDataPoint, Metric, NumberDataPoint,
    ResourceMetrics, ScopeMetrics, SummaryDataPoint, metric::Data,
};
use opentelemetry_proto::tonic::trace::v1::span::{Event, Link};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message as _;
use prost::bytes::Buf;

use super::super::metrics::data_points;
use crate::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use crate::transport::wire_entries::{
    Entries, FIXED, MAX_DEPTH, MAX_SIZED_FIELDS, PACKED, Schema, entries, room_for,
};

/// The three kinds of export request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OtlpSignal {
    /// `LogsService/Export` and `/v1/logs`.
    Logs,
    /// `MetricsService/Export` and `/v1/metrics`.
    Metrics,
    /// `TraceService/Export` and `/v1/traces`.
    Traces,
}

/// How an export request is encoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OtlpEncoding {
    /// Protobuf, on gRPC and `application/x-protobuf`.
    Protobuf,
    /// OTLP/JSON, `application/json`.
    Json,
}

/// A decoded export request.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum OtlpExport {
    /// Log records.
    Logs(ExportLogsServiceRequest),
    /// Metric data points.
    Metrics(ExportMetricsServiceRequest),
    /// Spans.
    Traces(ExportTraceServiceRequest),
}

/// Why bytes are not an export request.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum OtlpDecodeError {
    /// More repeated entries than the limit.
    #[error("too large: more repeated entries than max_entries ({max})")]
    TooManyEntries {
        /// The limit.
        max: usize,
    },
    /// The bytes don't parse, or nest too deep.
    #[error("not an OTLP request: {0}")]
    Malformed(String),
}

impl OtlpExport {
    /// Decode `body`, which holds at most `max_entries` repeated entries. The
    /// entries are counted before anything is allocated for them.
    ///
    /// For a request that comes another way than through an
    /// [`OtlpService`](super::OtlpService), decompressed already.
    ///
    /// # Errors
    ///
    /// `TooManyEntries` over `max_entries`, which in JSON counts each object
    /// and list, and an entry for each 8 commas. `Malformed` for bytes that
    /// don't parse or nest too deep.
    pub fn decode(
        signal: OtlpSignal,
        encoding: OtlpEncoding,
        body: &[u8],
        max_entries: usize,
    ) -> Result<Self, OtlpDecodeError> {
        count_entries(signal, encoding, body, max_entries)?;
        Self::decode_counted(signal, encoding, body)
    }

    /// Decode `body`, whose entries are counted already. prost copies a byte
    /// field once out of a `Bytes`, and twice out of a slice.
    pub(super) fn decode_counted(
        signal: OtlpSignal,
        encoding: OtlpEncoding,
        body: impl Buf + AsRef<[u8]>,
    ) -> Result<Self, OtlpDecodeError> {
        match encoding {
            OtlpEncoding::Protobuf => match signal {
                OtlpSignal::Logs => ExportLogsServiceRequest::decode(body).map(Self::Logs),
                OtlpSignal::Metrics => ExportMetricsServiceRequest::decode(body).map(Self::Metrics),
                OtlpSignal::Traces => ExportTraceServiceRequest::decode(body).map(Self::Traces),
            }
            .map_err(malformed),
            OtlpEncoding::Json => match signal {
                OtlpSignal::Logs => serde_json::from_slice(body.as_ref()).map(Self::Logs),
                OtlpSignal::Metrics => {
                    let request = serde_json::from_slice(body.as_ref()).map_err(malformed)?;
                    if let Some(lost) = unread_value(&request) {
                        return Err(malformed(lost));
                    }
                    Ok(Self::Metrics(request))
                }
                OtlpSignal::Traces => serde_json::from_slice(body.as_ref()).map(Self::Traces),
            }
            .map_err(malformed),
        }
    }

    /// The log records, data points or spans in it, which a partial success
    /// counts in.
    #[must_use]
    pub fn len(&self) -> usize {
        match self {
            Self::Logs(request) => request
                .resource_logs
                .iter()
                .flat_map(|resource| &resource.scope_logs)
                .map(|scope| scope.log_records.len())
                .sum(),
            Self::Metrics(request) => data_points(request),
            Self::Traces(request) => request
                .resource_spans
                .iter()
                .flat_map(|resource| &resource.scope_spans)
                .map(|scope| scope.spans.len())
                .sum(),
        }
    }

    /// Whether it holds no record.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The kind of request it is.
    #[must_use]
    pub const fn signal(&self) -> OtlpSignal {
        match self {
            Self::Logs(_) => OtlpSignal::Logs,
            Self::Metrics(_) => OtlpSignal::Metrics,
            Self::Traces(_) => OtlpSignal::Traces,
        }
    }
}

/// Why `request` lost a value on its way from JSON. The decoder leaves out one it
/// can't read, such as `"asDouble":"NaN"`, and gives no error.
fn unread_value(request: &ExportMetricsServiceRequest) -> Option<&'static str> {
    // DataPointFlags' "no recorded value".
    const NO_VALUE: u32 = 1;
    fn exemplars(exemplars: &[Exemplar]) -> Option<&'static str> {
        let is_unread = exemplars.iter().any(|exemplar| exemplar.value.is_none());
        is_unread.then_some("an exemplar has no value, or not a JSON number")
    }

    let points = |points: &[NumberDataPoint]| {
        points.iter().find_map(|point| {
            if point.value.is_none() && point.flags & NO_VALUE == 0 {
                Some("a data point has no value, or not a JSON number")
            } else {
                exemplars(&point.exemplars)
            }
        })
    };
    let resources = request.resource_metrics.iter();
    let scopes = resources.flat_map(|resource| &resource.scope_metrics);
    let mut metrics = scopes.flat_map(|scope| &scope.metrics);
    metrics.find_map(|metric| match &metric.data {
        None => Some("a metric has no data, or none that can be read"),
        Some(Data::Gauge(data)) => points(&data.data_points),
        Some(Data::Sum(data)) => points(&data.data_points),
        Some(Data::Histogram(data)) => {
            let mut each = data.data_points.iter();
            each.find_map(|point| exemplars(&point.exemplars))
        }
        Some(Data::ExponentialHistogram(data)) => {
            let mut each = data.data_points.iter();
            each.find_map(|point| exemplars(&point.exemplars))
        }
        Some(Data::Summary(_)) => None,
    })
}

/// The longest a decoder's error is kept, in bytes. It can quote the request.
const MAX_ERROR_BYTES: usize = 512;

/// The error for bytes that don't parse, cut to [`MAX_ERROR_BYTES`].
fn malformed(error: impl std::fmt::Display) -> OtlpDecodeError {
    use std::fmt::Write as _;

    struct Cut(String);
    impl std::fmt::Write for Cut {
        fn write_str(&mut self, text: &str) -> std::fmt::Result {
            let room = MAX_ERROR_BYTES - self.0.len();
            let end = text.floor_char_boundary(room);
            self.0.push_str(&text[..end]);
            if end < text.len() {
                return Err(std::fmt::Error);
            }
            Ok(())
        }
    }
    let mut text = Cut(String::new());
    // An error is the text being cut.
    let _ = write!(text, "{error}");
    OtlpDecodeError::Malformed(text.0)
}

/// What serde keeps a value in until it can tell what the value is.
const JSON_VALUE: usize = 32;

/// How deep in a JSON request a record, a metric or a span is, and the outermost
/// value of an attribute. serde keeps the values of one of those at a time, and
/// none further out.
const JSON_RECORD_DEPTH: usize = 7;

/// How deep the list of a metric's points is. It and those in it are read from
/// kept values.
const JSON_POINTS_DEPTH: usize = 9;

/// The bytes serde takes a list's length on trust for.
const JSON_TRUSTED: usize = 1 << 20;

const fn larger(a: usize, b: usize) -> usize {
    if a > b { a } else { b }
}

/// The most an object takes as an entry of a list: a span or a point.
const JSON_ENTRY: usize = larger(
    size_of::<Span>(),
    size_of::<ExponentialHistogramDataPoint>(),
);

/// [`JSON_ENTRY`] for a list inside a log record, a span or a point.
const JSON_INNER: usize = larger(
    larger(size_of::<Link>(), size_of::<Exemplar>()),
    size_of::<KeyValue>(),
);

/// An object or a list of the JSON body being walked.
#[derive(Clone, Copy, Default)]
struct Open {
    is_object: bool,
    /// Whether it can be what serde tries as a number, then as text.
    is_int: bool,
    /// An object's keys, or the commas between a list's entries.
    parts: usize,
    /// Whether an object or a list is in it.
    is_nested: bool,
    /// The bytes serde keeps the values in it in.
    kept: usize,
    /// The most bytes the copies of the objects in it take at one time.
    copies: usize,
    /// [`copies`](Self::copies) while the object itself is copied too.
    beside: usize,
}

/// The bytes the JSON walked so far takes while it is read.
struct JsonSize {
    signal: OtlpSignal,
    lists: usize,
    /// The most the kept values of one record take, copies included.
    record: usize,
    moved: usize,
}

impl JsonSize {
    /// Count `ended`, which closed or was cut off, inside those still `open`.
    fn close(&mut self, ended: Open, open: &mut [Open]) {
        let depth = open.len() + 1;
        let is_metrics = self.signal == OtlpSignal::Metrics;
        let is_entry = open.last().is_some_and(|outer| !outer.is_object);
        if !ended.is_object {
            self.add_list(ended, depth);
        }
        let (mut kept, mut copies) = (0, ended.copies);
        if depth >= JSON_RECORD_DEPTH {
            let own = if ended.is_object {
                // A key and its value.
                room_for(ended.parts).saturating_mul(2 * JSON_VALUE)
            } else {
                room_for(ended.parts.saturating_add(1)).saturating_mul(JSON_VALUE)
            };
            self.moved = self.moved.max(own / 2);
            kept = own.saturating_add(ended.kept);
            // A log record and a span are read with no copy. In a list in a list is
            // the value of an attribute that came as a list.
            let is_in_field = open.iter().nth_back(1).is_some_and(|outer| outer.is_object);
            let is_read = depth == JSON_RECORD_DEPTH && is_entry && is_in_field && !is_metrics;
            if (ended.is_object && !is_read) || ended.is_int {
                copies = copies.max(kept.saturating_add(ended.beside));
            }
        }
        if depth == JSON_RECORD_DEPTH {
            self.record = self.record.max(copies);
        }
        if let Some(outer) = open.last_mut() {
            outer.is_nested = true;
            outer.kept = outer.kept.saturating_add(kept);
            outer.copies = outer.copies.max(copies);
            // Of an object and the one it is a value of, serde copies one. A number's
            // place is the exception.
            let is_value = ended.is_object && outer.is_object && !ended.is_int;
            let beside = if is_value { ended.copies } else { copies };
            outer.beside = outer.beside.max(beside);
        }
    }

    /// Count the list `ended`, at `depth`, as it is once decoded.
    fn add_list(&mut self, ended: Open, depth: usize) {
        let is_metrics = self.signal == OtlpSignal::Metrics;
        let inner = if is_metrics {
            JSON_POINTS_DEPTH
        } else {
            JSON_RECORD_DEPTH
        };
        let size = match (ended.is_nested, depth > inner) {
            (false, _) => entry::<String>(1),
            (true, true) => JSON_INNER,
            (true, false) => JSON_ENTRY,
        };
        let parts = ended.parts.saturating_add(1);
        let least = parts.saturating_mul(size);
        // One read from kept values has its length named. It gets that, or what is
        // trusted, which then doubles.
        let held = if least > JSON_TRUSTED && depth > JSON_RECORD_DEPTH {
            least.saturating_mul(2)
        } else if is_metrics && depth >= JSON_POINTS_DEPTH {
            least
        } else {
            room_for(parts).saturating_mul(size)
        };
        self.lists = self.lists.saturating_add(held);
        self.moved = self.moved.max(held / 2);
        if !ended.is_nested && depth > JSON_RECORD_DEPTH {
            // Room for the largest entries is made before the first is read, which
            // is none and ends the read.
            let trusted = parts.saturating_mul(JSON_ENTRY).min(JSON_TRUSTED);
            self.moved = self.moved.max(trusted);
        }
    }
}

/// What a key says about its value.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Key {
    /// Its value is read as text, so no error quotes it.
    Text,
    /// Its value is read twice, or it has an escape and can be any key.
    Int,
    Other,
}

impl Key {
    fn of(text: &[u8]) -> Self {
        match text {
            b"stringValue" | b"bytesValue" => Self::Text,
            b"intValue" => Self::Int,
            _ if memchr::memchr(b'\\', text).is_some() => Self::Int,
            _ => Self::Other,
        }
    }
}

/// The most bytes serde's error for the string `text` takes, which quotes it whole
/// with what can't be printed as `\u{7f}`. Its buffer doubles.
pub(super) fn quoted(text: &[u8]) -> usize {
    let more = text.iter().map(|byte| match byte {
        0x7f => 5,
        b'\\' | 0xc2..=0xdf => 3,
        0x80.. => 2,
        _ => 0,
    });
    let shown = more.fold(text.len(), usize::saturating_add);
    shown.saturating_mul(3)
}

/// The objects and lists in the JSON `body`, and an entry for each 8 commas,
/// which part a list's numbers and strings. Text inside a string counts for
/// nothing.
fn json_entries(signal: OtlpSignal, body: &[u8]) -> Entries {
    let (mut nested, mut commas) = (0_usize, 0_usize);
    let mut size = JsonSize {
        signal,
        lists: 0,
        record: 0,
        moved: 0,
    };
    // The most one string takes beside its own copy, and the buffer that strings
    // with an escape and numbers share, which never gets smaller.
    let (mut string, mut shared) = (0_usize, 0_usize);
    // The last string as a key, and the key of the value that comes next.
    let (mut last, mut key) = (Key::Other, Key::Other);
    let mut digits = 0_usize;
    let mut open: Vec<Open> = Vec::with_capacity(MAX_PARSE_DEPTH);
    let mut at = 0;
    while let Some(byte) = body.get(at) {
        at += 1;
        let before = std::mem::take(&mut digits);
        match byte {
            b'{' | b'[' => {
                nested += 1;
                let key = std::mem::replace(&mut key, Key::Other);
                open.push(Open {
                    is_object: *byte == b'{',
                    is_int: key == Key::Int,
                    ..Open::default()
                });
            }
            b'}' | b']' => {
                if let Some(ended) = open.pop() {
                    size.close(ended, &mut open);
                }
            }
            b',' => {
                commas += 1;
                key = Key::Other;
                if let Some(list) = open.last_mut().filter(|open| !open.is_object) {
                    list.parts += 1;
                }
            }
            b':' => {
                key = last;
                if let Some(object) = open.last_mut().filter(|open| open.is_object) {
                    object.parts += 1;
                }
            }
            b'"' => {
                let from = at;
                let mut is_escaped = false;
                let end = loop {
                    let Some(next) = memchr::memchr2(b'"', b'\\', &body[at..]) else {
                        // It isn't closed, so the rest of the body is in it.
                        at = body.len();
                        break at;
                    };
                    at += next + 1;
                    if body[at - 1] == b'"' {
                        break at - 1;
                    }
                    is_escaped = true;
                    // The escaped byte, unless the body ends here.
                    at = (at + 1).min(body.len());
                };
                let text = &body[from..end];
                last = Key::of(text);
                string = string.max(text.len());
                let key = std::mem::replace(&mut key, Key::Other);
                // `quoted` is at most 18 times the text, and walks it.
                if key != Key::Text && text.len().saturating_mul(18) > string {
                    string = string.max(quoted(text));
                }
                // One with none is kept where it is in the body.
                if is_escaped {
                    shared = shared.max(text.len().saturating_mul(2));
                    if let Some(open) = open.last_mut() {
                        open.kept = open.kept.saturating_add(text.len());
                    }
                }
            }
            b'0'..=b'9' | b'.' | b'e' | b'E' | b'+' | b'-' => {
                digits = before + 1;
                shared = shared.max(digits.saturating_mul(2));
            }
            _ => {}
        }
    }
    while let Some(cut) = open.pop() {
        size.close(cut, &mut open);
    }
    let moved = size.record.saturating_add(size.moved);
    Entries {
        count: nested + commas.div_ceil(8),
        held: size.lists,
        moved: moved.saturating_add(string).saturating_add(shared),
    }
}

/// The repeated entries in `body`, refusing more than `max` and a nesting the
/// decoder would refuse.
pub(super) fn count_entries(
    signal: OtlpSignal,
    encoding: OtlpEncoding,
    body: &[u8],
    max: usize,
) -> Result<Entries, OtlpDecodeError> {
    let counted = match encoding {
        OtlpEncoding::Protobuf => {
            let root = match signal {
                OtlpSignal::Logs => LOGS_REQUEST,
                OtlpSignal::Metrics => METRICS_REQUEST,
                OtlpSignal::Traces => TRACES_REQUEST,
            };
            entries::<true>(SCHEMA, root, body, MAX_DEPTH, max)
        }
        OtlpEncoding::Json => {
            json_depth_within(body, MAX_PARSE_DEPTH).then(|| json_entries(signal, body))
        }
    };
    match counted {
        None => Err(OtlpDecodeError::Malformed(
            "it doesn't parse, or nests too deep".to_string(),
        )),
        Some(counted) if counted.count > max => Err(OtlpDecodeError::TooManyEntries { max }),
        Some(counted) => Ok(counted),
    }
}

// The places of the messages in `SCHEMA`.
const ANY_VALUE: usize = 0;
const ARRAY_VALUE: usize = 1;
const KEY_VALUE_LIST: usize = 2;
const KEY_VALUE: usize = 3;
const SCOPE: usize = 4;
const ENTITY_REF: usize = 5;
const RESOURCE: usize = 6;
const LOGS_REQUEST: usize = 7;
const RESOURCE_LOGS: usize = 8;
const SCOPE_LOGS: usize = 9;
const LOG_RECORD: usize = 10;
const METRICS_REQUEST: usize = 11;
const RESOURCE_METRICS: usize = 12;
const SCOPE_METRICS: usize = 13;
const METRIC: usize = 14;
const NUMBER_DATA: usize = 15;
const NUMBER_POINT: usize = 16;
const HISTOGRAM_DATA: usize = 17;
const HISTOGRAM_POINT: usize = 18;
const EXPONENTIAL_DATA: usize = 19;
const EXPONENTIAL_POINT: usize = 20;
const SUMMARY_DATA: usize = 21;
const SUMMARY_POINT: usize = 22;
const EXEMPLAR: usize = 23;
const TRACES_REQUEST: usize = 24;
const RESOURCE_SPANS: usize = 25;
const SCOPE_SPANS: usize = 26;
const SPAN: usize = 27;
const SPAN_EVENT: usize = 28;
const SPAN_LINK: usize = 29;
const BUCKETS: usize = 30;
const STATUS: usize = 31;

/// An entry of type `T`, `strings` of whose fields are strings. A string takes 8
/// bytes however short it is.
const fn entry<T>(strings: usize) -> usize {
    size_of::<T>() + strings * 8
}

const NUMBER: usize = size_of::<u64>();
const ATTRIBUTE: usize = entry::<KeyValue>(2);

/// The fields of the OTLP messages that decode into a `Vec`, with what an entry
/// takes, or into a nested message (walked).
const SCHEMA: &Schema = &[
    // 0: AnyValue
    &[(5, 0, Some(ARRAY_VALUE)), (6, 0, Some(KEY_VALUE_LIST))],
    // 1: ArrayValue
    &[(1, entry::<AnyValue>(1), Some(ANY_VALUE))],
    // 2: KeyValueList
    &[(1, ATTRIBUTE, Some(KEY_VALUE))],
    // 3: KeyValue
    &[(2, 0, Some(ANY_VALUE))],
    // 4: InstrumentationScope
    &[(3, ATTRIBUTE, Some(KEY_VALUE))],
    // 5: EntityRef
    &[(3, entry::<String>(1), None), (4, entry::<String>(1), None)],
    // 6: Resource
    &[
        (1, ATTRIBUTE, Some(KEY_VALUE)),
        (3, entry::<EntityRef>(2), Some(ENTITY_REF)),
    ],
    // 7: ExportLogsServiceRequest
    &[(1, entry::<ResourceLogs>(1), Some(RESOURCE_LOGS))],
    // 8: ResourceLogs. A scope has its name and version in it.
    &[
        (1, 0, Some(RESOURCE)),
        (2, entry::<ScopeLogs>(3), Some(SCOPE_LOGS)),
    ],
    // 9: ScopeLogs. A record can have a string for a body.
    &[
        (1, 0, Some(SCOPE)),
        (2, entry::<LogRecord>(5), Some(LOG_RECORD)),
    ],
    // 10: LogRecord
    &[(5, 0, Some(ANY_VALUE)), (6, ATTRIBUTE, Some(KEY_VALUE))],
    // 11: ExportMetricsServiceRequest
    &[(1, entry::<ResourceMetrics>(1), Some(RESOURCE_METRICS))],
    // 12: ResourceMetrics
    &[
        (1, 0, Some(RESOURCE)),
        (2, entry::<ScopeMetrics>(3), Some(SCOPE_METRICS)),
    ],
    // 13: ScopeMetrics
    &[(1, 0, Some(SCOPE)), (2, entry::<Metric>(3), Some(METRIC))],
    // 14: Metric
    &[
        (5, 0, Some(NUMBER_DATA)),
        (7, 0, Some(NUMBER_DATA)),
        (9, 0, Some(HISTOGRAM_DATA)),
        (10, 0, Some(EXPONENTIAL_DATA)),
        (11, 0, Some(SUMMARY_DATA)),
        (12, ATTRIBUTE, Some(KEY_VALUE)),
    ],
    // 15: Gauge and Sum
    &[(1, entry::<NumberDataPoint>(0), Some(NUMBER_POINT))],
    // 16: NumberDataPoint
    &[
        (5, entry::<Exemplar>(2), Some(EXEMPLAR)),
        (7, ATTRIBUTE, Some(KEY_VALUE)),
    ],
    // 17: Histogram
    &[(1, entry::<HistogramDataPoint>(0), Some(HISTOGRAM_POINT))],
    // 18: HistogramDataPoint
    &[
        (6, NUMBER, Some(FIXED)),
        (7, NUMBER, Some(FIXED)),
        (8, entry::<Exemplar>(2), Some(EXEMPLAR)),
        (9, ATTRIBUTE, Some(KEY_VALUE)),
    ],
    // 19: ExponentialHistogram
    &[(
        1,
        entry::<ExponentialHistogramDataPoint>(0),
        Some(EXPONENTIAL_POINT),
    )],
    // 20: ExponentialHistogramDataPoint
    &[
        (1, ATTRIBUTE, Some(KEY_VALUE)),
        (8, 0, Some(BUCKETS)),
        (9, 0, Some(BUCKETS)),
        (11, entry::<Exemplar>(2), Some(EXEMPLAR)),
    ],
    // 21: Summary
    &[(1, entry::<SummaryDataPoint>(0), Some(SUMMARY_POINT))],
    // 22: SummaryDataPoint
    &[
        (6, entry::<ValueAtQuantile>(0), None),
        (7, ATTRIBUTE, Some(KEY_VALUE)),
    ],
    // 23: Exemplar
    &[(7, ATTRIBUTE, Some(KEY_VALUE))],
    // 24: ExportTraceServiceRequest
    &[(1, entry::<ResourceSpans>(1), Some(RESOURCE_SPANS))],
    // 25: ResourceSpans
    &[
        (1, 0, Some(RESOURCE)),
        (2, entry::<ScopeSpans>(3), Some(SCOPE_SPANS)),
    ],
    // 26: ScopeSpans. A span has its status text in it.
    &[(1, 0, Some(SCOPE)), (2, entry::<Span>(6), Some(SPAN))],
    // 27: Span
    &[
        (9, ATTRIBUTE, Some(KEY_VALUE)),
        (11, entry::<Event>(1), Some(SPAN_EVENT)),
        (13, entry::<Link>(3), Some(SPAN_LINK)),
        (15, 0, Some(STATUS)),
    ],
    // 28: Span.Event
    &[(3, ATTRIBUTE, Some(KEY_VALUE))],
    // 29: Span.Link
    &[(4, ATTRIBUTE, Some(KEY_VALUE))],
    // 30: ExponentialHistogramDataPoint.Buckets
    &[(2, NUMBER, Some(PACKED))],
    // 31: Status
    &[],
];

const _: () = {
    let mut at = 0;
    while at < SCHEMA.len() {
        assert!(SCHEMA[at].len() <= MAX_SIZED_FIELDS);
        at += 1;
    }
};
