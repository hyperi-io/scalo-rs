// Project:   scalo
// File:      src/transport/otlp/receive/decode.rs
// Purpose:   An OTLP request from its bytes, within an entry limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message as _;

use super::super::metrics::data_points;
use crate::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use crate::transport::wire_entries::{MAX_DEPTH, Schema, entries};

/// The three kinds of export request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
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
pub enum OtlpEncoding {
    /// Protobuf, on gRPC and `application/x-protobuf`.
    Protobuf,
    /// OTLP/JSON, `application/json`.
    Json,
}

/// A decoded export request.
#[derive(Debug, Clone, PartialEq)]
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
    #[error("too large: {entries} repeated entries, over max_entries ({max})")]
    TooManyEntries {
        /// The entries counted. In JSON, its objects.
        entries: usize,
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
    /// [`OtlpDecodeError`].
    pub fn decode(
        signal: OtlpSignal,
        encoding: OtlpEncoding,
        body: &[u8],
        max_entries: usize,
    ) -> Result<Self, OtlpDecodeError> {
        count_entries(signal, encoding, body, max_entries)?;
        Self::decode_counted(signal, encoding, body)
    }

    /// Decode `body`, whose entries are counted already.
    pub(super) fn decode_counted(
        signal: OtlpSignal,
        encoding: OtlpEncoding,
        body: &[u8],
    ) -> Result<Self, OtlpDecodeError> {
        match encoding {
            OtlpEncoding::Protobuf => match signal {
                OtlpSignal::Logs => ExportLogsServiceRequest::decode(body).map(Self::Logs),
                OtlpSignal::Metrics => ExportMetricsServiceRequest::decode(body).map(Self::Metrics),
                OtlpSignal::Traces => ExportTraceServiceRequest::decode(body).map(Self::Traces),
            }
            .map_err(|e| OtlpDecodeError::Malformed(e.to_string())),
            OtlpEncoding::Json => match signal {
                OtlpSignal::Logs => serde_json::from_slice(body).map(Self::Logs),
                OtlpSignal::Metrics => serde_json::from_slice(body).map(Self::Metrics),
                OtlpSignal::Traces => serde_json::from_slice(body).map(Self::Traces),
            }
            .map_err(|e| OtlpDecodeError::Malformed(e.to_string())),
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

/// The repeated entries in `body`, refusing more than `max` and a nesting the
/// decoder would refuse. Every entry of a JSON request is an object, so there
/// its objects are counted, and a brace inside a string counts as one.
pub(super) fn count_entries(
    signal: OtlpSignal,
    encoding: OtlpEncoding,
    body: &[u8],
    max: usize,
) -> Result<usize, OtlpDecodeError> {
    let counted = match encoding {
        OtlpEncoding::Protobuf => {
            let root = match signal {
                OtlpSignal::Logs => LOGS_REQUEST,
                OtlpSignal::Metrics => METRICS_REQUEST,
                OtlpSignal::Traces => TRACES_REQUEST,
            };
            entries(SCHEMA, root, body, MAX_DEPTH)
        }
        OtlpEncoding::Json => json_depth_within(body, MAX_PARSE_DEPTH)
            .then(|| memchr::memchr_iter(b'{', body).count()),
    };
    match counted {
        None => Err(OtlpDecodeError::Malformed(
            "it doesn't parse, or nests too deep".to_string(),
        )),
        Some(entries) if entries > max => Err(OtlpDecodeError::TooManyEntries { entries, max }),
        Some(entries) => Ok(entries),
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

/// The fields of the OTLP messages that decode into a `Vec` (counted) or a
/// nested message (walked). Packed numbers cost what they cost on the wire, up
/// to 8 times, and aren't counted.
const SCHEMA: &Schema = &[
    // 0: AnyValue
    &[
        (5, false, Some(ARRAY_VALUE)),
        (6, false, Some(KEY_VALUE_LIST)),
    ],
    // 1: ArrayValue
    &[(1, true, Some(ANY_VALUE))],
    // 2: KeyValueList
    &[(1, true, Some(KEY_VALUE))],
    // 3: KeyValue
    &[(2, false, Some(ANY_VALUE))],
    // 4: InstrumentationScope
    &[(3, true, Some(KEY_VALUE))],
    // 5: EntityRef
    &[(3, true, None), (4, true, None)],
    // 6: Resource
    &[(1, true, Some(KEY_VALUE)), (3, true, Some(ENTITY_REF))],
    // 7: ExportLogsServiceRequest
    &[(1, true, Some(RESOURCE_LOGS))],
    // 8: ResourceLogs
    &[(1, false, Some(RESOURCE)), (2, true, Some(SCOPE_LOGS))],
    // 9: ScopeLogs
    &[(1, false, Some(SCOPE)), (2, true, Some(LOG_RECORD))],
    // 10: LogRecord
    &[(5, false, Some(ANY_VALUE)), (6, true, Some(KEY_VALUE))],
    // 11: ExportMetricsServiceRequest
    &[(1, true, Some(RESOURCE_METRICS))],
    // 12: ResourceMetrics
    &[(1, false, Some(RESOURCE)), (2, true, Some(SCOPE_METRICS))],
    // 13: ScopeMetrics
    &[(1, false, Some(SCOPE)), (2, true, Some(METRIC))],
    // 14: Metric
    &[
        (5, false, Some(NUMBER_DATA)),
        (7, false, Some(NUMBER_DATA)),
        (9, false, Some(HISTOGRAM_DATA)),
        (10, false, Some(EXPONENTIAL_DATA)),
        (11, false, Some(SUMMARY_DATA)),
        (12, true, Some(KEY_VALUE)),
    ],
    // 15: Gauge and Sum
    &[(1, true, Some(NUMBER_POINT))],
    // 16: NumberDataPoint
    &[(5, true, Some(EXEMPLAR)), (7, true, Some(KEY_VALUE))],
    // 17: Histogram
    &[(1, true, Some(HISTOGRAM_POINT))],
    // 18: HistogramDataPoint
    &[(8, true, Some(EXEMPLAR)), (9, true, Some(KEY_VALUE))],
    // 19: ExponentialHistogram
    &[(1, true, Some(EXPONENTIAL_POINT))],
    // 20: ExponentialHistogramDataPoint
    &[(1, true, Some(KEY_VALUE)), (11, true, Some(EXEMPLAR))],
    // 21: Summary
    &[(1, true, Some(SUMMARY_POINT))],
    // 22: SummaryDataPoint
    &[(6, true, None), (7, true, Some(KEY_VALUE))],
    // 23: Exemplar
    &[(7, true, Some(KEY_VALUE))],
    // 24: ExportTraceServiceRequest
    &[(1, true, Some(RESOURCE_SPANS))],
    // 25: ResourceSpans
    &[(1, false, Some(RESOURCE)), (2, true, Some(SCOPE_SPANS))],
    // 26: ScopeSpans
    &[(1, false, Some(SCOPE)), (2, true, Some(SPAN))],
    // 27: Span
    &[
        (9, true, Some(KEY_VALUE)),
        (11, true, Some(SPAN_EVENT)),
        (13, true, Some(SPAN_LINK)),
    ],
    // 28: Span.Event
    &[(3, true, Some(KEY_VALUE))],
    // 29: Span.Link
    &[(4, true, Some(KEY_VALUE))],
];
