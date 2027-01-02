// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/mod.rs
// Purpose:   OTLP transport: logs and metrics over gRPC or HTTP/protobuf
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # OTLP transport
//!
//! Sends records to an OpenTelemetry collector as OTLP log records, over gRPC
//! (`LogsService/Export`) or HTTP/protobuf (`POST /v1/logs`). A block goes as
//! one export request, or several when it is over the collector's size limit.
//! `Ok` means the collector answered that it took every record, and any other
//! result can cover some it took. [`OtlpMetricExporter`] sends an OpenTelemetry SDK's metrics over the
//! same client (`MetricsService/Export` or `POST /v1/metrics`).
//!
//! It receives too: `OtlpReceiver` takes log records as a transport, and
//! `OtlpService` hands an app logs, metrics and
//! traces on a server of the app's own.
//!
//! Each record's payload is the log body, a string when it is UTF-8 and bytes
//! otherwise. Its [`TIME_UNIX_NANO_HEADER`] header, else its timestamp, is the
//! log time. [`SEVERITY_HEADER`], [`SEVERITY_NUMBER_HEADER`],
//! [`TRACE_ID_HEADER`] and [`SPAN_ID_HEADER`] set the fields they name, and
//! every other header is an attribute. The resource carries
//! `service.name`, the replica identity and the configured attributes. An app
//! that needs another mapping registers a custom transport.
//!
//! [`log_rows`] goes the other way: it maps a received `ExportLogsServiceRequest` to
//! rows of the OpenTelemetry ClickHouse exporter's logs table.
//!
//! ```rust,ignore
//! use scalo::transport::{OtlpConfig, OtlpTransport, TransportSender};
//!
//! let transport = OtlpTransport::new(&OtlpConfig::grpc("https://collector:4317"))?;
//! let result = transport.send_batch(&records).await; // SendResult
//! ```

mod config;
#[cfg(test)]
mod delivery_tests;
mod log_table;
mod metrics;
pub mod proto;
mod receive;
mod record;
#[cfg(test)]
mod tests;

pub use super::{HeaderFile, StoredCount};
pub use crate::transport::TIME_UNIX_NANO_HEADER;
pub use config::{OTLP_ACCEPTS, OtlpConfig, OtlpProtocol};
pub use log_table::{LogRow, iter_log_rows, log_rows};
pub use metrics::OtlpMetricExporter;
/// The request [`log_rows`] reads. It decodes from protobuf with `prost` and
/// from OTLP/JSON with `serde_json`.
pub use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
/// The request [`OtlpTransport::export_metrics`] sends.
pub use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
pub use receive::{
    OtlpAnswer, OtlpBodyKind, OtlpDecodeError, OtlpEncoding, OtlpExport, OtlpHandler,
    OtlpListenConfig, OtlpPeer, OtlpReceiver, OtlpReceiverBuilder, OtlpRequest, OtlpService,
    OtlpServiceBuilder, OtlpSignal, OtlpToken, ReceiveToken, body_bytes, log_records,
};
pub use record::{SEVERITY_HEADER, SEVERITY_NUMBER_HEADER, SPAN_ID_HEADER, TRACE_ID_HEADER};

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceResponse,
};
use prost::Message as _;
use reqwest::header::HeaderValue;
use tokio::time::Instant;
use tonic_types::StatusExt as _;

use super::ack::{DeadLetterReason, SinkConfirmation};
use super::connect_to::ConnectTo;
use super::core::{Lifecycle, Meter};
use super::credential_files::{Check, Files, HeaderReader, as_text};
use super::delivery::DeliveryGuarantee;
use super::error::{TransportError, TransportResult};
use super::filter::{TransportFilterEngine, TransportFilterTierConfig};
use super::link::{LinkFault, Unstored};
use super::proxy::Scheme;
use super::resolver::ConnectResolver;
use super::stored_count::CountHeaders;
use super::tonic_channel::{Channels, LONGEST_TIMEOUT};
use super::traits::{TransportBase, TransportSender};
use super::types::{PayloadFormat, SendResult};
use super::work_batch::{Record, RecordMeta};
use crate::compression::Compression;
use crate::response_body::CappedReadError;
use record::OtlpResource;

/// The most characters of a collector's error text a result carries.
const MAX_DETAIL_CHARS: usize = 512;

/// A body of this many bytes is compressed or decoded off the async worker.
const OFF_WORKER_BYTES: usize = 64 * 1024;

/// The most of a collector's HTTP response body that is read, a partial
/// success or an error text.
const MAX_RESPONSE_BYTES: usize = 1024 * 1024;

/// Sends records as OTLP log records to one collector, and metrics through
/// [`OtlpMetricExporter`].
///
/// Each request has `timeout_ms`, and a block over the collector's size limit
/// takes several. `send_batch_by` answers for the whole block by its deadline.
pub struct OtlpTransport {
    /// Replaced when a credential file changes.
    wire: Arc<arc_swap::ArcSwap<Wire>>,
    source: Arc<Source>,
    files: Files,
    resource: OtlpResource,
    timeout: Duration,
    max_retry_delay: Duration,
    /// The endpoint's scheme, host and port, for logs.
    endpoint: String,
    /// The URL it dials, which `connect_to` can point away from the endpoint.
    /// `None` through a proxy, which looks the endpoint's name up itself.
    #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
    dialled: Option<String>,
    /// Closed, or refused by the proxy: each fails readiness.
    lifecycle: Lifecycle,
    /// Whether the proxy is refusing CONNECT, which lasts until the collector
    /// answers an export.
    refusals: crate::transport::proxy::Refusals,
    /// The headers that confirm a delivery, and why the last answer didn't.
    stored_count: Option<CountHeaders>,
    unstored: EachSignal<Unstored>,
    /// Whether the last 2xx had a body that made no sense, so a run is one line.
    is_unread: EachSignal<AtomicBool>,
    too_big: TooBig,
    /// Bodies compressing at once. One given up on keeps its place until it
    /// ends, so sends that come back can't pile up behind it.
    compressing: Arc<tokio::sync::Semaphore>,
    filter_engine: TransportFilterEngine,
    /// The TLS settings of an `https://` collector, which names a handshake
    /// failure. `None` in plain text.
    settings: Option<crate::tls::ProfileSettings>,
}

/// What each signal's last answer left: a collector can take one and not the
/// other.
#[derive(Default)]
struct EachSignal<T> {
    logs: T,
    metrics: T,
}

impl<T> EachSignal<T> {
    const fn of(&self, signal: Signal) -> &T {
        match signal {
            Signal::Logs => &self.logs,
            Signal::Metrics => &self.metrics,
        }
    }
}

/// The fewest bytes a request of several records was refused for as too
/// big, and when the first refusal was. A block of as many is halved unasked,
/// until [`TooBig::KEPT`] has passed and the collector may take more.
#[derive(Default)]
struct TooBig(parking_lot::Mutex<Option<(usize, Instant)>>);

impl TooBig {
    const KEPT: Duration = Duration::from_mins(10);

    fn note(&self, bytes: usize) {
        let mut least = self.0.lock();
        *least = match *least {
            Some((least, since)) => Some((least.min(bytes), since)),
            None => Some((bytes, Instant::now())),
        };
    }

    fn covers(&self, bytes: usize) -> bool {
        let mut least = self.0.lock();
        if least.is_some_and(|(_, since)| since.elapsed() >= Self::KEPT) {
            *least = None;
        }
        least.is_some_and(|(least, _)| bytes >= least)
    }
}

/// The client for the configured protocol and what every request carries.
enum Wire {
    Grpc(Box<GrpcWire>),
    Http {
        client: reqwest::Client,
        logs_url: String,
        metrics_url: String,
        headers: reqwest::header::HeaderMap,
        compression: Compression,
        dialer: crate::transport::ProxyDialer,
        /// The https collector's host and port, for reading a refused CONNECT.
        tunnel: Option<(String, u16)>,
    },
}

/// The gRPC logs and metrics clients, on one channel, and the metadata every
/// call carries.
struct GrpcWire {
    channels: Channels,
    encoding: Option<tonic::codec::CompressionEncoding>,
    metadata: tonic::metadata::MetadataMap,
}

impl GrpcWire {
    fn logs(&self) -> LogsServiceClient<tonic::transport::Channel> {
        let mut client = LogsServiceClient::new(self.channels.channel());
        for &accepted in super::tonic_channel::ACCEPTED_ENCODINGS {
            client = client.accept_compressed(accepted);
        }
        match self.encoding {
            Some(encoding) => client.send_compressed(encoding),
            None => client,
        }
    }

    fn metrics(&self) -> MetricsServiceClient<tonic::transport::Channel> {
        let mut client = MetricsServiceClient::new(self.channels.channel());
        for &accepted in super::tonic_channel::ACCEPTED_ENCODINGS {
            client = client.accept_compressed(accepted);
        }
        match self.encoding {
            Some(encoding) => client.send_compressed(encoding),
            None => client,
        }
    }
}

/// What a client is built from, kept to build the next one.
struct Source {
    config: OtlpConfig,
    resolver: Option<Arc<dyn ConnectResolver>>,
    read_header: HeaderReader,
}

/// Builds an [`OtlpTransport`].
#[must_use]
pub struct OtlpTransportBuilder<'a> {
    config: &'a OtlpConfig,
    resolver: Option<Arc<dyn ConnectResolver>>,
    read_header: HeaderReader,
}

impl OtlpTransportBuilder<'_> {
    /// Dial the endpoint where `resolver` says. Each export then goes out on a
    /// connection of its own, closed after, so a changed answer takes the next
    /// one. A `proxy` other than `none`, or a `connect_to`, fails
    /// [`build`](Self::build). See [`ConnectResolver`].
    pub fn resolver(mut self, resolver: Arc<dyn ConnectResolver>) -> Self {
        self.resolver = Some(resolver);
        self
    }

    /// Read each of `header_files` with `read`, now and at every check for a
    /// change. An app checks there who may read a file, or decodes one that isn't
    /// UTF-8. An error fails [`build`](Self::build), and later leaves the last
    /// values in use. It is logged when its text changes, so it must not hold the
    /// value, or a time.
    pub fn header_reader(
        mut self,
        read: impl Fn(&Path) -> std::io::Result<String> + Send + Sync + 'static,
    ) -> Self {
        self.read_header = Arc::new(read);
        self
    }

    /// Build the transport. Nothing is dialled until the first send.
    ///
    /// # Errors
    ///
    /// As [`OtlpTransport::new`], or for a resolver beside a proxy or a
    /// `connect_to`.
    pub fn build(self) -> TransportResult<OtlpTransport> {
        OtlpTransport::from_source(Source {
            config: self.config.clone(),
            resolver: self.resolver,
            read_header: self.read_header,
        })
    }
}

/// The OTLP signals the transport sends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Signal {
    Logs,
    Metrics,
}

impl Signal {
    /// The OTLP/HTTP path, appended to the endpoint's base.
    const fn path(self) -> &'static str {
        match self {
            Self::Logs => "v1/logs",
            Self::Metrics => "v1/metrics",
        }
    }

    /// What the collector refused, from the body of an HTTP response that took the export.
    fn refused(self, body: &[u8]) -> Result<Option<Refused>, prost::DecodeError> {
        Ok(match self {
            Self::Logs => ExportLogsServiceResponse::decode(body)?
                .partial_success
                .map(Refused::from),
            Self::Metrics => ExportMetricsServiceResponse::decode(body)?
                .partial_success
                .map(Refused::from),
        })
    }
}

/// One export request.
enum Export {
    /// Log records, and how many there are for the refusal text.
    Logs {
        request: ExportLogsServiceRequest,
        records: usize,
        /// About its size, from [`size_on_wire`].
        size: usize,
    },
    Metrics(ExportMetricsServiceRequest),
}

impl Export {
    fn signal(&self) -> Signal {
        match self {
            Self::Logs { .. } => Signal::Logs,
            Self::Metrics(_) => Signal::Metrics,
        }
    }

    fn counted(&self) -> Counted {
        match self {
            Self::Logs { records, .. } => Counted::LogRecords(*records),
            Self::Metrics(request) => Counted::DataPoints(metrics::data_points(request)),
        }
    }

    /// About how large it is, for a refusal's text.
    fn size(&self) -> usize {
        match self {
            Self::Logs { size, .. } => *size,
            Self::Metrics(request) => request.encoded_len(),
        }
    }

    fn encode_to_vec(&self) -> Vec<u8> {
        match self {
            Self::Logs { request, .. } => request.encode_to_vec(),
            Self::Metrics(request) => request.encode_to_vec(),
        }
    }
}

/// Which refused requests of several records go again in halves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Halve {
    /// One over the collector's size limit.
    TooBig,
    /// Any refusal, which finds the records it is for.
    Refused,
}

impl Halve {
    /// Whether a run of `records` that got `answer` goes again in halves. One
    /// stored in part doesn't, as the OTLP specification has it.
    const fn answers(self, records: usize, answer: &Answer) -> bool {
        records > 1
            && !answer.is_partial
            && match self {
                Self::TooBig => is_too_big(&answer.result),
                Self::Refused => matches!(answer.result, SendResult::Reject(_)),
            }
    }
}

/// What an export came to.
struct Answer {
    result: SendResult,
    /// The collector stored it but for the records it counted as rejected.
    is_partial: bool,
}

impl From<SendResult> for Answer {
    fn from(result: SendResult) -> Self {
        Self {
            result,
            is_partial: false,
        }
    }
}

/// What a refusal's count is of, for its message.
#[derive(Debug, Clone, Copy)]
enum Counted {
    LogRecords(usize),
    DataPoints(usize),
}

impl Counted {
    const fn count(self) -> usize {
        match self {
            Self::LogRecords(count) | Self::DataPoints(count) => count,
        }
    }
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LogRecords(records) => write!(f, "of {records} log records"),
            Self::DataPoints(points) => write!(f, "of {points} data points"),
        }
    }
}

/// What a collector that took an export said it refused of it.
struct Refused {
    count: i64,
    message: String,
}

impl From<ExportLogsPartialSuccess> for Refused {
    fn from(partial: ExportLogsPartialSuccess) -> Self {
        Self {
            count: partial.rejected_log_records,
            message: partial.error_message,
        }
    }
}

impl From<ExportMetricsPartialSuccess> for Refused {
    fn from(partial: ExportMetricsPartialSuccess) -> Self {
        Self {
            count: partial.rejected_data_points,
            message: partial.error_message,
        }
    }
}

impl OtlpTransport {
    /// Build the transport. Nothing is dialled until the first send.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for an endpoint that is not an `http://` or
    /// `https://` URL, a TLS file that cannot be read, a header that is not a
    /// valid HTTP header or gRPC metadata, a `timeout_ms` of 0, a filter that
    /// does not compile, or a gRPC transport built outside a Tokio runtime.
    pub fn new(config: &OtlpConfig) -> TransportResult<Self> {
        Self::builder(config).build()
    }

    /// A builder, for a transport that dials where a [`ConnectResolver`] says or
    /// reads its header files its own way.
    pub fn builder(config: &OtlpConfig) -> OtlpTransportBuilder<'_> {
        OtlpTransportBuilder {
            config,
            resolver: None,
            read_header: as_text(),
        }
    }

    fn from_source(source: Source) -> TransportResult<Self> {
        let config = &source.config;
        config.validate()?;
        let url = config.url(Signal::Logs)?;
        let parsed = reqwest::Url::parse(&url)
            .map_err(|e| config_error(format!("invalid endpoint: {e}")))?;
        let tls = config.client_tls(&url)?;
        let settings = tls
            .as_ref()
            .map(crate::tls::ClientTls::profile_settings)
            .transpose()
            .map_err(|e| config_error(e.to_string()))?;
        let connect_to = config.connect_to()?;
        let stored_count = config
            .stored_count
            .as_ref()
            .map(|count| count.compile("OTLP"))
            .transpose()?;
        let unstored = EachSignal::default();
        let files = Files::new(
            "otlp",
            config.files(&source.read_header),
            Duration::from_secs(config.reload_interval_secs),
        );
        let wire = source.wire()?;
        let files = files.built();
        let filter_engine = TransportFilterEngine::new(
            &[],
            &config.filters_out,
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let refusals = crate::transport::proxy::Refusals::default();
        // Not by a link fault, which only another send can end: a service fed by
        // push would get none once it isn't ready. To a counted sender a proxy's
        // refusal is one.
        let lifecycle = {
            let refusals = refusals.clone();
            let is_counted = config.stored_count.is_some();
            Lifecycle::new::<Self>(move || is_counted || !refusals.is_refused())
        };

        #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
        let dialled = match connect_to {
            Some(to) => Some(to.dial_url(&parsed).map_err(config_error)?),
            None if config.proxy.dialer()?.covers(&parsed) => None,
            None => Some(parsed.to_string()),
        };
        let endpoint = loggable(&parsed);
        tracing::info!(
            endpoint = %endpoint,
            connect_to = connect_to.map(|to| to.to_string()).as_deref(),
            protocol = config.protocol.as_str(),
            compression = %config.compression,
            timeout_ms = config.timeout_ms,
            max_retry_delay_ms = config.max_retry_delay_ms,
            tls = tls.as_ref().map_or("none", |t| t.trust.as_str()),
            mutual_tls = tls
                .as_ref()
                .is_some_and(crate::tls::ClientTls::presents_identity),
            headers = config.headers.len() + config.header_files.len(),
            stored_count = stored_count.is_some(),
            resolver = source.resolver.is_some(),
            guarantee = %DeliveryGuarantee::Acknowledged,
            "OTLP transport built"
        );
        Ok(Self {
            wire: Arc::new(arc_swap::ArcSwap::from_pointee(wire)),
            files,
            resource: OtlpResource::new(config),
            timeout: Duration::from_millis(config.timeout_ms),
            max_retry_delay: Duration::from_millis(config.max_retry_delay_ms),
            source: Arc::new(source),
            endpoint,
            #[cfg(any(feature = "otel-metrics", feature = "otel-tracing"))]
            dialled,
            lifecycle,
            refusals,
            stored_count,
            unstored,
            is_unread: EachSignal::default(),
            too_big: TooBig::default(),
            compressing: Arc::new(tokio::sync::Semaphore::new(
                std::thread::available_parallelism().map_or(1, usize::from),
            )),
            filter_engine,
            settings,
        })
    }

    /// Why the collector, or a proxy before it, answers and yet takes nothing.
    /// `None` while the last answer was neither. The records are held until a
    /// send lands. A fault with metrics alone is reported while logs have none.
    ///
    /// Only [`ProxyRefused`](LinkFault::ProxyRefused) makes
    /// [`is_healthy`](TransportBase::is_healthy) false, and not with `stored_count`.
    #[must_use]
    pub fn link_fault(&self) -> Option<LinkFault> {
        if self.refusals.is_refused() {
            Some(LinkFault::ProxyRefused)
        } else {
            let metrics = || self.unstored.metrics.fault();
            self.unstored.logs.fault().or_else(metrics)
        }
    }

    /// Whether a success with this HTTP status and these headers leaves any of
    /// `sent` records unconfirmed. OTLP has 200 alone as a success, and a gateway
    /// can answer 202 before anything is stored.
    fn is_unconfirmed(
        &self,
        signal: Signal,
        status: u16,
        answer: &reqwest::header::HeaderMap,
        sent: usize,
    ) -> bool {
        let Some(count) = &self.stored_count else {
            return false;
        };
        let fault = match status {
            200 if count.confirms(answer, sent) => return false,
            200 => LinkFault::Unconfirmed,
            other => LinkFault::StatusNotStored(other),
        };
        let said = answer
            .get(&count.stored)
            .map(|v| format!("{v:?} records stored of {sent}"));
        self.unstored
            .of(signal)
            .note(fault, "otlp", &self.endpoint, None, said.as_deref());
        true
    }

    /// `result` where only a confirmed count ends a record: a refusal is held,
    /// with its reason as the link fault. A size stays a `Reject`, which halving
    /// answers.
    fn held_until_stored(&self, signal: Signal, result: SendResult) -> SendResult {
        if self.stored_count.is_none() {
            return result;
        }
        let (fault, error) = match &result {
            SendResult::Ok => {
                self.unstored.of(signal).clear("otlp");
                return result;
            }
            SendResult::Reject(TransportError::MessageTooLarge { .. }) => return result,
            SendResult::Reject(error) => (LinkFault::Refused, error),
            SendResult::Fatal(error @ TransportError::Config(_)) => {
                (LinkFault::Misconfigured, error)
            }
            _ => return result,
        };
        let detail = error.to_string();
        self.unstored
            .of(signal)
            .note(fault, "otlp", &self.endpoint, None, Some(&detail));
        SendResult::Backpressured
    }

    /// Read the credential files when `check` says, and build the client again
    /// when one changed. `true` when it was.
    ///
    /// Waited for half the time left at most, so a slow mount leaves the send
    /// some of its own.
    async fn refresh(&self, check: Check, deadline: Instant) -> bool {
        let (wire, source) = (Arc::clone(&self.wire), Arc::clone(&self.source));
        let left = deadline.saturating_duration_since(Instant::now());
        let checked = self.files.check(check, left / 2, move || {
            let next = source.wire().map_err(|e| e.to_string())?;
            wire.store(Arc::new(next));
            Ok(())
        });
        checked.await
    }

    /// Why the TLS handshake behind `error` failed, named on this transport's
    /// profile. `None` when no TLS error is in it.
    fn tls_failure(&self, error: &(dyn std::error::Error + 'static)) -> Option<String> {
        match &self.settings {
            Some(settings) => crate::tls::describe_failure(error, settings),
            None => crate::tls::rustls_error(error).map(ToString::to_string),
        }
    }

    /// Send the records no outbound filter takes out, answering by `deadline`
    /// when there is one.
    async fn export(&self, records: &[Record], deadline: Option<Instant>) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let (to_send, handled) = self
            .filter_engine
            .partition_outbound(records, |r| &r.payload);
        if to_send.is_empty() {
            return handled;
        }
        let mut refused = None;
        for (_, result) in self.export_runs(&to_send, Halve::TooBig, deadline).await {
            match result {
                SendResult::Ok => {}
                SendResult::Reject(_) => refused = refused.or(Some(result)),
                stopped => return stopped,
            }
        }
        refused.unwrap_or(handled)
    }

    /// Send `records` as one request, and in halves where `halve` says, down to
    /// single records. Answers runs of records in order. The first failure that
    /// can clear ends the block, and the records after it take that answer.
    async fn export_runs(
        &self,
        records: &[&Record],
        halve: Halve,
        deadline: Option<Instant>,
    ) -> Vec<(usize, SendResult)> {
        let mut waiting = vec![records];
        let mut answers = Vec::new();
        while let Some(run) = waiting.pop() {
            let size: usize = run.iter().map(|record| size_on_wire(record)).sum();
            let halves = || {
                let (first, second) = run.split_at(run.len() / 2);
                [second, first]
            };
            if run.len() > 1 && self.too_big.covers(size) {
                waiting.extend(halves());
                continue;
            }
            // Each request has the whole of `timeout_ms`, so a block in many
            // pieces gets through.
            let limit = Instant::now() + self.timeout;
            let deadline = deadline.map_or(limit, |d| d.min(limit));
            let answer = self.export_one(run, size, halve, deadline).await;
            if halve.answers(run.len(), &answer) {
                if is_too_big(&answer.result) {
                    self.too_big.note(size);
                }
                waiting.extend(halves());
                continue;
            }
            let result = answer.result;
            if result.stops_block() {
                let rest = waiting.drain(..).rev();
                answers.extend(
                    std::iter::once(run)
                        .chain(rest)
                        .map(|run| (run.len(), result.clone())),
                );
            } else {
                answers.push((run.len(), result));
            }
        }
        answers
    }

    /// Send `records` as one request, answering by `deadline`.
    async fn export_one(
        &self,
        records: &[&Record],
        size: usize,
        halve: Halve,
        deadline: Instant,
    ) -> Answer {
        let started = Instant::now();
        let timer = Self::send_timer();
        let budget = deadline.saturating_duration_since(started);
        let request = Export::Logs {
            request: self
                .resource
                .request(records.iter().copied(), record::now_unix_nano()),
            records: records.len(),
            size,
        };
        // tokio's timeout polls the export once before it looks at the clock,
        // so a deadline already past still takes an answer that is ready.
        let answer = tokio::time::timeout_at(deadline, self.export_on_wire(request, deadline))
            .await
            .unwrap_or_else(|_| SendResult::Backpressured.into());
        if halve.answers(records.len(), &answer) {
            tracing::debug!(endpoint = %self.endpoint, records = records.len(), size, "OTLP export turned down, sent again in halves");
        } else {
            let bytes = records.iter().map(|r| r.payload.len()).sum();
            self.observe(&answer.result, records.len(), bytes, started, budget);
        }
        timer.record();
        answer
    }

    /// Send one metric export request, answering within `timeout_ms`.
    ///
    /// For metrics an app has gathered itself. Its own come from
    /// [`OtlpMetricExporter`]. The request goes out as it is, its resource
    /// included. The result reads as for a block of logs, and a partial success
    /// that rejects data points is a `Reject`, which the caller must not send
    /// again.
    ///
    /// A metric export carries no records, so no filter runs and no record
    /// counter moves. It is logged at debug, and the caller reports a failure.
    pub async fn export_metrics(&self, request: ExportMetricsServiceRequest) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let started = Instant::now();
        let deadline = started + self.timeout;
        let export = self.export_on_wire(Export::Metrics(request), deadline);
        let result = tokio::time::timeout_at(deadline, export)
            .await
            .map_or(SendResult::Backpressured, |answer| answer.result);
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        tracing::debug!(endpoint = %self.endpoint, result = ?result, elapsed_ms, "OTLP metric export answered");
        result
    }

    /// Send `request`. When the collector turns the credential down, its files
    /// are read again, and a changed one makes the failure one that clears.
    async fn export_on_wire(&self, request: Export, deadline: Instant) -> Answer {
        self.refresh(Check::Due, deadline).await;
        let wire = self.wire.load_full();
        let signal = request.signal();
        let mut is_partial = false;
        let export = self.export_with(&wire, request, deadline, &mut is_partial);
        let result = export.await;
        // Another send may have put the new credential in already, or a slow
        // mount still be giving it.
        if matches!(result, SendResult::Fatal(TransportError::Config(_)))
            && (self.refresh(Check::Now, deadline).await
                || self.files.is_checking()
                || !Arc::ptr_eq(&wire, &self.wire.load()))
        {
            return SendResult::Backpressured.into();
        }
        Answer {
            result: self.held_until_stored(signal, result),
            is_partial,
        }
    }

    /// Sets `is_partial` when the collector stored part of the export.
    async fn export_with(
        &self,
        wire: &Wire,
        request: Export,
        deadline: Instant,
        is_partial: &mut bool,
    ) -> SendResult {
        let counted = request.counted();
        let signal = request.signal();
        let count = self
            .stored_count
            .as_ref()
            .map(|headers| (headers.sent.clone(), HeaderValue::from(counted.count())));
        match wire {
            Wire::Grpc(grpc) => {
                let mut metadata = grpc.metadata.clone();
                if let Some((name, value)) = count {
                    let mut headers = metadata.into_headers();
                    headers.insert(name, value);
                    metadata = tonic::metadata::MetadataMap::from_headers(headers);
                }
                let size = request.size();
                let budget = deadline.saturating_duration_since(Instant::now());
                let answer = match request {
                    Export::Logs { request, .. } => grpc
                        .logs()
                        .export(grpc_call(request, metadata, budget))
                        .await
                        .map(|response| response.map(|r| r.partial_success.map(Refused::from))),
                    Export::Metrics(request) => grpc
                        .metrics()
                        .export(grpc_call(request, metadata, budget))
                        .await
                        .map(|response| response.map(|r| r.partial_success.map(Refused::from))),
                };
                match answer {
                    Ok(response) => {
                        self.refusals.clear("otlp");
                        let headers = response.metadata().as_ref();
                        if self.is_unconfirmed(signal, 200, headers, counted.count()) {
                            return SendResult::Backpressured;
                        }
                        accepted(response.into_inner(), counted, is_partial)
                    }
                    Err(status) => {
                        if let Some(refused) = crate::transport::proxy::refusal(&status) {
                            return self.refusals.hold(refused, "otlp");
                        }
                        // With no source error the collector answered, so the
                        // proxy let the call through.
                        if std::error::Error::source(&status).is_none() {
                            self.refusals.clear("otlp");
                        }
                        let tls = self.tls_failure(&status);
                        if tls.is_some() {
                            // A handshake began, so the proxy opened the tunnel.
                            self.refusals.clear("otlp");
                        }
                        grpc_failure(&status, self.max_retry_delay, tls, size)
                    }
                }
            }
            Wire::Http {
                client,
                logs_url,
                metrics_url,
                headers,
                compression,
                dialer,
                tunnel,
            } => {
                let url = match signal {
                    Signal::Logs => logs_url,
                    Signal::Metrics => metrics_url,
                };
                let body = request.encode_to_vec();
                let encoded_len = body.len();
                let body = if compression.is_none() {
                    body
                } else {
                    let compressed = if encoded_len < OFF_WORKER_BYTES {
                        gzip_body(&body)
                    } else {
                        // Never closed, so there is always a place.
                        let place = Arc::clone(&self.compressing).acquire_owned().await;
                        tokio::task::spawn_blocking(move || {
                            let _place = place;
                            gzip_body(&body)
                        })
                        .await
                        .unwrap_or_else(|e| Err(std::io::Error::other(e)))
                    };
                    match compressed {
                        Ok(compressed) => compressed,
                        Err(e) => {
                            return SendResult::Fatal(TransportError::Internal(format!(
                                "OTLP {compression}: {e}"
                            )));
                        }
                    }
                };
                let mut headers = headers.clone();
                if let Some((name, value)) = count {
                    headers.insert(name, value);
                }
                let budget = deadline.saturating_duration_since(Instant::now());
                let response = client
                    .post(url)
                    .headers(headers)
                    .timeout(budget)
                    .body(body)
                    .send()
                    .await;
                // reqwest's error text names the URL, which may carry a password.
                match response.map_err(reqwest::Error::without_url) {
                    Ok(response) => {
                        self.http_answer(response, signal, counted, encoded_len, is_partial)
                            .await
                    }
                    Err(e) if e.is_builder() => SendResult::Fatal(TransportError::Send(format!(
                        "OTLP HTTP request could not be built: {e}"
                    ))),
                    // A refused certificate, name or key pin is the config's to fix. Refused,
                    // reset and timed-out connections clear when the collector is back.
                    Err(e) => {
                        if let Some(tls) = self.tls_failure(&e) {
                            // A handshake began, so the proxy opened the tunnel.
                            self.refusals.clear("otlp");
                            return SendResult::Fatal(TransportError::Config(format!(
                                "OTLP HTTP: TLS with the collector failed: {tls}"
                            )));
                        }
                        if !e.is_timeout()
                            && let Some((host, port)) = tunnel
                            && let Some(refused) =
                                dialer.refusal_of(Scheme::Tls, host, *port, budget).await
                        {
                            return self.refusals.hold(&refused, "otlp");
                        }
                        tracing::debug!(endpoint = %self.endpoint, error = %e, "OTLP HTTP request failed");
                        SendResult::Backpressured
                    }
                }
            }
        }
    }

    /// The result an HTTP response to a `signal` request of `encoded_len`
    /// bytes, before compression, gives. `counted` names what a refusal's
    /// count is of.
    async fn http_answer(
        &self,
        response: reqwest::Response,
        signal: Signal,
        counted: Counted,
        encoded_len: usize,
        is_partial: &mut bool,
    ) -> SendResult {
        // The collector answered, so a proxy let the request through.
        self.refusals.clear("otlp");
        let status = response.status();
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(crate::backoff::parse_retry_after);
        let protobuf = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|v| v.contains("protobuf"));
        if status.is_success()
            && self.is_unconfirmed(signal, status.as_u16(), response.headers(), counted.count())
        {
            return retry(retry_after, self.max_retry_delay);
        }
        let body = crate::response_body::read_capped(response, MAX_RESPONSE_BYTES).await;
        if status.is_success() {
            return match body.map(|b| signal.refused(&b)) {
                Ok(Ok(refused)) => {
                    self.is_unread.of(signal).store(false, Ordering::Relaxed);
                    accepted(refused, counted, is_partial)
                }
                _ if self.stored_count.is_some() => {
                    let said = "the answer's body can't be read";
                    let fault = LinkFault::Unconfirmed;
                    self.unstored
                        .of(signal)
                        .note(fault, "otlp", &self.endpoint, None, Some(said));
                    retry(retry_after, self.max_retry_delay)
                }
                // It may have said that some were refused.
                Err(CappedReadError::Read(e)) => {
                    tracing::debug!(endpoint = %self.endpoint, error = %e, "OTLP HTTP answer broke off");
                    SendResult::Backpressured
                }
                // The status took the export, whatever its body is.
                _ => {
                    if !self.is_unread.of(signal).swap(true, Ordering::Relaxed) {
                        tracing::warn!(
                            endpoint = %self.endpoint,
                            ?signal,
                            most_bytes = MAX_RESPONSE_BYTES,
                            "An OTLP HTTP answer is too long or isn't an OTLP one, so records it \
                             says were rejected aren't counted"
                        );
                    }
                    SendResult::Ok
                }
            };
        }
        let message = match status.as_u16() {
            401 | 403 | 407 => CREDENTIAL_REFUSED.to_string(),
            _ => body.map_or_else(|_| String::new(), |b| error_text(&b, protobuf)),
        };
        http_failure(
            status.as_u16(),
            retry_after,
            self.max_retry_delay,
            encoded_len,
            format!("OTLP HTTP {status}: {message}"),
        )
    }

    /// Log and count one export's result.
    fn observe(
        &self,
        result: &SendResult,
        records: usize,
        bytes: usize,
        started: Instant,
        budget: Duration,
    ) {
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match result {
            SendResult::Ok => {
                tracing::debug!(endpoint = %self.endpoint, records, bytes, elapsed_ms, "OTLP export accepted");
                Self::count_sent(records as u64, bytes as u64);
            }
            SendResult::Backpressured | SendResult::RetryAfter(_) => {
                // A link fault is logged once per run, so each retry stays at debug.
                let refused = self.refusals.is_refused();
                let refused = refused.then_some(LinkFault::ProxyRefused);
                if let Some(fault) = refused.or_else(|| self.unstored.logs.fault()) {
                    tracing::debug!(endpoint = %self.endpoint, records, fault = %fault, "OTLP export held");
                } else {
                    tracing::warn!(
                        endpoint = %self.endpoint,
                        records,
                        elapsed_ms,
                        budget_ms = u64::try_from(budget.as_millis()).unwrap_or(u64::MAX),
                        retry_after_ms = result.retry_after().map(|w| u64::try_from(w.as_millis()).unwrap_or(u64::MAX)),
                        "OTLP export not taken; the records may have arrived and are sent again"
                    );
                }
                Self::count_backpressured();
            }
            SendResult::Reject(error) => {
                tracing::warn!(endpoint = %self.endpoint, records, error = %error, "OTLP export rejected; the records are dead-lettered");
                Self::count_send_error();
            }
            SendResult::Fatal(error) => {
                tracing::error!(endpoint = %self.endpoint, records, error = %error, "OTLP export failed; fix the transport config or the collector");
                Self::count_send_error();
            }
            SendResult::FilteredDlq => {}
        }
    }
}

impl TransportBase for OtlpTransport {
    /// Refuse further sends with `Fatal(Closed)`. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        Ok(())
    }

    /// `false` after `close()`, and while the proxy refuses CONNECT. Does not
    /// probe the collector.
    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::Acknowledged
    }
}

impl Meter for OtlpTransport {
    const TRANSPORT: &'static str = "otlp";
}

impl TransportSender for OtlpTransport {
    /// Send `payload` as one log record with no headers. `destination` is not
    /// sent.
    async fn send(&self, _destination: &str, payload: bytes::Bytes) -> SendResult {
        let format = PayloadFormat::detect(&payload);
        let record = Record {
            payload,
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format,
            },
        };
        self.export(std::slice::from_ref(&record), None).await
    }

    async fn send_record(&self, record: &Record) -> SendResult {
        self.export(std::slice::from_ref(record), None).await
    }

    /// Send the block as one export request, or in halves when the collector
    /// finds it too big.
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        self.export(records, None).await
    }

    /// Send the block as one export request and answer each record. A refused
    /// request goes again in halves until the records it is for are found. One
    /// the collector stored in part doesn't, so each of its records is a
    /// `Reject`, though only the message says how many weren't stored. With
    /// `stored_count` set each is `Backpressured` instead, to be sent again.
    async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
        if self.lifecycle.is_closed() {
            return vec![SendResult::Fatal(TransportError::Closed); records.len()];
        }
        let mut kept = Vec::with_capacity(records.len());
        let mut answers = Vec::with_capacity(records.len());
        for (index, record) in records.iter().enumerate() {
            let filtered = self.filter_engine.outbound_one(&record.payload);
            answers.push(filtered.unwrap_or_else(|| {
                kept.push(index);
                SendResult::Ok
            }));
        }
        if kept.is_empty() {
            return answers;
        }
        let to_send: Vec<&Record> = kept.iter().map(|&index| &records[index]).collect();
        let each = self
            .export_runs(&to_send, Halve::Refused, None)
            .await
            .into_iter()
            .flat_map(|(count, result)| std::iter::repeat_n(result, count));
        for (index, result) in kept.into_iter().zip(each) {
            if result.stops_block() {
                // What is after it wasn't sent, a filtered record included.
                answers[index..].fill(result);
                break;
            }
            answers[index] = result;
        }
        answers
    }

    /// [`send_batch`](Self::send_batch), with the time left to `deadline` as
    /// each request's limit when that is under `timeout_ms`.
    async fn send_batch_by(&self, records: &[Record], deadline: Instant) -> SendResult {
        self.export(records, Some(deadline)).await
    }

    /// The collector answered that it took the records.
    fn confirms_delivery(&self) -> SinkConfirmation {
        SinkConfirmation::Remote
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record an outbound `dlq` filter matches.
    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        self.filter_engine
            .outbound_dead_letter(&record.payload)
            .then_some(DeadLetterReason::OutboundFilter)
    }
}

impl Source {
    /// A client from the config and the files it names, as they are now.
    fn wire(&self) -> TransportResult<Wire> {
        let config = &self.config;
        let url = config.url(Signal::Logs)?;
        let tls = config.client_tls(&url)?;
        let connect_to = config.connect_to()?;
        if self.resolver.is_some() {
            super::resolver::refuse_proxy(&config.proxy, "OTLP")?;
            if connect_to.is_some() {
                return Err(config_error(
                    "connect_to and a connect resolver both name the address to dial",
                ));
            }
        }
        match config.protocol {
            OtlpProtocol::Grpc => self.grpc(&url, tls.as_ref(), connect_to),
            OtlpProtocol::Http => {
                self.http(url, config.url(Signal::Metrics)?, tls.as_ref(), connect_to)
            }
        }
    }

    /// The gRPC channel to `url`, dialling `connect_to` or where the resolver says
    /// when set, with every header as metadata.
    fn grpc(
        &self,
        url: &str,
        tls: Option<&crate::tls::ClientTls>,
        connect_to: Option<ConnectTo>,
    ) -> TransportResult<Wire> {
        use tonic::metadata::{AsciiMetadataKey, AsciiMetadataValue, MetadataMap};

        // The lazy channel spawns its connection task on the current runtime.
        if tokio::runtime::Handle::try_current().is_err() {
            return Err(config_error(
                "a gRPC transport is built inside a Tokio runtime".to_string(),
            ));
        }
        let channel_tls = tls
            .map(|tls| super::tonic_channel::ChannelTls::for_origin(tls, url))
            .transpose()
            .map_err(config_error)?;
        let dial = connect_to
            .map(|to| {
                let parsed =
                    reqwest::Url::parse(url).map_err(|e| format!("invalid endpoint: {e}"))?;
                to.dial_url(&parsed)
            })
            .transpose()
            .map_err(config_error)?;
        let endpoint = super::tonic_channel::endpoint(url, dial.as_deref(), channel_tls.is_some())
            .map_err(config_error)?;
        let config = &self.config;
        let channels = match &self.resolver {
            None => Channels::Kept(super::tonic_channel::lazy_channel(
                endpoint,
                config.timeout_ms,
                config.proxy.dialer()?,
                channel_tls,
            )),
            Some(resolver) => {
                let origin = url
                    .parse()
                    .map_err(|e| config_error(format!("invalid endpoint: {e}")))?;
                Channels::resolved(
                    endpoint,
                    &origin,
                    config.timeout_ms,
                    Arc::clone(resolver),
                    channel_tls,
                )
            }
        };

        let mut metadata = MetadataMap::new();
        for (name, value) in &config.read_headers(&*self.read_header)? {
            let key = AsciiMetadataKey::from_bytes(name.as_bytes()).map_err(|_| {
                config_error(format!("header {name:?} is not a gRPC metadata name"))
            })?;
            // The value is never shown: it is commonly a credential.
            let mut value = AsciiMetadataValue::try_from(value.expose()).map_err(|_| {
                config_error(format!("header {name:?} has a value gRPC cannot send"))
            })?;
            value.set_sensitive(true);
            metadata.insert(key, value);
        }
        Ok(Wire::Grpc(Box::new(GrpcWire {
            channels,
            encoding: super::tonic_channel::encoding(config.compression.codec),
            metadata,
        })))
    }

    /// The HTTP client for the logs and metrics URLs, redirects off, dialling
    /// `connect_to` or where the resolver says when set, and the headers every
    /// request carries.
    fn http(
        &self,
        mut logs_url: String,
        mut metrics_url: String,
        tls: Option<&crate::tls::ClientTls>,
        connect_to: Option<ConnectTo>,
    ) -> TransportResult<Wire> {
        use reqwest::header::{
            CONTENT_ENCODING, CONTENT_TYPE, HOST, HeaderMap, HeaderName, HeaderValue,
        };

        let config = &self.config;
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(config.timeout_ms))
            .redirect(reqwest::redirect::Policy::none());
        if let Some(tls) = tls {
            let tls = crate::tls::build_client_tls(tls).map_err(|e| config_error(e.to_string()))?;
            builder = builder.use_preconfigured_tls((*tls).clone());
        } else {
            // Plain text needs no root store, which a scratch image may lack.
            builder = builder.tls_certs_only([]);
        }
        // A kept connection would outlive a moved answer.
        if let Some(resolver) = &self.resolver {
            builder = builder
                .dns_resolver(super::resolver::ReqwestResolver(Arc::clone(resolver)))
                .pool_max_idle_per_host(0);
        }
        let mut host = None;
        if let Some(to) = connect_to {
            let parse = |url: &str| {
                reqwest::Url::parse(url).map_err(|e| config_error(format!("invalid endpoint: {e}")))
            };
            let logs = parse(&logs_url)?;
            builder = to.resolve(builder, &logs).map_err(config_error)?;
            host = Some(ConnectTo::host_header(&logs).map_err(config_error)?);
            logs_url = to.request_url(&logs).map_err(config_error)?;
            metrics_url = to
                .request_url(&parse(&metrics_url)?)
                .map_err(config_error)?;
        }
        let dialer = config.proxy.dialer()?;
        let client = crate::transport::proxy::reqwest_proxy(builder, &config.proxy, &dialer)
            .build()
            .map_err(|e| {
                let cause = std::error::Error::source(&e).map(|e| format!(": {e}"));
                config_error(format!("HTTP client: {e}{}", cause.unwrap_or_default()))
            })?;
        // reqwest's tunnel error carries no status, so a refused CONNECT is read
        // by one CONNECT of the transport's own to an https collector.
        let tunnel = reqwest::Url::parse(&logs_url)
            .ok()
            .filter(|u| u.scheme() == "https")
            .and_then(|u| Some((u.host_str()?.to_string(), u.port_or_known_default()?)));

        let mut headers = HeaderMap::new();
        for (name, value) in &config.read_headers(&*self.read_header)? {
            let key = HeaderName::from_bytes(name.as_bytes())
                .map_err(|_| config_error(format!("header {name:?} is not an HTTP header name")))?;
            let mut value = HeaderValue::from_str(value.expose()).map_err(|_| {
                config_error(format!("header {name:?} has a value HTTP cannot send"))
            })?;
            value.set_sensitive(true);
            headers.insert(key, value);
        }
        // Set after the configured headers, so the body is always described truly.
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        if let Some(host) = host {
            headers.insert(HOST, host);
        }
        if config.compression.is_none() {
            headers.remove(CONTENT_ENCODING);
        } else {
            headers.insert(
                CONTENT_ENCODING,
                HeaderValue::from_static(config.compression.codec.name()),
            );
        }
        Ok(Wire::Http {
            client,
            logs_url,
            metrics_url,
            headers,
            compression: config.compression,
            dialer,
            tunnel,
        })
    }
}

/// `message` as a gRPC call carrying `metadata`, limited to `budget`.
fn grpc_call<T>(
    message: T,
    metadata: tonic::metadata::MetadataMap,
    budget: Duration,
) -> tonic::Request<T> {
    let mut call = tonic::Request::new(message);
    *call.metadata_mut() = metadata;
    // Sent as `grpc-timeout`, so the collector gives up when the sender does.
    call.set_timeout(budget.min(LONGEST_TIMEOUT));
    call
}

/// `Ok` when the collector took all of an export, `Reject` with its message
/// when it refused any, which sets `is_partial`. `counted` names what the count
/// is of.
fn accepted(refused: Option<Refused>, counted: Counted, is_partial: &mut bool) -> SendResult {
    match refused {
        Some(r) if r.count > 0 => {
            *is_partial = true;
            SendResult::Reject(TransportError::Send(format!(
                "OTLP collector rejected {} {counted}: {}",
                r.count,
                truncated(&r.message)
            )))
        }
        Some(r) if !r.message.is_empty() => {
            tracing::warn!(
                message = %truncated(&r.message),
                "OTLP collector took the export with a warning"
            );
            SendResult::Ok
        }
        _ => SendResult::Ok,
    }
}

/// Whether a request was turned down for its size.
const fn is_too_big(result: &SendResult) -> bool {
    matches!(
        result,
        SendResult::Reject(TransportError::MessageTooLarge { .. })
    )
}

/// About what `record` takes in a request: its payload and headers, without the
/// key, which isn't sent.
fn size_on_wire(record: &Record) -> usize {
    let headers = record.headers.iter().map(|(k, v)| k.len() + v.len());
    record.payload.len() + headers.sum::<usize>()
}

/// The result for a failed gRPC export.
///
/// `UNAVAILABLE` and the other transient codes retry, `RESOURCE_EXHAUSTED`
/// only with `RetryInfo`, as the OTLP specification has it. A request over the
/// collector's size limit is `Reject(MessageTooLarge)`, and a gateway's answer
/// goes by its HTTP status.
fn grpc_failure(
    status: &tonic::Status,
    max_retry_delay: Duration,
    tls: Option<String>,
    size: usize,
) -> SendResult {
    use tonic::Code;

    if let Some(tls) = tls {
        return SendResult::Fatal(TransportError::Config(format!(
            "OTLP gRPC: TLS with the collector failed: {tls}"
        )));
    }
    // tonic attaches a source error only when the client's own connection
    // failed or its stream was reset: the collector never answered.
    if std::error::Error::source(status).is_some() {
        return SendResult::Backpressured;
    }
    let hint = status
        .get_details_retry_info()
        .and_then(|info| info.retry_delay);
    let detail = || {
        let message = match status.code() {
            Code::Unauthenticated | Code::PermissionDenied => CREDENTIAL_REFUSED.to_string(),
            _ => truncated(status.message()),
        };
        format!("OTLP gRPC {:?}: {message}", status.code())
    };
    let is_size = match status.code() {
        Code::OutOfRange | Code::ResourceExhausted => names_size(status.message()),
        _ => false,
    };
    if let Some(http) = gateway_status(status) {
        return http_failure(http, hint, max_retry_delay, size, detail());
    }
    match status.code() {
        Code::Unavailable => retry(hint, max_retry_delay),
        Code::ResourceExhausted if hint.is_some() => retry(hint, max_retry_delay),
        _ if is_size => SendResult::Reject(TransportError::MessageTooLarge {
            bytes: size,
            detail: detail(),
        }),
        Code::Cancelled
        | Code::DeadlineExceeded
        | Code::Aborted
        | Code::OutOfRange
        | Code::DataLoss => SendResult::Backpressured,
        Code::Unauthenticated | Code::PermissionDenied | Code::NotFound | Code::Unimplemented => {
            SendResult::Fatal(TransportError::Config(detail()))
        }
        _ => SendResult::Reject(TransportError::Send(detail())),
    }
}

/// The HTTP status of an answer that wasn't gRPC, as from a gateway in front of
/// the collector, in tonic's own words without a body and with one.
fn gateway_status(status: &tonic::Status) -> Option<u16> {
    let words = match status.code() {
        tonic::Code::Unknown => "mapped from HTTP status code ",
        tonic::Code::Internal => "while receiving response with status: ",
        _ => return None,
    };
    let (_, after) = status.message().split_once(words)?;
    let http = after.get(..3)?.parse().ok()?;
    (300..600).contains(&http).then_some(http)
}

/// Whether a refusal's text is about the message's size, in the words of tonic,
/// grpc-go or a scalo receiver.
fn names_size(message: &str) -> bool {
    [
        "too large",
        "larger than",
        "over max_batch_records",
        "exceeded while decompressing",
    ]
    .iter()
    .any(|words| message.contains(words))
}

/// The result for an HTTP status outside 2xx, for a request of `encoded_len`
/// bytes.
///
/// 429, 502, 503 and 504 retry, as the OTLP specification has it. A wrong
/// credential or endpoint is `Fatal(Config)`, which says nothing about the
/// records, and every other status refuses them for good.
fn http_failure(
    status: u16,
    retry_after: Option<Duration>,
    max_retry_delay: Duration,
    encoded_len: usize,
    detail: String,
) -> SendResult {
    match status {
        429 | 502 | 503 | 504 => retry(retry_after, max_retry_delay),
        401 | 403 | 404 | 405 | 407 | 410 | 421 => {
            SendResult::Fatal(TransportError::Config(detail))
        }
        413 => SendResult::Reject(TransportError::MessageTooLarge {
            bytes: encoded_len,
            detail,
        }),
        400..=599 => SendResult::Reject(TransportError::Send(detail)),
        // 1xx and an unfollowed 3xx: the endpoint is not one that takes an export.
        _ => SendResult::Fatal(TransportError::Config(detail)),
    }
}

/// `RetryAfter` with the collector's wait, capped at `max`, or `Backpressured`
/// when it named none or named no wait at all.
fn retry(hint: Option<Duration>, max: Duration) -> SendResult {
    match hint
        .map(|wait| wait.min(max))
        .filter(|wait| !wait.is_zero())
    {
        Some(wait) => SendResult::RetryAfter(wait),
        None => SendResult::Backpressured,
    }
}

/// Stands for the text of an answer that turned the credential down.
const CREDENTIAL_REFUSED: &str = "its text isn't shown, as it may quote the credential";

/// The message of an OTLP/HTTP error body: a `google.rpc.Status` when it is
/// protobuf, the text otherwise.
fn error_text(body: &[u8], protobuf: bool) -> String {
    if protobuf {
        tonic_types::Status::decode(body).map_or_default(|status| truncated(&status.message))
    } else {
        truncated(&String::from_utf8_lossy(body))
    }
}

/// At most [`MAX_DETAIL_CHARS`] of `text`, trimmed.
fn truncated(text: &str) -> String {
    text.trim().chars().take(MAX_DETAIL_CHARS).collect()
}

/// `body` gzipped, the one codec [`OTLP_ACCEPTS`] takes. flate2 directly,
/// so OTLP compiles no other codec.
fn gzip_body(body: &[u8]) -> std::io::Result<Vec<u8>> {
    use std::io::Write as _;
    let mut encoder = flate2::write::GzEncoder::new(
        Vec::with_capacity(body.len() / 4),
        flate2::Compression::default(),
    );
    encoder.write_all(body)?;
    encoder.finish()
}

/// The scheme, host and port of `url`, because a user name, a password or a
/// path can be a key.
fn loggable(url: &reqwest::Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port_or_known_default() {
        Some(port) => format!("{}://{host}:{port}", url.scheme()),
        None => format!("{}://{host}", url.scheme()),
    }
}

fn config_error(message: impl std::fmt::Display) -> TransportError {
    TransportError::Config(format!("OTLP: {message}"))
}
