// Project:   scalo
// File:      crates/scalo/src/sub/transport/factory.rs
// Purpose:   Transport factory -- create senders from config
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Transport factory for runtime transport selection.
//!
//! Creates transport senders from configuration, enabling apps to swap
//! between Kafka, gRPC, file, pipe, or HTTP via config change.
//!
//! # Usage
//!
//! ```yaml
//! # settings.yaml
//! transport:
//!   output:
//!     type: kafka
//!     kafka:
//!       brokers: ["kafka:9092"]
//! ```
//!
//! ```rust,ignore
//! use scalo::transport::{AnySender, TransportSender};
//!
//! let sender = AnySender::from_config("transport.output").await?;
//! sender.send("events.land", payload).await;
//! ```

#![allow(
    unreachable_patterns,
    reason = "a wildcard arm has no variant left to match in some feature sets"
)]

use std::sync::Arc;

use super::ack::{AckControl, DeadLetterReason, SinkConfirmation};
use super::custom::DynTransportSender;
use super::delivery::DeliveryGuarantee;
use super::error::{TransportError, TransportResult};
use super::finalizer::DeliveryStatus;
use super::traits::{CommitToken, TransportBase, TransportReceiver, TransportSender};
use super::types::{SendResult, TransportType};
use super::work_batch::{Record, WorkBatch};

/// Type-erased transport sender, created by the factory from config.
///
/// Enum dispatch for the built-in backends: `TransportSender` has
/// `impl Future` returns, which prevent `dyn` dispatch. A sender the app
/// writes itself is [`Custom`](Self::Custom), behind the boxed-future
/// [`DynTransportSender`].
#[allow(
    clippy::large_enum_variant,
    reason = "a backend is held inline so a send makes no extra pointer hop; only Custom is small"
)]
#[non_exhaustive]
pub enum AnySender {
    #[cfg(feature = "transport-kafka")]
    Kafka(super::kafka::KafkaTransport),

    #[cfg(feature = "transport-grpc")]
    Grpc(super::grpc::GrpcTransport),

    #[cfg(feature = "transport-memory")]
    Memory(super::memory::MemoryTransport),

    #[cfg(feature = "transport-pipe")]
    Pipe(super::pipe::PipeTransport),

    #[cfg(feature = "transport-file")]
    File(super::file::FileTransport),

    #[cfg(feature = "transport-http")]
    Http(super::http::HttpTransport),

    #[cfg(feature = "transport-syslog")]
    Syslog(super::syslog::SyslogTransport),
    #[cfg(feature = "transport-udp")]
    Udp(super::udp::UdpTransport),
    #[cfg(all(feature = "transport-signed-files", unix))]
    SignedFiles(super::signed_files::SignedFileSender),
    #[cfg(feature = "transport-otlp")]
    Otlp(super::otlp::OtlpTransport),

    /// A sender the app wrote, built by a constructor registered with
    /// [`register_sender`](super::register_sender) or wrapped with
    /// [`AnySender::custom`].
    Custom(Arc<dyn DynTransportSender>),
}

/// Run `$body` with `$t` bound to the active backend, or `$custom` for a
/// custom sender.
macro_rules! each_sender {
    ($sender:expr, $t:ident => $body:expr, $c:ident => $custom:expr) => {
        match $sender {
            #[cfg(feature = "transport-kafka")]
            AnySender::Kafka($t) => $body,
            #[cfg(feature = "transport-grpc")]
            AnySender::Grpc($t) => $body,
            #[cfg(feature = "transport-memory")]
            AnySender::Memory($t) => $body,
            #[cfg(feature = "transport-pipe")]
            AnySender::Pipe($t) => $body,
            #[cfg(feature = "transport-file")]
            AnySender::File($t) => $body,
            #[cfg(feature = "transport-http")]
            AnySender::Http($t) => $body,
            #[cfg(feature = "transport-syslog")]
            AnySender::Syslog($t) => $body,
            #[cfg(feature = "transport-udp")]
            AnySender::Udp($t) => $body,
            #[cfg(all(feature = "transport-signed-files", unix))]
            AnySender::SignedFiles($t) => $body,
            #[cfg(feature = "transport-otlp")]
            AnySender::Otlp($t) => $body,
            AnySender::Custom($c) => $custom,
        }
    };
}

impl TransportBase for AnySender {
    async fn close(&self) -> TransportResult<()> {
        each_sender!(self, t => t.close().await, c => c.dyn_close().await)
    }

    fn is_healthy(&self) -> bool {
        each_sender!(self, t => t.is_healthy(), c => c.dyn_is_healthy())
    }

    fn name(&self) -> &'static str {
        each_sender!(self, t => t.name(), c => c.dyn_name())
    }

    async fn healthcheck(&self) -> TransportResult<()> {
        each_sender!(self, t => t.healthcheck().await, c => c.dyn_healthcheck().await)
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        each_sender!(self, t => t.delivery_guarantee(), c => c.dyn_delivery_guarantee())
    }
}

impl TransportSender for AnySender {
    async fn send(&self, destination: &str, payload: bytes::Bytes) -> SendResult {
        each_sender!(
            self,
            t => t.send(destination, payload).await,
            c => c.dyn_send(destination, payload).await
        )
    }

    /// Forward [`send_record`](TransportSender::send_record) to the active
    /// backend, so one that carries headers keeps them.
    async fn send_record(&self, record: &Record) -> SendResult {
        each_sender!(
            self,
            t => t.send_record(record).await,
            c => c.dyn_send_record(record).await
        )
    }

    /// Forward [`send_batch`](TransportSender::send_batch) to the active
    /// backend. gRPC uses its native single-RPC `RouteBatch` override, OTLP
    /// sends it as one export request unless it is too big, and Kafka queues the whole block
    /// before awaiting any delivery report. HTTP posts each run of records with
    /// the same key as one body, framed as configured. Signed files write the
    /// block as one file, or several when it is too big. Every other backend
    /// uses the trait's per-record default (see the at-least-once
    /// partial-send caveat on the trait method).
    async fn send_batch(&self, records: &[Record]) -> SendResult {
        each_sender!(
            self,
            t => t.send_batch(records).await,
            c => c.dyn_send_batch(records).await
        )
    }

    /// Forward [`send_batch_each`](TransportSender::send_batch_each) to the
    /// active backend, so Kafka keeps its per-record answers from the queued
    /// block and every other backend uses the trait's default.
    async fn send_batch_each(&self, records: &[Record]) -> Vec<SendResult> {
        each_sender!(
            self,
            t => t.send_batch_each(records).await,
            c => c.dyn_send_batch_each(records).await
        )
    }

    /// Forward [`send_batch_by`](TransportSender::send_batch_by), so a backend
    /// that hands the deadline to its own client keeps doing so.
    async fn send_batch_by(
        &self,
        records: &[Record],
        deadline: tokio::time::Instant,
    ) -> SendResult {
        each_sender!(
            self,
            t => t.send_batch_by(records, deadline).await,
            c => c.dyn_send_batch_by(records, deadline).await
        )
    }

    fn confirms_delivery(&self) -> SinkConfirmation {
        each_sender!(self, t => t.confirms_delivery(), c => c.dyn_confirms_delivery())
    }

    fn has_dead_letter_filter(&self) -> bool {
        each_sender!(self, t => t.has_dead_letter_filter(), c => c.dyn_has_dead_letter_filter())
    }

    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        each_sender!(
            self,
            t => t.dead_letter_reason(record),
            c => c.dyn_dead_letter_reason(record)
        )
    }

    fn needs_refresh(&self, cause: &TransportError) -> bool {
        each_sender!(self, t => t.needs_refresh(cause), c => c.dyn_needs_refresh(cause))
    }

    async fn refresh(&self) -> TransportResult<()> {
        each_sender!(self, t => t.refresh().await, c => c.dyn_refresh().await)
    }
}

impl AnySender {
    /// Wrap a sender the app built itself, so it goes where an `AnySender` goes.
    #[must_use]
    pub fn custom<S: TransportSender + 'static>(sender: S) -> Self {
        Self::Custom(Arc::new(sender))
    }

    /// Create a sender from config cascade.
    ///
    /// Reads the transport config from the given key in the config
    /// cascade and creates the appropriate sender.
    ///
    /// # Example config
    ///
    /// ```yaml
    /// transport:
    ///   output:
    ///     type: kafka
    ///     kafka:
    ///       brokers: ["kafka:9092"]
    /// ```
    ///
    /// ```rust,ignore
    /// let sender = AnySender::from_config("transport.output").await?;
    /// ```
    ///
    /// # Errors
    ///
    /// As [`from_transport_config`](Self::from_transport_config), with the
    /// `delivery` refusal naming `<key>.delivery`.
    pub async fn from_config(key: &str) -> TransportResult<Self> {
        #[cfg(feature = "config")]
        let config = read_transport_config(key)?;

        #[cfg(not(feature = "config"))]
        let config = super::TransportConfig::default();

        Self::build(&config, Some(key)).await
    }

    /// Create a sender from an explicit `TransportConfig`.
    ///
    /// # Errors
    ///
    /// [`TransportError::Config`] when the backend's section is missing, the
    /// type is neither built in nor registered, or the sender's
    /// [`DeliveryGuarantee`] is below the config's `delivery`. The backend's
    /// own construction errors otherwise.
    pub async fn from_transport_config(config: &super::TransportConfig) -> TransportResult<Self> {
        Self::build(config, None).await
    }

    /// Build the sender `config` names, then refuse it when its guarantee is
    /// below `config.delivery`. `key` is where the config was read from.
    async fn build(config: &super::TransportConfig, key: Option<&str>) -> TransportResult<Self> {
        // Opening one writes to its directories, so its guarantee comes first.
        #[cfg(all(feature = "transport-signed-files", unix))]
        if config.transport_type == TransportType::SignedFiles {
            let guarantee = super::signed_files::SignedFileSender::GUARANTEE;
            check_delivery(config, "signed-files", guarantee, key)?;
        }
        let sender = Self::construct(config).await?;
        let guarantee = sender.delivery_guarantee();
        if let Err(refused) = check_delivery(config, sender.name(), guarantee, key) {
            if let Err(e) = sender.close().await {
                tracing::warn!(transport = sender.name(), error = %e, "refused transport did not close cleanly");
            }
            return Err(refused);
        }
        tracing::info!(
            transport = sender.name(),
            key = key.unwrap_or(""),
            guarantee = %guarantee,
            delivery = %config.delivery,
            custom = matches!(sender, Self::Custom(_)),
            "transport sender built"
        );
        Ok(sender)
    }

    /// The backend `config.transport_type` names, unchecked.
    async fn construct(config: &super::TransportConfig) -> TransportResult<Self> {
        match &config.transport_type {
            #[cfg(feature = "transport-kafka")]
            TransportType::Kafka => {
                let kafka_config = config
                    .kafka
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("kafka config missing".into()))?;
                let transport = super::kafka::KafkaTransport::sender(kafka_config).await?;
                Ok(Self::Kafka(transport))
            }

            #[cfg(feature = "transport-grpc")]
            TransportType::Grpc => {
                let grpc_config = config
                    .grpc
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("grpc config missing".into()))?;
                let transport = super::grpc::GrpcTransport::new(grpc_config).await?;
                Ok(Self::Grpc(transport))
            }

            #[cfg(feature = "transport-memory")]
            TransportType::Memory => {
                let memory_config = config.memory.clone().unwrap_or_default();
                let transport = super::memory::MemoryTransport::new(&memory_config)?;
                Ok(Self::Memory(transport))
            }

            #[cfg(feature = "transport-pipe")]
            TransportType::Pipe => {
                let pipe_config = config.pipe.clone().unwrap_or_default();
                let transport = super::pipe::PipeTransport::try_new(&pipe_config)?;
                Ok(Self::Pipe(transport))
            }

            #[cfg(feature = "transport-file")]
            TransportType::File => {
                let file_config = config
                    .file
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("file config missing".into()))?;
                let transport = super::file::FileTransport::new(file_config).await?;
                Ok(Self::File(transport))
            }

            #[cfg(feature = "transport-http")]
            TransportType::Http => {
                let http_config = config
                    .http
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("http config missing".into()))?;
                let transport = super::http::HttpTransport::new(http_config).await?;
                Ok(Self::Http(transport))
            }

            #[cfg(feature = "transport-syslog")]
            TransportType::Syslog => {
                let syslog_config = config
                    .syslog
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("syslog config missing".into()))?;
                Ok(Self::Syslog(super::syslog::SyslogTransport::new(
                    syslog_config,
                )?))
            }
            #[cfg(feature = "transport-udp")]
            TransportType::Udp => {
                let udp_config = config
                    .udp
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("udp config missing".into()))?;
                Ok(Self::Udp(super::udp::UdpTransport::new(udp_config)?))
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            TransportType::SignedFiles => {
                let files = config
                    .signed_files
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("signed_files config missing".into()))?;
                let sender = super::signed_files::SignedFileSender::open(files).await?;
                Ok(Self::SignedFiles(sender))
            }
            #[cfg(feature = "transport-otlp")]
            TransportType::Otlp => {
                let otlp_config = config
                    .otlp
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("otlp config missing".into()))?;
                let transport = super::otlp::OtlpTransport::new(otlp_config)?;
                Ok(Self::Otlp(transport))
            }

            TransportType::Custom(name) => {
                let section = config.custom.get(name).cloned();
                super::custom::build_sender(name, section)
                    .await
                    .map(Self::Custom)
            }

            // Built-in types whose feature is off.
            other => Err(TransportError::Config(format!(
                "transport type '{other}' is not available (feature not enabled or not yet implemented)"
            ))),
        }
    }
}

// ---------------------------------------------------------------------------
// AnyToken -- type-erased commit token, one variant per enabled backend.
// ---------------------------------------------------------------------------

/// Type-erased commit token produced by [`AnyReceiver`].
///
/// Wraps each backend's concrete token in a matching variant so
/// `AnyReceiver::commit` routes tokens back to the correct backend with no heap
/// allocation or trait objects. Variant set mirrors the enabled feature flags.
/// `commit` skips tokens whose variant does not match the active backend
/// (defensive -- cannot occur in practice -- tokens come from the same receiver).
///
/// `#[non_exhaustive]`: adding a backend variant is not a breaking change.
/// Downstream `match` on `AnyToken` must include a wildcard arm.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AnyToken {
    #[cfg(feature = "transport-kafka")]
    /// Kafka consumer offset token.
    Kafka(super::kafka::KafkaToken),

    #[cfg(feature = "transport-grpc")]
    /// gRPC no-op sequence token.
    Grpc(super::grpc::GrpcToken),

    #[cfg(feature = "transport-memory")]
    /// In-memory sequence token.
    Memory(super::memory::MemoryToken),

    #[cfg(feature = "transport-pipe")]
    /// Pipe sequence token.
    Pipe(super::pipe::PipeToken),

    #[cfg(feature = "transport-file")]
    /// File byte-offset token.
    File(super::file::FileToken),

    #[cfg(feature = "transport-http")]
    /// HTTP sequence token.
    Http(super::http::HttpToken),

    #[cfg(feature = "transport-syslog")]
    /// Syslog sequence and sender token.
    Syslog(super::syslog::SyslogToken),
    #[cfg(feature = "transport-udp")]
    /// One-way UDP sequence token.
    Udp(super::udp::UdpToken),
    #[cfg(all(feature = "transport-signed-files", unix))]
    /// A signed file's token.
    SignedFiles(super::signed_files::SignedFileToken),
    #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
    /// OTLP sequence and sender token.
    Otlp(super::otlp::OtlpToken),
}

impl std::fmt::Display for AnyToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-file")]
            Self::File(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => std::fmt::Display::fmt(t, f),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => std::fmt::Display::fmt(t, f),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => std::fmt::Display::fmt(t, f),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => std::fmt::Display::fmt(t, f),
            _ => write!(f, "none"),
        }
    }
}

impl CommitToken for AnyToken {}

// ---------------------------------------------------------------------------
// AnyReceiver -- type-erased transport receiver, mirroring AnySender.
// ---------------------------------------------------------------------------

/// Type-erased transport receiver, created by the factory, mirroring
/// [`AnySender`].
///
/// Enum dispatch, not trait objects: [`TransportReceiver`] has `impl Future`
/// returns and an associated `Token` type, both of which prevent `dyn`.
/// [`AnyReceiver::recv`] wraps each backend token in the matching [`AnyToken`]
/// variant; [`AnyReceiver::commit`] forwards the inner tokens to that backend
/// (variant mismatches skipped defensively -- cannot legitimately appear).
#[allow(
    clippy::large_enum_variant,
    reason = "a backend is held inline so a recv makes no extra pointer hop"
)]
#[non_exhaustive]
pub enum AnyReceiver {
    #[cfg(feature = "transport-kafka")]
    Kafka(super::kafka::KafkaTransport),

    #[cfg(feature = "transport-grpc")]
    Grpc(super::grpc::GrpcTransport),

    #[cfg(feature = "transport-memory")]
    Memory(super::memory::MemoryTransport),

    #[cfg(feature = "transport-pipe")]
    Pipe(super::pipe::PipeTransport),

    #[cfg(feature = "transport-file")]
    File(super::file::FileTransport),

    #[cfg(feature = "transport-http")]
    Http(super::http::HttpTransport),

    #[cfg(feature = "transport-syslog")]
    Syslog(super::syslog::SyslogReceiver),
    #[cfg(feature = "transport-udp")]
    Udp(super::udp::UdpReceiver),
    #[cfg(all(feature = "transport-signed-files", unix))]
    SignedFiles(super::signed_files::SignedFileReceiver),
    #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
    Otlp(super::otlp::OtlpReceiver),
}

impl TransportBase for AnyReceiver {
    async fn close(&self) -> TransportResult<()> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.close().await,
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.close().await,
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.close().await,
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.close().await,
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.close().await,
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.close().await,
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.close().await,
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.close().await,
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.close().await,
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.close().await,
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }

    fn is_healthy(&self) -> bool {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.is_healthy(),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.is_healthy(),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.is_healthy(),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.is_healthy(),
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.is_healthy(),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.is_healthy(),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.is_healthy(),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.is_healthy(),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.is_healthy(),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.is_healthy(),
            _ => false,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.name(),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.name(),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.name(),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.name(),
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.name(),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.name(),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.name(),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.name(),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.name(),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.name(),
            _ => "none",
        }
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.delivery_guarantee(),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.delivery_guarantee(),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.delivery_guarantee(),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.delivery_guarantee(),
            _ => DeliveryGuarantee::Acknowledged,
        }
    }

    async fn healthcheck(&self) -> TransportResult<()> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.healthcheck().await,
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.healthcheck().await,
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.healthcheck().await,
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.healthcheck().await,
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.healthcheck().await,
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.healthcheck().await,
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.healthcheck().await,
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.healthcheck().await,
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.healthcheck().await,
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.healthcheck().await,
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }
}

/// Map a backend's `WorkBatch<BackendToken>` into `WorkBatch<AnyToken>` using
/// the provided variant constructor.  Each `commit_tokens` entry is wrapped in
/// the matching [`AnyToken`] variant. `records` and `dlq_entries` move straight
/// through (the record payload `Bytes` is a refcount bump, never a copy).
#[cfg(any(
    feature = "transport-kafka",
    feature = "transport-grpc",
    feature = "transport-memory",
    feature = "transport-pipe",
    feature = "transport-file",
    feature = "transport-http",
    feature = "transport-syslog",
    feature = "transport-udp",
    all(feature = "transport-signed-files", unix),
    all(feature = "transport-otlp", feature = "http-server")
))]
fn wrap_batch<B: CommitToken>(
    batch: WorkBatch<B>,
    wrap_token: impl Fn(B) -> AnyToken,
) -> WorkBatch<AnyToken> {
    let commit_tokens = batch.commit_tokens.into_iter().map(wrap_token).collect();
    WorkBatch::new(batch.records, commit_tokens).with_dlq_entries(batch.dlq_entries)
}

impl TransportReceiver for AnyReceiver {
    type Token = AnyToken;

    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-signed-files", unix),
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<AnyToken>> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Kafka))
            }
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Grpc))
            }
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Memory))
            }
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Pipe))
            }
            #[cfg(feature = "transport-file")]
            Self::File(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::File))
            }
            #[cfg(feature = "transport-http")]
            Self::Http(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Http))
            }
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Syslog))
            }
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Udp))
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::SignedFiles))
            }
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => {
                let batch = t.recv(max).await?;
                Ok(wrap_batch(batch, AnyToken::Otlp))
            }
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }

    /// Forward the byte-aware recv to each inner transport so the governed
    /// driver's byte budget reaches the transport that can honour it (Kafka's
    /// recv-arena). Transports without a byte-aware override fall back to the
    /// trait default (record-bounded `recv`), which is correct for the
    /// one-record-at-a-time channel/stream transports.
    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-signed-files", unix),
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    async fn recv_limited(
        &self,
        limits: super::traits::RecvLimits,
    ) -> TransportResult<WorkBatch<AnyToken>> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Kafka))
            }
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Grpc))
            }
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Memory))
            }
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Pipe))
            }
            #[cfg(feature = "transport-file")]
            Self::File(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::File))
            }
            #[cfg(feature = "transport-http")]
            Self::Http(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Http))
            }
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Syslog))
            }
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Udp))
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::SignedFiles))
            }
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => {
                let batch = t.recv_limited(limits).await?;
                Ok(wrap_batch(batch, AnyToken::Otlp))
            }
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }

    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-signed-files", unix),
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    async fn commit(&self, tokens: &[AnyToken]) -> TransportResult<()> {
        // `match tok { Variant(x) => Some(x), _ => None }` not `if let`: with a
        // single feature enabled AnyToken has one variant, making `if let`
        // irrefutable (error under -D warnings). The wildcard arm is unreachable
        // but legal there. Tokens from a non-matching variant are a programming
        // error (cannot arise from this receiver's recv) -- filtered out
        // defensively, not panicked on.
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Kafka(k) => Some(k.clone()),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Grpc(g) => Some(g.clone()),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Memory(m) => Some(*m),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Pipe(p) => Some(*p),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-file")]
            Self::File(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::File(f) => Some(*f),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-http")]
            Self::Http(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Http(h) => Some(h.clone()),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Syslog(s) => Some(*s),
                    _ => None,
                }))
                .await
            }
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Udp(s) => Some(*s),
                    _ => None,
                }))
                .await
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::SignedFiles(s) => Some(*s),
                    _ => None,
                }))
                .await
            }
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => {
                t.commit(&extract_tokens(tokens, |tok| match tok {
                    AnyToken::Otlp(s) => Some(*s),
                    _ => None,
                }))
                .await
            }
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }

    fn ack_control(&self) -> Option<&dyn AckControl> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.ack_control(),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.ack_control(),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.ack_control(),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.ack_control(),
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.ack_control(),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.ack_control(),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.ack_control(),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.ack_control(),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.ack_control(),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.ack_control(),
            _ => None,
        }
    }

    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-signed-files", unix),
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    async fn release(&self, tokens: &[AnyToken], outcome: DeliveryStatus) -> TransportResult<()> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Kafka(k) => Some(k.clone()),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Grpc(g) => Some(g.clone()),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Memory(m) => Some(*m),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Pipe(p) => Some(*p),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-file")]
            Self::File(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::File(f) => Some(*f),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-http")]
            Self::Http(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Http(h) => Some(h.clone()),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Syslog(s) => Some(*s),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Udp(s) => Some(*s),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::SignedFiles(s) => Some(*s),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => {
                t.release(
                    &extract_tokens(tokens, |tok| match tok {
                        AnyToken::Otlp(s) => Some(*s),
                        _ => None,
                    }),
                    outcome,
                )
                .await
            }
            _ => Err(TransportError::Config(
                "no transport variant enabled".into(),
            )),
        }
    }

    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-signed-files", unix),
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    fn hold_deadline(&self, tokens: &[AnyToken]) -> Option<tokio::time::Instant> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Kafka(k) => Some(k.clone()),
                _ => None,
            })),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Grpc(g) => Some(g.clone()),
                _ => None,
            })),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Memory(m) => Some(*m),
                _ => None,
            })),
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Pipe(p) => Some(*p),
                _ => None,
            })),
            #[cfg(feature = "transport-file")]
            Self::File(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::File(f) => Some(*f),
                _ => None,
            })),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Http(h) => Some(h.clone()),
                _ => None,
            })),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Syslog(s) => Some(*s),
                _ => None,
            })),
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Udp(s) => Some(*s),
                _ => None,
            })),
            #[cfg(all(feature = "transport-signed-files", unix))]
            Self::SignedFiles(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::SignedFiles(s) => Some(*s),
                _ => None,
            })),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => t.hold_deadline(&extract_tokens(tokens, |tok| match tok {
                AnyToken::Otlp(s) => Some(*s),
                _ => None,
            })),
            _ => None,
        }
    }
}

/// The config's `delivery` against the `guarantee` of the sender it names.
fn check_delivery(
    config: &super::TransportConfig,
    transport: &str,
    guarantee: DeliveryGuarantee,
    key: Option<&str>,
) -> TransportResult<()> {
    let checked = config.delivery.check(transport, guarantee, key);
    if let Err(error) = &checked {
        tracing::error!(
            transport,
            key = key.unwrap_or(""),
            guarantee = %guarantee,
            delivery = %config.delivery,
            error = %error,
            "transport refused: its delivery guarantee is below the configured delivery"
        );
    }
    checked
}

/// Read a [`TransportConfig`](super::TransportConfig) from the global cascade
/// under `key`. Shared by the `from_config*` constructors, whose futures hold it
/// boxed because it has every backend's section.
#[cfg(feature = "config")]
fn read_transport_config(key: &str) -> TransportResult<Box<super::TransportConfig>> {
    let cfg = crate::config::try_get()
        .ok_or_else(|| TransportError::Config("config not initialised".into()))?;
    cfg.unmarshal_key::<super::TransportConfig>(key)
        .map(Box::new)
        .map_err(|e| TransportError::Config(format!("failed to read {key}: {e}")))
}

/// [`read_transport_config`] for a receiver. Signed files with acknowledgements
/// off fail here, before the receiver starts to read its folder.
#[cfg(feature = "config")]
fn read_receiver_config(key: &str) -> TransportResult<Box<super::TransportConfig>> {
    let config = read_transport_config(key)?;
    #[cfg(all(feature = "transport-signed-files", unix))]
    if config.transport_type == TransportType::SignedFiles
        && let Some(acknowledgements) = acknowledgements_section(key, "signed_files")?
    {
        super::signed_files::check_acknowledgements(acknowledgements)?;
    }
    Ok(config)
}

/// The `<key>.<type>.acknowledgements` section, `None` when it is absent.
///
/// It sits beside the backend's own section, not inside its config struct.
///
/// # Errors
///
/// A section present but not parseable.
#[cfg(feature = "config")]
#[cfg_attr(
    not(feature = "transport-kafka"),
    allow(
        dead_code,
        reason = "unused in a build with no transport that takes the section"
    )
)]
pub(crate) fn acknowledgements_section(
    key: &str,
    backend: &str,
) -> TransportResult<Option<super::ack::AcknowledgementsConfig>> {
    let Some(cfg) = crate::config::try_get() else {
        return Ok(None);
    };
    let section = format!("{key}.{backend}.acknowledgements");
    if !cfg.contains(&section) {
        return Ok(None);
    }
    cfg.unmarshal_key_registered::<super::ack::AcknowledgementsConfig>(&section)
        .map(Some)
        .map_err(|e| TransportError::Config(format!("failed to read {section}: {e}")))
}

/// A gRPC receive server built from `config`, with its
/// `<key>.grpc.acknowledgements` section, armed before it listens.
#[cfg(all(feature = "config", feature = "transport-grpc"))]
async fn armed_grpc(
    config: &super::TransportConfig,
    key: &str,
    wire: impl FnOnce(super::grpc::GrpcTransportBuilder<'_>) -> super::grpc::GrpcTransportBuilder<'_>,
) -> TransportResult<super::grpc::GrpcTransport> {
    let grpc_config = config
        .grpc
        .as_ref()
        .ok_or_else(|| TransportError::Config("grpc config missing".into()))?;
    let acknowledgements = acknowledgements_section(key, "grpc")?.unwrap_or_default();
    wire(
        super::grpc::GrpcTransport::builder(grpc_config)
            .acknowledgements(acknowledgements)
            .armed(acknowledgements.enabled),
    )
    .start()
    .await
}

/// An HTTP receive server built from `config`, with its
/// `<key>.http.acknowledgements` section, armed before it listens unless `wire`
/// says not.
#[cfg(all(feature = "config", feature = "transport-http"))]
async fn http_receiver(
    config: &super::TransportConfig,
    key: &str,
    wire: impl FnOnce(super::http::HttpTransportBuilder<'_>) -> super::http::HttpTransportBuilder<'_>,
) -> TransportResult<super::http::HttpTransport> {
    let http_config = config
        .http
        .as_ref()
        .ok_or_else(|| TransportError::Config("http config missing".into()))?;
    // Off unless the section is present: without one an HTTP source answers at enqueue.
    let acknowledgements = acknowledgements_section(key, "http")?
        .unwrap_or(super::ack::AcknowledgementsConfig::new(false));
    wire(
        super::http::HttpTransport::builder(http_config)
            .acknowledgements(acknowledgements)
            .armed(acknowledgements.enabled),
    )
    .start()
    .await
}

/// An OTLP receive server built from `config`, with its
/// `<key>.otlp.acknowledgements` section, armed before it listens.
#[cfg(all(
    feature = "config",
    feature = "transport-otlp",
    feature = "http-server"
))]
async fn armed_otlp(
    config: &super::TransportConfig,
    key: &str,
    wire: impl FnOnce(super::otlp::OtlpReceiverBuilder<'_>) -> super::otlp::OtlpReceiverBuilder<'_>,
) -> TransportResult<super::otlp::OtlpReceiver> {
    let acknowledgements = acknowledgements_section(key, "otlp")?.unwrap_or_default();
    let builder = super::otlp::OtlpReceiver::builder(otlp_listen(config)?)
        .acknowledgements(acknowledgements)
        .armed(acknowledgements.enabled);
    Box::pin(wire(builder).start()).await
}

/// Why a section under a memory or pipe source has no effect.
#[cfg(all(
    feature = "config",
    any(
        feature = "transport-memory",
        feature = "transport-pipe",
        feature = "transport-syslog",
        feature = "transport-udp"
    )
))]
const NO_ACKNOWLEDGEMENT_TO_HOLD: &str = "acknowledgements has no effect here: this source has no \
     acknowledgement to hold, so the pipeline reports best effort";

/// Warn, once per process and `backend`, when `<key>.<backend>.acknowledgements`
/// is set on a source that does not hold its acknowledgement.
#[cfg(all(
    feature = "config",
    any(
        feature = "transport-memory",
        feature = "transport-pipe",
        feature = "transport-syslog",
        feature = "transport-udp"
    )
))]
fn warn_acknowledgements_ignored(
    key: &str,
    backend: &str,
    warned: &std::sync::atomic::AtomicBool,
    why: &str,
) {
    let section = format!("{key}.{backend}.acknowledgements");
    if crate::config::try_get().is_some_and(|c| c.contains(&section))
        && !warned.swap(true, std::sync::atomic::Ordering::Relaxed)
    {
        tracing::warn!(section = %section, "{why}");
    }
}

/// Collect the tokens of one `AnyToken` variant from a mixed slice. The
/// per-variant match stays in the caller -- a single-feature build has one
/// variant, making `if let` irrefutable under -D warnings -- so this only
/// folds away the repeated `.collect()`.
#[cfg(any(
    feature = "transport-kafka",
    feature = "transport-grpc",
    feature = "transport-memory",
    feature = "transport-pipe",
    feature = "transport-file",
    feature = "transport-http",
    feature = "transport-syslog",
    feature = "transport-udp",
    all(feature = "transport-signed-files", unix),
    all(feature = "transport-otlp", feature = "http-server")
))]
fn extract_tokens<T>(tokens: &[AnyToken], pick: impl Fn(&AnyToken) -> Option<T>) -> Vec<T> {
    tokens.iter().filter_map(pick).collect()
}

/// The `syslog.listen` section a syslog receiver is built from.
#[cfg(feature = "transport-syslog")]
fn syslog_listen(
    config: &super::TransportConfig,
) -> TransportResult<&super::syslog::SyslogListenConfig> {
    config
        .syslog
        .as_ref()
        .and_then(|syslog| syslog.listen.as_ref())
        .ok_or_else(|| {
            TransportError::Config(
                "syslog listen config missing: set syslog.listen to receive".into(),
            )
        })
}

#[cfg(feature = "transport-udp")]
fn udp_listen(config: &super::TransportConfig) -> TransportResult<&super::udp::UdpListenConfig> {
    config
        .udp
        .as_ref()
        .and_then(|udp| udp.listen.as_ref())
        .ok_or_else(|| {
            TransportError::Config("udp listen config missing: set udp.listen to receive".into())
        })
}
#[cfg(all(feature = "transport-signed-files", unix))]
fn signed_files_listen(
    config: &super::TransportConfig,
) -> TransportResult<&super::signed_files::SignedFilesListenConfig> {
    config
        .signed_files
        .as_ref()
        .and_then(|files| files.listen.as_ref())
        .ok_or_else(|| {
            TransportError::Config(
                "signed_files listen config missing: set signed_files.listen to receive".into(),
            )
        })
}

/// The `otlp.listen` section an OTLP receiver is built from.
#[cfg(all(feature = "transport-otlp", feature = "http-server"))]
fn otlp_listen(config: &super::TransportConfig) -> TransportResult<&super::otlp::OtlpListenConfig> {
    config
        .otlp
        .as_ref()
        .and_then(|otlp| otlp.listen.as_ref())
        .ok_or_else(|| {
            TransportError::Config("otlp listen config missing: set otlp.listen to receive".into())
        })
}

/// What a governed receiver takes beyond its config and its governor
/// (`governor` feature), for
/// [`AnyReceiver::from_transport_config_governed`].
///
/// A gRPC receive server reads `armed`, `acknowledgements` and `memory_guard`.
/// An HTTP or OTLP receive server reads `armed` and `acknowledgements`, and
/// leases no held bytes on a memory guard. Other backends build as
/// [`AnyReceiver::from_transport_config_with_governor`] builds them.
///
/// ```rust,ignore
/// let options = ReceiverOptions::default()
///     .armed(true)
///     .memory_guard(guard);
/// let receiver =
///     AnyReceiver::from_transport_config_governed(&config, &governor, &options).await?;
/// ```
#[cfg(feature = "governor")]
#[derive(Clone, Default)]
#[non_exhaustive]
#[cfg_attr(
    not(feature = "transport-grpc"),
    allow(dead_code, reason = "only a gRPC receive server reads every option")
)]
pub struct ReceiverOptions {
    armed: bool,
    acknowledgements: Option<super::ack::AcknowledgementsConfig>,
    memory_guard: Option<Arc<crate::memory::MemoryGuard>>,
}

#[cfg(feature = "governor")]
impl std::fmt::Debug for ReceiverOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReceiverOptions")
            .field("armed", &self.armed)
            .field("acknowledgements", &self.acknowledgements)
            .field("memory_guard", &self.memory_guard.is_some())
            .finish()
    }
}

#[cfg(feature = "governor")]
impl ReceiverOptions {
    /// Build the receive server armed, so no push is answered before its
    /// records are released. Set it only when the caller releases every token
    /// it takes, through the `BatchEngine` pipeline builder or `SourceAck`:
    /// the factory never arms a receiver on its own. Default off.
    #[must_use]
    pub fn armed(mut self, armed: bool) -> Self {
        self.armed = armed;
        self
    }

    /// The `acknowledgements` section. Unset, each backend keeps its own
    /// default: enabled for gRPC and OTLP, off for HTTP, so an armed HTTP receiver holds
    /// only once this enables it.
    #[must_use]
    pub fn acknowledgements(
        mut self,
        acknowledgements: super::ack::AcknowledgementsConfig,
    ) -> Self {
        self.acknowledgements = Some(acknowledgements);
        self
    }

    /// Lease the bytes of held responses on `guard`, which also sizes the
    /// default held-byte ceiling at a quarter of its limit. Only a gRPC
    /// receive server reads it.
    #[must_use]
    pub fn memory_guard(mut self, guard: Arc<crate::memory::MemoryGuard>) -> Self {
        self.memory_guard = Some(guard);
        self
    }
}

/// A gRPC receive server wired to `governor` and built as `options` say.
#[cfg(all(feature = "governor", feature = "transport-grpc"))]
fn governed_grpc<'a>(
    config: &'a super::grpc::GrpcConfig,
    governor: &crate::SelfRegulationGovernor,
    options: &ReceiverOptions,
) -> super::grpc::GrpcTransportBuilder<'a> {
    let mut builder = super::grpc::GrpcTransport::builder(config)
        .armed(options.armed)
        .pressure(governor.pressure());
    if let Some(acknowledgements) = options.acknowledgements {
        builder = builder.acknowledgements(acknowledgements);
    }
    if let Some(guard) = &options.memory_guard {
        builder = builder.memory_guard(Arc::clone(guard));
    }
    // Off the ladder the server keeps its own default hold.
    if governor.next_hop_deadline().is_some() {
        builder = builder.max_hold(governor.max_hold());
    }
    builder
}

/// An HTTP receive server wired to `governor` and built as `options` say.
#[cfg(all(feature = "governor", feature = "transport-http"))]
fn governed_http<'a>(
    config: &'a super::http::HttpTransportConfig,
    governor: &crate::SelfRegulationGovernor,
    options: &ReceiverOptions,
) -> super::http::HttpTransportBuilder<'a> {
    let mut builder = super::http::HttpTransport::builder(config)
        .armed(options.armed)
        .pressure(governor.pressure());
    if let Some(acknowledgements) = options.acknowledgements {
        builder = builder.acknowledgements(acknowledgements);
    }
    // Off the ladder the server keeps its configured hold.
    if governor.next_hop_deadline().is_some() {
        builder = builder.max_hold(governor.max_hold());
    }
    builder
}

/// An OTLP receive server wired to `governor` and built as `options` say.
#[cfg(all(
    feature = "governor",
    feature = "transport-otlp",
    feature = "http-server"
))]
fn governed_otlp<'a>(
    config: &'a super::otlp::OtlpListenConfig,
    governor: &crate::SelfRegulationGovernor,
    options: &ReceiverOptions,
) -> super::otlp::OtlpReceiverBuilder<'a> {
    let mut builder = super::otlp::OtlpReceiver::builder(config)
        .armed(options.armed)
        .pressure(governor.pressure());
    if let Some(acknowledgements) = options.acknowledgements {
        builder = builder.acknowledgements(acknowledgements);
    }
    // Off the ladder the server keeps its configured hold.
    if governor.next_hop_deadline().is_some() {
        builder = builder.max_hold(governor.max_hold());
    }
    builder
}

impl AnyReceiver {
    /// Create a receiver from the config cascade.
    ///
    /// Reads the transport config from the given key in the config
    /// cascade and creates the appropriate receiver.
    ///
    /// # Example config
    ///
    /// ```yaml
    /// transport:
    ///   input:
    ///     type: kafka
    ///     kafka:
    ///       brokers: ["kafka:9092"]
    ///       group: "my-consumer"
    /// ```
    ///
    /// ```rust,ignore
    /// let receiver = AnyReceiver::from_config("transport.input").await?;
    /// ```
    pub async fn from_config(key: &str) -> TransportResult<Self> {
        #[cfg(feature = "config")]
        {
            let config = read_receiver_config(key)?;
            // `stored_count` needs the section before the build.
            #[cfg(feature = "transport-http")]
            if config.transport_type == TransportType::Http {
                return http_receiver(&config, key, |builder| builder.armed(false))
                    .await
                    .map(Self::Http);
            }
            Self::from_transport_config(&config)
                .await?
                .apply_acknowledgements(key)
        }

        #[cfg(not(feature = "config"))]
        {
            let _ = key;
            Self::from_transport_config(&super::TransportConfig::default()).await
        }
    }

    /// Like [`from_config`](Self::from_config), for a caller that releases
    /// every token it takes (the `BatchEngine` pipeline builder or
    /// `SourceAck`): the source is armed before it can take a record.
    ///
    /// A gRPC, HTTP or OTLP receive server is built armed, before it listens, so no
    /// push is answered at enqueue in the gap before the caller's own `arm`.
    /// Other sources are armed straight after construction, before any
    /// `recv`. A source with `acknowledgements.enabled: false` is left
    /// unarmed.
    ///
    /// # Errors
    ///
    /// Same as [`from_config`](Self::from_config).
    #[cfg(feature = "config")]
    pub async fn from_config_armed(key: &str) -> TransportResult<Self> {
        let config = read_receiver_config(key)?;
        #[cfg(feature = "transport-grpc")]
        if config.transport_type == TransportType::Grpc {
            return armed_grpc(&config, key, |builder| builder)
                .await
                .map(Self::Grpc);
        }
        #[cfg(feature = "transport-http")]
        if config.transport_type == TransportType::Http {
            return http_receiver(&config, key, |builder| builder)
                .await
                .map(Self::Http);
        }
        #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
        if config.transport_type == TransportType::Otlp {
            return armed_otlp(&config, key, |builder| builder)
                .await
                .map(Self::Otlp);
        }
        Ok(Self::from_transport_config(&config)
            .await?
            .apply_acknowledgements(key)?
            .armed())
    }

    /// The governed sibling of [`from_config_armed`](Self::from_config_armed)
    /// (`governor` feature): wired to `governor` as
    /// [`from_config_with_governor`](Self::from_config_with_governor) wires it.
    ///
    /// # Errors
    ///
    /// Same as [`from_config`](Self::from_config).
    #[cfg(all(feature = "config", feature = "governor"))]
    pub async fn from_config_with_governor_armed(
        key: &str,
        governor: &crate::SelfRegulationGovernor,
    ) -> TransportResult<Self> {
        let config = read_receiver_config(key)?;
        #[cfg(feature = "transport-grpc")]
        if config.transport_type == TransportType::Grpc {
            return armed_grpc(&config, key, |builder| {
                let builder = builder.pressure(governor.pressure());
                match governor.next_hop_deadline() {
                    Some(_) => builder.max_hold(governor.max_hold()),
                    None => builder,
                }
            })
            .await
            .map(Self::Grpc);
        }
        #[cfg(feature = "transport-http")]
        if config.transport_type == TransportType::Http {
            return http_receiver(&config, key, |builder| {
                let builder = builder.pressure(governor.pressure());
                match governor.next_hop_deadline() {
                    Some(_) => builder.max_hold(governor.max_hold()),
                    None => builder,
                }
            })
            .await
            .map(Self::Http);
        }
        #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
        if config.transport_type == TransportType::Otlp {
            return armed_otlp(&config, key, |builder| {
                let builder = builder.pressure(governor.pressure());
                match governor.next_hop_deadline() {
                    Some(_) => builder.max_hold(governor.max_hold()),
                    None => builder,
                }
            })
            .await
            .map(Self::Otlp);
        }
        Ok(Self::from_transport_config_with_governor(&config, governor)
            .await?
            .apply_acknowledgements(key)?
            .armed())
    }

    /// Records past a Kafka receiver's read position, summed over its assigned
    /// partitions (`KafkaTransport::total_position_lag`), or `None` for a
    /// backend with no partitions.
    #[must_use]
    pub fn position_lag(&self) -> Option<i64> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => Some(t.total_position_lag()),
            _ => None,
        }
    }

    /// Arm a source whose acknowledgements are on.
    #[cfg(feature = "config")]
    fn armed(self) -> Self {
        if let Some(control) = self.ack_control().filter(|c| c.enabled()) {
            control.arm();
        }
        self
    }

    /// Apply the `<key>.<type>.acknowledgements` section to a Kafka, gRPC,
    /// HTTP, file or OTLP source, and warn once per backend when one sits under a
    /// memory, pipe, syslog or UDP source, which has none to hold.
    #[cfg(feature = "config")]
    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-memory",
            feature = "transport-pipe",
            feature = "transport-file",
            feature = "transport-http",
            feature = "transport-syslog",
            feature = "transport-udp",
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(unused_variables, reason = "read only when a transport feature is on")
    )]
    #[cfg_attr(
        not(any(
            feature = "transport-kafka",
            feature = "transport-grpc",
            feature = "transport-http",
            feature = "transport-file",
            all(feature = "transport-otlp", feature = "http-server")
        )),
        allow(
            clippy::unnecessary_wraps,
            reason = "only the Kafka, gRPC, HTTP, file and OTLP arms can fail"
        )
    )]
    fn apply_acknowledgements(self, key: &str) -> TransportResult<Self> {
        match self {
            #[cfg(feature = "transport-kafka")]
            Self::Kafka(t) => Ok(match acknowledgements_section(key, "kafka")? {
                Some(acks) => Self::Kafka(t.with_acknowledgements(acks)),
                None => Self::Kafka(t),
            }),
            #[cfg(feature = "transport-grpc")]
            Self::Grpc(t) => Ok(match acknowledgements_section(key, "grpc")? {
                Some(acks) => Self::Grpc(t.with_acknowledgements(acks)),
                None => Self::Grpc(t),
            }),
            #[cfg(feature = "transport-memory")]
            Self::Memory(t) => {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                warn_acknowledgements_ignored(key, "memory", &WARNED, NO_ACKNOWLEDGEMENT_TO_HOLD);
                Ok(Self::Memory(t))
            }
            #[cfg(feature = "transport-pipe")]
            Self::Pipe(t) => {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                warn_acknowledgements_ignored(key, "pipe", &WARNED, NO_ACKNOWLEDGEMENT_TO_HOLD);
                Ok(Self::Pipe(t))
            }
            // Without a section a file source saves the highest offset released.
            #[cfg(feature = "transport-file")]
            Self::File(t) => Ok(match acknowledgements_section(key, "file")? {
                Some(acks) => Self::File(t.with_acknowledgements(acks)),
                None => Self::File(t),
            }),
            #[cfg(feature = "transport-http")]
            Self::Http(t) => Ok(match acknowledgements_section(key, "http")? {
                Some(acks) => Self::Http(t.with_acknowledgements(acks)),
                None => Self::Http(t),
            }),
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            Self::Otlp(t) => Ok(match acknowledgements_section(key, "otlp")? {
                Some(acks) => Self::Otlp(t.with_acknowledgements(acks)?),
                None => Self::Otlp(t),
            }),
            #[cfg(feature = "transport-syslog")]
            Self::Syslog(t) => {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                warn_acknowledgements_ignored(key, "syslog", &WARNED, NO_ACKNOWLEDGEMENT_TO_HOLD);
                Ok(Self::Syslog(t))
            }
            #[cfg(feature = "transport-udp")]
            Self::Udp(t) => {
                static WARNED: std::sync::atomic::AtomicBool =
                    std::sync::atomic::AtomicBool::new(false);
                warn_acknowledgements_ignored(key, "udp", &WARNED, NO_ACKNOWLEDGEMENT_TO_HOLD);
                Ok(Self::Udp(t))
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            // `read_receiver_config` has checked the section.
            Self::SignedFiles(t) => Ok(Self::SignedFiles(t)),
        }
    }

    /// Create a receiver from an explicit `TransportConfig`.
    pub async fn from_transport_config(config: &super::TransportConfig) -> TransportResult<Self> {
        match &config.transport_type {
            #[cfg(feature = "transport-kafka")]
            TransportType::Kafka => {
                let kafka_config = config
                    .kafka
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("kafka config missing".into()))?;
                let transport = super::kafka::KafkaTransport::receiver(kafka_config).await?;
                Ok(Self::Kafka(transport))
            }

            #[cfg(feature = "transport-grpc")]
            TransportType::Grpc => {
                let grpc_config = config
                    .grpc
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("grpc config missing".into()))?;
                let transport = super::grpc::GrpcTransport::new(grpc_config).await?;
                Ok(Self::Grpc(transport))
            }

            #[cfg(feature = "transport-memory")]
            TransportType::Memory => {
                let memory_config = config.memory.clone().unwrap_or_default();
                let transport = super::memory::MemoryTransport::new(&memory_config)?;
                Ok(Self::Memory(transport))
            }

            #[cfg(feature = "transport-pipe")]
            TransportType::Pipe => {
                let pipe_config = config.pipe.clone().unwrap_or_default();
                let transport = super::pipe::PipeTransport::try_new(&pipe_config)?;
                Ok(Self::Pipe(transport))
            }

            #[cfg(feature = "transport-file")]
            TransportType::File => {
                let file_config = config
                    .file
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("file config missing".into()))?;
                let transport = super::file::FileTransport::new(file_config).await?;
                Ok(Self::File(transport))
            }

            #[cfg(feature = "transport-http")]
            TransportType::Http => {
                let http_config = config
                    .http
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("http config missing".into()))?;
                let transport = super::http::HttpTransport::new(http_config).await?;
                Ok(Self::Http(transport))
            }

            TransportType::Custom(name) => Err(TransportError::Config(format!(
                "transport type '{name}' is a custom type, and custom transports send only: \
                 use a built-in type to receive"
            ))),

            #[cfg(feature = "transport-syslog")]
            TransportType::Syslog => {
                let transport = super::syslog::SyslogReceiver::new(syslog_listen(config)?).await?;
                Ok(Self::Syslog(transport))
            }
            #[cfg(feature = "transport-udp")]
            TransportType::Udp => {
                let transport = super::udp::UdpReceiver::new(udp_listen(config)?)?;
                Ok(Self::Udp(transport))
            }
            #[cfg(all(feature = "transport-signed-files", unix))]
            TransportType::SignedFiles => {
                let listen = signed_files_listen(config)?;
                let receiver = super::signed_files::SignedFileReceiver::open(listen).await?;
                Ok(Self::SignedFiles(receiver))
            }
            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            TransportType::Otlp => {
                let transport =
                    Box::pin(super::otlp::OtlpReceiver::new(otlp_listen(config)?)).await?;
                Ok(Self::Otlp(transport))
            }
            #[cfg(all(feature = "transport-otlp", not(feature = "http-server")))]
            TransportType::Otlp => Err(TransportError::Config(
                "transport type 'otlp' needs the `http-server` feature to receive".into(),
            )),

            // Built-in types whose feature is off.
            other => Err(TransportError::Config(format!(
                "transport type '{other}' is not available (feature not enabled or not yet implemented)"
            ))),
        }
    }

    /// Create a governed receiver from the config cascade (`governor` feature).
    ///
    /// Identical to [`from_config`](Self::from_config) but threads the supplied
    /// [`SelfRegulationGovernor`](crate::SelfRegulationGovernor)'s pressure into
    /// the inbound brake of every backend that can honour it -- the Kafka
    /// pause-partitions gate and the HTTP/gRPC 503/`unavailable` shed -- so a
    /// factory-built receiver actually engages the default-on governor instead
    /// of silently dropping the inbound brake.
    ///
    /// Construction order: the `governor` (and its pressure) is built by the
    /// runtime BEFORE this call, so the pressure latch already exists and is
    /// merely cloned (cheap `Arc` bump) into each transport here.
    ///
    /// # Errors
    ///
    /// Same as [`from_config`](Self::from_config).
    #[cfg(feature = "governor")]
    pub async fn from_config_with_governor(
        key: &str,
        governor: &crate::SelfRegulationGovernor,
    ) -> TransportResult<Self> {
        #[cfg(feature = "config")]
        {
            let config = read_receiver_config(key)?;
            #[cfg_attr(
                not(feature = "transport-http"),
                allow(unused_mut, reason = "only HTTP sets one before the build")
            )]
            let mut options = ReceiverOptions::default();
            // `stored_count` needs the section before the build.
            #[cfg(feature = "transport-http")]
            if config.transport_type == TransportType::Http {
                options.acknowledgements = acknowledgements_section(key, "http")?;
            }
            Self::from_transport_config_governed(&config, governor, &options)
                .await?
                .apply_acknowledgements(key)
        }

        #[cfg(not(feature = "config"))]
        {
            let _ = key;
            Self::from_transport_config_with_governor(&super::TransportConfig::default(), governor)
                .await
        }
    }

    /// Create a governed receiver from an explicit `TransportConfig`
    /// (`governor` feature).
    ///
    /// The governor-aware sibling of [`from_transport_config`](Self::from_transport_config).
    /// Backends that own an inbound brake are wired to the governor's shared
    /// pressure:
    ///
    /// - **Kafka** (`transport-kafka` feature): the consumer's assigned partitions
    ///   are paused/resumed via `attach_kafka_gate` on
    ///   [`SelfRegulationGovernor`](crate::SelfRegulationGovernor) (the full
    ///   `gate_actuator -> InboundGate -> with_inbound_gate` dance).
    /// - **HTTP / gRPC / OTLP**: the embedded receive server is built with
    ///   the governor's pressure, so it sheds with 503 /
    ///   `Status::unavailable` while the pressure latch holds.
    /// - **Syslog**: the receiver is built with
    ///   `with_pressure(Some(governor.pressure()))`, so its TCP and TLS
    ///   listeners stop reading and its UDP listener drops datagrams while the
    ///   latch holds.
    /// - **UDP**: built with `with_pressure` as well, so a message that begins
    ///   while the latch holds is lost, and counted.
    ///
    /// Backends with no inbound brake the governor works (memory, pipe, file,
    /// signed files)
    /// construct exactly as in
    /// [`from_transport_config`](Self::from_transport_config). The byte-budget
    /// lever reaches them through the governed driver.
    ///
    /// # Errors
    ///
    /// Same as [`from_transport_config`](Self::from_transport_config).
    #[cfg(feature = "governor")]
    pub async fn from_transport_config_with_governor(
        config: &super::TransportConfig,
        governor: &crate::SelfRegulationGovernor,
    ) -> TransportResult<Self> {
        Self::from_transport_config_governed(config, governor, &ReceiverOptions::default()).await
    }

    /// Create a governed receiver from an explicit `TransportConfig`, built as
    /// `options` say (`governor` feature).
    ///
    /// As [`from_transport_config_with_governor`](Self::from_transport_config_with_governor),
    /// which is this with [`ReceiverOptions::default`]. A gRPC, HTTP or OTLP
    /// receive server is built through its transport's `builder` with the
    /// options, so it listens already armed when `options` say so. With
    /// `self_regulation.hop_depth` set its held responses are bounded at the
    /// governor's
    /// [`max_hold`](crate::SelfRegulationGovernor::max_hold), and the app gives
    /// the next hop
    /// [`next_hop_deadline`](crate::SelfRegulationGovernor::next_hop_deadline).
    ///
    /// # Errors
    ///
    /// Same as [`from_transport_config`](Self::from_transport_config).
    #[cfg(feature = "governor")]
    pub async fn from_transport_config_governed(
        config: &super::TransportConfig,
        #[cfg_attr(
            not(any(
                feature = "transport-kafka",
                feature = "transport-grpc",
                feature = "transport-http",
                feature = "transport-syslog",
                feature = "transport-udp",
                all(feature = "transport-otlp", feature = "http-server")
            )),
            allow(unused_variables, reason = "no transport that reads it is built")
        )]
        governor: &crate::SelfRegulationGovernor,
        #[cfg_attr(
            not(any(
                feature = "transport-grpc",
                feature = "transport-http",
                all(feature = "transport-otlp", feature = "http-server")
            )),
            allow(unused_variables, reason = "no transport that reads it is built")
        )]
        options: &ReceiverOptions,
    ) -> TransportResult<Self> {
        match &config.transport_type {
            #[cfg(feature = "transport-kafka")]
            TransportType::Kafka => {
                let kafka_config = config
                    .kafka
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("kafka config missing".into()))?;
                let transport = super::kafka::KafkaTransport::receiver(kafka_config).await?;
                // Attach the inbound gate over the governor's shared pressure:
                // pauses assigned partitions while the latch holds (member stays
                // in the group -- no rebalance).
                let transport = governor.attach_kafka_gate(transport);
                Ok(Self::Kafka(transport))
            }

            #[cfg(feature = "transport-grpc")]
            TransportType::Grpc => {
                let grpc_config = config
                    .grpc
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("grpc config missing".into()))?;
                let transport = governed_grpc(grpc_config, governor, options)
                    .start()
                    .await?;
                Ok(Self::Grpc(transport))
            }

            #[cfg(feature = "transport-http")]
            TransportType::Http => {
                let http_config = config
                    .http
                    .as_ref()
                    .ok_or_else(|| TransportError::Config("http config missing".into()))?;
                let transport = governed_http(http_config, governor, options)
                    .start()
                    .await?;
                Ok(Self::Http(transport))
            }

            #[cfg(feature = "transport-syslog")]
            TransportType::Syslog => {
                let transport = super::syslog::SyslogReceiver::with_pressure(
                    syslog_listen(config)?,
                    Some(governor.pressure()),
                )
                .await?;
                Ok(Self::Syslog(transport))
            }
            #[cfg(feature = "transport-udp")]
            TransportType::Udp => {
                let transport = super::udp::UdpReceiver::with_pressure(
                    udp_listen(config)?,
                    Some(governor.pressure()),
                )?;
                Ok(Self::Udp(transport))
            }

            #[cfg(all(feature = "transport-otlp", feature = "http-server"))]
            TransportType::Otlp => {
                let builder = governed_otlp(otlp_listen(config)?, governor, options);
                let transport = Box::pin(builder.start()).await?;
                Ok(Self::Otlp(transport))
            }

            // No inbound brake, so built as without a governor. The byte budget reaches
            // these through the governed driver. A transport that isn't built in gets its
            // error here too.
            _ => Self::from_transport_config(config).await,
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(all(test, feature = "transport-memory"))]
mod tests {
    use super::*;
    use crate::transport::memory::{MemoryConfig, MemoryTransport};
    use crate::transport::traits::TransportReceiver;

    /// Every built-in sender says whether its `filters_out` has a `dlq` rule, by
    /// itself and as a route.
    #[cfg(feature = "transport-all")]
    #[tokio::test]
    async fn every_sender_says_whether_it_has_a_dead_letter_filter() {
        use serde_json::json;
        crate::tls::install_default_provider();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("out.ndjson");
        for (name, section) in [
            ("memory", json!({})),
            ("file", json!({"path": path})),
            ("pipe", json!({})),
            ("http", json!({"endpoint": "http://127.0.0.1:1"})),
            ("grpc", json!({"endpoint": "http://127.0.0.1:1"})),
            ("otlp", json!({"endpoint": "http://127.0.0.1:1"})),
            ("syslog", json!({"address": "127.0.0.1:1"})),
            ("udp", json!({"address": "127.0.0.1:1"})),
            ("kafka", json!({"brokers": ["127.0.0.1:1"]})),
            #[cfg(unix)]
            (
                "signed-files",
                crate::transport::signed_files::sender_section(dir.path()),
            ),
        ] {
            for (action, has_one) in [("dlq", true), ("drop", false)] {
                let mut section = section.clone();
                section["filters_out"] = json!([{"expression": "has(dead)", "action": action}]);
                let key = name.replace('-', "_");
                let config = json!({"type": name, "delivery": "none", key: section});
                let config = serde_json::from_value(config).unwrap();
                let sender = AnySender::from_transport_config(&config).await;
                let sender = sender.unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(sender.has_dead_letter_filter(), has_one, "{name} {action}");
                let routes = std::collections::HashMap::from([("a".into(), sender)]);
                let by_key = crate::transport::RoutedSender::new(routes, None);
                assert_eq!(by_key.has_dead_letter_filter(), has_one, "routed {name}");
                // The next one opens the same directory.
                let _ = by_key.close().await;
            }
        }
    }

    /// End-to-end round-trip: inject a message, recv via `AnyReceiver`,
    /// assert token wrapping, then commit and verify the memory transport's
    /// committed sequence advances.
    ///
    /// This exercises the full token wrap + commit re-dispatch path.
    #[tokio::test]
    async fn any_receiver_memory_recv_commit_round_trip() {
        // Build the underlying transport and inject a message.
        let inner = MemoryTransport::new(&MemoryConfig::default())
            .expect("memory transport must construct with default config");
        inner
            .inject(Some("events.test"), b"hello from AnyReceiver".to_vec())
            .await
            .expect("inject must succeed");

        // Wrap in AnyReceiver.
        let receiver = AnyReceiver::Memory(inner);

        assert_eq!(receiver.name(), "memory");
        assert!(receiver.is_healthy());

        // Recv via AnyReceiver -- must yield a WorkBatch<AnyToken>.
        let batch = receiver.recv(10).await.expect("recv must succeed");
        assert_eq!(batch.records.len(), 1, "expected exactly one record");
        assert_eq!(batch.commit_tokens.len(), 1, "expected one commit token");
        assert!(batch.dlq_entries.is_empty(), "no DLQ entries expected");

        let record = &batch.records[0];
        assert_eq!(record.payload.as_ref(), b"hello from AnyReceiver");
        assert_eq!(record.key.as_deref(), Some("events.test"));

        // Token must be wrapped in the Memory variant.
        let token = &batch.commit_tokens[0];
        std::assert_matches!(
            token,
            AnyToken::Memory(_),
            "token variant must be AnyToken::Memory, got {token}"
        );

        // Display delegates to the inner MemoryToken (format: "memory:<seq>").
        let display = token.to_string();
        assert!(
            display.starts_with("memory:"),
            "Display must delegate to MemoryToken, got {display}"
        );

        // Commit the AnyToken slice -- routes back to the MemoryTransport.
        let tokens: Vec<AnyToken> = batch.commit_tokens;
        // Irrefutable when transport-memory is the only variant compiled in,
        // refutable when other transports are enabled -- allow either.
        #[allow(
            irrefutable_let_patterns,
            reason = "one transport feature on its own leaves one variant"
        )]
        let seq_before = if let AnyReceiver::Memory(ref t) = receiver {
            t.committed_sequence()
        } else {
            panic!("must be Memory variant");
        };

        receiver.commit(&tokens).await.expect("commit must succeed");

        // The memory transport tracks the max committed seq. It must have advanced.
        #[allow(
            irrefutable_let_patterns,
            reason = "one transport feature on its own leaves one variant"
        )]
        if let AnyReceiver::Memory(ref t) = receiver {
            let seq_after = t.committed_sequence();
            assert!(
                seq_after > seq_before || seq_after == 0,
                "committed_sequence must advance after commit (before={seq_before}, after={seq_after})"
            );
        }
    }

    /// Tokens from the wrong variant are silently ignored by commit --
    /// commit must succeed without error even if no tokens match.
    #[tokio::test]
    async fn any_receiver_commit_ignores_mismatched_variants() {
        let inner = MemoryTransport::new(&MemoryConfig::default())
            .expect("memory transport must construct with default config");
        let receiver = AnyReceiver::Memory(inner);

        // A Pipe token delivered to a Memory receiver -- must not panic or error.
        #[cfg(feature = "transport-pipe")]
        {
            let alien_token = AnyToken::Pipe(crate::transport::pipe::PipeToken { seq: 99 });
            receiver
                .commit(&[alien_token])
                .await
                .expect("commit with mismatched variant must succeed without error");
        }

        // Zero tokens -- always a no-op.
        receiver
            .commit(&[])
            .await
            .expect("commit with empty slice must succeed");
    }

    /// Only a Kafka receiver has a position lag, and one with nothing assigned
    /// reads `Some(0)` rather than `None`.
    #[tokio::test]
    async fn position_lag_is_some_for_kafka_and_none_for_the_rest() {
        let memory = MemoryTransport::new(&MemoryConfig::default())
            .expect("memory transport must construct with default config");
        #[cfg_attr(
            not(feature = "transport-kafka"),
            allow(unused_mut, reason = "changed only with the `transport-kafka` feature")
        )]
        let mut cases: Vec<(&str, AnyReceiver, Option<i64>)> =
            vec![("a memory receiver", AnyReceiver::Memory(memory), None)];
        #[cfg(feature = "transport-kafka")]
        {
            let kafka = crate::transport::kafka::KafkaConfig::for_testing(
                "localhost:9092",
                "position-lag-test",
                Vec::new(),
            );
            let receiver = crate::transport::kafka::KafkaTransport::receiver(&kafka)
                .await
                .expect("a Kafka receiver builds broker-free");
            cases.push((
                "a Kafka receiver with nothing assigned",
                AnyReceiver::Kafka(receiver),
                Some(0),
            ));
        }
        for (name, receiver, want) in cases {
            assert_eq!(receiver.position_lag(), want, "{name}");
        }
    }
}

// ---------------------------------------------------------------------------
// Governor-aware factory tests.
//
// Prove `*_with_governor` actually threads the governor's inbound brake into
// the backends that own one, and that the non-governor path is unchanged.
// ---------------------------------------------------------------------------

#[cfg(all(test, feature = "governor"))]
mod governor_tests {
    #[cfg(any(
        feature = "transport-kafka",
        feature = "transport-grpc",
        all(feature = "transport-http", feature = "http-server"),
        all(
            feature = "transport-otlp",
            feature = "http-server",
            feature = "metrics"
        ),
        feature = "transport-memory",
        feature = "transport-syslog",
        feature = "transport-udp"
    ))]
    use super::*;

    /// Build a [`SelfRegulationGovernor`] whose single HARD memory source is
    /// pinned ABOVE / BELOW `pause_above` (default 0.80) by sizing the guard.
    #[cfg(any(
        feature = "transport-kafka",
        feature = "transport-grpc",
        all(feature = "transport-http", feature = "http-server"),
        all(
            feature = "transport-otlp",
            feature = "http-server",
            feature = "metrics"
        ),
        feature = "transport-memory",
        feature = "transport-syslog",
        feature = "transport-udp"
    ))]
    fn governor(pinned_high: bool) -> crate::SelfRegulationGovernor {
        governor_with(pinned_high, crate::SelfRegulationConfig::default())
    }

    /// [`governor`] built from `config`.
    #[cfg(any(
        feature = "transport-kafka",
        feature = "transport-grpc",
        all(feature = "transport-http", feature = "http-server"),
        all(
            feature = "transport-otlp",
            feature = "http-server",
            feature = "metrics"
        ),
        feature = "transport-memory",
        feature = "transport-syslog",
        feature = "transport-udp"
    ))]
    fn governor_with(
        pinned_high: bool,
        config: crate::SelfRegulationConfig,
    ) -> crate::SelfRegulationGovernor {
        use crate::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
        // Pinned to the reservation counter so `pinned_high` is what decides
        // the pressure, not the host's own memory usage.
        let guard = std::sync::Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1000,
                pressure_threshold: 0.80,
                ..Default::default()
            },
            UsageSource::Reservations,
        ));
        if pinned_high {
            guard.add_bytes(950); // 95% -> well above pause_above
        } else {
            guard.add_bytes(10); // 1% -> well below resume_below
        }
        config.build(guard).expect("governor enabled by default")
    }

    /// A factory-built Kafka receiver MUST carry an inbound gate when a governor
    /// is supplied. Broker-free: `KafkaTransport::receiver` lazily connects and an
    /// empty topic list means no subscribe/poll happens at construction.
    #[cfg(feature = "transport-kafka")]
    #[tokio::test]
    async fn kafka_governed_receiver_has_inbound_gate() {
        let kafka = crate::transport::kafka::KafkaConfig::for_testing(
            "localhost:9092",
            "phase6-test",
            Vec::new(), // no topics -> no subscribe -> broker-free build
        );
        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Kafka,
            kafka: Some(kafka),
            ..Default::default()
        };

        let gov = governor(false);
        let receiver = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
            .await
            .expect("governed kafka receiver must construct broker-free");

        match receiver {
            AnyReceiver::Kafka(ref t) => assert!(
                t.has_inbound_gate(),
                "factory-built Kafka receiver must have the governor's inbound gate attached"
            ),
            _ => panic!("expected Kafka variant"),
        }

        // The constructor with no governor must NOT attach a gate.
        let plain = AnyReceiver::from_transport_config(&cfg)
            .await
            .expect("plain kafka receiver must construct broker-free");
        match plain {
            AnyReceiver::Kafka(ref t) => assert!(
                !t.has_inbound_gate(),
                "non-governor constructor must leave the inbound gate unattached"
            ),
            _ => panic!("expected Kafka variant"),
        }
    }

    /// A factory-built gRPC receiver MUST reject under pressure (governor pinned
    /// HIGH) with `Status::unavailable`, surfaced to the client as backpressure.
    #[cfg(feature = "transport-grpc")]
    #[tokio::test]
    async fn grpc_governed_receiver_sheds_under_pressure() {
        use crate::transport::traits::{TransportBase, TransportSender};
        use crate::transport::types::SendResult;

        let server_cfg = crate::transport::grpc::GrpcConfig::server("127.0.0.1:0");
        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Grpc,
            grpc: Some(server_cfg),
            ..Default::default()
        };

        let gov = governor(true);
        assert!(
            gov.pressure().should_hold(),
            "pinned-high governor must hold"
        );

        let server = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
            .await
            .expect("governed grpc receiver must construct");
        #[allow(
            irrefutable_let_patterns,
            reason = "one transport feature on its own leaves one variant"
        )]
        let addr = if let AnyReceiver::Grpc(ref grpc) = server {
            grpc.local_addr().expect("receiver bound")
        } else {
            panic!("must be Grpc variant");
        };

        let client = crate::transport::grpc::GrpcTransport::new(
            &crate::transport::grpc::GrpcConfig::client(&format!("http://{addr}")),
        )
        .await
        .expect("grpc client");
        let result = client
            .send("events", bytes::Bytes::from_static(b"{\"x\":1}"))
            .await;
        std::assert_matches!(
            result,
            SendResult::Backpressured,
            "push under pressure must surface as backpressure, got {result:?}"
        );

        client.close().await.unwrap();
        server.close().await.unwrap();
    }

    /// A gRPC receiver the factory builds armed holds a push until its records
    /// are released, leasing the held bytes on the memory guard, and one built
    /// with the default options answers at enqueue.
    #[cfg(feature = "transport-grpc")]
    #[tokio::test]
    async fn grpc_governed_receiver_built_armed_holds_a_push() {
        use crate::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::traits::{TransportBase, TransportReceiver, TransportSender};
        use crate::transport::types::SendResult;
        use std::time::Duration;

        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Grpc,
            grpc: Some(GrpcConfig::server("127.0.0.1:0")),
            ..Default::default()
        };
        let gov = governor(false);

        for (armed, held) in [(true, true), (false, false)] {
            let guard = std::sync::Arc::new(MemoryGuard::with_usage_source(
                MemoryGuardConfig {
                    limit_bytes: 1 << 20,
                    ..Default::default()
                },
                UsageSource::Reservations,
            ));
            let options = ReceiverOptions::default()
                .armed(armed)
                .memory_guard(std::sync::Arc::clone(&guard));
            let server = AnyReceiver::from_transport_config_governed(&cfg, &gov, &options)
                .await
                .expect("governed grpc receiver must construct");
            assert_eq!(
                server.ack_control().expect("grpc holds acks").is_armed(),
                armed
            );
            #[allow(
                irrefutable_let_patterns,
                reason = "one transport feature on its own leaves one variant"
            )]
            let addr = if let AnyReceiver::Grpc(ref grpc) = server {
                grpc.local_addr().expect("receiver bound")
            } else {
                panic!("must be Grpc variant");
            };
            let client = std::sync::Arc::new(
                GrpcTransport::new(&GrpcConfig::client(&format!("http://{addr}")))
                    .await
                    .expect("grpc client"),
            );
            let sending = tokio::spawn({
                let client = std::sync::Arc::clone(&client);
                async move {
                    client
                        .send("events", bytes::Bytes::from_static(b"{\"x\":1}"))
                        .await
                }
            });

            let batch = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    let batch = server.recv(1).await.expect("recv");
                    if !batch.records.is_empty() {
                        break batch;
                    }
                }
            })
            .await
            .expect("the push reached the queue");
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(sending.is_finished(), !held, "armed: {armed}");

            if held {
                assert!(guard.reserved_bytes() > 0, "held bytes are leased");
                server
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .expect("release");
            }
            let result = tokio::time::timeout(Duration::from_secs(1), sending)
                .await
                .expect("answered")
                .expect("send task");
            std::assert_matches!(result, SendResult::Ok, "armed: {armed}, got {result:?}");
            assert_eq!(guard.reserved_bytes(), 0, "the lease ends with the answer");

            client.close().await.expect("client close");
            server.close().await.expect("server close");
        }
    }

    /// The builder the factory wires carries `armed` and a hold of the
    /// governor's `hop_depth` rung, and keeps the server's default 25 s hold
    /// with no depth.
    #[cfg(feature = "transport-grpc")]
    #[test]
    fn governed_grpc_builder_carries_the_hold_of_its_rung() {
        let config = crate::transport::grpc::GrpcConfig::server("127.0.0.1:0");
        let options = ReceiverOptions::default().armed(true);
        for (hop_depth, hold) in [(None, "25s"), (Some(1), "18s"), (Some(3), "9s")] {
            let gov = governor_with(
                false,
                crate::SelfRegulationConfig {
                    hop_depth,
                    ..Default::default()
                },
            );
            let builder = format!("{:?}", governed_grpc(&config, &gov, &options));
            assert!(
                builder.contains(&format!("max_hold: {hold}")),
                "hop_depth {hop_depth:?}: {builder}"
            );
            assert!(builder.contains("armed: true"), "{builder}");
        }
    }

    /// The HTTP builder the factory wires holds for the `hop_depth` rung too, and
    /// for its own `max_hold_ms` with no depth.
    #[cfg(all(feature = "transport-http", feature = "http-server"))]
    #[test]
    fn governed_http_builder_carries_the_hold_of_its_rung() {
        let config = crate::transport::http::HttpTransportConfig {
            max_hold_ms: 7_000,
            ..Default::default()
        };
        let options = ReceiverOptions::default().armed(true);
        for (hop_depth, hold) in [(None, "7s"), (Some(1), "18s"), (Some(3), "9s")] {
            let gov = governor_with(
                false,
                crate::SelfRegulationConfig {
                    hop_depth,
                    ..Default::default()
                },
            );
            let builder = format!("{:?}", governed_http(&config, &gov, &options));
            assert!(
                builder.contains(&format!("max_hold: {hold}")),
                "hop_depth {hop_depth:?}: {builder}"
            );
        }
    }

    /// A factory-built HTTP receiver MUST shed with 503 under pressure (governor
    /// pinned HIGH). The shed request never reaches the queue.
    #[cfg(all(feature = "transport-http", feature = "http-server"))]
    #[tokio::test]
    async fn http_governed_receiver_sheds_under_pressure() {
        use crate::transport::traits::{TransportBase, TransportReceiver};

        let http_cfg = crate::transport::http::HttpTransportConfig {
            listen: Some("127.0.0.1:0".to_string()),
            recv_timeout_ms: 200,
            ..Default::default()
        };
        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Http,
            http: Some(http_cfg),
            ..Default::default()
        };

        let gov = governor(true);
        assert!(
            gov.pressure().should_hold(),
            "pinned-high governor must hold"
        );

        let receiver = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
            .await
            .expect("governed http receiver must construct");
        #[allow(
            irrefutable_let_patterns,
            reason = "one transport feature on its own leaves one variant"
        )]
        let addr = if let AnyReceiver::Http(ref http) = receiver {
            http.local_addr().expect("receiver bound")
        } else {
            panic!("must be Http variant");
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let client = reqwest::Client::new();
        let resp = client
            .post(format!("http://127.0.0.1:{}/ingest", addr.port()))
            .body(b"{\"msg\":\"shed\"}".to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(
            resp.status(),
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            "factory-built HTTP receiver under pressure must shed with 503"
        );

        let records = receiver.recv(10).await.unwrap().records;
        assert!(records.is_empty(), "shed request must not be queued");
        receiver.close().await.unwrap();
    }

    /// An HTTP receiver the factory builds armed with acknowledgements on holds
    /// a POST until its records are released. Armed with acknowledgements
    /// unset, unarmed, or built from the default options, it keeps the HTTP
    /// default of answering at enqueue.
    #[cfg(all(feature = "transport-http", feature = "http-server"))]
    #[tokio::test]
    async fn http_governed_receiver_built_armed_holds_a_post() {
        use crate::transport::ack::AcknowledgementsConfig;
        use crate::transport::http::tests::{post, recv_n};
        use crate::transport::traits::{TransportBase, TransportReceiver};
        use std::time::Duration;

        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Http,
            http: Some(crate::transport::http::HttpTransportConfig {
                listen: Some("127.0.0.1:0".to_string()),
                recv_timeout_ms: 200,
                ..Default::default()
            }),
            ..Default::default()
        };
        let gov = governor(false);

        let rows = [
            ("armed, acks on", true, Some(true), true),
            ("armed, acks unset", true, None, false),
            ("unarmed, acks on", false, Some(true), false),
            ("default options", false, None, false),
        ];
        for (name, armed, acks, held) in rows {
            let mut options = ReceiverOptions::default().armed(armed);
            if let Some(enabled) = acks {
                options = options.acknowledgements(AcknowledgementsConfig::new(enabled));
            }
            let receiver = AnyReceiver::from_transport_config_governed(&cfg, &gov, &options)
                .await
                .expect("governed http receiver must construct");
            let control = receiver.ack_control().expect("http holds acks");
            assert_eq!(control.is_armed(), armed, "{name}");
            assert_eq!(control.enabled(), acks.unwrap_or(false), "{name}");
            #[allow(
                irrefutable_let_patterns,
                reason = "one transport feature on its own leaves one variant"
            )]
            let AnyReceiver::Http(ref http) = receiver else {
                panic!("must be Http variant");
            };

            let answer = post(http, "{\"x\":1}");
            let batch = tokio::time::timeout(Duration::from_secs(5), recv_n(http, 1))
                .await
                .expect("the POST reached the queue");
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert_eq!(answer.is_finished(), !held, "{name}");

            if held {
                assert_eq!(control.held().count, 1, "{name}");
                http.release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .expect("release");
            }
            let (code, _) = tokio::time::timeout(Duration::from_secs(1), answer)
                .await
                .expect("answered")
                .expect("post task");
            assert_eq!(code, 200, "{name}");

            receiver.close().await.expect("receiver close");
        }
    }

    /// A listener with `stored_count` starts from the cascade, armed or not, once
    /// its section turns acknowledgements on.
    #[cfg(all(
        feature = "config",
        feature = "transport-http",
        feature = "http-server"
    ))]
    #[tokio::test]
    async fn a_counted_listener_starts_from_config() {
        let dir = tempfile::tempdir().unwrap();
        let settings = "\
is_on:
  type: http
  http:
    listen: '127.0.0.1:0'
    stored_count: {sent_header: x-records-sent, stored_header: x-records-stored}
    acknowledgements: {enabled: true}
is_off:
  type: http
  http:
    listen: '127.0.0.1:0'
    stored_count: {sent_header: x-records-sent, stored_header: x-records-stored}
";
        tokio::fs::write(dir.path().join("settings.yaml"), settings)
            .await
            .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
        let governor = governor(false);
        for (key, is_on) in [("is_on", true), ("is_off", false)] {
            for (built, is_armed) in [
                (AnyReceiver::from_config(key).await, false),
                (
                    AnyReceiver::from_config_with_governor(key, &governor).await,
                    false,
                ),
                (AnyReceiver::from_config_armed(key).await, true),
                (
                    AnyReceiver::from_config_with_governor_armed(key, &governor).await,
                    true,
                ),
            ] {
                match built {
                    Ok(receiver) => {
                        let control = receiver.ack_control().unwrap();
                        assert!(is_on && control.enabled(), "{key}");
                        assert_eq!(control.is_armed(), is_armed, "{key}");
                    }
                    Err(e) => {
                        let refused = e.to_string();
                        assert!(!is_on, "{key}: {refused}");
                        assert!(refused.contains("needs acknowledgements.enabled"));
                    }
                }
            }
        }
    }

    /// Built from the cascade and armed, each source with an answer to hold
    /// holds it for the governor's `hop_depth` rung, over its own default.
    #[cfg(all(
        feature = "config",
        feature = "transport-grpc",
        feature = "transport-http",
        feature = "transport-otlp",
        feature = "http-server"
    ))]
    #[tokio::test]
    async fn an_armed_governed_source_holds_for_its_rung() {
        use std::time::Duration;

        use tokio::time::Instant;

        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::http::{HttpTransport, HttpTransportConfig};
        use crate::transport::otlp::{OtlpConfig, OtlpTransport};
        use crate::transport::{TransportReceiver as _, TransportSender as _};

        let dir = tempfile::tempdir().unwrap();
        let settings = "\
in_grpc: {type: grpc, grpc: {listen: '127.0.0.1:0'}}
in_http:
  type: http
  http: {listen: '127.0.0.1:0', acknowledgements: {enabled: true}}
in_otlp: {type: otlp, otlp: {listen: {address: '127.0.0.1:0'}}}
";
        tokio::fs::write(dir.path().join("settings.yaml"), settings)
            .await
            .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
        let governor = governor_with(
            false,
            crate::SelfRegulationConfig {
                hop_depth: Some(1),
                ..Default::default()
            },
        );
        for key in ["in_grpc", "in_http", "in_otlp"] {
            let receiver = AnyReceiver::from_config_with_governor_armed(key, &governor)
                .await
                .unwrap();
            let before = Instant::now();
            let sending = match &receiver {
                AnyReceiver::Grpc(grpc) => {
                    let url = format!("http://{}", grpc.local_addr().unwrap());
                    let sender = GrpcTransport::new(&GrpcConfig::client(&url)).await.unwrap();
                    tokio::spawn(async move { sender.send("events", "{}".into()).await })
                }
                AnyReceiver::Http(http) => {
                    let url = format!("http://{}/ingest", http.local_addr().unwrap());
                    let sender = HttpTransport::new(&HttpTransportConfig::sender(&url)).await;
                    let sender = sender.unwrap();
                    tokio::spawn(async move { sender.send("", "{}".into()).await })
                }
                AnyReceiver::Otlp(otlp) => {
                    let url = format!("http://{}", otlp.local_addr());
                    // The sender's own deadline would shorten the hold.
                    let config = OtlpConfig {
                        timeout_ms: 60_000,
                        ..OtlpConfig::grpc(&url)
                    };
                    let sender = OtlpTransport::new(&config).unwrap();
                    tokio::spawn(async move { sender.send("", "{}".into()).await })
                }
                _ => panic!("{key} is another transport"),
            };
            let taking = async {
                loop {
                    let batch = receiver.recv(1).await.unwrap();
                    if !batch.records.is_empty() {
                        break batch;
                    }
                }
            };
            let batch = tokio::time::timeout(Duration::from_secs(10), taking)
                .await
                .expect("the record arrives");
            let deadline = receiver.hold_deadline(&batch.commit_tokens);
            let held = deadline.expect("the answer is held") - before;
            // The rung, less the moment OTLP keeps to answer in, and however long
            // the record took to arrive.
            assert!(
                (17.5..23.0).contains(&held.as_secs_f64()),
                "{key}: {held:?}"
            );
            receiver
                .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                .await
                .unwrap();
            let sent = sending.await.unwrap();
            assert!(sent.is_ok(), "{key}: {sent:?}");
        }
    }

    /// The factory builds an OTLP receiver from `otlp.listen`, armed as the
    /// options say, shedding while the governor holds intake and counting it.
    #[cfg(all(
        feature = "transport-otlp",
        feature = "http-server",
        feature = "metrics"
    ))]
    #[tokio::test]
    #[allow(
        irrefutable_let_patterns,
        reason = "one variant when no other transport is built"
    )]
    async fn otlp_governed_receiver_holds_a_send_and_sheds_under_pressure() {
        use crate::transport::otlp::{OtlpConfig, OtlpListenConfig, OtlpTransport};
        use crate::transport::{
            PayloadFormat, Record, RecordMeta, SendResult, TransportSender as _,
        };

        let mut config = crate::transport::TransportConfig {
            transport_type: TransportType::Otlp,
            otlp: Some(OtlpConfig::default()),
            ..Default::default()
        };
        let refused = AnyReceiver::from_transport_config(&config).await.err();
        let refused = refused.expect("there is no listen section").to_string();
        assert!(refused.contains("set otlp.listen"), "{refused}");

        config.otlp = Some(OtlpConfig {
            listen: Some(OtlpListenConfig {
                address: "127.0.0.1:0".to_string(),
                ..OtlpListenConfig::default()
            }),
            ..OtlpConfig::default()
        });
        let options = ReceiverOptions::default().armed(true);
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        // The test's runtime has one thread, so the server's tasks count here too.
        let _recording = metrics::set_default_local_recorder(&recorder);
        let sheds = || {
            let counters = snapshotter.snapshot().into_vec();
            let ours = counters.into_iter().find(|(key, ..)| {
                let labels: Vec<&str> = key.key().labels().map(metrics::Label::value).collect();
                key.key().name() == "transport_backpressured_total"
                    && labels == ["otlp", "pressure"]
            });
            ours.map(|(.., value)| value)
        };
        for is_pinned_high in [false, true] {
            let governor = governor(is_pinned_high);
            let receiver =
                AnyReceiver::from_transport_config_governed(&config, &governor, &options)
                    .await
                    .unwrap();
            let AnyReceiver::Otlp(ref otlp) = receiver else {
                panic!("must be Otlp variant");
            };
            let sender =
                OtlpTransport::new(&OtlpConfig::grpc(&format!("http://{}", otlp.local_addr())))
                    .unwrap();
            let block = [Record {
                payload: "{}".into(),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Json,
                },
            }];
            let sending = sender.send_batch(&block);
            if is_pinned_high {
                let got = sending.await;
                assert!(matches!(got, SendResult::RetryAfter(_)), "{got:?}");
                let once = metrics_util::debugging::DebugValue::Counter(1);
                assert_eq!(sheds(), Some(once));
                continue;
            }
            let serving = async {
                let mut batch = receiver.recv(10).await.unwrap();
                while batch.is_empty() {
                    batch = receiver.recv(10).await.unwrap();
                }
                assert!(receiver.hold_deadline(&batch.commit_tokens).is_some());
                receiver
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            };
            let both = async { tokio::join!(sending, serving) };
            let (got, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), both)
                .await
                .expect("the send is answered");
            assert!(got.is_ok(), "{got:?}");
        }
    }

    /// A factory-built syslog receiver drops a UDP datagram while the governor is
    /// pinned HIGH, and queues it with the governor below its band.
    #[cfg(feature = "transport-syslog")]
    #[tokio::test]
    async fn syslog_governed_receiver_drops_datagrams_under_pressure() {
        use crate::transport::traits::TransportReceiver;

        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Syslog,
            syslog: Some(crate::transport::SyslogConfig {
                listen: Some(crate::transport::syslog::SyslogListenConfig {
                    udp_address: Some("127.0.0.1:0".into()),
                    recv_timeout_ms: 300,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut got = Vec::new();
        for pinned_high in [true, false] {
            let gov = governor(pinned_high);
            assert_eq!(gov.pressure().should_hold(), pinned_high);
            let receiver = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
                .await
                .expect("governed syslog receiver must construct");
            #[allow(
                irrefutable_let_patterns,
                reason = "one transport feature on its own leaves one variant"
            )]
            let addr = if let AnyReceiver::Syslog(ref syslog) = receiver {
                syslog.udp_addr().expect("receiver bound")
            } else {
                panic!("must be Syslog variant");
            };
            socket.send_to(b"<14>under pressure", addr).await.unwrap();
            got.push(receiver.recv(10).await.unwrap().records.len());
            receiver.close().await.unwrap();
        }
        assert_eq!(got, [0, 1], "records queued while held, then not");
    }

    /// A factory-built UDP receiver refuses a message that begins while the
    /// governor is pinned HIGH, and takes it with the governor below its band.
    #[cfg(feature = "transport-udp")]
    #[tokio::test]
    async fn udp_governed_receiver_refuses_messages_under_pressure() {
        use crate::transport::traits::TransportSender;
        use crate::transport::udp::{UdpConfig, UdpListenConfig, UdpTransport};

        let listen = UdpListenConfig {
            address: "127.0.0.1:0".into(),
            recv_timeout_ms: 300,
            ..UdpListenConfig::default()
        };
        let cfg = crate::transport::TransportConfig {
            transport_type: TransportType::Udp,
            udp: Some(UdpConfig {
                listen: Some(listen),
                ..UdpConfig::default()
            }),
            ..Default::default()
        };
        let mut got = Vec::new();
        for pinned_high in [true, false] {
            let gov = governor(pinned_high);
            let receiver = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
                .await
                .expect("governed UDP receiver must construct");
            #[allow(
                irrefutable_let_patterns,
                reason = "one transport feature on its own leaves one variant"
            )]
            let address = if let AnyReceiver::Udp(ref udp) = receiver {
                udp.local_addr().expect("receiver bound")
            } else {
                panic!("must be Udp variant");
            };
            let sender = UdpTransport::new(&UdpConfig {
                address: address.to_string(),
                ..UdpConfig::default()
            })
            .unwrap();
            assert!(sender.send("one", "{}".into()).await.is_ok());
            sender.close().await.unwrap();
            let mut count = 0;
            for _ in 0..if pinned_high { 1 } else { 50 } {
                count = receiver.recv(10).await.unwrap().records.len();
                if count > 0 {
                    break;
                }
            }
            got.push(count);
            receiver.close().await.unwrap();
        }
        assert_eq!(got, [0, 1], "records queued while held, then not");
    }

    /// Backends with no inbound brake (memory) construct identically through the
    /// governor-aware path -- the receiver still works as a plain receiver.
    #[cfg(feature = "transport-memory")]
    #[tokio::test]
    async fn memory_governed_receiver_is_plain() {
        use crate::transport::traits::TransportReceiver;

        let cfg = crate::transport::TransportConfig {
            transport_type: crate::transport::types::TransportType::Memory,
            memory: Some(crate::transport::memory::MemoryConfig::default()),
            ..Default::default()
        };

        let gov = governor(false);
        let receiver = AnyReceiver::from_transport_config_with_governor(&cfg, &gov)
            .await
            .expect("governed memory receiver must construct");

        assert_eq!(receiver.name(), "memory");
        // No gate concept for memory -- recv just returns an empty batch.
        let batch = receiver.recv(1).await.expect("recv must succeed");
        assert!(batch.records.is_empty(), "no records injected");
    }
}
