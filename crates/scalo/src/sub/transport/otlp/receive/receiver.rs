// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/receiver.rs
// Purpose:   OTLP log records as a transport's records
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use tokio::sync::oneshot;
use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, DropGuard};

use super::super::OFF_WORKER_BYTES;
use super::config::OtlpListenConfig;
use super::decode::{OtlpExport, OtlpSignal};
use super::records::{has_records, log_records, records_cost};
use super::service::{OtlpAnswer, OtlpHandler, OtlpRequest, OtlpService};
use crate::http_server::TlsListener;
use crate::http_server::serve::{Limits, serve};
use crate::tls::{ServerTls, ServerTlsOptions};
use crate::transport::ack::{AckControl, AcknowledgementsConfig, AcknowledgingReceiver};
use crate::transport::core::{Lifecycle, Meter};
use crate::transport::delivery::DeliveryGuarantee;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::{TransportFilterEngine, TransportFilterTierConfig};
use crate::transport::finalizer::DeliveryStatus;
use crate::transport::in_flight::InFlight;
use crate::transport::pending::{HoldSettings, Outcome, PendingRegistry};
use crate::transport::request_queue::{NotQueued, RequestInbox, RequestIntake, channel};
use crate::transport::traits::{
    CommitToken, RecvBatch, RecvLimits, TransportBase, TransportReceiver,
};
use crate::transport::types::Message;
use crate::transport::work_batch::WorkBatch;

/// The time a held answer keeps below its request's deadline, so the registry
/// that counts it ends it first.
const ANSWER_MARGIN: Duration = Duration::from_millis(20);

/// Finds the held request a record came in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct OtlpToken {
    /// The record's sequence number in this receiver.
    pub seq: u64,
    /// The address it came from.
    pub peer: Option<SocketAddr>,
}

impl CommitToken for OtlpToken {}

impl std::fmt::Display for OtlpToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "otlp:{}", self.seq)
    }
}

/// A listener that says when it has gone, and its address with it.
struct Noted<L> {
    listener: L,
    _gone: DropGuard,
}

impl<L> Noted<L> {
    fn new(listener: L, gone: &CancellationToken) -> Self {
        Self {
            listener,
            _gone: gone.clone().drop_guard(),
        }
    }
}

impl<L: axum::serve::Listener> axum::serve::Listener for Noted<L> {
    type Io = L::Io;
    type Addr = L::Addr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        self.listener.accept().await
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.listener.local_addr()
    }
}

/// Queues each request's log records for `recv`.
pub(super) struct Queue(pub(super) RequestIntake<OtlpToken>);

/// A receiver that never holds an answer never says how many records are
/// stored, so a sender that asks would send them again for ever.
fn check_stored_count(
    counts_stored: bool,
    acknowledgements: AcknowledgementsConfig,
) -> TransportResult<()> {
    if counts_stored && !acknowledgements.enabled {
        return Err(TransportError::Config(
            "OTLP listen: stored_count needs acknowledgements.enabled".to_string(),
        ));
    }
    Ok(())
}

/// The records and the bytes [`into_messages`] takes for `logs`.
fn cost_of(logs: &ExportLogsServiceRequest) -> (usize, usize) {
    let (count, bytes) = records_cost(logs);
    let messages = count.saturating_mul(size_of::<Message<OtlpToken>>());
    (count, messages.saturating_add(bytes))
}

/// The records of `request` as messages numbered from 0, with what they take
/// reserved first. `cost` is [`cost_of`] them, when it is known.
fn into_messages(
    mut request: OtlpRequest,
    cost: Option<(usize, usize)>,
) -> Result<(Vec<Message<OtlpToken>>, InFlight), OtlpAnswer> {
    const LOGS_ALONE: &str = "this receiver takes logs alone";
    let OtlpExport::Logs(logs) = &request.export else {
        return Err(OtlpAnswer::refused(LOGS_ALONE));
    };
    let (_, bytes) = cost.unwrap_or_else(|| cost_of(logs));
    request.reserve(bytes)?;
    let OtlpExport::Logs(logs) = request.export else {
        return Err(OtlpAnswer::refused(LOGS_ALONE));
    };
    let peer = request.peer.addr;
    let messages = log_records(logs)
        .into_iter()
        .zip(0..)
        .map(|(record, seq)| Message {
            key: record.key,
            payload: record.payload,
            token: OtlpToken { seq, peer },
            timestamp_ms: record.metadata.timestamp_ms,
            format: record.metadata.format,
            headers: record.headers,
        })
        .collect();
    Ok((messages, request.in_flight))
}

impl OtlpHandler for Queue {
    async fn receive(&self, request: OtlpRequest) -> OtlpAnswer {
        let (bytes, deadline) = (request.bytes, request.deadline);
        // One with no records needs no room.
        let has_records = match &request.export {
            OtlpExport::Logs(logs) => has_records(logs),
            OtlpExport::Metrics(_) | OtlpExport::Traces(_) => false,
        };
        if has_records && self.0.is_full() {
            OtlpReceiver::count_backpressured();
            return OtlpAnswer::busy(Some(Duration::from_secs(1)));
        }
        let cost = match &request.export {
            OtlpExport::Logs(logs) if bytes < OFF_WORKER_BYTES => Some(cost_of(logs)),
            _ => None,
        };
        let is_small = cost.is_some_and(|(_, cost)| cost < OFF_WORKER_BYTES);
        let made = if is_small {
            into_messages(request, cost)
        } else {
            // The reservation goes with the work, which a client that leaves
            // doesn't stop.
            tokio::task::spawn_blocking(move || into_messages(request, cost))
                .await
                .unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic()))
        };
        let (mut messages, in_flight) = match made {
            Ok(made) => made,
            Err(answer) => return answer,
        };
        let count = messages.len();
        if count == 0 {
            return OtlpAnswer::stored();
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            // The sender has been told to send them again.
            return OtlpAnswer::busy(None);
        }
        let queued = self.0.queue_for(
            count,
            bytes as u64,
            left.saturating_sub(ANSWER_MARGIN.min(left / 4)),
            in_flight,
            |first| {
                for message in &mut messages {
                    message.token.seq += first;
                }
                messages
            },
        );
        let held = match queued {
            Ok(held) => held,
            Err(refused) => {
                match refused {
                    NotQueued::Ceiling | NotQueued::Full => OtlpReceiver::count_backpressured(),
                    NotQueued::Closed => OtlpReceiver::count_refused(),
                }
                return OtlpAnswer::busy(Some(Duration::from_secs(1)));
            }
        };
        OtlpReceiver::count_received(count as u64, bytes as u64);
        let Some(held) = held else {
            return OtlpAnswer::queued();
        };
        match held.outcome().await {
            Outcome::Released(
                DeliveryStatus::Delivered | DeliveryStatus::Dropped | DeliveryStatus::Rejected,
            ) => OtlpAnswer::stored(),
            Outcome::Released(DeliveryStatus::Errored) | Outcome::Expired | Outcome::Shutdown => {
                OtlpAnswer::busy(None)
            }
        }
    }
}

/// Receives OTLP log records over gRPC and HTTP on one port. Build it from an
/// [`OtlpListenConfig`].
///
/// Armed, it answers a request once every record in it is released, so a
/// sender's `Ok` means the app is done with them. That counts one released as
/// `Dropped` or `Rejected`, so send a record that must not be lost to a
/// dead-letter queue first. A sender that sends metrics or traces is told there
/// is no such path: an app takes those with an [`OtlpService`].
pub struct OtlpReceiver {
    inbox: tokio::sync::Mutex<RequestInbox<OtlpToken>>,
    recv_timeout: Duration,
    local_addr: SocketAddr,
    pending: Arc<PendingRegistry>,
    acknowledgements: AcknowledgementsConfig,
    filter_engine: TransportFilterEngine,
    shutdown: parking_lot::Mutex<Option<oneshot::Sender<()>>>,
    /// Wakes a `recv` that waits for a request.
    closing: CancellationToken,
    /// Cancelled once the listener has let its address go.
    listener_gone: CancellationToken,
    task: tokio::task::AbortHandle,
    lifecycle: Lifecycle,
    /// Its answers say how many records are stored.
    counts_stored: bool,
}

/// Builds an [`OtlpReceiver`].
#[must_use = "the receiver starts only when `start` is awaited"]
pub struct OtlpReceiverBuilder<'a> {
    config: &'a OtlpListenConfig,
    acknowledgements: AcknowledgementsConfig,
    armed: bool,
    max_hold: Duration,
    #[cfg(feature = "governor")]
    pressure: Option<Arc<crate::governor::UnifiedPressure>>,
}

impl OtlpReceiverBuilder<'_> {
    /// The longest an answer is held, in place of `max_hold_ms`.
    pub fn max_hold(mut self, max_hold: Duration) -> Self {
        self.max_hold = max_hold;
        self
    }

    /// The `acknowledgements` section. Default on, as for gRPC.
    pub fn acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        self.acknowledgements = acknowledgements;
        self
    }

    /// Hold answers from the first request, for an app that releases every
    /// token it takes.
    pub fn armed(mut self, armed: bool) -> Self {
        self.armed = armed;
        self
    }

    /// Tell senders to try again while `pressure` holds intake.
    #[cfg(feature = "governor")]
    pub fn pressure(mut self, pressure: Arc<crate::governor::UnifiedPressure>) -> Self {
        self.pressure = Some(pressure);
        self
    }

    /// Bind the listener and take requests.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` for a setting out of range, a token or TLS file
    /// that can't be read, a filter that doesn't compile, or a production
    /// listener off loopback without TLS. `TransportError::Connection` for an
    /// address that can't be bound.
    pub async fn start(self) -> TransportResult<OtlpReceiver> {
        let config = self.config;
        let address = config.listen_address(crate::env::is_production())?;
        if self.max_hold.is_zero() {
            let what = "OTLP listen: max_hold_ms must be above 0";
            return Err(TransportError::Config(what.to_string()));
        }
        let counts_stored = config.stored_count.is_some();
        check_stored_count(counts_stored, self.acknowledgements)?;
        let capacity =
            crate::transport::error::queue_capacity("recv_buffer_size", config.recv_buffer_size)?;
        let pending = PendingRegistry::new(HoldSettings {
            enabled: self.acknowledgements.enabled,
            armed: self.armed,
            max_held_bytes: config.max_held_bytes,
            max_hold: self.max_hold,
            label: OtlpReceiver::TRANSPORT,
            #[cfg(feature = "memory")]
            guard: None,
        });
        let filter_engine = TransportFilterEngine::new(
            &config.filters_in,
            &[],
            &TransportFilterTierConfig::from_cascade()?,
        )?;
        let (intake, inbox) = channel(capacity, Some(Arc::clone(&pending)));
        let service = OtlpService::builder(config, Queue(intake))?
            .signals([OtlpSignal::Logs])
            .max_hold(self.max_hold);
        #[cfg(feature = "governor")]
        let service = match &self.pressure {
            None => service,
            Some(pressure) => service.pressure(Arc::clone(pressure)),
        };
        let router = service.build().router();

        let tls = match &config.tls {
            None => None,
            Some(tls) => {
                let options =
                    ServerTlsOptions::http().with_connection(format!("otlp listener {address}"));
                let tls = ServerTls::load_with(tls, options).await;
                Some(tls.map_err(|e| TransportError::Config(format!("OTLP listen: TLS: {e}")))?)
            }
        };
        if tls.is_none() && !config.tokens.is_empty() {
            tracing::warn!(
                %address,
                "OTLP tokens are set with no tls: they cross the network in clear unless TLS ends in front of this listener"
            );
        }
        #[cfg(feature = "governor")]
        let guarded = self.pressure.is_some();
        #[cfg(not(feature = "governor"))]
        let guarded = false;
        let buffer = crate::transport::listener::recv_buffer(config.tcp_recv_buffer_bytes, guarded);
        let cannot_bind =
            |e: io::Error| TransportError::Connection(format!("OTLP listen: {address}: {e}"));
        let listener = crate::transport::bind_tcp(address, buffer)
            .await
            .map_err(cannot_bind)?;
        let local_addr = listener.local_addr().map_err(cannot_bind)?;
        let limits = Limits {
            max_open_connections: config.max_connections,
            header_read_timeout: (config.header_read_timeout_ms > 0)
                .then(|| Duration::from_millis(config.header_read_timeout_ms)),
            http2: true,
        };
        let listener_gone = CancellationToken::new();
        let (shutdown, stopped) = oneshot::channel::<()>();
        let stopped = async move {
            stopped.await.ok();
        };
        let has_tls = tls.is_some();
        let task = match tls {
            None => {
                let listener = Noted::new(listener, &listener_gone);
                tokio::spawn(serve(listener, router, limits, "otlp", stopped))
            }
            Some(tls) => {
                let max = config.max_connections;
                let listener =
                    TlsListener::serving(listener, tls, max, "otlp").map_err(cannot_bind)?;
                let listener = Noted::new(listener, &listener_gone);
                tokio::spawn(serve(listener, router, limits, "otlp", stopped))
            }
        }
        .abort_handle();
        // Nothing from here on fails, so a start tried again adds no source twice.
        #[cfg(feature = "governor")]
        if let Some(pressure) = &self.pressure {
            pressure.attach_source(Arc::new(crate::governor::AckHeldSource::new(
                pending.held_bytes(),
                pending.max_held_bytes(),
            )));
        }
        tracing::info!(
            address = %local_addr,
            tls = has_tls,
            tokens = config.tokens.len(),
            stored_count = config.stored_count.is_some(),
            max_body_bytes = config.max_body_bytes,
            max_in_flight_bytes = config.max_in_flight_bytes,
            max_hold = ?self.max_hold,
            "OTLP receiver listening"
        );
        let serving = task.clone();
        Ok(OtlpReceiver {
            counts_stored,
            inbox: tokio::sync::Mutex::new(inbox),
            recv_timeout: Duration::from_millis(config.recv_timeout_ms),
            local_addr,
            pending,
            acknowledgements: self.acknowledgements,
            filter_engine,
            shutdown: parking_lot::Mutex::new(Some(shutdown)),
            closing: CancellationToken::new(),
            listener_gone,
            task,
            lifecycle: Lifecycle::new::<OtlpReceiver>(move || !serving.is_finished()),
        })
    }
}

impl OtlpReceiver {
    /// Bind the listener `config` names and take requests.
    ///
    /// # Errors
    ///
    /// As [`OtlpReceiverBuilder::start`].
    pub async fn new(config: &OtlpListenConfig) -> TransportResult<Self> {
        Self::builder(config).start().await
    }

    /// A builder, for acknowledgements and the pressure governor.
    pub fn builder(config: &OtlpListenConfig) -> OtlpReceiverBuilder<'_> {
        OtlpReceiverBuilder {
            config,
            acknowledgements: AcknowledgementsConfig::default(),
            armed: false,
            max_hold: Duration::from_millis(config.max_hold_ms),
            #[cfg(feature = "governor")]
            pressure: None,
        }
    }

    /// Set the `acknowledgements` section after the receiver is built, for
    /// requests from then on.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when it is off beside `stored_count`.
    pub fn with_acknowledgements(
        mut self,
        acknowledgements: AcknowledgementsConfig,
    ) -> TransportResult<Self> {
        check_stored_count(self.counts_stored, acknowledgements)?;
        self.acknowledgements = acknowledgements;
        self.pending.set_enabled(acknowledgements.enabled);
        Ok(self)
    }

    /// The address it listens on, with any port 0 resolved.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

impl Meter for OtlpReceiver {
    const TRANSPORT: &'static str = "otlp";
}

impl TransportBase for OtlpReceiver {
    /// Stop taking requests and free the listener. Records already queued stay
    /// for `recv` until it returns `Closed`, and held answers go out as their
    /// records are released. Idempotent.
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();
        self.closing.cancel();
        self.inbox.lock().await.close();
        if let Some(shutdown) = self.shutdown.lock().take() {
            let _ = shutdown.send(());
        }
        self.listener_gone.cancelled().await;
        Ok(())
    }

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

impl TransportReceiver for OtlpReceiver {
    type Token = OtlpToken;

    /// Up to `max` log records. Cancel-safe.
    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        self.recv_limited(RecvLimits {
            max_records: max,
            max_bytes: u64::MAX,
        })
        .await
    }

    /// [`recv`](Self::recv), ending at the record that takes the payloads to
    /// `max_bytes`. Cancel-safe.
    async fn recv_limited(&self, limits: RecvLimits) -> TransportResult<WorkBatch<Self::Token>> {
        let mut inbox = self.inbox.lock().await;
        let messages = tokio::select! {
            biased;
            () = self.closing.cancelled() => {
                inbox.close();
                inbox.take(limits, self.recv_timeout).await?
            }
            messages = inbox.take(limits, self.recv_timeout) => messages?,
        };
        drop(inbox);
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token,
        );
        Ok(RecvBatch {
            messages: batch.messages,
            dlq_entries: batch.dlq_entries,
            filtered_tokens: batch.filtered_tokens,
        }
        .into())
    }

    /// The answer is the acknowledgement, so there is nothing to commit.
    async fn commit(&self, _tokens: &[Self::Token]) -> TransportResult<()> {
        Ok(())
    }

    fn ack_control(&self) -> Option<&dyn AckControl> {
        Some(self.pending.as_ref())
    }

    /// Answer the held requests whose last records these are: stored for
    /// `Delivered`, `Dropped` and `Rejected`, and try again for `Errored`.
    async fn release(
        &self,
        tokens: &[Self::Token],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        self.pending.release(tokens.iter().map(|t| t.seq), outcome);
        Ok(())
    }

    fn hold_deadline(&self, tokens: &[Self::Token]) -> Option<Instant> {
        self.pending.deadline(tokens.iter().map(|t| t.seq))
    }
}

impl AcknowledgingReceiver for OtlpReceiver {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.acknowledgements
    }
}

impl Drop for OtlpReceiver {
    fn drop(&mut self) {
        self.task.abort();
        // Nothing can release a held record once the receiver is gone.
        self.pending.shutdown();
    }
}
