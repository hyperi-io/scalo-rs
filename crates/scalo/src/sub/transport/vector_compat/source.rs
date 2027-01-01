// Project:   scalo
// File:      crates/scalo/src/sub/transport/vector_compat/source.rs
// Purpose:   Vector gRPC source compatibility wrapper
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Vector-compatible gRPC source.
//!
//! Implements the `vector.Vector` gRPC service so that legacy Vector sinks
//! can push events to a data-plane service. Incoming `EventWrapper` messages are
//! converted to JSON and fed into the same receive channel as native traffic.

use super::convert::into_json;
use super::proto::{event, vector};
use crate::transport::core::Meter;
use crate::transport::finalizer::DeliveryStatus;
use crate::transport::grpc::pending::PendingRegistry;
use crate::transport::grpc::{
    GrpcToken, GrpcTransport, admit, answer, note_refusal, receiver_closed, sender_deadline,
};
use crate::transport::grpc::{RecordRequest, Take};
use crate::transport::queue_bytes::{QueueBytes, Unqueued};
use crate::transport::types::{Message, PayloadFormat};
use crate::transport::work_batch::{Record, RecordMeta};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::mpsc;
use tonic::{Request, Response, Status};

/// gRPC service that accepts `PushEvents` RPCs from Vector sinks.
///
/// Converts Vector's protobuf events to JSON and forwards them into
/// the transport's receive channel alongside native messages.
///
/// A request is queued whole or not at all: its events are converted first,
/// then room for all of them is reserved, waiting while the queue is full,
/// before any is queued. A receiver closed under the request refuses it with
/// `Unavailable`, which Vector retries, and none of its events were queued. A
/// request with more events than the receive queue holds cannot be reserved at
/// once and is queued event by event, so if the receiver closes part-way the
/// events already queued arrive again when Vector retries.
///
/// Queued events count in `transport_received_*{transport="grpc"}`. A
/// `GrpcTransport` built with a pressure governor refuses these requests with
/// `Unavailable` while the governor holds intake, as it refuses a native push.
///
/// Built by an armed `GrpcTransport`, a request is answered only once its
/// events are released, over the native pushes' registry and ceiling: `OK`
/// when they were delivered, dropped or dead-lettered, `Unavailable`, which
/// Vector retries, when they were not. Metric events and empty ones are
/// skipped rather than queued, and a request that skipped any is released no better than
/// `Dropped`. `transport_dropped_total{transport="grpc"}` counts them once the
/// push is answered `OK`.
pub struct VectorCompatService {
    sender: mpsc::Sender<Message<GrpcToken>>,
    sequence: Arc<AtomicU64>,
    /// Asserted unwind-safe so the service stays `UnwindSafe` as it was: the
    /// registry settles every entry, byte and sender before the metrics
    /// recorder, its only call that can panic.
    pending: AssertUnwindSafe<Option<Arc<PendingRegistry>>>,
    /// The native server's queued-byte budget, when it has one.
    queue_bytes: Option<Arc<QueueBytes>>,
    #[cfg(feature = "governor")]
    pressure: AssertUnwindSafe<Option<Arc<crate::governor::UnifiedPressure>>>,
}

impl VectorCompatService {
    /// Create a new Vector compat service.
    ///
    /// Uses the same sender/sequence as the native transport server so
    /// both native and Vector-compat events arrive in the same channel.
    pub fn new(sender: mpsc::Sender<Message<GrpcToken>>, sequence: Arc<AtomicU64>) -> Self {
        Self::with_hold(sender, sequence, None)
    }

    /// Like [`new`](Self::new), holding responses in the native server's
    /// registry once it is armed.
    pub(crate) fn with_hold(
        sender: mpsc::Sender<Message<GrpcToken>>,
        sequence: Arc<AtomicU64>,
        pending: Option<Arc<PendingRegistry>>,
    ) -> Self {
        Self {
            sender,
            sequence,
            pending: AssertUnwindSafe(pending),
            queue_bytes: None,
            #[cfg(feature = "governor")]
            pressure: AssertUnwindSafe(None),
        }
    }

    /// Count queued payload bytes against the native server's budget.
    pub(crate) fn with_queue_bytes(mut self, queue_bytes: Arc<QueueBytes>) -> Self {
        self.queue_bytes = Some(queue_bytes);
        self
    }

    /// Refuse pushes while `pressure` holds intake.
    #[cfg(feature = "governor")]
    pub(crate) fn with_pressure(
        mut self,
        pressure: Option<Arc<crate::governor::UnifiedPressure>>,
    ) -> Self {
        self.pressure = AssertUnwindSafe(pressure);
        self
    }

    /// Count `bytes` in, or the `Unavailable` Vector retries when the queue's
    /// byte budget is spent. `None` with no budget to count against.
    fn admit_bytes(&self, bytes: usize) -> Result<Option<Unqueued<'_>>, Status> {
        let Some(budget) = &self.queue_bytes else {
            return Ok(None);
        };
        let Some(unqueued) = budget.reserve(bytes as u64) else {
            note_refusal(self.pending.as_deref(), "full");
            GrpcTransport::count_backpressured();
            return Err(Status::unavailable("receiver byte budget full -- retry"));
        };
        Ok(Some(unqueued))
    }

    /// Wrap one converted event for the receive queue under sequence `seq`.
    fn message(payload: bytes::Bytes, seq: u64) -> Message<GrpcToken> {
        Message {
            key: None, // Vector events don't carry a topic key
            payload,
            token: GrpcToken::new(seq),
            timestamp_ms: None,
            format: PayloadFormat::Json,
            headers: Vec::new(),
        }
    }

    /// The answer for a request the receiver closed under.
    fn closed(&self) -> Status {
        note_refusal(self.pending.as_deref(), "closed");
        receiver_closed()
    }
}

/// Events of a request that aren't records.
#[derive(Default)]
struct Skipped {
    metrics: u64,
    empty: u64,
}

impl Skipped {
    fn add(&mut self, is_empty: bool) {
        self.empty += u64::from(is_empty);
        self.metrics += u64::from(!is_empty);
    }

    /// Count them once the request is answered with success. Vector sends the
    /// whole of any other again.
    fn count(self) {
        #[cfg(feature = "metrics")]
        for (reason, count) in [("metric_event", self.metrics), ("empty_event", self.empty)] {
            if count > 0 {
                metrics::counter!(
                    "transport_dropped_total",
                    "transport" => "grpc",
                    "reason" => reason
                )
                .increment(count);
            }
        }
        #[cfg(not(feature = "metrics"))]
        let _ = (self.metrics, self.empty);
    }
}

/// `events` as JSON, all of them converted before any is taken, and those that
/// aren't records.
fn payloads_of(events: Vec<event::EventWrapper>) -> Result<(Vec<bytes::Bytes>, Skipped), Status> {
    let mut payloads = Vec::with_capacity(events.len());
    let mut skipped = Skipped::default();
    let mut json = Vec::new();
    // Each goes once it is JSON: no limit counts them while the answer waits.
    for event in events {
        let is_empty = event.event.is_none();
        let Some(json_value) = into_json(event) else {
            skipped.add(is_empty);
            continue;
        };
        json.clear();
        // Room for any one event of valid text with nothing to escape.
        json.reserve(crate::transport::grpc::bounded::json_len());
        serde_json::to_writer(&mut json, &json_value)
            .map_err(|e| Status::internal(format!("json serialise failed: {e}")))?;
        drop(json_value);
        // A `Vec` that grew would keep up to twice the bytes a payload counts as.
        payloads.push(bytes::Bytes::copy_from_slice(&json));
    }
    Ok((payloads, skipped))
}

/// `service` as tonic serves it, within `max_message_size`.
pub(crate) fn vector_server<S: vector::vector_server::Vector>(
    service: S,
    max_message_size: usize,
) -> vector::vector_server::VectorServer<S> {
    let mut server = vector::vector_server::VectorServer::new(service)
        .max_decoding_message_size(max_message_size);
    for &encoding in crate::transport::tonic_channel::ACCEPTED_ENCODINGS {
        server = server.accept_compressed(encoding);
    }
    server
}

/// Vector's protocol, each request's events as one request of records.
pub(crate) struct Events<T>(pub(crate) T);

#[tonic::async_trait]
impl<T: Take> vector::vector_server::Vector for Events<T> {
    async fn push_events(
        &self,
        request: Request<vector::PushEventsRequest>,
    ) -> Result<Response<vector::PushEventsResponse>, Status> {
        self.0.shed()?;
        let (metadata, extensions, request) = request.into_parts();
        let (payloads, skipped) = payloads_of(request.events)?;
        let record = |payload| Record {
            payload,
            key: None,
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Json,
            },
        };
        let records = payloads.into_iter().map(record).collect();
        let request = RecordRequest::new(records, metadata, extensions);
        self.0.take(request.held(false)?).await?;
        skipped.count();
        Ok(Response::new(vector::PushEventsResponse {}))
    }

    async fn health_check(
        &self,
        _request: Request<vector::HealthCheckRequest>,
    ) -> Result<Response<vector::HealthCheckResponse>, Status> {
        let status = if self.0.is_ready() {
            vector::ServingStatus::Serving
        } else {
            vector::ServingStatus::NotServing
        };
        Ok(Response::new(vector::HealthCheckResponse {
            status: status.into(),
        }))
    }
}

#[tonic::async_trait]
impl vector::vector_server::Vector for VectorCompatService {
    async fn push_events(
        &self,
        request: Request<vector::PushEventsRequest>,
    ) -> Result<Response<vector::PushEventsResponse>, Status> {
        // Shed before doing any work while the server's governor holds intake.
        #[cfg(feature = "governor")]
        crate::transport::grpc::shed_if_held(self.pressure.as_ref(), self.pending.as_deref())?;

        let deadline = sender_deadline(request.metadata());
        let events = request.into_inner().events;

        let sent = events.len();
        let (payloads, skipped) = payloads_of(events)?;
        if payloads.is_empty() {
            if self.sender.is_closed() {
                return Err(self.closed());
            }
            skipped.count();
            return Ok(Response::new(vector::PushEventsResponse {}));
        }

        let count = payloads.len();
        let bytes = payloads.iter().map(bytes::Bytes::len).sum::<usize>();
        let floor = if count < sent {
            DeliveryStatus::Dropped
        } else {
            DeliveryStatus::Delivered
        };
        let (base, mut held) = admit(
            self.pending.as_ref(),
            &self.sequence,
            deadline,
            count as u64,
            bytes as u64,
            floor,
        )?;
        let mut unqueued = self.admit_bytes(bytes)?;

        if count > self.sender.max_capacity() {
            // Too many to reserve at once: queue as room frees up.
            for (index, payload) in (0_u64..).zip(payloads) {
                let bytes = payload.len();
                if self
                    .sender
                    .send(Self::message(payload, base + index))
                    .await
                    .is_err()
                {
                    if let Some(held) = held.as_mut() {
                        held.refuse_from(index);
                    }
                    return Err(self.closed());
                }
                if let Some(unqueued) = unqueued.as_mut() {
                    unqueued.queued(bytes as u64);
                }
                if let Some(held) = held.as_mut() {
                    held.advance();
                }
                GrpcTransport::count_received(1, bytes as u64);
            }
        } else {
            let permits = self
                .sender
                .reserve_many(count)
                .await
                .map_err(|_| self.closed())?;
            if let Some(unqueued) = unqueued.as_mut() {
                unqueued.queued(bytes as u64);
            }
            // Room is held for every event, so queueing cannot fail part-way.
            for (permit, (payload, seq)) in permits.zip(payloads.into_iter().zip(base..)) {
                permit.send(Self::message(payload, seq));
            }
            GrpcTransport::count_received(count as u64, bytes as u64);
        }

        if let Some(mut held) = held {
            held.queued();
            answer(held.outcome().await)?;
        }
        skipped.count();
        Ok(Response::new(vector::PushEventsResponse {}))
    }

    async fn health_check(
        &self,
        _request: Request<vector::HealthCheckRequest>,
    ) -> Result<Response<vector::HealthCheckResponse>, Status> {
        Ok(Response::new(vector::HealthCheckResponse {
            status: vector::ServingStatus::Serving.into(),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::super::convert::json_to_event_wrapper;
    use super::*;
    use crate::transport::vector_compat::proto::vector::vector_server::Vector as _;

    /// A `PushEvents` request carrying `n` log events.
    fn push_request(n: usize) -> Request<vector::PushEventsRequest> {
        let events = (0..n)
            .map(|seq| json_to_event_wrapper(&serde_json::json!({ "seq": seq })))
            .collect();
        Request::new(vector::PushEventsRequest { events })
    }

    /// A message already in the receive queue ahead of the request.
    fn queued(seq: u64) -> Message<GrpcToken> {
        Message {
            key: None,
            payload: bytes::Bytes::from_static(b"{}"),
            token: GrpcToken::new(seq),
            timestamp_ms: None,
            format: PayloadFormat::Json,
            headers: Vec::new(),
        }
    }

    /// A request the receiver closes under while it waits for buffer space is
    /// refused whole, naming the close, with none of its events queued -- so
    /// Vector's retry of the whole request duplicates nothing.
    #[tokio::test]
    async fn a_request_the_receiver_closes_under_queues_none_of_its_events() {
        let (tx, mut rx) = mpsc::channel(4);
        // Two slots taken, so a three-event request cannot fit yet.
        for seq in 0..2 {
            tx.try_send(queued(seq)).expect("room for the queued pair");
        }
        let service = Arc::new(VectorCompatService::new(tx, Arc::new(AtomicU64::new(0))));
        let pushing = tokio::spawn({
            let service = Arc::clone(&service);
            async move { service.push_events(push_request(3)).await }
        });
        // Let the push take what room there is and wait on the rest.
        for _ in 0..3 {
            tokio::task::yield_now().await;
        }

        rx.close();
        let refused = pushing
            .await
            .expect("push task")
            .expect_err("a closed receiver refuses the push");
        let mut in_queue = 0;
        while rx.recv().await.is_some() {
            in_queue += 1;
        }

        assert_eq!(refused.code(), tonic::Code::Unavailable);
        assert_eq!(refused.message(), "receiver closed");
        assert_eq!(
            in_queue, 2,
            "only the two messages queued before the request; none of its three events"
        );
    }

    /// A request larger than the whole receive buffer still gets through,
    /// queued as room frees up.
    #[tokio::test]
    async fn a_request_larger_than_the_buffer_is_delivered() {
        let (tx, mut rx) = mpsc::channel(2);
        let service = Arc::new(VectorCompatService::new(tx, Arc::new(AtomicU64::new(0))));
        let pushing = tokio::spawn({
            let service = Arc::clone(&service);
            async move { service.push_events(push_request(5)).await }
        });

        let mut received = 0;
        while received < 5 {
            let message = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("the push keeps queueing")
                .expect("queue open");
            assert_eq!(message.format, PayloadFormat::Json);
            received += 1;
        }

        assert!(pushing.await.expect("push task").is_ok());
    }

    /// A push cancelled while it waits for room counts out the bytes of the
    /// events it never queued, whether or not it fits the buffer whole.
    #[tokio::test]
    async fn a_cancelled_push_leaves_no_bytes_behind() {
        // (events, messages queued ahead, events queued before the push waits)
        for (events, ahead, landed) in [(3, 2, 0), (5, 1, 3)] {
            let (tx, mut rx) = mpsc::channel(4);
            for seq in 0..ahead {
                tx.try_send(queued(seq)).expect("room ahead of the push");
            }
            let budget = Arc::new(QueueBytes::new(1 << 20));
            let service = VectorCompatService::new(tx, Arc::new(AtomicU64::new(0)))
                .with_queue_bytes(Arc::clone(&budget));
            {
                let mut push = std::pin::pin!(service.push_events(push_request(events)));
                let mut once = std::task::Context::from_waker(std::task::Waker::noop());
                assert!(
                    push.as_mut().poll(&mut once).is_pending(),
                    "{events} events wait"
                );
                assert!(budget.queued() > 0, "{events} events are counted in");
            }

            rx.close();
            let (mut bytes, mut pushed) = (0, 0);
            while let Some(message) = rx.recv().await {
                if message.payload.as_ref() != b"{}" {
                    bytes += message.payload.len() as u64;
                    pushed += 1;
                }
            }
            assert_eq!(pushed, landed, "{events} events");
            assert_eq!(budget.queued(), bytes, "{events} events");
        }
    }

    /// With the governor holding intake, a `PushEvents` is refused with
    /// `Unavailable`, which Vector retries, and none of its events are queued.
    #[cfg(feature = "governor")]
    #[tokio::test]
    async fn a_push_while_the_governor_holds_is_refused_and_queues_nothing() {
        use crate::governor::{Hysteresis, MemoryPressureSource, PressureSource, UnifiedPressure};
        use crate::memory::{MemoryGuard, MemoryGuardConfig, UsageSource};
        use crate::transport::error::TransportError;
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::vector_compat::VectorCompatClient;
        use crate::transport::{TransportBase, TransportReceiver};

        // Pinned to the reservation counter so 950/1000 is the ratio, not the
        // host's own memory usage.
        let guard = Arc::new(MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1000,
                pressure_threshold: 0.80,
                ..Default::default()
            },
            UsageSource::Reservations,
        ));
        guard.add_bytes(950);
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::new(MemoryPressureSource::new(Arc::clone(&guard))) as Arc<dyn PressureSource>],
            Hysteresis::new(0.80, 0.65).expect("valid band"),
        ));
        assert!(pressure.should_hold(), "pinned-high governor must hold");

        let server = GrpcTransport::with_pressure(
            &GrpcConfig::server("127.0.0.1:0").with_vector_compat(),
            Some(pressure),
        )
        .await
        .expect("Vector-compat server");
        let addr = server.local_addr().expect("server bound");
        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");

        let pushed = client.send_events(&[serde_json::json!({ "seq": 1 })]).await;
        std::assert_matches!(pushed, Err(TransportError::Send(ref message)) if message.contains("under pressure"),
            "a push under pressure must be refused as held, got {pushed:?}");
        assert!(
            server.recv(10).await.expect("recv").records.is_empty(),
            "a refused push queues nothing"
        );
        let _ = server.close().await;
    }

    /// Events a `PushEvents` queues count as received, as a native push does.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn queued_events_count_as_received() {
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::vector_compat::VectorCompatClient;
        use crate::transport::{TransportBase, TransportReceiver};

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        // Current-thread runtime: the server's tasks run on this thread and see it.
        let _local = metrics::set_default_local_recorder(&recorder);

        let server = GrpcTransport::new(&GrpcConfig::server("127.0.0.1:0").with_vector_compat())
            .await
            .expect("Vector-compat server");
        let addr = server.local_addr().expect("server bound");
        let client = VectorCompatClient::connect_lazy(&format!("http://{addr}")).expect("client");
        let events: Vec<_> = (0..3)
            .map(|seq| serde_json::json!({ "seq": seq }))
            .collect();
        client.send_events(&events).await.expect("push");
        let records = server.recv(10).await.expect("recv").records;
        assert_eq!(records.len(), 3);
        let bytes: usize = records.iter().map(|r| r.payload.len()).sum();

        let rendered = handle.render();
        let value = |name: &str| -> Option<f64> {
            let series = format!("{name}{{transport=\"grpc\"}} ");
            rendered
                .lines()
                .find_map(|line| line.strip_prefix(series.as_str())?.parse().ok())
        };
        assert_eq!(
            value("transport_received_events_total"),
            Some(3.0),
            "three events were queued:\n{rendered}"
        );
        assert_eq!(
            value("transport_received_bytes_total"),
            Some(f64::from(u32::try_from(bytes).expect("small"))),
            "the queued payload bytes:\n{rendered}"
        );
        let _ = server.close().await;
    }

    /// Metric events and empty ones are counted by reason, and never for a request
    /// that is refused.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn events_that_are_no_records_are_counted() {
        let metric = || event::EventWrapper {
            event: Some(event::event_wrapper::Event::Metric(event::Metric::default())),
        };
        let nothing = || event::EventWrapper { event: None };
        let log = || json_to_event_wrapper(&serde_json::json!({ "a": 1 }));
        for (events, is_open, want) in [
            (vec![metric(), metric()], true, [Some(2), None]),
            (vec![metric(), log(), nothing()], true, [Some(1), Some(1)]),
            (vec![log()], true, [None, None]),
            (vec![metric(), log()], false, [None, None]),
            (vec![metric()], false, [None, None]),
        ] {
            let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
            let local = metrics::set_default_local_recorder(&recorder);
            let (tx, mut rx) = mpsc::channel(4);
            if !is_open {
                rx.close();
            }
            let service = VectorCompatService::new(tx, Arc::new(AtomicU64::new(0)));
            let what = format!("{events:?}");
            let request = Request::new(vector::PushEventsRequest { events });
            let pushed = service.push_events(request).await;
            drop(local);
            assert_eq!(pushed.is_ok(), is_open, "{what}");
            let rendered = recorder.handle().render();
            let counted = ["metric_event", "empty_event"].map(|reason| {
                let labels = format!("{{transport=\"grpc\",reason=\"{reason}\"}} ");
                let series = format!("transport_dropped_total{labels}");
                let mut lines = rendered.lines();
                lines.find_map(|line| line.strip_prefix(&*series)?.parse::<u64>().ok())
            });
            assert_eq!(counted, want, "{what}: {rendered}");
        }
    }

    /// An armed source counts a metric event once, however often its push comes
    /// again for a log that was released as failed.
    #[cfg(feature = "metrics")]
    #[tokio::test]
    async fn an_event_of_a_push_sent_again_is_counted_once() {
        use crate::transport::grpc::{GrpcConfig, GrpcTransport};
        use crate::transport::{TransportBase, TransportReceiver};

        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        // Current-thread runtime: the server's tasks run on this thread and see it.
        let _local = metrics::set_default_local_recorder(&recorder);
        let mut config = GrpcConfig::server("127.0.0.1:0").with_vector_compat();
        config.recv_timeout_ms = 60_000;
        let server = GrpcTransport::builder(&config).armed(true).start().await;
        let server = server.unwrap();
        let url = format!("http://{}", server.local_addr().unwrap());
        let mut client = vector::vector_client::VectorClient::connect(url)
            .await
            .unwrap();
        let events = vec![
            event::EventWrapper {
                event: Some(event::event_wrapper::Event::Metric(event::Metric::default())),
            },
            json_to_event_wrapper(&serde_json::json!({ "a": 1 })),
        ];
        for outcome in [DeliveryStatus::Errored, DeliveryStatus::Delivered] {
            let events = events.clone();
            let release = async {
                let batch = server.recv(10).await.unwrap();
                assert_eq!(batch.records.len(), 1);
                server.release(&batch.commit_tokens, outcome).await.unwrap();
            };
            let push = client.push_events(vector::PushEventsRequest { events });
            let (pushed, ()) = tokio::join!(push, release);
            assert_eq!(pushed.is_ok(), outcome == DeliveryStatus::Delivered);
        }
        let rendered = recorder.handle().render();
        let line = "transport_dropped_total{transport=\"grpc\",reason=\"metric_event\"} 1\n";
        assert!(rendered.contains(line), "{rendered}");
        server.close().await.unwrap();
    }
}
