// Project:   scalo
// File:      src/tiered_sink/sender.rs
// Purpose:   A tiered sink where a transport sender goes
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! [`TieredSender`], what the transport factory wraps a sender in when its
//! config has a `tiered` section.

use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::RwLock;

use super::{TieredSink, TieredSinkConfig, TieredSinkError, WhenFull};
use crate::transport::ack::{DeadLetterReason, SinkConfirmation};
use crate::transport::{
    DeliveryGuarantee, PayloadFormat, Record, RecordMeta, SendResult, TransportBase,
    TransportError, TransportResult, TransportSender,
};

/// A [`TieredSink`] that is itself a [`TransportSender`]. `Ok` means the wrapped
/// sender took the record or it's in the spool, to be sent when the drain can.
/// Under `when_full: drop_newest` it can also mean the record was dropped.
pub(crate) struct TieredSender<S: TransportSender> {
    /// `None` once closed. A send holds the read half, so a close waits for it.
    sink: RwLock<Option<TieredSink<S>>>,
    /// The sender `sink` wraps.
    far: Arc<S>,
    sync_on_spill: bool,
    drops: bool,
}

impl<S: TransportSender + 'static> TieredSender<S> {
    /// # Errors
    ///
    /// [`TransportError::Config`] when the spool can't be opened.
    pub(crate) async fn new(sender: S, config: TieredSinkConfig) -> TransportResult<Self> {
        let sync_on_spill = config.sync_on_spill;
        let drops = config.when_full == WhenFull::DropNewest;
        let sink = TieredSink::new(sender, config)
            .await
            .map_err(|e| TransportError::Config(format!("tiered: {e}")))?;
        Ok(Self {
            far: sink.sender(),
            sink: RwLock::new(Some(sink)),
            sync_on_spill,
            drops,
        })
    }

    /// Send records none of which the wrapped sender names as a dead letter.
    async fn deliver(&self, records: &[Record]) -> SendResult {
        let sink = self.sink.read().await;
        let Some(sink) = sink.as_ref() else {
            return SendResult::Fatal(TransportError::Closed);
        };
        match sink.send_batch(records).await {
            Ok(()) => SendResult::Ok,
            // The sink gives this reason for a `FilteredDlq`, and for a
            // `Reject` the destination's own.
            Err(TieredSinkError::DeadLetter(why))
                if why == DeadLetterReason::Rejected.to_string() =>
            {
                SendResult::FilteredDlq
            }
            Err(TieredSinkError::DeadLetter(why)) => SendResult::Reject(TransportError::Send(why)),
            Err(TieredSinkError::Sink(why)) => SendResult::Fatal(TransportError::Send(why)),
            // Nothing took the records, and room or the disk can come back.
            Err(e) => {
                tracing::debug!(error = %e, "tiered sender refused a block");
                SendResult::Backpressured
            }
        }
    }
}

impl<S: TransportSender + 'static> TransportBase for TieredSender<S> {
    /// Wait for the sends and the drain in flight, sync the spool and close the
    /// wrapped sender. What's spooled replays when the spool is next opened.
    async fn close(&self) -> TransportResult<()> {
        let Some(sink) = self.sink.write().await.take() else {
            return Ok(());
        };
        let synced = sink.sync().await;
        sink.shutdown().await;
        self.far.close().await?;
        synced.map_err(|e| TransportError::Internal(format!("tiered: {e}")))
    }

    /// Healthy while either tier can take a record.
    fn is_healthy(&self) -> bool {
        // Only a close holds the whole lock.
        self.sink.try_read().is_ok_and(|sink| {
            sink.as_ref()
                .is_some_and(|sink| self.far.is_healthy() || sink.has_room())
        })
    }

    fn name(&self) -> &'static str {
        "tiered"
    }

    /// At most `Written`, because an `Ok` can be a spill, and
    /// `FireAndForget` when it can be a drop.
    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        let most = if self.drops {
            DeliveryGuarantee::FireAndForget
        } else {
            DeliveryGuarantee::Written
        };
        self.far.delivery_guarantee().min(most)
    }
}

impl<S: TransportSender + 'static> TransportSender for TieredSender<S> {
    async fn send(&self, destination: &str, payload: Bytes) -> SendResult {
        let record = Record {
            payload,
            key: (!destination.is_empty()).then(|| destination.into()),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        };
        self.send_record(&record).await
    }

    async fn send_record(&self, record: &Record) -> SendResult {
        self.send_batch(std::slice::from_ref(record)).await
    }

    async fn send_batch(&self, records: &[Record]) -> SendResult {
        let dead = |record: &Record| self.far.dead_letter_reason(record).is_some();
        if !records.iter().any(dead) {
            return self.deliver(records).await;
        }
        // The sink fails a whole block for one of these, so the rest go alone.
        let rest: Vec<Record> = records.iter().filter(|r| !dead(r)).cloned().collect();
        match self.deliver(&rest).await {
            SendResult::Ok => SendResult::FilteredDlq,
            result => result,
        }
    }

    /// `Local` only when every spill is synced before its `Ok`.
    fn confirms_delivery(&self) -> SinkConfirmation {
        if self.sync_on_spill && !self.drops {
            self.far
                .confirms_delivery()
                .weakest(SinkConfirmation::Local)
        } else {
            SinkConfirmation::None
        }
    }

    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        self.far.dead_letter_reason(record)
    }

    fn needs_refresh(&self, cause: &TransportError) -> bool {
        self.far.needs_refresh(cause)
    }

    async fn refresh(&self) -> TransportResult<()> {
        self.far.refresh().await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use parking_lot::Mutex;

    use super::*;

    /// Answers each record with `answer`, and keeps what it took.
    #[derive(Clone)]
    struct Far {
        answer: Arc<Mutex<SendResult>>,
        took: Arc<Mutex<Vec<Bytes>>>,
        calls: Arc<AtomicUsize>,
    }

    impl Far {
        fn answering(answer: SendResult) -> Self {
            Self {
                answer: Arc::new(Mutex::new(answer)),
                took: Arc::default(),
                calls: Arc::default(),
            }
        }

        fn took(&self) -> Vec<Bytes> {
            self.took.lock().clone()
        }

        fn calls(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl TransportBase for Far {
        async fn close(&self) -> TransportResult<()> {
            Ok(())
        }

        fn is_healthy(&self) -> bool {
            self.answer.lock().is_ok()
        }

        fn name(&self) -> &'static str {
            "far"
        }

        fn delivery_guarantee(&self) -> DeliveryGuarantee {
            DeliveryGuarantee::Acknowledged
        }
    }

    impl TransportSender for Far {
        async fn send(&self, _: &str, payload: Bytes) -> SendResult {
            self.calls.fetch_add(1, Ordering::Relaxed);
            let answer = self.answer.lock().clone();
            if answer.is_ok() {
                self.took.lock().push(payload);
            }
            answer
        }

        fn confirms_delivery(&self) -> SinkConfirmation {
            SinkConfirmation::Remote
        }

        fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
            (record.payload == "bad").then_some(DeadLetterReason::OutboundFilter)
        }
    }

    fn records(payloads: &[&'static str]) -> Vec<Record> {
        let record = |payload: &&'static str| Record {
            payload: Bytes::from_static(payload.as_bytes()),
            key: Some("events".into()),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::Auto,
            },
        };
        payloads.iter().map(record).collect()
    }

    async fn tiered(far: &Far, spool: &std::path::Path) -> TieredSender<Far> {
        let mut config = TieredSinkConfig::new(spool);
        config.circuit_reset_timeout_ms = 50;
        config.drain_interval_ms = 10;
        TieredSender::new(far.clone(), config).await.unwrap()
    }

    /// Each answer from the destination, what the caller is told, and whether
    /// the record is in the spool.
    #[tokio::test]
    async fn a_busy_destination_is_ok_because_the_record_is_spooled() {
        let error = || TransportError::Send("no".into());
        let cases = [
            (SendResult::Ok, "Ok", 0),
            (SendResult::Backpressured, "Ok", 1),
            (SendResult::RetryAfter(Duration::from_secs(9)), "Ok", 1),
            (SendResult::Fatal(error()), "Fatal", 0),
            (SendResult::Reject(error()), "Reject", 0),
            (SendResult::FilteredDlq, "FilteredDlq", 0),
        ];
        for (answer, want, spooled) in cases {
            let dir = tempfile::tempdir().unwrap();
            let name = format!("{answer:?}");
            let far = Far::answering(answer);
            let sender = tiered(&far, &dir.path().join("spool")).await;
            let got = sender.send("events", Bytes::from_static(b"one")).await;
            assert!(format!("{got:?}").starts_with(want), "{name}: {got:?}");
            let held = sender.sink.read().await.as_ref().unwrap().spool_len().await;
            assert_eq!(held, spooled, "{name}");
            assert!(sender.is_healthy(), "{name}: the spool has room");
        }
    }

    #[tokio::test]
    async fn a_block_with_a_dead_letter_sends_the_rest_once() {
        let dir = tempfile::tempdir().unwrap();
        let far = Far::answering(SendResult::Ok);
        let sender = tiered(&far, &dir.path().join("spool")).await;
        let got = sender.send_batch(&records(&["one", "bad", "two"])).await;
        assert!(got.is_filtered_dlq(), "{got:?}");
        assert_eq!(far.took(), ["one", "two"]);

        // The destination's own answer names no record, so none is sent again.
        *far.answer.lock() = SendResult::FilteredDlq;
        let got = sender.send_batch(&records(&["three", "four"])).await;
        assert!(got.is_filtered_dlq(), "{got:?}");
        assert_eq!(far.calls(), 4);
    }

    /// What an `Ok` proves under each spool setting, and the health of a full
    /// spool with its destination down.
    #[tokio::test]
    async fn it_claims_no_more_than_the_spool_does() {
        use DeliveryGuarantee::{FireAndForget, Written};
        let cases = [
            (false, WhenFull::Block, Written, SinkConfirmation::None),
            (true, WhenFull::Block, Written, SinkConfirmation::Local),
            (
                true,
                WhenFull::DropNewest,
                FireAndForget,
                SinkConfirmation::None,
            ),
        ];
        for (sync_on_spill, when_full, guarantee, confirms) in cases {
            let name = format!("sync {sync_on_spill}, {when_full:?}");
            let dir = tempfile::tempdir().unwrap();
            let mut config = TieredSinkConfig::new(dir.path().join("spool"));
            config.sync_on_spill = sync_on_spill;
            config.when_full = when_full;
            config.max_spool_items = Some(1);
            let far = Far::answering(SendResult::Backpressured);
            let sender = TieredSender::new(far, config).await.unwrap();
            assert_eq!(sender.delivery_guarantee(), guarantee, "{name}");
            assert_eq!(sender.confirms_delivery(), confirms, "{name}");
            assert!(sender.is_healthy(), "{name}");
            assert!(
                sender.send_batch(&records(&["one"])).await.is_ok(),
                "{name}"
            );
            assert!(!sender.is_healthy(), "{name}: the spool is full");
        }
    }

    /// A closed sender takes no more, and its spool replays in the next one.
    #[tokio::test]
    async fn a_closed_senders_spool_replays_in_the_next() {
        let dir = tempfile::tempdir().unwrap();
        let spool = dir.path().join("spool");
        let far = Far::answering(SendResult::Backpressured);
        let sender = tiered(&far, &spool).await;
        assert!(sender.send_batch(&records(&["one", "two"])).await.is_ok());
        sender.close().await.unwrap();
        sender.close().await.expect("a second close does nothing");
        assert!(sender.send_batch(&records(&["late"])).await.is_fatal());
        assert!(!sender.is_healthy());

        *far.answer.lock() = SendResult::Ok;
        let _next = tiered(&far, &spool).await;
        tokio::time::timeout(Duration::from_secs(20), async {
            while far.took().len() < 2 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the spool drains");
        assert_eq!(far.took(), ["one", "two"]);
    }

    /// The factory wraps the sender a `tiered` section is beside, and refuses
    /// one whose `delivery` still asks for an acknowledgement.
    #[cfg(feature = "transport-file")]
    #[tokio::test]
    async fn the_factory_builds_a_tiered_route() {
        use crate::transport::{AnySender, TransportConfig};

        let dir = tempfile::tempdir().unwrap();
        let config = |delivery: &str| -> TransportConfig {
            serde_json::from_value(serde_json::json!({
                "type": "file",
                "delivery": delivery,
                "file": {"path": dir.path().join("out.ndjson")},
                "tiered": {"spool_path": dir.path().join("spool")},
            }))
            .expect("the config parses")
        };
        let refused = AnySender::from_transport_config(&config("ack")).await;
        let why = refused.err().expect("a spill isn't an ack").to_string();
        assert!(why.contains("delivery"), "{why}");

        let sender = AnySender::from_transport_config(&config("flush"))
            .await
            .unwrap();
        assert_eq!(sender.name(), "tiered");
        assert!(sender.send("", Bytes::from_static(b"{}")).await.is_ok());
        sender.close().await.unwrap();
        let out = std::fs::read_to_string(dir.path().join("out.ndjson")).unwrap();
        assert_eq!(out, "{}\n");
    }
}
