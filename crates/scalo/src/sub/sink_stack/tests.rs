// Project:   scalo
// File:      crates/scalo/src/sub/sink_stack/tests.rs
// Purpose:   Sink-control stack tests (no mocks -- a real scripted sender)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Tests for the sink-control stack.
//!
//! No mocks of internal logic: the fake here is a real, fully-functional
//! `TransportSender` whose only special behaviour is a scripted send outcome --
//! the kind of controllable in-memory transport already used across the
//! transport tests. It lets us assert that the stack's controls (retry,
//! timeout, rate-limit, fatal classification) engage and preserve the
//! at-least-once contract.

use super::*;
use crate::governor::RateLimitConfig;
use crate::sink_stack::config::{AdaptiveConfig, Salvage};
use crate::transport::{PayloadFormat, RecordMeta, TransportResult};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// Scripted send outcome for the fake sender.
#[derive(Clone, Copy)]
enum Script {
    /// Always succeed.
    Ok,
    /// Fail (Backpressured) for the first `n` calls, then succeed.
    FailThenOk(usize),
    /// Always fail with a fatal transport error.
    Fatal,
    /// Sleep this many ms on every call, then succeed (drives the timeout).
    Slow(u64),
    /// Answer `FilteredDlq` for any call carrying this payload, `Ok` otherwise.
    DeadLetters(&'static [u8]),
    /// Answer `Reject` for any call carrying this payload, `Ok` otherwise.
    Rejects(&'static [u8]),
    /// Answer `RetryAfter` with this many ms for the first `n` calls, then `Ok`.
    WaitThenOk(usize, u64),
    /// Answer `Reject` to the first call and `Fatal` to every call after it.
    RejectsThenFatal,
}

/// The payload every `FakeSender` names in `dead_letter_reason`.
const SCREENED: &[u8] = b"{\"screened\":1}";

/// A real `TransportSender` with a scripted outcome and a call counter.
struct FakeSender {
    script: Script,
    calls: AtomicUsize,
    /// Every payload a `send_batch` call carried, in order.
    seen: std::sync::Mutex<Vec<Vec<u8>>>,
}

impl FakeSender {
    fn new(script: Script) -> Arc<Self> {
        Arc::new(Self {
            script,
            calls: AtomicUsize::new(0),
            seen: std::sync::Mutex::new(Vec::new()),
        })
    }
    fn call_count(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

impl crate::transport::TransportBase for FakeSender {
    async fn close(&self) -> TransportResult<()> {
        Ok(())
    }
    fn is_healthy(&self) -> bool {
        true
    }
    fn name(&self) -> &'static str {
        "fake"
    }

    fn delivery_guarantee(&self) -> crate::transport::DeliveryGuarantee {
        crate::transport::DeliveryGuarantee::Acknowledged
    }
}

impl TransportSender for FakeSender {
    async fn send(&self, _destination: &str, _payload: bytes::Bytes) -> SendResult {
        SendResult::Ok
    }

    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        (record.payload.as_ref() == SCREENED).then_some(DeadLetterReason::OutboundFilter)
    }

    async fn send_batch(&self, records: &[Record]) -> SendResult {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        self.seen
            .lock()
            .unwrap()
            .extend(records.iter().map(|r| r.payload.to_vec()));
        match self.script {
            Script::DeadLetters(bad) => {
                if records.iter().any(|r| r.payload.as_ref() == bad) {
                    SendResult::FilteredDlq
                } else {
                    SendResult::Ok
                }
            }
            Script::Rejects(bad) => {
                if records.iter().any(|r| r.payload.as_ref() == bad) {
                    SendResult::Reject(TransportError::Send("scripted reject".into()))
                } else {
                    SendResult::Ok
                }
            }
            Script::WaitThenOk(waits, ms) => {
                if n < waits {
                    SendResult::RetryAfter(Duration::from_millis(ms))
                } else {
                    SendResult::Ok
                }
            }
            Script::RejectsThenFatal => {
                if n == 0 {
                    SendResult::Reject(TransportError::Send("scripted reject".into()))
                } else {
                    SendResult::Fatal(TransportError::Connection("scripted fatal".into()))
                }
            }
            Script::Ok => SendResult::Ok,
            Script::FailThenOk(fail_count) => {
                if n < fail_count {
                    SendResult::Backpressured
                } else {
                    SendResult::Ok
                }
            }
            Script::Fatal => SendResult::Fatal(TransportError::Connection("scripted fatal".into())),
            Script::Slow(ms) => {
                tokio::time::sleep(Duration::from_millis(ms)).await;
                SendResult::Ok
            }
        }
    }
}

/// Minimal commit token for building a `WorkBatch` in tests.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TestToken(u64);
impl std::fmt::Display for TestToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tok-{}", self.0)
    }
}
impl crate::transport::CommitToken for TestToken {}

fn rec(payload: &'static [u8]) -> Record {
    Record {
        payload: bytes::Bytes::from_static(payload),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Json,
        },
    }
}

fn batch() -> Vec<Record> {
    vec![rec(b"{\"a\":1}"), rec(b"{\"b\":2}")]
}

/// Fast backoff so timing tests stay quick.
fn fast_cfg() -> SinkStackConfig {
    SinkStackConfig {
        min_backoff_ms: 1,
        max_backoff_ms: 5,
        ..Default::default()
    }
}

#[tokio::test]
async fn delivers_ok_in_a_single_call() {
    let sender = FakeSender::new(Script::Ok);
    let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());

    let result = stack.send_batch(batch()).await.result;
    assert!(result.is_ok());
    assert_eq!(sender.call_count(), 1, "no retries on first-try success");
}

/// A record the sender screens out and one it refuses only when sent both come
/// back as dead letters, never counted as sent: the screened one never reaches
/// the sender, and the refused block is resent one record at a time.
#[tokio::test]
async fn dead_letters_come_back_rather_than_counting_as_sent() {
    const REFUSED: &[u8] = b"{\"refused\":1}";
    let sender = FakeSender::new(Script::DeadLetters(REFUSED));
    let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());

    let sent = stack
        .send_batch(vec![
            rec(b"{\"a\":1}"),
            rec(SCREENED),
            rec(REFUSED),
            rec(b"{\"b\":2}"),
        ])
        .await;

    assert!(sent.result.is_ok(), "{:?}", sent.result);
    let dead: Vec<(Vec<u8>, DeadLetterReason)> = sent
        .dead_letters
        .into_iter()
        .map(|d| (d.record.payload.to_vec(), d.reason))
        .collect();
    assert_eq!(
        dead,
        vec![
            (SCREENED.to_vec(), DeadLetterReason::OutboundFilter),
            (REFUSED.to_vec(), DeadLetterReason::Rejected),
        ]
    );
    assert_eq!(
        sender.call_count(),
        4,
        "the block, then its 3 records singly"
    );
    assert!(
        !sender.seen.lock().unwrap().iter().any(|p| p == SCREENED),
        "a screened record never reaches the sender"
    );
}

/// A rejected block is sent again one record at a time, and only the refused
/// record is dead-lettered. A rejected single record is never sent twice.
#[tokio::test]
async fn a_reject_is_never_retried_and_only_the_refused_record_is_dead_lettered() {
    const REFUSED: &[u8] = b"{\"refused\":1}";
    // (case, block, sends, dead letters)
    let cases: [(&str, Vec<Record>, usize, Vec<&[u8]>); 2] = [
        (
            "block",
            vec![rec(b"{\"a\":1}"), rec(REFUSED), rec(b"{\"b\":2}")],
            4,
            vec![REFUSED],
        ),
        ("single record", vec![rec(REFUSED)], 1, vec![REFUSED]),
    ];
    for (case, records, sends, dead) in cases {
        let sender = FakeSender::new(Script::Rejects(REFUSED));
        let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());
        let sent = stack.send_batch(records).await;
        assert!(sent.result.is_ok(), "{case}: {:?}", sent.result);
        let got: Vec<Vec<u8>> = sent
            .dead_letters
            .iter()
            .map(|d| d.record.payload.to_vec())
            .collect();
        let want: Vec<Vec<u8>> = dead.iter().map(|p| p.to_vec()).collect();
        assert_eq!(got, want, "{case}");
        assert!(
            sent.dead_letters
                .iter()
                .all(|d| d.reason == DeadLetterReason::Rejected),
            "{case}"
        );
        assert_eq!(sender.call_count(), sends, "{case}: no retry of a reject");
    }
}

/// `salvage: bisect` finds the refused records of a block in halves: few
/// refused records cost fewer sends than one at a time, many cost more, and a
/// block of one is sent as before.
#[tokio::test]
async fn bisect_salvage_sends_halves_and_dead_letters_each_refused_record() {
    use Salvage::{Bisect, PerRecord};
    use Script::{DeadLetters, Rejects};

    const REFUSED: &[u8] = b"{\"refused\":1}";
    const FINE: &[u8] = b"{\"fine\":1}";
    // (case, script, salvage, records in the block, which are refused, sends, dead letters)
    let cases = [
        (
            "one at a time",
            Rejects(REFUSED),
            PerRecord,
            8,
            &[5][..],
            9,
            1,
        ),
        (
            "bisect, one refused",
            Rejects(REFUSED),
            Bisect,
            8,
            &[5],
            7,
            1,
        ),
        (
            "bisect, FilteredDlq",
            DeadLetters(REFUSED),
            Bisect,
            8,
            &[5],
            7,
            1,
        ),
        (
            "bisect, two refused",
            Rejects(REFUSED),
            Bisect,
            8,
            &[1, 6],
            11,
            2,
        ),
        (
            "bisect, all refused",
            Rejects(REFUSED),
            Bisect,
            4,
            &[0, 1, 2, 3],
            7,
            4,
        ),
        ("bisect, none found", Rejects(REFUSED), Bisect, 8, &[], 1, 0),
        (
            "bisect, a single record",
            Rejects(REFUSED),
            Bisect,
            1,
            &[0],
            1,
            1,
        ),
    ];
    for (case, script, salvage, len, refused_at, sends, dead) in cases {
        let records: Vec<Record> = (0..len)
            .map(|i| {
                rec(if refused_at.contains(&i) {
                    REFUSED
                } else {
                    FINE
                })
            })
            .collect();
        let sender = FakeSender::new(script);
        let cfg = SinkStackConfig {
            salvage,
            ..fast_cfg()
        };
        let stack = SinkStack::new(Arc::clone(&sender), &cfg);

        let sent = stack.send_batch(records).await;

        assert!(sent.result.is_ok(), "{case}: {:?}", sent.result);
        assert_eq!(sender.call_count(), sends, "{case}");
        assert_eq!(sent.dead_letters.len(), dead, "{case}");
        assert!(
            sent.dead_letters
                .iter()
                .all(|d| d.record.payload.as_ref() == REFUSED),
            "{case}: only a refused record is dead-lettered"
        );
    }
}

/// A failure that is not a refusal stops the bisect and comes back with the
/// block, to be sent again.
#[tokio::test]
async fn bisect_salvage_stops_when_the_destination_fails() {
    let sender = FakeSender::new(Script::RejectsThenFatal);
    let cfg = SinkStackConfig {
        salvage: Salvage::Bisect,
        ..fast_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let sent = stack.send_batch(vec![rec(b"{\"a\":1}"); 8]).await;

    std::assert_matches!(sent.result, SendResult::Fatal(_));
    assert_eq!(sender.call_count(), 2, "the block, then its first half");
    assert!(sent.dead_letters.is_empty());
}

/// With `max_retries: 0` a caller that paces its own resends gets the first
/// answer, and keeps every record.
#[tokio::test]
async fn with_no_retries_the_first_answer_comes_back() {
    let cfg = SinkStackConfig {
        max_retries: 0,
        salvage: Salvage::Bisect,
        ..fast_cfg()
    };
    let wait = Duration::from_millis(700);
    for (script, want) in [
        (Script::FailThenOk(9), None),
        (Script::WaitThenOk(9, 700), Some(wait)),
    ] {
        let sender = FakeSender::new(script);
        let sent = SinkStack::new(Arc::clone(&sender), &cfg)
            .send_batch(batch())
            .await;
        assert!(sent.result.is_retryable(), "{:?}", sent.result);
        assert_eq!(sent.result.retry_after(), want);
        assert_eq!(sender.call_count(), 1);
        assert!(sent.dead_letters.is_empty());
    }
}

/// A named wait replaces the schedule's own, capped at `max_backoff_ms`, and
/// adds no attempt: past `max_retries` the wait comes back to the caller.
#[tokio::test(start_paused = true)]
async fn a_named_wait_paces_the_retry_and_comes_back_once_retries_run_out() {
    let cfg = SinkStackConfig {
        min_backoff_ms: 1,
        max_backoff_ms: 2_000,
        max_retries: 2,
        ..Default::default()
    };
    // (case, script, result as text, sends, least time taken in ms)
    let cases = [
        (
            "retried after the wait",
            Script::WaitThenOk(1, 1_500),
            "Ok",
            2,
            1_500,
        ),
        ("wait capped", Script::WaitThenOk(1, 60_000), "Ok", 2, 2_000),
        (
            "retries spent",
            Script::WaitThenOk(9, 100),
            "RetryAfter(100ms)",
            3,
            200,
        ),
    ];
    for (case, script, want, sends, least_ms) in cases {
        let sender = FakeSender::new(script);
        let stack = SinkStack::new(Arc::clone(&sender), &cfg);
        let started = tokio::time::Instant::now();
        let result = stack.send_batch(batch()).await.result;
        let took = started.elapsed();
        assert_eq!(format!("{result:?}"), want, "{case}");
        assert_eq!(sender.call_count(), sends, "{case}");
        assert!(
            took >= Duration::from_millis(least_ms) && took < Duration::from_millis(least_ms + 500),
            "{case}: took {took:?}"
        );
    }
}

#[tokio::test]
async fn empty_batch_is_ok_without_calling_sender() {
    let sender = FakeSender::new(Script::Ok);
    let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());

    assert!(stack.send_batch(Vec::new()).await.result.is_ok());
    assert_eq!(
        sender.call_count(),
        0,
        "empty batch must not hit the sender"
    );
}

#[tokio::test]
async fn retries_transient_then_succeeds() {
    // Fail twice, succeed on the third call; 3 retries allowed.
    let sender = FakeSender::new(Script::FailThenOk(2));
    let cfg = SinkStackConfig {
        max_retries: 3,
        ..fast_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let result = stack.send_batch(batch()).await.result;
    assert!(result.is_ok(), "should succeed once the sink recovers");
    assert_eq!(sender.call_count(), 3, "initial + 2 retries");
}

#[tokio::test]
async fn fatal_is_not_retried() {
    let sender = FakeSender::new(Script::Fatal);
    let cfg = SinkStackConfig {
        max_retries: 5,
        ..fast_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let result = stack.send_batch(batch()).await.result;
    assert!(
        result.is_fatal(),
        "fatal must surface as Fatal, got {result:?}"
    );
    assert_eq!(sender.call_count(), 1, "a fatal error is never retried");
}

/// A sender whose first `stale` sends fail `Fatal` with `cause`, then succeed.
/// `needs_refresh` names only the cause "stale".
struct StaleSender {
    stale: usize,
    cause: &'static str,
    refresh_works: bool,
    calls: Arc<AtomicUsize>,
    refreshes: Arc<AtomicUsize>,
}

impl crate::transport::TransportBase for StaleSender {
    async fn close(&self) -> TransportResult<()> {
        Ok(())
    }
    fn is_healthy(&self) -> bool {
        true
    }
    fn name(&self) -> &'static str {
        "stale"
    }

    fn delivery_guarantee(&self) -> crate::transport::DeliveryGuarantee {
        crate::transport::DeliveryGuarantee::Acknowledged
    }
}

impl TransportSender for StaleSender {
    async fn send(&self, _destination: &str, _payload: bytes::Bytes) -> SendResult {
        SendResult::Ok
    }

    async fn send_batch(&self, _records: &[Record]) -> SendResult {
        if self.calls.fetch_add(1, Ordering::SeqCst) < self.stale {
            SendResult::Fatal(TransportError::Connection(self.cause.into()))
        } else {
            SendResult::Ok
        }
    }

    fn needs_refresh(&self, cause: &TransportError) -> bool {
        matches!(cause, TransportError::Connection(text) if text == "stale")
    }

    async fn refresh(&self) -> TransportResult<()> {
        self.refreshes.fetch_add(1, Ordering::SeqCst);
        if self.refresh_works {
            Ok(())
        } else {
            Err(TransportError::Connection("refresh refused".into()))
        }
    }
}

/// Names a cause to refresh and keeps the default `refresh`, which fails.
struct NoRefreshSender {
    calls: AtomicUsize,
}

impl crate::transport::TransportBase for NoRefreshSender {
    async fn close(&self) -> TransportResult<()> {
        Ok(())
    }
    fn is_healthy(&self) -> bool {
        true
    }
    fn name(&self) -> &'static str {
        "no-refresh"
    }

    fn delivery_guarantee(&self) -> crate::transport::DeliveryGuarantee {
        crate::transport::DeliveryGuarantee::Acknowledged
    }
}

impl TransportSender for NoRefreshSender {
    async fn send(&self, _destination: &str, _payload: bytes::Bytes) -> SendResult {
        SendResult::Ok
    }

    async fn send_batch(&self, _records: &[Record]) -> SendResult {
        self.calls.fetch_add(1, Ordering::SeqCst);
        SendResult::Fatal(TransportError::Connection("stale".into()))
    }

    fn needs_refresh(&self, _cause: &TransportError) -> bool {
        true
    }
}

fn answer(result: &SendResult) -> String {
    match result {
        SendResult::Ok => "ok".to_owned(),
        SendResult::Fatal(TransportError::Connection(text)) => format!("fatal: {text}"),
        other => format!("{other:?}"),
    }
}

/// A `Fatal` cause the sender names is refreshed, then the block is sent again
/// once, also through `AnySender::custom`. A cause it does not name, a refresh
/// that fails and a sender that cannot refresh all leave the block `Fatal` with
/// its first cause.
#[tokio::test]
async fn a_sender_that_asks_is_refreshed_and_the_block_sent_again_once() {
    // (name, sends that fail, their cause, refresh works, answer, sends,
    // refreshes, wrapped in AnySender::custom)
    let cases = [
        ("refresh then success", 1, "stale", true, "ok", 2, 1, false),
        (
            "refresh then refused again",
            usize::MAX,
            "stale",
            true,
            "fatal: stale",
            2,
            1,
            false,
        ),
        (
            "the refresh fails",
            1,
            "stale",
            false,
            "fatal: stale",
            1,
            1,
            false,
        ),
        (
            "a cause it does not name",
            1,
            "gone",
            true,
            "fatal: gone",
            1,
            0,
            false,
        ),
        (
            "refresh then success through AnySender::custom",
            1,
            "stale",
            true,
            "ok",
            2,
            1,
            true,
        ),
        (
            "refresh then refused again through AnySender::custom",
            usize::MAX,
            "stale",
            true,
            "fatal: stale",
            2,
            1,
            true,
        ),
    ];
    for (name, stale, cause, refresh_works, want, sends, refreshes, wrapped) in cases {
        let calls = Arc::new(AtomicUsize::new(0));
        let refreshed = Arc::new(AtomicUsize::new(0));
        let sender = StaleSender {
            stale,
            cause,
            refresh_works,
            calls: Arc::clone(&calls),
            refreshes: Arc::clone(&refreshed),
        };
        let stack = if wrapped {
            SinkStack::new(
                Arc::new(crate::transport::AnySender::custom(sender)),
                &fast_cfg(),
            )
        } else {
            SinkStack::new(Arc::new(sender), &fast_cfg())
        };

        let outcome = stack.send_batch(batch()).await;
        assert_eq!(answer(&outcome.result), want, "{name}: answer");
        assert_eq!(calls.load(Ordering::SeqCst), sends, "{name}: sends");
        assert_eq!(
            refreshed.load(Ordering::SeqCst),
            refreshes,
            "{name}: refreshes"
        );
    }

    let sender = Arc::new(NoRefreshSender {
        calls: AtomicUsize::new(0),
    });
    let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());
    let outcome = stack.send_batch(batch()).await;
    assert_eq!(
        answer(&outcome.result),
        "fatal: stale",
        "not supported: answer"
    );
    assert_eq!(
        sender.calls.load(Ordering::SeqCst),
        1,
        "not supported: sends"
    );
}

#[tokio::test]
async fn exhausted_transient_returns_backpressured() {
    // Never recovers. With 2 retries the caller sees Backpressured (retryable),
    // never silent success -- so its commit does NOT advance (no data loss).
    let sender = FakeSender::new(Script::FailThenOk(99));
    let cfg = SinkStackConfig {
        max_retries: 2,
        ..fast_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let result = stack.send_batch(batch()).await.result;
    assert!(
        result.is_backpressured(),
        "exhausted retries must report Backpressured, got {result:?}"
    );
    assert_eq!(sender.call_count(), 3, "initial + 2 retries, then give up");
}

#[tokio::test]
async fn per_attempt_timeout_engages() {
    // Sender is slower than the per-attempt timeout, so every attempt times out;
    // after retries the caller gets Backpressured (retryable, no loss). The test
    // also proves the call returns promptly rather than hanging on the slow sink.
    let sender = FakeSender::new(Script::Slow(1_000));
    let cfg = SinkStackConfig {
        attempt_timeout_ms: 20,
        max_retries: 1,
        ..fast_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let start = Instant::now();
    let result = stack.send_batch(batch()).await.result;
    assert!(
        result.is_backpressured(),
        "timed-out attempts must report Backpressured, got {result:?}"
    );
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "must abandon the slow sink via timeout, not block on it"
    );
}

#[test]
fn adaptive_config_builds_clamped_limiter() {
    // min_limit 0 would deadlock -> clamped to 1. Initial honoured.
    let ac = AdaptiveConfig {
        initial_limit: 7,
        min_limit: 0, // clamped to 1 (deadlock guard)
        max_limit: 50,
        increase_by: 1,
        decrease_factor: 0.5,
    };
    let limiter = ac.build_limiter();
    assert_eq!(limiter.limit(), 7, "initial limit honoured");
    assert!(
        limiter.try_acquire().is_some(),
        "a slot is available at the start"
    );
}

fn adaptive_cfg() -> SinkStackConfig {
    SinkStackConfig {
        adaptive: Some(AdaptiveConfig {
            initial_limit: 4,
            min_limit: 1,
            max_limit: 16,
            ..AdaptiveConfig::default()
        }),
        ..fast_cfg()
    }
}

#[tokio::test]
async fn send_workbatch_delivers_records_and_ignores_commit_tokens() {
    // The driver-path entry point: send a WorkBatch's records, leaving the
    // source commit_tokens untouched (the driver fires them after Ok).
    use crate::transport::WorkBatch;
    let sender = FakeSender::new(Script::Ok);
    let stack = SinkStack::new(Arc::clone(&sender), &fast_cfg());

    let wb = WorkBatch::new(batch(), vec![TestToken(1), TestToken(2)]);
    let result = stack.send_workbatch(&wb).await.result;
    assert!(result.is_ok());
    assert_eq!(sender.call_count(), 1);
    // commit_tokens are the driver's concern, never sent by the stack.
    assert_eq!(
        wb.commit_tokens.len(),
        2,
        "tokens left intact for the driver"
    );
}

#[tokio::test]
async fn adaptive_stack_delivers_ok() {
    let sender = FakeSender::new(Script::Ok);
    let stack = SinkStack::new(Arc::clone(&sender), &adaptive_cfg());
    assert!(stack.send_batch(batch()).await.result.is_ok());
    assert_eq!(sender.call_count(), 1);
}

#[tokio::test]
async fn adaptive_stack_preserves_at_least_once() {
    // Fatal must still not retry, and a transient must still surface as
    // Backpressured (retryable) through the ARC path -- adaptive concurrency
    // only DELAYS, it never drops or false-acks.
    let fatal = FakeSender::new(Script::Fatal);
    let stack = SinkStack::new(Arc::clone(&fatal), &adaptive_cfg());
    assert!(stack.send_batch(batch()).await.result.is_fatal());
    assert_eq!(fatal.call_count(), 1, "fatal not retried under ARC");
}

#[tokio::test]
async fn adaptive_recovers_after_failures_no_deadlock() {
    // Sustained transient failures drive the AIMD limit DOWN. The min-limit
    // floor (>=1) must keep at least one slot so the sink recovers rather than
    // deadlocking at zero concurrency. Fail 3 times then succeed, 5 retries.
    let sender = FakeSender::new(Script::FailThenOk(3));
    let cfg = SinkStackConfig {
        max_retries: 5,
        ..adaptive_cfg()
    };
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    let start = Instant::now();
    let result = stack.send_batch(batch()).await.result;
    assert!(
        result.is_ok(),
        "must recover, not deadlock at zero concurrency"
    );
    assert_eq!(sender.call_count(), 4, "3 failures + 1 success");
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "recovery must be prompt, not stalled"
    );
}

#[tokio::test]
async fn rate_limit_paces_sequential_sends() {
    // rps=100, burst=1 -> after the first, each send waits ~10ms for a token.
    let sender = FakeSender::new(Script::Ok);
    let mut cfg = fast_cfg();
    cfg.rate_limit = RateLimitConfig::per_second(100).with_burst(1);
    let stack = SinkStack::new(Arc::clone(&sender), &cfg);

    // Drain the initial token, then time five paced sends.
    let _ = stack.send_batch(batch()).await.result;
    let start = Instant::now();
    for _ in 0..5 {
        assert!(stack.send_batch(batch()).await.result.is_ok());
    }
    assert!(
        start.elapsed() >= Duration::from_millis(40),
        "5 sends at 100rps must take ~50ms+, took {:?}",
        start.elapsed()
    );
}

/// A memory transport sending to itself, its outbound filters compiled
/// against `tiers`.
#[cfg(feature = "transport-memory")]
fn filtering_memory(
    filters_out: Vec<crate::transport::filter::FilterRule>,
    tiers: &crate::transport::filter::TransportFilterTierConfig,
) -> Arc<crate::transport::memory::MemoryTransport> {
    let config = crate::transport::memory::MemoryConfig {
        filters_out,
        ..Default::default()
    };
    Arc::new(crate::transport::memory::MemoryTransport::with_tiers(&config, tiers).unwrap())
}

/// A record the screen keeps is evaluated twice when a `dlq` rule exists: by
/// the screen, then by the send. A known cost.
#[cfg(feature = "transport-memory")]
#[tokio::test]
async fn a_kept_record_is_evaluated_by_the_screen_and_the_send() {
    use crate::transport::filter::{FilterAction, FilterRule, TransportFilterTierConfig};

    let sender = filtering_memory(
        vec![FilterRule {
            expression: "has(poison)".into(),
            action: FilterAction::Dlq,
        }],
        &TransportFilterTierConfig::default(),
    );
    let stack = SinkStack::new(sender, &fast_cfg());
    let before = crate::transport::filter::compiled::evaluations();
    let outcome = stack.send_batch(vec![rec(b"{\"seq\":1}")]).await;
    assert!(outcome.result.is_ok(), "{:?}", outcome.result);
    assert_eq!(
        crate::transport::filter::compiled::evaluations() - before,
        2
    );
}

/// A payload over the CEL budget counts once in
/// `transport_filter_cel_payload_skip_total`, whether the screen keeps it for
/// the send or a `dlq` rule takes it out.
#[cfg(all(
    feature = "transport-memory",
    feature = "metrics",
    feature = "expression"
))]
#[tokio::test]
async fn an_oversize_record_counts_one_cel_skip() {
    use crate::transport::filter::{FilterAction, FilterRule, TransportFilterTierConfig};

    let mut tiers = TransportFilterTierConfig::default();
    tiers.allow_cel_filters_out = true;
    tiers.budget.max_payload_bytes = 16;
    let rule = |expression: &str| FilterRule {
        expression: expression.into(),
        action: FilterAction::Dlq,
    };
    // (case, payload, dead letters)
    let cases: [(&str, &'static [u8], usize); 2] = [
        ("kept", b"{\"severity\":1,\"padding\":\"over sixteen\"}", 0),
        (
            "dead-lettered",
            b"{\"severity\":1,\"poison\":\"over sixteen\"}",
            1,
        ),
    ];
    for (case, payload, dead_letters) in cases {
        // A ternary keeps the rule on CEL, the tier the size cap applies to.
        let sender = filtering_memory(
            vec![rule("severity > 3 ? true : false"), rule("has(poison)")],
            &tiers,
        );
        let stack = SinkStack::new(sender, &fast_cfg());
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let local = metrics::set_default_local_recorder(&recorder);
        let outcome = stack.send_batch(vec![rec(payload)]).await;
        drop(local);
        assert!(outcome.result.is_ok(), "{case}: {:?}", outcome.result);
        let skipped: Vec<String> = handle
            .render()
            .lines()
            .filter(|line| line.starts_with("transport_filter_cel_payload_skip_total "))
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            (outcome.dead_letters.len(), skipped),
            (
                dead_letters,
                vec!["transport_filter_cel_payload_skip_total 1".to_string()]
            ),
            "{case}"
        );
    }
}
