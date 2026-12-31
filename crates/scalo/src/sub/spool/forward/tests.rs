// Project:   scalo
// File:      crates/scalo/src/sub/spool/forward/tests.rs
// Purpose:   Store and forward over a link and a disk that fail
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::VecDeque;
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize};

use bytes::Bytes;
use parking_lot::Mutex;
use tempfile::tempdir;

use super::*;
use crate::transport::{
    DeadLetterReason, DeliveryGuarantee, PayloadFormat, RecordMeta, TransportBase, TransportResult,
};

/// The longest payload the far end takes.
const LONGEST: usize = 64;

/// A far end that is up or down.
struct FarEnd {
    is_up: AtomicBool,
    stored: Mutex<Vec<Bytes>>,
    tries: AtomicUsize,
    /// The size of each it took.
    blocks: Mutex<Vec<usize>>,
    /// What it says to the next of several records, before it looks at them.
    says: Mutex<VecDeque<SendResult>>,
    /// Milliseconds each block takes.
    takes_ms: AtomicU64,
    /// Whether it's each record that takes them.
    takes_ms_each: AtomicBool,
    /// Milliseconds after which the sender gives up by itself.
    gives_up_ms: AtomicU64,
    /// The most records it takes at once.
    most: AtomicUsize,
    /// A record it has no permission for, which isn't a matter of size.
    forbids: Mutex<Option<Bytes>>,
    /// Whether it takes a block's records one by one, up to the one it forbids.
    takes_each: AtomicBool,
    /// Whether it says that it has a filter for [`DEAD`].
    says_it_filters: AtomicBool,
}

/// A record [`FarEnd`]'s own filter gives to a dead-letter queue.
const DEAD: &str = "dead";
/// One the sender knows is over its size limit.
const KNOWN: &str = "known";
/// One over a size limit that only shows when it's sent.
const OVER: &str = "over";

impl FarEnd {
    fn new(is_up: bool) -> Arc<Self> {
        Arc::new(Self {
            is_up: AtomicBool::new(is_up),
            stored: Mutex::default(),
            tries: AtomicUsize::new(0),
            blocks: Mutex::default(),
            says: Mutex::default(),
            takes_ms: AtomicU64::new(0),
            takes_ms_each: AtomicBool::new(false),
            gives_up_ms: AtomicU64::new(u64::MAX),
            most: AtomicUsize::new(usize::MAX),
            forbids: Mutex::default(),
            takes_each: AtomicBool::new(false),
            says_it_filters: AtomicBool::new(false),
        })
    }

    /// Waits for `count` stored records and returns them.
    async fn stored(&self, count: usize) -> Vec<Bytes> {
        until(|| self.stored.lock().len() >= count).await;
        self.stored.lock().clone()
    }

    /// The whole of `payloads` or none of it.
    fn take(&self, payloads: Vec<Bytes>) -> SendResult {
        self.tries.fetch_add(1, Ordering::Relaxed);
        if !self.is_up.load(Ordering::Relaxed) {
            return SendResult::Backpressured;
        }
        if payloads.len() > 1
            && let Some(said) = self.says.lock().pop_front()
        {
            return said;
        }
        if self.takes_each.load(Ordering::Relaxed) {
            let forbids = self.forbids.lock().clone();
            for payload in payloads {
                if Some(&payload) == forbids.as_ref() {
                    return SendResult::Backpressured;
                }
                self.stored.lock().push(payload);
            }
            return SendResult::Ok;
        }
        if payloads.len() > self.most.load(Ordering::Relaxed) {
            return too_large(payloads.len() * LONGEST);
        }
        if let Some(long) = payloads.iter().find(|p| p.len() > LONGEST) {
            return too_large(long.len());
        }
        if payloads.iter().any(|p| p == OVER) {
            return SendResult::FilteredDlq;
        }
        if let Some(record) = &*self.forbids.lock()
            && payloads.contains(record)
        {
            return SendResult::Reject(TransportError::Send("forbidden".into()));
        }
        self.blocks.lock().push(payloads.len());
        self.stored.lock().extend(payloads);
        SendResult::Ok
    }
}

fn too_large(bytes: usize) -> SendResult {
    SendResult::Reject(TransportError::MessageTooLarge {
        bytes,
        detail: "over the limit".into(),
    })
}

async fn until(met: impl Fn() -> bool) {
    let waited = async {
        while !met() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), waited)
        .await
        .expect("not met in 20 seconds");
}

impl TransportBase for FarEnd {
    async fn close(&self) -> TransportResult<()> {
        Ok(())
    }

    fn is_healthy(&self) -> bool {
        true
    }

    fn name(&self) -> &'static str {
        "far_end"
    }

    fn delivery_guarantee(&self) -> DeliveryGuarantee {
        DeliveryGuarantee::Acknowledged
    }
}

impl Sender for FarEnd {
    async fn send(&self, _destination: &str, payload: Bytes) -> SendResult {
        self.take(vec![payload])
    }

    async fn send_batch(&self, records: &[Record]) -> SendResult {
        for sent in records {
            let text = str::from_utf8(&sent.payload).expect("text");
            assert_eq!(*sent, record(text), "the disk keeps every field");
        }
        let mut takes = self.takes_ms.load(Ordering::Relaxed);
        if self.takes_ms_each.load(Ordering::Relaxed) {
            takes *= records.len() as u64;
        }
        let gives_up = self.gives_up_ms.load(Ordering::Relaxed);
        tokio::time::sleep(Duration::from_millis(takes.min(gives_up))).await;
        if takes > gives_up {
            return SendResult::Backpressured;
        }
        self.take(records.iter().map(|r| r.payload.clone()).collect())
    }

    fn confirms_delivery(&self) -> SinkConfirmation {
        SinkConfirmation::Remote
    }

    fn has_dead_letter_filter(&self) -> bool {
        self.says_it_filters.load(Ordering::Relaxed)
    }

    fn dead_letter_reason(&self, record: &Record) -> Option<DeadLetterReason> {
        if record.payload == KNOWN {
            return Some(DeadLetterReason::TooLarge { bytes: 5, limit: 4 });
        }
        (record.payload == DEAD).then_some(DeadLetterReason::OutboundFilter)
    }
}

fn record(payload: &str) -> Record {
    Record {
        payload: Bytes::copy_from_slice(payload.as_bytes()),
        key: Some("route".into()),
        headers: vec![("site".into(), Bytes::from_static(b"a"))],
        metadata: RecordMeta {
            timestamp_ms: Some(7),
            format: PayloadFormat::Json,
        },
    }
}

fn quick(path: &Path) -> StoreForwardConfig {
    StoreForwardConfig {
        // A test damages the payload where it lies.
        compress: false,
        retry_ms: 5,
        max_retry_ms: 20,
        ..StoreForwardConfig::new(path)
    }
}

/// [`quick`], where no stall of the host makes an answer a slow one.
fn patient(path: &Path) -> StoreForwardConfig {
    StoreForwardConfig {
        send_timeout_ms: 3_600_000,
        ..quick(path)
    }
}

/// The files in the set-aside folders under `path`.
fn set_aside(path: &Path) -> Vec<Vec<u8>> {
    let mut files = Vec::new();
    for dir in std::fs::read_dir(path).unwrap() {
        let dir = dir.unwrap();
        if !dir.file_name().to_string_lossy().starts_with("corrupt-") {
            continue;
        }
        for file in std::fs::read_dir(dir.path()).unwrap() {
            files.push(std::fs::read(file.unwrap().path()).unwrap());
        }
    }
    files
}

/// Records stored while the link is down leave it ready to take more, outlive a
/// restart, and arrive in order.
#[tokio::test]
async fn an_outage_is_held_on_disk_and_never_fails_readiness() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let down = FarEnd::new(false);
    let relay = StoreForward::open(&config, Arc::clone(&down))
        .await
        .unwrap();
    let payloads: Vec<String> = (0..40).map(|n| format!("record-{n:02}")).collect();
    for pair in payloads.chunks(2) {
        let pair: Vec<Record> = pair.iter().map(|p| record(p)).collect();
        relay.store(&pair).await.unwrap();
    }
    until(|| down.tries.load(Ordering::Relaxed) > 2).await;
    assert!(relay.takes_records());
    relay.close().await.unwrap();
    assert!(matches!(
        relay.store(&[record("late")]).await,
        Err(StoreForwardError::Closed)
    ));
    drop(relay);

    let up = FarEnd::new(true);
    let relay = StoreForward::open(&config, Arc::clone(&up)).await.unwrap();
    assert_eq!(up.stored(payloads.len()).await, payloads);
    // Everything before it has left the disk by the time it's sent.
    relay.store(&[record("last")]).await.unwrap();
    up.stored(payloads.len() + 1).await;
    relay.close().await.unwrap();
    drop(relay);
    let spool = Spool::open(config.spool()).await.unwrap();
    assert!(spool.len() <= 1, "stored records leave the disk");
}

/// The status says what waits and since when, over a restart too, and what the far
/// end stored or refused.
#[tokio::test]
async fn the_status_says_how_far_behind_the_queue_is() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let far = FarEnd::new(false);
    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    let empty = relay.status();
    assert_eq!((empty.waiting_blocks, empty.waiting_bytes), (0, 0));
    assert_eq!((empty.oldest_waiting, empty.last_stored), (None, None));
    assert!(empty.is_link_up);

    relay.store(&[record("first")]).await.unwrap();
    let one = relay.status();
    assert_eq!(one.waiting_blocks, 1);
    assert!(one.waiting_bytes > 0 && one.oldest_waiting.is_some());
    until(|| !relay.status().is_link_up).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    relay.store(&[record("second")]).await.unwrap();
    let two = relay.status();
    assert_eq!(two.waiting_blocks, 2);
    assert!(two.waiting_bytes > one.waiting_bytes);
    let age = Duration::from_millis(300);
    assert!(two.oldest_waiting >= Some(age), "{two:?}");
    relay.close().await.unwrap();
    drop(relay);

    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    let opened = relay.status();
    assert_eq!(opened.waiting_blocks, 2);
    assert!(
        opened.oldest_waiting >= Some(age),
        "before any read: {opened:?}"
    );
    let before = SystemTime::now();
    far.is_up.store(true, Ordering::Relaxed);
    until(|| relay.status().waiting_blocks == 0).await;
    let done = relay.status();
    assert!(
        done.is_link_up && done.last_stored >= Some(before),
        "{done:?}"
    );
    assert_eq!((done.oldest_waiting, done.waiting_bytes), (None, 0));
    assert_eq!(done.set_aside, 0);

    relay.store(&[record(OVER)]).await.unwrap();
    until(|| relay.status().set_aside == 1).await;
    relay.close().await.unwrap();
}

/// The age is that of the block at the front, also while it waits to be gathered
/// behind one that has gone. The gauges say the same.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn the_age_is_that_of_the_block_in_front() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let shown = recorder.snapshotter();
    let recording = ::metrics::set_default_local_recorder(&recorder);
    let dir = tempdir().unwrap();
    // Two blocks are due together and go one at a time, so the second waits.
    let block = encode(&[record("old")]).len() as u64;
    let config = StoreForwardConfig {
        max_block_bytes: block,
        ..quick(dir.path())
    };
    let far = FarEnd::new(true);
    // An age is in whole milliseconds.
    far.takes_ms.store(5, Ordering::Relaxed);
    let relay =
        StoreForward::open_gathering(&config, Arc::clone(&far), Gather::new(2 * block, HOUR));
    let relay = relay.await.unwrap();
    let old = Duration::from_millis(500);
    relay.store(&[record("old")]).await.unwrap();
    tokio::time::sleep(old).await;
    assert!(relay.status().oldest_waiting >= Some(old));
    assert_eq!(far.tries.load(Ordering::Relaxed), 0, "it waits for more");
    let stored = Instant::now();
    relay.store(&[record("new")]).await.unwrap();
    assert_eq!(far.stored(1).await, ["old"]);
    until(|| relay.status().waiting_blocks == 1).await;
    let left = relay.status().oldest_waiting.unwrap();
    // The two clocks can be a little apart.
    let most = stored.elapsed() + Duration::from_millis(50);
    assert!(left <= most, "{left:?} is over {most:?}");
    // One snapshot, since each sets the gauges back to 0.
    let shown = shown.snapshot().into_vec();
    let gauge = |name: &str| {
        let mut shown = shown.iter().filter(|(key, ..)| key.key().name() == name);
        match shown.next() {
            Some((.., DebugValue::Gauge(value))) => value.into_inner(),
            other => panic!("{name}: {other:?}"),
        }
    };
    let oldest = gauge("store_forward_oldest_seconds");
    assert!(oldest > 0.0 && oldest <= most.as_secs_f64(), "{oldest}");
    assert!(gauge("store_forward_last_stored_timestamp_seconds") > 1.7e9);
    drop(recording);
}

/// A sender that posts each record by itself stores those before a refused one
/// again at each try, so after some tries they go alone. The refused one stays,
/// and those behind it arrive once it's taken.
#[tokio::test]
async fn a_refused_record_does_not_send_those_before_it_for_ever() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    far.takes_each.store(true, Ordering::Relaxed);
    *far.forbids.lock() = Some("bad".into());
    let relay = StoreForward::open(&patient(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let block = ["a", "b", "bad", "c", "d"].map(record);
    relay.store(&block).await.unwrap();
    let tries = HALVE_AFTER as usize + 20;
    until(|| far.tries.load(Ordering::Relaxed) > tries).await;
    let stored = far.stored.lock().clone();
    for early in ["a", "b"] {
        let times = stored.iter().filter(|payload| *payload == early).count();
        assert_eq!(
            times,
            HALVE_AFTER as usize + 2,
            "{early}: of 5, of 3, alone"
        );
    }
    assert_eq!(stored.len(), 2 * (HALVE_AFTER as usize + 2), "no other");
    assert_eq!(relay.status().waiting_blocks, 1, "a restart has the rest");
    assert_eq!(set_aside(dir.path()).len(), 0);
    *far.forbids.lock() = None;
    let all = far.stored(stored.len() + 3).await;
    assert_eq!(all[stored.len()..], ["bad", "c", "d"]);
}

/// Once part of a block was stored, the rest goes on in halves at the next hold,
/// so a long block isn't stored many times over.
#[tokio::test]
async fn each_part_before_a_refused_record_is_stored_few_times() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    far.takes_each.store(true, Ordering::Relaxed);
    *far.forbids.lock() = Some("5".into());
    let relay = StoreForward::open(&patient(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let block: Vec<Record> = (0..8).map(|n| record(&n.to_string())).collect();
    relay.store(&block).await.unwrap();
    let tries = HALVE_AFTER as usize + 20;
    until(|| far.tries.load(Ordering::Relaxed) > tries).await;
    let stored = far.stored.lock().clone();
    let times = |n: usize| {
        stored
            .iter()
            .filter(|payload| **payload == *n.to_string())
            .count()
    };
    let whole = HALVE_AFTER as usize;
    let want = [1, 1, 1, 1, 2, 0, 0, 0].map(|more| if more == 0 { 0 } else { whole + more });
    assert_eq!(std::array::from_fn(times), want);
}

/// After an outage long enough for single records, the blocks are as large as
/// they were before it.
#[tokio::test]
async fn blocks_have_their_size_again_after_a_long_outage() {
    for size in [32, 6] {
        let dir = tempdir().unwrap();
        let far = FarEnd::new(false);
        let relay = StoreForward::open(&patient(dir.path()), Arc::clone(&far))
            .await
            .unwrap();
        let block: Vec<Record> = (0..size).map(|n| record(&n.to_string())).collect();
        relay.store(&block).await.unwrap();
        let tries = HALVE_AFTER as usize + 20;
        until(|| far.tries.load(Ordering::Relaxed) > tries).await;
        far.is_up.store(true, Ordering::Relaxed);
        far.stored(size).await;
        assert_eq!(*far.blocks.lock(), [1, 1, size - 2]);
    }
}

/// A far end's size limit is learned on either side of an outage, and the blocks
/// aren't left as small as the outage made them.
#[tokio::test]
async fn a_size_limit_is_learned_through_an_outage() {
    let holds = |more| {
        let held = std::iter::repeat_with(|| SendResult::Backpressured);
        held.take(HALVE_AFTER as usize + more)
    };
    let limit_first = std::iter::once(too_large(LONGEST)).chain(holds(2));
    // (what it says first, the most records it takes, the blocks it takes, all tries)
    for (says, most, blocks, tries) in [
        (holds(0).collect(), 2, vec![2, 1, 1, 2, 2, 2, 2, 2, 2], 21),
        (limit_first.collect(), 15, vec![1, 1, 8, 6], 17),
    ] {
        let dir = tempdir().unwrap();
        let far = FarEnd::new(true);
        far.most.store(most, Ordering::Relaxed);
        *far.says.lock() = says;
        let relay = StoreForward::open(&patient(dir.path()), Arc::clone(&far))
            .await
            .unwrap();
        let block: Vec<Record> = (10..26).map(|n| record(&n.to_string())).collect();
        relay.store(&block).await.unwrap();
        far.stored(16).await;
        assert_eq!(*far.blocks.lock(), blocks);
        assert_eq!(far.tries.load(Ordering::Relaxed), tries);
    }
}

/// A stored block that holds more than half of the refused bytes is the size the
/// next ones have.
#[tokio::test]
async fn a_size_limit_is_the_largest_block_that_went() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    far.most.store(15, Ordering::Relaxed);
    let relay = StoreForward::open(&patient(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let long = record(&"x".repeat(LONGEST));
    let mut block = vec![long.clone(); 8];
    block.extend(std::iter::repeat_n(record("x"), 8));
    relay.store(&block).await.unwrap();
    far.stored(16).await;
    relay.store(&vec![long; 12]).await.unwrap();
    far.stored(28).await;
    assert_eq!(*far.blocks.lock(), [8, 4, 2, 1, 1, 8, 4]);
}

/// A read gives the time each of its items was written.
#[tokio::test]
async fn a_read_says_when_each_item_was_written() {
    let dir = tempdir().unwrap();
    let mut spool = Spool::open(SpoolConfig::new(dir.path().join("times")))
        .await
        .unwrap();
    let started = crate::spool_codec::now_ms();
    spool.push(b"first").await.unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    let between = crate::spool_codec::now_ms();
    spool.push(b"second").await.unwrap();
    assert_eq!(spool.peek_many(5, u64::MAX).await.unwrap().len(), 2);
    let ended = crate::spool_codec::now_ms();
    let [first, second] = *spool.peeked_ms() else {
        panic!("{:?}", spool.peeked_ms());
    };
    assert!(started <= first && first < between, "{first}");
    assert!(between <= second && second <= ended, "{second}");
}

/// Everything a record has comes back from its entry, and a cut entry is an
/// error.
#[test]
fn an_entry_gives_its_records_back() {
    let records = [record("a"), record(""), record("ccc")];
    let entry = encode(&records);
    let len: usize = records.iter().map(encoded_len).sum();
    assert_eq!(entry.len(), len);
    let mut got = Vec::new();
    decode(&entry, &mut got).unwrap();
    let frames = |records: &[Record]| records.iter().map(Record::encode).collect::<Vec<_>>();
    assert_eq!(frames(&got), frames(&records));
    let whole: Vec<usize> = (0..=entry.len())
        .filter(|len| decode(&entry[..*len], &mut Vec::new()).is_ok())
        .collect();
    assert_eq!(whole.len(), 4, "whole after each record alone: {whole:?}");
}

/// A record the far end can never take goes to the set-aside folder, and the
/// rest of its block is stored. It says nothing of how much fits at once.
#[tokio::test]
async fn a_record_too_large_is_kept_aside_alone() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let long = "x".repeat(LONGEST + 1);
    let block = [record("before"), record(&long), record("after")];
    relay.store(&block).await.unwrap();
    assert_eq!(far.stored(2).await, ["before", "after"]);
    let tries = far.tries.load(Ordering::Relaxed);
    relay.store(&["next", "last"].map(record)).await.unwrap();
    assert_eq!(far.stored(4).await[2..], ["next", "last"]);
    assert_eq!(far.tries.load(Ordering::Relaxed) - tries, 1);
    let kept = set_aside(dir.path());
    let mut records = Vec::new();
    decode(&kept[0], &mut records).unwrap();
    assert_eq!((kept.len(), records.len()), (1, 1));
    assert_eq!(records[0].payload, long);
}

/// A record the sender knows is over its limit is set aside unsent, and one it
/// only finds out about by sending is set aside after. Those around them are
/// stored.
#[tokio::test]
async fn a_record_over_a_limit_is_set_aside() {
    // (the record, sends it takes to store the others)
    for (over, sends) in [(KNOWN, 2), (OVER, 4)] {
        let dir = tempdir().unwrap();
        let far = FarEnd::new(true);
        let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
            .await
            .unwrap();
        let block = ["a", "b", over, "c"].map(record);
        relay.store(&block).await.unwrap();
        assert_eq!(far.stored(3).await, ["a", "b", "c"]);
        assert_eq!(far.tries.load(Ordering::Relaxed), sends, "{over}");
        let mut records = Vec::new();
        decode(&set_aside(dir.path())[0], &mut records).unwrap();
        assert_eq!(
            (records.len(), &records[0].payload[..]),
            (1, over.as_bytes())
        );
    }
}

/// A filter that picks dead letters has nowhere to put them here. A sender that
/// says it has one isn't opened, and one that didn't say so holds the queue at
/// the record, with nothing set aside.
#[tokio::test]
async fn a_filters_dead_letter_never_leaves_the_queue() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    far.says_it_filters.store(true, Ordering::Relaxed);
    let opened = StoreForward::open(&quick(dir.path()), Arc::clone(&far)).await;
    let refused = opened
        .err()
        .expect("it has no dead-letter queue")
        .to_string();
    assert!(
        refused.contains("far_end sender's filters_out"),
        "{refused}"
    );
    far.says_it_filters.store(false, Ordering::Relaxed);
    let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let block = ["a", "b", DEAD, "c"].map(record);
    relay.store(&block).await.unwrap();
    assert_eq!(far.stored(2).await, ["a", "b"]);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(far.stored.lock().len(), 2, "none passes it");
    assert_eq!(set_aside(dir.path()).len(), 0);
    assert!(relay.takes_records());
}

/// A disk that fails to read holds the queue and fails readiness, and what it
/// gives back in time isn't set aside. After that the front entry is, and those
/// behind it arrive. The first record can go twice, because a sent entry isn't
/// removed while reads fail.
#[tokio::test]
async fn a_disk_that_fails_to_read_holds_the_queue_for_a_while() {
    use crate::yaque::fault;

    let block = encoded_len(&record("second")) as u64;
    for (unreadable, kept) in [(UNREADABLE, 0), (Duration::from_secs(2), 1)] {
        let dir = tempdir().unwrap();
        let config = StoreForwardConfig {
            max_block_bytes: block,
            ..quick(dir.path())
        };
        // A segment for each, so that each has a read of its own.
        let mut spool = Spool::open(config.spool().segment_bytes(1)).await.unwrap();
        for payload in ["first", "second", "third"] {
            spool.push(&encode(&[record(payload)])).await.unwrap();
        }
        spool.close().await.unwrap();
        let far = FarEnd::new(false);
        let relay = StoreForward::open_with(&config, Arc::clone(&far), None, unreadable)
            .await
            .unwrap();
        until(|| far.tries.load(Ordering::Relaxed) > 0).await;
        fault::fail_reads(true);
        far.is_up.store(true, Ordering::Relaxed);
        until(|| fault::failed_reads() > 2).await;
        assert_eq!(far.stored(1).await, ["first"]);
        assert!(!relay.takes_records());
        until(|| set_aside(dir.path()).len() == kept).await;
        fault::fail_reads(false);
        until(|| far.stored.lock().iter().any(|p| p == "third")).await;
        let mut arrived = far.stored.lock().clone();
        arrived.dedup();
        assert_eq!(arrived, ["first", "second", "third"]);
        until(|| relay.takes_records()).await;
        assert_eq!(set_aside(dir.path()).len(), kept);
    }
}

/// Reads that fail aren't holds, so the first hold after them halves no block.
#[tokio::test]
async fn reads_that_fail_do_not_halve_a_block() {
    use crate::yaque::fault;

    let dir = tempdir().unwrap();
    let config = patient(dir.path());
    let mut spool = Spool::open(config.spool()).await.unwrap();
    let block = ["a", "b", "c", "d"].map(record);
    spool.push(&encode(&block)).await.unwrap();
    spool.close().await.unwrap();
    let far = FarEnd::new(true);
    far.says.lock().push_back(SendResult::Backpressured);
    let _relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    fault::fail_reads(true);
    until(|| fault::failed_reads() > 2 * HALVE_AFTER).await;
    fault::fail_reads(false);
    far.stored(4).await;
    assert_eq!(*far.blocks.lock(), [4]);
}

/// A damaged entry between good ones is set aside, and those behind it arrive.
#[tokio::test]
async fn a_damaged_entry_does_not_stop_the_queue() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let relay = StoreForward::open(&config, FarEnd::new(false))
        .await
        .unwrap();
    for payload in ["first", "second", "third"] {
        relay.store(&[record(payload)]).await.unwrap();
    }
    relay.close().await.unwrap();
    drop(relay);
    let segment = dir.path().join("0.q");
    let mut bytes = tokio::fs::read(&segment).await.unwrap();
    let at = bytes.windows(6).position(|w| w == b"second").unwrap();
    bytes[at] ^= 1;
    tokio::fs::write(&segment, &bytes).await.unwrap();

    let far = FarEnd::new(true);
    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    assert_eq!(far.stored(2).await, ["first", "third"]);
    assert!(relay.takes_records());
    assert_eq!(set_aside(dir.path()).len(), 1);
}

/// Damage to an entry's length hides the count of what follows it, and a
/// restart still finds it and goes on.
#[tokio::test]
async fn a_damaged_length_does_not_leave_the_queue_idle() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let relay = StoreForward::open(&config, FarEnd::new(false))
        .await
        .unwrap();
    relay.store(&[record("hidden")]).await.unwrap();
    relay.close().await.unwrap();
    drop(relay);
    let segment = dir.path().join("0.q");
    let mut bytes = tokio::fs::read(&segment).await.unwrap();
    bytes[0] ^= 0xff;
    tokio::fs::write(&segment, &bytes).await.unwrap();

    let far = FarEnd::new(true);
    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    until(|| set_aside(dir.path()).len() == 1).await;
    relay.store(&[record("next")]).await.unwrap();
    assert_eq!(far.stored(1).await, ["next"]);
}

/// A segment cut short on disk goes aside, and those behind it arrive.
#[tokio::test]
async fn a_cut_segment_does_not_stop_the_queue() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let mut spool = Spool::open(config.spool().segment_bytes(1)).await.unwrap();
    for payload in ["first", "second", "third"] {
        spool.push(&encode(&[record(payload)])).await.unwrap();
    }
    spool.close().await.unwrap();
    let segment = dir.path().join("0.q");
    let bytes = tokio::fs::read(&segment).await.unwrap();
    tokio::fs::write(&segment, &bytes[..bytes.len() / 2])
        .await
        .unwrap();

    let far = FarEnd::new(true);
    let _relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    assert_eq!(far.stored(2).await, ["second", "third"]);
}

/// Long enough that no test sees it pass.
const HOUR: Duration = Duration::from_hours(1);

/// A block waits until more is synced than it holds, goes as one, and again as
/// one after the link was down. What didn't fit waits for the next.
#[tokio::test]
async fn a_gathered_block_goes_once_it_is_full() {
    let dir = tempdir().unwrap();
    let [one, two, six] = ["1", "2", "6"].map(|digit| digit.repeat(LONGEST));
    let each = encoded_len(&record(&one)) as u64;
    let config = StoreForwardConfig {
        max_block_bytes: each,
        ..quick(dir.path())
    };
    let far = FarEnd::new(false);
    // Room for two and the frames the queue keeps them in.
    let gather = Gather::new(each * 29 / 10, HOUR);
    let relay = StoreForward::open_gathering(&config, Arc::clone(&far), gather);
    let relay = relay.await.unwrap();
    let rest = Duration::from_millis(200);
    for payload in [&one, &two] {
        relay.store(&[record(payload)]).await.unwrap();
    }
    tokio::time::sleep(rest).await;
    assert_eq!(far.tries.load(Ordering::Relaxed), 0);
    relay.store(&[record(&six)]).await.unwrap();
    until(|| far.tries.load(Ordering::Relaxed) > 1).await;
    far.is_up.store(true, Ordering::Relaxed);
    assert_eq!(far.stored(2).await, [one, two]);
    assert_eq!(far.blocks.lock().len(), 1);
    tokio::time::sleep(rest).await;
    assert_eq!(far.stored.lock().len(), 2);
}

/// A block that doesn't fill goes once its first records have waited, with those
/// that came since.
#[tokio::test]
async fn a_gathered_block_goes_after_its_wait() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    let far = FarEnd::new(true);
    let wait = Duration::from_millis(400);
    let gather = Gather::new(config.max_block_bytes, wait);
    let relay = StoreForward::open_gathering(&config, Arc::clone(&far), gather);
    let relay = relay.await.unwrap();
    for round in 1..=2 {
        let before = far.tries.load(Ordering::Relaxed);
        let started = Instant::now();
        for payload in ["first", "second"] {
            relay.store(&[record(payload)]).await.unwrap();
        }
        let both_in = started.elapsed();
        far.stored(2 * round).await;
        assert!(started.elapsed() >= wait, "{:?}", started.elapsed());
        // On a disk slower than the wait the first can go by itself.
        if both_in < wait {
            assert_eq!(far.tries.load(Ordering::Relaxed), before + 1);
        }
    }
}

/// A disk that takes no block ends the wait, since sending is what frees it.
#[tokio::test]
async fn a_full_disk_ends_the_gathering() {
    let dir = tempdir().unwrap();
    // A folder in its place fails each write of the file.
    for name in ["reserve", PROBE] {
        let file = dir.path().join(name);
        tokio::fs::create_dir(file).await.unwrap();
    }
    let config = quick(dir.path());
    let far = FarEnd::new(true);
    let gather = Gather::new(config.max_block_bytes, HOUR);
    let relay = StoreForward::open_gathering(&config, Arc::clone(&far), gather);
    let relay = relay.await.unwrap();
    until(|| !relay.takes_records()).await;
    relay.store(&[record("small")]).await.unwrap();
    assert_eq!(far.stored(1).await, ["small"]);
    for name in ["reserve", PROBE] {
        tokio::fs::remove_dir(dir.path().join(name)).await.unwrap();
    }
    until(|| relay.takes_records()).await;
    // What the check of the disk wrote isn't left to age.
    until(|| relay.status().waiting_blocks == 0).await;
}

/// What the queue holds at open doesn't wait, nor does what is behind an entry
/// that is damaged or isn't records.
#[tokio::test]
async fn a_gathering_queue_sends_its_backlog_at_once() {
    for (is_damaged, not_records) in [(false, 0), (true, 0), (false, 1), (false, 3)] {
        let dir = tempdir().unwrap();
        let config = quick(dir.path());
        let mut spool = Spool::open(config.spool().segment_bytes(1)).await.unwrap();
        for _ in 0..not_records {
            spool.push(b"not records").await.unwrap();
        }
        for payload in ["first", "second", "third"] {
            spool.push(&encode(&[record(payload)])).await.unwrap();
        }
        spool.close().await.unwrap();
        if is_damaged {
            let segment = dir.path().join("0.q");
            let bytes = tokio::fs::read(&segment).await.unwrap();
            let half = &bytes[..bytes.len() / 2];
            tokio::fs::write(&segment, half).await.unwrap();
        }
        let far = FarEnd::new(true);
        let gather = Gather::new(config.max_block_bytes, HOUR);
        let relay = StoreForward::open_gathering(&config, Arc::clone(&far), gather);
        let relay = relay.await.unwrap();
        let all = ["first", "second", "third"];
        let want = &all[usize::from(is_damaged)..];
        assert_eq!(far.stored(want.len()).await, want);
        relay.close().await.unwrap();
    }
}

/// New records behind an entry that isn't records go without more coming.
#[tokio::test]
async fn an_entry_that_is_not_records_keeps_none_behind_it_waiting() {
    use std::io::SeekFrom;
    use tokio::io::{AsyncSeekExt as _, AsyncWriteExt as _};

    let payloads = ["1", "2", "3", "4"].map(|digit| digit.repeat(LONGEST));
    let each = encoded_len(&record(&payloads[0]));
    for damaged in 0..2 {
        let dir = tempdir().unwrap();
        // The frame that an entry as long gets in a queue of its own.
        let other = dir.path().join("other");
        let mut spool = Spool::open(quick(&other).spool()).await.unwrap();
        spool.push(&vec![0xff; each]).await.unwrap();
        spool.close().await.unwrap();
        let frame = tokio::fs::read(other.join("0.q")).await.unwrap();

        let queue = dir.path().join("queue");
        let config = StoreForwardConfig {
            max_block_bytes: 4 * each as u64,
            ..quick(&queue)
        };
        let far = FarEnd::new(true);
        let gather = Gather::new(config.max_block_bytes, HOUR);
        let relay = StoreForward::open_gathering(&config, Arc::clone(&far), gather);
        let relay = relay.await.unwrap();
        for payload in &payloads[..3] {
            relay.store(&[record(payload)]).await.unwrap();
        }
        let mut segment = tokio::fs::File::options()
            .write(true)
            .open(queue.join("0.q"))
            .await
            .unwrap();
        let at = SeekFrom::Start((damaged * frame.len()) as u64);
        segment.seek(at).await.unwrap();
        segment.write_all(&frame).await.unwrap();
        segment.flush().await.unwrap();
        // The fourth fills the block.
        relay.store(&[record(&payloads[3])]).await.unwrap();

        let mut want = payloads.to_vec();
        want.remove(damaged);
        assert_eq!(far.stored(3).await, want, "entry {damaged}");
        assert_eq!(set_aside(&queue).len(), 1);
    }
}

/// A block too slow for the timeout, or for the sender's own, goes again in
/// halves, and one record by itself with longer.
#[tokio::test]
async fn a_slow_link_gets_smaller_blocks_then_more_time() {
    // (timeout, the sender's own, each record's time)
    for (send_timeout_ms, gives_up, each) in [(60, u64::MAX, 15), (600, 50, 15), (60, u64::MAX, 80)]
    {
        let dir = tempdir().unwrap();
        let config = StoreForwardConfig {
            send_timeout_ms,
            ..quick(dir.path())
        };
        let far = FarEnd::new(false);
        let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
        let payloads: Vec<String> = (0..14).map(|n| format!("n{n:02}")).collect();
        let records: Vec<Record> = payloads.iter().map(|p| record(p)).collect();
        relay.store(&records[..8]).await.unwrap();
        for one in &records[8..] {
            relay.store(std::slice::from_ref(one)).await.unwrap();
        }
        // With all of it queued, the first block is too much for the time.
        far.gives_up_ms.store(gives_up, Ordering::Relaxed);
        far.takes_ms.store(each, Ordering::Relaxed);
        far.takes_ms_each.store(true, Ordering::Relaxed);
        far.is_up.store(true, Ordering::Relaxed);
        assert_eq!(far.stored(14).await, payloads, "{each} ms a record");
        assert_eq!(set_aside(dir.path()).len(), 0);
    }
}

/// Records the far end takes only a few of at once are all stored, once each,
/// and the next ones go in blocks of the size it took, then larger ones.
#[tokio::test]
async fn a_block_refused_for_its_size_goes_in_pieces() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    far.most.store(3, Ordering::Relaxed);
    let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let payloads: Vec<String> = (0..55).map(|n| format!("n{n:02}")).collect();
    let records: Vec<Record> = payloads.iter().map(|p| record(p)).collect();
    relay.store(&records[..25]).await.unwrap();
    assert_eq!(far.stored(25).await, payloads[..25]);
    let tries = far.tries.load(Ordering::Relaxed);
    relay.store(&records[25..37]).await.unwrap();
    assert_eq!(far.stored(37).await, payloads[..37]);
    assert_eq!(far.tries.load(Ordering::Relaxed) - tries, 4, "12 in threes");
    far.most.store(usize::MAX, Ordering::Relaxed);
    // With those four, enough blocks in a row for a larger one.
    for (n, one) in records[37..49].iter().enumerate() {
        relay.store(std::slice::from_ref(one)).await.unwrap();
        far.stored(38 + n).await;
    }
    let tries = far.tries.load(Ordering::Relaxed);
    relay.store(&records[49..]).await.unwrap();
    assert_eq!(far.stored(55).await, payloads);
    assert_eq!(far.tries.load(Ordering::Relaxed) - tries, 1, "six at once");
    relay.close().await.unwrap();
    assert_eq!(set_aside(dir.path()).len(), 0);
}

/// No record passes one that holds the queue, and none stored before it goes
/// again. It says nothing of how much fits at once.
#[tokio::test]
async fn a_record_that_holds_the_queue_keeps_its_place() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    *far.forbids.lock() = Some("held".into());
    let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    let payloads = ["a", "b", "c", "held", "d", "e", "f"];
    relay.store(&payloads.map(record)).await.unwrap();
    assert_eq!(far.stored(3).await, payloads[..3]);
    let tries = far.tries.load(Ordering::Relaxed);
    until(|| far.tries.load(Ordering::Relaxed) > tries + 3).await;
    assert_eq!(far.stored(3).await, payloads[..3]);
    assert!(relay.takes_records());
    *far.forbids.lock() = None;
    assert_eq!(far.stored(7).await, payloads);
    let tries = far.tries.load(Ordering::Relaxed);
    relay
        .store(&["g", "h", "i", "j"].map(record))
        .await
        .unwrap();
    assert_eq!(far.stored(11).await[7..], ["g", "h", "i", "j"]);
    assert_eq!(far.tries.load(Ordering::Relaxed) - tries, 1);
    assert_eq!(set_aside(dir.path()).len(), 0);
}

/// A full disk still has room to set a record aside, once the reserve is used.
#[test]
fn a_record_is_kept_on_a_full_disk() {
    use crate::spool::kept::fault::{self, Fault};
    let dir = tempdir().unwrap();
    fault::set(Fault::FullOnce);
    let (none_held, used_reserve) = keep_copy(dir.path(), b"first");
    assert!(none_held.is_err_and(|e| is_full(&e)) && !used_reserve);
    // The reserve is short after a second copy that fails too.
    for (fault, is_kept, is_used) in [
        (Fault::FullOnce, true, true),
        (Fault::Full, false, true),
        (Fault::None, true, false),
    ] {
        reserve::fill(dir.path(), 10).unwrap();
        fault::set(fault);
        let (kept, used_reserve) = keep_copy(dir.path(), b"second");
        assert_eq!((kept.is_ok(), used_reserve), (is_kept, is_used));
        if let Ok(kept) = kept {
            assert_eq!(std::fs::read(kept.path).unwrap(), b"second");
        }
    }
    // A reserve that fails may have shrunk first.
    std::fs::remove_file(dir.path().join("reserve")).unwrap();
    std::fs::create_dir(dir.path().join("reserve")).unwrap();
    fault::set(Fault::FullOnce);
    let (kept, used_reserve) = keep_copy(dir.path(), b"third");
    assert!(kept.is_err() && used_reserve);
    fault::set(Fault::None);
}

/// A disk that is full at the start is noticed with no record stored, and so is
/// its room once it is back.
#[tokio::test]
async fn a_disk_full_from_the_start_is_noticed() {
    let dir = tempdir().unwrap();
    // A folder in its place fails each write of the file.
    let blocked = ["reserve", PROBE].map(|name| dir.path().join(name));
    for file in &blocked {
        tokio::fs::create_dir(file).await.unwrap();
    }
    let config = quick(dir.path());
    let relay = StoreForward::open(&config, FarEnd::new(true)).await;
    let relay = relay.unwrap();
    until(|| !relay.takes_records()).await;
    tokio::fs::remove_dir(&blocked[1]).await.unwrap();
    until(|| relay.takes_records()).await;
    // A block fits, whether or not the reserve does.
    tokio::time::sleep(DISK_CHECK * 2).await;
    assert!(relay.takes_records());
}

/// The least sizes that open let a disk that failed be ready again.
#[tokio::test]
async fn the_smallest_queue_is_ready_again() {
    let dir = tempdir().unwrap();
    let config = |max_size_bytes| StoreForwardConfig {
        max_block_bytes: 64,
        max_size_bytes: Some(max_size_bytes),
        ..quick(dir.path())
    };
    let small = StoreForward::open(&config(159), FarEnd::new(true)).await;
    let error = small.err().unwrap().to_string();
    assert!(error.contains("at least 160"), "{error}");
    let [reserve, probe, segment, away] =
        ["reserve", PROBE, "0.q", "away"].map(|name| dir.path().join(name));
    tokio::fs::create_dir(reserve).await.unwrap();
    let least = config(160);
    // The queue's own files can fail to sync once the disk has room.
    for is_unsynced in [false, true] {
        tokio::fs::create_dir(&probe).await.unwrap();
        let relay = StoreForward::open(&least, FarEnd::new(true)).await;
        let relay = relay.unwrap();
        until(|| !relay.takes_records()).await;
        if is_unsynced {
            tokio::fs::rename(&segment, &away).await.unwrap();
        }
        tokio::fs::remove_dir(&probe).await.unwrap();
        if is_unsynced {
            tokio::time::sleep(DISK_CHECK * 2).await;
            assert!(!relay.takes_records());
            tokio::fs::rename(&away, &segment).await.unwrap();
        }
        until(|| relay.takes_records()).await;
        relay.close().await.unwrap();
    }
}

/// A failed read is taken as damage at once only where waiting can't help.
#[test]
fn a_read_that_may_pass_is_waited_for() {
    let io = |code| SpoolError::Io(std::io::Error::from_raw_os_error(code));
    let cut = SpoolError::Io(std::io::ErrorKind::UnexpectedEof.into());
    // EIO, EACCES, ENOENT.
    assert!(may_pass(&io(5)) && may_pass(&io(13)));
    assert!(!may_pass(&io(2)) && !may_pass(&cut));
    assert!(!may_pass(&SpoolError::Corrupted("crc".into())));
}

/// Callers that try again at once on a full queue don't keep it from closing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_queue_with_eager_callers_still_closes() {
    let dir = tempdir().unwrap();
    let config = StoreForwardConfig {
        max_size_bytes: Some(200_000),
        max_block_bytes: 100_000,
        ..quick(dir.path())
    };
    let relay = StoreForward::open(&config, FarEnd::new(false)).await;
    let relay = Arc::new(relay.unwrap());
    let callers: Vec<_> = (0..64)
        .map(|_| {
            let relay = Arc::clone(&relay);
            tokio::spawn(async move {
                let records = vec![record("again"); 5];
                while !matches!(relay.store(&records).await, Err(StoreForwardError::Closed)) {}
            })
        })
        .collect();
    until(|| !relay.takes_records()).await;
    let closed = tokio::time::timeout(Duration::from_secs(5), relay.close()).await;
    closed.expect("still writing").unwrap();
    for caller in callers {
        caller.await.unwrap();
    }
}

/// Records that can't be set aside yet are tried again without a second send of
/// those stored beside them.
#[tokio::test]
async fn a_failed_copy_sends_nothing_again() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(true);
    let path = dir.path().join("queue");
    let relay = StoreForward::open(&quick(&path), Arc::clone(&far))
        .await
        .unwrap();
    far.takes_ms.store(100, Ordering::Relaxed);
    let long = "x".repeat(LONGEST + 1);
    let block = [record("beside"), record(&long)];
    relay.store(&block).await.unwrap();
    // A file in place of the directory fails every new folder in it.
    let hidden = dir.path().join("hidden");
    tokio::fs::rename(&path, &hidden).await.unwrap();
    tokio::fs::write(&path, "").await.unwrap();
    far.stored(1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let tries = far.tries.load(Ordering::Relaxed);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(far.tries.load(Ordering::Relaxed), tries);
    tokio::fs::remove_file(&path).await.unwrap();
    tokio::fs::rename(&hidden, &path).await.unwrap();
    until(|| set_aside(&path).len() == 1).await;
    assert_eq!(far.stored(1).await, ["beside"]);
}

#[tokio::test]
async fn settings_out_of_range_do_not_open() {
    let dir = tempdir().unwrap();
    let with = |change: &dyn Fn(&mut StoreForwardConfig)| {
        let mut config = quick(dir.path());
        change(&mut config);
        config
    };
    for config in [
        with(&|c| c.max_block_bytes = 0),
        with(&|c| c.max_block_bytes = LARGEST_BLOCK + 1),
        with(&|c| c.send_timeout_ms = 0),
        with(&|c| c.retry_ms = 0),
        with(&|c| c.max_size_bytes = Some(2 * c.max_block_bytes - 1)),
    ] {
        let opened = StoreForward::open(&config, FarEnd::new(true)).await;
        assert!(matches!(opened, Err(SpoolError::Queue(_))), "{config:?}");
    }
    let config = with(&|c| c.max_size_bytes = Some(4 * c.max_block_bytes));
    let most = config.max_block_bytes;
    for bytes in [most - 1, 2 * most + 1] {
        let gather = Gather::new(bytes, HOUR);
        let opened = StoreForward::open_gathering(&config, FarEnd::new(true), gather).await;
        assert!(matches!(opened, Err(SpoolError::Queue(_))), "{bytes}");
    }
    // With no limit on the queue, one on a block is left.
    let gather = Gather::new((64 << 20) + 1, HOUR);
    let opened = StoreForward::open_gathering(&with(&|_| {}), FarEnd::new(true), gather).await;
    assert!(matches!(opened, Err(SpoolError::Queue(_))));
}

/// A small block that is stored in one go with a larger one that doesn't fit
/// says nothing of the room for the next.
#[tokio::test]
async fn a_stored_block_does_not_hide_one_that_was_not() {
    let dir = tempdir().unwrap();
    let config = StoreForwardConfig {
        max_size_bytes: Some(1500),
        max_block_bytes: 700,
        ..quick(dir.path())
    };
    let relay = StoreForward::open(&config, FarEnd::new(false))
        .await
        .unwrap();
    let large = vec![record(&"y".repeat(LONGEST)); 6];
    relay.store(&large).await.unwrap();
    relay.store(&large).await.unwrap();
    let small = [record("small")];
    let (over, fits) = tokio::join!(relay.store(&large), relay.store(&small));
    assert!(matches!(over, Err(StoreForwardError::Disk(_))), "{over:?}");
    fits.unwrap();
    assert!(!relay.takes_records());
}

/// Calls over the bytes that may wait hold nothing encoded, and go on once
/// there is room.
#[tokio::test]
async fn a_call_waits_for_room_to_encode() {
    let dir = tempdir().unwrap();
    let relay = StoreForward::open(&quick(dir.path()), FarEnd::new(false))
        .await
        .unwrap();
    let all = u32::try_from(relay.room.available_permits()).unwrap();
    let held = Arc::clone(&relay.room).acquire_many_owned(all).await;
    let records = [record("waits")];
    let mut storing = std::pin::pin!(relay.store(&records));
    let early = tokio::time::timeout(Duration::from_millis(50), &mut storing).await;
    assert!(early.is_err());
    drop(held);
    storing.await.unwrap();
    until(|| relay.room.available_permits() == all as usize).await;
}

/// A caller that gives up on `close` can call it again, and the queue opens
/// once that returns.
#[tokio::test]
async fn a_close_given_up_on_can_be_waited_for_again() {
    let dir = tempdir().unwrap();
    let config = quick(dir.path());
    for _ in 0..5 {
        let relay = StoreForward::open(&config, FarEnd::new(false))
            .await
            .unwrap();
        relay.store(&[record("kept")]).await.unwrap();
        tokio::select! {
            biased;
            closed = relay.close() => panic!("closed at the first poll: {closed:?}"),
            () = std::future::ready(()) => {}
        }
        relay.close().await.unwrap();
        assert!(
            relay.waiting.is_closed(),
            "it came back with the queue open"
        );
        relay.close().await.unwrap();
    }
}

/// A full queue is the caller's error and fails readiness until there is room,
/// well before a slow link has drained it. A block over the limit is an error that says nothing of the disk.
#[tokio::test]
async fn a_full_disk_is_the_callers_error_until_it_drains() {
    let dir = tempdir().unwrap();
    let config = StoreForwardConfig {
        max_size_bytes: Some(20_000),
        max_block_bytes: 500,
        ..quick(dir.path())
    };
    let far = FarEnd::new(false);
    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    let block: Vec<Record> = (0..5).map(|n| record(&format!("n{n}"))).collect();
    let mut stored = 0;
    let full = loop {
        match relay.store(&block).await {
            Ok(()) => stored += block.len(),
            Err(e) => break e,
        }
    };
    let StoreForwardError::Disk(cause) = &full else {
        panic!("{full:?}");
    };
    assert!(
        matches!(**cause, SpoolError::MaxSizeReached { .. }),
        "{full}"
    );
    assert!(stored > 0 && !relay.takes_records());

    far.takes_ms.store(100, Ordering::Relaxed);
    far.is_up.store(true, Ordering::Relaxed);
    until(|| relay.takes_records()).await;
    assert!(far.stored.lock().len() < stored, "ready while it drains");
    far.takes_ms.store(0, Ordering::Relaxed);
    assert_eq!(far.stored(stored).await.len(), stored);
    relay.store(&block).await.unwrap();

    let large = vec![record(&"y".repeat(LONGEST)); 6];
    let refused = relay.store(&large).await.unwrap_err();
    assert!(matches!(
        refused,
        StoreForwardError::TooLarge { max: 500, .. }
    ));
    assert!(relay.takes_records());
}

/// Records whose sync fails are the caller's error, never an answer that they
/// are stored, and aren't sent until a sync has covered them. The relay is ready
/// again once the disk syncs.
#[tokio::test]
async fn a_failed_sync_is_the_callers_error() {
    let dir = tempdir().unwrap();
    let far = FarEnd::new(false);
    let relay = StoreForward::open(&quick(dir.path()), Arc::clone(&far))
        .await
        .unwrap();
    relay.store(&[record("kept")]).await.unwrap();
    // The sync opens the segment by its path.
    tokio::fs::remove_file(dir.path().join("0.q"))
        .await
        .unwrap();
    let failed = relay.store(&[record("lost")]).await.unwrap_err();
    assert!(matches!(failed, StoreForwardError::Disk(_)), "{failed}");
    assert!(!relay.takes_records());
    far.is_up.store(true, Ordering::Relaxed);
    far.stored(1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sent = far.stored.lock().clone();
    // The disk check syncs a second later.
    if !relay.takes_records() {
        assert_eq!(sent, ["kept"]);
    }
    until(|| relay.takes_records()).await;
    relay.store(&[record("after")]).await.unwrap();
}

/// Room for less than a block is no room, so the check writes all of one.
#[cfg(unix)]
#[test]
fn the_disk_check_writes_a_whole_block() {
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    let held = std::fs::File::create(&probe).unwrap();
    super::probe_disk(&probe, 1_000_000).unwrap();
    assert_eq!(held.metadata().unwrap().len(), 1_000_000);
    assert!(!probe.exists(), "it is removed");
}

/// Records a failed sync left behind fill the queue, with less room than an empty
/// entry takes. They still go, and then there is room again.
#[tokio::test]
async fn a_failed_sync_near_the_size_limit_does_not_stop_the_queue() {
    let dir = tempdir().unwrap();
    let large = vec![record(&"y".repeat(LONGEST)); 6];
    // Two of these and their prefixes, and a few bytes that no prefix fits.
    let entry = encode(&large).len() + crate::spool_codec::PREFIX_LEN;
    let max_block_bytes = entry as u64 + 5;
    let config = StoreForwardConfig {
        max_size_bytes: Some(2 * max_block_bytes),
        max_block_bytes,
        ..quick(dir.path())
    };
    let far = FarEnd::new(false);
    let relay = StoreForward::open(&config, Arc::clone(&far)).await.unwrap();
    // A sync opens the segment by its path.
    let (segment, away) = (dir.path().join("0.q"), dir.path().join("away"));
    tokio::fs::rename(&segment, &away).await.unwrap();
    let (one, two) = tokio::join!(relay.store(&large), relay.store(&large));
    assert!(one.is_err() && two.is_err(), "{one:?}, {two:?}");
    tokio::fs::rename(&away, &segment).await.unwrap();
    // The disk syncs again, and the queue has no room for a block.
    tokio::time::sleep(DISK_CHECK * 2).await;
    assert!(!relay.takes_records());
    far.is_up.store(true, Ordering::Relaxed);
    far.stored(12).await;
    until(|| relay.takes_records()).await;
    relay.store(&large).await.unwrap();
}
