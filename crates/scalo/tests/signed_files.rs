// Project:   scalo
// File:      crates/scalo/tests/signed_files.rs
// Purpose:   A relay and a reader, both killed, with a link between that loses files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A relay process stores records with [`StoreForward`] and writes them to signed
//! files. A copier takes the files to a folder and loses, repeats, delays, cuts
//! short and changes some. A reader process reads the folder. Both are killed with
//! SIGKILL many times.
//!
//! The reader must name every file that is gone and no other. Once those are
//! copied again, every record the relay answered for must have come, and none
//! that was forged.

#![cfg(all(feature = "spool", feature = "transport-signed-files", unix))]

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::process::ExitStatusExt as _;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use scalo::spool::{Gather, StoreForward, StoreForwardConfig};
use scalo::transport::signed_files::SITE_HEADER;
use scalo::transport::{
    DeliveryStatus, PayloadFormat, Record, RecordMeta, SignedFileReceiver, SignedFileSender,
    SignedFilesConfig, SignedFilesListenConfig, TransportBase as _, TransportReceiver as _,
    TransportSender as _,
};

const TEST: &str = "records_outlive_kills_and_a_link_that_loses_files";
const SITE: &str = "north-1";

/// Set in the processes the test starts: which it is, where, and the first number
/// to store.
const ROLE: &str = "SIGNED_FILES_ROLE";
const DIR: &str = "SIGNED_FILES_DIR";
const FIRST: &str = "SIGNED_FILES_FIRST";

/// Times the relay is killed, and the records it answers for before each.
const KILLS: usize = 20;
const EACH: usize = 100;
/// Times the reader is killed, and the records it gives out before each.
const READER_KILLS: usize = 10;
const READER_LASTS: usize = 150;
/// For the slowest build host.
const PATIENCE: Duration = Duration::from_mins(1);

fn record(payload: String) -> Record {
    Record {
        payload: Bytes::from(payload),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Auto,
        },
    }
}

fn config(dir: &Path, files: &str, key: &str) -> SignedFilesConfig {
    let mut config = SignedFilesConfig::default();
    config.path = dir.join(files);
    config.site = SITE.into();
    config.signing_key_file = dir.join(key);
    config.max_unpacked_bytes = 64 * 1024;
    config.list_interval_ms = 1000;
    config
}

async fn sender(dir: &Path, files: &str, key: &str) -> SignedFileSender {
    let config = config(dir, files, key);
    SignedFileSender::open(&config).await.expect("a sender")
}

async fn relay(dir: &Path, sender: Arc<SignedFileSender>) -> StoreForward {
    let mut config = StoreForwardConfig::new(dir.join("queue"));
    config.max_block_bytes = 1_000;
    // Small enough that a fast disk gives the copier files to lose.
    let gather = Gather::new(1_000, Duration::from_millis(20));
    let relay = StoreForward::open_gathering(&config, sender, gather);
    relay.await.expect("a killed relay's queue opens")
}

async fn receiver(dir: &Path) -> SignedFileReceiver {
    reader_of(dir, &dir.join("in"), &dir.join("state")).await
}

async fn reader_of(dir: &Path, folder: &Path, state: &Path) -> SignedFileReceiver {
    let mut config = SignedFilesListenConfig::default();
    config.path = folder.into();
    config.state_path = state.into();
    config.sites = [(SITE.into(), dir.join("site.pub"))].into();
    config.scan_interval_ms = 5;
    config.settle_ms = 1;
    config.recv_timeout_ms = 20;
    let receiver = SignedFileReceiver::open(&config).await;
    receiver.expect("a killed reader's state opens")
}

fn report(line: &str) {
    let mut out = std::io::stdout().lock();
    writeln!(out, "={line}").expect("report it");
    out.flush().expect("flush the report");
}

/// Print each number once `store` has answered for it.
async fn run_relay(dir: &Path) {
    let first = std::env::var(FIRST).expect("a first number");
    let sender = sender(dir, "files", "site.key").await;
    let relay = relay(dir, Arc::new(sender)).await;
    for number in first.parse().expect("a number")..=usize::MAX {
        let records = [record(number.to_string())];
        let stored = tokio::time::timeout(PATIENCE, relay.store(&records)).await;
        stored.expect("stored in time").expect("stored");
        report(&number.to_string());
    }
}

/// Print each record once it is released as delivered, and give the first few
/// back as failed, which prints nothing.
async fn run_reader(dir: &Path) {
    let receiver = receiver(dir).await;
    let mut outcome = DeliveryStatus::Errored;
    let mut last = std::time::Instant::now();
    loop {
        let batch = receiver.recv(7).await.expect("records");
        if !batch.records.is_empty() {
            last = std::time::Instant::now();
        } else if last.elapsed() > PATIENCE {
            let (gaps, sites) = (receiver.gaps().await, receiver.sites().await);
            eprintln!("no record of late: {sites:?} {gaps:?}");
            std::process::exit(1);
        }
        if batch.commit_tokens.is_empty() {
            continue;
        }
        // Before the release: one killed after it has read them and printed nothing.
        if outcome == DeliveryStatus::Delivered {
            for record in &batch.records {
                report(std::str::from_utf8(&record.payload).expect("text"));
            }
        }
        let released = receiver.release(&batch.commit_tokens, outcome).await;
        released.expect("released");
        outcome = DeliveryStatus::Delivered;
    }
}

/// Run `role` in a process of its own, give each line it reports to `on_line`
/// until that says to stop, and kill it.
fn run_and_kill(role: &str, dir: &Path, first: usize, mut on_line: impl FnMut(&str) -> bool) {
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", TEST, "--nocapture"])
        .env(ROLE, role)
        .env(DIR, dir)
        .env(FIRST, first.to_string())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn it");
    let mut out = BufReader::new(child.stdout.take().expect("its stdout"));
    let mut line = String::new();
    let mut is_killed = false;
    while out.read_line(&mut line).expect("read it") > 0 {
        // The harness prints too, on the same line where it runs one test at a
        // time, and the kill can cut one short.
        let whole = line.strip_suffix('\n');
        if let Some((_, reported)) = whole.and_then(|line| line.rsplit_once('='))
            && !on_line(reported)
            && !is_killed
        {
            child.kill().expect("SIGKILL it");
            is_killed = true;
        }
        line.clear();
    }
    let ended = child.wait().expect("reap it");
    assert_eq!(ended.signal(), Some(9), "the {role} ended by itself");
}

/// What the copier does with a file.
#[derive(Clone, Copy)]
enum Turn {
    Copy,
    /// Copies it later, behind others.
    Late,
    Twice,
    Lose,
    CutShort,
    Change,
}

/// Two files are lost and two spoiled in every nineteen, manifests and data alike.
const TURNS: [Turn; 19] = [
    Turn::Copy,
    Turn::Late,
    Turn::Copy,
    Turn::Copy,
    Turn::Lose,
    Turn::Copy,
    Turn::Twice,
    Turn::Copy,
    Turn::Copy,
    Turn::CutShort,
    Turn::Late,
    Turn::Copy,
    Turn::Copy,
    Turn::Lose,
    Turn::Copy,
    Turn::Copy,
    Turn::Twice,
    Turn::Change,
    Turn::Copy,
];

fn names(dir: &Path) -> BTreeSet<String> {
    let files = fs::read_dir(dir).expect("list the files");
    let names = files.map(|file| file.expect("a file").file_name());
    names.filter_map(|name| name.into_string().ok()).collect()
}

/// Copies what the relay writes until `is_last`, and once more after.
fn copy_badly(from: &Path, to: &Path, is_last: &AtomicBool) {
    let mut seen = BTreeSet::new();
    let mut later: Vec<(usize, String)> = Vec::new();
    for round in 0.. {
        let ends = is_last.load(Ordering::Acquire);
        let due = later.extract_if(.., |(at, _)| *at <= round || ends);
        for (_, name) in due {
            fs::copy(from.join(&name), to.join(&name)).expect("copy it late");
        }
        // Newest first, so a manifest comes before its data too.
        let there = names(from);
        for name in there.into_iter().rev() {
            if seen.contains(&name) {
                continue;
            }
            let (source, copy) = (from.join(&name), to.join(&name));
            let turn = TURNS[seen.len() % TURNS.len()];
            match turn {
                Turn::Copy | Turn::Twice => drop(fs::copy(&source, &copy).expect("copy it")),
                Turn::Late | Turn::Lose => {}
                Turn::CutShort | Turn::Change => {
                    let mut bytes = fs::read(&source).expect("read it");
                    let middle = bytes.len() / 2;
                    if matches!(turn, Turn::Change) {
                        bytes[middle] ^= 1;
                    } else {
                        bytes.truncate(middle);
                    }
                    fs::write(&copy, bytes).expect("spoil it");
                }
            }
            if matches!(turn, Turn::Late | Turn::Twice) {
                later.push((round + 20, name.clone()));
            }
            seen.insert(name);
        }
        if ends && later.is_empty() {
            return;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
}

/// Tells the copier to end, whatever became of the rest.
struct Ends<'a>(&'a AtomicBool);

impl Drop for Ends<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Leave files in the folder that the site never signed: another key's, under the
/// site's name, and signed ones under another number.
async fn forge(dir: &Path) {
    let other = sender(dir, "forged", "other.key").await;
    let sent = other.send_record(&record("forged".into())).await;
    assert!(sent.is_ok(), "{sent:?}");
    other.close().await.expect("the forger closes");
    let forged = dir.join("forged/outbox");
    for name in names(&forged) {
        fs::copy(forged.join(&name), dir.join("in").join(&name)).expect("leave it");
    }
    let signed = dir.join("files/outbox");
    for name in names(&signed).iter().take(4) {
        let renamed = name.replacen(".0000000000", ".0000000009", 1);
        assert_ne!(&renamed, name);
        fs::copy(signed.join(name), dir.join("in").join(renamed)).expect("leave it");
    }
}

/// The number of a data file.
fn number(name: &str) -> Option<u64> {
    let numbered = name.strip_suffix(".ndjson.zst")?;
    numbered.rsplit('.').next()?.parse().ok()
}

/// The payloads of each file the relay kept, as any other tool reads them.
fn kept(outbox: &Path) -> BTreeMap<u64, Vec<String>> {
    let mut kept = BTreeMap::new();
    for name in names(outbox) {
        let Some(number) = number(&name) else {
            continue;
        };
        let packed = fs::File::open(outbox.join(&name)).expect("open it");
        let lines = zstd::decode_all(packed).expect("a zstd file");
        let payloads = lines.split(|byte| *byte == b'\n').filter(|l| !l.is_empty());
        let payloads = payloads.map(|line| {
            let line: serde_json::Value = serde_json::from_slice(line).expect("JSON");
            // A number is a line of valid JSON by itself.
            line.get("json").expect("a JSON payload").to_string()
        });
        kept.insert(number, payloads.collect());
    }
    kept
}

fn is_list(name: &str) -> bool {
    name.rsplit('.').next() == Some("list")
}

/// The numbers of the files that aren't in `to` as they are in `from`.
fn spoiled(from: &Path, to: &Path) -> (BTreeSet<u64>, Vec<String>) {
    let mut names: Vec<String> = names(from).into_iter().collect();
    names.retain(|name| fs::read(to.join(name)).ok() != fs::read(from.join(name)).ok());
    let files = names.iter().filter(|name| !is_list(name));
    let numbers = files.filter_map(|name| name.split('.').nth(2)?.parse().ok());
    (numbers.collect(), names)
}

fn write_keys(dir: &Path, name: &str) {
    let pair = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).expect("a key");
    for (end, pem) in [
        ("key", pair.serialize_pem()),
        ("pub", pair.public_key_pem()),
    ] {
        fs::write(dir.join(format!("{name}.{end}")), pem).expect("write the key");
    }
}

async fn until<T: PartialEq + std::fmt::Debug>(
    what: &str,
    want: T,
    mut now: impl AsyncFnMut() -> T,
) {
    let started = std::time::Instant::now();
    loop {
        let now = now().await;
        if now == want {
            return;
        }
        assert!(
            started.elapsed() < PATIENCE,
            "{what}: {now:?}, not {want:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_outlive_kills_and_a_link_that_loses_files() {
    if let Ok(role) = std::env::var(ROLE) {
        let dir = PathBuf::from(std::env::var(DIR).expect("a directory"));
        match role.as_str() {
            "relay" => run_relay(&dir).await,
            _ => run_reader(&dir).await,
        }
        return;
    }
    let temp = tempfile::tempdir().expect("a directory");
    let dir = temp.path();
    write_keys(dir, "site");
    write_keys(dir, "other");
    let (outbox, folder) = (dir.join("files/outbox"), dir.join("in"));
    fs::create_dir_all(&outbox).expect("make the outbox");
    fs::create_dir(&folder).expect("make the folder");

    let is_last = AtomicBool::new(false);
    let mut answered = 0;
    let mut arrived: Vec<String> = Vec::new();
    std::thread::scope(|scope| {
        let ends = Ends(&is_last);
        scope.spawn(|| copy_badly(&outbox, &folder, &is_last));
        let reading = scope.spawn(|| {
            let mut arrived = Vec::new();
            for _ in 0..READER_KILLS {
                let mut left = READER_LASTS;
                run_and_kill("reader", dir, 0, |line| {
                    arrived.push(line.to_owned());
                    left = left.saturating_sub(1);
                    left > 0
                });
            }
            arrived
        });
        for _ in 0..KILLS {
            // The one it was killed on may be stored too, and the next run stores
            // that number again.
            let first = answered;
            run_and_kill("relay", dir, first, |line| {
                answered = line.parse::<usize>().expect("a number") + 1;
                answered < first + EACH
            });
        }
        // The reader may have had them all, so more have to come.
        run_and_kill("relay", dir, answered, |line| {
            answered = line.parse::<usize>().expect("a number") + 1;
            !reading.is_finished()
        });
        let read = reading.join();
        drop(ends);
        arrived = read.expect("the reader ran");
    });
    assert!(answered >= KILLS * EACH);
    forge(dir).await;

    // What the kills left in the queue goes out, and a last list with it.
    let sender = Arc::new(sender(dir, "files", "site.key").await);
    let relay = relay(dir, Arc::clone(&sender)).await;
    relay.store(&[record("null".into())]).await.expect("stored");
    until("the last record is in a file", true, async || {
        kept(&outbox)
            .values()
            .flatten()
            .any(|record| record == "null")
    })
    .await;
    relay.close().await.expect("the relay closes");
    sender.close().await.expect("the sender closes");
    let kept = kept(&outbox);
    let last = *kept.keys().next_back().expect("a file");
    assert!(kept.keys().copied().eq(1..=last), "the numbers have a hole");
    for name in names(&outbox).iter().filter(|name| is_list(name)) {
        fs::copy(outbox.join(name), folder.join(name)).expect("copy the list");
    }

    let receiver = receiver(dir).await;
    let read = async |arrived: &mut Vec<String>| {
        let batch = receiver.recv(1_000).await.expect("records");
        for record in &batch.records {
            let site = record.header(SITE_HEADER).map(|site| &**site);
            assert_eq!(site, Some(SITE.as_bytes()));
            arrived.push(String::from_utf8(record.payload.to_vec()).expect("text"));
        }
        receiver
            .commit(&batch.commit_tokens)
            .await
            .expect("released");
        let gaps = receiver.gaps().await.expect("what is missing");
        let numbers = gaps.iter().flat_map(|gap| gap.first..=gap.last);
        numbers.collect::<BTreeSet<u64>>()
    };
    let (gone, files) = spoiled(&outbox, &folder);
    assert!(gone.len() > 10, "only {gone:?} were lost");
    until("the gaps are the files lost", gone, async || {
        read(&mut arrived).await
    })
    .await;
    for name in files {
        fs::copy(outbox.join(&name), folder.join(&name)).expect("copy it again");
    }
    until("no gap is left", BTreeSet::new(), async || {
        read(&mut arrived).await
    })
    .await;
    let site = receiver.sites().await.expect("the sites").remove(0);
    let finished = receiver.finished(SITE, site.generation).await;
    assert_eq!(finished.expect("what is read"), [(1, last)]);
    assert_eq!(receiver.sites().await.expect("the sites").len(), 1);
    receiver.close().await.expect("the receiver closes");

    let sent: BTreeSet<String> = kept.into_values().flatten().collect();
    for number in 0..answered {
        assert!(sent.contains(&number.to_string()), "{number} is in no file");
    }
    let arrived: BTreeSet<String> = arrived.into_iter().collect();
    let missing: Vec<_> = sent.difference(&arrived).collect();
    let forged: Vec<_> = arrived.difference(&sent).collect();
    assert!(
        missing.is_empty() && forged.is_empty(),
        "{missing:?} {forged:?}"
    );
}

/// Room for the reader's state on the small disk, and too little for a copy.
#[cfg(target_os = "linux")]
const NO_COPY: usize = 8 * 1024;

/// Fill the small disk `on` to all but `room` bytes.
#[cfg(target_os = "linux")]
fn fill(on: &Path, room: usize) {
    let size = rustix::fs::statvfs(on).expect("the disk's size");
    assert!(
        size.f_blocks * size.f_frsize <= 4 << 20,
        "not the small disk"
    );
    let mut filler = fs::File::create(on.join("filler")).expect("make the filler");
    while filler.write_all(&[0; 4096]).is_ok() {}
    let bytes = filler.metadata().expect("its size").len();
    let left = bytes.saturating_sub(room as u64);
    filler.set_len(left).expect("leave some room");
}

/// The copies this process has open on the small disk `on`. They have no name.
#[cfg(target_os = "linux")]
fn copies(on: &Path) -> usize {
    let on = fs::canonicalize(on).expect("the disk's own path");
    let open = fs::read_dir("/proc/self/fd").expect("what is open");
    let files = open.filter_map(|file| fs::read_link(file.ok()?.path()).ok());
    files
        .filter(|file| file.starts_with(&on) && file.to_string_lossy().ends_with(" (deleted)"))
        .count()
}

/// A record that doesn't compress, of the number `number`.
#[cfg(target_os = "linux")]
fn noise(number: usize) -> String {
    let mut word = number as u64 + 1;
    let words = std::iter::repeat_with(|| {
        word ^= word << 13;
        word ^= word >> 7;
        word ^= word << 17;
        format!("{word:016x}")
    });
    let words: String = words.take(1_000).collect();
    format!("{number} {words}")
}

/// Every record goes in and comes out once, on a disk that fills up at each step
/// of both and has room again after.
#[cfg(target_os = "linux")]
async fn run_on_a_small_disk(dir: &Path) {
    use scalo::transport::signed_files::{SignedFileGap, SignedFileState};

    let disk = dir.join("in");
    let filler = disk.join("filler");
    let unnamed = tempfile::tempfile_in(&disk).expect("a file as a copy is");
    assert_eq!(copies(&disk), 1);
    drop(unnamed);
    let sender = sender(dir, "in/files", "site.key").await;
    let rooms: Vec<usize> = (0..24).map(|step| step * 16 * 1024).collect();
    let mut failed = 0;
    for (number, room) in rooms.iter().enumerate() {
        fill(&disk, *room);
        let record = record(noise(number));
        let sent = sender.send_record(&record).await;
        fs::remove_file(&filler).expect("make room");
        if sent.is_ok() {
            continue;
        }
        assert!(number > 0, "the first file has its space on a full disk");
        assert!(
            matches!(sent, scalo::transport::SendResult::RetryAfter(_)),
            "{sent:?}"
        );
        failed += 1;
        let sent = sender.send_record(&record).await;
        assert!(sent.is_ok(), "{sent:?}");
    }
    assert!((1..rooms.len()).contains(&failed), "{failed} sends failed");
    sender.close().await.expect("the sender closes");
    let outbox = disk.join("files/outbox");
    let last = rooms.len() as u64;
    let numbers: BTreeSet<u64> = names(&outbox).iter().filter_map(|n| number(n)).collect();
    assert!(
        numbers.iter().copied().eq(1..=last),
        "a file for each record"
    );
    for name in names(&outbox).iter().filter(|name| number(name).is_some()) {
        let len = outbox.join(name).metadata().expect("a file").len();
        assert!(len > NO_COPY as u64, "{name}: {len}");
    }

    let mut arrived = Vec::new();
    let state = disk.join("state");
    let read = async |receiver: &SignedFileReceiver, arrived: &mut Vec<Bytes>| {
        let batch = receiver.recv(1).await.expect("records");
        let released = receiver.commit(&batch.commit_tokens).await;
        released.expect("released");
        arrived.extend(batch.records.into_iter().map(|record| record.payload));
    };
    let receiver = reader_of(dir, &outbox, &state).await;
    until("the first record is here", 1, async || {
        read(&receiver, &mut arrived).await;
        arrived.len()
    })
    .await;
    // Closed while the disk fills, or a copy it has would make room for the next.
    receiver.close().await.expect("the receiver closes");
    until("its copies are gone", 0, async || copies(&disk)).await;
    fill(&disk, NO_COPY);
    let receiver = reader_of(dir, &outbox, &state).await;
    until("the reader has no room", (true, false), async || {
        read(&receiver, &mut arrived).await;
        let gaps = receiver.gaps().await.expect("what is missing");
        let is_short = |gap: &SignedFileGap| gap.state == SignedFileState::NoRoom;
        (gaps.iter().any(is_short), receiver.is_healthy())
    })
    .await;
    assert_eq!(arrived.len(), 1);
    for room in rooms.iter().cycle().take(4 * rooms.len()) {
        fill(&disk, *room);
        read(&receiver, &mut arrived).await;
        fs::remove_file(&filler).expect("make room");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    until("every record is here", rooms.len(), async || {
        read(&receiver, &mut arrived).await;
        arrived.len()
    })
    .await;
    let generation = receiver.sites().await.expect("the sites")[0].generation;
    until("every file is finished", vec![(1, last)], async || {
        let finished = receiver.finished(SITE, generation).await;
        finished.expect("what is read")
    })
    .await;
    until("it is healthy", true, async || receiver.is_healthy()).await;
    receiver.close().await.expect("the receiver closes");
    until("its copies are gone", 0, async || copies(&disk)).await;
    let receiver = reader_of(dir, &outbox, &state).await;
    let finished = receiver.finished(SITE, generation).await;
    assert_eq!(finished.expect("what is read"), [(1, last)], "on disk");
    receiver.close().await.expect("the receiver closes");
    until("its copies are gone", 0, async || copies(&disk)).await;
    arrived.sort_unstable();
    let mut sent: Vec<_> = (0..rooms.len()).map(noise).map(Bytes::from).collect();
    sent.sort_unstable();
    assert!(arrived == sent, "{} of {}", arrived.len(), sent.len());
}

/// Files copied for pickup make room on a full disk, the oldest first, and stay
/// where they wouldn't make enough.
#[cfg(target_os = "linux")]
async fn run_out_of_room_with_files_picked_up(dir: &Path) {
    const RECORDS: u64 = 400;
    #[cfg(feature = "metrics")]
    let shown = {
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let shown = recorder.snapshotter();
        recorder.install().expect("the only recorder");
        shown
    };
    let disk = dir.join("in");
    let (outbox, pickup) = (disk.join("files/outbox"), dir.join("pickup"));
    fs::create_dir(&pickup).expect("a pickup folder");
    let mut config = config(dir, "in/files", "site.key");
    config.pickup_path = Some(pickup.clone());
    config.drop_sent_when_full = true;
    // One due while the disk is full would lose a file for its own room.
    config.list_interval_ms = 3_600_000;
    let sender = SignedFileSender::open(&config).await.expect("a sender");
    let newest_list = || names(&outbox).into_iter().rfind(|name| is_list(name));
    until("its first list is here", true, async || {
        newest_list().is_some()
    })
    .await;
    let numbers = |dir: &Path| -> BTreeSet<u64> {
        let names = names(dir);
        names.iter().filter_map(|name| number(name)).collect()
    };
    let is_copied = async |last: u64| {
        until("each file is copied", true, async || {
            numbers(&pickup).into_iter().eq(1..=last)
        })
        .await;
        let mark = format!("\"last\":{last}}}");
        until("the mark says so", true, async || {
            let text = fs::read_to_string(disk.join("files/picked_up.json"));
            text.is_ok_and(|text| text.ends_with(&mark))
        })
        .await;
    };

    let sent = sender.send_record(&record(noise(1))).await;
    assert!(sent.is_ok(), "{sent:?}");
    is_copied(1).await;
    // What fills the disk is another's, and one file is too little room.
    fill(&disk, 0);
    let sent = sender.send_record(&record(noise(2))).await;
    assert!(sent.is_ok(), "it has its space: {sent:?}");
    is_copied(2).await;
    fill(&disk, 0);
    let sent = sender.send_record(&record(noise(3))).await;
    assert!(
        matches!(sent, scalo::transport::SendResult::RetryAfter(_)),
        "{sent:?}"
    );
    assert!(numbers(&outbox).into_iter().eq(1..=2), "they stay");
    fs::remove_file(disk.join("filler")).expect("make room");

    for number in 3..=RECORDS {
        let record = record(noise(usize::try_from(number).expect("small")));
        let sent = sender.send_record(&record).await;
        assert!(sent.is_ok(), "file {number}: {sent:?}");
        is_copied(number).await;
    }
    let left = numbers(&outbox);
    let first = *left.first().expect("the newest files");
    assert!(first > 100, "the disk holds {} files", left.len());
    assert!(left.iter().copied().eq(first..=RECORDS), "the oldest went");
    #[cfg(feature = "metrics")]
    {
        use metrics_util::debugging::DebugValue;
        let dropped = shown.snapshot().into_vec().into_iter();
        let dropped: Vec<DebugValue> = dropped
            .filter(|(key, ..)| key.key().name() == "signed_files_dropped_early_total")
            .map(|(.., value)| value)
            .collect();
        assert_eq!(dropped, [DebugValue::Counter(first - 1)]);
    }
    let before = newest_list();
    fill(&disk, 0);
    sender.close().await.expect("the sender closes");
    assert!(newest_list() > before, "the last list has room");
    // Made as root where the host lets nobody else mount.
    fs::remove_dir_all(&pickup).expect("remove the copies");
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_that_fills_up_loses_nothing() {
    if let Ok(dir) = std::env::var(DIR) {
        return run_on_a_small_disk(Path::new(&dir)).await;
    }
    with_a_small_disk("a_disk_that_fills_up_loses_nothing");
}

#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_picked_up_make_room_on_a_full_disk() {
    if let Ok(dir) = std::env::var(DIR) {
        return run_out_of_room_with_files_picked_up(Path::new(&dir)).await;
    }
    with_a_small_disk("files_picked_up_make_room_on_a_full_disk");
}

/// Run `test` again with 4 MiB of disk at `in` of the directory [`DIR`] names.
#[cfg(target_os = "linux")]
fn with_a_small_disk(test: &str) {
    let temp = tempfile::tempdir().expect("a directory");
    let dir = temp.path();
    write_keys(dir, "site");
    fs::create_dir(dir.join("in")).expect("make the mount point");
    let small = "mount -t tmpfs -o size=4m none \"$SIGNED_FILES_DIR/in\"";
    let in_namespace = |own: &[&str], script: &str| {
        let mut command = Command::new(own[0]);
        command.args(&own[1..]);
        command.arg(format!("{DIR}={}", dir.display()));
        command.args(["sh", "-c", script]);
        command.arg(std::env::current_exe().expect("test binary"));
        command.status().is_ok_and(|status| status.success())
    };
    // A host can keep user namespaces from anyone but root.
    let ways = [
        &["unshare", "--user", "--map-root-user", "--mount", "env"][..],
        &["sudo", "-n", "unshare", "--mount", "env"],
    ];
    let Some(way) = ways.iter().find(|way| in_namespace(way, small)) else {
        let is_ci = std::env::var_os("CI").is_some();
        assert!(!is_ci, "CI must mount a small disk for this test");
        eprintln!("skipped: this host lets nobody mount a small disk");
        return;
    };
    let run = format!("exec \"$0\" --exact {test} --nocapture");
    assert!(in_namespace(way, &format!("{small} && {run}")));
}
