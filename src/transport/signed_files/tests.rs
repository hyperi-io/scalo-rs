// Project:   scalo
// File:      src/transport/signed_files/tests.rs
// Purpose:   The sender on a real disk, stopped at every step
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use sha2::{Digest as _, Sha384};

use super::format::{Hash, List, Manifest, Name, Part, read_line};
use super::keys::tests::pair;
use super::keys::{SigningKey, SiteKeys};
use super::outbox::steps::stop_after;
use super::outbox::{Outbox, Settings, Stop, names};
use super::{SignedFileSender, SignedFilesConfig};
use crate::compression::{Codec, Compression};
use crate::io::power;
use crate::transport::ack::DeadLetterReason;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::traits::{TransportBase as _, TransportSender as _};
use crate::transport::types::SendResult;
use crate::transport::work_batch::Record;

const SITE: &str = "north-1";
const HOUR: Duration = Duration::from_hours(1);

/// A site's directory and its key pair.
struct Site {
    dir: tempfile::TempDir,
    private: String,
    keys: SiteKeys,
}

impl Site {
    fn new() -> Self {
        let (private, public) = pair();
        Self {
            dir: tempfile::tempdir().unwrap(),
            private,
            keys: SiteKeys::from_pem([(SITE, public.as_bytes())]).unwrap(),
        }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    /// The site as a power cut leaves it, on another disk.
    fn cut(self) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let left = dir.path().join("left");
        power::cut(&left);
        for entry in fs::read_dir(&left).unwrap().map(Result::unwrap) {
            fs::rename(entry.path(), dir.path().join(entry.file_name())).unwrap();
        }
        Self { dir, ..self }
    }

    fn settings(&self) -> Settings {
        Settings {
            root: self.path("files"),
            site: SITE.into(),
            max_unpacked_bytes: 64 * 1024,
            keep: HOUR,
            max_kept_bytes: None,
        }
    }

    fn open_with(&self, settings: Settings, picked_up: &Arc<AtomicU64>) -> TransportResult<Outbox> {
        let key = SigningKey::from_pem(self.private.as_bytes())?;
        Outbox::open(settings, key, Arc::clone(picked_up))
    }

    fn open(&self) -> Outbox {
        let nothing_copies = Arc::new(AtomicU64::new(u64::MAX));
        self.open_with(self.settings(), &nothing_copies).unwrap()
    }

    fn config(&self) -> SignedFilesConfig {
        fs::write(self.path("site.key"), &self.private).unwrap();
        SignedFilesConfig {
            path: self.path("files"),
            site: SITE.into(),
            signing_key_file: self.path("site.key"),
            max_unpacked_bytes: 64 * 1024,
            ..SignedFilesConfig::default()
        }
    }

    /// Check every file in `dir` as a reader would, and return its hash and
    /// payloads by number.
    fn read(&self, dir: &Path) -> BTreeMap<u64, (Hash, Vec<Bytes>)> {
        let there = names(dir).unwrap();
        let mut files = BTreeMap::new();
        let mut before: Option<Manifest> = None;
        let manifests = there.iter().filter(|name| name.part == Part::Manifest);
        let manifests: BTreeMap<u64, &Name> = manifests.map(|name| (name.number, name)).collect();
        for (number, name) in manifests {
            let envelope = fs::read(dir.join(name.to_string())).unwrap();
            let manifest = Manifest::open(name, &envelope, &self.keys).unwrap();
            if let Some(before) = before.filter(|before| before.number + 1 == number) {
                assert_eq!(manifest.previous, Some(before.sha384), "{number}");
            }
            let data = Name {
                part: Part::Data,
                ..name.clone()
            };
            // A reader waits for a manifest's data, so it's no fault here.
            let Ok(stored) = fs::read(dir.join(data.to_string())) else {
                before = Some(manifest);
                continue;
            };
            assert_eq!(stored.len() as u64, manifest.bytes);
            assert_eq!(manifest.sha384.0[..], Sha384::digest(&stored)[..]);
            let limit = usize::try_from(manifest.unpacked_bytes).unwrap();
            let text = Compression::new(Codec::Zstd);
            let text = text.decode_limited(&stored, limit).unwrap();
            assert_eq!(text.len(), limit);
            let lines = text.trim_ascii_end().split(|byte| *byte == b'\n');
            let payloads = lines.map(|line| read_line(line).unwrap().payload);
            let payloads: Vec<Bytes> = payloads.collect();
            assert_eq!(payloads.len() as u64, manifest.records);
            files.insert(number, (manifest.sha384, payloads));
            before = Some(manifest);
        }
        files
    }

    fn newest_list(&self, dir: &Path) -> List {
        let there = names(dir).unwrap();
        let lists = there.iter().filter(|name| name.part == Part::List);
        let name = lists.max_by_key(|name| name.number).unwrap();
        let envelope = fs::read(dir.join(name.to_string())).unwrap();
        List::open(name, &envelope, &self.keys).unwrap()
    }
}

pub(super) fn record(payload: impl Into<Bytes>) -> Record {
    Record {
        payload: payload.into(),
        key: None,
        headers: Vec::new(),
        metadata: crate::transport::work_batch::RecordMeta {
            timestamp_ms: None,
            format: crate::transport::types::PayloadFormat::Json,
        },
    }
}

pub(super) fn block(name: &str) -> Vec<Record> {
    (0..3).map(|n| record(format!("{name}{n}"))).collect()
}

/// Every hash a number ever had where a reader could see it.
#[derive(Default)]
struct Seen(BTreeMap<u64, Hash>);

impl Seen {
    fn look(&mut self, site: &Site) {
        for (number, (hash, _)) in site.read(&site.path("files/outbox")) {
            let first = *self.0.entry(number).or_insert(hash);
            assert_eq!(first, hash, "number {number} got other content");
        }
    }
}

/// What happens to a sender that was stopped part way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum After {
    GoesOn,
    Restarts,
    /// Restarts with nothing but what was synced.
    LosesPower,
}

/// Stopped at each step in turn, a block is written again and every record is
/// there, with no number used twice.
#[test]
fn a_block_survives_a_stop_at_any_step() {
    let afters = [After::GoesOn, After::Restarts, After::LosesPower];
    let cases = (0..=6).flat_map(|stops| afters.map(|after| (stops, after)));
    for ((stops, after), is_first) in cases.flat_map(|case| [(case, true), (case, false)]) {
        let what = format!("{after:?} at {stops}, {is_first}");
        let mut site = Site::new();
        power::watch(site.dir.path());
        let mut seen = Seen::default();
        let mut sent = Vec::new();
        let mut outbox = site.open();
        if !is_first {
            outbox.put(&block("a")).unwrap();
            sent.extend(block("a"));
        }
        stop_after(Some(stops));
        let stopped = outbox.put(&block("b")).is_err();
        stop_after(None);
        assert_eq!(stopped, stops < 6, "the steps of a block");
        // A copy job may have taken what is there by now.
        seen.look(&site);
        if after != After::GoesOn {
            drop(outbox);
            if after == After::LosesPower {
                site = site.cut();
            }
            outbox = site.open();
            seen.look(&site);
        }
        if stopped {
            outbox.put(&block("b")).unwrap();
        }
        outbox.put(&block("c")).unwrap();
        outbox.list().unwrap();
        seen.look(&site);

        let files = site.read(&site.path("files/outbox"));
        let last = outbox.last();
        assert!(files.keys().copied().eq(1..=last), "{what}: a gap");
        let there: BTreeSet<Bytes> = files.into_values().flat_map(|(_, there)| there).collect();
        sent.extend(["b", "c"].iter().flat_map(|name| block(name)));
        let sent = sent.into_iter().map(|record| record.payload);
        assert_eq!(there, sent.collect(), "{what}");
        let signed = site.newest_list(&site.path("files/outbox"));
        assert_eq!((signed.last, signed.kept), (last, vec![(1, last)]));
        assert_eq!(names(&site.path("files/staged")).unwrap().len(), 0);
    }
}

#[test]
fn a_list_survives_a_stop_at_any_step() {
    for (stops, loses_power) in (0..=2).flat_map(|stops| [(stops, false), (stops, true)]) {
        let mut site = Site::new();
        power::watch(site.dir.path());
        let mut outbox = site.open();
        outbox.put(&block("a")).unwrap();
        outbox.list().unwrap();
        stop_after(Some(stops));
        let stopped = outbox.list().is_err();
        stop_after(None);
        assert_eq!(stopped, stops < 2, "the steps of a list");
        drop(outbox);
        if loses_power {
            site = site.cut();
        }
        site.open().list().unwrap();
        let list = site.newest_list(&site.path("files/outbox"));
        assert_eq!(list.count, 3, "each counter is used once");
        assert_eq!(names(&site.path("files/staged")).unwrap().len(), 0);
    }
}

#[test]
fn only_the_newest_lists_stay() {
    let site = Site::new();
    let mut outbox = site.open();
    for _ in 0..50 {
        outbox.list().unwrap();
    }
    let there = names(&site.path("files/outbox")).unwrap();
    let counts: BTreeSet<u64> = there.iter().map(|name| name.number).collect();
    assert!(counts.iter().copied().eq(3..=50), "{counts:?}");
}

#[test]
fn a_block_over_a_file_is_cut_into_several() {
    let site = Site::new();
    let mut outbox = site.open();
    let each = 30_000;
    let records: Vec<Record> = (0..5_u8).map(|n| record(vec![b'a' + n; each])).collect();
    outbox.put(&records).unwrap();
    let files = site.read(&site.path("files/outbox"));
    let sizes: Vec<usize> = files.values().map(|(_, sent)| sent.len()).collect();
    assert_eq!(sizes, [2, 2, 1]);
    let sent = files.into_values().flat_map(|(_, sent)| sent);
    assert!(sent.eq(records.into_iter().map(|r| r.payload)), "in order");

    let error = outbox.put(&[record(vec![b'a'; 64 * 1024])]).unwrap_err();
    std::assert_matches!(
        error,
        Stop::Transport(TransportError::MessageTooLarge { .. })
    );
    assert_eq!(outbox.last(), 3, "it takes no number");
}

/// Set the age of every data file in the outbox.
fn age(site: &Site, by: Duration) {
    let dir = site.path("files/outbox");
    for name in names(&dir).unwrap() {
        let file = File::options().write(true).open(dir.join(name.to_string()));
        let then = SystemTime::now() - by;
        file.unwrap().set_modified(then).unwrap();
    }
}

#[test]
fn files_go_once_old_or_over_the_limit_and_copied() {
    // (age, a limit of one file, the last number copied, the first left of 3)
    for (by, is_limited, copied, first_left) in [
        (Duration::ZERO, false, u64::MAX, 1),
        (HOUR * 2, false, u64::MAX, 4),
        (HOUR * 2, false, 2, 3),
        (HOUR * 2, false, 0, 1),
        (Duration::ZERO, true, u64::MAX, 3),
        (Duration::ZERO, true, 1, 2),
    ] {
        let site = Site::new();
        let mut outbox = site.open();
        for name in ["a", "b", "c"] {
            outbox.put(&block(name)).unwrap();
        }
        drop(outbox);
        age(&site, by);
        let first = names(&site.path("files/outbox")).unwrap();
        let first = first.iter().find(|name| name.part == Part::Data).unwrap();
        let first = site.path("files/outbox").join(first.to_string());
        let bytes = first.metadata().unwrap().len();
        let settings = Settings {
            max_kept_bytes: is_limited.then_some(bytes + 4),
            ..site.settings()
        };
        let copied = Arc::new(AtomicU64::new(copied));
        let mut outbox = site.open_with(settings, &copied).unwrap();
        outbox.prune().unwrap();
        let there = names(&site.path("files/outbox")).unwrap();
        for part in [Part::Data, Part::Manifest] {
            let of = there.iter().filter(|name| name.part == part);
            let numbers: BTreeSet<u64> = of.map(|name| name.number).collect();
            assert!(numbers.iter().copied().eq(first_left..4), "{numbers:?}");
        }
        outbox.put(&block("d")).unwrap();
        assert_eq!(outbox.last(), 4, "numbers go on");
    }
}

#[test]
fn a_directory_its_state_does_not_know_does_not_open() {
    type Break = fn(&Site);
    let cases: [(Break, &str); 6] = [
        (|_| (), ""),
        (
            |site| fs::remove_file(site.path("files/state.json")).unwrap(),
            "there is no state.json",
        ),
        (
            |site| fs::write(site.path("files/state.json"), "{").unwrap(),
            "state.json can't be read",
        ),
        (
            // As after a restore of the state alone.
            |site| {
                let path = site.path("files/state.json");
                let text = fs::read_to_string(&path).unwrap();
                fs::write(&path, text.replace("\"last\":2", "\"last\":1")).unwrap();
            },
            "Numbers would be used twice",
        ),
        (
            |site| {
                let path = site.path("files/state.json");
                let text = fs::read_to_string(&path).unwrap();
                fs::write(&path, text.replace("north-1", "south")).unwrap();
            },
            "its files are of site `south`",
        ),
        (
            |site| {
                let other = Site::new();
                other.open().put(&block("o")).unwrap();
                let from = other.path("files/outbox");
                for name in names(&from).unwrap() {
                    let name = name.to_string();
                    fs::copy(from.join(&name), site.path("files/outbox").join(&name)).unwrap();
                }
            },
            "of another start",
        ),
    ];
    for (change, want) in cases {
        let site = Site::new();
        let mut outbox = site.open();
        outbox.put(&block("a")).unwrap();
        outbox.put(&block("b")).unwrap();
        let copied = Arc::new(AtomicU64::new(u64::MAX));
        let held = site.open_with(site.settings(), &copied).err().unwrap();
        assert!(held.to_string().contains("another sender"), "{held}");
        drop(outbox);
        change(&site);
        let opened = site.open_with(site.settings(), &copied);
        let error = opened.err().map_or_default(|e| e.to_string());
        assert_eq!(error.is_empty(), want.is_empty(), "{want}: {error}");
        assert!(error.contains(want), "{error}");
    }
}

/// Stopped at each step, the copies go on where they were, in order, and a file
/// the tool took does not come back.
#[test]
fn pickup_copies_survive_a_stop_at_any_step() {
    let mut stops = 0;
    loop {
        let site = Site::new();
        let to = site.path("pickup");
        fs::create_dir(&to).unwrap();
        let copied = Arc::new(AtomicU64::new(0));
        let mut outbox = site.open_with(site.settings(), &copied).unwrap();
        outbox.put(&block("a")).unwrap();
        outbox
            .pickup(to.clone(), Arc::clone(&copied))
            .unwrap()
            .run()
            .unwrap();
        // The tool takes the first file.
        let taken = names(&to).unwrap();
        assert_eq!(taken.len(), 2);
        for name in taken {
            fs::remove_file(to.join(name.to_string())).unwrap();
        }
        outbox.put(&block("b")).unwrap();
        outbox.put(&block("c")).unwrap();
        outbox.list().unwrap();
        assert_eq!(outbox.not_picked_up(), 2);
        let mut pickup = outbox.pickup(to.clone(), Arc::clone(&copied)).unwrap();
        stop_after(Some(stops));
        let stopped = pickup.run().is_err();
        stop_after(None);
        let mark = copied.load(Ordering::Relaxed);
        assert!(site.read(&to).len() as u64 >= mark - 1, "the mark is ahead");
        let mut pickup = outbox.pickup(to.clone(), Arc::clone(&copied)).unwrap();
        pickup.run().unwrap();
        assert!(site.read(&to).keys().copied().eq(2..=3), "{stops}");
        assert_eq!(site.newest_list(&to).last, 3);
        assert_eq!(outbox.not_picked_up(), 0);
        if !stopped {
            break;
        }
        stops += 1;
    }
    assert_eq!(stops, 10, "two for each of the five files");
}

fn payloads(site: &Site, dir: &str) -> Vec<Bytes> {
    let files = site.read(&site.path(dir));
    files.into_values().flat_map(|(_, sent)| sent).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sender_writes_blocks_and_closes_with_a_list() {
    let site = Site::new();
    fs::create_dir(site.path("pickup")).unwrap();
    let config = SignedFilesConfig {
        pickup_path: Some(site.path("pickup")),
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    assert!(sender.send_batch(&block("a")).await.is_ok());
    assert!(
        sender
            .send("events", Bytes::from_static(b"{}"))
            .await
            .is_ok()
    );

    let large = record(vec![b'\0'; 11_000]);
    let limit = 64 * 1024;
    let reason = sender.dead_letter_reason(&large);
    std::assert_matches!(reason, Some(DeadLetterReason::TooLarge { bytes, limit: l }) if bytes > limit && l == limit);
    let mut mixed = block("b");
    mixed.insert(1, large);
    let result = sender.send_batch(&mixed).await;
    assert!(result.is_filtered_dlq(), "the rest of the block went");

    sender.close().await.unwrap();
    sender.close().await.unwrap();
    let closed = sender.send_batch(&block("c")).await;
    std::assert_matches!(closed, SendResult::Fatal(TransportError::Closed));
    for dir in ["files/outbox", "pickup"] {
        assert_eq!(
            payloads(&site, dir),
            ["a0", "a1", "a2", "{}", "b0", "b1", "b2"],
            "{dir}"
        );
        assert_eq!(site.newest_list(&site.path(dir)).last, 3);
    }
    // The directory is free again, and numbers go on.
    let sender = SignedFileSender::open(&config).await.unwrap();
    assert!(sender.send_batch(&block("c")).await.is_ok());
    sender.close().await.unwrap();
    assert_eq!(site.newest_list(&site.path("pickup")).last, 4);
}

/// A caller that gives up leaves its file to finish, and the next block waits.
#[tokio::test(flavor = "multi_thread")]
async fn a_send_given_up_on_leaves_whole_files() {
    let site = Site::new();
    let sender = SignedFileSender::open(&site.config()).await.unwrap();
    for n in 0..20 {
        let records = block(&format!("a{n}-"));
        let wait = Duration::from_micros(n * 200);
        let _ = tokio::time::timeout(wait, sender.send_batch(&records)).await;
        assert!(sender.send_batch(&records).await.is_ok());
    }
    sender.close().await.unwrap();
    let sent: BTreeSet<Bytes> = payloads(&site, "files/outbox").into_iter().collect();
    assert_eq!(sent.len(), 60);
    let list = site.newest_list(&site.path("files/outbox"));
    assert_eq!(list.kept, [(1, list.last)]);
}

/// A medium that is out holds the copies and never the sends.
#[tokio::test(flavor = "multi_thread")]
async fn a_pickup_folder_that_is_away_fails_no_send() {
    let site = Site::new();
    let config = SignedFilesConfig {
        pickup_path: Some(site.path("medium")),
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    assert!(sender.send_batch(&block("a")).await.is_ok());
    assert!(sender.is_healthy());
    sender.close().await.unwrap();
    let list = site.newest_list(&site.path("files/outbox"));
    assert_eq!((list.last, list.not_picked_up), (1, 1));

    fs::create_dir(site.path("medium")).unwrap();
    let sender = SignedFileSender::open(&config).await.unwrap();
    sender.close().await.unwrap();
    assert_eq!(payloads(&site, "medium"), ["a0", "a1", "a2"]);
}

#[tokio::test]
async fn a_setting_out_of_range_is_named() {
    type Change = fn(&mut SignedFilesConfig);
    let site = Site::new();
    let cases: [(Change, &str); 8] = [
        (|c| c.path = PathBuf::new(), "path"),
        (|c| c.site = "North".into(), "site"),
        (|c| c.signing_key_file = PathBuf::new(), "signing_key_file"),
        (|c| c.max_unpacked_bytes = 1, "max_unpacked_bytes"),
        (|c| c.keep_hours = 0, "keep_hours"),
        (|c| c.list_interval_ms = 0, "list_interval_ms"),
        (
            |c| c.signing_key_file = "/no/such.key".into(),
            "/no/such.key",
        ),
        (|c| c.signing_key_file = "Cargo.toml".into(), "ML-DSA-87"),
    ];
    for (change, want) in cases {
        let mut config = site.config();
        change(&mut config);
        let error = SignedFileSender::open(&config).await.err().unwrap();
        std::assert_matches!(&error, TransportError::Config(why) if why.contains(want), "{want}");
    }
}
