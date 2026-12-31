// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/tests.rs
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
use std::task::Poll;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use sha2::{Digest as _, Sha384};

use super::format::{Hash, List, Manifest, Name, Part, read_line};
use super::keys::tests::pair;
use super::keys::{SigningKey, SiteKeys};
use super::outbox::steps::{full_after, stop_after};
use super::outbox::{Outbox, Settings, Stop, names};
use super::pickup::look;
use super::{SignedFileSender, SignedFilesConfig};
use crate::compression::{Codec, Compression};
use crate::io::{power, sync_dir};
use crate::transport::ack::DeadLetterReason;
use crate::transport::delivery::DeliveryRequirement;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::factory::AnySender;
#[cfg(feature = "expression")]
use crate::transport::filter::{FilterAction, FilterRule};
use crate::transport::traits::{TransportBase as _, TransportSender as _};
use crate::transport::types::{SendResult, TransportConfig, TransportType};
use crate::transport::work_batch::Record;

const SITE: &str = "north-1";
const HOUR: Duration = Duration::from_hours(1);

/// The config section of a sender in `dir`, whose key it writes there.
#[cfg(feature = "transport-all")]
pub(crate) fn sender_section(dir: &Path) -> serde_json::Value {
    let key = dir.join("signing.key");
    fs::write(&key, pair().0).unwrap();
    serde_json::json!({
        "path": dir.join("signed"),
        "site": SITE,
        "signing_key_file": key,
    })
}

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
            drop_sent_when_full: false,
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
        if stops < 3 {
            let staged = names(&site.path("files/staged")).unwrap();
            assert_eq!(staged, [], "{what}: disk space held with no number");
        }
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
        // Other content first, which shows a number used twice.
        outbox.put(&block("c")).unwrap();
        if stopped {
            outbox.put(&block("b")).unwrap();
        }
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
        let list = site.newest_list(&site.path("files/outbox"));
        let want = (if stopped { 1 } else { 2 }, 1, vec![(1, 1)]);
        assert_eq!((list.count, list.last, list.kept), want, "{stops}");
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
    let dir = site.path("files/outbox");
    let counts = || -> BTreeSet<u64> {
        let there = names(&dir).unwrap();
        there.iter().map(|name| name.number).collect()
    };
    assert!(counts().iter().copied().eq(3..=50), "{:?}", counts());
    // Ones that a stop left go at the next open.
    drop(outbox);
    let newest = names(&dir).unwrap().remove(0);
    for number in [1, 2] {
        let old = Name {
            number,
            ..newest.clone()
        };
        let old = dir.join(old.to_string());
        fs::copy(dir.join(newest.to_string()), old).unwrap();
    }
    drop(site.open());
    assert!(counts().iter().copied().eq(3..=50), "{:?}", counts());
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

/// A limit smaller than a block takes none of the block's own files, and holds
/// the next block until they are copied.
#[test]
fn a_limit_under_a_block_keeps_the_whole_block() {
    let site = Site::new();
    let copied = Arc::new(AtomicU64::new(0));
    let settings = || Settings {
        max_kept_bytes: Some(1),
        ..site.settings()
    };
    let mut outbox = site.open_with(settings(), &copied).unwrap();
    let records: Vec<Record> = (0..5_u8).map(|n| record(vec![b'a' + n; 30_000])).collect();
    let numbers = || -> Vec<u64> {
        let files = site.read(&site.path("files/outbox"));
        files.into_keys().collect()
    };
    for mark in [0, u64::MAX] {
        copied.store(mark, Ordering::Relaxed);
        outbox.put(&records).unwrap();
        let last = outbox.last();
        assert_eq!(numbers(), [last - 2, last - 1, last], "copied to {mark}");
        copied.store(last - 1, Ordering::Relaxed);
        std::assert_matches!(outbox.put(&block("b")), Err(Stop::NotPickedUp));
        assert_eq!((numbers(), outbox.last()), (vec![last], last));
        // A restart counts them the same.
        drop(outbox);
        outbox = site.open_with(settings(), &copied).unwrap();
        std::assert_matches!(outbox.put(&block("b")), Err(Stop::NotPickedUp));
        copied.store(last, Ordering::Relaxed);
    }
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

/// A clock put right makes no file old that was written under the wrong one.
#[test]
fn a_clock_that_is_set_removes_no_file() {
    for (hours, is_stamped_wrong) in [(100, true), (100, false), (-100, true), (-100, false)] {
        let what = format!("{hours} hours, stamped wrong: {is_stamped_wrong}");
        let site = Site::new();
        let mut outbox = site.open();
        outbox.put(&block("a")).unwrap();
        outbox.set_clock(hours, is_stamped_wrong);
        outbox.put(&block("b")).unwrap();
        drop(outbox);
        site.open().prune().unwrap();
        let dir = site.path("files/outbox");
        assert!(site.read(&dir).into_keys().eq([1, 2]), "{what}");
        // A time ahead would keep the file, and those after it, for longer.
        for name in names(&dir).unwrap() {
            let data = dir.join(name.to_string()).metadata().unwrap();
            assert!(data.modified().unwrap() <= SystemTime::now(), "{what}");
        }
    }
}

/// The same for a file that has its number and isn't in `outbox/` yet, where the
/// clock is set before the next send.
#[test]
fn a_clock_that_is_set_removes_no_unfinished_file() {
    for steps in 0.. {
        let site = Site::new();
        let mut outbox = site.open();
        stop_after(Some(steps));
        let stopped = outbox.put(&block("a")).is_err();
        stop_after(None);
        if !stopped {
            assert!(steps > 3, "{steps} steps for a file");
            return;
        }
        outbox.set_clock(100, true);
        outbox.prune().unwrap();
        outbox.put(&block("b")).unwrap();
        let last = outbox.last();
        drop(outbox);
        site.open().prune().unwrap();
        let files = site.read(&site.path("files/outbox"));
        assert!(files.into_keys().eq(1..=last), "stopped at step {steps}");
    }
}

/// A block that stops part way and comes again gets no second file for the
/// records that have one.
#[test]
fn a_block_that_comes_again_goes_on_from_its_files() {
    let site = Site::new();
    let records: Vec<Record> = (0..5_u8).map(|n| record(vec![b'a' + n; 30_000])).collect();
    let want: Vec<&Bytes> = records.iter().map(|record| &record.payload).collect();
    for steps in 1.. {
        let dir = format!("files{steps}");
        let settings = Settings {
            root: site.path(&dir),
            ..site.settings()
        };
        let copied = Arc::new(AtomicU64::new(u64::MAX));
        let mut outbox = site.open_with(settings, &copied).unwrap();
        stop_after(Some(steps));
        let stopped = outbox.put(&records).is_err();
        stop_after(None);
        if !stopped {
            assert!(steps > 10, "{steps} steps for three files");
            return;
        }
        outbox.put(&records).unwrap();
        let files = site.read(&site.path(&dir).join("outbox"));
        let got: Vec<&Bytes> = files.values().flat_map(|(_, payloads)| payloads).collect();
        assert_eq!(got.len(), want.len(), "stopped at step {steps}");
        assert!(got == want, "stopped at step {steps}");
        // The same records sent later are another block.
        outbox.put(&records).unwrap();
        let files = site.read(&site.path(&dir).join("outbox"));
        let again: usize = files.values().map(|(_, payloads)| payloads.len()).sum();
        assert_eq!(again, 2 * want.len(), "stopped at step {steps}");
    }
}

/// A block that comes again is written again where the limit took its first
/// files in between.
#[test]
fn a_block_that_comes_again_is_whole_after_a_prune() {
    let records: Vec<Record> = (0..5_u8).map(|n| record(vec![b'a' + n; 30_000])).collect();
    let want: Vec<&Bytes> = records.iter().map(|record| &record.payload).collect();
    for steps in 0.. {
        let site = Site::new();
        let settings = Settings {
            max_kept_bytes: Some(1),
            ..site.settings()
        };
        let copied = Arc::new(AtomicU64::new(u64::MAX));
        let mut outbox = site.open_with(settings, &copied).unwrap();
        stop_after(Some(steps));
        let stopped = outbox.put(&records).is_err();
        stop_after(None);
        if !stopped {
            assert!(steps > 10, "{steps} steps for three files");
            return;
        }
        outbox.put(&records).unwrap();
        let got = payloads(&site, "files/outbox");
        assert!(
            got.iter().eq(want.iter().copied()),
            "stopped at step {steps}"
        );
    }
}

/// A block that comes again goes on where the limit took its first files, once
/// they are copied for pickup.
#[test]
fn a_block_that_comes_again_goes_on_from_copied_files() {
    let records: Vec<Record> = (0..5_u8).map(|n| record(vec![b'a' + n; 30_000])).collect();
    let want: Vec<&Bytes> = records.iter().map(|record| &record.payload).collect();
    for steps in 0.. {
        let site = Site::new();
        let settings = Settings {
            max_kept_bytes: Some(1),
            ..site.settings()
        };
        let to = site.path("pickup");
        fs::create_dir(&to).unwrap();
        let mut outbox = site.open_with(settings, &Arc::default()).unwrap();
        let mut pickup = outbox.pickup(to).unwrap();
        stop_after(Some(steps));
        let stopped = outbox.put(&records).is_err();
        stop_after(None);
        if !stopped {
            assert!(steps > 10, "{steps} steps for three files");
            return;
        }
        pickup.run().unwrap();
        // The first try can find a file that has its number and no copy yet.
        if outbox.put(&records).is_err() {
            pickup.run().unwrap();
            outbox.put(&records).unwrap();
        }
        pickup.run().unwrap();
        let got = payloads(&site, "pickup");
        assert!(
            got.iter().eq(want.iter().copied()),
            "stopped at step {steps}: {} records",
            got.len()
        );
    }
}

/// Old files go before a file that waits for its number, which a disk they fill
/// has no room for.
#[test]
fn old_files_go_while_the_last_one_can_not_finish() {
    let site = Site::new();
    let settings = Settings {
        keep: Duration::from_millis(20),
        ..site.settings()
    };
    let copied = Arc::new(AtomicU64::new(u64::MAX));
    let mut outbox = site.open_with(settings, &copied).unwrap();
    outbox.put(&block("a")).unwrap();
    // The step after `state.json` has the number.
    stop_after(Some(3));
    outbox.put(&block("b")).unwrap_err();
    std::thread::sleep(Duration::from_millis(40));
    stop_after(Some(0));
    outbox.takes_a_block().unwrap_err();
    stop_after(None);
    let there = names(&site.path("files/outbox")).unwrap();
    assert!(there.is_empty(), "{there:?}");
    assert_eq!(outbox.last(), 1, "the second file has no number yet");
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
        let last = names(&site.path("files/outbox")).unwrap();
        let last = last.iter().filter(|name| name.number == 3);
        let last = last.map(|name| site.path("files/outbox").join(name.to_string()));
        let bytes: u64 = last.map(|file| file.metadata().unwrap().len()).sum();
        let settings = Settings {
            // Two files' sizes can differ by a few bytes.
            max_kept_bytes: is_limited.then_some(bytes + 100),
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
        let is_full = is_limited && first_left < 3;
        let put = outbox.put(&block("d"));
        assert_eq!(matches!(put, Err(Stop::NotPickedUp)), is_full, "{put:?}");
        assert_eq!(outbox.last(), if is_full { 3 } else { 4 });
    }
}

/// Work a full disk stops goes on once enough files copied for pickup are gone.
#[test]
fn a_full_disk_loses_files_picked_up_until_the_work_is_done() {
    use std::cell::Cell;
    use std::io::{Error, ErrorKind};

    /// What one file takes on the disk, in its whole blocks.
    const FILE: u64 = 1 << 32;

    // (the setting, the error, bytes to write, the last number copied, times the
    // work fails, whether it's done, the first file left of 3)
    let full = ErrorKind::StorageFull;
    let quota = ErrorKind::QuotaExceeded;
    for (is_on, kind, bytes, copied, failures, is_done, first_left) in [
        (true, full, 0, 3, 2_u32, true, 3),
        (true, quota, 0, 3, 1, true, 2),
        (true, full, 0, 3, 9, false, 4),
        (true, full, 0, 1, 2, false, 2),
        (true, full, u64::MAX, 3, 1, false, 1),
        // The disk's own room counts for nothing against a quota, whose files go one
        // at a time and none where all of them are too few.
        (true, quota, 2 * FILE, 3, 1, true, 2),
        (true, quota, 2 * FILE, 2, 2, true, 3),
        (true, quota, 2 * FILE, 2, 3, false, 3),
        (true, quota, 2 * FILE + 1, 2, 1, false, 1),
        (true, quota, 3 * FILE + 1, 3, 1, false, 1),
        (true, ErrorKind::PermissionDenied, 0, 3, 1, false, 1),
        (false, full, 0, 3, 1, false, 1),
    ] {
        let what = format!("{is_on} {kind} {bytes:#x} {copied} {failures}");
        let site = Site::new();
        let settings = Settings {
            drop_sent_when_full: is_on,
            ..site.settings()
        };
        let copied = Arc::new(AtomicU64::new(copied));
        let mut outbox = site.open_with(settings, &copied).unwrap();
        for name in ["a", "b", "c"] {
            outbox.put(&block(name)).unwrap();
        }
        let block = rustix::fs::statvfs(site.dir.path())
            .unwrap()
            .f_frsize
            .max(1);
        let there = names(&site.path("files/outbox")).unwrap().into_iter();
        let first = there.filter(|name| name.number <= bytes / FILE && name.part != Part::List);
        let files: u64 = first
            .map(|name| site.path("files/outbox").join(name.to_string()))
            .map(|path| path.metadata().unwrap().len().next_multiple_of(block))
            .sum();
        let bytes = if bytes == u64::MAX {
            bytes
        } else {
            files + bytes % FILE
        };
        let left = Cell::new(failures);
        let done = outbox.with_room(bytes, |_| {
            let Some(less) = left.get().checked_sub(1) else {
                return Ok(());
            };
            left.set(less);
            Err(Error::from(kind))
        });
        assert_eq!(
            done.map_err(|e| e.kind()),
            if is_done { Ok(()) } else { Err(kind) },
            "{what}"
        );
        let files = site.read(&site.path("files/outbox"));
        assert!(files.into_keys().eq(first_left..4), "{what}");
    }
}

/// A quota met as a written file is given its number loses old files too, so
/// the block isn't held for it.
#[test]
fn a_quota_met_by_a_finished_file_loses_files_picked_up() {
    for step in 0.. {
        let site = Site::new();
        let settings = Settings {
            drop_sent_when_full: true,
            ..site.settings()
        };
        let mut outbox = site
            .open_with(settings, &Arc::new(AtomicU64::new(2)))
            .unwrap();
        for name in ["a", "b"] {
            outbox.put(&block(name)).unwrap();
        }
        full_after(step, std::io::ErrorKind::QuotaExceeded);
        let put = outbox.put(&block("c"));
        let was_stopped = put.is_err() || site.read(&site.path("files/outbox")).len() < 3;
        stop_after(None);
        if put.is_err() {
            let staged = names(&site.path("files/staged")).unwrap();
            assert_eq!(staged.len(), 0, "step {step}: written, and held");
        }
        if !was_stopped {
            assert!(step > 5, "no step of the last file was stopped");
            return;
        }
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

/// A listing cut across a publish can lack any part of an earlier file, and none
/// is passed over.
#[test]
fn a_listing_with_a_hole_is_read_again() {
    let name = |number, part| Name {
        site: "a".into(),
        generation: uuid::Uuid::nil(),
        number,
        part,
    };
    let parts = [Part::Manifest, Part::Data];
    let all: Vec<Name> = (1..=3).flat_map(|n| parts.map(|p| name(n, p))).collect();
    for hidden in &all {
        let mut looks = 0;
        let (files, _) = look(1, || {
            looks += 1;
            let shown = all.iter().filter(|name| looks > 1 || *name != hidden);
            Ok(shown.cloned().collect())
        })
        .unwrap();
        let got: Vec<u64> = files.iter().map(|name| name.number).collect();
        // The newest manifest unseen is a file for the next time.
        let is_newest = *hidden == name(3, Part::Manifest);
        let want: &[u64] = if is_newest { &[2] } else { &[2, 3] };
        assert_eq!(got, want, "without {hidden}");
    }
}

/// A stop between the two removals of a file leaves its data, which goes at the
/// next open.
#[test]
fn data_whose_manifest_is_gone_is_removed() {
    for number in 1..=2 {
        let site = Site::new();
        let mut outbox = site.open();
        outbox.put(&block("a")).unwrap();
        outbox.put(&block("b")).unwrap();
        drop(outbox);
        let dir = site.path("files/outbox");
        let there = names(&dir).unwrap();
        let is_manifest = |name: &&Name| name.number == number && name.part == Part::Manifest;
        let manifest = there.iter().find(is_manifest).unwrap();
        fs::remove_file(dir.join(manifest.to_string())).unwrap();
        assert_eq!(site.open().last(), 2);
        let left = names(&dir).unwrap();
        assert!(left.iter().all(|name| name.number != number), "{left:?}");
    }
}

/// A link that another user puts in the pickup folder, under the name a copy is
/// written as, has nothing written to the file it names.
#[test]
fn a_link_in_the_pickup_folder_is_not_written_through() {
    let site = Site::new();
    let (to, other) = (site.path("pickup"), site.path("other"));
    fs::create_dir(&to).unwrap();
    fs::write(&other, "kept").unwrap();
    let copied = Arc::new(AtomicU64::new(0));
    let mut outbox = site.open_with(site.settings(), &copied).unwrap();
    outbox.put(&block("a")).unwrap();
    for name in names(&site.path("files/outbox")).unwrap() {
        std::os::unix::fs::symlink(&other, to.join(format!(".{name}.tmp"))).unwrap();
    }
    outbox.pickup(to.clone()).unwrap().run().unwrap();
    assert_eq!(fs::read(&other).unwrap(), b"kept");
    assert!(site.read(&to).into_keys().eq([1]));
}

/// A copied file counts as copied though the mark can't be written, so it can go
/// from a disk with no room for the mark, which is written once there is some.
#[test]
fn a_copy_counts_before_its_mark_is_written() {
    let site = Site::new();
    let (to, mark) = (site.path("pickup"), site.path("files/picked_up.json"));
    fs::create_dir(&to).unwrap();
    let copied = Arc::new(AtomicU64::new(0));
    let mut outbox = site.open_with(site.settings(), &copied).unwrap();
    for name in ["a", "b"] {
        outbox.put(&block(name)).unwrap();
    }
    outbox.list().unwrap();
    let mut pickup = outbox.pickup(to.clone()).unwrap();
    // No file can take a folder's name.
    fs::create_dir(&mark).unwrap();
    pickup.run().unwrap_err();
    assert_eq!(site.newest_list(&to).count, 1, "nor the list");
    assert_eq!(
        copied.load(Ordering::Relaxed),
        2,
        "one doesn't stop the next"
    );
    outbox.put(&block("c")).unwrap();
    pickup.run().unwrap_err();
    assert_eq!(copied.load(Ordering::Relaxed), 3);
    fs::remove_dir(&mark).unwrap();
    pickup.run().unwrap();
    copied.store(0, Ordering::Relaxed);
    drop(pickup);
    outbox.pickup(to.clone()).unwrap();
    assert_eq!(copied.load(Ordering::Relaxed), 3, "the mark says so too");
    let ahead = serde_json::json!({"generation": outbox.generation(), "last": 4});
    fs::write(&mark, ahead.to_string()).unwrap();
    outbox.pickup(to.clone()).unwrap();
    assert_eq!(copied.load(Ordering::Relaxed), 0, "one ahead of the files");
    outbox.put(&block("d")).unwrap();
    outbox.pickup(to).unwrap();
    assert_eq!(copied.load(Ordering::Relaxed), 0, "nor once they reach it");
}

/// Stopped at each step, the copies go on where they were, in order, and a file
/// the tool took does not come back. The mark is never ahead of the copies, on
/// a disk that lost its power either.
#[test]
fn pickup_copies_survive_a_stop_at_any_step() {
    let (mut stops, mut loses_power) = (0, false);
    loop {
        let mut site = Site::new();
        let mut to = site.path("pickup");
        fs::create_dir(&to).unwrap();
        power::watch(site.dir.path());
        let copied = Arc::new(AtomicU64::new(0));
        let mut outbox = site.open_with(site.settings(), &copied).unwrap();
        outbox.put(&block("a")).unwrap();
        outbox.pickup(to.clone()).unwrap().run().unwrap();
        // The tool takes the first file.
        let taken = names(&to).unwrap();
        assert_eq!(taken.len(), 2);
        for name in taken {
            fs::remove_file(to.join(name.to_string())).unwrap();
        }
        sync_dir(&to).unwrap();
        outbox.put(&block("b")).unwrap();
        outbox.put(&block("c")).unwrap();
        outbox.list().unwrap();
        assert_eq!(outbox.not_picked_up(), 2);
        let mut pickup = outbox.pickup(to.clone()).unwrap();
        stop_after(Some(stops));
        let stopped = pickup.run().is_err();
        stop_after(None);
        let left = fs::read_dir(&to).unwrap().map(Result::unwrap);
        let left = left.filter(|file| file.file_name().as_encoded_bytes()[0] == b'.');
        assert_eq!(left.count(), 0, "{stops}: a part of a file is left");
        if loses_power {
            drop((outbox, pickup));
            site = site.cut();
            to = site.path("pickup");
            outbox = site.open_with(site.settings(), &copied).unwrap();
            pickup = outbox.pickup(to.clone()).unwrap();
        }
        let mark = copied.load(Ordering::Relaxed);
        let there = site.read(&to);
        let has_all = (2..=mark).all(|number| there.contains_key(&number));
        assert!(has_all, "{stops}: the mark is ahead");
        drop(pickup);
        let mut pickup = outbox.pickup(to.clone()).unwrap();
        pickup.run().unwrap();
        assert!(site.read(&to).into_keys().eq(2..=3), "{stops}");
        assert_eq!(site.newest_list(&to).last, 3);
        assert_eq!(outbox.not_picked_up(), 0);
        if stopped {
            stops += 1;
        } else if loses_power {
            break;
        } else {
            assert_eq!(stops, 10, "two for each of the five files");
            (stops, loses_power) = (0, true);
        }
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
        max_record_bytes: 32 * 1024,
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

    let large = record(vec![b'\0'; 6_000]);
    let limit = config.max_record_bytes;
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
    // After its first list the clock leaves the files alone for this test.
    let has_list = || names(&site.path("files/outbox")).is_ok_and(|names| !names.is_empty());
    while !has_list() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    assert!(sender.send_batch(&block("a")).await.is_ok());
    let mut want = vec!["a0", "a1", "a2"];
    for (given_up, next) in [("b", "c"), ("d", "e")] {
        let records = block(given_up);
        let mut send = Box::pin(sender.send_batch(&records));
        // One poll starts the write, which can even end before the poll does.
        let _ = std::future::poll_fn(|cx| Poll::Ready(send.as_mut().poll(cx))).await;
        drop(send);
        assert!(sender.send_batch(&block(next)).await.is_ok());
        for records in [records, block(next)] {
            let texts = records.into_iter().map(|record| record.payload);
            want.extend(texts.map(|text| &*String::from_utf8(text.to_vec()).unwrap().leak()));
        }
    }
    sender.close().await.unwrap();
    assert_eq!(payloads(&site, "files/outbox"), want);
}

/// A record that a rule drops is dropped, whatever its size.
#[cfg(feature = "expression")]
#[tokio::test]
async fn a_dropped_record_is_no_dead_letter() {
    let site = Site::new();
    let config = SignedFilesConfig {
        filters_out: vec![FilterRule {
            expression: "has(debug)".into(),
            action: FilterAction::Drop,
        }],
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    let large = "x".repeat(70_000);
    for (name, is_dropped) in [("debug", true), ("other", false)] {
        let record = record(format!("{{\"{name}\":\"{large}\"}}"));
        let reason = sender.dead_letter_reason(&record);
        assert_eq!(reason.is_none(), is_dropped, "{name}: {reason:?}");
        let sent = sender.send_record(&record).await;
        assert_eq!(sent.is_ok(), is_dropped, "{name}: {sent:?}");
    }
}

/// A config that needs an acknowledged sender fails before it writes anything.
#[tokio::test]
async fn a_delivery_it_does_not_give_leaves_no_directory() {
    let site = Site::new();
    let config = TransportConfig {
        transport_type: TransportType::SignedFiles,
        signed_files: Some(site.config()),
        ..TransportConfig::default()
    };
    let error = AnySender::from_transport_config(&config).await.err();
    std::assert_matches!(error, Some(TransportError::Config(why)) if why.contains("delivery"));
    assert!(!site.path("files").exists());
    let config = TransportConfig {
        delivery: DeliveryRequirement::Flush,
        ..config
    };
    let sender = AnySender::from_transport_config(&config).await.unwrap();
    sender.close().await.unwrap();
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

/// A file copied onto itself is no copy, whichever path leads there and whenever.
#[tokio::test]
async fn a_pickup_folder_of_the_senders_own_is_refused() {
    let site = Site::new();
    SignedFileSender::open(&site.config())
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
    let link = site.path("link");
    std::os::unix::fs::symlink(site.path("files/outbox"), &link).unwrap();
    for own in ["files", "files/outbox", "files/staged", "link"] {
        let config = SignedFilesConfig {
            pickup_path: Some(site.path(own)),
            ..site.config()
        };
        let error = SignedFileSender::open(&config).await.err();
        std::assert_matches!(error, Some(TransportError::Config(why)) if why.contains("pickup_path"), "{own}");
    }

    fs::remove_file(&link).unwrap(); // allow-sync-in-async: one link
    let config = SignedFilesConfig {
        pickup_path: Some(link.clone()),
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    std::os::unix::fs::symlink(site.path("files/outbox"), &link).unwrap();
    assert!(sender.send_batch(&block("a")).await.is_ok());
    sender.close().await.unwrap();
    assert!(!site.path("files/picked_up.json").exists());
    let list = site.newest_list(&site.path("files/outbox"));
    assert_eq!((list.last, list.not_picked_up), (1, 1));
}

/// A send told to try again counts as that and as no error.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn a_send_told_to_wait_is_no_send_error() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let site = Site::new();
    let config = SignedFilesConfig {
        pickup_path: Some(site.path("medium")),
        max_kept_bytes: Some(1),
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    assert!(sender.send_batch(&block("a")).await.is_ok());
    let recorder = DebuggingRecorder::new();
    let shown = recorder.snapshotter();
    let _recording = metrics::set_default_local_recorder(&recorder);
    let sent = sender.send_batch(&block("b")).await;
    std::assert_matches!(sent, SendResult::RetryAfter(_));
    let shown = shown.snapshot().into_vec().into_iter();
    let counted: BTreeMap<String, DebugValue> = shown
        .map(|(key, .., value)| (key.key().name().to_owned(), value))
        .collect();
    let waits = counted.get("transport_backpressured_total");
    assert_eq!(waits, Some(&DebugValue::Counter(1)));
    assert!(!counted.contains_key("transport_send_errors_total"));
}

/// A sender that failed is healthy once a send would do, with none sent.
#[tokio::test(flavor = "multi_thread")]
async fn a_sender_recovers_with_no_send() {
    let site = Site::new();
    let config = SignedFilesConfig {
        pickup_path: Some(site.path("medium")),
        max_kept_bytes: Some(1),
        ..site.config()
    };
    let sender = SignedFileSender::open(&config).await.unwrap();
    assert!(sender.send_batch(&block("a")).await.is_ok());
    assert!(!sender.send_batch(&block("b")).await.is_ok());
    assert!(!sender.is_healthy());
    // The copies go on by themselves too.
    fs::create_dir(site.path("medium")).unwrap(); // allow-sync-in-async: one empty folder
    let recovered = async {
        while !sender.is_healthy() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let recovered = tokio::time::timeout(Duration::from_secs(60), recovered);
    recovered.await.expect("healthy again");
    assert!(sender.send_batch(&block("b")).await.is_ok());
}

/// A sender and a reader left alone agree on the largest record.
#[test]
fn a_reader_takes_the_largest_record_a_sender_sends() {
    let (sent, read) = (
        SignedFilesConfig::default(),
        super::config::SignedFilesListenConfig::default(),
    );
    assert_eq!(sent.max_record_bytes, read.max_record_bytes);
    assert!(sent.max_record_bytes as u64 <= sent.max_unpacked_bytes);
}

/// The next file has its space while no file is being written.
#[test]
fn a_file_has_its_space_before_it_comes() {
    use std::os::unix::fs::MetadataExt as _;

    let site = Site::new();
    let held = || {
        let reserve = site.path("files/reserve").metadata().unwrap();
        reserve.blocks() * 512
    };
    let mut outbox = site.open();
    assert!(held() >= 64 * 1024, "{}", held());
    outbox.put(&block("a")).unwrap();
    assert!(held() >= 64 * 1024, "{}", held());
}

#[tokio::test]
async fn a_setting_out_of_range_is_named() {
    type Change = fn(&mut SignedFilesConfig);
    let site = Site::new();
    let cases: [(Change, &str); 12] = [
        (|c| c.path = PathBuf::new(), "path"),
        (|c| c.pickup_path = Some(PathBuf::new()), "pickup_path"),
        (|c| c.site = "North".into(), "site"),
        (|c| c.signing_key_file = PathBuf::new(), "signing_key_file"),
        (|c| c.max_unpacked_bytes = 1, "max_unpacked_bytes"),
        (|c| c.max_record_bytes = 1, "max_record_bytes"),
        (|c| c.max_kept_bytes = Some(0), "max_kept_bytes"),
        (|c| c.drop_sent_when_full = true, "pickup_path"),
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
