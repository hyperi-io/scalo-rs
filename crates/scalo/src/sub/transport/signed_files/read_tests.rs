// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/read_tests.rs
// Purpose:   The reader on a real disk, with files that are late, wrong or gone
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use bytes::Bytes;
use sha2::{Digest as _, Sha384};

use super::config::SignedFilesListenConfig;
use super::format::{Hash, Manifest, Name, Part};
use super::keys::tests::pair;
use super::keys::{SigningKey, SiteKeys};
use super::outbox::steps::{full_after, set_room, stop_after};
use super::outbox::{self, Outbox, names};
use super::reader::{Checked, Reader, SITE_HEADER, Settings, SignedFileState};
use super::receive::{SignedFileReceiver, SignedFileToken};
use super::tests::block;
use crate::transport::ack::AcknowledgementsConfig;
use crate::transport::error::{TransportError, TransportResult};
#[cfg(feature = "expression")]
use crate::transport::filter::{FilterAction, FilterRule};
use crate::transport::finalizer::DeliveryStatus;
use crate::transport::traits::{TransportBase as _, TransportReceiver as _};
use crate::transport::work_batch::WorkBatch;

/// Long enough that nothing is missing yet, and no wait at all.
pub(super) const LONG: Duration = Duration::from_hours(1);
pub(super) const NONE: Duration = Duration::ZERO;

/// Senders of some sites, a folder their files are copied to by hand, and a
/// reader's directory.
pub(super) struct Link {
    dir: tempfile::TempDir,
    sites: BTreeMap<&'static str, (String, String)>,
}

impl Link {
    pub(super) fn new(sites: &[&'static str]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join("in")).unwrap();
        let sites = sites.iter().map(|site| (*site, pair())).collect();
        Self { dir, sites }
    }

    pub(super) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    pub(super) fn sender(&self, site: &str) -> Outbox {
        self.sender_in(site, site)
    }

    fn sender_in(&self, site: &str, dir: &str) -> Outbox {
        let settings = outbox::Settings {
            root: self.path(dir),
            site: site.into(),
            max_unpacked_bytes: 64 * 1024,
            keep: LONG,
            max_kept_bytes: None,
            drop_sent_when_full: false,
        };
        let key = SigningKey::from_pem(self.sites[site].0.as_bytes()).unwrap();
        Outbox::open(settings, key, Arc::new(AtomicU64::new(u64::MAX))).unwrap()
    }

    /// Copy the files of `dir` that `is_copied` says into the folder.
    pub(super) fn copy(&self, dir: &str, is_copied: impl Fn(&Name) -> bool) {
        let outbox = self.path(dir).join("outbox");
        for name in names(&outbox)
            .unwrap()
            .iter()
            .filter(|name| is_copied(name))
        {
            let name = name.to_string();
            // A new file, whose stamp isn't that of the one it replaces.
            fs::copy(outbox.join(&name), self.path("part")).unwrap();
            fs::rename(self.path("part"), self.path("in").join(&name)).unwrap();
        }
    }

    /// The path in the folder of a part of a site's file.
    pub(super) fn arrived(&self, site: &str, number: u64, part: Part) -> PathBuf {
        let there = names(&self.path(site).join("outbox")).unwrap();
        let mut there = there.iter();
        let name = there.find(|name| name.number == number && name.part == part);
        self.path("in").join(name.unwrap().to_string())
    }

    /// What a site signed of a file in the folder.
    pub(super) fn manifest(&self, site: &'static str, number: u64) -> Manifest {
        let keys = SiteKeys::from_pem([(site, self.sites[site].1.as_bytes())]).unwrap();
        let path = self.arrived(site, number, Part::Manifest);
        let name = Name::parse(path.file_name().unwrap().to_str().unwrap()).unwrap();
        Manifest::open(&name, &fs::read(&path).unwrap(), &keys).unwrap()
    }

    /// Change what a site signed of its first file.
    fn sign_again(&self, site: &'static str, change: impl FnOnce(&mut Manifest)) {
        let mut manifest = self.manifest(site, 1);
        change(&mut manifest);
        let key = SigningKey::from_pem(self.sites[site].0.as_bytes()).unwrap();
        let path = self.arrived(site, 1, Part::Manifest);
        fs::write(&path, manifest.seal(&key).unwrap()).unwrap();
    }

    pub(super) fn reader(&self, settle: Duration) -> Reader {
        self.reader_with(settle, LONG, 4)
    }

    pub(super) fn reader_with(
        &self,
        settle: Duration,
        quiet: Duration,
        max_open_files: usize,
    ) -> Reader {
        let mut settings = self.settings(settle);
        (settings.quiet, settings.max_open_files) = (quiet, max_open_files);
        self.open(settings).unwrap()
    }

    pub(super) fn settings(&self, settle: Duration) -> Settings {
        Settings {
            folder: self.path("in"),
            state_path: self.path("state"),
            settle,
            quiet: LONG,
            max_open_files: 4,
            max_record_bytes: 4096,
            delete_finished: false,
        }
    }

    pub(super) fn open(&self, settings: Settings) -> TransportResult<Reader> {
        let keys = self.sites.iter();
        let keys = keys.map(|(site, (_, public))| (*site, public.as_bytes()));
        Reader::open(settings, SiteKeys::from_pem(keys).unwrap())
    }

    pub(super) fn config(&self) -> SignedFilesListenConfig {
        let mut config = SignedFilesListenConfig {
            path: self.path("in"),
            state_path: self.path("state"),
            scan_interval_ms: 5,
            settle_ms: 1,
            recv_timeout_ms: 20,
            ..SignedFilesListenConfig::default()
        };
        for (site, (_, public)) in &self.sites {
            let file = self.path(&format!("{site}.pub"));
            fs::write(&file, public).unwrap();
            config.sites.insert((*site).into(), file);
        }
        config
    }
}

pub(super) fn payloads(mut checked: Checked) -> Vec<Bytes> {
    let mut payloads = Vec::new();
    while let Some((record, _)) = checked.lines.next().unwrap() {
        payloads.push(record.payload);
    }
    payloads
}

/// What one look at the folder gives out.
pub(super) fn look(reader: &mut Reader) -> Vec<Checked> {
    reader.scan().unwrap();
    rest(reader)
}

/// What is left of a look, which stops for a turn after a while of deletes.
pub(super) fn rest(reader: &mut Reader) -> Vec<Checked> {
    let mut given = Vec::new();
    loop {
        match reader.next().unwrap() {
            Some(checked) => given.push(checked),
            None if reader.is_done() => return given,
            None => {}
        }
    }
}

pub(super) fn numbers(given: &[Checked]) -> Vec<u64> {
    let mut numbers: Vec<u64> = given.iter().map(|checked| checked.number).collect();
    numbers.sort_unstable();
    numbers
}

pub(super) fn finish(reader: &mut Reader, checked: Checked) {
    let file = (checked.origin, checked.number);
    reader.finish(&file, checked.sha384).unwrap();
}

/// Read and finish all there is, and give the numbers.
pub(super) fn drain(reader: &mut Reader) -> Vec<u64> {
    let given = look(reader);
    let read = numbers(&given);
    for checked in given {
        finish(reader, checked);
    }
    read
}

fn states(reader: &Reader) -> Vec<(u64, u64, SignedFileState)> {
    let gaps = reader.gaps().into_iter();
    gaps.map(|gap| (gap.first, gap.last, gap.state)).collect()
}

pub(super) fn change(file: &Path, change: impl FnOnce(&mut Vec<u8>)) {
    let mut bytes = fs::read(file).unwrap();
    change(&mut bytes);
    fs::write(file, bytes).unwrap();
}

fn put_pipe(file: &Path) {
    fs::remove_file(file).unwrap();
    assert!(Command::new("mkfifo").arg(file).status().unwrap().success());
}

/// A file that isn't what its site signed gives no record out, is named for what
/// is wrong with it, holds up no other, and is read once it is put right.
#[test]
fn a_file_that_is_not_what_was_signed_gives_no_records() {
    type Break = fn(&Path, &Path);
    let cases: [(&str, SignedFileState, Break); 11] = [
        ("no manifest", SignedFileState::Absent, |_, manifest| {
            fs::remove_file(manifest).unwrap();
        }),
        ("no data", SignedFileState::Incomplete, |data, _| {
            fs::remove_file(data).unwrap();
        }),
        ("short data", SignedFileState::Incomplete, |data, _| {
            change(data, |bytes| bytes.truncate(bytes.len() - 1));
        }),
        ("a byte more", SignedFileState::Damaged, |data, _| {
            change(data, |bytes| bytes.push(0));
        }),
        ("a changed byte", SignedFileState::Damaged, |data, _| {
            change(data, |bytes| {
                let middle = bytes.len() / 2;
                bytes[middle] ^= 1;
            });
        }),
        (
            "a changed manifest",
            SignedFileState::Damaged,
            |_, manifest| {
                let text = fs::read_to_string(manifest).unwrap();
                let changed = text.replacen("eyJ", "eyK", 1);
                assert_ne!(text, changed);
                fs::write(manifest, changed).unwrap();
            },
        ),
        (
            "a large manifest",
            SignedFileState::Damaged,
            |_, manifest| {
                change(manifest, |bytes| bytes.resize(70_000, b' '));
            },
        ),
        ("a link", SignedFileState::Damaged, |data, _| {
            let real = data.with_file_name("real");
            fs::rename(data, &real).unwrap();
            std::os::unix::fs::symlink(&real, data).unwrap();
        }),
        ("a folder", SignedFileState::Damaged, |data, _| {
            fs::remove_file(data).unwrap();
            fs::create_dir(data).unwrap();
        }),
        ("a pipe", SignedFileState::Damaged, |data, _| put_pipe(data)),
        (
            "a manifest pipe",
            SignedFileState::Damaged,
            |_, manifest| put_pipe(manifest),
        ),
    ];
    for (what, state, break_it) in cases {
        let link = Link::new(&["a"]);
        let mut sender = link.sender("a");
        for name in ["x", "y", "z"] {
            sender.put(&block(name)).unwrap();
        }
        link.copy("a", |_| true);
        let parts = [Part::Data, Part::Manifest];
        let [data, manifest] = parts.map(|part| link.arrived("a", 2, part));
        break_it(&data, &manifest);
        let mut reader = link.reader(NONE);
        let given = look(&mut reader);
        assert_eq!(numbers(&given), [1, 3], "{what}");
        let in_hand = SignedFileState::InHand;
        let want = [(1, 1, in_hand), (2, 2, state), (3, 3, in_hand)];
        assert_eq!(states(&reader), want, "{what}");
        for checked in given {
            finish(&mut reader, checked);
        }

        // A copy replaces all but a folder. The files stay until then, or a new one
        // could get the same inode and so the same stamp.
        let _ = fs::remove_dir(&data);
        link.copy("a", |name| name.number == 2);
        // The change shows before its wait is over.
        let mut given = look(&mut reader);
        assert_eq!(numbers(&given), [2], "{what}: put right");
        let records = payloads(given.remove(0));
        assert_eq!(records, ["y0", "y1", "y2"], "{what}: put right");
    }
}

/// Names nobody signed for leave no trace, however many, and take no other's
/// place for long.
#[test]
fn what_nobody_signed_leaves_no_trace() {
    let link = Link::new(&["a", "b"]);
    let mut sender = link.sender("b");
    sender.put(&block("x")).unwrap();
    sender.list().unwrap();
    link.copy("b", |_| true);
    let folder = link.path("in");
    // Each sorts before the one that is signed.
    for number in 1..3000_u128 {
        let generation = uuid::Uuid::from_u128(number);
        for part in ["manifest", "list", "ndjson.zst"] {
            let name = format!("a.{generation}.{:020}.{part}", 1);
            assert!(Name::parse(&name).is_some(), "{name}");
            fs::write(folder.join(name), "{}").unwrap();
        }
    }
    for odd in ["notes.txt", "c.1.manifest", ".a.tmp"] {
        fs::write(folder.join(odd), "{}").unwrap();
    }
    let mut reader = link.reader(NONE);
    let looks = (0..8).map(|_| look(&mut reader).len());
    assert_eq!(looks.sum::<usize>(), 1);
    let sites: Vec<String> = reader.sites().into_iter().map(|site| site.site).collect();
    assert_eq!(sites, ["b"]);
    assert_eq!(fs::read_dir(link.path("state")).unwrap().count(), 1);
}

/// A site that signs with a key this side doesn't have is logged with the reason,
/// once however many files it has.
#[cfg(feature = "logger")]
#[test]
fn a_site_with_the_wrong_key_is_logged_once() {
    let mut link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for text in ["x", "y", "z"] {
        sender.put(&block(text)).unwrap();
    }
    link.copy("a", |_| true);
    link.sites.insert("a", pair());
    let mut reader = link.reader(LONG);
    let log = tempfile::NamedTempFile::new().unwrap();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(Arc::new(log.reopen().unwrap()))
        .finish();
    tracing::subscriber::with_default(subscriber, || {
        for _ in 0..3 {
            assert!(look(&mut reader).is_empty());
        }
    });
    let log = fs::read_to_string(log.path()).unwrap();
    let reason = "no key of the site signed it";
    assert_eq!(log.matches(reason).count(), 1, "{log}");
}

/// A finished file is never read again, across a restart and a late copy of it.
/// One given out and not finished is.
#[test]
fn a_file_is_read_until_it_is_finished_and_never_after() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    sender.put(&block("y")).unwrap();
    link.copy("a", |_| true);
    let mut reader = link.reader(LONG);
    let mut given = look(&mut reader);
    assert_eq!(numbers(&given), [1, 2]);
    assert!(look(&mut reader).is_empty(), "both are out");
    given.sort_by_key(|checked| checked.number);
    finish(&mut reader, given.remove(0));
    drop((reader, given));

    let mut reader = link.reader(LONG);
    let mut given = look(&mut reader);
    assert_eq!(numbers(&given), [2]);
    let origin = given[0].origin.clone();
    finish(&mut reader, given.remove(0));
    link.copy("a", |_| true);
    assert!(look(&mut reader).is_empty());
    assert_eq!(reader.finished(&origin), [(1, 2)]);
    drop(reader);
    assert!(look(&mut link.reader(LONG)).is_empty());
}

/// A reader set back to an old copy of its state reads again what it finished
/// since, and no more.
#[test]
fn a_reader_set_back_reads_again_what_it_finished_since() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    let copy = |from: &str, to: &str| {
        let (from, to) = (link.path(from), link.path(to));
        let copied = Command::new("cp").arg("-a").args([from, to]).status();
        assert!(copied.unwrap().success());
    };
    for text in ["x", "y", "z"] {
        sender.put(&block(text)).unwrap();
    }
    link.copy("a", |name| name.number == 1);
    drain(&mut link.reader(LONG));
    copy("state", "old");
    link.copy("a", |_| true);
    drain(&mut link.reader(LONG));
    assert!(look(&mut link.reader(LONG)).is_empty());

    fs::remove_dir_all(link.path("state")).unwrap();
    copy("old", "state");
    let mut reader = link.reader(LONG);
    let given = look(&mut reader);
    assert_eq!(numbers(&given), [2, 3]);
    let origin = given[0].origin.clone();
    for one in given {
        finish(&mut reader, one);
    }
    assert_eq!(reader.finished(&origin), [(1, 3)]);
}

/// Finished files that stay in the folder never keep a new one waiting, however
/// often they are compared.
#[test]
fn finished_files_hold_up_no_new_one() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for number in 1..=70 {
        if number == 70 {
            let mut cp = Command::new("cp");
            cp.arg("-r").args([link.path("a"), link.path("old")]);
            assert!(cp.status().unwrap().success());
        }
        sender.put(&block("x")).unwrap();
    }
    link.copy("a", |_| true);
    let mut reader = link.reader(NONE);
    // A site has two files out at a time.
    for _ in 0..34 {
        drain(&mut reader);
    }
    let last = look(&mut reader);
    assert_eq!(numbers(&last), [69, 70]);
    for checked in last {
        finish(&mut reader, checked);
    }
    assert!(look(&mut reader).is_empty());

    // Other content under the last number is found, behind 64 that are the same.
    link.sender_in("a", "old").put(&block("y")).unwrap();
    link.copy("old", |name| name.number == 70);
    let given = (0..4)
        .map(|_| look(&mut reader))
        .find(|given| !given.is_empty());
    let mut given = given.expect("the other content is never compared");
    assert_eq!(numbers(&given), [70]);
    assert_eq!(payloads(given.remove(0)), ["y0", "y1", "y2"]);

    // Nor do they when each is copied again after it was compared.
    drop(reader);
    let mut reader = link.reader(LONG);
    for _ in 0..2 {
        drain(&mut reader);
    }
    sender.put(&block("z")).unwrap();
    link.copy("a", |name| name.number != 70);
    assert_eq!(numbers(&look(&mut reader)), [71]);
}

/// A list from a site whose clock is ahead still gets old.
#[cfg(feature = "metrics")]
#[test]
fn a_site_whose_clock_is_ahead_still_becomes_quiet() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    sender.list().unwrap();
    link.copy("a", |_| true);
    let mut reader = link.reader(LONG);
    drain(&mut reader);
    let start = format!("a.{}", reader.sites()[0].generation);
    drop(reader);
    let book = link.path("state").join(start).join("book.json");
    let mut saved: serde_json::Value = serde_json::from_slice(&fs::read(&book).unwrap()).unwrap();
    let ahead = saved["list"]["time_ms"].as_i64().unwrap() + 86_400_000;
    saved["list"]["time_ms"] = ahead.into();
    fs::write(&book, saved.to_string()).unwrap();

    for (quiet, want) in [(LONG, 0.0), (NONE, 1.0)] {
        let mut reader = link.reader_with(LONG, quiet, 4);
        assert_eq!(reader.sites()[0].listed_ms, Some(ahead));
        std::thread::sleep(Duration::from_millis(5));
        let recorder = DebuggingRecorder::new();
        let shown = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || reader.report());
        let mut shown = shown.snapshot().into_vec().into_iter();
        let gauge = shown.find(|(key, ..)| key.key().name() == "signed_files_site_quiet");
        let (.., value) = gauge.expect("the gauge");
        assert_eq!(value, DebugValue::Gauge(f64::into(want)), "{quiet:?}");
    }
}

/// A file whose records failed waits before it goes out again, however many bad
/// files of its start are remembered.
#[test]
fn a_failed_file_keeps_its_wait_among_many_bad_ones() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    link.copy("a", |_| true);
    let mut reader = link.reader(NONE);
    let mut given = look(&mut reader);
    let (origin, number) = (given[0].origin.clone(), given.remove(0).number);
    for count in 1..=1100 {
        let bad = Name {
            site: origin.0.clone(),
            generation: origin.1,
            number: count,
            part: Part::List,
        };
        fs::write(link.path("in").join(bad.to_string()), "bad").unwrap();
    }
    for _ in 0..40 {
        assert!(look(&mut reader).is_empty());
    }
    reader.give_up(&(origin, number));
    assert_eq!(states(&reader), [(1, 1, SignedFileState::Failed)]);
    assert_eq!(reader.trouble(), 1024);
}

/// A file that goes between the look at the folder and its turn is absent, not
/// damaged.
#[test]
fn a_file_that_went_before_its_turn_is_absent() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    sender.put(&block("y")).unwrap();
    sender.list().unwrap();
    link.copy("a", |name| name.number == 1);
    let mut reader = link.reader(NONE);
    drain(&mut reader);
    link.copy("a", |name| name.number == 2);
    reader.scan().unwrap();
    for part in [Part::Data, Part::Manifest] {
        fs::remove_file(link.arrived("a", 2, part)).unwrap();
    }
    assert!(reader.next().unwrap().is_none());
    assert_eq!(states(&reader), [(2, 2, SignedFileState::Absent)]);
}

/// A file whose data came late is read once it's here, however many newer ones
/// wait.
#[test]
fn a_file_that_failed_waits_for_no_backlog() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for _ in 0..80 {
        sender.put(&block("x")).unwrap();
    }
    // A site can have half the files that are out.
    for (max_open_files, want) in [(4, &[2, 3][..]), (2, &[2])] {
        for file in fs::read_dir(link.path("in")).unwrap() {
            fs::remove_file(file.unwrap().path()).unwrap();
        }
        link.copy("a", |name| name.number > 1 || name.part == Part::Manifest);
        let mut reader = link.reader_with(LONG, LONG, max_open_files);
        let first = look(&mut reader);
        assert_eq!(numbers(&first), want);
        for checked in first {
            finish(&mut reader, checked);
        }
        link.copy("a", |name| name.number == 1);
        let next = numbers(&look(&mut reader));
        assert!(next.contains(&1), "{max_open_files}: {next:?}");
        drop(reader);
        fs::remove_dir_all(link.path("state")).unwrap();
    }
}

/// A finished number is for removal unless its file in the folder is another one,
/// which has the same name.
#[test]
fn a_number_is_for_removal_while_its_file_here_is_a_finished_one() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    let mut cp = Command::new("cp");
    cp.arg("-r").args([link.path("a"), link.path("old")]);
    assert!(cp.status().unwrap().success());
    link.sender("a").put(&block("y")).unwrap();
    link.sender_in("a", "old").put(&block("z")).unwrap();
    link.copy("a", |_| true);
    let mut reader = link.reader(NONE);
    drain(&mut reader);
    let origin = ("a".to_owned(), reader.sites()[0].generation);
    assert_eq!(reader.finished(&origin), [(1, 2)]);

    // Another file's manifest comes before its data, and then the first file again.
    link.copy("old", |name| {
        name.number == 2 && name.part == Part::Manifest
    });
    assert!(look(&mut reader).is_empty());
    assert_eq!(reader.finished(&origin), [(1, 1)]);
    link.copy("a", |name| name.number == 2);
    assert!(look(&mut reader).is_empty());
    assert_eq!(reader.finished(&origin), [(1, 2)]);

    link.copy("old", |name| name.number == 2);
    let mut other = look(&mut reader);
    assert_eq!(numbers(&other), [2]);
    assert_eq!(reader.finished(&origin), [(1, 1)]);
    finish(&mut reader, other.remove(0));
    assert_eq!(reader.finished(&origin), [(1, 2)]);
}

/// Files that a site didn't sign, more than are remembered, never keep one it
/// signed waiting for long, nor other content under a finished number.
#[test]
fn forged_files_of_a_start_hold_up_no_signed_one() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    let mut cp = Command::new("cp");
    cp.arg("-r").args([link.path("a"), link.path("old")]);
    assert!(cp.status().unwrap().success());
    link.copy("a", |_| true);
    let mut reader = link.reader(LONG);
    drain(&mut reader);
    let signed = names(&link.path("a").join("outbox")).unwrap().remove(0);
    // A list is taken before any file, the lowest first.
    for number in 1..=1_100 {
        let forged = Name {
            part: Part::List,
            number,
            ..signed.clone()
        };
        fs::write(link.path("in").join(forged.to_string()), "{}").unwrap();
    }
    sender.put(&block("y")).unwrap();
    link.sender_in("a", "old").put(&block("z")).unwrap();
    for (from, payload) in [("a", "y0"), ("old", "z0")] {
        link.copy(from, |name| name.number == 2);
        let mut looks = 1;
        let mut given = loop {
            let given = look(&mut reader);
            if !given.is_empty() {
                break given;
            }
            looks += 1;
            assert!(looks < 40, "{from}: the forged files keep every place");
        };
        assert_eq!(numbers(&given), [2]);
        let checked = given.remove(0);
        let (file, sha384) = ((checked.origin.clone(), 2), checked.sha384);
        assert_eq!(payloads(checked)[0], payload);
        reader.finish(&file, sha384).unwrap();
    }
}

/// A site whose sender went back to an old copy of its state after its second
/// file, and signed another. The reader has finished the first of the two, or has
/// it in hand.
pub(super) fn used_again(is_finished: bool) -> (Link, Reader) {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    sender.put(&block("x")).unwrap();
    drop(sender);
    let mut cp = Command::new("cp");
    cp.arg("-r").args([link.path("a"), link.path("old")]);
    assert!(cp.status().unwrap().success());
    link.sender("a").put(&block("y")).unwrap();
    link.copy("a", |_| true);
    let mut reader = link.reader(LONG);
    if is_finished {
        drain(&mut reader);
    } else {
        for checked in look(&mut reader) {
            if checked.number == 1 {
                finish(&mut reader, checked);
            }
        }
        drop(reader);
        reader = link.reader(LONG);
    }
    link.sender_in("a", "old").put(&block("z")).unwrap();
    link.copy("old", |name| name.number == 2);
    (link, reader)
}

/// A second content of a number counts once, however often it is read.
#[cfg(feature = "metrics")]
#[test]
fn a_number_used_again_counts_once() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    for is_finished in [true, false] {
        let (link, reader) = used_again(is_finished);
        drop(reader);
        let recorder = DebuggingRecorder::new();
        let shown = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            for _ in 0..3 {
                let mut reader = link.reader(LONG);
                assert_eq!(numbers(&look(&mut reader)), [2], "{is_finished}");
            }
        });
        let mut shown = shown.snapshot().into_vec().into_iter();
        let count = shown.find(|(key, ..)| key.key().name() == "signed_files_conflicts_total");
        let (.., value) = count.expect("the counter");
        assert_eq!(value, DebugValue::Counter(1), "{is_finished}");
    }
}

/// What a sender set back to an old copy of its state signs under numbers it had
/// used is read as well, and once.
#[test]
fn a_number_used_again_is_read_again_and_once() {
    for is_finished in [true, false] {
        let (link, mut reader) = used_again(is_finished);
        let mut given = look(&mut reader);
        assert_eq!(numbers(&given), [2], "{is_finished}");
        let again = given.remove(0);
        let (file, sha384) = ((again.origin.clone(), 2), again.sha384);
        assert_eq!(payloads(again), ["z0", "z1", "z2"], "{is_finished}");
        reader.finish(&file, sha384).unwrap();
        assert!(look(&mut reader).is_empty(), "{is_finished}");
        // The other content comes late, and is read unless it was.
        link.copy("a", |name| name.number == 2);
        assert_eq!(look(&mut reader).len(), usize::from(!is_finished));
    }
}

/// A site past its first file leaves a place for each site that has none, those
/// here and one that comes later, however long the others' files stay out.
#[test]
fn a_site_that_comes_late_finds_a_place() {
    for (busy, late) in [(&["a", "b"][..], "c"), (&["a", "b", "c"][..], "d")] {
        let link = Link::new(&["a", "b", "c", "d"]);
        for site in busy.iter().chain([&late]) {
            let mut sender = link.sender(site);
            for name in ["x", "y", "z"] {
                sender.put(&block(name)).unwrap();
            }
        }
        for site in busy {
            link.copy(site, |_| true);
        }
        let mut reader = link.reader(LONG);
        let mut stuck = look(&mut reader);
        stuck.extend(look(&mut reader));
        assert_eq!(stuck.len(), 3, "{busy:?}");
        for site in busy {
            assert!(stuck.iter().any(|of| of.origin.0 == *site), "{site}");
        }
        link.copy(late, |_| true);
        let came: Vec<String> = look(&mut reader)
            .into_iter()
            .map(|of| of.origin.0)
            .collect();
        assert_eq!(came, [late]);
    }
}

/// A site with a file out leaves the places for others that arrive with its next,
/// whether the reader knows their starts or not. Files that only have a site's
/// name on them, and its lists, take none from it.
#[test]
fn a_place_is_kept_for_a_site_with_files_alone() {
    let link_of = |sites: &[&'static str]| {
        let link = Link::new(sites);
        for site in sites {
            let mut sender = link.sender(site);
            for name in ["x", "y", "z"] {
                sender.put(&block(name)).unwrap();
            }
            sender.list().unwrap();
        }
        link
    };
    let learn = |link: &Link, reader: &mut Reader, sites: [&str; 2]| {
        for site in sites {
            link.copy(site, |name| name.number == 1 && name.part != Part::List);
        }
        drain(reader);
    };

    for is_known in [false, true] {
        let link = link_of(&["a", "b", "c", "d"]);
        let mut reader = link.reader(LONG);
        if is_known {
            learn(&link, &mut reader, ["c", "d"]);
        }
        // `a` last, so `b` is asked before the two others.
        let mut out = Vec::new();
        for site in ["b", "a"] {
            link.copy(site, |name| name.number == 1);
            out.extend(look(&mut reader));
        }
        assert_eq!(out.len(), 2);
        link.copy("b", |_| true);
        for site in ["c", "d"] {
            link.copy(site, |name| name.number == 2);
        }
        out.extend(look(&mut reader));
        let mut sites: Vec<&str> = out.iter().map(|of| &*of.origin.0).collect();
        sites.sort_unstable();
        assert_eq!(sites, ["a", "b", "c", "d"], "{is_known}");
    }

    for (what, is_known, part) in [
        ("rejected", false, Part::Manifest),
        ("the list of a start it doesn't know", false, Part::List),
        ("the list of one it knows", true, Part::List),
    ] {
        let link = link_of(&["a", "b", "c"]);
        let mut reader = link.reader(LONG);
        if is_known {
            learn(&link, &mut reader, ["b", "c"]);
        }
        for site in ["b", "c"] {
            link.copy(site, |name| name.number == 1 && name.part == part);
            if part == Part::Manifest {
                fs::write(link.arrived(site, 1, part), "nobody signed this").unwrap();
                assert!(look(&mut reader).is_empty());
            }
        }
        link.copy("a", |_| true);
        assert_eq!(look(&mut reader).len(), 2, "half of the places: {what}");
    }
}

/// A site the reader doesn't know has its first file read though another's names
/// are always rejected and the known ones are busy, wherever its name sorts. Each
/// site's files come in the order of their numbers.
#[test]
fn a_new_site_does_not_wait_for_busy_or_rejected_ones() {
    for (busy, new) in [(["a", "c"], "d"), (["a", "d"], "c"), (["c", "d"], "a")] {
        let link = Link::new(&["a", "b", "c", "d"]);
        for site in ["a", "b", "c", "d"] {
            let mut sender = link.sender(site);
            for number in 0..8 {
                sender.put(&block(&number.to_string())).unwrap();
            }
        }
        for site in busy {
            link.copy(site, |_| true);
        }
        let mut reader = link.reader_with(LONG, LONG, 2);
        let mut out = look(&mut reader);
        let mut given: Vec<(String, u64)> = Vec::new();
        given.extend(out.iter().map(|of| (of.origin.0.clone(), of.number)));
        link.copy("b", |name| name.number == 1);
        fs::write(link.arrived("b", 1, Part::Manifest), "nobody signed this").unwrap();
        link.copy(new, |_| true);
        for _ in 0..4 {
            finish(&mut reader, out.remove(0));
            let more = look(&mut reader);
            given.extend(more.iter().map(|of| (of.origin.0.clone(), of.number)));
            out.extend(more);
        }
        let numbers = |site: &str| -> Vec<u64> {
            let of_site = given.iter().filter(|(of, _)| of == site);
            of_site.map(|(_, number)| *number).collect()
        };
        assert!(!numbers(new).is_empty(), "{new} beside {busy:?}: {given:?}");
        assert!(numbers("b").is_empty(), "nobody signed it: {given:?}");
        for site in ["a", "c", "d"] {
            let read = numbers(site);
            assert!((1..).zip(&read).all(|(n, m)| n == *m), "{site}: {given:?}");
        }
    }
}

/// With more busy sites than places, each gets a turn as places come free.
#[test]
fn a_busy_site_does_not_keep_the_last_one_waiting() {
    let sites = ["a", "b", "c", "d", "e"];
    let link = Link::new(&sites);
    for site in sites {
        let mut sender = link.sender(site);
        for name in ["w", "x", "y", "z"] {
            sender.put(&block(name)).unwrap();
        }
        link.copy(site, |_| true);
    }
    let mut reader = link.reader(LONG);
    let mut out = look(&mut reader);
    let mut seen: BTreeSet<String> = out.iter().map(|of| of.origin.0.clone()).collect();
    assert_eq!(seen.len(), 4);
    for _ in 0..2 {
        finish(&mut reader, out.remove(0));
        out.extend(look(&mut reader));
        seen.extend(out.iter().map(|of| of.origin.0.clone()));
    }
    assert!(seen.iter().eq(&sites), "{seen:?}");
}

/// A site whose newest list is read at every look has its file read too, beside
/// one that always has another for the only place.
#[test]
fn a_list_takes_no_turn_from_its_sites_files() {
    let link = Link::new(&["a", "b"]);
    let mut busy = link.sender("a");
    let mut waiting = link.sender("b");
    waiting.put(&block("x")).unwrap();
    let mut reader = link.reader_with(LONG, LONG, 1);
    for number in 0..4 {
        busy.put(&block(&number.to_string())).unwrap();
        waiting.list().unwrap();
        for site in ["a", "b"] {
            link.copy(site, |_| true);
        }
        let mut given = look(&mut reader);
        let given = given.pop().expect("a file for the place");
        if given.origin.0 == "b" {
            return;
        }
        finish(&mut reader, given);
    }
    panic!("the file of `b` is never read");
}

/// One site takes half of the places at most, and a start of its sender that
/// follows another is read before anyone accepts it.
#[test]
fn sites_share_the_places_and_a_new_start_is_named() {
    let link = Link::new(&["a", "b"]);
    for (site, dir) in [("a", "a"), ("b", "b"), ("b", "b2")] {
        let mut sender = link.sender_in(site, dir);
        for name in ["x", "y", "z"] {
            sender.put(&block(name)).unwrap();
        }
        link.copy(dir, |_| true);
        // A generation starts with the ms it was made in.
        std::thread::sleep(Duration::from_millis(2));
    }
    let mut reader = link.reader(LONG);
    let mut all = BTreeSet::new();
    let mut starts = BTreeSet::new();
    for turn in 0..10 {
        let round = look(&mut reader);
        for site in ["a", "b"] {
            let of_site = round.iter().filter(|checked| checked.origin.0 == site);
            assert!(of_site.count() <= 2, "{site}");
        }
        assert!(turn > 0 || round.len() == 3, "both sites in the first");
        for checked in round {
            starts.insert(checked.origin.clone());
            assert!(all.insert((checked.origin.clone(), checked.number)));
            finish(&mut reader, checked);
        }
    }
    assert_eq!((all.len(), starts.len()), (9, 3));
    let mut unaccepted = reader.sites();
    unaccepted.retain(|site| site.is_unaccepted);
    let newest = starts.pop_last().unwrap();
    assert_eq!(unaccepted.len(), 1);
    assert_eq!(unaccepted[0].generation, newest.1);
    reader.accept(&newest).unwrap();
    assert!(reader.sites().iter().all(|site| !site.is_unaccepted));
}

/// A signed list names files that never came, until they do or a person closes
/// the gap.
#[test]
fn a_list_shows_files_that_never_came() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for name in ["x", "y", "z", "w"] {
        sender.put(&block(name)).unwrap();
    }
    sender.list().unwrap();
    link.copy("a", |name| name.part == Part::List);
    let mut reader = link.reader(NONE);
    drain(&mut reader);
    let absent = SignedFileState::Absent;
    assert_eq!(states(&reader), [(1, 4, absent)]);
    let site = reader.sites().remove(0);
    assert_eq!(site.highest, 4);
    assert!(site.listed_ms.is_some() && site.list_read_ms.is_some());

    link.copy("a", |name| name.number == 2 && name.part != Part::List);
    drain(&mut reader);
    assert_eq!(states(&reader), [(1, 1, absent), (3, 4, absent)]);
    let origin = (site.site, site.generation);
    let lost = || "the disk was wiped".to_owned();
    reader.close_gap(&origin, (3, 4), lost()).unwrap();
    assert!(reader.close_gap(&origin, (5, 6), lost()).is_err());
    assert_eq!(states(&reader), [(1, 1, absent)]);
    drop(reader);
    let mut reader = link.reader(NONE);
    assert_eq!(states(&reader), [(1, 1, absent)]);
    link.copy("a", |name| name.number == 3 && name.part != Part::List);
    assert_eq!(
        numbers(&look(&mut reader)),
        [3],
        "closed, and here after all"
    );
    drop(reader);
    let reader = link.reader(LONG);
    assert_eq!(states(&reader), [], "not missing before its time");
}

async fn some(receiver: &SignedFileReceiver) -> WorkBatch<SignedFileToken> {
    for _ in 0..500 {
        let batch = receiver.recv(100).await.unwrap();
        if !batch.records.is_empty() {
            return batch;
        }
    }
    panic!("no records came");
}

fn text(batch: &WorkBatch<SignedFileToken>) -> Vec<Bytes> {
    batch.records.iter().map(|r| r.payload.clone()).collect()
}

/// A record comes with its site's name, whatever its sender put there. A file
/// with one record released as failed comes again whole, and a release from its
/// first reading counts for nothing.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_record_brings_its_whole_file_again() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    let mut forged = block("x");
    let (other, id) = (Bytes::from("b"), Bytes::from("7"));
    forged[0].headers = vec![(SITE_HEADER.into(), other), ("id".into(), id)];
    sender.put(&forged).unwrap();
    link.copy("a", |_| true);
    let config = link.config();
    let receiver = SignedFileReceiver::open(&config).await.unwrap();
    let first = some(&receiver).await;
    assert_eq!(text(&first), ["x0", "x1", "x2"]);
    let headers = |n: usize| -> Vec<(&str, &[u8])> {
        let headers = first.records[n].headers.iter();
        headers.map(|(name, value)| (&**name, &value[..])).collect()
    };
    assert_eq!(headers(0), [("id", &b"7"[..]), ("site", b"a")]);
    assert_eq!(headers(1), [("site", &b"a"[..])]);
    let held = || receiver.ack_control().unwrap().held().count;
    assert_eq!(held(), 3);
    let site = receiver.sites().await.unwrap().remove(0);
    let read = async || {
        receiver
            .finished(&site.site, site.generation)
            .await
            .unwrap()
    };

    receiver.commit(&first.commit_tokens[..2]).await.unwrap();
    receiver.commit(&first.commit_tokens[..2]).await.unwrap();
    assert_eq!(held(), 1);
    let failed = &first.commit_tokens[2..];
    let errored = DeliveryStatus::Errored;
    receiver.release(failed, errored).await.unwrap();
    let again = some(&receiver).await;
    assert_eq!(text(&again), ["x0", "x1", "x2"]);
    receiver.commit(&first.commit_tokens).await.unwrap();
    assert_eq!(held(), 3);
    receiver.commit(&again.commit_tokens).await.unwrap();
    while read().await != [(1, 1)] {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(receiver.gaps().await.unwrap(), []);

    // The rest of a reading that has ended doesn't come before the next one.
    sender.put(&block("y")).unwrap();
    link.copy("a", |_| true);
    let one = loop {
        let one = receiver.recv(1).await.unwrap();
        if !one.records.is_empty() {
            break one;
        }
    };
    assert_eq!(text(&one), ["y0"]);
    let release = receiver.release(&one.commit_tokens, errored);
    release.await.unwrap();
    assert_eq!(text(&some(&receiver).await), ["y0", "y1", "y2"]);

    // Another reader gets the state once this one is closed.
    let taken = SignedFileReceiver::open(&config).await.err();
    std::assert_matches!(taken, Some(TransportError::Config(e)) if e.contains("another reader"));
    receiver.close().await.unwrap();
    receiver.close().await.unwrap();
    std::assert_matches!(receiver.recv(1).await, Err(TransportError::Closed));
    std::assert_matches!(receiver.gaps().await, Err(TransportError::Closed));
    SignedFileReceiver::open(&config).await.unwrap();
}

/// Whatever is released before a close isn't read again, and all the rest is.
#[tokio::test(flavor = "multi_thread")]
async fn a_restart_reads_what_was_not_released() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for n in 0..20 {
        sender.put(&block(&format!("{n:02}-"))).unwrap();
    }
    link.copy("a", |_| true);
    let config = link.config();
    let mut released = Vec::new();
    let mut stale = Vec::new();
    while released.len() < 60 {
        let receiver = SignedFileReceiver::open(&config).await.unwrap();
        // The first file is kept, unless it is the last there is.
        let kept = some(&receiver).await;
        // Tokens of the reader before name nothing of this one's.
        receiver.commit(&stale).await.unwrap();
        stale.clone_from(&kept.commit_tokens);
        let mut batch = receiver.recv(3).await.unwrap();
        if batch.records.is_empty() {
            batch = kept;
        }
        released.extend(text(&batch));
        receiver.commit(&batch.commit_tokens).await.unwrap();
        receiver.close().await.unwrap();
    }
    let each: BTreeSet<&Bytes> = released.iter().collect();
    assert_eq!((released.len(), each.len()), (60, 60), "each once");
}

/// Each site with one file of its own size, the least first, and those sizes.
fn sized<const N: usize>(sites: [&'static str; N]) -> (Link, [u64; N]) {
    let link = Link::new(&sites);
    let mut records = 0;
    let bytes = sites.map(|site| {
        records += 20;
        let random = |_| super::tests::record(uuid::Uuid::new_v4().to_string());
        let block: Vec<_> = (0..records).map(random).collect();
        link.sender(site).put(&block).unwrap();
        link.copy(site, |_| true);
        fs::metadata(link.arrived(site, 1, Part::Data))
            .unwrap()
            .len()
    });
    assert!(bytes.is_sorted_by(|a, b| a < b), "{bytes:?}");
    (link, bytes)
}

fn sites(given: &[Checked]) -> Vec<&str> {
    given.iter().map(|checked| &*checked.origin.0).collect()
}

/// A file with no room for its copy, and none in hand to wait for, holds up no
/// other. The reader is short until it fits.
#[test]
fn a_file_with_no_room_holds_up_no_other() {
    let (link, [_, most, _]) = sized(["c", "b", "a"]);
    let mut reader = link.reader(NONE);
    let room = |bytes| set_room(&link.path("state"), bytes);
    room(most);
    reader.scan().unwrap();
    for site in ["b", "c"] {
        let given = reader.next().unwrap().unwrap();
        assert_eq!(given.origin.0, site);
        finish(&mut reader, given);
    }
    for _ in 0..2 {
        assert!(reader.next().unwrap().is_none());
        assert!(reader.is_short());
        assert_eq!(states(&reader), [(1, 1, SignedFileState::NoRoom)]);
        // It isn't due yet, and is still short.
        reader.scan().unwrap();
    }
    room(u64::MAX);
    // One that changes goes before its wait is over.
    let data = link.arrived("a", 1, Part::Data);
    let again = link.path("again");
    fs::copy(&data, &again).unwrap();
    fs::rename(&again, &data).unwrap();
    let given = look(&mut reader);
    assert_eq!(sites(&given), ["a"]);
    assert!(!reader.is_short());
}

/// A disk that fills as a file is noted down holds up that file alone.
#[test]
fn a_full_disk_for_the_notes_holds_up_no_other() {
    for step in 0.. {
        let (link, _) = sized(["b", "a"]);
        let mut reader = link.reader(NONE);
        full_after(step, std::io::ErrorKind::StorageFull);
        let given = look(&mut reader);
        stop_after(None);
        if given.len() == 2 {
            assert!(step > 1, "no step was stopped");
            return;
        }
        assert_eq!(given.len(), 1, "step {step}");
    }
}

/// Nor while a file is in hand, whose room when it goes isn't what the notes need.
#[test]
fn a_full_disk_for_the_notes_waits_for_no_file_in_hand() {
    let (link, _) = sized(["c", "b", "a"]);
    let mut reader = link.reader(NONE);
    reader.scan().unwrap();
    let in_hand = reader.next().unwrap().expect("a file");
    assert_eq!(in_hand.origin.0, "a");
    full_after(0, std::io::ErrorKind::StorageFull);
    let given = rest(&mut reader);
    stop_after(None);
    assert_eq!(sites(&given), ["c"]);
    assert_eq!(sites(&look(&mut reader)), ["b"]);
}

/// A file the copies in hand leave no room for goes before any that would take
/// what they free.
#[test]
fn a_file_waits_for_the_room_of_those_in_hand() {
    let (link, [least, ..]) = sized(["a", "c", "d", "b"]);
    let mut reader = link.reader(NONE);
    let room = |bytes| set_room(&link.path("state"), bytes);
    room(least);
    let mut given = look(&mut reader);
    assert_eq!(sites(&given), ["a"], "none after b");
    assert!(!reader.is_short());
    assert!(look(&mut reader).is_empty());
    link.sender("a").put(&block("more")).unwrap();
    link.copy("a", |_| true);
    room(u64::MAX);
    finish(&mut reader, given.remove(0));
    let given = look(&mut reader);
    // The site served last goes behind those that have had none.
    assert_eq!(sites(&given), ["b", "c", "d", "a"]);
}

/// A receiver with a file that has no room is unhealthy until it fits or goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_receiver_short_of_room_is_unhealthy() {
    let (link, [least, _]) = sized(["a", "b"]);
    let config = link.config();
    set_room(&config.state_path, least);
    let receiver = SignedFileReceiver::open(&config).await.unwrap();
    let is_healthy = async |want: bool| {
        for _ in 0..500 {
            if receiver.is_healthy() == want {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    };
    let batch = some(&receiver).await;
    receiver.commit(&batch.commit_tokens).await.unwrap();
    assert!(is_healthy(false).await);
    tokio::fs::remove_file(link.arrived("b", 1, Part::Manifest))
        .await
        .unwrap();
    assert!(is_healthy(true).await, "the file has gone");
    receiver.close().await.unwrap();
}

/// What a site signed and this reader can't use is `Invalid`, and none of it goes
/// out.
#[test]
fn a_signed_file_that_cannot_be_read_is_invalid() {
    for what in ["a large record", "a record too few", "no bytes"] {
        let link = Link::new(&["a"]);
        let bytes = if what == "a large record" { 5000 } else { 1 };
        let records = [super::tests::record(vec![b'x'; bytes])];
        link.sender("a").put(&records).unwrap();
        link.copy("a", |_| true);
        match what {
            "a record too few" => link.sign_again("a", |manifest| manifest.records += 1),
            "no bytes" => {
                fs::write(link.arrived("a", 1, Part::Data), "").unwrap();
                link.sign_again("a", |manifest| {
                    manifest.bytes = 0;
                    manifest.sha384 = Hash(Sha384::digest(b"").into());
                });
            }
            _ => {}
        }
        let mut reader = link.reader(NONE);
        assert!(look(&mut reader).is_empty(), "{what}");
        let want = [(1, 1, SignedFileState::Invalid)];
        assert_eq!(states(&reader), want, "{what}");
    }
}

/// A record a rule takes out counts towards its file, and one for the dead
/// letters comes with the batch.
#[cfg(feature = "expression")]
#[tokio::test(flavor = "multi_thread")]
async fn a_filtered_record_holds_up_no_file() {
    let link = Link::new(&["a"]);
    let records = [r#"{"keep":1}"#, r#"{"debug":1}"#, r#"{"bad":1}"#];
    let records = records.map(|payload| super::tests::record(payload.to_owned()));
    link.sender("a").put(&records).unwrap();
    link.copy("a", |_| true);
    let rule = |expression: &str, action| FilterRule {
        expression: expression.into(),
        action,
    };
    let config = SignedFilesListenConfig {
        filters_in: vec![
            rule("has(debug)", FilterAction::Drop),
            rule("has(bad)", FilterAction::Dlq),
        ],
        ..link.config()
    };
    let receiver = SignedFileReceiver::open(&config).await.unwrap();
    let (mut kept, mut dead, mut tokens) = (Vec::new(), Vec::new(), Vec::new());
    for _ in 0..500 {
        let batch = receiver.recv(100).await.unwrap();
        kept.extend(text(&batch));
        dead.extend(batch.dlq_entries.into_iter().map(|entry| entry.payload));
        tokens.extend(batch.commit_tokens);
        if tokens.len() == 3 {
            break;
        }
    }
    assert_eq!(kept, [r#"{"keep":1}"#]);
    assert_eq!(dead, [br#"{"bad":1}"#]);
    receiver.commit(&tokens).await.unwrap();
    let site = receiver.sites().await.unwrap().remove(0);
    for _ in 0..500 {
        let finished = receiver.finished(&site.site, site.generation).await;
        if finished.unwrap() == [(1, 1)] {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!("the file isn't finished");
}

#[tokio::test]
async fn a_listen_setting_out_of_range_is_named() {
    type Change = fn(&mut SignedFilesListenConfig);
    let link = Link::new(&["a"]);
    let cases: [(Change, &str); 10] = [
        (|c| c.path = PathBuf::new(), "path"),
        (|c| c.state_path = PathBuf::new(), "state_path"),
        (|c| c.state_path = c.path.clone(), "another directory"),
        (|c| c.sites.clear(), "sites"),
        (|c| drop(c.sites.insert("A".into(), "a".into())), "`A`"),
        (
            |c| drop(c.sites.insert("a".into(), "/none.pub".into())),
            "/none.pub",
        ),
        (|c| c.scan_interval_ms = 0, "scan_interval_ms"),
        (|c| c.settle_ms = 0, "settle_ms"),
        (|c| c.max_open_files = 0, "max_open_files"),
        (|c| c.max_record_bytes = 10, "max_record_bytes"),
    ];
    for (change, named) in cases {
        let mut config = link.config();
        change(&mut config);
        let error = SignedFileReceiver::open(&config).await.err().unwrap();
        assert!(error.to_string().contains(named), "{named}: {error}");
    }
    let off = AcknowledgementsConfig::new(false);
    let error = SignedFileReceiver::open_with(&link.config(), off).await;
    let error = error.err().unwrap().to_string();
    assert!(error.contains("acknowledgements"), "{error}");
}
