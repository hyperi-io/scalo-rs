// Project:   scalo
// File:      src/transport/signed_files/clear_tests.rs
// Purpose:   Finished files deleted from a folder on a real disk, and what stays
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::fs;
use std::os::unix::fs::{PermissionsExt as _, symlink};
use std::time::{Duration, Instant};

use super::clear::Leaving;
use super::format::{Name, Part};
use super::outbox::names;
use super::outbox::steps::stop_after;
use super::read_tests::{
    LONG, Link, NONE, change, drain, finish, look, numbers, payloads, rest, used_again,
};
use super::reader::{Reader, Settings, stamp};
use super::receive::SignedFileReceiver;
use super::tests::block;
use crate::transport::traits::{TransportBase as _, TransportReceiver as _};

/// A reader that deletes what it has finished.
fn deleting(link: &Link, settle: Duration) -> Reader {
    let settings = Settings {
        delete_finished: true,
        ..link.settings(settle)
    };
    link.open(settings).unwrap()
}

/// The numbers of the data files and manifests in the folder, a manifest as true.
fn here(link: &Link) -> Vec<(u64, bool)> {
    let there = names(&link.path("in")).unwrap().into_iter();
    let there = there.filter(|name| name.part != Part::List);
    let mut here: Vec<_> = there
        .map(|name| (name.number, name.part == Part::Manifest))
        .collect();
    here.sort_unstable();
    here
}

/// Refuse deletes from the folder, or allow them. Whether they're then refused,
/// which they never are for root.
fn refuse_deletes(link: &Link, on: bool) -> bool {
    let folder = link.path("in");
    let mode = fs::Permissions::from_mode(if on { 0o555 } else { 0o755 });
    fs::set_permissions(&folder, mode).unwrap();
    let probe = folder.join("probe");
    fs::write(&probe, "")
        .and_then(|()| fs::remove_file(&probe))
        .is_err()
}

/// A file goes once it is finished and its manifest was read again, and nothing
/// else does. Without `delete_finished` every file stays.
#[test]
fn a_finished_file_is_deleted_and_nothing_else() {
    for delete_finished in [true, false] {
        let link = Link::new(&["a", "b"]);
        let mut sender = link.sender("a");
        for text in ["x", "y", "z"] {
            sender.put(&block(text)).unwrap();
        }
        sender.list().unwrap();
        link.sender("b").put(&block("w")).unwrap();
        // Data with no manifest, a manifest nobody signed, and files of no link.
        link.copy("a", |name| name.number != 2 || name.part != Part::Manifest);
        link.copy("b", |name| name.part == Part::Data);
        change(&link.arrived("a", 3, Part::Manifest), |bytes| {
            bytes[40] ^= 1;
        });
        let folder = link.path("in");
        fs::write(folder.join("notes.txt"), "keep").unwrap();
        fs::create_dir(folder.join("sub")).unwrap();
        symlink("notes.txt", folder.join("link")).unwrap();
        let count = || fs::read_dir(&folder).unwrap().count();
        let before = count();

        let settings = Settings {
            delete_finished,
            ..link.settings(NONE)
        };
        let mut reader = link.open(settings).unwrap();
        let mut given = look(&mut reader);
        assert_eq!(numbers(&given), [1]);
        assert!(look(&mut reader).is_empty());
        assert_eq!(count(), before, "a file in hand stays");
        let origin = given[0].origin.clone();
        finish(&mut reader, given.remove(0));
        for _ in 0..3 {
            assert!(look(&mut reader).is_empty());
        }
        let gone = if delete_finished { 2 } else { 0 };
        assert_eq!(count(), before - gone);
        let manifest = link.arrived("a", 1, Part::Manifest);
        assert_eq!(manifest.exists(), !delete_finished);
        assert!(!reader.has_undeleted());

        // One that comes again is neither read nor kept.
        link.copy("a", |name| name.number == 1);
        assert!(look(&mut reader).is_empty());
        assert_eq!(manifest.exists(), !delete_finished);
        assert_eq!(count(), before - gone);
        assert_eq!(reader.finished(&origin), [(1, 1)]);
    }
}

/// Other content under a finished number is read before it is deleted.
#[test]
fn other_content_of_a_finished_number_is_read_and_then_deleted() {
    let (link, reader) = used_again(true);
    drop(reader);
    let mut reader = deleting(&link, NONE);
    let mut given = look(&mut reader);
    assert_eq!(numbers(&given), [2]);
    look(&mut reader);
    assert_eq!(here(&link), [(2, false), (2, true)], "it isn't read yet");
    let again = given.remove(0);
    let (file, sha384) = ((again.origin.clone(), 2), again.sha384);
    assert_eq!(payloads(again), ["z0", "z1", "z2"]);
    reader.finish(&file, sha384).unwrap();
    assert!(look(&mut reader).is_empty());
    assert_eq!(here(&link), []);
}

/// A finished manifest waits `settle_ms` for data that isn't here, or not all of
/// it, since the data would stay for ever without it.
#[test]
fn a_manifest_waits_for_its_data() {
    for is_short in [false, true] {
        let link = Link::new(&["a"]);
        link.sender("a").put(&block("x")).unwrap();
        link.copy("a", |_| true);
        drain(&mut link.reader(LONG));
        let data = link.arrived("a", 1, Part::Data);
        if is_short {
            change(&data, |bytes| bytes.truncate(10));
        } else {
            fs::remove_file(&data).unwrap();
        }
        let mut reader = deleting(&link, LONG);
        for _ in 0..3 {
            assert!(look(&mut reader).is_empty());
        }
        let manifest = link.arrived("a", 1, Part::Manifest);
        assert!(manifest.exists(), "{is_short}");
        assert!(!reader.has_undeleted(), "{is_short}");
        link.copy("a", |name| name.part == Part::Data);
        assert!(look(&mut reader).is_empty());
        assert_eq!(here(&link), [], "{is_short}: its data came");
        drop(reader);

        link.copy("a", |name| name.part == Part::Manifest);
        look(&mut deleting(&link, NONE));
        assert_eq!(here(&link), [], "{is_short}: its data never came");
    }
}

/// A file that was replaced since its manifest was read stays, to be read.
#[test]
fn a_file_replaced_since_it_was_read_stays() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    let folder = link.path("in");
    let manifest = link.arrived("a", 1, Part::Manifest);
    let name = Name::parse(manifest.file_name().unwrap().to_str().unwrap()).unwrap();
    let signed = link.manifest("a", 1);
    for part in [Part::Data, Part::Manifest] {
        let read = stamp(&folder, &name);
        link.copy("a", |name| name.part == part);
        let mut leaving = Leaving::default();
        assert!(
            !leaving.clear(&folder, &name, &signed, read, NONE),
            "{part:?}"
        );
        assert_eq!(here(&link).len(), 2, "{part:?}");
    }
    let read = stamp(&folder, &name);
    assert!(Leaving::default().clear(&folder, &name, &signed, read, NONE));
    assert_eq!(here(&link), []);
}

/// New data under a finished number has `settle_ms` for the manifest that signs it,
/// though it's as long as the old.
#[test]
fn new_data_waits_for_its_manifest() {
    let (link, reader) = used_again(true);
    drop(reader);
    link.copy("a", |name| name.number == 2);
    let data = link.arrived("a", 2, Part::Data);
    let old = fs::read(&data).unwrap();
    link.copy("old", |name| name.number == 2 && name.part == Part::Data);
    let new = fs::read(&data).unwrap();
    assert!(new != old && new.len() == old.len());

    let mut reader = deleting(&link, LONG);
    for _ in 0..3 {
        assert!(look(&mut reader).is_empty());
    }
    assert_eq!(here(&link), [(2, false), (2, true)]);
    assert!(!reader.has_undeleted());
    link.copy("old", |name| name.number == 2);
    let mut given = look(&mut reader);
    assert_eq!(numbers(&given), [2]);
    assert_eq!(payloads(given.remove(0)), ["z0", "z1", "z2"]);
    drop(reader);

    // Its manifest never came.
    link.copy("a", |name| name.number == 2 && name.part == Part::Manifest);
    look(&mut deleting(&link, NONE));
    assert_eq!(here(&link), []);
}

/// One reader deletes a manifest whose data never came, once its time is up.
#[test]
fn a_wait_ends() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    drain(&mut link.reader(LONG));
    fs::remove_file(link.arrived("a", 1, Part::Data)).unwrap();
    let mut reader = deleting(&link, Duration::from_millis(300));
    let start = Instant::now();
    look(&mut reader);
    assert_eq!(here(&link), [(1, true)]);
    while !here(&link).is_empty() && start.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(20));
        look(&mut reader);
    }
    assert_eq!(here(&link), []);
    assert!(start.elapsed() >= Duration::from_millis(300));
}

/// A delete cut off between the two leaves the manifest, which goes later. Each
/// failure waits longer, whatever `settle_ms` says.
#[test]
fn the_data_goes_first_and_each_failure_waits_longer() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    drain(&mut link.reader(LONG));
    let mut reader = deleting(&link, NONE);
    stop_after(Some(0));
    look(&mut reader);
    assert_eq!(here(&link), [(1, true)]);
    for _ in 0..3 {
        look(&mut reader);
        assert_eq!(here(&link), [(1, true)], "not before its wait is over");
    }
    assert!(reader.has_undeleted());

    let folder = link.path("in");
    let manifest = link.arrived("a", 1, Part::Manifest);
    let name = Name::parse(manifest.file_name().unwrap().to_str().unwrap()).unwrap();
    let (signed, read) = (link.manifest("a", 1), stamp(&folder, &name));
    let mut leaving = Leaving::default();
    let wait = |leaving: &Leaving| {
        let from = Instant::now();
        let is_waiting = |secs: &u64| {
            let at = from + Duration::from_secs(*secs);
            leaving.waits(1, at, || read).unwrap()
        };
        (0..700).take_while(is_waiting).count()
    };
    let mut waits = Vec::new();
    for _ in 0..5 {
        stop_after(Some(0));
        assert!(!leaving.clear(&folder, &name, &signed, read, NONE));
        waits.push(wait(&leaving));
    }
    assert!(waits[4] > 3 * waits[1].max(1), "{waits:?}");
    // Its data went, so it isn't waited for.
    assert!(leaving.clear(&folder, &name, &signed, read, LONG));
    assert!(!leaving.has_failed());
    assert_eq!(here(&link), []);
}

/// A manifest nobody signed takes no finished file with it, and one that failed
/// before is forgotten once it's replaced.
#[test]
fn a_replaced_manifest_is_not_the_one_that_failed() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    drain(&mut link.reader(LONG));
    let mut reader = deleting(&link, LONG);
    stop_after(Some(0));
    look(&mut reader);
    assert!(reader.has_undeleted());
    link.copy("a", |name| name.part == Part::Data);
    change(&link.arrived("a", 1, Part::Manifest), |bytes| {
        bytes[40] ^= 1;
    });
    for _ in 0..3 {
        look(&mut reader);
    }
    assert_eq!(here(&link), [(1, false), (1, true)]);
    assert!(!reader.has_undeleted());
}

/// What has the name of a data file and is a link isn't deleted, nor its manifest.
#[test]
fn a_link_is_never_deleted() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    drain(&mut link.reader(LONG));
    let data = link.arrived("a", 1, Part::Data);
    fs::remove_file(&data).unwrap();
    symlink("/none", &data).unwrap();
    let mut reader = deleting(&link, NONE);
    for _ in 0..3 {
        look(&mut reader);
    }
    assert!(fs::symlink_metadata(&data).is_ok());
    assert!(link.arrived("a", 1, Part::Manifest).exists());
}

/// A delete that fails shows and holds up no new file. It is tried again until it
/// works, and forgotten when the file goes by another hand.
#[test]
fn a_delete_that_fails_holds_up_no_file_and_is_tried_again() {
    for by_hand in [false, true] {
        let link = Link::new(&["a"]);
        let mut sender = link.sender("a");
        sender.put(&block("x")).unwrap();
        link.copy("a", |_| true);
        let mut reader = deleting(&link, LONG);
        drain(&mut reader);
        sender.put(&block("y")).unwrap();
        link.copy("a", |name| name.number == 2);
        if !refuse_deletes(&link, true) {
            return;
        }
        let mut given = look(&mut reader);
        assert_eq!(numbers(&given), [2]);
        assert!(reader.has_undeleted());
        finish(&mut reader, given.remove(0));
        look(&mut reader);
        assert_eq!(here(&link).len(), 4);

        refuse_deletes(&link, false);
        if by_hand {
            for (number, is_manifest) in here(&link) {
                let part = if is_manifest {
                    Part::Manifest
                } else {
                    Part::Data
                };
                fs::remove_file(link.arrived("a", number, part)).unwrap();
            }
            look(&mut reader);
        } else {
            let start = Instant::now();
            while reader.has_undeleted() && start.elapsed() < Duration::from_secs(30) {
                std::thread::sleep(Duration::from_millis(50));
                look(&mut reader);
            }
        }
        assert!(!reader.has_undeleted(), "{by_hand}");
        assert_eq!(here(&link), [], "{by_hand}");
    }
}

/// A folder nothing can be deleted from is refused at the open, with this on alone.
#[test]
fn a_folder_nothing_can_be_deleted_from_is_refused() {
    let link = Link::new(&["a"]);
    if !refuse_deletes(&link, true) {
        return;
    }
    let settings = Settings {
        delete_finished: true,
        ..link.settings(LONG)
    };
    let error = link.open(settings).err().unwrap().to_string();
    assert!(error.contains("delete_finished"), "{error}");
    drop(link.reader(LONG));
    refuse_deletes(&link, false);
    fs::remove_dir(link.path("in")).unwrap();
    // One that is away for now can come back.
    drop(deleting(&link, LONG));
}

/// Many files finished before go in one look, and a new one waits for few of them.
#[test]
fn a_backlog_of_finished_files_holds_up_no_new_one() {
    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for _ in 0..200 {
        sender.put(&block("x")).unwrap();
    }
    link.copy("a", |_| true);
    let mut reader = link.reader_with(LONG, LONG, 1024);
    while !drain(&mut reader).is_empty() {}
    drop(reader);
    sender.put(&block("y")).unwrap();
    link.copy("a", |name| name.number == 201);

    let mut reader = deleting(&link, LONG);
    reader.scan().unwrap();
    let new = reader.next().unwrap().expect("the new file");
    assert_eq!(new.number, 201);
    assert!(here(&link).len() > 390, "it waited for {:?}", here(&link));
    assert!(rest(&mut reader).is_empty());
    assert_eq!(here(&link), [(201, false), (201, true)]);
}

/// Each file is counted as it goes.
#[cfg(feature = "metrics")]
#[test]
fn a_deleted_file_is_counted_by_site() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let link = Link::new(&["a"]);
    let mut sender = link.sender("a");
    for _ in 0..2 {
        sender.put(&block("x")).unwrap();
    }
    link.copy("a", |_| true);
    let recorder = DebuggingRecorder::new();
    let shown = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let mut reader = deleting(&link, LONG);
        for _ in 0..3 {
            drain(&mut reader);
        }
    });
    let mut shown = shown.snapshot().into_vec().into_iter();
    let count = shown.find(|(key, ..)| key.key().name() == "signed_files_deleted_total");
    let (key, .., value) = count.expect("the counter");
    let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
    assert_eq!(labels, [("site", "a")]);
    assert_eq!(value, DebugValue::Counter(2));
}

/// Through the receiver a file goes once its last record is released, and one that
/// can't be deleted makes it unhealthy until it can.
#[tokio::test(flavor = "multi_thread")]
async fn a_receiver_deletes_what_was_released() {
    let link = Link::new(&["a"]);
    link.sender("a").put(&block("x")).unwrap();
    link.copy("a", |_| true);
    let mut config = link.config();
    config.delete_finished = true;
    let receiver = SignedFileReceiver::open(&config).await.unwrap();
    let mut tokens = Vec::new();
    while tokens.len() < 3 {
        tokens.extend(receiver.recv(100).await.unwrap().commit_tokens);
    }
    let last = tokens.pop().unwrap();
    receiver.commit(&tokens).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(here(&link), [(1, false), (1, true)], "a record is out");

    let until = async |want: &dyn Fn() -> bool| {
        for _ in 0..3000 {
            if want() {
                return true;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        false
    };
    let is_refused = refuse_deletes(&link, true);
    receiver.commit(&[last]).await.unwrap();
    if is_refused {
        assert!(until(&|| !receiver.is_healthy()).await);
        assert_eq!(here(&link).len(), 2);
    }
    refuse_deletes(&link, false);
    assert!(until(&|| here(&link).is_empty() && receiver.is_healthy()).await);
    receiver.close().await.unwrap();
}
