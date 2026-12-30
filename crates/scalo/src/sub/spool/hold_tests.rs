// Project:   scalo
// File:      crates/scalo/src/sub/spool/hold_tests.rs
// Purpose:   Tests of the Hold policy and set_front_aside
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::{Path, PathBuf};

use super::*;
use crate::spool::kept::fault::{self, Fault};
use tempfile::tempdir;

/// A disk that can't return the bytes.
const EIO: i32 = if cfg!(windows) { 1117 } else { 5 };

/// Bytes on disk of one `record-N` entry: header, prefix, body.
const ENTRY: usize = 4 + spool_codec::PREFIX_LEN + 8;

/// Three entries fill a segment.
fn holding(path: &Path) -> SpoolConfig {
    SpoolConfig::new(path)
        .on_corruption(CorruptionPolicy::Hold)
        .segment_bytes(3 * ENTRY as u64)
}

fn record(i: usize) -> Vec<u8> {
    format!("record-{i}").into_bytes()
}

/// A holding spool of `count` records.
async fn filled(path: &Path, count: usize) -> Spool {
    let mut spool = Spool::open(holding(path)).await.unwrap();
    for i in 0..count {
        spool.push(&record(i)).await.unwrap();
    }
    spool
}

fn flip(segment: &Path, at: usize, bits: u8) {
    let mut bytes = std::fs::read(segment).unwrap();
    bytes[at] ^= bits;
    std::fs::write(segment, &bytes).unwrap();
}

fn cut(segment: &Path, len: usize) {
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(segment)
        .unwrap();
    file.set_len(len as u64).unwrap();
}

/// Writes `bytes` over what `segment` holds at `at`.
fn overwrite(segment: &Path, at: usize, bytes: &[u8]) {
    let mut held = bytes_of(segment);
    held[at..at + bytes.len()].copy_from_slice(bytes);
    std::fs::write(segment, &held).unwrap();
}

fn append(segment: &Path, bytes: &[u8]) {
    let mut held = bytes_of(segment);
    held.extend_from_slice(bytes);
    std::fs::write(segment, &held).unwrap();
}

fn bytes_of(file: &Path) -> Vec<u8> {
    std::fs::read(file).unwrap()
}

fn remove(file: &Path) {
    std::fs::remove_file(file).unwrap();
}

/// Puts a directory where the read position is saved, which no rename can
/// replace, or takes it away.
fn block_position(path: &Path, block: bool) {
    let position = path.join(yaque::RECV_METADATA);
    if block {
        let _ = std::fs::remove_file(&position);
        std::fs::create_dir(&position).unwrap();
    } else {
        std::fs::remove_dir(&position).unwrap();
    }
}

/// The queue's segment files.
fn segments(path: &Path) -> Vec<PathBuf> {
    std::fs::read_dir(path)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "q"))
        .collect()
}

/// The kept files, one in each `corrupt-*` directory.
fn copies(path: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for dir in std::fs::read_dir(path).unwrap().flatten() {
        if dir.file_name().to_string_lossy().starts_with("corrupt-") {
            let before = files.len();
            files.extend(
                std::fs::read_dir(dir.path())
                    .unwrap()
                    .map(|f| f.unwrap().path()),
            );
            assert_eq!(files.len(), before + 1, "one file in {:?}", dir.path());
        }
    }
    files
}

/// Every read returns the front record's error and takes nothing.
async fn assert_held(spool: &mut Spool, what: &str) {
    let before = (spool.len(), spool.queued_bytes());
    for _ in 0..2 {
        let reads = [
            ("peek", spool.peek().await.map(drop)),
            ("pop", spool.pop().await),
            ("pop_front", spool.pop_front().await.map(drop)),
            (
                "pop_front_into",
                spool.pop_front_into(&mut Vec::new()).await.map(drop),
            ),
            ("recv", spool.recv().await.map(drop)),
        ];
        for (call, read) in reads {
            std::assert_matches!(
                read,
                Err(SpoolError::Corrupted(_) | SpoolError::Decompression(_) | SpoolError::Io(_)),
                "{what}: {call}"
            );
        }
    }
    assert_eq!((spool.len(), spool.queued_bytes()), before, "{what}");
}

/// The next records come back in order, and none of them can be set aside.
async fn assert_reads(spool: &mut Spool, records: impl IntoIterator<Item = usize>, what: &str) {
    for i in records {
        let aside = spool.set_front_aside().await.unwrap();
        assert_eq!(aside, None, "{what}: record {i} is sound");
        let read = spool.pop_front().await.unwrap();
        assert_eq!(read, Some(record(i)), "{what}: record {i}");
    }
}

async fn assert_drained(spool: &mut Spool, what: &str) {
    assert_eq!(spool.pop_front().await.unwrap(), None, "{what}: drained");
    assert_eq!(spool.set_front_aside().await.unwrap(), None, "{what}");
    assert_eq!((spool.len(), spool.queued_bytes()), (0, 0), "{what}");
    spool.push(b"after").await.unwrap();
    let after = spool.pop_front().await.unwrap();
    assert_eq!(after, Some(b"after".to_vec()), "{what}: the queue goes on");
}

/// Pushes a record under a codec no build has, its CRC sound.
fn push_unknown_codec(spool: &mut Spool, body: &[u8]) {
    let counted = spool_codec::Counted {
        records: 1,
        decoded: 8,
    };
    let prefix = spool_codec::tagged(0x3E, true, 1, counted, body);
    let queue = live(&mut spool.queue).unwrap();
    queue.sender.send(&prefix, body).unwrap();
    spool.len += 1;
    spool.bytes += (prefix.len() + body.len()) as u64;
}

/// A record that fails its CRC, or names a codec this build lacks, stays at
/// the front wherever it sits, and comes out as one file of its stored bytes.
/// At open a last record that fails its CRC is kept, then cut off.
#[tokio::test]
async fn a_damaged_record_is_held_until_it_is_set_aside() {
    for (count, bad) in [(1, 0), (3, 0), (3, 1), (3, 2)] {
        for reopen in [false, true] {
            for unknown_codec in [false, true] {
                let what = format!("{bad} of {count}, reopen {reopen}, codec {unknown_codec}");
                held_record(count, bad, reopen, unknown_codec, &what).await;
            }
        }
    }
}

async fn held_record(count: usize, bad: usize, reopen: bool, unknown_codec: bool, what: &str) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("held");
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    for i in 0..count {
        if unknown_codec && i == bad {
            push_unknown_codec(&mut spool, &record(i));
        } else {
            spool.push(&record(i)).await.unwrap();
        }
    }
    let segment = path.join("0.q");
    if !unknown_codec {
        flip(&segment, bad * ENTRY + ENTRY - 1, 0xFF);
    }
    let stored = bytes_of(&segment);
    let entry = &stored[bad * ENTRY..][..ENTRY];

    #[cfg(feature = "metrics")]
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    #[cfg(feature = "metrics")]
    let _metrics = ::metrics::set_default_local_recorder(&recorder);
    if reopen {
        drop(spool);
        // `Spool::open` counts on another thread, which this recorder can't see.
        let config = holding(&path);
        drop(open_queue(&path, config.on_corruption, options(&config)).unwrap());
        spool = Spool::open(config).await.unwrap();
    }
    let cut_at_open = reopen && !unknown_codec && bad == count - 1;
    assert_eq!(spool.len(), count - usize::from(cut_at_open), "{what}");
    assert_reads(&mut spool, 0..bad, what).await;
    if cut_at_open {
        let kept = copies(&path);
        assert_eq!(kept.len(), 1, "{what}");
        assert_eq!(bytes_of(&kept[0]), entry, "{what}");
    } else {
        assert_held(&mut spool, what).await;
        assert!(copies(&path).is_empty(), "{what}: a read keeps nothing");
        let aside = spool.set_front_aside().await.unwrap().unwrap();
        assert_eq!(copies(&path), std::slice::from_ref(&aside.path), "{what}");
        let name = aside.path.file_name().unwrap().to_string_lossy();
        assert_eq!(name, format!("0-{}.entry", bad * ENTRY), "{what}");
        assert_eq!(bytes_of(&aside.path), entry[4..], "{what}");
        assert_eq!(aside.offset, (bad * ENTRY) as u64, "{what}");
        assert_eq!(aside.stored_bytes, ENTRY as u64 - 4, "{what}");
        assert!(!aside.whole_segment, "{what}");
        assert_eq!(spool.len(), count - bad - 1, "{what}");
        assert_eq!(
            segment.exists(),
            bad < count - 1,
            "{what}: goes once drained"
        );
    }
    #[cfg(feature = "metrics")]
    {
        let trigger = if cut_at_open {
            "failed_tail"
        } else {
            "set_aside"
        };
        let line = format!("spool_quarantined_total{{trigger=\"{trigger}\"}} 1");
        let rendered = recorder.handle().render();
        assert!(rendered.contains(&line), "{what}: {rendered}");
    }
    assert_reads(&mut spool, bad + 1..count, what).await;
    assert_drained(&mut spool, what).await;
    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_drained(&mut spool, what).await;
    assert_eq!(copies(&path).len(), 1, "{what}: kept once");
}

/// What hides the second record of a segment of three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hidden {
    /// Its length fails the parity check.
    Length,
    /// Its length passes the check and runs past the segment.
    LongLength,
    /// The segment ends this many bytes into it.
    Torn(usize),
    /// An end marker lies over its length.
    Marker,
    /// End markers lie over it and the record behind it.
    Markers,
    /// Zeros lie over it, which read as entries of no bytes.
    Zeros,
    /// Its length can't be read.
    LengthUnread,
    /// Its body can't be read.
    BodyUnread,
}

/// Damages the second record of `segment`, where the file can show it.
fn damage(segment: &Path, hide: Hidden) {
    match hide {
        Hidden::Length => flip(segment, ENTRY, 0x04),
        Hidden::LongLength => {
            let header = yaque::Header::for_len(1 << 20).unwrap();
            overwrite(segment, ENTRY, &header.encode());
        }
        Hidden::Torn(bytes) => cut(segment, ENTRY + bytes),
        Hidden::Marker => overwrite(segment, ENTRY, &[0xFF; 4]),
        Hidden::Markers => overwrite(segment, ENTRY, &[0xFF; 2 * ENTRY]),
        Hidden::Zeros => overwrite(segment, ENTRY, &[0; ENTRY]),
        Hidden::LengthUnread | Hidden::BodyUnread => {}
    }
}

/// A record hidden in a closed segment or the open one is held. Setting it
/// aside keeps the segment and reads on from the next, or from the next record
/// where only the body can't be read. Without hard links the segment is
/// renamed, and the records behind an unreadable body go with it.
#[tokio::test]
async fn a_hidden_record_is_held_and_its_segment_kept() {
    // (what hides it, reopened first, in the open segment)
    let rows = [
        (Hidden::Length, false, false),
        (Hidden::Length, true, false),
        (Hidden::Length, false, true),
        (Hidden::Torn(10), false, false),
        (Hidden::Torn(10), true, false),
        (Hidden::Torn(2), false, false),
        (Hidden::Torn(2), true, false),
        (Hidden::Torn(0), false, false),
        (Hidden::Torn(0), true, false),
        (Hidden::LongLength, false, false),
        (Hidden::LongLength, true, false),
        (Hidden::LongLength, false, true),
        (Hidden::Marker, false, false),
        (Hidden::Marker, true, false),
        (Hidden::Marker, false, true),
        (Hidden::Marker, true, true),
        (Hidden::Markers, false, true),
        (Hidden::Zeros, false, false),
        (Hidden::Zeros, true, false),
        (Hidden::Zeros, false, true),
        (Hidden::LengthUnread, false, false),
        (Hidden::LengthUnread, false, true),
        (Hidden::BodyUnread, false, false),
        (Hidden::BodyUnread, false, true),
    ];
    for (hide, reopen, open_segment) in rows {
        for links in [true, false] {
            hidden_record(hide, reopen, if open_segment { 2 } else { 0 }, links).await;
        }
    }
}

async fn hidden_record(hide: Hidden, reopen: bool, bad: usize, links: bool) {
    let what = &format!("{hide:?} in segment {bad}, reopen {reopen}, links {links}");
    let dir = tempdir().unwrap();
    let path = dir.path().join("hidden");
    let mut spool = filled(&path, 9).await;
    let segment = path.join(format!("{bad}.q"));
    damage(&segment, hide);
    if reopen {
        drop(spool);
        spool = Spool::open(holding(&path)).await.unwrap();
    }
    assert_reads(&mut spool, 0..bad * 3, what).await;
    // A peek moves the reader onto the segment, where the offsets then apply.
    assert!(spool.peek().await.unwrap().is_some(), "{what}");
    let at = ENTRY as u64;
    let receiver = &mut live(&mut spool.queue).unwrap().receiver;
    match hide {
        Hidden::LengthUnread => receiver.break_reads(at..at + 4, EIO),
        Hidden::BodyUnread => receiver.break_reads(2 * at - 1..2 * at, EIO),
        _ => {}
    }
    assert_reads(&mut spool, [bad * 3], what).await;
    assert_held(&mut spool, what).await;

    fault::set(if links { Fault::None } else { Fault::NoLinks });
    let aside = spool.set_front_aside().await.unwrap().unwrap();
    fault::set(Fault::None);
    assert_eq!(copies(&path), std::slice::from_ref(&aside.path), "{what}");
    assert_eq!(aside.path.file_name(), segment.file_name(), "{what}");
    let whole = !links || hide != Hidden::BodyUnread;
    assert_eq!(aside.offset, at, "{what}");
    assert_eq!(aside.whole_segment, whole, "{what}");
    let kept = bytes_of(&aside.path);
    spool.push(&record(9)).await.unwrap();
    assert_eq!(
        bytes_of(&aside.path),
        kept,
        "{what}: a push leaves it as it was"
    );
    if whole {
        assert_eq!(aside.stored_bytes, kept.len() as u64 - at, "{what}");
        assert!(!segment.exists(), "{what}: the queue has left it");
    } else {
        assert_eq!(aside.stored_bytes, at - 4, "{what}");
        assert_reads(&mut spool, [bad * 3 + 2], what).await;
    }
    let left = 7 - bad * 3;
    let bytes = (left * (ENTRY - 4)) as u64;
    assert_eq!((spool.len(), spool.queued_bytes()), (left, bytes), "{what}");
    // A segment cut short under an open queue was counted at its full length.
    if reopen || !matches!(hide, Hidden::Torn(_)) {
        let on_disk: usize = segments(&path)
            .iter()
            .map(|file| bytes_of(file).len())
            .sum();
        let counted = live(&mut spool.queue).unwrap().sender.disk_bytes();
        assert_eq!(
            counted, on_disk as u64,
            "{what}: the copy is not the queue's"
        );
    }

    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, bad * 3 + 3..10, what).await;
    assert_drained(&mut spool, what).await;
    assert_eq!(copies(&path).len(), 1, "{what}: kept once");
}

/// What fails while a record is set aside.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Failure {
    /// The disk fills under the copy.
    Copy,
    /// The read position isn't written.
    Position,
    /// It's written, but its directory won't sync.
    PositionSync,
    /// Nor will it sync once the old position is written back.
    PositionLost,
}

/// A copy that can't be made, or a read position that can't be saved, leaves
/// the record at the front, there and after a restart. The copy goes, unless
/// the position on disk may have moved past the record. The next try moves it.
#[tokio::test]
async fn a_failed_set_aside_moves_nothing() {
    let failures = [
        (Failure::Copy, true),
        (Failure::Position, true),
        (Failure::Position, false),
        (Failure::PositionSync, true),
        (Failure::PositionSync, false),
        (Failure::PositionLost, true),
        (Failure::PositionLost, false),
    ];
    for hide in [None, Some(Hidden::Length), Some(Hidden::BodyUnread)] {
        for (failure, links) in failures {
            failed_set_aside(hide, failure, links).await;
        }
    }
}

async fn failed_set_aside(hide: Option<Hidden>, failure: Failure, links: bool) {
    let what = &format!("{hide:?}, {failure:?}, links {links}");
    let dir = tempdir().unwrap();
    let path = dir.path().join("failing");
    let mut spool = filled(&path, 9).await;
    let last = ENTRY as u64 - 1;
    let break_body = |spool: &mut Spool| {
        let receiver = &mut live(&mut spool.queue).unwrap().receiver;
        receiver.break_reads(last..last + 1, EIO);
    };
    match hide {
        None => flip(&path.join("0.q"), ENTRY - 1, 0xFF),
        Some(Hidden::Length) => flip(&path.join("0.q"), 0, 0x04),
        Some(_) => break_body(&mut spool),
    }
    assert_held(&mut spool, what).await;
    if failure == Failure::Position {
        block_position(&path, true);
    }
    yaque::fault::fail_saves(match failure {
        Failure::Copy | Failure::Position => 0,
        Failure::PositionSync => 1,
        Failure::PositionLost => 2,
    });
    fault::set(match (failure, links) {
        (Failure::Copy, _) => Fault::Full,
        (_, true) => Fault::None,
        (_, false) => Fault::NoLinks,
    });
    let failed = spool.set_front_aside().await;
    fault::set(Fault::None);
    // A directory in its place can't be read as a position either.
    let unsure = matches!(failure, Failure::Position | Failure::PositionLost);
    let renamed = !links && hide.is_some();
    if unsure && renamed {
        // A restart may read on from the next segment, so the queue does too.
        assert!(failed.unwrap().unwrap().whole_segment, "{what}");
        assert_eq!(spool.peek().await.unwrap(), Some(record(3)), "{what}");
        if failure == Failure::Position {
            block_position(&path, false);
        }
        drop(spool);
        let mut spool = Spool::open(holding(&path)).await.unwrap();
        assert_reads(&mut spool, 3..9, what).await;
        assert_drained(&mut spool, what).await;
        assert_eq!(copies(&path).len(), 1, "{what}: kept once");
        return;
    }
    std::assert_matches!(failed, Err(SpoolError::Io(_)), "{what}");
    if failure == Failure::Position {
        block_position(&path, false);
    }
    let left = usize::from(unsure);
    assert_eq!(copies(&path).len(), left, "{what}");
    assert_eq!(spool.len(), 9, "{what}");
    assert_held(&mut spool, what).await;

    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    if hide == Some(Hidden::BodyUnread) {
        break_body(&mut spool);
    }
    assert_held(&mut spool, what).await;
    let aside = spool.set_front_aside().await.unwrap().unwrap();
    assert_eq!(copies(&path).len(), left + 1, "{what}");
    let next = if aside.whole_segment { 3 } else { 1 };
    assert_reads(&mut spool, next..9, what).await;
    assert_drained(&mut spool, what).await;
}

/// A process killed after the copy and before the position is saved finds the
/// record at the front again. One killed after a rename reads on from the next
/// segment.
#[tokio::test]
async fn a_kill_between_the_copy_and_the_move_loses_nothing() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("killed");
    let mut spool = filled(&path, 9).await;
    flip(&path.join("0.q"), ENTRY - 1, 0xFF);
    assert_eq!(spool.read_raw().unwrap().unwrap().entries, 1);
    spool.keep_front().unwrap();
    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_eq!(spool.len(), 9);
    assert_held(&mut spool, "copied").await;
    spool.set_front_aside().await.unwrap().unwrap();
    assert_eq!(copies(&path).len(), 2, "the extra copy stays");
    assert_reads(&mut spool, 1..3, "copied").await;

    flip(&path.join("1.q"), ENTRY, 0x04);
    assert_reads(&mut spool, [3], "renamed").await;
    assert_held(&mut spool, "renamed").await;
    Kept::rename(&path, &path.join("1.q")).unwrap();
    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, 6..9, "renamed").await;
    assert_drained(&mut spool, "renamed").await;

    // The same in segment 0, before any position was saved.
    let path = dir.path().join("unsaved");
    drop(filled(&path, 9).await);
    Kept::rename(&path, &path.join("0.q")).unwrap();
    let position = path.join(yaque::RECV_METADATA);
    if position.exists() {
        remove(&position);
    }
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, 3..9, "unsaved").await;
    assert_drained(&mut spool, "unsaved").await;
}

/// The end of the newest segment is copied before an open cuts it off,
/// however many records it holds.
#[tokio::test]
async fn the_end_cut_off_at_open_is_kept() {
    for hide in [Hidden::LongLength, Hidden::Torn(10), Hidden::Zeros] {
        let what = &format!("{hide:?}");
        let dir = tempdir().unwrap();
        let path = dir.path().join("cut");
        drop(filled(&path, 3).await);
        let segment = path.join("0.q");
        damage(&segment, hide);
        let stored = bytes_of(&segment);
        let mut spool = Spool::open(holding(&path)).await.unwrap();
        assert_eq!(spool.len(), 1, "{what}");
        let kept = copies(&path);
        assert_eq!(kept.len(), 1, "{what}");
        assert_eq!(bytes_of(&kept[0]), stored[ENTRY..], "{what}");
        assert_reads(&mut spool, [0], what).await;
        assert_drained(&mut spool, what).await;
    }
}

/// With no room to copy it, the end stays where it is and the queue opens. It's
/// held once the records before it are read.
#[tokio::test]
async fn a_full_disk_at_open_leaves_the_end_in_place() {
    for hide in [
        Hidden::Length,
        Hidden::LongLength,
        Hidden::Torn(10),
        Hidden::Torn(2),
    ] {
        let what = &format!("{hide:?}");
        let dir = tempdir().unwrap();
        let path = dir.path().join("full");
        drop(filled(&path, 3).await);
        let segment = path.join("0.q");
        damage(&segment, hide);
        let stored = bytes_of(&segment);
        let config = holding(&path);
        // `Spool::open` opens on another thread, which this fault can't reach.
        fault::set(Fault::Full);
        let opened = open_queue(&path, config.on_corruption, options(&config));
        fault::set(Fault::None);
        drop(opened.unwrap());
        assert_eq!(bytes_of(&segment), stored, "{what}: nothing is cut");
        assert!(copies(&path).is_empty(), "{what}");

        let mut spool = Spool::open(config).await.unwrap();
        spool.push(&record(9)).await.unwrap();
        assert_reads(&mut spool, [0], what).await;
        assert_held(&mut spool, what).await;
        let aside = spool.set_front_aside().await.unwrap().unwrap();
        assert_eq!(aside.offset, ENTRY as u64, "{what}");
        assert_eq!(bytes_of(&aside.path), stored, "{what}");
        assert_reads(&mut spool, [9], what).await;
        assert_drained(&mut spool, what).await;
    }
}

/// A last record that fails its CRC stays too, in a segment with no end marker.
/// Setting it aside reads on from the next segment.
#[tokio::test]
async fn a_failed_last_record_left_by_a_full_disk_is_set_aside_once() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("full");
    drop(filled(&path, 3).await);
    flip(&path.join("0.q"), 3 * ENTRY - 1, 0xFF);
    let config = holding(&path);
    fault::set(Fault::Full);
    let opened = open_queue(&path, config.on_corruption, options(&config));
    fault::set(Fault::None);
    drop(opened.unwrap());

    let mut spool = Spool::open(config).await.unwrap();
    spool.push(&record(9)).await.unwrap();
    assert_reads(&mut spool, 0..2, "before it").await;
    assert_held(&mut spool, "the last record").await;
    let aside = spool.set_front_aside().await.unwrap().unwrap();
    assert_eq!(aside.offset, 2 * ENTRY as u64);
    assert_eq!(aside.stored_bytes, ENTRY as u64 - 4);
    assert!(!aside.whole_segment);
    assert_eq!(spool.len(), 1);
    assert!(!path.join("0.q").exists(), "the queue has left it");
    assert_reads(&mut spool, [9], "after it").await;
    assert_drained(&mut spool, "after it").await;
    assert_eq!(copies(&path), [aside.path]);
}

/// Damage in a record already read leaves the unread ones, even where it names
/// a length that ends inside one of them.
#[tokio::test]
async fn damage_before_the_saved_position_cuts_nothing_at_open() {
    let named = |len| crate::yaque::Header::for_len(len).unwrap().encode();
    let sound = named(ENTRY - 4);
    for (what, header) in [
        (
            "a parity bit",
            [sound[0] ^ 0x04, sound[1], sound[2], sound[3]],
        ),
        ("a length inside the next record", named(ENTRY + 10)),
        ("a length one byte short of the end", named(2 * ENTRY - 5)),
    ] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("read");
        let mut spool = filled(&path, 2).await;
        assert_reads(&mut spool, [0], what).await;
        drop(spool);
        overwrite(&path.join("0.q"), 0, &header);

        let mut spool = Spool::open(holding(&path)).await.unwrap();
        assert_reads(&mut spool, [1], what).await;
        assert_drained(&mut spool, what).await;
        assert!(copies(&path).is_empty(), "{what}");
    }
}

/// Releases before 2.14.87 could end a segment more than once.
#[tokio::test]
async fn a_segment_with_more_end_markers_is_sound() {
    // 1,024 markers fill the smallest read buffer.
    for more in [1, 3, 1023, 1024, 5000] {
        let what = &format!("{more} more");
        let dir = tempdir().unwrap();
        let path = dir.path().join("ended");
        drop(filled(&path, 9).await);
        for segment in ["0.q", "1.q"] {
            append(&path.join(segment), &[0xFF; 4].repeat(more));
        }
        let mut spool = Spool::open(holding(&path)).await.unwrap();
        assert_reads(&mut spool, 0..9, what).await;
        assert_drained(&mut spool, what).await;
        assert!(copies(&path).is_empty(), "{what}");
    }
}

/// A page that reads as end markers can hide sound records behind it.
#[tokio::test]
async fn a_record_past_many_end_markers_is_not_deleted() {
    let rows = [1, 1022, 1023, 1024, 5000].map(|more| [(more, false), (more, true)]);
    for (more, last_damaged) in rows.into_iter().flatten() {
        let what = &format!("a record past {more} more, last damaged {last_damaged}");
        let dir = tempdir().unwrap();
        let path = dir.path().join("hidden");
        drop(filled(&path, 9).await);
        let segment = path.join("0.q");
        let entry = bytes_of(&segment)[..ENTRY].to_vec();
        append(&segment, &[0xFF; 4].repeat(more));
        append(&segment, &entry);
        if last_damaged {
            flip(&segment, 3 * ENTRY - 1, 1);
        }
        let stored = bytes_of(&segment);

        let mut spool = Spool::open(holding(&path)).await.unwrap();
        if last_damaged {
            assert_reads(&mut spool, 0..2, what).await;
            assert_held(&mut spool, what).await;
            let last = spool.set_front_aside().await.unwrap().unwrap();
            assert!(!last.whole_segment, "{what}");
        } else {
            assert_reads(&mut spool, 0..3, what).await;
        }
        assert_held(&mut spool, what).await;
        let aside = spool.set_front_aside().await.unwrap().unwrap();
        assert!(aside.whole_segment, "{what}");
        assert_eq!(bytes_of(&aside.path), stored, "{what}");
        assert_reads(&mut spool, 3..9, what).await;
        assert_drained(&mut spool, what).await;
    }
}

/// `clear` empties the queue whatever is damaged in it, under every policy.
#[tokio::test]
async fn clear_drops_damaged_records_too() {
    for policy in [
        CorruptionPolicy::Quarantine,
        CorruptionPolicy::Fail,
        CorruptionPolicy::Hold,
    ] {
        clear_drops_damage(policy).await;
    }
}

async fn clear_drops_damage(policy: CorruptionPolicy) {
    let hidden = [
        Hidden::Length,
        Hidden::LongLength,
        Hidden::Torn(10),
        Hidden::Marker,
        Hidden::Zeros,
        Hidden::LengthUnread,
        Hidden::BodyUnread,
    ];
    for hide in hidden {
        for bad in [0, 2] {
            // Nothing cuts a segment under an open queue, and only the segment
            // being read can be made to fail.
            if bad == 2
                && matches!(
                    hide,
                    Hidden::Torn(_) | Hidden::LengthUnread | Hidden::BodyUnread
                )
            {
                continue;
            }
            let what = &format!("{policy:?}: {hide:?} in segment {bad}");
            let dir = tempdir().unwrap();
            let path = dir.path().join("cleared");
            drop(filled(&path, 9).await);
            let config = holding(&path).on_corruption(policy);
            let mut spool = Spool::open(config).await.unwrap();
            damage(&path.join(format!("{bad}.q")), hide);
            let at = ENTRY as u64;
            let receiver = &mut live(&mut spool.queue).unwrap().receiver;
            match hide {
                Hidden::LengthUnread => receiver.break_reads(at..at + 4, EIO),
                Hidden::BodyUnread => receiver.break_reads(2 * at - 1..2 * at, EIO),
                _ => {}
            }
            spool.clear().unwrap();
            assert_drained(&mut spool, what).await;
            assert!(copies(&path).is_empty(), "{what}");
        }
    }
}

/// A push into a segment with room, behind a damaged record, is read back once
/// the damage is cleared or moved aside, and after a restart.
#[tokio::test]
async fn a_push_behind_damage_in_the_open_segment_is_read() {
    let policies = [
        CorruptionPolicy::Quarantine,
        CorruptionPolicy::Fail,
        CorruptionPolicy::Hold,
    ];
    for policy in policies {
        for hide in [
            Hidden::Length,
            Hidden::LongLength,
            Hidden::Marker,
            Hidden::Markers,
        ] {
            for clear in [true, false] {
                let what = &format!("{policy:?}, {hide:?}, clear {clear}");
                let dir = tempdir().unwrap();
                let path = dir.path().join("roomy");
                let config = holding(&path).on_corruption(policy).segment_bytes(1 << 20);
                let mut spool = Spool::open(config.clone()).await.unwrap();
                for i in 0..3 {
                    spool.push(&record(i)).await.unwrap();
                }
                damage(&path.join("0.q"), hide);
                if clear {
                    spool.clear().unwrap();
                } else {
                    assert_eq!(spool.pop_front().await.unwrap(), Some(record(0)), "{what}");
                    if policy == CorruptionPolicy::Hold {
                        assert_held(&mut spool, what).await;
                        spool.set_front_aside().await.unwrap().unwrap();
                    } else {
                        // The queue is quarantined.
                        assert_eq!(spool.pop_front().await.unwrap(), None, "{what}");
                    }
                }
                for i in [3, 4] {
                    spool.push(&record(i)).await.unwrap();
                }
                assert_eq!(spool.len(), 2, "{what}");
                assert_reads(&mut spool, [3], what).await;
                drop(spool);
                let mut spool = Spool::open(config).await.unwrap();
                assert_reads(&mut spool, [4], what).await;
                assert_drained(&mut spool, what).await;
            }
        }
    }
}

/// The last record's length is 1 to 4 bytes too long, which the marker that
/// ends the segment would fill.
#[tokio::test]
async fn a_length_just_past_the_open_segment_is_moved_aside_once() {
    for over in 1..=4 {
        let what = &format!("{over} over");
        let dir = tempdir().unwrap();
        let path = dir.path().join("over");
        let mut spool = filled(&path, 3).await;
        let header = yaque::Header::for_len(ENTRY - 4 + over).unwrap();
        overwrite(&path.join("0.q"), 2 * ENTRY, &header.encode());
        assert_reads(&mut spool, 0..2, what).await;
        assert_held(&mut spool, what).await;
        let aside = spool.set_front_aside().await.unwrap().unwrap();
        assert!(aside.whole_segment, "{what}");
        assert_eq!(aside.offset, 2 * ENTRY as u64, "{what}");
        spool.push(&record(9)).await.unwrap();
        assert_reads(&mut spool, [9], what).await;
        assert_drained(&mut spool, what).await;
        assert_eq!(copies(&path).len(), 1, "{what}: kept once");
    }
}

/// A segment moved out of the directory loses its own records. A directory
/// that went away loses none.
#[cfg(unix)]
#[tokio::test]
async fn a_segment_that_is_gone_is_passed_and_a_missing_directory_is_not() {
    for policy in [
        CorruptionPolicy::Quarantine,
        CorruptionPolicy::Fail,
        CorruptionPolicy::Hold,
    ] {
        let what = &format!("{policy:?}");
        let dir = tempdir().unwrap();
        let path = dir.path().join("gone");
        drop(filled(&path, 15).await);
        remove(&path.join("1.q"));
        let config = holding(&path).on_corruption(policy);
        let mut spool = Spool::open(config).await.unwrap();
        assert_eq!(spool.len(), 12, "{what}");
        #[cfg(feature = "metrics")]
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        #[cfg(feature = "metrics")]
        let _metrics = ::metrics::set_default_local_recorder(&recorder);
        assert_reads(&mut spool, 0..3, what).await;
        assert_reads(&mut spool, 6..9, what).await;
        #[cfg(feature = "metrics")]
        {
            let rendered = recorder.handle().render();
            let line = "spool_segments_lost_total{store=\"spool\"} 1\n";
            assert!(rendered.contains(line), "{what}: {rendered}");
        }

        let front = path.join("3.q");
        let aside = path.join("3.aside");
        tokio::fs::rename(&front, &aside).await.unwrap();
        tokio::fs::write(path.join("stray.q"), "").await.unwrap();
        let read = spool.pop_front().await;
        std::assert_matches!(read, Err(SpoolError::Io(_)), "{what}: a stray file");
        assert_eq!(
            copies(&path),
            Vec::<PathBuf>::new(),
            "{what}: nothing moved"
        );
        remove(&path.join("stray.q"));
        tokio::fs::rename(&aside, &front).await.unwrap();

        let away = dir.path().join("away");
        tokio::fs::rename(&path, &away).await.unwrap();
        std::assert_matches!(spool.pop_front().await, Err(SpoolError::Io(_)), "{what}");
        tokio::fs::create_dir(&path).await.unwrap();
        let read = spool.pop_front().await;
        std::assert_matches!(read, Err(SpoolError::Io(_)), "{what}: an empty one");
        let pushed = spool.push(&record(15)).await;
        std::assert_matches!(pushed, Err(SpoolError::Io(_)), "{what}: a push there");
        // Takes only an empty directory, so nothing was written into it.
        tokio::fs::remove_dir(&path).await.unwrap();
        tokio::fs::rename(&away, &path).await.unwrap();
        spool.push(&record(15)).await.unwrap();
        assert_reads(&mut spool, 9..16, what).await;
        assert_drained(&mut spool, what).await;
    }
}

/// A segment file deleted under an open spool takes its records off the counts,
/// and a pop never takes another record in place of one its peek returned.
#[cfg(unix)]
#[tokio::test]
async fn a_segment_deleted_under_a_peek_takes_no_other_record() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("deleted");
    let mut spool = filled(&path, 9).await;
    assert_eq!(spool.peek_many(4, u64::MAX).await.unwrap().len(), 4);
    remove(&path.join("0.q"));
    let popped = spool.pop_many(4).await;
    std::assert_matches!(popped, Err(SpoolError::Queue(_)));
    assert_reads(&mut spool, 3..9, "after").await;
    assert_drained(&mut spool, "after").await;
}

/// A pop takes nothing a peek didn't return, also where a segment file went, came
/// back or did both since, and the peek after it reads what is there.
#[tokio::test]
async fn a_pop_after_a_segment_changed_takes_nothing() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("changed");
    let (there, away) = (path.join("1.q"), dir.path().join("away"));
    let mut spool = filled(&path, 15).await;
    let take = || std::fs::rename(&there, &away).unwrap(); // allow-sync-in-async: one rename
    let put_back = || std::fs::rename(&away, &there).unwrap(); // allow-sync-in-async: one rename
    let items =
        |records: &[usize]| -> Vec<Vec<u8>> { records.iter().map(|&i| record(i)).collect() };

    take();
    let peeked = spool.peek_many(4, u64::MAX).await.unwrap();
    assert_eq!(peeked, items(&[0, 1, 2, 6]));
    put_back();
    let popped = spool.pop_many(4).await;
    std::assert_matches!(popped, Err(SpoolError::Queue(_)), "back since the peek");

    let peeked = spool.peek_many(4, u64::MAX).await.unwrap();
    assert_eq!(peeked, items(&[0, 1, 2, 3]));
    take();
    let popped = spool.pop_many(4).await;
    std::assert_matches!(popped, Err(SpoolError::Queue(_)), "gone again");

    // A peek that passes the gap itself has a pop that does.
    let peeked = spool.peek_many(4, u64::MAX).await.unwrap();
    assert_eq!(peeked, items(&[0, 1, 2, 6]));
    spool.pop_many(4).await.unwrap();
    remove(&path.join("3.q"));
    let peeked = spool.peek_many(3, u64::MAX).await.unwrap();
    assert_eq!(peeked, items(&[7, 8, 12]));
    spool.pop_many(3).await.unwrap();
    assert_eq!(spool.pop_front().await.unwrap(), Some(record(13)));
}

/// A header that names another length since the peek, with its parity bits right,
/// takes no record with it.
#[tokio::test]
async fn a_pop_takes_nothing_of_another_length() {
    for count in [1, 2] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("length");
        let mut spool = filled(&path, 3).await;
        let is_block = count > 1;
        if is_block {
            assert_eq!(spool.peek_many(count, u64::MAX).await.unwrap().len(), count);
        } else {
            assert_eq!(spool.peek().await.unwrap(), Some(record(0)));
        }
        let segment = path.join("0.q");
        let sound = bytes_of(&segment);
        // Records 0 and 1 read as one, so the block would end with record 2.
        let both = crate::yaque::Header::for_len(2 * ENTRY - 4).unwrap();
        overwrite(&segment, 0, &both.encode());
        let popped = if is_block {
            spool.pop_many(count).await
        } else {
            spool.pop().await
        };
        std::assert_matches!(popped, Err(SpoolError::Queue(_)), "{count}");
        overwrite(&segment, 0, &sound);
        assert_reads(&mut spool, 0..3, "after").await;
        assert_drained(&mut spool, "after").await;
    }
}

/// `pop` leaves a record no peek returned, once the one it did return went with
/// its segment file.
#[tokio::test]
async fn a_pop_leaves_what_no_peek_returned() {
    for policy in [CorruptionPolicy::Fail, CorruptionPolicy::Hold] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("popped");
        let mut spool = Spool::open(holding(&path).on_corruption(policy))
            .await
            .unwrap();
        for i in 0..9 {
            spool.push(&record(i)).await.unwrap();
        }
        // Reads into the next segment, so the first is opened again.
        assert_eq!(spool.peek_many(4, u64::MAX).await.unwrap().len(), 4);
        // Neither removes anything, so `pop` still expects the item in front.
        spool.pop_many(0).await.unwrap();
        assert!(spool.pop_many(5).await.is_err(), "{policy:?}");
        remove(&path.join("0.q"));
        for _ in 0..2 {
            std::assert_matches!(spool.pop().await, Err(SpoolError::Queue(_)), "{policy:?}");
        }
        assert_eq!(spool.peek().await.unwrap(), Some(record(3)), "{policy:?}");
        // Setting the front aside passes the lost segment before the pop does.
        assert_eq!(spool.peek_many(4, u64::MAX).await.unwrap().len(), 4);
        remove(&path.join("1.q"));
        assert_eq!(spool.set_front_aside().await.unwrap(), None, "{policy:?}");
        std::assert_matches!(spool.pop().await, Err(SpoolError::Queue(_)), "{policy:?}");
        assert_eq!(spool.peek().await.unwrap(), Some(record(6)), "{policy:?}");
        // What `pop_many` removed is no longer the item a later `pop` expects.
        assert_eq!(spool.peek_many(2, u64::MAX).await.unwrap().len(), 2);
        spool.pop_many(1).await.unwrap();
        spool.pop().await.unwrap();
        assert_eq!(spool.peek().await.unwrap(), Some(record(8)), "{policy:?}");
        // A clear takes what was peeked with it.
        spool.clear().unwrap();
        spool.pop().await.unwrap();
    }
    // With no record after it, there is nothing to leave.
    let dir = tempdir().unwrap();
    let path = dir.path().join("last");
    let mut spool = filled(&path, 2).await;
    flip(&path.join("0.q"), ENTRY - 1, 0x01);
    spool.set_front_aside().await.unwrap().unwrap();
    assert_eq!(spool.peek_many(2, u64::MAX).await.unwrap(), [record(1)]);
    remove(&path.join("0.q"));
    std::assert_matches!(spool.pop().await, Err(SpoolError::Queue(_)));
    assert_eq!(spool.peek().await.unwrap(), None);
    // The next segment's first header is damaged, so the queue is set aside.
    let path = dir.path().join("damaged");
    let mut spool = Spool::open(holding(&path).on_corruption(CorruptionPolicy::Fail))
        .await
        .unwrap();
    for i in 0..9 {
        spool.push(&record(i)).await.unwrap();
    }
    assert_eq!(spool.peek_many(4, u64::MAX).await.unwrap().len(), 4);
    remove(&path.join("0.q"));
    flip(&path.join("1.q"), 0, 0x04);
    std::assert_matches!(spool.pop().await, Err(SpoolError::Queue(_)));
    // The new queue's first isn't what was peeked.
    spool.push(&record(9)).await.unwrap();
    std::assert_matches!(spool.pop().await, Err(SpoolError::Queue(_)));
    assert_eq!(spool.peek().await.unwrap(), Some(record(9)));
    spool.pop().await.unwrap();
}

/// `pop` takes the record `peek` returned, under every policy.
#[tokio::test]
async fn a_pop_takes_the_record_a_peek_returned() {
    for policy in [
        CorruptionPolicy::Quarantine,
        CorruptionPolicy::Fail,
        CorruptionPolicy::Hold,
    ] {
        let dir = tempdir().unwrap();
        let config = holding(&dir.path().join("popped")).on_corruption(policy);
        let mut spool = Spool::open(config).await.unwrap();
        for i in 0..4 {
            spool.push(&record(i)).await.unwrap();
        }
        for i in 0..4 {
            let front = spool.peek().await.unwrap();
            assert_eq!(front, Some(record(i)), "{policy:?}");
            spool.pop().await.unwrap();
            assert_eq!(spool.len(), 3 - i, "{policy:?}");
        }
        assert_eq!(spool.peek().await.unwrap(), None, "{policy:?}");
    }
}

/// A read ahead ends before the item that would take it past its size once
/// decoded, and removes no more than it gave. The first comes whatever its size.
#[tokio::test]
async fn a_read_ahead_keeps_to_its_size() {
    for compress in [false, true] {
        let dir = tempdir().unwrap();
        let mut config = SpoolConfig::new(dir.path().join("ahead"));
        config.compress = compress;
        let mut spool = Spool::open(config).await.unwrap();
        for i in 0..5_u8 {
            spool.push(&[i; 1000]).await.unwrap();
        }
        for (items, bytes, want) in [(5, 10, 1), (5, 2_999, 2), (5, 3_100, 3), (2, 10_000, 2)] {
            let ahead = spool.peek_many(items, bytes).await.unwrap();
            assert_eq!(ahead.len(), want, "{items} in {bytes}, compress {compress}");
        }
        assert_eq!(spool.peek_many(5, 3_100).await.unwrap().len(), 3);
        assert!(spool.pop_many(4).await.is_err(), "more than it gave");
        assert_eq!(spool.peek_many(5, 3_100).await.unwrap().len(), 3);
        spool.pop_many(3).await.unwrap();
        assert_eq!(spool.pop_front().await.unwrap(), Some(vec![3; 1000]));
    }
}

/// `pop` checks a record again when the last `peek` failed on it, or was of the
/// record before. Record 3 starts a segment, so it isn't read ahead of its damage.
#[tokio::test]
async fn a_pop_keeps_a_record_damaged_since_a_peek() {
    for (front, segment) in [(0, "0.q"), (3, "1.q")] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("damaged-since");
        let mut spool = filled(&path, 4).await;
        assert_eq!(spool.peek().await.unwrap(), Some(record(0)));
        for i in 0..front {
            assert_eq!(spool.peek().await.unwrap(), Some(record(i)));
            spool.pop().await.unwrap();
        }
        flip(&path.join(segment), ENTRY - 1, 1);
        if front == 0 {
            std::assert_matches!(spool.peek().await, Err(SpoolError::Corrupted(_)));
        }
        std::assert_matches!(
            spool.pop().await,
            Err(SpoolError::Corrupted(_)),
            "record {front}"
        );
        assert_eq!(spool.len(), 4 - front, "record {front} stays");
    }
}

/// Bytes in the segment files at `path`.
#[cfg(feature = "metrics")]
fn on_disk(path: &Path) -> u64 {
    ["0.q", "1.q", "2.q"]
        .iter()
        .filter_map(|name| std::fs::metadata(path.join(name)).ok())
        .map(|m| m.len())
        .sum()
}

/// The disk gauge drops with each segment a pop deletes, and to 0 when a
/// quarantine takes the rest.
#[cfg(feature = "metrics")]
#[tokio::test]
async fn the_disk_gauge_follows_the_segments() {
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    let _local = metrics::set_default_local_recorder(&recorder);
    let gauge = || {
        let text = handle.render();
        let line = text.lines().find(|l| l.starts_with("spool_disk_bytes"));
        line.unwrap().rsplit(' ').next().unwrap().to_string()
    };
    let dir = tempdir().unwrap();
    let path = dir.path().join("gauge");
    let config = holding(&path).on_corruption(CorruptionPolicy::Quarantine);
    let mut spool = Spool::open(config).await.unwrap();
    for i in 0..6 {
        spool.push(&record(i)).await.unwrap();
    }
    for i in 0..3 {
        spool.pop().await.unwrap();
        assert_eq!(gauge(), on_disk(&path).to_string(), "after {i}");
    }
    // A parity bit of record 3's header.
    flip(&path.join("1.q"), 0, 0x04);
    assert_eq!(spool.pop_front().await.unwrap(), None);
    assert_eq!(gauge(), "0");
}

/// A host out of memory or file handles is no damage: nothing is set aside or
/// cleared, and the records read once it recovers.
#[cfg(unix)]
#[tokio::test]
async fn a_host_error_sets_nothing_aside() {
    // ENOMEM, ENFILE, EMFILE, EACCES
    for code in [12, 23, 24, 13] {
        let what = &format!("error {code}");
        let dir = tempdir().unwrap();
        let path = dir.path().join("host");
        let mut spool = filled(&path, 3).await;
        let last = ENTRY as u64 - 1;
        let break_reads = |spool: &mut Spool, offsets| {
            let receiver = &mut live(&mut spool.queue).unwrap().receiver;
            receiver.break_reads(offsets, code);
        };
        break_reads(&mut spool, last..last + 1);
        let failed = [
            ("set aside", spool.set_front_aside().await.map(drop)),
            ("clear", spool.clear()),
        ];
        for (call, failed) in failed {
            std::assert_matches!(
                failed,
                Err(SpoolError::Io(e)) if e.raw_os_error() == Some(code),
                "{what}: {call}"
            );
        }
        assert!(copies(&path).is_empty(), "{what}");
        assert_eq!(spool.len(), 3, "{what}");
        // A length the host can't read is no damaged length.
        break_reads(&mut spool, 0..4);
        let queue = live(&mut spool.queue).unwrap();
        let after = queue.receiver.after_front();
        assert_eq!(after.unwrap_err().raw_os_error(), Some(code), "{what}");
        break_reads(&mut spool, 0..0);
        assert_reads(&mut spool, 0..3, what).await;
        assert_drained(&mut spool, what).await;
    }
}

/// Lets the host read `segment`, or refuses it. Whether it's then refused,
/// which it never is for root.
#[cfg(unix)]
fn refuse(segment: &Path, on: bool) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    let mode = std::fs::Permissions::from_mode(if on { 0o000 } else { 0o644 });
    std::fs::set_permissions(segment, mode).unwrap();
    std::fs::File::open(segment).is_err()
}

/// Puts a directory in place of `segment`. It opens as a file does and its
/// reads fail, and the name in it gives it a size on every filesystem.
#[cfg(unix)]
fn make_unreadable(segment: &Path) {
    remove(segment);
    std::fs::create_dir_all(segment.join("not-a-segment")).unwrap();
}

/// A segment that can't be read opens uncounted, and one the host refuses
/// fails the open.
#[cfg(unix)]
#[tokio::test]
async fn an_unreadable_segment_opens_uncounted_and_a_refused_one_does_not_open() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("uncounted");
    drop(filled(&path, 9).await);
    let segment = path.join("1.q");
    if refuse(&segment, true) {
        std::assert_matches!(
            Spool::open(holding(&path)).await,
            Err(SpoolError::Open { message, .. }) if message.contains("counting")
        );
    } else {
        eprintln!("skipping the refused segment: root reads every file");
    }
    refuse(&segment, false);

    make_unreadable(&segment);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_eq!(spool.len(), 6);
    assert_reads(&mut spool, 0..3, "before it").await;
    std::assert_matches!(spool.pop_front().await, Err(SpoolError::Io(_)));
    assert_eq!(copies(&path), Vec::<PathBuf>::new());
}

/// A segment that couldn't be read is read once its path is good again, with
/// no restart.
#[cfg(unix)]
#[tokio::test]
async fn a_segment_reads_again_once_its_path_does() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("again");
    let mut spool = filled(&path, 9).await;
    let segment = path.join("1.q");
    let good = tokio::fs::read(&segment).await.unwrap();
    make_unreadable(&segment);
    assert_reads(&mut spool, 0..3, "before it").await;
    for _ in 0..3 {
        std::assert_matches!(spool.pop_front().await, Err(SpoolError::Io(_)));
    }
    std::assert_matches!(spool.set_front_aside().await, Err(SpoolError::Io(_)));

    tokio::fs::remove_dir_all(&segment).await.unwrap();
    tokio::fs::write(&segment, good).await.unwrap();
    assert_reads(&mut spool, 3..9, "again").await;
    assert_drained(&mut spool, "again").await;
}

/// A queue that will not open is an error, and nothing in it moves, its read
/// position included.
#[tokio::test]
async fn hold_moves_nothing_when_the_queue_will_not_open() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("closed");
    let mut spool = filled(&path, 3).await;
    assert_reads(&mut spool, 0..2, "before").await;
    spool.sync().await.unwrap();
    drop(spool);
    let stray = path.join("foo.q");
    tokio::fs::write(&stray, b"x").await.unwrap();
    std::assert_matches!(
        Spool::open(holding(&path)).await,
        Err(SpoolError::Open { message, .. }) if message.contains("foo.q")
    );
    assert_eq!(copies(&path), Vec::<PathBuf>::new());
    remove(&stray);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, [2], "opened").await;
    assert_drained(&mut spool, "opened").await;
}

/// Random damage to one segment: records come back whole and in order, and
/// each one still on disk is delivered or in a kept file.
#[tokio::test]
async fn random_damage_under_hold_loses_no_sound_record() {
    let mut next = yaque::test_rng();
    let mut below = move |n: usize| usize::try_from(next() % n as u64).unwrap();
    let holds = |hay: &[u8], needle: &[u8]| hay.windows(needle.len()).any(|w| w == needle);
    let mut asides = 0;
    for round in 0..300 {
        let dir = tempdir().unwrap();
        let path = dir.path().join("random");
        let config = holding(&path).segment_bytes(200);
        let mut spool = Spool::open(config.clone()).await.unwrap();
        let records: Vec<Vec<u8>> = (0..20)
            .map(|i| format!("<{i}:{}>", "x".repeat(below(60))).into_bytes())
            .collect();
        for record in &records {
            spool.push(record).await.unwrap();
        }
        let count = segments(&path).len();
        let bad = below(count);
        let segment = path.join(format!("{bad}.q"));
        let at = below(bytes_of(&segment).len());
        if bad + 1 < count && below(4) == 0 {
            cut(&segment, at);
        } else {
            flip(&segment, at, u8::try_from(1 + below(255)).unwrap());
        }
        let on_disk: Vec<Vec<u8>> = segments(&path).iter().map(|file| bytes_of(file)).collect();
        if below(2) == 0 {
            drop(spool);
            spool = Spool::open(config).await.unwrap();
        }

        let mut read = Vec::new();
        for _ in 0..100 {
            match spool.pop_front().await {
                Ok(Some(record)) => read.push(record),
                Ok(None) => break,
                Err(e) => {
                    let aside = spool.set_front_aside().await.unwrap();
                    assert!(aside.is_some(), "round {round}: {e} moved nothing");
                    asides += 1;
                }
            }
        }
        assert_eq!(spool.pop_front().await.unwrap(), None, "round {round}");
        let mut left = records.iter();
        for record in &read {
            assert!(
                left.any(|r| r == record),
                "round {round}: {record:?} was never pushed, or came out of order"
            );
        }
        let kept: Vec<Vec<u8>> = copies(&path).iter().map(|file| bytes_of(file)).collect();
        for record in &records {
            assert!(
                read.contains(record)
                    || !on_disk.iter().any(|file| holds(file, record))
                    || kept.iter().any(|file| holds(file, record)),
                "round {round}: {record:?} is neither read nor kept"
            );
        }
    }
    assert!(asides > 50, "the damage was met {asides} times");
}
