// Project:   scalo
// File:      src/spool/hold_tests.rs
// Purpose:   Tests of the Hold policy and set_front_aside
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::{Path, PathBuf};

use super::*;
use crate::spool::kept::fault::{self, Fault};
use tempfile::tempdir;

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
    let stored = std::fs::read(&segment).unwrap();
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
        assert_eq!(std::fs::read(&kept[0]).unwrap(), entry, "{what}");
    } else {
        assert_held(&mut spool, what).await;
        assert!(copies(&path).is_empty(), "{what}: a read keeps nothing");
        let aside = spool.set_front_aside().await.unwrap().unwrap();
        assert_eq!(copies(&path), std::slice::from_ref(&aside.path), "{what}");
        let name = aside.path.file_name().unwrap().to_string_lossy();
        assert_eq!(name, format!("0-{}.entry", bad * ENTRY), "{what}");
        assert_eq!(std::fs::read(&aside.path).unwrap(), entry[4..], "{what}");
        assert_eq!(aside.stored_bytes, ENTRY as u64 - 4, "{what}");
        assert!(!aside.whole_segment, "{what}");
        assert_eq!(spool.len(), count - bad - 1, "{what}");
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
}

/// What hides the second record of a segment of three.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Hidden {
    /// Its length fails the parity check.
    Length,
    /// The segment ends this many bytes into it.
    Torn(usize),
    /// Its length can't be read.
    LengthUnread,
    /// Its body can't be read.
    BodyUnread,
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
    match hide {
        Hidden::Length => flip(&segment, ENTRY, 0x04),
        Hidden::Torn(bytes) => cut(&segment, ENTRY + bytes),
        Hidden::LengthUnread | Hidden::BodyUnread => {}
    }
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
        Hidden::LengthUnread => receiver.break_reads(at..at + 4),
        Hidden::BodyUnread => receiver.break_reads(2 * at - 1..2 * at),
        Hidden::Length | Hidden::Torn(_) => {}
    }
    assert_reads(&mut spool, [bad * 3], what).await;
    assert_held(&mut spool, what).await;

    fault::set(if links { Fault::None } else { Fault::NoLinks });
    let aside = spool.set_front_aside().await.unwrap().unwrap();
    fault::set(Fault::None);
    assert_eq!(copies(&path), std::slice::from_ref(&aside.path), "{what}");
    assert_eq!(aside.path.file_name(), segment.file_name(), "{what}");
    let whole = !links || hide != Hidden::BodyUnread;
    assert_eq!(aside.whole_segment, whole, "{what}");
    if whole {
        let kept = std::fs::metadata(&aside.path).unwrap().len();
        assert_eq!(aside.stored_bytes, kept - at, "{what}");
        assert!(!segment.exists(), "{what}: the queue has left it");
    } else {
        assert_eq!(aside.stored_bytes, at - 4, "{what}");
        assert_reads(&mut spool, [bad * 3 + 2], what).await;
    }
    assert_eq!(spool.len(), 6 - bad * 3, "{what}");
    // A segment cut short under an open queue was counted at its full length.
    if reopen || !matches!(hide, Hidden::Torn(_)) {
        let on_disk: u64 = segments(&path)
            .iter()
            .map(|file| std::fs::metadata(file).unwrap().len())
            .sum();
        let counted = live(&mut spool.queue).unwrap().sender.disk_bytes();
        assert_eq!(counted, on_disk, "{what}: the copy is not the queue's");
    }

    drop(spool);
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, bad * 3 + 3..9, what).await;
    assert_drained(&mut spool, what).await;
}

/// A copy that can't be made, or a read position that can't be saved, leaves
/// the record at the front and no copy. The next try moves it.
#[tokio::test]
async fn a_failed_set_aside_moves_nothing() {
    for hide in [None, Some(Hidden::Length), Some(Hidden::BodyUnread)] {
        for (full, links) in [(true, true), (false, true), (false, false)] {
            let what = format!("{hide:?}, full {full}, links {links}");
            let dir = tempdir().unwrap();
            let path = dir.path().join("failing");
            let mut spool = filled(&path, 9).await;
            let last = ENTRY as u64 - 1;
            match hide {
                None => flip(&path.join("0.q"), ENTRY - 1, 0xFF),
                Some(Hidden::Length) => flip(&path.join("0.q"), 0, 0x04),
                Some(_) => {
                    let receiver = &mut live(&mut spool.queue).unwrap().receiver;
                    receiver.break_reads(last..last + 1);
                }
            }
            assert_held(&mut spool, &what).await;
            let position = path.join(yaque::RECV_METADATA);
            if !full {
                // A rename onto a directory fails.
                let _ = std::fs::remove_file(&position);
                std::fs::create_dir(&position).unwrap();
            }
            fault::set(match (full, links) {
                (true, _) => Fault::Full,
                (_, true) => Fault::None,
                (_, false) => Fault::NoLinks,
            });
            let failed = spool.set_front_aside().await;
            fault::set(Fault::None);
            std::assert_matches!(failed, Err(SpoolError::Io(_)), "{what}");
            assert!(copies(&path).is_empty(), "{what}: no copy is left");
            assert_eq!(spool.len(), 9, "{what}");
            assert_held(&mut spool, &what).await;

            if !full {
                std::fs::remove_dir(&position).unwrap();
            }
            let aside = spool.set_front_aside().await.unwrap().unwrap();
            assert_eq!(copies(&path), [aside.path], "{what}");
            let next = if aside.whole_segment { 3 } else { 1 };
            assert_reads(&mut spool, next..9, &what).await;
            assert_drained(&mut spool, &what).await;
        }
    }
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
}

/// A queue that will not open is an error, and nothing in it moves.
#[tokio::test]
async fn hold_moves_nothing_when_the_queue_will_not_open() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("closed");
    drop(filled(&path, 1).await);
    let stray = path.join("foo.q");
    std::fs::write(&stray, b"x").unwrap();
    std::assert_matches!(
        Spool::open(holding(&path)).await,
        Err(SpoolError::Open { message, .. }) if message.contains("foo.q")
    );
    assert_eq!(copies(&path), Vec::<PathBuf>::new());
    std::fs::remove_file(stray).unwrap();
    let mut spool = Spool::open(holding(&path)).await.unwrap();
    assert_reads(&mut spool, [0], "opened").await;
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
        let len = usize::try_from(std::fs::metadata(&segment).unwrap().len()).unwrap();
        let at = below(len);
        if bad + 1 < count && below(4) == 0 {
            cut(&segment, at);
        } else {
            flip(&segment, at, u8::try_from(1 + below(255)).unwrap());
        }
        let on_disk: Vec<Vec<u8>> = segments(&path)
            .iter()
            .map(|file| std::fs::read(file).unwrap())
            .collect();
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
        let kept: Vec<Vec<u8>> = copies(&path)
            .iter()
            .map(|file| std::fs::read(file).unwrap())
            .collect();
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
