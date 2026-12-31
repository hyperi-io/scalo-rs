// Project:   scalo
// File:      crates/scalo/src/sub/dlq/file.rs
// Purpose:   File-based DLQ backend using AsyncNdjsonWriter
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! File-based DLQ backend.
//!
//! Writes failed messages as NDJSON to a rotating file via
//! [`AsyncNdjsonWriter`]. The async wrapper runs the sync rotate-and-write
//! on `tokio::task::spawn_blocking` so the runtime thread is never
//! stalled.
//!
//! ## File Layout
//!
//! ```text
//! /var/spool/scalo/dlq/loader/
//! |-- dlq.ndjson              # Current file
//! |-- dlq.ndjson.20260302T140000     # Rotated, local time of the rotation
//! `-- dlq.ndjson.20260302T080000.gz  # Compressed, past the six newest
//! ```

use tracing::{debug, warn};

use crate::io::AsyncNdjsonWriter;
use crate::io::Limit;
use crate::io::NdjsonWriter;

use super::config::FileDlqConfig;
use super::entry::DlqEntry;
use super::error::DlqError;

/// File backend -- internal variant carried by [`super::DlqBackend::File`].
pub struct FileDlqInner {
    writer: AsyncNdjsonWriter,
    service_name: String,
    /// The size the live file rolls at.
    max_bytes: Option<u64>,
    /// Entries the last `send_batch` wrote before it failed.
    written_before_failure: usize,
}

impl std::fmt::Debug for FileDlqInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileDlqInner")
            .field("service_name", &self.service_name)
            .field("output_path", &self.writer.output_path())
            .field("lines_written", &self.writer.lines_written())
            .field("write_errors", &self.writer.write_errors())
            .finish_non_exhaustive()
    }
}

impl FileDlqInner {
    /// Create the file backend. Creates the output directory if needed.
    ///
    /// # Errors
    ///
    /// Returns an error if the output directory cannot be created.
    pub fn new(config: &FileDlqConfig, service_name: &str) -> Result<Self, DlqError> {
        Self::build(config, service_name, |_| Ok(()))
    }

    /// As [`new`](Self::new), and also an error when the live file won't open,
    /// which `new` leaves to the first write.
    pub(crate) fn opened(config: &FileDlqConfig, service_name: &str) -> Result<Self, DlqError> {
        Self::build(config, service_name, NdjsonWriter::ensure_open)
    }

    fn build(
        config: &FileDlqConfig,
        service_name: &str,
        check: impl FnOnce(&NdjsonWriter) -> std::io::Result<()>,
    ) -> Result<Self, DlqError> {
        let writer_config = config.to_writer_config();
        // Other services can share the folder above, so the DLQ's own mode isn't its.
        let above = config.path.parent().map_or(Ok(()), std::fs::create_dir_all);
        let writer = above
            .and_then(|()| NdjsonWriter::new(&writer_config, service_name, "dlq.ndjson", "dlq"))
            .and_then(|writer| check(&writer).map(|()| writer))
            .map_err(|e| {
                DlqError::File(format!(
                    "failed to open the DLQ file of {service_name} under {}: {e}",
                    config.path.display()
                ))
            })?;

        Ok(Self {
            writer: AsyncNdjsonWriter::new(writer.on_delete(count_deleted)),
            service_name: service_name.to_string(),
            max_bytes: writer_config.write.rotates_at(),
            written_before_failure: 0,
        })
    }

    /// Send a batch of entries. Serialises each entry to NDJSON, then
    /// hands the buffer to the async writer (which moves the sync I/O
    /// to a blocking thread via `spawn_blocking`).
    ///
    /// The batch lands whole or not at all, unless it is over the size the file
    /// rolls at. It then goes in several writes, and an `Err` leaves the entries
    /// of the earlier ones in the file.
    pub async fn send_batch(&mut self, batch: &[DlqEntry]) -> Result<(), DlqError> {
        if batch.is_empty() {
            return Ok(());
        }

        let buf = DlqEntry::ndjson(batch)
            .map_err(|e| DlqError::Serialization(format!("DLQ serialise: {e}")))?;

        self.written_before_failure = 0;
        let max = self.max_bytes.unwrap_or(u64::MAX);
        let mut written = 0;
        for (part, lines) in parts(buf, max) {
            if let Err(e) = self.writer.write_buf(part, lines as u64).await {
                self.written_before_failure = written;
                return Err(DlqError::File(format!("DLQ write_buf: {e}")));
            }
            written += lines;
        }

        #[cfg(feature = "metrics")]
        {
            metrics::counter!("dlq_entries_total").increment(batch.len() as u64);
            metrics::gauge!("dlq_entries_written").set(self.writer.lines_written() as f64);
        }

        debug!(
            service = %self.service_name,
            count = batch.len(),
            "DLQ batch written to file"
        );

        Ok(())
    }

    /// Entries the last failed `send_batch` left in the file.
    pub(crate) fn written_before_failure(&self) -> usize {
        self.written_before_failure
    }

    /// Sync the DLQ file's data to disk when `durable` is set. See
    /// [`crate::io::NdjsonWriter::flush`].
    ///
    /// # Errors
    ///
    /// Returns `DlqError::File` if the underlying writer reports an
    /// I/O error.
    pub async fn flush_durable(&mut self) -> Result<(), DlqError> {
        self.writer
            .flush()
            .await
            .map_err(|e| DlqError::File(format!("DLQ file flush: {e}")))
    }

    /// Number of entries successfully written.
    #[must_use]
    pub fn entries_written(&self) -> u64 {
        self.writer.lines_written()
    }

    /// Number of write errors.
    #[must_use]
    pub fn write_errors(&self) -> u64 {
        self.writer.write_errors()
    }
}

/// Dead letters a rotated file took with it. Age is a retention the operator
/// expects, and the other two mean more came than there was room for.
fn count_deleted(entries: u64, by: Limit) {
    let limit = by.as_str();
    if by == Limit::Age {
        debug!(entries, limit, "old dead letters deleted");
    } else {
        warn!(
            entries,
            limit, "dead letters deleted to keep the DLQ files within their limit"
        );
    }
    #[cfg(feature = "metrics")]
    metrics::counter!("dlq_entries_deleted_total", "limit" => limit).increment(entries);
}

/// `lines` in runs of at most `max` bytes, each with its line count. A line over
/// `max` is a run of its own.
fn parts(lines: Vec<u8>, max: u64) -> Vec<(Vec<u8>, usize)> {
    let fits = |len: usize| u64::try_from(len).is_ok_and(|len| len <= max);
    let mut parts: Vec<(Vec<u8>, usize)> = Vec::new();
    if fits(lines.len()) {
        let count = lines.split_inclusive(|&byte| byte == b'\n').count();
        return vec![(lines, count)];
    }
    for line in lines.split_inclusive(|&byte| byte == b'\n') {
        match parts.last_mut() {
            Some((part, count)) if fits(part.len() + line.len()) => {
                part.extend_from_slice(line);
                *count += 1;
            }
            _ => parts.push((line.to_vec(), 1)),
        }
    }
    parts
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dlq::config::RotationPeriod;
    use crate::dlq::entry::DlqSource;

    fn cfg(dir: &std::path::Path) -> FileDlqConfig {
        FileDlqConfig {
            enabled: true,
            path: dir.to_path_buf(),
            rotation: RotationPeriod::Daily,
            max_age_days: Some(1),
            compress_rotated: crate::compression::Compression::NONE,
            ..FileDlqConfig::default()
        }
    }

    #[tokio::test]
    async fn send_batch_writes_to_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut backend = FileDlqInner::new(&cfg(dir.path()), "svc").expect("create");

        let entries = vec![
            DlqEntry::new("svc", "parse_error", b"a".to_vec())
                .with_destination("acme.auth")
                .with_source(DlqSource::kafka("events", 1, 42)),
            DlqEntry::new("svc", "parse_error", b"b".to_vec()),
        ];

        backend.send_batch(&entries).await.expect("send");
        assert_eq!(backend.entries_written(), 2);

        let body = std::fs::read_to_string(dir.path().join("svc/dlq.ndjson")).expect("read");
        let lines: Vec<&str> = body.trim().lines().collect();
        assert_eq!(lines.len(), 2);
        let parsed: DlqEntry = serde_json::from_str(lines[0]).expect("parse");
        assert_eq!(parsed.reason, "parse_error");
    }

    /// The file holds each entry as its JSON followed by one newline.
    #[tokio::test]
    async fn send_batch_writes_one_json_line_per_entry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut backend = FileDlqInner::new(&cfg(dir.path()), "lines").expect("create");
        let entries = [
            DlqEntry::new("svc", "parse_error", b"a".to_vec()),
            DlqEntry::new("svc", "too_large", b"b\n".to_vec()),
        ];
        backend.send_batch(&entries).await.expect("send");
        let mut expected = Vec::new();
        for entry in &entries {
            expected.extend(serde_json::to_vec(entry).expect("serialise"));
            expected.push(b'\n');
        }
        let written = std::fs::read(dir.path().join("lines/dlq.ndjson")).expect("read");
        assert_eq!(written, expected);
    }

    /// A batch over the size the file rolls at goes in several writes, so no
    /// file passes it but one that holds a single larger entry.
    #[tokio::test]
    async fn a_batch_over_the_file_size_rolls_between_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let small = |i: u8| DlqEntry::new("svc", "refused", vec![b'a' + i; 100]);
        let line = DlqEntry::ndjson(&[small(0)]).expect("serialise").len() as u64;
        let config = FileDlqConfig {
            write: crate::io::FileWriteOptions {
                max_bytes: Some(line * 3 + line / 2),
                ..Default::default()
            },
            ..cfg(dir.path())
        };
        let mut backend = FileDlqInner::new(&config, "roll").expect("create");
        let mut batch: Vec<DlqEntry> = (0..7).map(small).collect();
        batch.push(DlqEntry::new("svc", "refused", vec![b'z'; 2_000]));
        backend.send_batch(&batch).await.expect("send");
        assert_eq!(backend.entries_written(), 8);

        let mut lines_in_each: Vec<usize> = std::fs::read_dir(dir.path().join("roll"))
            .expect("list")
            .map(|file| std::fs::read(file.expect("file").path()).expect("read"))
            .map(|body| body.split_inclusive(|&byte| byte == b'\n').count())
            .collect();
        lines_in_each.sort_unstable();
        assert_eq!(lines_in_each, [1, 1, 3, 3]);
    }

    /// Dead letters are readable by their own user alone unless a mode is set.
    #[cfg(unix)]
    #[tokio::test]
    async fn the_files_are_private_unless_a_mode_is_set() {
        use std::os::unix::fs::PermissionsExt as _;

        use crate::io::{FileMode, FileWriteOptions};

        let shared = FileWriteOptions {
            file_mode: FileMode::new(0o640).ok(),
            dir_mode: FileMode::new(0o750).ok(),
            ..FileWriteOptions::default()
        };
        for (write, want) in [
            (FileWriteOptions::default(), (0o700, 0o600)),
            (shared, (0o750, 0o640)),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let config = FileDlqConfig {
                write,
                ..cfg(&dir.path().join("spool/dlq"))
            };
            let mut backend = FileDlqInner::new(&config, "svc").expect("create");
            let entry = DlqEntry::new("svc", "refused", b"a".to_vec());
            backend.send_batch(&[entry]).await.expect("send");
            let mode = |path: &str| {
                let meta = std::fs::metadata(dir.path().join(path)).expect("stat");
                meta.permissions().mode() & 0o777
            };
            std::fs::create_dir(dir.path().join("plain")).expect("create");
            let shared = mode("plain");
            assert_eq!(mode("spool"), shared, "the folder above has the umask's");
            // The umask holds back what it does for any other folder.
            let (folder, file) = (want.0 & shared, want.1 & shared);
            assert_eq!(mode("spool/dlq"), folder);
            assert_eq!(
                (mode("spool/dlq/svc"), mode("spool/dlq/svc/dlq.ndjson")),
                (folder, file)
            );
        }
    }

    /// Past the limit the oldest go, and each one is counted.
    #[cfg(feature = "metrics")]
    #[test]
    fn dead_letters_deleted_for_room_are_counted() {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _local = metrics::set_default_local_recorder(&recorder);
        let dir = tempfile::tempdir().expect("tempdir");
        let config = FileDlqConfig {
            write: crate::io::FileWriteOptions {
                max_total_bytes: Some(20_000),
                ..Default::default()
            },
            ..cfg(dir.path())
        };
        // The writer itself, so the count is made on this thread.
        let backend = FileDlqInner::new(&config, "svc").expect("create");
        let writer = backend.writer.shared();
        let entry = |n: u8| DlqEntry::new("svc", "refused", vec![n; 100]);
        for n in 0..200 {
            let line = DlqEntry::ndjson(&[entry(n)]).expect("serialise");
            writer.write_buf(&line, 1).expect("write");
        }
        let kept: usize = std::fs::read_dir(dir.path().join("svc"))
            .expect("list")
            .map(|file| std::fs::read(file.expect("file").path()).expect("read"))
            .map(|body| body.split_inclusive(|&byte| byte == b'\n').count())
            .sum();
        let deleted: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| key.key().name() == "dlq_entries_deleted_total")
            .map(|(key, _, _, value)| {
                let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
                assert_eq!(labels, [("limit", "size")]);
                match value {
                    DebugValue::Counter(count) => count,
                    other => panic!("not a counter: {other:?}"),
                }
            })
            .sum();
        assert!(deleted > 0 && kept > 0, "{deleted} deleted, {kept} kept");
        assert_eq!(deleted + kept as u64, 200);
    }

    #[tokio::test]
    async fn send_batch_empty_is_noop() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut backend = FileDlqInner::new(&cfg(dir.path()), "empty").expect("create");
        backend.send_batch(&[]).await.expect("empty");
        assert_eq!(backend.entries_written(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn file_backend_does_not_block_runtime() {
        // Concurrent backends + ticker on the same runtime -- ticker must
        // keep firing while writes are happening.
        let dir = tempfile::tempdir().expect("tempdir");
        let ticks = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let tc = ticks.clone();
        let ticker = tokio::spawn(async move {
            let mut t = tokio::time::interval(std::time::Duration::from_millis(2));
            t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            t.tick().await;
            for _ in 0..15 {
                t.tick().await;
                tc.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        });

        let mut backend = FileDlqInner::new(&cfg(dir.path()), "nb").expect("create");
        for _ in 0..30 {
            let batch: Vec<DlqEntry> = (0..10)
                .map(|i| DlqEntry::new("nb", "err", vec![i]))
                .collect();
            backend.send_batch(&batch).await.expect("send");
        }
        ticker.await.expect("ticker");
        let t = ticks.load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            t >= 8,
            "ticker fired only {t} times -- file backend starved runtime",
        );
    }
}
