// Project:   scalo
// File:      tests/spool_crash.rs
// Purpose:   A record a spool acknowledged survives the process being killed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A record `Spool::push` acknowledged is still there after the process is
//! killed with SIGKILL, with no drop, no flush and no clean shutdown.
//!
//! The test binary re-runs itself as the writer: a test finding [`WRITER`] in
//! its environment pushes records to the spool at that path and prints each
//! sequence number once its push has returned. The test reads the numbers,
//! kills the writer part way, reopens the spool and reads the records back.
//!
//! This covers a process kill. A power loss is what `Spool::sync` and
//! `sync_on_push` are for, and no test can cut the power.

#![cfg(all(feature = "spool", unix))]

use std::io::{BufRead as _, BufReader, Write as _};
use std::process::{Command, Stdio};

use scalo::spool::{Spool, SpoolConfig};

/// The spool path, set only in the re-run.
const WRITER: &str = "SPOOL_CRASH_WRITER";

/// Set in the re-run to push with `sync_on_push`.
const WRITER_SYNC: &str = "SPOOL_CRASH_WRITER_SYNC";

/// Pushes the test waits to see acknowledged before it kills the writer.
const ACKED: usize = 300;

/// The writer stops by itself here, so a test that fails to kill it ends.
const WRITER_LIMIT: usize = 100_000;

const TEST: &str = "acknowledged_records_survive_a_killed_process";

fn record(seq: usize) -> Vec<u8> {
    format!("record-{seq}").into_bytes()
}

/// In the re-run, push records and print each sequence number after its push
/// returns, then return true. Anywhere else, do nothing.
fn ran_as_writer() -> bool {
    let Ok(path) = std::env::var(WRITER) else {
        return false;
    };
    let sync = std::env::var_os(WRITER_SYNC).is_some();
    #[cfg(feature = "transport")]
    let forwards = std::env::var_os(forward::WRITER).is_some();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        #[cfg(feature = "transport")]
        if forwards {
            return forward::write(&path).await;
        }
        let mut spool = Spool::open(SpoolConfig::new(path).sync_on_push(sync))
            .await
            .expect("open the spool");
        let mut out = std::io::stdout().lock();
        for seq in 0..WRITER_LIMIT {
            spool.push(&record(seq)).await.expect("push");
            writeln!(out, "{seq}").expect("report the push");
            out.flush().expect("flush the report");
        }
    });
    true
}

/// Run the writer until `ACKED` pushes are acknowledged, kill it, and return
/// how many it reported.
fn run_and_kill_writer(path: &std::path::Path, env: &[&str]) -> usize {
    let mut writer = Command::new(std::env::current_exe().expect("test binary"));
    writer
        .args(["--exact", TEST, "--nocapture"])
        .env(WRITER, path)
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    for name in env {
        writer.env(name, "1");
    }
    let mut child = writer.spawn().expect("spawn the writer");
    let stdout = child.stdout.take().expect("the writer's stdout");

    // The test harness prints its own lines too, so only a bare number counts.
    let mut acked = 0;
    for line in BufReader::new(stdout).lines() {
        if line.expect("read the writer").parse::<usize>().is_ok() {
            acked += 1;
        }
        if acked == ACKED {
            break;
        }
    }
    child.kill().expect("SIGKILL the writer");
    child.wait().expect("reap the writer");
    acked
}

#[test]
fn acknowledged_records_survive_a_killed_process() {
    if ran_as_writer() {
        return;
    }
    for sync in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("spool");
        let env: &[&str] = if sync { &[WRITER_SYNC] } else { &[] };
        let acked = run_and_kill_writer(&path, env);
        assert_eq!(acked, ACKED, "sync_on_push {sync}: the writer ended early");

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        runtime.block_on(async {
            let mut spool = Spool::open(SpoolConfig::new(&path))
                .await
                .expect("a killed writer's spool opens");
            let mut recovered = Vec::new();
            while let Some(data) = spool.pop_front().await.expect("pop") {
                recovered.push(data);
            }
            assert!(
                recovered.len() >= acked,
                "sync_on_push {sync}: {} of {acked} acknowledged records survived",
                recovered.len()
            );
            for (seq, data) in recovered.iter().enumerate() {
                assert_eq!(data, &record(seq), "sync_on_push {sync}: record {seq}");
            }
        });
    }
}

/// Records `StoreForward::store` answered for are sent after the process is
/// killed between the sync and the send.
#[cfg(feature = "transport")]
mod forward {
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use scalo::spool::{StoreForward, StoreForwardConfig};
    use scalo::transport::{
        DeliveryGuarantee, PayloadFormat, Record, RecordMeta, SendResult, SinkConfirmation,
        TransportBase, TransportResult, TransportSender,
    };

    use super::*;

    /// Set in the re-run to store through a `StoreForward`.
    pub(super) const WRITER: &str = "SPOOL_CRASH_WRITER_FORWARD";

    /// Takes nothing, or keeps every payload.
    struct FarEnd(Option<Mutex<Vec<Bytes>>>);

    impl TransportBase for FarEnd {
        fn close(&self) -> impl Future<Output = TransportResult<()>> + Send {
            std::future::ready(Ok(()))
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

    impl TransportSender for FarEnd {
        fn send(&self, _: &str, payload: Bytes) -> impl Future<Output = SendResult> + Send {
            std::future::ready(match &self.0 {
                None => SendResult::Backpressured,
                Some(stored) => {
                    stored.lock().expect("not poisoned").push(payload);
                    SendResult::Ok
                }
            })
        }

        fn confirms_delivery(&self) -> SinkConfirmation {
            SinkConfirmation::Remote
        }
    }

    /// Stores records one call at a time with the link down, printing each
    /// sequence number once it is answered.
    pub(super) async fn write(path: &str) {
        let config = StoreForwardConfig::new(path);
        let relay = StoreForward::open(&config, Arc::new(FarEnd(None)))
            .await
            .expect("open the queue");
        for seq in 0..WRITER_LIMIT {
            let sent = Record {
                payload: record(seq).into(),
                key: None,
                headers: Vec::new(),
                metadata: RecordMeta {
                    timestamp_ms: None,
                    format: PayloadFormat::Auto,
                },
            };
            relay.store(&[sent]).await.expect("store");
            let mut out = std::io::stdout().lock();
            writeln!(out, "{seq}").expect("report the store");
            out.flush().expect("flush the report");
        }
    }

    async fn sent_after_restart(path: &Path, acked: usize) -> Vec<Bytes> {
        let far = Arc::new(FarEnd(Some(Mutex::default())));
        let relay = StoreForward::open(&StoreForwardConfig::new(path), Arc::clone(&far))
            .await
            .expect("a killed relay's queue opens");
        let kept = far.0.as_ref().expect("up");
        let stored = || kept.lock().expect("not poisoned").clone();
        for _ in 0..2_000 {
            if stored().len() >= acked {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        relay.close().await.expect("close");
        stored()
    }

    #[test]
    fn answered_records_are_sent_after_a_kill() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("relay");
        let acked = run_and_kill_writer(&path, &[WRITER]);
        assert_eq!(acked, ACKED, "the writer ended early");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let sent = runtime.block_on(sent_after_restart(&path, acked));
        assert!(sent.len() >= acked, "{} of {acked} were sent", sent.len());
        for (seq, payload) in sent.iter().enumerate() {
            assert_eq!(payload, &record(seq), "record {seq}");
        }
    }
}
