// Project:   scalo
// File:      src/transport/otlp/files.rs
// Purpose:   The credential files an OTLP client is built from, read again on a change
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::PathBuf;
use std::time::Duration;

use sha2::{Digest as _, Sha256};
use tokio::time::Instant;

/// When the files behind a client are read for a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Check {
    /// Once an interval, at a send.
    Due,
    /// Now, because the collector turned the credential down.
    Now,
}

/// The files a client or a receiver's tokens are built from. They are polled at
/// a send or a request, so a rotated Kubernetes secret is seen and nothing runs
/// in between.
#[derive(Debug)]
pub(super) struct Files {
    paths: Vec<PathBuf>,
    /// 0 reads them on [`Check::Now`] alone.
    interval: Duration,
    /// Held through a check, so concurrent sends make one.
    seen: tokio::sync::Mutex<Seen>,
}

#[derive(Debug)]
struct Seen {
    digest: [u8; 32],
    checked: Instant,
}

impl Files {
    /// The files as they are now. Call it before the client is built from
    /// them, so a change during the build is seen by the next check.
    pub(super) fn new(paths: Vec<PathBuf>, interval: Duration) -> Self {
        let digest = digest(&paths);
        Self {
            paths,
            interval,
            seen: tokio::sync::Mutex::new(Seen {
                digest,
                checked: Instant::now(),
            }),
        }
    }

    /// Run `rebuild` off the runtime's workers when a file changed since the
    /// client was last built. `true` when a new client went in.
    ///
    /// A failed rebuild is logged once for each change and the client stays as
    /// it was. A check cut short is made again.
    pub(super) async fn check(
        &self,
        when: Check,
        rebuild: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> bool {
        if self.paths.is_empty() {
            return false;
        }
        // Another send is checking: this one goes out on the client there is.
        let Ok(mut seen) = self.seen.try_lock() else {
            return false;
        };
        let is_due = !self.interval.is_zero() && seen.checked.elapsed() >= self.interval;
        if when == Check::Due && !is_due {
            return false;
        }
        let paths = self.paths.clone();
        let before = seen.digest;
        let checked = tokio::task::spawn_blocking(move || {
            let now = digest(&paths);
            (now, (now != before).then(rebuild))
        })
        .await;
        seen.checked = Instant::now();
        let Ok((now, outcome)) = checked else {
            return false;
        };
        seen.digest = now;
        match outcome {
            None => false,
            Some(Ok(())) => {
                tracing::info!("OTLP credential files changed and were read again");
                true
            }
            Some(Err(error)) => {
                tracing::warn!(
                    error,
                    "OTLP credential files changed but can't be used; the last ones stay in use"
                );
                false
            }
        }
    }
}

/// One digest over every file, a missing or unreadable one included.
fn digest(paths: &[PathBuf]) -> [u8; 32] {
    let mut all = Sha256::new();
    for path in paths {
        match std::fs::read(path).map(zeroize::Zeroizing::new) {
            Ok(bytes) => all.update(Sha256::digest(&*bytes)),
            Err(_) => all.update(b"unreadable"),
        }
    }
    all.finalize().into()
}
