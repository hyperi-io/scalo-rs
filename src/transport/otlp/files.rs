// Project:   scalo
// File:      src/transport/otlp/files.rs
// Purpose:   The credential files an OTLP client is built from, read again on a change
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::PathBuf;
use std::sync::Arc;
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
    /// Held through a check, by the job that makes it, so there is one at a time
    /// even when the send that asked for it is gone.
    seen: Arc<tokio::sync::Mutex<Seen>>,
}

#[derive(Debug)]
struct Seen {
    /// Of the files the client in use was built from.
    digest: [u8; 32],
    /// Of the files that last failed to build one, so each is logged once.
    failed: Option<[u8; 32]>,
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
            seen: Arc::new(tokio::sync::Mutex::new(Seen {
                digest,
                failed: None,
                checked: Instant::now(),
            })),
        }
    }

    /// Run `rebuild` off the runtime's workers when a file changed since the
    /// client was last built. `true` when a new client went in.
    ///
    /// A failed rebuild leaves the client as it was, is logged once for each
    /// change, and is tried again at every check. A caller that goes away
    /// doesn't stop a check, and a file that never answers holds up one caller.
    pub(super) async fn check(
        &self,
        when: Check,
        rebuild: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> bool {
        if self.paths.is_empty() {
            return false;
        }
        let seen = Arc::clone(&self.seen);
        let mut seen = match when {
            // Another send is checking: this one goes out on the client there is.
            Check::Due => match seen.try_lock_owned() {
                Ok(seen) => seen,
                Err(_) => return false,
            },
            Check::Now => seen.lock_owned().await,
        };
        let is_due = !self.interval.is_zero() && seen.checked.elapsed() >= self.interval;
        if when == Check::Due && !is_due {
            return false;
        }
        let paths = self.paths.clone();
        let job = move || {
            let now = digest(&paths);
            seen.checked = Instant::now();
            if now == seen.digest {
                seen.failed = None;
                return false;
            }
            match rebuild() {
                Ok(()) => {
                    // Files that changed again under the rebuild are read at
                    // the next check.
                    if digest(&paths) == now {
                        seen.digest = now;
                    }
                    seen.failed = None;
                    tracing::info!("OTLP credential files changed and were read again");
                    true
                }
                Err(error) => {
                    if seen.failed != Some(now) {
                        tracing::warn!(
                            error,
                            "OTLP credential files changed but can't be used; the last ones stay in use"
                        );
                    }
                    seen.failed = Some(now);
                    false
                }
            }
        };
        tokio::task::spawn_blocking(job).await.unwrap_or(false)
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
