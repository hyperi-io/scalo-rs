// Project:   scalo
// File:      src/transport/otlp/files.rs
// Purpose:   The credential files an OTLP client is built from, read again on a change
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::path::{Path, PathBuf};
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

/// Reads a header file.
pub(super) type HeaderReader = Arc<dyn Fn(&Path) -> std::io::Result<String> + Send + Sync>;

/// A file to watch, and the app's own reader for it if it has one. That one can
/// refuse a file, or give another text, with not a byte of it changed.
#[derive(Clone)]
pub(super) struct Watched {
    path: PathBuf,
    read: Option<HeaderReader>,
}

impl Watched {
    pub(super) fn with(path: PathBuf, read: HeaderReader) -> Self {
        let read = Some(read);
        Self { path, read }
    }

    fn digest(&self) -> Option<[u8; 32]> {
        let bytes = match &self.read {
            Some(read) => read(&self.path).map(String::into_bytes),
            None => std::fs::read(&self.path),
        };
        let bytes = bytes.map(zeroize::Zeroizing::new).ok()?;
        Some(Sha256::digest(&*bytes).into())
    }
}

impl From<PathBuf> for Watched {
    fn from(path: PathBuf) -> Self {
        Self { path, read: None }
    }
}

impl std::fmt::Debug for Watched {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.path.fmt(f)
    }
}

/// The files a client or a receiver's tokens are built from. They are polled at
/// a send or a request, so a rotated Kubernetes secret is seen and nothing runs
/// in between.
#[derive(Debug)]
pub(super) struct Files {
    watched: Vec<Watched>,
    /// 0 reads them on [`Check::Now`] alone.
    interval: Duration,
    /// Held through a check, by the job that makes it, so there is one at a time
    /// even when the send that asked for it is gone.
    seen: Arc<tokio::sync::Mutex<Seen>>,
}

#[derive(Debug)]
struct Seen {
    /// Of the files the client in use was built from, `None` when that isn't
    /// known, so the next check builds it again.
    digest: Option<[u8; 32]>,
    /// Of the files that last failed to build one, so each is logged once.
    failed: Option<[u8; 32]>,
    checked: Instant,
}

impl Files {
    /// The longest a send or a request waits for a check. One on a mount that
    /// hangs goes on without it.
    pub(super) const LONGEST_WAIT: Duration = Duration::from_secs(5);

    /// The files as they are now. Call it before the client is built from
    /// them, so a change during the build is seen by the next check.
    pub(super) fn new(watched: Vec<Watched>, interval: Duration) -> Self {
        let digest = Some(digest(&watched));
        Self {
            watched,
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
    /// change, and is tried again at every check. A caller that goes away, or has
    /// waited [`LONGEST_WAIT`](Self::LONGEST_WAIT), doesn't stop a check.
    pub(super) async fn check(
        &self,
        when: Check,
        rebuild: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> bool {
        if self.watched.is_empty() {
            return false;
        }
        let checked = self.check_files(when, rebuild);
        tokio::time::timeout(Self::LONGEST_WAIT, checked)
            .await
            .unwrap_or(false)
    }

    /// The digest of the files that last failed to build a client.
    #[cfg(test)]
    pub(super) async fn seen_failure(&self) -> Option<[u8; 32]> {
        self.seen.lock().await.failed
    }

    /// Whether a check is running, one given up on included.
    pub(super) fn is_checking(&self) -> bool {
        self.seen.try_lock().is_err()
    }

    async fn check_files(
        &self,
        when: Check,
        rebuild: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> bool {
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
        let files = self.watched.clone();
        let job = move || {
            let now = digest(&files);
            seen.checked = Instant::now();
            if seen.digest == Some(now) {
                seen.failed = None;
                return false;
            }
            match rebuild() {
                Ok(()) => {
                    // It may be built from either, when they changed under it.
                    seen.digest = (digest(&files) == now).then_some(now);
                    seen.failed = None;
                    tracing::info!("OTLP credential files changed and were read again");
                    true
                }
                Err(error) => {
                    // A rebuild can fail with part of it in use.
                    seen.digest = None;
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
fn digest(files: &[Watched]) -> [u8; 32] {
    let mut all = Sha256::new();
    for file in files {
        match file.digest() {
            Some(digest) => all.update(digest),
            None => all.update(b"unreadable"),
        }
    }
    all.finalize().into()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// Files put back while a client was being built from them are read again,
    /// though they are what the client before it was built from.
    #[tokio::test]
    async fn files_that_change_under_a_rebuild_are_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        tokio::fs::write(&path, "first").await.unwrap();
        let files = Files::new(vec![path.clone().into()], Duration::ZERO);
        let built = Arc::new(Mutex::new("first".to_string()));

        tokio::fs::write(&path, "second").await.unwrap();
        let (from, into) = (path.clone(), Arc::clone(&built));
        let rebuild = move || {
            *into.lock().unwrap() = std::fs::read_to_string(&from).unwrap();
            std::fs::write(&from, "first").map_err(|e| e.to_string())
        };
        assert!(files.check(Check::Now, rebuild).await);
        assert_eq!(*built.lock().unwrap(), "second");

        for is_new in [true, false] {
            let (from, into) = (path.clone(), Arc::clone(&built));
            let rebuild = move || {
                *into.lock().unwrap() = std::fs::read_to_string(&from).unwrap();
                Ok(())
            };
            assert_eq!(files.check(Check::Now, rebuild).await, is_new);
            assert_eq!(*built.lock().unwrap(), "first");
        }
    }
}
