// Project:   scalo
// File:      crates/scalo/src/sub/transport/credential_files.rs
// Purpose:   The credential files a client is built from, read again on a change
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use tokio::time::Instant;

use super::error::{TransportError, TransportResult};
use crate::sensitive::SensitiveString;

/// A header whose value is read from a file: a token that a secret store
/// rewrites.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HeaderFile {
    /// The file. White space round its content is left out.
    pub path: PathBuf,
    /// Text put before the content, such as `"Bearer "`.
    pub prefix: String,
}

/// The values of `files` as `read` finds them now, by header name.
///
/// # Errors
///
/// `TransportError::Config` for a file that `read` fails on, or that holds no
/// text.
pub(crate) fn read_headers(
    transport: &str,
    files: &BTreeMap<String, HeaderFile>,
    read: &dyn Fn(&Path) -> std::io::Result<String>,
) -> TransportResult<Vec<(String, SensitiveString)>> {
    let headers = files.iter().map(|(name, HeaderFile { path, prefix })| {
        let refuse = |why: &str| {
            TransportError::Config(format!(
                "{transport}: header {name:?} from {}: {why}",
                path.display()
            ))
        };
        let text = read(path)
            .map(zeroize::Zeroizing::new)
            .map_err(|e| refuse(&e.to_string()))?;
        if text.trim().is_empty() {
            return Err(refuse("the file is empty"));
        }
        let value = SensitiveString::from(format!("{prefix}{}", text.trim()));
        Ok((name.clone(), value))
    });
    headers.collect()
}

/// Refuse a header that is named twice, in whatever case.
///
/// # Errors
///
/// `TransportError::Config` naming it.
pub(crate) fn refuse_twice<'a>(
    transport: &str,
    mut names: impl Iterator<Item = &'a str>,
) -> TransportResult<()> {
    let mut seen = std::collections::HashSet::new();
    match names.find(|name| !seen.insert(name.to_ascii_lowercase())) {
        Some(twice) => Err(TransportError::Config(format!(
            "{transport}: header {twice:?} is set twice in headers and header_files"
        ))),
        None => Ok(()),
    }
}

/// When the files behind a client are read for a change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Check {
    /// Once an interval, at a send.
    Due,
    /// Now, because the destination turned the credential down.
    Now,
}

/// Reads a header file.
pub(crate) type HeaderReader = Arc<dyn Fn(&Path) -> std::io::Result<String> + Send + Sync>;

/// The reader of an app that has none: the file as text.
#[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
pub(crate) fn as_text() -> HeaderReader {
    Arc::new(|path| std::fs::read_to_string(path))
}

/// A file to watch, and the app's own reader for it if it has one. That one can
/// refuse a file, or give another text, with not a byte of it changed.
#[derive(Clone)]
pub(crate) struct Watched {
    path: PathBuf,
    read: Option<HeaderReader>,
}

impl Watched {
    #[cfg(any(feature = "transport-http", feature = "transport-otlp"))]
    pub(crate) fn with(path: PathBuf, read: HeaderReader) -> Self {
        let read = Some(read);
        Self { path, read }
    }

    /// Of what the file reads as, or of why it can't be read.
    fn digest(&self) -> [u8; 32] {
        let bytes = match &self.read {
            Some(read) => read(&self.path).map(String::into_bytes),
            None => std::fs::read(&self.path),
        };
        match bytes.map(zeroize::Zeroizing::new) {
            Ok(bytes) => Sha256::digest(&*bytes).into(),
            Err(error) => Sha256::digest(format!("unreadable: {error}")).into(),
        }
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
pub(crate) struct Files {
    transport: &'static str,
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
    pub(crate) const LONGEST_WAIT: Duration = Duration::from_secs(5);

    /// The files as they are now. Call it before the client is built from
    /// them, then [`built`](Self::built).
    pub(crate) fn new(transport: &'static str, watched: Vec<Watched>, interval: Duration) -> Self {
        let digest = Some(digest(&watched));
        Self {
            transport,
            watched,
            interval,
            seen: Arc::new(tokio::sync::Mutex::new(Seen {
                digest,
                failed: None,
                checked: Instant::now(),
            })),
        }
    }

    /// The client has been built. The next check builds it again when a file
    /// changed meanwhile, though it may have been put back since.
    pub(crate) fn built(mut self) -> Self {
        let now = digest(&self.watched);
        if let Some(seen) = Arc::get_mut(&mut self.seen) {
            let seen = seen.get_mut();
            seen.digest = seen.digest.filter(|before| *before == now);
        }
        self
    }

    /// Run `rebuild` off the runtime's workers when a file changed since the
    /// client was last built. `true` when a new client went in.
    ///
    /// A failed rebuild leaves the client as it was, is logged once for each
    /// change, and is tried again at every check. A caller that goes away, or has
    /// waited `wait` or [`LONGEST_WAIT`](Self::LONGEST_WAIT), doesn't stop a check
    /// that has begun.
    pub(crate) async fn check(
        &self,
        when: Check,
        wait: Duration,
        rebuild: impl FnOnce() -> Result<(), String> + Send + 'static,
    ) -> bool {
        if self.watched.is_empty() {
            return false;
        }
        let checked = self.check_files(when, rebuild);
        tokio::time::timeout(wait.min(Self::LONGEST_WAIT), checked)
            .await
            .unwrap_or(false)
    }

    /// The digest of the files that last failed to build a client.
    #[cfg(all(test, feature = "transport-otlp"))]
    pub(crate) async fn seen_failure(&self) -> Option<[u8; 32]> {
        self.seen.lock().await.failed
    }

    /// Whether a check is running, one given up on included.
    pub(crate) fn is_checking(&self) -> bool {
        !self.watched.is_empty() && self.seen.try_lock().is_err()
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
        let (transport, files) = (self.transport, self.watched.clone());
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
                    tracing::info!(transport, "credential files changed and were read again");
                    true
                }
                Err(error) => {
                    // A rebuild can fail with part of it in use.
                    seen.digest = None;
                    if seen.failed != Some(now) {
                        tracing::warn!(
                            transport,
                            error,
                            "credential files changed but can't be used; the last ones stay in use"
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
        all.update(file.digest());
    }
    all.finalize().into()
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    /// With no files there is no check, whoever else asks at the same time.
    #[tokio::test]
    async fn no_files_are_never_being_checked() {
        let files = Files::new("test", Vec::new(), Duration::ZERO);
        let _asking = files.seen.lock().await;
        assert!(!files.is_checking());
    }

    /// The first client was built from a file that has been put back since.
    #[tokio::test]
    async fn a_file_that_changes_under_the_first_build_is_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        tokio::fs::write(&path, "first").await.unwrap();
        let files = Files::new("test", vec![path.clone().into()], Duration::ZERO);
        tokio::fs::write(&path, "second").await.unwrap();
        let files = files.built();
        tokio::fs::write(&path, "first").await.unwrap();
        for is_new in [true, false] {
            let has_changed = files.check(Check::Now, Files::LONGEST_WAIT, || Ok(()));
            assert_eq!(has_changed.await, is_new);
        }
    }

    /// A file that fails for another reason is logged again.
    #[tokio::test]
    async fn each_reason_a_file_fails_is_a_failure_of_its_own() {
        let why = Arc::new(Mutex::new("gone"));
        let asked = Arc::clone(&why);
        let read: HeaderReader =
            Arc::new(move |_| Err(std::io::Error::other(*asked.lock().unwrap())));
        let read = Some(read);
        let watched = Watched {
            path: PathBuf::new(),
            read,
        };
        let files = Files::new("test", vec![watched], Duration::ZERO);
        let mut failed = Vec::new();
        for reason in ["not text", "not text", "gone"] {
            *why.lock().unwrap() = reason;
            let rebuild = || Err("can't be read".to_string());
            assert!(!files.check(Check::Now, Files::LONGEST_WAIT, rebuild).await);
            failed.push(files.seen.lock().await.failed.unwrap());
        }
        assert_eq!(failed[0], failed[1]);
        assert_ne!(failed[1], failed[2]);
    }

    /// Files put back while a client was being built from them are read again,
    /// though they are what the client before it was built from.
    #[tokio::test]
    async fn files_that_change_under_a_rebuild_are_read_again() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        tokio::fs::write(&path, "first").await.unwrap();
        let files = Files::new("test", vec![path.clone().into()], Duration::ZERO);
        let built = Arc::new(Mutex::new("first".to_string()));

        tokio::fs::write(&path, "second").await.unwrap();
        let (from, into) = (path.clone(), Arc::clone(&built));
        let rebuild = move || {
            *into.lock().unwrap() = std::fs::read_to_string(&from).unwrap();
            std::fs::write(&from, "first").map_err(|e| e.to_string())
        };
        assert!(files.check(Check::Now, Files::LONGEST_WAIT, rebuild).await);
        assert_eq!(*built.lock().unwrap(), "second");

        for is_new in [true, false] {
            let (from, into) = (path.clone(), Arc::clone(&built));
            let rebuild = move || {
                *into.lock().unwrap() = std::fs::read_to_string(&from).unwrap();
                Ok(())
            };
            assert_eq!(
                files.check(Check::Now, Files::LONGEST_WAIT, rebuild).await,
                is_new
            );
            assert_eq!(*built.lock().unwrap(), "first");
        }
    }
}
