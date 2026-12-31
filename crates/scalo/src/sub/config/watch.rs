// Project:   scalo
// File:      crates/scalo/src/sub/config/watch.rs
// Purpose:   Config-change trigger source (file mtime poll, periodic, SIGHUP)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The one place a service learns its config file changed.
//!
//! [`ConfigWatch`] owns the three triggers a data-plane service reacts to --
//! a config-file mtime change, a periodic tick, and SIGHUP -- and hands back
//! which one fired. Two callers share it:
//!
//! - `ConfigReloader` (`config-reload` feature), which reloads and
//!   validates on each trigger and updates its `SharedConfig<T>`.
//! - `IdleGate` (`lifecycle` feature), which parks a service that has
//!   no work to do until a change might give it some.
//!
//! ```rust,no_run
//! # use std::path::PathBuf;
//! # use std::time::Duration;
//! use scalo::config::watch::{ConfigTrigger, ConfigWatch};
//!
//! # async fn example() {
//! let mut watch = ConfigWatch::new(Some(PathBuf::from("config.yaml")), Duration::from_secs(5))
//!     .with_sighup(true);
//! match watch.next_trigger().await {
//!     ConfigTrigger::FileChanged => { /* re-read the file */ }
//!     ConfigTrigger::Periodic | ConfigTrigger::Sighup => { /* re-read anyway */ }
//! }
//! # }
//! ```

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::{Duration, SystemTime};

use tokio::time::Instant;

/// The longest wait before a change whose reload failed is handed out again.
const RETRY_CAP: Duration = Duration::from_secs(60);

/// Which trigger fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigTrigger {
    /// The watched file is a different file, or the same file changed: its
    /// resolved target, device, inode, length or mtime differs from the last
    /// one applied. Call [`ConfigWatch::applied`] once its reload succeeds.
    FileChanged,
    /// The periodic interval elapsed.
    Periodic,
    /// SIGHUP was delivered (Unix only).
    Sighup,
}

/// A file or directory a [`ConfigWatch`] polls beside its main path.
///
/// Unlike the main path, a source counts a file that goes away as a change:
/// a transform file deleted from a directory is an edit to apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WatchSource {
    /// One file, which may be absent.
    File(PathBuf),
    /// The files directly in `path` with one of `extensions` (any file when
    /// empty), listed again on every poll. An unreadable directory holds none.
    Dir {
        /// The directory.
        path: PathBuf,
        /// Extensions matched without their dot, ignoring case.
        extensions: Vec<String>,
    },
}

impl WatchSource {
    /// The files in `path` with one of `extensions`, such as `&["yaml", "yml"]`.
    #[must_use]
    pub fn dir(path: impl Into<PathBuf>, extensions: &[&str]) -> Self {
        Self::Dir {
            path: path.into(),
            extensions: extensions.iter().map(|e| (*e).to_string()).collect(),
        }
    }

    /// Whether `file` is one this source polls, going by its path alone.
    fn names(&self, file: &Path) -> bool {
        match self {
            Self::File(path) => path == file,
            Self::Dir { path, extensions } => {
                let extension = file.extension().and_then(|e| e.to_str());
                file.parent() == Some(path)
                    && (extensions.is_empty()
                        || extension.is_some_and(|ext| {
                            extensions.iter().any(|want| want.eq_ignore_ascii_case(ext))
                        }))
            }
        }
    }
}

/// Files as they stood before an app read them, so an edit made after that and
/// before the watch starts is reloaded.
///
/// Take the note, read the files, then give it to [`ConfigWatch::with_note`] or
/// `ConfigReloader::with_note`.
#[derive(Debug, Clone)]
pub struct WatchNote {
    sources: Vec<WatchSource>,
    files: Files,
}

impl WatchNote {
    /// Note the files `sources` name now. It lists directories and reads each
    /// file's metadata, on the calling thread.
    #[must_use]
    pub fn take(sources: impl IntoIterator<Item = WatchSource>) -> Self {
        let sources: Vec<_> = sources.into_iter().collect();
        let files = files_of(&sources);
        Self { sources, files }
    }

    /// Whether it names no file or directory.
    #[cfg(feature = "config-reload")]
    pub(crate) fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }
}

/// Trigger source for config changes: file mtime polling, a periodic tick and
/// SIGHUP, in any combination.
///
/// [`next_trigger`](Self::next_trigger) resolves only on a REAL change: a poll
/// tick that finds the file as last applied loops internally rather than
/// waking the caller. A change stays pending until [`applied`](Self::applied),
/// so one whose reload failed fires again after a backoff that starts at
/// twice the poll interval and doubles to a minute.
pub struct ConfigWatch {
    path: Option<PathBuf>,
    sources: Vec<WatchSource>,
    notes: Vec<WatchNote>,
    /// The files as last applied.
    last: Option<Snapshot>,
    /// A change handed out and not yet applied, and when to hand it out again.
    pending: Option<(Snapshot, Instant)>,
    retry_delay: Duration,
    poll_interval: Duration,
    poll_timer: Option<tokio::time::Interval>,
    periodic_timer: Option<tokio::time::Interval>,
    #[cfg(unix)]
    sighup: Option<tokio::signal::unix::Signal>,
}

impl ConfigWatch {
    /// Watch `path` (when given) every `poll_interval`, where
    /// [`Duration::ZERO`] turns the file poll off. SIGHUP is off and the
    /// periodic tick is disabled until asked for.
    ///
    /// The initial mtime is read lazily on the first poll tick, so construction
    /// never blocks and never touches the filesystem.
    #[must_use]
    pub fn new(path: Option<PathBuf>, poll_interval: Duration) -> Self {
        let poll_timer = poll_timer(path.is_some(), poll_interval);
        Self {
            path,
            sources: Vec::new(),
            notes: Vec::new(),
            last: None,
            pending: None,
            retry_delay: poll_interval * 2,
            poll_interval,
            poll_timer,
            periodic_timer: None,
            #[cfg(unix)]
            sighup: None,
        }
    }

    /// Also poll `sources`, under the same interval as the main path.
    #[must_use]
    pub fn with_sources(mut self, sources: impl IntoIterator<Item = WatchSource>) -> Self {
        self.sources.extend(sources);
        self.arm_poll();
        self
    }

    /// Also poll what `note` names, beside any other sources. With
    /// [`prime_from_load`](Self::prime_from_load), an edit made since the note
    /// was taken is the first trigger. A file two notes name goes by the one
    /// given first.
    #[must_use]
    pub fn with_note(mut self, note: WatchNote) -> Self {
        self.sources.extend(note.sources.iter().cloned());
        self.notes.push(note);
        self.arm_poll();
        self
    }

    /// Replace the sources, for a reload that moved them, and drop any notes.
    /// Call [`prime`](Self::prime) after, or the move itself fires as a change.
    pub fn set_sources(&mut self, sources: impl IntoIterator<Item = WatchSource>) {
        self.sources = sources.into_iter().collect();
        self.notes.clear();
        self.arm_poll();
    }

    fn arm_poll(&mut self) {
        let is_watching = self.path.is_some() || !self.sources.is_empty();
        if self.poll_timer.is_some() != is_watching {
            self.poll_timer = poll_timer(is_watching, self.poll_interval);
        }
    }

    /// Take the files as they are now as applied, so the first change AFTER
    /// now is the first trigger. Without this the first poll of an existing
    /// file counts as a change. A pending change is dropped.
    pub async fn prime(&mut self) {
        self.last = Some(self.snapshot().await);
        self.pending = None;
    }

    /// [`prime`](Self::prime), with the main file as it stood when `run_app` or
    /// `load_typed` read it and noted files as [`WatchNote`] found them, so an
    /// edit made since then is the first trigger.
    ///
    /// Call it once, before the first [`next_trigger`](Self::next_trigger), on
    /// the path the load got. A path neither of them read is primed as it is
    /// now. After a reload call [`prime`](Self::prime): this goes back to the
    /// first load.
    pub async fn prime_from_load(&mut self) {
        self.prime().await;
        let loaded = self.path.as_ref().and_then(|path| {
            let loads = LOADED.lock().unwrap_or_else(PoisonError::into_inner);
            loads.get(path).cloned()
        });
        let Some(last) = self.last.as_mut() else {
            return;
        };
        if loaded.is_some() {
            last.main = loaded;
        }
        for note in self.notes.iter().rev() {
            last.sources
                .retain(|file, _| !note.sources.iter().any(|source| source.names(file)));
            last.sources.extend(note.files.clone());
        }
    }

    /// Record that the change [`next_trigger`](Self::next_trigger) last
    /// handed out was reloaded, so it stops firing.
    pub fn applied(&mut self) {
        if let Some((current, _)) = self.pending.take() {
            self.last = Some(current);
        }
        self.retry_delay = self.poll_interval * 2;
    }

    /// Fire [`ConfigTrigger::Periodic`] every `interval`. [`Duration::ZERO`]
    /// disables it.
    #[must_use]
    pub fn with_periodic(mut self, interval: Duration) -> Self {
        self.periodic_timer = (interval > Duration::ZERO).then(|| tokio::time::interval(interval));
        self
    }

    /// Fire [`ConfigTrigger::Sighup`] on SIGHUP. Ignored off Unix.
    ///
    /// # Panics
    /// Panics if the process cannot register a SIGHUP handler.
    #[must_use]
    pub fn with_sighup(self, enabled: bool) -> Self {
        #[cfg(unix)]
        let sighup = enabled.then(|| {
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
                .expect("failed to register SIGHUP handler")
        });
        #[cfg(not(unix))]
        let _ = enabled;
        Self {
            #[cfg(unix)]
            sighup,
            ..self
        }
    }

    /// Whether SIGHUP is a trigger.
    #[cfg(all(test, unix, feature = "lifecycle"))]
    pub(crate) fn takes_sighup(&self) -> bool {
        self.sighup.is_some()
    }

    /// Whether any trigger at all is enabled. With none, `next_trigger` never
    /// resolves.
    #[must_use]
    pub fn is_armed(&self) -> bool {
        #[cfg(unix)]
        let sighup = self.sighup.is_some();
        #[cfg(not(unix))]
        let sighup = false;
        self.poll_timer.is_some() || self.periodic_timer.is_some() || sighup
    }

    /// Wait for the next REAL trigger.
    ///
    /// A file poll that finds the file as last applied does not resolve -- it
    /// keeps waiting -- so every return is a change the caller should act on.
    /// A missing file is no change: the last good config stays.
    pub async fn next_trigger(&mut self) -> ConfigTrigger {
        loop {
            match self.select_trigger().await {
                ConfigTrigger::FileChanged => {
                    if self.file_changed().await {
                        return ConfigTrigger::FileChanged;
                    }
                }
                other => return other,
            }
        }
    }

    /// Whether a poll should hand out a change: one not seen before, or a
    /// pending one whose retry time has come.
    async fn file_changed(&mut self) -> bool {
        let current = self.snapshot().await;
        let unchanged = self
            .last
            .as_ref()
            .map_or(current == Snapshot::default(), |last| *last == current);
        if unchanged {
            self.pending = None;
            return false;
        }
        let now = Instant::now();
        match &self.pending {
            Some((seen, retry_at)) if *seen == current => {
                if now < *retry_at {
                    return false;
                }
                self.retry_delay = (self.retry_delay * 2).min(RETRY_CAP);
            }
            _ => self.retry_delay = self.poll_interval * 2,
        }
        self.pending = Some((current, now + self.retry_delay));
        true
    }

    /// Select over every enabled trigger. A disabled one parks forever.
    async fn select_trigger(&mut self) -> ConfigTrigger {
        #[cfg(unix)]
        {
            tokio::select! {
                () = tick(self.poll_timer.as_mut()) => ConfigTrigger::FileChanged,
                () = tick(self.periodic_timer.as_mut()) => ConfigTrigger::Periodic,
                () = async {
                    match self.sighup.as_mut() {
                        Some(sig) => { sig.recv().await; },
                        None => std::future::pending::<()>().await,
                    }
                } => ConfigTrigger::Sighup,
            }
        }
        #[cfg(not(unix))]
        {
            tokio::select! {
                () = tick(self.poll_timer.as_mut()) => ConfigTrigger::FileChanged,
                () = tick(self.periodic_timer.as_mut()) => ConfigTrigger::Periodic,
            }
        }
    }

    /// The watched files now. A main path that cannot be read keeps its last
    /// fingerprint, so the last good config stays.
    async fn snapshot(&self) -> Snapshot {
        let (path, sources) = (self.path.clone(), self.sources.clone());
        let read = move || Snapshot {
            main: path.as_deref().and_then(fingerprint),
            sources: files_of(&sources),
        };
        // It fails only as the runtime stops, where nothing has changed.
        let Ok(mut found) = tokio::task::spawn_blocking(read).await else {
            return self.last.clone().unwrap_or_default();
        };
        if found.main.is_none() {
            found.main = self.last.as_ref().and_then(|last| last.main.clone());
        }
        found
    }
}

/// A poll timer for `interval` when there is something to poll and the
/// interval is not zero.
fn poll_timer(watched: bool, interval: Duration) -> Option<tokio::time::Interval> {
    (watched && interval > Duration::ZERO).then(|| tokio::time::interval(interval))
}

/// The files `sources` name now, each with its fingerprint.
fn files_of(sources: &[WatchSource]) -> Files {
    let mut files = Files::new();
    let mut add = |path: PathBuf| {
        if let Some(found) = fingerprint(&path) {
            files.insert(path, found);
        }
    };
    for source in sources {
        match source {
            WatchSource::File(path) => add(path.clone()),
            WatchSource::Dir { path, .. } => std::fs::read_dir(path)
                .into_iter()
                .flatten()
                .flatten()
                .map(|entry| entry.path())
                .filter(|file| source.names(file))
                .for_each(&mut add),
        }
    }
    files
}

type Files = BTreeMap<PathBuf, Fingerprint>;

/// Every watched file's fingerprint at one poll.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Snapshot {
    main: Option<Fingerprint>,
    sources: Files,
}

/// Await one tick of an optional timer. `None` parks forever.
async fn tick(timer: Option<&mut tokio::time::Interval>) {
    match timer {
        Some(t) => {
            t.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

/// What identifies a file's contents without reading them. A k8s projected
/// ConfigMap swaps a `..data` symlink, possibly to an older file, so the
/// resolved target and the inode count as much as the mtime does.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Fingerprint {
    target: Option<PathBuf>,
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    inode: (u64, u64),
}

/// The file's fingerprint, or `None` when it is a directory or cannot be read.
fn fingerprint(path: &Path) -> Option<Fingerprint> {
    let meta = std::fs::metadata(path).ok().filter(|meta| !meta.is_dir())?;
    Some(Fingerprint::of(&meta, std::fs::canonicalize(path).ok()))
}

/// Each config file as it stood before anything read it.
static LOADED: LazyLock<Mutex<HashMap<PathBuf, Fingerprint>>> = LazyLock::new(Mutex::default);

/// Note `path` as it stands, before anything reads it, for
/// [`ConfigWatch::prime_from_load`]. The first note is kept: one that is too
/// old costs a reload of the same content, one too new hides an edit.
pub(crate) fn note_load(path: &Path) {
    let Some(found) = fingerprint(path) else {
        return;
    };
    LOADED
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .entry(path.to_path_buf())
        .or_insert(found);
}

impl Fingerprint {
    fn of(meta: &std::fs::Metadata, target: Option<PathBuf>) -> Self {
        #[cfg(unix)]
        let inode = {
            use std::os::unix::fs::MetadataExt;
            (meta.dev(), meta.ino())
        };
        Self {
            target,
            len: meta.len(),
            modified: meta.modified().ok(),
            #[cfg(unix)]
            inode,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use tempfile::TempDir;

    /// No file, or a zero poll interval, arms nothing. A zero interval is off,
    /// as it is for the periodic tick, rather than a panic in the reloader.
    #[tokio::test]
    async fn unarmed_watch_reports_no_triggers() {
        let dir = TempDir::new().expect("tempdir");
        let cases = [
            ("no file", None, Duration::from_millis(1)),
            (
                "zero interval",
                Some(dir.path().join("c.yaml")),
                Duration::ZERO,
            ),
        ];
        for (name, path, interval) in cases {
            let watch = ConfigWatch::new(path, interval);
            assert!(!watch.is_armed(), "{name}");
        }
    }

    #[tokio::test]
    async fn periodic_fires_without_a_file() {
        let mut watch = ConfigWatch::new(None, Duration::from_millis(1))
            .with_periodic(Duration::from_millis(1));
        assert!(watch.is_armed());
        assert_eq!(watch.next_trigger().await, ConfigTrigger::Periodic);
    }

    /// A change fires, fires again after its backoff until applied, and
    /// stays quiet once applied.
    #[tokio::test]
    async fn a_change_fires_until_applied() {
        let dir = TempDir::new().expect("tempdir");
        let path = dir.path().join("config.yaml");
        std::fs::write(&path, "value: 1").expect("write");

        let mut watch = ConfigWatch::new(Some(path.clone()), Duration::from_millis(10));
        watch.prime().await;

        tokio::time::sleep(Duration::from_millis(20)).await;
        let mut f = std::fs::File::create(&path).expect("recreate");
        f.write_all(b"value: 2").expect("write");
        drop(f);

        let first = tokio::time::timeout(Duration::from_secs(5), watch.next_trigger())
            .await
            .expect("a changed file must trigger");
        assert_eq!(first, ConfigTrigger::FileChanged);
        // Its reload failed: the same change comes back after the backoff.
        let again = tokio::time::timeout(Duration::from_secs(5), watch.next_trigger())
            .await
            .expect("an unapplied change must retry");
        assert_eq!(again, ConfigTrigger::FileChanged);
        watch.applied();
        assert!(
            tokio::time::timeout(Duration::from_millis(150), watch.next_trigger())
                .await
                .is_err(),
            "an applied change must not resolve next_trigger"
        );
    }

    /// A k8s ConfigMap swap points the path at an OLDER file. Any difference
    /// is a change, not only a later mtime.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_swap_to_an_older_file_fires() {
        let dir = TempDir::new().expect("tempdir");
        let old = dir.path().join("old.yaml");
        std::fs::write(&old, "value: 1").expect("write old");
        tokio::time::sleep(Duration::from_millis(20)).await;
        let new = dir.path().join("new.yaml");
        std::fs::write(&new, "value: 2").expect("write new");
        let link = dir.path().join("config.yaml");
        std::os::unix::fs::symlink(&new, &link).expect("link");

        let mut watch = ConfigWatch::new(Some(link.clone()), Duration::from_millis(10));
        watch.prime().await;
        std::fs::remove_file(&link).expect("unlink");
        std::os::unix::fs::symlink(&old, &link).expect("relink to the older file");

        let trigger = tokio::time::timeout(Duration::from_secs(5), watch.next_trigger())
            .await
            .expect("a swap to an older file must trigger");
        assert_eq!(trigger, ConfigTrigger::FileChanged);
    }

    #[test]
    fn fingerprint_reads_existing_and_missing_paths() {
        let dir = TempDir::new().expect("tempdir");
        let path = dir.path().join("test.txt");
        std::fs::write(&path, "content").expect("write");

        assert!(fingerprint(&path).is_some());
        assert!(fingerprint(&dir.path().join("absent.txt")).is_none());
    }

    /// Whether no trigger comes within 150 ms.
    async fn quiet(watch: &mut ConfigWatch) -> bool {
        tokio::time::timeout(Duration::from_millis(150), watch.next_trigger())
            .await
            .is_err()
    }

    /// Whether a file change comes within 5 s.
    async fn fires(watch: &mut ConfigWatch) -> bool {
        tokio::time::timeout(Duration::from_secs(5), watch.next_trigger())
            .await
            .is_ok_and(|trigger| trigger == ConfigTrigger::FileChanged)
    }

    /// A directory source fires on a matching file added, edited or removed,
    /// and ignores files without a listed extension.
    #[tokio::test]
    async fn a_dir_source_fires_on_add_edit_and_remove() {
        let dir = TempDir::new().expect("tempdir");
        let kept = dir.path().join("a.yaml");
        std::fs::write(&kept, "a: 1").expect("write");
        std::fs::write(dir.path().join("notes.txt"), "x").expect("write");

        let source = WatchSource::dir(dir.path(), &["yaml", "yml"]);
        assert!(
            !ConfigWatch::new(None, Duration::ZERO)
                .with_sources([source.clone()])
                .is_armed(),
            "a zero interval arms nothing"
        );
        let mut watch = ConfigWatch::new(None, Duration::from_millis(10)).with_sources([source]);
        assert!(watch.is_armed());
        watch.prime().await;

        std::fs::write(dir.path().join("notes.txt"), "longer text").expect("edit");
        assert!(
            quiet(&mut watch).await,
            "an unlisted extension is not watched"
        );

        let steps: [(&str, Box<dyn Fn()>); 3] = [
            (
                "added",
                Box::new(|| std::fs::write(dir.path().join("b.YML"), "b: 1").expect("add")),
            ),
            (
                "edited",
                Box::new(|| std::fs::write(&kept, "a: 2, longer").expect("edit")),
            ),
            (
                "removed",
                Box::new(|| std::fs::remove_file(&kept).expect("remove")),
            ),
        ];
        for (name, step) in steps {
            step();
            assert!(fires(&mut watch).await, "{name}");
            watch.applied();
            assert!(quiet(&mut watch).await, "{name}: applied, then quiet");
        }
    }

    /// An edit made between the note and the start fires once, and with none
    /// the watch is quiet. A source given beside the note is taken as it is, and
    /// a later note of the same files doesn't hide the edit.
    #[tokio::test]
    async fn an_edit_made_since_the_note_fires() {
        type Edit = fn(&Path) -> std::io::Result<()>;
        let edits: [(&str, bool, Edit); 6] = [
            ("none", false, |_| Ok(())),
            ("edited", true, |dir| {
                std::fs::write(dir.join("a.yaml"), "a: 2, longer")
            }),
            ("added", true, |dir| std::fs::write(dir.join("b.yaml"), "")),
            ("removed", true, |dir| {
                std::fs::remove_file(dir.join("a.yaml"))
            }),
            ("a directory named like a source", false, |dir| {
                std::fs::create_dir(dir.join("d.yaml"))
            }),
            ("another source", false, |dir| {
                std::fs::write(dir.join("other.txt"), "longer")
            }),
        ];
        for (name, is_seen, edit) in edits {
            let dir = TempDir::new().expect("tempdir");
            std::fs::write(dir.path().join("a.yaml"), "a: 1").expect("write");
            std::fs::write(dir.path().join("other.txt"), "x").expect("write");
            let rules = || WatchNote::take([WatchSource::dir(dir.path(), &["yaml"])]);
            let note = rules();
            edit(dir.path()).expect(name);
            let mut watch = ConfigWatch::new(None, Duration::from_millis(10))
                .with_note(note)
                .with_note(rules())
                .with_sources([WatchSource::File(dir.path().join("other.txt"))]);
            watch.prime_from_load().await;
            if is_seen {
                assert!(fires(&mut watch).await, "{name}");
                watch.applied();
            }
            assert!(quiet(&mut watch).await, "{name}");
        }
    }

    /// Moving the sources and priming takes the new files as applied.
    #[tokio::test]
    async fn set_sources_then_prime_is_quiet() {
        let first = TempDir::new().expect("tempdir");
        let second = TempDir::new().expect("tempdir");
        std::fs::write(second.path().join("t.yaml"), "t: 1").expect("write");

        let mut watch = ConfigWatch::new(None, Duration::from_millis(10))
            .with_sources([WatchSource::dir(first.path(), &["yaml"])]);
        watch.prime().await;
        watch.set_sources([WatchSource::File(second.path().join("t.yaml"))]);
        watch.prime().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(150), watch.next_trigger())
                .await
                .is_err()
        );
        watch.set_sources([]);
        assert!(!watch.is_armed(), "nothing left to poll");
    }

    /// A service with a loader of its own, whose file is edited to `edit` as soon
    /// as it has been read the first time. One reading `state: idle` has no work.
    #[cfg(feature = "cli-service")]
    mod own_loader {
        use crate::cli::{
            CliError, CommonArgs, ServiceApp, ServiceRuntime, StandardCommand, VersionInfo, run_app,
        };
        use crate::lifecycle::WorkState;
        use clap::Parser;

        use super::*;

        #[derive(Parser)]
        struct OwnLoader {
            #[command(flatten)]
            common: CommonArgs,
            #[arg(long)]
            edit: String,
        }

        impl ServiceApp for OwnLoader {
            type Config = (PathBuf, String);

            fn name(&self) -> &'static str {
                "own-loader"
            }
            fn env_prefix(&self) -> &'static str {
                "OWN_LOADER"
            }
            fn version_info(&self) -> VersionInfo {
                VersionInfo::new("own-loader", "1.2.3")
            }
            fn common_args(&self) -> &CommonArgs {
                &self.common
            }
            fn command(&self) -> Option<&StandardCommand> {
                None
            }
            fn load_config(&self, path: Option<&str>) -> Result<Self::Config, CliError> {
                let path = PathBuf::from(path.expect("--config was given"));
                let text = std::fs::read_to_string(&path).expect("read");
                if text != self.edit {
                    std::fs::write(&path, &self.edit).expect("write");
                }
                Ok((path, text))
            }
            fn work_state(&self, (_, text): &Self::Config) -> WorkState {
                WorkState::idle_if(text == "state: idle", "no work")
            }
            async fn run_service(
                &self,
                (path, text): Self::Config,
                _runtime: ServiceRuntime,
            ) -> Result<(), CliError> {
                if text != self.edit {
                    let mut watch = ConfigWatch::new(Some(path), Duration::from_millis(10));
                    watch.prime_from_load().await;
                    watch.next_trigger().await;
                }
                Ok(())
            }
        }

        async fn runs(first: &str) {
            let dir = TempDir::new().expect("tempdir");
            let path = dir.path().join("own.yaml");
            std::fs::write(&path, first).expect("write");
            let path = path.to_str().expect("a UTF-8 path");
            let app = OwnLoader::parse_from([
                "own-loader",
                "--config",
                path,
                "--metrics-addr",
                "127.0.0.1:0",
                "--edit",
                "state: edited",
            ]);
            tokio::time::timeout(Duration::from_secs(20), run_app(app))
                .await
                .expect("the edit fires")
                .expect("it runs");
        }

        #[tokio::test]
        async fn a_running_service_sees_an_edit_made_while_it_started() {
            runs("a: 1").await;
        }

        #[tokio::test]
        async fn an_idle_service_sees_an_edit_made_while_it_started() {
            runs("state: idle").await;
        }
    }

    #[tokio::test]
    async fn missing_file_never_triggers() {
        let dir = TempDir::new().expect("tempdir");
        let mut watch = ConfigWatch::new(
            Some(dir.path().join("absent.yaml")),
            Duration::from_millis(5),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(60), watch.next_trigger())
                .await
                .is_err()
        );
    }
}
