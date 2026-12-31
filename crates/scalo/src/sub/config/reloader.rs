// Project:   scalo
// File:      crates/scalo/src/sub/config/reloader.rs
// Purpose:   Universal config hot-reload with SIGHUP, periodic, and file polling
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Universal configuration reloader for data-plane components.
//!
//! `ConfigReloader<T>` provides three reload triggers, any combination of
//! which can be enabled simultaneously:
//!
//! 1. **SIGHUP** (Unix only) -- standard daemon reload signal
//! 2. **Periodic timer** -- reload every N seconds
//! 3. **File polling** -- detect config file changes via mtime comparison
//!
//! The reloader calls a user-supplied `reload_fn` to load config and a
//! `validate_fn` to validate before applying. On success it updates the
//! `SharedConfig<T>` which notifies all subscribers.
//!
//! ## Usage
//!
//! ```rust,no_run
//! use std::path::PathBuf;
//! use std::time::Duration;
//! use scalo::config::reloader::{ConfigReloader, ReloaderConfig};
//! use scalo::config::shared::SharedConfig;
//!
//! #[derive(Clone, Debug, Default)]
//! struct AppConfig {
//!     pub workers: usize,
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let config = AppConfig { workers: 4 };
//!     let shared = SharedConfig::new(config);
//!
//!     let reloader_config = ReloaderConfig {
//!         config_path: Some(PathBuf::from("config.yaml")),
//!         poll_interval: Duration::from_secs(5),
//!         periodic_interval: Duration::ZERO,  // disabled
//!         debounce: Duration::from_millis(500),
//!         enable_sighup: true,
//!     };
//!
//!     let reloader = ConfigReloader::new(
//!         reloader_config,
//!         shared.clone(),
//!         || {
//!             // Your config loading logic here
//!             Ok(AppConfig { workers: 8 })
//!         },
//!         |cfg| {
//!             // Your validation logic here
//!             if cfg.workers == 0 {
//!                 return Err("workers must be > 0".into());
//!             }
//!             Ok(())
//!         },
//!     );
//!
//!     let _handle = reloader.start();
//!     // ... run your application ...
//! }
//! ```

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::task::JoinHandle;
use tracing::{debug, error, info, warn};

use super::shared::SharedConfig;
use super::watch::{ConfigTrigger, ConfigWatch, WatchNote, WatchSource};

/// Boxed error type for reload/validate callbacks.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Configuration for the reloader.
#[derive(Debug, Clone)]
pub struct ReloaderConfig {
    /// Path to config file to watch for changes (None = no file watching).
    pub config_path: Option<PathBuf>,

    /// File polling interval, for `config_path` and any `with_sources`.
    /// `Duration::ZERO` turns the poll off. Default: 5 seconds.
    pub poll_interval: Duration,

    /// Periodic reload interval. Set to `Duration::ZERO` to disable.
    /// Default: disabled.
    pub periodic_interval: Duration,

    /// Minimum time between reloads (debounce). A trigger inside the window
    /// reloads once the window ends. Default: 500ms.
    pub debounce: Duration,

    /// Enable SIGHUP reload trigger (Unix only, ignored on other platforms).
    /// Default: true.
    pub enable_sighup: bool,
}

impl Default for ReloaderConfig {
    fn default() -> Self {
        Self {
            config_path: None,
            poll_interval: Duration::from_secs(5),
            periodic_interval: Duration::ZERO,
            debounce: Duration::from_millis(500),
            enable_sighup: true,
        }
    }
}

/// Callback invoked after a successful reload with the new config value.
type PostReloadHook<T> = Arc<dyn Fn(&T) + Send + Sync>;

/// Callback invoked after a successful reload with the old and the new config.
type ChangeHook<T> = Arc<dyn Fn(&T, &T) + Send + Sync>;

/// Universal configuration reloader.
///
/// Supports three reload triggers (any combination):
/// - **SIGHUP** (Unix) -- `enable_sighup: true`
/// - **Periodic timer** -- `periodic_interval > 0`
/// - **File polling** -- `config_path: Some(path)`
///
/// On each trigger, calls `reload_fn` to load new config, `validate_fn` to
/// validate, then updates the `SharedConfig<T>` if valid.
pub struct ConfigReloader<T: Clone + Send + Sync + 'static> {
    config: ReloaderConfig,
    shared: SharedConfig<T>,
    reload_fn: Arc<dyn Fn() -> Result<T, BoxError> + Send + Sync>,
    validate_fn: Arc<dyn Fn(&T) -> Result<(), BoxError> + Send + Sync>,
    post_reload_hooks: Vec<PostReloadHook<T>>,
    change_hooks: Vec<ChangeHook<T>>,
    notes: Vec<WatchNote>,
}

/// The top-level sections whose serialised value differs between `old` and
/// `new`, sorted. A config that serialises to something other than a map has
/// no sections, so a change to it reports one empty name.
fn changed_sections<T: serde::Serialize>(old: &T, new: &T) -> Vec<String> {
    let (Ok(old), Ok(new)) = (serde_json::to_value(old), serde_json::to_value(new)) else {
        warn!("Config change hook skipped, the config does not serialise");
        return Vec::new();
    };
    match (&old, &new) {
        (serde_json::Value::Object(old), serde_json::Value::Object(new)) => {
            let mut changed: Vec<String> = old
                .keys()
                .chain(new.keys())
                .filter(|key| old.get(key.as_str()) != new.get(key.as_str()))
                .cloned()
                .collect();
            changed.sort_unstable();
            changed.dedup();
            changed
        }
        _ if old != new => vec![String::new()],
        _ => Vec::new(),
    }
}

impl<T: Clone + Send + Sync + 'static> ConfigReloader<T> {
    /// Create a new config reloader.
    ///
    /// - `config`: Reload trigger configuration
    /// - `shared`: Shared config to update on successful reload
    /// - `reload_fn`: Called to load a fresh config (re-reads file + env)
    /// - `validate_fn`: Called to validate before applying (return Err to reject)
    pub fn new(
        config: ReloaderConfig,
        shared: SharedConfig<T>,
        reload_fn: impl Fn() -> Result<T, BoxError> + Send + Sync + 'static,
        validate_fn: impl Fn(&T) -> Result<(), BoxError> + Send + Sync + 'static,
    ) -> Self {
        Self {
            config,
            shared,
            reload_fn: Arc::new(reload_fn),
            validate_fn: Arc::new(validate_fn),
            post_reload_hooks: Vec::new(),
            change_hooks: Vec::new(),
            notes: Vec::new(),
        }
    }

    /// Also reload when a file in `sources` is added, edited or removed, such
    /// as a directory of rules the config points at. Polled every
    /// `poll_interval`, and fixed for the life of the reloader.
    ///
    /// The files are noted here, so an edit made before [`start`](Self::start)
    /// is reloaded. An app that reads them before it builds the reloader takes
    /// a [`WatchNote`] first and gives it to [`with_note`](Self::with_note).
    #[must_use]
    pub fn with_sources(self, sources: impl IntoIterator<Item = WatchSource>) -> Self {
        self.with_note(WatchNote::take(sources))
    }

    /// [`with_sources`](Self::with_sources), with the files as `note` found
    /// them.
    #[must_use]
    pub fn with_note(mut self, note: WatchNote) -> Self {
        self.notes.push(note);
        self
    }

    /// Add a hook that runs after each successful reload.
    ///
    /// Use this to connect to the config registry:
    ///
    /// ```rust,no_run
    /// # use scalo::config::reloader::ConfigReloader;
    /// # use scalo::config::registry;
    /// // reloader.with_registry_update("my_app");
    /// ```
    #[must_use]
    pub fn with_post_reload_hook(mut self, hook: impl Fn(&T) + Send + Sync + 'static) -> Self {
        self.post_reload_hooks.push(Arc::new(hook));
        self
    }

    /// Add a hook that runs after each successful reload that changed a
    /// top-level section, with the names of the sections that changed, sorted,
    /// and the new config. A reload that changed none does not call it.
    ///
    /// The old and new config are compared as serialised JSON, so a field that
    /// serialises redacted or is skipped does not count as a change. A `T` that
    /// does not serialise to a map reports one empty name when it changed.
    #[must_use]
    pub fn with_change_hook(mut self, hook: impl Fn(&[String], &T) + Send + Sync + 'static) -> Self
    where
        T: serde::Serialize,
    {
        self.change_hooks.push(Arc::new(move |old: &T, new: &T| {
            let changed = changed_sections(old, new);
            if !changed.is_empty() {
                hook(&changed, new);
            }
        }));
        self
    }

    /// Connect to the config registry: after each successful reload,
    /// call `registry::update()` so listeners are notified and the
    /// registry reflects the new effective config.
    ///
    /// Requires `T: Serialize + Default`.
    #[must_use]
    pub fn with_registry_update(self, key: &str) -> Self
    where
        T: serde::Serialize + Default,
    {
        let key = key.to_string();
        self.with_post_reload_hook(move |config| {
            super::registry::update::<T>(&key, config);
        })
    }

    /// Start the reload loop in a background task.
    ///
    /// An edit to `config_path` made since the app first read it is reloaded on
    /// the first poll. `run_app` notes the file `--config` names before
    /// `load_config`, and [`load_typed`](super::load_typed) notes the one it is
    /// given. Any other file is taken as it stands now.
    ///
    /// Returns a `JoinHandle` that can be used to abort the reloader.
    /// The task runs until cancelled or the process exits.
    pub fn start(self) -> JoinHandle<()> {
        let has_file =
            self.config.config_path.is_some() || self.notes.iter().any(|note| !note.is_empty());
        let has_periodic = self.config.periodic_interval > Duration::ZERO;
        let has_sighup = self.config.enable_sighup;

        info!(
            file_watch = has_file,
            periodic = has_periodic,
            sighup = has_sighup,
            "Config reloader started"
        );

        tokio::spawn(async move {
            self.run_loop().await;
        })
    }

    /// Main reload loop -- waits for any trigger, then attempts reload.
    async fn run_loop(self) {
        #[cfg(feature = "shutdown")]
        let shutdown_token = crate::shutdown::token();

        let mut watch =
            ConfigWatch::new(self.config.config_path.clone(), self.config.poll_interval)
                .with_periodic(self.config.periodic_interval)
                .with_sighup(self.config.enable_sighup);
        for note in &self.notes {
            watch = watch.with_note(note.clone());
        }
        watch.prime_from_load().await;

        let mut last_reload = Instant::now();

        loop {
            // Check for global shutdown before waiting for next trigger
            #[cfg(feature = "shutdown")]
            if shutdown_token.is_cancelled() {
                info!("Config reloader stopping (shutdown)");
                return;
            }

            let trigger_result = {
                #[cfg(feature = "shutdown")]
                {
                    tokio::select! {
                        trigger = watch.next_trigger() => Some(trigger),
                        () = shutdown_token.cancelled() => None,
                    }
                }
                #[cfg(not(feature = "shutdown"))]
                {
                    Some(watch.next_trigger().await)
                }
            };

            let Some(trigger) = trigger_result else {
                info!("Config reloader stopping (shutdown)");
                return;
            };

            // A trigger inside the debounce window waits for it to end rather
            // than being dropped, so no change is lost to it.
            let ready_at = last_reload + self.config.debounce;
            if Instant::now() < ready_at {
                debug!("Debouncing config reload");
                #[cfg(feature = "shutdown")]
                {
                    tokio::select! {
                        () = tokio::time::sleep_until(ready_at.into()) => {}
                        () = shutdown_token.cancelled() => {
                            info!("Config reloader stopping (shutdown)");
                            return;
                        }
                    }
                }
                #[cfg(not(feature = "shutdown"))]
                tokio::time::sleep_until(ready_at.into()).await;
            }

            match trigger {
                ConfigTrigger::FileChanged => {
                    info!(
                        path = ?self.config.config_path,
                        "Config file changed, reloading"
                    );
                }
                ConfigTrigger::Periodic => {
                    info!("Periodic config reload triggered");
                }
                ConfigTrigger::Sighup => {
                    info!("SIGHUP received, reloading configuration");
                }
            }

            if self.do_reload() {
                watch.applied();
            }
            last_reload = Instant::now();
        }
    }

    /// Attempt to reload config: load -> validate -> update shared. Returns
    /// whether the new config went live.
    fn do_reload(&self) -> bool {
        match (self.reload_fn)() {
            Ok(new_config) => {
                if let Err(e) = (self.validate_fn)(&new_config) {
                    error!(error = %e, "Config reload validation failed, keeping current config");
                    #[cfg(feature = "metrics")]
                    metrics::counter!("config_reloads_total", "result" => "error").increment(1);
                    return false;
                }

                let old_config =
                    (!self.change_hooks.is_empty()).then(|| self.shared.read().clone());
                let old_version = self.shared.version();
                self.shared.update(new_config.clone());
                let new_version = self.shared.version();

                // Run post-reload hooks (registry update, etc.)
                for hook in &self.post_reload_hooks {
                    hook(&new_config);
                }
                if let Some(old_config) = &old_config {
                    for hook in &self.change_hooks {
                        hook(old_config, &new_config);
                    }
                }

                #[cfg(feature = "metrics")]
                metrics::counter!("config_reloads_total", "result" => "success").increment(1);

                info!(
                    old_version = old_version,
                    new_version = new_version,
                    "Configuration reloaded successfully"
                );
                true
            }
            Err(e) => {
                warn!(error = %e, "Config reload failed, keeping current config");
                #[cfg(feature = "metrics")]
                metrics::counter!("config_reloads_total", "result" => "error").increment(1);
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;
    use std::sync::atomic::{AtomicBool, Ordering};
    use tempfile::TempDir;

    #[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Loaded {
        value: String,
    }
    impl crate::config::flat_env::ApplyFlatEnv for Loaded {
        fn apply_flat_env(&mut self, _prefix: &str) {}
    }
    impl crate::config::flat_env::Normalize for Loaded {}

    #[derive(Clone, Debug, Default, PartialEq)]
    struct TestConfig {
        pub value: String,
    }

    #[test]
    fn test_reloader_config_defaults() {
        let config = ReloaderConfig::default();
        assert!(config.config_path.is_none());
        assert_eq!(config.poll_interval, Duration::from_secs(5));
        assert_eq!(config.periodic_interval, Duration::ZERO);
        assert_eq!(config.debounce, Duration::from_millis(500));
        assert!(config.enable_sighup);
    }

    #[tokio::test]
    async fn test_periodic_reload() {
        let shared = SharedConfig::new(TestConfig {
            value: "initial".into(),
        });
        let mut rx = shared.subscribe();

        let call_count = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let call_count_clone = call_count.clone();

        let reloader = ConfigReloader::new(
            ReloaderConfig {
                periodic_interval: Duration::from_millis(50),
                debounce: Duration::from_millis(10),
                enable_sighup: false,
                ..Default::default()
            },
            shared.clone(),
            move || {
                call_count_clone.fetch_add(1, Ordering::Relaxed);
                Ok(TestConfig {
                    value: "reloaded".into(),
                })
            },
            |_| Ok(()),
        );

        let handle = reloader.start();

        // Wait for at least one reload
        let result = tokio::time::timeout(Duration::from_secs(2), rx.changed()).await;
        assert!(result.is_ok(), "Should receive reload notification");

        assert_eq!(shared.read().value, "reloaded");
        assert!(shared.version() >= 1);
        assert!(call_count.load(Ordering::Relaxed) >= 1);

        handle.abort();
    }

    /// A rule file edited after `with_sources` and before `start` is reloaded.
    #[tokio::test]
    async fn a_source_edited_before_the_start_is_applied() {
        let dir = TempDir::new().unwrap();
        let rule = dir.path().join("a.yaml");
        fs::write(&rule, "first").unwrap();
        let shared = SharedConfig::new(TestConfig {
            value: "first".into(),
        });
        let mut rx = shared.subscribe();
        let read = rule.clone();
        let reloader = ConfigReloader::new(
            ReloaderConfig {
                poll_interval: Duration::from_millis(20),
                debounce: Duration::from_millis(10),
                enable_sighup: false,
                ..Default::default()
            },
            shared.clone(),
            move || {
                Ok(TestConfig {
                    value: fs::read_to_string(&read)?,
                })
            },
            |_| Ok(()),
        )
        .with_sources([WatchSource::dir(dir.path(), &["yaml"])]);
        fs::write(&rule, "second one").unwrap();

        let handle = reloader.start();
        let changed = tokio::time::timeout(Duration::from_secs(5), rx.changed()).await;
        assert!(changed.is_ok(), "the edit is reloaded");
        assert_eq!(shared.read().value, "second one");
        handle.abort();
    }

    #[tokio::test]
    async fn an_edit_between_the_load_and_the_start_is_applied() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("config.yaml");
        fs::write(&path, "value: first\n").unwrap();
        let load = {
            let path = path.to_string_lossy().into_owned();
            move || crate::config::load_typed::<Loaded>(Some(&path), "RELOADBASE")
        };
        let shared = SharedConfig::new(load().unwrap());
        let mut rx = shared.subscribe();
        // The app is still starting when the file changes.
        fs::write(&path, "value: second one\n").unwrap();

        let handle = ConfigReloader::new(
            ReloaderConfig {
                config_path: Some(path.clone()),
                poll_interval: Duration::from_millis(20),
                debounce: Duration::from_millis(10),
                enable_sighup: false,
                ..Default::default()
            },
            shared.clone(),
            move || Ok(load()?),
            |_| Ok(()),
        )
        .start();
        let changed = tokio::time::timeout(Duration::from_secs(10), rx.changed()).await;
        assert!(changed.is_ok(), "the edit was never applied");
        assert_eq!(shared.read().value, "second one");
        // With nothing edited since, nothing more fires.
        let quiet = tokio::time::timeout(Duration::from_millis(200), rx.changed()).await;
        assert!(quiet.is_err(), "a second reload with no edit");
        handle.abort();
    }

    /// A file change reloads, including one inside the debounce window, which
    /// is applied once the window ends rather than dropped.
    #[tokio::test]
    async fn test_file_change_triggers_reload() {
        for debounce_ms in [10_u64, 1_000] {
            let dir = TempDir::new().unwrap();
            let config_path = dir.path().join("config.yaml");
            fs::write(&config_path, "initial content").unwrap();

            let shared = SharedConfig::new(TestConfig {
                value: "initial".into(),
            });
            let mut rx = shared.subscribe();

            let path_for_reload = config_path.clone();
            let reloader = ConfigReloader::new(
                ReloaderConfig {
                    config_path: Some(config_path.clone()),
                    poll_interval: Duration::from_millis(20),
                    debounce: Duration::from_millis(debounce_ms),
                    enable_sighup: false,
                    ..Default::default()
                },
                shared.clone(),
                move || {
                    let content = fs::read_to_string(&path_for_reload).unwrap_or_default();
                    Ok(TestConfig { value: content })
                },
                |_| Ok(()),
            );

            let handle = reloader.start();

            // A write before the watcher's priming read becomes its baseline,
            // so write again until a change is applied.
            let applied = tokio::time::timeout(Duration::from_secs(10), async {
                for n in 0_u32.. {
                    let mut file = fs::OpenOptions::new()
                        .write(true)
                        .truncate(true)
                        .open(&config_path)
                        .unwrap();
                    file.write_all(format!("updated content {n}").as_bytes())
                        .unwrap();
                    file.sync_all().unwrap();
                    let wait = Duration::from_millis(200 + debounce_ms);
                    if tokio::time::timeout(wait, rx.changed()).await.is_ok() {
                        return;
                    }
                }
            })
            .await;
            assert!(
                applied.is_ok(),
                "debounce {debounce_ms} ms: the change was never applied"
            );
            assert!(shared.read().value.starts_with("updated content "));

            handle.abort();
        }
    }

    /// The change hook gets the sorted top-level sections that differ, and the
    /// new config, only after a reload that went live and changed one.
    #[test]
    fn the_change_hook_lists_the_sections_that_changed() {
        use serde_json::{Value, json};

        type Reload = Result<Value, &'static str>;
        let cases: [(&str, Value, Reload, bool, Option<Vec<&str>>); 10] = [
            (
                "one section",
                json!({"kafka": {"group": "a"}, "logger": {"level": "info"}}),
                Ok(json!({"kafka": {"group": "b"}, "logger": {"level": "info"}})),
                true,
                Some(vec!["kafka"]),
            ),
            (
                "two sections, sorted",
                json!({"a": 1, "b": 1, "c": 1}),
                Ok(json!({"a": 2, "b": 1, "c": 2})),
                true,
                Some(vec!["a", "c"]),
            ),
            (
                "a change deep inside names its top-level section",
                json!({"kafka": {"tls": {"ca": "x"}}}),
                Ok(json!({"kafka": {"tls": {"ca": "y"}}})),
                true,
                Some(vec!["kafka"]),
            ),
            (
                "a section added",
                json!({"a": 1}),
                Ok(json!({"a": 1, "b": 1})),
                true,
                Some(vec!["b"]),
            ),
            (
                "a section removed",
                json!({"a": 1, "b": 1}),
                Ok(json!({"a": 1})),
                true,
                Some(vec!["b"]),
            ),
            (
                "nothing changed",
                json!({"a": 1}),
                Ok(json!({"a": 1})),
                true,
                None,
            ),
            (
                "a config that is not a map and changed",
                json!(1),
                Ok(json!(2)),
                true,
                Some(vec![""]),
            ),
            (
                "a config that is not a map and did not change",
                json!(1),
                Ok(json!(1)),
                true,
                None,
            ),
            (
                "validation rejects the change",
                json!({"a": 1}),
                Ok(json!({"a": 2})),
                false,
                None,
            ),
            (
                "the reload fails",
                json!({"a": 1}),
                Err("load failed"),
                true,
                None,
            ),
        ];
        for (name, old, reload, valid, want) in cases {
            let seen: Arc<std::sync::Mutex<Vec<(Vec<String>, Value)>>> = Arc::default();
            let recorded = seen.clone();
            let next = reload.clone();
            let reloader = ConfigReloader::new(
                ReloaderConfig::default(),
                SharedConfig::new(old),
                move || next.clone().map_err(Into::into),
                move |_| if valid { Ok(()) } else { Err("invalid".into()) },
            )
            .with_change_hook(move |changed, new| {
                recorded
                    .lock()
                    .unwrap()
                    .push((changed.to_vec(), new.clone()));
            });

            reloader.do_reload();

            let calls = seen.lock().unwrap();
            match (want, reload) {
                (Some(want), Ok(new)) => {
                    let want: Vec<String> = want.into_iter().map(String::from).collect();
                    assert_eq!(*calls, [(want, new)], "{name}");
                }
                _ => assert!(calls.is_empty(), "{name}: hook called with {calls:?}"),
            }
        }
    }

    #[tokio::test]
    async fn test_validation_failure_preserves_config() {
        let shared = SharedConfig::new(TestConfig {
            value: "good".into(),
        });

        let should_fail = Arc::new(AtomicBool::new(true));
        let should_fail_clone = should_fail.clone();

        let reloader = ConfigReloader::new(
            ReloaderConfig {
                periodic_interval: Duration::from_millis(50),
                debounce: Duration::from_millis(10),
                enable_sighup: false,
                ..Default::default()
            },
            shared.clone(),
            || {
                Ok(TestConfig {
                    value: "bad".into(),
                })
            },
            move |_cfg| {
                if should_fail_clone.load(Ordering::Relaxed) {
                    Err("validation failed".into())
                } else {
                    Ok(())
                }
            },
        );

        let handle = reloader.start();

        // Let a few reload attempts happen (all should fail validation)
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Config should still be the original
        assert_eq!(shared.read().value, "good");
        assert_eq!(shared.version(), 0);

        handle.abort();
    }

    #[tokio::test]
    async fn test_reload_fn_error_preserves_config() {
        let shared = SharedConfig::new(TestConfig {
            value: "good".into(),
        });

        let reloader = ConfigReloader::new(
            ReloaderConfig {
                periodic_interval: Duration::from_millis(50),
                debounce: Duration::from_millis(10),
                enable_sighup: false,
                ..Default::default()
            },
            shared.clone(),
            || Err("load failed".into()),
            |_| Ok(()),
        );

        let handle = reloader.start();

        // Let a few reload attempts happen
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Config should still be the original
        assert_eq!(shared.read().value, "good");
        assert_eq!(shared.version(), 0);

        handle.abort();
    }
}
