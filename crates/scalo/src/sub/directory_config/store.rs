// Project:   scalo
// File:      crates/scalo/src/sub/directory_config/store.rs
// Purpose:   Core DirectoryConfigStore implementation
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::RwLock;
use tokio::sync::broadcast;

use crate::directory_config::error::{DirectoryConfigError, DirectoryConfigResult};
use crate::directory_config::refresh::refresh_loop;
use crate::directory_config::types::{
    ChangeEvent, ChangeOperation, DirectoryConfigStoreConfig, WriteMode, WriteResult,
};

/// Table cache: table name -> parsed YAML value.
pub(crate) type TableCache = Arc<RwLock<HashMap<String, serde_json::Value>>>;

/// Timestamp cache: table name -> last modified time (for change detection).
pub(crate) type TimestampCache = Arc<RwLock<HashMap<String, std::time::SystemTime>>>;

/// Directory-based config store with YAML files as tables.
///
/// Each YAML file in the configured directory represents a "table".
/// Files are cached in memory and refreshed by background polling.
/// Write operations use advisory file locking and optionally commit
/// changes via git.
#[derive(Debug)]
pub struct DirectoryConfigStore {
    config: DirectoryConfigStoreConfig,
    cache: TableCache,
    timestamps: TimestampCache,
    write_mode: WriteMode,
    change_tx: broadcast::Sender<ChangeEvent>,
    shutdown_tx: Option<tokio::sync::oneshot::Sender<()>>,
    /// Held from a read of the files to the cache's update, by an edit and by a
    /// refresh, so neither puts an older table over the other's.
    edits: Arc<tokio::sync::Mutex<()>>,
    /// Held through an edit and its commit, so this store's edits are committed
    /// one at a time and in order.
    commits: Arc<tokio::sync::Mutex<()>>,
}

impl DirectoryConfigStore {
    /// Create a new store. Validates the directory exists and detects write mode.
    /// Does NOT start background refresh -- call `start()` for that.
    pub async fn new(config: DirectoryConfigStoreConfig) -> DirectoryConfigResult<Self> {
        let dir = &config.directory;

        if !dir.exists() || !dir.is_dir() {
            return Err(DirectoryConfigError::DirectoryNotFound(
                dir.display().to_string(),
            ));
        }

        let write_mode = detect_write_mode(dir, config.git_enabled);
        let cache: TableCache = Arc::new(RwLock::new(HashMap::new()));
        let timestamps: TimestampCache = Arc::new(RwLock::new(HashMap::new()));

        // Broadcast channel for change events (capacity 64, dropped events are OK)
        let (change_tx, _) = broadcast::channel(64);

        let store = Self {
            config,
            cache: cache.clone(),
            timestamps: timestamps.clone(),
            write_mode,
            change_tx,
            shutdown_tx: None,
            edits: Arc::default(),
            commits: Arc::default(),
        };

        // Initial load
        load_all_tables(&store.config.directory, &cache, &timestamps).await?;

        tracing::info!(
            directory = %store.config.directory.display(),
            write_mode = ?store.write_mode,
            tables = store.cache.read().len(),
            "DirectoryConfigStore initialised"
        );

        Ok(store)
    }

    /// Start background polling refresh.
    pub async fn start(&mut self) -> DirectoryConfigResult<()> {
        if self.shutdown_tx.is_some() {
            return Err(DirectoryConfigError::AlreadyRunning);
        }

        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel();
        self.shutdown_tx = Some(shutdown_tx);

        let cache = self.cache.clone();
        let timestamps = self.timestamps.clone();
        let edits = Arc::clone(&self.edits);
        let directory = self.config.directory.clone();
        let interval = self.config.refresh_interval;
        let change_tx = self.change_tx.clone();

        tokio::spawn(async move {
            refresh_loop(
                cache,
                timestamps,
                edits,
                directory,
                interval,
                change_tx,
                shutdown_rx,
            )
            .await;
        });

        tracing::info!(
            interval_secs = self.config.refresh_interval.as_secs(),
            "Background refresh started"
        );

        Ok(())
    }

    /// Stop background polling refresh.
    pub async fn stop(&mut self) -> DirectoryConfigResult<()> {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
            tracing::info!("Background refresh stopped");
            Ok(())
        } else {
            Err(DirectoryConfigError::NotStarted)
        }
    }

    /// List all table names (YAML filenames without extension).
    pub async fn list_tables(&self) -> Vec<String> {
        let cache = self.cache.read();
        let mut tables: Vec<String> = cache.keys().cloned().collect();
        tables.sort();
        tables
    }

    /// Get the entire contents of a table as an untyped value.
    ///
    /// Tables parse with [`crate::yaml::Profile::Data`]: a plain `0123` or
    /// `1_000` is a number here, so quote values that must stay text.
    ///
    /// Table names may include subdirectory prefixes (e.g. `loaders/orders-loader`).
    pub async fn get(&self, table: &str) -> DirectoryConfigResult<serde_json::Value> {
        validate_table_name(table)?;
        let table = normalize_table_name(table);
        let cache = self.cache.read();
        cache
            .get(table)
            .cloned()
            .ok_or_else(|| DirectoryConfigError::TableNotFound(table.to_string()))
    }

    /// Get a specific key from a table using dot-notation path.
    ///
    /// For example, `get_key("loaders/orders-loader", "kafka.brokers")` navigates
    /// into the nested YAML structure. Dot separates keys, slash separates
    /// subdirectory path components in the table name.
    pub async fn get_key(
        &self,
        table: &str,
        key: &str,
    ) -> DirectoryConfigResult<serde_json::Value> {
        let value = self.get(table).await?;
        let table = normalize_table_name(table);
        navigate_yaml(&value, key).ok_or_else(|| DirectoryConfigError::KeyNotFound {
            table: table.to_string(),
            key: key.to_string(),
        })
    }

    /// Deserialise a table into a typed struct.
    ///
    /// Table names may include subdirectory prefixes (e.g. `loaders/orders-loader`).
    pub async fn get_as<T: serde::de::DeserializeOwned>(
        &self,
        table: &str,
    ) -> DirectoryConfigResult<T> {
        let value = self.get(table).await?;
        let table = normalize_table_name(table);
        serde_json::from_value(value).map_err(|e| DirectoryConfigError::ParseError {
            file: table.to_string(),
            message: e.to_string(),
        })
    }

    /// Set a key in a table. Creates the table file if it doesn't exist.
    ///
    /// Returns `ReadOnly` error if the store is not writable, and
    /// `KeyPathConflict` if a node on the key path holds a non-mapping value.
    /// A refused write leaves the file, the cache and git untouched and
    /// broadcasts no change.
    pub async fn set(
        &self,
        table: &str,
        key: &str,
        value: serde_json::Value,
        message: Option<&str>,
    ) -> DirectoryConfigResult<WriteResult> {
        self.check_writable()?;
        validate_table_name(table)?;

        let table = normalize_table_name(table);
        let file_path = self.table_path(table);

        // Auto-create parent directories for subdirectory tables
        if let Some(parent) = file_path.parent()
            && !parent.exists()
        {
            tokio::fs::create_dir_all(parent).await?;
        }

        let committing = Arc::clone(&self.commits).lock_owned().await;
        let editing = self.edits.lock().await;
        let doc = edit_table(&file_path, true, |doc| {
            // A conflict placed nothing, so nothing is written or broadcast.
            set_yaml_key(doc, key, value).map_err(|prefix| DirectoryConfigError::KeyPathConflict {
                table: table.to_string(),
                key: key.to_string(),
                holder: if prefix.is_empty() {
                    table.to_string()
                } else {
                    format!("{table}.{prefix}")
                },
            })
        })?;

        {
            let mut cache = self.cache.write();
            cache.insert(table.to_string(), doc);
        }
        drop(editing);

        // Before the commit, so a caller that goes away during it, or a commit that
        // fails, leaves no change in service that nobody was told of.
        let _ = self.change_tx.send(ChangeEvent {
            table: table.to_string(),
            operation: ChangeOperation::Updated,
        });

        let (branch, commit) = self.maybe_git_commit(table, message, committing).await?;
        Ok(WriteResult {
            table: table.to_string(),
            operation: ChangeOperation::Updated,
            branch,
            commit,
        })
    }

    /// Delete a key from a table.
    ///
    /// Returns `ReadOnly` error if the store is not writable.
    /// Returns `TableNotFound` if the table doesn't exist.
    /// Returns `KeyNotFound` if the key doesn't exist.
    pub async fn delete_key(
        &self,
        table: &str,
        key: &str,
        message: Option<&str>,
    ) -> DirectoryConfigResult<WriteResult> {
        self.check_writable()?;
        validate_table_name(table)?;

        let table = normalize_table_name(table);
        let file_path = self.table_path(table);
        if !file_path.exists() {
            return Err(DirectoryConfigError::TableNotFound(table.to_string()));
        }

        let committing = Arc::clone(&self.commits).lock_owned().await;
        let editing = self.edits.lock().await;
        let doc = edit_table(&file_path, false, |doc| {
            if remove_yaml_key(doc, key) {
                return Ok(());
            }
            Err(DirectoryConfigError::KeyNotFound {
                table: table.to_string(),
                key: key.to_string(),
            })
        })?;

        {
            let mut cache = self.cache.write();
            cache.insert(table.to_string(), doc);
        }
        drop(editing);

        let _ = self.change_tx.send(ChangeEvent {
            table: table.to_string(),
            operation: ChangeOperation::Deleted,
        });

        let (branch, commit) = self.maybe_git_commit(table, message, committing).await?;
        Ok(WriteResult {
            table: table.to_string(),
            operation: ChangeOperation::Deleted,
            branch,
            commit,
        })
    }

    /// Subscribe to change events for a specific table (or all tables).
    ///
    /// Returns a broadcast receiver that receives `ChangeEvent`s.
    /// Pass an empty string to receive events for all tables.
    #[must_use]
    pub fn on_change(&self) -> broadcast::Receiver<ChangeEvent> {
        self.change_tx.subscribe()
    }

    /// Get the current write mode.
    #[must_use]
    pub fn write_mode(&self) -> WriteMode {
        self.write_mode
    }

    /// Check if this store is backed by a git repository.
    #[must_use]
    pub fn is_git(&self) -> bool {
        self.write_mode == WriteMode::GitCommit
    }

    /// Get the current git branch name (requires `directory-config-git` feature).
    #[cfg(feature = "directory-config-git")]
    #[must_use]
    pub fn current_branch(&self) -> Option<String> {
        crate::directory_config::git::git_current_branch(&self.config.directory)
    }

    /// List all git branches (requires `directory-config-git` feature).
    #[cfg(feature = "directory-config-git")]
    pub fn list_branches(&self) -> DirectoryConfigResult<Vec<String>> {
        if !self.is_git() {
            return Err(DirectoryConfigError::NotGitRepo);
        }
        crate::directory_config::git::git_list_branches(&self.config.directory)
    }

    /// Switch to a git branch, optionally creating it (requires `directory-config-git` feature).
    ///
    /// Fails while an edit is being written or committed, because the switch
    /// would discard it. Try again once the edit has returned.
    #[cfg(feature = "directory-config-git")]
    pub fn switch_branch(&self, branch: &str, create: bool) -> DirectoryConfigResult<()> {
        if !self.is_git() {
            return Err(DirectoryConfigError::NotGitRepo);
        }
        let _switching = self.commits.try_lock().map_err(|_| {
            DirectoryConfigError::GitError("an edit is under way, so the branch stays".to_string())
        })?;
        crate::directory_config::git::git_switch_branch(&self.config.directory, branch, create)
    }

    // --- Internal helpers ---

    fn check_writable(&self) -> DirectoryConfigResult<()> {
        if self.write_mode == WriteMode::ReadOnly {
            return Err(DirectoryConfigError::ReadOnly);
        }
        Ok(())
    }

    /// Resolve the on-disk path for a table name.
    ///
    /// Supports subdirectory table names (e.g. `loaders/orders-loader`).
    /// Checks for `.yaml` first, falls back to `.yml` if it exists.
    /// For new files (writes), always uses `.yaml`.
    fn table_path(&self, table: &str) -> PathBuf {
        let table = normalize_table_name(table);
        let yaml_path = self.config.directory.join(format!("{table}.yaml"));
        if yaml_path.exists() {
            return yaml_path;
        }
        let yml_path = self.config.directory.join(format!("{table}.yml"));
        if yml_path.exists() {
            return yml_path;
        }
        // Default to .yaml for new files
        yaml_path
    }

    #[cfg_attr(
        not(feature = "directory-config-git"),
        allow(
            unused_variables,
            reason = "read only with the `directory-config-git` feature"
        )
    )]
    async fn maybe_git_commit(
        &self,
        table: &str,
        message: Option<&str>,
        committing: tokio::sync::OwnedMutexGuard<()>,
    ) -> DirectoryConfigResult<(Option<String>, Option<String>)> {
        if self.write_mode != WriteMode::GitCommit {
            return Ok((None, None));
        }

        #[cfg(feature = "directory-config-git")]
        {
            let table = normalize_table_name(table);
            let default_msg = format!("config: update {table}");
            let msg = message.unwrap_or(&default_msg).to_string();

            // Resolve actual filename on disk (may be .yml)
            let file_path = self.table_path(table);
            let filename = file_path
                .strip_prefix(&self.config.directory)
                .unwrap_or(&file_path)
                .to_string_lossy()
                .to_string();

            let config = self.config.clone();
            tokio::task::spawn_blocking(move || {
                // Held in here, so a caller that goes away lets no edit in early.
                let _committing = committing;
                let commit_hash = crate::directory_config::git::git_add_and_commit(
                    &config.directory,
                    &filename,
                    &msg,
                    &config.git_author_name,
                    &config.git_author_email,
                )?;
                if config.git_push {
                    crate::directory_config::git::git_push(&config.directory)?;
                }
                let branch = crate::directory_config::git::git_current_branch(&config.directory);
                Ok((branch, Some(commit_hash)))
            })
            .await
            .map_err(|e| DirectoryConfigError::GitError(format!("the commit stopped: {e}")))?
        }

        #[cfg(not(feature = "directory-config-git"))]
        Ok((None, None))
    }
}

// --- Free functions ---

/// Validate a table name.
///
/// Table names may contain forward slashes for subdirectory access
/// (e.g. `loaders/orders-loader`). Rejects path traversal (`..`),
/// leading slashes, backslashes, and empty segments.
pub(crate) fn validate_table_name(table: &str) -> DirectoryConfigResult<()> {
    let trimmed = table.trim_matches('/');
    if trimmed.is_empty() {
        return Err(DirectoryConfigError::InvalidTableName(
            "table name is empty".to_string(),
        ));
    }
    if table.contains('\\') {
        return Err(DirectoryConfigError::InvalidTableName(
            "backslash not allowed".to_string(),
        ));
    }
    for segment in trimmed.split('/') {
        if segment.is_empty() {
            return Err(DirectoryConfigError::InvalidTableName(
                "empty path segment".to_string(),
            ));
        }
        if segment == ".." {
            return Err(DirectoryConfigError::InvalidTableName(
                "path traversal not allowed".to_string(),
            ));
        }
        if segment == "." {
            return Err(DirectoryConfigError::InvalidTableName(
                "current directory reference not allowed".to_string(),
            ));
        }
    }
    Ok(())
}

/// Normalise a table name by stripping leading/trailing slashes.
fn normalize_table_name(table: &str) -> &str {
    table.trim_matches('/')
}

/// Detect write mode for the directory.
fn detect_write_mode(dir: &Path, git_enabled: bool) -> WriteMode {
    // Check writability by attempting to create a temp file
    let probe = dir.join(".dcs_write_probe");
    match std::fs::File::create(&probe) {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
        }
        Err(_) => return WriteMode::ReadOnly,
    }

    // Check for git repo
    if git_enabled && dir.join(".git").exists() {
        WriteMode::GitCommit
    } else {
        WriteMode::DirectWrite
    }
}

/// Load all YAML files from directory (recursively) into cache.
///
/// Table names are derived from relative paths within the root directory.
/// Files at the root are named by their stem (e.g. `orders-loader.yaml` -> `orders-loader`).
/// Files in subdirectories include the path prefix (e.g. `loaders/orders-loader.yaml` -> `loaders/orders-loader`).
pub(crate) async fn load_all_tables(
    dir: &Path,
    cache: &TableCache,
    timestamps: &TimestampCache,
) -> DirectoryConfigResult<()> {
    let mut new_cache = HashMap::new();
    let mut new_timestamps = HashMap::new();

    load_tables_recursive(
        dir,
        dir,
        cache,
        timestamps,
        &mut new_cache,
        &mut new_timestamps,
    )
    .await?;

    // Kept past the lock, which a reader waits on while the old tables are freed.
    let _old = std::mem::replace(&mut *cache.write(), new_cache);
    {
        let mut ts_w = timestamps.write();
        *ts_w = new_timestamps;
    }

    Ok(())
}

/// Recursively walk a directory tree loading YAML files.
async fn load_tables_recursive(
    root: &Path,
    current: &Path,
    cache: &TableCache,
    timestamps: &TimestampCache,
    new_cache: &mut HashMap<String, serde_json::Value>,
    new_timestamps: &mut HashMap<String, std::time::SystemTime>,
) -> DirectoryConfigResult<()> {
    let mut entries = tokio::fs::read_dir(current).await?;

    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let file_type = entry.file_type().await?;

        // Skip hidden files/directories (e.g. .git)
        if path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n.starts_with('.'))
        {
            continue;
        }

        if file_type.is_dir() {
            Box::pin(load_tables_recursive(
                root,
                &path,
                cache,
                timestamps,
                new_cache,
                new_timestamps,
            ))
            .await?;
            continue;
        }

        let ext = path.extension().and_then(|e| e.to_str());
        if !matches!(ext, Some("yaml" | "yml")) {
            continue;
        }

        // Derive table name from relative path (minus extension)
        let rel = path.strip_prefix(root).unwrap_or(&path);
        let table_name = rel.with_extension("").to_string_lossy().replace('\\', "/");

        if table_name.is_empty() {
            continue;
        }

        let modified = entry
            .metadata()
            .await
            .ok()
            .and_then(|m| m.modified().ok())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);

        let read = match read_table(&path).await {
            Ok(contents) => parse_table(&contents, &path),
            // Deleted since it was listed.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => Err(e.into()),
        };
        match read {
            Ok(value) => {
                new_cache.insert(table_name.clone(), value);
                new_timestamps.insert(table_name, modified);
            }
            Err(e) => {
                tracing::warn!(
                    file = %path.display(),
                    error = %e,
                    "Can't read this table, keeping the last good one"
                );
                let existing = cache.read();
                if let Some(existing_value) = existing.get(&table_name) {
                    new_cache.insert(table_name.clone(), existing_value.clone());
                }
                if let Some(ts) = timestamps.read().get(&table_name) {
                    new_timestamps.insert(table_name, *ts);
                }
            }
        }
    }

    Ok(())
}

/// Parse one table file. Tables are operator data, so they take the data budget.
fn parse_table(contents: &str, path: &Path) -> DirectoryConfigResult<serde_json::Value> {
    crate::yaml::to_value(
        contents,
        &path.display().to_string(),
        crate::yaml::Profile::Data,
    )
    .map_err(|e| DirectoryConfigError::ParseError {
        file: path.display().to_string(),
        message: e.message().to_string(),
    })
}

/// A table file's text, read on the async runtime.
async fn read_table(path: &Path) -> std::io::Result<String> {
    table_text(
        path,
        crate::capped_read::read_async(path, table_limit()).await?,
    )
}

/// The largest table file read, the YAML data profile's limit.
fn table_limit() -> usize {
    crate::yaml::Profile::Data
        .max_input_bytes()
        .unwrap_or(usize::MAX)
}

/// A table file's text from a read capped at [`table_limit`].
fn table_text(path: &Path, read: Option<Vec<u8>>) -> std::io::Result<String> {
    let bytes = read.ok_or_else(|| crate::capped_read::too_large(path, table_limit()))?;
    String::from_utf8(bytes).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// Read the table at `path`, apply `edit` and write it back, all under one
/// advisory lock, so an edit by another process isn't written over. With
/// `create`, a file that isn't there starts as an empty table. An `edit` that
/// fails leaves the file as it was.
///
/// Every step uses the handle the lock is on. Windows refuses a read through
/// another one.
fn edit_table(
    path: &Path,
    create: bool,
    edit: impl FnOnce(&mut serde_json::Value) -> DirectoryConfigResult<()>,
) -> DirectoryConfigResult<serde_json::Value> {
    use std::io::{Seek, SeekFrom, Write};

    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(create)
        .truncate(false)
        .open(path)?;
    // Held until `file` drops.
    file.lock().map_err(DirectoryConfigError::IoError)?;

    let text = table_text(path, crate::capped_read::read_from(&file, table_limit())?)?;
    let mut doc = if text.is_empty() {
        serde_json::Value::Object(serde_json::Map::new())
    } else {
        parse_table(&text, path)?
    };
    edit(&mut doc)?;
    let yaml = crate::yaml::to_string(&doc)
        .map_err(|e| DirectoryConfigError::SerializationError(e.message().to_string()))?;

    let mut put = |text: &str| {
        file.seek(SeekFrom::Start(0))?;
        file.write_all(text.as_bytes())?;
        file.set_len(text.len() as u64)?;
        file.sync_data()
    };
    if let Err(e) = put(&yaml) {
        // A full disk can cut the new text short. The old one still has its room.
        if let Err(undo) = put(&text) {
            tracing::error!(file = %path.display(), error = %undo, "Can't put the table back");
        }
        return Err(e.into());
    }
    Ok(doc)
}

/// Navigate a table value using dot-notation key path.
fn navigate_yaml(value: &serde_json::Value, key: &str) -> Option<serde_json::Value> {
    let mut current = value;
    for part in key.split('.') {
        current = current.as_object()?.get(part)?;
    }
    Some(current.clone())
}

/// Set a value at a dot-notation key path in a table value.
///
/// A null node is absent, not a value, so it becomes a mapping the same way a
/// missing one does. Any other non-mapping node on the path is a conflict: the
/// document is left untouched and the dotted prefix of the offending node is
/// returned (empty for the document root).
fn set_yaml_key(
    doc: &mut serde_json::Value,
    key: &str,
    value: serde_json::Value,
) -> Result<(), String> {
    let parts: Vec<&str> = key.split('.').collect();

    // Find the conflict before touching anything, so a refusal changes nothing.
    let mut probe = &*doc;
    for (i, part) in parts.iter().enumerate() {
        match probe {
            serde_json::Value::Null => break,
            serde_json::Value::Object(map) => match map.get(*part) {
                Some(next) if i < parts.len() - 1 => probe = next,
                _ => break,
            },
            _ => return Err(parts[..i].join(".")),
        }
    }

    let mut current = doc;
    for (i, part) in parts.iter().enumerate() {
        if current.is_null() {
            *current = serde_json::Value::Object(serde_json::Map::new());
        }
        let serde_json::Value::Object(map) = current else {
            return Err(parts[..i].join("."));
        };
        if i == parts.len() - 1 {
            map.insert((*part).to_string(), value);
            return Ok(());
        }
        current = map
            .entry((*part).to_string())
            .or_insert_with(|| serde_json::Value::Object(serde_json::Map::new()));
    }

    Ok(())
}

/// Remove a key at a dot-notation path. Returns true if the key existed.
fn remove_yaml_key(doc: &mut serde_json::Value, key: &str) -> bool {
    let Some((parent_path, last_key)) = key.rsplit_once('.') else {
        return doc
            .as_object_mut()
            .is_some_and(|map| map.remove(key).is_some());
    };

    let mut current = doc;
    for part in parent_path.split('.') {
        match current.as_object_mut().and_then(|map| map.get_mut(part)) {
            Some(next) => current = next,
            None => return false,
        }
    }
    current
        .as_object_mut()
        .is_some_and(|map| map.remove(last_key).is_some())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(text: &str) -> DirectoryConfigResult<serde_json::Value> {
        parse_table(text, Path::new("test.yaml"))
    }

    /// An edit whose caller goes away while a reader has the cache is committed.
    #[cfg(feature = "directory-config-git")]
    #[tokio::test]
    async fn a_cancelled_edit_is_committed() {
        let dir = tempfile::tempdir().unwrap();
        let repo = git2::Repository::init(dir.path()).unwrap();
        let store = DirectoryConfigStore::new(DirectoryConfigStoreConfig {
            directory: dir.path().to_path_buf(),
            git_enabled: true,
            git_push: false,
            ..Default::default()
        })
        .await
        .unwrap();
        std::thread::scope(|scope| {
            let (reading, is_reading) = std::sync::mpsc::channel();
            let cache = &store.cache;
            scope.spawn(move || {
                let _cache = cache.read();
                reading.send(()).unwrap();
                std::thread::sleep(std::time::Duration::from_millis(50));
            });
            is_reading.recv().unwrap();
            let edit = std::pin::pin!(store.set("limits", "max", 7.into(), None));
            let mut waiting = std::task::Context::from_waker(std::task::Waker::noop());
            // Its caller goes away here, the commit running or done.
            let _ = edit.poll(&mut waiting);
        });
        // Free once the commit is done.
        drop(store.commits.lock().await);
        let tree = repo.head().unwrap().peel_to_tree().unwrap();
        assert!(tree.get_name("limits.yaml").is_some(), "the edit is in git");
    }

    #[test]
    fn test_navigate_yaml() {
        let yaml: serde_json::Value = table(
            r"
            database:
              host: localhost
              port: 5432
            name: test
            ",
        )
        .unwrap();

        assert_eq!(
            navigate_yaml(&yaml, "name"),
            Some(serde_json::Value::String("test".to_string()))
        );
        assert_eq!(
            navigate_yaml(&yaml, "database.host"),
            Some(serde_json::Value::String("localhost".to_string()))
        );
        assert!(navigate_yaml(&yaml, "missing").is_none());
        assert!(navigate_yaml(&yaml, "database.missing").is_none());
    }

    #[test]
    fn test_set_yaml_key() {
        let mut doc = serde_json::Value::Object(serde_json::Map::new());

        set_yaml_key(
            &mut doc,
            "name",
            serde_json::Value::String("test".to_string()),
        )
        .unwrap();
        assert_eq!(
            navigate_yaml(&doc, "name"),
            Some(serde_json::Value::String("test".to_string()))
        );

        // Nested key
        set_yaml_key(
            &mut doc,
            "database.host",
            serde_json::Value::String("localhost".to_string()),
        )
        .unwrap();
        assert_eq!(
            navigate_yaml(&doc, "database.host"),
            Some(serde_json::Value::String("localhost".to_string()))
        );
    }

    #[test]
    fn set_yaml_key_refuses_to_overwrite_a_scalar_parent() {
        // `database: localhost`, then set("database.host"): the leaf's parent
        // is a scalar, so the value has nowhere to go.
        let mut doc: serde_json::Value = table("database: localhost").unwrap();

        let holder = set_yaml_key(
            &mut doc,
            "database.host",
            serde_json::Value::String("10.0.0.1".to_string()),
        )
        .expect_err("a scalar parent must refuse the write");

        assert_eq!(holder, "database");
        assert_eq!(
            navigate_yaml(&doc, "database"),
            Some(serde_json::Value::String("localhost".to_string())),
            "a refused write leaves the document alone"
        );
    }

    /// A scalar anywhere on the path refuses the write, not only the leaf's
    /// parent, and the document is left as it was.
    #[test]
    fn set_yaml_key_refuses_a_scalar_grandparent() {
        let mut doc = table("database: localhost\n").unwrap();
        let before = doc.clone();

        let holder = set_yaml_key(&mut doc, "database.primary.host", "10.0.0.1".into())
            .expect_err("a scalar grandparent must refuse the write");

        assert_eq!(holder, "database");
        assert_eq!(doc, before, "a refused write leaves the document alone");
    }

    /// Writers of one table through two stores, as two processes have, each keep
    /// the others' keys, in the file and in their own cache.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_sets_keep_every_key() {
        const KEYS: usize = 40;
        let tmp = tempfile::tempdir().unwrap();
        let config = DirectoryConfigStoreConfig {
            directory: tmp.path().to_path_buf(),
            git_enabled: false,
            ..Default::default()
        };
        let stores = [
            Arc::new(DirectoryConfigStore::new(config.clone()).await.unwrap()),
            Arc::new(DirectoryConfigStore::new(config).await.unwrap()),
        ];
        let mut sets = tokio::task::JoinSet::new();
        for n in 0..KEYS {
            let store = Arc::clone(&stores[n % 2]);
            sets.spawn(async move { store.set("t", &format!("k{n}"), n.into(), None).await });
        }
        while let Some(set) = sets.join_next().await {
            set.unwrap().unwrap();
        }
        let text = std::fs::read_to_string(tmp.path().join("t.yaml")).unwrap();
        assert_eq!(text.lines().count(), KEYS, "{text}");
        let kept = stores[0].get("t").await.unwrap();
        let own = (0..KEYS).step_by(2).map(|n| format!("k{n}"));
        for key in own {
            assert!(kept.get(&key).is_some(), "{key} is in the cache");
        }
    }

    /// A branch switch would discard an edit not yet committed.
    #[cfg(feature = "directory-config-git")]
    #[tokio::test]
    async fn a_branch_switch_waits_for_an_edit() {
        let tmp = tempfile::tempdir().unwrap();
        git2::Repository::init(tmp.path()).unwrap();
        let config = DirectoryConfigStoreConfig {
            directory: tmp.path().to_path_buf(),
            git_enabled: true,
            git_push: false,
            ..Default::default()
        };
        let store = DirectoryConfigStore::new(config).await.unwrap();
        store.set("t", "k", 1.into(), None).await.unwrap();
        let editing = store.commits.lock().await;
        assert!(store.switch_branch("other", true).is_err());
        drop(editing);
        store.switch_branch("other", true).unwrap();
        assert_eq!(store.current_branch().as_deref(), Some("other"));
    }

    /// Writing one key keeps the order of every other key in the file.
    #[tokio::test]
    async fn set_keeps_the_key_order_of_the_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t.yaml");
        std::fs::write(&path, "zeta: 1\nalpha: 2\nmid:\n  port: 3\n  b: 4\n").unwrap();

        let store = DirectoryConfigStore::new(DirectoryConfigStoreConfig {
            directory: tmp.path().to_path_buf(),
            git_enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
        store.set("t", "mid.b", 5.into(), None).await.unwrap();

        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "zeta: 1\nalpha: 2\nmid:\n  port: 3\n  b: 5\n"
        );
    }

    #[test]
    fn set_yaml_key_refuses_a_non_mapping_document() {
        let mut doc: serde_json::Value = table("- a\n- b").unwrap();

        let holder = set_yaml_key(
            &mut doc,
            "name",
            serde_json::Value::String("test".to_string()),
        )
        .expect_err("a sequence document must refuse the write");

        assert_eq!(holder, "", "the document root is the blocker");
        assert!(doc.is_array(), "a refused write leaves the document alone");
    }

    #[test]
    fn set_yaml_key_treats_null_as_absent() {
        // An empty file parses to null, and so does `database:` with no value.
        // Neither is a value somebody put there, so both are created.
        let mut doc: serde_json::Value = table("").unwrap();
        set_yaml_key(
            &mut doc,
            "name",
            serde_json::Value::String("test".to_string()),
        )
        .expect("an empty document accepts a key");
        assert_eq!(
            navigate_yaml(&doc, "name"),
            Some(serde_json::Value::String("test".to_string()))
        );

        let mut doc: serde_json::Value = table("database:").unwrap();
        set_yaml_key(
            &mut doc,
            "database.host",
            serde_json::Value::String("localhost".to_string()),
        )
        .expect("a null node accepts a nested key");
        assert_eq!(
            navigate_yaml(&doc, "database.host"),
            Some(serde_json::Value::String("localhost".to_string()))
        );
    }

    #[tokio::test]
    async fn set_refuses_a_dropped_write_rather_than_reporting_it_as_done() {
        // A write that cannot be placed must reach neither the file, the
        // cache, nor the change subscribers.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t.yaml");
        std::fs::write(&path, "database: localhost\n").unwrap();

        let store = DirectoryConfigStore::new(DirectoryConfigStoreConfig {
            directory: tmp.path().to_path_buf(),
            git_enabled: false,
            ..Default::default()
        })
        .await
        .unwrap();
        let mut changes = store.on_change();

        let result = store
            .set(
                "t",
                "database.host",
                serde_json::Value::String("10.0.0.1".to_string()),
                None,
            )
            .await;

        std::assert_matches!(
            result,
            Err(DirectoryConfigError::KeyPathConflict { .. }),
            "expected a refusal, got {result:?}"
        );
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "database: localhost\n",
            "the file must be untouched"
        );
        assert!(
            changes.try_recv().is_err(),
            "no ChangeEvent may be broadcast for a write that did not happen"
        );
        assert_eq!(
            store.get_key("t", "database").await.unwrap(),
            serde_json::Value::String("localhost".to_string()),
            "the cache must be untouched"
        );
    }

    #[test]
    fn test_remove_yaml_key() {
        let mut doc: serde_json::Value = table(
            r"
            database:
              host: localhost
              port: 5432
            name: test
            ",
        )
        .unwrap();

        assert!(remove_yaml_key(&mut doc, "name"));
        assert!(navigate_yaml(&doc, "name").is_none());

        assert!(remove_yaml_key(&mut doc, "database.host"));
        assert!(navigate_yaml(&doc, "database.host").is_none());
        // port should still exist
        assert!(navigate_yaml(&doc, "database.port").is_some());

        // Non-existent key
        assert!(!remove_yaml_key(&mut doc, "missing"));
    }

    #[test]
    fn test_detect_write_mode_readonly() {
        // A directory that doesn't exist should be caught before detect_write_mode,
        // but /proc is a good read-only test
        let mode = detect_write_mode(Path::new("/proc"), false);
        assert_eq!(mode, WriteMode::ReadOnly);
    }

    #[test]
    fn test_detect_write_mode_writable() {
        let tmp = tempfile::tempdir().unwrap();
        let mode = detect_write_mode(tmp.path(), false);
        assert_eq!(mode, WriteMode::DirectWrite);
    }

    #[test]
    fn test_validate_table_name_valid() {
        assert!(validate_table_name("orders-loader").is_ok());
        assert!(validate_table_name("loaders/orders-loader").is_ok());
        assert!(validate_table_name("a/b/c").is_ok());
        assert!(validate_table_name("my_table").is_ok());
    }

    #[test]
    fn test_validate_table_name_rejects_traversal() {
        assert!(validate_table_name("../etc/passwd").is_err());
        assert!(validate_table_name("foo/../../bar").is_err());
        assert!(validate_table_name("..").is_err());
    }

    #[test]
    fn test_validate_table_name_rejects_backslash() {
        assert!(validate_table_name("foo\\bar").is_err());
    }

    #[test]
    fn test_validate_table_name_rejects_empty() {
        assert!(validate_table_name("").is_err());
        assert!(validate_table_name("/").is_err());
        assert!(validate_table_name("//").is_err());
    }

    #[test]
    fn test_validate_table_name_rejects_empty_segments() {
        assert!(validate_table_name("foo//bar").is_err());
    }

    #[test]
    fn test_validate_table_name_rejects_single_dot() {
        assert!(validate_table_name(".").is_err());
        assert!(validate_table_name("./foo").is_err());
        assert!(validate_table_name("foo/./bar").is_err());
    }

    #[test]
    fn test_normalize_table_name() {
        assert_eq!(normalize_table_name("foo"), "foo");
        assert_eq!(normalize_table_name("/foo/"), "foo");
        assert_eq!(normalize_table_name("loaders/orders"), "loaders/orders");
        assert_eq!(normalize_table_name("/loaders/orders/"), "loaders/orders");
    }
}
