// Project:   scalo
// File:      crates/scalo/src/sub/secrets/cache.rs
// Purpose:   Secret caching with disk persistence and stale fallback
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Secret caching with disk persistence and stale fallback.
//!
//! The cache provides resilience when external providers are unavailable:
//!
//! ```text
//! get_secret(key)
//!     |
//!     |- Check memory cache
//!     |   `- Hit + fresh -> Return immediately
//!     |
//!     |- Check disk cache
//!     |   `- Hit + fresh -> Update memory, return
//!     |
//!     `- Return None (caller fetches from provider)
//!
//! get_stale(key)  // Called on provider failure
//!     |
//!     |- Check memory cache (within grace period)
//!     |   `- Hit -> Return with warning
//!     |
//!     `- Check disk cache (within grace period)
//!         `- Hit -> Return with warning
//! ```

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::{debug, warn};

use super::CacheStats;
use super::crypto;
use super::error::{SecretsError, SecretsResult};
use super::types::{CacheConfig, CacheEntry, SecretValue};

/// Largest cache file loaded, past which it is ignored like a corrupt one.
const MAX_CACHE_FILE_BYTES: usize = 64 * 1024 * 1024;

/// Secret cache with memory and disk tiers.
///
/// The methods here read and write the disk tier synchronously.
/// [`SecretsManager`](super::SecretsManager) instead takes the memory tier
/// under its lock and runs disk-tier calls on the blocking pool with no lock
/// held, so a slow cache volume stalls only the lookup waiting on it.
pub struct SecretCache {
    /// In-memory cache.
    memory: HashMap<String, SecretValue>,

    /// Disk cache tier, `None` when caching is disabled.
    disk: Option<DiskTier>,

    /// Configuration.
    config: CacheConfig,

    /// Statistics.
    hits: AtomicU64,
    misses: AtomicU64,
    stale_hits: AtomicU64,
}

impl SecretCache {
    /// Create a new secret cache.
    ///
    /// # Errors
    ///
    /// Returns an error if the cache directory cannot be created.
    pub fn new(config: &CacheConfig) -> SecretsResult<Self> {
        // Enforce the production guardrail at construction: reject plaintext disk cache in prod here, not only when
        // an app remembers to call validate() at startup.
        config
            .validate(crate::env::is_production())
            .map_err(SecretsError::ConfigError)?;
        let cache_dir = if config.enabled {
            let dir = config.directory.clone().unwrap_or_else(|| {
                // Auto-detect cache directory
                dirs::cache_dir()
                    .unwrap_or_else(|| PathBuf::from("/tmp"))
                    .join("scalo")
                    .join("secrets")
            });

            // Create if missing AND force the configured mode on every new(),
            // so an existing dir does not keep its umask-default perms.
            ensure_dir_private(&dir, config.dir_mode)?;

            // Loud at startup when the disk tier would persist plaintext
            // secrets, and a quiet note when it falls back to memory-only.
            if config.encryption_key.is_none() {
                if config.allow_plaintext_disk_cache {
                    warn!(
                        directory = %dir.display(),
                        "secrets disk cache is writing UNENCRYPTED secrets \
                         (allow_plaintext_disk_cache=true, no encryption_key) -- \
                         configure an encryption_key; this is rejected in production"
                    );
                } else {
                    debug!(
                        directory = %dir.display(),
                        "secrets disk cache is memory-only (no encryption_key); \
                         set encryption_key to persist secrets encrypted"
                    );
                }
            }
            Some(dir)
        } else {
            None
        };

        Ok(Self {
            memory: HashMap::new(),
            disk: cache_dir.map(|dir| DiskTier {
                dir,
                config: config.clone(),
            }),
            config: config.clone(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            stale_hits: AtomicU64::new(0),
        })
    }

    /// Get a fresh secret from cache.
    ///
    /// Returns `None` if not cached or expired.
    pub fn get(&self, key: &str) -> Option<SecretValue> {
        if let Some(value) = self.fresh_in_memory(key) {
            return Some(value);
        }
        let found = self.disk.as_ref().and_then(|disk| disk.load_fresh(key));
        self.count_lookup(found.is_some());
        found
    }

    /// Get a stale secret from cache (for fallback on provider failure).
    ///
    /// Returns a cached value even if expired, as long as it's within the grace period.
    pub fn get_stale(&self, key: &str) -> Option<SecretValue> {
        if let Some(value) = self.stale_in_memory(key) {
            return Some(value);
        }
        let found = self
            .disk
            .as_ref()
            .and_then(|disk| disk.load_within_grace(key));
        if found.is_some() {
            self.count_stale_hit();
        }
        found
    }

    /// The version of the newest value held for `key`, however old it is.
    ///
    /// Memory first, then disk. TTL and grace period are ignored, and no hit
    /// or miss is counted. `None` when nothing is held, the held value carries
    /// no version, or caching is disabled (a disabled cache holds nothing).
    #[must_use]
    pub fn last_version(&self, key: &str) -> Option<String> {
        match self.in_memory(key) {
            Some(value) => value.metadata.version.clone(),
            None => self
                .disk
                .as_ref()
                .and_then(|disk| disk.load(key))
                .and_then(|value| value.metadata.version),
        }
    }

    /// Store a secret in cache.
    ///
    /// # Errors
    ///
    /// Returns an error if disk cache write fails.
    pub fn set(&mut self, key: &str, value: &SecretValue) -> SecretsResult<()> {
        self.remember(key, value);
        if let Some(disk) = &self.disk {
            disk.save(key, value)?;
        }
        debug!(key = %key, "Secret cached");
        Ok(())
    }

    /// A fresh value from the memory tier, counted as a hit.
    pub(crate) fn fresh_in_memory(&self, key: &str) -> Option<SecretValue> {
        let value = self
            .memory
            .get(key)
            .filter(|v| !v.is_expired(self.config.ttl_secs))?;
        self.hits.fetch_add(1, Ordering::Relaxed);
        debug!(key = %key, "Cache hit (memory)");
        Some(value.clone())
    }

    /// A value within the grace period from the memory tier, counted as a
    /// stale hit.
    pub(crate) fn stale_in_memory(&self, key: &str) -> Option<SecretValue> {
        let value = self
            .memory
            .get(key)
            .filter(|v| v.is_within_grace(self.config.ttl_secs, self.config.stale_grace_secs))?;
        self.count_stale_hit();
        debug!(key = %key, "Stale cache hit (memory)");
        Some(value.clone())
    }

    /// The memory tier's value for `key`, however old, counted as nothing.
    pub(crate) fn in_memory(&self, key: &str) -> Option<&SecretValue> {
        self.memory.get(key)
    }

    /// Put `value` in the memory tier. A disabled cache holds nothing.
    pub(crate) fn remember(&mut self, key: &str, value: &SecretValue) {
        if self.config.enabled {
            self.memory.insert(key.to_string(), value.clone());
        }
    }

    /// Drop `key` from the memory tier.
    pub(crate) fn forget_in_memory(&mut self, key: &str) {
        self.memory.remove(key);
    }

    /// A handle on the disk tier for a caller to run off its lock.
    pub(crate) fn disk_tier(&self) -> Option<DiskTier> {
        self.disk.clone()
    }

    /// Count a lookup the memory tier missed: a hit when the disk had it.
    pub(crate) fn count_lookup(&self, hit: bool) {
        let counter = if hit { &self.hits } else { &self.misses };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Count a stale hit.
    pub(crate) fn count_stale_hit(&self) {
        self.stale_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Clear all cached secrets.
    pub fn clear(&mut self) {
        self.memory.clear();
        if let Some(DiskTier { dir, .. }) = &self.disk {
            if let Err(e) = std::fs::remove_dir_all(dir) {
                warn!(error = %e, "Failed to clear disk cache");
            }
            // Re-creating the dir without permissions falls back to umask,
            // so force the configured mode on every recreate.
            if let Err(e) = ensure_dir_private(dir, self.config.dir_mode) {
                warn!(error = %e, "Failed to restore cache directory perms");
            }
        }
    }

    /// Get cache statistics.
    pub fn stats(&self) -> CacheStats {
        let disk_entries = self
            .disk
            .as_ref()
            .and_then(|disk| std::fs::read_dir(&disk.dir).ok())
            .map_or_default(|entries| entries.count());

        CacheStats {
            memory_entries: self.memory.len(),
            disk_entries,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            stale_hits: self.stale_hits.load(Ordering::Relaxed),
        }
    }
}

/// The disk tier of a [`SecretCache`]: its directory and the config that
/// decides what may be written there. Cheap to clone, so a caller can move one
/// onto the blocking pool.
#[derive(Clone)]
pub(crate) struct DiskTier {
    dir: PathBuf,
    config: CacheConfig,
}

impl DiskTier {
    /// Load a secret from disk cache.
    ///
    /// Detects encryption envelopes by their `"v":` JSON marker and
    /// decrypts via [`crypto::open`] when an encryption key is
    /// configured. A retired envelope version is a miss, logged at debug,
    /// and the next fetch rewrites it. A plaintext entry is read only under the same
    /// `allow_plaintext_disk_cache` opt-in that lets one be written, and
    /// never once an `encryption_key` is set: either way it is skipped
    /// with a warning and the secret is fetched from its source, which
    /// rewrites the slot in the configured form.
    pub(crate) fn load(&self, key: &str) -> Option<SecretValue> {
        let cache_file = self.dir.join(key_to_filename(key));

        if !cache_file.exists() {
            return None;
        }

        let raw = crate::capped_read::read(&cache_file, MAX_CACHE_FILE_BYTES).ok()??;

        // Pick the load path based on (a) whether the file looks like
        // an encrypted envelope, and (b) whether an encryption key is
        // configured. This handles upgrades cleanly.
        let entry_bytes = if crypto::Envelope::looks_like(&raw) {
            let Some(ref user_key) = self.config.encryption_key else {
                tracing::warn!(
                    file = %cache_file.display(),
                    "cache file is encrypted but no encryption_key configured -- skipping",
                );
                return None;
            };
            match crypto::open(user_key.expose(), &raw, &crypto::aad_for(key)) {
                Ok(plain) => plain,
                Err(crypto::OpenError::Retired) => {
                    debug!(
                        file = %cache_file.display(),
                        "cache file is a retired envelope version -- skipping; the next fetch \
                         rewrites it",
                    );
                    return None;
                }
                Err(e) => {
                    tracing::warn!(
                        file = %cache_file.display(),
                        error = %e,
                        "cache file decrypt failed -- skipping",
                    );
                    return None;
                }
            }
        } else {
            if self.config.encryption_key.is_some() {
                tracing::warn!(
                    file = %cache_file.display(),
                    "cache file is plaintext but encryption_key is set -- skipping; the next fetch \
                     rewrites it encrypted",
                );
                return None;
            }
            if !self.config.allow_plaintext_disk_cache {
                tracing::warn!(
                    file = %cache_file.display(),
                    "cache file is plaintext and allow_plaintext_disk_cache is off -- skipping",
                );
                return None;
            }
            raw
        };

        let entry: CacheEntry = serde_json::from_slice(&entry_bytes).ok()?;
        entry.to_value().ok()
    }

    /// Save a secret to disk cache.
    ///
    /// When `CacheConfig.encryption_key` is set, the serialised `CacheEntry`
    /// is encrypted via AES-256-GCM (see [`crypto`]). Without a key the disk
    /// tier is skipped (memory-only) by default -- secrets are NEVER written
    /// as plaintext unless `allow_plaintext_disk_cache` is explicitly set,
    /// which `SecretCache::new` warns about at startup and `validate` rejects
    /// under a production profile.
    pub(crate) fn save(&self, key: &str, value: &SecretValue) -> SecretsResult<()> {
        let cache_file = self.dir.join(key_to_filename(key));
        let entry = CacheEntry::from_value(value);

        let plaintext = serde_json::to_vec(&entry).map_err(|e| {
            SecretsError::CacheError(format!("failed to serialize cache entry: {e}"))
        })?;

        let payload: Vec<u8> = if let Some(ref user_key) = self.config.encryption_key {
            crypto::seal(user_key.expose(), &plaintext, &crypto::aad_for(key))?.into_bytes()
        } else if self.config.allow_plaintext_disk_cache {
            // Explicit opt-in to plaintext on disk (legacy). Flagged by the
            // startup warning in `new()` and rejected by `validate()` in prod.
            plaintext
        } else {
            // Default: no key + no opt-in -> never persist plaintext secrets.
            // The disk tier is skipped (memory cache still serves this key);
            // persistence resumes once an encryption_key is configured.
            debug!(
                key = %key,
                "skipping disk cache write: no encryption_key and \
                 allow_plaintext_disk_cache=false (memory-only)"
            );
            return Ok(());
        };

        write_private_file_atomic(&cache_file, &payload, self.config.file_mode)?;
        Ok(())
    }

    /// Remove `key`'s cache file, if it has one.
    pub(crate) fn remove(&self, key: &str) {
        let cache_file = self.dir.join(key_to_filename(key));
        if let Err(e) = std::fs::remove_file(&cache_file)
            && e.kind() != std::io::ErrorKind::NotFound
        {
            warn!(file = %cache_file.display(), error = %e, "Failed to remove cache file");
        }
    }

    /// A value from disk that is still fresh.
    pub(crate) fn load_fresh(&self, key: &str) -> Option<SecretValue> {
        let value = self
            .load(key)
            .filter(|v| !v.is_expired(self.config.ttl_secs))?;
        debug!(key = %key, "Cache hit (disk)");
        Some(value)
    }

    /// A value from disk within the grace period.
    pub(crate) fn load_within_grace(&self, key: &str) -> Option<SecretValue> {
        let value = self
            .load(key)
            .filter(|v| v.is_within_grace(self.config.ttl_secs, self.config.stale_grace_secs))?;
        debug!(key = %key, "Stale cache hit (disk)");
        Some(value)
    }
}

/// Convert a cache key to a safe filename.
fn key_to_filename(key: &str) -> String {
    use base64::Engine;
    let encoded = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(key);
    format!("{encoded}.json")
}

/// Ensure `dir` exists. Chmod to `mode` on Unix when `mode` is
/// `Some`. `None` skips chmod -- used by operators on S3-FUSE,
/// root-squashed NFS, or other mounts that reject chmod.
#[cfg_attr(not(unix), allow(unused_variables, reason = "only Unix sets a mode"))]
fn ensure_dir_private(dir: &std::path::Path, mode: Option<u32>) -> SecretsResult<()> {
    std::fs::create_dir_all(dir).map_err(|e| {
        SecretsError::CacheError(format!(
            "failed to create cache directory {}: {e}",
            dir.display()
        ))
    })?;
    #[cfg(unix)]
    if let Some(m) = mode {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(m)).map_err(|e| {
            SecretsError::CacheError(format!(
                "failed to set cache directory permissions on {}: {e}",
                dir.display()
            ))
        })?;
    }
    Ok(())
}

/// Atomic-write `bytes` to `path`. On Unix with `mode` set, the temp file is
/// set to `mode` before any bytes are written, a temp file left by an earlier
/// write included, so its contents are never readable beyond `mode`.
#[cfg_attr(not(unix), allow(unused_variables, reason = "only Unix sets a mode"))]
fn write_private_file_atomic(
    path: &std::path::Path,
    bytes: &[u8],
    mode: Option<u32>,
) -> SecretsResult<()> {
    use std::io::Write;

    let temp_path = path.with_extension("json.tmp");
    let failed = |what: &str, e: std::io::Error| {
        SecretsError::CacheError(format!("failed to {what} {}: {e}", temp_path.display()))
    };
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    if let Some(m) = mode {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(m);
    }
    let mut file = options
        .open(&temp_path)
        .map_err(|e| failed("open cache temp", e))?;
    #[cfg(unix)]
    if let Some(m) = mode {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(m))
            .map_err(|e| failed("set cache file permissions on", e))?;
    }
    file.write_all(bytes)
        .map_err(|e| failed("write cache temp", e))?;
    drop(file);
    std::fs::rename(&temp_path, path).map_err(|e| {
        SecretsError::CacheError(format!(
            "failed to rename cache temp into place {}: {e}",
            path.display()
        ))
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> CacheConfig {
        let temp_dir = tempfile::tempdir().unwrap();
        let path = temp_dir.path().to_path_buf();
        // Keep the temp dir from being deleted
        std::mem::forget(temp_dir);
        CacheConfig {
            enabled: true,
            directory: Some(path),
            ttl_secs: 3600,
            stale_grace_secs: 86400,
            refresh_interval_secs: 1800,
            refresh_jitter_secs: 300,
            encryption_key: None,
            // These tests exercise the disk tier's mechanics (persistence,
            // perms), so they explicitly opt into the plaintext disk path.
            allow_plaintext_disk_cache: true,
            dir_mode: Some(0o700),
            file_mode: Some(0o600),
        }
    }

    #[test]
    fn test_cache_new() {
        let config = test_config();
        let cache = SecretCache::new(&config);
        assert!(cache.is_ok());
    }

    #[test]
    fn test_cache_disabled() {
        let config = CacheConfig {
            enabled: false,
            ..Default::default()
        };
        let cache = SecretCache::new(&config).unwrap();
        assert!(cache.disk.is_none());
    }

    #[test]
    fn test_cache_set_get() {
        let config = test_config();
        let mut cache = SecretCache::new(&config).unwrap();

        let value = SecretValue::new(b"secret-data".to_vec());
        cache.set("test-key", &value).unwrap();

        let retrieved = cache.get("test-key");
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().as_bytes(), b"secret-data");
    }

    #[test]
    fn test_cache_miss() {
        let config = test_config();
        let cache = SecretCache::new(&config).unwrap();

        let retrieved = cache.get("nonexistent");
        assert!(retrieved.is_none());
    }

    #[test]
    fn test_cache_disk_persistence() {
        let config = test_config();

        // Store a secret
        {
            let mut cache = SecretCache::new(&config).unwrap();
            let value = SecretValue::new(b"persistent-secret".to_vec());
            cache.set("persist-key", &value).unwrap();
        }

        // Create a new cache instance and retrieve
        {
            let cache = SecretCache::new(&config).unwrap();
            let retrieved = cache.get("persist-key");
            assert!(retrieved.is_some());
            assert_eq!(retrieved.unwrap().as_bytes(), b"persistent-secret");
        }
    }

    #[test]
    fn test_cache_stale_fallback() {
        let config = CacheConfig {
            ttl_secs: 0,             // Immediately expired
            stale_grace_secs: 86400, // But within grace
            ..test_config()
        };
        let mut cache = SecretCache::new(&config).unwrap();

        let value = SecretValue::new(b"stale-secret".to_vec());
        cache.set("stale-key", &value).unwrap();

        // get() should return None (expired)
        assert!(cache.get("stale-key").is_none());

        // get_stale() should return the value (within grace)
        let stale = cache.get_stale("stale-key");
        assert!(stale.is_some());
        assert_eq!(stale.unwrap().as_bytes(), b"stale-secret");
    }

    fn versioned(data: &[u8], version: &str) -> SecretValue {
        SecretValue::with_metadata(
            data.to_vec(),
            crate::secrets::types::SecretMetadata {
                version: Some(version.to_string()),
                ..Default::default()
            },
        )
    }

    #[test]
    fn last_version_ignores_expiry() {
        let config = CacheConfig {
            ttl_secs: 1,
            stale_grace_secs: 1,
            ..test_config()
        };
        let mut cache = SecretCache::new(&config).unwrap();
        let mut old = versioned(b"v", "7");
        old.fetched_at = std::time::SystemTime::now() - std::time::Duration::from_secs(60);
        cache.set("k", &old).unwrap();

        assert!(cache.get("k").is_none(), "the entry is already expired");
        assert!(cache.get_stale("k").is_none(), "and past its grace period");
        assert_eq!(cache.last_version("k").as_deref(), Some("7"));
    }

    #[test]
    fn last_version_reads_the_disk_tier() {
        let config = test_config();
        SecretCache::new(&config)
            .unwrap()
            .set("k", &versioned(b"v", "3"))
            .unwrap();

        let fresh = SecretCache::new(&config).unwrap();
        assert_eq!(fresh.last_version("k").as_deref(), Some("3"));
    }

    #[test]
    fn last_version_reads_memory_before_disk() {
        let config = test_config();
        let mut cache = SecretCache::new(&config).unwrap();
        cache.set("k", &versioned(b"v", "1")).unwrap();
        // A second cache over the same directory overwrites the disk entry only.
        SecretCache::new(&config)
            .unwrap()
            .set("k", &versioned(b"v", "2"))
            .unwrap();

        assert_eq!(cache.last_version("k").as_deref(), Some("1"));
    }

    #[test]
    fn a_disabled_cache_has_no_last_version() {
        let config = CacheConfig {
            enabled: false,
            ..Default::default()
        };
        let mut cache = SecretCache::new(&config).unwrap();
        cache.set("k", &versioned(b"v", "1")).unwrap();
        assert!(cache.last_version("k").is_none());
    }

    #[test]
    fn test_cache_clear() {
        let config = test_config();
        let mut cache = SecretCache::new(&config).unwrap();

        let value = SecretValue::new(b"secret".to_vec());
        cache.set("key1", &value).unwrap();
        cache.set("key2", &value).unwrap();

        cache.clear();

        assert!(cache.get("key1").is_none());
        assert!(cache.get("key2").is_none());
        assert_eq!(cache.stats().memory_entries, 0);
    }

    #[test]
    fn test_cache_stats() {
        let config = test_config();
        let mut cache = SecretCache::new(&config).unwrap();

        let value = SecretValue::new(b"secret".to_vec());
        cache.set("key", &value).unwrap();

        // Hit
        let _ = cache.get("key");
        // Miss
        let _ = cache.get("nonexistent");

        let stats = cache.stats();
        assert_eq!(stats.memory_entries, 1);
        assert_eq!(stats.hits, 1);
        assert_eq!(stats.misses, 1);
    }

    #[test]
    fn test_key_to_filename() {
        let filename = key_to_filename("test/key:with/special");
        assert!(
            std::path::Path::new(&filename)
                .extension()
                .is_some_and(|ext| ext.eq_ignore_ascii_case("json"))
        );
        assert!(!filename.contains('/'));
        assert!(!filename.contains(':'));
    }

    /// Cascade override: `dir_mode: None` skips chmod (S3-FUSE /
    /// root-squashed NFS / similar mounts that reject `chmod`).
    #[cfg(unix)]
    #[test]
    fn dir_mode_none_skips_chmod() {
        use std::os::unix::fs::PermissionsExt;
        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = CacheConfig {
            enabled: true,
            directory: Some(temp_dir.path().to_path_buf()),
            dir_mode: None,
            file_mode: None,
            ..Default::default()
        };
        // Pre-set the dir to a non-private mode that ensure_dir_private
        // would normally clobber. With mode: None it must NOT change.
        std::fs::set_permissions(temp_dir.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
        let _cache = SecretCache::new(&cfg).unwrap();
        let mode = std::fs::metadata(temp_dir.path())
            .unwrap()
            .permissions()
            .mode()
            & 0o7777;
        assert_eq!(mode, 0o755, "dir_mode: None must skip chmod");
    }

    /// Unix: create -> set -> clear -> set.
    /// The directory stays 0700 and the cache file lands at 0600.
    #[cfg(unix)]
    #[test]
    fn cache_directory_and_files_stay_private_after_clear() {
        use crate::secrets::types::SecretValue;
        use std::os::unix::fs::PermissionsExt;

        let temp_dir = tempfile::tempdir().unwrap();
        let cfg = CacheConfig {
            enabled: true,
            directory: Some(temp_dir.path().to_path_buf()),
            // This test asserts on-disk file perms, so it needs files written.
            allow_plaintext_disk_cache: true,
            ..Default::default()
        };
        let mut cache = SecretCache::new(&cfg).unwrap();
        let dir = cache.disk.as_ref().unwrap().dir.clone();

        let mode_after_new = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode_after_new, 0o700);

        cache.set("k", &SecretValue::new(b"v".to_vec())).unwrap();

        let cache_file = dir.join(key_to_filename("k"));
        let file_mode = std::fs::metadata(&cache_file).unwrap().permissions().mode() & 0o7777;
        assert_eq!(file_mode, 0o600);

        cache.clear();
        let mode_after_clear = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o7777;
        assert_eq!(mode_after_clear, 0o700);

        cache.set("k2", &SecretValue::new(b"v".to_vec())).unwrap();
        let post_clear_file_mode = std::fs::metadata(dir.join(key_to_filename("k2")))
            .unwrap()
            .permissions()
            .mode()
            & 0o7777;
        assert_eq!(post_clear_file_mode, 0o600);
    }

    #[test]
    fn default_never_writes_plaintext_to_disk() {
        // No encryption_key and no opt-in -> the disk tier is skipped entirely.
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_path_buf();
        let cfg = CacheConfig {
            enabled: true,
            directory: Some(dir.clone()),
            encryption_key: None,
            allow_plaintext_disk_cache: false, // the default
            ..Default::default()
        };
        let mut cache = SecretCache::new(&cfg).unwrap();
        cache
            .set("k", &SecretValue::new(b"plaintext-secret".to_vec()))
            .unwrap();

        // Memory cache still serves it...
        assert_eq!(
            cache.get("k").unwrap().as_bytes(),
            b"plaintext-secret",
            "memory tier still works"
        );
        // ...but NOTHING was written to disk.
        let cache_file = dir.join(key_to_filename("k"));
        assert!(
            !cache_file.exists(),
            "default config must not persist plaintext secrets to disk"
        );
    }

    #[test]
    fn plaintext_disk_requires_explicit_opt_in() {
        let temp_dir = tempfile::tempdir().unwrap();
        let dir = temp_dir.path().to_path_buf();
        let cfg = CacheConfig {
            enabled: true,
            directory: Some(dir.clone()),
            encryption_key: None,
            allow_plaintext_disk_cache: true, // opt-in
            ..Default::default()
        };
        let mut cache = SecretCache::new(&cfg).unwrap();
        cache
            .set("k", &SecretValue::new(b"plaintext-secret".to_vec()))
            .unwrap();

        let cache_file = dir.join(key_to_filename("k"));
        assert!(cache_file.exists(), "opt-in must persist to disk");

        // It is genuinely plaintext, not an AES-GCM envelope: a fresh cache
        // with NO encryption_key can still read it back (an encrypted entry
        // would be undecryptable without the key).
        let fresh = SecretCache::new(&cfg).unwrap();
        assert_eq!(
            fresh.get("k").unwrap().as_bytes(),
            b"plaintext-secret",
            "plaintext entry is readable from disk without a key"
        );
    }

    /// A plaintext entry written under the opt-in, in the directory `cfg`
    /// names, then read back by a cache built from `reader`.
    fn plaintext_left_for(reader: &CacheConfig) -> Option<SecretValue> {
        let writer = CacheConfig {
            allow_plaintext_disk_cache: true,
            encryption_key: None,
            ..reader.clone()
        };
        SecretCache::new(&writer)
            .unwrap()
            .set("k", &SecretValue::new(b"plaintext-secret".to_vec()))
            .unwrap();
        SecretCache::new(reader).unwrap().get("k")
    }

    #[test]
    fn a_plaintext_file_is_refused_without_the_opt_in() {
        let temp_dir = tempfile::tempdir().unwrap();
        let reader = CacheConfig {
            enabled: true,
            directory: Some(temp_dir.path().to_path_buf()),
            encryption_key: None,
            allow_plaintext_disk_cache: false,
            ..Default::default()
        };
        assert!(
            plaintext_left_for(&reader).is_none(),
            "a default-config app read a plaintext entry another app wrote"
        );
    }

    #[test]
    fn a_plaintext_file_is_refused_outright_once_a_key_is_set() {
        let temp_dir = tempfile::tempdir().unwrap();
        let reader = CacheConfig {
            enabled: true,
            directory: Some(temp_dir.path().to_path_buf()),
            encryption_key: Some(crate::SensitiveString::new("k".repeat(32))),
            allow_plaintext_disk_cache: true,
            ..Default::default()
        };
        assert!(
            plaintext_left_for(&reader).is_none(),
            "an app with an encryption_key served a plaintext file"
        );
    }

    /// A version 1 envelope, sealed under the right key, reads as a miss,
    /// and the write after the refetch replaces it with version 2.
    #[test]
    fn a_version_1_envelope_is_a_miss_and_is_rewritten() {
        let temp_dir = tempfile::tempdir().unwrap();
        let config = CacheConfig {
            enabled: true,
            directory: Some(temp_dir.path().to_path_buf()),
            encryption_key: Some(crate::SensitiveString::new("kat-key".to_string())),
            allow_plaintext_disk_cache: false,
            ..Default::default()
        };
        let file = temp_dir.path().join(key_to_filename("kat_slot"));
        std::fs::write(
            &file,
            br#"{"v":1,"nonce":"e6lzvA4Se6gKh6aj","ct":"3YO8ohZ66vGVtcUY3Tv9tgEgzuCFLCA3le_fTcM"}"#,
        )
        .unwrap();

        let mut cache = SecretCache::new(&config).unwrap();
        assert!(cache.get("kat_slot").is_none());
        cache
            .set("kat_slot", &SecretValue::new(b"refetched".to_vec()))
            .unwrap();
        let written = std::fs::read_to_string(&file).unwrap();
        assert!(written.starts_with(r#"{"v":2,"#), "{written}");
        assert_eq!(
            SecretCache::new(&config)
                .unwrap()
                .get("kat_slot")
                .unwrap()
                .as_bytes(),
            b"refetched"
        );
    }
}
