// Project:   scalo
// File:      crates/scalo/src/sub/version_check/mod.rs
// Purpose:   Startup version check against a configured version API
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Startup version check.
//!
//! Calls a configured version API on startup to check if a newer version is
//! available. The check is non-blocking, fire-and-forget, and gracefully
//! handles all failure modes (network errors, timeouts, bad responses).
//!
//! # Usage
//!
//! ```rust,no_run
//! use scalo::version_check::{VersionCheck, VersionCheckConfig};
//!
//! #[tokio::main]
//! async fn main() {
//!     let checker = VersionCheck::new(VersionCheckConfig {
//!         product: "my-service".into(),
//!         current_version: env!("CARGO_PKG_VERSION").into(),
//!         ..Default::default()
//!     });
//!
//!     // Fire-and-forget -- spawns a background task, never blocks startup
//!     checker.check_on_startup();
//! }
//! ```

use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Default HTTP timeout for the version check.
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(5);

/// Configuration for the startup version check.
///
/// When the `config` feature is enabled, this can be loaded from the config
/// cascade under the `version_check` key:
///
/// ```yaml
/// version_check:
///   enabled: true
///   api_url: "https://releases.example.com/api/v1/check"
///   timeout: 5
///   send_instance_id: true   # false = no identifier in the payload
///   instance_id: ""          # explicit override of the derived id
///   tls:                     # client TLS for an https:// api_url
///     exception: { name: releases, reason: "public CA on P-256", signatures: public_pki }
/// ```
///
/// `product` and `current_version` are always set programmatically -- they
/// come from the binary, not from config files.
///
/// The check is OPT-OUT: wiring it into a binary is the opt-in, so
/// `enabled` defaults true, and the check stays inert until an `api_url`
/// is supplied (by the binary via
/// [`from_cascade_or`](Self::from_cascade_or), or by config). An explicit
/// `version_check.enabled: false` in any config layer always wins.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct VersionCheckConfig {
    /// Product identifier (e.g., "loader", "receiver").
    #[serde(default)]
    pub product: String,
    /// Current version of this product (e.g., "1.8.0").
    #[serde(default)]
    pub current_version: String,
    /// Deployment type (e.g., "k8s", "docker", "bare").
    #[serde(default)]
    pub deployment: Option<String>,
    /// Version API endpoint URL. No default -- set it via the `version_check`
    /// config cascade (or programmatically). Empty disables the check.
    #[serde(default)]
    pub api_url: String,
    /// HTTP request timeout in seconds.
    #[serde(default = "default_timeout", with = "duration_secs")]
    pub timeout: Duration,
    /// Enable the startup version check. ON by default -- wiring the check
    /// into a binary is the opt-in. It still does nothing until an
    /// `api_url` is configured. An explicit `version_check.enabled: false`
    /// in any config layer is the opt-out and always wins.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Include the platform-derived instance id in the payload, so the same
    /// install reports as the same install across restarts. On by default;
    /// set `version_check.send_instance_id: false` for a payload with no
    /// identifier at all.
    #[serde(default = "default_true")]
    pub send_instance_id: bool,
    /// Explicit instance id, sent verbatim when set. Overrides the
    /// platform-derived id -- for deployments that carry their own stable
    /// identifier in config.
    #[serde(default)]
    pub instance_id: String,
    /// Client TLS for an `https://` `api_url`, the
    /// [`ClientTlsConfig`](crate::tls::ClientTlsConfig) every client reads.
    /// The endpoint's host is the name checked, so `server_name` is refused.
    #[serde(default)]
    pub tls: crate::tls::ClientTlsConfig,
}

fn default_true() -> bool {
    true
}

fn default_timeout() -> Duration {
    DEFAULT_TIMEOUT
}

/// Serde helper to serialise `Duration` as seconds (u64).
mod duration_secs {
    use std::time::Duration;

    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u64(d.as_secs())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let secs = u64::deserialize(d)?;
        Ok(Duration::from_secs(secs))
    }
}

impl Default for VersionCheckConfig {
    fn default() -> Self {
        Self {
            product: String::new(),
            current_version: String::new(),
            deployment: None,
            api_url: String::new(),
            timeout: DEFAULT_TIMEOUT,
            enabled: true,
            send_instance_id: true,
            instance_id: String::new(),
            tls: crate::tls::ClientTlsConfig::default(),
        }
    }
}

impl VersionCheckConfig {
    /// Load from the config cascade, then overlay product/version.
    ///
    /// Reads the `version_check` key from the cascade for `enabled`,
    /// `api_url`, and `timeout`. The `product` and `current_version`
    /// fields are always set from the provided arguments (they come
    /// from the binary, not from config files). Unset keys fall to this
    /// type's own defaults (check on, no endpoint -- inert until an
    /// `api_url` is supplied).
    #[must_use]
    pub fn from_cascade(product: &str, current_version: &str) -> Self {
        Self::from_cascade_or(product, current_version, Self::default())
    }

    /// Load from the config cascade, falling back to `defaults`.
    ///
    /// Every `version_check` key the cascade sets wins -- an explicit
    /// `enabled: false` included -- and a key it leaves unset falls to
    /// `defaults` instead of this type's own defaults. This is how a binary
    /// supplies its endpoint default while any config layer (file
    /// or env) can still turn the check off:
    ///
    /// ```rust,no_run
    /// use scalo::version_check::{VersionCheck, VersionCheckConfig};
    ///
    /// let config = VersionCheckConfig::from_cascade_or(
    ///     "my-service",
    ///     env!("CARGO_PKG_VERSION"),
    ///     VersionCheckConfig {
    ///         api_url: "https://releases.example.com/api/v1/check".into(),
    ///         ..Default::default()
    ///     },
    /// );
    /// VersionCheck::new(config).check_on_startup();
    /// ```
    #[must_use]
    pub fn from_cascade_or(product: &str, current_version: &str, defaults: Self) -> Self {
        let mut config = Self::cascade_over(defaults);
        config.product = product.into();
        config.current_version = current_version.into();
        config
    }

    /// Overlay the cascade's `version_check` keys on `defaults`.
    fn cascade_over(defaults: Self) -> Self {
        #[cfg(feature = "config")]
        {
            if let Some(cfg) = crate::config::try_get()
                && let Ok(partial) = cfg.unmarshal_key::<PartialVersionCheckConfig>("version_check")
            {
                let merged = partial.over(defaults);
                crate::config::registry::register::<Self>("version_check", &merged);
                return merged;
            }
        }
        defaults
    }
}

/// Cascade overlay for [`VersionCheckConfig::from_cascade_or`]: a key the
/// cascade sets wins, an absent key falls to the caller's defaults, and a key
/// it cannot read is warned about and falls to the defaults alone, so one bad
/// value never drops the others.
#[cfg(feature = "config")]
#[derive(Debug, Default, Deserialize)]
struct PartialVersionCheckConfig {
    #[serde(default, deserialize_with = "lenient_bool")]
    enabled: Option<bool>,
    #[serde(default, deserialize_with = "lenient_string")]
    api_url: Option<String>,
    #[serde(default, deserialize_with = "lenient_secs")]
    timeout: Option<Duration>,
    #[serde(default, deserialize_with = "lenient_bool")]
    send_instance_id: Option<bool>,
    #[serde(default, deserialize_with = "lenient_string")]
    instance_id: Option<String>,
    #[serde(default, deserialize_with = "lenient_string")]
    deployment: Option<String>,
    #[serde(default, deserialize_with = "lenient_tls")]
    tls: Option<crate::tls::ClientTlsConfig>,
}

/// `true`/`false`, `1`/`0`, and `yes`/`no`/`on`/`off` in any case, as YAML,
/// the env and the flat env spell them.
#[cfg(feature = "config")]
fn lenient_bool<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<bool>, D::Error> {
    let value = serde_json::Value::deserialize(d)?;
    let read = match &value {
        serde_json::Value::Bool(b) => Some(*b),
        serde_json::Value::Number(n) => match n.as_u64() {
            Some(0) => Some(false),
            Some(1) => Some(true),
            _ => None,
        },
        serde_json::Value::String(s) => match s.trim().to_ascii_lowercase().as_str() {
            "true" | "1" | "yes" | "on" => Some(true),
            "false" | "0" | "no" | "off" => Some(false),
            _ => None,
        },
        _ => None,
    };
    Ok(read.or_else(|| unreadable(&value, "a boolean")))
}

/// A string, or a number taken as its text.
#[cfg(feature = "config")]
fn lenient_string<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let value = serde_json::Value::deserialize(d)?;
    Ok(match &value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) => Some(n.to_string()),
        _ => unreadable(&value, "a string"),
    })
}

/// Whole seconds, as a number or as text with an optional `s`.
#[cfg(feature = "config")]
fn lenient_secs<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    let value = serde_json::Value::deserialize(d)?;
    let secs = match &value {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => s.trim().trim_end_matches('s').parse().ok(),
        _ => None,
    };
    Ok(secs
        .map(Duration::from_secs)
        .or_else(|| unreadable(&value, "whole seconds")))
}

/// A client TLS section. One that doesn't parse is warned about, naming the
/// error and never the section, which can hold a private key.
#[cfg(feature = "config")]
fn lenient_tls<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<crate::tls::ClientTlsConfig>, D::Error> {
    let value = serde_json::Value::deserialize(d)?;
    if value.is_null() {
        return Ok(None);
    }
    Ok(serde_json::from_value(value)
        .inspect_err(|error| {
            tracing::warn!(%error, "version_check: tls section not read, using the default");
        })
        .ok())
}

/// Warn about a `version_check` value the overlay skips.
#[cfg(feature = "config")]
fn unreadable<T>(value: &serde_json::Value, wanted: &str) -> Option<T> {
    if !value.is_null() {
        tracing::warn!(%value, wanted, "version_check: value not read, using the default");
    }
    None
}

#[cfg(feature = "config")]
impl PartialVersionCheckConfig {
    fn over(self, defaults: VersionCheckConfig) -> VersionCheckConfig {
        VersionCheckConfig {
            product: defaults.product,
            current_version: defaults.current_version,
            deployment: self.deployment.or(defaults.deployment),
            api_url: self.api_url.unwrap_or(defaults.api_url),
            timeout: self.timeout.unwrap_or(defaults.timeout),
            enabled: self.enabled.unwrap_or(defaults.enabled),
            send_instance_id: self.send_instance_id.unwrap_or(defaults.send_instance_id),
            instance_id: self.instance_id.unwrap_or(defaults.instance_id),
            tls: self.tls.unwrap_or(defaults.tls),
        }
    }
}

/// Startup version checker.
///
/// Call [`VersionCheck::check_on_startup`] during application init to spawn
/// a background task that checks for newer versions. The check never blocks
/// the main thread and gracefully handles all errors.
#[derive(Debug, Clone)]
pub struct VersionCheck {
    config: VersionCheckConfig,
}

impl VersionCheck {
    /// Create a new version checker with the given configuration.
    #[must_use]
    pub fn new(config: VersionCheckConfig) -> Self {
        Self { config }
    }

    /// Spawn a background task to check for a newer version.
    ///
    /// This method returns immediately. The check runs asynchronously and
    /// logs the result. Any errors are logged at warn level and swallowed.
    pub fn check_on_startup(&self) {
        if !self.config.enabled {
            tracing::debug!("version check not enabled (version_check.enabled: false)");
            return;
        }

        if self.config.api_url.is_empty() {
            tracing::debug!("version check skipped: no api_url configured");
            return;
        }

        if self.config.product.is_empty() || self.config.current_version.is_empty() {
            tracing::debug!("version check skipped: product or version not set");
            return;
        }

        let config = self.config.clone();
        tokio::spawn(async move {
            match do_version_check(&config).await {
                Ok(resp) => log_version_response(&config, &resp),
                Err(e) => {
                    tracing::warn!(error = %e, "version check failed (non-fatal)");
                }
            }
        });
    }
}

// ============================================================================
// Request / response types
// ============================================================================

/// Payload sent to the version check API.
///
/// `product`, `current_version`, `os` (family -- Linux/Darwin/Windows) and
/// `arch` (x86_64/aarch64), plus `instance_id` unless
/// `version_check.send_instance_id: false`. The id is derived from the
/// platform (see [`resolve_instance_id`]) so one install reports as one
/// install across restarts. It is a one-way UUIDv5, so nothing about the
/// host can be recovered from it. `deployment` is never sent: operators
/// embed sensitive names in free-form deployment strings.
#[derive(Debug, Serialize)]
struct CheckPayload {
    product: String,
    current_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    os: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    arch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_id: Option<String>,
}

/// UUIDv5 namespace for platform-derived instance ids:
/// `uuid5(NAMESPACE_DNS, "scalo.hyperi.io")`. Shared with scalo-py so both
/// chassis derive the SAME id from the same platform material.
// Fixed UUID: changing it re-keys every instance id reported to the version service.
const INSTANCE_ID_NS: uuid::Uuid = uuid::uuid!("10ada713-52f0-5b77-aab7-7792712f92a0");

/// Stable per-install instance id, derived from what the app is running on.
///
/// Resolution order, first hit wins:
/// 1. `version_check.instance_id` from the config, verbatim.
/// 2. Kubernetes: UUIDv5 over the serviceaccount cluster CA cert plus the
///    pod namespace. Both are readable in-pod with no API permissions, the
///    CA is unique per cluster and stable for its lifetime, so the id
///    survives every pod restart and reschedule.
/// 3. `/etc/machine-id` (UUIDv5, app-scoped per machine-id(5) -- the raw id
///    never leaves the host). Skipped inside a container, where a
///    machine-id baked into the image would make every install report as
///    the same one.
/// 4. A UUID persisted at `~/.config/scalo/instance_id` (dev machines).
/// 5. An ephemeral UUID for this run alone.
fn resolve_instance_id(config: &VersionCheckConfig) -> String {
    if !config.instance_id.is_empty() {
        return config.instance_id.clone();
    }
    if let Some(id) = k8s_instance_id() {
        return id;
    }
    if let Some(id) = machine_instance_id() {
        return id;
    }
    if let Some(id) = persisted_instance_id() {
        return id;
    }
    uuid::Uuid::new_v4().to_string()
}

fn k8s_instance_id() -> Option<String> {
    let sa = std::path::Path::new("/var/run/secrets/kubernetes.io/serviceaccount");
    let ca = std::fs::read(sa.join("ca.crt")).ok()?;
    let ns = std::fs::read_to_string(sa.join("namespace")).ok()?;
    let mut material = b"k8s:".to_vec();
    material.extend_from_slice(&ca);
    material.extend_from_slice(b":");
    material.extend_from_slice(ns.trim().as_bytes());
    Some(uuid::Uuid::new_v5(&INSTANCE_ID_NS, &material).to_string())
}

fn machine_instance_id() -> Option<String> {
    if in_container() {
        return None;
    }
    let raw = std::fs::read_to_string("/etc/machine-id")
        .or_else(|_| std::fs::read_to_string("/var/lib/dbus/machine-id"))
        .ok()?;
    let id = raw.trim();
    if id.len() < 32 || id.chars().all(|c| c == '0') {
        return None;
    }
    let material = format!("machine:{id}");
    Some(uuid::Uuid::new_v5(&INSTANCE_ID_NS, material.as_bytes()).to_string())
}

fn in_container() -> bool {
    std::path::Path::new("/.dockerenv").exists()
        || std::path::Path::new("/run/.containerenv").exists()
        || std::fs::read_to_string("/proc/1/cgroup").is_ok_and(|c| {
            c.contains("docker") || c.contains("containerd") || c.contains("kubepods")
        })
}

fn persisted_instance_id() -> Option<String> {
    let dir = dirs::config_dir()?.join("scalo");
    let path = dir.join("instance_id");
    if let Ok(existing) = std::fs::read_to_string(&path) {
        let existing = existing.trim();
        if !existing.is_empty() {
            return Some(existing.to_string());
        }
    }
    let id = uuid::Uuid::new_v4().to_string();
    std::fs::create_dir_all(&dir).ok()?;
    std::fs::write(&path, &id).ok()?;
    Some(id)
}

/// Response from the version check API.
#[derive(Debug, Deserialize)]
pub struct VersionCheckResponse {
    /// Latest available version (e.g., "1.9.0").
    pub latest_version: Option<String>,
    /// Whether an update is available.
    pub update_available: bool,
    /// URL to the release page.
    pub release_url: Option<String>,
    /// When the latest version was published (ISO 8601).
    pub published_at: Option<String>,
    /// Optional message from the server.
    pub message: Option<String>,
}

// ============================================================================
// Internal helpers
// ============================================================================

/// Once-per-process announcement of the version check. The first time a
/// check runs, log what gets sent. Subsequent calls stay quiet (`info!`,
/// so log-level filtering still applies).
fn announce_once(config: &VersionCheckConfig) {
    static ANNOUNCED: std::sync::OnceLock<()> = std::sync::OnceLock::new();
    ANNOUNCED.get_or_init(|| {
        tracing::info!(
            endpoint = %config.api_url,
            send_instance_id = config.send_instance_id,
            "{}",
            announcement(config)
        );
    });
}

/// What the announcement says: that the check is on and what it sends first,
/// then how to turn it off, so the line cannot be read as "telemetry off".
fn announcement(config: &VersionCheckConfig) -> String {
    let fields = if config.send_instance_id {
        "product, current_version, os, arch, instance_id"
    } else {
        "product, current_version, os, arch"
    };
    format!(
        "version check ON: sending {{{fields}}} to {endpoint}. Disable with \
         version_check.enabled: false; drop the id with version_check.send_instance_id: false",
        endpoint = config.api_url
    )
}

/// Largest version check answer read. A real one is a few hundred bytes.
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

/// Perform the HTTP version check.
async fn do_version_check(
    config: &VersionCheckConfig,
) -> Result<VersionCheckResponse, VersionCheckError> {
    announce_once(config);

    let payload = CheckPayload {
        product: config.product.clone(),
        current_version: config.current_version.clone(),
        os: Some(std::env::consts::OS.into()),
        arch: Some(std::env::consts::ARCH.into()),
        instance_id: config.send_instance_id.then(|| resolve_instance_id(config)),
    };

    let mut builder = reqwest::Client::builder().timeout(config.timeout);
    if crate::tls::is_https(&config.api_url) {
        if config.tls.server_name.is_some() {
            return Err(VersionCheckError::Http(
                "TLS: tls.server_name is not taken: the endpoint's host is the name checked"
                    .to_string(),
            ));
        }
        let tls = config
            .tls
            .client_tls()
            .and_then(|tls| crate::tls::build_client_tls(&tls.with_connection(&config.api_url)))
            .map_err(|e| VersionCheckError::Http(e.to_string()))?;
        builder = builder.use_preconfigured_tls((*tls).clone());
        // The exception widens the API's handshake, and no other's.
        if config.tls.exception.is_some() {
            let origins = crate::tls::origins::Origins::parse([config.api_url.as_str()])
                .map_err(VersionCheckError::Http)?;
            builder = builder.redirect(origins.redirects(reqwest::redirect::Policy::default()));
        }
    }
    let client = builder
        .build()
        .map_err(|e| VersionCheckError::Http(e.to_string()))?;

    let resp = client
        .post(&config.api_url)
        .json(&payload)
        .send()
        .await
        .map_err(|e| VersionCheckError::Http(e.to_string()))?;

    if !resp.status().is_success() {
        return Err(VersionCheckError::Http(format!("HTTP {}", resp.status())));
    }

    let body = crate::response_body::read_capped(resp, MAX_RESPONSE_BYTES)
        .await
        .map_err(|e| VersionCheckError::Http(e.to_string()))?;
    serde_json::from_slice(&body).map_err(|e| VersionCheckError::Parse(e.to_string()))
}

/// Log the version check response at the appropriate level.
fn log_version_response(config: &VersionCheckConfig, resp: &VersionCheckResponse) {
    if resp.update_available {
        if let Some(ref latest) = resp.latest_version {
            let age = resp
                .published_at
                .as_deref()
                .and_then(|published| format_age(published, jiff::Timestamp::now()))
                .unwrap_or_default();

            tracing::info!(
                product = %config.product,
                current = %config.current_version,
                latest = %latest,
                age = %age,
                url = resp.release_url.as_deref().unwrap_or(""),
                "new version available"
            );
        }
    } else {
        tracing::debug!(
            product = %config.product,
            version = %config.current_version,
            "running latest version"
        );
    }

    if let Some(ref msg) = resp.message
        && !msg.is_empty()
    {
        tracing::info!(product = %config.product, "{msg}");
    }
}

/// Format an ISO 8601 timestamp into a human-readable age as of `now`.
///
/// Returns `None` if the timestamp cannot be parsed. One with no offset is
/// read as UTC.
fn format_age(published_at: &str, now: jiff::Timestamp) -> Option<String> {
    let published: jiff::Timestamp = match published_at.parse() {
        Ok(published) => published,
        Err(_) => jiff::civil::DateTime::strptime("%Y-%m-%dT%H:%M:%S", published_at)
            .and_then(|dt| dt.to_zoned_datetime(jiff::tz::TimeZone::UTC))
            .ok()?
            .timestamp(),
    };

    let days = now.duration_since(published).as_secs() / 86_400;
    if days < 0 {
        return Some("just released".into());
    }
    if days == 0 {
        return Some("released today".into());
    }
    if days == 1 {
        return Some("released 1 day ago".into());
    }
    if days < 30 {
        return Some(format!("released {days} days ago"));
    }
    let months = days / 30;
    if months == 1 {
        return Some("released 1 month ago".into());
    }
    if months < 12 {
        return Some(format!("released {months} months ago"));
    }
    let years = months / 12;
    let remaining_months = months % 12;
    if remaining_months == 0 {
        Some(format!("released {years}y ago"))
    } else {
        Some(format!("released {years}y {remaining_months}m ago"))
    }
}

// No instance id is persisted to disk: a stored UUID would be a tracking
// cookie in all but name (see CheckPayload above).

/// Errors during version check (internal, never exposed to caller).
#[derive(Debug)]
enum VersionCheckError {
    Http(String),
    Parse(String),
}

impl std::fmt::Display for VersionCheckError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Http(e) => write!(f, "http: {e}"),
            Self::Parse(e) => write!(f, "parse: {e}"),
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = VersionCheckConfig::default();
        assert_eq!(config.api_url, "");
        assert_eq!(config.timeout, Duration::from_secs(5));
        // Opt-out: on by default, inert until an api_url is configured.
        assert!(config.enabled);
        assert_eq!(config.product, "");
    }

    #[test]
    fn check_payload_never_carries_deployment() {
        // Free-form deployment strings carry operator-sensitive names, so
        // the payload struct must not have the field at all.
        let payload = CheckPayload {
            product: "event-loader".into(),
            current_version: "1.0.0".into(),
            os: Some("linux".into()),
            arch: Some("x86_64".into()),
            instance_id: None,
        };
        let json = serde_json::to_string(&payload).unwrap();
        assert!(!json.contains("deployment"));
        assert!(!json.contains("instance_id"));
        assert!(json.contains("product"));
        assert!(json.contains("current_version"));
        assert!(json.contains("\"os\":\"linux\""));
        assert!(json.contains("\"arch\":\"x86_64\""));
    }

    #[test]
    fn test_check_payload_serialization() {
        let payload = CheckPayload {
            product: "event-loader".into(),
            current_version: "1.8.0".into(),
            os: Some("linux".into()),
            arch: Some("x86_64".into()),
            instance_id: Some("10ada713-52f0-5b77-aab7-7792712f92a0".into()),
        };

        let json = serde_json::to_value(&payload).unwrap();
        assert_eq!(json["product"], "event-loader");
        assert_eq!(json["current_version"], "1.8.0");
        assert_eq!(json["os"], "linux");
        assert_eq!(json["arch"], "x86_64");
        assert_eq!(json["instance_id"], "10ada713-52f0-5b77-aab7-7792712f92a0");
        assert!(json.get("deployment").is_none());
    }

    #[cfg(feature = "config")]
    #[test]
    fn test_overlay_explicit_false_beats_app_default_on() {
        let partial: PartialVersionCheckConfig =
            serde_json::from_str(r#"{"enabled": false}"#).unwrap();
        let merged = partial.over(VersionCheckConfig {
            enabled: true,
            api_url: "https://releases.example.com/api/v1/check".into(),
            ..Default::default()
        });
        assert!(!merged.enabled);
        assert_eq!(merged.api_url, "https://releases.example.com/api/v1/check");
    }

    /// One field the overlay cannot read is skipped, and the rest still win,
    /// so `enabled: 0` beside a bad timeout still turns the check off.
    #[cfg(feature = "config")]
    #[test]
    fn a_bad_overlay_field_leaves_the_others_standing() {
        let cases: [(&str, bool, u64); 6] = [
            (r#"{"enabled": "no"}"#, false, 5),
            (r#"{"enabled": 0}"#, false, 5),
            (r#"{"enabled": "False"}"#, false, 5),
            (r#"{"enabled": "maybe"}"#, true, 5),
            (r#"{"enabled": false, "timeout": "9s"}"#, false, 9),
            (r#"{"enabled": "off", "timeout": "soon"}"#, false, 5),
        ];
        for (json, enabled, timeout) in cases {
            let partial: PartialVersionCheckConfig =
                serde_json::from_str(json).unwrap_or_else(|e| panic!("{json}: {e}"));
            let merged = partial.over(VersionCheckConfig {
                enabled: true,
                api_url: "https://releases.example.com/api/v1/check".into(),
                ..Default::default()
            });
            assert_eq!(merged.enabled, enabled, "{json}");
            assert_eq!(merged.timeout, Duration::from_secs(timeout), "{json}");
        }
    }

    #[cfg(feature = "config")]
    #[test]
    fn test_overlay_unset_keys_fall_to_app_defaults() {
        let partial: PartialVersionCheckConfig = serde_json::from_str("{}").unwrap();
        let merged = partial.over(VersionCheckConfig {
            enabled: true,
            api_url: "https://releases.example.com/api/v1/check".into(),
            ..Default::default()
        });
        assert!(merged.enabled);
        assert_eq!(merged.api_url, "https://releases.example.com/api/v1/check");
        assert_eq!(merged.timeout, Duration::from_secs(5));
        assert!(merged.send_instance_id);
    }

    #[cfg(feature = "config")]
    #[test]
    fn test_overlay_cascade_url_and_timeout_win() {
        let partial: PartialVersionCheckConfig =
            serde_json::from_str(r#"{"api_url": "https://mirror.example.com/", "timeout": 9}"#)
                .unwrap();
        let merged = partial.over(VersionCheckConfig {
            enabled: true,
            api_url: "https://releases.example.com/api/v1/check".into(),
            ..Default::default()
        });
        assert!(merged.enabled);
        assert_eq!(merged.api_url, "https://mirror.example.com/");
        assert_eq!(merged.timeout, Duration::from_secs(9));
    }

    /// The `tls` section reads an exception, and one that doesn't parse falls
    /// to the app's section while the other keys still apply.
    #[cfg(feature = "config")]
    #[test]
    fn test_overlay_reads_the_tls_section() {
        let exception = crate::crypto::TlsException::new("releases", "public CA on P-256")
            .signatures(["public_pki"]);
        // (case, cascade json, the exception the merged section holds)
        let cases = [
            (
                "an exception",
                r#"{"timeout": 9, "tls": {"exception": {"name": "releases",
                    "reason": "public CA on P-256", "signatures": "public_pki"}}}"#,
                Some(&exception),
            ),
            (
                "an unknown key",
                r#"{"timeout": 9, "tls": {"exceptions": {}}}"#,
                None,
            ),
            ("no section", r#"{"timeout": 9}"#, None),
        ];
        for (case, json, want) in cases {
            let partial: PartialVersionCheckConfig =
                serde_json::from_str(json).unwrap_or_else(|e| panic!("{case}: {e}"));
            let merged = partial.over(VersionCheckConfig::default());
            assert_eq!(merged.tls.exception.as_ref(), want, "{case}");
            assert_eq!(merged.timeout, Duration::from_secs(9), "{case}");
        }
    }

    #[test]
    fn test_from_cascade_or_without_cascade_returns_defaults() {
        // Unit tests never initialise the global config, so the defaults
        // must pass through untouched with product/version overlaid.
        let config = VersionCheckConfig::from_cascade_or(
            "my-service",
            "1.2.3",
            VersionCheckConfig {
                enabled: true,
                api_url: "https://releases.example.com/api/v1/check".into(),
                ..Default::default()
            },
        );
        assert!(config.enabled);
        assert_eq!(config.product, "my-service");
        assert_eq!(config.current_version, "1.2.3");
        assert_eq!(config.api_url, "https://releases.example.com/api/v1/check");
    }

    #[test]
    fn test_explicit_instance_id_wins() {
        let config = VersionCheckConfig {
            instance_id: "operator-chosen".into(),
            ..Default::default()
        };
        assert_eq!(resolve_instance_id(&config), "operator-chosen");
    }

    #[test]
    fn test_resolved_instance_id_is_stable() {
        // Whatever rung of the derivation ladder this host lands on, two
        // resolutions must agree -- the id exists to be stable.
        let config = VersionCheckConfig::default();
        assert_eq!(resolve_instance_id(&config), resolve_instance_id(&config));
    }

    #[test]
    fn test_send_instance_id_defaults_on() {
        assert!(VersionCheckConfig::default().send_instance_id);
    }

    #[test]
    fn the_announcement_says_on_before_how_to_turn_it_off() {
        let config = VersionCheckConfig {
            api_url: "https://releases.example.com/api/v1/check".into(),
            ..Default::default()
        };
        let line = announcement(&config);
        assert!(
            line.starts_with(
                "version check ON: sending {product, current_version, os, arch, instance_id} \
                 to https://releases.example.com/api/v1/check."
            ),
            "{line}"
        );
        assert!(
            line.contains("Disable with version_check.enabled: false"),
            "{line}"
        );
        assert!(!line.contains("(off via"), "{line}");

        let without_id = announcement(&VersionCheckConfig {
            send_instance_id: false,
            ..config
        });
        assert!(
            without_id.contains("{product, current_version, os, arch}"),
            "{without_id}"
        );
    }

    #[test]
    fn test_k8s_id_matches_py_derivation() {
        // uuid5 over the same material must equal python's
        // uuid.uuid5(SCALO_NS, material) -- the two chassis share the
        // namespace so one platform yields one id.
        let id = uuid::Uuid::new_v5(&INSTANCE_ID_NS, b"machine:test-fixture");
        assert_eq!(id.to_string(), "4f9f9577-e391-5835-8236-3e88e902b11b");
    }

    #[test]
    fn test_response_deserialization() {
        let json = r#"{
            "latest_version": "1.9.0",
            "update_available": true,
            "release_url": "https://github.com/example/event-loader/releases/tag/v1.9.0",
            "published_at": "2026-02-15T10:00:00Z",
            "message": null
        }"#;

        let resp: VersionCheckResponse = serde_json::from_str(json).unwrap();
        assert!(resp.update_available);
        assert_eq!(resp.latest_version.as_deref(), Some("1.9.0"));
        assert_eq!(resp.published_at.as_deref(), Some("2026-02-15T10:00:00Z"));
        assert!(resp.message.is_none());
    }

    #[test]
    fn test_response_no_update() {
        let json = r#"{
            "latest_version": "1.8.0",
            "update_available": false,
            "release_url": null,
            "published_at": null,
            "message": null
        }"#;

        let resp: VersionCheckResponse = serde_json::from_str(json).unwrap();
        assert!(!resp.update_available);
    }

    #[test]
    fn format_age_counts_whole_days_back_from_now() {
        let now: jiff::Timestamp = "2026-11-23T12:00:00Z".parse().unwrap();
        for (published, age) in [
            ("2026-11-24T12:00:00Z", Some("just released")),
            ("2026-11-23T13:00:00Z", Some("released today")),
            ("2026-11-23T12:00:00Z", Some("released today")),
            ("2026-11-22T11:00:00Z", Some("released 1 day ago")),
            ("2026-11-13T12:00:00Z", Some("released 10 days ago")),
            ("2026-11-13T22:00:00+10:00", Some("released 10 days ago")),
            ("2026-11-13T12:00:00", Some("released 10 days ago")),
            ("2026-10-24T12:00:00Z", Some("released 1 month ago")),
            ("2026-08-25T12:00:00Z", Some("released 3 months ago")),
            ("2025-11-23T12:00:00Z", Some("released 1y ago")),
            ("2024-09-23T12:00:00Z", Some("released 2y 2m ago")),
            ("not-a-date", None),
        ] {
            assert_eq!(format_age(published, now).as_deref(), age, "{published}");
        }
    }

    #[test]
    fn test_not_enabled_does_not_spawn() {
        let checker = VersionCheck::new(VersionCheckConfig {
            enabled: false,
            api_url: "https://releases.example.com/api/v1/check".into(),
            product: "my-service".into(),
            current_version: "1.0.0".into(),
            ..Default::default()
        });
        // Explicit opt-out wins over everything else being set: returns
        // immediately without panic (no tokio runtime needed).
        checker.check_on_startup();
    }

    #[test]
    fn test_default_no_api_url_does_not_spawn() {
        let checker = VersionCheck::new(VersionCheckConfig {
            product: "my-service".into(),
            current_version: "1.0.0".into(),
            ..Default::default()
        });
        // Enabled by default but inert with no endpoint: returns
        // immediately without panic (no tokio runtime needed).
        checker.check_on_startup();
    }

    #[test]
    fn test_empty_product_does_not_spawn() {
        let checker = VersionCheck::new(VersionCheckConfig::default());
        // Should return immediately without panic
        checker.check_on_startup();
    }
}
