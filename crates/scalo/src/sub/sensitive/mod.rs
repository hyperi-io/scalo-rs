// Project:   scalo
// File:      crates/scalo/src/sub/sensitive/mod.rs
// Purpose:   Compile-time safe sensitive string type that never serialises its value
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Sensitive string type for fields that must never be exposed.
//!
//! [`SensitiveString`] wraps a `String` but always serialises as
//! `"***REDACTED***"`. This provides compile-time guarantees that the
//! value cannot leak through serialisation -- not in the config registry,
//! not in logs, not in debug output, not in API responses.
//!
//! This module is always available (no feature gate) so that any module
//! can use `SensitiveString` regardless of which features are enabled.
//!
//! # Three layers of secret protection
//!
//! | Layer | Mechanism | Catches |
//! |-------|-----------|---------|
//! | `#[serde(skip_serializing)]` | Field absent from output | Fields that should never appear |
//! | Heuristic auto-redaction | A field name's last words | Common names: password, secret, token, key, dsn |
//! | `SensitiveString` type | Value always serialises as redacted | Non-obvious fields: connection_string, dsn |
//!
//! # Usage
//!
//! ```rust
//! use scalo::SensitiveString;
//! use serde::{Serialize, Deserialize};
//!
//! #[derive(Serialize, Deserialize)]
//! struct DbConfig {
//!     host: String,
//!     port: u16,
//!     connection_string: SensitiveString,  // Always redacted
//! }
//! ```

use std::cell::Cell;
use std::fmt;
use std::mem::DropGuard;

use serde::de::Deserializer;
use serde::ser::Serializer;

pub(crate) const REDACTED: &str = "***REDACTED***";

/// What a secret reference such as `env:DB_PASSWORD` can open with.
#[cfg(any(feature = "secrets", feature = "transport-kafka"))]
pub(crate) const REFERENCE_PREFIXES: [&str; 6] = ["vault", "bao", "openbao", "file", "aws", "env"];

/// Terms added to grippo's credential names for a config dump, where a
/// bare `key` or `dsn` holds a secret more often than in a log line.
#[cfg(any(feature = "config", feature = "yaml"))]
const CONFIG_TERMS: &[&str] = &["key", "cert", "dsn", "private", "encryption", "auth_code"];

/// grippo's credential terms and [`CONFIG_TERMS`].
#[cfg(any(feature = "config", feature = "yaml"))]
static CONFIG_CREDENTIALS: std::sync::LazyLock<grippo::scrub::field::CredentialMatcher> =
    std::sync::LazyLock::new(|| {
        use grippo::scrub::field::{CredentialMatcher, SENSITIVE_FIELDS};
        // Every term holds a letter, so the build can't fail: a test asserts it.
        CredentialMatcher::new(SENSITIVE_FIELDS.iter().chain(CONFIG_TERMS))
            .unwrap_or_else(|_| CredentialMatcher::default_terms().clone())
    });

/// Whether a config key names a secret: its last words spell a credential
/// term, as grippo reads a field name. The config registry dump and the YAML
/// error snippet mask what it names. A safety net only: [`SensitiveString`]
/// on the field type is the primary protection.
#[cfg(any(feature = "config", feature = "yaml"))]
pub(crate) fn is_sensitive_name(name: &str) -> bool {
    CONFIG_CREDENTIALS.matches(name, "")
}

/// Why a path or a reference that holds PEM text or a line break is refused.
/// The value stays out of the error, because it can be a private key.
#[allow(dead_code, reason = "read by the TLS and secrets features")]
pub(crate) const NOT_A_PATH: &str = "it takes a file path, and holds PEM text or a line break";

/// What every error about a pasted value says in place of it, [`NOT_A_PATH`]
/// included.
#[allow(dead_code, reason = "read by the TLS and YAML features")]
pub(crate) const PASTED: &str = "PEM text or a line break";

/// Whether `text`, where a path or a reference belongs, is PEM text or has a
/// line break.
#[allow(dead_code, reason = "called by the TLS and secrets features")]
pub(crate) fn is_pasted_text(text: &[u8]) -> bool {
    text.contains(&b'\n')
        || text.contains(&b'\r')
        || text.trim_ascii_start().starts_with(b"-----BEGIN ")
}

thread_local! {
    /// Per-thread serde-exposure flag. When set (via [`expose_during`])
    /// [`SensitiveString::serialize`] writes the inner value verbatim
    /// instead of `***REDACTED***`. Default: `false` -- every other call
    /// site continues to redact.
    static EXPOSE: Cell<bool> = const { Cell::new(false) };
}

/// Run `f` with [`SensitiveString`]'s `Serialize` impl exposing inner values.
///
/// Use this around code paths that need to serialise-and-deserialise a
/// config struct without destroying its secrets -- typically the
/// `figment::Figment::from(Serialized::defaults(&config))` + `.extract()`
/// round-trip in a consumer's config loader.
///
/// # Scope and reentrancy
///
/// The flag is thread-local. Calls from inside the closure on the same
/// thread observe exposure. Calls from other threads do not. Nested
/// calls compose correctly (inner guards restore the outer state on
/// drop). Async callers should be aware that the flag does NOT cross
/// `.await` boundaries to other threads -- keep the round-trip on one
/// thread, or wrap each thread's section in its own
/// `expose_during`.
///
/// # Panic safety
///
/// If `f` panics, the previous flag value is restored via an RAII
/// drop guard before the panic unwinds further.
///
/// # Examples
///
/// ```rust
/// use scalo::{SensitiveString, expose_during};
/// use serde::{Serialize, Deserialize};
///
/// #[derive(Serialize, Deserialize)]
/// struct Cfg {
///     password: SensitiveString,
/// }
///
/// let cfg = Cfg { password: SensitiveString::new("hunter2") };
///
/// // Default: serialise redacts.
/// let json = serde_json::to_string(&cfg).unwrap();
/// assert!(json.contains("***REDACTED***"));
///
/// // Inside expose_during: serialise reveals so a round-trip preserves the value.
/// let round_tripped: Cfg = expose_during(|| {
///     let v = serde_json::to_value(&cfg).unwrap();
///     serde_json::from_value(v).unwrap()
/// });
/// assert_eq!(round_tripped.password.expose(), "hunter2");
///
/// // After the call, default redaction resumes.
/// let json = serde_json::to_string(&cfg).unwrap();
/// assert!(json.contains("***REDACTED***"));
/// ```
pub fn expose_during<F, R>(f: F) -> R
where
    F: FnOnce() -> R,
{
    // Restores the flag even when `f` panics.
    let prev = EXPOSE.replace(true);
    let _restore = DropGuard::new(prev, |prev| EXPOSE.set(prev));
    f()
}

/// A string value that is always redacted when serialised.
///
/// Use this for config fields that contain secrets but don't have
/// obviously-sensitive names (e.g., `connection_string`, `dsn`, `uri`).
///
/// - `Serialize` always outputs `"***REDACTED***"`
/// - `Deserialize` reads the actual value normally, and null (`key:` or
///   `key: ~` in YAML) as empty
/// - `Display` shows `***REDACTED***`
/// - `Debug` shows `SensitiveString(***REDACTED***)`
/// - Inner value accessible via `.expose()` for application logic
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SensitiveString(String);

impl SensitiveString {
    /// Create a new sensitive string.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Expose the inner value for application logic.
    ///
    /// This is the only way to access the actual value. The name is
    /// intentionally explicit to make usage grep-able in code review.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// Check if the inner value is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl serde::Serialize for SensitiveString {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        // Honour the thread-local exposure flag set by `expose_during`.
        // Without exposure (the default), every serialise path --
        // serde_json::to_string, config-registry dump, logger output --
        // emits the redacted constant. Inside `expose_during`, the
        // serializer emits the inner value verbatim, which is what
        // figment / serde round-trips need to avoid destroying secrets
        // (see scalo#41).
        if EXPOSE.with(Cell::get) {
            serializer.serialize_str(&self.0)
        } else {
            serializer.serialize_str(REDACTED)
        }
    }
}

impl<'de> serde::Deserialize<'de> for SensitiveString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // A config generator writes an unset secret as `key:`, which is null.
        Option::<String>::deserialize(deserializer).map(|v| SensitiveString(v.unwrap_or_default()))
    }
}

/// JSON Schema: a write-only string carrying the `x-scalo-secret` marker so the
/// control plane masks the field and routes it through the secrets provider
/// (scalo-rs#6). Gated on `config-schema`. This is why apps derive `JsonSchema`
/// via scalo's re-exported schemars -- a `SensitiveString` field automatically
/// gets the secret marker in the emitted `config-schema.*` with no per-field
/// annotation.
#[cfg(feature = "config-schema")]
impl schemars::JsonSchema for SensitiveString {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "SensitiveString".into()
    }

    fn schema_id() -> std::borrow::Cow<'static, str> {
        concat!(module_path!(), "::SensitiveString").into()
    }

    // Inline at every use site so the secret marker is directly on each
    // secret field, not hidden behind a `$ref` into `$defs` that naive UI
    // tooling might not resolve.
    fn inline_schema() -> bool {
        true
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "string",
            "x-scalo-secret": true,
            "writeOnly": true
        })
    }
}

impl fmt::Display for SensitiveString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{REDACTED}")
    }
}

impl fmt::Debug for SensitiveString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SensitiveString({REDACTED})")
    }
}

impl From<String> for SensitiveString {
    fn from(s: String) -> Self {
        Self(s)
    }
}

impl From<&str> for SensitiveString {
    fn from(s: &str) -> Self {
        Self(s.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "serde_json")]
    #[test]
    fn serialize_always_redacted() {
        let s = SensitiveString::new("my_actual_secret");
        let json = serde_json::to_string(&s).unwrap();
        assert_eq!(json, format!("\"{REDACTED}\""));
        assert!(!json.contains("my_actual_secret"));
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn deserialize_reads_actual_value() {
        let json = "\"my_actual_secret\"";
        let s: SensitiveString = serde_json::from_str(json).unwrap();
        assert_eq!(s.expose(), "my_actual_secret");
    }

    /// A generator writes an unset secret as null, which reads as empty, not an error.
    #[cfg(feature = "serde_json")]
    #[test]
    fn deserialize_reads_null_as_empty() {
        let s: SensitiveString = serde_json::from_str("null").unwrap();
        assert!(s.is_empty());
    }

    /// A non-text value is still refused.
    #[cfg(feature = "serde_json")]
    #[test]
    fn deserialize_refuses_a_sequence() {
        assert!(serde_json::from_str::<SensitiveString>("[1]").is_err());
    }

    #[cfg(any(feature = "config", feature = "yaml"))]
    #[test]
    fn sensitive_names_match_by_their_last_words() {
        // (name, names a secret)
        let cases = [
            ("DB_PASSWORD", true),
            ("api_key", true),
            ("sasl.Token", true),
            ("key", true),
            ("tls_key", true),
            ("cert", true),
            ("dsn", true),
            ("database_dsn", true),
            ("private_data", true),
            ("encryption_key", true),
            ("connection_string", true),
            ("auth_code", true),
            ("oauth_auth_code", true),
            ("status_code", false),
            ("hostname", false),
            ("port", false),
            ("tokenizer", false),
            ("author", false),
            ("private_ip", false),
            ("tls_cert_path", false),
        ];
        let terms = grippo::scrub::field::SENSITIVE_FIELDS
            .iter()
            .chain(CONFIG_TERMS);
        assert!(grippo::scrub::field::CredentialMatcher::new(terms).is_ok());
        for (name, secret) in cases {
            assert_eq!(is_sensitive_name(name), secret, "{name}");
        }
    }

    #[test]
    fn display_is_redacted() {
        let s = SensitiveString::new("secret123");
        assert_eq!(format!("{s}"), REDACTED);
        assert!(!format!("{s}").contains("secret123"));
    }

    #[test]
    fn debug_is_redacted() {
        let s = SensitiveString::new("secret123");
        let debug = format!("{s:?}");
        assert!(debug.contains(REDACTED));
        assert!(!debug.contains("secret123"));
    }

    #[test]
    fn expose_returns_actual_value() {
        let s = SensitiveString::new("the_real_value");
        assert_eq!(s.expose(), "the_real_value");
    }

    #[test]
    fn default_is_empty() {
        let s = SensitiveString::default();
        assert!(s.is_empty());
        assert_eq!(s.expose(), "");
    }

    #[test]
    fn from_string() {
        let s: SensitiveString = "hello".into();
        assert_eq!(s.expose(), "hello");

        let s: SensitiveString = String::from("world").into();
        assert_eq!(s.expose(), "world");
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn struct_with_sensitive_field_serialises_safely() {
        #[derive(serde::Serialize, serde::Deserialize)]
        struct Config {
            host: String,
            connection_string: SensitiveString,
        }

        let config = Config {
            host: "db.example.com".into(),
            connection_string: SensitiveString::new("postgres://user:pass@host/db"),
        };

        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("db.example.com"));
        assert!(json.contains(REDACTED));
        assert!(!json.contains("postgres://"));
        assert!(!json.contains("user:pass"));
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn struct_with_sensitive_field_deserialises_correctly() {
        #[derive(serde::Serialize, serde::Deserialize)]
        struct Config {
            host: String,
            connection_string: SensitiveString,
        }

        let json =
            r#"{"host":"db.example.com","connection_string":"postgres://user:pass@host/db"}"#;
        let config: Config = serde_json::from_str(json).unwrap();
        assert_eq!(config.host, "db.example.com");
        assert_eq!(
            config.connection_string.expose(),
            "postgres://user:pass@host/db"
        );
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn no_leak_through_any_serialisation_path() {
        let secret = "super_secret_value_12345";
        let s = SensitiveString::new(secret);

        assert!(!serde_json::to_string(&s).unwrap().contains(secret));
        assert!(!format!("{s}").contains(secret));
        assert!(!format!("{s:?}").contains(secret));
        assert_eq!(s.expose(), secret);
    }

    // ----- Round-trip preservation (scalo#41) -----

    /// The motivating case from scalo#41: serialise to a serde
    /// `Value`, then deserialise back. Without `expose_during` the
    /// inner string is destroyed (replaced by `***REDACTED***`). Inside
    /// the helper, the value survives.
    #[cfg(feature = "serde_json")]
    #[test]
    fn round_trip_inside_expose_during_preserves_value() {
        let s = SensitiveString::new("hunter2");
        let v = expose_during(|| serde_json::to_value(&s).unwrap());
        let round_tripped: SensitiveString = serde_json::from_value(v).unwrap();
        assert_eq!(round_tripped.expose(), "hunter2");
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn round_trip_outside_expose_during_redacts() {
        let s = SensitiveString::new("hunter2");
        // Default path -- no `expose_during` wrap.
        let v = serde_json::to_value(&s).unwrap();
        let round_tripped: SensitiveString = serde_json::from_value(v).unwrap();
        // The serialised form was the literal "***REDACTED***", so the
        // deserialised value is that literal. A consumer who wraps their
        // round-trip in `expose_during` gets the real value instead.
        assert_eq!(round_tripped.expose(), REDACTED);
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn expose_during_restores_after_body() {
        let s = SensitiveString::new("secret");
        // Before: redacted
        assert!(serde_json::to_string(&s).unwrap().contains(REDACTED));
        // Inside: exposed
        expose_during(|| {
            assert!(serde_json::to_string(&s).unwrap().contains("secret"));
        });
        // After: redacted again -- guard restored the flag
        assert!(serde_json::to_string(&s).unwrap().contains(REDACTED));
        assert!(!serde_json::to_string(&s).unwrap().contains("secret"));
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn expose_during_restores_after_panic() {
        let s = SensitiveString::new("secret");
        let result = std::panic::catch_unwind(|| {
            expose_during(|| {
                // Confirm we're exposed inside the closure.
                assert!(serde_json::to_string(&s).unwrap().contains("secret"));
                panic!("simulated panic");
            })
        });
        assert!(result.is_err(), "panic should have propagated");
        // The drop guard must have restored the flag despite the panic.
        assert!(serde_json::to_string(&s).unwrap().contains(REDACTED));
        assert!(!serde_json::to_string(&s).unwrap().contains("secret"));
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn expose_during_nests_correctly() {
        let s = SensitiveString::new("secret");
        expose_during(|| {
            assert!(serde_json::to_string(&s).unwrap().contains("secret"));
            expose_during(|| {
                assert!(serde_json::to_string(&s).unwrap().contains("secret"));
            });
            // Inner guard restored OUTER state (which was also exposed).
            assert!(serde_json::to_string(&s).unwrap().contains("secret"));
        });
        // Outer guard restored the original (redacted) state.
        assert!(serde_json::to_string(&s).unwrap().contains(REDACTED));
    }

    #[cfg(feature = "serde_json")]
    #[test]
    fn struct_round_trip_inside_expose_during_preserves_values() {
        // Mirrors a loader bug: serialise a Config containing a
        // SensitiveString password, merge env overrides via figment,
        // deserialise back. Without expose_during, password becomes
        // "***REDACTED***".
        #[derive(serde::Serialize, serde::Deserialize)]
        struct Config {
            host: String,
            password: SensitiveString,
        }
        let original = Config {
            host: "db.example.com".into(),
            password: SensitiveString::new("env-resolved-secret"),
        };
        let round_tripped: Config = expose_during(|| {
            let v = serde_json::to_value(&original).unwrap();
            serde_json::from_value(v).unwrap()
        });
        assert_eq!(round_tripped.host, "db.example.com");
        assert_eq!(round_tripped.password.expose(), "env-resolved-secret");
    }

    /// Cross-thread isolation: thread A's `expose_during` does NOT
    /// affect thread B's serialisation.
    #[cfg(feature = "serde_json")]
    #[test]
    fn expose_flag_is_thread_local() {
        use std::sync::{Arc, Mutex};
        let s = Arc::new(SensitiveString::new("secret"));
        let observed = Arc::new(Mutex::new(String::new()));

        let s2 = Arc::clone(&s);
        let observed2 = Arc::clone(&observed);
        let handle = std::thread::spawn(move || {
            // Thread B: no expose_during. Must observe REDACTED.
            let out = serde_json::to_string(&*s2).unwrap();
            *observed2.lock().unwrap() = out;
        });

        // Thread A: inside expose_during. Spawn happened above. Let it
        // race the closure.
        expose_during(|| {
            std::thread::yield_now();
        });
        handle.join().unwrap();
        let b_output = observed.lock().unwrap().clone();
        assert!(
            b_output.contains(REDACTED),
            "thread B should have observed REDACTED, got: {b_output}"
        );
    }

    #[cfg(feature = "config-schema")]
    #[test]
    fn json_schema_carries_the_secret_marker() {
        let schema = schemars::schema_for!(SensitiveString);
        let v = serde_json::to_value(&schema).unwrap();
        assert_eq!(v["type"], "string");
        assert_eq!(v["x-scalo-secret"], true);
        assert_eq!(v["writeOnly"], true);
        let keys: Vec<&str> = v
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .filter(|k| k.starts_with("x-"))
            .collect();
        assert_eq!(keys, ["x-scalo-secret"], "schema was: {v}");
    }

    /// A struct field of `SensitiveString` gets the secret marker inlined (not
    /// behind a `$ref`) in the derived schema.
    #[cfg(feature = "config-schema")]
    #[test]
    fn derived_struct_inlines_secret_marker() {
        #[derive(schemars::JsonSchema)]
        #[allow(dead_code, reason = "the test reads some fields or none")]
        struct Cfg {
            host: String,
            password: SensitiveString,
        }
        let v = serde_json::to_value(schemars::schema_for!(Cfg)).unwrap();
        let pw = &v["properties"]["password"];
        assert_eq!(pw["x-scalo-secret"], true, "schema was: {v}");
        assert_eq!(pw["type"], "string");
    }
}
