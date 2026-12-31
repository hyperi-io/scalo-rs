// Project:   scalo
// File:      crates/scalo/src/sub/config/flat_env.rs
// Purpose:   Flat environment variable override helpers for K8s-friendly config
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Flat environment variable override helpers.
//!
//! Data-plane services running in Kubernetes receive configuration via flat env
//! vars set by the deployment tooling through Helm. These use single underscores
//! as separators (e.g., `EVENT_LOADER_KAFKA_BROKERS`), which differs from figment's
//! double-underscore convention for nested keys.
//!
//! This module provides:
//! - Runtime helper functions for reading flat env vars with type conversion
//! - The [`ApplyFlatEnv`] trait for applying overrides to config structs
//! - The [`Normalize`] trait for config normalisation after all sources merge
//! - A generic [`load_config`] function that orchestrates the full cascade
//!
//! ## Usage
//!
//! An [`ApplyFlatEnv`] impl calls the helper functions, and they work
//! standalone too:
//!
//! ```rust,no_run
//! use scalo::config::flat_env::*;
//!
//! // In production, env vars are set by the container/K8s ConfigMap.
//! // std::env::set_var is unsafe in edition 2024 -- use temp_env in tests.
//! if let Some(host) = flat_env_string("MYAPP", "HOST") {
//!     println!("Host override: {host}");
//! }
//! ```

use std::collections::BTreeSet;
use std::str::FromStr;
use std::sync::{Mutex, PoisonError};

use super::empty_env::EmptyEnv;

/// Every `{PREFIX}_{SUFFIX}` name a flat lookup has asked for, set or not.
static LOOKED_UP: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Remember that `key` is a flat name something reads.
pub(super) fn note_lookup(key: &str) {
    LOOKED_UP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(key.to_string());
}

/// Whether a flat lookup has asked for `key`.
#[cfg(all(test, feature = "transport-kafka-config", feature = "dlq"))]
pub(super) fn was_looked_up(key: &str) -> bool {
    LOOKED_UP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(key)
}

// ---------------------------------------------------------------------------
// Runtime helper functions
// ---------------------------------------------------------------------------

/// The value of `key`, noting it as a flat lookup. An empty value is `None`
/// unless the global cascade's options read it as set.
fn flat_value(key: &str) -> Option<String> {
    note_lookup(key);
    crate::env::var(key).filter(|v| !v.is_empty() || EmptyEnv::ambient().reads_empty(key))
}

/// Read a flat env var `{PREFIX}_{SUFFIX}` as a `String`.
///
/// Returns `None` if the variable is unset or empty. An empty one is
/// `Some("")` where the global cascade's `ConfigOptions::env_empty_as_set`
/// names it, or its `env_empty_as_unset` is off.
/// Logs at debug level when an override is applied.
#[must_use]
pub fn flat_env_string(prefix: &str, suffix: &str) -> Option<String> {
    let key = format!("{prefix}_{suffix}");
    let value = flat_value(&key)?;
    tracing::debug!(env_var = %key, "flat env override applied");
    Some(value)
}

/// Read a flat env var as a comma-separated list.
///
/// Trims whitespace from each element and filters out empty strings.
/// Returns `None` if the variable is unset or empty, as [`flat_env_string`]
/// does, and an empty list for an empty one the cascade's options read as set.
#[must_use]
pub fn flat_env_list(prefix: &str, suffix: &str) -> Option<Vec<String>> {
    flat_env_string(prefix, suffix).map(|v| {
        v.split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect()
    })
}

/// Read a flat env var as a `bool`.
///
/// Accepts (case-insensitive): `true`, `1`, `yes` as true; `false`, `0`, `no` as false.
/// Logs a warning and returns `None` for unrecognised values.
#[must_use]
pub fn flat_env_bool(prefix: &str, suffix: &str) -> Option<bool> {
    flat_env_string(prefix, suffix).and_then(|v| {
        parse_flag(&v).or_else(|| {
            let key = format!("{prefix}_{suffix}");
            super::warn_env_ignored(&key, "invalid bool value");
            None
        })
    })
}

/// `true`, `1` and `yes` are true, `false`, `0` and `no` false, in any case.
pub(crate) fn parse_flag(text: &str) -> Option<bool> {
    match text.to_lowercase().as_str() {
        "true" | "1" | "yes" => Some(true),
        "false" | "0" | "no" => Some(false),
        _ => None,
    }
}

/// Read a flat env var and parse via [`FromStr`].
///
/// Returns `None` if the variable is unset, empty, or fails to parse.
/// Logs a warning on parse failure.
#[must_use]
pub fn flat_env_parsed<T: FromStr>(prefix: &str, suffix: &str) -> Option<T> {
    flat_env_string(prefix, suffix).and_then(|v| {
        v.parse::<T>().ok().or_else(|| {
            let key = format!("{prefix}_{suffix}");
            super::warn_env_ignored(&key, "failed to parse");
            None
        })
    })
}

/// Read a flat env var as a `String`, masking the value in debug output.
///
/// Behaves identically to [`flat_env_string`] but does not include the
/// value in log messages. Use for passwords, tokens, and API keys.
#[must_use]
pub fn flat_env_string_sensitive(prefix: &str, suffix: &str) -> Option<String> {
    let key = format!("{prefix}_{suffix}");
    let value = flat_value(&key)?;
    tracing::debug!(env_var = %key, "flat env override applied (sensitive, value masked)");
    Some(value)
}

// ---------------------------------------------------------------------------
// Traits
// ---------------------------------------------------------------------------

/// Trait for flat environment variable override application.
///
/// Implemented by hand for each config struct.
/// Each implementation reads `{prefix}_{FIELD_NAME}` env vars and applies
/// them to the struct fields, overriding values from YAML/figment.
pub trait ApplyFlatEnv {
    /// Apply flat environment variable overrides to this config struct.
    ///
    /// The `prefix` is prepended to each field's suffix to form the full
    /// env var name. For nested structs marked with `#[env_section]`, the
    /// field name is appended to the prefix before recursing.
    fn apply_flat_env(&mut self, prefix: &str);

    /// Generate documentation for all supported env vars.
    ///
    /// Returns a list of [`EnvVarDoc`] entries describing each env var
    /// this struct accepts. Used by `emit-env-docs` CLI subcommands.
    #[must_use]
    fn env_var_docs(prefix: &str) -> Vec<EnvVarDoc>
    where
        Self: Sized,
    {
        let _ = prefix; // default implementation returns empty
        Vec::new()
    }
}

/// Trait for config normalisation after all sources are merged.
///
/// Normalisation handles implied settings that should apply regardless of
/// how a value arrived (YAML, env var, CLI arg). For example, setting SASL
/// credentials implies `sasl.enabled = true`.
///
/// Called after: YAML -> figment env -> flat env overrides.
/// Called before: `validate()`.
pub trait Normalize {
    /// The app's own defaults, where they differ from what a missing key reads
    /// as. The typed loaders lay the config file, or the cascade, over them key
    /// by key, so a file with half a `dlq` section keeps the app's values for
    /// the other half. Env overrides apply after that.
    ///
    /// The file must still load into the type by itself. A list, an enum with
    /// fields, or a section inside a `#[serde(flatten)]` field replaces the
    /// app's. A map adds to the app's map.
    ///
    /// - A `#[serde(skip_serializing)]` field reads as if the app gave no
    ///   default, because the values are laid over each other as serialised.
    /// - `load_config` here and scalo's own `from_cascade` readers don't see
    ///   these defaults.
    #[must_use]
    fn defaults() -> Option<Self>
    where
        Self: Sized,
    {
        None
    }

    /// Normalise config: infer implied settings, set defaults based on other fields.
    fn normalize(&mut self) {}
}

/// Documentation for a single env var (generated by derive macro).
#[derive(Debug, Clone)]
pub struct EnvVarDoc {
    /// Full env var name (e.g., `EVENT_LOADER_KAFKA_BROKERS`).
    pub name: String,
    /// Rust field path (e.g., `kafka.brokers`).
    pub field_path: String,
    /// Type hint for documentation (e.g., `"string"`, `"list"`, `"bool"`, `"u64"`).
    pub type_hint: &'static str,
    /// Whether the value is sensitive (should be masked in docs/logs).
    pub sensitive: bool,
}

// ---------------------------------------------------------------------------
// Generic config loader
// ---------------------------------------------------------------------------

/// Load config with full cascade: YAML -> figment env -> flat env -> normalise.
///
/// It orchestrates:
/// 1. `.env` loading (via dotenvy), only when no `config_path` is given
/// 2. YAML file discovery and loading. With `config_path` that file is the
///    settings layer and the standard locations (the working directory,
///    `/config/` and the user's `~/.config/`) are not searched
/// 3. Figment env var merging (double-underscore nesting)
/// 4. Flat env overrides (single-underscore, K8s-friendly)
/// 5. Normalisation (infer implied settings)
///
/// [`load_typed`](super::load_typed) reads a named file directly instead,
/// and reports the keys `T` skipped.
///
/// # Errors
///
/// Returns a [`ConfigError`](super::ConfigError) if `config_path` names no
/// file, or loading or deserialisation fails.
pub fn load_config<T>(config_path: Option<&str>, env_prefix: &str) -> Result<T, super::ConfigError>
where
    T: serde::de::DeserializeOwned + ApplyFlatEnv + Normalize,
{
    load_config_with(config_path, env_prefix, &super::ConfigOptions::default())
}

/// [`load_config`] with the cascade's options, for a caller that has not run
/// [`setup`](super::setup). `options` is used as given, except that the
/// arguments set `env_prefix`, `search_standard_paths` and `load_dotenv`, and
/// `config_path` joins `config_paths`. The flat spellings read the global
/// cascade's `env_empty_as_set` and `env_empty_as_unset`, not these.
///
/// # Errors
///
/// As [`load_config`].
pub fn load_config_with<T>(
    config_path: Option<&str>,
    env_prefix: &str,
    options: &super::ConfigOptions,
) -> Result<T, super::ConfigError>
where
    T: serde::de::DeserializeOwned + ApplyFlatEnv + Normalize,
{
    let mut opts = super::ConfigOptions {
        env_prefix: env_prefix.to_string(),
        search_standard_paths: config_path.is_none(),
        load_dotenv: config_path.is_none(),
        ..options.clone()
    };

    // The named file joins the settings layer. A path that names no file would
    // otherwise be searched as a directory and silently contribute nothing.
    if let Some(path) = config_path {
        let path = std::path::PathBuf::from(path);
        if !path.is_file() {
            return Err(super::ConfigError::LoadError {
                message: "no such file".to_string(),
                path,
            });
        }
        opts.config_paths.push(path);
    }

    let cfg = super::Config::new(opts)?;
    let mut config: T = cfg.unmarshal()?;

    // Apply flat env overrides (single-underscore, K8s-friendly)
    config.apply_flat_env(env_prefix);

    // Normalise (infer implied settings)
    config.normalize();

    Ok(config)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Misspelt nesting
// ---------------------------------------------------------------------------

/// Warn once for each env var that aims at a registered config section with
/// one underscore where the cascade nests on two, such as
/// `APP_METRICS_ADDRESS` for `APP_METRICS__ADDRESS`. As spelt, it sets a flat
/// key no section reads.
///
/// Run it once the sections and their flat names have been read: the service
/// runtime does after it starts. A flat name scalo has looked up is left out.
pub fn warn_single_underscore_env(prefix: &str) {
    if prefix.is_empty() {
        return;
    }
    let sections: Vec<String> = super::registry::sections()
        .into_iter()
        .map(|section| section.key)
        .collect();
    let looked_up = LOOKED_UP
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    let names = std::env::vars_os().filter_map(|(name, _)| name.into_string().ok());
    for name in single_underscore_misses(names, prefix, &sections, &looked_up) {
        tracing::warn!(
            env_var = %name,
            "env var needs a double underscore after its config section -- \
             as spelt it is not applied"
        );
    }
}

/// The names in `names` that spell `{prefix}_{SECTION}_{KEY}` for one of
/// `sections`, or the `__` spelling after the prefix, that nest under no
/// section and that no flat lookup in `looked_up` asked for.
fn single_underscore_misses(
    names: impl Iterator<Item = String>,
    prefix: &str,
    sections: &[String],
    looked_up: &BTreeSet<String>,
) -> Vec<String> {
    let lead = format!("{prefix}_");
    let heads: Vec<String> = sections
        .iter()
        .map(|section| section.to_ascii_uppercase().replace('.', "__"))
        .collect();
    let mut misses: Vec<String> = names
        .filter(|name| !looked_up.contains(name))
        .filter(|name| {
            let Some(rest) = name.strip_prefix(&lead) else {
                return false;
            };
            let rest = rest.trim_start_matches('_').to_ascii_uppercase();
            let tails = || {
                heads
                    .iter()
                    .filter_map(|head| rest.strip_prefix(head.as_str()))
            };
            // `APP_KAFKA_DLQ__X` nests under `kafka_dlq` even though `kafka` is a section too.
            let nests = tails().any(|tail| tail.starts_with("__"));
            !nests && tails().any(|tail| tail.starts_with('_'))
        })
        .collect();
    misses.sort();
    misses
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A single underscore after a section is a miss unless a flat lookup
    /// reads that name or it nests under a longer section.
    #[test]
    fn single_underscore_misses_cases() {
        let sections: Vec<String> = ["metrics", "memory", "kafka", "kafka_dlq", "transport.kafka"]
            .into_iter()
            .map(String::from)
            .collect();
        let looked_up: BTreeSet<String> = ["APP_MEMORY_LIMIT_BYTES".to_string()].into();
        // (name, miss)
        let cases = [
            ("APP_METRICS_ADDRESS", true),
            ("APP__METRICS_ADDRESS", true),
            ("APP_metrics_address", true),
            ("APP_METRICS__ADDRESS", false),
            ("APP__METRICS__ADDRESS", false),
            ("APP_METRICS", false),
            ("APP_MEMORY_LIMIT_BYTES", false),
            ("APP_MEMORY_HEADROOM", true),
            ("APP_KAFKA_DLQ__TOPIC", false),
            ("APP_KAFKA_BROKERS", true),
            ("APP_TRANSPORT__KAFKA_BROKERS", true),
            ("APP_TRANSPORT__KAFKA__BROKERS", false),
            ("APP_LOG_LEVEL", false),
            ("OTHER_METRICS_ADDRESS", false),
            ("APPX_METRICS_ADDRESS", false),
        ];
        for (name, miss) in cases {
            let found = single_underscore_misses(
                [name.to_string()].into_iter(),
                "APP",
                &sections,
                &looked_up,
            );
            assert_eq!(!found.is_empty(), miss, "{name}");
        }
    }

    #[test]
    fn test_flat_env_string() {
        temp_env::with_var("TEST_PREFIX_MY_FIELD", Some("hello"), || {
            assert_eq!(
                flat_env_string("TEST_PREFIX", "MY_FIELD"),
                Some("hello".to_string())
            );
        });
    }

    #[test]
    fn test_flat_env_string_empty() {
        temp_env::with_var("TEST_PREFIX_EMPTY", Some(""), || {
            assert_eq!(flat_env_string("TEST_PREFIX", "EMPTY"), None);
        });
    }

    /// The global cascade's options pick which empty flat vars are set, for
    /// every helper that reads one: before `setup` the default holds.
    #[test]
    fn flat_lookups_read_empty_vars_per_the_cascade_options() {
        let vars = [("FLATEMPTY_NAMED", Some("")), ("FLATEMPTY_OTHER", Some(""))];
        temp_env::with_vars(vars, || {
            assert_eq!(flat_env_string("FLATEMPTY", "NAMED"), None, "default");
            crate::config::setup(crate::config::ConfigOptions {
                env_prefix: "FLATEMPTY".to_string(),
                search_standard_paths: false,
                load_dotenv: false,
                env_empty_as_set: vec!["FLATEMPTY_NAMED".to_string()],
                ..Default::default()
            })
            .unwrap();
            assert_eq!(
                flat_env_string("FLATEMPTY", "NAMED"),
                Some(String::new()),
                "named"
            );
            assert_eq!(
                flat_env_string_sensitive("FLATEMPTY", "NAMED"),
                Some(String::new())
            );
            assert_eq!(flat_env_list("FLATEMPTY", "NAMED"), Some(Vec::new()));
            assert_eq!(flat_env_string("FLATEMPTY", "OTHER"), None, "not named");
            assert_eq!(flat_env_parsed::<u64>("FLATEMPTY", "NAMED"), None);
        });
    }

    #[test]
    fn test_flat_env_string_missing() {
        assert_eq!(flat_env_string("NONEXISTENT_PREFIX", "FIELD"), None);
    }

    #[test]
    fn test_flat_env_list() {
        temp_env::with_var("TEST_PREFIX_ITEMS", Some("a, b, c"), || {
            assert_eq!(
                flat_env_list("TEST_PREFIX", "ITEMS"),
                Some(vec!["a".to_string(), "b".to_string(), "c".to_string()])
            );
        });
    }

    #[test]
    fn test_flat_env_list_single() {
        temp_env::with_var("TEST_PREFIX_SINGLE", Some("only"), || {
            assert_eq!(
                flat_env_list("TEST_PREFIX", "SINGLE"),
                Some(vec!["only".to_string()])
            );
        });
    }

    #[test]
    fn test_flat_env_list_with_empty_elements() {
        temp_env::with_var("TEST_PREFIX_SPARSE", Some("a,,b, ,c"), || {
            assert_eq!(
                flat_env_list("TEST_PREFIX", "SPARSE"),
                Some(vec!["a".to_string(), "b".to_string(), "c".to_string()])
            );
        });
    }

    #[test]
    fn test_flat_env_bool_true_variants() {
        temp_env::with_var("TEST_PREFIX_FLAG", Some("true"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(true));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("1"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(true));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("yes"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(true));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("YES"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(true));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("True"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(true));
        });
    }

    #[test]
    fn test_flat_env_bool_false_variants() {
        temp_env::with_var("TEST_PREFIX_FLAG", Some("false"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(false));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("0"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(false));
        });
        temp_env::with_var("TEST_PREFIX_FLAG", Some("no"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), Some(false));
        });
    }

    #[test]
    fn test_flat_env_bool_invalid() {
        temp_env::with_var("TEST_PREFIX_FLAG", Some("maybe"), || {
            assert_eq!(flat_env_bool("TEST_PREFIX", "FLAG"), None);
        });
    }

    #[test]
    fn test_flat_env_parsed_u64() {
        temp_env::with_var("TEST_PREFIX_PORT", Some("8080"), || {
            assert_eq!(flat_env_parsed::<u64>("TEST_PREFIX", "PORT"), Some(8080));
        });
    }

    #[test]
    fn test_flat_env_parsed_u16() {
        temp_env::with_var("TEST_PREFIX_SMALL_PORT", Some("443"), || {
            assert_eq!(
                flat_env_parsed::<u16>("TEST_PREFIX", "SMALL_PORT"),
                Some(443)
            );
        });
    }

    #[test]
    fn test_flat_env_parsed_f64() {
        temp_env::with_var("TEST_PREFIX_RATIO", Some("0.75"), || {
            assert_eq!(flat_env_parsed::<f64>("TEST_PREFIX", "RATIO"), Some(0.75));
        });
    }

    #[test]
    fn test_flat_env_parsed_invalid() {
        temp_env::with_var("TEST_PREFIX_PORT", Some("not_a_number"), || {
            assert_eq!(flat_env_parsed::<u64>("TEST_PREFIX", "PORT"), None);
        });
    }

    #[test]
    fn test_flat_env_parsed_missing() {
        assert_eq!(flat_env_parsed::<u64>("NONEXISTENT_PREFIX", "PORT"), None);
    }

    #[test]
    fn test_flat_env_sensitive() {
        temp_env::with_var("TEST_PREFIX_SECRET", Some("s3cr3t"), || {
            assert_eq!(
                flat_env_string_sensitive("TEST_PREFIX", "SECRET"),
                Some("s3cr3t".to_string())
            );
        });
    }

    #[test]
    fn test_flat_env_sensitive_empty() {
        temp_env::with_var("TEST_PREFIX_SECRET", Some(""), || {
            assert_eq!(flat_env_string_sensitive("TEST_PREFIX", "SECRET"), None);
        });
    }

    #[test]
    fn test_flat_env_sensitive_missing() {
        assert_eq!(
            flat_env_string_sensitive("NONEXISTENT_PREFIX", "SECRET"),
            None
        );
    }

    #[test]
    fn test_apply_flat_env_trait() {
        struct TestConfig {
            value: String,
        }
        impl ApplyFlatEnv for TestConfig {
            fn apply_flat_env(&mut self, prefix: &str) {
                if let Some(v) = flat_env_string(prefix, "VALUE") {
                    self.value = v;
                }
            }
        }
        let mut config = TestConfig {
            value: "default".into(),
        };
        temp_env::with_var("MY_PREFIX_VALUE", Some("overridden"), || {
            config.apply_flat_env("MY_PREFIX");
        });
        assert_eq!(config.value, "overridden");
    }

    #[test]
    fn test_apply_flat_env_no_override() {
        struct TestConfig {
            value: String,
        }
        impl ApplyFlatEnv for TestConfig {
            fn apply_flat_env(&mut self, prefix: &str) {
                if let Some(v) = flat_env_string(prefix, "VALUE") {
                    self.value = v;
                }
            }
        }
        let mut config = TestConfig {
            value: "default".into(),
        };
        // No env var set -- value should remain unchanged
        config.apply_flat_env("ABSENT_PREFIX");
        assert_eq!(config.value, "default");
    }

    #[test]
    fn test_normalize_trait_default() {
        struct TestConfig;
        impl Normalize for TestConfig {}
        let mut config = TestConfig;
        config.normalize(); // default is no-op, should not panic
    }

    #[test]
    fn test_normalize_trait_custom() {
        struct TestConfig {
            username: String,
            auth_enabled: bool,
        }
        impl Normalize for TestConfig {
            fn normalize(&mut self) {
                if !self.username.is_empty() {
                    self.auth_enabled = true;
                }
            }
        }
        let mut config = TestConfig {
            username: "admin".into(),
            auth_enabled: false,
        };
        config.normalize();
        assert!(config.auth_enabled);
    }

    #[test]
    fn test_env_var_doc() {
        let doc = EnvVarDoc {
            name: "EVENT_LOADER_KAFKA_BROKERS".to_string(),
            field_path: "kafka.brokers".to_string(),
            type_hint: "list",
            sensitive: false,
        };
        assert_eq!(doc.name, "EVENT_LOADER_KAFKA_BROKERS");
        assert_eq!(doc.field_path, "kafka.brokers");
        assert_eq!(doc.type_hint, "list");
        assert!(!doc.sensitive);
    }

    #[test]
    fn test_env_var_docs_default() {
        struct TestConfig;
        impl ApplyFlatEnv for TestConfig {
            fn apply_flat_env(&mut self, _prefix: &str) {}
        }
        let docs = TestConfig::env_var_docs("TEST");
        assert!(docs.is_empty());
    }

    #[test]
    fn test_flat_env_list_missing() {
        assert_eq!(flat_env_list("NONEXISTENT_PREFIX", "ITEMS"), None);
    }

    #[test]
    fn test_flat_env_bool_missing() {
        assert_eq!(flat_env_bool("NONEXISTENT_PREFIX", "FLAG"), None);
    }

    #[derive(Debug, serde::Deserialize)]
    struct Loaded {
        host: String,
        #[serde(default)]
        normalised: bool,
    }

    impl ApplyFlatEnv for Loaded {
        fn apply_flat_env(&mut self, prefix: &str) {
            if let Some(host) = flat_env_string(prefix, "HOST") {
                self.host = host;
            }
        }
    }

    impl Normalize for Loaded {
        fn normalize(&mut self) {
            self.normalised = true;
        }
    }

    /// The named file itself is read, wherever it lives and whatever its name,
    /// and a `.env` in the working directory does not override it.
    #[test]
    fn load_config_reads_the_file_it_is_given() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("loader.yaml");
        std::fs::write(&path, "host: from-the-file\n").unwrap();
        std::fs::write(dir.path().join(".env"), "FLATLOADTEST_HOST=from-dotenv\n").unwrap();
        // The working directory is process-global, so only move it when this
        // test has the process to itself.
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() == Ok("process-per-test") {
            std::env::set_current_dir(dir.path()).unwrap();
        }

        let loaded: Loaded = load_config(path.to_str(), "FLATLOADTEST").unwrap();
        assert_eq!(
            loaded.host, "from-the-file",
            "the .env in the working directory reached a named file's config"
        );
        assert!(loaded.normalised);
    }

    /// A parse failure is returned, not swapped for a default.
    #[test]
    fn load_config_returns_the_parse_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("loader.yaml");
        std::fs::write(&path, "host: [unterminated\n").unwrap();

        let err = load_config::<Loaded>(path.to_str(), "FLATLOADTEST").unwrap_err();
        assert!(err.to_string().contains("loader.yaml"), "{err}");
    }

    #[test]
    fn load_config_refuses_a_path_that_names_no_file() {
        let err =
            load_config::<Loaded>(Some("/nonexistent/loader.yaml"), "FLATLOADTEST").unwrap_err();
        std::assert_matches!(err, super::super::ConfigError::LoadError { .. }, "{err:?}");
    }

    /// The options a direct call passes pick which empty nested variables are
    /// read as set.
    #[test]
    fn load_config_with_takes_the_empty_env_options() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("loader.yaml");
        std::fs::write(&path, "host: from-the-file\n").unwrap();
        // (case, env_empty_as_unset, env_empty_as_set, host)
        let cases: [(&str, bool, &[&str], &str); 3] = [
            ("defaults", true, &[], "from-the-file"),
            ("var named", true, &["FLATWITH__HOST"], ""),
            ("as_unset off", false, &[], ""),
        ];
        temp_env::with_var("FLATWITH__HOST", Some(""), || {
            for (case, as_unset, as_set, host) in cases {
                let options = super::super::ConfigOptions {
                    env_empty_as_unset: as_unset,
                    env_empty_as_set: as_set.iter().map(ToString::to_string).collect(),
                    ..Default::default()
                };
                let loaded: Loaded = load_config_with(path.to_str(), "FLATWITH", &options).unwrap();
                assert_eq!(loaded.host, host, "{case}");
            }
        });
    }

    /// Flat env wins over the file.
    #[test]
    fn load_config_applies_flat_env_over_the_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("loader.yaml");
        std::fs::write(&path, "host: from-the-file\n").unwrap();

        temp_env::with_var("FLATLOADTEST_HOST", Some("from-env"), || {
            let loaded: Loaded = load_config(path.to_str(), "FLATLOADTEST").unwrap();
            assert_eq!(loaded.host, "from-env");
        });
    }
}
