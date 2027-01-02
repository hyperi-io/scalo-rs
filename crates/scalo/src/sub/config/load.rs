// Project:   scalo
// File:      crates/scalo/src/sub/config/load.rs
// Purpose:   Typed app-config loader: YAML file or cascade, env overrides, normalise
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! [`load_typed`]: the app's own config struct, from the file it was started
//! with or from the cascade, with environment overrides applied.

use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::{Mutex, PoisonError};

use figment::Figment;
use figment::error::Kind;
use figment::providers::{Env, Serialized};
use figment::value::{Dict, UncasedStr};
use serde::Serialize;
use serde::de::DeserializeOwned;

use super::empty_env::EmptyEnv;
use super::env_text::EnvText;
use super::flat_env::{ApplyFlatEnv, Normalize};
use super::managed::{self, ManagedLayer, ManagedSource};
use super::yaml_file::YamlFile;
use super::{CONFIG, Config, ConfigError, ConfigOptions, app_defaults};
use crate::yaml::{self, Profile};

/// Load an app's config struct.
///
/// With `path`, the named YAML file is the config. It is parsed with
/// [`yaml::Profile::Config`], and every key no field of `T` takes is logged:
/// a nested key at WARN, since a misspelt key does nothing, and a top-level
/// key at INFO, since it may be a section the scalo runtime reads. Called
/// before logging is set up, these lines are held until [`log_deferred`] runs,
/// which `logger::setup` does. With no `path`, `T` is read from the 7-layer
/// cascade.
///
/// The file or the cascade is laid over [`Normalize::defaults`], when the app
/// gives any. Then, in order:
///
/// 1. `{env_prefix}_` variables nest with `__`, after either separator:
///    `APP__KAFKA__BROKERS` and `APP_KAFKA__BROKERS` both set
///    `kafka.brokers`. An empty variable counts as unset. A field that
///    refuses a variable's parsed value gets its text, so `0123` reaches a
///    `String` field as `0123`.
/// 2. [`ApplyFlatEnv`] applies the flat spellings (`APP_KAFKA_BROKERS`).
/// 3. [`Normalize`] fills in implied settings.
///
/// The global cascade is also set up, with the file as its settings layer, so
/// the sections the scalo runtime reads (`metrics`, `version_check`, ...)
/// resolve from the same file. A later call, such as a reload, keeps the
/// first cascade. [`load_typed_cascade`] returns the cascade instead of
/// setting it up. `.env` and the standard config locations (the working
/// directory, `/config/` and the user's `~/.config/`) are read only when no
/// `path` is given, so nothing outside the named file reaches a deployment
/// that names it.
///
/// Step 1 round-trips `T` through `Serialize` when a prefixed variable is set,
/// with secrets exposed for the round trip. A `#[serde(skip)]` field comes back
/// at its default, so set such fields after this call.
///
/// # Errors
///
/// [`ConfigError::Yaml`] when the named file is missing, unreadable or does
/// not parse into `T`. [`ConfigError::ExtractError`] when the cascade or an
/// environment override does not fit `T`.
pub fn load_typed<T>(path: Option<&str>, env_prefix: &str) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    with_file(path, |file| {
        load(file, env_prefix, None, Unknown::Note, EmptyEnv::ambient())
    })
}

/// [`load_typed`] for a caller that has not run [`setup`](super::setup), with
/// the options a cascade would take. It reads `env_empty_as_set`,
/// `env_empty_as_unset` and `managed`, which it merges as
/// [`load_typed_managed`] does. The prefix, `.env` and the config locations
/// come from the arguments, as they do for [`load_typed`], so those fields
/// are ignored.
///
/// The options set which empty variables the nested env merge reads as set.
/// The cascade built here becomes the global one when none is set up yet, and
/// the flat spellings read that cascade's options, so a later call's options
/// reach the flat spellings only through the first.
///
/// # Errors
///
/// As [`load_typed_managed`].
pub fn load_typed_with<T>(
    path: Option<&str>,
    env_prefix: &str,
    options: &ConfigOptions,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    let empty = EmptyEnv {
        as_unset: options.env_empty_as_unset,
        as_set: options.env_empty_as_set.clone(),
    };
    with_file(path, |file| {
        load(
            file,
            env_prefix,
            options.managed.as_ref(),
            Unknown::Note,
            &empty,
        )
    })
}

/// [`load_typed`] on the file at `path`, refusing a key no field of `T` takes,
/// such as a misspelt one, instead of logging it and loading the rest. A
/// top-level key in [`cascade::runtime_keys`](crate::cascade::runtime_keys) is
/// logged, since a scalo module may read it. A type with a top-level
/// `#[serde(flatten)]` takes every top-level key, so only a nested one fails.
///
/// An app that reads a section of its own later, through
/// [`Config::unmarshal_key`], names it in [`load_typed_strict_with`].
///
/// # Errors
///
/// As [`load_typed`], plus [`ConfigError::InvalidValue`] naming the first
/// unknown key, the file and, for a top-level key, the nearest known one.
pub fn load_typed_strict<T>(path: &str, env_prefix: &str) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    load_typed_strict_with(path, env_prefix, &[])
}

/// [`load_typed_strict`], allowing the top-level sections `read_later` names:
/// those the app reads after this call.
///
/// # Errors
///
/// As [`load_typed_strict`].
pub fn load_typed_strict_with<T>(
    path: &str,
    env_prefix: &str,
    read_later: &[&str],
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    let unknown = Unknown::Refuse { read_later };
    with_file(Some(path), |file| {
        load(file, env_prefix, None, unknown, EmptyEnv::ambient())
    })
}

/// What a read does with a key no field takes.
#[derive(Clone, Copy)]
enum Unknown<'a> {
    /// Log it and load the rest.
    Note,
    /// Fail the read, unless scalo or the app reads the top-level section.
    Refuse { read_later: &'a [&'a str] },
}

/// [`load_typed`], with the store `managed` names merged after the file and
/// before env vars, in `T` and in the global cascade. Call it again to reread
/// the store on a reload. A key set there round-trips `T` as step 1 does.
///
/// # Errors
///
/// As [`load_typed`], plus [`ConfigError::InvalidValue`] when the store holds
/// a secret and [`ConfigError::LoadError`] when it can't be read.
pub fn load_typed_managed<T>(
    path: Option<&str>,
    env_prefix: &str,
    managed: &ManagedSource,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    with_file(path, |file| {
        load(
            file,
            env_prefix,
            Some(managed),
            Unknown::Note,
            EmptyEnv::ambient(),
        )
    })
}

/// [`load_typed_managed`] on `text`, the config file's contents as the caller
/// read and checked them, so no second read can load a file swapped after the
/// check. `file_label` names the file in errors and log lines, as the path
/// does for [`load_typed_managed`].
///
/// # Errors
///
/// As [`load_typed_managed`] with a path, less the file read.
pub fn load_typed_managed_text<T>(
    text: &str,
    file_label: &str,
    env_prefix: &str,
    managed: &ManagedSource,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    let file = File {
        label: file_label,
        text,
    };
    load(
        Some(file),
        env_prefix,
        Some(managed),
        Unknown::Note,
        EmptyEnv::ambient(),
    )
}

/// A named config file's contents, read once, and the label its errors name.
#[derive(Clone, Copy)]
struct File<'a> {
    label: &'a str,
    text: &'a str,
}

/// Run `load` on the file at `path`, read once here, or on none.
///
/// # Errors
///
/// [`ConfigError::Yaml`] when the file is missing, unreadable or over the
/// config size limit, and every error `load` returns.
fn with_file<R>(
    path: Option<&str>,
    load: impl FnOnce(Option<File<'_>>) -> Result<R, ConfigError>,
) -> Result<R, ConfigError> {
    let Some(path) = path else {
        return load(None);
    };
    // Before the read, so an edit during it counts as made since.
    #[cfg(any(feature = "config-reload", feature = "lifecycle"))]
    super::watch::note_load(Path::new(path));
    let text = yaml::read_capped(Path::new(path), Profile::Config)?;
    load(Some(File {
        label: path,
        text: &text,
    }))
}

/// An app's config struct and the cascade it was read from.
#[derive(Debug)]
#[non_exhaustive]
pub struct Loaded<T> {
    /// The app's config struct.
    pub config: T,
    /// The cascade, built as [`load_typed`] builds the global one.
    pub cascade: Config,
}

/// [`load_typed`] that returns the cascade it builds instead of setting up the
/// global one. `managed` is merged as [`load_typed_managed`] merges it.
///
/// The environment is read before it returns, so a test that calls it inside
/// `temp_env` keeps that environment to its own result: a load in another
/// thread neither sees it nor shares its cascade. [`load_typed`] and
/// [`load_typed_managed`] build their cascade the same way. [`Normalize`] runs
/// with the global cascade, if one is set up, not this one.
///
/// # Errors
///
/// As [`load_typed_managed`].
pub fn load_typed_cascade<T>(
    path: Option<&str>,
    env_prefix: &str,
    managed: Option<&ManagedSource>,
) -> Result<Loaded<T>, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    with_file(path, |file| {
        let empty = EmptyEnv::ambient();
        let (cascade, read) = read_typed(file, env_prefix, managed, Unknown::Note, empty)?;
        let mut config = read?;
        merge_nested_env(&mut config, env_prefix, empty)?;
        finish(&mut config, env_prefix);
        Ok(Loaded { config, cascade })
    })
}

fn load<T>(
    file: Option<File<'_>>,
    env_prefix: &str,
    source: Option<&ManagedSource>,
    unknown: Unknown<'_>,
    empty: &EmptyEnv,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + ApplyFlatEnv + Normalize,
{
    let (cascade, read) = read_typed(file, env_prefix, source, unknown, empty)?;
    let mut config = read?;
    merge_nested_env(&mut config, env_prefix, empty)?;
    // The first cascade set up is kept, so a reload leaves it in place.
    let _ = CONFIG.set(cascade);
    finish(&mut config, env_prefix);
    Ok(config)
}

/// The cascade, and `T` read from the named file's text or from that cascade.
/// The text is the cascade's settings layer, so the file is never read here.
///
/// The outer error is the cascade's, the inner one `T`'s.
fn read_typed<T>(
    file: Option<File<'_>>,
    env_prefix: &str,
    source: Option<&ManagedSource>,
    unknown: Unknown<'_>,
    empty: &EmptyEnv,
) -> Result<(Config, Result<T, ConfigError>), ConfigError>
where
    T: DeserializeOwned + Serialize + Normalize,
{
    let options = ConfigOptions {
        env_prefix: env_prefix.to_string(),
        search_standard_paths: file.is_none(),
        load_dotenv: file.is_none(),
        managed: source.cloned(),
        env_empty_as_unset: empty.as_unset,
        env_empty_as_set: empty.as_set.clone(),
        ..ConfigOptions::default()
    };
    // The text is parsed first so its errors are `Yaml`, located, before the
    // cascade refuses the same text.
    let from_file: Option<T> = file.map(|file| read_text(file, unknown)).transpose()?;
    let settings = file.map(|file| YamlFile::text(file.label, file.text));
    let layer = managed::read(source)?;
    let cascade = Config::build_with(options, layer.as_ref(), settings.as_ref())?;
    let read = match from_file {
        Some(config) => {
            let source = settings.as_ref().map_or_default(Figment::from);
            over_defaults(config, || Ok(source.extract()?))
                .and_then(|config| overlay(config, layer.as_ref()))
        }
        None => cascade
            .unmarshal()
            .and_then(|config| over_defaults(config, || cascade.set_keys())),
    };
    Ok((cascade, read))
}

/// Flat env and [`Normalize`], which can read the global cascade.
fn finish<T: ApplyFlatEnv + Normalize>(config: &mut T, env_prefix: &str) {
    if env_prefix.is_empty() {
        FileNote::NoEnvPrefix.log_or_hold();
    } else {
        config.apply_flat_env(env_prefix);
    }
    config.normalize();
}

/// `config`, read from `source`, with [`Normalize::defaults`] under it.
fn over_defaults<T>(
    config: T,
    source: impl FnOnce() -> Result<Dict, ConfigError>,
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize + Normalize,
{
    let Some(defaults) = T::defaults() else {
        return Ok(config);
    };
    Ok(app_defaults::over(&defaults, &source()?, &config)?)
}

/// Merge the managed layer onto `config`, read from its file.
fn overlay<T>(config: T, layer: Option<&ManagedLayer>) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize,
{
    let Some(layer) = layer.filter(|layer| !layer.is_empty()) else {
        return Ok(config);
    };
    read_over(&config, |base| {
        let merged = base.merge(layer);
        let read = merged.extract();
        (merged, read)
    })
}

/// `config` with a layer over it, which `read` merges and reads. Where the layer
/// has a field under an alias, the config's value goes there first.
fn read_over<T>(
    config: &T,
    read: impl Fn(Figment) -> (Figment, Result<T, figment::Error>),
) -> Result<T, ConfigError>
where
    T: DeserializeOwned + Serialize,
{
    // Secrets serialise as the mask outside an expose window, which would
    // overwrite them with it.
    let merged = crate::sensitive::expose_during(|| {
        let mut base = app_defaults::dict_of(config)?;
        loop {
            let (merged, read) = read(Figment::from(Serialized::defaults(&base)));
            let Err(error) = read else {
                return read;
            };
            let Kind::DuplicateField(field) = error.kind else {
                return Err(error);
            };
            let merged: Dict = merged.extract()?;
            if !app_defaults::put_under_alias::<T>(&mut base, &merged, &error.path, field) {
                return Err(error);
            }
        }
    })?;
    Ok(merged)
}

/// The error for the first of `keys`, which no field of `T` took, that neither
/// scalo nor the app reads.
fn refused<T: DeserializeOwned>(
    keys: &[String],
    read_later: &[&str],
    file: &str,
) -> Option<ConfigError> {
    let sections = [crate::cascade::runtime_keys(), read_later].concat();
    let key = keys.iter().find(|key| !sections.contains(&key.as_str()))?;
    let mut reason = format!("no config field takes this key in {file}; check its spelling");
    if !key.contains('.') {
        let near = (app_defaults::field_names::<T>().iter().copied())
            .chain(sections)
            .map(|name| (strsim::jaro(key, name), name))
            .filter(|(likeness, _)| *likeness > 0.7)
            .max_by(|(a, _), (b, _)| a.total_cmp(b));
        if let Some((_, name)) = near {
            let _ = write!(reason, ". Did you mean `{name}`?");
        }
    }
    Some(ConfigError::InvalidValue {
        key: key.clone(),
        reason,
    })
}

/// Parse the named file's text into `T`, logging the keys it skipped and the
/// lints, or refusing an unknown key under [`Unknown::Refuse`].
fn read_text<T: DeserializeOwned + Serialize>(
    source: File<'_>,
    unknown: Unknown<'_>,
) -> Result<T, ConfigError> {
    let loaded = yaml::from_str_reporting::<T>(source.text, source.label, Profile::Config)?;
    let file = source.label.to_string();
    if let Unknown::Refuse { read_later } = unknown
        && let Some(error) = refused::<T>(&loaded.unknown_keys, read_later, &file)
    {
        return Err(error);
    }
    for key in loaded.unknown_keys {
        let path = file.clone();
        if key.contains('.') {
            FileNote::UnknownKey { key, path }
        } else {
            FileNote::RuntimeKey { key, path }
        }
        .log_or_hold();
    }
    for lint in loaded.lints {
        FileNote::Lint {
            path: file.clone(),
            lint,
        }
        .log_or_hold();
    }
    Ok(loaded.value)
}

/// Notes [`load_typed`] made before any subscriber existed, for [`log_deferred`].
static HELD: Mutex<Vec<FileNote>> = Mutex::new(Vec::new());

/// Every env var whose value was ignored, for `config-check` to report.
static IGNORED_ENV: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Warn that the value of `env_var` is ignored, now or once logging starts, and
/// note the name for [`ignored_env`]: a setting asked for it, so `config-check`
/// fails. The value is never shown: a secret can sit in the wrong variable.
pub(crate) fn warn_env_ignored(env_var: &str, reason: &'static str) {
    IGNORED_ENV
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(env_var.to_string());
    FileNote::EnvIgnored {
        env_var: env_var.to_string(),
        reason,
    }
    .log_or_hold();
}

/// Warn that `env_var` isn't UTF-8, now or once logging starts. The cascade
/// looks at every variable with its prefix, so this one may set nothing.
pub(crate) fn warn_env_not_unicode(env_var: &str) {
    FileNote::EnvIgnored {
        env_var: env_var.to_string(),
        reason: "not UTF-8",
    }
    .log_or_hold();
}

/// The env vars [`warn_env_ignored`] has named in this process.
#[cfg(feature = "cli-service")]
pub(crate) fn ignored_env() -> Vec<String> {
    let names = IGNORED_ENV.lock().unwrap_or_else(PoisonError::into_inner);
    names.iter().cloned().collect()
}

/// Log a WARN from code that can run before logging is set up, such as an
/// app's `load_config`. With no subscriber yet the message is held until
/// [`log_deferred`] runs, which `logger::setup` calls.
pub fn warn_or_hold(message: impl Into<String>) {
    FileNote::App(message.into()).log_or_hold();
}

/// A log line about a config source read, perhaps before logging is set up.
pub(super) enum FileNote {
    /// A nested key no field took.
    UnknownKey { key: String, path: String },
    /// A top-level key no field took, which a runtime section may read.
    RuntimeKey { key: String, path: String },
    /// A lint the parse raised.
    Lint { path: String, lint: yaml::Lint },
    /// The managed layer was read.
    ManagedRead { source: String, keys: usize },
    /// A key the managed layer set. Its value is never logged.
    ManagedKey { source: String, key: String },
    /// A managed value or store skipped.
    ManagedSkipped { source: String, detail: String },
    /// The env prefix is empty, so no env var was read.
    NoEnvPrefix,
    /// An env var whose value can't be used, so the config keeps what it had.
    EnvIgnored {
        env_var: String,
        reason: &'static str,
    },
    /// An app's own warning.
    App(String),
}

impl FileNote {
    fn log(&self) {
        match self {
            Self::UnknownKey { key, path } => {
                tracing::warn!(
                    key,
                    path,
                    "unknown config key ignored -- check its spelling"
                );
            }
            Self::RuntimeKey { key, path } => {
                tracing::info!(key, path, "top-level config key left to the runtime");
            }
            Self::Lint { path, lint } => {
                tracing::warn!(
                    path,
                    line = lint.line,
                    column = lint.column,
                    "{}",
                    lint.message
                );
            }
            Self::ManagedRead { source, keys } => {
                tracing::info!(source, keys, "managed config layer read");
            }
            Self::ManagedKey { source, key } => {
                tracing::debug!(source, key, "managed config key set");
            }
            Self::ManagedSkipped { source, detail } => {
                tracing::warn!(source, "managed config skipped: {detail}");
            }
            Self::NoEnvPrefix => {
                tracing::warn!(
                    "env_prefix is empty, so no environment variable reaches the config -- \
                     set it to the app's name"
                );
            }
            Self::EnvIgnored { env_var, reason } => {
                tracing::warn!(env_var, "{reason}, ignoring");
            }
            Self::App(message) => tracing::warn!("{message}"),
        }
    }

    /// Whether both say one thing about one env var, or are one app's warning: a
    /// config can be loaded more than once.
    fn repeats(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::EnvIgnored { env_var: a, .. }, Self::EnvIgnored { env_var: b, .. })
            | (Self::App(a), Self::App(b)) => a == b,
            _ => false,
        }
    }

    /// Log now when a subscriber exists, else hold the note for [`log_deferred`].
    pub(super) fn log_or_hold(self) {
        let subscribed = tracing::dispatcher::get_default(|current| {
            !current.is::<tracing::subscriber::NoSubscriber>()
        });
        if subscribed {
            self.log();
        } else {
            let mut held = HELD.lock().unwrap_or_else(PoisonError::into_inner);
            if !held.iter().any(|note| note.repeats(&self)) {
                held.push(self);
            }
        }
    }
}

/// Log what config loading and [`warn_or_hold`] noted before a subscriber existed.
///
/// A service loads its config before it sets up logging, because the logger
/// reads its own settings from that config. `logger::setup` calls this once
/// its subscriber is installed. An app that installs a subscriber of its
/// own calls it after doing so.
pub fn log_deferred() {
    let held = std::mem::take(&mut *HELD.lock().unwrap_or_else(PoisonError::into_inner));
    for note in &held {
        note.log();
    }
}

/// Merge `{prefix}_...` variables onto `config` with `__` nesting.
///
/// figment's `prefixed` strips exactly `{prefix}_`, so `{prefix}__KAFKA__X`
/// arrives as `_kafka.x`, a key nothing reads. Trimming the separator left
/// behind makes both spellings reach `kafka.x`, and no key starts with `_`.
/// A variable set to the empty string is merged only where `empty` reads it
/// as set. An empty prefix reads none.
fn merge_nested_env<T>(
    config: &mut T,
    env_prefix: &str,
    empty: &EmptyEnv,
) -> Result<(), ConfigError>
where
    T: DeserializeOwned + Serialize,
{
    if env_prefix.is_empty() {
        return Ok(());
    }
    let empty = empty.clone();
    let prefix = format!("{env_prefix}_");
    let set = std::env::vars_os().any(|(key, value)| {
        key.to_str().is_some_and(|key| {
            // As figment matches the prefix below.
            UncasedStr::new(key).starts_with(&prefix)
                && (!value.is_empty() || empty.reads_empty(key))
        })
    });
    if !set {
        return Ok(());
    }

    let env = Env::raw()
        .filter_map(move |key| {
            if !key.starts_with(&prefix) || !empty.has_value(key.as_str()) {
                return None;
            }
            Some(key.as_str()[prefix.len()..].trim_start_matches('_').into())
        })
        .split("__");
    let merged = read_over(config, |base| {
        let mut env_text = EnvText::default();
        let merged = env_text.merge(base, env.clone());
        let read = env_text.extract(&merged, None);
        (merged, read)
    })?;
    *config = merged;
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::SensitiveString;
    #[cfg(feature = "logger")]
    use crate::config::flat_env::{flat_env_bool, flat_env_parsed};

    #[derive(Debug, Default, Deserialize, Serialize)]
    #[serde(default)]
    struct App {
        name: String,
        kafka: Kafka,
        sasl_enabled: bool,
    }

    #[derive(Debug, Default, Deserialize, Serialize)]
    #[serde(default)]
    struct Kafka {
        brokers: Vec<String>,
        username: String,
        password: SensitiveString,
    }

    impl ApplyFlatEnv for App {
        fn apply_flat_env(&mut self, prefix: &str) {
            if let Some(name) = super::super::flat_env::flat_env_string(prefix, "NAME") {
                self.name = name;
            }
        }
    }

    impl Normalize for App {
        fn normalize(&mut self) {
            self.sasl_enabled = !self.kafka.username.is_empty();
        }
    }

    fn file(text: &str) -> (tempfile::TempDir, String) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("app.yaml");
        std::fs::write(&path, text).unwrap();
        (dir, path.display().to_string())
    }

    #[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Renamed {
        #[serde(alias = "old_name")]
        name: String,
        #[serde(alias = "old_sink")]
        sink: Sink,
    }

    #[derive(Debug, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Sink {
        #[serde(alias = "dir")]
        path: String,
        count: u8,
        password: SensitiveString,
    }

    impl ApplyFlatEnv for Renamed {
        fn apply_flat_env(&mut self, _prefix: &str) {}
    }
    impl Normalize for Renamed {}

    /// Env or policy sets a field by its alias, and what the file set beside it
    /// stays. A name and its alias both set in env are still an error.
    #[test]
    fn a_layer_sets_a_field_by_its_alias() {
        let (_dir, path) = file("name: a\nsink:\n  path: /a\n  count: 3\n  password: hunter2\n");
        for (vars, name, sink) in [
            (vec![("ALIASTEST__OLD_NAME", "b")], "b", "/a"),
            (vec![("ALIASTEST__SINK__DIR", "/b")], "a", "/b"),
            (vec![("ALIASTEST__OLD_SINK__PATH", "/b")], "a", "/b"),
            (vec![("ALIASTEST__OLD_SINK__DIR", "/b")], "a", "/b"),
            (
                vec![("ALIASTEST__OLD_NAME", "b"), ("ALIASTEST__SINK__DIR", "/b")],
                "b",
                "/b",
            ),
        ] {
            let set = vars.iter().map(|(key, value)| (*key, Some(*value)));
            let config: Renamed = temp_env::with_vars(set.collect::<Vec<_>>(), || {
                load_typed(Some(&path), "ALIASTEST").unwrap()
            });
            assert_eq!(config.name, name, "{vars:?}");
            assert_eq!(config.sink.path, sink, "{vars:?}");
            assert_eq!(config.sink.count, 3, "{vars:?}");
            assert_eq!(config.sink.password.expose(), "hunter2", "{vars:?}");
        }
        let policy: Dict = [("old_name".to_string(), "b".into())].into();
        let layer = ManagedLayer::new("test".into(), policy);
        let text = std::fs::read_to_string(&path).unwrap();
        let file = File {
            label: &path,
            text: &text,
        };
        let read: Renamed = read_text(file, Unknown::Note).unwrap();
        let config = overlay(read, Some(&layer)).unwrap();
        assert_eq!((&*config.name, config.sink.count), ("b", 3), "by policy");
        let both = [
            ("ALIASTEST__NAME", Some("b")),
            ("ALIASTEST__OLD_NAME", Some("c")),
        ];
        let read = temp_env::with_vars(both, || load_typed::<Renamed>(Some(&path), "ALIASTEST"));
        let error = read.unwrap_err().to_string();
        assert!(error.contains("duplicate field"), "{error}");
    }

    /// The prefix matches in any case, as the cascade matches it, whatever else
    /// is set.
    #[test]
    fn a_lower_case_prefix_is_read() {
        let (_dir, path) = file("name: a\n");
        for other in [None, Some("1")] {
            let vars = [
                ("casetest__kafka__username", Some("svc")),
                ("CASETEST_OTHER", other),
            ];
            let app: App =
                temp_env::with_vars(vars, || load_typed(Some(&path), "CASETEST").unwrap());
            assert_eq!(app.kafka.username, "svc", "{other:?}");
        }
    }

    /// A load that fails sets no global cascade up, so the next one can.
    #[test]
    fn a_failed_load_leaves_no_cascade() {
        let (_dir, path) = file("name: a\n");
        // Another test in this process can have set one up.
        let cascade = || CONFIG.get().map(std::ptr::from_ref);
        let before = cascade();
        for path in [None, Some(&*path)] {
            temp_env::with_var("FAILTEST__KAFKA", Some("not a section"), || {
                load_typed::<App>(path, "FAILTEST").unwrap_err();
            });
            assert_eq!(cascade(), before, "{path:?}");
        }
        load_typed::<App>(Some(&path), "FAILTEST").unwrap();
        assert!(cascade().is_some());
    }

    /// The file, nested env, flat env and normalise all reach the struct, and a
    /// secret from the file survives the env round trip.
    #[test]
    fn file_then_nested_then_flat_then_normalise() {
        let (_dir, path) = file("name: from-file\nkafka:\n  brokers: [a]\n  password: hunter2\n");
        temp_env::with_vars(
            [
                ("LOADTEST__KAFKA__USERNAME", Some("svc")),
                ("LOADTEST_KAFKA__BROKERS", Some("[b, c]")),
                ("LOADTEST_NAME", Some("from-flat-env")),
                ("LOADTEST__KAFKA__PASSWORD", Some("")),
            ],
            || {
                let app: App = load_typed(Some(&path), "LOADTEST").unwrap();
                assert_eq!(app.name, "from-flat-env");
                assert_eq!(app.kafka.brokers, ["b", "c"]);
                assert_eq!(app.kafka.username, "svc");
                assert_eq!(
                    app.kafka.password.expose(),
                    "hunter2",
                    "an empty variable is unset"
                );
                assert!(app.sasl_enabled, "normalize ran last");
            },
        );
    }

    /// An empty prefix reads no env var, not even one starting with `_`, and
    /// normalise still runs.
    #[test]
    fn an_empty_prefix_reads_no_env() {
        let (_dir, path) = file("name: from-file\n");
        temp_env::with_vars(
            [
                ("_KAFKA__USERNAME", Some("svc")),
                ("_NAME", Some("from-env")),
            ],
            || {
                let app: App = load_typed(Some(&path), "").unwrap();
                assert_eq!(app.name, "from-file");
                assert_eq!(app.kafka.username, "");
                assert!(!app.sasl_enabled, "normalize ran");
            },
        );
    }

    #[test]
    fn a_missing_named_file_is_an_error() {
        let err = load_typed::<App>(Some("/nonexistent/app.yaml"), "LOADTEST").unwrap_err();
        std::assert_matches!(err, ConfigError::Yaml(_), "{err:?}");
        assert!(err.to_string().contains("/nonexistent/app.yaml"), "{err}");
    }

    #[test]
    fn a_parse_error_is_located_not_defaulted() {
        let (_dir, path) = file("name: a\nkafka:\n  brokers: 7\n");
        let ConfigError::Yaml(err) = load_typed::<App>(Some(&path), "LOADTEST").unwrap_err() else {
            panic!("expected a YAML error");
        };
        assert_eq!(err.line, Some(3));
    }

    /// The managed layer beats the named file key by key, and a secret from
    /// the file survives the round trip.
    #[test]
    fn the_managed_layer_overlays_the_file() {
        let (_dir, path) = file("name: from-file\nkafka:\n  brokers: [a]\n  password: hunter2\n");
        let dict: figment::value::Dict = [("name".to_string(), "from-policy".into())].into();
        let layer = ManagedLayer::new("test".into(), dict);
        let text = std::fs::read_to_string(&path).unwrap();
        let file = File {
            label: &path,
            text: &text,
        };
        let app: App = overlay(read_text(file, Unknown::Note).unwrap(), Some(&layer)).unwrap();
        assert_eq!(app.name, "from-policy");
        assert_eq!(app.kafka.brokers, ["a"]);
        assert_eq!(app.kafka.password.expose(), "hunter2");
    }

    /// The text form loads what the caller read, never the file at the label,
    /// gives the same struct and cascade as the path form on the same bytes,
    /// and names the label in a parse error.
    #[test]
    fn the_text_form_loads_the_checked_text_not_the_file() {
        let checked = "name: checked\nkafka:\n  brokers: [a]\n  password: hunter2\n";
        let (_dir, path) = file(checked);
        let managed = ManagedSource::default();
        let by_path: Loaded<App> = load_typed_cascade(Some(&path), "TEXTFORM", None).unwrap();
        std::fs::write(&path, "name: swapped\n").unwrap();
        let by_text: App = load_typed_managed_text(checked, &path, "TEXTFORM", &managed).unwrap();
        assert_eq!(by_text.name, "checked", "the swapped file was read");
        assert_eq!(by_text.kafka.brokers, by_path.config.kafka.brokers);
        assert_eq!(by_text.kafka.password.expose(), "hunter2");
        let cascade = Config::build_with(
            ConfigOptions {
                env_prefix: "TEXTFORM".to_string(),
                search_standard_paths: false,
                load_dotenv: false,
                ..ConfigOptions::default()
            },
            None,
            Some(&YamlFile::text(&path, checked)),
        )
        .unwrap();
        assert_eq!(cascade.get_string("name").as_deref(), Some("checked"));
        assert_eq!(
            by_path.cascade.get_string("name").as_deref(),
            Some("checked")
        );

        let ConfigError::Yaml(err) = load_typed_managed_text::<App>(
            "name: a\nkafka:\n  brokers: 7\n",
            "checked.yaml",
            "TEXTFORM",
            &managed,
        )
        .unwrap_err() else {
            panic!("expected a YAML error");
        };
        assert_eq!((err.origin.as_str(), err.line), ("checked.yaml", Some(3)));
    }

    /// No `path` reads the cascade, nested env included.
    #[test]
    fn no_path_reads_the_cascade() {
        temp_env::with_var("LOADTEST__KAFKA__USERNAME", Some("cascade-user"), || {
            let app: App = load_typed(None, "LOADTEST").unwrap();
            assert_eq!(app.kafka.username, "cascade-user");
            assert!(app.sasl_enabled);
        });
    }

    /// The global cascade's options pick which empty variables the nested env
    /// merge reads as set: the one named clears its key and the rest keep the file's.
    #[test]
    fn an_empty_variable_the_cascade_names_is_set() {
        let (_dir, path) = file("kafka:\n  username: file-user\n  password: hunter2\n");
        let vars = [
            ("EMPTYSET__KAFKA__PASSWORD", Some("")),
            ("EMPTYSET__KAFKA__USERNAME", Some("")),
        ];
        temp_env::with_vars(vars, || {
            crate::config::setup(ConfigOptions {
                env_prefix: "EMPTYSET".to_string(),
                search_standard_paths: false,
                load_dotenv: false,
                env_empty_as_set: vec!["EMPTYSET__KAFKA__PASSWORD".to_string()],
                ..ConfigOptions::default()
            })
            .unwrap();
            let app: App = load_typed(Some(&path), "EMPTYSET").unwrap();
            assert_eq!(app.kafka.password.expose(), "", "named");
            assert_eq!(app.kafka.username, "file-user", "not named");
        });
    }

    /// With no `setup` first, the options a direct call passes pick which empty
    /// nested variables are read as set, by exact name, or all of them.
    #[test]
    fn a_direct_call_takes_the_empty_env_options() {
        let (_dir, path) = file("kafka:\n  username: file-user\n  password: hunter2\n");
        let vars = [
            ("DIRECTSET__KAFKA__PASSWORD", Some("")),
            ("DIRECTSET__KAFKA__USERNAME", Some("")),
        ];
        // (case, env_empty_as_unset, env_empty_as_set, password, username)
        let cases: [(&str, bool, &[&str], &str, &str); 4] = [
            ("defaults", true, &[], "hunter2", "file-user"),
            (
                "one var named",
                true,
                &["DIRECTSET__KAFKA__PASSWORD"],
                "",
                "file-user",
            ),
            (
                "a different case is not the name",
                true,
                &["directset__kafka__password"],
                "hunter2",
                "file-user",
            ),
            ("as_unset off", false, &[], "", ""),
        ];
        temp_env::with_vars(vars, || {
            for (case, as_unset, as_set, password, username) in cases {
                let options = ConfigOptions {
                    env_empty_as_unset: as_unset,
                    env_empty_as_set: as_set.iter().map(ToString::to_string).collect(),
                    ..ConfigOptions::default()
                };
                let app: App = load_typed_with(Some(&path), "DIRECTSET", &options).unwrap();
                assert_eq!(app.kafka.password.expose(), password, "{case}: password");
                assert_eq!(app.kafka.username, username, "{case}: username");
            }
        });
    }

    #[derive(Debug, Default, Deserialize, Serialize)]
    #[serde(rename_all = "snake_case")]
    enum Mode {
        #[default]
        Fast,
        Slow,
    }

    #[derive(Debug, Default, Deserialize, Serialize)]
    #[serde(default)]
    struct Typed {
        text: String,
        secret: SensitiveString,
        port: u16,
        ratio: f64,
        on: bool,
        mode: Mode,
    }

    impl ApplyFlatEnv for Typed {
        fn apply_flat_env(&mut self, _prefix: &str) {}
    }

    impl Normalize for Typed {}

    /// What a load with one env var set must do.
    enum Expect {
        /// Load, and the struct passes the check.
        Read(fn(&Typed) -> bool),
        /// Fail, naming the kind of value figment parsed and never its text.
        Refused(&'static str),
    }

    /// A field that refuses an env var's parsed value gets its text, numbers
    /// and bools still parse, and a value no reading fits is refused with
    /// the parsed value's error. Through the cascade and through a file.
    #[test]
    fn env_values_keep_their_text_where_the_field_needs_it() {
        use Expect::{Read, Refused};
        let cases: [(&str, &str, Expect); 15] = [
            ("TEXT", "0123", Read(|t| t.text == "0123")),
            ("TEXT", "007", Read(|t| t.text == "007")),
            ("TEXT", "true", Read(|t| t.text == "true")),
            ("TEXT", "1e5", Read(|t| t.text == "1e5")),
            ("TEXT", "1.10", Read(|t| t.text == "1.10")),
            ("TEXT", "[a, b]", Read(|t| t.text == "[a, b]")),
            ("TEXT", " 0123\n", Read(|t| t.text == "0123")),
            ("SECRET", "0123", Read(|t| t.secret.expose() == "0123")),
            ("PORT", "0123", Read(|t| t.port == 123)),
            (
                "RATIO",
                "0.1",
                Read(|t| t.ratio.to_bits() == 0.1_f64.to_bits()),
            ),
            ("ON", "true", Read(|t| t.on)),
            ("PORT", "abc", Refused("found a string, expected u16")),
            ("PORT", "[1]", Refused("found a list, expected u16")),
            ("ON", "yes", Refused("found a string, expected a boolean")),
            ("MODE", "s3kr3t", Refused("unknown variant: expected")),
        ];
        let (_dir, file) = file("text: from-file\n");
        for (var, value, expect) in &cases {
            for path in [None, Some(file.as_str())] {
                let name = format!("ENVTEXT__{var}={value:?} with file {path:?}");
                let loaded = temp_env::with_var(format!("ENVTEXT__{var}"), Some(value), || {
                    load_typed::<Typed>(path, "ENVTEXT")
                });
                match (expect, loaded) {
                    (Read(check), Ok(typed)) => assert!(check(&typed), "{name}: {typed:?}"),
                    (Refused(names), Err(err @ ConfigError::ExtractError(_))) => {
                        let shown = err.to_string();
                        assert!(shown.contains(*names), "{name}: {shown}");
                        assert!(!shown.contains(*value), "{name}: {shown}");
                    }
                    (_, other) => panic!("{name}: {other:?}"),
                }
            }
        }
    }

    /// A field with its own `Deserialize` that refuses a value without quoting it.
    #[derive(Debug, Deserialize)]
    #[serde(try_from = "String")]
    struct Name;

    impl TryFrom<String> for Name {
        type Error = String;

        fn try_from(text: String) -> Result<Self, String> {
            if text.is_empty() {
                Ok(Self)
            } else {
                Err("not a name".to_string())
            }
        }
    }

    /// A cascade layer's refusal names the key, the layer and the expected
    /// type, and its text reaches neither `Display`, `Debug` nor a `source()`
    /// chain. A layer that fails to read keeps its own message.
    #[test]
    fn an_extract_error_never_prints_the_value() {
        use std::error::Error as _;

        #[derive(Debug, Deserialize)]
        #[allow(dead_code, reason = "every case is refused before a Probe is built")]
        struct Probe {
            port: u16,
            mode: Mode,
            name: Name,
        }

        const SECRET: &str = "s3kr3t-v4lue";
        // (case, YAML layer, env var, what the message holds)
        let cases: [(&str, &str, Option<(&str, &str)>, &[&str]); 5] = [
            (
                "a wrong type from the YAML layer",
                "port: s3kr3t-v4lue\n",
                None,
                &[
                    "found a string, expected u16",
                    "for key \"default.port\"",
                    "in /layer.yaml YAML file",
                ],
            ),
            (
                "an unknown variant from the YAML layer",
                "mode: s3kr3t-v4lue\n",
                None,
                &[
                    "unknown variant: expected `fast` or `slow`",
                    "for key \"default.mode\"",
                ],
            ),
            (
                "a wrong type from an env var",
                "",
                Some(("REDACT_PORT", SECRET)),
                &[
                    "found a string, expected u16",
                    "for key \"PORT\"",
                    "in environment variable(s)",
                ],
            ),
            (
                "a field's own refusal keeps its message",
                "",
                Some(("REDACT_NAME", SECRET)),
                &["not a name", "for key \"NAME\""],
            ),
            (
                "a layer that does not parse",
                "port: [s3kr3t-v4lue\n",
                None,
                &["/layer.yaml", "line"],
            ),
        ];
        for (case, yaml, env, holds) in &cases {
            let vars: Vec<(&str, Option<&str>)> =
                env.iter().map(|&(var, value)| (var, Some(value))).collect();
            let err = temp_env::with_vars(vars, || {
                let cascade = Config::build_with(
                    ConfigOptions {
                        env_prefix: "REDACT".to_string(),
                        search_standard_paths: false,
                        load_dotenv: false,
                        ..ConfigOptions::default()
                    },
                    None,
                    Some(&YamlFile::text("/layer.yaml", yaml)),
                )
                .unwrap();
                cascade.unmarshal::<Probe>().unwrap_err()
            });
            assert!(
                matches!(err, ConfigError::ExtractError(_)),
                "{case}: {err:?}"
            );

            let mut texts = vec![err.to_string(), format!("{err:?}")];
            let mut cause = err.source();
            while let Some(inner) = cause {
                texts.extend([inner.to_string(), format!("{inner:?}")]);
                cause = inner.source();
            }
            for text in &texts {
                assert!(!text.contains(SECRET), "{case}: {text}");
            }
            for want in *holds {
                assert!(
                    texts[0].contains(want),
                    "{case}: wanted {want:?} in {}",
                    texts[0]
                );
            }
        }
    }

    /// A cascade built by value keeps its environment: a load in another
    /// thread neither sees the variable this one was built with nor shares
    /// its cascade.
    #[test]
    fn a_cascade_built_by_value_keeps_its_environment() {
        let build = || load_typed_cascade::<App>(None, "BYVALUE", None).unwrap();
        let set = std::thread::spawn(move || {
            temp_env::with_var("BYVALUE__KAFKA__USERNAME", Some("this-thread"), build)
        })
        .join()
        .unwrap();
        let other = std::thread::spawn(build).join().unwrap();

        assert_eq!(set.config.kafka.username, "this-thread");
        assert_eq!(
            set.cascade.get_string("kafka.username").as_deref(),
            Some("this-thread")
        );
        assert_eq!(other.config.kafka.username, "", "the other load saw it");
        assert_eq!(other.cascade.get_string("kafka.username"), None);
    }

    /// An all-digit Kafka SASL password reaches the field as set, where the
    /// load failed on the integer figment parsed it into.
    #[cfg(feature = "transport-kafka-config")]
    #[test]
    fn a_numeric_sasl_password_reaches_kafka_config() {
        #[derive(Debug, Default, Deserialize, Serialize)]
        #[serde(default)]
        struct WithKafka {
            kafka: crate::transport::KafkaConfig,
        }
        impl ApplyFlatEnv for WithKafka {
            fn apply_flat_env(&mut self, _prefix: &str) {}
        }
        impl Normalize for WithKafka {}

        let (_dir, file) = file("kafka:\n  brokers: [a]\n");
        temp_env::with_var("KAFKATEXT__KAFKA__SASL_PASSWORD", Some("0123"), || {
            for path in [None, Some(file.as_str())] {
                let app: WithKafka = load_typed(path, "KAFKATEXT").unwrap();
                let password = app
                    .kafka
                    .sasl_password
                    .as_ref()
                    .map(SensitiveString::expose);
                assert_eq!(password, Some("0123"), "with file {path:?}");
            }
        });
    }

    /// A subscriber writing into a buffer the test reads back.
    #[cfg(feature = "logger")]
    fn capture() -> (
        impl tracing::Subscriber + Send + Sync,
        std::sync::Arc<Mutex<Vec<u8>>>,
    ) {
        use std::sync::Arc;
        use tracing_subscriber::layer::SubscriberExt;

        struct Sink(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Sink {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buf = Arc::new(Mutex::new(Vec::new()));
        let writer = Arc::clone(&buf);
        let subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_writer(move || Sink(Arc::clone(&writer))),
        );
        (subscriber, buf)
    }

    /// A strict load refuses a key nothing reads, naming the file and, at the
    /// top level, the nearest name. A section scalo or the app reads loads.
    #[test]
    fn a_strict_load_refuses_a_key_nothing_reads() {
        // (file, sections the app reads later, what the error holds)
        let rows: [(&str, &[&str], &[&str]); 6] = [
            (
                "kafka:\n  brokerz: [a]\n",
                &[],
                &["kafka.brokerz", "spelling"],
            ),
            ("kafak:\n  brokers: [a]\n", &[], &["kafak", "`kafka`"]),
            ("otel_tracin: {}\n", &[], &["otel_tracin", "`otel_tracing`"]),
            ("routs: {}\n", &["routes"], &["routs", "`routes`"]),
            ("logger: {}\nname: a\n", &[], &[]),
            ("routes: {}\n", &["routes"], &[]),
        ];
        for (text, read_later, want) in rows {
            let (_dir, path) = file(text);
            let loaded = load_typed_strict_with::<App>(&path, "LOADTEST", read_later);
            let Err(error) = loaded else {
                assert!(want.is_empty(), "{text} loaded");
                continue;
            };
            let error = error.to_string();
            assert!(!want.is_empty(), "{text}: {error}");
            for part in want.iter().chain([&path.as_str()]) {
                assert!(error.contains(part), "{text}: {error}");
            }
        }
        let (_dir, path) = file("xyzzy: 1\n");
        let error = load_typed_strict::<App>(&path, "LOADTEST").unwrap_err();
        assert!(!error.to_string().contains("Did you mean"), "{error}");
    }

    /// The app's defaults sit under the file, under the cascade, and under env.
    #[test]
    fn the_apps_defaults_are_the_lowest_layer() {
        #[derive(Debug, Default, Deserialize, Serialize)]
        #[serde(default)]
        struct Own {
            kafka: Kafka,
            log_level: String,
            #[serde(skip_serializing_if = "is_unset")]
            is_on: bool,
            #[serde(skip_serializing_if = "is_unset")]
            port: u16,
            #[serde(skip_serializing_if = "is_unset")]
            zone: String,
        }
        fn is_unset<T: Default + PartialEq>(value: &T) -> bool {
            *value == T::default()
        }
        impl ApplyFlatEnv for Own {
            fn apply_flat_env(&mut self, _: &str) {}
        }
        impl Normalize for Own {
            fn defaults() -> Option<Self> {
                let kafka = Kafka {
                    brokers: vec!["own".into()],
                    username: "own-user".into(),
                    password: "own-pw".into(),
                };
                Some(Self {
                    kafka,
                    log_level: "warn".into(),
                    is_on: true,
                    port: 9000,
                    zone: "own".into(),
                })
            }
        }
        let (_dir, path) = file("kafka:\n  brokers: [file]\n");
        temp_env::with_var("OWNTEST__KAFKA__USERNAME", Some("env-user"), || {
            for (path, brokers) in [(Some(path.as_str()), "file"), (None, "own")] {
                let own: Own = load_typed(path, "OWNTEST").unwrap();
                assert_eq!(own.kafka.brokers, [brokers]);
                assert_eq!(own.kafka.username, "env-user");
                assert_eq!(own.kafka.password.expose(), "own-pw");
                assert_eq!(own.log_level, "warn");
                assert!(own.is_on && own.port == 9000 && own.zone == "own");
            }
        });

        // The first two are their type's default, so the read config leaves them out.
        let (_dir, path) = file("is_on: \"false\"\nport: \"0\"\nzone: \"0\"\n");
        let named: Own = load_typed(Some(&path), "OWNTEST").unwrap();
        let options = ConfigOptions {
            config_paths: vec![path.into()],
            search_standard_paths: false,
            load_dotenv: false,
            ..Default::default()
        };
        let cascade = Config::build_with(options, None, None).unwrap();
        let found: Own =
            over_defaults(cascade.unmarshal().unwrap(), || cascade.set_keys()).unwrap();
        for own in [named, found] {
            assert_eq!((own.is_on, own.port, own.zone.as_str()), (false, 0, "0"));
            assert_eq!(own.log_level, "warn");
        }
    }

    /// With no subscriber the note is held, and `log_deferred` logs it once a
    /// subscriber exists.
    #[cfg(feature = "logger")]
    #[test]
    fn a_note_made_before_any_subscriber_is_logged_by_log_deferred() {
        let (_dir, path) = file("name: a\nkafka:\n  brokerz: [b]\n");
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            load_typed::<App>(Some(&path), "LOADTEST").unwrap();
        });
        assert_eq!(HELD.lock().unwrap().len(), 1, "the note is held");

        let (subscriber, buf) = capture();
        tracing::subscriber::with_default(subscriber, log_deferred);

        let out = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
        assert!(out.contains(" WARN "), "{out}");
        assert!(out.contains("unknown config key ignored"), "{out}");
        assert!(out.contains("kafka.brokerz"), "{out}");
        assert!(HELD.lock().unwrap().is_empty(), "the held note is spent");
    }

    /// An env var that doesn't parse and an app's own warning are held like a
    /// file note, and the env var's name is kept for `config-check`.
    #[cfg(feature = "logger")]
    #[test]
    fn env_and_app_warnings_wait_for_a_subscriber() {
        tracing::subscriber::with_default(tracing::subscriber::NoSubscriber::default(), || {
            temp_env::with_vars(
                [
                    ("HOLDTEST_PORT", Some("nonsense")),
                    ("HOLDTEST_ON", Some("maybe")),
                ],
                || {
                    for _ in 0..2 {
                        assert_eq!(flat_env_parsed::<u16>("HOLDTEST", "PORT"), None);
                    }
                    assert_eq!(flat_env_bool("HOLDTEST", "ON"), None);
                },
            );
            warn_or_hold("the app says so");
        });

        let (subscriber, buf) = capture();
        tracing::subscriber::with_default(subscriber, log_deferred);
        let out = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
        for part in ["HOLDTEST_PORT", "HOLDTEST_ON", "the app says so"] {
            assert_eq!(out.matches(part).count(), 1, "{part}: {out}");
        }
        assert!(!out.contains("nonsense"), "the value is shown: {out}");
        let ignored = IGNORED_ENV.lock().unwrap().clone();
        assert!(ignored.contains("HOLDTEST_PORT") && ignored.contains("HOLDTEST_ON"));
    }

    /// With a subscriber in place, as on a reload, the note is logged at once.
    #[cfg(feature = "logger")]
    #[test]
    fn a_note_made_with_a_subscriber_is_logged_at_once() {
        let (_dir, path) = file("name: a\nkafka:\n  brokerz: [b]\n");
        let (subscriber, buf) = capture();
        tracing::subscriber::with_default(subscriber, || {
            load_typed::<App>(Some(&path), "LOADTEST").unwrap();
        });

        let out = String::from_utf8_lossy(&buf.lock().unwrap()).into_owned();
        assert!(out.contains("kafka.brokerz"), "{out}");
        assert!(HELD.lock().unwrap().is_empty(), "nothing is held");
    }
}
