// Project:   scalo
// File:      src/config/flat_vars.rs
// Purpose:   Table of flat env vars that drives apply_flat_env and env_var_docs
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A `const` table of [`FlatVar`] rows is the one list of names a config struct
//! reads from flat env vars, so [`apply_flat_vars`] and [`flat_var_docs`]
//! cannot disagree.

use super::env_compat::EnvVar;
use super::flat_env::{EnvVarDoc, note_lookup};

/// One flat env var of a config struct `T`.
pub(crate) struct FlatVar<T> {
    suffix: &'static str,
    aliases: &'static [&'static str],
    field: &'static str,
    type_hint: &'static str,
    sensitive: bool,
    set: fn(&mut T, &str) -> bool,
}

impl<T> FlatVar<T> {
    /// `{prefix}_{suffix}` sets `field` through `set`, which returns false for
    /// text it can't parse. Each of `aliases` is an older spelling of `suffix`.
    pub(crate) const fn new(
        suffix: &'static str,
        aliases: &'static [&'static str],
        field: &'static str,
        type_hint: &'static str,
        set: fn(&mut T, &str) -> bool,
    ) -> Self {
        Self {
            suffix,
            aliases,
            field,
            type_hint,
            sensitive: false,
            set,
        }
    }

    /// As [`new`](Self::new) for a secret, which the docs mark sensitive.
    #[cfg(feature = "transport-kafka-config")]
    pub(crate) const fn secret(
        suffix: &'static str,
        aliases: &'static [&'static str],
        field: &'static str,
        set: fn(&mut T, &str) -> bool,
    ) -> Self {
        Self {
            sensitive: true,
            ..Self::new(suffix, aliases, field, "string", set)
        }
    }
}

/// The first of `{prefix}_{suffix}`, each `{prefix}_{alias}` and then
/// `{fallback}_{suffix}` that is set, `None` when its value is empty.
///
/// A name set before the last of them wins, empty or not, and an alias or the
/// fallback logs a deprecation warning. Every name is noted as a flat lookup,
/// so `warn_single_underscore_env` leaves it alone.
pub(crate) fn flat_env_lookup(
    prefix: &str,
    suffix: &str,
    aliases: &[&str],
    fallback: Option<&str>,
) -> Option<String> {
    let mut var = EnvVar::new(&format!("{prefix}_{suffix}"));
    for alias in aliases {
        var = var.with_legacy(&format!("{prefix}_{alias}"));
    }
    if let Some(fallback) = fallback {
        var = var.with_legacy(&format!("{fallback}_{suffix}"));
    }
    note_lookup(&var.standard);
    for name in &var.legacy {
        note_lookup(name);
    }
    var.get().filter(|value| !value.is_empty())
}

/// Apply each row of `vars`, in order, whose env var is set and non-empty. A
/// value that doesn't parse leaves its field as it was and logs the var's name.
pub(crate) fn apply_flat_vars<T>(
    config: &mut T,
    prefix: &str,
    fallback: Option<&str>,
    vars: &[FlatVar<T>],
) {
    for var in vars {
        let Some(value) = flat_env_lookup(prefix, var.suffix, var.aliases, fallback) else {
            continue;
        };
        let key = format!("{prefix}_{}", var.suffix);
        if (var.set)(config, &value) {
            tracing::debug!(env_var = %key, "flat env override applied");
        } else {
            tracing::warn!(env_var = %key, "failed to parse, ignoring");
        }
    }
}

/// One [`EnvVarDoc`] per row of `vars`.
pub(crate) fn flat_var_docs<T>(prefix: &str, vars: &[FlatVar<T>]) -> Vec<EnvVarDoc> {
    vars.iter()
        .map(|var| EnvVarDoc {
            name: format!("{prefix}_{}", var.suffix),
            field_path: var.field.to_string(),
            type_hint: var.type_hint,
            sensitive: var.sensitive,
        })
        .collect()
}

/// Store `value` in `slot`, false when there is none.
pub(crate) fn put<T>(slot: &mut T, value: Option<T>) -> bool {
    match value {
        Some(value) => {
            *slot = value;
            true
        }
        None => false,
    }
}

/// [`put`] for an `Option` field.
pub(crate) fn put_some<T>(slot: &mut Option<T>, value: Option<T>) -> bool {
    put(slot, value.map(Some))
}

/// A unit-variant enum or a string-written value by its serde name, in any case.
#[cfg(feature = "dlq")]
pub(crate) fn parse_named<T: serde::de::DeserializeOwned>(text: &str) -> Option<T> {
    use serde::de::IntoDeserializer;
    use serde::de::value::{Error, StrDeserializer};

    let name = text.trim().to_ascii_lowercase();
    let deserializer: StrDeserializer<'_, Error> = name.as_str().into_deserializer();
    T::deserialize(deserializer).ok()
}

#[cfg(all(test, feature = "transport-kafka-config", feature = "dlq"))]
mod tests {
    use super::*;
    use crate::config::flat_env::{ApplyFlatEnv, was_looked_up};

    #[derive(Debug, Default)]
    struct Probe {
        name: String,
        port: u16,
        token: Option<String>,
        mode: Option<Mode>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, serde::Deserialize)]
    #[serde(rename_all = "snake_case")]
    enum Mode {
        FanOut,
    }

    const VARS: &[FlatVar<Probe>] = &[
        FlatVar::new("NAME", &["LABEL"], "name", "string", |c, v| {
            put(&mut c.name, Some(v.to_string()))
        }),
        FlatVar::new("PORT", &[], "port", "u16", |c, v| {
            put(&mut c.port, v.parse().ok())
        }),
        FlatVar::secret("TOKEN", &[], "token", |c, v| {
            put_some(&mut c.token, Some(v.to_string()))
        }),
        FlatVar::new("MODE", &[], "mode", "string", |c, v| {
            put_some(&mut c.mode, parse_named(v))
        }),
    ];

    impl ApplyFlatEnv for Probe {
        fn apply_flat_env(&mut self, prefix: &str) {
            apply_flat_vars(self, prefix, Some("PROBEFALL"), VARS);
        }

        fn env_var_docs(prefix: &str) -> Vec<EnvVarDoc> {
            flat_var_docs(prefix, VARS)
        }
    }

    fn applied(vars: &[(&str, &str)]) -> Probe {
        let mut probe = Probe {
            name: "cascade".to_string(),
            port: 80,
            ..Probe::default()
        };
        let set: Vec<(&str, Option<&str>)> = vars.iter().map(|&(k, v)| (k, Some(v))).collect();
        temp_env::with_vars(set, || probe.apply_flat_env("PROBEVARS"));
        probe
    }

    /// A set var overrides its field, an empty or unparseable one leaves it,
    /// and the first spelling set wins.
    #[test]
    fn flat_env_vars_override_or_leave_the_field() {
        // (case, env, name, port)
        let cases: [(&str, &[(&str, &str)], &str, u16); 8] = [
            ("unset", &[], "cascade", 80),
            (
                "set",
                &[("PROBEVARS_NAME", "env"), ("PROBEVARS_PORT", "81")],
                "env",
                81,
            ),
            (
                "empty",
                &[("PROBEVARS_NAME", ""), ("PROBEVARS_PORT", "")],
                "cascade",
                80,
            ),
            (
                "unparseable",
                &[("PROBEVARS_PORT", "eighty")],
                "cascade",
                80,
            ),
            ("alias", &[("PROBEVARS_LABEL", "old")], "old", 80),
            (
                "name beats alias",
                &[("PROBEVARS_NAME", "new"), ("PROBEVARS_LABEL", "old")],
                "new",
                80,
            ),
            ("fallback", &[("PROBEFALL_NAME", "shared")], "shared", 80),
            (
                "prefix beats fallback",
                &[("PROBEVARS_NAME", "prefixed"), ("PROBEFALL_NAME", "shared")],
                "prefixed",
                80,
            ),
        ];
        for (case, vars, name, port) in cases {
            let probe = applied(vars);
            assert_eq!((probe.name.as_str(), probe.port), (name, port), "{case}");
        }
    }

    #[test]
    fn flat_env_vars_fill_optional_and_named_fields() {
        let probe = applied(&[("PROBEVARS_MODE", "FAN_OUT"), ("PROBEVARS_TOKEN", "t")]);
        assert_eq!(probe.mode, Some(Mode::FanOut));
        assert_eq!(probe.token.as_deref(), Some("t"));
        assert_eq!(applied(&[("PROBEVARS_MODE", "nonsense")]).mode, None);
    }

    /// The docs list every row in order, mark the secret and take the caller's prefix.
    #[test]
    fn flat_env_var_docs_follow_the_table() {
        let docs = Probe::env_var_docs("APP_PROBE");
        let names: Vec<&str> = docs.iter().map(|doc| doc.name.as_str()).collect();
        assert_eq!(
            names,
            [
                "APP_PROBE_NAME",
                "APP_PROBE_PORT",
                "APP_PROBE_TOKEN",
                "APP_PROBE_MODE"
            ]
        );
        let sensitive: Vec<&str> = docs
            .iter()
            .filter(|doc| doc.sensitive)
            .map(|doc| doc.field_path.as_str())
            .collect();
        assert_eq!(sensitive, ["token"]);
    }

    /// Every name a table reads is a flat lookup whether or not it is set, so
    /// the single-underscore warning skips it.
    #[test]
    fn flat_env_lookups_are_noted_for_the_misspelling_warning() {
        applied(&[]);
        for name in ["PROBEVARS_NAME", "PROBEVARS_LABEL", "PROBEFALL_NAME"] {
            assert!(was_looked_up(name), "{name}");
        }
    }
}
