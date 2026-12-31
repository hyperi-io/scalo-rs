// Project:   scalo
// File:      crates/scalo/src/sub/config/empty_env.rs
// Purpose:   Whether an env var set to the empty string is a value or is unset
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! How the env layers and the flat env lookups read an empty variable.

use super::loaded;

/// Which env vars set to the empty string count as set.
///
/// A var set to `""` is skipped by default, so the layers beneath it decide
/// the key. `ConfigOptions::env_empty_as_set` and `env_empty_as_unset` change
/// that, and the cascade's env layers and every flat lookup read this one rule.
#[derive(Debug, Clone)]
pub(super) struct EmptyEnv {
    pub(super) as_unset: bool,
    /// Full var names, as set in the environment, matched exactly.
    pub(super) as_set: Vec<String>,
}

/// The rule when no cascade says otherwise.
static DEFAULT: EmptyEnv = EmptyEnv {
    as_unset: true,
    as_set: Vec::new(),
};

impl Default for EmptyEnv {
    fn default() -> Self {
        DEFAULT.clone()
    }
}

impl EmptyEnv {
    /// The rule of the global cascade, or the default before [`setup`](super::setup).
    pub(super) fn ambient() -> &'static Self {
        loaded().map_or(&DEFAULT, |config| &config.empty_env)
    }

    /// Whether `name` set to the empty string holds a value.
    pub(super) fn reads_empty(&self, name: &str) -> bool {
        !self.as_unset || self.as_set.iter().any(|set| set == name)
    }

    /// Whether `name` holds a value the cascade reads: UTF-8, and non-empty
    /// unless the rule reads its empty value as set. A value that isn't UTF-8
    /// is warned about, since the cascade would read it lossily.
    pub(super) fn has_value(&self, name: &str) -> bool {
        match std::env::var_os(name) {
            Some(value) if value.to_str().is_none() => {
                crate::env::warn_not_unicode(name);
                false
            }
            Some(value) => !value.is_empty() || self.reads_empty(name),
            None => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A name is read when empty only if the switch is off or the list names it.
    #[test]
    fn an_empty_value_is_read_per_the_rule() {
        let names = |names: &[&str]| names.iter().map(ToString::to_string).collect::<Vec<_>>();
        // (as_unset, as_set, name, read when empty)
        let cases = [
            (true, names(&[]), "P_A", false),
            (true, names(&["P_A"]), "P_A", true),
            (true, names(&["P_A"]), "P_B", false),
            (true, names(&["P_A"]), "p_a", false),
            (false, names(&[]), "P_A", true),
            (false, names(&["P_B"]), "P_A", true),
        ];
        for (as_unset, as_set, name, read) in cases {
            let rule = EmptyEnv { as_unset, as_set };
            assert_eq!(rule.reads_empty(name), read, "{rule:?} {name}");
        }
    }

    /// Unset is never a value, and a non-empty one always is.
    #[test]
    fn a_value_is_read_when_set_and_non_empty_or_allowed_empty() {
        let rule = EmptyEnv {
            as_unset: true,
            as_set: vec!["RULE_ALLOWED".to_string()],
        };
        let vars = [
            ("RULE_FULL", Some("x")),
            ("RULE_EMPTY", Some("")),
            ("RULE_ALLOWED", Some("")),
            ("RULE_ABSENT", None),
        ];
        temp_env::with_vars(vars, || {
            let read: Vec<bool> = vars.iter().map(|(name, _)| rule.has_value(name)).collect();
            assert_eq!(read, [true, false, true, false]);
        });
    }

    /// A value that isn't UTF-8 is never read, even by a rule that reads empty ones.
    #[cfg(unix)]
    #[test]
    fn a_value_that_is_not_utf8_is_not_read() {
        use std::os::unix::ffi::OsStrExt as _;
        let bad = std::ffi::OsStr::from_bytes(b"p\xe4ss");
        let rule = EmptyEnv {
            as_unset: false,
            as_set: Vec::new(),
        };
        temp_env::with_var("RULE_NONUTF", Some(bad), || {
            assert!(!rule.has_value("RULE_NONUTF"));
        });
    }
}
