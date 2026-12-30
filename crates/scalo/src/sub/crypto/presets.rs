// Project:   scalo
// File:      crates/scalo/src/sub/crypto/presets.rs
// Purpose:   The TLS exception presets, read from the shared profile fixture
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A preset is a shortcut on one exception axis: the versions it adds, and a
//! rule over IANA names picking the items it adds. The rules live in
//! `tests/fixtures/crypto_profiles_parity.json`, which scalo-py reads too, so
//! both libraries expand a preset to the same items.

use std::sync::LazyLock;

use serde::Deserialize;

use super::ExceptionAxis;
use super::iana;

/// One preset.
#[derive(Debug, Deserialize)]
pub(crate) struct Preset {
    /// The name an exception writes on its axis.
    pub(crate) name: String,
    /// The axis that takes the name.
    #[serde(deserialize_with = "axis")]
    pub(crate) axis: ExceptionAxis,
    /// Versions added, as `0x0303` code points.
    #[serde(default)]
    versions: Vec<String>,
    /// The items added.
    pub(crate) rule: Rule,
}

/// Items whose IANA name is one of `prefixes` followed by one of `suffixes`.
#[derive(Debug, Deserialize)]
pub(crate) struct Rule {
    /// The axis whose items the rule picks.
    #[serde(deserialize_with = "axis")]
    pub(crate) axis: ExceptionAxis,
    prefixes: Vec<String>,
    suffixes: Vec<String>,
    /// The rule's items are added only when the exception names none of
    /// that axis's items for the preset's versions.
    #[serde(default)]
    pub(crate) only_if_none_named: bool,
}

impl Rule {
    /// Whether the rule picks the item IANA names `name`.
    pub(crate) fn matches(&self, name: &str) -> bool {
        self.prefixes.iter().any(|prefix| {
            name.len() > prefix.len()
                && name.is_char_boundary(prefix.len())
                && iana::same_name(&name[..prefix.len()], prefix)
                && self
                    .suffixes
                    .iter()
                    .any(|suffix| iana::same_name(&name[prefix.len()..], suffix))
        })
    }
}

impl Preset {
    /// The versions the preset adds, as code points.
    pub(crate) fn versions(&self) -> impl Iterator<Item = u16> + '_ {
        self.versions.iter().filter_map(|v| iana::parse_code(v))
    }
}

#[derive(Deserialize)]
struct Fixture {
    exception: Section,
}

#[derive(Deserialize)]
struct Section {
    presets: Vec<Preset>,
}

fn axis<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<ExceptionAxis, D::Error> {
    let name = String::deserialize(deserializer)?;
    ExceptionAxis::ALL
        .into_iter()
        .find(|axis| axis.as_str() == name)
        .ok_or_else(|| serde::de::Error::custom(format!("unknown axis `{name}`")))
}

static PRESETS: LazyLock<Vec<Preset>> = LazyLock::new(|| {
    let fixture: Fixture = serde_json::from_str(include_str!(
        "../../../tests/fixtures/crypto_profiles_parity.json"
    ))
    .expect("the compiled-in profile fixture parses, which its test asserts");
    fixture.exception.presets
});

/// Every preset.
pub(crate) fn all() -> &'static [Preset] {
    &PRESETS
}

/// The preset `name` on `axis`, matched as exception names are.
pub(crate) fn find(axis: ExceptionAxis, name: &str) -> Option<&'static Preset> {
    all()
        .iter()
        .find(|preset| preset.axis == axis && iana::same_name(&preset.name, name))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each preset's rule picks every `in` vector and none of its `out`
    /// vectors from the fixture.
    #[test]
    fn each_preset_rule_matches_its_fixture_vectors() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        let rows = fixture["exception"]["presets"].as_array().unwrap();
        assert_eq!(rows.len(), all().len());
        assert!(!all().is_empty());
        for (preset, row) in all().iter().zip(rows) {
            let vectors = |key: &str| -> Vec<&str> {
                row["vectors"][key]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect()
            };
            let (picked, skipped) = (vectors("in"), vectors("out"));
            assert!(picked.len() >= 5 && skipped.len() >= 5, "{}", preset.name);
            for name in picked {
                assert!(
                    preset.rule.matches(name),
                    "{} should pick {name}",
                    preset.name
                );
            }
            for name in skipped {
                assert!(!preset.rule.matches(name), "{} picked {name}", preset.name);
            }
            assert_eq!(
                find(preset.axis, &preset.name.to_uppercase()).map(|p| &p.name),
                Some(&preset.name)
            );
        }
        let tls12 = find(ExceptionAxis::Versions, "tls12").unwrap();
        assert_eq!(tls12.versions().collect::<Vec<_>>(), [0x0303]);
        assert!(find(ExceptionAxis::Groups, "tls12").is_none());
    }
}
