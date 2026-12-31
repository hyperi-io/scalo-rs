// Project:   scalo
// File:      crates/scalo/src/sub/crypto/catalogue.rs
// Purpose:   The published TLS configurations an exception extends
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! An entry is a published configuration an exception adds in one name
//! through `extends`. Each lists its items by IANA name, and an exception
//! keeps the ones its profile lacks and the TLS stack has.
//!
//! - `mozilla-modern` and `mozilla-intermediate`: the TLSRef server-side TLS
//!   guidelines 6.0, in `src/sub/crypto/tlsref/guidelines-6.0.json` (MPL-2.0),
//!   read through the name maps in `tests/fixtures/crypto_profiles_parity.json`.
//! - `iana-recommended`: every row IANA marks Recommended in the stored
//!   registries, see [`super::iana`].

use std::collections::BTreeMap;
use std::sync::LazyLock;

use serde::Deserialize;

use super::ExceptionAxis;
use super::iana::{self, Registry};

/// One catalogue entry.
#[derive(Debug)]
pub(crate) struct Entry {
    name: String,
    /// Per axis in [`ExceptionAxis::ALL`] order: IANA names, versions as
    /// `0x0303` code points.
    items: [Vec<String>; 4],
}

impl Entry {
    /// The name `extends` takes.
    pub(crate) fn name(&self) -> &str {
        &self.name
    }

    /// The entry's items on `axis`, in its own order.
    pub(crate) fn names(&self, axis: ExceptionAxis) -> &[String] {
        let index = match axis {
            ExceptionAxis::Versions => 0,
            ExceptionAxis::Ciphers => 1,
            ExceptionAxis::Groups => 2,
            ExceptionAxis::Signatures => 3,
        };
        &self.items[index]
    }
}

#[cfg(test)]
impl Entry {
    /// An entry outside the catalogue, for a resolver test.
    pub(crate) fn of(name: &str, items: [Vec<String>; 4]) -> Self {
        Self {
            name: name.to_string(),
            items,
        }
    }
}

#[derive(Deserialize)]
struct Fixture {
    catalogue: Section,
}

/// The fixture's catalogue: the TLSRef name maps and the entries.
#[derive(Deserialize)]
struct Section {
    tlsref_versions: BTreeMap<String, String>,
    tlsref_groups: BTreeMap<String, String>,
    tlsref_ecdsa: BTreeMap<String, String>,
    tlsref_rsa: Vec<String>,
    entries: Vec<RawEntry>,
}

#[derive(Deserialize)]
struct RawEntry {
    name: String,
    /// The TLSRef configuration the entry reads.
    #[serde(default)]
    tlsref: Option<String>,
    /// Whether the entry takes IANA's Recommended rows.
    #[serde(default)]
    iana_recommended: bool,
    /// Versions the entry adds beyond its source's, as code points.
    #[serde(default)]
    versions: Vec<String>,
}

/// The parts of the TLSRef guidelines file the catalogue reads.
#[derive(Deserialize)]
struct Guidelines {
    configurations: BTreeMap<String, Configuration>,
}

#[derive(Deserialize)]
struct Configuration {
    certificate_curves: Vec<String>,
    certificate_types: Vec<String>,
    ciphers: TlsrefCiphers,
    ciphersuites: Vec<String>,
    tls_curves: Vec<String>,
    tls_versions: Vec<String>,
}

#[derive(Deserialize)]
struct TlsrefCiphers {
    iana: Vec<String>,
}

/// `name` through `map`, or as written where the map has no entry, which
/// then matches nothing the TLS stack has.
fn mapped(map: &BTreeMap<String, String>, name: &str) -> String {
    map.get(name).map_or_else(|| name.to_string(), Clone::clone)
}

impl Section {
    fn expand(&self, raw: &RawEntry, guidelines: &Guidelines) -> Entry {
        let mut items: [Vec<String>; 4] = Default::default();
        if let Some(config) = raw
            .tlsref
            .as_deref()
            .and_then(|key| guidelines.configurations.get(key))
        {
            let map = |map, names: &[String]| -> Vec<String> {
                names.iter().map(|name| mapped(map, name)).collect()
            };
            items[0] = map(&self.tlsref_versions, &config.tls_versions);
            items[1] = config
                .ciphersuites
                .iter()
                .chain(&config.ciphers.iana)
                .cloned()
                .collect();
            items[2] = map(&self.tlsref_groups, &config.tls_curves);
            for kind in &config.certificate_types {
                match kind.as_str() {
                    "ecdsa" => items[3].extend(map(&self.tlsref_ecdsa, &config.certificate_curves)),
                    "rsa" => items[3].extend(self.tlsref_rsa.iter().cloned()),
                    _ => {}
                }
            }
        }
        if raw.iana_recommended {
            let names = |registry| -> Vec<String> {
                iana::recommended(registry)
                    .into_iter()
                    .map(str::to_string)
                    .collect()
            };
            items[1] = names(Registry::Ciphers);
            items[2] = names(Registry::Groups);
            items[3] = names(Registry::Signatures);
        }
        items[0].extend(raw.versions.iter().cloned());
        Entry {
            name: raw.name.clone(),
            items,
        }
    }
}

static ENTRIES: LazyLock<Vec<Entry>> = LazyLock::new(|| {
    let fixture: Fixture = serde_json::from_str(include_str!(
        "../../../tests/fixtures/crypto_profiles_parity.json"
    ))
    .expect("the compiled-in profile fixture parses, which its test asserts");
    let guidelines: Guidelines = serde_json::from_str(include_str!("tlsref/guidelines-6.0.json"))
        .expect("the compiled-in TLSRef guidelines parse, which the catalogue test asserts");
    let section = fixture.catalogue;
    section
        .entries
        .iter()
        .map(|raw| section.expand(raw, &guidelines))
        .collect()
});

/// Every entry.
pub(crate) fn all() -> &'static [Entry] {
    &ENTRIES
}

/// The entry `name`, case ignored and `-` matching `_`.
pub(crate) fn find(name: &str) -> Option<&'static Entry> {
    all()
        .iter()
        .find(|entry| iana::same_name(&entry.name, name))
}

/// Every entry's name, for an error message.
pub(crate) fn names() -> String {
    all()
        .iter()
        .map(|entry| format!("`{}`", entry.name))
        .collect::<Vec<_>>()
        .join(", ")
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each entry expands to the fixture's case for it, the vectors scalo-py
    /// checks its own expansion against.
    #[test]
    fn each_entry_expands_to_its_fixture_case() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/crypto_profiles_parity.json"
        ))
        .unwrap();
        let cases = fixture["catalogue"]["cases"].as_array().unwrap();
        assert_eq!(cases.len(), all().len());
        assert_eq!(
            all().iter().map(Entry::name).collect::<Vec<_>>(),
            ["mozilla-modern", "mozilla-intermediate", "iana-recommended"]
        );
        for (entry, case) in all().iter().zip(cases) {
            assert_eq!(case["name"], entry.name());
            for axis in ExceptionAxis::ALL {
                let want: Vec<&str> = case[axis.as_str()]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|v| v.as_str().unwrap())
                    .collect();
                assert_eq!(entry.names(axis), want, "{} {axis}", entry.name());
                assert!(!want.is_empty(), "{} {axis}", entry.name());
            }
        }
        assert_eq!(
            find("MOZILLA_intermediate").map(Entry::name),
            Some("mozilla-intermediate")
        );
        assert!(find("mozilla-old").is_none());
    }
}
