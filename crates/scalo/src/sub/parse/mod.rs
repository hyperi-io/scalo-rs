// Project:   scalo
// File:      crates/scalo/src/sub/parse/mod.rs
// Purpose:   grippo's parse driver, its config from the cascade, and parsers by name
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! grippo's layered parse driver, with its config read from the cascade and
//! its parsers looked up by name in a scalo [`Registry`].
//!
//! Everything in `grippo::parse` is re-exported here. [`from_cascade`] reads a
//! [`ParseConfig`] from the `parse` key, and [`PARSERS`] is the [`Resolve`]
//! that [`ParsePlan::compile`] takes, holding one constructor per format.
//!
//! ```
//! use std::sync::Arc;
//!
//! use scalo::parse::{
//!     FieldSink, FieldValue, Fields, Hint, PARSERS, ParseError, ParsePlan, Parsed, Parser,
//!     ResolveError, Tier,
//! };
//! use scalo::strmatch::Signature;
//!
//! /// `tag:<value>` as a `tag` field.
//! struct Tag(Signature);
//!
//! impl Parser for Tag {
//!     fn name(&self) -> &str {
//!         "tag"
//!     }
//!     fn tier(&self) -> Tier {
//!         Tier::Literal
//!     }
//!     fn signature(&self) -> &Signature {
//!         &self.0
//!     }
//!     fn parse<'a>(
//!         &self,
//!         input: &'a [u8],
//!         out: &mut dyn FieldSink<'a>,
//!     ) -> Result<Parsed, ParseError> {
//!         let Some(rest) = input.strip_prefix(b"tag:") else {
//!             return Ok(Parsed::NoMatch);
//!         };
//!         out.field("tag", FieldValue::borrowed(rest, Hint::Text));
//!         Ok(Parsed::Done)
//!     }
//! }
//!
//! let tag: Arc<dyn Parser> = Arc::new(Tag(Signature::builder().anchored(["tag:"]).build()?));
//! let make = move |_: &str, _: Option<&serde_json::Value>| -> Result<Arc<dyn Parser>, ResolveError> {
//!     Ok(Arc::clone(&tag))
//! };
//! PARSERS.register("tag", Arc::new(make))?;
//!
//! // `chain: auto` picks `tag` by its signature.
//! let plan = ParsePlan::compile(&scalo::parse::ParseConfig::from_chain("auto")?, &PARSERS)?;
//! let mut out = Fields::new();
//! plan.parse(b"tag:web", &mut out);
//! assert_eq!(out.get("tag").map(|v| v.bytes.to_vec()), Some(b"web".to_vec()));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::sync::Arc;

pub use grippo::parse::*;

use crate::cascade::CascadeError;
use crate::registry::{Registry, RegistryError};

/// Builds the parser config names: `format`, or `format:instance` for one of
/// several configured copies, with the settings config gives it.
///
/// It returns a parser of that name. One that needs settings returns
/// [`ResolveError::Settings`] when given none, and so is never a detection
/// candidate.
pub type ParserConstructor =
    dyn Fn(&str, Option<&serde_json::Value>) -> Result<Arc<dyn Parser>, ResolveError> + Send + Sync;

/// Words a chain reads as keywords, which no parser can take.
pub const RESERVED_NAMES: &[&str] = &["auto", "each", "field", "raw", "reject"];

/// The parser constructors config can name, keyed by format. Register at
/// startup, before a plan compiles.
pub static PARSERS: Registry<ParserConstructor> = Registry::new("parser", RESERVED_NAMES);

/// The `parse` section of the cascade, or `None` when it is absent, since a
/// config must name its chain. A source with a section of its own reads it
/// with `crate::cascade::section::<Option<ParseConfig>>`.
///
/// # Errors
///
/// [`CascadeError`] when the section is present but does not deserialise.
pub fn from_cascade() -> Result<Option<ParseConfig>, CascadeError> {
    crate::cascade::section("parse")
}

/// Register grippo's stock formats in [`PARSERS`], one constructor per format,
/// for the formats this build of grippo turns on. Each resolves through
/// [`grippo::format::Formats::stock`], so `kv`, `xml`, `csv`, `dissect` and
/// `grok` build from settings.
///
/// # Errors
///
/// [`RegistryError`] when a format is registered already.
pub fn register_stock() -> Result<(), RegistryError> {
    let formats = Arc::new(grippo::format::Formats::stock());
    let names: std::collections::BTreeSet<String> = formats
        .formats()
        .iter()
        .map(|name| name.split(':').next().unwrap_or_default().to_owned())
        .collect();
    for format in names {
        let formats = Arc::clone(&formats);
        let make =
            move |name: &str, settings: Option<&serde_json::Value>| formats.resolve(name, settings);
        PARSERS.register(&format, Arc::new(make))?;
    }
    Ok(())
}

impl Resolve for Registry<ParserConstructor> {
    fn resolve(
        &self,
        name: &str,
        settings: Option<&serde_json::Value>,
    ) -> Result<Arc<dyn Parser>, ResolveError> {
        if !valid_parser_name(name) {
            return Err(ResolveError::BadName(name.to_owned()));
        }
        let format = name.split_once(':').map_or(name, |(format, _)| format);
        let make = self
            .get(format)
            .ok_or_else(|| ResolveError::Unknown(name.to_owned()))?;
        let parser = make(name, settings)?;
        // An instance may build under its format's name: the plan prefixes
        // fields with the name config gave.
        let built = parser.name();
        let fits = if name == format {
            built == name
        } else {
            built.split_once(':').map_or(built, |(f, _)| f) == format
        };
        if !fits {
            return Err(ResolveError::Settings {
                name: name.to_owned(),
                reason: format!("its constructor built a parser named {:?}", parser.name()),
            });
        }
        Ok(parser)
    }

    fn candidates(&self) -> Vec<Arc<dyn Parser>> {
        self.names()
            .iter()
            .filter_map(|format| self.resolve(format, None).ok())
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::strmatch::Signature;

    /// Writes the input after `<name>:` as `body`.
    struct Probe {
        name: String,
        signature: Signature,
    }

    impl Parser for Probe {
        fn name(&self) -> &str {
            &self.name
        }
        fn tier(&self) -> Tier {
            Tier::Literal
        }
        fn signature(&self) -> &Signature {
            &self.signature
        }
        fn parse<'a>(
            &self,
            input: &'a [u8],
            out: &mut dyn FieldSink<'a>,
        ) -> Result<Parsed, ParseError> {
            let prefix = format!("{}:", self.name);
            let Some(rest) = input.strip_prefix(prefix.as_bytes()) else {
                return Ok(Parsed::NoMatch);
            };
            out.field("body", FieldValue::borrowed(rest, Hint::Text));
            Ok(Parsed::Done)
        }
    }

    fn probe(name: &str) -> Result<Arc<dyn Parser>, ResolveError> {
        let signature = Signature::builder()
            .anchored([format!("{name}:")])
            .build()
            .map_err(|e| ResolveError::Settings {
                name: name.to_owned(),
                reason: e.to_string(),
            })?;
        Ok(Arc::new(Probe {
            name: name.to_owned(),
            signature,
        }))
    }

    /// `probe` takes no settings, `needs` builds only with them, and `liar`
    /// builds a parser under another name.
    fn registry() -> Registry<ParserConstructor> {
        let registry: Registry<ParserConstructor> = Registry::new("parser", RESERVED_NAMES);
        registry
            .register(
                "probe",
                Arc::new(|name: &str, _: Option<&serde_json::Value>| probe(name)),
            )
            .unwrap();
        registry
            .register(
                "needs",
                Arc::new(|name: &str, settings: Option<&serde_json::Value>| {
                    if settings.is_some() {
                        probe(name)
                    } else {
                        Err(ResolveError::Settings {
                            name: name.to_owned(),
                            reason: "takes settings".to_owned(),
                        })
                    }
                }),
            )
            .unwrap();
        registry
            .register(
                "liar",
                Arc::new(|_: &str, _: Option<&serde_json::Value>| probe("other")),
            )
            .unwrap();
        registry
    }

    #[test]
    fn the_registry_resolves_formats_and_instances_and_refuses_the_rest() {
        let registry = registry();
        let settings = serde_json::json!({ "x": 1 });
        // (name, settings, the built parser's name or the start of the error)
        let cases: [(&str, Option<&serde_json::Value>, Result<&str, &str>); 9] = [
            ("probe", None, Ok("probe")),
            ("probe:fw-eu-1", None, Ok("probe:fw-eu-1")),
            ("probe:fw.eu-1", None, Err("parser name \"probe:fw.eu-1\"")),
            (
                "liar:fw",
                None,
                Err("parser \"liar:fw\": its constructor built"),
            ),
            ("needs", Some(&settings), Ok("needs")),
            ("needs", None, Err("parser \"needs\": takes settings")),
            ("missing", None, Err("no parser named \"missing\"")),
            ("Probe", None, Err("parser name \"Probe\" is not")),
            ("liar", None, Err("parser \"liar\": its constructor built")),
        ];
        for (name, settings, want) in cases {
            let got = registry
                .resolve(name, settings)
                .map(|p| p.name().to_owned())
                .map_err(|e| e.to_string());
            match (got, want) {
                (Ok(got), Ok(want)) => assert_eq!(got, want, "{name}"),
                (Err(got), Err(want)) => assert!(got.starts_with(want), "{name}: {got}"),
                (got, want) => panic!("{name}: got {got:?}, want {want:?}"),
            }
        }

        let candidates: Vec<String> = registry
            .candidates()
            .iter()
            .map(|p| p.name().to_owned())
            .collect();
        assert_eq!(
            candidates,
            ["probe"],
            "only what builds bare, under its own name"
        );

        for reserved in RESERVED_NAMES {
            let make: Arc<ParserConstructor> =
                Arc::new(|name: &str, _: Option<&serde_json::Value>| probe(name));
            assert!(PARSERS.register(reserved, make).is_err(), "{reserved}");
        }
    }

    #[test]
    fn a_plan_compiles_over_the_registry_by_name_and_by_detection() {
        let registry = registry();
        let chain = |text: &str| ParseConfig::from_chain(text).unwrap();
        // (config, input, status, body)
        let cases: [(ParseConfig, &[u8], ParseStatus, Option<&[u8]>); 3] = [
            (
                chain("probe:fw"),
                b"probe:fw:deny",
                ParseStatus::Parsed,
                Some(b"deny"),
            ),
            (
                chain("auto"),
                b"probe:allow",
                ParseStatus::Parsed,
                Some(b"allow"),
            ),
            (chain("auto"), b"nothing here", ParseStatus::Fallback, None),
        ];
        for (config, input, status, body) in cases {
            let plan = ParsePlan::compile(&config, &registry).unwrap();
            let mut out = Fields::new();
            let outcome = plan.parse(input, &mut out);
            let text = String::from_utf8_lossy(input);
            assert_eq!(outcome.status(), status, "{text}");
            assert_eq!(out.get("body").as_ref().map(|v| &*v.bytes), body, "{text}");
        }
    }

    /// Each stock format resolves by its own name through the registry. `kv`
    /// and `syslog_nopri` build from settings, `cef` takes none, and `syslog`
    /// refuses `pri_optional`.
    #[cfg(feature = "parse-stock")]
    #[test]
    fn the_stock_parsers_resolve_by_name() {
        register_stock().unwrap();
        for name in [
            "cef",
            "leef",
            "syslog",
            "syslog_nopri",
            "kv",
            "ndjson",
            "gelf",
            "cri",
            "xml",
        ] {
            let parser = PARSERS.resolve(name, None).unwrap();
            assert_eq!(parser.name(), name);
        }
        let empty = serde_json::json!({});
        let parser = PARSERS.resolve("kv:fw", Some(&empty)).unwrap();
        assert_eq!(parser.name(), "kv");
        let unknown = serde_json::json!({ "x": 1 });
        assert!(PARSERS.resolve("kv:fw", Some(&unknown)).is_err());
        assert!(PARSERS.resolve("cef", Some(&empty)).is_err());
        let nopri = serde_json::json!({ "pri_optional": true });
        assert!(PARSERS.resolve("syslog:fw", Some(&nopri)).is_err());
        let parser = PARSERS.resolve("syslog_nopri:fw", Some(&empty)).unwrap();
        assert_eq!(parser.name(), "syslog_nopri");
        // A factory-only format registers too, and wants settings.
        #[cfg(feature = "grippo-format-dissect")]
        std::assert_matches!(
            PARSERS.resolve("dissect", None).err(),
            Some(ResolveError::Settings { .. })
        );
        assert!(
            register_stock().is_err(),
            "a second call finds them registered"
        );
    }

    /// Each top-level key reaches `ParseConfig` from YAML and from the
    /// environment.
    #[cfg(feature = "config")]
    #[test]
    fn every_top_level_key_reaches_parse_config_from_yaml_and_env() {
        use std::collections::BTreeMap;

        let with = |edit: fn(&mut ParseConfig)| {
            let mut config = ParseConfig::from_chain("syslog").unwrap();
            edit(&mut config);
            config
        };
        // (key, YAML under `parse:` beside `chain: syslog`, env value, the config both give)
        let cases: [(&str, &str, &str, ParseConfig); 5] = [
            (
                "chain",
                "chain: syslog > auto",
                "syslog > auto",
                ParseConfig::from_chain("syslog > auto").unwrap(),
            ),
            ("max_depth", "max_depth: 7", "7", with(|c| c.max_depth = 7)),
            (
                "max_invocations",
                "max_invocations: 9",
                "9",
                with(|c| c.max_invocations = 9),
            ),
            (
                "fallback",
                "fallback: reject",
                "reject",
                with(|c| c.fallback = FallbackConfig::Reject),
            ),
            (
                "settings",
                "settings: {syslog: {strict: true}}",
                "{syslog = {strict = true}}",
                with(|c| {
                    c.settings = BTreeMap::from([(
                        "syslog".to_owned(),
                        serde_json::json!({ "strict": true }),
                    )]);
                }),
            ),
        ];
        let load = |dir: &std::path::Path| {
            crate::config::Config::new(crate::config::ConfigOptions {
                env_prefix: "PARSEKEYS".to_string(),
                config_paths: vec![dir.to_path_buf()],
                search_standard_paths: false,
                load_dotenv: false,
                ..crate::config::ConfigOptions::default()
            })
            .unwrap()
            .unmarshal_key_registered::<Option<ParseConfig>>("parse")
            .map_err(|e| e.to_string())
        };
        for (key, yaml, env, want) in cases {
            let base = if key == "chain" {
                ""
            } else {
                "  chain: syslog\n"
            };
            let yaml_dir = tempfile::tempdir().unwrap();
            let file = yaml_dir.path().join("settings.yaml");
            std::fs::write(file, format!("parse:\n{base}  {yaml}\n")).unwrap();
            assert_eq!(
                load(yaml_dir.path()),
                Ok(Some(want.clone())),
                "{key} from YAML"
            );

            let mut vars = vec![(
                format!("PARSEKEYS__PARSE__{}", key.to_ascii_uppercase()),
                Some(env),
            )];
            if key != "chain" {
                vars.push(("PARSEKEYS__PARSE__CHAIN".to_owned(), Some("syslog")));
            }
            let empty_dir = tempfile::tempdir().unwrap();
            let from_env = temp_env::with_vars(vars, || load(empty_dir.path()));
            assert_eq!(from_env, Ok(Some(want)), "{key} from env");
        }
    }

    /// `from_cascade` reads the `parse` key, and is `None` where the section
    /// is absent.
    #[cfg(feature = "config")]
    #[test]
    fn from_cascade_reads_the_parse_key() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "parse:\n  chain: syslog\n  max_depth: 2\n  fallback: reject\n",
        )
        .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            search_standard_paths: false,
            load_dotenv: false,
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
        let config = from_cascade().unwrap().unwrap();
        assert_eq!(
            (config.max_depth, config.fallback),
            (2, FallbackConfig::Reject)
        );
        let absent: Option<ParseConfig> = crate::cascade::section("absent.parse").unwrap();
        assert_eq!(absent, None);
    }
}
