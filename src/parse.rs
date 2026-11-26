// Project:   scalo
// File:      src/parse.rs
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
//!     ResolveError,
//! };
//! use scalo::strmatch::{MatcherTier, Signature};
//!
//! /// `tag:<value>` as a `tag` field.
//! struct Tag(Signature);
//!
//! impl Parser for Tag {
//!     fn name(&self) -> &str {
//!         "tag"
//!     }
//!     fn tier(&self) -> MatcherTier {
//!         MatcherTier::Literal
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
//! // `format: auto`, the default, picks `tag` by its signature.
//! let plan = ParsePlan::compile(&scalo::parse::from_cascade()?, &PARSERS)?;
//! let mut out = Fields::new();
//! plan.parse(b"tag:web", &mut plan.source_state(), &mut out);
//! assert_eq!(out.get("tag").map(|v| &*v.bytes), Some(&b"web"[..]));
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

use std::sync::Arc;

pub use grippo::parse::*;

use crate::cascade::CascadeError;
use crate::registry::Registry;

/// Builds the parser config names: `format`, or `format:instance` for one of
/// several configured copies, with the settings config gives it.
///
/// It returns a parser of that name. One that needs settings returns
/// [`ResolveError::Settings`] when given none, and so is never a detection
/// candidate.
pub type ParserConstructor =
    dyn Fn(&str, Option<&serde_json::Value>) -> Result<Arc<dyn Parser>, ResolveError> + Send + Sync;

/// Names config reads as keywords, which no parser can take.
pub const RESERVED_NAMES: &[&str] = &["auto", "raw", "reject"];

/// The parser constructors config can name, keyed by format. Register at
/// startup, before a plan compiles.
pub static PARSERS: Registry<ParserConstructor> = Registry::new("parser", RESERVED_NAMES);

/// The `parse` section of the cascade, or the defaults when it is absent. A
/// source with a section of its own reads it with [`crate::cascade::section`].
///
/// # Errors
///
/// [`CascadeError`] when the section is present but does not deserialise.
pub fn from_cascade() -> Result<ParseConfig, CascadeError> {
    crate::cascade::section("parse")
}

#[cfg(feature = "transport")]
impl crate::transport::FromCascade for ParseConfig {}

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
        if parser.name() != name {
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

    use crate::strmatch::{MatcherTier, Signature};

    /// Writes the input after `<name>:` as `body`.
    struct Probe {
        name: String,
        signature: Signature,
    }

    impl Parser for Probe {
        fn name(&self) -> &str {
            &self.name
        }
        fn tier(&self) -> MatcherTier {
            MatcherTier::Literal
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
        let cases: [(&str, Option<&serde_json::Value>, Result<&str, &str>); 7] = [
            ("probe", None, Ok("probe")),
            ("probe:fw.eu-1", None, Ok("probe:fw.eu-1")),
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
        let named = ParseConfig {
            format: FormatChoice::Named(vec!["probe:fw".to_owned()]),
            ..ParseConfig::default()
        };
        // (config, input, status, body)
        let cases: [(ParseConfig, &[u8], Status, Option<&[u8]>); 3] = [
            (named, b"probe:fw:deny", Status::Parsed, Some(b"deny")),
            (
                ParseConfig::default(),
                b"probe:allow",
                Status::Parsed,
                Some(b"allow"),
            ),
            (
                ParseConfig::default(),
                b"nothing here",
                Status::Fallback,
                None,
            ),
        ];
        for (config, input, status, body) in cases {
            let plan = ParsePlan::compile(&config, &registry).unwrap();
            let mut out = Fields::new();
            let outcome = plan.parse(input, &mut plan.source_state(), &mut out);
            let text = String::from_utf8_lossy(input);
            assert_eq!(outcome.status, status, "{text}");
            assert_eq!(out.get("body").map(|v| &*v.bytes), body, "{text}");
        }
    }

    /// Each top-level key reaches `ParseConfig` from YAML and from the
    /// environment.
    #[cfg(feature = "config")]
    #[test]
    fn every_top_level_key_reaches_parse_config_from_yaml_and_env() {
        use std::collections::BTreeMap;

        let named = |name: &str| FormatChoice::Named(vec![name.to_owned()]);
        // (key, YAML under `parse:`, env value, the config both give)
        let cases: [(&str, &str, &str, ParseConfig); 7] = [
            (
                "format",
                "format: syslog",
                "syslog",
                ParseConfig {
                    format: named("syslog"),
                    ..ParseConfig::default()
                },
            ),
            (
                "max_depth",
                "max_depth: 7",
                "7",
                ParseConfig {
                    max_depth: 7,
                    ..ParseConfig::default()
                },
            ),
            (
                "layers",
                "layers: [{format: syslog, prefix: \"sys.\"}]",
                "[{format = \"syslog\", prefix = \"sys.\"}]",
                ParseConfig {
                    layers: vec![LayerConfig {
                        format: named("syslog"),
                        prefix: Some("sys.".to_owned()),
                        settings: BTreeMap::new(),
                    }],
                    ..ParseConfig::default()
                },
            ),
            (
                "fields",
                "fields: [{field: message, format: kv}]",
                "[{field = \"message\", format = \"kv\"}]",
                ParseConfig {
                    fields: vec![FieldLayerConfig {
                        field: "message".to_owned(),
                        format: named("kv"),
                        prefix: None,
                        settings: BTreeMap::new(),
                    }],
                    ..ParseConfig::default()
                },
            ),
            (
                "fallback",
                "fallback: reject",
                "reject",
                ParseConfig {
                    fallback: FallbackConfig::Reject,
                    ..ParseConfig::default()
                },
            ),
            (
                "identify",
                "identify: true",
                "true",
                ParseConfig {
                    identify: IdentifyConfig {
                        enabled: true,
                        ..IdentifyConfig::default()
                    },
                    ..ParseConfig::default()
                },
            ),
            (
                "syslog",
                "syslog: {strict: true}",
                "{strict = true}",
                ParseConfig {
                    settings: BTreeMap::from([(
                        "syslog".to_owned(),
                        serde_json::json!({ "strict": true }),
                    )]),
                    ..ParseConfig::default()
                },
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
            .unmarshal_key_registered::<ParseConfig>("parse")
            .map_err(|e| e.to_string())
        };
        for (key, yaml, env, want) in cases {
            let yaml_dir = tempfile::tempdir().unwrap();
            let file = yaml_dir.path().join("settings.yaml");
            std::fs::write(file, format!("parse:\n  {yaml}\n")).unwrap();
            assert_eq!(load(yaml_dir.path()), Ok(want.clone()), "{key} from YAML");

            let empty_dir = tempfile::tempdir().unwrap();
            let var = format!("PARSEKEYS__PARSE__{}", key.to_ascii_uppercase());
            let from_env = temp_env::with_var(&var, Some(env), || load(empty_dir.path()));
            assert_eq!(from_env, Ok(want), "{key} from env");
        }
    }

    /// `from_cascade` reads the `parse` key, and the defaults stand where the
    /// section is absent.
    #[cfg(feature = "config")]
    #[test]
    fn from_cascade_reads_the_parse_key() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "parse:\n  max_depth: 2\n  fallback: reject\n",
        )
        .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            search_standard_paths: false,
            load_dotenv: false,
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();
        let config = from_cascade().unwrap();
        assert_eq!(
            (config.max_depth, config.fallback),
            (2, FallbackConfig::Reject)
        );
        let absent: ParseConfig = crate::cascade::section("absent.parse").unwrap();
        assert_eq!(absent, ParseConfig::default());
    }
}
