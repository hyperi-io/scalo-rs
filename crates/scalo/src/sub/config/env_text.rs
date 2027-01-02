// Project:   scalo
// File:      crates/scalo/src/sub/config/env_text.rs
// Purpose:   Env layers that keep each variable's text for fields that refuse its parsed value
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The cascade's env layers, with the text each variable was set to.
//!
//! figment parses an env value before any field sees it, so `0123` reaches a
//! `String` field as the integer 123, which the field refuses.
//! [`EnvText::extract`] gives a field that refuses an env var's parsed value
//! the variable's text instead, and one that refuses the text of a quoted YAML
//! number or boolean gets the number or boolean.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt::{self, Write as _};

use figment::error::{Actual, Kind};
use figment::providers::{Env, Serialized};
use figment::value::{Dict, Map, Value};
use figment::{Error, Figment, Metadata, Profile, Provider};
use serde::de::DeserializeOwned;

/// The env layers merged into a figment, and the text each variable set.
#[derive(Default)]
pub(super) struct EnvText {
    /// Each variable's text, by the key path it sets. A later layer's text
    /// replaces an earlier one's, as its value does.
    text: HashMap<String, String>,
    /// Each env layer's metadata name, which an error carries when the value
    /// it names came from that layer.
    layers: Vec<Cow<'static, str>>,
}

impl fmt::Debug for EnvText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The text holds secrets, so only the key paths are shown.
        f.debug_struct("EnvText")
            .field("keys", &self.text.keys().collect::<Vec<&String>>())
            .field("layers", &self.layers)
            .finish()
    }
}

impl EnvText {
    /// Merge `env` onto `figment`, keeping each variable's text.
    pub(super) fn merge(&mut self, figment: Figment, env: Env) -> Figment {
        self.layers.push(env.metadata().name);
        self.text.extend(
            env.iter()
                .map(|(key, text)| (key.as_str().to_owned(), text)),
        );
        let misread: Vec<(String, Value)> = env
            .iter()
            .filter_map(|(key, text)| Some((key.as_str().to_owned(), read_apart(&text)?)))
            .collect();
        let skip: Vec<String> = misread.iter().map(|(key, _)| key.clone()).collect();
        let metadata = env.metadata();
        // figment trims and lowercases a key after its filters run.
        let is_misread = move |key: &str| skip.iter().any(|s| key.trim().eq_ignore_ascii_case(s));
        let env = env.filter(move |key| !is_misread(key.as_str()));
        misread
            .into_iter()
            .fold(figment.merge(env), |figment, (key, value)| {
                figment.merge(LayerValue {
                    metadata: metadata.clone(),
                    value: figment::util::nest(&key, value),
                })
            })
    }

    /// Deserialise `T` from `figment`, at `key` or the root.
    ///
    /// A field that refuses the value an env var was parsed into gets the
    /// variable's text, less the surrounding whitespace figment trims from
    /// every string, and one that refuses a YAML file's quoted number or boolean
    /// gets it unquoted. Where that is refused too, the error is the first one.
    pub(super) fn extract<T: DeserializeOwned>(
        &self,
        figment: &Figment,
        key: Option<&str>,
    ) -> Result<T, Error> {
        let mut figment = Cow::Borrowed(figment);
        // The path last retried, and the error its first value raised.
        let mut retried: Option<(Vec<String>, Error)> = None;
        loop {
            let read = match key {
                Some(key) => figment.extract_inner(key),
                None => figment.extract(),
            };
            let err = match read {
                Ok(value) => return Ok(value),
                Err(err) => err,
            };
            let path = error_path(key, &err);
            if let Some((last, parsed)) = retried.take()
                && last == path
            {
                return Err(parsed);
            }
            let dotted = path.join(".");
            figment = Cow::Owned(if let Some(text) = self.text_for(&dotted, &err) {
                figment
                    .into_owned()
                    .merge(Serialized::default(&dotted, text))
            } else if let Some(layer) = unquoted(&figment, &path, &err) {
                figment.into_owned().merge(layer)
            } else {
                return Err(err);
            });
            retried = Some((path, err));
        }
    }

    /// The text to retry `path` with, when `err` is a field refusing the
    /// value an env layer parsed there.
    fn text_for(&self, path: &str, err: &Error) -> Option<&str> {
        let Kind::InvalidType(actual, _) = &err.kind else {
            return None;
        };
        let from_env = err
            .metadata
            .as_ref()
            .is_some_and(|md| self.layers.contains(&md.name));
        if !from_env || matches!(actual, Actual::Str(_)) {
            return None;
        }
        self.text
            .get(path)
            .map(|text| text.trim_matches(|c: char| c.is_ascii_whitespace()))
    }
}

/// The layer to retry `path` with, when `err` is a field refusing the text a YAML
/// file has there, which quotes a number or boolean.
fn unquoted(figment: &Figment, path: &[String], err: &Error) -> Option<LayerValue> {
    let Kind::InvalidType(Actual::Str(text), _) = &err.kind else {
        return None;
    };
    let metadata = err.metadata.clone()?;
    if metadata.name != super::yaml_file::NAME {
        return None;
    }
    let value = crate::yaml::unquoted(text)?;
    // An empty path is the whole config.
    let mut config = figment.find_value("").ok()?;
    let held = value_at(&mut config, path)?;
    // serde names the section for a key it read through `#[serde(flatten)]`.
    if held.as_str() != Some(text.as_str()) {
        return None;
    }
    *held = value;
    // A merge replaces a list whole, so a value in one goes in with the rest of it.
    let (mut layer, mut depth) = (&config, 0);
    while let (Value::Dict(_, dict), Some(key)) = (layer, path.get(depth)) {
        layer = dict.get(key)?;
        depth += 1;
    }
    let keys = path[..depth].iter().rev();
    let value = keys.fold(layer.clone(), |value, key| {
        Value::from(Dict::from([(key.clone(), value)]))
    });
    Some(LayerValue { metadata, value })
}

/// The value at `path` in `value`, a list's items by their number.
fn value_at<'a>(value: &'a mut Value, path: &[String]) -> Option<&'a mut Value> {
    path.iter().try_fold(value, |value, part| match value {
        Value::Dict(_, dict) => dict.get_mut(part),
        Value::Array(_, items) => items.get_mut(part.parse::<usize>().ok()?),
        _ => None,
    })
}

/// One value, in the profile and with the metadata its layer has.
pub(super) struct LayerValue {
    metadata: Metadata,
    value: Value,
}

impl LayerValue {
    /// `value` as a YAML file's.
    pub(super) fn yaml(value: Value) -> Self {
        Self {
            metadata: Metadata::named(super::yaml_file::NAME),
            value,
        }
    }
}

impl Provider for LayerValue {
    fn metadata(&self) -> Metadata {
        self.metadata.clone()
    }

    fn data(&self) -> Result<Map<Profile, Dict>, Error> {
        let dict = self.value.clone().into_dict().unwrap_or_default();
        Ok(Map::from([(Profile::Default, dict)]))
    }
}

/// The deepest array and table nesting an env value is parsed with, as
/// serde_json allows.
const MAX_NESTING: usize = 128;

/// A text with more than [`MAX_NESTING`] arrays and tables open at once.
struct TooDeep;

/// The value figment reads `text` as, for any text.
pub(super) fn parse(text: &str) -> Value {
    read_apart(text).unwrap_or_else(|| parsed(text))
}

fn parsed(text: &str) -> Value {
    let Ok(value) = text.parse();
    value
}

/// The value of a `text` that figment 0.10.19 would cut, panic on or overflow
/// the stack with, and `None` for any other.
fn read_apart(text: &str) -> Option<Value> {
    let opens = text.bytes().filter(|b| matches!(b, b'[' | b'{')).count();
    if opens <= MAX_NESTING && (text.is_ascii() || !text.contains('\\')) {
        return None;
    }
    let Ok(ascii) = ascii_quotes(text) else {
        return Some(Value::from(text));
    };
    let ascii = ascii?;
    Some(match parsed(&ascii) {
        // figment has fewer escapes than JSON. Else it is the text as set.
        Value::String(_, same) if same == ascii => {
            Value::from(serde_json::from_str(text).unwrap_or_else(|_| text.to_owned()))
        }
        value => value,
    })
}

/// `text` with each non-ASCII char in quotes as its escape, when one of them has
/// a backslash behind it in the same quotes. figment slices those quotes by a
/// char count.
fn ascii_quotes(text: &str) -> Result<Option<String>, TooDeep> {
    let mut out = String::with_capacity(text.len());
    let (mut is_quoted, mut is_wide, mut is_misread) = (false, false, false);
    // A quote opens a string only where a key or a value starts.
    let (mut is_start, mut is_key, mut open) = (true, false, Vec::new());
    let mut chars = text.chars();
    while let Some(c) = chars.next() {
        if !is_quoted {
            match c {
                '"' if is_start => (is_quoted, is_wide, is_start) = (true, false, false),
                // One char in single quotes is a value, a bracket included.
                '\'' if is_start => {
                    out.push(c);
                    out.extend(chars.by_ref().take(2));
                    is_start = false;
                    continue;
                }
                '[' | '{' if is_start => {
                    open.push(c);
                    if open.len() > MAX_NESTING {
                        return Err(TooDeep);
                    }
                    is_key = c == '{';
                }
                ',' => (is_start, is_key) = (true, open.last() == Some(&'{')),
                '=' if is_key => (is_start, is_key) = (true, false),
                ']' | '}' => {
                    open.pop();
                    (is_start, is_key) = (false, false);
                }
                c if c.is_ascii_whitespace() => {}
                _ => is_start = false,
            }
            out.push(c);
            continue;
        }
        match c {
            '\\' => {
                is_misread |= is_wide;
                out.push(c);
                out.extend(chars.next());
            }
            '"' => {
                is_quoted = false;
                out.push(c);
            }
            c if c.is_ascii() => out.push(c),
            c => {
                is_wide = true;
                let _ = write!(out, "\\U{:08X}", u32::from(c));
            }
        }
    }
    Ok(is_misread.then_some(out))
}

/// The key path, from the root, of the value `err` names.
///
/// figment's `extract_inner` appends its key to the error's path after the
/// path inside the key. A map's key can have a dot in it, so the parts stay apart.
fn error_path(key: Option<&str>, err: &Error) -> Vec<String> {
    let outer: Vec<&str> =
        key.map_or_default(|key| key.split('.').filter(|part| !part.is_empty()).collect());
    let inner = err
        .path
        .len()
        .checked_sub(outer.len())
        .filter(|&at| {
            err.path[at..]
                .iter()
                .map(String::as_str)
                .eq(outer.iter().copied())
        })
        .map_or(&err.path[..], |at| &err.path[..at]);
    let outer = outer.into_iter().map(str::to_owned);
    outer.chain(inner.iter().cloned()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::yaml_file::YamlFile;
    use crate::yaml::{self, Profile as Yaml};

    #[derive(Debug, Default, PartialEq, serde::Deserialize)]
    #[serde(default)]
    struct Quoted {
        on: bool,
        port: u16,
        below: i64,
        most: u64,
        ratio: f64,
        maybe: Option<u32>,
        ports: Vec<u16>,
        text: String,
        servers: Vec<Server>,
        limits: HashMap<String, u16>,
        grid: Vec<HashMap<String, Vec<u16>>>,
    }

    #[derive(Debug, Default, PartialEq, serde::Deserialize)]
    #[serde(default)]
    struct Server {
        port: u16,
        tls: bool,
        name: String,
    }

    /// A named file is read into the app's type and a searched one through the
    /// cascade, and both take a quoted number or boolean.
    #[test]
    fn a_quoted_scalar_reads_the_same_on_both_paths() {
        let servers = r#"{on: "true", port: "8", servers: [{name: a}, {name: "1", port: "9", tls: "true"}, {port: "10"}]}"#;
        let plain_servers = "{on: true, port: 8, servers: [{name: a}, {name: '1', port: 9, tls: true}, {port: 10}]}";
        for (quoted, plain) in [
            (r#"port: "8080""#, Some("port: 8080")),
            ("port: '8080'", Some("port: 8080")),
            ("port: |-\n  8080", Some("port: 8080")),
            (r#"on: "true""#, Some("on: true")),
            (r#"below: "-5""#, Some("below: -5")),
            (
                r#"most: "18446744073709551615""#,
                Some("most: 18446744073709551615"),
            ),
            (r#"ratio: "0.5""#, Some("ratio: 0.5")),
            (r#"ratio: "2""#, Some("ratio: 2.0")),
            (r#"maybe: "7""#, Some("maybe: 7")),
            (r#"ports: ["1", 2, "3"]"#, Some("ports: [1, 2, 3]")),
            (r#"text: "8080""#, Some("text: '8080'")),
            (servers, Some(plain_servers)),
            (
                r#"limits: {"events.land": "5", events: "6"}"#,
                Some("limits: {events.land: 5, events: 6}"),
            ),
            (
                r#"grid: [{a: [1]}, {"b.c": [2, "3"], d: ["4"]}]"#,
                Some("grid: [{a: [1]}, {b.c: [2, 3], d: [4]}]"),
            ),
            (r#"on: "yes""#, None),
            (r#"on: "1""#, None),
            (r#"port: "true""#, None),
            (r#"port: "70000""#, None),
            (r#"port: "-1""#, None),
            (r#"port: "8080 # http""#, None),
            (r#"port: """#, None),
            (r#"ports: "8080""#, None),
        ] {
            let typed = yaml::from_str::<Quoted>(quoted, "named.yaml", Yaml::Config);
            let layer = Figment::from(YamlFile::text("searched.yaml", quoted));
            let cascade = EnvText::default().extract::<Quoted>(&layer, None);
            let want =
                plain.map(|plain| yaml::from_str(plain, "plain.yaml", Yaml::Config).unwrap());
            if want.is_none() {
                let error = cascade.as_ref().unwrap_err();
                let from = error.metadata.as_ref().and_then(|md| md.source.as_ref());
                assert_eq!(from.unwrap().custom(), Some("searched.yaml"), "{quoted}");
            }
            assert_eq!(typed.ok(), want, "{quoted}: a named file");
            assert_eq!(cascade.ok(), want, "{quoted}: the cascade");
        }
    }

    /// The error for a flattened key names its section, which here could be a boolean.
    #[test]
    fn a_quoted_value_never_replaces_the_section_it_is_in() {
        use serde::Deserialize;

        #[derive(Deserialize)]
        struct Flat {
            #[serde(rename = "durable")]
            _durable: bool,
        }
        #[derive(Deserialize)]
        struct Section {
            #[serde(flatten)]
            _flat: Flat,
        }
        struct Output;
        impl<'de> Deserialize<'de> for Output {
            fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Self, D::Error> {
                struct Either;
                impl<'de> serde::de::Visitor<'de> for Either {
                    type Value = Output;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("a boolean or a section")
                    }
                    fn visit_bool<E>(self, _: bool) -> Result<Output, E> {
                        Ok(Output)
                    }
                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        map: A,
                    ) -> Result<Output, A::Error> {
                        let map = serde::de::value::MapAccessDeserializer::new(map);
                        Section::deserialize(map).map(|_| Output)
                    }
                }
                from.deserialize_any(Either)
            }
        }
        for (file, is_read) in [
            ("output: {durable: false}", true),
            ("output: {durable: \"false\"}", false),
            ("output: \"false\"", true),
        ] {
            let layer = Figment::from(YamlFile::text("a.yaml", file));
            let read = EnvText::default().extract::<Output>(&layer, Some("output"));
            assert_eq!(read.is_ok(), is_read, "{file}");
        }
    }

    /// The texts a number or boolean field takes in quotes.
    #[test]
    fn a_quoted_scalar_is_read_by_one_set_of_rules() {
        fn check<T: DeserializeOwned + PartialEq + fmt::Debug>(rows: &[(&str, Option<T>)]) {
            let mut wrong = Vec::new();
            for (text, want) in rows {
                let file = format!("value: {}\n", serde_json::to_string(text).unwrap());
                let typed = yaml::from_str::<HashMap<String, T>>(&file, "a.yaml", Yaml::Config);
                let typed = typed.ok().and_then(|mut read| read.remove("value"));
                let layer = Figment::from(YamlFile::text("a.yaml", &file));
                let cascade = EnvText::default().extract::<T>(&layer, Some("value")).ok();
                if typed != *want || cascade != *want {
                    wrong.push((text, want, typed, cascade));
                }
            }
            assert!(
                wrong.is_empty(),
                "text, wanted, a named file, the cascade: {wrong:#?}"
            );
        }
        check::<bool>(&[
            ("true", Some(true)),
            ("True", Some(true)),
            ("TRUE", Some(true)),
            ("false", Some(false)),
            ("False", Some(false)),
            ("FALSE", Some(false)),
            (" true ", Some(true)),
            ("tRue", None),
            ("yes", None),
            ("no", None),
            ("on", None),
            ("off", None),
            ("y", None),
            ("t", None),
            ("1", None),
            ("0", None),
            ("", None),
            ("null", None),
        ]);
        check::<i64>(&[
            ("8080", Some(8080)),
            ("-5", Some(-5)),
            ("+5", Some(5)),
            ("0", Some(0)),
            ("-0", Some(0)),
            (" 8080 ", Some(8080)),
            ("\n8080\n", Some(8080)),
            ("1_000", Some(1000)),
            ("0x1F", Some(31)),
            ("0o17", Some(15)),
            ("0b101", Some(5)),
            ("0123", None),
            ("007", None),
            ("1e3", None),
            ("1.0", None),
            ("1,000", None),
            ("8080 # http", None),
            ("8 080", None),
            ("true", None),
            ("", None),
            ("null", None),
            ("9223372036854775807", Some(i64::MAX)),
            ("9223372036854775808", None),
        ]);
        check::<f64>(&[
            ("0.5", Some(0.5)),
            ("-0.5", Some(-0.5)),
            (".5", Some(0.5)),
            ("5.", Some(5.0)),
            ("2", Some(2.0)),
            ("1e3", Some(1000.0)),
            ("1E3", Some(1000.0)),
            ("1.5e-3", Some(0.0015)),
            (" 0.5 ", Some(0.5)),
            ("1_000.5", None),
            ("0123", Some(123.0)),
            ("0x1F", Some(31.0)),
            ("0,5", None),
            ("50%", None),
            ("true", None),
            ("", None),
            ("null", None),
            ("inf", None),
            ("nan", None),
            ("1e999", None),
        ]);
    }

    /// One a layer over the file sets is that layer's, and text from any other
    /// layer stays text.
    #[test]
    fn a_quoted_scalar_keeps_to_its_file() {
        let file = || Figment::from(YamlFile::text("a.yaml", "port: \"8080\"\nmost: \"5\"\n"));
        let read = |figment| EnvText::default().extract::<Quoted>(&figment, None);
        let over = read(file().merge(Serialized::default("port", 9))).unwrap();
        assert_eq!((over.port, over.most), (9, 5));
        assert!(read(file().merge(Serialized::default("port", "9"))).is_err());
        let one = EnvText::default().extract::<u16>(&file(), Some("port"));
        assert_eq!(one.unwrap(), 8080);
    }

    /// `value` with each `~` in it as an e with an acute accent.
    fn widened(value: Value) -> Value {
        let wide = |text: String| text.replace('~', "é");
        match value {
            Value::String(tag, text) => Value::String(tag, wide(text)),
            Value::Char(tag, '~') => Value::Char(tag, 'é'),
            Value::Array(tag, items) => Value::Array(tag, items.into_iter().map(widened).collect()),
            Value::Dict(tag, dict) => {
                let pairs = dict.into_iter().map(|(k, v)| (wide(k), widened(v)));
                Value::Dict(tag, pairs.collect())
            }
            other => other,
        }
    }

    /// A text reads as figment reads it with `~` in place of each non-ASCII char,
    /// which it slices rightly and refuses in a bare key too: every text of up to 5
    /// of these chars, and some longer ones.
    #[test]
    fn a_text_reads_the_same_with_non_ascii_in_it() {
        let check = |ascii: &str| {
            let text = ascii.replace('~', "é");
            assert_eq!(parse(&text), widened(parsed(ascii)), "{text}");
        };
        let mut texts = vec![String::new()];
        for _ in 0..5 {
            let longer = |text: &String| -> Vec<String> {
                let chars = ['"', '\\', '~', 'n', '[', ']', ',', '\'', '{', '}', '='];
                chars.iter().map(|c| format!("{text}{c}")).collect()
            };
            texts = texts.iter().flat_map(longer).collect();
            for text in &texts {
                check(text);
            }
        }
        for ascii in [
            r#"  "~\n"  "#,
            r#"["~\n", "~~\\", 3]"#,
            r#"{"~"="~\n"}"#,
            r#"{a="~\n", "~\t"=[{b="n~\"~"}]}"#,
            r#"["a\"~\n", x"~\n", x="~\n"]"#,
            r#"{a=x="~\n"}"#,
            r#""~\u00e9\q""#,
            r#""~\U0001F600""#,
            r#"{a='}', b="~\n"}"#,
            r#"[{a=']', b='"', c="~\n"}]"#,
            r#"{a='~', b="~\n", c=['[']}"#,
        ] {
            check(ascii);
        }
    }

    /// A value nested past the limit is its text, whatever its quotes hold, and
    /// a bracket in quotes is no nesting.
    #[test]
    fn only_brackets_outside_quotes_are_nesting() {
        for level in ["[", r#"["]","#, "[']',", r#"{"}"=1,a="#, r#"["\"]","#] {
            let deep = level.repeat(20_000);
            assert_eq!(parse(&deep), Value::from(deep.as_str()), "{level}");
        }
        let brackets = "[".repeat(2 * MAX_NESTING);
        let quoted = format!(r#"["{brackets}", '{{']"#);
        let read = parse(&quoted).into_array().unwrap();
        assert_eq!(read, [Value::from(brackets), Value::from('{')]);
        let nested = format!("{}{}", "[".repeat(MAX_NESTING), "]".repeat(MAX_NESTING));
        assert!(parse(&nested).into_array().is_some(), "at the limit");
    }

    /// A value read apart from its layer stays below what is merged later, and
    /// an error on it names the layer.
    #[test]
    fn a_value_read_apart_is_its_layers() {
        let deep = "[".repeat(MAX_NESTING + 1);
        for (var, text) in [
            ("ENVTEXT_NAME", r#""é\n""#),
            ("ENVTEXT_NAME", &deep),
            ("ENVTEXT_ NAME ", r#""é\n""#),
        ] {
            temp_env::with_var(var, Some(text), || {
                let mut env_text = EnvText::default();
                let figment = env_text.merge(Figment::new(), Env::prefixed("ENVTEXT_"));
                let from = figment.find_metadata("name").map(|md| md.name.clone());
                assert_eq!(from.as_deref(), Some("`ENVTEXT_` environment variable(s)"));
                let figment = figment.merge(Serialized::default("name", "later"));
                assert_eq!(figment.extract_inner::<String>("name").unwrap(), "later");
            });
        }
    }
}
