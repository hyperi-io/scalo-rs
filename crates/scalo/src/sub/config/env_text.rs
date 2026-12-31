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
//! the variable's text instead.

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
                figment.merge(EnvValue {
                    metadata: metadata.clone(),
                    value: figment::util::nest(&key, value),
                })
            })
    }

    /// Deserialise `T` from `figment`, at `key` or the root.
    ///
    /// A field that refuses the value an env var was parsed into gets the
    /// variable's text, less the surrounding whitespace figment trims from
    /// every string. Where the text is refused too, the error is the one the
    /// parsed value raised.
    pub(super) fn extract<T: DeserializeOwned>(
        &self,
        figment: &Figment,
        key: Option<&str>,
    ) -> Result<T, Error> {
        let mut figment = Cow::Borrowed(figment);
        // The path last given its text, and the error its parsed value raised.
        let mut retried: Option<(String, Error)> = None;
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
            let Some(text) = self.text_for(&path, &err) else {
                return Err(err);
            };
            figment = Cow::Owned(figment.into_owned().merge(Serialized::default(&path, text)));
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

/// One env value, in the profile and with the metadata its layer has.
struct EnvValue {
    metadata: Metadata,
    value: Value,
}

impl Provider for EnvValue {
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
/// path inside the key.
fn error_path(key: Option<&str>, err: &Error) -> String {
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
    let parts: Vec<&str> = outer
        .iter()
        .copied()
        .chain(inner.iter().map(String::as_str))
        .collect();
    parts.join(".")
}

#[cfg(test)]
mod tests {
    use super::*;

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
