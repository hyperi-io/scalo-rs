// Project:   scalo
// File:      crates/scalo/src/sub/config/app_defaults.rs
// Purpose:   Lay a config source over the values an app gives as its defaults
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Lays a config source over [`Normalize::defaults`](super::flat_env::Normalize::defaults).

use std::cell::RefCell;
use std::collections::BTreeSet;

use figment::error::Kind;
use figment::providers::Serialized;
use figment::value::{Dict, Value};
use figment::{Error, Figment};
use serde::de::value::MapDeserializer;
use serde::de::{DeserializeOwned, Deserializer, IntoDeserializer, Visitor};
use serde::{Serialize, forward_to_deserialize_any};
use serde_json::Value as Json;

use super::env_text::{EnvText, LayerValue};

/// `defaults` with every key `source` sets laid over it, nested keys included.
///
/// `read` is `source` read into `T`. Its values are used, so `0123` in a
/// `String` field keeps its text. A key set to null keeps the default where
/// `T` reads null as a section, with a `deserialize_with` of its own.
pub(super) fn over<T>(defaults: &T, source: &Dict, read: &T) -> Result<T, Error>
where
    T: DeserializeOwned + Serialize,
{
    // Secrets serialise as the mask outside an expose window.
    crate::sensitive::expose_during(|| {
        let read = dict_of(read)?;
        let defaults = dict_of(defaults)?;
        let mut merged = defaults.clone();
        // `read` leaves out an enum its `skip_serializing_if` skips.
        let mut whole = taken_whole::<T>(&read)?;
        whole.append(&mut taken_whole::<T>(&defaults)?);
        let layer = Layer {
            whole,
            // `read` leaves out a field its `skip_serializing_if` skips.
            alias_of: &|path, key| {
                alias_of::<T>(&read, path, key).or_else(|| alias_of::<T>(&defaults, path, key))
            },
        };
        layer.lay(&mut merged, source, &read, &[]);
        Figment::from(Serialized::defaults(&merged))
            .extract()
            .or_else(|error| {
                // A field `read` leaves out has the file's text, which can quote a number.
                // `dict_of` drops the tags of the figment the text came from.
                let merged = Figment::from(LayerValue::yaml(dict_of(&merged)?.into()));
                let retried = EnvText::default().extract(&merged, None);
                retried.map_err(|_| error)
            })
    })
}

struct Layer<'a> {
    /// The sections to take from the source whole: an enum's, where the
    /// default of another variant would mix with it.
    whole: BTreeSet<Vec<String>>,
    /// The field a source key is an alias of, in the section at a path.
    alias_of: &'a dyn Fn(&[String], &str) -> Option<String>,
}

impl Layer<'_> {
    fn lay(&self, base: &mut Dict, source: &Dict, read: &Dict, path: &[String]) {
        for (key, value) in source {
            let field = if read.contains_key(key) {
                key.clone()
            } else {
                (self.alias_of)(path, key).unwrap_or_else(|| key.clone())
            };
            let path = [path, std::slice::from_ref(&field)].concat();
            match (base.get_mut(&field), value, read.get(&field)) {
                (
                    Some(Value::Dict(_, base)),
                    Value::Dict(_, source),
                    Some(Value::Dict(_, read)),
                ) if !self.whole.contains(&path) => self.lay(base, source, read, &path),
                (Some(Value::Dict(..)), Value::Empty(..), Some(Value::Dict(..))) => {}
                // A `skip_serializing_if` leaves out a section read as its default.
                (Some(Value::Dict(_, base)), Value::Dict(_, source), None)
                    if !self.whole.contains(&path) =>
                {
                    self.lay(base, source, &Dict::new(), &path);
                }
                (_, _, typed) => {
                    base.insert(field, typed.unwrap_or(value).clone());
                }
            }
        }
    }
}

/// Whether `key` is an alias of `field` in `config`'s section at `path`: serde then
/// reports `field` as set twice with both there.
fn is_alias<T: DeserializeOwned>(config: &Dict, path: &[String], field: &str, key: &str) -> bool {
    let mut both = config.clone();
    let Some(section) = at_mut(&mut both, path) else {
        return false;
    };
    let Some(value) = section.get(field).cloned() else {
        return false;
    };
    section.insert(key.to_string(), value);
    let read = Figment::from(Serialized::defaults(&both)).extract::<T>();
    read.is_err_and(|error| matches!(error.kind, Kind::DuplicateField(name) if name == field))
}

/// The field `key` is an alias of in `config`'s section at `path`.
fn alias_of<T: DeserializeOwned>(config: &Dict, path: &[String], key: &str) -> Option<String> {
    let mut fields = at(config, path)?.keys();
    fields
        .find(|field| is_alias::<T>(config, path, field, key))
        .cloned()
}

/// Move `field`'s value in `config`'s section at `path` to the alias of it that
/// `merged` also has there. False when it has none.
pub(super) fn put_under_alias<T: DeserializeOwned>(
    config: &mut Dict,
    merged: &Dict,
    path: &[String],
    field: &str,
) -> bool {
    let (Some(section), Some(ours)) = (at(merged, path), at(config, path)) else {
        return false;
    };
    let mut others = section.keys().filter(|key| !ours.contains_key(*key));
    let Some(alias) = others
        .find(|key| is_alias::<T>(config, path, field, key))
        .cloned()
    else {
        return false;
    };
    let Some(ours) = at_mut(config, path) else {
        return false;
    };
    let value = ours.remove(field);
    value.is_some_and(|value| ours.insert(alias, value).is_none())
}

/// Each section of `read` that `T` reads as neither a struct nor a map.
fn taken_whole<T: DeserializeOwned>(read: &Dict) -> Result<BTreeSet<Vec<String>>, Error> {
    let whole = RefCell::new(BTreeSet::new());
    let probe = Probe {
        value: serde_json::to_value(read).map_err(|e| Error::from(e.to_string()))?,
        path: Vec::new(),
        container: "",
        whole: &whole,
    };
    // The parser's error can quote a value, so it is not passed on.
    T::deserialize(probe).map_err(|_| {
        Error::from(
            "`Normalize::defaults` needs a config type that reads back what it serialises"
                .to_string(),
        )
    })?;
    Ok(whole.into_inner())
}

/// Reads as `value` does, noting in `whole` each map not read as a struct or a
/// map.
struct Probe<'a> {
    value: Json,
    path: Vec<String>,
    /// The type of the struct this value is a field of.
    container: &'static str,
    whole: &'a RefCell<BTreeSet<Vec<String>>>,
}

impl Probe<'_> {
    fn note(&self) {
        if self.value.is_object() {
            self.whole.borrow_mut().insert(self.path.clone());
        }
    }

    fn sections<'de, V: Visitor<'de>>(
        self,
        container: &'static str,
        visitor: V,
    ) -> Result<V::Value, serde_json::Error> {
        let Json::Object(section) = self.value else {
            return self.value.deserialize_map(visitor);
        };
        let entries = section.into_iter().map(|(key, value)| {
            let probe = Probe {
                value,
                path: [self.path.as_slice(), std::slice::from_ref(&key)].concat(),
                container,
                whole: self.whole,
            };
            (key, probe)
        });
        visitor.visit_map(MapDeserializer::new(entries))
    }
}

impl IntoDeserializer<'_, serde_json::Error> for Probe<'_> {
    type Deserializer = Self;

    fn into_deserializer(self) -> Self {
        self
    }
}

impl<'de> Deserializer<'de> for Probe<'_> {
    type Error = serde_json::Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.note();
        self.value.deserialize_any(visitor)
    }

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        name: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.note();
        // With `tag` and `content`, an enum is read as a struct of its own name
        // and then its tag as an enum of that name.
        if name == self.container
            && let Some((_, section)) = self.path.split_last()
        {
            self.whole.borrow_mut().insert(section.to_vec());
        }
        self.value.deserialize_enum(name, variants, visitor)
    }

    fn deserialize_map<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        self.sections("", visitor)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        _: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        self.sections(name, visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Self::Error> {
        if self.value.is_null() {
            visitor.visit_none()
        } else {
            visitor.visit_some(self)
        }
    }

    fn deserialize_newtype_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_newtype_struct(self)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf unit unit_struct seq tuple tuple_struct identifier
        ignored_any
    }
}

/// The names `T` gives its fields and their aliases, or none for a type that
/// isn't a plain struct.
pub(super) fn field_names<T: DeserializeOwned>() -> &'static [&'static str] {
    let mut names: &'static [&'static str] = &[];
    let _stopped = T::deserialize(FieldNames(&mut names));
    names
}

/// Keeps the field names a struct asks for and reads nothing.
struct FieldNames<'a>(&'a mut &'static [&'static str]);

impl<'de> Deserializer<'de> for FieldNames<'_> {
    type Error = serde::de::value::Error;

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, Self::Error> {
        Err(serde::de::Error::custom("not a struct"))
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        _: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        *self.0 = fields;
        self.deserialize_any(visitor)
    }

    forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map enum identifier ignored_any
    }
}

pub(super) fn dict_of<T: Serialize>(config: &T) -> Result<Dict, Error> {
    match Value::serialize(config)? {
        Value::Dict(_, dict) => Ok(dict),
        other => Err(Kind::InvalidType(other.to_actual(), "a map".to_string()).into()),
    }
}

fn at<'a>(dict: &'a Dict, path: &[String]) -> Option<&'a Dict> {
    path.iter()
        .try_fold(dict, |dict, key| dict.get(key).and_then(Value::as_dict))
}

fn at_mut<'a>(mut dict: &'a mut Dict, path: &[String]) -> Option<&'a mut Dict> {
    for key in path {
        let Some(Value::Dict(_, next)) = dict.get_mut(key) else {
            return None;
        };
        dict = next;
    }
    Some(dict)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::{Deserialize, Deserializer};

    use super::*;
    use crate::SensitiveString;
    use crate::yaml::{self, Profile};

    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct App {
        #[serde(alias = "dead_letter")]
        dlq: Dlq,
        #[serde(skip_serializing_if = "Option::is_none")]
        sink: Option<Sink>,
        labels: BTreeMap<String, String>,
        auth: Auth,
        #[serde(skip_serializing_if = "is_default")]
        extra: Extra,
        out: Out,
        #[serde(skip_serializing_if = "is_default")]
        login: Auth,
    }

    /// The tag and the fields sit under keys of their own.
    #[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
    #[serde(tag = "kind", content = "options", rename_all = "snake_case")]
    enum Out {
        File(Target),
        Http(Target),
    }

    impl Default for Out {
        fn default() -> Self {
            Self::File(Target::default())
        }
    }

    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Target {
        url: String,
        retries: u8,
    }

    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Extra {
        #[serde(alias = "active", skip_serializing_if = "is_default")]
        on: bool,
        note: String,
    }

    fn is_default<T: Default + PartialEq>(value: &T) -> bool {
        *value == T::default()
    }

    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Dlq {
        name: String,
        #[serde(alias = "dir")]
        path: String,
        token: SensitiveString,
        #[serde(deserialize_with = "null_as_default")]
        file: File,
        only: Only,
    }

    /// Reads `file:` with nothing under it as a section.
    fn null_as_default<'de, D: Deserializer<'de>>(deserializer: D) -> Result<File, D::Error> {
        Option::deserialize(deserializer).map(Option::unwrap_or_default)
    }

    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct File {
        max_bytes: Option<u64>,
        tags: Vec<String>,
    }

    /// One key each in a file and in the defaults, as an enum has.
    #[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
    #[serde(default)]
    struct Only {
        #[serde(skip_serializing_if = "Option::is_none")]
        a: Option<u8>,
        #[serde(skip_serializing_if = "Option::is_none")]
        b: Option<u8>,
    }

    #[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
    #[serde(rename_all = "snake_case")]
    enum Sink {
        Http {
            url: String,
            retries: Option<u8>,
        },
        #[serde(alias = "queue")]
        Kafka {
            topic: String,
        },
    }

    /// The variants share `mount`, each with a default of its own.
    #[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
    #[serde(tag = "method", rename_all = "snake_case")]
    enum Auth {
        AppRole {
            #[serde(default = "approle")]
            mount: String,
        },
        Kubernetes {
            role: String,
            #[serde(default = "kubernetes")]
            mount: String,
        },
    }

    impl Default for Auth {
        fn default() -> Self {
            Self::AppRole { mount: approle() }
        }
    }

    fn approle() -> String {
        "approle".into()
    }

    fn kubernetes() -> String {
        "kubernetes".into()
    }

    fn defaults() -> App {
        App {
            dlq: Dlq {
                name: "app".into(),
                path: "/var/app".into(),
                token: "hunter2".into(),
                file: File {
                    max_bytes: Some(10),
                    tags: vec!["x".into()],
                },
                only: Only {
                    a: Some(1),
                    b: None,
                },
            },
            sink: Some(Sink::Http {
                url: "http://a".into(),
                retries: Some(3),
            }),
            labels: [("team".to_string(), "core".to_string())].into(),
            auth: Auth::AppRole {
                mount: "own".into(),
            },
            extra: Extra {
                on: true,
                note: "n".into(),
            },
            out: Out::File(Target {
                url: "a".into(),
                retries: 9,
            }),
            login: Auth::Kubernetes {
                role: "app".into(),
                mount: "own".into(),
            },
        }
    }

    /// Each row is a file and what it changes in the defaults.
    #[test]
    fn a_file_changes_only_the_keys_it_sets() {
        type Change = fn(&mut App);
        let rows: [(&str, Change); 26] = [
            ("{}", |_| {}),
            ("dlq: {file: }", |_| {}),
            ("dlq: {name: b}", |app| app.dlq.name = "b".into()),
            ("dlq: {name: 0123}", |app| app.dlq.name = "0123".into()),
            ("dlq: {dir: /b}", |app| app.dlq.path = "/b".into()),
            ("dlq: {dir: 0123}", |app| app.dlq.path = "0123".into()),
            ("dead_letter: {name: b}", |app| app.dlq.name = "b".into()),
            ("dead_letter: {dir: 7, file: {max_bytes: 5}}", |app| {
                app.dlq.path = "7".into();
                app.dlq.file.max_bytes = Some(5);
            }),
            ("dlq: {token: t2}", |app| app.dlq.token = "t2".into()),
            ("dlq: {file: {max_bytes: 5}}", |app| {
                app.dlq.file.max_bytes = Some(5);
            }),
            ("dlq: {file: {max_bytes: null}}", |app| {
                app.dlq.file.max_bytes = None;
            }),
            ("dlq: {file: {tags: [y]}}", |app| {
                app.dlq.file.tags = vec!["y".into()];
            }),
            ("dlq: {only: {b: 2}}", |app| app.dlq.only.b = Some(2)),
            ("sink: {http: {url: http://b}}", |app| {
                app.sink = Some(Sink::Http {
                    url: "http://b".into(),
                    retries: None,
                });
            }),
            ("sink: {kafka: {topic: t}}", |app| {
                app.sink = Some(Sink::Kafka { topic: "t".into() });
            }),
            ("sink: {queue: {topic: t}}", |app| {
                app.sink = Some(Sink::Kafka { topic: "t".into() });
            }),
            ("auth: {method: kubernetes, role: r}", |app| {
                app.auth = Auth::Kubernetes {
                    role: "r".into(),
                    mount: kubernetes(),
                };
            }),
            ("out: {kind: http, options: {url: b}}", |app| {
                app.out = Out::Http(Target {
                    url: "b".into(),
                    retries: 0,
                });
            }),
            ("login: {method: app_role}", |app| {
                app.login = Auth::default();
            }),
            ("extra: {on: false}", |app| app.extra.on = false),
            ("extra: {active: false}", |app| app.extra.on = false),
            (r#"extra: {on: "false"}"#, |app| app.extra.on = false),
            (r#"extra: {active: "false"}"#, |app| app.extra.on = false),
            (r#"extra: {on: "false", note: "0"}"#, |app| {
                app.extra = Extra {
                    on: false,
                    note: "0".into(),
                };
            }),
            ("extra: {active: false, note: m}", |app| {
                app.extra = Extra {
                    on: false,
                    note: "m".into(),
                };
            }),
            ("labels: {env: dev}", |app| {
                app.labels.insert("env".into(), "dev".into());
            }),
        ];
        for (text, change) in rows {
            let read: App = yaml::from_str(text, "app", Profile::Config).expect(text);
            let source: Dict = yaml::from_str(text, "app", Profile::Config).expect(text);
            let mut want = defaults();
            change(&mut want);
            let got = over(&defaults(), &source, &read).expect(text);
            assert_eq!(got.dlq.token.expose(), want.dlq.token.expose(), "{text}");
            assert_eq!(got, want, "{text}");
        }
    }
}
