// Project:   scalo
// File:      crates/scalo/tests/yaml_error_values.rs
// Purpose:   A YAML error never prints a value from the input
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A YAML error reaches logs, so its message holds no value from the input.

#![cfg(feature = "yaml")]

use scalo::yaml::Profile;

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code, reason = "only the parse error is read")]
#[serde(deny_unknown_fields)]
struct Typed {
    password: u16,
}

#[derive(Debug, serde::Deserialize)]
#[allow(dead_code, reason = "only the parse error is read")]
struct Section {
    host: String,
    mode: Option<Mode>,
    initial: Option<char>,
}

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
enum Mode {
    On,
}

/// Takes a string alone, so any other value is an invalid type.
#[derive(Debug)]
struct Text;

impl<'de> serde::Deserialize<'de> for Text {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Word;
        impl serde::de::Visitor<'_> for Word {
            type Value = Text;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a word")
            }
            fn visit_str<E>(self, _: &str) -> Result<Text, E> {
                Ok(Text)
            }
        }
        deserializer.deserialize_any(Word)
    }
}

#[test]
fn a_yaml_error_prints_no_value() {
    let mut printed = Vec::new();
    for text in [
        "password: Hunter2a\npassword: Hunter2b\n",
        "password: !Hunter2 x\n",
        "password: *Hunter2\n",
        "password: \"Hunter2\n",
        "password: [Hunter2\n",
        "password: Hunter2: x\n",
        "password: Hunter2\n",
        "password: 1\npasword: Hunter2\n",
        "password: Hunter2\nuser: x\n",
        "host: x\nmode: Hunter2\n",
        "host: x\nmode: !Hunter2 on\n",
        "host: x\ninitial: Hunter2\n",
        "host: [Hunter2]\n",
        "Hunter2\n",
        "x: &a Hunter2\nhost: y\nmode: *a\n",
        "x: &a Hunter2\nhost: y\ninitial: *a\n",
    ] {
        let untyped =
            scalo::yaml::from_str::<serde_json::Value>(text, "f.yaml", Profile::Config).err();
        let typed = scalo::yaml::from_str::<Typed>(text, "f.yaml", Profile::Config).err();
        let section = scalo::yaml::from_str::<Section>(text, "f.yaml", Profile::Config).err();
        for error in [untyped, typed, section].into_iter().flatten() {
            if format!("{error} {error:?}").contains("Hunter2") {
                printed.push(format!("{text:?} -> {error}"));
            }
        }
    }
    assert!(printed.is_empty(), "{printed:#?}");

    let error = scalo::yaml::from_str::<serde_json::Value>(
        "password: 12e4567\n",
        "f.yaml",
        Profile::Config,
    )
    .unwrap_err()
    .to_string();
    assert!(
        error.contains("not finite") && !error.contains("12e4567"),
        "{error}"
    );

    let error = scalo::yaml::from_str::<Section>("host: x\nmode: y\n", "f.yaml", Profile::Config)
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "f.yaml: unknown variant, expected one of on at line 2, column 7"
    );

    // A value of the wrong type is named by its kind alone.
    for (text, kind) in [
        ("8675309\n", "integer"),
        ("86.75\n", "floating point"),
        ("true\n", "boolean"),
    ] {
        let error = scalo::yaml::from_str::<Text>(text, "f.yaml", Profile::Config).unwrap_err();
        assert!(
            error
                .to_string()
                .starts_with(&format!("f.yaml: invalid type: {kind}, expected a word")),
            "{error}"
        );
    }
}
