// Project:   scalo
// File:      crates/scalo/src/sub/config/extract_error.rs
// Purpose:   A figment extraction error as text that holds no config value
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A config extraction error as text that holds no config value.
//!
//! figment's own text quotes the value it found (`found string "s3kr3t",
//! expected u16`), so a mistyped secret in an env var or file reaches
//! whatever logs the error.

use std::fmt;

use figment::Profile;
use figment::error::{Actual, Kind, OneOf};

/// An error and every error chained behind it, one per line, each value
/// replaced by its kind. `Debug` prints the same text.
pub(super) struct Redacted<'a>(pub(super) &'a figment::Error);

impl fmt::Display for Redacted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (n, err) in self.0.clone().into_iter().enumerate() {
            if n > 0 {
                f.write_str("\n")?;
            }
            write_error(f, &err)?;
        }
        Ok(())
    }
}

impl fmt::Debug for Redacted<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

/// `err` alone: what was wrong, then the key and the layer it came from.
fn write_error(f: &mut fmt::Formatter<'_>, err: &figment::Error) -> fmt::Result {
    write_kind(f, err)?;
    if !err.path.is_empty() {
        let key = match &err.metadata {
            Some(metadata) => {
                let profile = err.profile.clone().unwrap_or(Profile::Default);
                metadata.interpolate(&profile, &err.path)
            }
            None => err.path.join("."),
        };
        write!(f, " for key {key:?}")?;
    }
    match &err.metadata {
        Some(metadata) => match &metadata.source {
            Some(source) => write!(f, " in {source} {}", metadata.name),
            None => write!(f, " in {}", metadata.name),
        },
        None => Ok(()),
    }
}

fn write_kind(f: &mut fmt::Formatter<'_>, err: &figment::Error) -> fmt::Result {
    match &err.kind {
        // A field's own `Deserialize` writes this, so it must never quote the value.
        Kind::Message(message) => f.write_str(message),
        Kind::InvalidType(actual, expected) => {
            write!(
                f,
                "invalid type: found {}, expected {expected}",
                kind_of(actual)
            )
        }
        Kind::InvalidValue(actual, expected) => {
            write!(
                f,
                "invalid value: found {}, expected {expected}",
                kind_of(actual)
            )
        }
        Kind::InvalidLength(length, expected) => {
            write!(f, "invalid length {length}, expected {expected}")
        }
        Kind::UnknownVariant(_, expected) => {
            write!(f, "unknown variant: expected {}", OneOf(expected))
        }
        Kind::UnknownField(name, expected) => {
            write!(
                f,
                "unknown field: found `{name}`, expected {}",
                OneOf(expected)
            )
        }
        Kind::MissingField(name) => write!(f, "missing field `{name}`"),
        Kind::DuplicateField(name) => write!(f, "duplicate field `{name}`"),
        Kind::ISizeOutOfRange(_) => f.write_str("signed integer is out of range"),
        Kind::USizeOutOfRange(_) => f.write_str("unsigned integer is out of range"),
        Kind::Unsupported(actual) => write!(f, "unsupported type: {}", kind_of(actual)),
        Kind::UnsupportedKey(actual, expected) => write!(
            f,
            "unsupported type for key: found {}, expected {expected}",
            kind_of(actual)
        ),
    }
}

/// What kind of value `actual` held, which says nothing of the value.
fn kind_of(actual: &Actual) -> &'static str {
    match actual {
        Actual::Bool(_) => "a boolean",
        Actual::Unsigned(_) | Actual::Signed(_) => "an integer",
        Actual::Float(_) => "a float",
        Actual::Char(_) => "a character",
        Actual::Str(_) => "a string",
        Actual::Bytes(_) => "bytes",
        Actual::Unit => "a unit",
        Actual::Option => "an option",
        Actual::NewtypeStruct => "a newtype struct",
        Actual::Seq => "a list",
        Actual::Map => "a map",
        Actual::Enum => "an enum",
        Actual::UnitVariant => "a unit variant",
        Actual::NewtypeVariant => "a newtype variant",
        Actual::TupleVariant => "a tuple variant",
        Actual::StructVariant => "a struct variant",
        // serde words `Other` as a description that can hold the number.
        Actual::Other(_) => "a value of another type",
    }
}
