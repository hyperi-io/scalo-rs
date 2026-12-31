// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/fuzzing.rs
// Purpose:   What a fuzzer calls: a name, an envelope and what is inside one
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::sync::LazyLock;

use uuid::Uuid;

use super::format::{List, Manifest, Name, Part, read_line, write_line};
use super::keys::{Kind, SiteKeys};

static KEYS: LazyLock<SiteKeys> = LazyLock::new(|| SiteKeys::generated("a"));

/// Read `data` as a file name, a record line, an envelope and the payload of
/// one, past the signature a fuzzer can't make.
///
/// # Panics
///
/// When a name or a record read does not come back the same, or an envelope
/// opens that nobody signed.
pub fn read_signed_files(data: &[u8]) {
    if let Some(name) = std::str::from_utf8(data).ok().and_then(Name::parse) {
        assert_eq!(name.to_string().as_bytes(), data);
    }
    if let Ok(record) = read_line(data) {
        let mut line = Vec::new();
        write_line(&record, &mut line).expect("a record that was read is written");
        assert_eq!(line.pop(), Some(b'\n'));
        assert!(!line.contains(&b'\n'), "a line within a line");
        assert_eq!(read_line(&line), Ok(record));
    }
    for (kind, part) in [(Kind::Manifest, Part::Manifest), (Kind::List, Part::List)] {
        assert!(KEYS.open("a", kind, data).is_err(), "nobody signed it");
        let name = Name {
            site: "a".to_owned(),
            generation: Uuid::nil(),
            number: 1,
            part,
        };
        match kind {
            Kind::Manifest => drop(Manifest::read(&name, data)),
            Kind::List => drop(List::read(&name, data)),
        }
    }
}
