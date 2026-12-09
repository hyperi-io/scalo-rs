// Project:   scalo
// File:      src/crypto/iana.rs
// Purpose:   IANA's TLS registry names, read from the registry's own CSVs
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Code point to IANA name for cipher suites, groups and signature schemes.
//!
//! The CSVs under `src/crypto/iana/` are IANA's, unedited:
//!
//! - <https://www.iana.org/assignments/tls-parameters/tls-parameters-4.csv>
//! - <https://www.iana.org/assignments/tls-parameters/tls-parameters-8.csv>
//! - <https://www.iana.org/assignments/tls-parameters/tls-signaturescheme.csv>
//!
//! Refresh them by downloading those URLs over the files.

use std::collections::BTreeMap;
use std::sync::LazyLock;

/// One of the three registries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Registry {
    /// TLS Cipher Suites.
    Ciphers,
    /// TLS Supported Groups.
    Groups,
    /// TLS SignatureScheme.
    Signatures,
}

const CIPHERS: &str = include_str!("iana/tls-parameters-4.csv");
const GROUPS: &str = include_str!("iana/tls-parameters-8.csv");
const SIGNATURES: &str = include_str!("iana/tls-signaturescheme.csv");

static TABLES: LazyLock<[BTreeMap<u16, &'static str>; 3]> = LazyLock::new(|| {
    [
        table(CIPHERS, Registry::Ciphers),
        table(GROUPS, Registry::Groups),
        table(SIGNATURES, Registry::Signatures),
    ]
});

/// The IANA name of `code` in `registry`, or `None` where it is unassigned,
/// reserved or a range.
pub(crate) fn name(registry: Registry, code: u16) -> Option<&'static str> {
    let index = match registry {
        Registry::Ciphers => 0,
        Registry::Groups => 1,
        Registry::Signatures => 2,
    };
    TABLES[index].get(&code).copied()
}

/// Whether two names match: case is ignored, and `-` matches `_`.
pub(crate) fn same_name(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).all(|(x, y)| fold(x) == fold(y))
}

fn fold(byte: u8) -> u8 {
    if byte == b'-' {
        b'_'
    } else {
        byte.to_ascii_lowercase()
    }
}

/// A code point written `0x1301`, any case.
pub(crate) fn parse_code(text: &str) -> Option<u16> {
    let hex = text
        .strip_prefix("0x")
        .or_else(|| text.strip_prefix("0X"))?;
    u16::from_str_radix(hex, 16).ok()
}

/// A code point as `0x1301`.
pub(crate) fn format_code(code: u16) -> String {
    format!("0x{code:04X}")
}

/// The names `registry` marks `Y` in its Recommended column, in registry order.
pub(crate) fn recommended(registry: Registry) -> Vec<&'static str> {
    let csv = match registry {
        Registry::Ciphers => CIPHERS,
        Registry::Groups => GROUPS,
        Registry::Signatures => SIGNATURES,
    };
    let mut rows = records(csv);
    let column = rows
        .next()
        .and_then(|header| header.iter().position(|field| *field == "Recommended"));
    let Some(column) = column else {
        return Vec::new();
    };
    rows.filter(|row| row[column].trim() == "Y")
        .map(|row| row[1])
        .collect()
}

/// Every single-code-point row of `csv` whose description is a name.
fn table(csv: &'static str, registry: Registry) -> BTreeMap<u16, &'static str> {
    let mut names = BTreeMap::new();
    for [value, description, ..] in records(csv).skip(1) {
        let code = match registry {
            Registry::Ciphers => cipher_code(value),
            Registry::Groups => value.parse().ok(),
            Registry::Signatures => parse_code(value),
        };
        let is_name = !description.is_empty()
            && description
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_')
            && !matches!(description, "Unassigned" | "Reserved");
        if let (Some(code), true) = (code, is_name) {
            names.entry(code).or_insert(description);
        }
    }
    names
}

/// A cipher suite value `0x13,0x01` as one code point.
fn cipher_code(value: &str) -> Option<u16> {
    let (high, low) = value.split_once(',')?;
    let byte = |text: &str| u8::from_str_radix(text.strip_prefix("0x")?, 16).ok();
    Some(u16::from_be_bytes([byte(high)?, byte(low)?]))
}

/// The fields a record keeps: enough for every registry's Recommended column.
const FIELDS: usize = 4;

/// The first [`FIELDS`] fields of each CSV record, unquoted, empty where the
/// record is shorter. A quoted field may hold commas and line breaks.
fn records(csv: &'static str) -> impl Iterator<Item = [&'static str; FIELDS]> {
    let mut rest = csv;
    std::iter::from_fn(move || {
        if rest.is_empty() {
            return None;
        }
        let mut fields: [&'static str; FIELDS] = [""; FIELDS];
        let (mut field, mut start, mut quoted) = (0, 0, false);
        let bytes = rest.as_bytes();
        let mut end = bytes.len();
        for (i, &b) in bytes.iter().enumerate() {
            match b {
                b'"' => quoted = !quoted,
                b',' | b'\n' if !quoted => {
                    if field < FIELDS {
                        fields[field] = unquote(&rest[start..i]);
                    }
                    field += 1;
                    start = i + 1;
                    if b == b'\n' {
                        end = i + 1;
                        break;
                    }
                }
                _ => {}
            }
        }
        if end == bytes.len() && field < FIELDS {
            fields[field] = unquote(&rest[start..]);
        }
        rest = &rest[end..];
        Some(fields)
    })
}

fn unquote(field: &str) -> &str {
    let field = field.trim_end_matches('\r');
    field
        .strip_prefix('"')
        .and_then(|f| f.strip_suffix('"'))
        .unwrap_or(field)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Known code points map to their registry names, and ranges, reserved
    /// and unassigned values to none.
    #[test]
    fn code_points_map_to_registry_names() {
        // (registry, code point, name)
        let cases = [
            (Registry::Ciphers, 0x1302, Some("TLS_AES_256_GCM_SHA384")),
            (Registry::Ciphers, 0x1301, Some("TLS_AES_128_GCM_SHA256")),
            (
                Registry::Ciphers,
                0xC02C,
                Some("TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384"),
            ),
            (
                Registry::Ciphers,
                0xC030,
                Some("TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"),
            ),
            (Registry::Ciphers, 0x0000, Some("TLS_NULL_WITH_NULL_NULL")),
            (Registry::Ciphers, 0x0300, None),
            (Registry::Groups, 24, Some("secp384r1")),
            (Registry::Groups, 29, Some("x25519")),
            (Registry::Groups, 514, Some("MLKEM1024")),
            (Registry::Groups, 4588, Some("X25519MLKEM768")),
            (Registry::Groups, 4589, Some("SecP384r1MLKEM1024")),
            (Registry::Groups, 0, None),
            (Registry::Signatures, 0x0401, Some("rsa_pkcs1_sha256")),
            (Registry::Signatures, 0x0403, Some("ecdsa_secp256r1_sha256")),
            (Registry::Signatures, 0x0503, Some("ecdsa_secp384r1_sha384")),
            (Registry::Signatures, 0x0804, Some("rsa_pss_rsae_sha256")),
            (Registry::Signatures, 0x0807, Some("ed25519")),
            (Registry::Signatures, 0x0906, Some("mldsa87")),
            (Registry::Signatures, 0x0100, None),
        ];
        for (registry, code, want) in cases {
            assert_eq!(name(registry, code), want, "{registry:?} {code:#06x}");
        }
    }

    /// Names match across case and `-`/`_`, and code points read and write.
    #[test]
    fn names_and_code_points_compare_and_parse() {
        assert!(same_name(
            "TLS-AES-256-gcm_sha384",
            "TLS_AES_256_GCM_SHA384"
        ));
        assert!(!same_name(
            "TLS_AES_256_GCM_SHA38",
            "TLS_AES_256_GCM_SHA384"
        ));
        assert_eq!(parse_code("0x1301"), Some(0x1301));
        assert_eq!(parse_code("0X0aFF"), Some(0x0AFF));
        assert_eq!(parse_code("1301"), None);
        assert_eq!(parse_code("0x10000"), None);
        assert_eq!(format_code(0x1301), "0x1301");
    }

    /// A quoted field keeps its commas and line breaks, and CRLF ends a record.
    #[test]
    fn records_honour_quotes_and_crlf() {
        let csv: &'static str = "Value,Description\r\n\"0x00,0x01\",A,\"x,\ny\"\r\n3,B\r\n4,C";
        let got: Vec<_> = records(csv).collect();
        assert_eq!(
            got,
            [
                ["Value", "Description", "", ""],
                ["0x00,0x01", "A", "x,\ny", ""],
                ["3", "B", "", ""],
                ["4", "C", "", ""]
            ]
        );
    }

    /// The Recommended column is found by its header in each registry.
    #[test]
    fn recommended_reads_each_registry_by_its_header() {
        let ciphers = recommended(Registry::Ciphers);
        assert!(ciphers.contains(&"TLS_AES_128_GCM_SHA256"));
        assert!(ciphers.contains(&"TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"));
        assert!(!ciphers.contains(&"TLS_RSA_WITH_AES_128_CBC_SHA"));
        assert_eq!(
            recommended(Registry::Groups),
            ["secp256r1", "secp384r1", "x25519", "x448", "X25519MLKEM768"]
        );
        let signatures = recommended(Registry::Signatures);
        assert!(signatures.contains(&"rsa_pss_rsae_sha256"));
        assert!(!signatures.contains(&"rsa_pkcs1_sha1"));
    }
}
