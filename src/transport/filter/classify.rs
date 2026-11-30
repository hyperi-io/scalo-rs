// Project:   scalo
// File:      src/transport/filter/classify.rs
// Purpose:   CEL expression classification into performance tiers
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Classify CEL expressions into performance tiers.
//!
//! Tier 1 is an expression grippo lowers to checks over the raw bytes, with
//! no CEL engine. One it refuses is Tier 2 (standard CEL) or Tier 3 (complex
//! CEL with restricted functions).

use std::sync::LazyLock;

use regex::Regex;

use super::config::FilterTier;
use crate::cel_lexer::{self, Kind};

/// Result of classifying an expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClassifyResult {
    /// grippo lowers the expression, with no regex.
    Tier1,
    /// Expression is valid CEL without restricted functions (Tier 2).
    Tier2 { fields: Vec<String> },
    /// Expression uses restricted functions (Tier 3).
    Tier3 { fields: Vec<String> },
}

impl ClassifyResult {
    #[must_use]
    pub fn tier(&self) -> FilterTier {
        match self {
            Self::Tier1 => FilterTier::Tier1,
            Self::Tier2 { .. } => FilterTier::Tier2,
            Self::Tier3 { .. } => FilterTier::Tier3,
        }
    }
}

// Restricted function names (Tier 3)
const RESTRICTED_FUNCTIONS: &[&str] = &[
    "matches",
    "map",
    "filter",
    "exists",
    "all",
    "exists_one",
    "existsOne",
    "timestamp",
    "duration",
];

// CEL keywords and built-in function names (NOT field references)
const CEL_KEYWORDS: &[&str] = &[
    "true",
    "false",
    "null",
    "in",
    "has",
    "size",
    "int",
    "uint",
    "double",
    "string",
    "bool",
    "type",
    "contains",
    "startsWith",
    "endsWith",
    "matches",
    "map",
    "filter",
    "exists",
    "all",
    "exists_one",
    "existsOne",
    "timestamp",
    "duration",
];

/// Classify a CEL expression into a performance tier.
///
/// Returns `Err` if the expression is syntactically invalid (can't even be
/// parsed as a potential CEL expression -- empty, unbalanced quotes, etc.).
///
/// # Examples
///
/// ```rust,ignore
/// let result = classify("has(_table)");
/// assert!(matches!(result, Ok(ClassifyResult::Tier1)));
///
/// let result = classify("size(tags) > 3");
/// assert!(matches!(result, Ok(ClassifyResult::Tier2 { .. })));
/// ```
pub fn classify(expr: &str) -> Result<ClassifyResult, String> {
    let trimmed = expr.trim();
    if trimmed.is_empty() {
        return Err("empty expression".into());
    }

    if grippo::expr::Program::compile_with(trimmed, &super::compiled::lowering(false)).is_ok() {
        return Ok(ClassifyResult::Tier1);
    }

    // Not Tier 1 -- check for restricted functions (Tier 3) vs standard (Tier 2)
    let has_restricted = check_restricted_functions(trimmed);
    let fields = extract_field_references(trimmed);

    if has_restricted {
        Ok(ClassifyResult::Tier3 { fields })
    } else {
        Ok(ClassifyResult::Tier2 { fields })
    }
}

/// Whether the expression calls a restricted function (Tier 3), read with the
/// lexer the expression profile uses, so the two agree on what is a call.
fn check_restricted_functions(expr: &str) -> bool {
    cel_lexer::tokens(expr).any(|token| {
        token.kind == Kind::Call && RESTRICTED_FUNCTIONS.contains(&&expr[token.start..token.end])
    })
}

/// Every root name `expr` reads: an identifier outside literals and comments,
/// not after `.`, not before `(`, and not `true`, `false`, `null` or `in`.
pub(super) fn root_names(expr: &str) -> Vec<String> {
    let code = cel_lexer::code_only(expr);
    let bytes = code.as_bytes();
    let mut roots: Vec<String> = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if !(b.is_ascii_alphabetic() || b == b'_') {
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
            i += 1;
        }
        let name = &code[start..i];
        let after_dot = code[..start].trim_end().ends_with('.');
        let before_call = code[i..].trim_start().starts_with('(');
        let literal = matches!(name, "true" | "false" | "null" | "in");
        if !after_dot && !before_call && !literal && !roots.iter().any(|r| r == name) {
            roots.push(name.to_owned());
        }
    }
    roots
}

/// Extract field references from an expression (for Tier 2/3 CEL context building).
///
/// Scans for identifier patterns that aren't CEL keywords or function names.
/// For method calls like `field.matches("...")`, extracts only the receiver field.
/// Returns unique field names (may include dotted paths for nested access).
fn extract_field_references(expr: &str) -> Vec<String> {
    // Match dotted identifier (potentially nested) -- we'll trim trailing method call
    // segments after matching.
    static RE_IDENT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[a-zA-Z_][\w.]*").unwrap());

    let mut fields: Vec<String> = Vec::new();

    // Literals and comments read as spaces, so nothing inside one is a field.
    let code = cel_lexer::code_only(expr);

    for m in RE_IDENT.find_iter(&code) {
        let mut ident = m.as_str().to_string();

        // If this identifier is immediately followed by '(' (a function call),
        // strip the last dotted segment (the method name) -- the receiver is
        // the actual field reference.
        let after = &code[m.end()..];
        if after.trim_start().starts_with('(') {
            if let Some(dot_pos) = ident.rfind('.') {
                // Method call on a field: keep the receiver
                ident.truncate(dot_pos);
            } else {
                // Bare function call (e.g., has(), size()) -- not a field
                continue;
            }
        }

        if ident.is_empty() {
            continue;
        }

        // Skip CEL keywords (check the leading segment)
        let base = ident.split('.').next().unwrap_or(&ident);
        if CEL_KEYWORDS.contains(&base) {
            continue;
        }

        if !fields.contains(&ident) {
            fields.push(ident);
        }
    }

    fields
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every form grippo lowers is Tier 1: field presence, comparison, the
    /// string calls, `in` and boolean trees, with any spacing.
    #[test]
    fn what_grippo_lowers_is_tier1() {
        for expr in [
            "has(_table)",
            "!has(_internal)",
            "  has( _table )  ",
            r#"status == "poison""#,
            r#"source != "internal""#,
            r#"host.startsWith("prod-")"#,
            r#"file.endsWith(".log")"#,
            r#"message.contains("ERROR")"#,
            r#"metadata.source == "kafka""#,
            r#"path == "C:\\temp""#,
            r#"field == "matches""#,
            r#"severity > 3 && source != "internal""#,
        ] {
            assert_eq!(classify(expr).unwrap(), ClassifyResult::Tier1, "{expr:?}");
        }
    }

    #[test]
    fn a_compound_expression_grippo_refuses_is_tier2() {
        let result = classify(r#"size(tags) > 3 && source != "internal""#).unwrap();
        assert_eq!(result.tier(), FilterTier::Tier2);
    }

    #[test]
    fn classify_regex_is_tier3() {
        let result = classify(r#"field.matches("^prod-.*")"#).unwrap();
        assert_eq!(result.tier(), FilterTier::Tier3);
    }

    /// cel expands `exists_one` and `existsOne` as one macro, so both take the
    /// tier `exists` does.
    #[test]
    fn exists_one_classifies_as_exists_does() {
        let tier = |name: &str| {
            classify(&format!(r#"tags.{name}(t, t == "pii")"#))
                .unwrap()
                .tier()
        };
        assert_eq!(tier("exists"), FilterTier::Tier3);
        for name in ["exists_one", "existsOne"] {
            assert_eq!(tier(name), tier("exists"), "{name}");
        }
    }

    #[test]
    fn classify_iteration_is_tier3() {
        let result = classify(r#"tags.exists(t, t == "pii")"#).unwrap();
        assert_eq!(result.tier(), FilterTier::Tier3);
    }

    #[test]
    fn classify_empty_expression_errors() {
        assert!(classify("").is_err());
        assert!(classify("   ").is_err());
    }

    #[test]
    fn classify_tier2_extracts_fields() {
        let result = classify(r#"size(tags) > 3 && source != "internal""#).unwrap();
        if let ClassifyResult::Tier2 { fields } = result {
            assert!(fields.contains(&"tags".to_string()));
            assert!(fields.contains(&"source".to_string()));
        } else {
            panic!("Expected Tier2, got {result:?}");
        }
    }

    /// Regression: real `.matches()` after a same-name
    /// occurrence inside a string must still classify as Tier 3.
    /// Pre-fix `expr.find` returned the in-string position and
    /// the function never looked further.
    #[test]
    fn restricted_call_after_string_literal_decoy_classifies_tier3() {
        let result = classify(r#"message == "matches(" || source.matches("^prod")"#).unwrap();
        assert_eq!(result.tier(), FilterTier::Tier3);
    }

    /// Restricted calls the profile refuses, written past a literal or with a
    /// gap before the bracket.
    const HIDDEN_CALLS: &[&str] = &[
        "x.matches (\"a\")",
        "x.matches\t(\"a\")",
        "x.matches // note\n(\"a\")",
        r#"r"\" == "x" || x.matches("a")"#,
        r#"'"' == x || y.matches("a")"#,
        r#""""a"b""" == x || [1].map(v, v) == [1]"#,
    ];

    /// Restricted names inside a literal or a comment, which call nothing.
    const QUOTED_NAMES: &[&str] = &[
        r#"r"x.matches(" == y || z > 1"#,
        "'''map(v, v)''' == y || z > 1",
        "x > 1 // y.matches(\"a\")",
    ];

    #[test]
    fn a_restricted_call_past_a_literal_or_gap_classifies_tier3() {
        for expr in HIDDEN_CALLS {
            assert_eq!(
                classify(expr).unwrap().tier(),
                FilterTier::Tier3,
                "{expr:?}"
            );
        }
    }

    #[test]
    fn a_restricted_name_in_a_literal_or_comment_is_not_tier3() {
        for expr in QUOTED_NAMES {
            assert_ne!(
                classify(expr).unwrap().tier(),
                FilterTier::Tier3,
                "{expr:?}"
            );
        }
    }

    /// A quote inside another literal, or a literal's prefix, neither hides
    /// a field nor reads as one.
    #[test]
    fn fields_are_read_as_the_lexer_reads_literals() {
        let fields = extract_field_references;
        assert_eq!(fields(r#"'"' == host || port > 1"#), ["host", "port"]);
        assert_eq!(
            fields(r#"r"severity" == name && b'x' != tag"#),
            ["name", "tag"]
        );
        assert_eq!(
            fields("level > 1 // and source\n || other"),
            ["level", "other"]
        );
    }

    /// A filter is Tier 3 exactly when the expression profile would refuse it
    /// for a restricted call, so the tier gate and the profile never disagree.
    #[cfg(feature = "expression")]
    #[test]
    fn the_tier_agrees_with_the_expression_profile() {
        use crate::expression::{DISALLOWED_FUNCTIONS, ProfileConfig, scan_profile};

        for expr in HIDDEN_CALLS.iter().chain(QUOTED_NAMES) {
            let restricted = scan_profile(expr, &ProfileConfig::default())
                .iter()
                .filter_map(|d| d.span)
                .any(|s| DISALLOWED_FUNCTIONS.contains(&&expr[s.start..s.end]));
            let tier3 = classify(expr).unwrap().tier() == FilterTier::Tier3;
            assert_eq!(tier3, restricted, "{expr:?}");
        }
    }
}
