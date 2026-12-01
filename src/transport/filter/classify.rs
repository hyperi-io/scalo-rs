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

/// Extract field references from an expression (for Tier 2/3 CEL context building).
///
/// Scans for identifier patterns that aren't CEL keywords or function names.
/// For method calls like `field.matches("...")`, extracts only the receiver field.
/// Returns unique field names (may include dotted paths for nested access).
fn extract_field_references(expr: &str) -> Vec<String> {
    let mut fields: Vec<String> = Vec::new();
    let mut keep = |start: usize, end: usize| {
        let ident = &expr[start..end];
        let base = ident.split('.').next().unwrap_or(ident);
        if !CEL_KEYWORDS.contains(&base) && !fields.iter().any(|f| f == ident) {
            fields.push(ident.to_owned());
        }
    };

    // The byte range of the dotted name being read.
    let mut chain: Option<(usize, usize)> = None;
    for token in cel_lexer::tokens(expr) {
        let joins = token.kind != Kind::Opaque
            && chain.is_some_and(|(_, end)| &expr[end..token.start] == ".");
        if joins {
            let (start, end) = chain.take().unwrap_or_default();
            if token.kind == Kind::Call {
                // A method call: the name before it is the field.
                keep(start, end);
            } else {
                chain = Some((start, token.end));
            }
            continue;
        }
        if let Some((start, end)) = chain.take() {
            keep(start, end);
        }
        // A bare call such as has() is no field, and nor is the tail of a
        // number literal such as the `e5` of `1e5`.
        let after_digit = token.start > 0 && expr.as_bytes()[token.start - 1].is_ascii_digit();
        if token.kind == Kind::Name && !after_digit {
            chain = Some((token.start, token.end));
        }
    }
    if let Some((start, end)) = chain {
        keep(start, end);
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
        let result = classify(r#"tags == owner && source != "internal""#).unwrap();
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
        let result = classify(r#"tags == owner && source != "internal""#).unwrap();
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
        // Dotted paths, a method's receiver, a bare call's argument, and no
        // field read out of a number literal's tail.
        assert_eq!(
            fields(r#"a.b.c.startsWith("x") && has(d.e) && size(f) > 1e5 && g.h == 0x1F"#),
            ["a.b.c", "d.e", "f", "g.h"]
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
