// Project:   scalo
// File:      src/transport/filter/compiled.rs
// Purpose:   Compiled filters: grippo-lowered over raw bytes, else CEL
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Compiled filter representations and evaluation logic.
//!
//! An expression grippo lowers runs over the raw JSON bytes with no
//! interpreter. One it refuses runs on the CEL interpreter at Tier 2 or 3.

use grippo::expr::{Options, Outcome, Program};

use super::classify::ClassifyResult;
use super::config::{
    CelOnError, FilterAction, FilterDirection, FilterTier, TransportFilterTierConfig,
};

/// How a filter expression is lowered: `has(name)` on a root field reads as
/// presence, `has(a.b)` with `a` absent as false, and `matches()` lowers only
/// where the tier gate allows regex.
pub(super) fn lowering(allow_regex: bool) -> Options {
    let mut options = Options::default();
    options.root_presence = true;
    options.missing_parent_false = true;
    options.allow_regex = allow_regex;
    options
}

/// A lowered filter's answer for its outcome.
fn answer(outcome: Outcome, action: FilterAction, on_error: CelOnError) -> Option<FilterAction> {
    match outcome {
        Outcome::True => Some(action),
        Outcome::False => None,
        Outcome::Error(_) => (on_error == CelOnError::Match).then_some(action),
    }
}

/// A compiled filter ready for hot-path evaluation.
#[derive(Debug)]
pub enum CompiledFilter {
    /// An expression grippo lowers, read from the raw bytes. Tier 1, or Tier
    /// 3 for one that lowers only with `matches()`.
    Lowered {
        program: Program,
        expression_text: String,
        tier: FilterTier,
        action: FilterAction,
        /// The answer where cel would raise an error, such as `!=` on a
        /// missing field.
        on_error: CelOnError,
    },
    // Tier 2/3 -- CEL expression (feature-gated)
    #[cfg(feature = "expression")]
    CelExpression {
        program: cel::Program,
        /// The top-level keys the expression reads. A nested path such as `source.name` is
        /// read through its root, so CEL gets the whole `source` object to select from.
        fields: Vec<String>,
        /// `fields` in the same order, read from a payload in one pass.
        paths: grippo::json::Paths,
        expression_text: String,
        tier: FilterTier,
        action: FilterAction,
        /// Runtime payload cap (Gate 2). Larger payloads skip CEL and take `on_error`.
        max_payload_bytes: usize,
        /// The answer for a payload over the cap or one CEL can't evaluate.
        on_error: CelOnError,
    },
}

impl CompiledFilter {
    /// Compile a filter from a CEL expression string.
    ///
    /// Classifies the expression, checks tier gates, and returns the
    /// appropriate compiled variant.
    pub fn from_expression(
        expr: &str,
        action: FilterAction,
        direction: FilterDirection,
        tier_config: &TransportFilterTierConfig,
    ) -> Result<Self, String> {
        let (classification, tier1) = super::classify::classify_compiled(expr)?;

        // Check tier gate
        let tier = classification.tier();
        if !tier_config.is_tier_allowed(tier, direction) {
            return Err(format!(
                "classified as {tier} but {tier} filters are not enabled for {direction}. \
                 Set transport.filter_tiers.allow_{} to enable.",
                match (tier, direction) {
                    (FilterTier::Tier2, FilterDirection::In) => "cel_filters_in: true",
                    (FilterTier::Tier2, FilterDirection::Out) => "cel_filters_out: true",
                    (FilterTier::Tier3, FilterDirection::In) => "complex_filters_in: true",
                    (FilterTier::Tier3, FilterDirection::Out) => "complex_filters_out: true",
                    (FilterTier::Tier1, _) => unreachable!("Tier 1 is always allowed"),
                }
            ));
        }

        let expression_text = expr.to_string();
        let program = match classification {
            ClassifyResult::Tier1 => tier1,
            // The Tier 3 gate already allows a regex.
            ClassifyResult::Tier3 { .. } => Program::compile_with(expr, &lowering(true)).ok(),
            ClassifyResult::Tier2 { .. } => None,
        };
        if let Some(program) = program {
            return Ok(Self::Lowered {
                program,
                expression_text,
                tier,
                action,
                on_error: tier_config.cel_on_error,
            });
        }

        match classification {
            ClassifyResult::Tier1 => Err(format!("filter {expr:?} does not lower")),
            #[cfg(feature = "expression")]
            ClassifyResult::Tier2 { fields } => {
                super::budget::check_static_budget(expr, &tier_config.budget)
                    .map_err(|e| e.to_string())?;
                let program = crate::expression::compile(expr)
                    .map_err(|e| format!("CEL compilation failed: {e}"))?;
                let (fields, paths) = context_roots(fields)?;
                Ok(Self::CelExpression {
                    program,
                    fields,
                    paths,
                    expression_text,
                    tier: FilterTier::Tier2,
                    action,
                    max_payload_bytes: tier_config.budget.max_payload_bytes,
                    on_error: tier_config.cel_on_error,
                })
            }
            #[cfg(feature = "expression")]
            ClassifyResult::Tier3 { fields } => {
                super::budget::check_static_budget(expr, &tier_config.budget)
                    .map_err(|e| e.to_string())?;
                // `allow_complex_filters_in/out` already approved this
                // Tier-3 filter, so it compiles with every restricted CEL
                // category allowed rather than asking a second switch.
                let profile = crate::expression::ProfileConfig {
                    allow_regex: true,
                    allow_iteration: true,
                    allow_time: true,
                };
                let program = crate::expression::compile_with_config(expr, &profile)
                    .map_err(|e| format!("CEL compilation failed: {e}"))?;
                let (fields, paths) = context_roots(fields)?;
                Ok(Self::CelExpression {
                    program,
                    fields,
                    paths,
                    expression_text,
                    tier: FilterTier::Tier3,
                    action,
                    max_payload_bytes: tier_config.budget.max_payload_bytes,
                    on_error: tier_config.cel_on_error,
                })
            }
            #[cfg(not(feature = "expression"))]
            ClassifyResult::Tier2 { .. } | ClassifyResult::Tier3 { .. } => Err(format!(
                "classified as {tier} but the 'expression' feature is not enabled. \
                 Enable it in Cargo.toml or simplify the expression to Tier 1."
            )),
        }
    }

    /// Evaluate this filter against a raw payload.
    ///
    /// Returns `Some(action)` if the filter matches, `None` otherwise. A
    /// payload the filter can't judge takes `on_error`.
    #[inline]
    #[must_use]
    pub fn evaluate(&self, payload: &[u8]) -> Option<FilterAction> {
        #[cfg(test)]
        EVALUATIONS.with(|n| n.set(n.get() + 1));
        let payload = crate::framing::without_bom(payload);
        match self {
            Self::Lowered {
                program,
                action,
                on_error,
                ..
            } => answer(program.eval(payload), *action, *on_error),
            #[cfg(feature = "expression")]
            Self::CelExpression {
                program,
                fields,
                paths,
                action,
                max_payload_bytes,
                on_error,
                ..
            } => evaluate_cel(
                payload,
                program,
                fields,
                paths,
                *action,
                *max_payload_bytes,
                *on_error,
            ),
        }
    }

    /// The action this filter takes on a payload it can't read at all: its
    /// own under `cel_on_error: match`, otherwise none.
    #[must_use]
    pub(super) fn unreadable_action(&self) -> Option<FilterAction> {
        match self {
            Self::Lowered {
                action,
                on_error: CelOnError::Match,
                ..
            } => Some(*action),
            #[cfg(feature = "expression")]
            Self::CelExpression {
                action,
                on_error: CelOnError::Match,
                ..
            } => Some(*action),
            _ => None,
        }
    }

    /// Get the filter's performance tier.
    #[must_use]
    pub fn tier(&self) -> FilterTier {
        match self {
            Self::Lowered { tier, .. } => *tier,
            #[cfg(feature = "expression")]
            Self::CelExpression { tier, .. } => *tier,
        }
    }

    /// Get the filter's action.
    #[must_use]
    pub fn action(&self) -> FilterAction {
        match self {
            Self::Lowered { action, .. } => *action,
            #[cfg(feature = "expression")]
            Self::CelExpression { action, .. } => *action,
        }
    }

    /// Get the original expression text (for logging/debug).
    #[must_use]
    pub fn expression_text(&self) -> &str {
        match self {
            Self::Lowered {
                expression_text, ..
            } => expression_text,
            #[cfg(feature = "expression")]
            Self::CelExpression {
                expression_text, ..
            } => expression_text,
        }
    }
}

/// The root segment of each field path, once each, in first-seen order, and
/// the paths that read them.
///
/// CEL resolves `source.name` as member `name` of the variable `source`, so the context
/// must declare `source` as the whole object, not a variable called `source.name`.
#[cfg(feature = "expression")]
fn context_roots(fields: Vec<String>) -> Result<(Vec<String>, grippo::json::Paths), String> {
    let mut roots: Vec<String> = Vec::with_capacity(fields.len());
    for field in fields {
        let root = field.split('.').next().unwrap_or_default();
        if !roots.iter().any(|r| r == root) {
            roots.push(root.to_owned());
        }
    }
    let paths = roots
        .iter()
        .map(|root| grippo::path::Path::from_keys([root.as_str()]))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("filter field: {e}"))?;
    Ok((roots, grippo::json::Paths::new(paths)))
}

#[cfg(test)]
thread_local! {
    /// Filter evaluations on this thread, for tests that count them.
    static EVALUATIONS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Filter evaluations on this thread so far.
#[cfg(all(test, feature = "sink-stack", feature = "transport-memory"))]
pub(crate) fn evaluations() -> u64 {
    EVALUATIONS.with(std::cell::Cell::get)
}

/// CEL payloads a filter couldn't judge: over the size cap, or not evaluable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct CelMisses {
    pub(super) skips: u64,
    pub(super) errors: u64,
}

thread_local! {
    /// The CEL misses held back while a sender's dead-letter screen runs,
    /// `None` outside one.
    static HELD: std::cell::Cell<Option<CelMisses>> = const { std::cell::Cell::new(None) };
}

/// Run `screen` holding back its CEL misses, and return them with its result.
/// The send that follows a kept record counts its own, so the screen counts
/// only the misses of a record it takes out.
pub(super) fn holding_misses<R>(screen: impl FnOnce() -> R) -> (R, CelMisses) {
    let outer = HELD.replace(Some(CelMisses::default()));
    let result = screen();
    let held = HELD.replace(outer).unwrap_or_default();
    (result, held)
}

/// Count `misses` in `transport_filter_cel_payload_skip_total` and
/// `transport_filter_cel_eval_errors_total`.
pub(super) fn count_cel_misses(misses: CelMisses) {
    #[cfg(feature = "metrics")]
    {
        if misses.skips > 0 {
            metrics::counter!("transport_filter_cel_payload_skip_total").increment(misses.skips);
        }
        if misses.errors > 0 {
            metrics::counter!("transport_filter_cel_eval_errors_total").increment(misses.errors);
        }
    }
    #[cfg(not(feature = "metrics"))]
    let _ = misses;
}

/// Count one miss now, or hold it back while a screen is running.
#[cfg(feature = "expression")]
fn miss(add: CelMisses) {
    let held = HELD.with(|held| match held.get() {
        Some(n) => {
            held.set(Some(CelMisses {
                skips: n.skips + add.skips,
                errors: n.errors + add.errors,
            }));
            true
        }
        None => false,
    });
    if !held {
        count_cel_misses(add);
    }
}

#[cfg(feature = "expression")]
thread_local! {
    /// This thread's scratch for reading a payload's fields.
    static SLOTS: std::cell::RefCell<grippo::json::Slots> =
        const { std::cell::RefCell::new(grippo::json::Slots::new()) };
}

/// Evaluate a Tier 2/3 CEL expression against a JSON payload.
///
/// Every field is read in one pass over the payload. Per call, the allocations
/// are the context's `Vec` and each found field's `serde_json::Value`, and the
/// field names are borrowed from the filter.
///
/// A payload over `max_payload_bytes`, or one the program can't evaluate to a
/// bool, takes `on_error`: no action for `pass`, the rule's for `match`.
#[cfg(feature = "expression")]
fn evaluate_cel(
    payload: &[u8],
    program: &cel::Program,
    fields: &[String],
    paths: &grippo::json::Paths,
    action: FilterAction,
    max_payload_bytes: usize,
    on_error: CelOnError,
) -> Option<FilterAction> {
    let missed = |add: CelMisses| {
        miss(add);
        (on_error == CelOnError::Match).then_some(action)
    };
    // Gate 2: skip oversized payloads. Data-driven CEL cost scales with
    // payload size -- caps the worst case.
    if payload.len() > max_payload_bytes {
        return missed(CelMisses {
            skips: 1,
            errors: 0,
        });
    }

    let extracted: Vec<(&String, serde_json::Value)> = SLOTS.with_borrow_mut(|slots| {
        let values = paths.read_with(payload, slots);
        fields
            .iter()
            .zip(values.iter())
            .filter_map(|(field, slot)| {
                let raw = slot.found()?;
                Some((field, sonic_rs::from_str(raw.text()).ok()?))
            })
            .collect()
    });

    // `build_context` takes `(&String, &JsonValue)`. `extracted.iter()` yields
    // `&(&String, JsonValue)`, so we re-borrow the value to match.
    let error = CelMisses {
        skips: 0,
        errors: 1,
    };
    let Ok(ctx) = crate::expression::build_context(extracted.iter().map(|(k, v)| (*k, v))) else {
        return missed(error);
    };
    match program.execute(&ctx) {
        Ok(cel::Value::Bool(true)) => Some(action),
        Ok(cel::Value::Bool(false)) => None,
        _ => missed(error),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `has` and `!has` read a top-level key however JSON spells it, and
    /// never a value, a nested key or a key inside a string.
    #[test]
    fn tier1_has_reads_every_spelling_of_a_top_level_key() {
        let config = TransportFilterTierConfig::default();
        let has = CompiledFilter::from_expression(
            "has(k)",
            FilterAction::Drop,
            FilterDirection::In,
            &config,
        )
        .unwrap();
        let not_has = CompiledFilter::from_expression(
            "!has(k)",
            FilterAction::Drop,
            FilterDirection::In,
            &config,
        )
        .unwrap();
        let cases: [(&[u8], bool); 14] = [
            (br#"{"k":1}"#, true),
            (b"\xEF\xBB\xBF{\"k\":1}", true),
            (b"\xEF\xBB\xBF{\"a\":1}", false),
            (br#"{"k" :1}"#, true),
            (b"{\"k\"\n:\t1}", true),
            (br#"{"a":1, "k" : 2}"#, true),
            (br#"{"\u006b":1}"#, true),
            (br#"{"a":"k"}"#, false),
            (br#"{"a":"k" , "b":1}"#, false),
            (br#"{"a":{"k":1}}"#, false),
            (br#"{"a":"\"k\": x"}"#, false),
            (br#"{"kk":1}"#, false),
            (br#"{"p":"C:\\Windows\\k"}"#, false),
            (b"{}", false),
        ];
        for (payload, present) in cases {
            let text = String::from_utf8_lossy(payload);
            assert_eq!(has.evaluate(payload).is_some(), present, "has(k) on {text}");
            assert_eq!(
                not_has.evaluate(payload).is_some(),
                !present,
                "!has(k) on {text}"
            );
        }
    }

    #[test]
    fn tier1_equals_matches_an_escaped_literal() {
        let filter = CompiledFilter::from_expression(
            r#"path == "C:\\temp""#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.tier(), FilterTier::Tier1);
        assert_eq!(
            filter.evaluate(br#"{"path":"C:\\temp"}"#),
            Some(FilterAction::Drop)
        );
        assert_eq!(filter.evaluate(br#"{"path":"C:\\\\temp"}"#), None);
    }

    #[test]
    fn tier1_field_exists_matches() {
        let filter = CompiledFilter::from_expression(
            "has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"_table":"events","id":1}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_field_exists_no_match() {
        let filter = CompiledFilter::from_expression(
            "has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.evaluate(br#"{"host":"web1","id":1}"#), None);
    }

    /// Regression: Tier-1 used raw memmem over the whole payload, so a
    /// `"_table":` literal appearing inside a string VALUE would falsely
    /// trigger `has(_table)`. The evaluator iterates hits and only counts
    /// ones at JSON-structural positions (outside any string value).
    #[test]
    fn tier1_field_exists_ignores_match_inside_string_value() {
        let filter = CompiledFilter::from_expression(
            "has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        // The substring `"_table":` appears inside the description VALUE,
        // not as a real property name. Must not match.
        let payload = br#"{"description":"the doc says \"_table\":\"events\" but i have no such key","id":1}"#;
        assert_eq!(filter.evaluate(payload), None);

        // Same key as a real property is still matched.
        let payload = br#"{"description":"see below","_table":"events","id":1}"#;
        assert_eq!(filter.evaluate(payload), Some(FilterAction::Drop));
    }

    /// Mirror regression for `!has(field)`: a memmem hit inside a string
    /// VALUE must NOT cause `!has(field)` to fail.
    #[test]
    fn tier1_field_not_exists_ignores_match_inside_string_value() {
        let filter = CompiledFilter::from_expression(
            "!has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        // Substring appears inside description. Field is genuinely absent.
        let payload = br#"{"description":"docs mention \"_table\":\"x\" only","id":1}"#;
        assert_eq!(filter.evaluate(payload), Some(FilterAction::Drop));

        // Field genuinely present at structural position.
        let payload = br#"{"_table":"events","id":1}"#;
        assert_eq!(filter.evaluate(payload), None);
    }

    #[test]
    fn tier1_field_not_exists_matches() {
        let filter = CompiledFilter::from_expression(
            "!has(_internal)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"host":"web1"}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_field_equals_matches() {
        let filter = CompiledFilter::from_expression(
            r#"status == "poison""#,
            FilterAction::Dlq,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"status":"poison","data":"x"}"#),
            Some(FilterAction::Dlq)
        );
    }

    #[test]
    fn tier1_field_equals_no_match() {
        let filter = CompiledFilter::from_expression(
            r#"status == "poison""#,
            FilterAction::Dlq,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.evaluate(br#"{"status":"healthy","data":"x"}"#), None);
    }

    #[test]
    fn tier1_field_not_equals_matches() {
        let filter = CompiledFilter::from_expression(
            r#"source != "trusted""#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"source":"untrusted"}"#),
            Some(FilterAction::Drop)
        );
    }

    /// `!=` on a missing field is an error, as in cel, so `cel_on_error`
    /// decides: no action under `pass`, the rule's under `match`.
    #[test]
    fn tier1_not_equals_on_a_missing_field_takes_on_error() {
        for (on_error, expected) in [
            (CelOnError::Pass, None),
            (CelOnError::Match, Some(FilterAction::Drop)),
        ] {
            let config = TransportFilterTierConfig {
                cel_on_error: on_error,
                ..TransportFilterTierConfig::default()
            };
            let filter = CompiledFilter::from_expression(
                r#"source != "trusted""#,
                FilterAction::Drop,
                FilterDirection::In,
                &config,
            )
            .unwrap();
            assert_eq!(filter.tier(), FilterTier::Tier1);
            assert_eq!(
                filter.evaluate(br#"{"other":"value"}"#),
                expected,
                "{on_error:?}"
            );
        }
    }

    #[test]
    fn tier1_starts_with_matches() {
        let filter = CompiledFilter::from_expression(
            r#"host.startsWith("prod-")"#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"host":"prod-web01"}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_starts_with_no_match() {
        let filter = CompiledFilter::from_expression(
            r#"host.startsWith("prod-")"#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.evaluate(br#"{"host":"dev-web01"}"#), None);
    }

    #[test]
    fn tier1_ends_with_matches() {
        let filter = CompiledFilter::from_expression(
            r#"name.endsWith(".log")"#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"name":"app.log"}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_contains_matches() {
        let filter = CompiledFilter::from_expression(
            r#"path.contains("/api/")"#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"path":"/v1/api/users"}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_dotted_path_matches() {
        let filter = CompiledFilter::from_expression(
            r#"metadata.source == "aws""#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(
            filter.evaluate(br#"{"metadata":{"source":"aws"},"id":1}"#),
            Some(FilterAction::Drop)
        );
    }

    #[test]
    fn tier1_non_json_payload_no_match() {
        let filter = CompiledFilter::from_expression(
            "has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.evaluate(b"not json at all {{{"), None);
    }

    #[test]
    fn tier1_empty_payload_no_match() {
        let filter = CompiledFilter::from_expression(
            "has(_table)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.evaluate(b""), None);
    }

    #[test]
    fn tier_accessor() {
        let filter = CompiledFilter::from_expression(
            "has(x)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.tier(), FilterTier::Tier1);
    }

    #[test]
    fn action_accessor() {
        let filter = CompiledFilter::from_expression(
            "has(x)",
            FilterAction::Dlq,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.action(), FilterAction::Dlq);
    }

    #[test]
    fn expression_text_accessor() {
        let filter = CompiledFilter::from_expression(
            "has(my_field)",
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        assert_eq!(filter.expression_text(), "has(my_field)");
    }

    #[test]
    fn tier2_rejected_without_opt_in() {
        let result = CompiledFilter::from_expression(
            r#"tags == owner && source != "internal""#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        );
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.contains("Tier 2"), "{err}");
    }

    /// A rule on a nested field reads it through its root object, and a flat field as before.
    #[cfg(feature = "expression")]
    #[test]
    fn cel_rules_read_nested_and_flat_fields() {
        let tiers = TransportFilterTierConfig {
            allow_cel_filters_in: true,
            ..TransportFilterTierConfig::default()
        };
        // (expression, payload, dropped)
        let cases: [(&str, &[u8], bool); 7] = [
            (
                r#"source.name == "dns" && event.n > 5"#,
                br#"{"source":{"name":"dns"},"event":{"n":7}}"#,
                true,
            ),
            (
                r#"source.name == "dns" && event.n > 5"#,
                br#"{"source":{"name":"dns"},"event":{"n":3}}"#,
                false,
            ),
            (
                r#"source.name == "dns" && event.n > 5"#,
                br#"{"source":{"name":"app"},"event":{"n":7}}"#,
                false,
            ),
            (
                r#"a.b.c == "x" && a.d > 1"#,
                br#"{"a":{"b":{"c":"x"},"d":2}}"#,
                true,
            ),
            (
                r#"severity > 3 && source != "internal""#,
                br#"{"severity":5,"source":"edge"}"#,
                true,
            ),
            (
                r#"severity > 3 && source != "internal""#,
                br#"{"severity":5,"source":"internal"}"#,
                false,
            ),
            // A record without the root declares no variable, so the rule cannot match and it passes.
            (
                r#"source.name == "dns" && event.n > 5"#,
                br#"{"event":{}}"#,
                false,
            ),
        ];
        for (expr, payload, dropped) in cases {
            let filter = CompiledFilter::from_expression(
                expr,
                FilterAction::Drop,
                FilterDirection::In,
                &tiers,
            )
            .unwrap();
            assert_eq!(
                filter.evaluate(payload).is_some(),
                dropped,
                "{expr} on {}",
                String::from_utf8_lossy(payload)
            );
        }
    }

    /// An allow-list written as a negated drop: with `cel_on_error: match` a
    /// payload it can't judge is dropped, and with `pass` it goes through.
    #[cfg(feature = "expression")]
    #[test]
    fn cel_on_error_decides_a_payload_the_rule_cannot_judge() {
        use crate::transport::filter::FilterBudget;
        let small_cap = FilterBudget {
            max_payload_bytes: 64,
            ..FilterBudget::default()
        };
        let allow_high = r#"!(severity == "high")"#;
        // CEL, so the size cap applies: grippo refuses a ternary.
        let allow_high_cel = r#"!(severity == "high" ? true : false)"#;
        let allow_above_3 = "!(severity > 3)";
        let big = format!(r#"{{"severity":"high","pad":"{}"}}"#, "x".repeat(100));
        // (case, expression, payload, dropped under pass, dropped under match)
        let cases: [(&str, &str, &[u8], bool, bool); 7] = [
            (
                "kept: high",
                allow_high,
                br#"{"severity":"high"}"#,
                false,
                false,
            ),
            (
                "dropped: low",
                allow_high,
                br#"{"severity":"low"}"#,
                true,
                true,
            ),
            ("field missing", allow_high, br#"{"other":1}"#, false, true),
            ("kept: 5", allow_above_3, br#"{"severity":5}"#, false, false),
            (
                "a string against a number",
                allow_above_3,
                br#"{"severity":"high"}"#,
                false,
                true,
            ),
            (
                "over the size cap",
                allow_high_cel,
                big.as_bytes(),
                false,
                true,
            ),
            (
                "lowered: no size cap",
                allow_high,
                big.as_bytes(),
                false,
                false,
            ),
        ];
        for on_error in [CelOnError::Pass, CelOnError::Match] {
            let tiers = TransportFilterTierConfig {
                allow_cel_filters_in: true,
                budget: small_cap.clone(),
                cel_on_error: on_error,
                ..TransportFilterTierConfig::default()
            };
            for (case, expr, payload, dropped_pass, dropped_match) in cases {
                let filter = CompiledFilter::from_expression(
                    expr,
                    FilterAction::Drop,
                    FilterDirection::In,
                    &tiers,
                )
                .unwrap();
                let want = match on_error {
                    CelOnError::Pass => dropped_pass,
                    CelOnError::Match => dropped_match,
                };
                assert_eq!(
                    filter.evaluate(payload).is_some(),
                    want,
                    "{on_error:?}: {case}"
                );
            }
        }
    }

    /// The rejection names the cascade key an operator sets to open the gate.
    #[test]
    fn tier_gate_rejection_names_the_transport_filter_tiers_key() {
        let cases = [
            (
                "tags == owner",
                FilterDirection::In,
                "transport.filter_tiers.allow_cel_filters_in: true",
            ),
            (
                r#"tag.matches("^prod-")"#,
                FilterDirection::Out,
                "transport.filter_tiers.allow_complex_filters_out: true",
            ),
        ];
        for (expr, direction, key) in cases {
            let err = CompiledFilter::from_expression(
                expr,
                FilterAction::Drop,
                direction,
                &TransportFilterTierConfig::default(),
            )
            .unwrap_err();
            assert!(err.contains(key), "{expr}: error must name {key}: {err}");
        }
    }
}
