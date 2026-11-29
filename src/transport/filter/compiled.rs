// Project:   scalo
// File:      src/transport/filter/compiled.rs
// Purpose:   Compiled filter variants with Tier 1 SIMD evaluation
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Compiled filter representations and evaluation logic.
//!
//! Tier 1 filters execute as direct `sonic_rs::get_from_slice()` field
//! extraction + string comparison. No CEL engine, no allocation beyond
//! the extracted field value. ~50-100ns per message.

use super::classify::{ClassifyResult, Tier1Op};
#[cfg(feature = "expression")]
use super::config::CelOnError;
use super::config::{FilterAction, FilterDirection, FilterTier, TransportFilterTierConfig};

/// A compiled filter ready for hot-path evaluation.
///
/// Tier 1 variants bypass the CEL engine entirely -- they use SIMD JSON
/// field extraction via `sonic_rs::get_from_str()` (zero-copy &str path,
/// no UTF-8 revalidation per call).
///
/// `FieldExists` / `FieldNotExists` for single-segment paths use a
/// pre-compiled `memchr::memmem::Finder` to detect the `"key":` substring
/// in raw bytes, bypassing the JSON parser entirely (~10-20ns vs ~200ns).
#[derive(Debug)]
pub enum CompiledFilter {
    // Tier 1 -- SIMD field ops
    FieldExists {
        field: String,
        path: Vec<String>,
        /// Pre-compiled memmem finder for the `"field":` byte pattern.
        /// Used as a fast-path when the path is a single segment (no nested).
        /// `None` for nested paths -- falls back to sonic-rs.
        needle: Option<memchr::memmem::Finder<'static>>,
        action: FilterAction,
        expression_text: String,
    },
    FieldNotExists {
        field: String,
        path: Vec<String>,
        needle: Option<memchr::memmem::Finder<'static>>,
        action: FilterAction,
        expression_text: String,
    },
    FieldEquals {
        field: String,
        path: Vec<String>,
        value: String,
        action: FilterAction,
        expression_text: String,
    },
    FieldNotEquals {
        field: String,
        path: Vec<String>,
        value: String,
        action: FilterAction,
        expression_text: String,
    },
    FieldStartsWith {
        field: String,
        path: Vec<String>,
        prefix: String,
        action: FilterAction,
        expression_text: String,
    },
    FieldEndsWith {
        field: String,
        path: Vec<String>,
        suffix: String,
        action: FilterAction,
        expression_text: String,
    },
    FieldContains {
        field: String,
        path: Vec<String>,
        substring: String,
        action: FilterAction,
        expression_text: String,
    },
    // Tier 2/3 -- CEL expression (feature-gated)
    #[cfg(feature = "expression")]
    CelExpression {
        program: cel::Program,
        /// The top-level keys the expression reads. A nested path such as `source.name` is
        /// read through its root, so CEL gets the whole `source` object to select from.
        fields: Vec<String>,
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
        let classification = super::classify::classify(expr)?;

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

        match classification {
            ClassifyResult::Tier1(op) => Ok(Self::from_tier1_op(op, action, expression_text)),
            #[cfg(feature = "expression")]
            ClassifyResult::Tier2 { fields } => {
                super::budget::check_static_budget(expr, &tier_config.budget)
                    .map_err(|e| e.to_string())?;
                let program = crate::expression::compile(expr)
                    .map_err(|e| format!("CEL compilation failed: {e}"))?;
                Ok(Self::CelExpression {
                    program,
                    fields: context_roots(fields),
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
                Ok(Self::CelExpression {
                    program,
                    fields: context_roots(fields),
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

    fn from_tier1_op(op: Tier1Op, action: FilterAction, expression_text: String) -> Self {
        match op {
            Tier1Op::FieldExists { field } => {
                let path = split_field_path(&field);
                let needle = build_field_needle(&path);
                Self::FieldExists {
                    field,
                    path,
                    needle,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldNotExists { field } => {
                let path = split_field_path(&field);
                let needle = build_field_needle(&path);
                Self::FieldNotExists {
                    field,
                    path,
                    needle,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldEquals { field, value } => {
                let path = split_field_path(&field);
                Self::FieldEquals {
                    field,
                    path,
                    value,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldNotEquals { field, value } => {
                let path = split_field_path(&field);
                Self::FieldNotEquals {
                    field,
                    path,
                    value,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldStartsWith { field, prefix } => {
                let path = split_field_path(&field);
                Self::FieldStartsWith {
                    field,
                    path,
                    prefix,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldEndsWith { field, suffix } => {
                let path = split_field_path(&field);
                Self::FieldEndsWith {
                    field,
                    path,
                    suffix,
                    action,
                    expression_text,
                }
            }
            Tier1Op::FieldContains { field, substring } => {
                let path = split_field_path(&field);
                Self::FieldContains {
                    field,
                    path,
                    substring,
                    action,
                    expression_text,
                }
            }
        }
    }

    /// Evaluate this filter against a raw JSON payload.
    ///
    /// Returns `Some(action)` if the filter matches, `None` otherwise.
    /// Tier 1: SIMD field extraction via `sonic_rs::get_from_slice()`.
    ///
    /// Zero-copy hot path: uses stack arrays for path segments (no Vec
    /// allocation per message). Single-segment fields are the common case.
    #[inline]
    #[must_use]
    pub fn evaluate(&self, payload: &[u8]) -> Option<FilterAction> {
        #[cfg(test)]
        EVALUATIONS.with(|n| n.set(n.get() + 1));
        match self {
            Self::FieldExists {
                path,
                needle,
                action,
                ..
            } => {
                // Fast path for single-segment fields: a pre-compiled memmem
                // Finder, about 10-20 ns against about 200 ns for sonic-rs.
                if let Some(n) = needle {
                    return has_top_level_key(payload, n, path).then_some(*action);
                }
                // Slow path: nested field, use sonic-rs
                with_path_refs(path, |refs| {
                    sonic_rs::get_from_slice(payload, refs)
                        .is_ok()
                        .then_some(*action)
                })
            }
            Self::FieldNotExists {
                path,
                needle,
                action,
                ..
            } => {
                if let Some(n) = needle {
                    return (!has_top_level_key(payload, n, path)).then_some(*action);
                }
                with_path_refs(path, |refs| {
                    sonic_rs::get_from_slice(payload, refs)
                        .is_err()
                        .then_some(*action)
                })
            }
            Self::FieldEquals {
                path,
                value,
                action,
                ..
            } => with_path_refs(path, |refs| {
                let lv = sonic_rs::get_from_slice(payload, refs).ok()?;
                let field_val = extract_string_value(&lv);
                (field_val == value.as_str()).then_some(*action)
            }),
            Self::FieldNotEquals {
                path,
                value,
                action,
                ..
            } => with_path_refs(path, |refs| match sonic_rs::get_from_slice(payload, refs) {
                Ok(lv) => {
                    let field_val = extract_string_value(&lv);
                    (field_val != value.as_str()).then_some(*action)
                }
                // Field missing -> not equal to anything -> match
                Err(_) => Some(*action),
            }),
            Self::FieldStartsWith {
                path,
                prefix,
                action,
                ..
            } => with_path_refs(path, |refs| {
                let lv = sonic_rs::get_from_slice(payload, refs).ok()?;
                let field_val = extract_string_value(&lv);
                field_val.starts_with(prefix.as_str()).then_some(*action)
            }),
            Self::FieldEndsWith {
                path,
                suffix,
                action,
                ..
            } => with_path_refs(path, |refs| {
                let lv = sonic_rs::get_from_slice(payload, refs).ok()?;
                let field_val = extract_string_value(&lv);
                field_val.ends_with(suffix.as_str()).then_some(*action)
            }),
            Self::FieldContains {
                path,
                substring,
                action,
                ..
            } => with_path_refs(path, |refs| {
                let lv = sonic_rs::get_from_slice(payload, refs).ok()?;
                let field_val = extract_string_value(&lv);
                field_val.contains(substring.as_str()).then_some(*action)
            }),
            #[cfg(feature = "expression")]
            Self::CelExpression {
                program,
                fields,
                action,
                max_payload_bytes,
                on_error,
                ..
            } => evaluate_cel(
                payload,
                program,
                fields,
                *action,
                *max_payload_bytes,
                *on_error,
            ),
        }
    }

    /// The action this filter takes on a payload it can't read at all: a CEL
    /// rule's under `cel_on_error: match`, otherwise none.
    #[cfg(feature = "expression")]
    #[must_use]
    pub(super) fn unreadable_action(&self) -> Option<FilterAction> {
        match self {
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
            Self::FieldExists { .. }
            | Self::FieldNotExists { .. }
            | Self::FieldEquals { .. }
            | Self::FieldNotEquals { .. }
            | Self::FieldStartsWith { .. }
            | Self::FieldEndsWith { .. }
            | Self::FieldContains { .. } => FilterTier::Tier1,
            #[cfg(feature = "expression")]
            Self::CelExpression { tier, .. } => *tier,
        }
    }

    /// Get the filter's action.
    #[must_use]
    pub fn action(&self) -> FilterAction {
        match self {
            Self::FieldExists { action, .. }
            | Self::FieldNotExists { action, .. }
            | Self::FieldEquals { action, .. }
            | Self::FieldNotEquals { action, .. }
            | Self::FieldStartsWith { action, .. }
            | Self::FieldEndsWith { action, .. }
            | Self::FieldContains { action, .. } => *action,
            #[cfg(feature = "expression")]
            Self::CelExpression { action, .. } => *action,
        }
    }

    /// Get the original expression text (for logging/debug).
    #[must_use]
    pub fn expression_text(&self) -> &str {
        match self {
            Self::FieldExists {
                expression_text, ..
            }
            | Self::FieldNotExists {
                expression_text, ..
            }
            | Self::FieldEquals {
                expression_text, ..
            }
            | Self::FieldNotEquals {
                expression_text, ..
            }
            | Self::FieldStartsWith {
                expression_text, ..
            }
            | Self::FieldEndsWith {
                expression_text, ..
            }
            | Self::FieldContains {
                expression_text, ..
            } => expression_text,
            #[cfg(feature = "expression")]
            Self::CelExpression {
                expression_text, ..
            } => expression_text,
        }
    }
}

/// The root segment of each field path, once each, in first-seen order.
///
/// CEL resolves `source.name` as member `name` of the variable `source`, so the context
/// must declare `source` as the whole object, not a variable called `source.name`.
#[cfg(feature = "expression")]
fn context_roots(fields: Vec<String>) -> Vec<String> {
    let mut roots: Vec<String> = Vec::with_capacity(fields.len());
    for field in fields {
        let root = field.split('.').next().unwrap_or_default();
        if !roots.iter().any(|r| r == root) {
            roots.push(root.to_owned());
        }
    }
    roots
}

/// Split a dotted field path into segments for `sonic_rs::get_from_slice()`.
fn split_field_path(field: &str) -> Vec<String> {
    field.split('.').map(String::from).collect()
}

/// First memmem `hits` position at a **top-level structural position** --
/// outside any string AND at object depth 1 (immediate child of the root).
///
/// Tier-1 `FieldExists` / `FieldNotExists` scan raw bytes for `"key"`, which
/// can also occur inside a string VALUE (e.g. `{"d":"my \"key\": stuff"}`).
/// Walking once and tracking string-state + depth rejects those false hits.
///
/// Strict CEL semantics: `has(_table)` on `{"data":{"_table":"events"}}`
/// must NOT match -- `_table` is at depth 2, not the implicit root. Matching
/// anywhere outside string values broke this for routed messages where the
/// same field name commonly appears nested in user data.
#[inline]
fn first_structural_hit(payload: &[u8], hits: impl IntoIterator<Item = usize>) -> Option<usize> {
    let mut in_string = false;
    let mut depth: i32 = 0;
    let mut walk = 0usize;
    for hit in hits {
        while walk < hit {
            let b = payload[walk];
            if in_string {
                if b == b'"' {
                    let mut bs = 0usize;
                    let mut k = walk;
                    while k > 0 && payload[k - 1] == b'\\' {
                        bs += 1;
                        k -= 1;
                    }
                    if bs.is_multiple_of(2) {
                        in_string = false;
                    }
                }
            } else {
                match b {
                    b'"' => in_string = true,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
            }
            walk += 1;
        }
        // Hit is "<field>"; the JSON key is at the same depth as
        // its containing object, so depth == 1 means top-level.
        if !in_string && depth == 1 {
            return Some(hit);
        }
    }
    None
}

/// Build a memmem Finder for a single-segment field name. Returns `None`
/// for nested paths (those fall back to sonic-rs).
///
/// The needle is `"<field>"`, about 10-20 ns a search against about 200 ns
/// for sonic-rs. [`has_top_level_key`] decides what a hit means.
fn build_field_needle(path: &[String]) -> Option<memchr::memmem::Finder<'static>> {
    if path.len() != 1 {
        return None;
    }
    let pattern = format!("\"{}\"", path[0]);
    Some(memchr::memmem::Finder::new(&pattern.into_bytes()).into_owned())
}

/// Whether `payload`'s root object has the key `needle` spells, under
/// `has(field)` semantics.
///
/// A hit counts only where a colon follows, so it is a key and not a value,
/// and only at the top level outside any string ([`first_structural_hit`]).
/// A field name is word characters, which only a `\u` escape spells another
/// way, so with no hit and a `\u` in the payload, sonic-rs decides.
fn has_top_level_key(payload: &[u8], needle: &memchr::memmem::Finder<'_>, path: &[String]) -> bool {
    let end = needle.needle().len();
    let keys = needle
        .find_iter(payload)
        .filter(|&at| colon_follows(&payload[at + end..]));
    if first_structural_hit(payload, keys).is_some() {
        return true;
    }
    memchr::memmem::find(payload, b"\\u").is_some()
        && with_path_refs(path, |refs| sonic_rs::get_from_slice(payload, refs).is_ok())
}

/// Whether the first byte of `rest` past JSON whitespace is a colon.
fn colon_follows(rest: &[u8]) -> bool {
    rest.iter()
        .find(|b| !matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        == Some(&b':')
}

/// Extract a string value from a `sonic_rs::LazyValue` as a borrowed `&str`.
///
/// For string values without escapes, returns a zero-copy reference into the
/// raw payload (most common case). For escaped strings, falls back to
/// `as_str()` which un-escapes. For non-string values (numbers, booleans),
/// returns the raw JSON representation.
///
/// **Hot path:** uses `is_str()` to fast-check string type, then `memchr` for
/// SIMD-accelerated escape detection. Zero allocation in the common case.
fn extract_string_value<'a>(lv: &'a sonic_rs::LazyValue<'a>) -> std::borrow::Cow<'a, str> {
    use sonic_rs::JsonValueTrait;
    let raw = lv.as_raw_str();

    if lv.is_str() {
        // Strip the quotes -- sonic-rs guarantees raw is `"..."` for string values
        let bytes = raw.as_bytes();
        if bytes.len() >= 2 && bytes[0] == b'"' && bytes[bytes.len() - 1] == b'"' {
            let inner = &raw[1..raw.len() - 1];
            // SIMD escape detection via memchr
            if memchr::memchr(b'\\', inner.as_bytes()).is_none() {
                return std::borrow::Cow::Borrowed(inner);
            }
            // Has escapes -- un-escape via sonic-rs as_str
            if let Some(s) = lv.as_str() {
                return std::borrow::Cow::Owned(s.to_string());
            }
        }
    }

    // Non-string value (number, bool, null): return raw representation
    std::borrow::Cow::Borrowed(raw)
}

/// Call `f` with a `&[&str]` slice over the field path.
///
/// Zero-allocation hot path: stack arrays for paths up to 4 segments deep
/// (covers >99% of real-world filter expressions). Falls back to a heap
/// allocation only for paths deeper than 4 segments.
#[inline]
fn with_path_refs<R>(path: &[String], f: impl FnOnce(&[&str]) -> R) -> R {
    match path.len() {
        0 => f(&[]),
        1 => f(&[path[0].as_str()]),
        2 => f(&[path[0].as_str(), path[1].as_str()]),
        3 => f(&[path[0].as_str(), path[1].as_str(), path[2].as_str()]),
        4 => f(&[
            path[0].as_str(),
            path[1].as_str(),
            path[2].as_str(),
            path[3].as_str(),
        ]),
        _ => {
            let refs: Vec<&str> = path.iter().map(String::as_str).collect();
            f(refs.as_slice())
        }
    }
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

/// Evaluate a Tier 2/3 CEL expression against a JSON payload.
///
/// Allocation profile per call:
///   - One `Vec<(&String, serde_json::Value)>` of length up to `fields.len()`
///     -- small, on a hot path with typically 1-5 fields.
///   - Per field: one `Vec<&str>` for the dotted path split, plus the
///     `serde_json::Value` tree produced by `from_str`.
///
/// The field NAMES are not cloned -- they reference the
/// `CompiledFilter::fields` storage, which lives as long as the filter. A
/// `HashMap<String, Value>` per call would clone every field name, and at
/// PB/hr rates that allocator pressure shows up as tail-latency spikes.
///
/// A payload over `max_payload_bytes`, or one the program can't evaluate to a
/// bool, takes `on_error`: no action for `pass`, the rule's for `match`.
#[cfg(feature = "expression")]
fn evaluate_cel(
    payload: &[u8],
    program: &cel::Program,
    fields: &[String],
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

    let mut extracted: Vec<(&String, serde_json::Value)> = Vec::with_capacity(fields.len());
    for field in fields {
        let path: Vec<&str> = field.split('.').collect();
        if let Ok(lv) = sonic_rs::get_from_slice(payload, path.as_slice())
            && let Ok(v) = sonic_rs::from_str::<serde_json::Value>(lv.as_raw_str())
        {
            extracted.push((field, v));
        }
    }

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
        let cases: [(&[u8], bool); 12] = [
            (br#"{"k":1}"#, true),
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

    /// `first_structural_hit` returns hits only at depth 1
    /// (top-level child) AND outside any string. Nested hits skipped.
    #[test]
    fn first_structural_hit_only_matches_top_level() {
        let needle = memchr::memmem::Finder::new(b"\"_table\":");

        // Top-level -- match.
        let top = br#"{"_table":"events"}"#;
        let hits: Vec<usize> = needle.find_iter(top).collect();
        assert_eq!(first_structural_hit(top, hits), Some(1));

        // Nested at depth 2 -- no match.
        let nested = br#"{"data":{"_table":"events"}}"#;
        let hits: Vec<usize> = needle.find_iter(nested).collect();
        assert!(!hits.is_empty(), "memmem must find the nested key");
        assert_eq!(first_structural_hit(nested, hits), None);

        // Hit inside a string value -- no match (well-formed JSON
        // would escape the `"`, but defence-in-depth either way).
        let in_value = br#"{"d":"\"_table\":x"}"#;
        let hits: Vec<usize> = needle.find_iter(in_value).collect();
        assert_eq!(first_structural_hit(in_value, hits), None);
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

    #[test]
    fn tier1_field_not_equals_missing_field_matches() {
        let filter = CompiledFilter::from_expression(
            r#"source != "trusted""#,
            FilterAction::Drop,
            FilterDirection::In,
            &TransportFilterTierConfig::default(),
        )
        .unwrap();
        // Missing field is not equal to "trusted"
        assert_eq!(
            filter.evaluate(br#"{"other":"value"}"#),
            Some(FilterAction::Drop)
        );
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
            r#"severity > 3 && source != "internal""#,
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
        let allow_above_3 = "!(severity > 3)";
        let big = format!(r#"{{"severity":"high","pad":"{}"}}"#, "x".repeat(100));
        // (case, expression, payload, dropped under pass, dropped under match)
        let cases: [(&str, &str, &[u8], bool, bool); 6] = [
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
            ("over the size cap", allow_high, big.as_bytes(), false, true),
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
                "severity > 3",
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

    #[test]
    fn split_field_path_simple() {
        assert_eq!(split_field_path("_table"), vec!["_table"]);
    }

    #[test]
    fn split_field_path_nested() {
        assert_eq!(
            split_field_path("metadata.source"),
            vec!["metadata", "source"]
        );
    }

    #[test]
    fn split_field_path_deep() {
        assert_eq!(split_field_path("a.b.c.d"), vec!["a", "b", "c", "d"]);
    }
}
