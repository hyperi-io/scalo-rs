// Project:   scalo
// File:      src/expression/evaluator.rs
// Purpose:   CEL expression compile / evaluate / validate wrappers
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Core CEL expression operations -- compile, evaluate, validate.
//!
//! Every compile path enforces the expression profile, then hands the text to
//! grippo, which lowers what it can and runs the rest on cel-rust, the code the
//! transport filters and rule sets run.
//!
//! # Profile Configuration
//!
//! When the `config` feature is enabled alongside `expression`, the profile
//! is loaded automatically from the config cascade under the `expression`
//! key. Applications can set overrides in their `settings.yaml`:
//!
//! ```yaml
//! expression:
//!   allow_regex: true
//!   allow_iteration: false
//!   allow_time: false
//! ```
//!
//! Without the `config` feature (or before `config::setup()` is called),
//! [`ProfileConfig::default()`] is used -- all restrictions active.
//!
//! # Usage
//!
//! ```rust
//! use scalo::expression::{compile, evaluate, evaluate_condition, validate};
//! use std::collections::HashMap;
//! use serde_json::json;
//!
//! // Validate before storing (UI pre-submit)
//! assert!(validate(r#"severity == "critical""#).is_empty());
//!
//! // One-shot evaluation
//! let mut data = HashMap::new();
//! data.insert("severity".into(), json!("critical"));
//! let result = evaluate(r#"severity == "critical""#, &data).unwrap();
//! assert_eq!(result, json!(true));
//!
//! // Boolean condition (missing fields -> false)
//! let empty = HashMap::new();
//! assert!(!evaluate_condition(r#"severity == "critical""#, &empty));
//!
//! // Compile once, evaluate many (hot path)
//! let expression = compile("amount > threshold").unwrap();
//! data.insert("amount".into(), json!(20));
//! data.insert("threshold".into(), json!(10));
//! assert!(expression.holds(&data));
//! ```

use std::io::Write as _;
use std::sync::OnceLock;

use grippo::expr::{Fallback, Options, ValueProgram};
use serde_json::Value as JsonValue;

use super::diagnostic::{Diagnostic, span_at};
use super::error::{ExpressionError, ExpressionResult};
use super::profile::{self, ProfileConfig};

/// Cached profile config, latched only once the cascade can supply one.
static PROFILE_CONFIG: OnceLock<ProfileConfig> = OnceLock::new();

/// The all-restrictions default, handed out while config is still absent.
static DEFAULT_PROFILE_CONFIG: OnceLock<ProfileConfig> = OnceLock::new();

/// Get the active profile config.
///
/// When the `config` feature is enabled and `config::setup()` has been
/// called, reads `expression` from the cascade. Otherwise returns
/// `ProfileConfig::default()` (all restrictions active).
///
/// The default is returned WITHOUT latching the cache: an expression
/// evaluated before config loads would otherwise pin defaults for the life of
/// the process, and the config would never take effect.
///
/// A section that does not parse is refused at startup by
/// [`check_runtime_sections`](crate::cascade::check_runtime_sections). Read
/// here, it is logged and the default profile serves.
pub(crate) fn get_profile_config() -> &'static ProfileConfig {
    if let Some(cached) = PROFILE_CONFIG.get() {
        return cached;
    }

    #[cfg(feature = "config")]
    if crate::config::try_get().is_some_and(|cfg| cfg.contains("expression")) {
        match profile_from_cascade() {
            Ok(profile) => return PROFILE_CONFIG.get_or_init(|| profile),
            Err(e) => tracing::error!(error = %e, "expression profile ignored"),
        }
    }

    DEFAULT_PROFILE_CONFIG.get_or_init(ProfileConfig::default)
}

/// The `expression` section of the cascade, or the default profile.
///
/// # Errors
///
/// [`CascadeError`](crate::cascade::CascadeError) when the section is present
/// but does not parse.
pub(crate) fn profile_from_cascade() -> Result<ProfileConfig, crate::cascade::CascadeError> {
    crate::cascade::section("expression")
}

// -- Validate ------------------------------------------------------

/// Validate an expression for syntax and profile compliance.
///
/// Uses the profile config from the config cascade (if available) or
/// [`ProfileConfig::default()`]. Returns a list of error strings
/// (empty if valid).
#[must_use]
pub fn validate(expr: &str) -> Vec<String> {
    validate_with_config(expr, get_profile_config())
}

/// Validate an expression with an explicit profile config.
#[must_use]
pub fn validate_with_config(expr: &str, config: &ProfileConfig) -> Vec<String> {
    if expr.trim().is_empty() {
        return vec!["Expression is empty".to_string()];
    }

    let profile_errors = profile::check_profile_with_config(expr, config);
    if !profile_errors.is_empty() {
        return profile_errors;
    }

    match cel::Program::compile(expr) {
        Ok(_) => vec![],
        Err(e) => vec![format!("{e}")],
    }
}

// -- Diagnose ------------------------------------------------------

/// [`validate`] with the byte span of each problem, for an editor to underline.
///
/// Profile findings span the function name. A syntax error spans the character
/// the parser stopped at.
#[must_use]
pub fn diagnose(expr: &str) -> Vec<Diagnostic> {
    diagnose_with_config(expr, get_profile_config())
}

/// [`diagnose`] with an explicit profile config.
#[must_use]
pub fn diagnose_with_config(expr: &str, config: &ProfileConfig) -> Vec<Diagnostic> {
    if expr.trim().is_empty() {
        return vec![Diagnostic::new("Expression is empty", None)];
    }
    let profile_errors = profile::scan_profile(expr, config);
    if !profile_errors.is_empty() {
        return profile_errors;
    }
    let Err(errors) = cel::Program::compile(expr) else {
        return Vec::new();
    };
    errors
        .errors
        .iter()
        .map(|e| {
            // The parser's top-level failure carries its cause in `source`.
            let message = match (&e.source, e.msg.as_str()) {
                (Some(source), "UNKNOWN") => source.to_string(),
                _ => e.msg.clone(),
            };
            Diagnostic::new(message, span_at(expr, e.pos.0, e.pos.1))
        })
        .collect()
}

// -- Compile -------------------------------------------------------

/// A compiled CEL expression, run by grippo: lowered where it can be, else on
/// cel-rust.
///
/// Each top-level key of the data an expression runs on is a variable.
#[derive(Debug)]
pub struct Expression {
    program: ValueProgram,
}

impl Expression {
    /// The expression's value on `data`.
    ///
    /// # Errors
    ///
    /// [`ExpressionError::Evaluation`] for a field the data lacks, a type
    /// mismatch, or a value JSON has no form for, such as a timestamp.
    pub fn evaluate<'a>(
        &self,
        data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
    ) -> ExpressionResult<JsonValue> {
        let record = record_of(data)?;
        let value = self
            .program
            .eval(&record)
            .map_err(|e| ExpressionError::Evaluation(format!("{e:?}")))?;
        to_json(&value)
    }

    /// Whether the expression holds on `data`: a true bool or a non-zero
    /// number. An error, a missing field included, is false.
    #[must_use]
    pub fn holds<'a>(&self, data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>) -> bool {
        let Ok(record) = record_of(data) else {
            return false;
        };
        self.program.eval(&record).is_ok_and(|value| truthy(&value))
    }
}

/// Compile a CEL expression, enforcing the profile.
///
/// Uses the profile config from the config cascade (if available).
///
/// # Errors
///
/// Returns [`ExpressionError::Validation`] if the expression violates the
/// profile, or [`ExpressionError::Compilation`] if it has a syntax error.
pub fn compile(expr: &str) -> ExpressionResult<Expression> {
    compile_with_config(expr, get_profile_config())
}

/// Compile a CEL expression with an explicit profile config.
///
/// # Errors
///
/// Returns [`ExpressionError::Validation`] if the expression violates the
/// profile, or [`ExpressionError::Compilation`] if it has a syntax error.
pub fn compile_with_config(expr: &str, config: &ProfileConfig) -> ExpressionResult<Expression> {
    let errors = validate_with_config(expr, config);
    if !errors.is_empty() {
        return Err(ExpressionError::Validation(errors));
    }
    let mut options = Options::default();
    options.allow_regex = config.allow_regex;
    options.fallback = Fallback::Cel;
    ValueProgram::compile_with(expr, &options)
        .map(|program| Expression { program })
        .map_err(|refusal| ExpressionError::Compilation(refusal.why.into_owned()))
}

// -- Evaluate ------------------------------------------------------

/// Compile and evaluate a CEL expression in one step.
///
/// For repeated evaluation of the same expression, use [`compile`] instead.
///
/// # Errors
///
/// Returns an error if the expression is invalid, violates the profile,
/// or evaluation fails (missing fields, type mismatch).
pub fn evaluate<'a>(
    expr: &str,
    data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
) -> ExpressionResult<JsonValue> {
    compile(expr)?.evaluate(data)
}

// -- Evaluate Condition --------------------------------------------

/// Evaluate a boolean condition, returning `false` on missing fields.
///
/// This is the safe evaluation mode for scoring `when` conditions,
/// alert triggers, and routing rules. If a field referenced in the
/// expression is missing from `data`, returns `false` instead of
/// returning an error.
///
/// Non-boolean results are coerced: non-zero numbers are truthy, and
/// everything else is falsy.
#[must_use]
pub fn evaluate_condition<'a>(
    expr: &str,
    data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
) -> bool {
    compile(expr).is_ok_and(|expression| expression.holds(data))
}

// -- Helpers -------------------------------------------------------

/// `data` as one JSON object, its keys the root fields grippo reads.
fn record_of<'a>(
    data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
) -> ExpressionResult<Vec<u8>> {
    let mut record = vec![b'{'];
    for (i, (key, value)) in data.into_iter().enumerate() {
        if i > 0 {
            record.push(b',');
        }
        serde_json::to_writer(&mut record, key).map_err(|e| evaluation(&e))?;
        record.write_all(b":").map_err(|e| evaluation(&e))?;
        serde_json::to_writer(&mut record, value).map_err(|e| evaluation(&e))?;
    }
    record.push(b'}');
    Ok(record)
}

fn evaluation(error: &impl std::fmt::Display) -> ExpressionError {
    ExpressionError::Evaluation(error.to_string())
}

fn truthy(value: &grippo::Value<'_>) -> bool {
    match value {
        grippo::Value::Bool(b) => *b,
        grippo::Value::Int(n) => *n != 0,
        grippo::Value::UInt(n) => *n != 0,
        grippo::Value::Float(f) => *f != 0.0,
        _ => false,
    }
}

fn to_json(value: &grippo::Value<'_>) -> ExpressionResult<JsonValue> {
    Ok(match value {
        grippo::Value::Null => JsonValue::Null,
        grippo::Value::Bool(b) => JsonValue::Bool(*b),
        grippo::Value::Int(n) => JsonValue::from(*n),
        grippo::Value::UInt(n) => JsonValue::from(*n),
        grippo::Value::Float(f) => serde_json::Number::from_f64(*f)
            .map(JsonValue::Number)
            .ok_or_else(|| ExpressionError::Evaluation(format!("{f} has no JSON form")))?,
        grippo::Value::Str(s) => JsonValue::String(s.to_string()),
        grippo::Value::List(text) | grippo::Value::Map(text) => {
            serde_json::from_str(text).map_err(|e| evaluation(&e))?
        }
        other => {
            return Err(ExpressionError::Evaluation(format!(
                "{other:?} has no JSON form"
            )));
        }
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use serde_json::json;

    use super::*;

    /// cel's stdlib `bool()` converts a bool and the CEL spec's ten string
    /// spellings, and refuses any other string or type.
    #[test]
    fn bool_converts_what_the_cel_spec_names() {
        let data: HashMap<String, JsonValue> = HashMap::new();
        for (expr, want) in [
            ("bool(true)", Some(true)),
            ("bool('1')", Some(true)),
            ("bool('t')", Some(true)),
            ("bool('TRUE')", Some(true)),
            ("bool('True')", Some(true)),
            ("bool('0')", Some(false)),
            ("bool('f')", Some(false)),
            ("bool('False')", Some(false)),
            ("bool('yes')", None),
            ("bool(1)", None),
        ] {
            let got = evaluate(expr, &data).ok().and_then(|v| v.as_bool());
            assert_eq!(got, want, "{expr}");
        }
    }

    /// Each value kind comes back as its JSON form, and one JSON has no form
    /// for is an evaluation error.
    #[test]
    fn evaluate_gives_each_value_as_json() {
        let time = ProfileConfig {
            allow_time: true,
            ..ProfileConfig::default()
        };
        let data: HashMap<String, JsonValue> = HashMap::from([
            ("n".into(), json!(7)),
            ("big".into(), json!(u64::MAX)),
            ("s".into(), json!("x")),
            ("tags".into(), json!(["a", "b"])),
            ("meta".into(), json!({"k": 1})),
        ]);
        for (expr, want) in [
            ("n + 1", json!(8)),
            ("big", json!(u64::MAX)),
            ("double(n) / 2.0", json!(3.5)),
            ("s + \"y\"", json!("xy")),
            ("tags", json!(["a", "b"])),
            ("meta", json!({"k": 1})),
            ("null", JsonValue::Null),
        ] {
            let got = compile_with_config(expr, &time)
                .and_then(|e| e.evaluate(&data))
                .unwrap_or_else(|e| panic!("{expr}: {e}"));
            assert_eq!(got, want, "{expr}");
        }
        let stamp = compile_with_config(r#"timestamp("2024-01-01T00:00:00Z")"#, &time)
            .and_then(|e| e.evaluate(&data));
        assert!(
            matches!(stamp, Err(ExpressionError::Evaluation(_))),
            "{stamp:?}"
        );
    }

    /// `allow_time` lets timestamp() and duration() run inside a condition.
    #[test]
    fn time_functions_run_under_allow_time() {
        let time = ProfileConfig {
            allow_time: true,
            ..ProfileConfig::default()
        };
        let data: HashMap<String, JsonValue> =
            HashMap::from([("ts".into(), json!("2024-06-01T00:00:00Z"))]);
        let expression = compile_with_config(
            r#"timestamp(ts) - timestamp("2024-01-01T00:00:00Z") > duration("24h")"#,
            &time,
        )
        .expect("compiles under allow_time");
        assert!(expression.holds(&data));
    }

    /// A missing field, a zero and a string are false. A true bool and a
    /// non-zero number hold.
    #[test]
    fn holds_coerces_like_evaluate_condition() {
        let data: HashMap<String, JsonValue> = HashMap::from([
            ("yes".into(), json!(true)),
            ("zero".into(), json!(0)),
            ("two".into(), json!(2.5)),
            ("s".into(), json!("x")),
        ]);
        for (expr, want) in [
            ("yes", true),
            ("two", true),
            ("zero", false),
            ("s", false),
            ("absent", false),
            ("absent.x == 1", false),
        ] {
            let expression = compile(expr).unwrap_or_else(|e| panic!("{expr}: {e}"));
            assert_eq!(expression.holds(&data), want, "{expr}");
            assert_eq!(evaluate_condition(expr, &data), want, "{expr}");
        }
    }

    /// Reading the profile before config exists must not pin the default.
    ///
    /// Relies on nextest's process-per-test isolation for the global config
    /// to be genuinely absent here.
    #[test]
    fn the_default_profile_does_not_latch_the_cache() {
        #[cfg(feature = "config")]
        assert!(
            crate::config::try_get().is_none(),
            "test needs an uninitialised global config to be meaningful"
        );

        let _ = get_profile_config();

        assert!(
            PROFILE_CONFIG.get().is_none(),
            "the default was cached, so a later config::setup would never take effect"
        );
    }

    #[test]
    fn diagnose_finds_nothing_in_a_valid_expression() {
        let config = ProfileConfig::default();
        assert_eq!(
            diagnose_with_config(r#"severity == "high""#, &config),
            vec![]
        );
    }

    /// A syntax error spans the character the parser stopped at, so the span
    /// lands inside the expression rather than on it as a whole.
    #[test]
    fn diagnose_spans_a_syntax_error_at_the_parser_position() {
        let expr = "severity == && x";
        let found = diagnose_with_config(expr, &ProfileConfig::default());
        assert!(!found.is_empty(), "a syntax error must be found");
        let span = found[0].span.expect("a syntax error has a span");
        assert!(span.end <= expr.len(), "{span} is past the end of {expr:?}");
        assert_eq!(&expr[span.start..span.end], "&", "{found:?}");
    }

    #[test]
    fn diagnose_reports_a_profile_finding_before_parsing() {
        let expr = r#"x.matches("a") &&"#;
        let found = diagnose_with_config(expr, &ProfileConfig::default());
        assert_eq!(found.len(), 1, "{found:?}");
        let span = found[0].span.expect("span");
        assert_eq!(&expr[span.start..span.end], "matches");
    }

    #[test]
    fn diagnose_refuses_an_empty_expression_without_a_span() {
        let found = diagnose_with_config("  ", &ProfileConfig::default());
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].span, None);
    }
}
