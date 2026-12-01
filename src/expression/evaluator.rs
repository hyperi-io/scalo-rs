// Project:   scalo
// File:      src/expression/evaluator.rs
// Purpose:   CEL expression compile / evaluate / validate wrappers
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Core CEL expression operations -- compile, evaluate, validate.
//!
//! Wraps the [`cel`] crate (renamed from `cel-interpreter`), enforcing the
//! expression profile on every compilation path. Both Python (via
//! `common-expression-language` PyO3 bindings) and Rust share the **same**
//! Rust crate -- zero behavioural drift between services.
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
//! assert_eq!(result, true.into());
//!
//! // Boolean condition (missing fields -> false)
//! let empty = HashMap::new();
//! assert!(!evaluate_condition(r#"severity == "critical""#, &empty));
//!
//! // Compile once, evaluate many (hot path)
//! let program = compile("amount > threshold").unwrap();
//! // ... call program.execute(&context) per record
//! ```

use std::collections::HashMap;
use std::sync::OnceLock;

use cel::{Context, Program, Value};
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

    match Program::compile(expr) {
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
    compile_diagnosed(expr, config).err().unwrap_or_default()
}

/// Compile under `config`, or every located problem that stops it.
pub(crate) fn compile_diagnosed(
    expr: &str,
    config: &ProfileConfig,
) -> Result<Program, Vec<Diagnostic>> {
    if expr.trim().is_empty() {
        return Err(vec![Diagnostic::new("Expression is empty", None)]);
    }
    let profile_errors = profile::scan_profile(expr, config);
    if !profile_errors.is_empty() {
        return Err(profile_errors);
    }
    Program::compile(expr).map_err(|errors| {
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
    })
}

// -- Compile -------------------------------------------------------

/// Compile a CEL expression, enforcing the profile.
///
/// Uses the profile config from the config cascade (if available).
///
/// # Errors
///
/// Returns [`ExpressionError::Validation`] if the expression violates the
/// profile, or [`ExpressionError::Compilation`] if it has a syntax error.
pub fn compile(expr: &str) -> ExpressionResult<Program> {
    compile_with_config(expr, get_profile_config())
}

/// Compile a CEL expression with an explicit profile config.
///
/// # Errors
///
/// Returns [`ExpressionError::Validation`] if the expression violates the
/// profile, or [`ExpressionError::Compilation`] if it has a syntax error.
pub fn compile_with_config(expr: &str, config: &ProfileConfig) -> ExpressionResult<Program> {
    let errors = validate_with_config(expr, config);
    if !errors.is_empty() {
        return Err(ExpressionError::Validation(errors));
    }
    Program::compile(expr).map_err(|e| ExpressionError::Compilation(format!("{e}")))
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
) -> ExpressionResult<Value> {
    let program = compile(expr)?;
    let context = build_context(data)?;
    program
        .execute(&context)
        .map_err(|e| ExpressionError::Evaluation(format!("{e}")))
}

/// Build a CEL [`Context`] from any iterable of `(key, value)` pairs.
///
/// Accepts `&HashMap<String, Value>`, `&serde_json::Map<String, Value>`,
/// or any other type that iterates over `(&String, &Value)`. This avoids
/// unnecessary cloning when converting between map types.
///
/// Each key-value pair is added as a top-level variable in the CEL
/// execution context. Supports all JSON types via the `cel`
/// json feature (serde integration).
pub fn build_context<'a>(
    data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
) -> ExpressionResult<Context<'a>> {
    let mut context = Context::default();
    add_bool(&mut context);
    for (key, value) in data {
        context.add_variable_from_value(key, json_to_cel(value));
    }
    Ok(context)
}

/// Add CEL's `bool()` conversion, which the profile allows and cel's stdlib
/// leaves out.
pub(crate) fn add_bool(context: &mut Context<'_>) {
    context.add_function("bool", bool_conversion);
}

/// A bool as it is, and a string spelling one of `1 t true TRUE True` or
/// `0 f false FALSE False`, per the CEL spec. Anything else is an error.
fn bool_conversion(ftx: &cel::FunctionContext, value: Value) -> cel::ResolveResult {
    match value {
        Value::Bool(b) => Ok(Value::Bool(b)),
        Value::String(text) => match text.as_str() {
            "1" | "t" | "true" | "TRUE" | "True" => Ok(Value::Bool(true)),
            "0" | "f" | "false" | "FALSE" | "False" => Ok(Value::Bool(false)),
            other => Err(ftx.error(format!("bool(): '{other}' is not a boolean"))),
        },
        other => Err(ftx.error(format!("bool(): no conversion from {:?}", other.type_of()))),
    }
}

// -- Evaluate Condition --------------------------------------------

/// Evaluate a boolean condition, returning `false` on missing fields.
///
/// This is the safe evaluation mode for scoring `when` conditions,
/// alert triggers, and routing rules. If a field referenced in the
/// expression is missing from `data`, returns `false` instead of
/// returning an error.
///
/// Non-boolean results are coerced: non-zero integers are truthy,
/// zero and errors are falsy.
#[must_use]
pub fn evaluate_condition<'a>(
    expr: &str,
    data: impl IntoIterator<Item = (&'a String, &'a JsonValue)>,
) -> bool {
    match evaluate(expr, data) {
        Ok(Value::Bool(b)) => b,
        Ok(Value::Int(n)) => n != 0,
        Ok(Value::UInt(n)) => n != 0,
        Ok(Value::Float(f)) => f != 0.0,
        // Everything else (Null, String, List, Map, errors) -> false
        _ => false,
    }
}

// -- Helpers -------------------------------------------------------

/// Convert a `serde_json::Value` to a CEL `Value`.
pub(crate) fn json_to_cel(json: &JsonValue) -> Value {
    match json {
        JsonValue::Null => Value::Null,
        JsonValue::Bool(b) => Value::Bool(*b),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else if let Some(u) = n.as_u64() {
                Value::UInt(u)
            } else {
                Value::Float(n.as_f64().unwrap_or(0.0))
            }
        }
        JsonValue::String(s) => Value::String(s.clone().into()),
        JsonValue::Array(arr) => {
            Value::List(arr.iter().map(json_to_cel).collect::<Vec<_>>().into())
        }
        JsonValue::Object(obj) => {
            let hash: HashMap<cel::objects::Key, Value> = obj
                .iter()
                .map(|(k, v)| (k.clone().into(), json_to_cel(v)))
                .collect();
            Value::Map(hash.into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `bool()` converts a bool and the CEL spec's ten string spellings, and
    /// refuses any other string or type.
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
            let got = match evaluate(expr, &data) {
                Ok(Value::Bool(b)) => Some(b),
                _ => None,
            };
            assert_eq!(got, want, "{expr}");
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
