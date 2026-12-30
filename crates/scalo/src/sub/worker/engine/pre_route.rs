// Project:   scalo
// File:      crates/scalo/src/sub/worker/engine/pre_route.rs
// Purpose:   Zero-copy pre-route field extraction and filter evaluation
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Pre-route phase: each filter reads the root field it names from the raw
//! JSON bytes with grippo's [`Json`] record and decides whether the message
//! continues, is dropped, or goes to DLQ.

use grippo::record::{Json, Miss, Record as _};

use super::config::PreRouteFilterConfig;

/// Result of extracting the routing field from raw bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreRouteExtraction {
    /// Field found with this string value.
    Found(String),
    /// Field not present in the JSON object.
    Missing,
    /// Payload is not valid JSON.
    ParseError(String),
}

/// Outcome after applying filters to a pre-route extraction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PreRouteOutcome {
    /// Message passes -- proceed to parse + transform.
    Continue,
    /// Message filtered out -- skip parse, include in commit.
    Filtered,
    /// Message routes to DLQ with reason.
    Dlq(String),
}

/// Runtime filter derived from [`PreRouteFilterConfig`].
#[derive(Debug, Clone)]
pub enum PreRouteFilter {
    /// Drop (filter) the message when the named field is absent.
    DropFieldMissing(String),
    /// Route to DLQ when the named field equals a specific value.
    DlqFieldValue { field: String, value: String },
}

/// Read the root field `field_name` from raw JSON bytes.
///
/// A string is `Found` decoded, any other value as the payload writes it
/// (`42`, `true`, an object's JSON). An absent key, or a root that isn't an
/// object, is `Missing` when the payload is valid JSON and `ParseError`
/// otherwise. That validity check reads the whole payload, so it runs only
/// on a miss.
#[inline]
#[must_use]
pub fn extract_routing_field(payload: &[u8], field_name: &str) -> PreRouteExtraction {
    let json = Json::new(payload);
    match json.find(&[field_name]).and_then(|at| json.text(at)) {
        Ok(value) => PreRouteExtraction::Found(value.into_owned()),
        Err(Miss::MissingRoot | Miss::MissingField | Miss::WrongParentType)
            if Json::is_valid(payload) =>
        {
            PreRouteExtraction::Missing
        }
        Err(Miss::MissingRoot | Miss::MissingField | Miss::WrongParentType) => {
            PreRouteExtraction::ParseError("payload is not valid JSON".to_owned())
        }
        Err(miss) => PreRouteExtraction::ParseError(miss.to_string()),
    }
}

/// Apply `filters` to `payload`, each reading the field it names.
///
/// Filters are evaluated in order -- first match wins. If no filter matches
/// the message continues. A field two filters in a row name is extracted
/// once.
#[must_use]
pub fn apply_filters(payload: &[u8], filters: &[PreRouteFilter]) -> PreRouteOutcome {
    let mut last: Option<(&str, PreRouteExtraction)> = None;
    for filter in filters {
        let field = match filter {
            PreRouteFilter::DropFieldMissing(field)
            | PreRouteFilter::DlqFieldValue { field, .. } => field.as_str(),
        };
        let extraction = match last.take() {
            Some((seen, extraction)) if seen == field => extraction,
            _ => extract_routing_field(payload, field),
        };
        match (filter, &extraction) {
            (PreRouteFilter::DropFieldMissing(_), PreRouteExtraction::Missing) => {
                return PreRouteOutcome::Filtered;
            }
            (
                PreRouteFilter::DlqFieldValue {
                    value: expected, ..
                },
                PreRouteExtraction::Found(actual),
            ) if actual == expected => {
                return PreRouteOutcome::Dlq(format!(
                    "field '{field}' value '{actual}' matches DLQ rule"
                ));
            }
            _ => {}
        }
        last = Some((field, extraction));
    }

    // A parse error with no filters still results in Continue -- the parse
    // phase will detect and handle the invalid payload.
    PreRouteOutcome::Continue
}

/// Convert config-layer filter definitions to runtime filters.
#[must_use]
pub fn filters_from_config(configs: &[PreRouteFilterConfig]) -> Vec<PreRouteFilter> {
    configs
        .iter()
        .map(|c| match c {
            PreRouteFilterConfig::DropFieldMissing { field } => {
                PreRouteFilter::DropFieldMissing(field.clone())
            }
            PreRouteFilterConfig::DlqFieldValue { field, value } => PreRouteFilter::DlqFieldValue {
                field: field.clone(),
                value: value.clone(),
            },
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // ---- extraction tests ---------------------------------------------------

    /// `None` wants a `ParseError` of any text.
    #[test]
    fn extract_routing_field_cases() {
        let found = |v: &str| Some(PreRouteExtraction::Found(v.to_string()));
        let cases: &[(&str, &[u8], Option<PreRouteExtraction>)] = &[
            (
                "string",
                br#"{"_table": "events", "host": "web1"}"#,
                found("events"),
            ),
            (
                "missing",
                br#"{"host": "web1"}"#,
                Some(PreRouteExtraction::Missing),
            ),
            ("number as written", br#"{"_table": 42}"#, found("42")),
            ("bool as written", br#"{"_table": true}"#, found("true")),
            (
                "escaped string decoded",
                br#"{"_table": "a\"bA"}"#,
                found("a\"bA"),
            ),
            (
                "after a nested object",
                br#"{"meta": {"source": "kafka"}, "_table": "logs"}"#,
                found("logs"),
            ),
            (
                "nested key is not the root's",
                br#"{"meta": {"_table": "inner"}}"#,
                Some(PreRouteExtraction::Missing),
            ),
            ("not json", b"not json at all {{{", None),
            ("empty payload", b"", None),
            (
                "root is a list",
                br#"["_table"]"#,
                Some(PreRouteExtraction::Missing),
            ),
            ("broken without the field", br#"{"host": "web1","#, None),
        ];
        for (name, payload, want) in cases {
            let got = extract_routing_field(payload, "_table");
            match want {
                Some(want) => assert_eq!(&got, want, "{name}"),
                None => std::assert_matches!(
                    got,
                    PreRouteExtraction::ParseError(_),
                    "{name}: expected ParseError, got {got:?}"
                ),
            }
        }
    }

    // ---- filter tests -------------------------------------------------------

    /// Each filter reads its own field. First match wins. A parse error or no
    /// filter continues.
    #[test]
    fn filters_read_their_own_field() {
        let drop_missing = |f: &str| PreRouteFilter::DropFieldMissing(f.to_string());
        let dlq_on = |f: &str, v: &str| PreRouteFilter::DlqFieldValue {
            field: f.to_string(),
            value: v.to_string(),
        };
        let cases: Vec<(&str, Vec<PreRouteFilter>, &[u8], PreRouteOutcome)> = vec![
            (
                "drop when absent",
                vec![drop_missing("_table")],
                br#"{"host":"web1"}"#,
                PreRouteOutcome::Filtered,
            ),
            (
                "drop keeps present",
                vec![drop_missing("_table")],
                br#"{"_table":"events"}"#,
                PreRouteOutcome::Continue,
            ),
            (
                "drop reads its field, not another",
                vec![drop_missing("host")],
                br#"{"_table":"events"}"#,
                PreRouteOutcome::Filtered,
            ),
            (
                "dlq on value",
                vec![dlq_on("_table", "poison")],
                br#"{"_table":"poison"}"#,
                PreRouteOutcome::Dlq("field '_table' value 'poison' matches DLQ rule".into()),
            ),
            (
                "dlq other value",
                vec![dlq_on("_table", "poison")],
                br#"{"_table":"events"}"#,
                PreRouteOutcome::Continue,
            ),
            (
                "dlq reads its field, not another",
                vec![dlq_on("status", "bad")],
                br#"{"_table":"bad","status":"ok"}"#,
                PreRouteOutcome::Continue,
            ),
            (
                "two fields, second matches",
                vec![drop_missing("_table"), dlq_on("status", "bad")],
                br#"{"_table":"t","status":"bad"}"#,
                PreRouteOutcome::Dlq("field 'status' value 'bad' matches DLQ rule".into()),
            ),
            (
                "first match wins",
                vec![drop_missing("_table"), dlq_on("_table", "anything")],
                br#"{"host":"web1"}"#,
                PreRouteOutcome::Filtered,
            ),
            (
                "no filters",
                vec![],
                br#"{"_table":"x"}"#,
                PreRouteOutcome::Continue,
            ),
            (
                "parse error with a dlq filter continues",
                vec![dlq_on("_table", "x")],
                b"not json {{{",
                PreRouteOutcome::Continue,
            ),
        ];
        for (name, filters, payload, want) in cases {
            assert_eq!(apply_filters(payload, &filters), want, "{name}");
        }
    }

    #[test]
    fn filters_from_config_roundtrip() {
        let configs = vec![
            PreRouteFilterConfig::DropFieldMissing {
                field: "_table".to_string(),
            },
            PreRouteFilterConfig::DlqFieldValue {
                field: "status".to_string(),
                value: "error".to_string(),
            },
        ];
        let filters = filters_from_config(&configs);
        assert_eq!(filters.len(), 2);
        std::assert_matches!(filters[0], PreRouteFilter::DropFieldMissing(_));
        std::assert_matches!(filters[1], PreRouteFilter::DlqFieldValue { .. });
    }
}
