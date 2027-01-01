// Project:   scalo
// File:      crates/scalo/src/sub/transport/vector_compat/convert.rs
// Purpose:   Vector <-> data-plane message conversion
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Bidirectional conversion between Vector protobuf types and serde_json::Value.
//!
//! This is the ONLY place Vector's type system touches ours. Everything
//! downstream is a pure `Message<serde_json::Value>`.

use std::collections::HashMap;

use super::proto::event;

/// Convert a Vector `EventWrapper` to a JSON value.
///
/// Returns `None` for metrics (we only handle logs and traces).
#[must_use]
pub fn event_wrapper_to_json(wrapper: &event::EventWrapper) -> Option<serde_json::Value> {
    use event::event_wrapper::Event;

    match wrapper.event.as_ref()? {
        Event::Log(log) => Some(match &log.value {
            Some(value) => vector_value_to_json(value.clone()),
            None => fields_to_json(log.fields.clone()),
        }),
        Event::Trace(trace) => Some(fields_to_json(trace.fields.clone())),
        Event::Metric(_) => None,
    }
}

/// [`event_wrapper_to_json`], its strings moved and not copied.
pub(super) fn into_json(wrapper: event::EventWrapper) -> Option<serde_json::Value> {
    use event::event_wrapper::Event;

    match wrapper.event? {
        Event::Log(log) => Some(log_to_json(log)),
        Event::Trace(trace) => Some(trace_to_json(trace)),
        Event::Metric(_) => None, // the data plane doesn't handle metrics
    }
}

/// Convert a JSON value to a Vector `EventWrapper` (as a Log event).
#[must_use]
pub fn json_to_event_wrapper(value: &serde_json::Value) -> event::EventWrapper {
    event::EventWrapper {
        event: Some(event::event_wrapper::Event::Log(json_to_log(value))),
    }
}

/// Messages a protobuf decoder follows below a log's value: its limit is 100, and
/// the event, the log and the value take three.
const LEVELS: u32 = 97;

/// Objects nested this deep, the costliest JSON nesting, still decode.
pub(super) const DEPTH_THAT_DECODES: usize = 32;

/// Whether a source can decode `value` as an event. One it can't fails its whole
/// push with `Internal`, on every retry.
pub(super) fn decodes(value: &serde_json::Value) -> bool {
    decodes_within(value, LEVELS)
}

/// An object takes a message for itself, and two more to reach a field. An array
/// takes one, and one more to reach an item.
fn decodes_within(value: &serde_json::Value, levels: u32) -> bool {
    match value {
        serde_json::Value::Object(map) if !map.is_empty() => levels
            .checked_sub(3)
            .is_some_and(|left| map.values().all(|v| decodes_within(v, left))),
        serde_json::Value::Array(items) if !items.is_empty() => levels
            .checked_sub(2)
            .is_some_and(|left| items.iter().all(|v| decodes_within(v, left))),
        serde_json::Value::Object(_) | serde_json::Value::Array(_) => levels > 0,
        _ => true,
    }
}

/// Convert a Vector `Log` to a JSON value.
///
/// Prefers `log.value` (newer API) over `log.fields` (deprecated).
fn log_to_json(log: event::Log) -> serde_json::Value {
    // Prefer the unified value field (newer Vector versions)
    if let Some(value) = log.value {
        return vector_value_to_json(value);
    }

    // Fall back to deprecated fields map
    fields_to_json(log.fields)
}

/// Convert a Vector `Trace` to a JSON value.
fn trace_to_json(trace: event::Trace) -> serde_json::Value {
    fields_to_json(trace.fields)
}

fn fields_to_json(fields: HashMap<String, event::Value>) -> serde_json::Value {
    let fields = fields.into_iter();
    serde_json::Value::Object(fields.map(|(k, v)| (k, vector_value_to_json(v))).collect())
}

/// Convert a Vector protobuf `Value` to a `serde_json::Value`.
///
/// Handles all variants: bytes, timestamp, integer, float, bool, map, array, null.
fn vector_value_to_json(value: event::Value) -> serde_json::Value {
    use event::value::Kind;

    match value.kind {
        Some(Kind::RawBytes(bytes)) => {
            // Try UTF-8 first, fall back to lossy conversion
            serde_json::Value::String(
                String::from_utf8(bytes)
                    .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()),
            )
        }
        Some(Kind::Timestamp(ts)) => {
            // Epoch milliseconds, held to the i64 range so a timestamp past it
            // can't wrap to a plausible wrong time.
            let millis = i128::from(ts.seconds) * 1000 + i128::from(ts.nanos / 1_000_000);
            let bound = if millis < 0 { i64::MIN } else { i64::MAX };
            serde_json::Value::from(i64::try_from(millis).unwrap_or(bound))
        }
        Some(Kind::Integer(i)) => serde_json::Value::from(i),
        Some(Kind::Float(f)) => serde_json::Number::from_f64(f)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Some(Kind::Boolean(b)) => serde_json::Value::Bool(b),
        Some(Kind::Map(map)) => fields_to_json(map.fields),
        Some(Kind::Array(arr)) => {
            serde_json::Value::Array(arr.items.into_iter().map(vector_value_to_json).collect())
        }
        Some(Kind::Null(_)) | None => serde_json::Value::Null,
    }
}

/// Convert a `serde_json::Value` to a Vector protobuf `Value`.
fn json_to_vector_value(value: &serde_json::Value) -> event::Value {
    use event::value::Kind;

    let kind = match value {
        serde_json::Value::Null => Some(Kind::Null(event::ValueNull::NullValue.into())),
        serde_json::Value::Bool(b) => Some(Kind::Boolean(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(Kind::Integer(i))
            } else {
                // Vector's wire Value has int64 and double and no u64, so a u64 above i64::MAX becomes Float.
                Some(Kind::Float(n.as_f64().unwrap_or(0.0)))
            }
        }
        serde_json::Value::String(s) => Some(Kind::RawBytes(s.as_bytes().to_vec())),
        serde_json::Value::Array(arr) => Some(Kind::Array(event::ValueArray {
            items: arr.iter().map(json_to_vector_value).collect(),
        })),
        serde_json::Value::Object(map) => Some(Kind::Map(event::ValueMap {
            fields: map
                .iter()
                .map(|(k, v)| (k.clone(), json_to_vector_value(v)))
                .collect(),
        })),
    };

    event::Value { kind }
}

/// Convert a `serde_json::Value` to a Vector `Log` message.
#[allow(
    deprecated,
    reason = "the literal has to name `metadata`, which is deprecated"
)]
fn json_to_log(value: &serde_json::Value) -> event::Log {
    event::Log {
        fields: HashMap::new(), // Deprecated, leave empty
        value: Some(json_to_vector_value(value)),
        metadata: None,
        metadata_full: None,
    }
}

#[allow(
    deprecated,
    reason = "the tests build `event::Log`, whose `metadata` is deprecated"
)]
#[cfg(test)]
mod tests {
    use super::*;

    /// `decodes` agrees with the decoder on every mix of nested objects and
    /// arrays near its limit, whatever is innermost.
    #[test]
    fn decodes_agrees_with_the_decoder() {
        use prost::Message as _;

        let decoder = |value: &serde_json::Value| {
            let sent = crate::transport::vector_compat::proto::vector::PushEventsRequest {
                events: vec![json_to_event_wrapper(value)],
            };
            crate::transport::vector_compat::proto::vector::PushEventsRequest::decode(
                sent.encode_to_vec().as_slice(),
            )
            .is_ok()
        };
        let mut answers = [0, 0];
        for objects in 0..=34 {
            for arrays in 0..=50 {
                // Mixes far from the limit all decode, or all don't.
                if !(88..=106).contains(&(objects * 3 + arrays * 2)) {
                    continue;
                }
                for innermost in ["1", "null", "[]", "{}", r#""x""#] {
                    let mut value: serde_json::Value =
                        serde_json::from_str(innermost).expect("valid JSON");
                    for _ in 0..arrays {
                        value = serde_json::json!([0, value]);
                    }
                    for _ in 0..objects {
                        value = serde_json::json!({ "a": 0, "b": value });
                    }
                    let want = decoder(&value);
                    assert_eq!(
                        decodes(&value),
                        want,
                        "{objects} objects round {arrays} arrays round {innermost}"
                    );
                    answers[usize::from(want)] += 1;
                }
            }
        }
        assert!(answers.iter().all(|&n| n > 100), "{answers:?}");

        let mut value = serde_json::json!(1);
        for _ in 0..DEPTH_THAT_DECODES {
            value = serde_json::json!({ "a": value });
        }
        assert!(decodes(&value) && decoder(&value));
    }

    #[test]
    fn convert_string_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::RawBytes(b"hello".to_vec())),
        };
        assert_eq!(vector_value_to_json(v), serde_json::json!("hello"));
    }

    #[test]
    fn convert_integer_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::Integer(42)),
        };
        assert_eq!(vector_value_to_json(v), serde_json::json!(42));
    }

    #[test]
    fn convert_float_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::Float(1.234)),
        };
        assert_eq!(vector_value_to_json(v), serde_json::json!(1.234));
    }

    #[test]
    fn convert_bool_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::Boolean(true)),
        };
        assert_eq!(vector_value_to_json(v), serde_json::json!(true));
    }

    #[test]
    fn convert_null_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::Null(0)),
        };
        assert_eq!(vector_value_to_json(v), serde_json::Value::Null);
    }

    #[test]
    fn convert_none_value() {
        let v = event::Value { kind: None };
        assert_eq!(vector_value_to_json(v), serde_json::Value::Null);
    }

    #[test]
    fn convert_timestamp_to_millis() {
        const EDGE: i64 = i64::MAX / 1000;
        let cases: [(i64, i32, i64); 9] = [
            (1_700_000_000, 500_000_000, 1_700_000_000_500),
            (-1, 500_000_000, -500),
            (EDGE, 0, EDGE * 1000),
            (EDGE, 999_999_999, i64::MAX),
            (EDGE + 1, 0, i64::MAX),
            (i64::MAX, 999_999_999, i64::MAX),
            (-EDGE - 1, 0, i64::MIN),
            (-EDGE - 1, 999_999_999, -9_223_372_036_854_775_001),
            (i64::MIN, -999_999_999, i64::MIN),
        ];
        for (seconds, nanos, millis) in cases {
            let v = event::Value {
                kind: Some(event::value::Kind::Timestamp(prost_types::Timestamp {
                    seconds,
                    nanos,
                })),
            };
            assert_eq!(
                vector_value_to_json(v),
                serde_json::json!(millis),
                "seconds={seconds} nanos={nanos}"
            );
        }
    }

    #[test]
    fn convert_map_value() {
        let mut fields = std::collections::HashMap::new();
        fields.insert(
            "name".to_string(),
            event::Value {
                kind: Some(event::value::Kind::RawBytes(b"alice".to_vec())),
            },
        );
        fields.insert(
            "age".to_string(),
            event::Value {
                kind: Some(event::value::Kind::Integer(30)),
            },
        );

        let v = event::Value {
            kind: Some(event::value::Kind::Map(event::ValueMap { fields })),
        };

        let result = vector_value_to_json(v);
        assert_eq!(result["name"], serde_json::json!("alice"));
        assert_eq!(result["age"], serde_json::json!(30));
    }

    #[test]
    fn convert_array_value() {
        let v = event::Value {
            kind: Some(event::value::Kind::Array(event::ValueArray {
                items: vec![
                    event::Value {
                        kind: Some(event::value::Kind::Integer(1)),
                    },
                    event::Value {
                        kind: Some(event::value::Kind::Integer(2)),
                    },
                ],
            })),
        };

        assert_eq!(vector_value_to_json(v), serde_json::json!([1, 2]));
    }

    #[test]
    fn convert_log_with_value_field() {
        let log = event::Log {
            fields: std::collections::HashMap::new(),
            value: Some(event::Value {
                kind: Some(event::value::Kind::Map(event::ValueMap {
                    fields: {
                        let mut m = std::collections::HashMap::new();
                        m.insert(
                            "message".to_string(),
                            event::Value {
                                kind: Some(event::value::Kind::RawBytes(b"test log".to_vec())),
                            },
                        );
                        m
                    },
                })),
            }),
            metadata: None,
            metadata_full: None,
        };

        let json = log_to_json(log);
        assert_eq!(json["message"], serde_json::json!("test log"));
    }

    #[test]
    fn convert_log_with_deprecated_fields() {
        let mut fields = std::collections::HashMap::new();
        fields.insert(
            "host".to_string(),
            event::Value {
                kind: Some(event::value::Kind::RawBytes(b"server-1".to_vec())),
            },
        );

        let log = event::Log {
            fields,
            value: None, // No unified value -- use deprecated fields
            metadata: None,
            metadata_full: None,
        };

        let trace = event::Trace {
            fields: log.fields.clone(),
            ..event::Trace::default()
        };
        for event in [
            event::event_wrapper::Event::Log(log),
            event::event_wrapper::Event::Trace(trace),
        ] {
            let wrapper = event::EventWrapper { event: Some(event) };
            let want = Some(serde_json::json!({"host": "server-1"}));
            assert_eq!(event_wrapper_to_json(&wrapper), want);
            assert_eq!(into_json(wrapper), want);
        }
    }

    #[test]
    fn event_wrapper_log_roundtrip() {
        let original = serde_json::json!({
            "message": "hello world",
            "level": "info",
            "count": 42
        });

        let wrapper = json_to_event_wrapper(&original);
        let result = event_wrapper_to_json(&wrapper).unwrap();

        assert_eq!(result["message"], serde_json::json!("hello world"));
        assert_eq!(result["level"], serde_json::json!("info"));
        assert_eq!(result["count"], serde_json::json!(42));
    }

    #[test]
    fn event_wrapper_metric_returns_none() {
        let wrapper = event::EventWrapper {
            event: Some(event::event_wrapper::Event::Metric(event::Metric {
                name: "cpu".to_string(),
                ..Default::default()
            })),
        };

        assert!(event_wrapper_to_json(&wrapper).is_none());
    }

    #[test]
    fn event_wrapper_empty_returns_none() {
        let wrapper = event::EventWrapper { event: None };
        assert!(event_wrapper_to_json(&wrapper).is_none());
    }

    #[test]
    fn nan_float_becomes_null() {
        let v = event::Value {
            kind: Some(event::value::Kind::Float(f64::NAN)),
        };
        assert_eq!(vector_value_to_json(v), serde_json::Value::Null);
    }

    #[test]
    fn utf8_lossy_fallback() {
        // Invalid UTF-8 sequence
        let v = event::Value {
            kind: Some(event::value::Kind::RawBytes(vec![0xff, 0xfe, 0x41])),
        };
        let result = vector_value_to_json(v);
        assert!(result.is_string());
        // Should contain the replacement character
        assert!(result.as_str().unwrap().contains('\u{FFFD}'));
    }
}
