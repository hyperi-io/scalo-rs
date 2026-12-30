// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/proto.rs
// Purpose:   The OTLP messages the export requests are made of
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The OTLP messages, re-exported so an app that reads an
//! `OtlpExport` names the version scalo decodes with.
//!
//! ```
//! use scalo::transport::otlp::proto::common::v1::{AnyValue, any_value::Value};
//!
//! let text = AnyValue {
//!     value: Some(Value::StringValue("GET".into())),
//! };
//! assert!(matches!(text.value, Some(Value::StringValue(_))));
//! ```

pub use opentelemetry_proto::tonic::{collector, common, logs, metrics, resource, trace};
