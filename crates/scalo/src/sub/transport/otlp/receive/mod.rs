// Project:   scalo
// File:      crates/scalo/src/sub/transport/otlp/receive/mod.rs
// Purpose:   Receiving OTLP: a service an app mounts, and a transport on it
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Receiving OTLP over gRPC and HTTP, protobuf and JSON.
//!
//! [`OtlpService`] serves logs, metrics and traces to an app's [`OtlpHandler`],
//! whose answer goes back to the sender. [`OtlpReceiver`] is that service on a
//! listener of its own, with each log record a [`Record`](crate::transport::Record)
//! for `recv`.

mod config;
mod decode;
mod plain_size;
mod receiver;
mod records;
mod service;
#[cfg(test)]
mod tests;
mod tokens;
mod wire;

pub use config::{OtlpListenConfig, ReceiveToken};
pub use decode::{OtlpDecodeError, OtlpEncoding, OtlpExport, OtlpSignal};
pub use receiver::{OtlpReceiver, OtlpReceiverBuilder, OtlpToken};
pub use records::{OtlpBodyKind, body_bytes, log_records};
pub use service::{
    OtlpAnswer, OtlpHandler, OtlpPeer, OtlpRequest, OtlpService, OtlpServiceBuilder,
};
