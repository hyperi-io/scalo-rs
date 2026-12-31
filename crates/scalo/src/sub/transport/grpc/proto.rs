// Project:   scalo
// File:      crates/scalo/src/sub/transport/grpc/proto.rs
// Purpose:   gRPC protobuf bindings
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Generated protobuf types for the native gRPC transport.

#[allow(clippy::all, clippy::pedantic, reason = "generated code")]
mod inner {
    tonic::include_proto!("scalo.transport.v1");
}

pub use inner::*;
