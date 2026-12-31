// Project:   scalo
// File:      crates/scalo/src/sub/http_server/mod.rs
// Purpose:   High-performance HTTP server with axum
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! HTTP server built on axum. Compatible with Tonic for gRPC.
//!
//! ## Features
//!
//! - Graceful shutdown
//! - Configurable request timeout, in-flight cap, Tower middleware
//! - Health endpoints (`/livez` and `/readyz` -- no aliases)
//! - [`inbound`]: constant-time bearer and HMAC signed-request checks for a
//!   request's credential
//! - TLS with certificate reload, with the `tls` feature: the `tls` section,
//!   or `HttpServer::with_tls` for any `ServerTls`
//!
//! A `/metrics` endpoint is not wired here. Metrics are served by
//! `MetricsManager` on its own listener.
//!
//! ## Example
//!
//! ```rust,no_run
//! use scalo::http_server::{HttpServer, HttpServerConfig};
//! use axum::{Router, routing::get};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = HttpServerConfig {
//!     bind_address: "0.0.0.0:8080".to_string(),
//!     ..Default::default()
//! };
//!
//! let app = Router::new()
//!     .route("/", get(|| async { "Hello, World!" }));
//!
//! let server = HttpServer::new(config);
//! server.serve(app).await?;
//! # Ok(())
//! # }
//! ```

mod config;
mod error;
pub mod inbound;
pub(crate) mod listen;
#[cfg(any(
    feature = "transport-http",
    feature = "transport-otlp",
    feature = "transport-grpc"
))]
mod plain_size;
mod serve;
mod server;
#[cfg(any(
    feature = "transport-http",
    feature = "transport-otlp",
    feature = "transport-grpc"
))]
pub(crate) mod service;
#[cfg(feature = "tls")]
mod tls;
#[cfg(any(
    feature = "transport-http",
    feature = "transport-otlp",
    feature = "transport-grpc"
))]
pub(crate) mod whole;

pub use config::HttpServerConfig;
pub use error::HttpServerError;
pub use listen::Connections;
pub use server::HttpServer;
#[cfg(any(
    feature = "transport-http",
    feature = "transport-otlp",
    feature = "transport-grpc"
))]
pub use service::{Asked, Cause, Refusal, Service, ServiceLimits, mount};
#[cfg(feature = "tls")]
pub use tls::TlsListener;
#[cfg(any(
    feature = "transport-http",
    feature = "transport-otlp",
    feature = "transport-grpc"
))]
pub use whole::Whole;

// Re-export axum types users commonly need
pub use axum::{
    Extension, Router,
    extract::{Path, Query, State},
    response::{IntoResponse, Json, Response},
    routing::{delete, get, post, put},
};

/// Result type for HTTP server operations.
pub type Result<T> = std::result::Result<T, HttpServerError>;
