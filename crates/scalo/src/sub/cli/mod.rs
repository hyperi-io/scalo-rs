// Project:   scalo
// File:      crates/scalo/src/sub/cli/mod.rs
// Purpose:   Standard CLI framework for data-plane services
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Standard CLI framework for data-plane Rust services.
//!
//! Provides the 80% of CLI boilerplate that every data-plane service needs:
//! config path, log level/format, metrics address, version, config-check.
//! Apps provide the 20% (config type, service logic) via the `ServiceApp`
//! trait (`cli-service` feature).
//!
//! ## Quick Start
//!
//! ```rust,ignore
//! use clap::Parser;
//! use scalo::cli::{CommonArgs, ServiceApp, CliError, StandardCommand, VersionInfo, run_app};
//!
//! #[derive(Parser)]
//! #[command(name = "my-service", version)]
//! struct App {
//!     #[command(flatten)]
//!     common: CommonArgs,
//!
//!     #[command(subcommand)]
//!     command: Option<StandardCommand>,
//! }
//!
//! impl ServiceApp for App {
//!     type Config = MyConfig;
//!
//!     fn name(&self) -> &str { "my-service" }
//!     fn env_prefix(&self) -> &str { "EVENT_LOADER" }
//!     fn version_info(&self) -> VersionInfo {
//!         VersionInfo::new("my-service", env!("CARGO_PKG_VERSION"))
//!     }
//!     fn common_args(&self) -> &CommonArgs { &self.common }
//!     fn command(&self) -> Option<&StandardCommand> { self.command.as_ref() }
//!     fn load_config(&self, path: Option<&str>) -> Result<MyConfig, CliError> { todo!() }
//!     async fn run_service(&self, config: MyConfig) -> Result<(), CliError> { todo!() }
//! }
//!
//! #[tokio::main]
//! async fn main() {
//!     let app = App::parse();
//!     if let Err(e) = run_app(app).await {
//!         eprintln!("fatal: {e}");
//!         std::process::exit(1);
//!     }
//! }
//! ```

mod args;
mod commands;
mod error;
pub mod output;
mod version;

// ServiceApp + ServiceRuntime require the service infrastructure stack
// (MetricsManager, MemoryGuard, ScalingPressure), plus AdaptiveWorkerPool when
// `worker-pool` is on. Gated behind `cli-service`. Bare `cli` exposes only the
// clap types.
#[cfg(feature = "cli-service")]
mod app;
#[cfg(feature = "bench-memory")]
mod bench;
#[cfg(feature = "cli-service")]
mod open_files;
#[cfg(feature = "cli-service")]
mod runtime;
#[cfg(feature = "cli-service")]
mod scaling_feed;
#[cfg(all(test, feature = "cli-service"))]
mod test_http;

pub use args::CommonArgs;
pub use commands::StandardCommand;
pub use error::CliError;
pub use version::VersionInfo;

#[cfg(feature = "cli-service")]
pub use app::{ServiceApp, run_app};
#[cfg(feature = "bench-memory")]
pub use bench::BenchPipeline;
#[cfg(feature = "cli-service")]
pub use open_files::OpenFilesConfig;
#[cfg(feature = "cli-service")]
pub use runtime::ServiceRuntime;

#[cfg(feature = "tls")]
pub use commands::TlsCommand;
#[cfg(feature = "top")]
pub use commands::TopArgs;
