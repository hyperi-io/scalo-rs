// Project:   scalo
// File:      crates/scalo/src/sub/health/mod.rs
// Purpose:   Unified health registry for service health state
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Unified health registry for service readiness and liveness.
//!
//! Provides a global singleton [`HealthRegistry`] that modules register
//! into at construction. The `/readyz` endpoint (or any health check)
//! queries the registry to determine overall service health.
//!
//! # Usage
//!
//! ```rust
//! use scalo::health::{HealthRegistry, HealthStatus};
//!
//! // Register a component health check at construction
//! HealthRegistry::register("kafka_consumer", || HealthStatus::Healthy);
//!
//! // Query overall health
//! assert!(HealthRegistry::is_ready());
//! ```

pub mod registry;

pub use registry::{HealthRegistration, HealthRegistry, HealthStatus};

/// The `health` config section.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct HealthConfig {
    /// Components whose failure is reported but never fails `/readyz`, by
    /// registry name: `transport:kafka`, `circuit_breaker`, `tiered_sink_drain`.
    pub report_only: Vec<String>,
}

impl HealthConfig {
    /// The `health` section of the config cascade.
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the section is
    /// present but does not deserialise.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        crate::cascade::section("health")
    }

    /// Hand [`report_only`](Self::report_only) to the registry.
    pub fn apply(&self) {
        HealthRegistry::set_report_only(self.report_only.iter().cloned());
    }
}
