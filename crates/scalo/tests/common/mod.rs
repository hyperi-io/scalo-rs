// Project:   scalo
// File:      crates/scalo/tests/common/mod.rs
// Purpose:   Shared test fixtures and utilities
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(dead_code, reason = "each test binary uses part of this file")]

//! Shared test fixtures that need scalo. The rest are in `scalo-testkit`.

#[cfg(all(feature = "secrets-vault", feature = "deployment-test-support", unix))]
pub mod openbao;

#[cfg(all(feature = "transport-kafka-test-support", unix))]
pub mod kafka;

/// This suite, for container names, labels, the run log and the
/// `HYPERI_TEST_*` lookup.
#[cfg(all(feature = "deployment-test-support", unix))]
pub const SUITE: scalo::deployment::test_support::shared_service::Suite =
    scalo::deployment::test_support::shared_service::Suite {
        repo: "scalo-rs",
        manifest_dir: concat!(env!("CARGO_MANIFEST_DIR"), "/../.."),
        tmp_dir: option_env!("CARGO_TARGET_TMPDIR"),
    };
