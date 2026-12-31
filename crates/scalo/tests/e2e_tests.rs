// Project:   scalo
// File:      crates/scalo/tests/e2e_tests.rs
// Purpose:   Single-binary e2e test entry point (external infrastructure required)
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! End-to-end tests requiring external infrastructure.
//!
//! These tests are `#[ignore]` by default and require running services.
//! Run with: `cargo nextest run --test e2e_tests -- --ignored`

mod common;

mod e2e;
