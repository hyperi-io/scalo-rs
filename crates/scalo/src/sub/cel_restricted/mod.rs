// Project:   scalo
// File:      crates/scalo/src/sub/cel_restricted/mod.rs
// Purpose:   The CEL functions the expression profile and the filter tiers restrict
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The CEL functions blocked by default, shared by the expression profile and
//! the transport filter's Tier 3 gate so the two never disagree.

/// Restricted function categories -- blocked by default, opt-in via config.
///
/// Each category has a reason for restriction and a config flag to unlock.
#[cfg(feature = "expression")]
pub const RESTRICTED_REGEX: &[&str] = &["matches"];
/// cel expands `existsOne` as the `exists_one` macro, so both spellings are listed.
#[cfg(feature = "expression")]
pub const RESTRICTED_ITERATION: &[&str] =
    &["map", "filter", "exists", "all", "exists_one", "existsOne"];
#[cfg(feature = "expression")]
pub const RESTRICTED_TIME: &[&str] = &["timestamp", "duration"];

/// All restricted functions (union of all categories).
pub const DISALLOWED_FUNCTIONS: &[&str] = &[
    "matches",
    "map",
    "filter",
    "exists",
    "all",
    "exists_one",
    "existsOne",
    "timestamp",
    "duration",
];
