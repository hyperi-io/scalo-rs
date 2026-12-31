// Project:   scalo
// File:      crates/scalo-bench/src/lib.rs
// Purpose:   What more than one bench uses
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The scaling loops, and the folder a bench runs in.

use std::path::Path;

pub mod scaling;

#[cfg(feature = "testcontainers")]
pub use rdkafka;

/// Go to the repo's root when cargo started this bench in its crate's folder. A
/// relative path is then read from the root.
///
/// # Panics
///
/// When the root can't be entered.
pub fn start_in_repo() {
    let krate = Path::new(env!("CARGO_MANIFEST_DIR"));
    if std::env::current_dir().is_ok_and(|dir| dir == krate) {
        std::env::set_current_dir("../..").expect("the crate is two folders down");
    }
}
