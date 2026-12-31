// Project:   scalo
// File:      crates/scalo/examples/quickstart.rs
// Purpose:   Minimal quickstart example
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Quickstart example showing the most common usage patterns.
//!
//! Run with:
//! ```bash
//! MYAPP_DATABASE__HOST=db.local cargo run --example quickstart
//! ```

use scalo::{config, env, logger};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let environment = env::Environment::detect();
    config::setup(config::ConfigOptions {
        env_prefix: "MYAPP".into(),
        ..Default::default()
    })?;
    logger::setup_default()?;

    let db_host = config::get()
        .get_string("database.host")
        .unwrap_or_default();
    tracing::info!(?environment, %db_host, "started");
    logger::flush();
    Ok(())
}
