// Project:   scalo
// File:      crates/scalo/src/sub/wasm/config.rs
// Purpose:   Limits for the wasm host runtime
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Limits for the wasm host runtime.

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

/// Limits every plugin on one [`WasmEngine`](super::WasmEngine) runs under.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
pub struct WasmConfig {
    /// Plugin instances alive at once across the process. Size it to workers x
    /// plugins x 2, so a reload can overlap the running copy. Default 256.
    pub max_instances: u32,

    /// Linear memory one memory may grow to, in bytes. Growing past it traps.
    /// Default 128 MiB.
    pub max_memory_bytes: usize,

    /// Elements one table may grow to. Growing past it traps. Default 10,000.
    pub max_table_elements: usize,

    /// Guest stack, in bytes. Default 512 KiB.
    pub max_stack_bytes: usize,

    /// Elapsed time one call may take, in milliseconds, measured in 1 ms epoch
    /// ticks. Time the thread spends preempted counts. Default 1,000.
    pub call_timeout_ms: u64,

    /// Host import calls one guest call may make. Default 100,000.
    pub max_host_calls: u64,

    /// Bytes host imports may hand one guest call. Default 64 MiB.
    pub max_host_bytes: u64,

    /// Calls an instance serves before it is replaced. `0` keeps it until a
    /// trap. Default 100,000.
    pub recycle_after_calls: u64,

    /// Linear memory past which an instance is replaced after its call, in
    /// bytes. `0` never replaces it for size. Default 64 MiB.
    pub recycle_above_memory_bytes: usize,

    /// Traps in a row that mark a plugin unhealthy until it is loaded again.
    /// Default 5.
    pub unhealthy_after_traps: u32,

    /// Largest `.wasm` file accepted, in bytes. Default 64 MiB.
    pub max_module_bytes: usize,

    /// A Sigstore `trusted_root.json` that keyless signatures chain to. Unset
    /// uses the public-good root built into scalo, which moves with scalo
    /// releases. Loading never fetches one.
    pub trusted_root_path: Option<PathBuf>,

    /// Longest `wasm::oci::pull_with` waits for a registry
    /// connection to open, in milliseconds. `0` for no limit. Default 10,000.
    pub pull_connect_timeout_ms: u64,

    /// Longest `wasm::oci::pull_with` waits for the next bytes from a registry,
    /// in milliseconds. The first wait takes in the connection, so this also
    /// caps `pull_connect_timeout_ms`. `0` for no limit. Default 30,000.
    pub pull_read_timeout_ms: u64,
}

const MIB: usize = 1024 * 1024;

impl Default for WasmConfig {
    fn default() -> Self {
        Self {
            max_instances: 256,
            max_memory_bytes: 128 * MIB,
            max_table_elements: 10_000,
            max_stack_bytes: 512 * 1024,
            call_timeout_ms: 1_000,
            max_host_calls: 100_000,
            max_host_bytes: 64 * MIB as u64,
            recycle_after_calls: 100_000,
            recycle_above_memory_bytes: 64 * MIB,
            unhealthy_after_traps: 5,
            max_module_bytes: 64 * MIB,
            trusted_root_path: None,
            pull_connect_timeout_ms: 10_000,
            pull_read_timeout_ms: 30_000,
        }
    }
}

#[cfg(all(test, feature = "config"))]
mod tests {
    use super::*;
    use crate::config::flat_env::{ApplyFlatEnv, Normalize};

    #[derive(Debug, Default, Serialize, Deserialize)]
    #[serde(default)]
    struct App {
        wasm: WasmConfig,
    }

    impl ApplyFlatEnv for App {
        fn apply_flat_env(&mut self, _prefix: &str) {}
    }

    impl Normalize for App {}

    #[test]
    fn env_vars_set_the_pull_timeouts() {
        let load = || {
            crate::config::load_typed::<App>(None, "WPULL")
                .expect("load")
                .wasm
        };
        let unset = load();
        assert_eq!(unset.pull_connect_timeout_ms, 10_000);
        assert_eq!(unset.pull_read_timeout_ms, 30_000);
        temp_env::with_vars(
            [
                ("WPULL__WASM__PULL_CONNECT_TIMEOUT_MS", Some("1500")),
                ("WPULL__WASM__PULL_READ_TIMEOUT_MS", Some("60000")),
            ],
            || {
                let set = load();
                assert_eq!(set.pull_connect_timeout_ms, 1_500);
                assert_eq!(set.pull_read_timeout_ms, 60_000);
            },
        );
    }
}
