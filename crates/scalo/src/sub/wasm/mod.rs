// Project:   scalo
// File:      crates/scalo/src/sub/wasm/mod.rs
// Purpose:   The wasmtime host runtime for WebAssembly component plugins
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The wasmtime host runtime for WebAssembly component plugins.
//!
//! One [`WasmEngine`] per process compiles plugins and pools their
//! instances. A [`World`] wraps the bindings `bindgen!` generates for a WIT
//! world, [`WasmEngine::load`] checks and links a `.wasm` for it, and each
//! worker calls through its own [`Instance`].
//!
//! Every call runs under an elapsed-time deadline, memory and table caps, a
//! stack cap and an import budget, and a cap hit traps the guest rather than
//! the host. A trap replaces the instance before its next call. A guest can't
//! reach files, sockets, the environment or secrets.
//!
//! A plugin loads only when a [`Signer`] its [`TrustPolicy`] names checks out:
//! a keyless CI identity's Sigstore bundle, or an operator's key and detached
//! signature. The check is offline against a pinned trusted root.
//! `allow_unsigned` loads a plugin that carries neither.
//!
//! wasmtime's own types are part of this API, re-exported as [`wasmtime`],
//! so a world's crate builds against the same copy. scalo holds wasmtime to
//! its 48 LTS line. Guide: `docs/api/wasm.md`.

mod config;
mod engine;
mod guest_log;
mod host;
mod metrics;
#[cfg(feature = "wasm-oci")]
pub mod oci;
#[cfg(feature = "parse")]
mod parser;
mod plugin;
mod trust;

#[cfg(all(test, feature = "wasm-test-support"))]
mod tests;

// `wat` builds the test guests, so only test code names it.
#[cfg(all(not(test), feature = "wasm-test-support"))]
use wat as _;

pub use config::WasmConfig;
pub use engine::{EngineError, LoadError, PluginSource, WasmEngine};
pub use host::{HostBudget, HostCtx, LimitHit};
#[cfg(feature = "parse")]
pub use parser::{GuestField, GuestParse, GuestValue, ParserWorld, WasmParser};
pub use plugin::{CallError, Instance, Plugin, PluginSlot, World};
pub use trust::{Signer, TrustPolicy};

pub use wasmtime;
