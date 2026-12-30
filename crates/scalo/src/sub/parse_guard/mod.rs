// Project:   scalo
// File:      crates/scalo/src/sub/parse_guard/mod.rs
// Purpose:   Stack-safe nesting-depth guard for the JSON/MsgPack parse paths
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Parse-path depth guard against stack-exhaustion DoS.
//!
//! JSON (`sonic_rs`) and MsgPack (`rmpv`) recurse per nesting level. A
//! deeply-nested payload can blow the worker stack. We reject above
//! [`MAX_PARSE_DEPTH`] -- JSON via the iterative [`json_depth_within`] (run
//! before the recursive parser), MsgPack via `read_value_with_max_depth`.
//!
//! A consumer that parses untrusted JSON itself -- a lazy `sonic_rs` read, a
//! parse into `sonic_rs::Value` -- runs [`json_depth_within`] first, with the
//! same bound, rather than carrying its own copy of the guard.
//!
//! ```
//! use scalo::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
//!
//! let record = br#"{"user":{"name":"a \"[{\" b"},"tags":["x","y"]}"#;
//! assert!(json_depth_within(record, MAX_PARSE_DEPTH));
//!
//! // 100,000 unclosed arrays: refused after the first two 64-byte blocks.
//! let hostile = vec![b'['; 100_000];
//! assert!(!json_depth_within(&hostile, MAX_PARSE_DEPTH));
//! ```

/// `true` if the JSON payload nests no deeper than `max`: grippo's
/// iterative scan, which counts `{` and `[` outside strings and validates
/// nothing.
pub use grippo::json::depth_within as json_depth_within;

/// Max accepted JSON/MsgPack nesting depth. Data-plane payloads are shallow; 64 is
/// well above real data and under a stack hazard.
pub const MAX_PARSE_DEPTH: usize = grippo::json::MAX_DEPTH;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_bound_admits_its_own_depth_and_refuses_one_more() {
        // (depth, within MAX_PARSE_DEPTH)
        let cases = [(63, true), (64, true), (65, false)];
        for (depth, within) in cases {
            for (open, close) in [("[", "]"), ("{\"k\":", "}")] {
                let payload = format!("{}1{}", open.repeat(depth), close.repeat(depth));
                assert_eq!(
                    json_depth_within(payload.as_bytes(), MAX_PARSE_DEPTH),
                    within,
                    "{open} x {depth}"
                );
            }
        }
    }
}
