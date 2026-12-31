// Project:   scalo
// File:      crates/scalo/src/sub/probe/mod.rs
// Purpose:   The /livez and /readyz bodies every scalo listener sends
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Probe bodies: compact JSON ending in a newline, byte for byte what
//! `tests/fixtures/probe_bodies_parity.json` pins for every scalo library.
#![cfg_attr(
    not(feature = "metrics"),
    allow(dead_code, reason = "only the metrics listener reports starting")
)]

/// `/livez`, 200.
pub(crate) const ALIVE: &str = "{\"status\":\"alive\"}\n";
/// `/readyz`, 200.
pub(crate) const READY: &str = "{\"status\":\"ready\"}\n";
/// `/readyz`, 503 before the app is handed control.
pub(crate) const STARTING: &str = "{\"status\":\"starting\"}\n";
/// `/readyz`, 503 when a check or health component says no.
pub(crate) const NOT_READY: &str = "{\"status\":\"not_ready\"}\n";

#[cfg(all(test, feature = "serde_json"))]
mod tests {
    /// Each body matches the shared fixture, and every fixture row has a body.
    #[test]
    fn bodies_match_the_shared_fixture() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/probe_bodies_parity.json"
        ))
        .unwrap();
        let rows = fixture["bodies"].as_array().unwrap();
        let ours = [
            ("/livez", 200, super::ALIVE),
            ("/readyz", 200, super::READY),
            ("/readyz", 503, super::STARTING),
            ("/readyz", 503, super::NOT_READY),
        ];
        assert_eq!(rows.len(), ours.len());
        for (row, (path, status, body)) in rows.iter().zip(ours) {
            assert_eq!(row["path"], path);
            assert_eq!(row["status"], status);
            assert_eq!(row["content_type"], "application/json");
            assert_eq!(row["body"], body, "{path} {status}");
        }
    }
}
