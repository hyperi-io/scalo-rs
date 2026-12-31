// Project:   scalo
// File:      crates/scalo-bench/benches/instr/digests.rs
// Purpose:   Each arm's committed one-batch digest, from the fixture alone
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Written by `scripts/gen_instr_fixture.py`, never by hand.

/// Every record keyed `events`.
pub const EVENTS: u64 = 0x03bc_a95b_876f_78c2;

/// Every record keyed `a`.
pub const ROUTE_A: u64 = 0x0003_181b_876f_78c2;

/// Route `a`'s records (the even places), then route `b`'s.
pub const ROUTES_AB: u64 = 0x0003_1e2b_8770_2aaf;

/// Every record with no key.
pub const UNKEYED: u64 = 0x0000_03fb_876f_78c2;

/// The first record, with no key.
pub const FIRST: u64 = 0x0000_0000_7d7b_0241;

/// The first record with its line end, with no key.
pub const FIRST_LINE: u64 = 0x0000_0000_0a7b_0242;

/// Each record's first byte and length.
pub const DLQ_SHARE: u64 = 0x0000_03eb_56d8_ca20;

/// The records a debug-level drop keeps.
pub const WITHOUT_DEBUG: u64 = 0x0000_03be_425e_208d;

/// The records an error-level dead-letter keeps.
pub const WITHOUT_ERROR: u64 = 0x0000_02f0_6491_b131;
