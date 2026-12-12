// Project:   scalo
// File:      fuzz/fuzz_targets/entry_points.rs
// Purpose:   Fuzz every entry point that reads untrusted bytes
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The first byte picks an entry point and the rest is its input. No input may
//! panic or decompress past its limit. Seed it with `cargo run --release --bin
//! seed`, then run `cargo +nightly fuzz run entry_points` from `fuzz/`.

#![no_main]

use std::sync::LazyLock;

use libfuzzer_sys::fuzz_target;
use scalo_fuzz::{Entry, entries};

static ENTRIES: LazyLock<Vec<Entry>> = LazyLock::new(entries);

fuzz_target!(|data: &[u8]| {
    let Some((&pick, input)) = data.split_first() else {
        return;
    };
    (ENTRIES[usize::from(pick) % ENTRIES.len()].run)(input);
});
