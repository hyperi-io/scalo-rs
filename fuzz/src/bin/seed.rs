// Project:   scalo
// File:      fuzz/src/bin/seed.rs
// Purpose:   Write the entry_points seed corpus
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Writes each entry's seeds to `fuzz/corpus/entry_points/`, every seed led by
//! its entry's index. Run `cargo run --release --bin seed` from `fuzz/`.

use std::path::Path;

use scalo_fuzz::{entries, seeds};

fn main() -> std::io::Result<()> {
    let fuzz = Path::new(env!("CARGO_MANIFEST_DIR"));
    let root = fuzz.parent().expect("fuzz/ sits inside the scalo checkout");
    let out = fuzz.join("corpus/entry_points");
    std::fs::create_dir_all(&out)?;
    let mut written = 0;
    for (index, entry) in entries().iter().enumerate() {
        let pick = u8::try_from(index).expect("under 256 entries");
        for (n, seed) in seeds(entry.feed, root).into_iter().enumerate() {
            let mut data = Vec::with_capacity(seed.len() + 1);
            data.push(pick);
            data.extend_from_slice(&seed);
            std::fs::write(out.join(format!("{index:03}-{n:04}")), data)?;
            written += 1;
        }
    }
    println!("{written} seeds in {}", out.display());
    Ok(())
}
