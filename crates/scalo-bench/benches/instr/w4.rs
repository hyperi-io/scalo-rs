// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w4.rs
// Purpose:   W4, the DLQ entry: a batch of failed records built, capped and written as NDJSON
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a service does to dead-letter a batch, synchronously, up to the bytes
//! a DLQ backend writes. The completion boundary is the NDJSON buffer.
//!
//! - `copy_b64`: each payload copied into an owned Vec, the control arm.
//! - `entry_b64`: then `DlqEntry::new` and `truncate_to` at the default cap,
//!   which every fixture record is under.
//! - `write_b64`: then each entry serialised as one NDJSON line.
//! - `capped_b64`: A/B against `write_b64` with a 1 KiB cap, so the longer
//!   records have their header read and their payload cut.
//!
//! The digest weighs each record's original length and first byte, which a
//! cut payload keeps. Setup runs a written arm once and parses its buffer
//! back into entries, before the count.

use std::cell::RefCell;
use std::rc::Rc;

use bench_harness::{Arm, BatchIteration};
use scalo::dlq::{DEFAULT_MAX_PAYLOAD_BYTES, DlqEntry};

use crate::digests::DLQ_SHARE;
use crate::records::{B, N, fixture, weigh};

/// The cap `capped_b64` holds each entry to.
const SMALL_CAP: usize = 1024;

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    Entry,
    Write(usize),
}

/// One record's share of the digest, from its original length and the first
/// byte of what was kept.
fn share(place: usize, original: usize, kept: &[u8]) -> u64 {
    let first = kept.first().map_or(&[][..], std::slice::from_ref);
    weigh(place, first, "").wrapping_add((place as u64 + 1).wrapping_mul(original as u64) << 8)
}

fn entry_share(place: usize, entry: &DlqEntry) -> u64 {
    let original = entry.original_bytes.unwrap_or(entry.payload.len());
    share(place, original, &entry.payload)
}

/// The digest of the entries in an NDJSON buffer.
fn parsed(ndjson: &[u8]) -> u64 {
    ndjson
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .enumerate()
        .fold(0_u64, |sum, (place, line)| {
            let entry: DlqEntry = serde_json::from_slice(line).expect("entry");
            sum.wrapping_add(entry_share(place, &entry))
        })
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let batch = fixture();
        let last: Rc<RefCell<Vec<u8>>> = Rc::new(RefCell::new(Vec::new()));
        let out = Rc::clone(&last);
        let cap = match step {
            Step::Write(cap) => cap,
            Step::Copy | Step::Entry => DEFAULT_MAX_PAYLOAD_BYTES,
        };
        let mut iteration: BatchIteration = Box::new(move |_: usize| {
            let mut sum = 0_u64;
            if let Step::Copy = step {
                for (place, line) in batch.iter().enumerate() {
                    let copy: Vec<u8> = line.clone();
                    sum = sum.wrapping_add(share(place, copy.len(), &copy));
                }
                return (sum, B as u64);
            }
            let mut out = out.borrow_mut();
            out.clear();
            for (place, line) in batch.iter().enumerate() {
                let entry = DlqEntry::new("bench", "parse_error", line.clone()).truncate_to(cap);
                sum = sum.wrapping_add(entry_share(place, &entry));
                if let Step::Write(_) = step {
                    serde_json::to_writer(&mut *out, &entry).expect("serialise");
                    out.push(b'\n');
                }
            }
            (sum, B as u64)
        });
        if let Step::Write(_) = step {
            iteration(0);
            let decoded = parsed(&last.borrow());
            assert_eq!(
                decoded, DLQ_SHARE,
                "{name}: parsed entries differ from the fixture"
            );
        }
        iteration
    })
    .expect(DLQ_SHARE)
    .interference_sensitive(false);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::Entry => arm.path("dlq entry"),
        Step::Write(SMALL_CAP) => arm.path("dlq write capped"),
        Step::Write(_) => arm.path("dlq write"),
    }
}

/// W4's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("entry_b64", Step::Entry),
        arm("write_b64", Step::Write(DEFAULT_MAX_PAYLOAD_BYTES)),
        arm("capped_b64", Step::Write(SMALL_CAP)),
    ]
}
