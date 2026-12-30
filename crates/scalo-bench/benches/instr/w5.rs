// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w5.rs
// Purpose:   W5, ingest framing and the spill codec: an NDJSON blob framed, then spilled and replayed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What a receiver does to an NDJSON body, and what the tiered sink does to a
//! record it spills and replays, synchronously. The completion boundary is
//! the last step's records.
//!
//! - `copy_b64`: the blob copied into an owned buffer, the control arm.
//! - `frame_b64`: then `WorkBatch::from_ndjson`, one zero-copy record a line.
//! - `encode_b64`: then each record encoded as a spill frame.
//! - `decode_b64`: then each frame decoded back to a record.
//!
//! Setup runs `encode_b64` once and decodes its frames, before the count.

use std::cell::RefCell;
use std::rc::Rc;

use bench_harness::{Arm, BatchIteration};
use bytes::Bytes;
use scalo::framing::DecodeLimits;
use scalo::transport::memory::MemoryToken;
use scalo::transport::{Record, WorkBatch};

use crate::digests::UNKEYED;
use crate::records::{B, N, digest, fixture, weigh};

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    Frame,
    Encode,
    Decode,
}

/// A receiver's limits: unbounded sizes, the default record count.
const LIMITS: DecodeLimits = DecodeLimits {
    max_records: DecodeLimits::DEFAULT_MAX_RECORDS,
    ..DecodeLimits::UNBOUNDED
};

/// The records `frames` decode to.
fn replay(frames: &[Vec<u8>]) -> Vec<Record> {
    frames
        .iter()
        .map(|frame| Record::decode(frame).expect("spill frame"))
        .collect()
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let lines = fixture();
        let blob: Vec<u8> = lines.join(&b'\n');
        let line_lens: Vec<usize> = lines.iter().map(Vec::len).collect();
        let last: Rc<RefCell<Vec<Vec<u8>>>> = Rc::new(RefCell::new(Vec::with_capacity(B)));
        let out = Rc::clone(&last);
        let mut iteration: BatchIteration = Box::new(move |_: usize| {
            let copy = Bytes::copy_from_slice(&blob);
            if let Step::Copy = step {
                let mut at = 0;
                let mut sum = 0_u64;
                for (place, len) in line_lens.iter().enumerate() {
                    sum = sum.wrapping_add(weigh(place, &copy[at..at + len], ""));
                    at += len + 1;
                }
                return (sum, B as u64);
            }
            let batch: WorkBatch<MemoryToken> =
                WorkBatch::from_ndjson(copy, &LIMITS).expect("frame");
            if let Step::Frame = step {
                return (digest(&batch.records), batch.records.len() as u64);
            }
            let mut frames = out.borrow_mut();
            frames.clear();
            frames.extend(batch.records.iter().map(Record::encode));
            if let Step::Encode = step {
                return (digest(&batch.records), batch.records.len() as u64);
            }
            let replayed = replay(&frames);
            (digest(&replayed), replayed.len() as u64)
        });
        if let Step::Encode = step {
            iteration(0);
            let decoded = digest(&replay(&last.borrow()));
            assert_eq!(
                decoded, UNKEYED,
                "{name}: decoded frames differ from the fixture"
            );
        }
        iteration
    })
    .expect(UNKEYED)
    .interference_sensitive(false);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::Frame => arm.path("ndjson framing"),
        Step::Encode => arm.path("spill encode"),
        Step::Decode => arm.path("spill decode"),
    }
}

/// W5's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("frame_b64", Step::Frame),
        arm("encode_b64", Step::Encode),
        arm("decode_b64", Step::Decode),
    ]
}
