// Project:   scalo
// File:      benches/instr/w5.rs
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
//! `encode_b64` is checked by decoding its last frames.

use std::cell::RefCell;
use std::rc::Rc;

use bytes::Bytes;
use scalo::framing::DecodeLimits;
use scalo::transport::memory::MemoryToken;
use scalo::transport::{Record, WorkBatch};

use crate::harness::{Arm, Case, Verify, threads};
use crate::records::{B, digest, expected, fixture, weigh};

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

fn arm(name: &'static str, step: Step) -> Arm {
    Arm::new(name, move || {
        let (lines, fingerprint) = fixture();
        let want = expected(&lines, |_| "");
        let blob: Vec<u8> = lines.join(&b'\n');
        let line_lens: Vec<usize> = lines.iter().map(Vec::len).collect();
        let last: Rc<RefCell<Vec<Vec<u8>>>> = Rc::new(RefCell::new(Vec::with_capacity(B)));
        let out = Rc::clone(&last);
        let iteration = Box::new(move |_: usize| -> (u64, u64) {
            let copy = Bytes::copy_from_slice(&blob);
            if let Step::Copy = step {
                let mut at = 0;
                let mut sum = 0_u64;
                for (place, len) in line_lens.iter().enumerate() {
                    sum = sum.wrapping_add(weigh(place, &copy[at..at + len], ""));
                    at += len + 1;
                }
                return (B as u64, sum);
            }
            let batch: WorkBatch<MemoryToken> =
                WorkBatch::from_ndjson(copy, &LIMITS).expect("frame");
            if let Step::Frame = step {
                return (batch.records.len() as u64, digest(&batch.records));
            }
            let mut frames = out.borrow_mut();
            frames.clear();
            frames.extend(batch.records.iter().map(Record::encode));
            if let Step::Encode = step {
                return (batch.records.len() as u64, digest(&batch.records));
            }
            let replayed: Vec<Record> = frames
                .iter()
                .map(|frame| Record::decode(frame).expect("spill frame"))
                .collect();
            (replayed.len() as u64, digest(&replayed))
        });
        let verify: Option<Verify> = match step {
            Step::Encode => Some(Box::new(move || {
                let replayed: Vec<Record> = last
                    .borrow()
                    .iter()
                    .map(|frame| Record::decode(frame).expect("spill frame"))
                    .collect();
                digest(&replayed)
            })),
            Step::Copy | Step::Frame | Step::Decode => None,
        };
        Case {
            name,
            b: B,
            path: match step {
                Step::Copy => "copy",
                Step::Frame => "ndjson framing",
                Step::Encode => "spill encode",
                Step::Decode => "spill decode",
            },
            iteration,
            expect: Box::new(move |_| (B as u64, want)),
            fingerprint,
            threads: threads(),
            verify,
        }
    })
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
