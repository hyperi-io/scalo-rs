// Project:   scalo
// File:      crates/scalo-bench/benches/instr/w3.rs
// Purpose:   W3, the gRPC wire: a batch mapped to protobuf, encoded and compressed
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! What the gRPC sender does to a batch before the wire, synchronously. The
//! completion boundary is the encoded (or compressed) buffer.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `to_proto_b64`: then `records_to_proto`.
//! - `encode_b64`: then the protobuf encode into a buffer.
//! - `gzip_b64`, `zstd_b64`: then that buffer compressed at the codec's
//!   default level. A/B against each other, each cumulative on `encode_b64`.
//!
//! Setup runs an encoding arm once and decodes its output with prost, flate2
//! and zstd directly, before the count.

use std::cell::RefCell;
use std::rc::Rc;

use bench_harness::{Arm, BatchIteration};
use prost::Message;
use scalo::compression::{Codec, Compression, Compressor};
use scalo::transport::Record;
use scalo::transport::grpc::batch::records_to_proto;
use scalo::transport::grpc::proto;

use crate::digests::EVENTS;
use crate::records::{B, N, digest, fixture, records, weigh};

/// How far each arm runs.
#[derive(Clone, Copy)]
enum Step {
    Copy,
    ToProto,
    Encode,
    Compress(Codec),
}

fn proto_digest(batch: &proto::Batch) -> u64 {
    batch
        .records
        .iter()
        .enumerate()
        .fold(0_u64, |sum, (place, record)| {
            sum.wrapping_add(weigh(place, &record.payload, &record.key))
        })
}

/// Decode `bytes` back to a batch: decompressed first when `codec` says so.
fn decode(bytes: &[u8], codec: Option<Codec>) -> proto::Batch {
    let plain: Vec<u8> = match codec {
        None => bytes.to_vec(),
        Some(Codec::Gzip) => {
            let mut out = Vec::new();
            std::io::Read::read_to_end(&mut flate2::read::GzDecoder::new(bytes), &mut out)
                .expect("gunzip");
            out
        }
        Some(Codec::Zstd) => zstd::decode_all(bytes).expect("unzstd"),
        Some(other) => unreachable!("invariant: W3 compresses with gzip or zstd, not {other:?}"),
    };
    proto::Batch::decode(plain.as_slice()).expect("protobuf decode")
}

fn arm(name: &'static str, step: Step) -> Arm {
    let arm = Arm::batch(name, N, B, move || {
        let batch: Vec<Record> = records(&fixture(), |_| "events");
        let last: Rc<RefCell<Vec<u8>>> = Rc::new(RefCell::new(Vec::new()));
        let out = Rc::clone(&last);
        let mut compressor = match step {
            Step::Compress(codec) => {
                Some(Compressor::new(Compression::new(codec)).expect("compressor"))
            }
            Step::Copy | Step::ToProto | Step::Encode => None,
        };
        let mut encoded: Vec<u8> = Vec::new();
        let mut iteration: BatchIteration = Box::new(move |_: usize| {
            let copy: Vec<Record> = batch.clone();
            if let Step::Copy = step {
                return (digest(&copy), copy.len() as u64);
            }
            let message = records_to_proto(copy);
            let done = (proto_digest(&message), message.records.len() as u64);
            if let Step::ToProto = step {
                return done;
            }
            encoded.clear();
            message.encode(&mut encoded).expect("protobuf encode");
            let mut out = out.borrow_mut();
            out.clear();
            match compressor.as_mut() {
                Some(compressor) => compressor
                    .compress_into(&encoded, &mut out)
                    .expect("compress"),
                None => out.extend_from_slice(&encoded),
            }
            done
        });
        let codec = match step {
            Step::Copy | Step::ToProto => return iteration,
            Step::Encode => None,
            Step::Compress(codec) => Some(codec),
        };
        iteration(0);
        let decoded = proto_digest(&decode(&last.borrow(), codec));
        assert_eq!(
            decoded, EVENTS,
            "{name}: decoded output differs from the fixture"
        );
        iteration
    })
    .expect(EVENTS)
    .interference_sensitive(false);
    match step {
        Step::Copy => arm.path("copy").control(),
        Step::ToProto | Step::Encode => arm.path("grpc batch"),
        Step::Compress(Codec::Gzip) => arm.path("grpc batch gzip"),
        Step::Compress(_) => arm.path("grpc batch zstd"),
    }
}

/// W3's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Step::Copy),
        arm("to_proto_b64", Step::ToProto),
        arm("encode_b64", Step::Encode),
        arm("gzip_b64", Step::Compress(Codec::Gzip)),
        arm("zstd_b64", Step::Compress(Codec::Zstd)),
    ]
}
