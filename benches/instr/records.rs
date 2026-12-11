// Project:   scalo
// File:      benches/instr/records.rs
// Purpose:   The fixture's records as scalo Records, and the digest every workload checks
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every workload reads `records.ndjson`, 64 JSON log lines from 136 B to
//! 2.6 KiB, as one batch. The digest weighs each record by its place, so a
//! dropped, duplicated or reordered record changes it. It reads a few bytes a
//! record, so it adds little to any count.

use std::sync::Arc;

use bytes::Bytes;
use scalo::transport::{PayloadFormat, Record, RecordMeta};

use crate::harness::{FNV, fnv, lines};

/// Records a batch: the whole fixture.
pub const B: usize = 64;

/// The fixture file every workload reads.
pub const FIXTURE: &str = "records.ndjson";

/// One record's share of the digest, from its place, payload and key.
#[must_use]
pub fn weigh(place: usize, payload: &[u8], key: &str) -> u64 {
    let first = payload.first().copied().map_or_default(u64::from);
    let last = payload.last().copied().map_or_default(u64::from);
    let key = key
        .bytes()
        .fold(0_u64, |h, b| h.wrapping_mul(31) ^ u64::from(b));
    (place as u64 + 1).wrapping_mul(payload.len() as u64 ^ first << 16 ^ last << 24 ^ key << 32)
}

/// The fixture's lines and their fingerprint.
#[must_use]
pub fn fixture() -> (Vec<Vec<u8>>, u64) {
    let lines = lines(FIXTURE);
    assert_eq!(
        lines.len(),
        B,
        "{FIXTURE} holds {} records, not {B}",
        lines.len()
    );
    let fingerprint = lines.iter().fold(FNV, |h, line| fnv(fnv(h, line), b"\n"));
    (lines, fingerprint)
}

/// The fixture's lines as Records, each keyed by `key(place)`.
#[must_use]
pub fn records(lines: &[Vec<u8>], key: impl Fn(usize) -> &'static str) -> Vec<Record> {
    lines
        .iter()
        .enumerate()
        .map(|(place, line)| Record {
            payload: Bytes::from(line.clone()),
            key: Some(Arc::from(key(place))),
            headers: Vec::new(),
            metadata: RecordMeta {
                timestamp_ms: Some(1_765_447_200_000),
                format: PayloadFormat::Json,
            },
        })
        .collect()
}

/// The digest of a batch of `lines` keyed by `key(place)`, from the fixture alone.
#[must_use]
pub fn expected(lines: &[Vec<u8>], key: impl Fn(usize) -> &'static str) -> u64 {
    lines.iter().enumerate().fold(0_u64, |sum, (place, line)| {
        sum.wrapping_add(weigh(place, line, key(place)))
    })
}

/// The digest of Records as they came out.
#[must_use]
pub fn digest(records: &[Record]) -> u64 {
    records
        .iter()
        .enumerate()
        .fold(0_u64, |sum, (place, record)| {
            sum.wrapping_add(weigh(
                place,
                &record.payload,
                record.key.as_deref().unwrap_or(""),
            ))
        })
}
