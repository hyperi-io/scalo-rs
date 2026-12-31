// Project:   scalo
// File:      crates/scalo/src/sub/transport/udp/fuzzing.rs
// Purpose:   What a fuzzer calls: a receiver's packets with no socket
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::time::Duration;

use tokio::time::Instant;

use super::assemble::{Assembler, Limits};
use super::packet::seal_all;
use crate::transport::in_flight::InFlightBudget;

const BUDGET: usize = 256 * 1024;
/// The times between packets.
const STEPS: [Duration; 4] = [
    Duration::ZERO,
    Duration::from_millis(100),
    Duration::from_secs(1),
    Duration::from_mins(2),
];

/// Give a receiver the packets in `data`, each a step byte, a length (2) and
/// its bytes. The step's low bit holds intake, and the next two pick how long
/// passes first.
///
/// # Panics
///
/// When the receiver has room missing once nothing is under way.
pub fn take_packets(data: &[u8]) {
    let limits = Limits {
        max_message: 64 * 1024,
        max_session_bytes: BUDGET / 2,
        max_sessions: 3,
        message_idle: Duration::from_secs(1),
        message_max: Duration::from_secs(30),
        session_idle: Duration::from_mins(1),
    };
    let Ok(budget) = InFlightBudget::new(BUDGET) else {
        return;
    };
    let mut assembler = Assembler::new(limits, budget.clone());
    let mut now = Instant::now();
    let mut rest = data;
    while let Some((&[step, high, low], after)) = rest.split_first_chunk() {
        let len = usize::from(u16::from_be_bytes([high, low])).min(after.len());
        let (packet, next) = after.split_at(len);
        rest = next;
        now += STEPS[usize::from(step >> 1) % STEPS.len()];
        let mut packet = packet.to_vec();
        seal_all(&mut packet);
        if let Some(whole) = assembler.packet(&packet, step & 1 == 1, now) {
            let (finished, records) = whole.read(100);
            drop(records);
            assembler.finish(&finished, now);
        }
        assembler.tick(now);
    }
    if data.len().is_multiple_of(2) {
        assembler.close(now);
    } else {
        for _ in 0..2 {
            now += Duration::from_mins(2);
            assembler.tick(now);
        }
    }
    assert_eq!(budget.available(), BUDGET, "a message kept its room");
}
