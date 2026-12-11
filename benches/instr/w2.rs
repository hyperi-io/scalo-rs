// Project:   scalo
// File:      benches/instr/w2.rs
// Purpose:   W2, the routed sender: a batch split by key over memory routes
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `RoutedSender::send_batch` over two memory transports registered as custom
//! senders, on a current-thread runtime, one `block_on` a batch. The
//! completion boundary is every route's receive.
//!
//! - `copy_b64`: the batch cloned into an owned Vec, the control arm.
//! - `one_route_b64`: then every record keyed to route `a`, which takes the
//!   whole block in one call.
//! - `two_routes_b64`: A/B against `one_route_b64`, not cumulative: records
//!   alternate between `a` and `b`, so the block is grouped by sender first.

use std::collections::HashMap;
use std::sync::Arc;

use scalo::transport::{
    AnySender, DynTransportSender, MemoryConfig, MemoryTransport, Record, RoutedSender,
    TransportReceiver, TransportSender,
};

use crate::harness::{Arm, Case, threads};
use crate::records::{B, digest, expected, fixture, records};

/// Which keys the batch carries.
#[derive(Clone, Copy)]
enum Split {
    /// The control: no send.
    Copy,
    /// Every record to `a`.
    One,
    /// Even places to `a`, odd to `b`.
    Two,
}

fn key(split: Split) -> impl Fn(usize) -> &'static str {
    move |place| match split {
        Split::Two if place % 2 == 1 => "b",
        _ => "a",
    }
}

fn route() -> Arc<MemoryTransport> {
    let config = MemoryConfig {
        buffer_size: B,
        ..MemoryConfig::default()
    };
    Arc::new(MemoryTransport::new(&config).expect("memory transport"))
}

/// The digest of the batch as the routes hand it back: route `a`'s records in
/// order, then `b`'s.
fn want(lines: &[Vec<u8>], split: Split) -> u64 {
    let Split::Two = split else {
        return expected(lines, |_| "a");
    };
    let order: Vec<Vec<u8>> = lines
        .iter()
        .step_by(2)
        .chain(lines.iter().skip(1).step_by(2))
        .cloned()
        .collect();
    expected(&order, |place| if place < B / 2 { "a" } else { "b" })
}

fn arm(name: &'static str, split: Split) -> Arm {
    Arm::new(name, move || {
        let (lines, fingerprint) = fixture();
        let batch: Vec<Record> = records(&lines, key(split));
        let want = want(&lines, split);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("current-thread runtime");
        let (a, b) = (route(), route());
        let routes: HashMap<String, AnySender> = HashMap::from([
            (
                "a".to_string(),
                AnySender::Custom(Arc::clone(&a) as Arc<dyn DynTransportSender>),
            ),
            (
                "b".to_string(),
                AnySender::Custom(Arc::clone(&b) as Arc<dyn DynTransportSender>),
            ),
        ]);
        let sender = RoutedSender::new(routes, None);
        let iteration = Box::new(move |_: usize| -> (u64, u64) {
            let copy: Vec<Record> = batch.clone();
            if let Split::Copy = split {
                return (copy.len() as u64, digest(&copy));
            }
            runtime.block_on(async {
                let sent = sender.send_batch(&copy).await;
                assert!(sent.is_ok(), "send_batch: {sent:?}");
                let mut out: Vec<Record> = a.recv(B).await.expect("recv a").records;
                if let Split::Two = split {
                    out.extend(b.recv(B).await.expect("recv b").records);
                }
                (out.len() as u64, digest(&out))
            })
        });
        Case {
            name,
            b: B,
            path: match split {
                Split::Copy => "copy",
                Split::One => "routed one sender",
                Split::Two => "routed grouped",
            },
            iteration,
            expect: Box::new(move |_| (B as u64, want)),
            fingerprint,
            threads: threads(),
            verify: None,
        }
    })
}

/// W2's arms.
pub fn arms() -> Vec<Arm> {
    vec![
        arm("copy_b64", Split::Copy),
        arm("one_route_b64", Split::One),
        arm("two_routes_b64", Split::Two),
    ]
}
