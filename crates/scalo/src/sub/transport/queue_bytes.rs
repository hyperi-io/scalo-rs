// Project:   scalo
// File:      crates/scalo/src/sub/transport/queue_bytes.rs
// Purpose:   The record bytes a receive queue holds, against a limit
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Record bytes put in a receive queue and not yet taken by `recv`, bounded
//! so a sender's large messages can't outgrow what the record count suggests.

use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(feature = "transport-grpc", test))]
use super::work_batch::Header;

/// The bytes a record holds in memory: its payload, key and headers.
#[cfg(any(feature = "transport-grpc", test))]
pub(crate) fn record_bytes(key: Option<&str>, payload: &[u8], headers: &[Header]) -> u64 {
    let headers: usize = headers
        .iter()
        .map(|(name, value)| size_of::<Header>() + name.len() + value.len())
        .sum();
    (payload.len() + key.map_or(0, str::len) + headers) as u64
}

/// The queued record bytes, against a limit.
#[derive(Debug)]
pub(crate) struct QueueBytes {
    queued: AtomicU64,
    limit: u64,
}

impl QueueBytes {
    /// A budget of `limit` bytes. `0` turns it off.
    pub(crate) fn new(limit: u64) -> Self {
        Self {
            queued: AtomicU64::new(0),
            limit,
        }
    }

    /// Count `bytes` in, or `false` when they would pass the limit. An empty
    /// queue always admits, so a request over the limit alone still lands.
    pub(crate) fn admit(&self, bytes: u64) -> bool {
        if self.limit == 0 {
            return true;
        }
        self.queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                (queued == 0 || queued.saturating_add(bytes) <= self.limit)
                    .then(|| queued.saturating_add(bytes))
            })
            .is_ok()
    }

    /// Count `bytes` out, once `recv` has taken them or a send was refused.
    pub(crate) fn release(&self, bytes: u64) {
        if self.limit == 0 || bytes == 0 {
            return;
        }
        self.queued
            .update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                queued.saturating_sub(bytes)
            });
    }

    /// Like [`admit`](Self::admit), for bytes that wait for room in the queue.
    #[cfg(feature = "transport-grpc-vector-compat")]
    pub(crate) fn reserve(&self, bytes: u64) -> Option<Unqueued<'_>> {
        self.admit(bytes).then(|| Unqueued {
            budget: self,
            bytes,
        })
    }

    /// The bytes queued now.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> u64 {
        self.queued.load(Ordering::Acquire)
    }
}

/// Bytes counted in for records not queued yet. Dropping it counts them out,
/// so a request cancelled while it waits leaves none behind.
#[cfg(feature = "transport-grpc-vector-compat")]
pub(crate) struct Unqueued<'a> {
    budget: &'a QueueBytes,
    bytes: u64,
}

#[cfg(feature = "transport-grpc-vector-compat")]
impl Unqueued<'_> {
    /// `bytes` of them are queued, and `recv` counts them out.
    pub(crate) fn queued(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_sub(bytes);
    }
}

#[cfg(feature = "transport-grpc-vector-compat")]
impl Drop for Unqueued<'_> {
    fn drop(&mut self) {
        self.budget.release(self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A record counts its key and headers, which a sender can make as large
    /// as a payload.
    #[test]
    fn a_record_counts_its_key_and_headers() {
        let header = |name: &str, value: &'static [u8]| -> Header {
            (name.into(), bytes::Bytes::from_static(value))
        };
        assert_eq!(record_bytes(None, b"", &[]), 0);
        assert_eq!(record_bytes(None, b"four", &[]), 4);
        assert_eq!(record_bytes(Some("key"), b"four", &[]), 7);
        let headers = [header("a", b"12"), header("bc", b"")];
        let entry = size_of::<Header>() as u64;
        assert_eq!(record_bytes(Some("key"), b"four", &headers), 12 + 2 * entry);
    }

    /// Admits until the limit, always admits into an empty queue, frees what
    /// is released, and admits everything with the limit off.
    #[test]
    fn admits_to_the_limit_and_frees_on_release() {
        let budget = QueueBytes::new(100);
        assert!(budget.admit(60));
        assert!(budget.admit(40), "exactly at the limit");
        assert!(!budget.admit(1), "past the limit");
        budget.release(60);
        assert!(budget.admit(60));
        budget.release(100);
        assert_eq!(budget.queued(), 0);
        assert!(budget.admit(500), "an empty queue takes one over the limit");
        assert!(!budget.admit(1));
        budget.release(1_000);
        assert_eq!(budget.queued(), 0, "an over-release floors at zero");

        let off = QueueBytes::new(0);
        assert!(off.admit(u64::MAX));
        assert!(off.admit(u64::MAX));
    }
}
