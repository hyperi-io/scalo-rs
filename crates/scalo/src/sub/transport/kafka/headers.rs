// Project:   scalo
// File:      crates/scalo/src/sub/transport/kafka/headers.rs
// Purpose:   Record headers across a Kafka hop, bounded in count and bytes
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Record headers on the Kafka wire.
//!
//! A send puts every record header on the message as a Kafka header (name to
//! key, bytes to value), and a receive reads every Kafka header back onto the
//! record. Both directions stop at [`MAX_HEADERS`] headers or
//! [`MAX_HEADER_BYTES`] of header names and values, whichever comes first, and
//! leave off the rest. A header past a cap is counted in
//! `transport_dropped_total{transport="kafka",reason="headers_over_cap"}`,
//! one count per header, and logged once per direction. A received header whose
//! key is not UTF-8 is skipped and counted under `reason="header_key_not_utf8"`.

use std::ffi::CStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;

use rdkafka::bindings::{rd_kafka_header_get_all, rd_kafka_headers_t, rd_kafka_resp_err_t};
use rdkafka::message::{BorrowedHeaders, Header, Headers, OwnedHeaders};

use crate::transport::propagation::TRACEPARENT_HEADER;
use crate::transport::work_batch::{Header as RecordHeader, PARTITION_KEY_HEADER};

/// A received header whose key is not UTF-8.
pub(super) struct BadKey;

/// Headers backed by librdkafka's header list.
pub(super) trait NativeHeaders: Headers {
    /// The librdkafka header list, live as long as `self`.
    fn native(&self) -> *const rd_kafka_headers_t;
}

impl NativeHeaders for BorrowedHeaders {
    fn native(&self) -> *const rd_kafka_headers_t {
        // rdkafka's own as_native_ptr: a BorrowedHeaders reference is the list's address.
        std::ptr::from_ref(self).cast()
    }
}

impl NativeHeaders for OwnedHeaders {
    fn native(&self) -> *const rd_kafka_headers_t {
        self.as_borrowed().native()
    }
}

/// Header `idx` of `headers`, `Ok(None)` past the end.
///
/// rdkafka's `try_get` unwraps the key's UTF-8 conversion, which a producer can
/// make panic with one header, and a `panic = "abort"` build dies of it. This
/// reads the key as bytes from librdkafka and returns [`BadKey`] instead.
#[allow(
    unsafe_code,
    reason = "librdkafka's header accessor, read without rdkafka's UTF-8 unwrap"
)]
pub(super) fn header_at<H: NativeHeaders>(
    headers: &H,
    idx: usize,
) -> Result<Option<Header<'_, &[u8]>>, BadKey> {
    let mut name = std::ptr::null();
    let mut value = std::ptr::null();
    let mut size = 0;
    // SAFETY: `native` is the live header list `headers` borrows, and librdkafka
    // only writes the three out-pointers.
    let err = unsafe {
        rd_kafka_header_get_all(
            headers.native(),
            idx,
            &raw mut name,
            &raw mut value,
            &raw mut size,
        )
    };
    if err != rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR {
        return Ok(None);
    }
    // SAFETY: on success `name` is a NUL-terminated string the list owns, and
    // `value` is null or `size` bytes the list owns, both live as long as `headers`.
    let key = unsafe { CStr::from_ptr(name) }
        .to_str()
        .map_err(|_| BadKey)?;
    let value =
        (!value.is_null()).then(|| unsafe { std::slice::from_raw_parts(value.cast::<u8>(), size) });
    Ok(Some(Header { key, value }))
}

/// Most headers one record carries across a hop.
pub(super) const MAX_HEADERS: usize = 64;

/// Most bytes of header names and values one record carries across a hop.
pub(super) const MAX_HEADER_BYTES: usize = 64 * 1024;

/// Which way a record is crossing, for the once-only log line.
#[derive(Clone, Copy)]
enum Direction {
    Send,
    Receive,
}

impl Direction {
    fn logged(self) -> &'static AtomicBool {
        static SEND: AtomicBool = AtomicBool::new(false);
        static RECEIVE: AtomicBool = AtomicBool::new(false);
        match self {
            Self::Send => &SEND,
            Self::Receive => &RECEIVE,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Send => "send",
            Self::Receive => "receive",
        }
    }
}

/// What is left of the caps. Once a header is refused every later one is too,
/// so a record keeps its leading headers and never a gappy selection.
struct Budget {
    count: usize,
    bytes: usize,
    full: bool,
}

impl Budget {
    const fn new() -> Self {
        Self {
            count: 0,
            bytes: 0,
            full: false,
        }
    }

    /// Take a header of `name` and `value` bytes, or refuse it and every one after.
    fn admit(&mut self, name: usize, value: usize) -> bool {
        let size = name.saturating_add(value);
        if self.full
            || self.count >= MAX_HEADERS
            || self.bytes.saturating_add(size) > MAX_HEADER_BYTES
        {
            self.full = true;
            return false;
        }
        self.count += 1;
        self.bytes += size;
        true
    }
}

/// The Kafka headers for a record with `headers`, and how many the caps left off.
///
/// `traceparent`, the active span's, goes first and counts toward the caps,
/// and it replaces any record header of that name, so a record read from one
/// hop and sent on does not carry two. The partition key header is left off,
/// because it is the message's key. `None` when there is nothing to send.
fn bounded_send(
    headers: &[RecordHeader],
    traceparent: Option<&str>,
) -> (Option<OwnedHeaders>, usize) {
    let mut budget = Budget::new();
    let mut out = OwnedHeaders::new_with_capacity(headers.len().min(MAX_HEADERS) + 1);
    let mut kept = 0_usize;
    let mut dropped = 0_usize;
    if let Some(tp) = traceparent
        && budget.admit(TRACEPARENT_HEADER.len(), tp.len())
    {
        out = out.insert(Header {
            key: TRACEPARENT_HEADER,
            value: Some(tp),
        });
        kept += 1;
    }
    for (name, value) in headers {
        if (traceparent.is_some() && &**name == TRACEPARENT_HEADER)
            || &**name == PARTITION_KEY_HEADER
        {
            continue;
        }
        if budget.admit(name.len(), value.len()) {
            out = out.insert(Header {
                key: name,
                value: Some(value.as_ref()),
            });
            kept += 1;
        } else {
            dropped += 1;
        }
    }
    ((kept > 0).then_some(out), dropped)
}

/// Most bytes librdkafka adds to a header for its name and value lengths.
const HEADER_FRAMING: usize = 6;

/// The message key `headers` carry for the record, which goes on the message
/// as its key and not as a header.
pub(super) fn partition_key(headers: &[RecordHeader]) -> Option<&[u8]> {
    headers
        .iter()
        .find(|(name, _)| &**name == PARTITION_KEY_HEADER)
        .map(|(_, value)| value.as_ref())
}

/// The bytes `headers` add to a record's size on the wire, counting only the
/// headers the caps let through. An active `traceparent` is left to the
/// record's framing allowance, and the partition key is the message's key, not
/// a header.
pub(super) fn wire_len(headers: &[RecordHeader]) -> usize {
    let mut budget = Budget::new();
    headers
        .iter()
        .filter(|(name, _)| &**name != PARTITION_KEY_HEADER)
        .take_while(|(name, value)| budget.admit(name.len(), value.len()))
        .map(|(name, value)| name.len() + value.len() + HEADER_FRAMING)
        .sum()
}

/// The Kafka headers to put on a record, counting and logging any left off.
pub(super) fn for_send(
    headers: &[RecordHeader],
    traceparent: Option<&str>,
) -> Option<OwnedHeaders> {
    let (out, dropped) = bounded_send(headers, traceparent);
    report(Direction::Send, dropped);
    out
}

/// Headers a receive left off: past a cap, or with a key that is not UTF-8.
#[derive(Debug, Default, PartialEq, Eq)]
struct Dropped {
    over_cap: usize,
    bad_key: usize,
}

/// The record headers for a message's Kafka `headers`, and what was left off.
/// A header with no value reads as empty.
fn bounded_receive<H: NativeHeaders>(headers: &H) -> (Vec<RecordHeader>, Dropped) {
    let total = headers.count();
    let mut budget = Budget::new();
    let mut out = Vec::with_capacity(total.min(MAX_HEADERS));
    let mut dropped = Dropped::default();
    for idx in 0..total {
        match header_at(headers, idx) {
            Ok(Some(header)) => {
                let value = header.value.unwrap_or_default();
                if budget.admit(header.key.len(), value.len()) {
                    out.push((Arc::from(header.key), Bytes::copy_from_slice(value)));
                } else {
                    dropped.over_cap += 1;
                }
            }
            Ok(None) => break,
            Err(BadKey) => dropped.bad_key += 1,
        }
    }
    (out, dropped)
}

/// The record headers for a message's Kafka `headers`, counting and logging
/// any left off.
pub(super) fn from_message<H: NativeHeaders>(headers: Option<&H>) -> Vec<RecordHeader> {
    let Some(headers) = headers else {
        return Vec::new();
    };
    let (out, dropped) = bounded_receive(headers);
    report(Direction::Receive, dropped.over_cap);
    report_bad_keys(dropped.bad_key);
    out
}

/// Count `dropped` headers with a key that is not UTF-8, logging the first time.
fn report_bad_keys(dropped: usize) {
    static LOGGED: AtomicBool = AtomicBool::new(false);
    if dropped == 0 {
        return;
    }
    #[cfg(feature = "metrics")]
    ::metrics::counter!(
        "transport_dropped_total",
        "transport" => "kafka",
        "reason" => "header_key_not_utf8"
    )
    .increment(dropped as u64);
    if !LOGGED.swap(true, Ordering::Relaxed) {
        tracing::warn!(
            dropped,
            "kafka: a received record has a header key that is not UTF-8, so that header is \
             left off; counted in transport_dropped_total{{reason=\"header_key_not_utf8\"}}, \
             logged once"
        );
    }
}

/// Count `dropped` headers and log the first time in this direction.
fn report(direction: Direction, dropped: usize) {
    if dropped == 0 {
        return;
    }
    #[cfg(feature = "metrics")]
    ::metrics::counter!(
        "transport_dropped_total",
        "transport" => "kafka",
        "reason" => "headers_over_cap"
    )
    .increment(dropped as u64);
    if !direction.logged().swap(true, Ordering::Relaxed) {
        tracing::warn!(
            direction = direction.as_str(),
            dropped,
            max_headers = MAX_HEADERS,
            max_header_bytes = MAX_HEADER_BYTES,
            "kafka: a record has more headers than the caps allow, so the rest are left off; \
             counted in transport_dropped_total{{reason=\"headers_over_cap\"}}, logged once"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type Pairs = Vec<RecordHeader>;

    fn h(name: &str, value: &[u8]) -> RecordHeader {
        (Arc::from(name), Bytes::copy_from_slice(value))
    }

    fn pairs(n: usize, value_len: usize) -> Pairs {
        (0..n)
            .map(|i| h(&format!("h{i}"), &vec![b'x'; value_len]))
            .collect()
    }

    /// What `bounded_send` puts on the wire, read back as `(name, value)`.
    fn wire(out: Option<&OwnedHeaders>) -> Pairs {
        let Some(out) = out else {
            return Vec::new();
        };
        out.iter()
            .map(|w| h(w.key, w.value.unwrap_or_default()))
            .collect()
    }

    #[test]
    fn send_keeps_what_the_caps_allow() {
        let non_utf8 = vec![h("bin", &[0xff, 0xfe, 0x00, 0x80])];
        let cases: Vec<(&str, Pairs, Option<&str>, usize, usize)> = vec![
            ("none", vec![], None, 0, 0),
            ("several", pairs(5, 10), None, 5, 0),
            (
                "at the count cap",
                pairs(MAX_HEADERS, 1),
                None,
                MAX_HEADERS,
                0,
            ),
            (
                "over the count cap",
                pairs(MAX_HEADERS + 6, 1),
                None,
                MAX_HEADERS,
                6,
            ),
            // h0..h2 are 2 + 30000 bytes each, so the third passes 64 KiB.
            ("over the byte cap", pairs(4, 30_000), None, 2, 2),
            // The first header is past the cap, so the small one after it goes too.
            (
                "a header past the cap ends the list",
                {
                    let mut v = pairs(1, MAX_HEADER_BYTES);
                    v.push(h("small", &[1]));
                    v
                },
                None,
                0,
                2,
            ),
            ("a value that is not UTF-8", non_utf8, None, 1, 0),
            ("trace header alone", vec![], Some("00-a-b-01"), 1, 0),
            (
                "trace header takes a place in the count cap",
                pairs(MAX_HEADERS, 1),
                Some("00-a-b-01"),
                MAX_HEADERS,
                1,
            ),
        ];
        for (case, headers, traceparent, kept, dropped) in cases {
            let (out, got_dropped) = bounded_send(&headers, traceparent);
            assert_eq!(wire(out.as_ref()).len(), kept, "{case}: kept");
            assert_eq!(got_dropped, dropped, "{case}: dropped");
            assert_eq!(out.is_none(), kept == 0, "{case}: none when empty");
        }
    }

    #[test]
    fn send_keeps_names_values_and_order_and_the_non_utf8_bytes() {
        let headers = vec![h("b", &[0xff, 0x00]), h("a", &[]), h("b", b"again")];
        let (out, dropped) = bounded_send(&headers, None);
        assert_eq!(dropped, 0);
        assert_eq!(wire(out.as_ref()), headers);
    }

    /// The partition key is the message's key: it is read for the key, left
    /// off the headers and off their caps and size, wherever it sits.
    #[test]
    fn the_partition_key_header_is_the_message_key_and_not_a_header() {
        let key = h(PARTITION_KEY_HEADER, b"snap-7");
        let others = pairs(MAX_HEADERS, 1);
        let mut full = vec![key.clone()];
        full.extend(others.clone());

        assert_eq!(partition_key(&full), Some(b"snap-7".as_slice()));
        assert_eq!(partition_key(&others), None);
        let (out, dropped) = bounded_send(&full, None);
        assert_eq!(dropped, 0, "the key costs no header slot");
        assert_eq!(wire(out.as_ref()), others);
        let (only, _) = bounded_send(std::slice::from_ref(&key), None);
        assert!(only.is_none(), "a lone key sends no headers");
        assert_eq!(wire_len(&full), wire_len(&others));
        assert_eq!(wire_len(std::slice::from_ref(&key)), 0);
    }

    #[test]
    fn the_active_traceparent_replaces_a_record_header_of_that_name() {
        let headers = vec![h(TRACEPARENT_HEADER, b"00-old-old-01"), h("tenant", b"t1")];
        let (out, dropped) = bounded_send(&headers, Some("00-new-new-01"));
        assert_eq!(dropped, 0);
        assert_eq!(
            wire(out.as_ref()),
            vec![h(TRACEPARENT_HEADER, b"00-new-new-01"), h("tenant", b"t1"),]
        );
        // With no active span the record's own traceparent goes on as it is.
        let (out, _) = bounded_send(&headers, None);
        assert_eq!(wire(out.as_ref()), headers);
    }

    #[test]
    fn receive_keeps_what_the_caps_allow() {
        let non_utf8 = vec![h("bin", &[0xff, 0xfe, 0x00, 0x80])];
        let cases: Vec<(&str, Pairs, usize, usize)> = vec![
            ("none", vec![], 0, 0),
            ("several", pairs(5, 10), 5, 0),
            (
                "over the count cap",
                pairs(MAX_HEADERS + 6, 1),
                MAX_HEADERS,
                6,
            ),
            ("over the byte cap", pairs(4, 30_000), 2, 2),
            ("a value that is not UTF-8", non_utf8, 1, 0),
        ];
        for (case, headers, kept, dropped) in cases {
            // Built without the send-side caps, as a foreign producer writes it.
            let mut raw = OwnedHeaders::new();
            for (name, value) in &headers {
                raw = raw.insert(Header {
                    key: name,
                    value: Some(value.as_ref()),
                });
            }
            let (out, got_dropped) = bounded_receive(&raw);
            assert_eq!(out.len(), kept, "{case}: kept");
            assert_eq!(got_dropped.over_cap, dropped, "{case}: dropped");
            assert_eq!(got_dropped.bad_key, 0, "{case}: bad keys");
            assert_eq!(out, headers[..kept], "{case}: the leading headers, as sent");
        }
    }

    /// `headers` with a header named by `name`'s raw bytes, as a foreign
    /// producer can write one.
    #[allow(unsafe_code, reason = "adds a header rdkafka's API only takes as &str")]
    fn with_raw_name(headers: OwnedHeaders, name: &[u8]) -> OwnedHeaders {
        let list = headers.native().cast_mut();
        let len = isize::try_from(name.len()).unwrap();
        // SAFETY: `list` is the header list `headers` owns, and librdkafka
        // copies `name` and the empty value before returning.
        let err = unsafe {
            rdkafka::bindings::rd_kafka_header_add(
                list,
                name.as_ptr().cast(),
                len,
                std::ptr::null(),
                0,
            )
        };
        assert_eq!(err, rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR);
        headers
    }

    /// A key that is not UTF-8 (lone 0xFF, "caf" and half of a two-byte char) is skipped and
    /// counted, with no panic, and the headers around it are kept. librdkafka
    /// ends a name at its first NUL, so UTF-16LE "A" arrives as "A".
    #[test]
    fn receive_skips_a_header_whose_key_is_not_utf8_and_keeps_the_rest() {
        let cases: [(&[u8], usize, &[&str]); 3] = [
            (b"\xff", 1, &["h0", "h2"]),
            (b"caf\xc3", 1, &["h0", "h2"]),
            (b"A\x00", 0, &["h0", "A", "h2"]),
        ];
        for (bad, skipped, kept) in cases {
            let first = OwnedHeaders::new().insert(Header {
                key: "h0",
                value: Some(b"0".as_slice()),
            });
            let raw = with_raw_name(first, bad).insert(Header {
                key: "h2",
                value: Some(b"2".as_slice()),
            });
            let (out, dropped) = bounded_receive(&raw);
            assert_eq!(dropped.bad_key, skipped, "{bad:?}");
            let names: Vec<&str> = out.iter().map(|(n, _)| &**n).collect();
            assert_eq!(names, kept, "{bad:?}");
        }
    }

    #[test]
    fn receive_reads_a_header_with_no_value_as_empty() {
        let raw = OwnedHeaders::new().insert(Header::<&[u8]> {
            key: "null",
            value: None,
        });
        let (out, dropped) = bounded_receive(&raw);
        assert_eq!(dropped, Dropped::default());
        assert_eq!(out, vec![h("null", b"")]);
    }

    #[test]
    fn wire_len_counts_the_headers_the_caps_let_through() {
        let cases: Vec<(&str, Pairs, usize)> = vec![
            ("none", vec![], 0),
            ("two", pairs(2, 10), 2 * (2 + 10 + HEADER_FRAMING)),
            (
                "over the count cap",
                pairs(MAX_HEADERS + 6, 1),
                10 * (2 + 1 + HEADER_FRAMING) + (MAX_HEADERS - 10) * (3 + 1 + HEADER_FRAMING),
            ),
            (
                "over the byte cap",
                pairs(4, 30_000),
                2 * (2 + 30_000 + HEADER_FRAMING),
            ),
        ];
        for (case, headers, want) in cases {
            assert_eq!(wire_len(&headers), want, "{case}");
        }
    }

    #[test]
    fn a_message_with_no_headers_reads_as_none() {
        assert_eq!(from_message::<OwnedHeaders>(None), Pairs::new());
    }
}
