// Project:   scalo
// File:      crates/scalo/tests/otlp_receive_memory.rs
// Purpose:   A request holds no more memory than it has reserved
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! `OtlpService` and `RecordService` reserve what a request takes before they
//! decode it, so an app can answer for its memory. The allocator compares the two at each
//! allocation. This test owns the global allocator, so it is its own binary.
#![cfg(feature = "transport-otlp")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write as _;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicIsize, Ordering};

use axum::body::Body;
use http::Request;
#[cfg(feature = "transport-grpc-vector-compat")]
use scalo::http_server::{Refusal, Service as _, ServiceLimits};
use scalo::transport::otlp::{OtlpAnswer, OtlpHandler, OtlpListenConfig, OtlpRequest, OtlpService};
use scalo::transport::{ByteHold, ByteSource, BytesKind, InFlightBudget, NoRoom};
#[cfg(feature = "transport-grpc-vector-compat")]
use scalo::transport::{RecordHandler, RecordRequest, RecordService};
use tower::ServiceExt as _;

/// What the service takes beside the request, in bytes.
const SERVICE: isize = 4 * 1024;

/// Just past the room a list of 65,536 has, so it has just moved to twice that.
const DOUBLED: usize = 65_537;

static ARMED: AtomicBool = AtomicBool::new(false);
/// The request's body, which is live and taken as reserved until it arrives.
static SENT: AtomicIsize = AtomicIsize::new(0);
static LIVE: AtomicIsize = AtomicIsize::new(0);
static PEAK: AtomicIsize = AtomicIsize::new(0);
static RESERVED: AtomicIsize = AtomicIsize::new(0);
static MOST_RESERVED: AtomicIsize = AtomicIsize::new(0);
/// The most that was live beyond what was reserved.
static OVER: AtomicIsize = AtomicIsize::new(0);
/// The same, before the request reserved anything.
static OVER_BEFORE: AtomicIsize = AtomicIsize::new(0);
/// The same, as a record handler is given the request.
#[cfg(feature = "transport-grpc-vector-compat")]
static OVER_HELD: AtomicIsize = AtomicIsize::new(0);

fn signed(bytes: usize) -> isize {
    isize::try_from(bytes).unwrap_or(isize::MAX)
}

fn live(change: isize) {
    if ARMED.load(Ordering::SeqCst) {
        let live = LIVE.fetch_add(change, Ordering::SeqCst) + change;
        PEAK.fetch_max(live, Ordering::SeqCst);
        OVER.fetch_max(live - RESERVED.load(Ordering::SeqCst), Ordering::SeqCst);
    }
}

/// The system allocator, comparing the live bytes with the reserved ones.
struct Tracking;

// SAFETY: every call forwards its own layout and pointer to the system
// allocator, and the counters never allocate, so they can't re-enter.
#[allow(unsafe_code, reason = "an allocator is an unsafe trait")]
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        live(signed(layout.size()));
        // SAFETY: the caller's layout, as given.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        live(-signed(layout.size()));
        // SAFETY: `ptr` came from `System` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    // Both buffers are there while the bytes move.
    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        live(signed(new_size));
        live(-signed(layout.size()));
        // SAFETY: `ptr` came from `System` with this layout.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Tracking = Tracking;

/// An app's memory total that has room for anything.
#[derive(Debug)]
struct Total;

struct Hold(usize);

impl ByteSource for Total {
    fn max_bytes(&self) -> usize {
        usize::MAX
    }
    fn available(&self) -> usize {
        usize::MAX
    }
    fn open(&self) -> Box<dyn ByteHold> {
        Box::new(Hold(0))
    }
}

impl ByteHold for Hold {
    fn bytes(&self) -> usize {
        self.0
    }
    fn try_grow(&mut self, bytes: usize, kind: BytesKind) -> Result<(), NoRoom> {
        self.0 += bytes;
        let sent = match kind {
            BytesKind::Arrived => SENT.swap(0, Ordering::SeqCst),
            _ => 0,
        };
        let more = signed(bytes) - sent;
        let reserved = RESERVED.fetch_add(more, Ordering::SeqCst) + more;
        MOST_RESERVED.fetch_max(reserved, Ordering::SeqCst);
        if sent > 0 {
            let before = OVER.swap(0, Ordering::SeqCst);
            OVER_BEFORE.store(before, Ordering::SeqCst);
        }
        Ok(())
    }
    fn shrink_to(&mut self, bytes: usize) {
        let spare = self.0.saturating_sub(bytes);
        self.0 -= spare;
        RESERVED.fetch_sub(signed(spare), Ordering::SeqCst);
        // What is kept has to fit in what is left.
        live(0);
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.shrink_to(0);
    }
}

struct App;

impl OtlpHandler for App {
    fn receive(&self, request: OtlpRequest) -> impl Future<Output = OtlpAnswer> + Send {
        live(0);
        drop(request.export);
        drop(request.in_flight);
        std::future::ready(OtlpAnswer::stored())
    }
}

#[cfg(feature = "transport-grpc-vector-compat")]
impl RecordHandler for App {
    fn take(&self, request: RecordRequest) -> impl Future<Output = Result<(), Refusal>> + Send {
        live(0);
        let over = LIVE.load(Ordering::SeqCst) - RESERVED.load(Ordering::SeqCst);
        OVER_HELD.store(over, Ordering::SeqCst);
        drop(request.records);
        drop(request.in_flight);
        std::future::ready(Ok(()))
    }
}

/// `body` in field `field`, as a nested message or a string.
fn nest(field: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![field << 3 | 2];
    prost::encoding::encode_varint(body.len() as u64, &mut out);
    out.extend_from_slice(body);
    out
}

/// `body` inside `fields`, the outermost first.
fn within(fields: &[u8], body: &[u8]) -> Vec<u8> {
    let nested = fields.iter().rev();
    nested.fold(body.to_vec(), |inner, &field| nest(field, &inner))
}

/// One resource and one scope round `body`, which is what the scope holds.
fn request(body: &[u8]) -> Vec<u8> {
    within(&[1, 2], body)
}

/// `n` empty entries of field `field`.
fn empties(field: u8, n: usize) -> Vec<u8> {
    [field << 3 | 2, 0].repeat(n)
}

/// A request's name, path and body.
type Case = (&'static str, &'static str, Vec<u8>);

const LOGS: &str = "/v1/logs";
const METRICS: &str = "/v1/metrics";
const TRACES: &str = "/v1/traces";

fn protobuf_cases() -> Vec<Case> {
    let twice = [
        empties(6, DOUBLED).as_slice(),
        within(&[5, 5], &empties(1, 10)).as_slice(),
    ]
    .concat();
    // A string of one byte in each field that can have one.
    let short_strings: Vec<u8> = [3, 9, 10, 12]
        .into_iter()
        .flat_map(|field| nest(field, b"x"))
        .chain(within(&[5, 1], b"x"))
        .chain(nest(6, &[nest(1, b"k"), within(&[2, 1], b"v")].concat()))
        .collect();
    let array = |n| within(&[5, 5], &empties(1, n));
    let number = [0x10, 1];
    let double = [&[0x39_u8][..], &[0; 8]].concat();
    vec![
        ("ordinary records", LOGS, ordinary().0),
        ("empty records", LOGS, request(&empties(2, DOUBLED))),
        ("empty spans", TRACES, request(&empties(2, DOUBLED))),
        ("empty metrics", METRICS, request(&empties(2, DOUBLED))),
        ("empty resources", LOGS, empties(1, DOUBLED)),
        ("empty scopes", TRACES, nest(1, &empties(2, DOUBLED))),
        ("a full list", TRACES, request(&empties(2, DOUBLED - 1))),
        ("attributes and an array", LOGS, request(&nest(2, &twice))),
        (
            "two lists that both grew",
            TRACES,
            request(&nest(
                2,
                &[empties(11, DOUBLED), empties(13, DOUBLED)].concat(),
            )),
        ),
        (
            "a list in a list",
            LOGS,
            request(&nest(2, &empties(6, 257)).repeat(257)),
        ),
        (
            "a metric's points",
            METRICS,
            request(&within(&[2, 5], &empties(1, DOUBLED))),
        ),
        (
            "metrics of one point",
            METRICS,
            request(&within(&[2, 7], &empties(1, 1)).repeat(DOUBLED)),
        ),
        (
            "exponential points",
            METRICS,
            request(&within(&[2, 10], &empties(1, DOUBLED))),
        ),
        (
            "quantiles",
            METRICS,
            request(&within(&[2, 11, 1], &empties(6, DOUBLED))),
        ),
        (
            "packed bounds",
            METRICS,
            request(&within(&[2, 9, 1, 7], &vec![0; 8 * DOUBLED])),
        ),
        (
            "bounds one by one",
            METRICS,
            request(&within(&[2, 9, 1], &double.repeat(DOUBLED))),
        ),
        (
            "packed counts",
            METRICS,
            request(&within(&[2, 10, 1, 8, 2], &vec![1; DOUBLED])),
        ),
        (
            "counts one by one",
            METRICS,
            request(&within(&[2, 10, 1, 8], &number.repeat(DOUBLED))),
        ),
        (
            "keys of one byte",
            TRACES,
            within(&[1, 1, 3], &nest(3, b"k").repeat(DOUBLED)),
        ),
        (
            "strings of one byte",
            LOGS,
            request(&nest(2, &short_strings).repeat(DOUBLED)),
        ),
        // A message that comes in parts is one message, whose list grows on.
        (
            "a list sent in parts",
            LOGS,
            request(&nest(2, &[array(DOUBLED - 1), array(1)].concat())),
        ),
        (
            "a list sent in parts of parts",
            LOGS,
            request(&nest(
                2,
                &nest(
                    5,
                    &[nest(5, &empties(1, DOUBLED - 1)), nest(5, &empties(1, 1))].concat(),
                ),
            )),
        ),
        (
            "a list cut off",
            TRACES,
            [request(&empties(2, DOUBLED)), vec![0x0a, 9]].concat(),
        ),
    ]
}

/// `item`, `n` times, in a JSON list.
fn list(item: &str, n: usize) -> String {
    format!("[{}]", vec![item; n].join(","))
}

/// A JSON request with `body` as the entries of its one scope.
fn json(resources: &str, scopes: &str, entries: &str, body: &str) -> Vec<u8> {
    format!(r#"{{"{resources}":[{{"{scopes}":[{{"{entries}":{body}}}]}}]}}"#).into_bytes()
}

/// 1000 records of ten attributes each, as a collector sends them.
fn ordinary() -> (Vec<u8>, Vec<u8>) {
    let line = "GET /index.html 200 in 12 ms, 5120 bytes for a browser that has been here";
    let attribute = [nest(1, b"http.method"), within(&[2, 1], b"GET")].concat();
    let record = [
        within(&[5, 1], line.as_bytes()),
        nest(6, &attribute).repeat(10),
    ]
    .concat();
    let attribute = r#"{"key":"http.method","value":{"stringValue":"GET"}}"#;
    let text = format!(
        r#"{{"body":{{"stringValue":"{line}"}},"attributes":{}}}"#,
        list(attribute, 10)
    );
    (
        request(&nest(2, &record).repeat(1000)),
        json(
            "resourceLogs",
            "scopeLogs",
            "logRecords",
            &list(&text, 1000),
        ),
    )
}

/// Strings that come again, which move to a larger buffer.
fn string_cases() -> Vec<Case> {
    let text = |len: usize| nest(3, &vec![b'x'; len]);
    vec![
        (
            "a string sent again",
            LOGS,
            request(&nest(2, &[text(1 << 20), text((1 << 20) + 1)].concat())),
        ),
        (
            "a string sent in parts",
            LOGS,
            request(&nest(
                2,
                &[
                    within(&[5, 1], &vec![b'x'; 1 << 20]),
                    within(&[5, 1], &vec![b'x'; (1 << 20) + 1]),
                ]
                .concat(),
            )),
        ),
        (
            "a string sent again after another",
            LOGS,
            request(&nest(
                2,
                &[
                    nest(12, &vec![b'x'; 1 << 20]),
                    nest(3, b"x"),
                    nest(12, &vec![b'x'; (1 << 20) + 1]),
                ]
                .concat(),
            )),
        ),
        (
            "a status text sent again",
            TRACES,
            request(&within(
                &[2, 15],
                &[
                    nest(2, &vec![b'x'; 1 << 20]),
                    nest(2, &vec![b'x'; (1 << 20) + 1]),
                ]
                .concat(),
            )),
        ),
        (
            "a byte field",
            LOGS,
            request(&within(&[2, 5, 7], &vec![b'x'; 4 << 20])),
        ),
    ]
}

fn gzip(plain: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::best());
    encoder.write_all(plain).unwrap();
    encoder.finish().unwrap()
}

/// Requests a gzip decoder writes into a buffer that doubles.
fn gzip_cases() -> Vec<Case> {
    let long = request(&within(&[2, 5, 1], &vec![b'x'; 9 << 20]));
    // It ends in the size of its last part.
    let parts = [gzip(&long), gzip(b"")].concat();
    let whole = request(&within(&[2, 5, 1], &vec![b'x'; (16 << 20) - 100]));
    let (first, rest) = whole.split_at(100);
    let nearly = [gzip(first), gzip(rest)].concat();
    let field = || vec![b'x'; (1 << 16) - 1];
    let named = flate2::GzBuilder::new().extra(field());
    let named = named.filename(field()).comment(field());
    let named = named.write(Vec::new(), flate2::Compression::fast());
    let named = named.finish().expect("compress it");
    vec![
        ("ordinary records in gzip", LOGS, gzip(&ordinary().0)),
        ("a gzip in two parts", LOGS, parts),
        ("a gzip that names nearly all of itself", LOGS, nearly),
        ("a gzip with a long header", LOGS, named),
        (
            "a gzip over the limit",
            LOGS,
            gzip(&vec![0; (16 << 20) + 1]),
        ),
    ]
}

/// The same for zstd, with its size in it and without. The window is C's memory,
/// which isn't counted here.
#[cfg(feature = "compression")]
fn zstd_cases() -> Vec<Case> {
    let long = request(&within(&[2, 5, 1], &vec![b'x'; 9 << 20]));
    let stream = |text: &[u8]| zstd::encode_all(text, 3).expect("compress it");
    let ordinary = zstd::bulk::compress(&ordinary().0, 3).expect("compress it");
    // As from level 20 up, which no size says.
    let mut wide = zstd::stream::Encoder::new(Vec::new(), 3).expect("an encoder");
    wide.window_log(24).expect("a window of 16 MiB");
    wide.write_all(&request(&empties(2, 3)))
        .expect("compress it");
    vec![
        (
            "a zstd stream with a wide window",
            LOGS,
            wide.finish().expect("compress it"),
        ),
        ("ordinary records in zstd", LOGS, ordinary),
        ("a zstd stream", LOGS, stream(&long)),
        (
            "a zstd stream over the limit",
            LOGS,
            stream(&vec![0; (16 << 20) + 1]),
        ),
    ]
}

fn json_cases() -> Vec<Case> {
    let logs = |body: &str| json("resourceLogs", "scopeLogs", "logRecords", body);
    let spans = |body: &str| json("resourceSpans", "scopeSpans", "spans", body);
    let metrics = |body: &str| json("resourceMetrics", "scopeMetrics", "metrics", body);
    let value = |value: &str| logs(&format!(r#"[{{"body":{value}}}]"#));
    let keys: Vec<String> = (0..DOUBLED).map(|n| format!(r#""k{n}":1"#)).collect();
    let keys = keys.join(",");
    let deep = (0..10).fold(r#"{"intValue":1}"#.to_string(), |inner, _| {
        let entry = format!(r#"{{"key":"k","value":{inner}}}"#);
        format!(r#"{{"kvlistValue":{{"values":{}}}}}"#, list(&entry, 1))
    });
    let point = r#"{"asInt":"1"}"#;
    let attribute = r#"{"key":"k","value":{"stringValue":"v"}}"#;
    let mut cut = spans(&list("{}", DOUBLED));
    cut.truncate(cut.len() - 8);
    vec![
        ("ordinary records in JSON", LOGS, ordinary().1),
        (
            "ordinary text in JSON",
            LOGS,
            value(&format!(r#"{{"stringValue":"{}"}}"#, "\u{65e5}".repeat(1 << 18))),
        ),
        ("records in JSON", LOGS, logs(&list("{}", DOUBLED))),
        ("spans in JSON", TRACES, spans(&list("{}", DOUBLED))),
        (
            "metrics in JSON",
            METRICS,
            metrics(&list(r#"{"sum":{"dataPoints":[{"asInt":"1"}]}}"#, DOUBLED)),
        ),
        (
            "points in JSON",
            METRICS,
            metrics(&format!(
                r#"[{{"gauge":{{"dataPoints":{}}}}}]"#,
                list(point, DOUBLED)
            )),
        ),
        (
            "counts in JSON",
            METRICS,
            metrics(&format!(
                r#"[{{"histogram":{{"dataPoints":[{{"bucketCounts":{0},"explicitBounds":{0}}}]}}}}]"#,
                list("1", DOUBLED)
            )),
        ),
        (
            "attributes in JSON",
            LOGS,
            logs(&format!(
                r#"[{{"attributes":{}}}]"#,
                list(attribute, DOUBLED)
            )),
        ),
        (
            "an array in JSON",
            LOGS,
            value(&format!(
                r#"{{"arrayValue":{{"values":{}}}}}"#,
                list(r#"{"intValue":1}"#, DOUBLED)
            )),
        ),
        ("values in values", LOGS, value(&deep)),
        (
            "a resource's values in values",
            METRICS,
            format!(
                r#"{{"resourceMetrics":[{{"resource":{{"attributes":[{{"key":"k","value":{deep}}}]}}}}]}}"#
            )
            .into_bytes(),
        ),
        (
            "a resource with keys nobody knows",
            LOGS,
            format!(
                r#"{{"resourceLogs":[{{"resource":{{"attributes":[{{"key":"k","value":{{{keys}}}}}]}}}}]}}"#
            )
            .into_bytes(),
        ),
        (
            "a scope with keys nobody knows",
            TRACES,
            format!(
                r#"{{"resourceSpans":[{{"scopeSpans":[{{"scope":{{"attributes":[{{"key":"k","value":{{{keys}}}}}]}}}}]}}]}}"#
            )
            .into_bytes(),
        ),
        (
            "a metric with keys nobody knows",
            METRICS,
            metrics(&format!(r#"[{{"gauge":{{}},{keys}}}]"#)),
        ),
        (
            "links in JSON",
            TRACES,
            spans(&format!(r#"[{{"links":{}}}]"#, list("{}", DOUBLED))),
        ),
        ("keys nobody knows", LOGS, value(&format!("{{{keys}}}"))),
        (
            "keys nobody knows in a nested value",
            LOGS,
            value(&format!(r#"{{"arrayValue":{{"values":[{{{keys}}}]}}}}"#)),
        ),
        (
            "a list nobody knows",
            LOGS,
            value(&format!(r#"{{"other":{}}}"#, list("1", DOUBLED))),
        ),
        (
            "lists nobody knows",
            LOGS,
            value(&format!(r#"{{"other":{}}}"#, list("[1]", DOUBLED))),
        ),
        (
            "a string with escapes",
            LOGS,
            value(&format!(
                r#"{{"stringValue":"{}"}}"#,
                "x".repeat(1 << 20) + r"\n"
            )),
        ),
        (
            "a string with escapes that no value holds",
            LOGS,
            format!(
                r#"{{"resourceLogs":[{{"schemaUrl":"{}\n"}}]}}"#,
                "x".repeat(1 << 20)
            )
            .into_bytes(),
        ),
        (
            "a number with many digits",
            LOGS,
            value(&format!(
                r#"{{"doubleValue":0.{}}}"#,
                "1".repeat((5 << 18) + 10)
            )),
        ),
        (
            "bytes in JSON",
            LOGS,
            value(&format!(r#"{{"bytesValue":"{}"}}"#, "AAAA".repeat(1 << 18))),
        ),
        ("a JSON list cut off", TRACES, cut),
    ]
}

/// JSON that is no request, or one in a form no sender writes, and that serde
/// takes memory for before it can tell.
fn odd_json_cases() -> Vec<Case> {
    let logs = |body: &str| json("resourceLogs", "scopeLogs", "logRecords", body);
    let metrics = |body: &str| json("resourceMetrics", "scopeMetrics", "metrics", body);
    let int = |key: &str, value: &str| logs(&format!(r#"[{{"body":{{"{key}":{value}}}}}]"#));
    let keys = vec![r#""":1"#; 1024].join(",");
    let kept = format!("{{{}}}", vec![format!(r#""":{{{keys}}}"#); 64].join(","));
    let points = |kind: &str, entry: &str| {
        let points = list(entry, 5_000);
        metrics(&format!(r#"[{{"{kind}":{{"dataPoints":{points}}}}}]"#))
    };
    let whole = |text: &str| format!(r#"{{"resourceLogs":"{text}"}}"#).into_bytes();
    let text = |byte: char| whole(&byte.to_string().repeat(1 << 18));
    // What is printed of each is just past a doubling.
    let past = |text: &str, printed: usize| text.repeat((1 << 20) / printed + 1);
    let long = "x".repeat((1 << 20) + 1) + r"\n";
    let bodies = [
        (
            "an attribute that is a list",
            LOGS,
            format!(r#"{{"resourceLogs":[{{"resource":{{"attributes":[["k",{kept}]]}}}}]}}"#)
                .into_bytes(),
        ),
        (
            "malformed: an object for a number",
            LOGS,
            int("intValue", &kept),
        ),
        (
            "malformed: an object for a number, its key escaped",
            LOGS,
            int(r"int\u0056alue", &kept),
        ),
        (
            "malformed: a list for a number",
            LOGS,
            int("intValue", &list(&format!("{{{keys}}}"), 64)),
        ),
        ("malformed: text for a list", LOGS, text('x')),
        (
            "malformed: text that can't be printed for a list",
            LOGS,
            text('\u{7f}'),
        ),
        (
            "malformed: two bytes that can't be printed",
            LOGS,
            text('\u{80}'),
        ),
        (
            "malformed: text with an escape for a list",
            LOGS,
            whole(&long),
        ),
        (
            "malformed: text with an escape for a number",
            LOGS,
            int("intValue", &format!(r#""{long}""#)),
        ),
        (
            "malformed: text for a list, after one with an escape",
            LOGS,
            format!(
                r#"{{"resourceLogs":[{{"schemaUrl":"{long}"}},{{"resource":"{}"}}]}}"#,
                past("x", 1)
            )
            .into_bytes(),
        ),
        (
            "malformed: backspaces for a list",
            LOGS,
            whole(&past(r"\b", 5)),
        ),
        (
            "malformed: two bytes that are no character yet",
            LOGS,
            whole(&past("\u{378}", 7)),
        ),
        (
            "malformed: braces in a string that never ends",
            LOGS,
            (r#""\x"#.to_string() + &"{".repeat(1 << 20)).into_bytes(),
        ),
        (
            "text cut off",
            LOGS,
            format!(r#"{{"resourceLogs":"{}"#, past("x", 1)).into_bytes(),
        ),
        (
            "malformed: numbers for points",
            METRICS,
            points("exponentialHistogram", "1"),
        ),
        (
            "malformed: text for points",
            METRICS,
            points("histogram", r#""1""#),
        ),
    ];
    bodies.into()
}

/// JSON whose values serde keeps, and copies for each value they are in.
fn copied_json_cases() -> Vec<Case> {
    let logs = |body: &str| json("resourceLogs", "scopeLogs", "logRecords", body);
    let metrics = |body: &str| json("resourceMetrics", "scopeMetrics", "metrics", body);
    let value = |value: &str| logs(&format!(r#"[{{"body":{value}}}]"#));
    let escaped = |len| format!(r#"{{"stringValue":"{}\n"}}"#, "x".repeat(len));
    let nested = |leaf: &str| {
        (0..12).fold(leaf.to_string(), |inner, _| {
            format!(r#"{{"arrayValue":{{"values":[{inner}]}}}}"#)
        })
    };
    // Past a doubling of the most points serde makes room for at once.
    let points = |kind: &str| {
        let points = list("{}", 81_000);
        metrics(&format!(r#"[{{"{kind}":{{"dataPoints":{points}}}}}]"#))
    };
    let named = r#"{"key":"http.method","value":{"stringValue":"GET"}}"#;
    let sum = format!(
        r#"{{"name":"http.server.requests","unit":"1","sum":{{"isMonotonic":true,"aggregationTemporality":2,"dataPoints":[{{"startTimeUnixNano":"1735500000000000000","timeUnixNano":"1735500010000000000","asInt":"42","attributes":{}}}]}}}}"#,
        list(named, 3)
    );
    let sums = list(&sum, 1000);
    vec![
        (
            "strings with escapes",
            LOGS,
            value(&format!(
                r#"{{"arrayValue":{{"values":{}}}}}"#,
                list(&escaped(1 << 12), 1000)
            )),
        ),
        (
            "a string with escapes, deep down",
            LOGS,
            value(&nested(&escaped(1 << 20))),
        ),
        (
            "a list nobody knows, deep down",
            METRICS,
            metrics(&format!(
                r#"[{{"metadata":[{{"key":"k","value":{}}}],"gauge":{{}}}}]"#,
                nested(&format!(r#"{{"other":{}}}"#, list("1", DOUBLED)))
            )),
        ),
        (
            "bytes with an escape in JSON",
            LOGS,
            value(&format!(
                r#"{{"bytesValue":"{}AAA\/"}}"#,
                "AAAA".repeat(1 << 18)
            )),
        ),
        ("ordinary metrics in JSON", METRICS, metrics(&sums)),
        ("histogram points in JSON", METRICS, points("histogram")),
        (
            "exponential points in JSON",
            METRICS,
            points("exponentialHistogram"),
        ),
    ]
}

#[cfg(feature = "transport-grpc-vector-compat")]
const BATCH: &str = "/scalo.transport.v1.Transport/RouteBatch";
#[cfg(feature = "transport-grpc-vector-compat")]
const PUSH: &str = "/scalo.transport.v1.Transport/Push";
#[cfg(feature = "transport-grpc-vector-compat")]
const EVENTS: &str = "/vector.Vector/PushEvents";

/// A map of `n` keys, each once, as it keeps one entry of a key.
#[cfg(feature = "transport-grpc-vector-compat")]
fn map(field: u8, value: &[u8], n: usize) -> Vec<u8> {
    let entry = |n: usize| [nest(1, format!("k{n}").as_bytes()), nest(2, value)].concat();
    (0..n).flat_map(|n| nest(field, &entry(n))).collect()
}

/// Messages for a native `RecordService`.
#[cfg(feature = "transport-grpc-vector-compat")]
fn record_cases() -> Vec<Case> {
    let header = [nest(1, b"content-type"), nest(2, b"application/json")].concat();
    let record = [
        nest(1, &[b'x'; 400]),
        nest(2, b"events.land"),
        nest(3, &header).repeat(2),
    ]
    .concat();
    let short = [nest(1, b"k"), nest(2, b"v")].concat();
    let large = vec![b'x'; 4 << 20];
    vec![
        ("ordinary batch", BATCH, nest(1, &record).repeat(1000)),
        ("a batch of 20", BATCH, nest(1, &nest(2, b"key")).repeat(20)),
        ("empty batch records", BATCH, empties(1, DOUBLED)),
        ("a full batch list", BATCH, empties(1, DOUBLED - 1)),
        ("empty headers", BATCH, nest(1, &empties(3, DOUBLED))),
        (
            "headers in records",
            BATCH,
            nest(1, &empties(3, 257)).repeat(257),
        ),
        (
            "short headers",
            BATCH,
            nest(1, &nest(3, &short).repeat(DOUBLED)),
        ),
        ("short keys", BATCH, nest(1, &nest(2, b"k")).repeat(DOUBLED)),
        (
            "one large record",
            BATCH,
            nest(1, &nest(1, &vec![b'x'; 4 << 20])),
        ),
        // The payload keeps the message while the key is copied.
        (
            "one large key",
            BATCH,
            nest(1, &[nest(1, &[b'x'; 5000]), nest(2, &large)].concat()),
        ),
        (
            "one large key beside an empty payload",
            BATCH,
            nest(1, &[nest(1, &[]), nest(2, &large)].concat()),
        ),
        (
            "one large header name",
            BATCH,
            nest(1, &nest(3, &nest(1, &large))),
        ),
        (
            "a batch cut off",
            BATCH,
            [empties(1, DOUBLED), vec![0x0a, 9]].concat(),
        ),
        (
            "ordinary push",
            PUSH,
            [nest(1, &vec![b'x'; 100_000]), map(3, b"v", 3)].concat(),
        ),
        ("push metadata", PUSH, map(3, b"v", DOUBLED)),
        (
            "a large topic",
            PUSH,
            nest(3, &[nest(1, b"topic"), nest(2, &large)].concat()),
        ),
    ]
}

/// Messages for a Vector `RecordService`.
#[cfg(feature = "transport-grpc-vector-compat")]
fn event_cases() -> Vec<Case> {
    let text = nest(1, b"GET /index.html 200 in 12 ms, 5120 bytes for a browser");
    let large = vec![b'x'; 4 << 20];
    let nested_map = within(&[7], &map(1, &nest(1, b"v"), 1));
    vec![
        (
            "one large field",
            EVENTS,
            within(&[1, 1], &map(1, &nest(1, &large), 1)),
        ),
        (
            "a large field after small ones",
            EVENTS,
            [
                nest(1, &nest(1, &map(1, &text, 1))).repeat(1000),
                within(&[1, 1], &map(1, &nest(1, &large), 1)),
            ]
            .concat(),
        ),
        (
            "ordinary events",
            EVENTS,
            nest(1, &nest(1, &map(1, &text, 10))).repeat(1000),
        ),
        // Each number is longer in JSON than it came.
        (
            "numbers after large fields",
            EVENTS,
            within(
                &[1, 1, 2, 8],
                &[
                    nest(1, &nest(1, &large)).repeat(2),
                    nest(1, &[vec![0x20], vec![0xff; 8], vec![0x7f]].concat()).repeat(1000),
                    nest(
                        1,
                        &[&[0x29][..], &(-f64::MIN_POSITIVE).to_le_bytes()].concat(),
                    )
                    .repeat(1000),
                ]
                .concat(),
            ),
        ),
        ("empty events", EVENTS, empties(1, DOUBLED)),
        (
            "empty logs",
            EVENTS,
            nest(1, &empties(1, 1)).repeat(DOUBLED),
        ),
        (
            "a log's fields",
            EVENTS,
            within(&[1, 1], &map(1, &[], DOUBLED)),
        ),
        (
            "logs of one field",
            EVENTS,
            nest(1, &nest(1, &map(1, &text, 1))).repeat(DOUBLED),
        ),
        (
            "maps of one field",
            EVENTS,
            within(&[1, 1], &map(1, &nested_map, DOUBLED)),
        ),
        (
            "an array of values",
            EVENTS,
            within(&[1, 1, 2, 8], &empties(1, DOUBLED)),
        ),
        (
            "arrays of one value",
            EVENTS,
            within(
                &[1, 1, 2, 8],
                &nest(1, &within(&[8], &empties(1, 1))).repeat(DOUBLED),
            ),
        ),
        (
            "metrics' tags",
            EVENTS,
            within(&[1, 2], &map(3, b"v", DOUBLED)),
        ),
        (
            "metrics' sample rates",
            EVENTS,
            within(&[1, 2, 8], &nest(2, &vec![1; DOUBLED])),
        ),
        (
            "metrics' samples",
            EVENTS,
            within(&[1, 2, 12], &empties(1, DOUBLED)),
        ),
    ]
}

/// As [`measure`], for a gRPC message, its status being gRPC's.
#[cfg(feature = "transport-grpc-vector-compat")]
async fn measure_record(path: &str, coding: &str, message: &[u8]) -> (isize, isize, isize, u16) {
    let mut limits = ServiceLimits::default();
    limits.budget = InFlightBudget::from_source(Arc::new(Total));
    let router = if path == EVENTS {
        Arc::new(RecordService::vector(App).with_limits(limits)).routes()
    } else {
        Arc::new(RecordService::native(App).with_limits(limits)).routes()
    };
    let len = u32::try_from(message.len()).unwrap().to_be_bytes();
    let is_compressed = u8::from(coding != "identity");
    let body = [&[is_compressed], len.as_slice(), message].concat();
    let sent = signed(body.len());
    // As HTTP/2 brings it.
    let mut body = bytes::Bytes::from(body);
    let mut frames = Vec::new();
    while !body.is_empty() {
        frames.push(Ok::<_, std::io::Error>(
            body.split_to(body.len().min(16 * 1024)),
        ));
    }
    drop(body);
    let body = Body::from_stream(tokio_stream::iter(frames));
    let request = Request::post(path)
        .header("content-type", "application/grpc")
        .header("grpc-encoding", coding)
        .header("te", "trailers")
        .body(body)
        .unwrap();
    let answer = tally(sent, router.oneshot(request)).await.unwrap();
    let status = answer.headers().get("grpc-status");
    let status = status.map_or(0, |status| status.to_str().unwrap().parse().unwrap());
    tallied(status)
}

/// Count what `answer` allocates and reserves, for a body of `sent` bytes.
async fn tally<T>(sent: isize, answer: impl Future<Output = T>) -> T {
    for count in [&SENT, &LIVE, &PEAK, &RESERVED, &MOST_RESERVED] {
        count.store(sent, Ordering::SeqCst);
    }
    OVER.store(0, Ordering::SeqCst);
    ARMED.store(true, Ordering::SeqCst);
    let answer = answer.await;
    ARMED.store(false, Ordering::SeqCst);
    answer
}

fn tallied(status: u16) -> (isize, isize, isize, u16) {
    let load = |count: &AtomicIsize| count.load(Ordering::SeqCst);
    (load(&OVER), load(&PEAK), load(&MOST_RESERVED), status)
}

/// tonic reads the message, so until it is whole it isn't reserved: once in the
/// body, and once in a buffer that doubles.
#[cfg(feature = "transport-grpc-vector-compat")]
#[tokio::test]
async fn records_hold_no_more_than_they_reserved() {
    let mut over = Vec::new();
    for (name, path, message) in record_cases().into_iter().chain(event_cases()) {
        let sent = signed(message.len());
        let (beyond, live, reserved, status) = measure_record(path, "identity", &message).await;
        let want = if name.ends_with("cut off") { 13 } else { 0 };
        assert_eq!(status, want, "{name}");
        let is_reserved = SENT.load(Ordering::SeqCst) == 0;
        assert_eq!(is_reserved, want == 0, "{name}");
        if name.starts_with("ordinary") && reserved > 3 * live {
            over.push(format!("{name}: {reserved} reserved for {live}"));
        }
        // One cut off is turned down with nothing reserved.
        let (before, after) = if is_reserved {
            (OVER_BEFORE.load(Ordering::SeqCst), beyond)
        } else {
            (beyond, 0)
        };
        let figures = format!(
            "{name}: {sent} sent, {live} live, {reserved} reserved, {before} beyond the \
             message before that and {after} after"
        );
        println!("{figures}");
        if after > 5 * SERVICE || before > sent + 10 * SERVICE {
            over.push(figures);
        }
    }
    // tonic sizes the buffer it decompresses into from the compressed length.
    let record = nest(1, &[b'x'; 5000]);
    for (name, path, message) in [
        ("a batch in gzip", BATCH, nest(1, &record)),
        ("a push in gzip", PUSH, record),
    ] {
        let padded = flate2::GzBuilder::new().extra(vec![b'x'; (1 << 16) - 1]);
        let mut padded = padded.write(Vec::new(), flate2::Compression::fast());
        padded.write_all(&message).unwrap();
        let status = measure_record(path, "gzip", &padded.finish().unwrap())
            .await
            .3;
        assert_eq!(status, 0, "{name}");
        let held = OVER_HELD.load(Ordering::SeqCst);
        println!("{name}: {held} beyond the reserved in the handler");
        if held > 5 * SERVICE {
            over.push(format!("{name}: {held} beyond the reserved in the handler"));
        }
    }
    assert!(over.is_empty(), "{over:#?}");
}

/// Hand `body` to the service. Returns the most that was live beyond what was
/// reserved, then the most of each, and the answer's status.
async fn measure(
    path: &str,
    kind: &str,
    coding: &str,
    body: Vec<u8>,
) -> (isize, isize, isize, u16) {
    let config = OtlpListenConfig::default();
    let budget = InFlightBudget::from_source(Arc::new(Total));
    let service = OtlpService::builder(&config, App).unwrap();
    let router = service.budget(budget).build().router();
    let body = body.into_boxed_slice();
    let sent = signed(body.len());
    let request = Request::post(path)
        .header("content-type", kind)
        .header("content-encoding", coding)
        .body(Body::from(body.into_vec()))
        .unwrap();
    let response = tally(sent, router.oneshot(request)).await.unwrap();
    let left = SENT.load(Ordering::SeqCst);
    assert_eq!(left, 0, "the body was never reserved");
    let (over, live, reserved, status) = tallied(response.status().as_u16());
    let over = over.max(OVER_BEFORE.load(Ordering::SeqCst));
    (over, live, reserved, status)
}

/// Lists, strings and numbers that have just moved to a larger buffer, on both
/// encodings, and none takes more than was reserved for it.
#[tokio::test]
async fn a_request_holds_no_more_than_it_reserved() {
    let mut over = Vec::new();
    let protobuf = "application/x-protobuf";
    let all = [
        (protobuf, "identity", SERVICE, protobuf_cases()),
        (protobuf, "identity", SERVICE, string_cases()),
        ("application/json", "identity", SERVICE, json_cases()),
        ("application/json", "identity", SERVICE, copied_json_cases()),
        ("application/json", "identity", SERVICE, odd_json_cases()),
        (protobuf, "gzip", SERVICE, gzip_cases()),
        #[cfg(feature = "compression")]
        (protobuf, "zstd", SERVICE, zstd_cases()),
    ];
    let each = |(kind, coding, service, cases): (_, _, _, Vec<Case>)| {
        let cases = cases.into_iter();
        cases.map(move |case| (kind, coding, service, case))
    };
    for (kind, coding, service, (name, path, body)) in all.into_iter().flat_map(each) {
        let sent = body.len();
        let (beyond, live, reserved, status) = measure(path, kind, coding, body).await;
        let want = match name {
            name if name.ends_with("cut off") || name.starts_with("malformed") => 400,
            name if name.ends_with("over the limit") => 413,
            _ => 200,
        };
        assert_eq!(status, want, "{name}");
        // More than needed turns away requests there is room for.
        if name.starts_with("ordinary") && reserved > 3 * live {
            over.push(format!("{name}: {reserved} reserved for {live}"));
        }
        println!("{name}: {sent} sent, {live} live, {reserved} reserved, {beyond} beyond");
        if beyond > service {
            over.push(format!(
                "{name}: {beyond} bytes beyond the {reserved} reserved"
            ));
        }
    }
    assert!(over.is_empty(), "{over:#?}");
}
