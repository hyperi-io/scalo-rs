// Project:   scalo
// File:      crates/scalo/tests/hostile_input.rs
// Purpose:   Hostile-input tables for the payload codecs, record frames, OTLP and decompressors
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Hostile input against the entry points that decode untrusted bytes.
//!
//! Each case runs on a 2 MiB stack, a runtime worker's, and must return
//! without a panic, because release builds abort on one. Its peak live memory
//! is bounded by a multiple of its input, so no length prefix or count can
//! claim memory the input never carried. This test owns the global allocator,
//! which is why it is its own binary.
#![cfg(feature = "transport")]

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use scalo::transport::{PayloadFormat, Record};

/// A runtime worker's stack.
const WORKER_STACK: usize = 2 * 1024 * 1024;

/// Nesting far past any parser's depth limit.
const DEEP: usize = 100_000;

/// Live bytes a case may hold per input byte, past [`ALLOWANCE`].
const BYTES_PER_INPUT_BYTE: usize = 64;

/// Live bytes a case may hold whatever its input.
const ALLOWANCE: usize = 4 * 1024 * 1024;

thread_local! {
    /// Set on the case's thread only.
    static ARMED: Cell<bool> = const { Cell::new(false) };
}
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn armed() -> bool {
    ARMED.try_with(Cell::get).unwrap_or(false)
}

fn grew(by: usize) {
    let live = LIVE.fetch_add(by, Ordering::Relaxed) + by;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

fn shrank(by: usize) {
    // Memory allocated before arming can be freed while armed.
    let _ = LIVE.try_update(Ordering::Relaxed, Ordering::Relaxed, |live| {
        Some(live.saturating_sub(by))
    });
}

/// The system allocator, tracking the armed thread's live bytes and their peak.
struct Tracking;

// SAFETY: every call forwards its own layout and pointer to the system
// allocator, and the counters never allocate, so they can't re-enter.
#[allow(unsafe_code, reason = "an allocator is an unsafe trait")]
unsafe impl GlobalAlloc for Tracking {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if armed() {
            grew(layout.size());
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if armed() {
            shrank(layout.size());
        }
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if armed() {
            shrank(layout.size());
            grew(new_size);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static ALLOCATOR: Tracking = Tracking;

/// Run `case` on a worker-sized stack and check it neither panics nor holds
/// more live memory than its `input_len` bytes allow.
fn hostile(name: &str, input_len: usize, case: impl FnOnce() + Send + 'static) {
    let worker = std::thread::Builder::new()
        .stack_size(WORKER_STACK)
        .spawn(move || {
            LIVE.store(0, Ordering::Relaxed);
            PEAK.store(0, Ordering::Relaxed);
            ARMED.set(true);
            case();
            ARMED.set(false);
            PEAK.load(Ordering::Relaxed)
        })
        .expect("spawn the case's thread");
    let Ok(peak) = worker.join() else {
        panic!("{name}: panicked on hostile input");
    };
    let bound = input_len * BYTES_PER_INPUT_BYTE + ALLOWANCE;
    assert!(
        peak <= bound,
        "{name}: {peak} bytes live at once from {input_len} input bytes, over {bound}"
    );
}

/// `prefix` then `unit` repeated `times`.
fn repeat(prefix: &[u8], unit: &[u8], times: usize) -> Vec<u8> {
    let mut out = prefix.to_vec();
    for _ in 0..times {
        out.extend_from_slice(unit);
    }
    out
}

/// JSON a parser has to refuse or bound: synthetic bombs, then the
/// JSONTestSuite parsing cases.
fn json_cases() -> Vec<(String, Vec<u8>)> {
    let mut closed = repeat(b"", b"[", 10_000);
    closed.extend(std::iter::repeat_n(b']', 10_000));
    let synthetic: Vec<(&str, Vec<u8>)> = vec![
        ("array nesting bomb", repeat(b"", b"[", DEEP)),
        ("object nesting bomb", repeat(b"", b"{\"a\":", DEEP)),
        ("closed nesting 10k", closed),
        ("unterminated string", repeat(b"\"", b"a", 1 << 20)),
        ("megabyte number", repeat(b"", b"9", 1 << 20)),
        ("huge exponent", b"1e999999999999".to_vec()),
        (
            "invalid utf-8 in a string",
            b"{\"a\":\"\xff\xfe\xc0\x80\xed\xa0\x80\"}".to_vec(),
        ),
        ("bom then nesting", repeat(b"\xef\xbb\xbf", b"[", DEEP)),
        ("empty", Vec::new()),
        ("lone nul", vec![0]),
    ];
    let mut cases: Vec<(String, Vec<u8>)> = synthetic
        .into_iter()
        .map(|(name, input)| (name.to_owned(), input))
        .collect();
    cases.extend(json_corpus());
    cases
}

/// The vendored JSONTestSuite cases, by file name.
fn json_corpus() -> Vec<(String, Vec<u8>)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/hostile/jsontestsuite");
    let mut cases: Vec<(String, Vec<u8>)> = std::fs::read_dir(&dir)
        .expect("read the JSON corpus directory")
        .map(|entry| entry.expect("a corpus entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .map(|path| {
            let input = std::fs::read(&path).expect("read a corpus case");
            let name = path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned();
            (name, input)
        })
        .collect();
    assert!(
        cases.len() > 300,
        "{} JSON corpus cases, expected over 300",
        cases.len()
    );
    cases.sort();
    cases
}

/// MessagePack whose nesting or length prefixes claim more than it carries.
fn msgpack_cases() -> Vec<(&'static str, Vec<u8>)> {
    vec![
        ("fixarray nesting bomb", vec![0x91; DEEP]),
        (
            "fixmap nesting bomb",
            repeat(b"", &[0x81, 0xa1, b'a'], DEEP),
        ),
        ("array32 count lie", vec![0xdd, 0xff, 0xff, 0xff, 0xff]),
        ("map32 count lie", vec![0xdf, 0xff, 0xff, 0xff, 0xff]),
        (
            "bin32 length lie",
            vec![0xc6, 0xff, 0xff, 0xff, 0xff, 1, 2, 3],
        ),
        ("str32 length lie", vec![0xdb, 0xff, 0xff, 0xff, 0xff, b'a']),
        ("ext32 length lie", vec![0xc9, 0xff, 0xff, 0xff, 0xff, 1]),
        (
            "1 Mi nils claimed, 16 sent",
            repeat(&[0xdd, 0x00, 0x10, 0x00, 0x00], &[0xc0], 16),
        ),
        ("reserved byte", vec![0xc1]),
        ("truncated float64", vec![0xcb, 0x40]),
    ]
}

#[test]
fn codec_parse_bounds_hostile_json_and_msgpack() {
    let json = json_cases()
        .into_iter()
        .map(|(n, b)| (n, b, PayloadFormat::Json));
    let auto = json_cases()
        .into_iter()
        .map(|(n, b)| (n, b, PayloadFormat::Auto));
    let msgpack = msgpack_cases()
        .into_iter()
        .map(|(n, b)| (n.to_owned(), b, PayloadFormat::MsgPack));
    for (name, input, format) in json.chain(auto).chain(msgpack) {
        let len = input.len();
        let payload = Bytes::from(input);
        hostile(&format!("codec::parse {format:?} {name}"), len, move || {
            let _ = std::hint::black_box(scalo::transport::parse(&payload, format));
        });
    }
}

#[cfg(feature = "worker-batch")]
#[test]
fn parse_payload_bounds_hostile_json_and_msgpack() {
    use scalo::worker::engine::parse::parse_payload;

    let json = json_cases()
        .into_iter()
        .map(|(n, b)| (n, b, PayloadFormat::Json));
    let msgpack = msgpack_cases()
        .into_iter()
        .map(|(n, b)| (n.to_owned(), b, PayloadFormat::MsgPack));
    for (name, input, format) in json.chain(msgpack) {
        let len = input.len();
        hostile(
            &format!("parse_payload {format:?} {name}"),
            len,
            move || {
                let _ = std::hint::black_box(parse_payload(&input, format.into()));
            },
        );
    }
}

#[cfg(feature = "expression")]
#[test]
fn filter_evaluate_bounds_hostile_json() {
    use std::sync::Arc;

    use scalo::transport::filter::compiled::CompiledFilter;
    use scalo::transport::filter::{FilterAction, FilterDirection, TransportFilterTierConfig};

    let tiers = TransportFilterTierConfig {
        allow_cel_filters_in: true,
        allow_complex_filters_in: true,
        ..TransportFilterTierConfig::default()
    };
    let expressions = [
        "has(a)",
        r#"a.b == "x""#,
        r#"a.b.c.d == "x" && size(a) > 0"#,
        r#"a.matches("^x+$")"#,
    ];
    for expression in expressions {
        let filter: Arc<CompiledFilter> = Arc::new(
            CompiledFilter::from_expression(
                expression,
                FilterAction::Drop,
                FilterDirection::In,
                &tiers,
            )
            .unwrap_or_else(|e| panic!("{expression}: {e}")),
        );
        for (name, input) in json_cases() {
            let len = input.len();
            let filter = Arc::clone(&filter);
            hostile(&format!("filter `{expression}` {name}"), len, move || {
                let _ = std::hint::black_box(filter.evaluate(&input));
            });
        }
    }
}

/// A rule set reads fields of each JSON case through native matches, a
/// condition grippo lowers and one left to CEL, from the bytes when they pass
/// the depth check and from the value tree when they parse.
#[cfg(feature = "rules")]
#[test]
fn rules_evaluate_bounds_hostile_json() {
    use std::sync::Arc;

    use scalo::rules::{JsonPayload, MatchConfig, RuleConfig, RuleSet, RuleSetConfig, SetAction};

    let config = RuleSetConfig::new("hostile", ["_source"])
        .rule(
            RuleConfig::new("native", "_source", SetAction::value("n")).matching(MatchConfig::all(
                vec![MatchConfig::exists("a.b"), MatchConfig::equals("a", "x")],
            )),
        )
        .rule(RuleConfig::new("lowered", "_source", SetAction::value("l")).when(r#"a.b == "x""#))
        .rule(
            RuleConfig::new("cel", "_source", SetAction::value("c"))
                .when(r#"size(a.b) > 2 || has(a.c) && a.c.startsWith("x")"#),
        )
        .rule(RuleConfig::new("from", "_source", SetAction::from("a.b.c")));
    let set = Arc::new(RuleSet::compile(&config).unwrap_or_else(|e| panic!("{e}")));
    for (name, input) in json_cases() {
        let len = input.len();
        let set = Arc::clone(&set);
        hostile(&format!("rules evaluate {name}"), len, move || {
            if let Some(payload) = JsonPayload::new(&input) {
                std::hint::black_box(set.evaluate(&payload));
            }
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&input) {
                std::hint::black_box(set.evaluate(&value));
            }
        });
    }
}

/// OTLP requests that claim many entries or nest deep, for each signal in each
/// encoding, on a limit of 10,000 entries, and how many log records, metrics or
/// spans come of each.
#[cfg(all(feature = "transport-otlp", feature = "http-server"))]
#[test]
fn otlp_decode_bounds_hostile_requests() {
    use scalo::transport::otlp::{OtlpEncoding, OtlpExport, OtlpSignal, log_records};

    const MAX_ENTRIES: usize = 10_000;
    // `field` holds `body`, length-delimited.
    let nest = |field: u8, body: &[u8]| {
        let mut len = body.len();
        let mut out = vec![field << 3 | 2];
        while len > 0x7f {
            out.push(u8::try_from(len & 0x7f).expect("7 bits") | 0x80);
            len >>= 7;
        }
        out.push(u8::try_from(len).expect("7 bits"));
        out.extend_from_slice(body);
        out
    };
    // The block and the scope round `count` empty records of the scope's field 2.
    let records = |count: usize| nest(1, &nest(2, &repeat(&[], &[0x12, 0], count)));
    let lists = (0..5_000).fold(Vec::new(), |inner, _| nest(5, &nest(1, &inner)));
    let deepest = scalo::parse_guard::MAX_PARSE_DEPTH;
    // A request with a field of no meaning, `levels` deep in all.
    let levels = |levels: usize| {
        let (open, close) = ("[".repeat(levels - 1), "]".repeat(levels - 1));
        format!("{{\"x\":{open}{close}}}").into_bytes()
    };
    // The signal, its lists' names, a record and how many of those fit, and
    // whether a list stands for a record.
    for (signal, [blocks, scopes, items], record, fits, as_list) in [
        (
            OtlpSignal::Logs,
            ["resourceLogs", "scopeLogs", "logRecords"],
            "{}",
            8_000,
            true,
        ),
        (
            OtlpSignal::Metrics,
            ["resourceMetrics", "scopeMetrics", "metrics"],
            r#"{"gauge":{"dataPoints":[]}}"#,
            3_000,
            false,
        ),
        (
            OtlpSignal::Traces,
            ["resourceSpans", "scopeSpans", "spans"],
            "{}",
            8_000,
            true,
        ),
    ] {
        // `count` records, each `record`.
        let listed = |record: &str, count: usize| {
            let list = vec![record; count].join(",");
            format!("{{\"{blocks}\":[{{\"{scopes}\":[{{\"{items}\":[{list}]}}]}}]}}").into_bytes()
        };
        let open = format!("{{\"{blocks}\":").into_bytes();
        let binary = [
            ("a million blocks", repeat(&[], &[0x0a, 0], 1 << 20), None),
            ("a million records", records(1 << 20), None),
            ("one record too many", records(MAX_ENTRIES - 1), None),
            ("the most records", records(MAX_ENTRIES - 2), Some(9_998)),
            (
                "a length lie",
                vec![0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f],
                None,
            ),
            ("groups in groups", vec![0x0b; DEEP], None),
            (
                // Lists of lists in a log's body. A gauge's exemplars have no
                // field 1, so nothing in a metric nests, and a span's name is no
                // message.
                "deep lists",
                nest(1, &nest(2, &nest(2, &nest(5, &lists)))),
                (signal == OtlpSignal::Metrics).then_some(1),
            ),
        ];
        let json = [
            (
                "a million blocks",
                [
                    &repeat(&[&open[..], b"[{}"].concat(), b",{}", 1 << 20)[..],
                    b"]}",
                ]
                .concat(),
                None,
            ),
            ("a million records as lists", listed("[]", 1 << 20), None),
            (
                "records as lists",
                listed("[]", 8_000),
                as_list.then_some(8_000),
            ),
            ("records", listed(record, fits), Some(fits)),
            ("too many records", listed(record, 10_000), None),
            ("the deepest", levels(deepest), Some(0)),
            ("one level deeper", levels(deepest + 1), None),
            ("deep arrays", repeat(&open, b"[", DEEP), None),
            ("deep objects", repeat(b"", &open, DEEP), None),
        ];
        let cases = binary
            .map(|case| (OtlpEncoding::Protobuf, case))
            .into_iter()
            .chain(json.map(|case| (OtlpEncoding::Json, case)));
        for (encoding, (name, input, want)) in cases {
            let len = input.len();
            hostile(&format!("{signal:?} {encoding:?} {name}"), len, move || {
                let export = OtlpExport::decode(signal, encoding, &input, MAX_ENTRIES);
                let made = export.ok().map(|export| match export {
                    OtlpExport::Logs(logs) => log_records(logs).len(),
                    OtlpExport::Metrics(request) => request
                        .resource_metrics
                        .iter()
                        .flat_map(|resource| &resource.scope_metrics)
                        .map(|scope| scope.metrics.len())
                        .sum(),
                    OtlpExport::Traces(request) => request
                        .resource_spans
                        .iter()
                        .flat_map(|resource| &resource.scope_spans)
                        .map(|scope| scope.spans.len())
                        .sum(),
                    other => panic!("no such signal: {other:?}"),
                });
                assert_eq!(made, want);
            });
        }
    }
}

#[test]
fn record_decode_bounds_hostile_frames() {
    // Version 1, empty payload, no key.
    let head: &[u8] = &[1, 0, 0, 0, 0, 0];
    let lie = u32::MAX.to_le_bytes();
    let mut count_lie = head.to_vec();
    count_lie.extend_from_slice(&lie);
    let mut many_headers = head.to_vec();
    many_headers.extend_from_slice(&(128_u32 * 1024).to_le_bytes());
    many_headers.extend(std::iter::repeat_n(0_u8, 128 * 1024 * 8));
    many_headers.extend_from_slice(&[0, 1]);
    let cases: Vec<(&str, Vec<u8>)> = vec![
        ("empty", Vec::new()),
        ("unknown version", vec![0xff]),
        ("payload length lie", [&[1][..], &lie].concat()),
        ("key length lie", [&[1, 0, 0, 0, 0, 1][..], &lie].concat()),
        ("header count lie", count_lie),
        ("128 Ki empty headers, all sent", many_headers),
        ("truncated length", vec![1, 0xff, 0xff]),
    ];
    for (name, input) in cases {
        let len = input.len();
        hostile(&format!("Record::decode {name}"), len, move || {
            let _ = std::hint::black_box(Record::decode(&input));
        });
    }
}

#[cfg(feature = "compression")]
#[test]
fn decompress_refuses_bombs_and_length_lies_within_its_limit() {
    use scalo::compression::{Codec, Compression};

    const LIMIT: usize = 1024 * 1024;
    let codecs: &[Codec] = if cfg!(feature = "compression-snappy") {
        &[Codec::Zstd, Codec::Lz4, Codec::Gzip, Codec::Snappy]
    } else {
        &[Codec::Zstd, Codec::Lz4, Codec::Gzip]
    };
    let zeros = vec![0_u8; 32 * 1024 * 1024];
    let mut cases: Vec<(String, Codec, Vec<u8>)> = Vec::new();
    for &codec in codecs {
        let bomb = Compression::new(codec)
            .compress(&zeros)
            .expect("compress the bomb");
        let half = bomb[..bomb.len() / 2].to_vec();
        let twice = [&bomb[..], &bomb].concat();
        cases.push((format!("{codec} 32 MiB bomb"), codec, bomb));
        cases.push((format!("{codec} two bombs back to back"), codec, twice));
        cases.push((format!("{codec} truncated"), codec, half));
        cases.push((format!("{codec} garbage"), codec, vec![0xff; 64]));
        cases.push((
            format!("{codec} length lie"),
            codec,
            vec![0xff, 0xff, 0xff, 0x7f, 0, 0, 0, 0],
        ));
    }
    drop(zeros);
    for (name, codec, input) in cases {
        let len = input.len();
        hostile(&format!("decompress {name}"), len, move || {
            if let Ok(bytes) = Compression::new(codec).decompress(&input, LIMIT) {
                assert!(bytes.len() <= LIMIT, "decompressed past its limit");
            }
        });
    }
    // A zstd frame header claiming 60 MiB over one empty block, under a
    // limit above the claim, bare and behind a 2 KiB skippable frame.
    let claim = [
        0x28, 0xb5, 0x2f, 0xfd, 0xa0, 0x00, 0x00, 0xc0, 0x03, 0x01, 0x00, 0x00,
    ];
    let mut padded = vec![0x50, 0x2a, 0x4d, 0x18];
    padded.extend_from_slice(&2048_u32.to_le_bytes());
    padded.resize(padded.len() + 2048, 0);
    padded.extend_from_slice(&claim);
    for (name, input) in [("bare", claim.to_vec()), ("padded", padded)] {
        let len = input.len();
        hostile(
            &format!("decompress zstd size claim {name}"),
            len,
            move || {
                if let Ok(bytes) = Compression::new(Codec::Zstd).decompress(&input, 64 << 20) {
                    assert!(bytes.is_empty(), "an empty frame decoded to bytes");
                }
            },
        );
    }
}

/// Units a framing has to refuse, cut or read past: count and length lies,
/// floods of tiny records, a record past its limit, nesting and bytes that
/// are not text.
fn framing_cases() -> Vec<(&'static str, Vec<u8>)> {
    let mut closed = repeat(b"", b"[", DEEP);
    closed.extend(std::iter::repeat_n(b']', DEEP));
    vec![
        ("empty lines", repeat(b"", b"\n", 1 << 20)),
        (
            "tiny records past max_records",
            repeat(b"", b"{}\n", 200_000),
        ),
        ("one line past max_record_bytes", repeat(b"", b"a", 2 << 20)),
        ("carriage returns", repeat(b"", b"\r", 1 << 20)),
        (
            "octet count past u64",
            b"99999999999999999999999 x".to_vec(),
        ),
        (
            "octet count past max_frame_bytes, cut short",
            b"4294967295 abc".to_vec(),
        ),
        ("counted 1-byte frames", repeat(b"", b"1 x", 200_000)),
        ("count with no space", repeat(b"", b"7", 1 << 20)),
        ("open brackets", repeat(b"", b"[", DEEP)),
        ("closed nesting", closed),
        ("unterminated string", repeat(b"[\"", b"a", 1 << 20)),
        (
            "wrapped key over open brackets",
            repeat(b"{\"records\":", b"[", DEEP),
        ),
        (
            "NUL and invalid UTF-8 lines",
            repeat(b"", &[0, 0xff, 0xfe, b'\n'], 100_000),
        ),
    ]
}

/// Every built-in framing decodes each case as a whole unit, and each that
/// streams takes it off a `StreamDecoder` in 64 KiB reads, drained after each
/// as a reader does, under the limits a receiver sets.
#[test]
fn framing_decode_bounds_hostile_units() {
    use scalo::framing::{BUILT_IN, DecodeLimits, FramingConfig, StreamDecoder};

    let limits = DecodeLimits {
        max_decoded_bytes: 16 << 20,
        max_record_bytes: 1 << 20,
        max_frame_bytes: 1 << 20,
        max_records: DecodeLimits::DEFAULT_MAX_RECORDS,
    };
    for &name in BUILT_IN {
        let config = FramingConfig {
            framing_type: name.to_string(),
            ..FramingConfig::default()
        };
        for (case, input) in framing_cases() {
            let len = input.len();
            let framing = config.build().expect("a built-in framing builds");
            hostile(&format!("{name} decode {case}"), len, move || {
                let decoded = framing.decode(&input, &limits);
                std::hint::black_box(decoded.map(|d| d.records.len()).ok());
                if !framing.streams() {
                    return;
                }
                let mut stream = StreamDecoder::new(framing, limits);
                let drain = |stream: &mut StreamDecoder| {
                    while let Ok(Some(frame)) = stream.next_frame() {
                        std::hint::black_box(frame);
                    }
                };
                for read in input.chunks(64 * 1024) {
                    stream.push(read);
                    drain(&mut stream);
                }
                stream.finish();
                drain(&mut stream);
            });
        }
    }
}

/// A hostile payload goes into a DLQ entry, is held to a size cap and written
/// as a line, and the line reads back. Each JSON case and each DLQ-shaped
/// header bomb is also read as a line from a damaged file or topic.
#[cfg(feature = "dlq")]
#[test]
fn dlq_entries_bound_hostile_payloads_and_lines() {
    use scalo::dlq::DlqEntry;

    let mut deep_tags = repeat(b"{\"_tags\":", b"[", 10_000);
    deep_tags.extend(std::iter::repeat_n(b']', 10_000));
    deep_tags.push(b'}');
    let lines: Vec<(String, Vec<u8>)> = vec![
        (
            "org id over open brackets".into(),
            repeat(b"{\"_org_id\":", b"[", DEEP),
        ),
        ("tags 10k deep".into(), deep_tags),
        (
            "raw base64 that isn't".into(),
            br#"{"timestamp":1,"service":"s","reason":"r","attempts":0,"_raw":"!!!!","_raw_encoding":"base64"}"#.to_vec(),
        ),
        (
            "raw and json both".into(),
            br#"{"timestamp":1,"service":"s","reason":"r","attempts":0,"_raw":"a","_json":{}}"#.to_vec(),
        ),
    ];
    for (name, input) in json_cases().into_iter().chain(lines) {
        let len = input.len();
        let line = input.clone();
        hostile(&format!("DlqEntry line {name}"), len, move || {
            let _ = std::hint::black_box(serde_json::from_slice::<DlqEntry>(&line));
        });
        hostile(&format!("DlqEntry payload {name}"), len, move || {
            for cap in [usize::MAX, 4096] {
                let entry = DlqEntry::new("svc", "hostile", input.clone()).truncate_to(cap);
                let written = serde_json::to_vec(&entry).expect("an entry serialises");
                let read: DlqEntry = serde_json::from_slice(&written).expect("its line reads back");
                std::hint::black_box(read);
            }
        });
    }
}

#[cfg(feature = "config")]
#[test]
fn env_values_bound_hostile_nesting() {
    use scalo::config::flat_env::{ApplyFlatEnv, Normalize};

    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Text {
        #[serde(default)]
        text: String,
        #[serde(default)]
        port: u16,
    }
    impl ApplyFlatEnv for Text {
        fn apply_flat_env(&mut self, _prefix: &str) {}
    }
    impl Normalize for Text {}

    // Linux holds one argument or environment string to 128 KiB.
    const ENV_MAX: usize = 128 * 1024 - 1;
    let cases: [(&str, String); 4] = [
        ("array nesting", "[".repeat(ENV_MAX)),
        ("table nesting", "{a=".repeat(ENV_MAX / 3)),
        (
            "closed nesting",
            format!("{}{}", "[".repeat(ENV_MAX / 2), "]".repeat(ENV_MAX / 2)),
        ),
        ("long integer", "9".repeat(ENV_MAX)),
    ];
    // APP_ENV is read by its own probe before the cascade loads.
    for field in ["TEXT", "PORT", "APP_ENV"] {
        for (name, value) in &cases {
            let len = value.len();
            let value = value.clone();
            let var = format!("HOSTILE_ENV__{field}");
            hostile(&format!("env {field} {name}"), len, move || {
                let _ = temp_env::with_var(&var, Some(&value), || {
                    std::hint::black_box(
                        scalo::config::load_typed::<Text>(None, "HOSTILE_ENV").is_ok(),
                    )
                });
            });
        }
    }
}
