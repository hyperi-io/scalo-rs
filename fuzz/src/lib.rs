// Project:   scalo
// File:      fuzz/src/lib.rs
// Purpose:   The entry points the fuzz target dispatches to, and their seeds
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each [`Entry`] is one scalo entry point that reads untrusted bytes. A seed's
//! first byte is the index of the entry it feeds, so the target and the seed
//! writer share [`entries`] and can't drift apart.

use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use scalo::compression::{Codec, Compression};
use scalo::dlq::DlqEntry;
use scalo::framing::{BUILT_IN, DecodeLimits, FramingConfig, StreamDecoder};
use scalo::rules::{JsonPayload, MatchConfig, RuleConfig, RuleSet, RuleSetConfig, SetAction};
use scalo::transport::filter::compiled::CompiledFilter;
use scalo::transport::filter::{FilterAction, FilterDirection, TransportFilterTierConfig};
use scalo::transport::otlp::{OtlpEncoding, OtlpExport, OtlpSignal, log_records, log_rows};
use scalo::transport::{PayloadFormat, Record};
use scalo::worker::engine::parse::parse_payload;

/// The decompression limit, which no output may pass.
const LIMIT: usize = 1 << 20;

/// What an entry reads, which picks its seeds.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Feed {
    Json,
    MsgPack,
    RecordFrame,
    Compressed(Codec),
    Framed(Codec),
    Units,
    Otlp,
    OtlpJson,
    UdpPackets,
    SignedFiles,
}

/// One entry point, called with the input after the pick byte.
pub struct Entry {
    pub feed: Feed,
    pub run: Box<dyn Fn(&[u8]) + Send + Sync>,
}

fn entry(feed: Feed, run: impl Fn(&[u8]) + Send + Sync + 'static) -> Entry {
    Entry {
        feed,
        run: Box::new(run),
    }
}

/// Every entry point, in the order seeds index them.
#[must_use]
pub fn entries() -> Vec<Entry> {
    let mut entries = Vec::new();
    for (feed, format) in [
        (Feed::Json, PayloadFormat::Json),
        (Feed::Json, PayloadFormat::Auto),
        (Feed::MsgPack, PayloadFormat::MsgPack),
    ] {
        entries.push(entry(feed, move |input| {
            let _ = scalo::transport::parse(&Bytes::copy_from_slice(input), format);
        }));
        if format != PayloadFormat::Auto {
            entries.push(entry(feed, move |input| {
                let _ = parse_payload(input, format.into());
            }));
        }
    }
    entries.push(entry(Feed::RecordFrame, |input| {
        let _ = Record::decode(input);
    }));
    for codec in [Codec::Zstd, Codec::Lz4, Codec::Gzip, Codec::Snappy] {
        entries.push(entry(Feed::Compressed(codec), move |input| {
            if let Ok(bytes) = Compression::new(codec).decompress(input, LIMIT) {
                assert!(bytes.len() <= LIMIT, "{codec} decompressed past its limit");
            }
        }));
        entries.push(entry(Feed::Framed(codec), move |input| {
            if let Ok(bytes) = Compression::new(codec).decode_limited(input, LIMIT) {
                assert!(bytes.len() <= LIMIT, "{codec} decoded past its limit");
            }
        }));
    }
    entries.extend(BUILT_IN.iter().map(|&name| framing(name)));
    entries.extend(filters());
    entries.push(rules());
    entries.push(entry(Feed::Json, |input| {
        let _ = serde_json::from_slice::<DlqEntry>(input);
    }));
    entries.extend(otlp());
    // Its entry point is there only in a fuzzing build. A seed is written by a
    // plain one.
    entries.push(entry(Feed::UdpPackets, |input| {
        #[cfg(fuzzing)]
        scalo::transport::udp::take_packets(input);
        let _ = input;
    }));
    entries.push(entry(Feed::SignedFiles, |input| {
        #[cfg(fuzzing)]
        scalo::transport::signed_files::read_signed_files(input);
        let _ = input;
    }));
    entries
}

/// One step of [`Feed::UdpPackets`]: a packet of `kind` numbered `number`, its
/// checksums left for the entry point to fill in.
fn udp_step(step: u8, kind: u8, number: u8, rest: &[&[u8]]) -> Vec<u8> {
    let mut packet = [b"SU".as_slice(), &[1, kind, 0, 0, 0, 0], &[7; 16]].concat();
    packet.extend_from_slice(&u64::from(number).to_be_bytes());
    packet.extend(rest.concat());
    let len = u16::try_from(packet.len()).expect("a short packet");
    [&[step][..], &len.to_be_bytes(), &packet].concat()
}

/// Sessions of one sender: a whole message, one with a packet missing, a
/// heartbeat past them and a last one after a wait.
fn udp_seeds() -> Vec<Vec<u8>> {
    let record = [1, 1, 0, 0, 0, b'a', 0, 0, 0, 0, 0, 0, 0];
    let message = [
        &[0; 8][..],
        &[0, 0, 0, 1, 1, b's', 0, 0, 0, 13],
        &record,
        &[0],
    ]
    .concat();
    let whole = udp_step(
        0,
        1,
        0,
        &[&[0, 0, 0, 31, 0, 0, 0, 0, 0, 1, 0, 5, 0, 0], &message],
    );
    let head = [0, 0, 4, 0, 0, 0, 0, 0, 0, 2, 0, 6, 0];
    let part = |kind, place| udp_step(2, kind, 1, &[&head, &[place], &[0; 512]]);
    let beat = |step, flags| udp_step(step, 3, 2, &[&[flags], &[0; 7], &[2, 1, b's']]);
    vec![
        whole.clone(),
        [whole.clone(), part(1, 0), part(2, 3), beat(4, 0)].concat(),
        [whole, part(1, 1), beat(6, 1)].concat(),
    ]
}

/// An OTLP request of each signal in each encoding, and what a log request
/// becomes.
fn otlp() -> Vec<Entry> {
    let mut entries = Vec::new();
    for signal in [OtlpSignal::Logs, OtlpSignal::Metrics, OtlpSignal::Traces] {
        for (feed, encoding) in [
            (Feed::Otlp, OtlpEncoding::Protobuf),
            (Feed::OtlpJson, OtlpEncoding::Json),
        ] {
            entries.push(entry(feed, move |input| {
                let Ok(export) = OtlpExport::decode(signal, encoding, input, 1000) else {
                    return;
                };
                let count = export.len();
                assert!(count <= 1000, "more records than entries counted");
                if let OtlpExport::Logs(logs) = export {
                    assert_eq!(log_rows(&logs).len(), count, "rows");
                    assert_eq!(log_records(logs).len(), count, "records");
                }
            }));
        }
    }
    entries
}

/// A built-in framing decoding a whole unit, then the same unit pushed to a
/// `StreamDecoder` in 4 KiB reads where it streams.
fn framing(name: &str) -> Entry {
    let limits = DecodeLimits {
        max_decoded_bytes: 16 << 20,
        max_record_bytes: 1 << 20,
        max_frame_bytes: 1 << 20,
        max_records: DecodeLimits::DEFAULT_MAX_RECORDS,
    };
    let config = FramingConfig {
        framing_type: name.to_string(),
        ..FramingConfig::default()
    };
    let framing = config.build().expect("a built-in framing builds");
    entry(Feed::Units, move |input| {
        let _ = framing.decode(input, &limits);
        if !framing.streams() {
            return;
        }
        let mut stream = StreamDecoder::new(Arc::clone(&framing), limits);
        for read in input.chunks(4096) {
            stream.push(read);
            while let Ok(Some(_)) = stream.next_frame() {}
        }
        stream.finish();
        while let Ok(Some(_)) = stream.next_frame() {}
    })
}

/// A CEL filter per tier, each evaluated over the input.
fn filters() -> Vec<Entry> {
    let tiers = TransportFilterTierConfig {
        allow_cel_filters_in: true,
        allow_complex_filters_in: true,
        ..TransportFilterTierConfig::default()
    };
    [
        "has(a)",
        r#"a.b == "x""#,
        r#"a.b.c.d == "x" && size(a) > 0"#,
        r#"a.matches("^x+$")"#,
    ]
    .into_iter()
    .map(|expression| {
        let filter = CompiledFilter::from_expression(
            expression,
            FilterAction::Drop,
            FilterDirection::In,
            &tiers,
        )
        .expect("each filter expression compiles");
        entry(Feed::Json, move |input| {
            let _ = filter.evaluate(input);
        })
    })
    .collect()
}

/// A rule set with a native match, a condition grippo lowers, one left to CEL
/// and a field copy, over the bytes and over the parsed value.
fn rules() -> Entry {
    let config = RuleSetConfig::new("fuzz", ["_source"])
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
    let set = RuleSet::compile(&config).expect("the rule set compiles");
    entry(Feed::Json, move |input| {
        if let Some(payload) = JsonPayload::new(input) {
            let _ = set.evaluate(&payload);
        }
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(input) {
            let _ = set.evaluate(&value);
        }
    })
}

/// Seed inputs for `feed`: the vendored JSONTestSuite for JSON and units, and
/// small length and count lies for the binary feeds.
#[must_use]
pub fn seeds(feed: Feed, root: &Path) -> Vec<Vec<u8>> {
    let lie = u32::MAX.to_le_bytes();
    match feed {
        Feed::Json | Feed::Units => json_corpus(root),
        Feed::MsgPack => vec![
            vec![0x91; 64],
            vec![0xdd, 0xff, 0xff, 0xff, 0xff],
            vec![0xdf, 0xff, 0xff, 0xff, 0xff],
            vec![0xc6, 0xff, 0xff, 0xff, 0xff, 1, 2, 3],
            vec![0x82, 0xa1, b'a', 0x01, 0xa1, b'b', 0x92, 0xc0, 0xc3],
        ],
        // A record whose body and attribute are "a", a point of 1.0 and a span
        // named "s", each in its scope and block, then lies.
        Feed::Otlp => vec![
            vec![
                0x0a, 0x14, 0x12, 0x12, 0x12, 0x10, 0x2a, 0x03, 0x0a, 0x01, b'a', 0x32, 0x09, 0x0a,
                0x02, b'i', b'd', 0x12, 0x03, 0x0a, 0x01, b'a',
            ],
            vec![
                0x0a, 0x14, 0x12, 0x12, 0x12, 0x10, 0x0a, 0x01, b'm', 0x2a, 0x0b, 0x0a, 0x09, 0x21,
                0, 0, 0, 0, 0, 0, 0xf0, 0x3f,
            ],
            vec![0x0a, 0x07, 0x12, 0x05, 0x12, 0x03, 0x2a, 0x01, b's'],
            [0x0a, 0].repeat(64),
            vec![0x0a, 0xff, 0xff, 0xff, 0xff, 0x0f],
        ],
        Feed::OtlpJson => [
            r#"{"resourceLogs":[{"resource":{"attributes":[{"key":"r","value":{"intValue":"1"}}]},"scopeLogs":[{"logRecords":[{"timeUnixNano":"1","body":{"stringValue":"a"},"attributes":[{"key":"id","value":{"stringValue":"a"}}]}]}]}]}"#,
            r#"{"resourceLogs":[[null,[[null,[[],[],[]]]]]]}"#,
            r#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"m","gauge":{"dataPoints":[{"asDouble":1.0}]}}]}]}]}"#,
            r#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"name":"s"}]}]}]}"#,
        ]
        .map(|request| request.as_bytes().to_vec())
        .into(),
        Feed::UdpPackets => udp_seeds(),
        Feed::SignedFiles => [
            "a.00000000-0000-0000-0000-000000000000.00000000000000000001.ndjson.zst",
            r#"{"payloadType":"application/vnd.scalo.signed-files.list.v1+json","payload":"e30=","signatures":[{"keyid":"","sig":"AAAA"}]}"#,
            r#"{"site":"a","generation":"00000000-0000-0000-0000-000000000000","number":1,"previous":null,"bytes":1,"unpacked_bytes":1,"records":1,"sha384":"000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000","time_ms":0}"#,
            r#"{"site":"a","generation":"00000000-0000-0000-0000-000000000000","count":1,"time_ms":0,"last":9,"kept":[[1,2],[4,9]],"not_picked_up":0}"#,
            r#"{"key":"k","timestamp_ms":1,"format":"json","headers":[{"name":"a","text":"b"},{"name":"c","base64":"/w=="}],"json":{"a":[1,null]}}"#,
            r#"{"format":"json","text":"a\nb"}"#,
        ]
        .map(|text| text.as_bytes().to_vec())
        .into(),
        Feed::RecordFrame => vec![
            vec![1, 0, 0, 0, 0, 0],
            [&[1][..], &lie].concat(),
            [&[1, 0, 0, 0, 0, 1][..], &lie].concat(),
            [&[1, 0, 0, 0, 0, 0][..], &lie].concat(),
        ],
        Feed::Compressed(codec) => {
            let compression = Compression::new(codec);
            [&b"{\"a\":\"b\"}\n"[..], &[0; 64 * 1024]]
                .into_iter()
                .map(|plain| compression.compress(plain).expect("seed input compresses"))
                .collect()
        }
        Feed::Framed(codec) => {
            let compression = Compression::new(codec);
            let frame = |plain: &[u8]| {
                let mut encoder = compression
                    .encoder(Vec::new())
                    .expect("seed encoder starts");
                encoder.write_all(plain).expect("seed input encodes");
                encoder.finish().expect("seed stream finishes")
            };
            vec![
                frame(b"{\"a\":\"b\"}\n"),
                frame(&[0; 64 * 1024]),
                [frame(b"first"), frame(b"second")].concat(),
            ]
        }
    }
}

/// The JSONTestSuite cases under `root`, the scalo checkout.
fn json_corpus(root: &Path) -> Vec<Vec<u8>> {
    let dir = root.join("crates/scalo/tests/fixtures/hostile/jsontestsuite");
    let read = std::fs::read_dir(&dir).expect("read the JSON corpus directory");
    let seeds: Vec<_> = read
        .map(|entry| entry.expect("list the JSON corpus").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .map(|path| std::fs::read(path).expect("read a JSON seed"))
        .collect();
    assert!(seeds.len() > 300, "{} JSON seeds", seeds.len());
    seeds
}
