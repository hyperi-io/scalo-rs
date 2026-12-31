// Project:   scalo
// File:      crates/scalo-bench/benches/masking_benchmark.rs
// Purpose:   Criterion benchmarks for log line masking
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Per-line cost of `MaskingWriter` over the default sensitive fields, in text
//! and JSON mode. Each iteration writes one line and flushes it to a sink.

use std::collections::HashSet;
use std::hint::black_box;
use std::io::{self, Write};
use std::sync::Arc;

use criterion::{Criterion, Throughput, criterion_group, criterion_main};

use scalo::logger::{MaskingWriter, default_sensitive_fields};

const SECRET: &str = "hunter2";

const TEXT_CLEAN: &[u8] = b"2026-05-13T11:00:00.123Z  INFO app::pipeline: processed 1200 records from topic raw_events in 4ms\n";

const TEXT_PASSWORD: &[u8] = b"2026-05-13T11:00:00.123Z  WARN app::auth: login retry user=alice password=hunter2 attempt=3\n";

const TEXT_URL: &[u8] = b"2026-05-13T11:00:00.123Z  INFO app::db: connecting to postgres://svc:hunter2@db-17.prod:5432/app\n";

const JSON_CLEAN: &[u8] = b"{\"timestamp\":\"2026-05-13T11:00:00.123Z\",\"level\":\"INFO\",\"target\":\"app::pipeline\",\"fields\":{\"message\":\"processed 1200 records\",\"topic\":\"raw_events\",\"count\":1200}}\n";

const JSON_NESTED_SECRET: &[u8] = b"{\"timestamp\":\"2026-05-13T11:00:00.123Z\",\"level\":\"INFO\",\"target\":\"app::db\",\"fields\":{\"message\":\"connected\",\"config\":{\"host\":\"db-17.prod\",\"port\":5432,\"sasl\":{\"mechanism\":\"PLAIN\",\"username\":\"svc\",\"password\":\"hunter2\"}}}}\n";

fn sensitive_fields() -> Arc<HashSet<String>> {
    Arc::new(default_sensitive_fields().into_iter().collect())
}

fn masked(fields: &Arc<HashSet<String>>, line: &[u8], is_json: bool) -> String {
    let mut out = Vec::new();
    let mut writer = MaskingWriter::new(&mut out, Arc::clone(fields), is_json);
    writer.write_all(line).unwrap();
    writer.flush().unwrap();
    drop(writer);
    String::from_utf8(out).unwrap()
}

fn bench_lines(c: &mut Criterion, group: &str, is_json: bool, cases: &[(&str, &[u8])]) {
    let fields = sensitive_fields();
    let mut g = c.benchmark_group(group);
    for &(name, line) in cases {
        let mut writer = MaskingWriter::new(io::sink(), Arc::clone(&fields), is_json);
        g.throughput(Throughput::Bytes(line.len() as u64));
        g.bench_function(name, |b| {
            b.iter(|| {
                writer.write_all(black_box(line)).unwrap();
                writer.flush().unwrap();
            });
        });
    }
    g.finish();
}

fn bench_text(c: &mut Criterion) {
    let fields = sensitive_fields();
    assert_eq!(
        masked(&fields, TEXT_CLEAN, false).as_bytes(),
        TEXT_CLEAN,
        "a clean line passes unchanged"
    );
    for line in [TEXT_PASSWORD, TEXT_URL] {
        assert!(!masked(&fields, line, false).contains(SECRET));
    }
    bench_lines(
        c,
        "masking_text",
        false,
        &[
            ("clean", TEXT_CLEAN),
            ("password_kv", TEXT_PASSWORD),
            ("url_userinfo", TEXT_URL),
        ],
    );
}

fn bench_json(c: &mut Criterion) {
    let fields = sensitive_fields();
    assert!(!masked(&fields, JSON_NESTED_SECRET, true).contains(SECRET));
    bench_lines(
        c,
        "masking_json",
        true,
        &[("clean", JSON_CLEAN), ("nested_secret", JSON_NESTED_SECRET)],
    );
}

criterion_group!(benches, bench_text, bench_json);
criterion_main!(benches);
