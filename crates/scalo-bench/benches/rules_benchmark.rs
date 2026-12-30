// Project:   scalo
// File:      crates/scalo-bench/benches/rules_benchmark.rs
// Purpose:   Criterion benchmarks for rule set evaluation
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Rule set evaluation per record over raw JSON bytes, and for the equals
//! catalogue over a parsed `serde_json::Value` too. `scripts/bench-gate.sh`
//! fails a change whose median for any of these is over 5% slower than the
//! saved baseline.
//!
//! `rules_regex_threads` evaluates one shared set with a regex row from 1 to 16
//! threads, each with its own batch, so a rise in the time per record with the
//! thread count is contention on state the threads share.

use std::collections::HashSet;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group};

use scalo::expression::ProfileConfig;
use scalo::rules::{
    Clamp, CompileOptions, JsonPayload, MatchConfig, RuleConfig, RuleSet, RuleSetConfig, SetAction,
};

const PAYLOAD: &[u8] = br#"{"host":"db-17.prod","tags":{"event":{"category":"logs_syslog","org_id":"acme"}},"severity":3,"id":12345,"timestamp":"2026-04-10T12:00:00Z","message":"Sample log event with some realistic padding for benchmarking"}"#;

const CATALOGUE_PAYLOAD: &[u8] = br#"{"data_stream":{"type":"logs","dataset":"ds-1000","namespace":"default"},"host":"db-17.prod","severity":3,"timestamp":"2026-04-10T12:00:00Z","message":"Sample log event with some realistic padding for benchmarking"}"#;

fn compile(config: &RuleSetConfig) -> RuleSet {
    RuleSet::compile_with(config, &CompileOptions::default()).expect("the bench set compiles")
}

/// Twenty `starts_with` rows on one field, the record matching the last.
fn twenty_rows() -> RuleSet {
    let mut config = RuleSetConfig::new("bench", ["_source"]);
    for i in 0..19 {
        config = config.rule(
            RuleConfig::new(
                format!("r{i}"),
                "_source",
                SetAction::value(format!("s{i}")),
            )
            .matching(MatchConfig::starts_with("host", format!("web-{i}"))),
        );
    }
    compile(
        &config.rule(
            RuleConfig::new("db", "_source", SetAction::value("db"))
                .matching(MatchConfig::starts_with("host", "db-")),
        ),
    )
}

/// 1,008 `equals` rows on one field, `CATALOGUE_PAYLOAD` matching row 1,000.
fn equals_catalogue() -> RuleSet {
    let mut config = RuleSetConfig::new("bench", ["_source"]);
    for i in 0..1008 {
        config = config.rule(
            RuleConfig::new(
                format!("r{i}"),
                "_source",
                SetAction::value(format!("s{i}")),
            )
            .matching(MatchConfig::equals(
                "data_stream.dataset",
                format!("ds-{i}"),
            )),
        );
    }
    compile(&config)
}

/// A header compatibility shape: a lookup, a fallback, two org copies.
fn two_targets() -> RuleSet {
    compile(
        &RuleSetConfig::new("bench", ["_source", "_org_id"])
            .lookup(
                "aliases",
                [("logs_syslog", "syslog"), ("logs_beats_winlog", "windows")],
            )
            .rule(RuleConfig::new(
                "category",
                "_source",
                SetAction::lookup("aliases", "tags.event.category"),
            ))
            .rule(RuleConfig::new("main", "_source", SetAction::value("main")))
            .rule(
                RuleConfig::new("org-tags", "_org_id", SetAction::from("tags.event.org_id"))
                    .matching(MatchConfig::exists("tags.event.org_id")),
            )
            .rule(RuleConfig::new(
                "org-flat",
                "_org_id",
                SetAction::from("org_id"),
            )),
    )
}

fn bench_native(c: &mut Criterion) {
    let first = compile(
        &RuleSetConfig::new("bench", ["_source"]).rule(
            RuleConfig::new("db", "_source", SetAction::value("db"))
                .matching(MatchConfig::starts_with("host", "db-")),
        ),
    );
    let twenty = twenty_rows();
    let payload = JsonPayload::new(PAYLOAD).expect("depth");

    let mut group = c.benchmark_group("rules_native");
    group.throughput(Throughput::Elements(1));
    group.bench_function("first_row", |b| {
        let mut batch = first.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&payload).is_empty()));
    });
    group.bench_function("row_20_same_field", |b| {
        let mut batch = twenty.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&payload).is_empty()));
    });
    group.finish();
}

fn bench_equals_catalogue(c: &mut Criterion) {
    let set = equals_catalogue();
    let source = set.target("_source").expect("target");
    let payload = JsonPayload::new(CATALOGUE_PAYLOAD).expect("depth");
    let value: serde_json::Value = serde_json::from_slice(CATALOGUE_PAYLOAD).expect("JSON");
    assert_eq!(set.evaluate(&payload).value(source), Some("s1000"));
    assert_eq!(set.evaluate(&value).value(source), Some("s1000"));

    let mut group = c.benchmark_group("rules_equals_catalogue");
    group.throughput(Throughput::Elements(1));
    group.bench_function("json_payload", |b| {
        b.iter(|| std::hint::black_box(set.evaluate(&payload).is_empty()));
    });
    group.bench_function("serde_value", |b| {
        b.iter(|| std::hint::black_box(set.evaluate(&value).is_empty()));
    });
    group.finish();
}

fn bench_two_targets(c: &mut Criterion) {
    let set = two_targets();
    let org = set.target("_org_id").expect("target");
    let allowed: HashSet<String> = ["acme".to_string(), "default".to_string()].into();
    let clamp = Clamp::new(org, &allowed, "default");
    let payload = JsonPayload::new(PAYLOAD).expect("depth");

    let mut group = c.benchmark_group("rules_two_targets");
    group.throughput(Throughput::Elements(1));
    group.bench_function("lookup_and_copy", |b| {
        let mut batch = set.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&payload).is_empty()));
    });
    group.bench_function("lookup_and_copy_clamped", |b| {
        let mut batch = set.batch();
        b.iter(|| std::hint::black_box(batch.evaluate_clamped(&payload, &clamp).is_empty()));
    });
    group.finish();
}

fn bench_cel(c: &mut Criterion) {
    let set = compile(
        &RuleSetConfig::new("bench", ["_source"]).rule(
            RuleConfig::new("cel", "_source", SetAction::value("hit"))
                .when(r#"severity > 2 && host.startsWith("db-")"#),
        ),
    );
    let payload = JsonPayload::new(PAYLOAD).expect("depth");

    let mut group = c.benchmark_group("rules_cel");
    group.throughput(Throughput::Elements(1));
    group.bench_function("condition", |b| {
        let mut batch = set.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&payload).is_empty()));
    });
    group.finish();
}

/// Twenty `when` rows on one target, the 19th the first to match: the
/// rows a set reads in one pass.
fn bench_cel_twenty(c: &mut Criterion) {
    let mut config = RuleSetConfig::new("bench", ["_source"]);
    for i in 0..18 {
        config = config.rule(
            RuleConfig::new(format!("miss-{i}"), "_source", SetAction::value("miss")).when(
                format!(r#"severity > {} && host.startsWith("app-{i}")"#, i % 5),
            ),
        );
    }
    config = config
        .rule(
            RuleConfig::new("hit", "_source", SetAction::value("hit"))
                .when(r#"severity > 2 && host.startsWith("db-")"#),
        )
        .rule(RuleConfig::new("last", "_source", SetAction::value("last")).when("severity > 0"));
    let set = compile(&config);
    let source = set.target("_source").expect("target");
    let payload = JsonPayload::new(PAYLOAD).expect("depth");
    let value: serde_json::Value = serde_json::from_slice(PAYLOAD).expect("JSON");
    assert_eq!(set.evaluate(&payload).value(source), Some("hit"));

    let mut group = c.benchmark_group("rules_cel_twenty");
    group.throughput(Throughput::Elements(1));
    group.bench_function("json_payload", |b| {
        let mut batch = set.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&payload).is_empty()));
    });
    group.bench_function("serde_value", |b| {
        let mut batch = set.batch();
        b.iter(|| std::hint::black_box(batch.evaluate(&value).is_empty()));
    });
    group.finish();
}

fn bench_regex_threads(c: &mut Criterion) {
    let options = CompileOptions::default().with_profile(ProfileConfig {
        allow_regex: true,
        ..ProfileConfig::default()
    });
    let set = RuleSet::compile_with(
        &RuleSetConfig::new("bench", ["_source"]).rule(
            RuleConfig::new("db", "_source", SetAction::value("db"))
                .matching(MatchConfig::regex("host", r"^\w+-\d+\.prod$")),
        ),
        &options,
    )
    .expect("the bench set compiles");
    let payload = JsonPayload::new(PAYLOAD).expect("depth");
    assert!(
        !set.batch().evaluate(&payload).is_empty(),
        "the row matches"
    );

    let mut group = c.benchmark_group("rules_regex_threads");
    group.throughput(Throughput::Elements(1));
    for threads in scalo_bench::scaling::THREADS {
        group.bench_with_input(
            BenchmarkId::from_parameter(threads),
            &threads,
            |b, &threads| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        threads,
                        iters,
                        || set.batch(),
                        |batch| {
                            std::hint::black_box(batch.evaluate(&payload).is_empty());
                        },
                    )
                });
            },
        );
    }
    group.finish();
}

criterion_group!(
    benches,
    bench_native,
    bench_equals_catalogue,
    bench_two_targets,
    bench_cel,
    bench_cel_twenty,
    bench_regex_threads
);

fn main() {
    scalo_bench::start_in_repo();
    benches();
    Criterion::default().configure_from_args().final_summary();
}
