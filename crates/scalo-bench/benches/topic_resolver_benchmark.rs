// Project:   scalo
// File:      crates/scalo-bench/benches/topic_resolver_benchmark.rs
// Purpose:   Criterion benchmarks for Kafka topic include/exclude resolution
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Topic auto-discovery cost after the broker answers: include/exclude
//! filtering and `_load`-over-`_land` suppression over 50 topics, with
//! literal, prefix and regex patterns and the default excludes.

use criterion::{BatchSize, Criterion, Throughput, criterion_group, criterion_main};

use scalo::transport::KafkaConfig;
use scalo::transport::kafka::topic_resolver::{TopicFilters, apply_suppression_rules};

const INCLUDE: [&str; 5] = [
    "^audit_log$",
    "^events_",
    "^tenant_",
    r"^(syslog|winlog|netflow)_\d+_land$",
    r"^metrics\.[a-z]+\.v\d+$",
];

const EXTRA_EXCLUDE: &str = "^events_debug$";

const FIXED_TOPICS: [&str; 32] = [
    "events_auth",
    "events_dns",
    "events_http",
    "events_debug",
    "events_firewall",
    "events_proxy",
    "audit_log",
    "audit_log_archive",
    "syslog_1_land",
    "syslog_2_land",
    "winlog_1_land",
    "winlog_2_land",
    "netflow_1_land",
    "netflow_1_load",
    "metrics.cpu.v1",
    "metrics.mem.v2",
    "metrics.disk.v10",
    "event_loader_dlq",
    "event_transform_dlq",
    "events_auth_dlq",
    "__consumer_offsets",
    "__transaction_state",
    "strimzi.cruisecontrol.metrics",
    "strimzi.cruisecontrol.partitionmetricsamples",
    "_confluent-metrics",
    "_redpanda.audit_log",
    "_schemas",
    "connect-configs",
    "connect-offsets",
    "connect-status",
    "scratch_test",
    "backup_2026",
];

/// Twelve tenant `_land` topics, every second one with a `_load` beside it, then the fixed set.
fn topics() -> Vec<String> {
    let mut topics: Vec<String> = Vec::with_capacity(50);
    for tenant in 0..12 {
        topics.push(format!("tenant_{tenant:03}_land"));
        if tenant % 2 == 0 {
            topics.push(format!("tenant_{tenant:03}_load"));
        }
    }
    topics.extend(FIXED_TOPICS.iter().map(ToString::to_string));
    topics
}

fn resolve(topics: Vec<String>, config: &KafkaConfig, filters: &TopicFilters) -> Vec<String> {
    let mut kept: Vec<String> = apply_suppression_rules(topics, &config.topic_suppression_rules)
        .into_iter()
        .filter(|t| filters.passes(t))
        .collect();
    kept.sort();
    kept.dedup();
    kept
}

fn bench_topic_resolver(c: &mut Criterion) {
    let config = KafkaConfig::default();
    let include: Vec<String> = INCLUDE.iter().map(ToString::to_string).collect();
    let exclude: Vec<String> = config
        .topic_exclude
        .iter()
        .cloned()
        .chain([EXTRA_EXCLUDE.to_owned()])
        .collect();
    let filters = TopicFilters::new(&include, &exclude).unwrap();
    let topics = topics();
    assert_eq!(topics.len(), 50);
    let passing = topics.iter().filter(|t| filters.passes(t)).count();
    assert_eq!(passing, 32, "include/exclude keep 32 of 50");
    assert_eq!(
        resolve(topics.clone(), &config, &filters).len(),
        25,
        "suppression drops seven _land topics"
    );

    let mut group = c.benchmark_group("topic_resolver");
    group.throughput(Throughput::Elements(topics.len() as u64));
    group.bench_function("filter_50", |b| {
        b.iter(|| {
            std::hint::black_box(&topics)
                .iter()
                .filter(|t| filters.passes(t))
                .count()
        });
    });
    group.bench_function("suppress_filter_sort_50", |b| {
        b.iter_batched(
            || topics.clone(),
            |topics| resolve(topics, &config, &filters),
            BatchSize::SmallInput,
        );
    });
    group.finish();
}

criterion_group!(benches, bench_topic_resolver);
criterion_main!(benches);
