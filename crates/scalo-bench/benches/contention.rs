// Project:   scalo
// File:      crates/scalo-bench/benches/contention.rs
// Purpose:   Criterion benchmarks for state that every worker thread shares
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! One group per shared structure, run from 1 to 4 threads released together.
//! A time per call that rises with the thread count is contention on state the
//! threads share. Pin the process to the cores under test with `taskset`.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tokio::time::Instant;

use scalo::compression::{Codec, Compression, Compressor, CompressorPool};
use scalo::memory::{MemoryGuard, MemoryGuardConfig};
use scalo::rules::{
    CompileOptions, JsonPayload, MatchConfig, RuleConfig, RuleSet, RuleSetConfig, SetAction,
};
use scalo::tiered_sink::CircuitBreaker;
use scalo::transport::ack::Tickets;
use scalo::worker::{FieldInterner, PipelineStats};

const THREADS: [usize; 3] = [1, 2, 4];

/// Install the global recorder once, so every group runs with the Prometheus and
/// OTLP recorders a service has. Its runtime and manager live to the process end.
fn recorder() {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let manager = {
            let _entered = runtime.enter();
            scalo::metrics::MetricsManager::new("contention_bench")
        };
        std::mem::forget(manager);
        std::mem::forget(runtime);
    });
}

fn group<'a>(
    c: &'a mut Criterion,
    name: &str,
) -> criterion::BenchmarkGroup<'a, criterion::measurement::WallTime> {
    let mut group = c.benchmark_group(name);
    group.throughput(Throughput::Elements(1));
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group
}

/// Run a future that never suspends.
fn ready<F: Future>(future: F) -> F::Output {
    let mut future = pin!(future);
    let mut cx = Context::from_waker(Waker::noop());
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
    }
}

fn bench_circuit_breaker(c: &mut Criterion) {
    recorder();
    let mut group = group(c, "circuit_breaker_allow_and_record");
    for threads in THREADS {
        let breaker = CircuitBreaker::new(5, Duration::from_secs(30));
        group.bench_with_input(BenchmarkId::from_parameter(threads), &threads, |b, &t| {
            b.iter_custom(|iters| {
                scalo_bench::scaling::concurrent(
                    t,
                    iters,
                    || (),
                    |()| {
                        std::hint::black_box(ready(breaker.allow_request()));
                        ready(breaker.record_success());
                    },
                )
            });
        });
    }
    group.finish();
}

fn bench_tickets(c: &mut Criterion) {
    recorder();
    let deadline = Instant::now() + Duration::from_secs(3600);
    let mut group = group(c, "tickets_admit_and_drop");
    for threads in THREADS {
        let tickets = Tickets::new("bench", u64::MAX / 2);
        let _live: Vec<_> = (0..1000)
            .map(|_| tickets.admit(64, deadline).expect("admitted"))
            .collect();
        group.bench_with_input(BenchmarkId::from_parameter(threads), &threads, |b, &t| {
            b.iter_custom(|iters| {
                scalo_bench::scaling::concurrent(
                    t,
                    iters,
                    || (),
                    |()| {
                        drop(tickets.admit(64, deadline).expect("admitted"));
                    },
                )
            });
        });
    }
    group.finish();

    let tickets = Tickets::new("bench", u64::MAX / 2);
    let _live: Vec<_> = (0..10_000)
        .map(|_| tickets.admit(64, deadline).expect("admitted"))
        .collect();
    let mut group = c.benchmark_group("tickets_held_scan_10k");
    group.sample_size(30);
    group.warm_up_time(Duration::from_secs(1));
    group.measurement_time(Duration::from_secs(3));
    group.bench_function("held", |b| {
        b.iter(|| std::hint::black_box(tickets.held()));
    });
    group.finish();
}

fn bench_compressor_pool(c: &mut Criterion) {
    recorder();
    let compression = Compression::new(Codec::Zstd);
    for size in [256_usize, 4096] {
        let src: Vec<u8> = (0..size)
            .map(|i| b"abcdefgh"[i % 8] ^ u8::try_from(i / 8 % 256).unwrap_or_default())
            .collect();
        let mut group = group(c, &format!("compressor_pool_{size}b"));
        let pool = CompressorPool::new(compression).expect("pool");
        for threads in THREADS {
            group.bench_with_input(BenchmarkId::new("pool", threads), &threads, |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        t,
                        iters,
                        || Vec::with_capacity(size * 2),
                        |dst: &mut Vec<u8>| {
                            dst.clear();
                            pool.compress_into(&src, dst).expect("compress");
                        },
                    )
                });
            });
            group.bench_with_input(
                BenchmarkId::new("own_compressor", threads),
                &threads,
                |b, &t| {
                    b.iter_custom(|iters| {
                        scalo_bench::scaling::concurrent(
                            t,
                            iters,
                            || {
                                (
                                    Compressor::new(compression).expect("compressor"),
                                    Vec::with_capacity(size * 2),
                                )
                            },
                            |(compressor, dst)| {
                                dst.clear();
                                compressor.compress_into(&src, dst).expect("compress");
                            },
                        )
                    });
                },
            );
        }
        group.finish();
    }
}

fn bench_field_interner(c: &mut Criterion) {
    recorder();
    const NAMES: [&str; 6] = [
        "_table",
        "_timestamp",
        "host",
        "severity",
        "message",
        "tags",
    ];
    let interner = FieldInterner::with_known_fields(&NAMES);
    let shared: Arc<str> = Arc::from("_table");
    let mut group = group(c, "field_interner_intern");
    for threads in THREADS {
        group.bench_with_input(BenchmarkId::new("intern", threads), &threads, |b, &t| {
            b.iter_custom(|iters| {
                scalo_bench::scaling::concurrent(
                    t,
                    iters,
                    || 0_usize,
                    |i| {
                        *i = (*i + 1) % NAMES.len();
                        std::hint::black_box(interner.intern(NAMES[*i]));
                    },
                )
            });
        });
        group.bench_with_input(
            BenchmarkId::new("shared_arc_clone", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        t,
                        iters,
                        || (),
                        |()| {
                            std::hint::black_box(Arc::clone(&shared));
                        },
                    )
                });
            },
        );
    }
    group.finish();
}

fn rule_set() -> RuleSet {
    let mut config = RuleSetConfig::new("bench", ["t0", "t1", "t2", "t3"]);
    for i in 0..4 {
        config = config.rule(
            RuleConfig::new(format!("r{i}"), format!("t{i}"), SetAction::value("hit"))
                .matching(MatchConfig::equals(format!("k{i}"), "v")),
        );
    }
    RuleSet::compile_with(&config, &CompileOptions::default()).expect("the bench set compiles")
}

fn bench_rule_hits(c: &mut Criterion) {
    recorder();
    let set = rule_set();
    let payloads: Vec<Vec<u8>> = (0..4)
        .map(|i| format!(r#"{{"k{i}":"v"}}"#).into_bytes())
        .collect();
    let mut group = group(c, "rules_hit_counters");
    for threads in THREADS {
        // `own_row`: thread N always fires row N. `same_row`: every thread fires row 0.
        for (label, own) in [("own_row", true), ("same_row", false)] {
            let next = AtomicUsize::new(0);
            let pick = |next: &AtomicUsize| {
                let n = next.fetch_add(1, Ordering::Relaxed) % 4;
                JsonPayload::new(&payloads[if own { n } else { 0 }]).expect("depth")
            };
            group.bench_with_input(
                BenchmarkId::new(format!("evaluate_{label}"), threads),
                &threads,
                |b, &t| {
                    b.iter_custom(|iters| {
                        scalo_bench::scaling::concurrent(
                            t,
                            iters,
                            || pick(&next),
                            |payload| {
                                std::hint::black_box(set.evaluate(payload).is_empty());
                            },
                        )
                    });
                },
            );
            group.bench_with_input(
                BenchmarkId::new(format!("batch_{label}"), threads),
                &threads,
                |b, &t| {
                    b.iter_custom(|iters| {
                        scalo_bench::scaling::concurrent(
                            t,
                            iters,
                            || (set.batch(), pick(&next)),
                            |(batch, payload)| {
                                std::hint::black_box(batch.evaluate(payload).is_empty());
                            },
                        )
                    });
                },
            );
        }
    }
    group.finish();
}

fn bench_gauge(c: &mut Criterion) {
    recorder();
    let one = ::metrics::gauge!("contention_bench_shared");
    let own: Vec<_> = (0..4)
        .map(|i| ::metrics::gauge!("contention_bench_own", "n" => i.to_string()))
        .collect();
    let next = AtomicUsize::new(0);
    let mut group = group(c, "otel_gauge_set");
    for threads in THREADS {
        group.bench_with_input(
            BenchmarkId::new("shared_gauge", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(t, iters, || (), |()| one.set(1.0))
                });
            },
        );
        group.bench_with_input(BenchmarkId::new("own_gauge", threads), &threads, |b, &t| {
            b.iter_custom(|iters| {
                scalo_bench::scaling::concurrent(
                    t,
                    iters,
                    || next.fetch_add(1, Ordering::Relaxed) % 4,
                    |n| own[*n].set(1.0),
                )
            });
        });
    }
    group.finish();
}

fn bench_memory_guard(c: &mut Criterion) {
    recorder();
    let config = MemoryGuardConfig {
        limit_bytes: u64::MAX / 4,
        ..MemoryGuardConfig::default()
    };
    let guard = MemoryGuard::new(config);
    assert!(guard.try_reserve(64), "the guard admits");
    guard.release(64);
    let mut group = group(c, "memory_guard_reserve_and_release");
    for threads in THREADS {
        group.bench_with_input(BenchmarkId::from_parameter(threads), &threads, |b, &t| {
            b.iter_custom(|iters| {
                scalo_bench::scaling::concurrent(
                    t,
                    iters,
                    || (),
                    |()| {
                        std::hint::black_box(guard.try_reserve(64));
                        guard.release(64);
                    },
                )
            });
        });
    }
    group.finish();
}

fn bench_pipeline_stats(c: &mut Criterion) {
    recorder();
    let stats = PipelineStats::new();
    let separate: Vec<PipelineStats> = (0..4).map(|_| PipelineStats::new()).collect();
    let mut group = group(c, "pipeline_stats_counters");
    for threads in THREADS {
        let next = AtomicUsize::new(0);
        // One counter every thread adds to, once a record.
        group.bench_with_input(
            BenchmarkId::new("same_counter", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(t, iters, || (), |()| stats.incr_processed())
                });
            },
        );
        // Each thread its own counter, all in one cache line.
        group.bench_with_input(
            BenchmarkId::new("own_counter_one_line", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        t,
                        iters,
                        || next.fetch_add(1, Ordering::Relaxed) % 4,
                        |n| match *n {
                            0 => stats.incr_received(),
                            1 => stats.incr_processed(),
                            2 => stats.incr_errors(),
                            _ => stats.incr_dlq(),
                        },
                    )
                });
            },
        );
        // Each thread its own counter, in its own allocation.
        group.bench_with_input(
            BenchmarkId::new("own_counter_own_stats", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        t,
                        iters,
                        || next.fetch_add(1, Ordering::Relaxed) % 4,
                        |n| separate[*n].incr_processed(),
                    )
                });
            },
        );
        // The documented use: count locally, add once a batch of 64.
        group.bench_with_input(
            BenchmarkId::new("local_then_add_64", threads),
            &threads,
            |b, &t| {
                b.iter_custom(|iters| {
                    scalo_bench::scaling::concurrent(
                        t,
                        iters,
                        || 0_u64,
                        |local| {
                            *local += 1;
                            if *local == 64 {
                                stats.add_processed(*local);
                                *local = 0;
                            }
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
    bench_circuit_breaker,
    bench_tickets,
    bench_compressor_pool,
    bench_field_interner,
    bench_rule_hits,
    bench_gauge,
    bench_memory_guard,
    bench_pipeline_stats
);
criterion_main!(benches);
