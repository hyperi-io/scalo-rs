// Project:   scalo
// File:      crates/scalo/src/sub/metrics/on_first_write.rs
// Purpose:   Handles whose series starts at their first write
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The label-free handle of a metric declared with labels. Registered at once, it
//! would serve a series with no labels at 0 beside the real ones.

use std::sync::{Arc, OnceLock};

use metrics::{Counter, CounterFn, Gauge, GaugeFn, Histogram, HistogramFn};

struct OnFirstWrite<T> {
    name: String,
    handle: OnceLock<T>,
}

impl<T> OnFirstWrite<T> {
    fn new(name: &str) -> Arc<Self> {
        Arc::new(Self {
            name: name.to_owned(),
            handle: OnceLock::new(),
        })
    }
}

pub(super) fn counter(name: &str) -> Counter {
    Counter::from_arc(OnFirstWrite::<Counter>::new(name))
}

pub(super) fn gauge(name: &str) -> Gauge {
    Gauge::from_arc(OnFirstWrite::<Gauge>::new(name))
}

pub(super) fn histogram(name: &str) -> Histogram {
    Histogram::from_arc(OnFirstWrite::<Histogram>::new(name))
}

impl OnFirstWrite<Counter> {
    fn get(&self) -> &Counter {
        self.handle
            .get_or_init(|| metrics::counter!(self.name.clone()))
    }
}

impl CounterFn for OnFirstWrite<Counter> {
    fn increment(&self, value: u64) {
        self.get().increment(value);
    }

    fn absolute(&self, value: u64) {
        self.get().absolute(value);
    }
}

impl OnFirstWrite<Gauge> {
    fn get(&self) -> &Gauge {
        self.handle
            .get_or_init(|| metrics::gauge!(self.name.clone()))
    }
}

impl GaugeFn for OnFirstWrite<Gauge> {
    fn increment(&self, value: f64) {
        self.get().increment(value);
    }

    fn decrement(&self, value: f64) {
        self.get().decrement(value);
    }

    fn set(&self, value: f64) {
        self.get().set(value);
    }
}

impl OnFirstWrite<Histogram> {
    fn get(&self) -> &Histogram {
        self.handle
            .get_or_init(|| metrics::histogram!(self.name.clone()))
    }
}

impl HistogramFn for OnFirstWrite<Histogram> {
    fn record(&self, value: f64) {
        self.get().record(value);
    }

    fn record_many(&self, value: f64, count: usize) {
        self.get().record_many(value, count);
    }
}
