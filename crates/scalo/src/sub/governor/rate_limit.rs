// Project:   scalo
// File:      crates/scalo/src/sub/governor/rate_limit.rs
// Purpose:   Token-bucket rate limiter -- a hard, contractual outbound cap
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Token-bucket / GCRA rate limiter.
//!
//! A HARD, contractual rate cap for outbound work -- the kind a downstream
//! states explicitly ("this API allows 100 req/s"). Distinct from the adaptive
//! sink concurrency controller (`sink_stack::AdaptiveLimiter`, feature
//! `sink-stack`): that one *discovers* the downstream's safe concurrency from
//! overload signals (backpressure, per-attempt timeouts). This one *enforces* a
//! fixed ceiling the operator already knows.
//!
//! ## Built on the `governor` crate
//!
//! Backed by the `governor` crate's direct rate limiter (GCRA -- generic cell
//! rate algorithm; 64-bit lock-free state, CAS-updated). We import it as `gcra` to
//! avoid a name clash with scalo's own `governor` module. This type is a thin
//! facade so callers depend on a stable scalo API, not the crate directly, and
//! so a disabled limiter (`rps == 0`) is a true zero-cost no-op.
//!
//! ## Thundering-herd safety
//!
//! [`acquire`](RateLimiter::acquire) uses governor's `until_ready_with_jitter`,
//! NOT a bare sleep-the-exact-deficit: when N tasks unblock at the same refill
//! instant a fixed wait would stampede the downstream. Jitter (up to one cell
//! period) spreads the wakeups.
//!
//! **Delivery guarantee:** the limiter only DELAYS work. It never drops,
//! reorders past a commit, or acks before the sink confirms -- at-least-once is
//! preserved (purely an admission delay in front of `send`).

use std::borrow::Cow;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

// The `governor` crate, renamed to `gcra` in Cargo.toml to avoid clashing with
// this very module's name.
use gcra::{DefaultDirectRateLimiter, Jitter, Quota};

/// The limiter crate keeps a period in `u64` nanoseconds and panics past 584
/// years, so a period is held to a year.
const MAX_SPACING: Duration = Duration::from_hours(24 * 365);

/// Configuration for a [`RateLimiter`].
///
/// `rps == 0` and no `interval_ms` (the default) means **disabled** -- the
/// limiter is a no-op. A non-zero `rps` enforces that steady rate. `burst` is
/// the bucket depth (the largest momentary spike permitted), defaulting to one
/// second of `rps`. A non-zero `interval_ms` replaces both with one call per
/// interval, for a rate below 1 per second.
#[derive(Debug, Clone, Copy, PartialEq, Default, Serialize, Deserialize)]
pub struct RateLimitConfig {
    /// Steady-state requests per second. `0` disables the limiter.
    #[serde(default)]
    pub rps: u32,

    /// Bucket depth (max momentary burst). `0` -> default to `rps` (one
    /// second's worth), so a config that sets only `rps` still bursts sanely.
    #[serde(default)]
    pub burst: u32,

    /// Milliseconds between calls, spaced exactly: a burst of 1 and no jitter.
    /// A non-zero value wins over `rps` and `burst`, and `0` or unset leaves
    /// `rps` in charge.
    #[serde(default)]
    pub interval_ms: Option<u64>,
}

impl RateLimitConfig {
    /// Build an enabled config at `rps` with a default burst of `rps`.
    #[must_use]
    pub fn per_second(rps: u32) -> Self {
        Self {
            rps,
            burst: rps,
            interval_ms: None,
        }
    }

    /// Build an enabled config that admits one call per `interval`, with a burst
    /// of 1 and no jitter. The interval is kept in whole milliseconds, rounded
    /// up so a rate is never faster than asked, and a zero `interval` disables
    /// the limiter. A spacing under 1 ms is `rps`'s job.
    #[must_use]
    pub fn per_interval(interval: Duration) -> Self {
        let millis = interval.as_nanos().div_ceil(1_000_000);
        Self {
            interval_ms: Some(u64::try_from(millis).unwrap_or(u64::MAX)),
            ..Self::default()
        }
    }

    /// Set an explicit burst depth.
    #[must_use]
    pub fn with_burst(mut self, burst: u32) -> Self {
        self.burst = burst;
        self
    }

    /// The spacing between calls when `interval_ms` is set and non-zero.
    #[must_use]
    pub fn interval(&self) -> Option<Duration> {
        self.interval_ms
            .filter(|millis| *millis > 0)
            .map(Duration::from_millis)
    }

    /// Whether this config enables throttling (`rps > 0` or a non-zero
    /// `interval_ms`).
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.rps > 0 || self.interval().is_some()
    }

    /// Effective burst capacity (tokens): `burst`, or `rps` when `burst` is 0,
    /// floored at 1 so an enabled limiter can always hold at least one token.
    #[must_use]
    fn capacity(self) -> u32 {
        let cap = if self.burst == 0 {
            self.rps
        } else {
            self.burst
        };
        cap.max(1)
    }
}

/// A token-bucket rate limiter. Cheap to [`clone`](Clone) (shares one limiter).
#[derive(Clone)]
pub struct RateLimiter {
    inner: Option<Arc<Inner>>,
    /// A short label for metrics (e.g. the route or sink name). Bounded
    /// cardinality -- never per-message.
    label: Cow<'static, str>,
}

struct Inner {
    limiter: DefaultDirectRateLimiter,
    /// Jitter cap for `until_ready_with_jitter` (~one cell period).
    jitter: Jitter,
}

impl RateLimiter {
    /// Build a limiter from config with a static `label` for metrics.
    ///
    /// A disabled config (`rps == 0` and no `interval_ms`) yields a transparent
    /// no-op limiter. A non-zero `interval_ms` builds [`spaced`](Self::spaced).
    #[must_use]
    pub fn new(config: RateLimitConfig, label: &'static str) -> Self {
        let label = Cow::Borrowed(label);
        if let Some(interval) = config.interval() {
            return Self::spaced(interval, label);
        }
        if !config.is_enabled() {
            return Self { inner: None, label };
        }
        // rps > 0 here, so these NonZero conversions cannot fail.
        let rps = NonZeroU32::new(config.rps).unwrap_or(NonZeroU32::MIN);
        let burst = NonZeroU32::new(config.capacity()).unwrap_or(NonZeroU32::MIN);
        let quota = Quota::per_second(rps).allow_burst(burst);
        let limiter = DefaultDirectRateLimiter::direct(quota);
        // Jitter up to one cell period (1/rps): spreads simultaneous wakeups so
        // a refill instant doesn't release a thundering herd at once.
        let period = Duration::from_secs_f64(1.0 / f64::from(config.rps));
        let jitter = Jitter::up_to(period);
        Self {
            inner: Some(Arc::new(Inner { limiter, jitter })),
            label,
        }
    }

    /// A limiter that admits one call per `interval`, spaced exactly: a burst
    /// of 1 and no jitter. A rate below 1 per second, such as one call every
    /// 2 s, is `interval` of 2 s.
    ///
    /// The `label` may be owned. A zero `interval` yields a transparent no-op
    /// limiter, as `rps == 0` does in [`new`](Self::new). An `interval` over a
    /// year is held at a year.
    #[must_use]
    pub fn spaced(interval: Duration, label: impl Into<Cow<'static, str>>) -> Self {
        let label = label.into();
        let Some(quota) = Quota::with_period(interval.min(MAX_SPACING)) else {
            return Self { inner: None, label };
        };
        let limiter = DefaultDirectRateLimiter::direct(quota.allow_burst(NonZeroU32::MIN));
        Self {
            inner: Some(Arc::new(Inner {
                limiter,
                jitter: Jitter::default(),
            })),
            label,
        }
    }

    /// Whether this limiter actually throttles.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    /// Try to take one token without waiting. Returns `true` if admitted.
    ///
    /// A disabled limiter always admits.
    #[must_use]
    pub fn try_acquire(&self) -> bool {
        match &self.inner {
            None => true,
            Some(inner) => inner.limiter.check().is_ok(),
        }
    }

    /// Acquire one token, awaiting (without spinning) until one is available,
    /// with jitter to avoid a thundering herd.
    ///
    /// A disabled limiter returns immediately. Returns the time spent waiting
    /// (near-zero when a token was already available).
    pub async fn acquire(&self) -> Duration {
        let Some(inner) = &self.inner else {
            return Duration::ZERO;
        };
        let started = Instant::now();
        // Waits on tokio's timer, not the limiter crate's own timer thread.
        while let Err(not_until) = inner.limiter.check() {
            use gcra::clock::{Clock, DefaultClock};
            let wait = not_until.wait_time_from(DefaultClock::default().now());
            tokio::time::sleep(inner.jitter + wait).await;
        }
        let waited = started.elapsed();
        self.record(waited);
        waited
    }

    /// Emit throttle metrics (no-op without the `metrics` feature).
    #[cfg_attr(
        not(feature = "metrics"),
        allow(
            unused_variables,
            clippy::unused_self,
            reason = "read only with the `metrics` feature"
        )
    )]
    fn record(&self, waited: Duration) {
        #[cfg(feature = "metrics")]
        if waited > Duration::from_millis(1) {
            ::metrics::counter!("rate_limited_total", "limiter" => self.label.clone()).increment(1);
            ::metrics::histogram!("rate_limit_wait_seconds", "limiter" => self.label.clone())
                .record(waited.as_secs_f64());
        }
    }
}

impl std::fmt::Debug for RateLimiter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RateLimiter")
            .field("label", &self.label)
            .field("enabled", &self.is_enabled())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disabled_limiter_is_transparent() {
        let rl = RateLimiter::new(RateLimitConfig::default(), "test");
        assert!(!rl.is_enabled());
        // Always admits, no bucket accounting.
        for _ in 0..1000 {
            assert!(rl.try_acquire());
        }
    }

    #[test]
    fn try_acquire_drains_then_refuses_within_burst() {
        // burst=3 -> three immediate tokens, fourth refused (no time passed).
        let rl = RateLimiter::new(RateLimitConfig::per_second(1).with_burst(3), "test");
        assert!(rl.try_acquire());
        assert!(rl.try_acquire());
        assert!(rl.try_acquire());
        assert!(
            !rl.try_acquire(),
            "bucket exhausted -- fourth try must fail without waiting"
        );
    }

    #[test]
    fn config_capacity_defaults_burst_to_rps() {
        let c = RateLimitConfig::per_second(50);
        assert_eq!(c.burst, 50);
        assert!(c.is_enabled());
        // burst=0 with rps=10 still yields a capacity of 10, not 0.
        let c2 = RateLimitConfig {
            rps: 10,
            burst: 0,
            ..RateLimitConfig::default()
        };
        assert_eq!(c2.capacity(), 10);
    }

    /// `interval_ms` builds a spaced limiter and wins over `rps`. A zero one is
    /// off, or leaves `rps` in charge, and `per_interval` rounds up to whole
    /// milliseconds.
    #[test]
    fn interval_config_selects_the_pacing() {
        let both = RateLimitConfig {
            rps: 1000,
            burst: 1000,
            interval_ms: Some(2000),
        };
        let zero_with_rps = RateLimitConfig {
            rps: 5,
            burst: 5,
            interval_ms: Some(0),
        };
        // (name, config, interval_ms kept, enabled, second call admitted at
        // once, spaced with no jitter)
        let cases = [
            (
                "default is off",
                RateLimitConfig::default(),
                None,
                false,
                true,
                false,
            ),
            (
                "rps alone bursts",
                RateLimitConfig::per_second(5),
                None,
                true,
                true,
                false,
            ),
            (
                "one call per 2 s",
                RateLimitConfig::per_interval(Duration::from_secs(2)),
                Some(2000),
                true,
                false,
                true,
            ),
            (
                "interval wins over rps",
                both,
                Some(2000),
                true,
                false,
                true,
            ),
            (
                "a zero interval is off",
                RateLimitConfig::per_interval(Duration::ZERO),
                Some(0),
                false,
                true,
                false,
            ),
            (
                "a zero interval leaves rps in charge",
                zero_with_rps,
                Some(0),
                true,
                true,
                false,
            ),
            (
                "under 1 ms rounds up to 1 ms",
                RateLimitConfig::per_interval(Duration::from_micros(500)),
                Some(1),
                true,
                false,
                true,
            ),
            (
                "1.5 ms rounds up to 2 ms",
                RateLimitConfig::per_interval(Duration::from_micros(1500)),
                Some(2),
                true,
                false,
                true,
            ),
            (
                "a huge interval saturates",
                RateLimitConfig::per_interval(Duration::MAX),
                Some(u64::MAX),
                true,
                false,
                true,
            ),
        ];
        for (name, config, interval_ms, enabled, second_admitted, spaced) in cases {
            assert_eq!(config.interval_ms, interval_ms, "{name}: interval_ms");
            assert_eq!(config.is_enabled(), enabled, "{name}: config enabled");
            let rl = RateLimiter::new(config, "test");
            assert_eq!(rl.is_enabled(), enabled, "{name}: limiter enabled");
            assert!(rl.try_acquire(), "{name}: the first call is admitted");
            assert_eq!(rl.try_acquire(), second_admitted, "{name}: second call");
            if let Some(inner) = &rl.inner {
                assert_eq!(
                    inner.jitter == Jitter::default(),
                    spaced,
                    "{name}: spaced with no jitter"
                );
            }
        }
    }

    #[cfg(feature = "yaml")]
    #[test]
    fn interval_ms_reads_from_yaml() {
        for (yaml, want) in [("rps: 3", None), ("interval_ms: 2000", Some(2000))] {
            let c: RateLimitConfig =
                crate::yaml::from_str(yaml, "test", crate::yaml::Profile::Config).unwrap();
            assert_eq!(c.interval_ms, want, "{yaml}");
        }
    }

    /// A spaced limiter holds one token, refills one per `interval` and adds no
    /// jitter, so two more calls take at least two intervals. A zero interval is
    /// off, and the label may be owned.
    #[tokio::test]
    async fn spaced_admits_one_per_interval() {
        // (name, interval, enabled, second call admitted at once (None when the
        // interval is short enough for a slow host to refill it), time the pace)
        let cases = [
            (
                "one call per 2 s",
                Duration::from_secs(2),
                true,
                Some(false),
                false,
            ),
            (
                "one call per 20 ms",
                Duration::from_millis(20),
                true,
                None,
                true,
            ),
            (
                "a zero interval is off",
                Duration::ZERO,
                false,
                Some(true),
                false,
            ),
        ];
        for (name, interval, enabled, second_admitted, timed) in cases {
            let label = format!("source-{name}");
            let rl = RateLimiter::spaced(interval, label.clone());
            assert_eq!(rl.is_enabled(), enabled, "{name}: enabled");
            assert_eq!(rl.label, label, "{name}: owned label kept");

            let started = Instant::now();
            assert!(rl.try_acquire(), "{name}: the first call is admitted");
            let second = rl.try_acquire();
            if let Some(want) = second_admitted {
                assert_eq!(second, want, "{name}: second call");
            }
            if let Some(inner) = &rl.inner {
                assert_eq!(inner.jitter, Jitter::default(), "{name}: no jitter");
            }
            if timed {
                rl.acquire().await;
                rl.acquire().await;
                assert!(
                    started.elapsed() >= interval * 2,
                    "{name}: two more calls took {:?}",
                    started.elapsed()
                );
            }
        }
    }

    // Real-time timing test (NOT the tokio paused clock): governor's limiter
    // uses its own monotonic clock the virtual clock would not drive. Asserts
    // only a LOWER bound -- until_ready never returns before the GCRA delay, and
    // jitter only ADDS, so a slow runner can only make it pass by more.
    #[tokio::test]
    async fn acquire_waits_when_empty_then_admits_after_refill() {
        // rps=100 -> one token / 10ms, burst=1.
        let rl = RateLimiter::new(RateLimitConfig::per_second(100).with_burst(1), "test");
        let first = rl.acquire().await;
        assert!(
            first < Duration::from_millis(20),
            "cold bucket admits ~immediately (jitter aside), got {first:?}"
        );

        // Drain any remaining initial token, then the next acquire must wait for
        // a refill (at least the ~10ms GCRA delay -- jitter may add more).
        let _ = rl.try_acquire();
        let waited = rl.acquire().await;
        assert!(
            waited >= Duration::from_millis(8),
            "empty bucket must wait ~10ms+ for a refill, waited {waited:?}"
        );
    }

    #[tokio::test]
    async fn enabled_limiter_paces_to_rate() {
        // burst=1, rps=100 -> after draining, acquires pace at >= ~10ms each.
        let rl = RateLimiter::new(RateLimitConfig::per_second(100).with_burst(1), "test");
        let _ = rl.acquire().await; // drain initial token
        let start = std::time::Instant::now();
        for _ in 0..5 {
            rl.acquire().await;
        }
        // 5 tokens at 100rps ~= 50ms minimum (jitter only adds). Floor at 40ms.
        assert!(
            start.elapsed() >= Duration::from_millis(40),
            "5 acquires at 100rps must take ~50ms+, took {:?}",
            start.elapsed()
        );
    }
}
