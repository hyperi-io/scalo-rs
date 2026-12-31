// Project:   scalo
// File:      crates/scalo/src/sub/governor/budget.rs
// Purpose:   Byte-budget controller: AIMD lever with memory HARD override
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Byte-budget controller: the self-regulation lever.
//!
//! Sizes the inbound byte budget: the payload bytes one receive retains and
//! one sub-block holds. Memory pressure is the only thing that shrinks it.
//! Each block folded in moves it one step:
//!
//! - **memory pressure** (the pressure latch holds): multiplicative-decrease
//!   by `md_factor` (`< 1`), toward the floor.
//! - **otherwise**: additive-increase by `ai_step`, capped at `max_bytes`.
//! - **floor**: the budget never drops below `min_bytes` (derived from
//!   `floor_records`) and never reaches `0`. The [`record_cap`] poll
//!   safety cap stays `>= 1`.
//!
//! [`record_cap`]: ByteBudgetController::record_cap
//!
//! How busy the stage is does not move the budget. Under a backlog a stage
//! spends about as long processing a block as it waits between receives, at
//! any block size, so a utilisation-driven decrease would halve the budget
//! every block down to the floor, where the fixed cost of each sink call caps
//! throughput. Utilisation and CPU saturation are the autoscaler's signal.
//!
//! Starts BIG (`start_bytes`) so a cold pipeline is not artificially
//! throttled, and grows from there until memory pressure says otherwise.
//!
//! Gated behind the `governor` feature. Folded per block by
//! [`run_governed`](crate::worker::BatchEngine::run_governed) (default-on).

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use super::gate::SLICE_BYTES;
use super::source::UnifiedPressure;

/// Default [`ByteBudgetConfig::ema_alpha`], the smoothing of saturation's byte term.
const DEFAULT_EMA_ALPHA: f64 = 0.3;

/// Default [`ByteBudgetConfig::target_rho`], a field with no effect on the budget.
const DEFAULT_TARGET_RHO: f64 = 0.7;

/// Configuration for the [`ByteBudgetController`].
///
/// All byte values are in bytes. The controller starts at `start_bytes`
/// and moves between `min_bytes` (derived from `floor_records`) and
/// `max_bytes`.
#[derive(Debug, Clone, Copy)]
pub struct ByteBudgetConfig {
    /// Initial budget. Starts BIG so a cold pipeline is not throttled.
    pub start_bytes: u64,
    /// Hard ceiling on the budget (additive-increase saturates here).
    pub max_bytes: u64,
    /// Floor in records: the budget never drops below
    /// `floor_records * nominal_record_bytes` (and never below 1 byte).
    pub floor_records: u64,
    /// Nominal per-record size used to derive the byte floor from
    /// `floor_records`. Record sizes vary at runtime. This is only the
    /// floor estimate, not a live measurement.
    pub nominal_record_bytes: u64,
    /// Has no effect on the budget, which moves on memory pressure alone.
    /// Accepted so a config that sets it still builds. Default `0.7`.
    pub target_rho: f64,
    /// Additive-increase step: bytes added per block folded in while the
    /// pressure latch is clear.
    pub ai_step: u64,
    /// Multiplicative-decrease factor in `(0, 1)`, applied per block folded in
    /// while the pressure latch holds. Default `0.5`.
    pub md_factor: f64,
    /// Smoothing factor in `(0, 1]` for the byte term of
    /// [`saturation`](ByteBudgetController::saturation): each receive moves it
    /// this fraction of the way to that receive's byte fill. `1` is no
    /// smoothing. It has no effect on the budget. Default `0.3`.
    pub ema_alpha: f64,
    /// Poll-safety cap on record count, independent of the byte budget.
    /// A tiny-record flood cannot blow the count even within budget.
    pub record_cap: usize,
}

impl Default for ByteBudgetConfig {
    fn default() -> Self {
        Self {
            // 8 MiB start, 64 MiB ceiling -- generous defaults a deployment
            // overrides via config.
            start_bytes: 8 * 1024 * 1024,
            max_bytes: 64 * 1024 * 1024,
            floor_records: 1,
            nominal_record_bytes: 1024,
            target_rho: DEFAULT_TARGET_RHO,
            ai_step: 256 * 1024,
            md_factor: 0.5,
            ema_alpha: DEFAULT_EMA_ALPHA,
            record_cap: 2000,
        }
    }
}

impl ByteBudgetConfig {
    /// The derived absolute byte floor: `floor_records * nominal_record_bytes`,
    /// clamped to at least `1` (the budget is never `0`).
    #[must_use]
    fn min_bytes(&self) -> u64 {
        self.floor_records
            .saturating_mul(self.nominal_record_bytes)
            .max(1)
    }

    /// Sanitise the config so the budget cannot misbehave: force `md_factor`
    /// into `(0, 1)` and `ema_alpha` into `(0, 1]`, and keep
    /// `record_cap >= 1`, `max_bytes >= min_bytes`, and `start_bytes` inside
    /// `[min, max]`.
    fn sanitised(mut self) -> Self {
        if !self.md_factor.is_finite() || self.md_factor <= 0.0 || self.md_factor >= 1.0 {
            self.md_factor = 0.5;
        }
        if !self.ema_alpha.is_finite() || self.ema_alpha <= 0.0 || self.ema_alpha > 1.0 {
            self.ema_alpha = DEFAULT_EMA_ALPHA;
        }
        self.record_cap = self.record_cap.max(1);
        let min = self.min_bytes();
        self.max_bytes = self.max_bytes.max(min);
        self.start_bytes = self.start_bytes.clamp(min, self.max_bytes);
        self
    }
}

/// Write the budget to `self_regulation_byte_budget`, on every change.
fn publish_budget(bytes: u64) {
    #[cfg(feature = "metrics")]
    ::metrics::gauge!("self_regulation_byte_budget").set(bytes as f64);
    #[cfg(not(feature = "metrics"))]
    let _ = bytes;
}

/// Write the saturation to `self_regulation_receive_saturation`, on every receive.
fn publish_saturation(saturation: f64) {
    #[cfg(feature = "metrics")]
    ::metrics::gauge!("self_regulation_receive_saturation").set(saturation);
    #[cfg(not(feature = "metrics"))]
    let _ = saturation;
}

/// Byte-budget lever: shrinks while the memory pressure latch holds, grows
/// otherwise.
///
/// [`observe`](Self::observe) is the control step. `byte_budget()` and
/// `record_cap()` are the cheap reads the recv loop consults. All state is
/// interior-mutable and `Sync`.
pub struct ByteBudgetController {
    cfg: ByteBudgetConfig,
    pressure: Arc<UnifiedPressure>,
    /// Current byte budget.
    budget: AtomicU64,
    /// The latch's expired-hold count when a block last brought records in.
    windows_served: AtomicU64,
    /// Saturation's smoothed byte term as `f64` bits, NaN before the first receive.
    byte_fill: AtomicU64,
    /// The latest [`saturation`](Self::saturation) as `f64` bits.
    saturation: AtomicU64,
}

impl ByteBudgetController {
    /// Build a controller from config and a shared pressure latch.
    ///
    /// The config is sanitised (ranges clamped, floors enforced). The
    /// budget starts at the sanitised `start_bytes`.
    #[must_use]
    pub fn new(cfg: ByteBudgetConfig, pressure: Arc<UnifiedPressure>) -> Self {
        let cfg = cfg.sanitised();
        publish_budget(cfg.start_bytes);
        Self {
            budget: AtomicU64::new(cfg.start_bytes),
            windows_served: AtomicU64::new(pressure.expired_holds()),
            byte_fill: AtomicU64::new(f64::NAN.to_bits()),
            saturation: AtomicU64::new(0.0_f64.to_bits()),
            cfg,
            pressure,
        }
    }

    /// Fold one block into the budget.
    ///
    /// While the pressure latch holds, the budget shrinks by `md_factor`
    /// toward the floor. Otherwise it grows by `ai_step` toward `max_bytes`.
    /// The arguments describe the block (its payload bytes, how long it took
    /// to process, and the gap since the previous receive) and do not move
    /// the budget.
    pub fn observe(&self, batch_bytes: u64, process_time: Duration, ingest_interval: Duration) {
        let _ = (process_time, ingest_interval);
        // The budget admits nothing, so it leaves an expired hold's window to the
        // gates, and ends the hold itself only where no gate exists.
        if self.pressure.should_hold_without_admitting() {
            self.multiplicative_decrease();
        } else {
            self.additive_increase();
        }
        // After the latch, so a hold it just ended is served by this block.
        if batch_bytes > 0 {
            self.windows_served
                .store(self.pressure.expired_holds(), Ordering::Release);
        }
    }

    /// Additive-increase: budget += ai_step, saturating at `max_bytes`.
    fn additive_increase(&self) {
        let cur = self.budget.load(Ordering::Relaxed);
        let next = cur.saturating_add(self.cfg.ai_step).min(self.cfg.max_bytes);
        self.budget.store(next, Ordering::Relaxed);
        publish_budget(next);
    }

    /// Multiplicative-decrease: budget *= md_factor, clamped to the floor
    /// and never `0`.
    fn multiplicative_decrease(&self) {
        let cur = self.budget.load(Ordering::Relaxed);
        // f64 math then back to u64. Budgets are well under 2^52 so this is
        // lossless in the operating range. `floor()` then clamp.
        #[expect(
            clippy::cast_sign_loss,
            clippy::cast_possible_truncation,
            reason = "the cast saturates, and neither the budget nor the factor is negative"
        )]
        let scaled = (cur as f64 * self.cfg.md_factor).floor() as u64;
        let next = scaled.max(self.cfg.min_bytes());
        self.budget.store(next, Ordering::Relaxed);
        publish_budget(next);
    }

    /// The bytes the next receive may retain. Always `>= min_bytes`, never `0`.
    ///
    /// The shrunk budget, except across the release window a hold past
    /// `max_hold` opens: from the moment the hold is due until a block brings
    /// records in, a receive gets at least `start_bytes`, so one window drains
    /// a block rather than the few records the floor holds. While a gate gives
    /// its source a second chance, a receive gets at least `start_bytes`, or 4 MiB
    /// when that is less.
    #[must_use]
    pub fn byte_budget(&self) -> u64 {
        let budget = self.budget.load(Ordering::Relaxed);
        let window = self.pressure.hold_reached_max()
            || self.pressure.expired_holds() != self.windows_served.load(Ordering::Acquire);
        if window {
            budget.max(self.cfg.start_bytes)
        } else if self.pressure.in_second_chance() {
            budget.max(self.cfg.start_bytes.min(SLICE_BYTES))
        } else {
            budget
        }
    }

    /// Poll-safety record cap (recv max count), independent of the byte
    /// budget. Always `>= 1` so a tiny-record flood cannot blow the count
    /// even when many records fit inside the byte budget.
    #[must_use]
    pub fn record_cap(&self) -> usize {
        self.cfg.record_cap
    }

    /// How full the latest governed receive came back, in `[0, 1]`: the larger
    /// of its record fill and its smoothed byte fill, each measured against the
    /// limits that bounded that receive. `0` before the first receive.
    ///
    /// The byte term is an EMA (`ema_alpha`), so byte-bound receives whose
    /// sizes vary around the budget read a steady value. The record term is not
    /// smoothed.
    #[must_use]
    pub fn saturation(&self) -> f64 {
        f64::from_bits(self.saturation.load(Ordering::Relaxed))
    }

    /// Fold one receive into [`saturation`](Self::saturation): the `records`
    /// and `bytes` it returned, against the `max_records` and `max_bytes` it
    /// was called with. The batch engine calls it on every governed receive.
    /// An app that runs its receive loop outside the engine calls it after
    /// each receive.
    pub fn note_receive(&self, records: usize, bytes: u64, max_records: usize, max_bytes: u64) {
        let by_records = records as f64 / max_records.max(1) as f64;
        // A receive keeps the record that crosses the budget, so bytes can pass it.
        let by_bytes = (bytes as f64 / max_bytes.max(1) as f64).min(1.0);
        let prev = f64::from_bits(self.byte_fill.load(Ordering::Relaxed));
        let byte_fill = if prev.is_nan() {
            by_bytes
        } else {
            self.cfg.ema_alpha.mul_add(by_bytes - prev, prev)
        };
        self.byte_fill.store(byte_fill.to_bits(), Ordering::Relaxed);
        let saturation = by_records.max(byte_fill).min(1.0);
        self.saturation
            .store(saturation.to_bits(), Ordering::Relaxed);
        publish_saturation(saturation);
    }

    /// The shared pressure governor this controller drives off, so a caller
    /// can read the combined [`level`](UnifiedPressure::level) without holding
    /// a second `Arc`.
    #[must_use]
    pub fn pressure(&self) -> &Arc<UnifiedPressure> {
        &self.pressure
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::governor::source::{Hysteresis, Pressure, PressureSource};
    use std::sync::atomic::AtomicU64 as StdAtomicU64;

    /// Scriptable HARD source so the test can force `should_hold()`.
    struct MockSource {
        value: StdAtomicU64,
    }
    impl MockSource {
        fn new(value: f64) -> Self {
            Self {
                value: StdAtomicU64::new(value.to_bits()),
            }
        }
        fn set(&self, value: f64) {
            self.value.store(value.to_bits(), Ordering::Relaxed);
        }
    }
    impl PressureSource for MockSource {
        fn name(&self) -> &'static str {
            "mock"
        }
        fn sample(&self) -> Pressure {
            Pressure::new(f64::from_bits(self.value.load(Ordering::Relaxed)))
        }
        fn is_hard(&self) -> bool {
            true
        }
    }

    fn controller(
        cfg: ByteBudgetConfig,
        src: &Arc<MockSource>,
    ) -> (ByteBudgetController, Arc<UnifiedPressure>) {
        let hyst = Hysteresis::new(0.80, 0.65).expect("valid band");
        let pressure = Arc::new(UnifiedPressure::new(
            vec![Arc::clone(src) as Arc<dyn PressureSource>],
            hyst,
        ));
        (
            ByteBudgetController::new(cfg, Arc::clone(&pressure)),
            pressure,
        )
    }

    fn test_cfg() -> ByteBudgetConfig {
        ByteBudgetConfig {
            start_bytes: 10_000,
            max_bytes: 100_000,
            floor_records: 1,
            nominal_record_bytes: 1000, // min_bytes = 1000
            target_rho: 0.7,
            ai_step: 5_000,
            md_factor: 0.5,
            ema_alpha: 1.0, // alpha=1 -> EMA == latest sample (deterministic)
            record_cap: 2000,
        }
    }

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[test]
    fn starts_big_at_start_bytes() {
        let src = Arc::new(MockSource::new(0.0));
        let (ctl, _p) = controller(test_cfg(), &src);
        assert_eq!(ctl.byte_budget(), 10_000);
        assert!(ctl.record_cap() >= 1);
        assert_eq!(ctl.record_cap(), 2000);
    }

    /// Block timings from an idle stage to a fully busy one, as
    /// `(process_time, ingest_interval)`. A backlog reads as fully busy at any
    /// block size.
    fn utilisations() -> [(Duration, Duration); 4] {
        [
            (ms(10), ms(100)),
            (ms(90), ms(100)),
            (ms(100), ms(100)),
            (ms(20), ms(19)),
        ]
    }

    /// Without memory pressure the budget grows one `ai_step` a block to the
    /// cap, however busy the stage is.
    #[test]
    fn without_memory_pressure_the_budget_grows_to_the_cap_at_any_utilisation() {
        for (process, ingest) in utilisations() {
            let src = Arc::new(MockSource::new(0.0));
            let (ctl, _p) = controller(test_cfg(), &src);

            ctl.observe(500, process, ingest);
            assert_eq!(
                ctl.byte_budget(),
                15_000,
                "one ai_step up (10_000 + 5_000) at process {process:?}, ingest {ingest:?}"
            );
            let mut last = ctl.byte_budget();
            for _ in 0..50 {
                ctl.observe(500, process, ingest);
                let now = ctl.byte_budget();
                assert!(
                    now >= last,
                    "monotone up at process {process:?}, ingest {ingest:?}"
                );
                last = now;
            }
            assert_eq!(ctl.byte_budget(), 100_000, "capped at max_bytes");
        }
    }

    /// A zero ingest interval (the first block, or back-to-back receives)
    /// grows the budget like any other block without memory pressure.
    #[test]
    fn a_zero_ingest_interval_grows_the_budget_without_memory_pressure() {
        let src = Arc::new(MockSource::new(0.0));
        let (ctl, _p) = controller(test_cfg(), &src);

        ctl.observe(500, ms(5), Duration::ZERO);
        assert_eq!(
            ctl.byte_budget(),
            15_000,
            "the first block does not shrink the budget"
        );
        ctl.observe(0, Duration::ZERO, Duration::ZERO);
        assert_eq!(ctl.byte_budget(), 20_000, "an empty block grows it too");
    }

    /// The memory latch halves the budget every block, whatever the timings,
    /// down to the floor and never below it.
    #[test]
    fn the_memory_latch_shrinks_the_budget_toward_the_floor() {
        for (process, ingest) in utilisations() {
            let src = Arc::new(MockSource::new(0.0));
            let (ctl, _p) = controller(test_cfg(), &src);
            ctl.observe(500, process, ingest);
            ctl.observe(500, process, ingest);
            assert_eq!(ctl.byte_budget(), 20_000);

            src.set(0.95);
            ctl.observe(500, process, ingest);
            assert_eq!(
                ctl.byte_budget(),
                10_000,
                "20_000 * 0.5 at process {process:?}, ingest {ingest:?}"
            );
            for _ in 0..20 {
                ctl.observe(500, process, ingest);
            }
            assert_eq!(ctl.byte_budget(), 1_000, "clamped to min_bytes");
            assert!(ctl.record_cap() >= 1);
        }
    }

    /// The floor still admits a record, and once the memory latch releases the
    /// budget climbs back one `ai_step` a block to the cap, with the stage fully
    /// busy throughout.
    #[test]
    fn the_budget_recovers_from_the_floor_when_the_memory_latch_releases() {
        let src = Arc::new(MockSource::new(0.95));
        let (ctl, _p) = controller(test_cfg(), &src);
        let busy = (ms(100), ms(100));

        for _ in 0..30 {
            ctl.observe(500, busy.0, busy.1);
        }
        assert_eq!(ctl.byte_budget(), 1_000, "the held latch pins the floor");
        assert!(ctl.byte_budget() >= test_cfg().nominal_record_bytes);

        // Below resume_below (0.65), so the latch releases.
        src.set(0.10);
        ctl.observe(500, busy.0, busy.1);
        assert_eq!(
            ctl.byte_budget(),
            6_000,
            "floor + one ai_step (1000 + 5000)"
        );
        let mut last = ctl.byte_budget();
        for _ in 0..50 {
            ctl.observe(500, busy.0, busy.1);
            let now = ctl.byte_budget();
            assert!(now >= last, "monotone up while recovering");
            last = now;
        }
        assert_eq!(ctl.byte_budget(), 100_000, "recovers to the cap");
    }

    /// A latch over one HARD source at 0.85, timed on a clock the test sets,
    /// with a controller and a gate on it. The gate starts held.
    fn held_at_floor() -> (
        ByteBudgetController,
        crate::governor::InboundGate,
        Arc<StdAtomicU64>,
    ) {
        use crate::governor::{Admit, InboundGate, NoopActuator};

        let src = Arc::new(MockSource::new(0.85));
        let now = Arc::new(StdAtomicU64::new(0));
        let pressure = Arc::new(
            UnifiedPressure::new(
                vec![Arc::clone(&src) as Arc<dyn PressureSource>],
                Hysteresis::new(0.80, 0.65).expect("valid band"),
            )
            .with_manual_clock(Arc::clone(&now)),
        );
        let ctl = ByteBudgetController::new(test_cfg(), Arc::clone(&pressure));
        let gate = InboundGate::new(pressure, Box::new(NoopActuator));
        assert_eq!(gate.evaluate(), Admit::Hold);
        for _ in 0..10 {
            ctl.observe(500, Duration::ZERO, ms(100));
        }
        assert_eq!(ctl.byte_budget(), 1_000, "held at the floor");
        (ctl, gate, now)
    }

    /// A release window gets the start budget, not the floor: from the moment
    /// the hold is due, through an empty first receive, until a block brings
    /// records in. The next hold is back at the floor until it is due.
    #[test]
    fn a_release_window_receives_the_start_budget() {
        use crate::governor::Admit;

        let (ctl, gate, now) = held_at_floor();
        now.store(29_000_000_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 1_000, "not yet due");

        now.store(30_000_000_000, Ordering::Relaxed);
        assert_eq!(
            ctl.byte_budget(),
            10_000,
            "due: the receive is sized for the window"
        );
        assert_eq!(gate.evaluate(), Admit::Yes, "the gate opens the window");
        ctl.observe(0, Duration::ZERO, ms(100));
        assert_eq!(ctl.byte_budget(), 10_000, "an empty first receive keeps it");

        gate.note_received(9);
        ctl.observe(9_000, Duration::ZERO, ms(100));
        assert_eq!(gate.evaluate(), Admit::Hold, "the latch re-armed");
        assert_eq!(
            ctl.byte_budget(),
            1_000,
            "records came in, so the window is spent"
        );

        now.store(59_000_000_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 1_000, "the next hold, not yet due");
        now.store(60_000_000_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 10_000, "the next window");
    }

    /// A second chance gets the start budget whatever the holds before it left,
    /// and the budget is back at the floor once it is over.
    #[test]
    fn a_second_chance_receives_the_start_budget() {
        let (ctl, _gate, now) = held_at_floor();
        ctl.pressure.start_second_chance(Duration::from_secs(2));
        assert_eq!(ctl.byte_budget(), 10_000);
        ctl.budget.store(20_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 20_000, "never lowered");
        ctl.budget.store(1_000, Ordering::Relaxed);
        ctl.pressure.start_second_chance(Duration::from_secs(1));
        now.store(1_500_000_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 10_000, "a shorter one doesn't end it");
        now.store(2_000_000_000, Ordering::Relaxed);
        assert_eq!(ctl.byte_budget(), 1_000, "it ran out");
    }

    /// A driver folds a block between two receives. When the hold expires
    /// there, the budget still shrinks as held and the next receive's gate
    /// gets the window, so the paused source resumes.
    #[test]
    fn the_budget_leaves_an_expired_hold_to_the_gate() {
        use crate::governor::{Admit, InboundGate, NoopActuator};

        let src = Arc::new(MockSource::new(0.85));
        let now = Arc::new(StdAtomicU64::new(0));
        let pressure = Arc::new(
            UnifiedPressure::new(
                vec![Arc::clone(&src) as Arc<dyn PressureSource>],
                Hysteresis::new(0.80, 0.65).expect("valid band"),
            )
            .with_manual_clock(Arc::clone(&now)),
        );
        let ctl = ByteBudgetController::new(test_cfg(), Arc::clone(&pressure));
        let gate = InboundGate::new(Arc::clone(&pressure), Box::new(NoopActuator));
        assert_eq!(gate.evaluate(), Admit::Hold);

        now.store(30_000_000_000, Ordering::Relaxed);
        ctl.observe(0, Duration::ZERO, ms(100));
        assert_eq!(
            ctl.budget.load(Ordering::Relaxed),
            5_000,
            "held: 10_000 halved"
        );
        assert_eq!(gate.evaluate(), Admit::Yes, "the gate gets the window");
        gate.note_received(1);
        assert_eq!(gate.evaluate(), Admit::Hold);
    }

    /// A source with no gate has nothing to end an expired hold, so the window
    /// the hold opens closes on the first block that brings records in, and
    /// the budget goes back to the floor for as long as the hold lasts.
    #[test]
    fn a_source_with_no_gate_goes_back_to_the_floor_after_its_window() {
        let src = Arc::new(MockSource::new(0.85));
        let now = Arc::new(StdAtomicU64::new(0));
        let pressure = Arc::new(
            UnifiedPressure::new(
                vec![Arc::clone(&src) as Arc<dyn PressureSource>],
                Hysteresis::new(0.80, 0.65).expect("valid band"),
            )
            .with_manual_clock(Arc::clone(&now)),
        );
        let ctl = ByteBudgetController::new(test_cfg(), Arc::clone(&pressure));
        for _ in 0..10 {
            ctl.observe(500, Duration::ZERO, ms(100));
        }
        assert_eq!(ctl.byte_budget(), 1_000, "held at the floor");

        now.store(30_000_000_000, Ordering::Relaxed);
        assert_eq!(
            ctl.byte_budget(),
            10_000,
            "due: the receive gets the window"
        );

        ctl.observe(9_000, Duration::ZERO, ms(100));
        assert_eq!(
            ctl.byte_budget(),
            1_000,
            "records came in, so the window is spent"
        );
    }

    /// Every change to the budget reaches the gauge, the start value included.
    #[cfg(feature = "metrics")]
    #[test]
    fn the_budget_gauge_follows_every_change() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let budget = || {
            handle.render().lines().find_map(|line| {
                line.strip_prefix("self_regulation_byte_budget ")?
                    .parse::<f64>()
                    .ok()
            })
        };

        let src = Arc::new(MockSource::new(0.0));
        let (ctl, _p) = controller(test_cfg(), &src);
        assert_eq!(budget(), Some(10_000.0), "the start budget");
        ctl.observe(500, ms(10), ms(100));
        assert_eq!(budget(), Some(15_000.0), "one additive step");
    }

    /// Config sanitisation: garbage ranges fall back to safe defaults and
    /// the budget never starts at or reaches zero.
    #[test]
    fn config_is_sanitised() {
        let src = Arc::new(MockSource::new(0.0));
        let bad = ByteBudgetConfig {
            start_bytes: 0, // below floor
            max_bytes: 0,   // below floor
            floor_records: 2,
            nominal_record_bytes: 500, // min_bytes = 1000
            target_rho: 5.0,           // out of range -> default 0.7
            ai_step: 1_000,
            md_factor: 2.0, // out of range -> default 0.5
            ema_alpha: 0.0, // out of range -> default
            record_cap: 0,  // -> clamped to 1
        };
        let (ctl, _p) = controller(bad, &src);
        assert_eq!(ctl.byte_budget(), 1_000, "start clamped up to min_bytes");
        assert!(ctl.record_cap() >= 1);
    }

    fn near(actual: f64, expected: f64) -> bool {
        (actual - expected).abs() < 1e-9
    }

    /// Each receive is measured against the limits it was called with, and
    /// reads the larger of its record and byte fill. `ema_alpha` 1 leaves the
    /// byte term unsmoothed, so every row stands alone.
    #[test]
    fn saturation_measures_each_receive_against_its_own_limits() {
        let src = Arc::new(MockSource::new(0.0));
        let (ctl, _p) = controller(test_cfg(), &src);
        assert!(near(ctl.saturation(), 0.0), "before the first receive");

        // (records, bytes, max_records, max_bytes, saturation)
        let cases: [(usize, u64, usize, u64, f64); 8] = [
            (100, 0, 100, 10_000, 1.0),
            (50, 0, 100, 10_000, 0.5),
            (1, 10_000, 100, 10_000, 1.0),
            (1, 5_000, 100, 10_000, 0.5),
            // The record that crosses the budget is kept, so bytes pass it.
            (2, 20_000, 100, 10_000, 1.0),
            (0, 0, 100, 10_000, 0.0),
            // A budget that grew after the receive doesn't change its reading.
            (1, 5_000, 100, 20_000, 0.25),
            // Zero limits read as 1, never a division by zero.
            (0, 0, 0, 0, 0.0),
        ];
        for (records, bytes, max_records, max_bytes, want) in cases {
            ctl.note_receive(records, bytes, max_records, max_bytes);
            assert!(
                near(ctl.saturation(), want),
                "{records} records, {bytes} B against {max_records}, {max_bytes} B: \
                 got {}, want {want}",
                ctl.saturation()
            );
        }
    }

    /// Byte-bound receives alternating between a full and a 40% fill read a
    /// steady value: the default `ema_alpha` cuts a 0.6 swing to about 0.11.
    /// An out-of-range `ema_alpha` falls back to that default.
    #[test]
    fn saturation_damps_a_flapping_byte_fill() {
        let src = Arc::new(MockSource::new(0.0));
        let cfg = ByteBudgetConfig {
            ema_alpha: f64::NAN,
            ..test_cfg()
        };
        let (ctl, _p) = controller(cfg, &src);

        ctl.note_receive(1, 10_000, 100, 10_000);
        assert!(
            near(ctl.saturation(), 1.0),
            "the first receive seeds the EMA"
        );

        let mut readings = Vec::new();
        for i in 0..60 {
            let bytes = if i % 2 == 0 { 4_000 } else { 10_000 };
            ctl.note_receive(1, bytes, 100, 10_000);
            readings.push(ctl.saturation());
        }
        let settled = &readings[40..];
        let low = settled.iter().copied().fold(f64::INFINITY, f64::min);
        let high = settled.iter().copied().fold(f64::NEG_INFINITY, f64::max);
        assert!(high - low < 0.12, "settled swing {low}..{high}");
        assert!(
            (0.6..0.8).contains(&low),
            "settles near the mean fill, got {low}"
        );

        // A record-bound receive is not smoothed: it reads full at once.
        ctl.note_receive(100, 0, 100, 10_000);
        assert!(near(ctl.saturation(), 1.0));
    }

    /// The gauge holds the value `saturation()` returns.
    #[cfg(feature = "metrics")]
    #[test]
    fn the_saturation_gauge_follows_every_receive() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);
        let gauge = || {
            handle.render().lines().find_map(|line| {
                line.strip_prefix("self_regulation_receive_saturation ")?
                    .parse::<f64>()
                    .ok()
            })
        };

        let src = Arc::new(MockSource::new(0.0));
        let (ctl, _p) = controller(test_cfg(), &src);
        ctl.note_receive(25, 0, 100, 10_000);
        assert_eq!(gauge(), Some(0.25));
    }
}
