// Project:   scalo
// File:      crates/scalo/src/sub/governor/gate.rs
// Purpose:   Inbound gate: edge-detecting pause/resume over the pressure latch
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Inbound gate: drives an actuator on each pause/resume transition.
//!
//! The [`UnifiedPressure`] latch tells us *whether* to hold. The
//! [`InboundGate`] turns that latched boolean into EDGE events. Each
//! [`evaluate`](InboundGate::evaluate) samples the latch and, on a
//! transition only, calls the [`GateActuator`] exactly once -- `pause()`
//! on the false->true (rising) edge, `resume()` on the true->false
//! (falling) edge. While the latch stays held, repeated `evaluate()`
//! calls return [`Admit::Hold`] but do NOT re-call `pause()`. Likewise a
//! released latch returns [`Admit::Yes`] without re-calling `resume()`.
//!
//! INBOUND side only: the actuator pauses a source's recv/ingest (stops
//! pulling new work) so the in-flight buffer drains under pressure. NEVER
//! wired to the outbound drain (sink) -- gating the drain would deadlock the
//! pipeline. `send` is never involved here.
//!
//! Gated behind the `governor` feature. Wired into the receive transport by
//! [`SelfRegulationGovernor`](super::SelfRegulationGovernor) (default-on).

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use super::source::UnifiedPressure;

/// Longest a release window stays open when no receive returns a record.
const RELEASE_WINDOW: Duration = Duration::from_secs(2);

/// A hold that arms this soon after a resume is taken to come from the source's own fetch.
const SOON_AFTER_RESUME: Duration = Duration::from_secs(10);

/// Payload bytes one receive takes in a second chance, and the first after a
/// start or a resume.
pub(super) const SLICE_BYTES: u64 = 4 << 20;

/// Where the cap on a receive that doubles from [`SLICE_BYTES`] ends.
#[cfg(feature = "transport-kafka")]
const RAMP_END_BYTES: u64 = 1 << 30;

/// Payload bytes a second chance admits in all.
#[cfg(feature = "transport-kafka")]
const SECOND_CHANCE_BYTES: u64 = 16 << 20;

/// Bytes a record counts for beyond its payload, so empty ones end a second chance too.
#[cfg(feature = "transport-kafka")]
const RECORD_OVERHEAD_BYTES: u64 = 256;

/// Shortest wait between the evaluations of [`InboundGate::wait_admit`].
const MIN_WAIT_POLL: Duration = Duration::from_millis(1);

/// Drives the inbound source on pause/resume edges.
///
/// Implementors translate a gate edge into a concrete action on the
/// ingest side -- e.g. stop polling a Kafka consumer, stop accepting on an
/// HTTP listener. The gate guarantees each method fires EXACTLY ONCE per
/// transition, so an implementation is free to be non-idempotent (toggle
/// a flag, pause/resume a stream) without double-pausing.
pub trait GateActuator: Send + Sync {
    /// Pause the inbound source. Called once on the rising edge.
    fn pause(&self);
    /// Resume the inbound source. Called once on the falling edge.
    fn resume(&self);
}

/// An observability decorator over a [`GateActuator`].
///
/// Wrap the real actuator (Kafka pause/resume, a [`NoopActuator`], etc.) so
/// each pause/resume EDGE emits a metric + brake-reason log, then forwards to
/// the inner actuator. Because the [`InboundGate`] fires each edge EXACTLY
/// ONCE, the `inbound_paused` gauge and `self_regulation_inbound_pauses_total`
/// counter track real transitions, not per-evaluate noise -- a `paused`/
/// `resumed` log pair and a gauge dashboards can graph.
///
/// With the `health` feature it also registers a `self_regulation:<source>`
/// health component that is `Unhealthy` while the source is paused, so
/// `/readyz` reports not ready instead of ready while nothing is consumed.
/// Dropping the actuator removes its health component.
///
/// The label names a metric series and a health component, so two gates that
/// share one share both. Give each gate its own, from a small fixed set.
pub struct ObservingActuator {
    inner: Box<dyn GateActuator>,
    /// Stable source label for the log line (e.g. `"kafka"`, `"http"`).
    source: Cow<'static, str>,
    /// Whether the last edge was a pause, read by the health component.
    paused: Arc<AtomicBool>,
    /// Keeps the `self_regulation:<source>` component registered for this actuator's life.
    #[cfg(feature = "health")]
    _health: crate::health::HealthRegistration,
}

impl ObservingActuator {
    /// Wrap `inner` so pause/resume edges emit metrics + logs under `source`,
    /// a literal or a label built at run time.
    #[must_use]
    pub fn new(source: impl Into<Cow<'static, str>>, inner: Box<dyn GateActuator>) -> Self {
        let source = source.into();
        let paused = Arc::new(AtomicBool::new(false));
        #[cfg(feature = "health")]
        let health = {
            let paused = Arc::clone(&paused);
            crate::health::HealthRegistry::register_scoped(
                format!("self_regulation:{source}"),
                move || paused_health(paused.load(Ordering::Acquire)),
            )
        };
        Self {
            inner,
            source,
            paused,
            #[cfg(feature = "health")]
            _health: health,
        }
    }
}

/// A paused source consumes nothing, so it is not ready.
#[cfg(feature = "health")]
const fn paused_health(paused: bool) -> crate::health::HealthStatus {
    if paused {
        crate::health::HealthStatus::Unhealthy
    } else {
        crate::health::HealthStatus::Healthy
    }
}

impl GateActuator for ObservingActuator {
    fn pause(&self) {
        // `self_regulation_` domain prefix + a `source` label: a bare
        // `inbound_paused` collides with nothing but reads ambiguously
        // next to `MemoryGuard`/`ScalingPressure` gauges, and the label lets two
        // governed receivers (e.g. Kafka + HTTP) be told apart -- without it the
        // single global series shows "unpaused" while one source is still held.
        #[cfg(feature = "metrics")]
        {
            ::metrics::gauge!("self_regulation_inbound_paused", "source" => self.source.clone())
                .set(1.0);
            ::metrics::counter!("self_regulation_inbound_pauses_total", "source" => self.source.clone())
                .increment(1);
        }
        tracing::warn!(
            source = &*self.source,
            "self-regulation: inbound PAUSED under pressure (memory/back-pressure brake)"
        );
        self.paused.store(true, Ordering::Release);
        self.inner.pause();
    }

    fn resume(&self) {
        #[cfg(feature = "metrics")]
        ::metrics::gauge!("self_regulation_inbound_paused", "source" => self.source.clone())
            .set(0.0);
        // A hold that reached max_hold resumes too, with the pressure not cleared.
        tracing::info!(source = &*self.source, "self-regulation: inbound RESUMED");
        self.paused.store(false, Ordering::Release);
        self.inner.resume();
    }
}

/// A no-op actuator for tests and send-only pipelines.
///
/// Useful when a stage wants the gate's [`Admit`] decision (to stop
/// pulling work in its own loop) but has nothing external to pause --
/// the gate's held/released state is still observable via
/// [`InboundGate::is_held`].
#[derive(Debug, Default, Clone, Copy)]
pub struct NoopActuator;

impl GateActuator for NoopActuator {
    fn pause(&self) {}
    fn resume(&self) {}
}

/// The gate's admission decision for the next unit of inbound work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Admit {
    /// Admit the next unit -- the gate is open.
    Yes,
    /// Hold (do not admit) -- the gate is closed under pressure.
    Hold,
}

/// Edge-detecting inbound gate over a [`UnifiedPressure`] latch.
///
/// Wraps the recv/ingest side of a stage. Each
/// [`evaluate`](Self::evaluate) consults the latch and drives the
/// [`GateActuator`] once per transition. See the
/// [module docs](crate::governor) for the full contract.
pub struct InboundGate {
    pressure: Arc<UnifiedPressure>,
    actuator: Box<dyn GateActuator>,
    /// Last edge state we drove the actuator to. Tracked separately from
    /// the pressure latch so the actuator fires EXACTLY ONCE per
    /// transition even though `should_hold()` returns `true` repeatedly
    /// while latched.
    paused_edge: AtomicBool,
    /// The latch's expired-hold count this gate has already opened for.
    expired_seen: AtomicU64,
    /// `0` while no release window is open. While one is, the latch clock
    /// reading it opened at, plus one.
    release_window: AtomicU64,
    /// Whether the open release window is a second chance.
    second_chance: AtomicBool,
    /// Whether the second chance of the current resume is spent.
    chance_spent: AtomicBool,
    /// Bytes the open second chance has handed out.
    chance_bytes: AtomicU64,
    /// Bytes handed out since the source last resumed.
    resume_bytes: AtomicU64,
    /// The most bytes the next receive takes outside a release window.
    ramp: AtomicU64,
    /// Whether the caller reports its receives, which a second chance needs.
    reports: AtomicBool,
    /// Whether a receive has returned a record since the source last resumed.
    delivered: AtomicBool,
    /// `0` before the first resume, then the latch clock reading at the last
    /// one, plus one.
    resumed_at: AtomicU64,
}

impl InboundGate {
    /// Build a gate over a shared pressure latch and an actuator.
    ///
    /// The gate starts in the released (open) state. The first
    /// [`evaluate`](Self::evaluate) under pressure will fire `pause()`.
    #[must_use]
    pub fn new(pressure: Arc<UnifiedPressure>, actuator: Box<dyn GateActuator>) -> Self {
        let expired_seen = AtomicU64::new(pressure.expired_holds());
        Self {
            pressure,
            actuator,
            paused_edge: AtomicBool::new(false),
            expired_seen,
            release_window: AtomicU64::new(0),
            second_chance: AtomicBool::new(false),
            chance_spent: AtomicBool::new(false),
            chance_bytes: AtomicU64::new(0),
            resume_bytes: AtomicU64::new(0),
            ramp: AtomicU64::new(SLICE_BYTES),
            reports: AtomicBool::new(false),
            delivered: AtomicBool::new(false),
            resumed_at: AtomicU64::new(0),
        }
    }

    /// Sample the latch and drive the actuator on a transition.
    ///
    /// Computes [`should_hold`](UnifiedPressure::should_hold) from the
    /// pressure, then uses a `compare_exchange` on the edge flag so:
    ///
    /// - false->true (rising edge): `compare_exchange(false, true)`
    ///   succeeds exactly once -> call `pause()`.
    /// - true->false (falling edge): `compare_exchange(true, false)`
    ///   succeeds exactly once -> call `resume()`.
    /// - no change: `compare_exchange` fails -> no actuator call.
    ///
    /// A hold that reached the latch's
    /// [`max_hold`](UnifiedPressure::with_max_hold) opens a release window on
    /// every gate on the latch, whichever caller the latch itself admitted.
    /// The window resumes the source once and returns [`Admit::Yes`] until
    /// [`note_received`](Self::note_received) reports a receive that returned
    /// a record, 2 s pass, or a source whose hold doesn't expire reads above
    /// `resume_below`. A resumed source has to fetch before it returns
    /// anything, so the first receive after the resume is often empty. Once
    /// the window closes, the next evaluation pauses again if the latch
    /// re-armed.
    ///
    /// A pause can discard what the source has fetched, so a fetch that raises
    /// the pressure by itself would be discarded and fetched again for ever.
    /// A hold that arms within 10 s of a resume, or before the source has
    /// returned a record since, therefore gives it a second chance: one release
    /// window, 2 s from the hold, before the pause. Only a caller that reports
    /// with [`note_received`](Self::note_received) gets one.
    ///
    /// Returns [`Admit::Hold`] when held, [`Admit::Yes`] otherwise. Never
    /// touches the outbound side.
    ///
    /// # Single-evaluator contract
    ///
    /// `evaluate()` MUST be called from a SINGLE task (the one recv loop that
    /// owns this source). The edge `compare_exchange` and the actuator call are
    /// not one atomic step: two tasks racing across a pressure transition could
    /// interleave so the actuator (an async pause/resume on the consumer) runs
    /// out of order, stranding the source paused while the flag reads open. The
    /// in-tree wiring satisfies this -- each transport's recv loop calls
    /// `evaluate()` once per `recv`. Do NOT share one `InboundGate` across
    /// concurrent evaluators. Give each source its own gate.
    pub fn evaluate(&self) -> Admit {
        let hold = self.pressure.should_hold();
        let expired = self.pressure.expired_holds();
        let is_new = self.expired_seen.swap(expired, Ordering::AcqRel) != expired;
        if is_new && !self.pressure.is_kept() {
            self.open_window(false);
        } else if !hold {
            // The level released the latch, so a later hold must not inherit
            // the window, and gets its own when this one returned no record.
            if !self.delivered.load(Ordering::Acquire) {
                self.chance_spent.store(false, Ordering::Release);
            }
            self.close_window();
        } else if self.release_window.load(Ordering::Acquire) != 0 {
            let is_spent = self.in_second_chance() && self.slice_is_out_at_the_limit();
            if is_spent || self.pressure.is_kept() {
                self.close_window();
            }
        } else if self.earns_second_chance() {
            self.open_window(true);
        }
        if hold && !self.release_window_open() {
            // Rising edge: flip false -> true exactly once.
            if self
                .paused_edge
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.actuator.pause();
            }
            Admit::Hold
        } else {
            // Falling edge: flip true -> false exactly once.
            if self
                .paused_edge
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                self.delivered.store(false, Ordering::Release);
                self.resume_bytes.store(0, Ordering::Release);
                self.ramp.store(SLICE_BYTES, Ordering::Release);
                let now = self.pressure.now_nanos().saturating_add(1);
                self.resumed_at.store(now, Ordering::Release);
                // An expired hold's window is this resume's only one.
                let expired = self.release_window.load(Ordering::Acquire) != 0;
                self.chance_spent.store(expired, Ordering::Release);
                self.actuator.resume();
            }
            Admit::Yes
        }
    }

    /// Wait until the gate admits, evaluating every `poll`.
    ///
    /// Each pass is [`evaluate`](Self::evaluate) run by the calling task, so a
    /// hold that opens or closes drives the actuator once, as it does there. A
    /// `poll` under 1 ms waits 1 ms. A hold bounded by
    /// [`max_hold`](UnifiedPressure::with_max_hold) ends in this wait, because
    /// its window admits the evaluation that follows it.
    ///
    /// Dropping the future leaves the gate as the last evaluation set it. It
    /// follows the single-evaluator contract of `evaluate()`: await it from the
    /// task that owns the source, never beside a recv loop that also evaluates.
    pub async fn wait_admit(&self, poll: Duration) {
        let poll = poll.max(MIN_WAIT_POLL);
        while self.evaluate() == Admit::Hold {
            tokio::time::sleep(poll).await;
        }
    }

    /// Report how many records the receive after the last
    /// [`evaluate`](Self::evaluate) returned.
    ///
    /// A receive that returned a record closes the release window, so the next
    /// evaluation pauses again if the latch still holds. Call it from the task
    /// that calls `evaluate()`, once per receive, an empty one included. A
    /// caller that never reports keeps an expired hold's window open for 2 s.
    pub fn note_received(&self, records: usize) {
        if records > 0 {
            // Their size is unknown, so they count as a whole slice.
            self.resume_bytes.fetch_max(SLICE_BYTES, Ordering::AcqRel);
        }
        self.received(records);
    }

    fn received(&self, records: usize) {
        self.reports.store(true, Ordering::Release);
        if records > 0 {
            self.delivered.store(true, Ordering::Release);
            self.close_window();
        }
    }

    /// [`note_received`](Self::note_received) for a source that keeps to
    /// [`receive_cap`](Self::receive_cap). Its second chance stays open until
    /// the slices reach their total.
    #[cfg(feature = "transport-kafka")]
    pub(crate) fn note_received_bytes(&self, records: usize, bytes: u64) {
        let taken = bytes.saturating_add(records as u64 * RECORD_OVERHEAD_BYTES);
        self.resume_bytes.fetch_add(taken, Ordering::AcqRel);
        if records == 0 || !self.in_second_chance() {
            let ramp = self.ramp.load(Ordering::Acquire);
            // Only a receive the cap bounded shows the next can take more.
            if records > 0 && bytes >= ramp && self.release_window.load(Ordering::Acquire) == 0 {
                self.ramp.store(ramp.saturating_mul(2), Ordering::Release);
            }
            self.received(records);
            return;
        }
        self.delivered.store(true, Ordering::Release);
        let before = self.chance_bytes.fetch_add(taken, Ordering::AcqRel);
        if before.saturating_add(taken) >= SECOND_CHANCE_BYTES {
            self.close_window();
        }
    }

    /// The most payload bytes the receive after the last
    /// [`evaluate`](Self::evaluate) may take, `None` for the caller's own limit.
    ///
    /// Records can take many times their size once parsed, and a fetch can
    /// land during the receive, before any evaluation sees it. So receives
    /// start small after a start or a resume and double while they come back
    /// full. An expired hold's one receive keeps the caller's limit.
    #[cfg(feature = "transport-kafka")]
    pub(crate) fn receive_cap(&self) -> Option<u64> {
        if self.release_window.load(Ordering::Acquire) != 0 {
            return self.in_second_chance().then_some(SLICE_BYTES);
        }
        Some(self.ramp.load(Ordering::Acquire)).filter(|ramp| *ramp < RAMP_END_BYTES)
    }

    fn in_second_chance(&self) -> bool {
        self.release_window.load(Ordering::Acquire) != 0
            && self.second_chance.load(Ordering::Acquire)
    }

    /// Whether this resume has handed out a slice and the level is at its
    /// limit, where another could take the process past it.
    fn slice_is_out_at_the_limit(&self) -> bool {
        self.resume_bytes.load(Ordering::Acquire) >= SLICE_BYTES && self.pressure.level() >= 1.0
    }

    /// Whether a hold on a running source comes too soon after its resume to
    /// pause it without a second chance.
    fn earns_second_chance(&self) -> bool {
        if self.is_held()
            || !self.reports.load(Ordering::Acquire)
            || self.chance_spent.load(Ordering::Acquire)
            || self.release_window.load(Ordering::Acquire) != 0
            || self.pressure.is_kept()
        {
            return false;
        }
        if !self.delivered.load(Ordering::Acquire) {
            return true;
        }
        let resumed = self.resumed_at.load(Ordering::Acquire);
        resumed != 0
            && !self.slice_is_out_at_the_limit()
            && Duration::from_nanos(self.pressure.now_nanos().saturating_sub(resumed - 1))
                < SOON_AFTER_RESUME
    }

    fn open_window(&self, second_chance: bool) {
        let opened = self.pressure.now_nanos().saturating_add(1);
        self.second_chance.store(second_chance, Ordering::Release);
        self.chance_bytes.store(0, Ordering::Release);
        if second_chance {
            self.chance_spent.store(true, Ordering::Release);
            self.pressure.start_second_chance(RELEASE_WINDOW);
        }
        self.release_window.store(opened, Ordering::Release);
    }

    fn close_window(&self) {
        self.release_window.store(0, Ordering::Release);
    }

    /// Whether a release window is open, closing one that has run its 2 s.
    fn release_window_open(&self) -> bool {
        let opened = self.release_window.load(Ordering::Acquire);
        if opened == 0 {
            return false;
        }
        let open_for = self.pressure.now_nanos().saturating_sub(opened - 1);
        if Duration::from_nanos(open_for) < RELEASE_WINDOW {
            return true;
        }
        self.close_window();
        false
    }

    /// Whether the gate last drove the actuator to the held state.
    ///
    /// Reflects the edge flag, not a fresh pressure sample -- it is the
    /// state the actuator has been driven to by the most recent
    /// [`evaluate`](Self::evaluate).
    #[must_use]
    pub fn is_held(&self) -> bool {
        self.paused_edge.load(Ordering::Acquire)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::governor::source::{Hysteresis, Pressure, PressureSource};
    use std::sync::atomic::{AtomicU64, AtomicUsize};

    /// Scriptable pressure source: stores the
    /// reading as a bit-pattern `u64` so it stays `Sync` without `unsafe`
    /// or a lock.
    struct MockSource {
        value: AtomicU64,
        hard: bool,
    }

    impl MockSource {
        fn new(value: f64, hard: bool) -> Self {
            Self {
                value: AtomicU64::new(value.to_bits()),
                hard,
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
            self.hard
        }
    }

    /// Counting actuator: records exactly how many times each edge fired.
    struct CountingActuator {
        pause_calls: AtomicUsize,
        resume_calls: AtomicUsize,
    }

    impl CountingActuator {
        fn new() -> Self {
            Self {
                pause_calls: AtomicUsize::new(0),
                resume_calls: AtomicUsize::new(0),
            }
        }
        fn pauses(&self) -> usize {
            self.pause_calls.load(Ordering::Relaxed)
        }
        fn resumes(&self) -> usize {
            self.resume_calls.load(Ordering::Relaxed)
        }
    }

    impl GateActuator for CountingActuator {
        fn pause(&self) {
            self.pause_calls.fetch_add(1, Ordering::Relaxed);
        }
        fn resume(&self) {
            self.resume_calls.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// A `GateActuator` that forwards to a shared `Arc<CountingActuator>`
    /// so the test can both hand the gate an actuator AND inspect the
    /// counts afterwards (the gate takes a `Box`, consuming ownership).
    struct SharedActuator(Arc<CountingActuator>);

    impl GateActuator for SharedActuator {
        fn pause(&self) {
            self.0.pause();
        }
        fn resume(&self) {
            self.0.resume();
        }
    }

    fn governor_with(source: Arc<MockSource>) -> Arc<UnifiedPressure> {
        let hyst = Hysteresis::new(0.80, 0.65).expect("valid band");
        Arc::new(UnifiedPressure::new(
            vec![source as Arc<dyn PressureSource>],
            hyst,
        ))
    }

    /// THE adversarial proving test for the gate.
    ///
    /// Drives one gate through low->high->high->low->low->high and proves:
    ///   1. `pause()` fires EXACTLY ONCE per rising edge (not once per
    ///      `evaluate()` while latched);
    ///   2. `resume()` fires EXACTLY ONCE per falling edge;
    ///   3. `evaluate()` returns `Hold` while latched, `Yes` otherwise;
    ///   4. the latch re-arms cleanly (the second rising edge fires
    ///      `pause()` again -- no sticky state).
    #[test]
    fn gate_drives_actuator_exactly_once_per_edge() {
        let mem = Arc::new(MockSource::new(0.10, true));
        let pressure = governor_with(Arc::clone(&mem));
        let counter = Arc::new(CountingActuator::new());
        let gate = InboundGate::new(
            Arc::clone(&pressure),
            Box::new(SharedActuator(Arc::clone(&counter))),
        );

        // LOW: open, no actuator calls yet.
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert!(!gate.is_held());
        assert_eq!(counter.pauses(), 0);
        assert_eq!(counter.resumes(), 0);

        // RISING edge: 0.10 -> 0.90 (>= pause_above) -> pause() ONCE.
        mem.set(0.90);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert!(gate.is_held());
        assert_eq!(counter.pauses(), 1, "pause once on rising edge");
        assert_eq!(counter.resumes(), 0);

        // STILL HIGH: latched. Many evaluate()s, still Hold, NO extra
        // pause() -- this is the edge-dedup invariant.
        for _ in 0..5 {
            assert_eq!(gate.evaluate(), Admit::Hold);
        }
        assert_eq!(counter.pauses(), 1, "no re-pause while latched");
        assert_eq!(counter.resumes(), 0);

        // Inside the band (0.70 > resume_below 0.65): latch HOLDS, still
        // no extra calls.
        mem.set(0.70);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(counter.pauses(), 1, "band holds, no re-pause");
        assert_eq!(counter.resumes(), 0);

        // FALLING edge: 0.70 -> 0.50 (<= resume_below) -> resume() ONCE.
        mem.set(0.50);
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert!(!gate.is_held());
        assert_eq!(counter.pauses(), 1);
        assert_eq!(counter.resumes(), 1, "resume once on falling edge");

        // STILL LOW: open. Many evaluate()s, still Yes, NO extra resume().
        for _ in 0..5 {
            assert_eq!(gate.evaluate(), Admit::Yes);
        }
        assert_eq!(counter.pauses(), 1);
        assert_eq!(counter.resumes(), 1, "no re-resume while released");

        // SECOND RISING edge: re-arms cleanly -> pause() AGAIN (count 2).
        mem.set(0.95);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert!(gate.is_held());
        assert_eq!(counter.pauses(), 2, "latch re-arms, pause fires again");
        assert_eq!(counter.resumes(), 1);
    }

    const SECOND: u64 = 1_000_000_000;

    /// A latch with the default 30 s bound over one HARD source at `level`,
    /// timed on a clock the test moves.
    fn timed_governor(level: f64) -> (Arc<MockSource>, Arc<AtomicU64>, Arc<UnifiedPressure>) {
        let mem = Arc::new(MockSource::new(level, true));
        let now = Arc::new(AtomicU64::new(0));
        let pressure = UnifiedPressure::new(
            vec![Arc::clone(&mem) as Arc<dyn PressureSource>],
            Hysteresis::new(0.80, 0.65).expect("valid band"),
        )
        .with_manual_clock(Arc::clone(&now));
        (mem, now, Arc::new(pressure))
    }

    fn counting_gate(pressure: &Arc<UnifiedPressure>) -> (InboundGate, Arc<CountingActuator>) {
        let counter = Arc::new(CountingActuator::new());
        let gate = InboundGate::new(
            Arc::clone(pressure),
            Box::new(SharedActuator(Arc::clone(&counter))),
        );
        (gate, counter)
    }

    /// A paused source whose level never clears resumes once at max_hold and
    /// pauses again once a receive returns records. A level that settled in
    /// the band stays resumed.
    #[test]
    fn a_hold_past_max_hold_resumes_the_source_once() {
        let (mem, now, pressure) = timed_governor(0.85);
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(counter.pauses(), 1);

        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes, "one window at max_hold");
        assert_eq!(counter.resumes(), 1);
        gate.note_received(10);
        assert_eq!(gate.evaluate(), Admit::Hold, "0.85 re-arms");
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(counter.pauses(), 2, "one pause per re-arm");
        assert_eq!(counter.resumes(), 1);

        mem.set(0.70);
        now.store(60 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert_eq!(gate.evaluate(), Admit::Yes, "0.70 does not re-arm");
        assert_eq!(counter.resumes(), 2);
        assert_eq!(counter.pauses(), 2);
    }

    /// Two sources on one latch: the latch admits one caller when a hold
    /// expires, and each gate still resumes once for it.
    #[test]
    fn every_gate_on_the_latch_opens_once_per_expired_hold() {
        let (_mem, now, pressure) = timed_governor(0.85);
        let (first, first_count) = counting_gate(&pressure);
        let (second, second_count) = counting_gate(&pressure);
        assert_eq!(first.evaluate(), Admit::Hold);
        assert_eq!(second.evaluate(), Admit::Hold);

        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(first.evaluate(), Admit::Yes, "takes the latch's window");
        assert_eq!(second.evaluate(), Admit::Yes, "re-armed latch, same expiry");
        assert_eq!(
            first.evaluate(),
            Admit::Yes,
            "open until a receive returns records"
        );
        assert_eq!(first_count.resumes(), 1);
        assert_eq!(second_count.resumes(), 1);

        first.note_received(1);
        second.note_received(1);
        assert_eq!(first.evaluate(), Admit::Hold);
        assert_eq!(second.evaluate(), Admit::Hold);
        assert_eq!(first_count.pauses(), 2);
        assert_eq!(second_count.pauses(), 2);
        assert_eq!(first_count.resumes(), 1, "one resume per expired hold");
        assert_eq!(second_count.resumes(), 1, "one resume per expired hold");
    }

    /// A pull source behind the gate whose first poll after a resume returns
    /// nothing, as a consumer that has to fetch again does.
    struct RefetchingSource {
        paused: AtomicBool,
        refetching: AtomicBool,
        batch: usize,
    }

    impl RefetchingSource {
        fn poll(&self) -> usize {
            if self.paused.load(Ordering::Relaxed) || self.refetching.swap(false, Ordering::Relaxed)
            {
                return 0;
            }
            self.batch
        }
    }

    struct SourceActuator(Arc<RefetchingSource>);

    impl GateActuator for SourceActuator {
        fn pause(&self) {
            self.0.paused.store(true, Ordering::Relaxed);
        }
        fn resume(&self) {
            self.0.paused.store(false, Ordering::Relaxed);
            self.0.refetching.store(true, Ordering::Relaxed);
        }
    }

    /// A gate over a source that refetches after a resume, and one receive in
    /// the order a transport's recv runs it: evaluate, poll, report.
    fn refetching_gate(pressure: &Arc<UnifiedPressure>) -> impl Fn() -> usize {
        let source = Arc::new(RefetchingSource {
            paused: AtomicBool::new(false),
            refetching: AtomicBool::new(false),
            batch: 500,
        });
        let gate = InboundGate::new(
            Arc::clone(pressure),
            Box::new(SourceActuator(Arc::clone(&source))),
        );
        move || {
            let _ = gate.evaluate();
            let records = source.poll();
            gate.note_received(records);
            records
        }
    }

    /// An expired hold admits the batch after the resume even though the first
    /// poll after it returns nothing. With a window of one evaluation the
    /// second receive paused the source again and the hold admitted nothing.
    #[test]
    fn an_expired_hold_admits_a_batch_through_an_empty_first_poll() {
        let (_mem, now, pressure) = timed_governor(0.85);
        let recv = refetching_gate(&pressure);
        assert_eq!(recv(), 0, "paused");

        now.store(30 * SECOND, Ordering::Relaxed);
        let admitted: usize = (0..5).map(|_| recv()).sum();
        assert_eq!(
            admitted, 500,
            "one batch through the window, then paused again"
        );

        now.store(59 * SECOND, Ordering::Relaxed);
        assert_eq!(recv(), 0, "held until the next max_hold");
        now.store(60 * SECOND, Ordering::Relaxed);
        let admitted: usize = (0..5).map(|_| recv()).sum();
        assert_eq!(admitted, 500, "one batch per expired hold");
    }

    /// A window no receive fills closes after 2 s, and the source pauses again.
    #[test]
    fn a_release_window_closes_after_2_s_without_records() {
        let (_mem, now, pressure) = timed_governor(0.85);
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Hold);

        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes);
        gate.note_received(0);
        now.store(31 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes, "1 s into the window");
        now.store(32 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "2 s bound");
        assert_eq!(counter.pauses(), 2);
        assert_eq!(counter.resumes(), 1);
    }

    /// A window ends when the level releases the latch: a hold that arms after
    /// it pauses at once.
    #[test]
    fn a_hold_armed_after_the_level_released_gets_no_window() {
        let (mem, now, pressure) = timed_governor(0.85);
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Hold);

        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes);
        mem.set(0.50);
        assert_eq!(gate.evaluate(), Admit::Yes, "released by the level");
        mem.set(0.90);
        now.store(31 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "a new hold, no window");
        assert_eq!(counter.pauses(), 2);
        assert_eq!(counter.resumes(), 1);
    }

    /// An expired hold's window that closes with nothing received leaves the
    /// next hold its second chance, and one that returned a record doesn't.
    #[test]
    fn a_window_that_returned_nothing_leaves_the_second_chance() {
        for (records, want) in [(0, Admit::Yes), (1, Admit::Hold)] {
            let (mem, now, pressure) = timed_governor(0.85);
            let (gate, _counter) = counting_gate(&pressure);
            assert_eq!(gate.evaluate(), Admit::Hold);
            mem.set(0.70);
            now.store(30 * SECOND, Ordering::Relaxed);
            assert_eq!(gate.evaluate(), Admit::Yes, "expired");
            gate.note_received(records);
            assert_eq!(gate.evaluate(), Admit::Yes, "under pause_above");
            gate.note_received(0);
            mem.set(0.90);
            assert_eq!(gate.evaluate(), want, "{records} records from the window");
        }
    }

    /// Records reported without their size may be a whole slice, so at the
    /// limit they end the second chance.
    #[test]
    fn records_of_unknown_size_count_as_a_slice() {
        for (level, want) in [(0.99, Admit::Yes), (1.0, Admit::Hold)] {
            let (mem, _now, pressure) = timed_governor(0.90);
            let (gate, _counter) = counting_gate(&pressure);
            assert_eq!(gate.evaluate(), Admit::Hold);
            mem.set(0.50);
            assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
            gate.note_received(1);
            mem.set(level);
            assert_eq!(gate.evaluate(), want, "level {level}");
        }
    }

    /// A source whose fetch raises the pressure by itself, and whose pause
    /// discards the fetch, still hands a batch over in each cycle.
    #[test]
    fn a_fetch_that_raises_the_pressure_by_itself_is_received() {
        let (mem, _now, pressure) = timed_governor(0.50);
        let (gate, counter) = counting_gate(&pressure);
        let mut admitted = 0;
        for _ in 0..5 {
            // The fetch is in flight, then it lands and arms the latch.
            assert_eq!(gate.evaluate(), Admit::Yes);
            gate.note_received(0);
            mem.set(0.90);
            if gate.evaluate() == Admit::Yes {
                admitted += 1;
                gate.note_received(10);
            }
            assert_eq!(gate.evaluate(), Admit::Hold, "one receive, then the pause");
            gate.note_received(0);
            mem.set(0.50);
        }
        assert_eq!(admitted, 5);
        assert_eq!(counter.pauses(), 5);
    }

    /// A source with nothing returned since its resume gets 2 s from the hold,
    /// once.
    #[test]
    fn a_second_chance_lasts_2_s_from_the_hold() {
        let (mem, now, pressure) = timed_governor(0.50);
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Yes);
        gate.note_received(5);
        mem.set(0.90);
        assert_eq!(gate.evaluate(), Admit::Hold, "delivering, never resumed");

        mem.set(0.50);
        assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
        now.store(20 * SECOND, Ordering::Relaxed);
        mem.set(0.90);
        assert_eq!(gate.evaluate(), Admit::Yes, "counted from the hold");
        gate.note_received(0);
        now.store(21 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes);
        now.store(22 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "2 s bound");
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert_eq!(counter.pauses(), 2);
        assert_eq!(counter.resumes(), 1);
    }

    /// A source whose hold doesn't expire gets its pause at once, and ends a
    /// second chance or an expired hold's window that another source's hold
    /// opened.
    #[test]
    fn a_hold_that_does_not_expire_gives_no_second_chance() {
        use crate::governor::AckHeldSource;

        let mem = Arc::new(MockSource::new(0.10, true));
        let held = Arc::new(AtomicU64::new(0));
        let uploads = AckHeldSource::new(Arc::clone(&held), 100).without_expiry();
        let now = Arc::new(AtomicU64::new(0));
        let pressure = UnifiedPressure::new(
            vec![
                Arc::clone(&mem) as Arc<dyn PressureSource>,
                Arc::new(uploads),
            ],
            Hysteresis::new(0.80, 0.65).expect("valid band"),
        );
        let pressure = Arc::new(pressure.with_manual_clock(Arc::clone(&now)));
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Yes);
        gate.note_received(0);
        held.store(100, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "no second chance");

        held.store(0, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
        gate.note_received(0);
        mem.set(0.90);
        assert_eq!(gate.evaluate(), Admit::Yes, "a second chance");
        held.store(100, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "ended");
        assert_eq!(counter.pauses(), 2);

        held.store(0, Ordering::Relaxed);
        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes, "expired");
        gate.note_received(0);
        assert_eq!(gate.evaluate(), Admit::Yes, "its window is open");
        held.store(100, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Hold, "ended");
        assert_eq!(counter.pauses(), 3);
    }

    /// A busy partition returns records before a large fetch of another lands,
    /// so a hold soon after the resume gets a second chance all the same.
    #[test]
    fn a_hold_soon_after_a_resume_gets_a_second_chance_after_records() {
        for (since_resume, want) in [(1, Admit::Yes), (9, Admit::Yes), (10, Admit::Hold)] {
            let (mem, now, pressure) = timed_governor(0.90);
            let (gate, _counter) = counting_gate(&pressure);
            assert_eq!(gate.evaluate(), Admit::Hold);
            gate.note_received(0);
            mem.set(0.50);
            assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
            gate.note_received(3);
            now.store(since_resume * SECOND, Ordering::Relaxed);
            mem.set(0.90);
            assert_eq!(gate.evaluate(), want, "{since_resume} s after the resume");
            gate.note_received(3);
            assert_eq!(gate.evaluate(), Admit::Hold, "one chance a resume");
        }
    }

    /// A second chance hands out slices until they reach its total, whatever
    /// the records hold, and an expired hold keeps the caller's own limit.
    #[cfg(feature = "transport-kafka")]
    #[test]
    fn a_second_chance_is_handed_out_in_slices_up_to_its_total() {
        for (records, bytes, receives) in [
            (3, SLICE_BYTES, 4),
            (1, 40 << 20, 1),
            // No payload: 16 MiB at 256 bytes a record.
            (16_384, 0, 4),
        ] {
            let (mem, _now, pressure) = timed_governor(0.90);
            let (gate, _counter) = counting_gate(&pressure);
            assert_eq!(gate.evaluate(), Admit::Hold);
            gate.note_received_bytes(0, 0);
            for _ in 0..2 {
                mem.set(0.50);
                assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
                mem.set(0.90);
                let mut admitted = 0;
                while gate.evaluate() == Admit::Yes {
                    assert_eq!(gate.receive_cap(), Some(SLICE_BYTES));
                    assert!(pressure.in_second_chance());
                    gate.note_received_bytes(0, 0);
                    gate.note_received_bytes(records, bytes);
                    admitted += 1;
                }
                assert_eq!(admitted, receives, "{records} records of {bytes} bytes");
            }
        }

        let (_mem, now, pressure) = timed_governor(0.85);
        let (gate, _counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Hold);
        now.store(30 * SECOND, Ordering::Relaxed);
        assert_eq!(gate.evaluate(), Admit::Yes, "expired");
        assert_eq!(gate.receive_cap(), None);
        gate.note_received_bytes(1, 1);
        assert_eq!(
            gate.evaluate(),
            Admit::Hold,
            "one receive, no second chance"
        );
    }

    /// Receives start small and double while they come back full, so a small
    /// one leaves the cap for the large fetch that may follow it.
    #[cfg(feature = "transport-kafka")]
    #[test]
    fn receives_start_small_after_a_start_and_a_resume() {
        let (mem, _now, pressure) = timed_governor(0.50);
        let (gate, _counter) = counting_gate(&pressure);
        for _ in 0..2 {
            assert_eq!(gate.evaluate(), Admit::Yes);
            assert_eq!(gate.receive_cap(), Some(SLICE_BYTES));
            gate.note_received_bytes(0, 0);
            gate.note_received_bytes(5, 1_000);
            assert_eq!(
                gate.receive_cap(),
                Some(SLICE_BYTES),
                "not bounded by the cap"
            );
            let mut full = 0;
            while let Some(cap) = gate.receive_cap() {
                gate.note_received_bytes(5, cap);
                full += 1;
            }
            assert_eq!(full, 8, "4 MiB doubled to 1 GiB");

            mem.set(0.90);
            while gate.evaluate() == Admit::Yes {
                gate.note_received_bytes(1, SLICE_BYTES);
            }
            mem.set(0.50);
        }
    }

    /// At the limit a resume hands out one slice. A smaller receive, from a
    /// busy partition say, leaves it for the fetch that raised the level.
    #[cfg(feature = "transport-kafka")]
    #[test]
    fn one_slice_goes_out_when_the_level_is_at_its_limit() {
        for (level, before_hold, slices) in [
            (0.99, 0, 4),
            (1.0, 0, 1),
            (1.0, 1_000, 1),
            (1.0, SLICE_BYTES, 0),
        ] {
            let (mem, _now, pressure) = timed_governor(0.90);
            let (gate, _counter) = counting_gate(&pressure);
            assert_eq!(gate.evaluate(), Admit::Hold);
            gate.note_received_bytes(0, 0);
            mem.set(0.50);
            assert_eq!(gate.evaluate(), Admit::Yes, "resumed");
            gate.note_received_bytes(usize::from(before_hold > 0), before_hold);
            mem.set(level);
            let mut handed_out = 0;
            while gate.evaluate() == Admit::Yes {
                gate.note_received_bytes(1, SLICE_BYTES);
                handed_out += 1;
            }
            assert_eq!(
                handed_out, slices,
                "level {level}, {before_hold} bytes before"
            );
        }
    }

    #[test]
    fn noop_actuator_gate_still_tracks_held_state() {
        let mem = Arc::new(MockSource::new(0.10, true));
        let pressure = governor_with(Arc::clone(&mem));
        let gate = InboundGate::new(Arc::clone(&pressure), Box::new(NoopActuator));

        assert_eq!(gate.evaluate(), Admit::Yes);
        assert!(!gate.is_held());

        mem.set(0.90);
        assert_eq!(gate.evaluate(), Admit::Hold);
        assert!(gate.is_held());

        mem.set(0.10);
        assert_eq!(gate.evaluate(), Admit::Yes);
        assert!(!gate.is_held());
    }

    /// A paused gate is a not-ready component, a released or dropped one is not.
    #[cfg(feature = "health")]
    #[test]
    fn a_paused_gate_reports_unhealthy_until_it_resumes_or_drops() {
        use crate::health::{HealthRegistry, HealthStatus};

        let component = "self_regulation:readiness-probe";
        let status = || {
            HealthRegistry::components()
                .into_iter()
                .find(|(name, _)| name == component)
                .map(|(_, status)| status)
        };
        let mem = Arc::new(MockSource::new(0.10, true));
        let gate = InboundGate::new(
            governor_with(Arc::clone(&mem)),
            Box::new(ObservingActuator::new(
                "readiness-probe",
                Box::new(NoopActuator),
            )),
        );

        let cases = [
            (
                "open before any pressure",
                0.10,
                Admit::Yes,
                HealthStatus::Healthy,
            ),
            (
                "paused under pressure",
                0.90,
                Admit::Hold,
                HealthStatus::Unhealthy,
            ),
            (
                "still held inside the band",
                0.70,
                Admit::Hold,
                HealthStatus::Unhealthy,
            ),
            ("resumed", 0.50, Admit::Yes, HealthStatus::Healthy),
            ("paused again", 0.90, Admit::Hold, HealthStatus::Unhealthy),
        ];
        for (name, level, admit, want) in cases {
            mem.set(level);
            assert_eq!(gate.evaluate(), admit, "{name}");
            assert_eq!(status(), Some(want), "{name}");
        }

        drop(gate);
        assert_eq!(
            status(),
            None,
            "a dropped gate must not hold readiness red for the life of the process"
        );
    }

    /// A rebuilt actuator replaces its health component instead of adding a second.
    #[cfg(feature = "health")]
    #[test]
    fn rebuilding_an_actuator_keeps_one_health_component() {
        use crate::health::HealthRegistry;

        let component = "self_regulation:rebuild-probe";
        let count = || {
            HealthRegistry::components()
                .iter()
                .filter(|(name, _)| name == component)
                .count()
        };
        let mut actuator = ObservingActuator::new("rebuild-probe", Box::new(NoopActuator));
        assert_eq!(count(), 1);

        for rebuild in 1..=5 {
            // The replacement registers before the old actuator drops, as a rebuild does.
            actuator = ObservingActuator::new("rebuild-probe", Box::new(NoopActuator));
            assert_eq!(count(), 1, "rebuild {rebuild} left a component behind");
        }

        drop(actuator);
        assert_eq!(count(), 0);
    }

    /// `wait_admit` returns on the poll after the hold ends, however it ends,
    /// and the actuator sees one pause and one resume across all the polls.
    #[tokio::test(start_paused = true)]
    async fn wait_admit_returns_once_the_hold_ends() {
        // (name, level the hold ends at, clock the hold ends at, held for)
        let cases = [
            ("the level falls", 0.50, 0, Duration::from_millis(500)),
            (
                "max_hold ends it",
                0.85,
                30 * SECOND,
                Duration::from_millis(500),
            ),
            ("an open gate", 0.50, 0, Duration::ZERO),
        ];
        for (name, level, clock, held_for) in cases {
            let (mem, now, pressure) = timed_governor(if held_for.is_zero() { 0.10 } else { 0.85 });
            let (gate, counter) = counting_gate(&pressure);
            let start = tokio::time::Instant::now();
            let release = async {
                tokio::time::sleep(held_for.saturating_sub(Duration::from_millis(50))).await;
                mem.set(level);
                now.store(clock, Ordering::Relaxed);
            };
            let ((), ()) = tokio::join!(gate.wait_admit(Duration::from_millis(100)), release);

            assert_eq!(start.elapsed(), held_for, "{name}: waited");
            assert_eq!(counter.pauses(), usize::from(!held_for.is_zero()), "{name}");
            assert_eq!(
                counter.resumes(),
                usize::from(!held_for.is_zero()),
                "{name}"
            );
        }
    }

    /// A dropped wait leaves the gate held, with the actuator paused once.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_wait_leaves_the_gate_held() {
        let (_mem, _now, pressure) = timed_governor(0.85);
        let (gate, counter) = counting_gate(&pressure);

        let waited = tokio::time::timeout(
            Duration::from_secs(1),
            gate.wait_admit(Duration::from_millis(100)),
        )
        .await;

        assert!(waited.is_err(), "still held after 1 s");
        assert!(gate.is_held());
        assert_eq!(counter.pauses(), 1, "10 polls, one pause");
        assert_eq!(counter.resumes(), 0);
    }

    /// A band change reaches the actuator only through the gate's own `evaluate`.
    #[test]
    fn a_band_change_drives_the_actuator_only_through_evaluate() {
        let mem = Arc::new(MockSource::new(0.85, true));
        let pressure = governor_with(Arc::clone(&mem));
        let (gate, counter) = counting_gate(&pressure);
        assert_eq!(gate.evaluate(), Admit::Hold);

        mem.set(0.70);
        pressure
            .set_band(Hysteresis::new(0.90, 0.75).expect("valid band"))
            .unwrap();
        assert_eq!(counter.resumes(), 0, "set_band calls no actuator");
        assert!(gate.is_held());

        assert_eq!(gate.evaluate(), Admit::Yes);
        assert_eq!(counter.resumes(), 1);
        assert_eq!(counter.pauses(), 1);
    }

    /// A label built at run time outlives its `String` and reaches the gauge.
    #[cfg(feature = "metrics")]
    #[test]
    fn an_owned_label_names_the_metric_series() {
        let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
        let handle = recorder.handle();
        let _local = ::metrics::set_default_local_recorder(&recorder);

        let actuator = {
            let label = format!("kafka-{}", 2);
            ObservingActuator::new(label, Box::new(NoopActuator))
        };
        actuator.pause();

        let rendered = handle.render();
        assert!(
            rendered.contains("self_regulation_inbound_paused{source=\"kafka-2\"} 1"),
            "{rendered}"
        );
        assert!(rendered.contains("self_regulation_inbound_pauses_total{source=\"kafka-2\"} 1"));
        actuator.resume();
        assert!(
            handle
                .render()
                .contains("self_regulation_inbound_paused{source=\"kafka-2\"} 0")
        );
    }

    /// A label built at run time names the health component.
    #[cfg(feature = "health")]
    #[test]
    fn an_owned_label_names_the_health_component() {
        use crate::health::HealthRegistry;

        let actuator = ObservingActuator::new(format!("owned-{}", "probe"), Box::new(NoopActuator));
        assert!(
            HealthRegistry::components()
                .iter()
                .any(|(name, _)| name == "self_regulation:owned-probe")
        );
        drop(actuator);
    }
}
