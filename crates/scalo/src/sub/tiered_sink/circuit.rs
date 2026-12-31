// Project:   scalo
// File:      crates/scalo/src/sub/tiered_sink/circuit.rs
// Purpose:   Circuit breaker for sink health tracking
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Circuit breaker for sink health tracking.
//!
//! ## One mutable cell, no split state
//!
//! All mutable breaker state (phase, consecutive-failure count, last-failure
//! time, half-open probe permit) lives behind a single [`std::sync::Mutex`].
//! An earlier design split the phase (`RwLock<CircuitState>`) from the failure
//! counter (`AtomicU32`): the count and the phase could be observed/updated
//! out of step, so two racing failures could each drive their own transition
//! (double-transition), and the count could disagree with the phase. Folding
//! everything into one lock makes every transition a single atomic
//! check-and-set. The critical sections are tiny and hold NO `.await`, so the
//! lock never crosses a suspension point (`await_holding_lock` is denied
//! crate-wide).
//!
//! A separate lock-free [`AtomicU8`] mirror of the phase and an [`AtomicU32`]
//! mirror of the failure count are published (under the lock). The health-check
//! closure reads the phase from the mirror, and a closed breaker with no
//! failures admits a request and takes a success without touching the lock.
//!
//! ## Single half-open probe
//!
//! When the reset timeout elapses the breaker admits exactly ONE probe via
//! [`allow_request`](CircuitBreaker::allow_request): the first caller takes the
//! probe permit (Open -> HalfOpen) and proceeds. Concurrent callers are
//! refused until the probe resolves (success -> Closed, failure -> Open). This
//! stops a recovery thundering-herd from hammering a still-fragile downstream.
//! A probe that never reports, because its caller's future was dropped or its
//! outcome recorded neither, is lost once the reset timeout has passed since it
//! was admitted, and the next caller probes again. The sink's own send and
//! drain paths hold an `Admission` across the call, which gives the probe back
//! the moment it is dropped with no outcome recorded.
//! [`state`](CircuitBreaker::state) / [`is_open`](CircuitBreaker::is_open) are
//! side-effect-free observers (they report the *effective* phase for gauges and
//! tests) and never take the probe permit -- only `allow_request` does.

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU8, AtomicU32, Ordering};
use std::time::Duration;

use tokio::time::Instant;

/// Circuit breaker state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitState {
    /// Circuit is closed - requests flow through normally.
    Closed,
    /// Circuit is open - requests are rejected, sink is known unhealthy.
    Open,
    /// Circuit is half-open - one probe request allowed to test recovery.
    HalfOpen,
}

impl CircuitState {
    /// Health-mirror code: 0 = Closed, 1 = Open, 2 = HalfOpen.
    fn code(self) -> u8 {
        match self {
            Self::Closed => 0,
            Self::Open => 1,
            Self::HalfOpen => 2,
        }
    }
}

/// What a gate decision let through.
enum Gate {
    Refused,
    Closed,
    /// The caller holds the half-open probe, admitted at this instant.
    Probe(Instant),
}

/// A request the breaker let through. Dropping it with no outcome recorded
/// (the send was cancelled, or ended in neither success nor failure) gives a
/// half-open probe back, so the next caller probes at once.
pub(crate) struct Admission<'a> {
    breaker: &'a CircuitBreaker,
    probe: Option<Instant>,
}

impl Drop for Admission<'_> {
    fn drop(&mut self) {
        if let Some(admitted) = self.probe {
            let mut inner = self.breaker.lock();
            if inner.state == CircuitState::HalfOpen && inner.probe_admitted == Some(admitted) {
                inner.probe_admitted = None;
            }
        }
    }
}

/// All mutable breaker state, guarded as one unit.
#[derive(Debug)]
struct Inner {
    state: CircuitState,
    consecutive_failures: u32,
    /// On the runtime's clock, so a paused test clock drives the reset timeout.
    last_failure: Option<Instant>,
    /// HalfOpen only: when the outstanding probe was admitted.
    probe_admitted: Option<Instant>,
    /// When the sink asked to be sent records again.
    named_until: Option<Instant>,
}

/// The longest a sink that names a wait holds the drain.
const MAX_NAMED_WAIT: Duration = Duration::from_secs(30);

/// Circuit breaker for protecting against unhealthy sinks.
///
/// Tracks consecutive failures and opens when a threshold is reached. After
/// the reset timeout it admits a single probe to test recovery.
pub struct CircuitBreaker {
    /// Removes this component from the health registry when it drops.
    #[cfg(feature = "health")]
    _health_registration: crate::health::HealthRegistration,
    inner: Mutex<Inner>,
    failure_threshold: u32,
    reset_timeout: Duration,
    /// Lock-free mirror of `inner.state` for the sync health-check closure and
    /// the closed fast path.
    health_state: Arc<AtomicU8>,
    /// Lock-free mirror of `inner.consecutive_failures`.
    failure_count: AtomicU32,
}

impl CircuitBreaker {
    /// Create a new circuit breaker.
    ///
    /// - `failure_threshold`: Number of consecutive failures before opening
    /// - `reset_timeout`: Time to wait before admitting a recovery probe
    #[must_use]
    pub fn new(failure_threshold: u32, reset_timeout: Duration) -> Self {
        let health_state = Arc::new(AtomicU8::new(CircuitState::Closed.code()));

        #[cfg(feature = "health")]
        let health_registration = {
            let hs = Arc::clone(&health_state);
            crate::health::HealthRegistry::register_scoped("circuit_breaker", move || {
                match hs.load(Ordering::Acquire) {
                    0 => crate::health::HealthStatus::Healthy,   // Closed
                    2 => crate::health::HealthStatus::Degraded,  // HalfOpen
                    _ => crate::health::HealthStatus::Unhealthy, // Open
                }
            })
        };

        Self {
            #[cfg(feature = "health")]
            _health_registration: health_registration,
            inner: Mutex::new(Inner {
                state: CircuitState::Closed,
                consecutive_failures: 0,
                last_failure: None,
                probe_admitted: None,
                named_until: None,
            }),
            failure_threshold,
            reset_timeout,
            health_state,
            failure_count: AtomicU32::new(0),
        }
    }

    /// Note the wait a sink answered `RetryAfter` with. It holds the drain, not
    /// the sends [`admit`](Self::admit) lets through.
    pub(crate) fn note_named_wait(&self, wait: Duration) {
        let until = Instant::now() + wait.min(MAX_NAMED_WAIT);
        let mut inner = self.lock();
        inner.named_until = inner.named_until.max(Some(until));
    }

    /// What is left of the wait the sink named.
    pub(crate) fn named_wait_left(&self) -> Duration {
        self.lock().named_until.map_or(Duration::ZERO, |until| {
            until.saturating_duration_since(Instant::now())
        })
    }

    /// Lock the inner cell, tolerating poison (breaker state is just counters;
    /// a panic elsewhere must not stop the data plane).
    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Set the phase and publish it to the lock-free health mirror. Must be
    /// called while holding the lock so the mirror never races ahead of the
    /// authoritative phase.
    fn set_state(&self, inner: &mut Inner, new: CircuitState) {
        inner.state = new;
        self.health_state.store(new.code(), Ordering::Release);
    }

    /// Whether the reset timeout has elapsed since `since`, or there is no `since`.
    fn reset_elapsed(&self, since: Option<Instant>) -> bool {
        since.is_none_or(|at| at.elapsed() >= self.reset_timeout)
    }

    /// Gate a request through the breaker, claiming the half-open probe permit
    /// when appropriate. This is the ONLY method that transitions Open ->
    /// HalfOpen, and it admits one probe at a time: another only once the
    /// reset timeout has passed with no outcome recorded for the last.
    ///
    /// Returns `true` if the caller may proceed to the sink.
    pub async fn allow_request(&self) -> bool {
        !matches!(self.gate(), Gate::Refused)
    }

    /// [`allow_request`](Self::allow_request) for a caller that sends next: the
    /// returned `Admission` gives back a claimed probe if it is dropped with no
    /// outcome recorded.
    pub(crate) fn admit(&self) -> Option<Admission<'_>> {
        match self.gate() {
            Gate::Refused => None,
            Gate::Closed => Some(Admission {
                breaker: self,
                probe: None,
            }),
            Gate::Probe(admitted) => Some(Admission {
                breaker: self,
                probe: Some(admitted),
            }),
        }
    }

    fn gate(&self) -> Gate {
        if self.health_state.load(Ordering::Acquire) == CircuitState::Closed.code() {
            return Gate::Closed;
        }
        let mut inner = self.lock();
        let since = match inner.state {
            CircuitState::Closed => return Gate::Closed,
            CircuitState::Open => inner.last_failure,
            CircuitState::HalfOpen => inner.probe_admitted,
        };
        if !self.reset_elapsed(since) {
            return Gate::Refused;
        }
        // First caller past the timeout claims the sole probe.
        let admitted = Instant::now();
        self.set_state(&mut inner, CircuitState::HalfOpen);
        inner.probe_admitted = Some(admitted);
        Gate::Probe(admitted)
    }

    /// Get the current *effective* circuit state (side-effect-free).
    ///
    /// Reports `HalfOpen` once an Open breaker's reset timeout has elapsed, for
    /// gauges and tests, but does NOT perform the transition or take the probe
    /// permit -- only [`allow_request`](Self::allow_request) does.
    pub async fn state(&self) -> CircuitState {
        let inner = self.lock();
        if inner.state == CircuitState::Open && self.reset_elapsed(inner.last_failure) {
            CircuitState::HalfOpen
        } else {
            inner.state
        }
    }

    /// Check if requests should be allowed through (effective state is Closed).
    pub async fn is_closed(&self) -> bool {
        self.state().await == CircuitState::Closed
    }

    /// Check if circuit is open (effective state is Open -- timeout not elapsed).
    pub async fn is_open(&self) -> bool {
        self.state().await == CircuitState::Open
    }

    /// Record a successful request: clears failures and a named wait, and closes
    /// the circuit.
    pub async fn record_success(&self) {
        if self.health_state.load(Ordering::Acquire) == CircuitState::Closed.code()
            && self.failure_count.load(Ordering::Acquire) == 0
        {
            // A named wait counts as a failure too, so there is none to clear.
            return;
        }
        let mut inner = self.lock();
        inner.named_until = None;
        inner.consecutive_failures = 0;
        self.failure_count.store(0, Ordering::Release);
        self.set_state(&mut inner, CircuitState::Closed);
    }

    /// Record a failed request. Opens the circuit once consecutive failures
    /// reach the threshold. A failure while half-open re-opens immediately
    /// (the count is not reset until a success, so it is still >= threshold).
    pub async fn record_failure(&self) {
        let mut inner = self.lock();
        inner.consecutive_failures = inner.consecutive_failures.saturating_add(1);
        self.failure_count
            .store(inner.consecutive_failures, Ordering::Release);
        inner.last_failure = Some(Instant::now());

        if inner.consecutive_failures >= self.failure_threshold {
            self.set_state(&mut inner, CircuitState::Open);
        }
    }

    /// Get the number of consecutive failures.
    #[must_use]
    pub fn consecutive_failures(&self) -> u32 {
        self.failure_count.load(Ordering::Acquire)
    }

    /// Reset the circuit breaker to closed state.
    pub async fn reset(&self) {
        let mut inner = self.lock();
        inner.consecutive_failures = 0;
        self.failure_count.store(0, Ordering::Release);
        inner.last_failure = None;
        inner.named_until = None;
        self.set_state(&mut inner, CircuitState::Closed);
    }
}

impl std::fmt::Debug for CircuitBreaker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CircuitBreaker")
            .field("failure_threshold", &self.failure_threshold)
            .field("reset_timeout", &self.reset_timeout)
            .field("consecutive_failures", &self.consecutive_failures())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Without the cap, a sink that names an hour would hold the spool for one.
    #[tokio::test(start_paused = true)]
    async fn a_named_wait_is_capped_and_never_shortened() {
        let circuit = CircuitBreaker::new(5, Duration::from_secs(1));
        assert_eq!(circuit.named_wait_left(), Duration::ZERO);
        circuit.note_named_wait(Duration::from_secs(3600));
        assert_eq!(circuit.named_wait_left(), MAX_NAMED_WAIT);
        circuit.note_named_wait(Duration::from_secs(1));
        assert_eq!(circuit.named_wait_left(), MAX_NAMED_WAIT);
        tokio::time::advance(MAX_NAMED_WAIT).await;
        assert_eq!(circuit.named_wait_left(), Duration::ZERO);
    }

    /// One busy replica behind a load balancer would hold the drain for good.
    #[tokio::test(start_paused = true)]
    async fn a_success_or_a_reset_ends_a_named_wait() {
        let circuit = CircuitBreaker::new(5, Duration::from_secs(1));
        for is_reset in [false, true] {
            circuit.note_named_wait(Duration::from_secs(20));
            circuit.record_failure().await;
            assert_eq!(circuit.named_wait_left(), Duration::from_secs(20));
            if is_reset {
                circuit.reset().await;
            } else {
                circuit.record_success().await;
            }
            assert_eq!(circuit.named_wait_left(), Duration::ZERO, "{is_reset}");
        }
    }

    #[tokio::test]
    async fn test_initial_state_is_closed() {
        let cb = CircuitBreaker::new(3, Duration::from_secs(30));
        assert_eq!(cb.state().await, CircuitState::Closed);
        assert!(cb.is_closed().await);
    }

    #[tokio::test]
    async fn test_opens_after_threshold() {
        let cb = CircuitBreaker::new(3, Duration::from_secs(30));

        cb.record_failure().await;
        assert!(cb.is_closed().await);

        cb.record_failure().await;
        assert!(cb.is_closed().await);

        cb.record_failure().await;
        assert!(cb.is_open().await);
        assert_eq!(cb.consecutive_failures(), 3);
    }

    #[tokio::test]
    async fn test_success_resets_failures() {
        let cb = CircuitBreaker::new(3, Duration::from_secs(30));

        cb.record_failure().await;
        cb.record_failure().await;
        assert_eq!(cb.consecutive_failures(), 2);

        cb.record_success().await;
        assert_eq!(cb.consecutive_failures(), 0);
        assert!(cb.is_closed().await);
    }

    #[tokio::test]
    async fn test_half_open_after_timeout() {
        let cb = CircuitBreaker::new(1, Duration::from_millis(50));

        cb.record_failure().await;
        assert!(cb.is_open().await);

        // Wait for reset timeout
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(cb.state().await, CircuitState::HalfOpen);
    }

    #[tokio::test]
    async fn test_half_open_success_closes() {
        let cb = CircuitBreaker::new(1, Duration::from_millis(10));

        cb.record_failure().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert_eq!(cb.state().await, CircuitState::HalfOpen);

        cb.record_success().await;
        assert!(cb.is_closed().await);
    }

    #[tokio::test]
    async fn test_half_open_failure_reopens() {
        let cb = CircuitBreaker::new(1, Duration::from_millis(10));

        cb.record_failure().await;
        tokio::time::sleep(Duration::from_millis(20)).await;

        assert_eq!(cb.state().await, CircuitState::HalfOpen);

        cb.record_failure().await;
        assert!(cb.is_open().await);
    }

    #[tokio::test]
    async fn test_reset() {
        let cb = CircuitBreaker::new(1, Duration::from_secs(30));

        cb.record_failure().await;
        assert!(cb.is_open().await);

        cb.reset().await;
        assert!(cb.is_closed().await);
        assert_eq!(cb.consecutive_failures(), 0);
    }

    #[tokio::test]
    async fn allow_request_admits_exactly_one_half_open_probe() {
        // The timeout also bounds an unanswered probe, so it outlasts the asserts below.
        let cb = CircuitBreaker::new(1, Duration::from_millis(100));

        // Closed: always admitted.
        assert!(cb.allow_request().await);

        // Trip it open. While open the timeout has not elapsed -> refused.
        cb.record_failure().await;
        assert!(!cb.allow_request().await);

        // After the timeout, exactly ONE probe is admitted. The next is refused
        // until the probe resolves.
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(cb.allow_request().await, "first caller takes the probe");
        assert!(
            !cb.allow_request().await,
            "second concurrent caller must be refused -- one probe only"
        );

        // Probe succeeds -> closed -> admits again.
        cb.record_success().await;
        assert!(cb.allow_request().await);
    }

    #[tokio::test]
    async fn a_probe_whose_caller_is_dropped_is_readmitted_after_the_reset_timeout() {
        let cb = CircuitBreaker::new(1, Duration::from_millis(100));
        cb.record_failure().await;
        tokio::time::sleep(Duration::from_millis(120)).await;

        // The caller admitted as the probe is dropped before it reports.
        let caller = async {
            assert!(cb.allow_request().await, "the caller is the probe");
            std::future::pending::<()>().await;
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(1), caller)
                .await
                .is_err()
        );

        assert!(!cb.allow_request().await, "the probe is still out");
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert!(cb.allow_request().await, "a lost probe is readmitted");
        assert!(!cb.allow_request().await, "one probe at a time");
    }

    #[tokio::test(start_paused = true)]
    async fn an_admission_gives_its_probe_back_only_while_it_is_the_outstanding_one() {
        let timeout = Duration::from_secs(30);
        let cb = CircuitBreaker::new(1, timeout);
        cb.record_failure().await;
        tokio::time::advance(timeout + Duration::from_secs(1)).await;

        // Dropped with no outcome: the next caller probes at once.
        let first = cb.admit().expect("the first caller is the probe");
        assert!(cb.admit().is_none(), "one probe at a time");
        drop(first);
        let second = cb.admit().expect("a returned probe is admitted again");

        // An outcome closes the circuit, and the drop that follows leaves it closed.
        cb.record_success().await;
        drop(second);
        assert_eq!(cb.state().await, CircuitState::Closed);

        // A probe lost to the timeout and re-admitted is not given back by the
        // admission that held the old one.
        cb.record_failure().await;
        tokio::time::advance(timeout + Duration::from_secs(1)).await;
        let stale = cb.admit().expect("probe");
        tokio::time::advance(timeout + Duration::from_secs(1)).await;
        let current = cb.admit().expect("the lost probe is admitted again");
        drop(stale);
        assert!(cb.admit().is_none(), "the current probe is still out");
        drop(current);
        assert!(cb.admit().is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn the_reset_timeout_runs_on_the_runtime_clock() {
        let cb = CircuitBreaker::new(1, Duration::from_secs(30));
        cb.record_failure().await;
        assert!(
            !cb.allow_request().await,
            "open until the reset timeout passes"
        );

        tokio::time::advance(Duration::from_secs(31)).await;
        assert!(
            cb.allow_request().await,
            "the probe is admitted once the paused clock passes the reset timeout"
        );
        assert!(!cb.allow_request().await, "one probe at a time");
    }

    // Concurrency race test: hammer record_failure + allow_request from many
    // tasks at once. The unified lock must keep the failure count and phase
    // consistent (no double-transition / torn state) and never admit more than
    // one probe per half-open window.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_failures_and_probes_stay_consistent() {
        // The timeout also bounds an unanswered probe, so it outlasts the race below.
        let cb = Arc::new(CircuitBreaker::new(5, Duration::from_millis(500)));

        // 50 tasks each record a failure concurrently.
        let mut handles = Vec::new();
        for _ in 0..50 {
            let cb = Arc::clone(&cb);
            handles.push(tokio::spawn(async move {
                cb.record_failure().await;
            }));
        }
        for h in handles {
            h.await.unwrap();
        }

        // Exactly 50 failures counted (no lost/torn increments), circuit open.
        assert_eq!(cb.consecutive_failures(), 50);
        assert!(cb.is_open().await);

        // After the timeout, race many allow_request calls: AT MOST one may win
        // the probe permit.
        tokio::time::sleep(Duration::from_millis(550)).await;
        let mut probes = Vec::new();
        for _ in 0..50 {
            let cb = Arc::clone(&cb);
            probes.push(tokio::spawn(async move { cb.allow_request().await }));
        }
        let mut admitted = 0;
        for p in probes {
            if p.await.unwrap() {
                admitted += 1;
            }
        }
        assert_eq!(admitted, 1, "exactly one probe admitted, got {admitted}");
    }
}
