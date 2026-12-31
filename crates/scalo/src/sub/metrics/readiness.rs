// Project:   scalo
// File:      crates/scalo/src/sub/metrics/readiness.rs
// Purpose:   What /readyz answers: the service phase, the app's check and the health registry
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The single home of the `/readyz` answer.
//!
//! Both metrics listeners (the hand-rolled responder and the axum router) read
//! [`Readiness::answer`], so they cannot disagree about what ready means.
//!
//! Ready needs all three of:
//!
//! - the service PHASE: a runtime-built service starts in
//!   [`ServicePhase::Starting`] and answers 503 until the runtime hands control
//!   to the app. A standalone [`MetricsManager`](super::MetricsManager) starts
//!   [`Running`](ServicePhase::Running), so nothing changes for one.
//! - the app's readiness check, once the service is running. An idle service
//!   has no work to be ready for, so its check is not consulted.
//! - the [`HealthRegistry`](crate::health::HealthRegistry), with the `health`
//!   feature, which `cli-service` pulls: no registered component may be
//!   `Unhealthy`.

use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use super::ReadinessFn;

/// Where the service is in its lifecycle, as `/readyz` sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum ServicePhase {
    /// Serving work: the app's check and the health registry decide.
    Running = 0,
    /// The runtime is up and the app has not been handed control yet.
    Starting = 1,
    /// Valid config with no work in it: ready, check not consulted.
    Idle = 2,
}

impl ServicePhase {
    const fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Starting,
            2 => Self::Idle,
            _ => Self::Running,
        }
    }
}

/// The `/readyz` verdict.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReadyAnswer {
    /// 200 `{"status":"ready"}`.
    Ready,
    /// 503 `{"status":"starting"}`: the app has not been handed control yet.
    Starting,
    /// 503 `{"status":"not_ready"}`: the app's check or a health component says no.
    NotReady,
}

impl ReadyAnswer {
    /// `true` for a 200, with the JSON body both listeners send.
    #[must_use]
    pub(crate) const fn wire(self) -> (bool, &'static str) {
        match self {
            Self::Ready => (true, crate::probe::READY),
            Self::Starting => (false, crate::probe::STARTING),
            Self::NotReady => (false, crate::probe::NOT_READY),
        }
    }
}

/// The state `/readyz` answers from, shared between the manager and its
/// listener so a check or phase set after the listener started is honoured.
#[derive(Default)]
pub(crate) struct Readiness {
    check: RwLock<Option<ReadinessFn>>,
    phase: AtomicU8,
    /// The reads of the app's check begun, and the last to end with whether it
    /// failed.
    reads: AtomicU64,
    last_read: Mutex<(u64, bool)>,
}

impl Readiness {
    /// Replace the app's readiness check.
    pub(crate) fn set_check(&self, check: ReadinessFn) {
        *self
            .check
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(check);
    }

    /// Move the service to `phase`.
    #[cfg(any(test, feature = "cli-service"))]
    pub(crate) fn set_phase(&self, phase: ServicePhase) {
        self.phase.store(phase as u8, Ordering::Release);
    }

    /// The service's current phase.
    #[must_use]
    pub(crate) fn phase(&self) -> ServicePhase {
        ServicePhase::from_code(self.phase.load(Ordering::Acquire))
    }

    /// What the app's check says, logged when it changes.
    fn app_ready(&self) -> bool {
        let (read, check) = {
            let check = self
                .check
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // Under the lock, so a read of a check since replaced counts as older.
            (self.reads.fetch_add(1, Ordering::Relaxed), check.clone())
        };
        let is_ready = check.is_none_or(|check| check());
        let had_failed = {
            let mut last = self
                .last_read
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            // One that began earlier can end later, with an older answer.
            if read < last.0 {
                return is_ready;
            }
            std::mem::replace(&mut *last, (read, !is_ready)).1
        };
        match (had_failed, is_ready) {
            (false, false) => tracing::warn!("not ready: the app's readiness check fails"),
            (true, true) => tracing::info!("the app's readiness check passes again"),
            _ => {}
        }
        is_ready
    }

    /// What `/readyz` answers right now.
    #[must_use]
    pub(crate) fn answer(&self) -> ReadyAnswer {
        let app_ready = match self.phase() {
            ServicePhase::Starting => return ReadyAnswer::Starting,
            ServicePhase::Idle => true,
            ServicePhase::Running => self.app_ready(),
        };
        // Both are read, so each that fails is named in the log.
        let registry_ready = registry_ready();
        if app_ready && registry_ready {
            ReadyAnswer::Ready
        } else {
            ReadyAnswer::NotReady
        }
    }
}

#[cfg(feature = "health")]
fn registry_ready() -> bool {
    crate::health::HealthRegistry::is_ready()
}

#[cfg(not(feature = "health"))]
const fn registry_ready() -> bool {
    true
}

/// Shared handle the manager and its listener both hold.
pub(crate) type ReadinessSlot = Arc<Readiness>;

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use super::*;

    fn state(phase: ServicePhase, check: Option<bool>) -> Readiness {
        let readiness = Readiness::default();
        readiness.set_phase(phase);
        if let Some(value) = check {
            readiness.set_check(Arc::new(move || value));
        }
        readiness
    }

    #[test]
    fn the_answer_follows_phase_then_check() {
        use ReadyAnswer::{NotReady, Ready, Starting};
        use ServicePhase::{Idle, Running};
        let cases = [
            ("starting, no check", ServicePhase::Starting, None, Starting),
            (
                "starting, check true",
                ServicePhase::Starting,
                Some(true),
                Starting,
            ),
            ("idle ignores a false check", Idle, Some(false), Ready),
            ("running, no check", Running, None, Ready),
            ("running, check true", Running, Some(true), Ready),
            ("running, check false", Running, Some(false), NotReady),
        ];
        for (name, phase, check, want) in cases {
            assert_eq!(state(phase, check).answer(), want, "{name}");
        }
    }

    #[test]
    fn a_fresh_state_is_running_so_a_standalone_manager_is_unchanged() {
        assert_eq!(Readiness::default().phase(), ServicePhase::Running);
        assert_eq!(Readiness::default().answer(), ReadyAnswer::Ready);
    }

    /// A `cli-service` build reads the registry, so an unhealthy transport
    /// fails `/readyz` without the app enabling `health` itself.
    #[cfg(feature = "cli-service")]
    #[test]
    fn a_cli_service_build_answers_from_the_health_registry() {
        let readiness = state(ServicePhase::Running, Some(true));
        let failing = crate::health::HealthRegistry::register_scoped("readiness-test", || {
            crate::health::HealthStatus::Unhealthy
        });
        assert_eq!(readiness.answer(), ReadyAnswer::NotReady);
        drop(failing);
        assert_eq!(readiness.answer(), ReadyAnswer::Ready);
    }

    /// A read that began before another and ended after it changes nothing.
    #[test]
    fn an_older_answer_of_the_app_check_is_not_the_last() {
        let readiness = Arc::new(Readiness::default());
        let (weak, is_first) = (Arc::downgrade(&readiness), AtomicBool::new(true));
        readiness.set_check(Arc::new(move || {
            let is_older = is_first.swap(false, Ordering::Relaxed);
            if is_older {
                let newer = weak.upgrade().expect("in use").app_ready();
                assert!(!newer);
            }
            is_older
        }));
        assert!(readiness.app_ready());
        assert_eq!(*readiness.last_read.lock().unwrap(), (1, true));
    }

    /// The app's check is named once when it begins to fail and once when it's
    /// back, and not at all while the service starts.
    #[cfg(feature = "logger")]
    #[test]
    fn a_failing_app_check_is_named_once_each_way() {
        let log = tempfile::NamedTempFile::new().unwrap();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(Arc::new(log.reopen().unwrap()))
            .with_ansi(false)
            .without_time()
            .finish();
        let is_up = Arc::new(AtomicBool::new(false));
        let readiness = state(ServicePhase::Starting, None);
        let check = Arc::clone(&is_up);
        readiness.set_check(Arc::new(move || check.load(Ordering::Relaxed)));
        let mut before = 0;
        let mut read = || {
            for _ in 0..3 {
                let _ = readiness.answer();
            }
            let text = std::fs::read_to_string(log.path()).unwrap();
            let of_check = text.lines().filter(|line| line.contains("readiness check"));
            let said: Vec<String> = of_check.skip(before).map(ToString::to_string).collect();
            before += said.len();
            said
        };
        tracing::subscriber::with_default(subscriber, || {
            assert!(read().is_empty(), "it isn't asked yet");
            readiness.set_phase(ServicePhase::Running);
            for (up, level) in [(false, "WARN"), (true, "INFO"), (false, "WARN")] {
                is_up.store(up, Ordering::Relaxed);
                let said = read();
                assert!(said.len() == 1 && said[0].contains(level), "{said:?}");
            }
        });
    }

    #[test]
    fn only_ready_is_a_200() {
        assert!(ReadyAnswer::Ready.wire().0);
        assert!(!ReadyAnswer::Starting.wire().0);
        assert!(!ReadyAnswer::NotReady.wire().0);
        assert_eq!(
            ReadyAnswer::Starting.wire().1,
            "{\"status\":\"starting\"}\n"
        );
    }
}
