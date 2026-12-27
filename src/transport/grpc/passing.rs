//! Failures that may pass: a TLS handshake while a certificate rotates, and an
//! `Internal` or `Unknown` answer while a proxy restarts.

use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, RandomState};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;

/// Long enough for a rotated Kubernetes secret to reach every pod.
const TLS_LIMIT: Duration = Duration::from_secs(120);

/// Long enough for a proxy to restart.
const STATUS_LIMIT: Duration = Duration::from_secs(30);

/// The longest a block is waited out from its first failure, outages and all, so
/// a record that takes the receiver down each time still ends. A failure this
/// old is forgotten.
const FORGET_AFTER: Duration = Duration::from_secs(600);

/// Blocks timed at once. Past it one last answered fatal makes room, else the
/// newest, so the time of the rest still runs out.
const MAX_BLOCKS: usize = 256;

/// Which failures of a sender are answered with backpressure, because sending
/// again may work. Cheap to clone.
///
/// `block` is what identifies a send across its retries. An `Internal` or
/// `Unknown` answer can be one record's fault, so each block has its own time. A
/// TLS failure is no record's fault, so the sender has one.
#[derive(Debug, Clone)]
pub(super) struct Passing(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    tls_limit: Duration,
    status_limit: Duration,
    /// Whether the receiver has ever taken a send.
    has_served: AtomicBool,
    /// Whether `state` holds a failure, so a send that works takes no lock.
    is_failing: AtomicBool,
    hasher: RandomState,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    /// The TLS failures since the server last answered or was down.
    tls: Option<Run>,
    /// When the server was last down, busy or silent.
    last_outage: Option<Instant>,
    blocks: HashMap<u64, Run>,
}

#[derive(Debug, Clone, Copy)]
struct Run {
    first: Instant,
    last: Instant,
    /// Whether the last answer was fatal.
    is_spent: bool,
}

/// Notes an outage unless the call it stands for is answered: a caller that
/// drops a send at its own deadline had no answer from the server.
pub(super) struct Unanswered<'a>(Option<&'a Passing>);

impl Unanswered<'_> {
    pub(super) fn answered(mut self) {
        self.0 = None;
    }
}

impl Drop for Unanswered<'_> {
    fn drop(&mut self) {
        if let Some(passing) = self.0 {
            passing.update(|state, now| state.last_outage = Some(now));
        }
    }
}

impl Default for Passing {
    fn default() -> Self {
        Self::within(TLS_LIMIT, STATUS_LIMIT)
    }
}

impl Passing {
    pub(super) fn within(tls_limit: Duration, status_limit: Duration) -> Self {
        Self(Arc::new(Inner {
            tls_limit,
            status_limit,
            has_served: AtomicBool::new(false),
            is_failing: AtomicBool::new(false),
            hasher: RandomState::new(),
            state: Mutex::default(),
        }))
    }

    /// A call that is starting.
    pub(super) fn unanswered(&self) -> Unanswered<'_> {
        Unanswered(Some(self))
    }

    /// Whether any failure is being timed.
    pub(super) fn is_failing(&self) -> bool {
        self.0.is_failing.load(Ordering::Relaxed)
    }

    /// The receiver took a request.
    pub(super) fn delivered(&self) {
        if !self.0.has_served.load(Ordering::Relaxed) {
            self.0.has_served.store(true, Ordering::Relaxed);
        }
        self.answered();
    }

    /// The receiver took the whole of `block`.
    pub(super) fn served(&self, block: &impl Hash) {
        self.delivered();
        self.update(|state, _| {
            state.blocks.remove(&self.0.hasher.hash_one(block));
        });
    }

    /// The server answered, so TLS with it works.
    pub(super) fn answered(&self) {
        self.update(|state, _| state.tls = None);
    }

    /// The server was down, busy or silent.
    pub(super) fn server_down(&self) {
        self.update(|state, now| {
            state.tls = None;
            state.last_outage = Some(now);
        });
    }

    /// Whether to send again after a failed TLS handshake. Until a send has
    /// worked, the config is the likelier cause.
    pub(super) fn covers_tls(&self) -> bool {
        if !self.0.has_served.load(Ordering::Relaxed) {
            self.update(|state, now| state.last_outage = Some(now));
            return false;
        }
        let mut is_covered = true;
        self.locked(|state, now| {
            state.last_outage = Some(now);
            let first = state.tls.map_or(now, |run| run.first);
            is_covered = now.duration_since(first) < self.0.tls_limit;
            state.tls = Some(Run {
                first,
                last: now,
                is_spent: !is_covered,
            });
        });
        is_covered
    }

    /// Whether to send `block` again after `status`. A call that joins several
    /// blocks names none, because each then goes again by itself.
    pub(super) fn covers_status(&self, status: &tonic::Status, block: Option<&impl Hash>) -> bool {
        if !matches!(status.code(), tonic::Code::Internal | tonic::Code::Unknown) {
            return false;
        }
        let Some(block) = block else {
            return true;
        };
        let key = self.0.hasher.hash_one(block);
        let mut is_covered = true;
        self.locked(|state, now| {
            let outage = state.last_outage;
            let run = state.fail(key, now);
            let from = outage.map_or(run.first, |outage| run.first.max(outage));
            is_covered = now.duration_since(from) < self.0.status_limit
                && now.duration_since(run.first) < FORGET_AFTER;
            run.is_spent = !is_covered;
        });
        is_covered
    }

    /// Run `change` where some failure is held.
    fn update(&self, change: impl FnOnce(&mut State, Instant)) {
        if self.is_failing() {
            self.locked(change);
        }
    }

    /// Run `change`, and note under the same lock whether it left a failure.
    fn locked(&self, change: impl FnOnce(&mut State, Instant)) {
        let now = Instant::now();
        let mut state = self.0.state.lock();
        state.forget_old(now);
        change(&mut state, now);
        let is_failing = state.tls.is_some() || !state.blocks.is_empty();
        self.0.is_failing.store(is_failing, Ordering::Relaxed);
    }

    /// Whether a TLS failure is being waited out.
    #[cfg(test)]
    pub(super) fn is_waiting_on_tls(&self) -> bool {
        self.0.state.lock().tls.is_some()
    }
}

impl State {
    /// Note a failure of the block `key`, and return its run.
    fn fail(&mut self, key: u64, now: Instant) -> &mut Run {
        if self.blocks.len() >= MAX_BLOCKS && !self.blocks.contains_key(&key) {
            let spent = self.blocks.iter().filter(|(_, run)| run.is_spent);
            let leaves = spent
                .min_by_key(|(_, run)| run.last)
                .or_else(|| self.blocks.iter().max_by_key(|(_, run)| run.first));
            if let Some(leaves) = leaves.map(|(&key, _)| key) {
                self.blocks.remove(&leaves);
            }
        }
        let run = self.blocks.entry(key).or_insert(Run {
            first: now,
            last: now,
            is_spent: false,
        });
        run.last = now;
        run
    }

    fn forget_old(&mut self, now: Instant) {
        let is_recent = |run: &Run| now.duration_since(run.last) < FORGET_AFTER;
        self.tls = self.tls.filter(is_recent);
        self.blocks.retain(|_, run| is_recent(run));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// What a send got, and whether a failure is waited out.
    #[derive(Debug, Clone, Copy)]
    enum Got {
        Taken,
        Down,
        /// `InvalidArgument`, say.
        Answered,
        Internal(bool),
        Tls(bool),
    }

    /// Each row is a run of sends by second, block and what each got.
    #[tokio::test(start_paused = true)]
    async fn a_failure_is_waited_out_until_its_own_time_is_spent() {
        use Got::{Answered, Down, Internal, Taken, Tls};

        const HELD: bool = true;
        const FATAL: bool = false;
        type Sends = &'static [(u64, &'static str, Got)];
        let rows: [(&str, Sends); 13] = [
            (
                "an outage",
                &[
                    (0, "a", Internal(HELD)),
                    (29, "a", Internal(HELD)),
                    (30, "a", Internal(FATAL)),
                    (400, "a", Internal(FATAL)),
                ],
            ),
            (
                "a record that always fails, tried further apart than the limit",
                &[
                    (0, "bad", Internal(HELD)),
                    (5, "good", Taken),
                    (45, "bad", Internal(FATAL)),
                ],
            ),
            (
                "a restart while another record always fails",
                &[
                    (0, "bad", Internal(HELD)),
                    (20, "bad", Internal(HELD)),
                    (40, "bad", Internal(FATAL)),
                    (41, "good", Internal(HELD)),
                    (60, "good", Internal(HELD)),
                ],
            ),
            (
                "two short failures with a delivery between",
                &[
                    (0, "a", Internal(HELD)),
                    (5, "a", Taken),
                    (45, "a", Internal(HELD)),
                ],
            ),
            (
                "a server down in the middle",
                &[
                    (0, "a", Internal(HELD)),
                    (10, "a", Down),
                    (40, "a", Down),
                    (60, "a", Internal(HELD)),
                    (69, "a", Internal(HELD)),
                    (70, "a", Internal(FATAL)),
                ],
            ),
            (
                "an outage that another block's sends see",
                &[
                    (0, "a", Internal(HELD)),
                    (5, "b", Down),
                    (40, "b", Down),
                    (45, "b", Taken),
                    (45, "a", Internal(HELD)),
                ],
            ),
            (
                "a record that takes the receiver down each time",
                &[
                    (0, "a", Internal(HELD)),
                    (300, "a", Down),
                    (301, "a", Internal(HELD)),
                    (599, "a", Down),
                    (600, "a", Internal(FATAL)),
                ],
            ),
            (
                "a certificate fault in the middle",
                &[
                    (0, "b", Taken),
                    (0, "a", Internal(HELD)),
                    (90, "a", Tls(HELD)),
                    (100, "a", Internal(HELD)),
                ],
            ),
            (
                "a block not seen for ten minutes",
                &[(0, "a", Internal(HELD)), (600, "a", Internal(HELD))],
            ),
            (
                "a certificate that stays wrong, whichever block is sent",
                &[
                    (0, "a", Taken),
                    (1, "a", Tls(HELD)),
                    (120, "b", Tls(HELD)),
                    (121, "c", Tls(FATAL)),
                ],
            ),
            (
                "certificate faults with a delivery or an outage between",
                &[
                    (0, "a", Taken),
                    (1, "a", Tls(HELD)),
                    (2, "a", Taken),
                    (119, "a", Tls(HELD)),
                    (130, "a", Tls(HELD)),
                    (200, "a", Down),
                    (300, "a", Tls(HELD)),
                ],
            ),
            (
                "certificate faults with an answer between",
                &[
                    (0, "a", Taken),
                    (1, "a", Tls(HELD)),
                    (10, "a", Answered),
                    (130, "a", Tls(HELD)),
                ],
            ),
            (
                "a certificate fault before any delivery",
                &[
                    (0, "a", Tls(FATAL)),
                    (1, "a", Internal(HELD)),
                    (25, "a", Tls(FATAL)),
                    (54, "a", Internal(HELD)),
                ],
            ),
        ];
        let status = tonic::Status::internal("server bug");
        for (name, sends) in rows {
            let passing = Passing::default();
            let start = Instant::now();
            for &(second, block, got) in sends {
                tokio::time::sleep_until(start + Duration::from_secs(second)).await;
                let (held, want) = match got {
                    Taken => {
                        passing.served(&block);
                        continue;
                    }
                    Down => {
                        passing.server_down();
                        continue;
                    }
                    Answered => {
                        passing.answered();
                        continue;
                    }
                    Internal(want) => (passing.covers_status(&status, Some(&block)), want),
                    Tls(want) => (passing.covers_tls(), want),
                };
                assert_eq!(held, want, "{name}: {block} at {second} s");
            }
        }
    }

    /// A call dropped before it is answered counts as an outage, and one that is
    /// answered doesn't.
    #[tokio::test(start_paused = true)]
    async fn a_dropped_call_is_an_outage() {
        let status = tonic::Status::internal("server bug");
        for is_answered in [false, true] {
            let passing = Passing::default();
            assert!(passing.covers_status(&status, Some(&"a")));
            let call = passing.unanswered();
            tokio::time::advance(Duration::from_secs(40)).await;
            if is_answered {
                call.answered();
            } else {
                drop(call);
            }
            assert_eq!(passing.covers_status(&status, Some(&"a")), !is_answered);
        }
    }

    /// The blocks timed stay within the bound, and with more failing than that
    /// each still turns fatal. Ten minutes on, none is held.
    #[tokio::test(start_paused = true)]
    async fn the_blocks_timed_are_bounded_and_forgotten() {
        let passing = Passing::default();
        let status = tonic::Status::unknown("server bug");
        let mut held: Vec<usize> = (0..MAX_BLOCKS + 50).collect();
        for _ in 0..12 {
            for block in 0..MAX_BLOCKS + 50 {
                if !passing.covers_status(&status, Some(&block)) {
                    held.retain(|&other| other != block);
                }
                tokio::time::advance(Duration::from_millis(1)).await;
            }
            assert_eq!(passing.0.state.lock().blocks.len(), MAX_BLOCKS);
            tokio::time::advance(Duration::from_secs(10)).await;
        }
        assert_eq!(held, Vec::<usize>::new(), "never fatal");

        tokio::time::advance(FORGET_AFTER).await;
        passing.served(&"another");
        assert!(passing.0.state.lock().blocks.is_empty());
        assert!(!passing.0.is_failing.load(Ordering::Relaxed));
    }
}
