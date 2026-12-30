// Project:   scalo
// File:      crates/scalo/src/sub/memory/guard.rs
// Purpose:   Memory guard with backpressure signals
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Memory guard with backpressure signals.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use super::cgroup;
use super::lease::{Charge, MemoryLease};
use super::usage::{Admission, Usage, UsageReader, UsageSource};
use crate::cgroup::Cgroups;

/// Process-wide total-heap byte source, set once at startup.
///
/// See [`set_heap_source`] for the rationale. Allocator-agnostic: any
/// `fn() -> usize` returning live heap bytes (e.g. `cap::Cap::allocated`,
/// jemalloc `stats.allocated`).
static HEAP_SOURCE: OnceLock<fn() -> usize> = OnceLock::new();

/// Register a process-wide source of total live-heap bytes, read beside the
/// [`UsageSource`] the guard detects.
///
/// The guard's own source is the cgroup's `memory.current`, which is both
/// allocator-independent and the number the OOM killer acts on. An allocator
/// statistic is narrower: it cannot see thread stacks, mmap'd buffers, a C
/// library's own allocations, or pages the allocator retains after a free.
///
/// When set, every [`MemoryGuard`] reads the larger of the two
/// ([`current_bytes`](MemoryGuard::current_bytes), pressure checks, and
/// [`try_reserve`](MemoryGuard::try_reserve) admission), so registering a
/// source never lets the guard see less than the kernel charges. Where the
/// guard has no usage source to read (its reservation counter, on an OS with
/// none of the [`UsageSource`] readings), the heap source is the reading.
///
/// **Why a global hook and not a dependency:** a tracking allocator must be
/// the binary's single `#[global_allocator]`, which is the *application's*
/// choice, not a library's -- and scalo denies `unsafe_code`, which a global
/// allocator needs. The application installs its allocator and
/// wires it here in a few lines. This keeps scalo allocator-agnostic with no
/// allocator dependency in its graph.
///
/// The first call wins and returns `true`. Later calls are a no-op and return
/// `false` (the existing source is kept). Call once at startup, before
/// constructing guards.
///
/// The application picks a tracking allocator -- prefer an actively-maintained
/// one such as `tikv-jemalloc-ctl` (`stats.allocated`). The `cap` crate also
/// works but is effectively unmaintained (last release 2023).
///
/// `tikv_jemalloc_ctl::stats` sits behind that crate's `stats` feature, which
/// is off by default, so the application's `Cargo.toml` needs
/// `tikv-jemalloc-ctl = { version = "...", features = ["stats"] }`.
///
/// ```ignore
/// // In the application binary, using jemalloc:
/// #[global_allocator]
/// static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;
///
/// fn main() {
///     let registered = scalo::memory::set_heap_source(|| {
///         tikv_jemalloc_ctl::epoch::advance().ok();
///         tikv_jemalloc_ctl::stats::allocated::read().unwrap_or(0)
///     });
///     assert!(registered, "a heap source was already registered");
///     // ... build ServiceRuntime / MemoryGuard ...
/// }
/// ```
#[must_use]
pub fn set_heap_source(source: fn() -> usize) -> bool {
    HEAP_SOURCE.set(source).is_ok()
}

/// Read the registered total-heap source, if any.
#[inline]
fn heap_bytes() -> Option<u64> {
    HEAP_SOURCE.get().map(|f| f() as u64)
}

/// The larger of two optional readings, or whichever exists.
#[inline]
fn larger(heap: Option<u64>, usage: Option<u64>) -> Option<u64> {
    match (heap, usage) {
        (Some(heap), Some(usage)) => Some(heap.max(usage)),
        (heap, usage) => heap.or(usage),
    }
}

/// The name of the reading a guard on `source` takes, for logs.
fn source_name(source: &UsageSource) -> &'static str {
    if HEAP_SOURCE.get().is_none() {
        return source.name();
    }
    match source {
        UsageSource::CgroupV2(_) => "max(explicit,cgroup-v2)",
        UsageSource::CgroupV1(_) => "max(explicit,cgroup-v1)",
        UsageSource::ProcStatus(_) => "max(explicit,proc-status)",
        UsageSource::WorkingSet => "max(explicit,working-set)",
        UsageSource::TaskInfo => "max(explicit,task-info)",
        UsageSource::Reservations => "explicit",
    }
}

/// Read an env var `{PREFIX}_{SUFFIX}` and parse it.
fn env_parsed<T: std::str::FromStr>(prefix: &str, suffix: &str) -> Option<T> {
    std::env::var(format!("{prefix}_{suffix}"))
        .ok()
        .and_then(|v| v.parse().ok())
}

/// Memory pressure levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MemoryPressure {
    /// Usage below 50% of limit.
    Low,
    /// Usage between 50% and pressure_threshold.
    Medium,
    /// Usage above pressure_threshold -- apply backpressure.
    High,
}

/// Configuration for `MemoryGuard`.
///
/// When the `config` feature is enabled, this can be loaded from the config
/// cascade under the `memory` key:
///
/// ```yaml
/// memory:
///   limit_bytes: 0           # 0 = auto-detect from cgroup/system
///   pressure_threshold: 0.80 # backpressure at 80% of effective limit
///   cgroup_headroom: 0.85    # use 85% of cgroup limit
/// ```
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
pub struct MemoryGuardConfig {
    /// Explicit memory limit in bytes. 0 = auto-detect from cgroup/system.
    #[serde(default)]
    pub limit_bytes: u64,
    /// Fraction of limit at which backpressure activates (default 0.8).
    #[serde(default = "default_pressure_threshold")]
    pub pressure_threshold: f64,
    /// Fraction of cgroup limit to use as the effective limit (default 0.85).
    /// Leaves headroom for the process itself (stack, code, etc.).
    #[serde(default = "default_cgroup_headroom")]
    pub cgroup_headroom: f64,
}

fn default_pressure_threshold() -> f64 {
    DEFAULT_PRESSURE_THRESHOLD
}

fn default_cgroup_headroom() -> f64 {
    DEFAULT_CGROUP_HEADROOM
}

/// A fraction is valid iff it is finite and within `(0.0, 1.0]`.
fn check_fraction(v: f64, name: &str) -> Result<(), String> {
    if !v.is_finite() || v <= 0.0 || v > 1.0 {
        return Err(format!(
            "memory.{name} must be a finite fraction in (0.0, 1.0], got {v}"
        ));
    }
    Ok(())
}

/// Return `v` if it is a valid fraction, else log an error and substitute
/// `default`. Defensive guard so a bad config cannot produce a zero/`NaN`
/// limit and a divide-by-zero pressure ratio.
fn sane_fraction(v: f64, default: f64, name: &str) -> f64 {
    if check_fraction(v, name).is_err() {
        tracing::error!(
            value = v,
            "invalid memory.{name} (need finite fraction in (0,1]); using default {default}"
        );
        default
    } else {
        v
    }
}

/// Effective auto-detected limit: cgroup limit * headroom, capped at the soft
/// throttle (`memory.high`) when that is set lower.
///
/// The kernel reclaims hard and throttles allocations at `memory.high` (before
/// the `memory.max` OOM-kill), so admitting past it courts a latency cliff.
/// Pure, so the cap logic is unit-testable without touching the real cgroup
/// files.
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "a byte count times a fraction from 0 to 1"
)]
fn effective_auto_limit(detected: u64, headroom: f64, high: Option<u64>) -> u64 {
    let headroom_limit = (detected as f64 * headroom) as u64;
    match high {
        Some(h) => headroom_limit.min(h),
        None => headroom_limit,
    }
}

/// Default cgroup headroom: use 85% of cgroup limit.
///
/// Rationale: Rust has no GC so no spike headroom needed (unlike JVM 75% / Go 80%).
/// 15% headroom covers jemalloc fragmentation, kernel overhead, and page cache.
const DEFAULT_CGROUP_HEADROOM: f64 = 0.85;

/// Default pressure threshold: backpressure at 80% of effective limit.
///
/// With 85% headroom, backpressure activates at ~68% of actual cgroup limit.
/// Matches OTel Collector's `limit_percentage: 80` philosophy.
const DEFAULT_PRESSURE_THRESHOLD: f64 = 0.80;

impl Default for MemoryGuardConfig {
    fn default() -> Self {
        Self {
            limit_bytes: 0, // auto-detect
            pressure_threshold: DEFAULT_PRESSURE_THRESHOLD,
            cgroup_headroom: DEFAULT_CGROUP_HEADROOM,
        }
    }
}

impl MemoryGuardConfig {
    /// Load from the config cascade, falling back to defaults.
    ///
    /// When the `config` feature is enabled and `config::setup()` has been
    /// called, reads the `memory` key from the cascade. Otherwise returns
    /// [`MemoryGuardConfig::default()`].
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the `memory` section
    /// is present but does not parse.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        crate::cascade::section("memory")
    }

    /// Create config from environment variables with a prefix.
    ///
    /// Reads standard env vars for memory configuration:
    /// - `{PREFIX}_MEMORY_LIMIT_BYTES` -- explicit limit (0 or unset = auto-detect from cgroup)
    /// - `{PREFIX}_MEMORY_PRESSURE_THRESHOLD` -- backpressure trigger (default 0.80)
    /// - `{PREFIX}_MEMORY_CGROUP_HEADROOM` -- fraction of cgroup limit to use (default 0.85)
    ///
    /// # Example
    ///
    /// ```bash
    /// MYAPP_MEMORY_LIMIT_BYTES=4294967296      # 4 GiB explicit
    /// MYAPP_MEMORY_PRESSURE_THRESHOLD=0.75     # backpressure at 75%
    /// MYAPP_MEMORY_CGROUP_HEADROOM=0.90        # use 90% of cgroup
    /// ```
    ///
    /// ```rust,no_run
    /// use scalo::memory::MemoryGuardConfig;
    /// let config = MemoryGuardConfig::from_env("MYAPP");
    /// ```
    #[must_use]
    #[cfg(feature = "config")]
    pub fn from_env(prefix: &str) -> Self {
        Self::default().with_flat_env(prefix)
    }

    /// The `memory` section of the cascade with the flat `{PREFIX}_MEMORY_*`
    /// variables of [`from_env`](Self::from_env) over it: the config a service
    /// runtime builds its guard from.
    #[cfg(feature = "cli-service")]
    pub(crate) fn from_cascade_and_env(prefix: &str) -> Result<Self, crate::cascade::CascadeError> {
        Ok(Self::from_cascade()?.with_flat_env(prefix))
    }

    #[cfg(feature = "config")]
    fn with_flat_env(mut self, prefix: &str) -> Self {
        use crate::config::flat_env::flat_env_parsed;

        if let Some(v) = flat_env_parsed::<u64>(prefix, "MEMORY_LIMIT_BYTES") {
            self.limit_bytes = v;
        }
        if let Some(v) = flat_env_parsed::<f64>(prefix, "MEMORY_PRESSURE_THRESHOLD") {
            self.pressure_threshold = v;
        }
        if let Some(v) = flat_env_parsed::<f64>(prefix, "MEMORY_CGROUP_HEADROOM") {
            self.cgroup_headroom = v;
        }
        self
    }

    /// Create config from environment variables without requiring `config` feature.
    ///
    /// Same as `from_env` (`config` feature) but uses `std::env` directly.
    #[must_use]
    pub fn from_env_raw(prefix: &str) -> Self {
        let mut config = Self::default();

        if let Some(v) = env_parsed::<u64>(prefix, "MEMORY_LIMIT_BYTES") {
            config.limit_bytes = v;
        }
        if let Some(v) = env_parsed::<f64>(prefix, "MEMORY_PRESSURE_THRESHOLD") {
            config.pressure_threshold = v;
        }
        if let Some(v) = env_parsed::<f64>(prefix, "MEMORY_CGROUP_HEADROOM") {
            config.cgroup_headroom = v;
        }

        config
    }

    /// Validate the config, returning an error describing the first invalid
    /// field. `pressure_threshold` and `cgroup_headroom` must each be a finite
    /// fraction in `(0.0, 1.0]`. Call this at startup to fail fast on bad
    /// config rather than relying on [`MemoryGuard::new`]'s defensive clamping.
    ///
    /// # Errors
    ///
    /// Returns `Err` with a human-readable message if a fraction field is
    /// non-finite, `<= 0.0`, or `> 1.0`.
    pub fn validate(&self) -> Result<(), String> {
        check_fraction(self.pressure_threshold, "pressure_threshold")?;
        check_fraction(self.cgroup_headroom, "cgroup_headroom")?;
        Ok(())
    }
}

/// Cgroup-aware memory tracking with backpressure signals.
///
/// Reads what the kernel charges this process -- cgroup v2 `memory.current` by
/// default, see [`UsageSource`] -- and compares it against the cgroup limit,
/// so the signal is the one the OOM killer acts on and does not depend on
/// which allocator the binary installed. Designed for data pipeline services
/// where incoming data must be rejected (503) before hitting the container
/// memory limit.
///
/// # Usage
///
/// ```rust,no_run
/// use scalo::memory::{MemoryGuard, MemoryGuardConfig};
///
/// let guard = MemoryGuard::new(MemoryGuardConfig::default());
///
/// // On data arrival -- check before accepting
/// let payload_len = 1024u64;
/// if !guard.try_reserve(payload_len) {
///     // return 503 -- backpressure
/// }
///
/// // After data is flushed/sent
/// guard.release(payload_len);
///
/// // Fast hot-path check
/// if guard.under_pressure() {
///     // return 503
/// }
/// ```
pub struct MemoryGuard {
    /// Outstanding per-batch reservations, from `try_reserve`/`add_bytes` less
    /// `release`. Lease accounting, not the process's memory usage.
    reserved_bytes: AtomicU64,
    /// Where the process's real usage is read from.
    usage: UsageReader,
    /// Effective memory limit in bytes.
    limit_bytes: u64,
    /// Pressure threshold (0.0-1.0).
    pressure_threshold: f64,
    /// Fast hot-path pressure flag. Only consulted when no usage source is
    /// readable, where the reservation counter is all there is.
    under_pressure: AtomicBool,
}

impl MemoryGuard {
    /// Create a new memory guard, detecting where to read usage from.
    ///
    /// If `config.limit_bytes` is 0, auto-detects from cgroup (K8s) or system memory,
    /// then applies `cgroup_headroom` factor to leave room for process overhead.
    #[must_use]
    pub fn new(config: MemoryGuardConfig) -> Self {
        Self::in_cgroups(config, Cgroups::own())
    }

    fn in_cgroups(config: MemoryGuardConfig, cgroups: &Cgroups) -> Self {
        let is_set = config.limit_bytes > 0;
        Self::build(config, |limit, headroom| {
            let process = UsageSource::detect();
            if is_set {
                UsageReader::new(process)
            } else {
                UsageReader::under(cgroups, limit, headroom, process)
            }
        })
    }

    /// Create a memory guard reading usage from `source` instead of the
    /// detected one. For a test fixture directory, or a host where detection
    /// picks the wrong cgroup.
    #[must_use]
    pub fn with_usage_source(config: MemoryGuardConfig, source: UsageSource) -> Self {
        Self::build(config, |_, _| UsageReader::new(source))
    }

    /// Create a memory guard with the usage reader `usage` makes for its limit
    /// and headroom.
    fn build(config: MemoryGuardConfig, usage: impl FnOnce(u64, f64) -> UsageReader) -> Self {
        // Defensive: a non-finite / out-of-range threshold or headroom would
        // produce a zero/NaN limit and a divide-by-zero pressure ratio. Clamp
        // to the safe default and log loudly. Callers wanting hard rejection
        // should call `config.validate()` at startup.
        let pressure_threshold = sane_fraction(
            config.pressure_threshold,
            DEFAULT_PRESSURE_THRESHOLD,
            "pressure_threshold",
        );
        let cgroup_headroom = sane_fraction(
            config.cgroup_headroom,
            DEFAULT_CGROUP_HEADROOM,
            "cgroup_headroom",
        );

        let raw_limit = if config.limit_bytes > 0 {
            config.limit_bytes
        } else {
            effective_auto_limit(
                cgroup::detect_memory_limit(),
                cgroup_headroom,
                cgroup::detect_memory_high(),
            )
        };
        // Never permit a zero effective limit: every pressure calculation
        // divides by it.
        let limit_bytes = raw_limit.max(1);
        let usage = usage(limit_bytes, cgroup_headroom);

        let usage_source = source_name(usage.source());
        let usage_bytes = larger(heap_bytes(), usage.read());
        tracing::info!(
            limit_bytes,
            pressure_threshold,
            usage_source,
            ?usage_bytes,
            "memory guard initialised"
        );
        if usage_bytes.is_none() {
            tracing::warn!(
                "no OS memory accounting readable: the guard sees only bytes \
                 callers reserve and release, not the process's usage"
            );
        }

        Self {
            reserved_bytes: AtomicU64::new(0),
            usage,
            limit_bytes,
            pressure_threshold,
            under_pressure: AtomicBool::new(false),
        }
    }

    /// Try to reserve bytes. Returns false if over the limit (backpressure).
    ///
    /// This is a projected-admission check against the process's real usage
    /// (`usage() + bytes <= limit`) and does NOT mutate the reservation
    /// counter -- the kernel charges the bytes once they are allocated and
    /// uncharges them on drop, so no `release` is needed to keep the check
    /// honest. An admission is charged to the usage reader's ledger so the
    /// callers behind it in the same cache window see it, and the check and
    /// the charge are one step, so callers racing on one reading admit only what
    /// fits between them and a refusal charges nothing. Only where no usage
    /// source is readable does it fall back to the classic atomic check-and-add
    /// on the per-batch counter (rolled back if it would exceed the limit).
    #[inline]
    pub fn try_reserve(&self, bytes: u64) -> bool {
        self.admit(bytes, false).is_some()
    }

    /// Reserve `bytes` as a [`MemoryLease`] that gives them back when dropped,
    /// or `None` over the limit, as [`try_reserve`](Self::try_reserve) refuses.
    ///
    /// The lease keeps the usage reading it was charged under, so dropping
    /// it discharges exactly those bytes. `release` names no lease, so it
    /// spends a newer lease's bytes on an older one first and the ledger
    /// over-counts until that one ends.
    #[must_use]
    pub fn lease(self: &Arc<Self>, bytes: u64) -> Option<MemoryLease> {
        let charge = self.admit(bytes, true)?;
        Some(MemoryLease::new(Arc::clone(self), bytes, charge))
    }

    /// Reserve `bytes` the caller has yet to allocate, or `None` over the
    /// limit.
    ///
    /// A [`lease`](Self::lease) leaves the count at the next usage reading,
    /// which is taken to hold its bytes. This one stays until
    /// [`mark_allocated`](MemoryLease::mark_allocated) or its drop, so nobody
    /// is let into the same room meanwhile. Bytes allocated before that call
    /// can count twice.
    #[must_use]
    pub fn lease_ahead(self: &Arc<Self>, bytes: u64) -> Option<MemoryLease> {
        let usage = self.usage();
        if usage.sampled.is_none() && usage.heap.is_none() {
            // The reservation counter holds a lease until it drops anyway.
            return self.lease(bytes);
        }
        self.usage
            .try_admit(Admission::Ahead, usage, bytes, self.limit_bytes)?;
        let charge = Charge {
            ahead: true,
            ..Charge::default()
        };
        Some(MemoryLease::new(Arc::clone(self), bytes, charge))
    }

    /// Move a lease's `bytes` from ahead of the readings into the current one.
    pub(super) fn take_over(&self, bytes: u64, charge: &mut Charge) {
        charge.reading = Some(self.usage.mark_allocated(bytes));
        charge.ahead = false;
    }

    /// Account `bytes` already accepted as a [`MemoryLease`], with no limit
    /// check, as [`add_bytes`](Self::add_bytes) does.
    #[must_use]
    pub fn lease_unchecked(self: &Arc<Self>, bytes: u64) -> MemoryLease {
        let reading = self.usage.admit_lease(bytes);
        let total = self.reserved_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.update_pressure(total);
        MemoryLease::new(
            Arc::clone(self),
            bytes,
            Charge {
                reading: Some(reading),
                counted: true,
                ahead: false,
            },
        )
    }

    /// Both sources, read once.
    #[inline]
    fn usage(&self) -> Usage {
        Usage {
            sampled: self.usage.read(),
            heap: heap_bytes(),
        }
    }

    /// The admission both reserves share. A `lease` is charged as one, where a
    /// plain reserve charges the ledger as a whole.
    #[inline]
    fn admit(&self, bytes: u64, lease: bool) -> Option<Charge> {
        let usage = self.usage();
        if usage.sampled.is_some() || usage.heap.is_some() {
            let kind = if lease {
                Admission::Lease
            } else {
                Admission::Plain
            };
            let charged = self.usage.try_admit(kind, usage, bytes, self.limit_bytes)?;
            return Some(Charge {
                reading: lease.then_some(charged),
                ..Charge::default()
            });
        }
        let current = self.reserved_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if current > self.limit_bytes {
            // Over limit -- roll back
            self.reserved_bytes.fetch_sub(bytes, Ordering::Relaxed);
            self.under_pressure.store(true, Ordering::Relaxed);
            return None;
        }
        self.update_pressure(current);
        Some(Charge {
            counted: true,
            ..Charge::default()
        })
    }

    /// Add bytes to the reservation counter without checking the limit.
    /// Use when data is already accepted and you just need to track the lease.
    #[inline]
    pub fn add_bytes(&self, bytes: u64) {
        // Charged to the ledger as well, so a lease paired with `release` nets
        // to zero there instead of eroding another caller's admissions.
        self.usage.admit(bytes);
        let new_total = self.reserved_bytes.fetch_add(bytes, Ordering::Relaxed) + bytes;
        self.update_pressure(new_total);
    }

    /// Release bytes after data is flushed/sent/dropped.
    ///
    /// The reservation counter saturates at zero rather than wrapping. The
    /// usage ledger is discharged oldest charge first: a lease taken before a
    /// usage re-sample and released after it spends bytes the fresh reading
    /// already counts, never a charge another caller made since. While a lease
    /// older than the reading is still outstanding, a newer one's release is
    /// spent on it, so the ledger over-counts by at most what was outstanding
    /// at the sample, until that lease ends or the next sample.
    #[inline]
    pub fn release(&self, bytes: u64) {
        self.usage.forget(bytes);
        self.drop_reservation(bytes);
    }

    /// Give back what a lease took, from each count it is still in: its usage
    /// reading, the bytes leased ahead or the reservation counter.
    pub(super) fn give_back(&self, bytes: u64, charge: &Charge) {
        if let Some(reading) = charge.reading {
            self.usage.end_lease(bytes, reading);
        }
        if charge.ahead {
            self.usage.end_ahead(bytes);
        }
        if charge.counted {
            self.drop_reservation(bytes);
        }
    }

    /// Take `bytes` off the reservation counter, stopping at zero.
    #[inline]
    fn drop_reservation(&self, bytes: u64) {
        let prev = self
            .reserved_bytes
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_sub(bytes))
            })
            // Always succeeds (closure always returns Some).
            .unwrap_or_else(|v| v);
        self.update_pressure(prev.saturating_sub(bytes));
    }

    /// Fast hot-path pressure check.
    ///
    /// Computes live from the usage source, whose file read is cached for a
    /// short interval and topped up with the bytes admitted since. Only where
    /// no source is readable does it read the cached flag maintained by
    /// `try_reserve`/`add_bytes`/`release`.
    #[inline]
    pub fn under_pressure(&self) -> bool {
        if self.usage_bytes().is_some() {
            return self.pressure_ratio() >= self.pressure_threshold;
        }
        self.under_pressure.load(Ordering::Relaxed)
    }

    /// Current pressure level.
    #[inline]
    pub fn pressure(&self) -> MemoryPressure {
        let ratio = self.pressure_ratio();
        if ratio >= self.pressure_threshold {
            MemoryPressure::High
        } else if ratio >= 0.5 {
            MemoryPressure::Medium
        } else {
            MemoryPressure::Low
        }
    }

    /// Current usage as fraction of limit (0.0 - 1.0+).
    #[inline]
    pub fn pressure_ratio(&self) -> f64 {
        self.current_bytes() as f64 / self.limit_bytes as f64
    }

    /// Current memory usage in bytes: what the kernel charges this process,
    /// read from the guard's [`UsageSource`], plus the bytes admitted since
    /// that reading was taken.
    ///
    /// With a registered [`set_heap_source`] it is the larger of the two.
    /// Where neither is readable this falls back to
    /// [`reserved_bytes`](Self::reserved_bytes), which sees only what callers
    /// reserved by hand.
    #[inline]
    pub fn current_bytes(&self) -> u64 {
        self.usage_bytes()
            .unwrap_or_else(|| self.reserved_bytes.load(Ordering::Relaxed))
    }

    /// Outstanding per-batch reservations: `try_reserve`/`add_bytes` less
    /// `release`. This is lease accounting -- how many bytes callers say they
    /// are holding -- not the process's memory usage, which is
    /// [`current_bytes`](Self::current_bytes).
    #[inline]
    pub fn reserved_bytes(&self) -> u64 {
        self.reserved_bytes.load(Ordering::Relaxed)
    }

    /// The name of the usage source in force, for logs and diagnostics.
    #[must_use]
    pub fn usage_source(&self) -> &'static str {
        source_name(self.usage.source())
    }

    /// Process usage: the larger of the heap source and the usage source plus
    /// its ledger of bytes admitted since the sample. `None` only where
    /// neither is readable.
    #[inline]
    fn usage_bytes(&self) -> Option<u64> {
        larger(self.heap_bytes(), self.usage.estimate())
    }

    /// The registered heap source's figure and what is leased ahead of it.
    #[inline]
    fn heap_bytes(&self) -> Option<u64> {
        // Loaded first: bytes allocated in between count twice, never not at all.
        let ahead = self.usage.ahead();
        heap_bytes().map(|heap| heap.saturating_add(ahead))
    }

    /// Configured memory limit in bytes.
    #[inline]
    pub fn limit_bytes(&self) -> u64 {
        self.limit_bytes
    }

    /// Update the pressure flag based on current usage.
    #[inline]
    fn update_pressure(&self, current: u64) {
        let ratio = current as f64 / self.limit_bytes as f64;
        self.under_pressure
            .store(ratio >= self.pressure_threshold, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// A guard pinned to the reservation counter: the byte-lease ladder these
    /// tests exercise, with no host cgroup reading underneath it.
    fn reservation_guard(config: MemoryGuardConfig) -> MemoryGuard {
        MemoryGuard::with_usage_source(config, UsageSource::Reservations)
    }

    /// Write `name`->`contents` files into a fresh temp dir and return it.
    fn cgroup_fixture(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, contents) in files {
            std::fs::write(dir.path().join(name), contents).expect("write fixture");
        }
        dir
    }

    #[test]
    fn test_memory_guard_default() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1_000_000, // 1MB explicit
            ..Default::default()
        });
        assert_eq!(guard.limit_bytes(), 1_000_000);
        assert_eq!(guard.current_bytes(), 0);
        assert!(!guard.under_pressure());
        assert_eq!(guard.pressure(), MemoryPressure::Low);
    }

    #[test]
    fn test_try_reserve_within_limit() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        });
        assert!(guard.try_reserve(500));
        assert_eq!(guard.reserved_bytes(), 500);
    }

    #[test]
    fn test_try_reserve_over_limit() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        });
        assert!(guard.try_reserve(500));
        assert!(!guard.try_reserve(600)); // would exceed 1000
        assert_eq!(guard.reserved_bytes(), 500); // rolled back
        assert!(guard.under_pressure());
    }

    #[test]
    fn test_release_reduces_pressure() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            pressure_threshold: 0.8,
            ..Default::default()
        });
        guard.add_bytes(900); // 90% -- over threshold
        assert!(guard.under_pressure());
        assert_eq!(guard.pressure(), MemoryPressure::High);

        guard.release(500); // down to 400 = 40%
        assert!(!guard.under_pressure());
        assert_eq!(guard.pressure(), MemoryPressure::Low);
    }

    #[test]
    fn test_pressure_levels() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            pressure_threshold: 0.8,
            ..Default::default()
        });

        // Low (< 50%)
        guard.add_bytes(400);
        assert_eq!(guard.pressure(), MemoryPressure::Low);

        // Medium (50-80%)
        guard.add_bytes(200); // 600 = 60%
        assert_eq!(guard.pressure(), MemoryPressure::Medium);

        // High (>= 80%)
        guard.add_bytes(300); // 900 = 90%
        assert_eq!(guard.pressure(), MemoryPressure::High);
    }

    #[test]
    fn test_pressure_ratio() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        });
        guard.add_bytes(250);
        let ratio = guard.pressure_ratio();
        assert!((ratio - 0.25).abs() < 0.001);
    }

    #[test]
    fn test_release_saturating() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        });
        guard.add_bytes(100);
        guard.release(200); // release more than added -- saturates to 0
        assert_eq!(
            guard.reserved_bytes(),
            0,
            "over-release must saturate to 0, not wrap"
        );
        assert!(!guard.under_pressure());
        assert_eq!(guard.pressure(), MemoryPressure::Low);

        // Verify the guard is still functional after over-release
        assert!(guard.try_reserve(500));
        assert_eq!(guard.reserved_bytes(), 500);
    }

    #[test]
    fn test_concurrent_reserve_release() {
        use std::sync::Arc;
        use std::thread;

        let guard = Arc::new(reservation_guard(MemoryGuardConfig {
            limit_bytes: 100_000,
            pressure_threshold: 0.8,
            ..Default::default()
        }));

        let mut handles = vec![];
        for _ in 0..10 {
            let g = Arc::clone(&guard);
            handles.push(thread::spawn(move || {
                for _ in 0..100 {
                    g.add_bytes(100);
                    g.release(100);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // All bytes should be released -- may not be exactly 0 due to ordering
        // but should be close (within one thread's batch)
        assert!(
            guard.reserved_bytes() < 1000,
            "leaked bytes: {}",
            guard.reserved_bytes()
        );
    }

    #[test]
    fn test_try_reserve_rollback_is_atomic() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 100,
            ..Default::default()
        });
        assert!(guard.try_reserve(90));
        assert!(!guard.try_reserve(20)); // over limit, rolled back
        assert_eq!(guard.reserved_bytes(), 90); // not 110
        assert!(guard.try_reserve(10)); // exactly at limit
        assert_eq!(guard.reserved_bytes(), 100);
    }

    #[test]
    fn pressure_ratio_follows_the_cgroup_current_file() {
        // With jemalloc installed and no heap source registered, a reservation
        // counter never moves while the process holds memory, so the guard
        // must read what the kernel charges.
        let limit = 536_870_912u64; // matches memory.max in the fixture
        let dir = cgroup_fixture(&[("memory.current", "0\n"), ("memory.max", "536870912\n")]);
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: limit,
                pressure_threshold: 0.8,
                ..Default::default()
            },
            UsageSource::CgroupV2(dir.path().to_path_buf()),
        );

        // 198299648 bytes = the 189 MiB the transform actually held.
        std::fs::write(dir.path().join("memory.current"), "198299648\n").expect("write");
        std::thread::sleep(std::time::Duration::from_millis(60)); // past the read cache
        let ratio = guard.pressure_ratio();
        assert!(
            (ratio - 0.369).abs() < 0.01,
            "189 MiB of 512 MiB is 0.369, got {ratio}"
        );
        assert_eq!(guard.current_bytes(), 198_299_648);
        assert_eq!(guard.pressure(), MemoryPressure::Low);
        assert!(!guard.under_pressure());

        // Push past the threshold: 450 MiB of 512 MiB is 0.879.
        std::fs::write(dir.path().join("memory.current"), "471859200\n").expect("write");
        std::thread::sleep(std::time::Duration::from_millis(60));
        assert!(
            guard.under_pressure(),
            "88% of the cgroup limit is over the 80% threshold"
        );
        assert_eq!(guard.pressure(), MemoryPressure::High);
        assert!(
            !guard.try_reserve(64 * 1024 * 1024),
            "admission is projected against the cgroup, so 450 + 64 MiB is refused"
        );
    }

    /// A guard on this process's own figure (procfs on Linux, the working set
    /// on Windows, the task info on macOS) trips once a touched block lands
    /// past a limit set just above the current reading.
    #[test]
    fn a_guard_trips_on_this_process_real_usage() {
        let source = crate::memory::usage::native_process_source()
            .unwrap_or_else(|| UsageSource::ProcStatus("/proc/self".into()));
        let name = source.name();
        let Some(before) = source.read() else {
            eprintln!("skipped: {name} reads nothing on this OS");
            return;
        };
        let headroom = 32 * 1024 * 1024;
        let reader = UsageReader::with_interval(source, EVERY_CALL);
        let guard = MemoryGuard::build(
            MemoryGuardConfig {
                limit_bytes: before + headroom,
                ..Default::default()
            },
            |_, _| reader,
        );
        assert!(
            guard.try_reserve(1024 * 1024),
            "{name}: 1 MiB fits in 32 MiB of headroom over {before}"
        );

        let block = vec![7u8; 64 * 1024 * 1024];
        // Read every page back, so the writes are not elided and the OS counts them resident.
        assert_eq!(
            block.iter().map(|b| u64::from(*b)).sum::<u64>(),
            7 * 64 * 1024 * 1024
        );
        let after = guard.current_bytes();
        assert!(
            after >= before + headroom,
            "{name}: 64 MiB of touched pages must show: {before} -> {after}"
        );
        assert_eq!(guard.pressure(), MemoryPressure::High, "{name}");
        assert!(
            !guard.try_reserve(1),
            "{name}: over the limit admits nothing"
        );
        drop(block);
    }

    /// A reading that never goes stale, so every call in a test shares one window.
    const ONE_WINDOW: Duration = Duration::MAX;

    /// A reading that is stale at once, so every call takes a fresh sample.
    const EVERY_CALL: Duration = Duration::ZERO;

    /// Ten MiB limit against a cgroup file that stays at zero, so admission can
    /// only be refused by the ledger of bytes taken since that reading, which
    /// is re-sampled after `interval`.
    fn ledger_guard(dir: &tempfile::TempDir, interval: Duration) -> MemoryGuard {
        let source = UsageSource::CgroupV2(dir.path().to_path_buf());
        MemoryGuard::build(
            MemoryGuardConfig {
                limit_bytes: 10 * 1024 * 1024,
                ..Default::default()
            },
            |_, _| UsageReader::with_interval(source, interval),
        )
    }

    #[test]
    fn a_burst_inside_one_cache_window_is_refused() {
        // The overshoot this guards: the kernel figure is up to CACHE_INTERVAL
        // stale, so admitting against it alone lets a burst through unbounded.
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);
        let six_mib = 6 * 1024 * 1024;

        assert!(guard.try_reserve(six_mib), "6 MiB of a 10 MiB limit fits");
        assert!(
            !guard.try_reserve(six_mib),
            "a second 6 MiB is 12 MiB of a 10 MiB limit, against an unchanged file"
        );
    }

    /// Two callers released together into one cache window, against headroom
    /// for one: exactly one is admitted, every round, because each judges and
    /// charges in one compare-exchange.
    #[test]
    fn two_racing_reserves_against_room_for_one_admit_one() {
        let six_mib = 6 * 1024 * 1024;
        for round in 0..200 {
            let dir = cgroup_fixture(&[("memory.current", "0\n")]);
            let guard = ledger_guard(&dir, ONE_WINDOW);
            let barrier = std::sync::Barrier::new(2);
            let admitted = std::thread::scope(|scope| {
                let racers: Vec<_> = (0..2)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            guard.try_reserve(six_mib)
                        })
                    })
                    .collect();
                racers
                    .into_iter()
                    .map(|h| h.join().unwrap())
                    .filter(|&ok| ok)
                    .count()
            });
            assert_eq!(admitted, 1, "round {round}: 12 MiB admitted into 10 MiB");
            assert_eq!(
                guard.current_bytes(),
                six_mib,
                "round {round}: the refusal charged nothing"
            );
        }
    }

    /// More than the whole limit is refused without touching the ledger.
    #[test]
    fn a_reserve_larger_than_the_limit_leaves_the_ledger_alone() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);
        assert!(guard.try_reserve(1024));
        assert!(!guard.try_reserve(u64::MAX));
        assert_eq!(guard.current_bytes(), 1024);
    }

    #[test]
    fn release_discharges_the_ledger() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);
        let six_mib = 6 * 1024 * 1024;

        assert!(guard.try_reserve(six_mib));
        guard.release(six_mib);
        assert!(
            guard.try_reserve(six_mib),
            "the released bytes no longer count against the next admission"
        );
    }

    #[test]
    fn a_fresh_sample_clears_the_ledger() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, EVERY_CALL);
        let six_mib = 6 * 1024 * 1024;

        assert!(guard.try_reserve(six_mib));
        assert!(
            guard.try_reserve(six_mib),
            "the new reading accounts for those bytes, so the ledger restarts"
        );
    }

    const MIB: u64 = 1024 * 1024;

    /// Rewrite the fixture's `memory.current`, as the kernel moves its charge.
    fn set_current(dir: &tempfile::TempDir, bytes: u64) {
        std::fs::write(dir.path().join("memory.current"), format!("{bytes}\n")).expect("write");
    }

    /// A lease taken before a re-sample and released after it: the fresh
    /// reading already counts its bytes, so its release must not erase a charge
    /// another caller made since.
    #[test]
    fn a_lease_released_across_a_resample_keeps_later_charges() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);

        guard.add_bytes(4 * MIB);
        set_current(&dir, 4 * MIB);
        guard.usage.resample();
        assert!(
            guard.try_reserve(4 * MIB),
            "4 MiB read plus 4 MiB admitted fits 10 MiB"
        );

        guard.release(4 * MIB);
        assert!(
            !guard.try_reserve(4 * MIB),
            "a third 4 MiB is 12 MiB of a 10 MiB limit"
        );
        assert_eq!(
            guard.current_bytes(),
            8 * MIB,
            "the reading holds the old lease until the next sample, and the new charge stays"
        );
    }

    /// A lease charged and released inside one window comes straight off the
    /// ledger and leaves other callers' charges alone, before a re-sample and
    /// after one taken with nothing outstanding.
    #[test]
    fn a_lease_released_in_its_own_window_discharges_its_charge() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);

        assert!(guard.try_reserve(2 * MIB));
        guard.add_bytes(6 * MIB);
        guard.release(6 * MIB);
        assert_eq!(
            guard.current_bytes(),
            2 * MIB,
            "the lease is gone, the other charge stays"
        );

        guard.release(2 * MIB);
        guard.usage.resample();
        assert!(guard.try_reserve(3 * MIB));
        guard.add_bytes(6 * MIB);
        guard.release(6 * MIB);
        assert_eq!(
            guard.current_bytes(),
            3 * MIB,
            "same again in the window after the re-sample"
        );
    }

    /// A release names no lease, so while a lease older than the reading is
    /// outstanding a newer lease's release is spent on it: the ledger
    /// over-counts, never under, and is exact again once the older lease ends.
    #[test]
    fn a_newer_release_is_spent_on_an_older_lease_first() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);

        guard.add_bytes(3 * MIB);
        set_current(&dir, 3 * MIB);
        guard.usage.resample();

        guard.add_bytes(2 * MIB);
        guard.release(2 * MIB);
        assert_eq!(
            guard.current_bytes(),
            5 * MIB,
            "spent on the older lease: over by the newer 2 MiB, never under"
        );

        guard.release(3 * MIB);
        assert_eq!(
            guard.current_bytes(),
            3 * MIB,
            "both leases ended: only the reading is left"
        );
    }

    /// Releasing a lease twice is a caller bug. Neither number goes below zero,
    /// and the extra release leaves no credit to admit against, in one window
    /// or across a re-sample.
    #[test]
    fn a_double_release_leaves_no_credit_behind() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = ledger_guard(&dir, ONE_WINDOW);

        guard.add_bytes(2 * MIB);
        guard.release(2 * MIB);
        guard.release(2 * MIB);
        assert_eq!(guard.reserved_bytes(), 0);
        assert_eq!(guard.current_bytes(), 0, "the ledger stops at zero");

        guard.add_bytes(2 * MIB);
        set_current(&dir, 2 * MIB);
        guard.usage.resample();
        guard.release(2 * MIB);
        guard.release(2 * MIB);
        assert!(
            guard.try_reserve(8 * MIB),
            "2 MiB read plus 8 MiB is the 10 MiB limit"
        );
        assert!(
            !guard.try_reserve(1),
            "the extra release left no credit to let one more byte in"
        );
        assert_eq!(guard.current_bytes(), 10 * MIB);
    }

    /// A lease names its own window: a newer lease's drop comes off the ledger
    /// at once, where `release` would have been spent on the older lease.
    #[test]
    fn a_dropped_lease_discharges_its_own_window() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));

        let older = guard.lease_unchecked(3 * MIB);
        set_current(&dir, 3 * MIB);
        guard.usage.resample();

        let newer = guard.lease_unchecked(2 * MIB);
        assert_eq!(guard.current_bytes(), 5 * MIB);
        drop(newer);
        assert_eq!(
            guard.current_bytes(),
            3 * MIB,
            "exact: the newer lease's 2 MiB are gone, the reading still holds the older"
        );

        drop(older);
        assert_eq!(
            guard.current_bytes(),
            3 * MIB,
            "the older lease is in the reading, not the ledger, so its drop moves nothing"
        );
        assert_eq!(guard.reserved_bytes(), 0);
        set_current(&dir, 0);
        guard.usage.resample();
        assert_eq!(guard.current_bytes(), 0);
    }

    /// A lease older than the reading dropped after it leaves a later lease's charge alone.
    #[test]
    fn a_lease_dropped_across_a_resample_keeps_later_leases() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));

        let older = guard.lease(4 * MIB).expect("4 MiB of 10 MiB fits");
        set_current(&dir, 4 * MIB);
        guard.usage.resample();
        let newer = guard.lease(4 * MIB).expect("4 MiB read plus 4 MiB fits");

        drop(older);
        assert!(
            guard.lease(4 * MIB).is_none(),
            "a third 4 MiB is 12 MiB of a 10 MiB limit"
        );
        assert_eq!(guard.current_bytes(), 8 * MIB);
        drop(newer);
        assert_eq!(guard.current_bytes(), 4 * MIB, "only the reading is left");
    }

    /// A refused lease takes nothing, a granted one counts against a plain
    /// reserve, and its drop frees the room.
    #[test]
    fn a_lease_is_judged_against_the_limit_and_frees_its_room() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));

        let first = guard.lease(6 * MIB).expect("6 MiB of 10 MiB fits");
        assert_eq!(first.bytes(), 6 * MIB);
        assert!(guard.lease(6 * MIB).is_none(), "12 MiB of 10 MiB");
        assert!(
            !guard.try_reserve(6 * MIB),
            "a plain reserve sees the lease"
        );
        assert!(guard.lease(u64::MAX).is_none());
        assert_eq!(guard.current_bytes(), 6 * MIB, "refusals charged nothing");

        drop(first);
        assert_eq!(guard.current_bytes(), 0);
        assert!(guard.lease(6 * MIB).is_some());
    }

    /// A reading taken before the bytes are allocated can't hold them, so a
    /// lease ahead stays counted until it is marked or dropped.
    #[test]
    fn a_lease_ahead_outlives_a_reading_taken_before_its_allocation() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));

        let mut lease = guard.lease_ahead(6 * MIB).expect("6 MiB of 10 MiB fits");
        guard.usage.resample();
        assert_eq!(guard.current_bytes(), 6 * MIB, "still counted");
        assert!(!guard.try_reserve(6 * MIB), "a plain reserve sees it");
        assert!(guard.lease(6 * MIB).is_none(), "a lease sees it");
        assert!(
            guard.lease_ahead(6 * MIB).is_none(),
            "another ahead sees it"
        );
        assert_eq!(guard.current_bytes(), 6 * MIB, "refusals charged nothing");

        lease.mark_allocated();
        lease.mark_allocated();
        assert_eq!(guard.current_bytes(), 6 * MIB, "until the next reading");
        set_current(&dir, 6 * MIB);
        guard.usage.resample();
        assert_eq!(guard.current_bytes(), 6 * MIB, "the reading holds it, once");
        drop(lease);
        set_current(&dir, 0);
        guard.usage.resample();
        assert_eq!(guard.current_bytes(), 0);

        drop(guard.lease_ahead(6 * MIB).expect("room again"));
        assert_eq!(guard.current_bytes(), 0, "dropped with nothing allocated");

        let mut plain = guard.lease(2 * MIB).expect("room");
        plain.mark_allocated();
        drop(plain);
        assert_eq!(guard.current_bytes(), 0, "nothing on another lease");
    }

    /// Two callers together against room for one, by every pair of ways to ask:
    /// one is let in, every round.
    #[test]
    fn two_racing_leases_against_room_for_one_grant_one() {
        let six_mib = 6 * MIB;
        let ask = |guard: &Arc<MemoryGuard>, way: usize| match way {
            0 => guard.lease(six_mib).map(Some),
            1 => guard.lease_ahead(six_mib).map(Some),
            _ => guard.try_reserve(six_mib).then_some(None),
        };
        for round in 0..900 {
            let ways = [round % 3, round / 3 % 3];
            let dir = cgroup_fixture(&[("memory.current", "0\n")]);
            let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));
            let barrier = std::sync::Barrier::new(2);
            let granted: Vec<_> = std::thread::scope(|scope| {
                let racers = ways.map(|way| {
                    let (guard, barrier) = (&guard, &barrier);
                    scope.spawn(move || {
                        barrier.wait();
                        ask(guard, way)
                    })
                });
                racers
                    .into_iter()
                    .filter_map(|racer| racer.join().unwrap())
                    .collect()
            });
            assert_eq!(granted.len(), 1, "{ways:?}: 12 MiB into 10 MiB");
            assert_eq!(guard.current_bytes(), six_mib, "{ways:?}");
        }
    }

    /// A lease is counted throughout the call that marks it allocated.
    #[test]
    fn a_lease_being_marked_keeps_its_room() {
        for _ in 0..400 {
            let dir = cgroup_fixture(&[("memory.current", "0\n")]);
            let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));
            let mut held = guard.lease_ahead(6 * MIB).unwrap();
            let barrier = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| {
                    barrier.wait();
                    held.mark_allocated();
                });
                barrier.wait();
                for _ in 0..50 {
                    assert!(!guard.try_reserve(6 * MIB));
                    assert_eq!(guard.current_bytes(), 6 * MIB);
                }
            });
        }
    }

    /// With no usage source the lease rides the reservation counter, and a
    /// refused one rolls it back.
    #[test]
    fn a_lease_on_the_reservation_counter_returns_its_bytes() {
        let guard = Arc::new(reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        }));

        let lease = guard.lease(600).expect("600 of 1000");
        assert_eq!(guard.reserved_bytes(), 600);
        assert!(guard.lease(600).is_none());
        assert_eq!(guard.reserved_bytes(), 600, "the refusal rolled back");
        drop(lease);
        assert_eq!(guard.reserved_bytes(), 0);
        let mut ahead = guard.lease_ahead(600).expect("600 of 1000");
        ahead.mark_allocated();
        assert_eq!(guard.reserved_bytes(), 600);
        drop(ahead);
        assert_eq!(guard.reserved_bytes(), 0);

        let unchecked = guard.lease_unchecked(1500);
        assert_eq!(guard.reserved_bytes(), 1500, "no limit check");
        drop(unchecked);
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// The lease rides a `Bytes` block: its clones and slices keep it, and the
    /// last one dropped gives the bytes back.
    #[cfg(feature = "bytes")]
    #[test]
    fn a_lease_rides_a_bytes_block_until_its_last_clone_drops() {
        let guard = Arc::new(reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        }));
        let block = bytes::Bytes::from_static(b"0123456789");
        let carried = guard.lease(10).expect("fits").carry(block);
        assert_eq!(&carried[..], b"0123456789");

        let clone = carried.clone();
        let slice = carried.slice(2..5);
        drop(carried);
        drop(clone);
        assert_eq!(
            guard.reserved_bytes(),
            10,
            "the slice still holds the block"
        );
        assert_eq!(&slice[..], b"234");

        drop(slice);
        assert_eq!(guard.reserved_bytes(), 0);
    }

    /// Bytes tied to a lease ahead are allocated, so the next reading holds them
    /// and the lease stops counting beside it.
    #[cfg(feature = "bytes")]
    #[test]
    fn a_carried_lease_ahead_is_counted_once() {
        let dir = cgroup_fixture(&[("memory.current", "0\n")]);
        let guard = Arc::new(ledger_guard(&dir, ONE_WINDOW));
        let lease = guard.lease_ahead(6 * MIB).expect("6 MiB of 10 MiB fits");
        let _carried = lease.carry(bytes::Bytes::from_static(b"x"));
        set_current(&dir, 6 * MIB);
        guard.usage.resample();
        assert_eq!(guard.current_bytes(), 6 * MIB);
    }

    /// Threads take leases, a re-sample counts them, then the same threads
    /// release those leases while racing for the headroom left. The limit
    /// holds every round, and the ledger ends at exactly what was admitted.
    #[test]
    fn concurrent_releases_across_a_resample_hold_the_limit() {
        const THREADS: usize = 8;
        const LEASE: u64 = 512 * 1024;
        const LEASES: u64 = THREADS as u64 * LEASE;
        const SLOT: u64 = 256 * 1024;
        // 10 MiB limit less the 4 MiB of leases the reading counts.
        const SLOTS_THAT_FIT: u64 = (10 * MIB - LEASES) / SLOT;

        for round in 0..100 {
            let dir = cgroup_fixture(&[("memory.current", "0\n")]);
            let guard = ledger_guard(&dir, ONE_WINDOW);
            for _ in 0..THREADS {
                guard.add_bytes(LEASE);
            }
            set_current(&dir, LEASES);
            guard.usage.resample();

            let barrier = std::sync::Barrier::new(THREADS);
            let admitted: u64 = std::thread::scope(|scope| {
                let workers: Vec<_> = (0..THREADS)
                    .map(|_| {
                        scope.spawn(|| {
                            barrier.wait();
                            let mut slots = u64::from(guard.try_reserve(SLOT));
                            guard.release(LEASE);
                            for _ in 0..4 {
                                slots += u64::from(guard.try_reserve(SLOT));
                            }
                            slots
                        })
                    })
                    .collect();
                workers.into_iter().map(|h| h.join().unwrap()).sum()
            });

            assert_eq!(
                admitted, SLOTS_THAT_FIT,
                "round {round}: {admitted} slots of 256 KiB admitted into 6 MiB of headroom"
            );
            assert_eq!(
                guard.current_bytes(),
                LEASES + admitted * SLOT,
                "round {round}: the reading plus exactly what was admitted"
            );
        }
    }

    #[test]
    fn the_ledger_adds_to_what_the_kernel_already_charges() {
        let dir = cgroup_fixture(&[("memory.current", "4194304\n")]); // 4 MiB
        let guard = ledger_guard(&dir, ONE_WINDOW);

        assert_eq!(guard.current_bytes(), 4 * 1024 * 1024);
        assert!(guard.try_reserve(2 * 1024 * 1024));
        assert_eq!(
            guard.current_bytes(),
            6 * 1024 * 1024,
            "4 MiB charged plus 2 MiB admitted against that reading"
        );
    }

    #[test]
    fn reserved_bytes_and_current_bytes_are_different_numbers() {
        let dir = cgroup_fixture(&[("memory.current", "104857600\n")]);
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 536_870_912,
                ..Default::default()
            },
            UsageSource::CgroupV2(dir.path().to_path_buf()),
        );

        guard.add_bytes(4096);
        assert_eq!(
            guard.reserved_bytes(),
            4096,
            "the caller's outstanding lease"
        );
        assert_eq!(
            guard.current_bytes(),
            104_861_696,
            "what the kernel charges, plus the lease taken against that reading"
        );
    }

    #[test]
    fn usage_source_is_named_for_the_init_log() {
        let dir = cgroup_fixture(&[("memory.current", "1024\n")]);
        let guard = MemoryGuard::with_usage_source(
            MemoryGuardConfig {
                limit_bytes: 1000,
                ..Default::default()
            },
            UsageSource::CgroupV2(dir.path().to_path_buf()),
        );
        assert_eq!(guard.usage_source(), "cgroup-v2");

        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            ..Default::default()
        });
        assert_eq!(guard.usage_source(), "reservations");
    }

    // The heap hook is a OnceLock with no reset: its test runs only under nextest.
    static TEST_HEAP: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    fn test_heap_source() -> usize {
        TEST_HEAP.load(Ordering::Relaxed)
    }

    /// A registered heap source is read beside the cgroup and the larger
    /// figure wins, so an allocator that sees only its own bytes never hides
    /// what the kernel charges. With no usage source to read, it is the
    /// reading on its own.
    #[test]
    fn a_heap_source_never_lets_the_guard_see_less_than_the_cgroup() {
        if std::env::var("NEXTEST_EXECUTION_MODE").as_deref() != Ok("process-per-test") {
            eprintln!(
                "skipped: registers a process-global heap source, so it runs only under \
                 cargo nextest's process-per-test mode"
            );
            return;
        }
        assert!(set_heap_source(test_heap_source), "first set wins");
        assert!(
            !set_heap_source(test_heap_source),
            "second set is a no-op (first-wins)"
        );
        let config = || MemoryGuardConfig {
            limit_bytes: 1_000,
            pressure_threshold: 0.8,
            ..Default::default()
        };

        // No usage source: the heap source is the reading, and admission
        // judges it without touching the reservation counter.
        let alone = MemoryGuard::with_usage_source(config(), UsageSource::Reservations);
        assert_eq!(alone.usage_source(), "explicit");
        TEST_HEAP.store(850, Ordering::Relaxed);
        assert_eq!(alone.current_bytes(), 850);
        assert!(alone.under_pressure(), "85% is over the 80% threshold");
        TEST_HEAP.store(900, Ordering::Relaxed);
        assert!(alone.try_reserve(100), "900 + 100 == limit, admitted");
        assert!(!alone.try_reserve(200), "900 + 200 > limit, rejected");
        assert_eq!(
            alone.reserved_bytes(),
            0,
            "counter untouched by try_reserve"
        );

        // With a cgroup: the larger of the two, whichever it is.
        let dir = cgroup_fixture(&[("memory.current", "600\n")]);
        let cgroup = MemoryGuard::with_usage_source(
            config(),
            UsageSource::CgroupV2(dir.path().to_path_buf()),
        );
        assert_eq!(cgroup.usage_source(), "max(explicit,cgroup-v2)");
        // (case, heap source, cgroup, reading, admits 150 more)
        let cases = [
            ("the cgroup sees more", 300, "600", 600, true),
            ("the heap source sees more", 900, "600", 900, false),
            ("the cgroup is near the limit", 100, "900", 900, false),
        ];
        for (name, heap, current, want, admits) in cases {
            TEST_HEAP.store(heap, Ordering::Relaxed);
            std::fs::write(dir.path().join("memory.current"), format!("{current}\n"))
                .expect("write");
            std::thread::sleep(std::time::Duration::from_millis(60)); // past the read cache
            assert_eq!(cgroup.current_bytes(), want, "{name}");
            assert_eq!(cgroup.try_reserve(150), admits, "{name}");
            if admits {
                cgroup.release(150);
            }
        }
    }

    #[test]
    fn effective_auto_limit_caps_at_memory_high() {
        // headroom 0.85 of 1000 = 850. High 600 is lower -> cap at the soft
        // throttle so we shed before the kernel does.
        assert_eq!(effective_auto_limit(1000, 0.85, Some(600)), 600);
        // high above the headroom limit -> headroom wins (no change).
        assert_eq!(effective_auto_limit(1000, 0.85, Some(900)), 850);
        // no memory.high in force -> headroom limit.
        assert_eq!(effective_auto_limit(1000, 0.85, None), 850);
    }

    #[test]
    fn test_config_defaults() {
        let config = MemoryGuardConfig::default();
        assert_eq!(config.limit_bytes, 0);
        assert!((config.pressure_threshold - 0.80).abs() < 0.001);
        assert!((config.cgroup_headroom - 0.85).abs() < 0.001);
    }

    #[test]
    fn test_from_env_raw_defaults_when_unset() {
        // With no env vars set, should return defaults
        let config = MemoryGuardConfig::from_env_raw("TEST_MG_UNSET");
        assert_eq!(config.limit_bytes, 0);
        assert!((config.pressure_threshold - 0.80).abs() < 0.001);
        assert!((config.cgroup_headroom - 0.85).abs() < 0.001);
    }

    #[test]
    fn test_env_parsed_helper() {
        // env_parsed returns None for unset vars
        assert!(env_parsed::<u64>("NONEXISTENT_PREFIX_XYZ", "FOO").is_none());
        assert!(env_parsed::<f64>("NONEXISTENT_PREFIX_XYZ", "BAR").is_none());
    }

    #[test]
    fn test_guard_with_explicit_config_overrides() {
        // Simulates what from_env would produce with overrides
        let config = MemoryGuardConfig {
            limit_bytes: 2_147_483_648,
            pressure_threshold: 0.75,
            cgroup_headroom: 0.90,
        };
        let guard = MemoryGuard::new(config);
        assert_eq!(guard.limit_bytes(), 2_147_483_648);
    }

    /// A set limit is the process's, so no slice's usage counts against it.
    #[test]
    fn a_set_limit_reads_no_slice() {
        let dir = tempfile::tempdir().unwrap();
        let slice = dir.path().join("a.slice");
        std::fs::create_dir(&slice).unwrap();
        std::fs::write(slice.join("memory.max"), "1048576\n").unwrap();
        std::fs::write(slice.join("memory.current"), "4096\n").unwrap();
        let cgroups = Cgroups::find(dir.path(), "0::/a.slice\n");
        for (limit_bytes, reads_slice) in [(2_147_483_648, false), (0, true)] {
            let config = MemoryGuardConfig {
                limit_bytes,
                ..MemoryGuardConfig::default()
            };
            let guard = MemoryGuard::in_cgroups(config, &cgroups);
            let slice = UsageSource::CgroupV2(slice.clone());
            let sources = guard.usage.sources();
            assert_eq!(sources.contains(&&slice), reads_slice, "{limit_bytes}");
        }
    }

    #[test]
    fn test_guard_with_custom_headroom() {
        // 85% headroom on 1 GiB = 870 MiB effective
        let config = MemoryGuardConfig {
            limit_bytes: 0, // auto-detect
            pressure_threshold: 0.80,
            cgroup_headroom: 0.85,
        };
        let guard = MemoryGuard::new(config);
        // Auto-detected, so limit should be 85% of system/cgroup memory
        assert!(guard.limit_bytes() > 0);
    }

    #[test]
    fn test_validate_accepts_defaults_and_rejects_bad_fractions() {
        assert!(MemoryGuardConfig::default().validate().is_ok());

        for bad in [0.0, -0.1, 1.5, f64::NAN, f64::INFINITY] {
            let cfg = MemoryGuardConfig {
                pressure_threshold: bad,
                ..Default::default()
            };
            assert!(
                cfg.validate().is_err(),
                "pressure_threshold={bad} must be rejected"
            );
            let cfg = MemoryGuardConfig {
                cgroup_headroom: bad,
                ..Default::default()
            };
            assert!(
                cfg.validate().is_err(),
                "cgroup_headroom={bad} must be rejected"
            );
        }
    }

    #[test]
    fn test_new_clamps_invalid_config_no_divide_by_zero() {
        // A zero/NaN headroom with auto-detect could yield a zero limit ->
        // divide-by-zero. A zero pressure_threshold would make every ratio
        // "over". new() must clamp to safe defaults and keep ratios finite.
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 0,
            pressure_threshold: 0.0,
            cgroup_headroom: 0.0,
        });
        assert!(guard.limit_bytes() >= 1, "limit floored at >=1");
        guard.add_bytes(10);
        assert!(
            guard.pressure_ratio().is_finite(),
            "pressure ratio must be finite, not div-by-zero"
        );
    }

    #[test]
    fn test_new_with_nan_threshold_is_finite() {
        let guard = reservation_guard(MemoryGuardConfig {
            limit_bytes: 1000,
            pressure_threshold: f64::NAN,
            cgroup_headroom: f64::NAN,
        });
        assert_eq!(guard.limit_bytes(), 1000);
        guard.add_bytes(900);
        // Clamped threshold (0.8 default) -> 90% is over -> under pressure.
        assert!(guard.under_pressure());
    }

    #[test]
    fn test_auto_detect_limit() {
        // With limit_bytes = 0, should auto-detect from system
        let guard = MemoryGuard::new(MemoryGuardConfig::default());
        assert!(
            guard.limit_bytes() > 0,
            "auto-detected limit should be positive"
        );
        // Should be less than total system memory (headroom applied)
    }
}
