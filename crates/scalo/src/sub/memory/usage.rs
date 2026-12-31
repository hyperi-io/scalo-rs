// Project:   scalo
// File:      crates/scalo/src/sub/memory/usage.rs
// Purpose:   Where the memory guard reads this process's memory usage from
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Process memory usage, read from what the kernel charges.
//!
//! The OOM killer acts on what the cgroup charges, so that is what the guard
//! reads by default. An allocator statistic is not equivalent: it is
//! blind to everything the allocator did not hand out (thread stacks, mmap'd
//! buffers, pages jemalloc retains after a free), and it is unavailable at all
//! unless the application installs a tracking `#[global_allocator]` and
//! registers it with [`set_heap_source`](super::set_heap_source).
//!
//! A cgroup reading is the working set kubelet evicts on: the usage less the
//! inactive page cache in `memory.stat`, which the kernel reclaims before it
//! kills anything.
//!
//! Six sources, tried in that order of fidelity to the kill decision:
//!
//! - **cgroup v2** `memory.current` less `inactive_file`. A guard that finds its
//!   own limit reads every cgroup with one, and goes by the least room.
//! - **cgroup v1** `memory.usage_in_bytes` less `total_inactive_file`.
//! - **`/proc/self/status`** `VmRSS` -- this process alone, for a Linux host
//!   running no cgroup memory controller, or with no limit on this process.
//! - **working set** -- this process's resident pages on Windows, from
//!   `GetProcessMemoryInfo`.
//! - **task info** -- this process's resident size on macOS, from
//!   `proc_pidinfo(PROC_PIDTASKINFO)`.
//! - **reservations** -- the guard's own outstanding leases, which is all that
//!   is left where the OS exposes none of the above.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use crate::cgroup::Cgroups;

/// cgroup v1 memory-controller root.
const CGROUP_V1_MEMORY_ROOT: &str = "/sys/fs/cgroup/memory";

/// procfs directory for the calling process.
const PROC_SELF: &str = "/proc/self";

/// How long one usage reading is reused before the file is read again.
///
/// The guard is sampled per payload on the receive path, so an uncached read
/// would put a syscall in front of every request. The kernel charges memory in
/// per-CPU batches, so a reading is approximate below this interval anyway.
const CACHE_INTERVAL: Duration = Duration::from_millis(50);

/// Where a [`MemoryGuard`](super::MemoryGuard) reads this process's memory
/// usage from. A guard finds its own. Pass one explicitly to
/// [`MemoryGuard::with_usage_source`](super::MemoryGuard::with_usage_source)
/// to pin it (a test fixture directory, or a host where detection is wrong).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UsageSource {
    /// cgroup v2 `memory.current` under this root.
    CgroupV2(PathBuf),
    /// cgroup v1 `memory.usage_in_bytes` under this root.
    CgroupV1(PathBuf),
    /// `VmRSS` from the `status` file under this procfs directory.
    ProcStatus(PathBuf),
    /// This process's working set on Windows. Reads nothing on any other OS.
    WorkingSet,
    /// This process's resident size on macOS. Reads nothing on any other OS.
    TaskInfo,
    /// The guard's own outstanding reservations -- sees only what callers
    /// reserved and released by hand, never the process's real usage.
    Reservations,
}

impl UsageSource {
    /// Resolve the source, preferring the number the OOM killer acts on: a
    /// container's own cgroup, else this process. A guard with no limit set
    /// reads a systemd service's cgroups instead.
    #[must_use]
    pub fn detect() -> Self {
        Self::detect_in(
            Cgroups::own().root(),
            Path::new(CGROUP_V1_MEMORY_ROOT),
            Path::new(PROC_SELF),
        )
    }

    fn detect_in(v2_root: &Path, v1_root: &Path, proc_self: &Path) -> Self {
        [
            Self::CgroupV2(v2_root.to_path_buf()),
            Self::CgroupV1(v1_root.to_path_buf()),
            Self::ProcStatus(proc_self.to_path_buf()),
            Self::WorkingSet,
            Self::TaskInfo,
        ]
        .into_iter()
        .find(|source| source.read().is_some())
        .unwrap_or(Self::Reservations)
    }

    /// Short name for the init log line.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::CgroupV2(_) => "cgroup-v2",
            Self::CgroupV1(_) => "cgroup-v1",
            Self::ProcStatus(_) => "proc-status",
            Self::WorkingSet => "working-set",
            Self::TaskInfo => "task-info",
            Self::Reservations => "reservations",
        }
    }

    /// Current usage in bytes, or `None` for [`Self::Reservations`], for an
    /// OS source off its own OS, and for a file that has become unreadable
    /// since detection.
    #[must_use]
    pub fn read(&self) -> Option<u64> {
        match self {
            Self::CgroupV2(root) => working_set(root, "memory.current", "inactive_file"),
            Self::CgroupV1(root) => {
                working_set(root, "memory.usage_in_bytes", "total_inactive_file")
            }
            Self::ProcStatus(root) => read_vm_rss(root),
            Self::WorkingSet => process_working_set(),
            Self::TaskInfo => task_resident_size(),
            Self::Reservations => None,
        }
    }
}

/// The cgroup's usage less its inactive page cache, which the kernel reclaims
/// before it OOM-kills: kubelet's working set. The plain usage where
/// `memory.stat` is unreadable.
fn working_set(root: &Path, usage_file: &str, inactive_key: &str) -> Option<u64> {
    let usage = read_u64_file(&root.join(usage_file))?;
    let inactive = std::fs::read_to_string(root.join("memory.stat"))
        .ok()
        .and_then(|stat| {
            stat.lines()
                .filter_map(|line| line.split_once(' '))
                .find(|(key, _)| *key == inactive_key)
                .and_then(|(_, value)| value.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);
    Some(usage.saturating_sub(inactive))
}

fn read_u64_file(path: &Path) -> Option<u64> {
    std::fs::read_to_string(path)
        .ok()?
        .trim()
        .parse::<u64>()
        .ok()
}

/// Parse `VmRSS:    193456 kB` out of a procfs `status` file.
///
/// The kernel reports this field in kB whatever the page size, so there is no
/// page-size constant to get wrong on a 16K or 64K kernel.
fn read_vm_rss(proc_self: &Path) -> Option<u64> {
    let content = std::fs::read_to_string(proc_self.join("status")).ok()?;
    let line = content.lines().find(|l| l.starts_with("VmRSS:"))?;
    let kb = line.split_whitespace().nth(1)?.parse::<u64>().ok()?;
    kb.checked_mul(1024)
}

/// The pages Windows holds resident for this process.
#[cfg(windows)]
#[allow(unsafe_code, reason = "a Windows API call")]
fn process_working_set() -> Option<u64> {
    use windows::Win32::System::ProcessStatus::{GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS};
    use windows::Win32::System::Threading::GetCurrentProcess;

    let size = u32::try_from(size_of::<PROCESS_MEMORY_COUNTERS>()).ok()?;
    let mut counters = PROCESS_MEMORY_COUNTERS::default();
    // SAFETY: the pseudo-handle GetCurrentProcess returns needs no closing, and
    // `counters` is a live struct of the `size` bytes the call may write.
    unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &raw mut counters, size) }.ok()?;
    u64::try_from(counters.WorkingSetSize).ok()
}

#[cfg(not(windows))]
fn process_working_set() -> Option<u64> {
    None
}

/// This process's resident size, the figure macOS `task_info` reports.
#[cfg(target_os = "macos")]
#[allow(unsafe_code, reason = "a libc call")]
fn task_resident_size() -> Option<u64> {
    let pid = libc::c_int::try_from(std::process::id()).ok()?;
    let size = libc::c_int::try_from(size_of::<libc::proc_taskinfo>()).ok()?;
    // SAFETY: proc_taskinfo holds integers only, so all-zero bytes are a valid
    // value, and proc_pidinfo writes at most `size` bytes into it.
    let (written, info) = unsafe {
        let mut info: libc::proc_taskinfo = std::mem::zeroed();
        let written =
            libc::proc_pidinfo(pid, libc::PROC_PIDTASKINFO, 0, (&raw mut info).cast(), size);
        (written, info)
    };
    (written == size).then_some(info.pti_resident_size)
}

#[cfg(not(target_os = "macos"))]
fn task_resident_size() -> Option<u64> {
    None
}

/// Bytes let in that the last usage reading may not hold yet.
///
/// A plain charge names no lease, so a release is spent on the oldest one. One
/// made before a reading and released after it then leaves the ledger alone,
/// because the reading already counts it. A lease keeps the number of the
/// reading it was charged under, for the same reason.
#[derive(Debug, Default)]
struct Ledger {
    /// The number of the last reading.
    reading: u64,
    /// Plain charges from before it that aren't released, which it counts.
    counted: u64,
    /// Plain charges since.
    plain: u64,
    /// What leases took since, and still hold.
    leased: u64,
    /// Leased ahead of its allocation, so no reading holds it.
    ahead: u64,
}

impl Ledger {
    fn total(&self) -> u64 {
        self.plain
            .saturating_add(self.leased)
            .saturating_add(self.ahead)
    }
}

/// How an admission is charged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Admission {
    Plain,
    Lease,
    Ahead,
}

/// What the process uses, by each source that can be read.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Usage {
    pub(crate) sampled: Option<u64>,
    /// A live figure, which holds everything but what is leased ahead.
    pub(crate) heap: Option<u64>,
}

/// A [`UsageSource`] plus the short-interval cache that keeps its file read off
/// the per-payload path.
pub(crate) struct UsageReader {
    /// The first is the one a log names.
    levels: Vec<Level>,
    /// How long one reading is reused: [`CACHE_INTERVAL`] outside tests.
    interval: Duration,
    started: Instant,
    cached_bytes: AtomicU64,
    cached_at_nanos: AtomicU64,
    /// False until the first successful read, so a cold reader never serves 0.
    primed: AtomicBool,
    /// Bytes admitted since the cached sample. The kernel figure is up to
    /// [`CACHE_INTERVAL`] stale, and a burst inside one interval would otherwise
    /// be admitted against a reading from before it. One lock holds every kind
    /// of charge, so no two callers are let into the same room.
    ledger: parking_lot::Mutex<Ledger>,
    /// [`Ledger::total`] and `ahead` as they last were, for readers that charge
    /// nothing.
    total: AtomicU64,
    ahead: AtomicU64,
    /// File reads taken, so a test can count them.
    #[cfg(test)]
    samples: std::sync::atomic::AtomicUsize,
}

/// Never read, in [`Level::last`].
const UNREAD: u64 = u64::MAX;

/// A source, and how much higher its limit is than the lowest one.
struct Level {
    source: UsageSource,
    higher: u64,
    /// Its last good reading, or [`UNREAD`].
    last: AtomicU64,
}

impl Level {
    const fn new(source: UsageSource, higher: u64) -> Self {
        let last = AtomicU64::new(UNREAD);
        Self {
            source,
            higher,
            last,
        }
    }

    /// Usage against the lowest limit: what it holds past the difference, so
    /// that the room left is the same. A failed read keeps the last good one,
    /// because usage that drops out would let in more than there is room for.
    fn usage(&self) -> Option<u64> {
        if let Some(bytes) = self.source.read() {
            self.last.store(bytes, Ordering::Relaxed);
        }
        let last = self.last.load(Ordering::Relaxed);
        (last != UNREAD).then(|| last.saturating_sub(self.higher))
    }
}

impl UsageReader {
    pub(crate) fn new(source: UsageSource) -> Self {
        Self::with_interval(source, CACHE_INTERVAL)
    }

    /// A reader for a guard with `limit`, the lowest of the limits on `cgroups`
    /// and the host's memory. It reads every cgroup that has a limit, and answers
    /// for the one with the least room. `process` counts against `limit` where no
    /// cgroup with that limit can be read.
    pub(crate) fn under(
        cgroups: &Cgroups,
        limit: u64,
        headroom: f64,
        process: UsageSource,
    ) -> Self {
        let mut levels: Vec<Level> = cgroups
            .held_under(headroom)
            .into_iter()
            .map(|(most, at)| {
                let source = UsageSource::CgroupV2(at.to_path_buf());
                Level::new(source, most.saturating_sub(limit))
            })
            .collect();
        let has_lowest = |level: &Level| level.higher == 0 && level.usage().is_some();
        if !levels.iter().any(has_lowest) {
            levels.insert(0, Level::new(process, 0));
        }
        Self::with_levels(levels, CACHE_INTERVAL)
    }

    /// A reader that reuses each reading for `interval`, so a test decides
    /// when the next sample is taken rather than the host's scheduler.
    pub(crate) fn with_interval(source: UsageSource, interval: Duration) -> Self {
        Self::with_levels(vec![Level::new(source, 0)], interval)
    }

    fn with_levels(levels: Vec<Level>, interval: Duration) -> Self {
        let reader = Self {
            levels,
            interval,
            started: Instant::now(),
            cached_bytes: AtomicU64::new(0),
            cached_at_nanos: AtomicU64::new(0),
            primed: AtomicBool::new(false),
            ledger: parking_lot::Mutex::default(),
            total: AtomicU64::new(0),
            ahead: AtomicU64::new(0),
            #[cfg(test)]
            samples: std::sync::atomic::AtomicUsize::new(0),
        };
        reader.sample();
        reader
    }

    pub(crate) fn source(&self) -> &UsageSource {
        &self.levels[0].source
    }

    #[cfg(test)]
    pub(super) fn sources(&self) -> Vec<&UsageSource> {
        self.levels.iter().map(|level| &level.source).collect()
    }

    /// Current usage, re-read at most once per interval.
    ///
    /// When the cached reading goes stale, the one thread whose compare-exchange
    /// moves the timestamp on reads the file and clears the ledger. Every other
    /// thread serves the cached reading for the rest of that window, so a burst
    /// crossing the boundary costs one file read and one ledger clear, not one
    /// each.
    pub(crate) fn read(&self) -> Option<u64> {
        if !self.primed.load(Ordering::Acquire) {
            return self.sample();
        }
        let cached_at = self.cached_at_nanos.load(Ordering::Relaxed);
        let now = self.elapsed_nanos();
        if Duration::from_nanos(now.saturating_sub(cached_at)) < self.interval {
            return Some(self.cached_bytes.load(Ordering::Relaxed));
        }
        let elected = self
            .cached_at_nanos
            .compare_exchange(cached_at, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok();
        if elected {
            return self.sample();
        }
        Some(self.cached_bytes.load(Ordering::Relaxed))
    }

    /// Kernel sample plus what has been admitted against it since.
    ///
    /// A reader that sees the reader primed also sees the reading that primed
    /// it (`Release` on the flag, `Acquire` on its loads). The sample and the
    /// ledger are still separate atomics, not one record: a reader landing
    /// between a sampler's mark and its new reading takes the previous reading
    /// against an empty ledger, an under-count that lasts until the reading
    /// lands. Electing one sampler per window keeps that to one gap a window.
    pub(crate) fn estimate(&self) -> Option<u64> {
        let sampled = self.read()?;
        Some(sampled.saturating_add(self.ledger()))
    }

    /// Change the ledger, and what readers see of it.
    fn charge<T>(&self, change: impl FnOnce(&mut Ledger) -> T) -> T {
        let mut ledger = self.ledger.lock();
        let changed = change(&mut ledger);
        self.total.store(ledger.total(), Ordering::Release);
        self.ahead.store(ledger.ahead, Ordering::Release);
        changed
    }

    /// Charge an admission to the ledger, until the next sample sees it.
    pub(crate) fn admit(&self, bytes: u64) {
        self.charge(|ledger| ledger.plain = ledger.plain.saturating_add(bytes));
    }

    /// Charge an admission only if each source of `usage`, with what it doesn't
    /// hold yet and this charge, stays within `limit`. Returns the number of the
    /// reading it was charged under. A refusal charges nothing.
    pub(crate) fn try_admit(
        &self,
        admission: Admission,
        usage: Usage,
        bytes: u64,
        limit: u64,
    ) -> Option<u64> {
        self.charge(|ledger| {
            let fits = |used: Option<u64>, missing: u64| {
                used.is_none_or(|used| used.saturating_add(missing).saturating_add(bytes) <= limit)
            };
            if !fits(usage.sampled, ledger.total()) || !fits(usage.heap, ledger.ahead) {
                return None;
            }
            let charged = match admission {
                Admission::Plain => &mut ledger.plain,
                Admission::Lease => &mut ledger.leased,
                Admission::Ahead => &mut ledger.ahead,
            };
            *charged = charged.saturating_add(bytes);
            Some(ledger.reading)
        })
    }

    /// Bytes leased ahead of their allocation.
    pub(crate) fn ahead(&self) -> u64 {
        self.ahead.load(Ordering::Acquire)
    }

    /// Give back `bytes` leased ahead.
    pub(crate) fn end_ahead(&self, bytes: u64) {
        self.charge(|ledger| ledger.ahead = ledger.ahead.saturating_sub(bytes));
    }

    /// `bytes` leased ahead are allocated, so the next reading holds them.
    /// Returns the number of the current one.
    pub(crate) fn mark_allocated(&self, bytes: u64) -> u64 {
        self.charge(|ledger| {
            ledger.ahead = ledger.ahead.saturating_sub(bytes);
            ledger.leased = ledger.leased.saturating_add(bytes);
            ledger.reading
        })
    }

    /// Charge a lease `bytes` with no limit, and return the number of the
    /// reading it was charged under.
    pub(crate) fn admit_lease(&self, bytes: u64) -> u64 {
        self.charge(|ledger| {
            ledger.leased = ledger.leased.saturating_add(bytes);
            ledger.reading
        })
    }

    /// Give back a lease's `bytes`, unless a reading since holds them.
    pub(crate) fn end_lease(&self, bytes: u64, reading: u64) {
        self.charge(|ledger| {
            if ledger.reading == reading {
                ledger.leased = ledger.leased.saturating_sub(bytes);
            }
        });
    }

    /// Discharge released bytes, oldest charge first, never more than is
    /// outstanding.
    pub(crate) fn forget(&self, bytes: u64) {
        self.charge(|ledger| {
            let newer = bytes.saturating_sub(ledger.counted);
            ledger.counted = ledger.counted.saturating_sub(bytes);
            ledger.plain = ledger.plain.saturating_sub(newer);
        });
    }

    /// Bytes charged since the cached sample and not yet released.
    fn ledger(&self) -> u64 {
        self.total.load(Ordering::Acquire)
    }

    fn sample(&self) -> Option<u64> {
        #[cfg(test)]
        self.samples.fetch_add(1, Ordering::Relaxed);
        // Marked before the file read, not after: an admission landing between
        // the two is then double-counted rather than dropped, and over-counting
        // brakes early where an under-count is the overshoot that OOM-kills.
        self.charge(|ledger| {
            ledger.reading += 1;
            ledger.counted = ledger.counted.saturating_add(ledger.plain);
            ledger.plain = 0;
            ledger.leased = 0;
        });
        let bytes = self.levels.iter().filter_map(Level::usage).max()?;
        self.cached_bytes.store(bytes, Ordering::Relaxed);
        self.cached_at_nanos
            .store(self.elapsed_nanos(), Ordering::Relaxed);
        // Release: a reader that sees the flag set sees the reading above.
        self.primed.store(true, Ordering::Release);
        Some(bytes)
    }

    fn elapsed_nanos(&self) -> u64 {
        u64::try_from(self.started.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    /// Take a fresh sample now, as the reader elected at a window boundary does.
    #[cfg(test)]
    pub(super) fn resample(&self) -> Option<u64> {
        self.sample()
    }
}

/// The OS source that reads this process's resident memory where the tests
/// run, or `None` on Linux, where procfs and the cgroup cover it.
#[cfg(test)]
pub(super) fn native_process_source() -> Option<UsageSource> {
    if cfg!(windows) {
        Some(UsageSource::WorkingSet)
    } else if cfg!(target_os = "macos") {
        Some(UsageSource::TaskInfo)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write `name`->`contents` files into a fresh temp dir and return it.
    /// Real files on disk -- the readers do real `fs::read_to_string`.
    fn fixture(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, contents) in files {
            std::fs::write(dir.path().join(name), contents).expect("write fixture");
        }
        dir
    }

    #[test]
    fn detect_prefers_cgroup_v2_over_v1_over_proc_status() {
        let v2 = fixture(&[("memory.current", "198299648\n")]);
        let v1 = fixture(&[("memory.usage_in_bytes", "123\n")]);
        let proc_self = fixture(&[("status", "VmRSS:\t  1024 kB\n")]);

        assert_eq!(
            UsageSource::detect_in(v2.path(), v1.path(), proc_self.path()),
            UsageSource::CgroupV2(v2.path().to_path_buf())
        );

        let no_v2 = fixture(&[]);
        assert_eq!(
            UsageSource::detect_in(no_v2.path(), v1.path(), proc_self.path()),
            UsageSource::CgroupV1(v1.path().to_path_buf())
        );

        let no_v1 = fixture(&[]);
        assert_eq!(
            UsageSource::detect_in(no_v2.path(), no_v1.path(), proc_self.path()),
            UsageSource::ProcStatus(proc_self.path().to_path_buf())
        );

        let no_proc = fixture(&[]);
        assert_eq!(
            UsageSource::detect_in(no_v2.path(), no_v1.path(), no_proc.path()),
            native_process_source().unwrap_or(UsageSource::Reservations),
            "no cgroup or procfs -> the OS's own figure, else reservations only"
        );
    }

    /// The cgroup with the least room under its own limit decides, whichever has
    /// the lowest limit.
    #[test]
    fn the_cgroup_with_the_least_room_decides() {
        // (the limit, the service's usage, its slice's, the reading)
        for (limit, service, slice, want) in [
            (512, "200", 280, 200),
            // 100 of the slice's 600 left, and 312 of the service's 512.
            (512, "200", 500, 412),
            (512, "500", 510, 500),
            (512, "200", 700, 612),
            // The host's memory is the limit, so the process counts against it.
            (300, "200", 280, 50),
            (300, "200", 400, 100),
            // The service's usage can't be read.
            (512, "", 500, 412),
            (512, "", 100, 50),
        ] {
            let at = "a.slice/app.service";
            let dir = fixture(&[]);
            std::fs::create_dir_all(dir.path().join(at)).unwrap();
            for (file, bytes) in [
                (format!("{at}/memory.max"), "512".to_owned()),
                (format!("{at}/memory.current"), service.to_owned()),
                ("a.slice/memory.max".to_owned(), "600".to_owned()),
                ("a.slice/memory.current".to_owned(), slice.to_string()),
            ] {
                std::fs::write(dir.path().join(file), format!("{bytes}\n")).unwrap();
            }
            let process = fixture(&[("memory.current", "50\n")]);
            let process = UsageSource::CgroupV2(process.path().to_path_buf());
            let cgroups = Cgroups::find(dir.path(), &format!("0::/{at}\n"));
            let reader = UsageReader::under(&cgroups, limit, 1.0, process);
            assert_eq!(reader.read(), Some(want), "{limit} {service} {slice}");
        }
    }

    /// A cgroup that can't be read at the start counts once it can, and one that
    /// stops keeps its last figure beside the others.
    #[test]
    fn each_cgroup_keeps_its_own_last_reading() {
        let at = "a.slice/app.service";
        let dir = fixture(&[]);
        std::fs::create_dir_all(dir.path().join(at)).unwrap();
        let write = |file: &str, bytes: &str| {
            std::fs::write(dir.path().join(file), bytes).unwrap();
        };
        write("a.slice/app.service/memory.max", "512\n");
        write("a.slice/app.service/memory.current", "400\n");
        write("a.slice/memory.max", "600\n");
        let cgroups = Cgroups::find(dir.path(), &format!("0::/{at}\n"));
        let reader = UsageReader::under(&cgroups, 512, 1.0, UsageSource::Reservations);
        assert_eq!(reader.resample(), Some(400));

        write("a.slice/memory.current", "590\n");
        assert_eq!(reader.resample(), Some(502), "88 less than the slice holds");

        write("a.slice/memory.current", "100\n");
        std::fs::remove_file(dir.path().join(at).join("memory.current")).unwrap();
        assert_eq!(reader.resample(), Some(400), "the service's last reading");
    }

    /// Each cgroup source reads its usage file less the reclaimable page
    /// cache in `memory.stat`, kubelet's working set, and the plain usage
    /// where there is no stat file.
    #[test]
    fn cgroup_sources_read_the_working_set() {
        let v2_stat = "anon 1000\nfile 9000\ninactive_file 6000\nactive_file 3000\n";
        let v1_stat = "cache 9000\ninactive_file 1\ntotal_inactive_file 6000\n";
        let cases: [(&str, bool, &[(&str, &str)], u64); 5] = [
            (
                "v2 no stat",
                true,
                &[("memory.current", "198299648\n")],
                198_299_648,
            ),
            (
                "v2 page cache",
                true,
                &[("memory.current", "10000\n"), ("memory.stat", v2_stat)],
                4000,
            ),
            (
                "v2 stat over usage",
                true,
                &[("memory.current", "10\n"), ("memory.stat", v2_stat)],
                0,
            ),
            (
                "v1 no stat",
                false,
                &[("memory.usage_in_bytes", "4096\n")],
                4096,
            ),
            (
                "v1 page cache",
                false,
                &[
                    ("memory.usage_in_bytes", "10000\n"),
                    ("memory.stat", v1_stat),
                ],
                4000,
            ),
        ];
        for (name, v2, files, want) in cases {
            let dir = fixture(files);
            let root = dir.path().to_path_buf();
            let source = if v2 {
                UsageSource::CgroupV2(root)
            } else {
                UsageSource::CgroupV1(root)
            };
            assert_eq!(source.read(), Some(want), "{name}");
        }

        assert_eq!(UsageSource::Reservations.read(), None);
    }

    #[test]
    fn vm_rss_is_parsed_as_kilobytes() {
        let proc_self = fixture(&[(
            "status",
            "Name:\tscalo\nVmPeak:\t  999999 kB\nVmRSS:\t  193456 kB\nThreads:\t8\n",
        )]);
        assert_eq!(
            UsageSource::ProcStatus(proc_self.path().to_path_buf()).read(),
            Some(193_456 * 1024)
        );
    }

    /// Each per-process source reads the running process on its own OS and
    /// nothing anywhere else. The guard tests cover the figure growing.
    #[test]
    fn process_sources_read_only_on_their_own_os() {
        let cases = [
            (
                UsageSource::ProcStatus(PathBuf::from(PROC_SELF)),
                cfg!(target_os = "linux"),
            ),
            (UsageSource::WorkingSet, cfg!(windows)),
            (UsageSource::TaskInfo, cfg!(target_os = "macos")),
        ];
        for (source, own_os) in cases {
            let name = source.name();
            match (source.read(), own_os) {
                (Some(bytes), true) => assert!(
                    bytes > 512 * 1024,
                    "{name}: a running Rust test process holds more than 512 KiB, got {bytes}"
                ),
                (None, false) => {}
                (reading, own_os) => panic!("{name}: read {reading:?}, own OS {own_os}"),
            }
        }
    }

    #[test]
    fn reader_reuses_a_reading_within_the_cache_interval() {
        let dir = fixture(&[("memory.current", "1000\n")]);
        let source = || UsageSource::CgroupV2(dir.path().to_path_buf());
        // An hour-long window, so a runner stalled between two reads cannot expire it.
        let held = UsageReader::with_interval(source(), Duration::from_secs(3600));
        let reader = UsageReader::new(source());
        assert_eq!(held.read(), Some(1000));
        assert_eq!(reader.read(), Some(1000));

        std::fs::write(dir.path().join("memory.current"), "2000\n").expect("rewrite");
        assert_eq!(
            held.read(),
            Some(1000),
            "a fresh reading is served from the cache, not re-read"
        );

        std::thread::sleep(CACHE_INTERVAL + Duration::from_millis(10));
        assert_eq!(reader.read(), Some(2000), "past the interval it re-reads");
    }

    #[test]
    fn reader_keeps_the_last_good_reading_when_the_file_goes_away() {
        let dir = fixture(&[("memory.current", "1000\n")]);
        let reader = UsageReader::new(UsageSource::CgroupV2(dir.path().to_path_buf()));
        assert_eq!(reader.read(), Some(1000));

        std::fs::remove_file(dir.path().join("memory.current")).expect("remove");
        std::thread::sleep(CACHE_INTERVAL + Duration::from_millis(10));
        assert_eq!(
            reader.read(),
            Some(1000),
            "an unreadable file must not disarm the guard"
        );
    }

    /// A burst of readers crossing the interval boundary together elects one
    /// sampler: one file read and one ledger clear for the window, not one each.
    #[test]
    fn a_burst_across_the_boundary_reads_the_file_once() {
        let dir = fixture(&[("memory.current", "1000\n")]);
        let reader = UsageReader::new(UsageSource::CgroupV2(dir.path().to_path_buf()));
        assert_eq!(
            reader.samples.load(Ordering::Relaxed),
            1,
            "the priming read"
        );

        std::fs::write(dir.path().join("memory.current"), "2000\n").expect("rewrite");
        std::thread::sleep(CACHE_INTERVAL + Duration::from_millis(10));

        let threads = 16;
        let barrier = std::sync::Barrier::new(threads);
        let started = Instant::now();
        let readings: Vec<Option<u64>> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        reader.read()
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        // A burst a loaded host stretches past one window may open a second.
        let windows = 1 + started.elapsed().as_nanos() / CACHE_INTERVAL.as_nanos();

        let burst_reads = reader.samples.load(Ordering::Relaxed) - 1;
        assert!(
            burst_reads >= 1 && burst_reads as u128 <= windows,
            "{burst_reads} file reads across {windows} window(s), from {threads} readers: \
             {readings:?}"
        );
        assert!(
            readings.iter().all(|r| matches!(r, Some(1000 | 2000))),
            "every reader served a real reading: {readings:?}"
        );
        assert_eq!(reader.read(), Some(2000), "the elected read landed");
    }

    #[test]
    fn try_admit_charges_only_what_fits() {
        let reader = UsageReader::new(UsageSource::Reservations);
        let try_admit = |sampled, bytes, limit| {
            let usage = Usage {
                sampled: Some(sampled),
                heap: None,
            };
            let admitted = reader.try_admit(Admission::Plain, usage, bytes, limit);
            admitted.is_some()
        };
        assert!(try_admit(0, 6, 10));
        assert!(!try_admit(0, 5, 10), "6 + 5 is over 10");
        assert!(
            try_admit(0, 4, 10),
            "the refusal charged nothing, so 6 + 4 fits exactly"
        );
        assert!(
            !try_admit(0, u64::MAX, 10),
            "10 + u64::MAX saturates rather than wrapping back under the limit"
        );
        assert!(!try_admit(1, 0, 10), "a reading of 1 over a full ledger");
        assert_eq!(reader.ledger(), 10);
    }

    #[test]
    fn forget_never_releases_more_than_is_outstanding() {
        let reader = UsageReader::new(UsageSource::Reservations);
        reader.admit(4);
        reader.forget(10);
        assert_eq!(reader.ledger(), 0);
        reader.admit(3);
        assert_eq!(
            reader.ledger(),
            3,
            "the excess release left no credit against a later charge"
        );
    }

    #[test]
    fn reader_on_reservations_reads_nothing() {
        let reader = UsageReader::new(UsageSource::Reservations);
        assert_eq!(reader.read(), None);
        assert_eq!(reader.source().name(), "reservations");
    }
}
