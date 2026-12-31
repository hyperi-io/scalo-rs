// Project:   scalo
// File:      crates/scalo/src/sub/memory/cgroup.rs
// Purpose:   Cgroup-aware memory limit + pressure detection
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Cgroup-aware memory limit and pressure detection.
//!
//! Three signals, the first two from the process's own cgroup and those above
//! it, the third from its own alone (what the kernel/OOM-killer act on, not
//! host-wide `used/total`):
//!
//! - **limit** (`memory.max`): the hard ceiling -- crossing it is an OOM-kill.
//! - **high** (`memory.high`): the soft throttle -- the kernel reclaims hard
//!   and throttles allocations here, BEFORE the OOM-kill. Shedding before it
//!   avoids a latency cliff.
//! - **PSI** (`memory.pressure` `some avg10`): the earliest signal -- the
//!   fraction of the last 10s in which a task stalled waiting on memory. It
//!   rises on reclaim/thrash before byte ratios cross a threshold.

use std::fs;
use std::path::Path;

use super::usage::UsageSource;
use crate::cgroup::Cgroups;

/// Detect the memory limit for this process.
///
/// Priority:
/// 1. Cgroup v2: the lowest `memory.max` from the process's own cgroup up
/// 2. Cgroup v1: `/sys/fs/cgroup/memory/memory.limit_in_bytes`
/// 3. The host's memory (via sysinfo), and where a cgroup limit is above it
///
/// Returns the limit in bytes.
pub fn detect_memory_limit() -> u64 {
    // 0 on a platform sysinfo does not support, the value callers already read as unknown.
    let total = sysinfo::System::new().map_or_default(|mut sys| {
        sys.refresh_memory();
        sys.total_memory()
    });
    let v2 = Cgroups::own()
        .memory_max()
        .map(|limit| (limit, "cgroup-v2"));
    let v1 = || read_cgroup_v1_limit().map(|limit| (limit, "cgroup-v1"));
    let (limit, source) = within_host(v2.or_else(v1), total);
    tracing::info!(limit_bytes = limit, source, "detected memory limit");
    limit
}

/// The cgroup's limit, or the host's memory where that's less. A `total` of 0
/// is a host that doesn't say.
fn within_host(cgroup: Option<(u64, &'static str)>, total: u64) -> (u64, &'static str) {
    cgroup
        .filter(|&(limit, _)| total == 0 || limit < total)
        .unwrap_or((total, "system-memory"))
}

/// Soft throttle ceiling: the lowest cgroup v2 `memory.high`.
///
/// The kernel begins aggressive reclaim and allocation throttling here, before
/// the hard `memory.max` OOM-kill, so an app that sheds before `memory.high`
/// avoids the throughput cliff. `None` when unset (`max`) or not cgroup v2.
#[must_use]
pub fn detect_memory_high() -> Option<u64> {
    Cgroups::own().memory_high()
}

/// Detect this container's or service's own memory pressure as a 0.0-1.0+
/// usage fraction.
///
/// Returns the worst of usage over `memory.max` and over `memory.high` in each
/// cgroup this process is in (v2), so the signal rises as any of them nears a
/// limit. Usage leaves out the inactive page cache, which the kernel reclaims
/// first. Falls back to v1 `usage/limit`. `None` when
/// no cgroup memory limit is in force (bare metal, or `memory.max == max`), in
/// which case callers fall back to a process/host signal.
///
/// This is the signal a container scheduler (K8s/cgroup OOM killer) actually
/// acts on -- unlike host-wide `used/total` memory, which on a large shared
/// host is unrelated to this container's limit.
#[must_use]
pub fn detect_memory_pressure() -> Option<f64> {
    // v1 has usage and limit only, no `memory.high`.
    let v1 = || {
        let limit = read_cgroup_v1_limit().filter(|&limit| limit > 0)?;
        let used = UsageSource::CgroupV1("/sys/fs/cgroup/memory".into()).read()?;
        Some(used as f64 / limit as f64)
    };
    let used = |at: &Path| UsageSource::CgroupV2(at.to_path_buf()).read();
    Cgroups::own().memory_pressure(used).or_else(v1)
}

/// Memory PSI stall fraction: cgroup v2 `memory.pressure` `some avg10`, as a
/// 0.0-1.0 fraction (`avg10` is the percentage of the last 10s in which at
/// least one task stalled waiting on memory).
///
/// This is the earliest memory-pressure signal -- it rises on reclaim/thrash
/// before byte ratios cross a threshold. Exposed for observability (emit it as
/// a gauge and alert on it). It is deliberately NOT folded into the scale/shed
/// decision, because the stall-percent at which to act is workload-specific and
/// wants per-service calibration, not a guessed constant.
///
/// `None` when PSI is unavailable (kernel < 4.20, PSI disabled, or cgroup v1).
#[must_use]
pub fn detect_memory_stall() -> Option<f64> {
    read_memory_psi_some_avg10_at(Cgroups::own().first())
}

/// Parse `some avg10=N` from a cgroup v2 `memory.pressure` file, as a 0-1
/// fraction. The file looks like:
///
/// ```text
/// some avg10=0.42 avg60=0.10 avg300=0.03 total=12345
/// full avg10=0.10 avg60=0.02 avg300=0.00 total=4567
/// ```
fn read_memory_psi_some_avg10_at(root: &Path) -> Option<f64> {
    let content = fs::read_to_string(root.join("memory.pressure")).ok()?;
    let some_line = content.lines().find(|l| l.starts_with("some "))?;
    let avg10 = some_line
        .split_whitespace()
        .find_map(|field| field.strip_prefix("avg10="))?
        .parse::<f64>()
        .ok()?;
    if !avg10.is_finite() {
        return None;
    }
    Some((avg10 / 100.0).clamp(0.0, 1.0))
}

fn read_cgroup_v1_limit() -> Option<u64> {
    let content = fs::read_to_string("/sys/fs/cgroup/memory/memory.limit_in_bytes").ok()?;
    let value = content.trim().parse::<u64>().ok()?;
    // cgroup v1 uses a very large number for "no limit"
    if value > 1 << 62 {
        return None;
    }
    Some(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Write `name`->`contents` files into a fresh temp dir and return it.
    /// Real files on disk -- the readers do real `fs::read_to_string`, no mocks.
    fn cgroup_fixture(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().expect("tempdir");
        for (name, contents) in files {
            std::fs::write(dir.path().join(name), contents).expect("write fixture");
        }
        dir
    }

    #[test]
    fn test_detect_memory_limit_returns_nonzero() {
        let limit = detect_memory_limit();
        assert!(limit > 0, "memory limit should be positive");
    }

    #[test]
    fn the_hosts_memory_wins_over_a_larger_limit() {
        let host = |total| (total, "system-memory");
        for (limit, total, want) in [
            (Some((5, "cgroup-v2")), 9, (5, "cgroup-v2")),
            (Some((5, "cgroup-v2")), 0, (5, "cgroup-v2")),
            (Some((9, "cgroup-v2")), 5, host(5)),
            (None, 5, host(5)),
        ] {
            assert_eq!(within_host(limit, total), want, "{limit:?} of {total}");
        }
    }

    #[test]
    fn test_detect_memory_pressure_is_none_or_valid_fraction() {
        // Either no cgroup limit is in force (None) or a finite, non-negative
        // ratio. We can't assert an exact value -- it depends on the host.
        match detect_memory_pressure() {
            None => {}
            Some(r) => assert!(
                r.is_finite() && r >= 0.0,
                "cgroup pressure must be finite and non-negative, got {r}"
            ),
        }
    }

    #[test]
    fn psi_parses_some_avg10_as_fraction() {
        let dir = cgroup_fixture(&[(
            "memory.pressure",
            "some avg10=42.00 avg60=10.00 avg300=3.00 total=12345\n\
             full avg10=10.00 avg60=2.00 avg300=0.00 total=4567\n",
        )]);
        let stall = read_memory_psi_some_avg10_at(dir.path()).expect("psi");
        assert!(
            (stall - 0.42).abs() < 0.001,
            "avg10=42 -> 0.42, got {stall}"
        );
    }

    #[test]
    fn psi_is_none_when_file_absent() {
        let dir = cgroup_fixture(&[]);
        assert_eq!(read_memory_psi_some_avg10_at(dir.path()), None);
    }

    #[test]
    fn psi_clamps_and_handles_zero_stall() {
        let dir = cgroup_fixture(&[(
            "memory.pressure",
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )]);
        assert_eq!(read_memory_psi_some_avg10_at(dir.path()), Some(0.0));
    }
}
