// Project:   scalo
// File:      src/cgroup.rs
// Purpose:   The cgroups this process is limited by, and the lowest limit among them
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A container sees its own cgroup at the mount's root. A systemd service sees
//! the whole tree, with its limits further down it, and the slices above it can
//! have limits too. The kernel holds a process to every one of them.
//!
//! cgroup v2 alone: a v1 host is read at the mount's root.

use std::fs;
use std::path::{Component, Path, PathBuf};
use std::sync::OnceLock;

/// Where cgroup v2 is mounted.
const MOUNT: &str = "/sys/fs/cgroup";

/// The cgroups a process is in, its own first and the mount's root last.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cgroups(Vec<PathBuf>);

impl Cgroups {
    /// This process's, found once.
    pub(crate) fn own() -> &'static Self {
        static OWN: OnceLock<Cgroups> = OnceLock::new();
        OWN.get_or_init(|| {
            let of = fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
            Self::find(Path::new(MOUNT), &of)
        })
    }

    /// The ones `of`, a `/proc/<pid>/cgroup`, names under `mount`. The mount's
    /// root alone when that isn't there, as in a container that sees the host's
    /// names and has its own cgroup mounted.
    pub(crate) fn find(mount: &Path, of: &str) -> Self {
        let named = of.lines().find_map(|line| line.strip_prefix("0::/"));
        let named = Path::new(named.unwrap_or_default());
        let is_plain = named
            .components()
            .all(|c| matches!(c, Component::Normal(_)));
        let own = mount.join(named);
        if !is_plain || !own.is_dir() {
            return Self(vec![mount.to_path_buf()]);
        }
        let levels = own.ancestors().take(named.components().count() + 1);
        Self(levels.map(Path::to_path_buf).collect())
    }

    /// The process's own cgroup.
    #[cfg(feature = "memory")]
    pub(crate) fn first(&self) -> &Path {
        self.0.first().map_or(Path::new(MOUNT), PathBuf::as_path)
    }

    /// The process's own cgroup, where nothing but this service shares it: the
    /// mount's root, as a container has, or one with a limit of its own.
    #[cfg(feature = "memory")]
    pub(crate) fn alone(&self) -> Option<&Path> {
        let own = self.first();
        let has_limit = |file: &str| read_bytes(&own.join(file)).is_some();
        let is_alone = self.0.len() == 1 || has_limit("memory.max") || has_limit("memory.high");
        is_alone.then_some(own)
    }

    /// The cgroup with the lowest `memory.max`, else the mount's root.
    #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
    pub(crate) fn limited(&self) -> &Path {
        let lowest = self.limits("memory.max").min_by_key(|&(limit, _)| limit);
        lowest.map_or_else(|| self.root(), |(_, at)| at)
    }

    /// The mount's root.
    #[cfg(any(feature = "memory", feature = "metrics", feature = "otel-metrics"))]
    pub(crate) fn root(&self) -> &Path {
        self.0.last().map_or(Path::new(MOUNT), PathBuf::as_path)
    }

    /// Each cgroup with a memory limit and what to stay under there: `headroom`
    /// of its `memory.max`, or its `memory.high` where that's lower. The lowest
    /// first.
    #[cfg(feature = "memory")]
    #[allow(
        clippy::cast_possible_truncation,
        clippy::cast_sign_loss,
        reason = "headroom is a fraction, so the product fits"
    )]
    pub(crate) fn held_under(&self, headroom: f64) -> Vec<(u64, &Path)> {
        let mut levels: Vec<(u64, &Path)> = self
            .0
            .iter()
            .filter_map(|at| {
                let max = read_bytes(&at.join("memory.max"));
                let max = max.map(|max| (max as f64 * headroom) as u64);
                let high = read_bytes(&at.join("memory.high"));
                Some((max.into_iter().chain(high).min()?, at.as_path()))
            })
            .collect();
        levels.sort_by_key(|&(most, _)| most);
        levels
    }

    /// The lowest `memory.max`.
    pub(crate) fn memory_max(&self) -> Option<u64> {
        self.limits("memory.max").map(|(limit, _)| limit).min()
    }

    /// The lowest `memory.high`.
    #[cfg(feature = "memory")]
    pub(crate) fn memory_high(&self) -> Option<u64> {
        self.limits("memory.high").map(|(limit, _)| limit).min()
    }

    /// How near the nearest limit is: the largest of what `used` reads of a
    /// cgroup over a limit of the same one.
    #[cfg(feature = "memory")]
    pub(crate) fn memory_pressure(&self, used: impl Fn(&Path) -> Option<u64>) -> Option<f64> {
        let limits = self.limits("memory.max").chain(self.limits("memory.high"));
        limits
            .filter(|&(limit, _)| limit > 0)
            .filter_map(|(limit, at)| Some(used(at)? as f64 / limit as f64))
            .reduce(f64::max)
    }

    /// The lowest `cpu.max`, in cores.
    pub(crate) fn cpu_cores(&self) -> Option<f64> {
        let quotas = self.0.iter().filter_map(|at| {
            let text = fs::read_to_string(at.join("cpu.max")).ok()?;
            let (quota, period) = text.trim().split_once(' ')?;
            let (quota, period): (f64, f64) = (quota.parse().ok()?, period.parse().ok()?);
            (period > 0.0 && quota.is_finite()).then_some(quota / period)
        });
        quotas.reduce(f64::min)
    }

    /// Each level's limit in `file`, where it has one.
    fn limits(&self, file: &'static str) -> impl Iterator<Item = (u64, &Path)> {
        let limit = move |at: &PathBuf| read_bytes(&at.join(file));
        self.0
            .iter()
            .filter_map(move |at| Some((limit(at)?, at.as_path())))
    }
}

/// The number in a cgroup file. `None` for `max`, which is no limit.
fn read_bytes(path: &Path) -> Option<u64> {
    fs::read_to_string(path).ok()?.trim().parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A mount with a service in a slice, each file by its path under it.
    fn mount(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("system.slice/app.service")).unwrap();
        for (path, text) in files {
            fs::write(dir.path().join(path), text).unwrap();
        }
        dir
    }

    const SERVICE: &str = "0::/system.slice/app.service\n";

    /// A process is in its own cgroup and those above it. One it can't see
    /// leaves the root.
    #[test]
    fn the_cgroups_of_a_process() {
        let dir = mount(&[]);
        let at = |path: &str| dir.path().join(path);
        let service = vec![
            at("system.slice/app.service"),
            at("system.slice"),
            dir.path().to_path_buf(),
        ];
        let hybrid = format!("5:memory:/old\n1:name=systemd:/x\n{SERVICE}");
        for (of, want) in [
            (SERVICE, service.clone()),
            (&hybrid, service),
            ("0::/\n", vec![dir.path().to_path_buf()]),
            ("0::/docker/abc\n", vec![dir.path().to_path_buf()]),
            ("0::/../system.slice\n", vec![dir.path().to_path_buf()]),
            (
                "0::/system.slice/app.service (deleted)\n",
                vec![dir.path().to_path_buf()],
            ),
            ("4:memory:/v1\n", vec![dir.path().to_path_buf()]),
            ("", vec![dir.path().to_path_buf()]),
        ] {
            assert_eq!(Cgroups::find(dir.path(), of), Cgroups(want), "{of:?}");
        }
    }

    /// The lowest limit from the process's cgroup up holds, whichever level has
    /// it, and `max` is none.
    #[test]
    fn the_lowest_limit_holds() {
        // `memory.max` of the service, of its slice and of the root.
        for (service, slice, root, want) in [
            ("512\n", "max\n", "", Some(512)),
            ("max\n", "300\n", "", Some(300)),
            ("512\n", "300\n", "", Some(300)),
            ("512\n", "max\n", "200\n", Some(200)),
            ("max\n", "max\n", "max\n", None),
            ("many\n", "", "", None),
        ] {
            let dir = mount(&[
                ("system.slice/app.service/memory.max", service),
                ("system.slice/memory.max", slice),
                ("memory.max", root),
            ]);
            let got = Cgroups::find(dir.path(), SERVICE).memory_max();
            assert_eq!(got, want, "{service:?} {slice:?} {root:?}");
        }
        for (service, slice, want) in [
            ("200000 100000\n", "50000 100000\n", Some(0.5)),
            ("150000 100000\n", "max 100000\n", Some(1.5)),
            ("max 100000\n", "100000 0\n", None),
            ("100000\n", "a b\n", None),
        ] {
            let dir = mount(&[
                ("system.slice/app.service/cpu.max", service),
                ("system.slice/cpu.max", slice),
            ]);
            let got = Cgroups::find(dir.path(), SERVICE).cpu_cores();
            assert_eq!(got, want, "{service:?} {slice:?}");
        }
    }

    /// The container gauges read one cgroup, the one with the lowest hard limit.
    #[cfg(any(feature = "metrics", feature = "otel-metrics"))]
    #[test]
    fn the_gauges_read_the_cgroup_with_the_lowest_hard_limit() {
        for (max, slice, want) in [
            ("max\n", "max\n", ""),
            ("512\n", "max\n", "system.slice/app.service"),
            ("512\n", "300\n", "system.slice"),
        ] {
            let dir = mount(&[
                ("system.slice/app.service/memory.max", max),
                ("system.slice/app.service/memory.high", "100\n"),
                ("system.slice/memory.max", slice),
            ]);
            let cgroups = Cgroups::find(dir.path(), SERVICE);
            assert_eq!(
                cgroups.limited(),
                dir.path().join(want),
                "{max:?} {slice:?}"
            );
        }
    }

    /// A cgroup with no limit of its own can hold other programs, as a login
    /// session does.
    #[cfg(feature = "memory")]
    #[test]
    fn a_cgroup_with_no_limit_can_be_shared() {
        for (max, high, of, want) in [
            ("max\n", "max\n", SERVICE, None),
            ("512\n", "max\n", SERVICE, Some("system.slice/app.service")),
            ("max\n", "400\n", SERVICE, Some("system.slice/app.service")),
            ("max\n", "max\n", "0::/\n", Some("")),
        ] {
            let dir = mount(&[
                ("system.slice/app.service/memory.max", max),
                ("system.slice/app.service/memory.high", high),
                ("system.slice/memory.max", "300\n"),
            ]);
            let cgroups = Cgroups::find(dir.path(), of);
            let want = want.map(|path| dir.path().join(path));
            assert_eq!(cgroups.alone(), want.as_deref(), "{max:?} {high:?} {of:?}");
        }
    }

    /// The level nearest its limit sets the pressure, each by its own usage.
    #[cfg(feature = "memory")]
    #[test]
    fn the_level_nearest_its_limit_sets_the_pressure() {
        let dir = mount(&[
            ("system.slice/app.service/memory.max", "1000\n"),
            ("system.slice/app.service/memory.high", "800\n"),
            ("system.slice/app.service/memory.current", "400\n"),
            ("system.slice/memory.max", "2000\n"),
            ("system.slice/memory.high", "max\n"),
            ("system.slice/memory.current", "1800\n"),
        ]);
        let cgroups = Cgroups::find(dir.path(), SERVICE);
        let current = |at: &Path| read_bytes(&at.join("memory.current"));
        assert_eq!(cgroups.memory_pressure(current), Some(0.9));
        let at = |path: &str| dir.path().join(path);
        assert_eq!(
            cgroups.held_under(0.5),
            [
                (500, at("system.slice/app.service").as_path()),
                (1000, at("system.slice").as_path())
            ]
        );
        assert_eq!(cgroups.memory_high(), Some(800));
        assert_eq!(Cgroups::find(dir.path(), "").memory_pressure(current), None);
    }
}
