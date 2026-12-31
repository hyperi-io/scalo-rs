// Project:   scalo
// File:      crates/scalo/src/sub/cli/open_files.rs
// Purpose:   Raise the open-file limit as a service starts
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `open_files` config section, which the service runtime applies at start.

/// The `open_files` config section.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default, deny_unknown_fields)]
pub struct OpenFilesConfig {
    /// Raise the soft limit on open files to the hard one at start, up to
    /// 1,048,576. A child process keeps the raised limit. Windows has no such
    /// limit.
    pub raise_limit: bool,
}

impl Default for OpenFilesConfig {
    fn default() -> Self {
        Self { raise_limit: true }
    }
}

impl OpenFilesConfig {
    /// The `open_files` section of the config cascade.
    ///
    /// # Errors
    ///
    /// [`CascadeError`](crate::cascade::CascadeError) when the section is
    /// present but does not deserialise.
    pub fn from_cascade() -> Result<Self, crate::cascade::CascadeError> {
        crate::cascade::section("open_files")
    }

    /// Raise the limit when the section says so. A refusal is logged, and the
    /// service runs on with the limit it had.
    #[cfg_attr(
        not(unix),
        expect(clippy::unused_self, reason = "there is no such limit to raise")
    )]
    pub(crate) fn apply(&self) {
        #[cfg(unix)]
        if self.raise_limit {
            raise();
        }
    }
}

/// The highest soft limit set. Some programs close every descriptor up to it as
/// they start.
#[cfg(all(unix, not(target_os = "macos")))]
const HIGHEST: u64 = 1_048_576;

/// `OPEN_MAX`: macOS rejects a soft limit past what its kernel gives a process,
/// whatever the hard one says.
#[cfg(target_os = "macos")]
const HIGHEST: u64 = 10_240;

/// The soft limit to set, or `None` to leave it. A `None` passed in is no limit.
#[cfg(unix)]
fn wanted(soft: Option<u64>, hard: Option<u64>) -> Option<u64> {
    let most = hard.map_or(HIGHEST, |hard| hard.min(HIGHEST));
    soft.filter(|soft| *soft < most).map(|_| most)
}

#[cfg(unix)]
fn raise() {
    use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

    let limits = getrlimit(Resource::Nofile);
    let Some(to) = wanted(limits.current, limits.maximum) else {
        return;
    };
    let raised = Rlimit {
        current: Some(to),
        maximum: limits.maximum,
    };
    let from = limits.current;
    match setrlimit(Resource::Nofile, raised) {
        Ok(()) => tracing::info!(from, to, "raised the open-file limit"),
        Err(e) => tracing::warn!(from, to, error = %e, "the open-file limit can't be raised"),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::{HIGHEST, wanted};

    #[test]
    fn the_soft_limit_goes_up_to_the_hard_one_and_no_further_than_the_highest() {
        for (soft, hard, want) in [
            (Some(256), Some(4096), Some(4096)),
            (Some(256), Some(HIGHEST * 2), Some(HIGHEST)),
            (Some(256), None, Some(HIGHEST)),
            (Some(4096), Some(4096), None),
            (Some(HIGHEST), None, None),
            (Some(HIGHEST * 2), None, None),
            (None, None, None),
        ] {
            assert_eq!(wanted(soft, hard), want, "{soft:?} of {hard:?}");
        }
    }
}
