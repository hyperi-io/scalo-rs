// Project:   scalo
// File:      benches/instr/harness.rs
// Purpose:   Arms, their iterations, the run loop and the teardown checks every workload shares
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

// SHORTCUT: until grippo-bench-harness lands, then take it as a git-rev dev-dependency.
// Ported from Derek's Gungraun bench automation framework, by way of grippo.

//! An arm's setup reads the fixture and builds its state outside the count, and
//! returns a [`Case`] whose iteration the bench calls N times. [`run`] hands the
//! case back, so its state is freed after the count stops, and [`check`] then
//! compares what the arm produced with what the fixture says it should.

use std::hint::black_box;
use std::path::PathBuf;

use gungraun::LibraryBenchmarkConfig;

/// glibc's malloc cache raised to 4,096 entries, the setting every count runs with.
pub const TCACHE: &str = "glibc.malloc.tcache_count=4096";

/// One iteration: batch `i` of the fixture through the arm's work. It returns
/// the records completed and a digest of what came out.
pub type Iteration = Box<dyn FnMut(usize) -> (u64, u64)>;

/// What iteration `i` should produce, worked out from the fixture alone.
pub type Expect = Box<dyn Fn(usize) -> (u64, u64)>;

/// An arm ready to count. Every arm here completes one batch of `b` records an iteration.
pub struct Case {
    /// The arm's name, also its bench id.
    pub name: &'static str,
    /// Records an iteration.
    pub b: usize,
    /// The code path the arm runs, so a path change shows as one.
    pub path: &'static str,
    /// The counted work.
    pub iteration: Iteration,
    /// The independent answer [`check`] compares with.
    pub expect: Expect,
    /// FNV-1a over the selected fixture records, in order.
    pub fingerprint: u64,
    /// The process's threads once setup is done.
    pub threads: usize,
    /// For an arm whose output the digest can't see, such as encoded bytes:
    /// decode the last output with a reference decoder and return its digest,
    /// which must equal the fixture's.
    pub verify: Option<Verify>,
}

/// Decodes an arm's last output and returns its digest.
pub type Verify = Box<dyn Fn() -> u64>;

/// An arm's name and its setup.
pub struct Arm {
    /// The name a bench id passes to [`case`].
    pub name: &'static str,
    /// Builds the arm's state and returns it ready to count.
    pub setup: Box<dyn Fn() -> Case>,
}

impl Arm {
    /// An arm that builds nothing until its setup runs.
    pub fn new(name: &'static str, setup: impl Fn() -> Case + 'static) -> Self {
        Self {
            name,
            setup: Box::new(setup),
        }
    }
}

/// The config every `main!` takes: [`TCACHE`] in Gungraun's cleared
/// environment, with `BENCH_CORPUS` passed through.
#[must_use]
pub fn config() -> LibraryBenchmarkConfig {
    let mut config = LibraryBenchmarkConfig::default();
    config.env("GLIBC_TUNABLES", TCACHE);
    config.pass_through_env("BENCH_CORPUS");
    config
}

/// Build the arm `name` of `arms`.
///
/// # Panics
///
/// When `arms` has no arm `name`, or `GLIBC_TUNABLES` lacks [`TCACHE`], so no
/// count is taken without it.
#[track_caller]
#[allow(clippy::panic, reason = "a bench id with no arm is a bench bug")]
pub fn case(arms: &[Arm], name: &str) -> Case {
    let tunables = std::env::var("GLIBC_TUNABLES").unwrap_or_default();
    assert!(
        tunables.contains(TCACHE),
        "GLIBC_TUNABLES lacks {TCACHE}: {tunables:?}"
    );
    let Some(arm) = arms.iter().find(|arm| arm.name == name) else {
        panic!("no arm {name}");
    };
    (arm.setup)()
}

/// What [`run`] hands to the teardown.
pub struct Ran {
    /// Iterations run.
    pub n: usize,
    /// Records completed over every iteration.
    pub count: u64,
    /// Digests summed over every iteration.
    pub digest: u64,
    /// The case, dropped after the count stops.
    pub case: Case,
}

/// Run the case's iteration `n` times.
pub fn run(mut case: Case, n: usize) -> Ran {
    let mut count = 0_u64;
    let mut digest = 0_u64;
    for i in 0..n {
        let (done, sum) = (case.iteration)(black_box(i));
        count += done;
        digest = digest.wrapping_add(black_box(sum));
    }
    Ran {
        n,
        count,
        digest,
        case,
    }
}

/// The teardown: the count must be N x B, the digest the fixture's and the
/// thread set setup's. Prints one `BENCH_ROW` JSON line.
///
/// # Panics
///
/// When any differs, so a wrong result never reads as a win.
#[allow(
    clippy::needless_pass_by_value,
    reason = "Gungraun hands the teardown the bench's value"
)]
pub fn check(ran: Ran) {
    let case = &ran.case;
    let (mut count, mut digest) = (0_u64, 0_u64);
    for i in 0..ran.n {
        let (done, sum) = (case.expect)(i);
        count += done;
        digest = digest.wrapping_add(sum);
    }
    let want = (ran.n * case.b) as u64;
    assert_eq!(
        ran.count, want,
        "{}: completed {} of {want}",
        case.name, ran.count
    );
    assert_eq!(
        count, want,
        "{}: the expectation covers {count} of {want}",
        case.name
    );
    assert_eq!(
        ran.digest, digest,
        "{}: digest differs from the fixture's",
        case.name
    );
    if let Some(verify) = &case.verify {
        let (_, last) = (case.expect)(ran.n - 1);
        assert_eq!(
            verify(),
            last,
            "{}: decoded output differs from the fixture",
            case.name
        );
    }
    let threads = threads();
    assert_eq!(
        threads, case.threads,
        "{}: threads moved from {}",
        case.name, case.threads
    );
    println!(
        "BENCH_ROW {{\"arm\":\"{}\",\"unit\":\"batch\",\"b\":{},\"n\":{},\"path\":\"{}\",\"fingerprint\":\"{:016x}\",\"count\":{},\"digest\":\"{:016x}\",\"allocator\":\"glibc\",\"threads\":{threads}}}",
        case.name, case.b, ran.n, case.path, case.fingerprint, ran.count, ran.digest,
    );
}

/// The fixture directory: `BENCH_CORPUS`, else `fixtures` beside the
/// executable, else `benches/instr/fixtures` under the working directory.
///
/// # Panics
///
/// When none exists.
#[must_use]
pub fn corpus_root() -> PathBuf {
    let candidates = [
        std::env::var_os("BENCH_CORPUS").map(PathBuf::from),
        std::env::current_exe()
            .ok()
            .and_then(|exe| exe.parent().map(|dir| dir.join("fixtures"))),
        Some(PathBuf::from("benches/instr/fixtures")),
    ];
    candidates
        .into_iter()
        .flatten()
        .find(|dir| dir.is_dir())
        .expect("no fixture directory: set BENCH_CORPUS")
}

/// The non-empty lines of fixture `file`, in order.
///
/// # Panics
///
/// When the file is missing or has no line.
#[must_use]
pub fn lines(file: &str) -> Vec<Vec<u8>> {
    let path = corpus_root().join(file);
    let text = std::fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
    let lines: Vec<Vec<u8>> = text
        .split(|&b| b == b'\n')
        .filter(|line| !line.is_empty())
        .map(<[u8]>::to_vec)
        .collect();
    assert!(!lines.is_empty(), "{} has no line", path.display());
    lines
}

/// FNV-1a 64's starting value.
pub const FNV: u64 = 0xcbf2_9ce4_8422_2325;

/// FNV-1a 64 over `bytes`, continuing from `hash`.
#[must_use]
pub fn fnv(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Threads in this process, from `/proc/self/task`.
#[must_use]
pub fn threads() -> usize {
    std::fs::read_dir("/proc/self/task").map_or_default(Iterator::count)
}
