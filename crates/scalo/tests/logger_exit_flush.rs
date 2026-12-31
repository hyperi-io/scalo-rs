// Project:   scalo
// File:      crates/scalo/tests/logger_exit_flush.rs
// Purpose:   Queued log lines reach stderr when the process exits or panics
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The logger writes from a queue, so the lines logged just before an exit or
//! a panic are the ones most at risk. Each test runs itself again as a child
//! process and reads the child's stderr slowly, so lines are still queued when
//! the child ends.

#![cfg(all(unix, feature = "logger"))]

use std::fmt;
use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use scalo::logger::{self, LogFormat, LoggerOptions};

/// Tells a re-run of this binary which ending to act out.
const CHILD: &str = "LOGGER_EXIT_FLUSH_CHILD";

/// Logging threads.
const THREADS: usize = 8;

/// Lines in all, under the queue's capacity so none is dropped.
const LINES: usize = 8_000;

/// Reads with a pause after each, enough to back the queue up while the child
/// logs. The rest run at full speed, so draining stays inside the exit flush's
/// two-second deadline on a loaded host.
const PAUSED_READS: usize = 32;

fn log_lines(format: LogFormat) {
    logger::setup(LoggerOptions {
        format,
        add_source: false,
        ..LoggerOptions::default()
    })
    .expect("logger setup");
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                for i in 0..LINES / THREADS {
                    tracing::info!(i, "queued line");
                }
            });
        }
    });
}

/// `test` as a child process told to end by `ending`.
fn child(test: &str, ending: &str) -> Command {
    let mut child = Command::new(std::env::current_exe().expect("test binary"));
    child
        .args(["--exact", test, "--nocapture", "--test-threads", "1"])
        .env(CHILD, ending)
        .env_remove("RUST_BACKTRACE")
        .env_remove("RUST_LOG")
        .env_remove("LOG_LEVEL")
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    child
}

/// The stderr of `test` ending by `ending`, read a chunk at a time with a pause
/// after each of the first reads.
fn child_stderr(test: &str, ending: &str) -> String {
    let mut child = child(test, ending).spawn().expect("run the child");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let (mut out, mut chunk) = (Vec::new(), [0_u8; 4096]);
    for reads in 0.. {
        let read = stderr.read(&mut chunk).expect("read the child's stderr");
        if read == 0 {
            break;
        }
        out.extend_from_slice(&chunk[..read]);
        if reads < PAUSED_READS {
            std::thread::sleep(Duration::from_millis(2));
        }
    }
    child.wait().expect("the child ends");
    String::from_utf8_lossy(&out).into_owned()
}

#[test]
fn lines_queued_at_process_exit_reach_stderr() {
    if std::env::var(CHILD).as_deref() == Ok("exit") {
        log_lines(LogFormat::Text);
        std::process::exit(0);
    }
    let stderr = child_stderr("lines_queued_at_process_exit_reach_stderr", "exit");
    assert_eq!(stderr.matches("queued line").count(), LINES, "{stderr}");
}

/// Also when the panic can't unwind, so the process aborts with no exit hook run.
#[test]
fn lines_queued_before_a_panic_come_before_its_message() {
    const TEST: &str = "lines_queued_before_a_panic_come_before_its_message";
    if let Ok(ending) = std::env::var(CHILD) {
        log_lines(LogFormat::Text);
        if ending == "abort" {
            cannot_unwind();
        }
        panic!("ending on a panic");
    }
    for (ending, message) in [("panic", "ending on a panic"), ("abort", "no way out")] {
        let stderr = child_stderr(TEST, ending);
        let queued = stderr.matches("queued line").count();
        assert_eq!(queued, LINES, "{ending}: {stderr}");
        let last_line = stderr.rfind("queued line").expect("a logged line");
        let message = stderr.find(message).expect("the panic message");
        assert!(last_line < message, "{ending}: every line precedes it");
        assert!(!stderr.contains("hunter2"), "{ending}: {stderr}");
    }
}

/// A value that panics as it is written.
struct Broken;

impl fmt::Display for Broken {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("a broken value, password=hunter2")
    }
}

extern "C" fn cannot_unwind() {
    panic!("no way out, password=hunter2");
}

/// Each panic is one masked JSON line with its place, with no plain text beside
/// it, wherever it starts. A value that panics in a log call holds locks that a
/// second log call would wait for.
#[test]
fn a_panic_is_one_masked_json_line() {
    const TEST: &str = "a_panic_is_one_masked_json_line";
    if let Ok(ending) = std::env::var(CHILD) {
        logger::setup(LoggerOptions {
            format: LogFormat::Json,
            ..LoggerOptions::default()
        })
        .expect("logger setup");
        match ending.as_str() {
            "main" => panic!("two\nlines, password=hunter2"),
            "event" => tracing::info!(value = %Broken, "never written"),
            "record" => {
                let span = tracing::info_span!("work", value = tracing::field::Empty);
                let _entered = span.enter();
                span.record("value", tracing::field::display(Broken));
            }
            "abort" => cannot_unwind(),
            other => unreachable!("{other}"),
        }
        return;
    }
    // The ending, what each panic's message starts with, and whose file it's in.
    let (ours, core) = ("logger_exit_flush.rs", "panicking.rs");
    let cases: [(&str, &[(&str, &str)]); 4] = [
        ("main", &[("two\nlines", ours)]),
        ("event", &[("a broken value", ours)]),
        ("record", &[("a broken value", ours)]),
        (
            "abort",
            &[("no way out", ours), ("panic in a function", core)],
        ),
    ];
    for (ending, want) in cases {
        let ended = child(TEST, ending).output().expect("run the child");
        let stderr = String::from_utf8_lossy(&ended.stderr);
        assert!(!ended.status.success(), "{ending}: {stderr}");
        assert!(!stderr.contains("hunter2"), "{ending}: {stderr}");
        // Rust writes this one itself as it aborts.
        let lines: Vec<serde_json::Value> = stderr
            .lines()
            .filter(|line| !line.starts_with("thread caused non-unwinding panic"))
            .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{e}: {line}")))
            .collect();
        assert_eq!(lines.len(), want.len(), "{ending}: {stderr}");
        for (line, (message, file)) in lines.iter().zip(want) {
            assert_eq!(line["level"], "ERROR", "{line}");
            assert_eq!(line["target"], "panic", "{line}");
            assert!(line["line_number"].as_u64() > Some(0), "{line}");
            let text = |value: &serde_json::Value| value.as_str().unwrap_or_default().to_string();
            assert!(text(&line["filename"]).ends_with(file), "{line}");
            assert!(
                text(&line["fields"]["message"]).starts_with(message),
                "{line}"
            );
        }
    }
}

/// A task's panic carries on at once, whatever the reader of stderr does.
#[test]
fn a_panic_that_is_caught_waits_for_no_reader() {
    const TEST: &str = "a_panic_that_is_caught_waits_for_no_reader";
    if std::env::var(CHILD).is_ok() {
        log_lines(LogFormat::Json);
        let started = Instant::now();
        let ended = std::thread::spawn(|| panic!("one task")).join();
        assert!(ended.is_err());
        // Read by the parent before it reads stderr.
        println!("\ntook {}", started.elapsed().as_millis());
        return;
    }
    let mut child = child(TEST, "caught")
        .stdout(Stdio::piped())
        .spawn()
        .expect("run the child");
    let stdout = std::io::BufReader::new(child.stdout.take().expect("piped stdout"));
    // Open until the child ends, since it writes there after this line.
    let mut printed = std::io::BufRead::lines(stdout).map_while(Result::ok);
    let took = printed.find_map(|line| line.strip_prefix("took ")?.parse::<u64>().ok());
    let mut stderr = String::new();
    let mut pipe = child.stderr.take().expect("piped stderr");
    pipe.read_to_string(&mut stderr).expect("read stderr");
    let ended = child.wait().expect("the child ends");
    drop(printed);
    assert!(ended.success(), "{ended}: {stderr}");
    assert!(took.is_some_and(|ms| ms < 1000), "{took:?} ms");
    assert_eq!(stderr.matches("one task").count(), 1);
}
