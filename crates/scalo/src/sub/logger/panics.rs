// Project:   scalo
// File:      crates/scalo/src/sub/logger/panics.rs
// Purpose:   Write each panic as one masked log line
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The panic hook the logger installs.
//!
//! It hands its line to the queue itself, not through `tracing`: a value that
//! panics as a span records it holds the lock a log call then waits for.

use std::backtrace::{Backtrace, BacktraceStatus};
use std::io::Write as _;
use std::panic::PanicHookInfo;
use std::path::Path;

use super::masking::MakeMaskingWriter;
use super::queue::{QueueWriter, ReportLayout, is_writing, now};

/// The `target` of a panic's line.
const TARGET: &str = "panic";

#[derive(serde::Serialize)]
struct Entry<'a> {
    timestamp: &'a str,
    level: &'static str,
    fields: Fields<'a>,
    target: &'static str,
    filename: &'a str,
    line_number: u32,
}

#[derive(serde::Serialize)]
struct Fields<'a> {
    message: &'a str,
    thread: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    backtrace: Option<String>,
}

/// Log every panic through `writer` in place of the hook there was.
pub(super) fn install(writer: MakeMaskingWriter<QueueWriter>, layout: ReportLayout) {
    std::panic::set_hook(Box::new(move |info| {
        let (file, line) = place(info);
        // This thread may hold the queue's lock, and a second panic here would abort.
        if is_writing() {
            let _ = writeln!(
                std::io::stderr(),
                "scalo::logger: a panic at {file}:{line} as a log line was written"
            );
            return;
        }
        let text = panic_line(info, layout);
        let mut out = writer.make_error();
        let _ = out.write_all(text.as_bytes());
        drop(out);
        if ends_the_process(info) {
            super::flush();
        }
    }));
}

/// The file and line of a panic.
fn place<'a>(info: &'a PanicHookInfo<'_>) -> (&'a str, u32) {
    info.location().map_or(("", 0), |at| (at.file(), at.line()))
}

fn panic_line(info: &PanicHookInfo<'_>, layout: ReportLayout) -> String {
    let (filename, line_number) = place(info);
    let message = info.payload_as_str().unwrap_or("a panic with no text");
    let current = std::thread::current();
    let thread = current.name().unwrap_or("unnamed");
    let trace = Backtrace::capture();
    let backtrace = (trace.status() == BacktraceStatus::Captured).then(|| trace.to_string());
    let timestamp = &now();
    match layout {
        ReportLayout::Json => {
            let entry = Entry {
                timestamp,
                level: "ERROR",
                fields: Fields {
                    message,
                    thread,
                    backtrace,
                },
                target: TARGET,
                filename,
                line_number,
            };
            serde_json::to_string(&entry).unwrap_or_default() + "\n"
        }
        ReportLayout::Text => {
            let backtrace = backtrace.map_or_default(|trace| format!("\n{trace}"));
            format!(
                "{timestamp} ERROR {TARGET}: {filename}:{line_number}: {message} thread={thread:?}{backtrace}\n"
            )
        }
    }
}

/// Whether the process ends with no exit hook run after this panic.
fn ends_the_process(info: &PanicHookInfo<'_>) -> bool {
    // `core` raises its own panics where the stack can't unwind, and then aborts.
    let aborts =
        cfg!(panic = "abort") || Path::new(place(info).0).ends_with("core/src/panicking.rs");
    aborts || (!cfg!(unix) && std::thread::current().name() == Some("main"))
}

#[cfg(test)]
mod tests {
    use std::process::{Command, Stdio};

    use super::super::queue::Writing;
    use super::super::{LogFormat, LoggerOptions, setup};

    const CHILD: &str = "PANIC_WHILE_WRITING_CHILD";

    /// It doesn't wait for a lock its own thread holds, and says no more than where.
    #[test]
    fn a_panic_as_a_line_is_written_is_one_fixed_line() {
        if std::env::var_os(CHILD).is_some() {
            setup(LoggerOptions {
                format: LogFormat::Json,
                ..LoggerOptions::default()
            })
            .unwrap();
            let _writing = Writing::start();
            panic!("password=hunter2");
        }
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--nocapture", "--test-threads=1"])
            .arg("logger::panics::tests::a_panic_as_a_line_is_written_is_one_fixed_line")
            .env(CHILD, "1")
            .env_remove("RUST_LOG")
            .env_remove("LOG_LEVEL")
            .stdout(Stdio::null())
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&child.stderr);
        assert_eq!(stderr.lines().count(), 1, "{stderr}");
        let start = format!("scalo::logger: a panic at {}:", file!());
        assert!(stderr.starts_with(&start), "{stderr}");
        assert!(!stderr.contains("hunter2"), "{stderr}");
    }
}
