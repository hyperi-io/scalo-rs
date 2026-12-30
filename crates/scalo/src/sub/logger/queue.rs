// Project:   scalo
// File:      crates/scalo/src/sub/logger/queue.rs
// Purpose:   A bounded queue of log lines and the one thread that writes them
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A bounded queue of formatted log lines and the one thread that writes them.
//!
//! An emitting thread hands its line over and carries on. With buffered log
//! writes on, the writer thread writes every line queued since its last write
//! in one go: under load lines batch up, a quiet service writes each line as
//! it comes, and no timer holds a line back.
//!
//! The queue is bounded in lines and in bytes. With a fifth of it or less
//! free, TRACE, DEBUG and INFO lines are dropped. WARN and ERROR wait up to
//! [`WAIT_FOR_ROOM`] for room. A `security` event or one with an `audit` field
//! is always queued.

use std::cell::Cell;
use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use tracing::{Level, Metadata};
use tracing_subscriber::fmt::MakeWriter;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::{FormatTime, UtcTime};

/// How often the writer thread reports the lines dropped since it last did.
const REPORT_EVERY: Duration = Duration::from_secs(10);

/// How long a WARN or ERROR line waits for room in a full queue.
const WAIT_FOR_ROOM: Duration = Duration::from_millis(10);

/// The largest write a pipe takes whole: POSIX `PIPE_BUF` on Linux and macOS.
const PIPE_BUF: usize = 4096;

/// Spare line buffers kept for reuse.
const SPARE_BUFFERS: usize = 256;

/// The largest line buffer kept for reuse.
const SPARE_MAX_BYTES: usize = 64 * 1024;

/// Level names in [`slot`] order.
const LEVELS: [&str; 5] = ["TRACE", "DEBUG", "INFO", "WARN", "ERROR"];

thread_local! {
    static WRITING: Cell<bool> = const { Cell::new(false) };
}

/// Marks this thread as masking or queueing a line until it drops.
pub(crate) struct Writing(bool);

impl Writing {
    pub(crate) fn start() -> Self {
        Self(
            WRITING
                .try_with(|writing| writing.replace(true))
                .unwrap_or(true),
        )
    }
}

impl Drop for Writing {
    fn drop(&mut self) {
        let _ = WRITING.try_with(|writing| writing.set(self.0));
    }
}

/// Whether this thread is between a line's masking and its place in the queue,
/// or is the writer thread.
pub(crate) fn is_writing() -> bool {
    WRITING.try_with(Cell::get).unwrap_or(false)
}

/// Bounds on the queue and how the writer thread writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct QueueConfig {
    /// Lines the queue holds.
    pub max_lines: usize,
    /// Bytes the queued lines hold.
    pub max_bytes: usize,
    /// How the writer thread writes the lines it takes.
    pub writes: Writes,
    /// Lines one buffered write takes at most.
    pub batch_records: usize,
    /// Bytes one buffered write takes at most, never splitting a line.
    pub batch_bytes: usize,
    /// The layout of the drop report.
    pub report: ReportLayout,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_lines: 16_384,
            max_bytes: 8 * 1024 * 1024,
            writes: Writes::Buffered,
            batch_records: 128,
            batch_bytes: 65_536,
            report: ReportLayout::Text,
        }
    }
}

/// How the writer thread writes the lines it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Writes {
    /// One write a line.
    PerLine,
    /// The lines taken together in one write.
    Buffered,
    /// As `Buffered`, cut at line boundaries so no write passes [`PIPE_BUF`]
    /// unless one line alone does. A pipe takes such a write whole, so
    /// another writer's bytes can't land inside a line.
    BufferedPipe,
}

/// The layout of a line written with no formatter: a drop report or a panic.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReportLayout {
    Text,
    Json,
}

/// What the queue does with a line when it is short of room.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    /// TRACE, DEBUG and INFO: dropped once a fifth or less of the queue is free.
    Low,
    /// WARN and ERROR: wait [`WAIT_FOR_ROOM`] for room, then dropped.
    High,
    /// A `security` event or one with an `audit` field: always queued.
    Keep,
}

impl Class {
    fn of(meta: &Metadata<'_>) -> Self {
        if meta.target() == "security" || meta.fields().field("audit").is_some() {
            Self::Keep
        } else if *meta.level() <= Level::WARN {
            Self::High
        } else {
            Self::Low
        }
    }
}

/// The index of `level` in [`LEVELS`].
fn slot(level: Level) -> usize {
    match level {
        Level::TRACE => 0,
        Level::DEBUG => 1,
        Level::INFO => 2,
        Level::WARN => 3,
        Level::ERROR => 4,
    }
}

/// What the emitting threads and the writer thread share under the lock.
#[derive(Default)]
struct State {
    lines: VecDeque<Vec<u8>>,
    bytes: usize,
    queued: u64,
    written: u64,
    closed: bool,
    report_requested: bool,
    reports: u64,
}

/// The queue's shared half.
struct Shared {
    config: QueueConfig,
    state: Mutex<State>,
    /// The writer thread waits here for lines.
    wake: Condvar,
    /// A WARN or ERROR line waits here for room.
    room: Condvar,
    /// A flush waits here for the writer thread.
    progress: Condvar,
    spare: Mutex<Vec<Vec<u8>>>,
    dropped: [AtomicU64; 5],
    write_errors: AtomicU64,
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `len` more bytes fit. A line too big for the byte bound goes
    /// into an empty queue alone.
    fn fits(&self, state: &State, len: usize) -> bool {
        state.lines.is_empty()
            || (state.lines.len() < self.config.max_lines
                && state.bytes + len <= self.config.max_bytes)
    }

    /// Whether a fifth or less of the queue would be free, in lines or bytes.
    fn nearly_full(&self, state: &State, len: usize) -> bool {
        let free_lines = self.config.max_lines.saturating_sub(state.lines.len());
        let free_bytes = self.config.max_bytes.saturating_sub(state.bytes + len);
        free_lines <= self.config.max_lines / 5 || free_bytes <= self.config.max_bytes / 5
    }

    fn drop_line(&self, level: Level, line: Vec<u8>) {
        self.dropped[slot(level)].fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        ::metrics::counter!("log_lines_dropped_total", "level" => LEVELS[slot(level)]).increment(1);
        self.recycle(line);
    }

    fn take_buffer(&self) -> Vec<u8> {
        self.spare
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop()
            .unwrap_or_default()
    }

    fn recycle(&self, mut line: Vec<u8>) {
        if line.capacity() == 0 || line.capacity() > SPARE_MAX_BYTES {
            return;
        }
        line.clear();
        let mut spare = self.spare.lock().unwrap_or_else(PoisonError::into_inner);
        if spare.len() < SPARE_BUFFERS {
            spare.push(line);
        }
    }

    fn write_error(&self) {
        self.write_errors.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "metrics")]
        ::metrics::counter!("log_write_errors_total").increment(1);
    }
}

/// The sending half of the queue.
pub(crate) struct LineQueue {
    shared: Arc<Shared>,
}

impl LineQueue {
    /// A queue bounded by `config` and the thread that writes it to `out`.
    ///
    /// The thread writes what is left and exits once the queue is dropped.
    pub(crate) fn spawn<W: Write + Send + 'static>(
        out: W,
        config: QueueConfig,
    ) -> io::Result<Self> {
        let shared = Arc::new(Shared {
            config,
            state: Mutex::default(),
            wake: Condvar::new(),
            room: Condvar::new(),
            progress: Condvar::new(),
            spare: Mutex::default(),
            dropped: Default::default(),
            write_errors: AtomicU64::new(0),
        });
        let writer = Arc::clone(&shared);
        std::thread::Builder::new()
            .name("log-writer".into())
            .spawn(move || {
                let _writing = Writing::start();
                write_lines(&writer, out);
            })?;
        Ok(Self { shared })
    }

    /// A writer for one INFO line, queued when it drops.
    #[cfg(test)]
    pub(crate) fn line(&self) -> QueuedLine<'_> {
        self.line_as(Level::INFO, Class::Low)
    }

    fn line_as(&self, level: Level, class: Class) -> QueuedLine<'_> {
        QueuedLine {
            queue: self,
            line: self.shared.take_buffer(),
            level,
            class,
        }
    }

    /// Queue `line`, or drop and count it when the queue is short of room.
    fn push(&self, line: Vec<u8>, level: Level, class: Class) {
        let shared = &*self.shared;
        let mut state = shared.lock();
        match class {
            Class::Keep => {}
            Class::Low => {
                if shared.nearly_full(&state, line.len()) {
                    drop(state);
                    shared.drop_line(level, line);
                    return;
                }
            }
            Class::High => {
                let deadline = Instant::now() + WAIT_FOR_ROOM;
                while !shared.fits(&state, line.len()) {
                    let Some(waited) = wait_until(&shared.room, state, deadline) else {
                        shared.drop_line(level, line);
                        return;
                    };
                    state = waited;
                }
            }
        }
        state.bytes += line.len();
        state.lines.push_back(line);
        state.queued += 1;
        drop(state);
        shared.wake.notify_one();
    }

    /// Lines dropped at `level`.
    #[cfg(test)]
    fn dropped(&self, level: Level) -> u64 {
        self.shared.dropped[slot(level)].load(Ordering::Relaxed)
    }

    /// Wait up to `timeout` for every line queued so far to be written, and
    /// say whether it was.
    pub(crate) fn flush(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let shared = &*self.shared;
        let mut state = shared.lock();
        let target = state.queued;
        while state.written < target {
            let Some(waited) = wait_until(&shared.progress, state, deadline) else {
                return false;
            };
            state = waited;
        }
        true
    }

    /// [`flush`](Self::flush), then have the writer thread report the lines
    /// dropped since its last report, all within `timeout`. The exit hook
    /// that calls it is unix only.
    #[cfg(any(unix, test))]
    pub(crate) fn finish(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        if !self.flush(timeout) {
            return false;
        }
        let shared = &*self.shared;
        let mut state = shared.lock();
        let target = state.reports + 1;
        state.report_requested = true;
        shared.wake.notify_one();
        while state.reports < target {
            let Some(waited) = wait_until(&shared.progress, state, deadline) else {
                return false;
            };
            state = waited;
        }
        true
    }
}

impl Drop for LineQueue {
    fn drop(&mut self) {
        self.shared.lock().closed = true;
        self.shared.wake.notify_one();
    }
}

/// Wait on `condvar` until it is notified or `deadline` passes, or `None`
/// once it has passed.
fn wait_until<'a>(
    condvar: &Condvar,
    state: MutexGuard<'a, State>,
    deadline: Instant,
) -> Option<MutexGuard<'a, State>> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return None;
    }
    Some(
        condvar
            .wait_timeout(state, left)
            .unwrap_or_else(PoisonError::into_inner)
            .0,
    )
}

/// Makes the [`QueuedLine`] for each event, classed by its level and target.
#[derive(Clone, Copy)]
pub(crate) struct QueueWriter(pub &'static LineQueue);

impl QueueWriter {
    /// A writer for one ERROR line.
    pub(crate) fn make_error(self) -> QueuedLine<'static> {
        self.0.line_as(Level::ERROR, Class::High)
    }
}

impl<'a> MakeWriter<'a> for QueueWriter {
    type Writer = QueuedLine<'static>;

    fn make_writer(&'a self) -> Self::Writer {
        self.0.line_as(Level::INFO, Class::Low)
    }

    fn make_writer_for(&'a self, meta: &Metadata<'_>) -> Self::Writer {
        self.0.line_as(*meta.level(), Class::of(meta))
    }
}

/// One log line, buffered as it is formatted and queued when it drops.
pub(crate) struct QueuedLine<'a> {
    queue: &'a LineQueue,
    line: Vec<u8>,
    level: Level,
    class: Class,
}

impl Write for QueuedLine<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.line.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for QueuedLine<'_> {
    fn drop(&mut self) {
        let _writing = Writing::start();
        let line = std::mem::take(&mut self.line);
        if line.is_empty() {
            self.queue.shared.recycle(line);
        } else {
            self.queue.push(line, self.level, self.class);
        }
    }
}

/// The writer thread: write the queued lines to `out` in order until the
/// queue is dropped, and report the drops every [`REPORT_EVERY`].
fn write_lines<W: Write>(shared: &Shared, mut out: W) {
    let config = shared.config;
    let batch_records = config.batch_records.max(1);
    let mut batch: Vec<Vec<u8>> = Vec::with_capacity(batch_records);
    let mut pending: Vec<u8> = Vec::new();
    let mut reported = [0_u64; 5];
    let mut last_report = Instant::now();
    loop {
        let mut state = shared.lock();
        while state.lines.is_empty() && !state.closed && !state.report_requested {
            let left = REPORT_EVERY.saturating_sub(last_report.elapsed());
            if left.is_zero() {
                break;
            }
            state = shared
                .wake
                .wait_timeout(state, left)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        let mut bytes = 0;
        while let Some(next) = state.lines.front() {
            let full = batch.len() >= batch_records
                || (!batch.is_empty() && bytes + next.len() > config.batch_bytes);
            if full {
                break;
            }
            bytes += next.len();
            if let Some(line) = state.lines.pop_front() {
                batch.push(line);
            }
        }
        state.bytes -= bytes;
        let report_requested = std::mem::take(&mut state.report_requested);
        let closed = state.closed && state.lines.is_empty();
        drop(state);
        shared.room.notify_all();

        let taken = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        write_batch(shared, &mut out, &mut batch, &mut pending);
        if report_requested || closed || last_report.elapsed() >= REPORT_EVERY {
            report_drops(shared, &mut out, &mut reported);
            last_report = Instant::now();
        }
        let mut state = shared.lock();
        state.written += taken;
        if report_requested {
            state.reports += 1;
        }
        drop(state);
        shared.progress.notify_all();
        if closed {
            return;
        }
    }
}

/// Write `batch` the way the config says and recycle its buffers.
fn write_batch<W: Write>(
    shared: &Shared,
    out: &mut W,
    batch: &mut Vec<Vec<u8>>,
    pending: &mut Vec<u8>,
) {
    if batch.is_empty() {
        return;
    }
    let limit = match shared.config.writes {
        Writes::PerLine => 0,
        Writes::Buffered => usize::MAX,
        Writes::BufferedPipe => PIPE_BUF,
    };
    for mut line in batch.drain(..) {
        if !pending.is_empty() && pending.len() + line.len() > limit {
            write_out(shared, out, pending);
        }
        if line.len() > limit {
            write_out(shared, out, &mut line);
        } else {
            pending.extend_from_slice(&line);
        }
        shared.recycle(line);
    }
    write_out(shared, out, pending);
    if out.flush().is_err() {
        shared.write_error();
    }
}

/// One write of `bytes`, counted when it fails, then clear them.
fn write_out<W: Write>(shared: &Shared, out: &mut W, bytes: &mut Vec<u8>) {
    if !bytes.is_empty() && out.write_all(bytes).is_err() {
        shared.write_error();
    }
    bytes.clear();
}

/// Write one WARN line naming the lines dropped per level since `reported`,
/// straight to `out`, so a full queue can't drop the report too.
fn report_drops<W: Write>(shared: &Shared, out: &mut W, reported: &mut [u64; 5]) {
    let mut counts = Vec::new();
    for (index, seen) in reported.iter_mut().enumerate() {
        let total = shared.dropped[index].load(Ordering::Relaxed);
        if total > *seen {
            counts.push((LEVELS[index], total - *seen));
            *seen = total;
        }
    }
    if counts.is_empty() {
        return;
    }
    let mut line = drop_report(&counts, shared.config.report);
    write_out(shared, out, &mut line);
    if out.flush().is_err() {
        shared.write_error();
    }
}

/// The time as a log line has it.
pub(super) fn now() -> String {
    let mut timestamp = String::new();
    if UtcTime::rfc_3339()
        .format_time(&mut Writer::new(&mut timestamp))
        .is_err()
    {
        timestamp.clear();
    }
    timestamp
}

/// The drop report line in `layout`.
fn drop_report(counts: &[(&str, u64)], layout: ReportLayout) -> Vec<u8> {
    const MESSAGE: &str = "log lines dropped because the log writer fell behind";
    let timestamp = now();
    let dropped: Vec<String> = counts
        .iter()
        .map(|(level, count)| format!("\"{level}\":{count}"))
        .collect();
    let dropped = dropped.join(",");
    let line = match layout {
        ReportLayout::Json => format!(
            "{{\"timestamp\":\"{timestamp}\",\"level\":\"WARN\",\"fields\":{{\"message\":\"{MESSAGE}\",\"dropped\":{{{dropped}}}}},\"target\":\"scalo::logger\"}}\n"
        ),
        ReportLayout::Text => {
            format!("{timestamp}  WARN scalo::logger: {MESSAGE} dropped={{{dropped}}}\n")
        }
    };
    line.into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc::{self, Receiver, Sender};

    use super::super::ScrubSettings;
    use super::super::masking::{log_scrubber, make_masking_writer};
    use grippo::scrub::Redaction;

    /// A writer whose first write blocks until its sender drops.
    struct Stalled(Receiver<()>);

    impl Write for Stalled {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let _ = self.0.recv();
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// Bytes written and the size of each write, shared with the test.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<(Vec<u8>, Vec<usize>)>>);

    impl Write for Captured {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let mut captured = self.0.lock().unwrap();
            captured.0.extend_from_slice(buf);
            captured.1.push(buf.len());
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        fn take(&self) -> String {
            let mut captured = self.0.lock().unwrap();
            captured.1.clear();
            String::from_utf8(std::mem::take(&mut captured.0)).unwrap()
        }

        fn writes(&self) -> Vec<usize> {
            self.0.lock().unwrap().1.clone()
        }

        fn len(&self) -> usize {
            self.0.lock().unwrap().0.len()
        }
    }

    /// A writer that says whether its thread is [`Writing`].
    struct Asks(Sender<bool>);

    impl Write for Asks {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            let _ = self.0.send(is_writing());
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    /// The writer thread, and one that masks a line, say so to the panic hook.
    #[test]
    fn a_thread_that_writes_a_line_says_so() {
        let (tell, told) = mpsc::channel();
        let queue = LineQueue::spawn(Asks(tell.clone()), QueueConfig::default()).unwrap();
        queue.line().write_all(b"line\n").unwrap();
        assert!(queue.flush(Duration::from_secs(5)));
        assert_eq!(told.try_iter().collect::<Vec<bool>>(), [true], "the writer");

        let masked = subscriber(move || Asks(tell.clone()), false);
        tracing::subscriber::with_default(masked, || tracing::info!("line"));
        let masking: Vec<bool> = told.try_iter().collect();
        assert!(!masking.is_empty() && masking.iter().all(|is| *is));
        assert!(!is_writing(), "not once it's done");
    }

    /// A writer whose every write fails.
    struct Broken;

    impl Write for Broken {
        fn write(&mut self, _: &[u8]) -> io::Result<usize> {
            Err(io::Error::other("closed"))
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    fn leaked<W: Write + Send + 'static>(out: W, config: QueueConfig) -> &'static LineQueue {
        Box::leak(Box::new(LineQueue::spawn(out, config).unwrap()))
    }

    /// A subscriber writing through the masking writer `setup` builds, to
    /// what `inner` makes: text, or JSON with service fields.
    fn subscriber<M>(inner: M, is_json: bool) -> Box<dyn tracing::Subscriber + Send + Sync>
    where
        M: for<'w> MakeWriter<'w> + Send + Sync + 'static,
    {
        let scrubber = log_scrubber(
            &["password".to_string()],
            &Redaction::Mask,
            &ScrubSettings::default(),
        )
        .unwrap();
        if is_json {
            let writer = make_masking_writer(
                inner,
                scrubber,
                true,
                Some("svc".into()),
                Some("1.0".into()),
            );
            Box::new(
                tracing_subscriber::fmt()
                    .json()
                    .without_time()
                    .with_writer(writer)
                    .finish(),
            )
        } else {
            let writer = make_masking_writer(inner, scrubber, false, None, None);
            Box::new(
                tracing_subscriber::fmt()
                    .with_ansi(false)
                    .without_time()
                    .with_writer(writer)
                    .finish(),
            )
        }
    }

    /// Wait up to 5 s for `captured` to hold `len` bytes.
    fn wait_for(captured: &Captured, len: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while captured.len() < len && Instant::now() < deadline {
            std::thread::yield_now();
        }
    }

    /// A tokio task logs and finishes while the writer blocks for good. INFO
    /// past the queue is dropped and counted, WARN waits its bound and is
    /// dropped too, and a security event and an audit event are queued past
    /// the bounds.
    #[test]
    fn a_stalled_writer_blocks_no_task_and_drops_are_counted_per_level() {
        let (release, stall): (Sender<()>, Receiver<()>) = mpsc::channel();
        // One line a write, so the writer takes one line before it stalls.
        let config = QueueConfig {
            max_lines: 5,
            batch_records: 1,
            ..QueueConfig::default()
        };
        let queue = leaked(Stalled(stall), config);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        for is_json in [false, true] {
            let (info, warn) = (queue.dropped(Level::INFO), queue.dropped(Level::WARN));
            let kept = queue.shared.lock().lines.len();
            let finished =
                tracing::subscriber::with_default(subscriber(QueueWriter(queue), is_json), || {
                    runtime.block_on(async {
                        let task = tokio::spawn(async {
                            for i in 0..100 {
                                tracing::info!(i, password = "hunter2", "line");
                            }
                            for i in 0..10 {
                                tracing::warn!(i, "warning");
                            }
                            tracing::warn!(target: "security", "kept");
                            tracing::info!(audit = true, "kept too");
                        });
                        tokio::time::timeout(Duration::from_secs(5), task).await
                    })
                });
            std::assert_matches!(finished, Ok(Ok(())), "the task finished, json {is_json}");
            let info = queue.dropped(Level::INFO) - info;
            let warn = queue.dropped(Level::WARN) - warn;
            assert!(info >= 95, "INFO dropped {info}, json {is_json}");
            assert!(warn >= 8, "WARN dropped {warn}, json {is_json}");
            let queued = queue.shared.lock().lines.len();
            assert!(
                queued >= kept + 2,
                "the kept lines are queued, json {is_json}"
            );
        }
        assert!(
            !queue.flush(Duration::from_millis(50)),
            "a stalled flush gives up"
        );
        drop(release);
    }

    /// Lines come out byte for byte as the masking writer writes them
    /// straight to its destination, and a flush waits for them.
    #[test]
    fn queued_lines_match_a_direct_write_byte_for_byte() {
        let (queued, direct) = (Captured::default(), Captured::default());
        let queue = leaked(queued.clone(), QueueConfig::default());
        let emit = || {
            tracing::info!(password = "hunter2", user = "bob", "first line");
            tracing::warn!(url = "postgres://svc:secret@db/app", "second line");
        };
        for is_json in [false, true] {
            tracing::subscriber::with_default(subscriber(QueueWriter(queue), is_json), emit);
            assert!(
                queue.flush(Duration::from_secs(5)),
                "flushed, json {is_json}"
            );
            let to_direct = direct.clone();
            tracing::subscriber::with_default(subscriber(move || to_direct.clone(), is_json), emit);
            let (queued, direct) = (queued.take(), direct.take());
            assert_eq!(queued.lines().count(), 2, "json {is_json}:\n{queued}");
            assert!(
                !queued.contains("hunter2") && !queued.contains("secret@"),
                "{queued}"
            );
            assert_eq!(queued, direct, "json {is_json}");
        }
        assert_eq!(queue.dropped(Level::INFO), 0);
    }

    /// Lines still queued when the queue drops are written in order before
    /// the thread exits. Each write keeps to its bound and ends on a line end.
    #[test]
    fn writes_keep_order_whole_lines_and_the_write_bounds() {
        let short = |n: usize| format!("line {n}\n").into_bytes();
        let long = |n: usize| format!("{n:04} {}\n", "x".repeat(5000)).into_bytes();
        // (writes, line maker, the largest write allowed)
        let cases: [(Writes, &dyn Fn(usize) -> Vec<u8>, usize); 4] = [
            (Writes::Buffered, &short, 65_536),
            (Writes::BufferedPipe, &short, PIPE_BUF),
            (Writes::BufferedPipe, &long, 5006),
            (Writes::PerLine, &short, 9),
        ];
        for (writes, make, largest) in cases {
            let captured = Captured::default();
            let config = QueueConfig {
                writes,
                ..QueueConfig::default()
            };
            let queue = LineQueue::spawn(captured.clone(), config).unwrap();
            let mut expected: Vec<u8> = Vec::new();
            for n in 0..1000 {
                let line = make(n);
                expected.extend_from_slice(&line);
                queue.line().write_all(&line).unwrap();
            }
            drop(queue);
            wait_for(&captured, expected.len());
            let sizes = captured.writes();
            let text = captured.take();
            assert_eq!(text.as_bytes(), expected.as_slice(), "{writes:?}");
            assert!(
                sizes.iter().all(|&size| size <= largest),
                "{writes:?}: a write past {largest}: {:?}",
                sizes.iter().max()
            );
            if writes == Writes::PerLine {
                assert_eq!(sizes.len(), 1000, "one write a line");
            }
            let mut at = 0;
            for size in sizes {
                at += size;
                assert_eq!(expected[at - 1], b'\n', "{writes:?}: a write ends a line");
            }
        }
    }

    /// A finish writes the drop count after the queued lines, once, as a
    /// WARN line in the logger's layout.
    #[test]
    fn finish_reports_the_drops_after_the_lines() {
        for layout in [ReportLayout::Text, ReportLayout::Json] {
            let captured = Captured::default();
            let config = QueueConfig {
                report: layout,
                ..QueueConfig::default()
            };
            let queue = LineQueue::spawn(captured.clone(), config).unwrap();
            queue.line().write_all(b"kept\n").unwrap();
            queue.shared.drop_line(Level::INFO, Vec::new());
            queue.shared.drop_line(Level::INFO, Vec::new());
            queue.shared.drop_line(Level::DEBUG, Vec::new());
            assert!(queue.finish(Duration::from_secs(5)), "{layout:?}");
            let text = captured.take();
            let (first, report) = text.split_once('\n').unwrap();
            assert_eq!(first, "kept");
            assert!(report.contains("WARN"), "{report}");
            assert!(
                report.contains("\"DEBUG\":1") && report.contains("\"INFO\":2"),
                "{report}"
            );
            if layout == ReportLayout::Json {
                let value: serde_json::Value = serde_json::from_str(report.trim_end()).unwrap();
                assert_eq!(value["fields"]["dropped"]["INFO"], 2);
            }
            assert!(queue.finish(Duration::from_secs(5)));
            assert_eq!(captured.take(), "", "nothing new to report");
        }
    }

    /// A failed write is counted, and the writer carries on.
    #[test]
    fn failed_writes_are_counted() {
        let queue = LineQueue::spawn(Broken, QueueConfig::default()).unwrap();
        for _ in 0..3 {
            queue.line().write_all(b"lost\n").unwrap();
            assert!(queue.flush(Duration::from_secs(5)));
        }
        assert!(queue.shared.write_errors.load(Ordering::Relaxed) >= 3);
    }

    /// The byte bound holds as the line bound does: with a fifth or less of
    /// the bytes free, INFO is dropped.
    #[test]
    fn the_byte_bound_drops_info() {
        let (release, stall): (Sender<()>, Receiver<()>) = mpsc::channel();
        let config = QueueConfig {
            max_bytes: 1000,
            batch_records: 1,
            ..QueueConfig::default()
        };
        let queue = LineQueue::spawn(Stalled(stall), config).unwrap();
        for _ in 0..20 {
            queue.line().write_all(&[b'x'; 99]).unwrap();
        }
        assert!(queue.shared.lock().bytes <= 1000);
        assert!(queue.dropped(Level::INFO) >= 10);
        drop(release);
    }
}
