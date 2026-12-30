// Project:   scalo
// File:      crates/scalo/src/sub/io/rotating.rs
// Purpose:   The live file under NdjsonWriter: open, append, rotate, retain
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The live file under [`super::NdjsonWriter`].
//!
//! Opening cuts a last line with no newline back to the newline before it. An
//! append lands whole or is cut back off. Stamped rotation renames the live
//! file to `<name>.<local YYYYMMDDTHHMMSS>[.N]`, then applies the count and age
//! limits and compresses all but the six newest rotated files with
//! `compress_rotated`. Numbered rotation moves `<name>.1` onwards up one,
//! renames the live file to `<name>.1`, then deletes numbers past `max_files`.
//! Either then deletes the oldest files past `max_total_bytes`.

use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use jiff::tz::TimeZone;
use jiff::{SignedDuration, Timestamp, ZonedDateTime};
use tracing::{debug, warn};

use super::config::{FileMode, FileWriterConfig, RotatedNaming, RotationPeriod};
use crate::compression::{Codec, Compression};

/// Rotated files left uncompressed when `compress_rotated` names a codec, newest first.
const KEEP_UNCOMPRESSED: usize = 6;

/// Suffix format of a rotated file, in local time.
const STAMP_FORMAT: &str = "%Y%m%dT%H%M%S";

/// How far a clock can go back and rotated names still sort in the order the
/// files were written. Covers the end of daylight saving, two hours in one zone.
const CLOCK_BACK: SignedDuration = SignedDuration::from_hours(2);

/// Length of a formatted [`STAMP_FORMAT`] for years 1000 to 9999.
const STAMP_LEN: usize = 15;

/// How much of a file its lines are counted in at a time.
const COUNT_CHUNK: usize = 64 * 1024;

/// How far back the partial-line scan reads at a time.
const SCAN_CHUNK: u64 = 64 * 1024;

/// Why a rotation ran.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Trigger {
    /// The time period of the last write has passed.
    Time,
    /// The write would take the file past `max_bytes`.
    Size,
}

impl Trigger {
    pub(super) const fn as_str(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Size => "size",
        }
    }
}

/// What opening does to bytes already in the file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OpenMode {
    /// Keep them and write after them.
    Append,
    /// Drop them.
    Truncate,
}

/// The open live file and what the writer tracks about it.
#[derive(Debug)]
pub(super) struct LiveFile {
    file: File,
    len: u64,
    /// Local hour of the last write, for the time trigger.
    period: Option<Period>,
}

/// An hour of local time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Period {
    date: jiff::civil::Date,
    hour: i8,
}

impl Period {
    fn of(at: SystemTime) -> Option<Self> {
        let zoned = Timestamp::try_from(at)
            .ok()?
            .to_zoned_datetime(TimeZone::system());
        Some(Self {
            date: zoned.date(),
            hour: zoned.hour(),
        })
    }

    /// Whether `now` starts a new period after `self`.
    fn passed(self, now: Self, rotation: RotationPeriod) -> bool {
        match rotation {
            RotationPeriod::Hourly => now != self,
            RotationPeriod::Daily => now.date > self.date,
            RotationPeriod::Never => false,
        }
    }
}

/// Opened, with the bytes cut off its end.
pub(super) struct Opened {
    pub(super) live: LiveFile,
    pub(super) cut: u64,
}

impl LiveFile {
    /// Opens or creates `path` at its end, cutting a partial last line. Syncs
    /// the directory after creating the file when `durable` is set.
    pub(super) fn open(
        path: &Path,
        config: &FileWriterConfig,
        mode: OpenMode,
    ) -> io::Result<Opened> {
        let existed = path.exists();
        let mut options = file_options(config.write.file_mode);
        options.read(true).write(true).create(true);
        if mode == OpenMode::Truncate {
            options.truncate(true);
        }
        let mut file = options.open(path)?;
        let meta = file.metadata()?;
        let len = meta.len();
        let kept = if len == 0 {
            0
        } else {
            let kept = last_newline_end(&mut file, len)?;
            if kept < len {
                file.set_len(kept)?;
                if config.write.durable {
                    file.sync_data()?;
                }
            }
            kept
        };
        file.seek(SeekFrom::Start(kept))?;
        if !existed && config.write.durable {
            sync_dir(parent_of(path))?;
        }
        let last_write = if existed {
            meta.modified().unwrap_or_else(|_| SystemTime::now())
        } else {
            SystemTime::now()
        };
        Ok(Opened {
            live: Self {
                file,
                len: kept,
                period: Period::of(last_write),
            },
            cut: len - kept,
        })
    }

    pub(super) const fn len(&self) -> u64 {
        self.len
    }

    pub(super) fn metadata(&self) -> io::Result<fs::Metadata> {
        self.file.metadata()
    }

    /// The trigger due before writing `incoming` bytes at `now`, if any.
    pub(super) fn rotation_due(
        &self,
        now: SystemTime,
        incoming: usize,
        config: &FileWriterConfig,
    ) -> Option<Trigger> {
        let incoming = u64::try_from(incoming).unwrap_or(u64::MAX);
        if let Some(max) = config.write.rotates_at()
            && self.len > 0
            && self.len.saturating_add(incoming) > max
        {
            return Some(Trigger::Size);
        }
        if config.rotation == RotationPeriod::Never {
            return None;
        }
        let (last, now) = (self.period?, Period::of(now)?);
        last.passed(now, config.rotation).then_some(Trigger::Time)
    }

    /// Writes `body`, then syncs it when `durable`. On any error the file
    /// goes back to its length before the call, so a retry never follows half
    /// a line.
    pub(super) fn append(&mut self, body: &[u8], durable: bool, now: SystemTime) -> io::Result<()> {
        let written = self.file.write_all(body).and_then(|()| {
            if durable {
                self.file.sync_data()
            } else {
                Ok(())
            }
        });
        match written {
            Ok(()) => {
                self.len += u64::try_from(body.len()).unwrap_or(u64::MAX);
                self.period = Period::of(now).or(self.period);
                Ok(())
            }
            Err(e) => {
                if let Err(cut) = self.cut_to(self.len) {
                    warn!(error = %e, %cut, "could not cut a partial write from the file");
                }
                Err(e)
            }
        }
    }

    fn cut_to(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)?;
        self.file.seek(SeekFrom::Start(len)).map(drop)
    }

    /// Syncs the file's data to disk.
    pub(super) fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
    }
}

/// The length of `file` up to and including its last newline: `len` when it
/// ends in one, 0 when it has none.
fn last_newline_end(file: &mut (impl Read + Seek), len: u64) -> io::Result<u64> {
    let mut last = [0_u8; 1];
    file.seek(SeekFrom::Start(len - 1))?;
    file.read_exact(&mut last)?;
    if last[0] == b'\n' {
        return Ok(len);
    }
    let mut buf = Vec::new();
    let mut end = len - 1;
    while end > 0 {
        let start = end.saturating_sub(SCAN_CHUNK);
        buf.resize(usize::try_from(end - start).unwrap_or(0), 0);
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut buf)?;
        if let Some(at) = buf.iter().rposition(|&b| b == b'\n') {
            return Ok(start + u64::try_from(at).unwrap_or(0) + 1);
        }
        end = start;
    }
    Ok(0)
}

/// Options that create files with `mode` on Unix, or `0666` before the umask
/// when it is unset. A Windows file takes its folder's ACL.
#[cfg(unix)]
fn file_options(mode: Option<FileMode>) -> OpenOptions {
    use std::os::unix::fs::OpenOptionsExt;
    let mut options = OpenOptions::new();
    if let Some(mode) = mode {
        options.mode(mode.bits());
    }
    options
}

/// Options that create files with `mode` on Unix. A Windows file takes its
/// folder's ACL.
#[cfg(not(unix))]
fn file_options(_mode: Option<FileMode>) -> OpenOptions {
    OpenOptions::new()
}

/// Creates `dir` and any missing parents, each with `mode` on Unix, or
/// `0777` before the umask when it is unset.
#[cfg_attr(not(unix), allow(unused_variables, reason = "only Unix sets a mode"))]
pub(super) fn create_dir(dir: &Path, mode: Option<FileMode>) -> io::Result<()> {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    if let Some(mode) = mode {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(mode.bits());
    }
    builder.create(dir)
}

/// Syncs a directory so a file created or renamed in it survives a crash.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    sync_file(&File::open(dir)?, dir)
}

/// Windows has no directory handle to sync. NTFS journals the rename itself.
#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps, reason = "the same signature as on Unix")]
pub(super) fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

/// Syncs `dir` and every directory above it with `sync`, because making `dir` can
/// have made any of them.
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
pub(crate) fn sync_to_root(
    dir: &Path,
    mut sync: impl FnMut(&Path) -> io::Result<()>,
) -> io::Result<()> {
    let dir = fs::canonicalize(dir).unwrap_or_else(|_| dir.to_path_buf());
    let above = dir.ancestors().filter(|dir| !dir.as_os_str().is_empty());
    for (index, dir) in above.enumerate() {
        match sync(dir) {
            // `dir` and its parent are the ones this process creates entries in, so
            // they must flush. One above them that it may not open isn't its own.
            Err(e) if index > 1 && e.kind() == io::ErrorKind::PermissionDenied => {}
            // macOS's sealed system volume refuses the full flush its sync_all asks for.
            #[cfg(target_os = "macos")]
            Err(e)
                if index > 1
                    && matches!(
                        e.kind(),
                        io::ErrorKind::ReadOnlyFilesystem | io::ErrorKind::Unsupported
                    ) => {}
            synced => synced?,
        }
    }
    Ok(())
}

/// Syncs `file`. A power-cut test goes by its `path`.
pub(crate) fn sync_file(file: &File, path: &Path) -> io::Result<()> {
    file.sync_all()?;
    #[cfg(all(test, unix))]
    super::power::synced(path);
    #[cfg(not(all(test, unix)))]
    let _ = path;
    Ok(())
}

pub(super) fn parent_of(path: &Path) -> &Path {
    path.parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
}

/// A rotated file beside the live one.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Rotated {
    path: PathBuf,
    stamp: String,
    number: u32,
    compressed: bool,
}

/// The suffix of `name` if it ends in a codec's extension, such as `.gz`.
fn compressed_suffix(name: &str) -> Option<&'static str> {
    Codec::ALL
        .into_iter()
        .filter_map(Codec::extension)
        .find(|ext| {
            name.strip_suffix(ext)
                .is_some_and(|rest| rest.ends_with('.'))
        })
}

/// Parses `<live>.<stamp>[.N][.<codec extension>]`, refusing every other name
/// so a sidecar such as `<live>.pos` is never touched. Every codec's extension
/// counts, so retention keeps working after `compress_rotated` changes.
fn parse_rotated(live: &OsStr, name: &OsStr) -> Option<(String, u32, bool)> {
    let rest = name
        .to_str()?
        .strip_prefix(live.to_str()?)?
        .strip_prefix('.')?;
    let (rest, compressed) = match compressed_suffix(rest) {
        Some(ext) => (&rest[..rest.len() - ext.len() - 1], true),
        None => (rest, false),
    };
    let (stamp, number) = match rest.split_once('.') {
        Some((stamp, n)) if !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()) => {
            (stamp, n.parse().ok()?)
        }
        Some(_) => return None,
        None => (rest, 0),
    };
    let bytes = stamp.as_bytes();
    let well_formed = bytes.len() == STAMP_LEN
        && bytes[8] == b'T'
        && bytes[..8].iter().chain(&bytes[9..]).all(u8::is_ascii_digit);
    well_formed.then(|| (stamp.to_owned(), number, compressed))
}

/// The rotated files of `live`, newest first.
fn rotated_files(live: &Path) -> io::Result<Vec<Rotated>> {
    let Some(live_name) = live.file_name() else {
        return Ok(Vec::new());
    };
    let mut found = Vec::new();
    for entry in fs::read_dir(parent_of(live))? {
        let entry = entry?;
        if let Some((stamp, number, compressed)) = parse_rotated(live_name, &entry.file_name()) {
            found.push(Rotated {
                path: entry.path(),
                stamp,
                number,
                compressed,
            });
        }
    }
    // An original comes before its compressed copy.
    found.sort_by(|a, b| {
        let newest_first = (&b.stamp, b.number).cmp(&(&a.stamp, a.number));
        newest_first.then(a.compressed.cmp(&b.compressed))
    });
    Ok(found)
}

/// When a stamped file was rotated and its number within that second, which its
/// name keeps through later rotations and compression.
#[cfg(feature = "transport-file")]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Stamp {
    at: String,
    number: u32,
}

#[cfg(feature = "transport-file")]
impl Stamp {
    /// Before every rotation.
    pub(crate) fn earliest() -> Self {
        Self {
            at: "00000000T000000".to_owned(),
            number: 0,
        }
    }

    /// Read back what `Display` wrote.
    pub(crate) fn parse(text: &str) -> Option<Self> {
        let (at, number, _) = parse_rotated(OsStr::new(""), OsStr::new(&format!(".{text}")))?;
        Some(Self { at, number })
    }
}

#[cfg(feature = "transport-file")]
impl std::fmt::Display for Stamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}", self.at, self.number)
    }
}

/// A rotated file, for a reader that follows the rotation.
#[cfg(feature = "transport-file")]
#[derive(Debug, Clone)]
pub(crate) struct RotatedFile {
    pub(crate) path: PathBuf,
    /// `None` under `numbered`, where each rotation changes the name.
    pub(crate) stamp: Option<Stamp>,
    pub(crate) codec: Codec,
}

/// The rotated files of `live` under `naming`, oldest first.
#[cfg(feature = "transport-file")]
pub(crate) fn rotated_oldest_first(
    live: &Path,
    naming: RotatedNaming,
) -> io::Result<Vec<RotatedFile>> {
    if naming == RotatedNaming::Numbered {
        let files = numbered_files(live)?.into_iter().rev();
        return Ok(files
            .map(|(_, path)| RotatedFile {
                path,
                stamp: None,
                codec: Codec::None,
            })
            .collect());
    }
    let mut files = rotated_files(live)?;
    files.sort_by(|a, b| {
        (&a.stamp, a.number, a.compressed).cmp(&(&b.stamp, b.number, b.compressed))
    });
    // A file beside its compressed copy is still being compressed.
    files.dedup_by(|b, a| (&a.stamp, a.number) == (&b.stamp, b.number));
    Ok(files
        .into_iter()
        .map(|file| RotatedFile {
            codec: Codec::ALL
                .into_iter()
                .find(|codec| file.compressed && codec.extension() == extension(&file.path))
                .unwrap_or(Codec::None),
            stamp: Some(Stamp {
                at: file.stamp,
                number: file.number,
            }),
            path: file.path,
        })
        .collect())
}

#[cfg(feature = "transport-file")]
fn extension(path: &Path) -> Option<&str> {
    path.extension()?.to_str()
}

/// The [`STAMP_FORMAT`] suffix for `at`, in its zone.
fn stamp(at: &ZonedDateTime) -> String {
    at.strftime(STAMP_FORMAT).to_string()
}

/// Renames the live file to its rotated name and returns that name. The
/// caller has dropped its handle.
pub(super) fn rename_live(live: &Path, naming: RotatedNaming) -> io::Result<PathBuf> {
    match naming {
        RotatedNaming::Stamped => rename_stamped(live),
        RotatedNaming::Numbered => rename_numbered(live),
    }
}

/// The last stamp a rotation at `now` goes on from. A file with a later one is
/// from a clock or a zone that was set back since, so it's older than the rest.
fn last_near(now: &ZonedDateTime) -> String {
    let now = now.datetime();
    let last = now.checked_add(CLOCK_BACK).unwrap_or(now);
    last.strftime(STAMP_FORMAT).to_string()
}

/// The stamp and number of the next rotated file after `existing`, newest first.
/// A reader takes the files in name order, so a clock that went back keeps the
/// stamp of the newest file near it.
fn next_stamp(now: &ZonedDateTime, existing: &[Rotated]) -> (String, u32) {
    let at = stamp(now);
    let last = last_near(now);
    match existing.iter().find(|file| file.stamp <= last) {
        Some(newest) if newest.stamp >= at => {
            (newest.stamp.clone(), newest.number.saturating_add(1))
        }
        _ => (at, 0),
    }
}

fn rename_stamped(live: &Path) -> io::Result<PathBuf> {
    let existing = rotated_files(live)?;
    let (at, mut number) = next_stamp(&ZonedDateTime::now(), &existing);
    loop {
        let target = rotated_name(live, &at, number);
        let taken = Codec::ALL
            .into_iter()
            .filter_map(Codec::extension)
            .any(|ext| with_extension(&target, ext).exists());
        if !target.exists() && !taken {
            fs::rename(live, &target)?;
            return Ok(target);
        }
        number += 1;
    }
}

/// `path` with `.<ext>` appended.
fn with_extension(path: &Path, ext: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(".");
    name.push(ext);
    PathBuf::from(name)
}

fn rotated_name(live: &Path, stamp: &str, number: u32) -> PathBuf {
    let mut name = live.as_os_str().to_owned();
    name.push(".");
    name.push(stamp);
    if number > 0 {
        name.push(format!(".{number}"));
    }
    PathBuf::from(name)
}

/// `<live>.<number>`.
fn numbered_name(live: &Path, number: u32) -> PathBuf {
    let mut name = live.as_os_str().to_owned();
    name.push(format!(".{number}"));
    PathBuf::from(name)
}

/// The number of `<live>.<N>`, for N from 1 with no leading zero, refusing
/// every other name.
fn parse_numbered(live: &OsStr, name: &OsStr) -> Option<u32> {
    let digits = name
        .to_str()?
        .strip_prefix(live.to_str()?)?
        .strip_prefix('.')?;
    if digits.starts_with('0') || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The numbered rotated files of `live`, lowest number first.
fn numbered_files(live: &Path) -> io::Result<Vec<(u32, PathBuf)>> {
    let Some(live_name) = live.file_name() else {
        return Ok(Vec::new());
    };
    let mut found = Vec::new();
    for entry in fs::read_dir(parent_of(live))? {
        let entry = entry?;
        if let Some(number) = parse_numbered(live_name, &entry.file_name()) {
            found.push((number, entry.path()));
        }
    }
    found.sort_unstable_by_key(|(number, _)| *number);
    Ok(found)
}

/// Moves `<live>.1` up to the first gap one number higher, highest first, then
/// renames the live file to `<live>.1`. Files past a gap stay put, so a
/// rotation that fails partway and is tried again moves nothing twice.
fn rename_numbered(live: &Path) -> io::Result<PathBuf> {
    let files = numbered_files(live)?;
    let run = files
        .iter()
        .zip(1..)
        .take_while(|((number, _), want)| number == want)
        .count();
    for (number, path) in files[..run].iter().rev() {
        fs::rename(path, numbered_name(live, number.saturating_add(1)))?;
    }
    let first = numbered_name(live, 1);
    fs::rename(live, &first)?;
    Ok(first)
}

/// The limit a rotated file was deleted by.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Limit {
    Age,
    Count,
    Size,
}

impl Limit {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Age => "age",
            Self::Count => "count",
            Self::Size => "size",
        }
    }
}

/// Told how many lines each deleted file held, and by which limit it went.
pub(crate) type OnDelete = fn(lines: u64, by: Limit);

/// Deletes rotated files for one writer.
#[derive(Clone, Copy)]
pub(super) struct Retention<'a> {
    pub(super) config: &'a FileWriterConfig,
    pub(super) label: &'a str,
    /// Bytes about to be written to the new live file.
    pub(super) incoming: usize,
    /// Set, each file is read for its lines before it goes.
    pub(super) on_delete: Option<OnDelete>,
}

impl Retention<'_> {
    /// Applies the retention `naming` calls for to the rotated files of `live`.
    /// Failures are logged and skipped: retention never fails a write.
    pub(super) fn apply(self, live: &Path) {
        let kept = match self.config.write.naming {
            RotatedNaming::Stamped => retain_stamped(live, self),
            RotatedNaming::Numbered => retain_numbered(live, self),
        };
        let kept = match kept {
            Ok(kept) => kept,
            Err(e) => {
                let label = self.label;
                warn!(label, path = %live.display(), error = %e, "could not list rotated files");
                return;
            }
        };
        let Some(total) = self.config.write.total() else {
            return;
        };
        // The live file can grow to its own limit before the next rotation, or
        // past it by one write.
        let live_most = self.config.write.rotates_at().unwrap_or(0);
        let incoming = u64::try_from(self.incoming).unwrap_or(u64::MAX);
        let room = total.saturating_sub(live_most.max(incoming));
        let mut used = 0_u64;
        for (index, path) in kept.into_iter().enumerate() {
            used = used.saturating_add(fs::metadata(&path).map_or(0, |meta| meta.len()));
            // The newest stays whatever its size, until one is newer.
            if index > 0 && used > room {
                self.delete(&path, Limit::Size);
            }
        }
    }

    /// Whether `path` is gone.
    fn delete(self, path: &Path, by: Limit) -> bool {
        let label = self.label;
        let lines = self.on_delete.map(|on_delete| {
            let (lines, ended) = count_lines(path);
            if let Err(e) = ended {
                warn!(label, path = %path.display(), lines, error = %e, "counted only some of a rotated file's lines");
            }
            (on_delete, lines)
        });
        match fs::remove_file(path) {
            Ok(()) => {
                debug!(label, path = %path.display(), limit = by.as_str(), "rotated file removed");
                if let Some((on_delete, lines)) = lines {
                    on_delete(lines, by);
                }
                true
            }
            Err(e) => {
                warn!(label, path = %path.display(), error = %e, "could not remove a rotated file");
                false
            }
        }
    }
}

/// The lines in a rotated file, decompressed where its name says so, up to the
/// first error.
fn count_lines(path: &Path) -> (u64, io::Result<()>) {
    let mut lines = 0;
    let ended = each_chunk(path, |chunk| {
        lines += memchr::memchr_iter(b'\n', chunk).count() as u64;
    });
    (lines, ended)
}

fn each_chunk(path: &Path, mut read: impl FnMut(&[u8])) -> io::Result<()> {
    let extension = path.extension().and_then(OsStr::to_str);
    let codec = Codec::ALL
        .into_iter()
        .find(|codec| extension.is_some() && codec.extension() == extension)
        .unwrap_or(Codec::None);
    let mut reader = BufReader::with_capacity(
        COUNT_CHUNK,
        Compression::new(codec).decoder(File::open(path)?)?,
    );
    loop {
        let chunk = reader.fill_buf()?;
        if chunk.is_empty() {
            return Ok(());
        }
        read(chunk);
        let len = chunk.len();
        reader.consume(len);
    }
}

/// Deletes the numbered files of `live` past `max_files`, and returns the rest,
/// newest first.
fn retain_numbered(live: &Path, retention: Retention<'_>) -> io::Result<Vec<PathBuf>> {
    let keep = retention.config.write.max_files.unwrap_or(u32::MAX);
    let mut kept = Vec::new();
    for (number, path) in numbered_files(live)? {
        if number <= keep || !retention.delete(&path, Limit::Count) {
            kept.push(path);
        }
    }
    Ok(kept)
}

/// Applies the count and age limits to the stamped rotated files of `live`,
/// compresses those past the newest six, and returns the rest, newest first.
fn retain_stamped(live: &Path, retention: Retention<'_>) -> io::Result<Vec<PathBuf>> {
    let Retention { config, label, .. } = retention;
    let cutoff = Timestamp::now()
        .checked_sub(SignedDuration::from_hours(
            24 * i64::from(config.max_age_days),
        ))
        .ok()
        .map(|at| stamp(&at.to_zoned_datetime(TimeZone::system())))
        .filter(|s| s.len() == STAMP_LEN);
    let max_files = config
        .write
        .max_files
        .map_or(usize::MAX, |n| usize::try_from(n).unwrap_or(usize::MAX));
    let mut files = rotated_files(live)?;
    // A crash while compressing leaves a copy, which can be cut short.
    files.dedup_by(|copy, original| {
        let is_copy = copy.compressed
            && !original.compressed
            && (&copy.stamp, copy.number) == (&original.stamp, original.number);
        is_copy && fs::remove_file(&copy.path).is_ok()
    });
    let last = last_near(&ZonedDateTime::now());
    files.sort_by_key(|file| file.stamp > last);
    let mut kept = Vec::new();
    // Files within the age limit so far.
    let mut index = 0;
    for file in files {
        let too_old = cutoff.as_ref().is_some_and(|c| file.stamp < *c);
        if too_old || index >= max_files {
            let by = if too_old { Limit::Age } else { Limit::Count };
            if !retention.delete(&file.path, by) {
                kept.push(file.path);
            }
            continue;
        }
        index += 1;
        let is_packed = file.compressed || config.compress_rotated.is_none();
        if index <= KEEP_UNCOMPRESSED || is_packed {
            kept.push(file.path);
            continue;
        }
        match compress(&file.path, config) {
            Ok(packed) => kept.push(packed),
            Err(e) => {
                warn!(label, path = %file.path.display(), error = %e, "could not compress a rotated file");
                kept.push(file.path);
            }
        }
    }
    Ok(kept)
}

/// Compresses `path` to `<path>.<codec extension>`, removes it and returns the
/// new path. A failed copy removes the partial file and leaves `path`.
fn compress(path: &Path, config: &FileWriterConfig) -> io::Result<PathBuf> {
    let Some(ext) = config.compress_rotated.codec.extension() else {
        return Ok(path.to_path_buf());
    };
    let packed = with_extension(path, ext);
    if let Err(e) = write_compressed(path, &packed, config) {
        let _ = fs::remove_file(&packed);
        return Err(e);
    }
    fs::remove_file(path)?;
    debug!(path = %path.display(), "rotated file compressed");
    Ok(packed)
}

fn write_compressed(source: &Path, packed: &Path, config: &FileWriterConfig) -> io::Result<()> {
    let mut source = File::open(source)?;
    let dest = file_options(config.write.file_mode)
        .write(true)
        .create(true)
        .truncate(true)
        .open(packed)?;
    let mut encoder = config.compress_rotated.encoder(dest)?;
    io::copy(&mut source, &mut encoder)?;
    let dest = encoder.finish()?;
    // A file source finds the copy of the file it is on by this time.
    if let Err(e) = source
        .metadata()?
        .modified()
        .and_then(|at| dest.set_modified(at))
    {
        warn!(path = %packed.display(), error = %e, "could not keep a rotated file's modified time");
    }
    if config.write.durable {
        dest.sync_all()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Each directory up to the root is synced, and one far above that this
    /// process may not open is passed.
    #[cfg(any(
        feature = "spool",
        feature = "tiered-sink",
        all(feature = "transport-signed-files", unix)
    ))]
    #[test]
    fn a_sync_to_the_root_covers_every_directory_above() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("var").join("lib").join("relay");
        fs::create_dir_all(&dir).unwrap();
        let real = fs::canonicalize(&dir).unwrap();
        let every: Vec<_> = real.ancestors().collect();
        let mut synced = Vec::new();
        let denied = |_: &Path| Err(io::ErrorKind::PermissionDenied.into());
        sync_to_root(&dir, |dir| {
            synced.push(dir.to_path_buf());
            if synced.len() > 2 {
                denied(dir)
            } else {
                Ok(())
            }
        })
        .unwrap();
        assert_eq!(synced, every);
        for (at, kind) in [
            (0, io::ErrorKind::PermissionDenied),
            (1, io::ErrorKind::PermissionDenied),
            (2, io::ErrorKind::Other),
        ] {
            let failing = |dir: &Path| {
                let is_it = dir == every[at];
                if is_it { Err(kind.into()) } else { Ok(()) }
            };
            assert!(sync_to_root(&dir, failing).is_err(), "{kind} at {at}");
        }
    }

    #[test]
    fn last_newline_end_finds_the_end_of_the_last_whole_line() {
        let big_tail = {
            let mut body = b"a\n".to_vec();
            body.extend(std::iter::repeat_n(
                b'x',
                3 * usize::try_from(SCAN_CHUNK).unwrap() + 7,
            ));
            body
        };
        let cases: [(&[u8], u64); 7] = [
            (b"a\n", 2),
            (b"a\nb", 2),
            (b"a\nbb\ncc", 5),
            (b"no newline", 0),
            (b"x", 0),
            (b"\n", 1),
            (&big_tail, 2),
        ];
        for (body, want) in cases {
            let mut cursor = io::Cursor::new(body.to_vec());
            let got = last_newline_end(&mut cursor, body.len() as u64).unwrap();
            assert_eq!(
                got,
                want,
                "{:?}",
                String::from_utf8_lossy(&body[..body.len().min(20)])
            );
        }
    }

    #[test]
    fn parse_rotated_takes_only_rotated_names() {
        let live = OsStr::new("events.ndjson");
        let cases: [(&str, Option<(&str, u32, bool)>); 12] = [
            (
                "events.ndjson.20260302T140000",
                Some(("20260302T140000", 0, false)),
            ),
            (
                "events.ndjson.20260302T140000.3",
                Some(("20260302T140000", 3, false)),
            ),
            (
                "events.ndjson.20260302T140000.gz",
                Some(("20260302T140000", 0, true)),
            ),
            (
                "events.ndjson.20260302T140000.12.gz",
                Some(("20260302T140000", 12, true)),
            ),
            (
                "events.ndjson.20260302T140000.zst",
                Some(("20260302T140000", 0, true)),
            ),
            ("events.ndjson.20260302T140000.xgz", None),
            ("events.ndjson", None),
            ("events.ndjson.pos", None),
            ("events.ndjson.pos.tmp", None),
            ("events.ndjson.2026030T140000", None),
            ("events.ndjson.20260302T140000.x", None),
            ("other.ndjson.20260302T140000", None),
        ];
        for (name, want) in cases {
            let got = parse_rotated(live, OsStr::new(name));
            let want = want.map(|(s, n, c)| (s.to_owned(), n, c));
            assert_eq!(got, want, "{name}");
        }
    }

    #[test]
    fn period_passes_by_rotation() {
        let date = |d| jiff::civil::date(2026, 3, d);
        let at = |d, hour| Period {
            date: date(d),
            hour,
        };
        let cases = [
            (RotationPeriod::Hourly, at(2, 13), at(2, 13), false),
            (RotationPeriod::Hourly, at(2, 13), at(2, 14), true),
            (RotationPeriod::Hourly, at(2, 13), at(3, 13), true),
            (RotationPeriod::Daily, at(2, 13), at(2, 23), false),
            (RotationPeriod::Daily, at(2, 23), at(3, 0), true),
            (RotationPeriod::Daily, at(3, 0), at(2, 23), false),
            (RotationPeriod::Never, at(2, 13), at(9, 1), false),
        ];
        for (rotation, last, now, want) in cases {
            assert_eq!(
                last.passed(now, rotation),
                want,
                "{rotation:?} {last:?} -> {now:?}"
            );
        }
    }

    #[test]
    fn stamp_is_the_civil_time_to_the_second() {
        for (instant, want) in [
            ("2026-03-02T14:00:00+00:00[UTC]", "20260302T140000"),
            (
                "2026-03-02T14:00:00.999999999+00:00[UTC]",
                "20260302T140000",
            ),
            ("2026-12-31T23:59:59+10:00[+10:00]", "20261231T235959"),
            ("2026-01-01T00:00:00-05:00[-05:00]", "20260101T000000"),
            ("2026-07-04T09:05:03+05:30[+05:30]", "20260704T090503"),
        ] {
            let at: ZonedDateTime = instant.parse().unwrap();
            assert_eq!(stamp(&at), want, "{instant}");
        }
    }

    #[test]
    fn a_clock_that_goes_back_keeps_the_names_in_order() {
        // (rotated stamps and numbers, newest first, stamp and number of the next)
        let cases: [(&[(&str, u32)], _); 8] = [
            (&[], ("20260405T021000", 0)),
            (&[("20260405T020959", 3)], ("20260405T021000", 0)),
            (&[("20260405T021000", 0)], ("20260405T021000", 1)),
            (&[("20260405T025000", 4)], ("20260405T025000", 5)),
            (&[("20260405T041000", 0)], ("20260405T041000", 1)),
            (&[("20260405T041001", 0)], ("20260405T021000", 0)),
            (&[("20269999T999999", 0)], ("20260405T021000", 0)),
            (
                &[("20260405T090000", 0), ("20260405T025000", 4)],
                ("20260405T025000", 5),
            ),
        ];
        let now: ZonedDateTime = "2026-04-05T02:10:00+10:00[+10:00]".parse().unwrap();
        for (rotated, (at, number)) in cases {
            let existing: Vec<Rotated> = rotated
                .iter()
                .map(|&(at, number)| Rotated {
                    path: PathBuf::new(),
                    stamp: at.to_owned(),
                    number,
                    compressed: false,
                })
                .collect();
            let next = next_stamp(&now, &existing);
            assert_eq!(next, (at.to_owned(), number), "{rotated:?}");
        }
    }
}
