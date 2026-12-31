// Project:   scalo
// File:      crates/scalo/src/sub/transport/file.rs
// Purpose:   NDJSON file transport
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! # File Transport
//!
//! NDJSON (newline-delimited JSON) file transport for debugging, audit
//! trails, and replay. Wraps async file I/O behind the Transport traits.
//!
//! ## Send
//!
//! Appends one NDJSON line per record through [`crate::io::NdjsonWriter`],
//! a whole `send_batch` block in one write. Rotation by size or time,
//! `durable` syncing and file modes come from the writer's keys. Rotation is
//! off by default, and a reader of the same path follows a rotation only with
//! acknowledgements on.
//!
//! ## Receive
//!
//! Reads NDJSON lines from the file, tracking byte offset for commit.
//! Position is persisted to a `.pos` sidecar file so reads survive restarts,
//! written by temporary file and rename so a crash cannot truncate it.
//!
//! With an `acknowledgements` section that is enabled, the saved position
//! moves past each released line in file order, whatever its status but
//! `Errored`, so a later block delivered first never moves it past an earlier one. On Unix
//! the sidecar then names the file's device and inode too, and a reader that
//! finds the path renamed under it by rotation finishes the renamed file,
//! waits for its last line to be released, then reads each file rotated since,
//! oldest first and decompressed if need be, and last the one at the path. A
//! restart whose saved position names a rotated file finds that file by inode
//! or by the time in its name and reads its tail first. Without the section
//! the reader saves the highest offset released and does not follow a rotation.
//!
//! Only a line that ends in `\n` becomes a record. A trailing line without
//! one is held until the writer finishes it, so a file whose last line has no
//! newline never yields that line. A line over `max_line_bytes` is never held
//! whole: it comes back as a dead letter carrying its first `max_line_bytes`.
//!
//! At the end of the file `recv` reads again every 10 ms for up to
//! `recv_timeout_ms` (default 100) before it returns empty, so a loop over it
//! does not spin.
//!
//! ## Example
//!
//! ```rust,ignore
//! use scalo::transport::file::{FileTransport, FileTransportConfig};
//!
//! let config = FileTransportConfig { path: "/tmp/events.ndjson".into(), append: true, ..Default::default() };
//! let transport = FileTransport::new(&config).await?;
//! transport.send("events", bytes::Bytes::from_static(b"{\"msg\":\"hello\"}")).await;
//! ```

use super::ack::{
    AckControl, AckKind, AcknowledgementsConfig, AcknowledgingReceiver, HeldAcks, HeldSource,
};
use super::core::{Lifecycle, Meter};
use super::error::{TransportError, TransportResult};
use super::finalizer::DeliveryStatus;
use super::traits::{CommitToken, RecvBatch, TransportBase, TransportReceiver, TransportSender};
use super::types::{Message, PayloadFormat, SendResult};
use super::work_batch::WorkBatch;
use crate::compression::{AsyncDecoder, Codec, Compression};
use crate::framing::{DecodeLimits, Frame, Framing, Lf, StreamDecoder};
use crate::io::{
    FileWriteOptions, FileWriterConfig, NO_AGE_LIMIT, NdjsonWriter, ROTATED_ACCEPTS, RotatedFile,
    RotatedNaming, RotationPeriod, Stamp, rotated_oldest_first, write_durable,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};
use std::time::SystemTime;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, BufReader, ReadBuf};
use tokio::sync::Mutex;

/// Commit token for file transport.
///
/// Contains the byte offset in the file after reading the line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileToken {
    /// Byte offset after the line was read.
    pub offset: u64,
}

impl CommitToken for FileToken {}

impl std::fmt::Display for FileToken {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "file:{}", self.offset)
    }
}

/// Configuration for file transport.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FileTransportConfig {
    /// File path for read/write.
    pub path: String,

    /// Append to what the file holds (default). `false` empties the file
    /// when the first send opens it.
    #[serde(default = "default_append")]
    pub append: bool,

    /// Time rotation of the sent file. Default `never`.
    #[serde(default = "default_rotation")]
    pub rotation: RotationPeriod,

    /// Delete rotated files older than this many days, at each rotation.
    /// Unset by default: no age limit.
    #[serde(default)]
    pub max_age_days: Option<u32>,

    /// Codec for rotated files past the six newest: `none` (default), `gzip`
    /// or `zstd`.
    #[serde(default)]
    pub compress_rotated: Compression,

    /// Size rotation, retention by count, `durable` and file modes. An unset
    /// mode is private here: files `0600`, folders `0700`.
    #[serde(flatten)]
    pub write: FileWriteOptions,

    /// Inbound message filters (applied on recv before caller sees messages).
    #[serde(default)]
    pub filters_in: Vec<super::filter::FilterRule>,

    /// Outbound message filters (applied on send before transport dispatches).
    #[serde(default)]
    pub filters_out: Vec<super::filter::FilterRule>,

    /// Longest line read into memory, not counting its newline. Default
    /// 16 MiB. A longer line is read past without being held and returned as
    /// a dead letter carrying its first `max_line_bytes`.
    #[serde(default = "default_max_line_bytes")]
    pub max_line_bytes: usize,

    /// Longest `recv` waits at the end of the file for a new line, in ms,
    /// checking for one every 10 ms, before it returns empty. Default 100. 0
    /// returns empty at once.
    #[serde(default = "default_recv_timeout_ms")]
    pub recv_timeout_ms: u64,
}

fn default_append() -> bool {
    true
}

fn default_recv_timeout_ms() -> u64 {
    100
}

/// How often a `recv` waiting at the end of the file reads it again.
const EOF_POLL: std::time::Duration = std::time::Duration::from_millis(10);

fn default_rotation() -> RotationPeriod {
    RotationPeriod::Never
}

fn default_max_line_bytes() -> usize {
    16 * 1024 * 1024
}

impl Default for FileTransportConfig {
    fn default() -> Self {
        Self {
            path: String::new(),
            append: true,
            rotation: default_rotation(),
            max_age_days: None,
            compress_rotated: Compression::NONE,
            write: FileWriteOptions::default(),
            filters_in: Vec::new(),
            filters_out: Vec::new(),
            max_line_bytes: default_max_line_bytes(),
            recv_timeout_ms: default_recv_timeout_ms(),
        }
    }
}

impl FileTransportConfig {
    /// The writer settings and file name for the send side.
    fn writer_config(&self) -> TransportResult<(FileWriterConfig, String)> {
        let path = Path::new(&self.path);
        let name = path.file_name().and_then(|n| n.to_str()).ok_or_else(|| {
            TransportError::Config(format!("file path {:?} names no file", self.path))
        })?;
        let dir = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let compress_rotated = ROTATED_ACCEPTS
            .check(self.compress_rotated)
            .map_err(|e| TransportError::Config(e.to_string()))?;
        let config = FileWriterConfig {
            path: dir.to_path_buf(),
            rotation: self.rotation,
            max_age_days: self.max_age_days.unwrap_or(NO_AGE_LIMIT),
            compress_rotated,
            write: self.write.private_by_default(),
        };
        config.check_retention().map_err(TransportError::Config)?;
        Ok((config, name.to_owned()))
    }

    /// Load from the config cascade under the `transport.file` key, or the defaults
    /// when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> crate::transport::TransportResult<Self> {
        <Self as super::traits::FromCascade>::from_cascade_key("transport.file")
    }
}

/// The device, inode and creation time of a file, which a rename keeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FileId {
    dev: u64,
    ino: u64,
    /// Nanoseconds since the Unix epoch, `None` where the filesystem keeps no
    /// creation time.
    born: Option<u64>,
}

impl FileId {
    /// The id of the file `meta` describes, `None` off Unix.
    #[cfg_attr(unix, allow(clippy::unnecessary_wraps, reason = "`None` off Unix"))]
    fn of(meta: &std::fs::Metadata) -> Option<Self> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt as _;
            Some(Self {
                dev: meta.dev(),
                ino: meta.ino(),
                born: meta
                    .created()
                    .ok()
                    .and_then(|at| at.duration_since(SystemTime::UNIX_EPOCH).ok())
                    .and_then(|since| u64::try_from(since.as_nanos()).ok()),
            })
        }
        #[cfg(not(unix))]
        {
            let _ = meta;
            None
        }
    }

    /// This id with a device no file has, for a compressed file: an older
    /// release that found it by inode would read its compressed bytes.
    fn unmatched(self) -> Self {
        Self {
            dev: u64::MAX,
            ..self
        }
    }

    /// Whether a saved id is this file's. An inode is used again once its file
    /// is deleted, and the creation time tells the two apart where both have one.
    fn is_saved_as(self, saved: Option<Self>) -> bool {
        saved.is_some_and(|saved| {
            (self.dev, self.ino) == (saved.dev, saved.ino)
                && (self.born.is_none() || saved.born.is_none() || self.born == saved.born)
        })
    }

    /// The id of the file at `path`, `None` when it is missing or off Unix.
    async fn at(path: &Path) -> Option<Self> {
        Self::of(&tokio::fs::metadata(path).await.ok()?)
    }
}

/// Where the file being read stands among the stamped rotated files, which
/// finds it once compression has given it another inode.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Rotation {
    /// It was rotated then.
    At(Stamp),
    /// It was the live file, and the newest rotated one was this.
    After(Stamp),
}

/// A position saved in the `.pos` sidecar: `<offset>`, or
/// `<offset> <dev>:<ino> [>]<stamp> @<born>` once acknowledgements name the
/// file it is in, where `>` is [`Rotation::After`]. An older release ignores
/// the last word.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SavedPosition {
    offset: u64,
    file: Option<FileId>,
    rotation: Option<Rotation>,
}

impl SavedPosition {
    /// Read back what [`render`](Self::render) wrote. An unreadable sidecar
    /// is offset 0 in the file at the path.
    fn parse(content: &str) -> Self {
        let mut words = content.split_whitespace();
        let offset = words.next().and_then(|w| w.parse().ok()).unwrap_or(0);
        let mut file = words.next().and_then(|w| {
            let (dev, ino) = w.split_once(':')?;
            Some(FileId {
                dev: dev.parse().ok()?,
                ino: ino.parse().ok()?,
                born: None,
            })
        });
        let mut rotation = None;
        for word in words {
            if let Some(born) = word.strip_prefix('@') {
                if let Some(file) = &mut file {
                    file.born = born.parse().ok();
                }
            } else {
                rotation = match word.strip_prefix('>') {
                    Some(newest) => Stamp::parse(newest).map(Rotation::After),
                    None => Stamp::parse(word).map(Rotation::At),
                };
            }
        }
        Self {
            offset,
            file,
            rotation,
        }
    }

    fn render(&self) -> String {
        let offset = self.offset;
        let Some(FileId { dev, ino, born }) = self.file else {
            return offset.to_string();
        };
        let mut text = format!("{offset} {dev}:{ino}");
        // Writing to a `String` can't fail.
        let _ = match &self.rotation {
            None => Ok(()),
            Some(Rotation::At(stamp)) => write!(text, " {stamp}"),
            Some(Rotation::After(stamp)) => write!(text, " >{stamp}"),
        };
        if let Some(born) = born {
            let _ = write!(text, " @{born}");
        }
        text
    }
}

/// A rotated file as one listing found it.
#[derive(Debug)]
struct Listed {
    rotated: RotatedFile,
    id: Option<FileId>,
    modified: Option<SystemTime>,
}

/// The rotated files of `live` under `naming`, oldest first. A rotation moves
/// names while they are read, so it lists until two listings agree.
fn list_rotated(live: &Path, naming: RotatedNaming) -> std::io::Result<Vec<Listed>> {
    const TRIES: usize = 50;
    let list = || -> std::io::Result<Vec<Listed>> {
        let files = rotated_oldest_first(live, naming)?.into_iter();
        files
            .filter_map(|rotated| match std::fs::metadata(&rotated.path) {
                Ok(meta) => Some(Ok(Listed {
                    id: FileId::of(&meta),
                    modified: meta.modified().ok(),
                    rotated,
                })),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
                Err(e) => Some(Err(e)),
            })
            .collect()
    };
    let named = |files: &[Listed]| -> Vec<(PathBuf, Option<FileId>)> {
        let files = files.iter();
        files.map(|f| (f.rotated.path.clone(), f.id)).collect()
    };
    let mut files = list()?;
    for _ in 0..TRIES {
        let again = list()?;
        let agree = named(&again) == named(&files);
        files = again;
        if agree {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    Ok(files)
}

/// Where the file a holding reader is on stands among the rotated ones.
#[derive(Debug)]
enum Place {
    Found {
        file: Listed,
        next: Option<Listed>,
    },
    /// Deleted, or compressed with nothing to say which it was. `next` may be
    /// that file again, never one after a file still there.
    Gone {
        next: Option<Listed>,
    },
}

/// Whether the file with the saved id can be the one saved, `own` its stamp and
/// `None` for the live file. Where the filesystem keeps no creation time, the
/// stamps show an inode used again: a rotated file keeps its own, and the live
/// file saved is the first one rotated after `known`.
fn is_same(saved: &SavedPosition, own: Option<&Stamp>, stamped: &[Listed]) -> bool {
    match &saved.rotation {
        None => true,
        Some(Rotation::At(known)) => own == Some(known),
        Some(Rotation::After(known)) => !stamped
            .iter()
            .filter_map(|f| f.rotated.stamp.as_ref())
            .any(|stamp| stamp > known && own.is_none_or(|own| stamp < own)),
    }
}

/// Find the file `saved` names beside `live`. `written` is when it was last
/// written, which its compressed copy keeps.
fn find_place(
    live: &Path,
    naming: RotatedNaming,
    saved: &SavedPosition,
    written: Option<SystemTime>,
) -> std::io::Result<Place> {
    let has_id = |f: &Listed| f.id.is_some_and(|id| id.is_saved_as(saved.file));
    let mut stamped = list_rotated(live, RotatedNaming::Stamped)?;
    let is_it = |f: &Listed| has_id(f) && is_same(saved, f.rotated.stamp.as_ref(), &stamped);
    if let Some(at) = stamped.iter().position(is_it) {
        let mut from = stamped.drain(at..);
        if let Some(file) = from.next() {
            let next = from.next();
            return Ok(Place::Found { file, next });
        }
    }
    let mut from = list_rotated(live, RotatedNaming::Numbered)?
        .into_iter()
        .skip_while(|f| !has_id(f));
    if let Some(file) = from.next() {
        let next = from.next();
        return Ok(Place::Found { file, next });
    }
    if !stamped.iter().any(has_id)
        && let Some(file) = find_by_id(live, saved.file)?
    {
        return Ok(Place::Found { file, next: None });
    }
    let (mut naming, mut files) = (naming, list_rotated(live, naming)?);
    if files.is_empty() {
        // Another program can rotate the file under the other naming.
        naming = match naming {
            RotatedNaming::Stamped => RotatedNaming::Numbered,
            RotatedNaming::Numbered => RotatedNaming::Stamped,
        };
        files = list_rotated(live, naming)?;
    }
    let mut files = files.into_iter().peekable();
    if naming == RotatedNaming::Stamped
        && let Some(rotation) = &saved.rotation
    {
        let (Rotation::At(known) | Rotation::After(known)) = rotation;
        while files
            .next_if(|f| f.rotated.stamp.as_ref() < Some(known))
            .is_some()
        {}
        let found = files.next_if(|f| f.rotated.stamp.as_ref() == Some(known));
        let file = match rotation {
            Rotation::At(_) => found,
            Rotation::After(_) if found.is_some() => files.next(),
            // Only its compressed copy has another id and the same write time.
            Rotation::After(_) => files.next_if(|f| {
                f.rotated.codec != Codec::None && written.is_some() && f.modified == written
            }),
        };
        return Ok(match file {
            Some(file) => Place::Found {
                file,
                next: files.next(),
            },
            None => Place::Gone { next: files.next() },
        });
    }
    // Compression takes the oldest first, so a plain file is a later one.
    let next = files.find(|f| f.rotated.codec == Codec::None);
    Ok(Place::Gone { next })
}

/// The sibling of `live` named `<live>.<suffix>` whose id is `want`, for a
/// rotation with names of its own.
fn find_by_id(live: &Path, want: Option<FileId>) -> std::io::Result<Option<Listed>> {
    let Some(name) = live.file_name().filter(|_| want.is_some()) else {
        return Ok(None);
    };
    let mut prefix = name.to_owned();
    prefix.push(".");
    let dir = live
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        if name
            .as_encoded_bytes()
            .starts_with(prefix.as_encoded_bytes())
            && let Ok(meta) = entry.metadata()
            && let Some(id) = FileId::of(&meta)
            && id.is_saved_as(want)
        {
            return Ok(Some(Listed {
                rotated: RotatedFile {
                    path: entry.path(),
                    stamp: None,
                    codec: Codec::None,
                },
                id: Some(id),
                modified: meta.modified().ok(),
            }));
        }
    }
    Ok(None)
}

/// Where a line `recv` handed out stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Line {
    Out,
    Delivered,
    /// Released `Errored`: the saved position never passes it.
    Withheld,
}

/// The lines handed out of the file being read and not yet saved past, by
/// the offset after each.
#[derive(Debug, Default)]
struct HeldLines {
    /// The file the lines are in.
    file: Option<FileId>,
    lines: BTreeMap<u64, Line>,
}

impl HeldLines {
    fn hand_out(&mut self, offsets: impl IntoIterator<Item = u64>) {
        for offset in offsets {
            self.lines.insert(offset, Line::Out);
        }
    }

    /// Mark `offsets` released, and the position the saved one may move to:
    /// past every line from the front that is delivered.
    fn release(&mut self, offsets: impl IntoIterator<Item = u64>, delivered: bool) -> Option<u64> {
        for offset in offsets {
            if let Some(line) = self.lines.get_mut(&offset) {
                *line = if delivered {
                    Line::Delivered
                } else {
                    Line::Withheld
                };
            }
        }
        let mut to = None;
        while let Some(front) = self.lines.first_entry() {
            if *front.get() != Line::Delivered {
                break;
            }
            to = Some(*front.key());
            front.remove();
        }
        to
    }
}

/// The acknowledgement state of a file source built with an `acknowledgements`
/// section.
#[derive(Debug)]
struct FileAcks {
    config: AcknowledgementsConfig,
    armed: AtomicBool,
    held: parking_lot::Mutex<HeldLines>,
    /// The position last saved, which a save never moves back.
    saved: Mutex<SavedPosition>,
}

impl FileAcks {
    fn new(config: AcknowledgementsConfig) -> Self {
        Self {
            config,
            armed: AtomicBool::new(false),
            held: parking_lot::Mutex::new(HeldLines::default()),
            saved: Mutex::new(SavedPosition::default()),
        }
    }
}

impl AckControl for FileAcks {
    fn enabled(&self) -> bool {
        self.config.enabled
    }

    fn arm(&self) {
        self.armed.store(true, Ordering::Release);
    }

    fn is_armed(&self) -> bool {
        self.armed.load(Ordering::Acquire)
    }

    fn kind(&self) -> AckKind {
        AckKind::Pull
    }

    fn held(&self) -> HeldAcks {
        let held = self.held.lock();
        let count = held
            .lines
            .values()
            .filter(|l| **l != Line::Delivered)
            .count();
        HeldAcks::new(count as u64, 0, None, None)
    }
}

/// A line keeps no length or receipt time, so only the count is known.
impl HeldSource for FileAcks {
    fn held_label(&self) -> &'static str {
        "file"
    }

    fn held_now(&self) -> HeldAcks {
        self.held()
    }

    fn is_holding(&self) -> bool {
        self.enabled() && self.is_armed()
    }
}

/// Internal state for the read side, kept across `recv` calls so a dropped
/// call loses nothing.
struct ReadState {
    reader: BufReader<Source>,
    /// Byte offset the reader started at.
    base: u64,
    /// The file the reader has open, which rotation may have renamed.
    file: Option<FileId>,
    /// Holds a line still waiting for its newline.
    decoder: StreamDecoder,
    /// Lines read but not yet returned, in file order.
    pending: Vec<ReadLine>,
    /// A compressed file stopped decoding, so its end is not known.
    broken: Option<String>,
    /// A stat of the path a holding reader started, kept so a dropped call
    /// resumes it.
    path_probe: Option<tokio::task::JoinHandle<Option<FileId>>>,
    /// A move onto the file after a rotated one, kept while it runs so a
    /// dropped call resumes it. Its position is saved before it finishes, so
    /// the next call must finish the move before it reads.
    rotation: Option<tokio::task::JoinHandle<TransportResult<Option<OpenedFile>>>>,
}

impl ReadState {
    fn new(opened: OpenedFile, max_line_bytes: usize) -> Self {
        let limits = DecodeLimits {
            max_record_bytes: max_line_bytes,
            ..DecodeLimits::UNBOUNDED
        };
        Self {
            reader: BufReader::new(opened.source),
            base: opened.start,
            file: opened.id,
            decoder: StreamDecoder::new(Arc::new(Lf), limits),
            pending: Vec::new(),
            broken: None,
            path_probe: None,
            rotation: None,
        }
    }
}

/// The bytes of the file being read, decompressed.
enum Source {
    Plain(tokio::fs::File),
    Packed(AsyncDecoder),
}

impl AsyncRead for Source {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(file) => Pin::new(file).poll_read(cx, buf),
            Self::Packed(decoder) => Pin::new(decoder).poll_read(cx, buf),
        }
    }
}

impl Source {
    /// Another handle on a plain file, whose last write a rename leaves alone.
    /// `None` off Unix.
    #[cfg_attr(not(unix), allow(clippy::unused_self, reason = "`None` off Unix"))]
    fn plain(&self) -> Option<std::fs::File> {
        #[cfg(unix)]
        if let Self::Plain(file) = self {
            use std::os::fd::AsFd as _;
            return Some(file.as_fd().try_clone_to_owned().ok()?.into());
        }
        None
    }
}

/// A file opened to read.
struct OpenedFile {
    source: Source,
    /// Byte offset it is read from, in its decompressed bytes.
    start: u64,
    id: Option<FileId>,
}

impl OpenedFile {
    async fn open(path: &Path, codec: Codec, start: u64) -> std::io::Result<Self> {
        let file = tokio::fs::File::open(path).await?;
        Self::of(file, codec, start).await
    }

    async fn of(mut file: tokio::fs::File, codec: Codec, start: u64) -> std::io::Result<Self> {
        let meta = file.metadata().await?;
        let source = if codec == Codec::None {
            file.seek(std::io::SeekFrom::Start(start)).await?;
            Source::Plain(file)
        } else {
            let mut decoder = Compression::new(codec).decode_async(file, usize::MAX)?;
            tokio::io::copy(&mut (&mut decoder).take(start), &mut tokio::io::sink()).await?;
            Source::Packed(decoder)
        };
        Ok(Self {
            source,
            start,
            id: FileId::of(&meta),
        })
    }

    /// Open the file `listed`, `None` when its name has moved since.
    async fn listed(listed: &Listed, start: u64) -> std::io::Result<Option<Self>> {
        let rotated = &listed.rotated;
        match Self::open(&rotated.path, rotated.codec, start).await {
            Ok(mut opened) if opened.id == listed.id => {
                if rotated.codec != Codec::None {
                    opened.id = opened.id.map(FileId::unmatched);
                }
                Ok(Some(opened))
            }
            Ok(_) => Ok(None),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e),
        }
    }
}

/// Where a holding reader resumes.
struct Resume {
    /// The rotated file, `None` for the one at the path.
    from: Option<Listed>,
    offset: u64,
    /// The file the saved position names is gone.
    is_gone: bool,
}

/// Where the read side stands. The open runs as a task kept here, so a `recv`
/// dropped mid-open resumes it, where a restarted open would never finish
/// against a caller that drops `recv` after one poll.
enum ReaderSlot {
    Unopened,
    Opening(tokio::task::JoinHandle<TransportResult<OpenedFile>>),
    Open(Box<ReadState>),
}

/// A complete line the reader has taken off the file.
enum ReadLine {
    /// A line within `max_line_bytes`.
    Record(Message<FileToken>),
    /// A line over `max_line_bytes`, as a dead letter of its head.
    TooLong(super::filter::FilteredDlqEntry, FileToken),
}

impl ReadLine {
    /// The offset after the line.
    fn offset(&self) -> u64 {
        match self {
            Self::Record(message) => message.token.offset,
            Self::TooLong(_, token) => token.offset,
        }
    }
}

/// `work` on the blocking pool, its error a [`TransportError::Recv`].
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> std::io::Result<T> + Send + 'static,
) -> TransportResult<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|e| TransportError::Internal(format!("file listing panicked: {e}")))?
        .map_err(|e| TransportError::Recv(format!("failed to list the rotated files: {e}")))
}

/// NDJSON file transport.
///
/// Supports both send (append) and receive (sequential read with
/// position tracking). Position is persisted to a `.pos` sidecar
/// file so reads survive process restarts.
pub struct FileTransport {
    config: FileTransportConfig,
    /// The send side's writer, opened on the first send.
    writer: Mutex<Option<Arc<NdjsonWriter>>>,
    reader: Mutex<ReaderSlot>,
    /// Set by an `acknowledgements` section, `None` without one.
    acks: Option<Arc<FileAcks>>,
    lifecycle: Lifecycle,
    filter_engine: super::filter::TransportFilterEngine,
}

impl FileTransport {
    /// Create a new file transport.
    ///
    /// # Errors
    ///
    /// Returns error if the file path is empty or names no file.
    pub async fn new(config: &FileTransportConfig) -> TransportResult<Self> {
        if config.path.is_empty() {
            return Err(TransportError::Config("file path is empty".into()));
        }
        config.writer_config()?;
        if config.max_line_bytes == 0 {
            return Err(TransportError::Config(
                "max_line_bytes is 0, which turns every line into a dead letter".into(),
            ));
        }

        #[cfg(feature = "logger")]
        tracing::info!(
            path = %config.path,
            append = config.append,
            rotation = ?config.rotation,
            rotates_at = ?config.write.rotates_at(),
            durable = config.write.durable,
            "File transport opened"
        );

        // Fail loud on bad filter config -- silently disabling filters
        // turns a misconfigured `drop` / `dlq` rule into a permanent pass.
        let filter_engine = super::filter::TransportFilterEngine::new(
            &config.filters_in,
            &config.filters_out,
            &crate::transport::filter::TransportFilterTierConfig::from_cascade()?,
        )?;

        Ok(Self {
            config: config.clone(),
            writer: Mutex::new(None),
            reader: Mutex::new(ReaderSlot::Unopened),
            acks: None,
            lifecycle: Lifecycle::new::<Self>(|| true),
            filter_engine,
        })
    }

    /// Apply an `acknowledgements` section. Enabled, the saved position moves
    /// only past lines delivered, in file order, and the reader follows a
    /// rotation once the renamed file's last line is released. Without a
    /// section, or with it disabled, the reader saves the highest offset
    /// released.
    ///
    /// `AnyReceiver::from_config` reads it from `<key>.file.acknowledgements`.
    #[must_use]
    pub fn with_acknowledgements(mut self, acknowledgements: AcknowledgementsConfig) -> Self {
        let acks = Arc::new(FileAcks::new(acknowledgements));
        super::ack::register_held(&acks);
        self.acks = Some(acks);
        self
    }

    /// The acknowledgement state, when a section turned acknowledgements on.
    fn holding(&self) -> Option<&FileAcks> {
        self.acks.as_deref().filter(|a| a.config.enabled)
    }

    /// Path to the `.pos` sidecar file that tracks read position.
    fn pos_path(data_path: &Path) -> PathBuf {
        let mut pos_path = data_path.as_os_str().to_owned();
        pos_path.push(".pos");
        PathBuf::from(pos_path)
    }

    /// Load committed read position from the sidecar file.
    async fn load_position(data_path: &Path) -> TransportResult<SavedPosition> {
        use std::io::ErrorKind::{InvalidData, NotFound};
        let pos_path = Self::pos_path(data_path);
        match tokio::fs::read_to_string(&pos_path).await {
            Ok(content) => Ok(SavedPosition::parse(&content)),
            Err(e) if matches!(e.kind(), NotFound | InvalidData) => Ok(SavedPosition::default()),
            // Starting over would replace a position that may be good.
            Err(e) => Err(TransportError::Connection(format!(
                "failed to read position file '{}': {e}",
                pos_path.display()
            ))),
        }
    }

    /// Save read position to the sidecar file.
    ///
    /// Replaced whole with [`write_durable`], so a crash mid-commit leaves the
    /// previous position rather than an empty file that reads back as offset 0.
    async fn save_position(data_path: &Path, position: &SavedPosition) -> TransportResult<()> {
        let pos_path = Self::pos_path(data_path);
        let text = position.render();
        tokio::task::spawn_blocking(move || write_durable(&pos_path, text.as_bytes()))
            .await
            .map_err(|e| TransportError::Internal(format!("position write panicked: {e}")))?
            .map_err(|e| TransportError::Commit(format!("failed to write position file: {e}")))
    }

    /// The writer, opened on the first call. Creates missing directories.
    async fn writer(&self) -> TransportResult<Arc<NdjsonWriter>> {
        let mut guard = self.writer.lock().await;
        if let Some(writer) = guard.as_ref() {
            return Ok(Arc::clone(writer));
        }
        let (config, name) = self.config.writer_config()?;
        let append = self.config.append;
        let opened = tokio::task::spawn_blocking(move || {
            if append {
                NdjsonWriter::new(&config, "", &name, "file transport")
            } else {
                NdjsonWriter::truncating(&config, "", &name, "file transport")
            }
        })
        .await
        .map_err(|e| TransportError::Internal(format!("file writer open panicked: {e}")))?
        .map_err(|e| {
            TransportError::Connection(format!(
                "failed to open '{}' for writing: {e}",
                self.config.path
            ))
        })?;
        let writer = Arc::new(opened);
        *guard = Some(Arc::clone(&writer));
        Ok(writer)
    }

    /// Writes `block`, holding `records` framed lines of `payload_bytes`
    /// before framing, in one write.
    async fn write_block(&self, block: Vec<u8>, records: u64, payload_bytes: u64) -> SendResult {
        let writer = match self.writer().await {
            Ok(writer) => writer,
            Err(e) => return SendResult::Fatal(e),
        };
        let written = tokio::task::spawn_blocking(move || writer.write_buf(&block, records)).await;
        match written {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                #[cfg(feature = "logger")]
                tracing::warn!(error = %e, path = %self.config.path, "File transport: write error");
                return SendResult::Fatal(TransportError::Send(format!("write failed: {e}")));
            }
            Err(e) => {
                return SendResult::Fatal(TransportError::Internal(format!(
                    "file write panicked: {e}"
                )));
            }
        }

        #[cfg(feature = "logger")]
        tracing::debug!(
            records,
            bytes = payload_bytes,
            "File transport: block written"
        );

        Self::count_sent(records, payload_bytes);
        SendResult::Ok
    }

    /// Lazily open the read file handle and seek to committed position.
    ///
    /// The open runs as a task held in the reader slot. A dropped call leaves
    /// the task running and the next call awaits it, so the open finishes even
    /// for a caller that polls `recv` once and drops it.
    async fn ensure_reader(&self) -> TransportResult<()> {
        let mut guard = self.reader.lock().await;
        if let ReaderSlot::Open(state) = &*guard
            && state.broken.is_some()
            && state.pending.is_empty()
            && self
                .holding()
                .is_none_or(|a| a.held.lock().lines.is_empty())
        {
            *guard = ReaderSlot::Unopened;
        }
        if matches!(*guard, ReaderSlot::Unopened) {
            let path = Path::new(&self.config.path);

            // If the file does not exist yet, there is nothing to read
            if !path.exists() {
                return Err(TransportError::Recv(format!(
                    "file '{}' does not exist",
                    self.config.path
                )));
            }

            let acks = self.holding().and(self.acks.clone());
            *guard = ReaderSlot::Opening(tokio::spawn(Self::open_reader(
                path.to_path_buf(),
                self.config.write.naming,
                acks,
            )));
        }
        let ReaderSlot::Opening(task) = &mut *guard else {
            return Ok(());
        };
        // Nothing after this await may yield before the slot is updated: a
        // drop there would lose the finished open.
        let joined = task.await;
        *guard = ReaderSlot::Unopened;
        let opened = joined
            .map_err(|e| TransportError::Internal(format!("file reader open failed: {e}")))??;
        *guard = ReaderSlot::Open(Box::new(ReadState::new(opened, self.config.max_line_bytes)));
        Ok(())
    }

    /// Open the file at `path`, seek to the committed position and, with
    /// acknowledgements held, save and record it.
    async fn open_reader(
        path: PathBuf,
        naming: RotatedNaming,
        holding: Option<Arc<FileAcks>>,
    ) -> TransportResult<OpenedFile> {
        /// A rotation moves names for a moment only.
        const TRIES: usize = 50;
        let saved = Self::load_position(&path).await?;
        let failed = |at: &Path, start: u64, e: std::io::Error| {
            TransportError::Connection(format!(
                "failed to open '{}' for reading at offset {start}: {e}",
                at.display()
            ))
        };
        let Some(acks) = holding else {
            return OpenedFile::open(&path, Codec::None, saved.offset)
                .await
                .map_err(|e| failed(&path, saved.offset, e));
        };
        for _ in 0..TRIES {
            let resume = Self::resume_from(&path, naming, &saved).await?;
            let start = resume.offset;
            let opened = if let Some(listed) = &resume.from {
                OpenedFile::listed(listed, start)
                    .await
                    .map_err(|e| failed(&listed.rotated.path, start, e))?
            } else {
                let opened = OpenedFile::open(&path, Codec::None, start)
                    .await
                    .map_err(|e| failed(&path, start, e))?;
                // An offset is good only in the file it was saved for.
                let is_wanted = resume.is_gone
                    || saved.file.is_none()
                    || opened.id.is_some_and(|id| id.is_saved_as(saved.file));
                is_wanted.then_some(opened)
            };
            let Some(opened) = opened else {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                continue;
            };
            let at = SavedPosition {
                offset: start,
                file: opened.id,
                rotation: match resume.from {
                    Some(listed) => listed.rotated.stamp.map(Rotation::At),
                    None => Self::rotation_of(&path, opened.id).await?,
                },
            };
            // Saved at once, so a rotation before the first release still
            // leaves a sidecar that names this file.
            if at != saved {
                Self::save_position(&path, &at).await?;
            }
            if resume.is_gone {
                Self::count_missing(&path);
            }
            acks.held.lock().file = opened.id;
            *acks.saved.lock().await = at;
            return Ok(opened);
        }
        Err(TransportError::Connection(format!(
            "the rotated files of '{}' kept moving while they were opened",
            path.display()
        )))
    }

    /// Where the file `id`, opened at `path`, stands among the stamped rotated
    /// files, listed once it is open because it can be one of them by then.
    async fn rotation_of(path: &Path, id: Option<FileId>) -> TransportResult<Option<Rotation>> {
        let live = path.to_path_buf();
        let files = blocking(move || list_rotated(&live, RotatedNaming::Stamped)).await?;
        let own = files.iter().find(|f| id.is_some() && f.id == id);
        let stamp = |listed: &Listed| listed.rotated.stamp.clone();
        Ok(Some(match own.and_then(stamp) {
            Some(own) => Rotation::At(own),
            None => Rotation::After(files.last().and_then(stamp).unwrap_or_else(Stamp::earliest)),
        }))
    }

    /// The id of the file at `path`. When the file being read was renamed, its
    /// new name goes into the sidecar, so a restart finds it once compressed.
    async fn probe_path(path: PathBuf, acks: Arc<FileAcks>) -> Option<FileId> {
        let live = FileId::at(&path).await?;
        let mut saved = acks.saved.lock().await;
        if saved.file != Some(live)
            && matches!(saved.rotation, Some(Rotation::After(_)))
            && let Ok(Some(rotation @ Rotation::At(_))) = Self::rotation_of(&path, saved.file).await
        {
            let named = SavedPosition {
                rotation: Some(rotation),
                ..saved.clone()
            };
            // A failed save is tried again by the next probe.
            if Self::save_position(&path, &named).await.is_ok() {
                *saved = named;
            }
        }
        Some(live)
    }

    /// Where a holding reader resumes.
    async fn resume_from(
        path: &Path,
        naming: RotatedNaming,
        saved: &SavedPosition,
    ) -> TransportResult<Resume> {
        let resume = |from, offset, is_gone| Resume {
            from,
            offset,
            is_gone,
        };
        if saved.file.is_none() {
            return Ok(resume(None, saved.offset, false));
        }
        let has_id = FileId::at(path)
            .await
            .is_some_and(|id| id.is_saved_as(saved.file));
        let (live, sought) = (path.to_path_buf(), saved.clone());
        let place = blocking(move || {
            if has_id && is_same(&sought, None, &list_rotated(&live, RotatedNaming::Stamped)?) {
                return Ok(None);
            }
            find_place(&live, naming, &sought, None).map(Some)
        });
        Ok(match place.await? {
            None => resume(None, saved.offset, false),
            Some(Place::Found { file, .. }) => {
                #[cfg(feature = "logger")]
                tracing::info!(
                    path = %file.rotated.path.display(),
                    offset = saved.offset,
                    "File transport: reading the rotated file the saved position names first"
                );
                resume(Some(file), saved.offset, false)
            }
            Some(Place::Gone { next }) => resume(next, 0, true),
        })
    }

    /// Warn and count that the file being read is gone from beside `path`.
    fn count_missing(path: &Path) {
        #[cfg(feature = "logger")]
        tracing::warn!(
            path = %path.display(),
            "File transport: the rotated file being read is gone, so any lines left in it and in \
             files deleted after it are lost"
        );
        #[cfg(not(feature = "logger"))]
        let _ = path;
        ::metrics::counter!("file_reader_rotated_missing_total").increment(1);
    }

    /// Read up to `max` lines past those already handed out, following a
    /// rotation once the renamed file is delivered and reading the new file in
    /// the same pass.
    async fn read_pass(&self, state: &mut ReadState, max: usize) -> TransportResult<Vec<ReadLine>> {
        if state.rotation.is_none() {
            // Seen before the read, so the read ends the renamed file.
            let renamed = self.renamed(state).await;
            let lines = self.read_once(state, max).await?;
            if !(renamed && lines.is_empty() && self.holding().is_some()) {
                return Ok(lines);
            }
        }
        if !self.follow_rotation(state).await? {
            return Ok(Vec::new());
        }
        self.read_once(state, max).await
    }

    /// Read up to `max` lines from the open file past those already handed out.
    async fn read_once(&self, state: &mut ReadState, max: usize) -> TransportResult<Vec<ReadLine>> {
        // A dropped read leaves a partial line in the decoder, and `pending`
        // holds finished lines, so a dropped call resumes here.
        let ReadState {
            reader,
            base,
            decoder,
            pending,
            broken,
            ..
        } = &mut *state;
        let cap = self.config.max_line_bytes;

        let unread = if broken.is_some() {
            0..0
        } else {
            pending.len()..max
        };
        for _ in unread {
            // EOF, or a line the writer has not finished: the decoder keeps
            // the partial bytes for the next call.
            let frame = match decoder.read(reader).await {
                Ok(Some(frame)) => frame,
                Ok(None) => break,
                Err(e) => {
                    let reason = format!("read failed: {e}");
                    if matches!(reader.get_ref(), Source::Packed(_)) {
                        *broken = Some(reason.clone());
                    }
                    if pending.is_empty() {
                        return Err(TransportError::Recv(reason));
                    }
                    // The lines before the fault go out first, and the next call fails.
                    break;
                }
            };
            let offset = *base + decoder.taken();
            match frame {
                Frame::Oversize { head, len } => {
                    #[cfg(feature = "logger")]
                    tracing::warn!(
                        offset,
                        line_bytes = len,
                        max_line_bytes = cap,
                        "File transport: a line over max_line_bytes is returned as a dead letter"
                    );
                    Self::count_too_large();
                    pending.push(ReadLine::TooLong(
                        super::filter::FilteredDlqEntry {
                            payload: head,
                            key: None,
                            reason: format!(
                                "line of {len} bytes exceeds max_line_bytes {cap}; the first {cap} \
                                 bytes are kept"
                            ),
                        },
                        FileToken { offset },
                    ));
                }
                Frame::Record(payload) => {
                    let format = PayloadFormat::detect(&payload);
                    let timestamp_ms = crate::clock::epoch_millis();
                    pending.push(ReadLine::Record(Message {
                        key: None,
                        payload,
                        token: FileToken { offset },
                        timestamp_ms: Some(timestamp_ms),
                        format,
                        headers: Vec::new(),
                    }));
                }
            }
        }
        // A call with a smaller `max` than the dropped one leaves the rest queued.
        let rest = pending.split_off(pending.len().min(max));
        let lines = std::mem::replace(pending, rest);
        if let Some(reason) = broken
            && lines.is_empty()
        {
            return Err(TransportError::Recv(format!(
                "a compressed rotated file of '{}' can't be decoded: {reason}",
                self.config.path
            )));
        }
        if let Some(acks) = self.holding()
            && !lines.is_empty()
        {
            acks.held
                .lock()
                .hand_out(lines.iter().map(ReadLine::offset));
        }
        Ok(lines)
    }

    /// Whether a holding reader's file is no longer the one at the path.
    ///
    /// The stat is kept in `state` while it runs. A stat a dropped call
    /// started is read by the next call: it saw the path no later than that
    /// call's read does, so a rename it saw is still behind the read.
    async fn renamed(&self, state: &mut ReadState) -> bool {
        let Some(acks) = self.holding().and(self.acks.clone()) else {
            return false;
        };
        let probe = state.path_probe.get_or_insert_with(|| {
            tokio::spawn(Self::probe_path(PathBuf::from(&self.config.path), acks))
        });
        // Nothing after this await may yield before the probe is cleared: a
        // drop there would lose the finished stat.
        let live = probe.await;
        state.path_probe = None;
        matches!(live, Ok(Some(live)) if Some(live) != state.file)
    }

    /// Move a holding reader at the end of a file rotation renamed onto the
    /// file after it, once every line handed out of the old one is released
    /// delivered.
    ///
    /// The move runs as a task kept in `state`, so a dropped call resumes it.
    async fn follow_rotation(&self, state: &mut ReadState) -> TransportResult<bool> {
        if state.rotation.is_none() {
            let Some(acks) = self.holding().and(self.acks.clone()) else {
                return Ok(false);
            };
            if !acks.held.lock().lines.is_empty() {
                return Ok(false);
            }
            state.rotation = Some(tokio::spawn(Self::open_next(
                PathBuf::from(&self.config.path),
                self.config.write.naming,
                acks,
                state.reader.get_ref().plain(),
            )));
        }
        let Some(task) = &mut state.rotation else {
            return Ok(false);
        };
        // Nothing after this await may yield before the task is cleared: a
        // drop there would lose the finished move.
        let joined = task.await;
        state.rotation = None;
        let Some(opened) = joined
            .map_err(|e| TransportError::Internal(format!("file rotation follow failed: {e}")))??
        else {
            return Ok(false);
        };
        *state = ReadState::new(opened, self.config.max_line_bytes);
        #[cfg(feature = "logger")]
        tracing::info!(
            path = %self.config.path,
            "File transport: the rotated file is delivered, reading the next one"
        );
        Ok(true)
    }

    /// Open the file after the one `acks` has saved and save position 0 in it:
    /// the oldest rotated since, or the one at `path`. `None` when a rotation
    /// is moving them.
    async fn open_next(
        path: PathBuf,
        naming: RotatedNaming,
        acks: Arc<FileAcks>,
        done: Option<std::fs::File>,
    ) -> TransportResult<Option<OpenedFile>> {
        let failed = |path: &Path, e: std::io::Error| {
            TransportError::Connection(format!(
                "failed to open '{}' for reading: {e}",
                path.display()
            ))
        };
        // Opened before the listing, so a file rotated since is in it.
        let live = match OpenedFile::open(&path, Codec::None, 0).await {
            Ok(live) => Some(live),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(failed(&path, e)),
        };
        let mut saved = acks.saved.lock().await;
        let (dir, sought) = (path.clone(), saved.clone());
        let place = blocking(move || {
            let written = done.and_then(|file| file.metadata().ok()?.modified().ok());
            find_place(&dir, naming, &sought, written)
        })
        .await?;
        let (is_gone, next) = match place {
            Place::Found { next, .. } => (false, next),
            Place::Gone { next } => (true, next),
        };
        let (opened, rotation) = match next {
            Some(listed) => match OpenedFile::listed(&listed, 0).await {
                Ok(Some(opened)) => (opened, listed.rotated.stamp.map(Rotation::At)),
                Ok(None) => return Ok(None),
                Err(e) => return Err(failed(&listed.rotated.path, e)),
            },
            None => match live {
                Some(live) if live.id != saved.file => {
                    let rotation = Self::rotation_of(&path, live.id).await?;
                    (live, rotation)
                }
                _ => return Ok(None),
            },
        };
        let start = SavedPosition {
            offset: 0,
            file: opened.id,
            rotation,
        };
        Self::save_position(&path, &start).await?;
        if is_gone {
            Self::count_missing(&path);
        }
        *saved = start;
        acks.held.lock().file = opened.id;
        Ok(Some(opened))
    }

    /// Save `offset` in `file` unless a later position is saved already.
    async fn save_in_order(
        &self,
        acks: &FileAcks,
        file: Option<FileId>,
        offset: u64,
    ) -> TransportResult<()> {
        let mut saved = acks.saved.lock().await;
        if saved.file != file || offset <= saved.offset {
            return Ok(());
        }
        let position = SavedPosition {
            offset,
            ..saved.clone()
        };
        Self::save_position(Path::new(&self.config.path), &position).await?;
        *saved = position;
        #[cfg(feature = "logger")]
        tracing::debug!(offset, "File transport: position committed");
        Ok(())
    }

    /// Release `tokens` in file order: the saved position moves past every
    /// line from the front that is delivered, and never past one that is not.
    ///
    /// An undelivered release does its work before its first await.
    async fn release_in_order(
        &self,
        acks: &FileAcks,
        tokens: &[FileToken],
        delivered: bool,
    ) -> TransportResult<()> {
        let (file, to) = {
            let mut held = acks.held.lock();
            let to = held.release(tokens.iter().map(|t| t.offset), delivered);
            (held.file, to)
        };
        match to {
            Some(offset) => self.save_in_order(acks, file, offset).await,
            None => Ok(()),
        }
    }
}

impl TransportBase for FileTransport {
    async fn close(&self) -> TransportResult<()> {
        self.lifecycle.close();

        // Sync a durable writer, then drop it.
        if let Some(writer) = self.writer.lock().await.take() {
            let synced = tokio::task::spawn_blocking(move || writer.flush()).await;
            #[cfg(feature = "logger")]
            if let Ok(Err(e)) = synced {
                tracing::warn!(error = %e, path = %self.config.path, "File transport: sync on close failed");
            }
            #[cfg(not(feature = "logger"))]
            drop(synced);
        }

        // Drop reader, and stop an open still in flight
        match std::mem::replace(&mut *self.reader.lock().await, ReaderSlot::Unopened) {
            ReaderSlot::Unopened => {}
            ReaderSlot::Opening(task) => task.abort(),
            // Either may be saving a position, which must not land after one the
            // next reader of the file saves.
            ReaderSlot::Open(state) => {
                if let Some(probe) = state.path_probe {
                    let _ = probe.await;
                }
                if let Some(rotation) = state.rotation {
                    let _ = rotation.await;
                }
            }
        }

        Ok(())
    }

    fn is_healthy(&self) -> bool {
        self.lifecycle.is_healthy()
    }

    fn name(&self) -> &'static str {
        Self::TRANSPORT
    }

    fn delivery_guarantee(&self) -> super::DeliveryGuarantee {
        super::DeliveryGuarantee::Written
    }
}

impl Meter for FileTransport {
    const TRANSPORT: &'static str = "file";
}

impl TransportSender for FileTransport {
    fn has_dead_letter_filter(&self) -> bool {
        self.filter_engine.has_dlq_filters_out()
    }

    /// A record an outbound `dlq` filter matches.
    fn dead_letter_reason(
        &self,
        record: &super::work_batch::Record,
    ) -> Option<super::ack::DeadLetterReason> {
        self.filter_engine
            .outbound_dead_letter(&record.payload)
            .then_some(super::ack::DeadLetterReason::OutboundFilter)
    }

    async fn send(&self, _destination: &str, payload: bytes::Bytes) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }

        if let Some(settled) = self.filter_engine.outbound_one(&payload) {
            return settled;
        }

        let mut line = Vec::with_capacity(payload.len() + 1);
        let _ = Lf.encode(&[&payload], &mut line);
        self.write_block(line, 1, payload.len() as u64).await
    }

    /// Writes the records the outbound filters pass as one block. A record
    /// they dead-letter leaves the rest to be written and makes the answer
    /// `FilteredDlq`.
    async fn send_batch(&self, records: &[super::work_batch::Record]) -> SendResult {
        if self.lifecycle.is_closed() {
            return SendResult::Fatal(TransportError::Closed);
        }
        let (passed, handled) = self
            .filter_engine
            .partition_outbound(records.iter().map(|r| r.payload.as_ref()), |p| p);
        if !passed.is_empty() {
            let payload_bytes: usize = passed.iter().map(|p| p.len()).sum();
            let mut block = Vec::with_capacity(payload_bytes + passed.len());
            let _ = Lf.encode(&passed, &mut block);
            let written = self
                .write_block(block, passed.len() as u64, payload_bytes as u64)
                .await;
            if !written.is_ok() {
                return written;
            }
        }
        handled
    }
}

impl TransportReceiver for FileTransport {
    type Token = FileToken;

    async fn recv(&self, max: usize) -> TransportResult<WorkBatch<Self::Token>> {
        if self.lifecycle.is_closed() {
            return Err(TransportError::Closed);
        }

        self.ensure_reader().await?;
        if max == 0 {
            // Reading nothing would look like the end of the file.
            return Ok(RecvBatch {
                messages: Vec::new(),
                dlq_entries: Vec::new(),
                filtered_tokens: Vec::new(),
            }
            .into());
        }

        let mut guard = self.reader.lock().await;
        let ReaderSlot::Open(state) = &mut *guard else {
            return Err(TransportError::Internal("reader not initialised".into()));
        };

        let wait_until = (self.config.recv_timeout_ms > 0).then(|| {
            tokio::time::Instant::now()
                + std::time::Duration::from_millis(self.config.recv_timeout_ms)
        });
        let lines = loop {
            let lines = self.read_pass(state, max).await?;
            let now = tokio::time::Instant::now();
            match wait_until {
                Some(until) if lines.is_empty() && now < until && !self.lifecycle.is_closed() => {
                    tokio::time::sleep(EOF_POLL.min(until - now)).await;
                }
                _ => break lines,
            }
        };
        drop(guard);

        let mut messages = Vec::with_capacity(lines.len());
        let mut too_long = Vec::new();
        let mut too_long_tokens = Vec::new();
        for read in lines {
            match read {
                ReadLine::Record(message) => messages.push(message),
                ReadLine::TooLong(entry, token) => {
                    too_long.push(entry);
                    too_long_tokens.push(token);
                }
            }
        }

        // Apply inbound filters via the shared partition helper. DLQ entries
        // are returned in the RecvBatch for the caller to route onward.
        let batch = self.filter_engine.partition_batch(
            messages,
            |m| m.payload.as_ref(),
            |m| m.key.clone(),
            |m| m.token,
        );
        let messages = batch.messages;
        let mut dlq_entries = batch.dlq_entries;
        dlq_entries.extend(too_long);
        let mut filtered_tokens = batch.filtered_tokens;
        filtered_tokens.extend(too_long_tokens);

        #[cfg(feature = "logger")]
        if !messages.is_empty() {
            tracing::debug!(lines = messages.len(), "File transport: batch received");
        }

        Self::count_received_messages(&messages);

        Ok(RecvBatch {
            messages,
            dlq_entries,
            filtered_tokens,
        }
        .into())
    }

    /// Save the read position past `tokens`. With acknowledgements on, this
    /// releases them delivered, in file order.
    async fn commit(&self, tokens: &[Self::Token]) -> TransportResult<()> {
        if let Some(acks) = self.holding() {
            return self.release_in_order(acks, tokens, true).await;
        }
        if let Some(max_token) = tokens.iter().max_by_key(|t| t.offset) {
            let path = Path::new(&self.config.path);
            let position = SavedPosition {
                offset: max_token.offset,
                ..SavedPosition::default()
            };
            Self::save_position(path, &position).await?;

            #[cfg(feature = "logger")]
            tracing::debug!(
                offset = max_token.offset,
                "File transport: position committed"
            );
        }
        Ok(())
    }

    /// The acknowledgement controls, present once an `acknowledgements`
    /// section was applied.
    fn ack_control(&self) -> Option<&dyn AckControl> {
        self.acks.as_deref().map(|a| a as &dyn AckControl)
    }

    /// With acknowledgements on, move the saved position past every line from
    /// the front released delivered, dropped or dead-lettered, and never past
    /// one released `Errored`. Otherwise commit as `commit` does.
    async fn release(
        &self,
        tokens: &[Self::Token],
        outcome: DeliveryStatus,
    ) -> TransportResult<()> {
        match self.holding() {
            Some(acks) => {
                self.release_in_order(acks, tokens, outcome.should_commit())
                    .await
            }
            None if outcome.should_commit() => self.commit(tokens).await,
            None => Ok(()),
        }
    }
}

impl AcknowledgingReceiver for FileTransport {
    fn acknowledgements(&self) -> AcknowledgementsConfig {
        self.acks
            .as_deref()
            .map_or(AcknowledgementsConfig::new(false), |a| a.config)
    }
}

impl super::traits::FromCascade for FileTransportConfig {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::Codec;
    use tempfile::TempDir;

    async fn make_transport(dir: &TempDir, filename: &str) -> FileTransport {
        let path = dir.path().join(filename);
        let config = FileTransportConfig {
            path: path.to_str().unwrap().to_string(),
            append: true,
            ..Default::default()
        };
        FileTransport::new(&config).await.unwrap()
    }

    /// A reader of `filename` with acknowledgements on.
    async fn holding(dir: &TempDir, filename: &str) -> FileTransport {
        make_transport(dir, filename)
            .await
            .with_acknowledgements(AcknowledgementsConfig::new(true))
    }

    /// The offset the sidecar of `filename` holds.
    fn saved(dir: &TempDir, filename: &str) -> u64 {
        let pos = dir.path().join(format!("{filename}.pos"));
        SavedPosition::parse(&std::fs::read_to_string(pos).unwrap_or_default()).offset
    }

    /// Lines `0\n` to `{n-1}\n`, as one body.
    fn numbered(n: usize) -> String {
        (0..n).flat_map(|i| [i.to_string(), "\n".into()]).collect()
    }

    /// The payloads of `batch`, as text.
    fn texts(batch: &WorkBatch<FileToken>) -> Vec<String> {
        batch
            .records
            .iter()
            .map(|r| String::from_utf8_lossy(&r.payload).into_owned())
            .collect()
    }

    #[test]
    fn a_saved_position_reads_back_with_or_without_its_file() {
        let stamp = Stamp::parse("20260302T140000.3").unwrap();
        let at = Some(Rotation::At(stamp.clone()));
        let after = Some(Rotation::After(stamp));
        for (rotation, born, text) in [
            (None, None, "42 7:9"),
            (None, Some(5), "42 7:9 @5"),
            (at.clone(), None, "42 7:9 20260302T140000.3"),
            (at, Some(5), "42 7:9 20260302T140000.3 @5"),
            (after.clone(), None, "42 7:9 >20260302T140000.3"),
            (after, Some(5), "42 7:9 >20260302T140000.3 @5"),
        ] {
            let named = SavedPosition {
                offset: 42,
                file: Some(FileId {
                    dev: 7,
                    ino: 9,
                    born,
                }),
                rotation,
            };
            assert_eq!(named.render(), text);
            assert_eq!(SavedPosition::parse(text), named);
        }
        for (content, offset) in [("42", 42), ("42\n", 42), ("", 0), ("x 1:2", 0)] {
            let parsed = SavedPosition::parse(content);
            assert_eq!(parsed.offset, offset, "{content:?}");
        }
        assert_eq!(SavedPosition::parse("5 bad").file, None);
    }

    /// With acknowledgements on, the saved position moves past a line only
    /// once it and every line before it is released delivered: a later block
    /// released first waits, and an `Errored` block holds it until delivered.
    #[tokio::test]
    async fn the_position_moves_only_past_lines_delivered_in_order() {
        use DeliveryStatus as S;
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("in.ndjson"), numbered(6)).unwrap();
        let reader = holding(&dir, "in.ndjson").await;
        let mut blocks = Vec::new();
        for _ in 0..3 {
            blocks.push(reader.recv(2).await.unwrap().commit_tokens);
        }
        // (block, status, saved position after it): each line is 2 bytes.
        let steps = [
            (2, S::Delivered, 0),
            (0, S::Errored, 0),
            (1, S::Dropped, 0),
            (0, S::Rejected, 12),
        ];
        for (block, status, want) in steps {
            reader.release(&blocks[block], status).await.unwrap();
            assert_eq!(saved(&dir, "in.ndjson"), want, "block {block} {status:?}");
        }
        let control = reader.ack_control().expect("section applied");
        assert_eq!((control.enabled(), control.held().count), (true, 0));
        assert_eq!(control.kind(), AckKind::Pull);

        // Without the section the highest offset released is saved, as before.
        std::fs::write(dir.path().join("plain.ndjson"), numbered(4)).unwrap();
        let plain = make_transport(&dir, "plain.ndjson").await;
        let first = plain.recv(2).await.unwrap().commit_tokens;
        let second = plain.recv(2).await.unwrap().commit_tokens;
        plain.release(&second, S::Delivered).await.unwrap();
        plain.release(&first, S::Errored).await.unwrap();
        assert_eq!(saved(&dir, "plain.ndjson"), 8);
        assert!(plain.ack_control().is_none());
    }

    /// An `Errored` release does its work before its first await, so a block
    /// dropped mid-way is withheld from a drop that polls once.
    #[tokio::test]
    async fn an_errored_release_finishes_in_one_poll() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("in.ndjson"), numbered(2)).unwrap();
        let reader = holding(&dir, "in.ndjson").await;
        let tokens = reader.recv(2).await.unwrap().commit_tokens;
        let release = std::pin::pin!(reader.release(&tokens, DeliveryStatus::Errored));
        let polled = release.poll(&mut std::task::Context::from_waker(std::task::Waker::noop()));
        std::assert_matches!(polled, std::task::Poll::Ready(Ok(())));
        assert_eq!(reader.ack_control().unwrap().held().count, 2);
        let in_gauges = |source: &Arc<dyn HeldSource>| {
            source.held_label() == "file" && source.held_now().count == 2
        };
        assert!(crate::transport::ack::held_sources().iter().any(in_gauges));
    }

    /// A rotation renames the file under the reader: it finishes the renamed
    /// file, reads nothing new until that file's last line is released, then
    /// saves 0 in the new file and reads it from its start. With no receive
    /// wait, each recv is one pass, so the move and the read share one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_rotation_is_followed_once_the_renamed_file_is_delivered() {
        let dir = TempDir::new().unwrap();
        let live = dir.path().join("in.ndjson");
        std::fs::write(&live, "a\nb\n").unwrap();
        let reader = FileTransport::new(&FileTransportConfig {
            path: live.to_str().unwrap().to_string(),
            append: true,
            recv_timeout_ms: 0,
            ..Default::default()
        })
        .await
        .unwrap()
        .with_acknowledgements(AcknowledgementsConfig::new(true));
        let first = reader.recv(1).await.unwrap();
        std::fs::rename(&live, dir.path().join("in.ndjson.1")).unwrap();
        std::fs::write(&live, "c\n").unwrap();

        let tail = reader.recv(10).await.unwrap();
        assert_eq!(texts(&tail), ["b"], "the renamed file is finished first");
        reader
            .release(&tail.commit_tokens, DeliveryStatus::Delivered)
            .await
            .unwrap();
        assert!(reader.recv(10).await.unwrap().is_empty(), "line a is out");
        assert_eq!(saved(&dir, "in.ndjson"), 0, "nothing saved past line a");

        reader
            .release(&first.commit_tokens, DeliveryStatus::Delivered)
            .await
            .unwrap();
        let pos = dir.path().join("in.ndjson.pos");
        assert_eq!(
            std::fs::read_to_string(&pos).unwrap().split(' ').next(),
            Some("4")
        );
        // The waiting recv moves to the new file and reads it in one call.
        let new = reader.recv(10).await.unwrap();
        assert_eq!(texts(&new), ["c"]);
        assert_eq!(saved(&dir, "in.ndjson"), 0, "0 in the new file");
        reader
            .release(&new.commit_tokens, DeliveryStatus::Delivered)
            .await
            .unwrap();
        assert_eq!(
            SavedPosition::parse(&std::fs::read_to_string(&pos).unwrap()).file,
            FileId::at(&live).await,
            "the sidecar names the new file"
        );
    }

    /// Lines in ten files, nine of them rotated while the reader holds the
    /// first line, come back once each and in order, whether the reader goes on
    /// or a restart does. Files `max_files` deleted are warned of and counted.
    #[cfg(all(unix, feature = "metrics"))]
    #[tokio::test]
    async fn every_file_rotated_while_a_line_is_held_is_read_in_order() {
        const MISSING: &str = "file_reader_rotated_missing_total";
        let gzip = Compression::new(Codec::Gzip);
        let stamped = RotatedNaming::Stamped;
        let all: Vec<usize> = (0..10).collect();
        let last_three = [0, 7, 8, 9];
        for (naming, compress_rotated, max_files, want, missing) in [
            (stamped, Compression::NONE, None, all.as_slice(), 0),
            (stamped, gzip, None, all.as_slice(), 0),
            (stamped, gzip, Some(2), &last_three, 1),
            (
                RotatedNaming::Numbered,
                Compression::NONE,
                None,
                all.as_slice(),
                0,
            ),
            (
                RotatedNaming::Numbered,
                Compression::NONE,
                Some(2),
                &last_three,
                1,
            ),
        ] {
            // (a restart after each release, the reader saw its file renamed)
            for (restarts, saw_rename) in [(false, false), (true, false), (true, true)] {
                let case = format!(
                    "{naming:?} {compress_rotated:?} {max_files:?} {restarts} {saw_rename}"
                );
                let recorder = metrics_util::debugging::DebuggingRecorder::new();
                let snapshotter = recorder.snapshotter();
                let _local = metrics::set_default_local_recorder(&recorder);
                let dir = TempDir::new().unwrap();
                let config = FileTransportConfig {
                    path: dir.path().join("in.ndjson").to_str().unwrap().into(),
                    compress_rotated,
                    write: FileWriteOptions {
                        naming,
                        max_files,
                        // Each line fills a file.
                        max_bytes: Some(1),
                        ..FileWriteOptions::default()
                    },
                    recv_timeout_ms: 0,
                    ..Default::default()
                };
                let writer = FileTransport::new(&config).await.unwrap();
                let holding = async || {
                    FileTransport::new(&config)
                        .await
                        .unwrap()
                        .with_acknowledgements(AcknowledgementsConfig::new(true))
                };
                if restarts && !saw_rename {
                    // Found by the file before it once compressed.
                    writer.send("in", "read before".into()).await;
                }
                writer.send("in", "0".into()).await;
                let mut reader = holding().await;
                let mut batch = reader.recv(10).await.unwrap();
                for n in 1..10 {
                    writer.send("in", n.to_string().into()).await;
                    if saw_rename && n == 1 {
                        assert!(texts(&reader.recv(10).await.unwrap()).is_empty(), "{case}");
                    }
                }

                let mut got = texts(&batch);
                for _ in 0..want.len() + 2 {
                    reader
                        .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                        .await
                        .unwrap();
                    if restarts {
                        reader = holding().await;
                    }
                    batch = reader.recv(10).await.unwrap();
                    got.extend(texts(&batch));
                }
                let want: Vec<String> = want.iter().map(ToString::to_string).collect();
                assert_eq!(got, want, "{case}");
                let counted: u64 = snapshotter
                    .snapshot()
                    .into_vec()
                    .into_iter()
                    .filter(|(key, ..)| key.key().name() == MISSING)
                    .map(|(.., value)| match value {
                        metrics_util::debugging::DebugValue::Counter(n) => n,
                        _ => 0,
                    })
                    .sum();
                assert_eq!(counted, missing, "{case}");
            }
        }
    }

    /// A saved id that another file has by now is not taken for the file saved:
    /// the stamps say which file that was. Each case resumes 3 bytes into it, or
    /// at its start when they can't say if it is still there.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_is_not_misled_by_an_id_used_again() {
        const OLDER: &str = "20260101T000000";
        const NEWER: &str = "20260102T000000";
        const BEFORE: &str = " >20251231T000000";
        let every: &[&str] = &["a1", "a2", "b1", "b2", "c1", "c2"];
        let (older, newer) = (format!("in.ndjson.{OLDER}"), format!("in.ndjson.{NEWER}"));
        // (the file with the saved id, the saved rotation, the lines read)
        for (has_id, rotation, want) in [
            ("in.ndjson", format!(" {OLDER}"), &every[1..]),
            ("in.ndjson", BEFORE.into(), every),
            ("in.ndjson", format!(" >{NEWER}"), &every[5..]),
            (&newer, format!(" {OLDER}"), &every[1..]),
            (&newer, BEFORE.into(), every),
            (&older, BEFORE.into(), &every[1..]),
            (&older, String::new(), &every[1..]),
        ] {
            let case = format!("{has_id}{rotation}");
            let dir = TempDir::new().unwrap();
            for (name, text) in [
                (older.as_str(), "a1\na2\n"),
                (newer.as_str(), "b1\nb2\n"),
                ("in.ndjson", "c1\nc2\n"),
            ] {
                std::fs::write(dir.path().join(name), text).unwrap();
            }
            let FileId { dev, ino, .. } = FileId::at(&dir.path().join(has_id)).await.unwrap();
            let sidecar = format!("3 {dev}:{ino}{rotation}");
            std::fs::write(dir.path().join("in.ndjson.pos"), sidecar).unwrap();

            let reader = holding(&dir, "in.ndjson").await;
            let mut got = Vec::new();
            for _ in 0..want.len() {
                let batch = reader.recv(10).await.unwrap();
                got.extend(texts(&batch));
                reader
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            }
            assert_eq!(got, want, "{case}");
        }
    }

    /// The file being read is deleted and the next one was last written at the
    /// same moment: it is another file, so it is read.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_written_at_the_same_time_is_not_taken_for_the_one_read() {
        let dir = TempDir::new().unwrap();
        let live = dir.path().join("in.ndjson");
        std::fs::write(&live, "a\n").unwrap();
        let written = std::fs::metadata(&live).unwrap().modified().unwrap();
        let reader = holding(&dir, "in.ndjson").await;
        let first = reader.recv(10).await.unwrap();

        let rotated = dir.path().join("in.ndjson.20260102T000000");
        std::fs::write(&rotated, "b\n").unwrap();
        let file = std::fs::File::options().write(true).open(&rotated).unwrap();
        file.set_modified(written).unwrap();
        std::fs::remove_file(&live).unwrap();
        std::fs::write(&live, "c\n").unwrap();
        reader
            .release(&first.commit_tokens, DeliveryStatus::Delivered)
            .await
            .unwrap();
        let next = reader.recv(10).await.unwrap();
        assert_eq!(texts(&next), ["b"]);
    }

    /// A position file that can't be read fails the open. Taken as no position,
    /// the next save would replace it.
    #[tokio::test]
    async fn a_position_that_cannot_be_read_is_not_a_fresh_start() {
        let dir = TempDir::new().unwrap();
        std::fs::write(dir.path().join("in.ndjson"), "a\n").unwrap();
        std::fs::create_dir(dir.path().join("in.ndjson.pos")).unwrap();
        let reader = holding(&dir, "in.ndjson").await;
        let failed = reader.recv(10).await.expect_err("a directory");
        std::assert_matches!(failed, TransportError::Connection(_));
    }

    /// A compressed file that stops decoding is never taken as finished: the
    /// lines before the fault come back, each later `recv` fails, and the reader
    /// goes on once the file is removed.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_compressed_file_that_does_not_decode_is_not_passed() {
        use std::io::Write as _;

        let dir = TempDir::new().unwrap();
        let live = dir.path().join("in.ndjson");
        std::fs::write(&live, "a\n").unwrap();
        let reader = holding(&dir, "in.ndjson").await;
        let mut batch = reader.recv(10).await.unwrap();
        assert_eq!(texts(&batch), ["a"]);

        std::fs::rename(&live, dir.path().join("in.ndjson.20260101T000000")).unwrap();
        let packed = dir.path().join("in.ndjson.20260102T000000.gz");
        let mut encoder = Compression::new(Codec::Gzip).encoder(Vec::new()).unwrap();
        for n in 0..50_000 {
            writeln!(encoder, "{n} {}", n * 7919).unwrap();
        }
        let whole = encoder.finish().unwrap();
        std::fs::write(&packed, &whole[..whole.len() / 2]).unwrap();
        std::fs::write(&live, "z\n").unwrap();

        let (mut lines, mut failures) = (0, 0);
        while failures < 5 {
            reader
                .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                .await
                .unwrap();
            match reader.recv(100_000).await {
                Ok(next) => {
                    assert_eq!(failures, 0, "the lines before the fault come first");
                    assert!(!texts(&next).contains(&"z".to_string()));
                    lines += texts(&next).len();
                    batch = next;
                }
                Err(e) => {
                    assert!(matches!(e, TransportError::Recv(_)), "{e}");
                    failures += 1;
                }
            }
        }
        assert!((1..50_000).contains(&lines), "{lines}");

        std::fs::remove_file(&packed).unwrap();
        let mut got = Vec::new();
        for _ in 0..4 {
            if let Ok(next) = reader.recv(10).await {
                got.extend(texts(&next));
            }
        }
        assert_eq!(got, ["z"]);
    }

    /// `recv(max)` dropped after each poll until one completes.
    #[cfg(unix)]
    async fn recv_dropping_each_poll(reader: &FileTransport, max: usize) -> WorkBatch<FileToken> {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        while tokio::time::Instant::now() < deadline {
            tokio::select! {
                biased;
                batch = reader.recv(max) => return batch.unwrap(),
                () = std::future::ready(()) => {}
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        panic!("recv never completed");
    }

    /// A holding reader whose `recv` is dropped after each poll still follows
    /// a rotation on a slow blocking pool: it finishes the renamed file, then
    /// moves to the new one and saves 0 in it.
    #[cfg(unix)]
    #[test]
    fn a_rotation_is_followed_when_recv_is_dropped_each_poll() {
        slow_blocking_pool().block_on(async {
            let dir = TempDir::new().unwrap();
            let live = dir.path().join("in.ndjson");
            std::fs::write(&live, "a\nb\n").unwrap();
            let reader = FileTransport::new(&FileTransportConfig {
                path: live.to_str().unwrap().to_string(),
                recv_timeout_ms: 0,
                ..Default::default()
            })
            .await
            .unwrap()
            .with_acknowledgements(AcknowledgementsConfig::new(true));
            let first = recv_dropping_each_poll(&reader, 1).await;
            assert_eq!(texts(&first), ["a"]);
            std::fs::rename(&live, dir.path().join("in.ndjson.1")).unwrap();
            std::fs::write(&live, "c\n").unwrap();

            let tail = recv_dropping_each_poll(&reader, 10).await;
            assert_eq!(texts(&tail), ["b"], "the renamed file is finished first");
            for tokens in [&tail.commit_tokens, &first.commit_tokens] {
                reader
                    .release(tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            }
            let new = recv_dropping_each_poll(&reader, 10).await;
            assert_eq!(texts(&new), ["c"], "the new file is read from its start");
            assert_eq!(saved(&dir, "in.ndjson"), 0, "0 in the new file");
        });
    }

    /// A restart whose saved position names a rotated file reads that file's
    /// tail by inode first, then the live file, also when the rotation came
    /// before any release. With the rotated file gone, it reads the live file
    /// from its start.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_restart_finds_the_rotated_file_by_inode() {
        let rows: [(bool, bool, &[&str]); 3] = [
            (true, true, &["b", "c"]),
            (true, false, &["a", "b", "c"]),
            (false, true, &["c"]),
        ];
        for (keep, released, want) in rows {
            let dir = TempDir::new().unwrap();
            let live = dir.path().join("in.ndjson");
            std::fs::write(&live, "a\nb\n").unwrap();
            let first = holding(&dir, "in.ndjson").await;
            let batch = first.recv(1).await.unwrap();
            if released {
                first
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            }
            drop(first);
            let rotated = dir.path().join("in.ndjson.20260101T000000");
            std::fs::rename(&live, &rotated).unwrap();
            std::fs::write(&live, "c\n").unwrap();
            if !keep {
                std::fs::remove_file(&rotated).unwrap();
            }

            let restarted = holding(&dir, "in.ndjson").await;
            let mut got = Vec::new();
            for _ in 0..4 {
                let batch = restarted.recv(10).await.unwrap();
                got.extend(texts(&batch));
                restarted
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            }
            assert_eq!(got, want, "kept {keep}, released {released}");
        }
    }

    /// Another file can have the saved inode once the saved one is deleted. By
    /// its creation time it is another file, so the reader starts at the oldest
    /// file left. A sidecar with no creation time still goes by the inode.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_reused_inode_is_not_the_file_the_position_was_saved_in() {
        let rows: [(RotatedNaming, &str, Reused, &[&str]); 6] = [
            (
                RotatedNaming::Numbered,
                "1",
                Reused::Live,
                &["a", "b", "c", "d"],
            ),
            (
                RotatedNaming::Numbered,
                "1",
                Reused::Rotated,
                &["a", "b", "c", "d"],
            ),
            (RotatedNaming::Numbered, "1", Reused::NoTime, &["d"]),
            (
                RotatedNaming::Stamped,
                "20260101T000000",
                Reused::Live,
                &["a", "b", "c", "d"],
            ),
            (
                RotatedNaming::Stamped,
                "20260101T000000",
                Reused::Rotated,
                &["a", "b", "c", "d"],
            ),
            (
                RotatedNaming::Stamped,
                "20260101T000000",
                Reused::NoTime,
                &["d"],
            ),
        ];
        for (naming, suffix, reused, want) in rows {
            let dir = TempDir::new().unwrap();
            let live = dir.path().join("in.ndjson");
            let rotated = dir.path().join(format!("in.ndjson.{suffix}"));
            std::fs::write(&rotated, "a\nb\n").unwrap();
            std::fs::write(&live, "c\nd\n").unwrap();
            let named = if reused == Reused::Rotated {
                &rotated
            } else {
                &live
            };
            let mut id = FileId::at(named).await.unwrap();
            let Some(born) = id.born else {
                eprintln!("skipped: this filesystem keeps no creation time");
                return;
            };
            id.born = (reused != Reused::NoTime).then_some(born - 1);
            let sidecar = SavedPosition {
                offset: 2,
                file: Some(id),
                rotation: None,
            };
            std::fs::write(dir.path().join("in.ndjson.pos"), sidecar.render()).unwrap();

            let reader = FileTransport::new(&FileTransportConfig {
                path: live.to_str().unwrap().to_string(),
                write: FileWriteOptions {
                    naming,
                    ..FileWriteOptions::default()
                },
                ..Default::default()
            })
            .await
            .unwrap()
            .with_acknowledgements(AcknowledgementsConfig::new(true));
            let mut got = Vec::new();
            for _ in 0..4 {
                let batch = reader.recv(10).await.unwrap();
                got.extend(texts(&batch));
                reader
                    .release(&batch.commit_tokens, DeliveryStatus::Delivered)
                    .await
                    .unwrap();
            }
            assert_eq!(got, want, "{naming:?}, {reused:?}");
        }
    }

    /// Which file has the saved inode, and whether the sidecar has a creation time.
    #[cfg(unix)]
    #[derive(Debug, PartialEq, Eq)]
    enum Reused {
        Live,
        Rotated,
        NoTime,
    }

    /// A closed and dropped transport leaves the health registry, so a
    /// replacement is not held unready by the one it replaced.
    #[cfg(feature = "health")]
    #[tokio::test]
    async fn a_retired_transport_leaves_the_health_registry() {
        let dir = TempDir::new().unwrap();
        let transport = make_transport(&dir, "health.ndjson").await;
        let id = transport.lifecycle.registration_id();
        assert!(crate::health::HealthRegistry::is_registered(id));

        transport.close().await.unwrap();
        drop(transport);
        assert!(
            !crate::health::HealthRegistry::is_registered(id),
            "the closed transport still reports to readiness"
        );
    }

    /// A line longer than the cap is not held in memory whole: it comes back
    /// as a dead letter carrying the first `max_line_bytes`, its offset is
    /// committed with the block, and the lines either side are records.
    #[tokio::test]
    async fn a_line_over_the_cap_is_dead_lettered_not_buffered() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("long.ndjson");
        let cap = FileTransportConfig::default().max_line_bytes;
        let long = vec![b'x'; cap + 4096];
        let mut body = b"{\"before\":1}\n".to_vec();
        body.extend_from_slice(&long);
        body.extend_from_slice(b"\n{\"after\":1}\n");
        std::fs::write(&path, &body).unwrap();

        let transport = FileTransport::new(&FileTransportConfig {
            path: path.to_str().unwrap().to_string(),
            ..Default::default()
        })
        .await
        .unwrap();
        let batch = transport.recv(10).await.unwrap();

        let lengths: Vec<usize> = batch.records.iter().map(|r| r.payload.len()).collect();
        assert_eq!(
            lengths,
            [12, 11],
            "record lengths: only the short lines are records"
        );
        assert_eq!(batch.records[0].payload.as_ref(), b"{\"before\":1}");
        assert_eq!(batch.records[1].payload.as_ref(), b"{\"after\":1}");
        assert_eq!(batch.dlq_entries.len(), 1, "the long line is a dead letter");
        assert_eq!(
            batch.dlq_entries[0].payload.len(),
            cap,
            "only its head is kept"
        );
        assert_eq!(
            batch.commit_tokens.iter().map(|t| t.offset).max(),
            Some(body.len() as u64),
            "the block commits past every line it read"
        );
    }

    #[tokio::test]
    async fn send_and_receive() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("test.ndjson");
        let path_str = path.to_str().unwrap().to_string();

        // Write messages
        let config = FileTransportConfig {
            path: path_str.clone(),
            append: true,
            ..Default::default()
        };
        let sender = FileTransport::new(&config).await.unwrap();

        let r1 = sender
            .send("key", bytes::Bytes::from_static(b"{\"msg\":\"hello\"}"))
            .await;
        assert!(r1.is_ok());
        let r2 = sender
            .send("key", bytes::Bytes::from_static(b"{\"msg\":\"world\"}"))
            .await;
        assert!(r2.is_ok());
        sender.close().await.unwrap();

        // Read messages back
        let reader_config = FileTransportConfig {
            path: path_str,
            append: true,
            ..Default::default()
        };
        let reader = FileTransport::new(&reader_config).await.unwrap();
        let batch = reader.recv(10).await.unwrap();

        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.records[0].payload.as_ref(), b"{\"msg\":\"hello\"}");
        assert_eq!(batch.records[1].payload.as_ref(), b"{\"msg\":\"world\"}");

        // Commit tokens (carried on the batch, in record order) should have
        // increasing offsets.
        assert!(batch.commit_tokens[1].offset > batch.commit_tokens[0].offset);
    }

    /// Each payload is written followed by a newline, added even when it ends in one.
    #[tokio::test]
    async fn send_writes_each_payload_then_a_newline() {
        let dir = TempDir::new().unwrap();
        let transport = make_transport(&dir, "sent.ndjson").await;
        for payload in [&b"a"[..], b"b\n", b""] {
            let sent = transport
                .send("ignored", bytes::Bytes::copy_from_slice(payload))
                .await;
            assert!(sent.is_ok(), "{sent:?}");
        }
        transport.close().await.unwrap();
        let written = std::fs::read(dir.path().join("sent.ndjson")).unwrap();
        assert_eq!(written, b"a\nb\n\n\n");
    }

    /// A line loses its newline and every carriage return before it, a blank
    /// line is no record but its bytes count toward the next offset, and a
    /// line with no newline yet is held.
    #[tokio::test]
    async fn recv_strips_line_endings_and_skips_blank_lines() {
        let dir = TempDir::new().unwrap();
        std::fs::write(
            dir.path().join("endings.ndjson"),
            b"a\r\n\r\n\nb\r\r\n c \nlast",
        )
        .unwrap();
        let transport = make_transport(&dir, "endings.ndjson").await;
        let batch = transport.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [&b"a"[..], b"b", b" c "]);
        let offsets: Vec<u64> = batch.commit_tokens.iter().map(|t| t.offset).collect();
        assert_eq!(offsets, [3, 10, 14]);
    }

    #[tokio::test]
    async fn commit_persists_position() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("commit_test.ndjson");
        let path_str = path.to_str().unwrap().to_string();

        // Write 3 messages
        let config = FileTransportConfig {
            path: path_str.clone(),
            append: true,
            ..Default::default()
        };
        let sender = FileTransport::new(&config).await.unwrap();
        sender.send("k", bytes::Bytes::from_static(b"line1")).await;
        sender.send("k", bytes::Bytes::from_static(b"line2")).await;
        sender.send("k", bytes::Bytes::from_static(b"line3")).await;
        sender.close().await.unwrap();

        // Read first 2 messages and commit
        let r1 = FileTransport::new(&FileTransportConfig {
            path: path_str.clone(),
            append: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let batch = r1.recv(2).await.unwrap();
        assert_eq!(batch.records.len(), 2);
        assert_eq!(batch.records[0].payload.as_ref(), b"line1");
        assert_eq!(batch.records[1].payload.as_ref(), b"line2");

        // Commit up to message 2 via the batch's commit tokens.
        r1.commit(&batch.commit_tokens).await.unwrap();
        r1.close().await.unwrap();

        // Open a new transport -- should resume from committed position
        let r2 = FileTransport::new(&FileTransportConfig {
            path: path_str,
            append: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let remaining = r2.recv(10).await.unwrap().records;
        assert_eq!(remaining.len(), 1);
        assert_eq!(remaining[0].payload.as_ref(), b"line3");
    }

    #[tokio::test]
    async fn close_prevents_operations() {
        let dir = TempDir::new().unwrap();
        let transport = make_transport(&dir, "close_test.ndjson").await;

        transport.close().await.unwrap();
        assert!(!transport.is_healthy());

        let result = transport
            .send("k", bytes::Bytes::from_static(b"data"))
            .await;
        assert!(result.is_fatal());

        let result = transport.recv(1).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn file_token_display() {
        let token = FileToken { offset: 42 };
        assert_eq!(format!("{token}"), "file:42");
    }

    /// A reader of `filename` whose `recv` waits `recv_timeout_ms` at the end.
    async fn waiting(dir: &TempDir, filename: &str, recv_timeout_ms: u64) -> FileTransport {
        FileTransport::new(&FileTransportConfig {
            path: dir.path().join(filename).display().to_string(),
            recv_timeout_ms,
            ..Default::default()
        })
        .await
        .unwrap()
    }

    /// At the end of the file `recv` waits up to `recv_timeout_ms` for a line, and
    /// returns one appended while it waits. 0 returns empty at once.
    #[tokio::test]
    async fn recv_at_the_end_of_the_file_waits_for_a_line() {
        use std::time::{Duration, Instant};
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("eof.ndjson");
        std::fs::write(&path, "a\n").unwrap();
        // (recv_timeout_ms, least and most the fastest of 5 receives takes)
        for (timeout, least, most) in [(200, 150, 2_000), (0, 0, 50)] {
            let reader = waiting(&dir, "eof.ndjson", timeout).await;
            assert_eq!(reader.recv(10).await.unwrap().records.len(), 1);
            let mut fastest = Duration::MAX;
            for _ in 0..5 {
                let started = Instant::now();
                assert!(reader.recv(10).await.unwrap().is_empty());
                fastest = fastest.min(started.elapsed());
            }
            let wanted = Duration::from_millis(least)..=Duration::from_millis(most);
            assert!(wanted.contains(&fastest), "timeout {timeout}: {fastest:?}");
        }

        let reader = waiting(&dir, "eof.ndjson", 5_000).await;
        assert_eq!(reader.recv(10).await.unwrap().records.len(), 1);
        let appender = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap();
            std::io::Write::write_all(&mut file, b"b\n").unwrap();
        });
        let started = Instant::now();
        let batch = reader.recv(10).await.unwrap();
        assert_eq!(texts(&batch), ["b"], "the appended line");
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "returned on the line, not the timeout"
        );
        appender.await.unwrap();
    }

    #[tokio::test]
    async fn recv_returns_empty_at_eof() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("eof_test.ndjson");
        let path_str = path.to_str().unwrap().to_string();

        // Write one line
        let config = FileTransportConfig {
            path: path_str.clone(),
            append: true,
            ..Default::default()
        };
        let transport = FileTransport::new(&config).await.unwrap();
        transport
            .send("k", bytes::Bytes::from_static(b"only_line"))
            .await;
        transport.close().await.unwrap();

        // Read all, then read again -- should get empty
        let reader = FileTransport::new(&FileTransportConfig {
            path: path_str,
            append: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let msgs = reader.recv(10).await.unwrap().records;
        assert_eq!(msgs.len(), 1);

        let more = reader.recv(10).await.unwrap().records;
        assert_eq!(more, [] as [crate::transport::work_batch::Record; 0]);
    }

    /// `recv` dropped after a single poll, as a losing `select!` arm is,
    /// from the first open through lines that straddle the read buffer's
    /// fills, with and without acknowledgements: every line still arrives
    /// once, in order, and the last token is the end of the file. A thousand
    /// more drops at the end of the file deliver nothing.
    #[tokio::test]
    async fn a_recv_dropped_mid_read_loses_no_lines() {
        for acknowledged in [false, true] {
            recv_dropped_after_each_poll(acknowledged).await;
        }
    }

    /// A runtime whose blocking pool takes 5 ms to start every blocking call,
    /// as an idle virtual machine's wake-up can, so no file operation
    /// finishes inside the poll that started it.
    fn slow_blocking_pool() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .thread_keep_alive(std::time::Duration::ZERO)
            .on_thread_start(|| std::thread::sleep(std::time::Duration::from_millis(5)))
            .build()
            .unwrap()
    }

    /// The same drop-after-one-poll read on a slow blocking pool: the first
    /// open and the stat before each read must still finish.
    #[test]
    fn a_recv_dropped_on_a_slow_blocking_pool_still_reads_every_line() {
        for acknowledged in [false, true] {
            slow_blocking_pool().block_on(recv_dropped_after_each_poll(acknowledged));
        }
    }

    async fn recv_dropped_after_each_poll(acknowledged: bool) {
        let dir = TempDir::new().unwrap();
        let lines: Vec<String> = (0..2_000)
            .map(|n| format!("{{\"n\":{n},\"pad\":\"{}\"}}", "x".repeat(n % 97)))
            .collect();
        let path = dir.path().join("dropped.ndjson");
        let body: String = lines.iter().flat_map(|l| [l.as_str(), "\n"]).collect();
        std::fs::write(&path, &body).unwrap();
        // A wait at the end of the file longer than any stalled poll, so a recv
        // there never returns on its own and only the drops end the loop.
        let transport = waiting(&dir, "dropped.ndjson", 600_000).await;
        let transport = if acknowledged {
            transport.with_acknowledgements(AcknowledgementsConfig::new(true))
        } else {
            transport
        };

        let mut got = Vec::new();
        let mut last_offset = 0;
        let mut dropped = 0;
        let mut dropped_at_end = 0;
        // A deadline, not a count of polls: a loaded host needs more drops
        // before the read completes.
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        while dropped_at_end < 1_000 && tokio::time::Instant::now() < deadline {
            // `biased` polls recv exactly once before the ready arm drops it.
            let polled = tokio::select! {
                biased;
                batch = transport.recv(10_000) => Some(batch.unwrap()),
                () = std::future::ready(()) => None,
            };
            if let Some(batch) = polled {
                if batch.records.is_empty() {
                    break;
                }
                got.extend(
                    batch
                        .records
                        .iter()
                        .map(|r| String::from_utf8(r.payload.to_vec()).unwrap()),
                );
                last_offset = batch.commit_tokens.last().unwrap().offset;
            } else {
                if got.len() < lines.len() {
                    dropped += 1;
                } else {
                    dropped_at_end += 1;
                }
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }

        assert!(
            dropped > 0,
            "recv was never dropped mid-read (acknowledged: {acknowledged})"
        );
        assert_eq!(
            dropped_at_end, 1_000,
            "drops at the end of the file (acknowledged: {acknowledged})"
        );
        let first_wrong = got.iter().zip(&lines).position(|(g, l)| g != l);
        assert_eq!(
            first_wrong,
            None,
            "wrong line (acknowledged: {acknowledged}): got {:?}",
            first_wrong.map(|i| &got[i])
        );
        assert_eq!(
            got.len(),
            lines.len(),
            "lines received (acknowledged: {acknowledged})"
        );
        assert_eq!(
            last_offset,
            body.len() as u64,
            "last token offset (acknowledged: {acknowledged})"
        );
    }

    /// A reader racing an appender sees a half-written line as nothing until
    /// its newline lands, then as one record.
    #[tokio::test]
    async fn a_line_without_its_newline_waits_for_the_rest() {
        use std::io::Write as _;

        let dir = TempDir::new().unwrap();
        let path = dir.path().join("append.ndjson");
        std::fs::write(&path, b"first\n{\"half\":").unwrap();
        let reader = make_transport(&dir, "append.ndjson").await;

        let batch = reader.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [b"first".as_slice()]);
        assert_eq!(
            batch.commit_tokens[0].offset, 6,
            "the offset stops before the half line"
        );
        assert_eq!(reader.recv(10).await.unwrap().records.len(), 0);

        let mut appender = std::fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap();
        appender.write_all(b"true}\n").unwrap();

        let batch = reader.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [b"{\"half\":true}".as_slice()]);
        assert_eq!(batch.commit_tokens[0].offset, 20);
    }

    /// The position is renamed into place, so a commit leaves the sidecar
    /// holding a whole offset and no temporary file behind it.
    #[tokio::test]
    async fn commit_replaces_the_position_file_whole() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("pos.ndjson");
        std::fs::write(&path, b"a\nbb\n").unwrap();
        let reader = make_transport(&dir, "pos.ndjson").await;

        let batch = reader.recv(10).await.unwrap();
        reader.commit(&batch.commit_tokens[..1]).await.unwrap();
        reader.commit(&batch.commit_tokens).await.unwrap();

        let pos = dir.path().join("pos.ndjson.pos");
        assert_eq!(std::fs::read_to_string(&pos).unwrap(), "5");
        let temporary: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.contains(".tmp"))
            .collect();
        assert!(
            temporary.is_empty(),
            "the temporary file is renamed over the sidecar: {temporary:?}"
        );
    }

    #[tokio::test]
    async fn empty_path_is_config_error() {
        let result = FileTransport::new(&FileTransportConfig::default()).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn transport_name() {
        let dir = TempDir::new().unwrap();
        let transport = make_transport(&dir, "name_test.ndjson").await;
        assert_eq!(transport.name(), "file");
    }

    fn record(payload: &'static [u8]) -> crate::transport::work_batch::Record {
        crate::transport::work_batch::Record {
            payload: bytes::Bytes::from_static(payload),
            key: None,
            headers: Vec::new(),
            metadata: crate::transport::work_batch::RecordMeta {
                timestamp_ms: None,
                format: PayloadFormat::detect(payload),
            },
        }
    }

    /// A block goes out as one write, and the writer's keys rotate it by size
    /// and keep `max_files` rotated files.
    #[tokio::test]
    async fn send_batch_writes_a_block_and_rotates_by_size() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("out").join("sent.ndjson");
        let transport = FileTransport::new(&FileTransportConfig {
            path: path.display().to_string(),
            write: FileWriteOptions {
                max_bytes: Some(4),
                max_files: Some(1),
                durable: true,
                ..FileWriteOptions::default()
            },
            ..Default::default()
        })
        .await
        .unwrap();

        for block in [
            [record(b"a"), record(b"b")],
            [record(b"c"), record(b"d")],
            [record(b"e"), record(b"f")],
        ] {
            let sent = transport.send_batch(&block).await;
            assert!(sent.is_ok(), "{sent:?}");
        }
        transport.close().await.unwrap();

        assert_eq!(std::fs::read(&path).unwrap(), b"e\nf\n");
        let rotated: Vec<String> = std::fs::read_dir(path.parent().unwrap())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n != "sent.ndjson")
            .collect();
        assert_eq!(rotated.len(), 1, "max_files keeps one: {rotated:?}");
        let kept = std::fs::read(path.parent().unwrap().join(&rotated[0])).unwrap();
        assert_eq!(kept, b"c\nd\n", "the newest rotated block");
    }

    /// The crash-cut fixture through the transport: a sent file left ending
    /// mid-line is cut back before the next record, so the two never join and
    /// a reader gets both whole lines.
    #[tokio::test]
    async fn a_half_written_line_is_cut_before_the_next_send() {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("crash.ndjson");
        std::fs::write(&path, b"{\"first\":1}\n{\"half\":").unwrap();
        let sender = make_transport(&dir, "crash.ndjson").await;
        assert!(
            sender
                .send("k", bytes::Bytes::from_static(b"{\"next\":2}"))
                .await
                .is_ok()
        );
        sender.close().await.unwrap();

        assert_eq!(
            std::fs::read(&path).unwrap(),
            b"{\"first\":1}\n{\"next\":2}\n"
        );
        let reader = make_transport(&dir, "crash.ndjson").await;
        let batch = reader.recv(10).await.unwrap();
        let payloads: Vec<&[u8]> = batch.records.iter().map(|r| r.payload.as_ref()).collect();
        assert_eq!(payloads, [&b"{\"first\":1}"[..], b"{\"next\":2}"]);
    }

    /// `append: false` empties the file at the first send, and `true` keeps it.
    #[tokio::test]
    async fn append_false_empties_the_file_first() {
        for (append, want) in [(true, &b"old\nnew\n"[..]), (false, b"new\n")] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("f.ndjson");
            std::fs::write(&path, b"old\n").unwrap();
            let transport = FileTransport::new(&FileTransportConfig {
                path: path.display().to_string(),
                append,
                ..Default::default()
            })
            .await
            .unwrap();
            assert!(
                transport
                    .send("k", bytes::Bytes::from_static(b"new"))
                    .await
                    .is_ok()
            );
            assert_eq!(std::fs::read(&path).unwrap(), want, "append {append}");
        }
    }

    /// Outbound filters apply per record in a block: a dropped record is not
    /// written, a dead-lettered one makes the answer `FilteredDlq`, and the
    /// rest are written.
    #[tokio::test]
    async fn send_batch_applies_outbound_filters_per_record() {
        use crate::transport::filter::{FilterAction, FilterRule};
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("filtered.ndjson");
        let rules = vec![
            FilterRule {
                expression: r#"kind == "noise""#.into(),
                action: FilterAction::Drop,
            },
            FilterRule {
                expression: r#"kind == "bad""#.into(),
                action: FilterAction::Dlq,
            },
        ];
        let transport = FileTransport::new(&FileTransportConfig {
            path: path.display().to_string(),
            filters_out: rules,
            ..Default::default()
        })
        .await
        .unwrap();
        let block = [
            record(br#"{"kind":"ok","n":1}"#),
            record(br#"{"kind":"noise"}"#),
            record(br#"{"kind":"bad"}"#),
            record(br#"{"kind":"ok","n":2}"#),
        ];
        std::assert_matches!(transport.send_batch(&block).await, SendResult::FilteredDlq);
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "{\"kind\":\"ok\",\"n\":1}\n{\"kind\":\"ok\",\"n\":2}\n"
        );
    }

    #[tokio::test]
    async fn a_path_naming_no_file_is_a_config_error() {
        for path in ["..", "/"] {
            let result = FileTransport::new(&FileTransportConfig {
                path: path.into(),
                ..Default::default()
            })
            .await;
            std::assert_matches!(result.err(), Some(TransportError::Config(_)), "{path}");
        }
    }

    /// Every writer key reaches the transport config through the cascade, from
    /// YAML and from the environment, which wins.
    #[cfg(feature = "config")]
    #[test]
    fn writer_keys_reach_the_config_through_the_cascade() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "transport:\n  file:\n    path: /var/log/app/out.ndjson\n    rotation: daily\n    \
             max_age_days: 3\n    compress_rotated: {codec: zstd}\n    max_bytes: 1048576\n    \
             max_files: 4\n    max_total_bytes: 4194304\n    naming: stamped\n    file_mode: \"0640\"\n",
        )
        .unwrap();
        temp_env::with_vars(
            [
                ("FILEKEYS__TRANSPORT__FILE__DURABLE", Some("true")),
                ("FILEKEYS__TRANSPORT__FILE__MAX_FILES", Some("9")),
                ("FILEKEYS__TRANSPORT__FILE__NAMING", Some("numbered")),
                ("FILEKEYS__TRANSPORT__FILE__DIR_MODE", Some("0750")),
            ],
            || {
                crate::config::setup(crate::config::ConfigOptions {
                    env_prefix: "FILEKEYS".to_string(),
                    config_paths: vec![dir.path().to_path_buf()],
                    search_standard_paths: false,
                    load_dotenv: false,
                    ..crate::config::ConfigOptions::default()
                })
                .unwrap();
            },
        );
        let config = FileTransportConfig::from_cascade().unwrap();
        assert_eq!(config.rotation, RotationPeriod::Daily);
        assert_eq!(config.max_age_days, Some(3));
        assert_eq!(config.compress_rotated, Compression::new(Codec::Zstd));
        assert_eq!(config.write.max_bytes, Some(1_048_576));
        assert_eq!(config.write.max_files, Some(9), "env wins");
        assert_eq!(config.write.max_total_bytes, Some(4_194_304));
        assert_eq!(
            config.write.naming,
            crate::io::RotatedNaming::Numbered,
            "env wins"
        );
        assert!(config.write.durable, "from env");
        assert_eq!(
            config.write.file_mode.map(crate::io::FileMode::bits),
            Some(0o640)
        );
        assert_eq!(
            config.write.dir_mode.map(crate::io::FileMode::bits),
            Some(0o750),
            "from env"
        );
    }

    #[test]
    fn writer_keys_default_off_and_private() {
        let config = FileTransportConfig::default();
        assert_eq!(config.rotation, RotationPeriod::Never);
        assert_eq!(config.max_age_days, None);
        assert_eq!(config.compress_rotated, Compression::NONE);
        let lz4 = FileTransportConfig {
            path: "/tmp/out.ndjson".into(),
            compress_rotated: Compression::new(Codec::Lz4),
            ..FileTransportConfig::default()
        };
        std::assert_matches!(lz4.writer_config(), Err(TransportError::Config(_)));
        assert_eq!(config.write, FileWriteOptions::default());
        let cramped = FileTransportConfig {
            path: "/tmp/out.ndjson".into(),
            write: FileWriteOptions {
                max_bytes: Some(10),
                max_total_bytes: Some(19),
                ..FileWriteOptions::default()
            },
            ..FileTransportConfig::default()
        };
        std::assert_matches!(cramped.writer_config(), Err(TransportError::Config(e)) if e.contains("max_total_bytes 19"));

        let numbered = FileTransportConfig {
            path: "/tmp/out.ndjson".into(),
            write: FileWriteOptions {
                naming: crate::io::RotatedNaming::Numbered,
                ..FileWriteOptions::default()
            },
            ..FileTransportConfig::default()
        };
        assert!(numbered.writer_config().is_ok(), "no age limit by default");
        let aged = FileTransportConfig {
            max_age_days: Some(3),
            ..numbered
        };
        std::assert_matches!(aged.writer_config(), Err(TransportError::Config(e)) if e.contains("max_age_days 3"),
            "numbered refuses an age limit at build");
    }

    /// The sent file and the folders made for it are private by default, and
    /// a set mode is kept.
    #[cfg(unix)]
    #[tokio::test]
    async fn sent_files_are_private_unless_a_mode_is_set() {
        use std::os::unix::fs::PermissionsExt;
        let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let cases = [
            (None, None, 0o600, 0o700),
            (
                crate::io::FileMode::new(0o640).ok(),
                crate::io::FileMode::new(0o750).ok(),
                0o640,
                0o750,
            ),
        ];
        for (file_mode, dir_mode, want_file, want_dir) in cases {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("made").join("sent.ndjson");
            let transport = FileTransport::new(&FileTransportConfig {
                path: path.display().to_string(),
                write: FileWriteOptions {
                    file_mode,
                    dir_mode,
                    ..FileWriteOptions::default()
                },
                ..Default::default()
            })
            .await
            .unwrap();
            assert!(
                transport
                    .send("k", bytes::Bytes::from_static(b"x"))
                    .await
                    .is_ok()
            );
            // A mode with no group or other bits is untouched by any umask.
            if want_file == 0o600 {
                assert_eq!(mode(&path), want_file, "file");
                assert_eq!(mode(path.parent().unwrap()), want_dir, "folder");
            } else {
                assert_eq!(mode(&path) & 0o700, want_file & 0o700, "file");
                assert_eq!(mode(&path) & !want_file, 0, "file adds no bits");
                assert_eq!(
                    mode(path.parent().unwrap()) & !want_dir,
                    0,
                    "folder adds no bits"
                );
            }
        }
    }
}
