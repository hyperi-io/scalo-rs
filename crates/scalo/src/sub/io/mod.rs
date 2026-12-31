// Project:   scalo
// File:      crates/scalo/src/sub/io/mod.rs
// Purpose:   Shared NDJSON file I/O module
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Shared NDJSON file I/O primitives.
//!
//! Provides [`NdjsonWriter`] -- a rotating file writer for newline-delimited
//! JSON, used by the DLQ file backend, the file output sink and the file
//! transport -- and [`write_durable`], which replaces a whole small file so a
//! crash leaves the old contents or the new.
//!
//! ## Design
//!
//! `NdjsonWriter` handles:
//! - Rotation by local time (hourly, daily), by size, or both
//! - Compression of rotated files (`compress_rotated`, gzip by default), keeping the six newest plain
//! - Removal of rotated files by age, by count and by their size in all
//! - Optional `durable` writes, synced to disk before they return
//! - File and directory modes on Unix, the umask's unless set
//! - Whole writes: a failed write is cut back off, and a partial last line
//!   left by a crash is cut off when the file is opened
//! - Atomic write counters for metrics
//!
//! It knows nothing about DLQ or output semantics -- callers serialise their
//! own types and hand raw `&[u8]` lines to the writer.

mod config;
mod durable;
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
mod lock;
mod ndjson_writer;
#[cfg(all(test, unix))]
#[cfg_attr(
    not(any(
        feature = "spool",
        feature = "tiered-sink",
        feature = "transport-signed-files"
    )),
    allow(dead_code, reason = "their tests are what cuts the power")
)]
pub(crate) mod power;
mod rotating;

#[cfg(feature = "transport-file")]
pub(crate) use config::NO_AGE_LIMIT;
#[cfg(any(feature = "dlq", feature = "output-file"))]
pub(crate) use config::age_limit;
#[cfg(feature = "config-schema")]
pub(crate) use config::compress_rotated_schema;
pub use config::{
    DEFAULT_SPOOL_ROOT, FileMode, FileWriteOptions, FileWriterConfig, ROTATED_ACCEPTS,
    RotatedNaming, RotationPeriod,
};
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
pub(crate) use durable::is_full;
pub use durable::write_durable;
#[cfg(all(feature = "transport-signed-files", unix))]
pub(crate) use lock::lock_dir;
#[cfg(any(feature = "spool", feature = "tiered-sink"))]
pub(crate) use lock::retried;
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
pub(crate) use ndjson_writer::same_file;
pub use ndjson_writer::{AsyncNdjsonWriter, NdjsonWriter};
#[cfg(feature = "dlq")]
pub(crate) use rotating::Limit;
#[cfg(any(
    feature = "spool",
    feature = "tiered-sink",
    all(feature = "transport-signed-files", unix)
))]
pub(crate) use rotating::sync_to_root;
#[cfg(feature = "transport-file")]
pub(crate) use rotating::{RotatedFile, Stamp, rotated_oldest_first};
#[cfg(all(feature = "transport-signed-files", unix))]
pub(crate) use rotating::{sync_dir, sync_file};
