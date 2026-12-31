// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/config.rs
// Purpose:   Settings for signed files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::format::is_site;
use super::outbox::Settings;
use super::reader;
use crate::transport::error::{TransportError, TransportResult};
use crate::transport::filter::FilterRule;
use crate::transport::traits::FromCascade;

/// The largest record of both halves, so a reader left alone takes what a sender
/// left alone sends.
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;

/// Signed files: records written to numbered files for a link that takes only
/// files, as `type: signed-files`.
///
/// `Ok` means the file is on this disk. Nothing says it arrived, so a sender
/// needs `delivery: flush` or `none` beside it.
///
/// ```yaml
/// transport:
///   output:
///     type: signed-files
///     delivery: flush
///     signed_files:
///       path: /var/lib/relay/files
///       site: north-1
///       signing_key_file: /etc/relay/site.key
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
#[non_exhaustive]
pub struct SignedFilesConfig {
    /// The directory the sender owns. A copy job reads its `outbox/`. Required
    /// to send.
    pub path: PathBuf,
    /// The name the reader knows this sender by: 1 to 64 of `a-z`, `0-9` and
    /// `-`. No two senders share one. Required to send.
    pub site: String,
    /// The ML-DSA-87 private key each file is signed with, PKCS#8 in PEM. Read
    /// once, at the start. Required to send.
    pub signing_key_file: PathBuf,
    /// A folder each file is copied to once, for a tool that removes what it
    /// has taken. Unset, a copy job reads `outbox/` and removes nothing.
    pub pickup_path: Option<PathBuf>,
    /// The most a file holds before compression. A block over it is cut into
    /// several files and a record over it is dead-lettered too. The sender keeps
    /// this much of the disk for the next file, where the filesystem can hold
    /// space. Default 268435456.
    pub max_unpacked_bytes: u64,
    /// The largest record sent, as a line of its file. A larger one is
    /// dead-lettered, since a reader with this limit could use none of its file.
    /// Default 16777216.
    pub max_record_bytes: usize,
    /// Hours a file stays in `outbox/`, to be copied again if the reader misses
    /// it. Default 72.
    pub keep_hours: u32,
    /// Bytes of files kept in all, past which the oldest go before
    /// `keep_hours`. One not yet in `pickup_path` never goes. Unset, no limit.
    pub max_kept_bytes: Option<u64>,
    /// While the disk is too full for the next file, delete the oldest files
    /// already copied to `pickup_path`, before `keep_hours`. Needs
    /// `pickup_path`. Default false: a send waits for room.
    pub drop_sent_when_full: bool,
    /// Milliseconds between signed lists of what was sent, which show the
    /// reader what is missing. Default 3600000.
    pub list_interval_ms: u64,
    /// Outbound message filters.
    pub filters_out: Vec<FilterRule>,
    /// Where this side reads files from. Absent, it only sends.
    pub listen: Option<SignedFilesListenConfig>,
}

impl Default for SignedFilesConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::new(),
            site: String::new(),
            signing_key_file: PathBuf::new(),
            pickup_path: None,
            max_unpacked_bytes: 256 * 1024 * 1024,
            max_record_bytes: MAX_RECORD_BYTES,
            keep_hours: 72,
            max_kept_bytes: None,
            drop_sent_when_full: false,
            list_interval_ms: 3_600_000,
            filters_out: Vec::new(),
            listen: None,
        }
    }
}

impl FromCascade for SignedFilesConfig {}

impl SignedFilesConfig {
    /// Load from the config cascade under `transport.signed_files`, or the
    /// defaults when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> TransportResult<Self> {
        <Self as FromCascade>::from_cascade_key("transport.signed_files")
    }

    /// What a sender needs, checked.
    pub(super) fn settings(&self) -> TransportResult<Settings> {
        let bad = |why: &str| Err(TransportError::Config(format!("signed_files.{why}")));
        if self.path.as_os_str().is_empty() {
            return bad("path is required");
        }
        if !is_site(&self.site) {
            return bad("site must be 1 to 64 of a-z, 0-9 and -");
        }
        if self.signing_key_file.as_os_str().is_empty() {
            return bad("signing_key_file is required");
        }
        let pickup = self.pickup_path.as_ref();
        if pickup.is_some_and(|to| to.as_os_str().is_empty()) {
            return bad("pickup_path must not be empty");
        }
        if !(64 * 1024..=1 << 40).contains(&self.max_unpacked_bytes) {
            return bad("max_unpacked_bytes must be 65536 to 1099511627776");
        }
        if !(1024..=1 << 30).contains(&self.max_record_bytes) {
            return bad("max_record_bytes must be 1024 to 1073741824");
        }
        if self.max_kept_bytes == Some(0) {
            return bad("max_kept_bytes must be above 0, or unset for no limit");
        }
        if self.drop_sent_when_full && pickup.is_none() {
            return bad("drop_sent_when_full needs pickup_path, which shows what was copied");
        }
        if self.keep_hours == 0 || self.list_interval_ms < 1000 {
            return bad("keep_hours must be above 0 and list_interval_ms at least 1000");
        }
        Ok(Settings {
            root: self.path.clone(),
            site: self.site.clone(),
            max_unpacked_bytes: self.max_unpacked_bytes,
            keep: Duration::from_hours(self.keep_hours.into()),
            max_kept_bytes: self.max_kept_bytes,
            drop_sent_when_full: self.drop_sent_when_full,
        })
    }
}

/// Signed files in: every record that sites have sent, checked against each
/// site's public key.
///
/// ```yaml
/// transport:
///   input:
///     type: signed-files
///     signed_files:
///       listen:
///         path: /srv/incoming
///         state_path: /var/lib/reader/signed-files
///         sites:
///           north-1: /etc/reader/north-1.pub
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "config-schema", derive(schemars::JsonSchema))]
#[serde(default)]
#[non_exhaustive]
pub struct SignedFilesListenConfig {
    /// The folder files arrive in. Nothing is written there, and files go from it
    /// only with `delete_finished`. Required.
    pub path: PathBuf,
    /// A directory of the reader's own, on a volume that outlives the pod. It
    /// holds what has been read, and a copy of each file being read. Required.
    pub state_path: PathBuf,
    /// The file with each site's ML-DSA-87 public keys in PEM, more than one
    /// while a key is replaced. Read once, at the start. A site that isn't here
    /// is ignored. Required.
    pub sites: BTreeMap<String, PathBuf>,
    /// Milliseconds between looks at the folder. Default 1000.
    pub scan_interval_ms: u64,
    /// How long after this side first hears of a file it is missing, in ms.
    /// Default 3600000.
    pub settle_ms: u64,
    /// How old a site's newest list can be before the site is reported quiet, in
    /// ms. Default 7200000, two of a sender's lists.
    pub quiet_ms: u64,
    /// Files read at once. A site takes half at most, rounded up, and past its
    /// first file it leaves a place for each site that has none and one spare.
    /// More places than sites gives each one, whatever holds the others up.
    /// Default 4.
    pub max_open_files: usize,
    /// The largest record read, as a line of its file. A file with a larger one
    /// is reported `invalid`. Default 16777216.
    pub max_record_bytes: usize,
    /// Delete a file from `path` once every record in it is released. Only one reader
    /// may use a folder with this on, since another would miss the files. Default false.
    pub delete_finished: bool,
    /// How long `recv` waits for a first record, in ms. Default 100.
    pub recv_timeout_ms: u64,
    /// Inbound record filters, applied on `recv`.
    pub filters_in: Vec<FilterRule>,
}

impl Default for SignedFilesListenConfig {
    fn default() -> Self {
        Self {
            path: PathBuf::new(),
            state_path: PathBuf::new(),
            sites: BTreeMap::new(),
            scan_interval_ms: 1000,
            settle_ms: 3_600_000,
            quiet_ms: 7_200_000,
            max_open_files: 4,
            max_record_bytes: MAX_RECORD_BYTES,
            delete_finished: false,
            recv_timeout_ms: 100,
            filters_in: Vec::new(),
        }
    }
}

impl FromCascade for SignedFilesListenConfig {}

impl SignedFilesListenConfig {
    /// Load from the config cascade under `transport.signed_files.listen`, or
    /// the defaults when it is absent.
    ///
    /// # Errors
    ///
    /// `TransportError::Config` when the section is present but does not parse.
    pub fn from_cascade() -> TransportResult<Self> {
        <Self as FromCascade>::from_cascade_key("transport.signed_files.listen")
    }

    /// What a reader needs, checked.
    pub(super) fn settings(&self) -> TransportResult<reader::Settings> {
        let bad = |why: &str| {
            let why = format!("signed_files.listen.{why}");
            Err(TransportError::Config(why))
        };
        if self.path.as_os_str().is_empty() || self.state_path.as_os_str().is_empty() {
            return bad("path and state_path are required");
        }
        if self.path == self.state_path {
            return bad("state_path must be another directory than path");
        }
        if self.sites.is_empty() {
            return bad("sites is required");
        }
        if let Some(site) = self.sites.keys().find(|site| !is_site(site)) {
            return bad(&format!(
                "sites: `{site}` must be 1 to 64 of a-z, 0-9 and -"
            ));
        }
        if self.scan_interval_ms == 0 || self.settle_ms == 0 || self.quiet_ms == 0 {
            return bad("scan_interval_ms, settle_ms and quiet_ms must be above 0");
        }
        if !(1..=1024).contains(&self.max_open_files) {
            return bad("max_open_files must be 1 to 1024");
        }
        if !(1024..=1 << 30).contains(&self.max_record_bytes) {
            return bad("max_record_bytes must be 1024 to 1073741824");
        }
        Ok(reader::Settings {
            folder: self.path.clone(),
            state_path: self.state_path.clone(),
            settle: Duration::from_millis(self.settle_ms),
            quiet: Duration::from_millis(self.quiet_ms),
            max_open_files: self.max_open_files,
            max_record_bytes: self.max_record_bytes,
            delete_finished: self.delete_finished,
        })
    }
}
