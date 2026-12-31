// Project:   scalo
// File:      crates/scalo/src/sub/transport/signed_files/mod.rs
// Purpose:   Records as signed files, for a link that only takes files
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Records as numbered, signed files, for a link that only takes files one way:
//! a data diode, removable media, a copy job.

mod clear;
#[cfg(test)]
mod clear_tests;
mod config;
mod format;
#[cfg(fuzzing)]
mod fuzzing;
mod keys;
mod ledger;
mod outbox;
mod pickup;
#[cfg(test)]
mod read_tests;
mod reader;
mod receive;
mod send;
#[cfg(test)]
mod tests;

pub use config::{SignedFilesConfig, SignedFilesListenConfig};
pub use reader::{SITE_HEADER, SignedFileGap, SignedFileSite, SignedFileState};
#[cfg(feature = "config")]
pub(crate) use receive::check_acknowledgements;
pub use receive::{SignedFileReceiver, SignedFileToken};
pub use send::SignedFileSender;
#[cfg(all(test, feature = "transport-all"))]
pub(crate) use tests::sender_section;

#[cfg(fuzzing)]
#[doc(hidden)]
pub use fuzzing::read_signed_files;
