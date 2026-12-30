// Project:   scalo
// File:      crates/scalo/src/sub/spool/mod.rs
// Purpose:   Disk-backed async FIFO queue with optional compression
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Disk-backed async FIFO queue with optional zstd compression.
//!
//! This module provides a persistent queue for spooling data to disk,
//! useful for buffering data when downstream systems are unavailable
//! or for implementing store-and-forward patterns.
//!
//! Built on yaque 0.6.6 (<https://github.com/tokahuke/yaque>), an async,
//! persistent queue with transactional semantics, copied into scalo.
//!
//! ## Features
//!
//! - Persistent storage survives restarts
//! - Transactional writes (crash-safe)
//! - Optional zstd compression for reduced disk usage
//! - Configurable size limits
//! - Async-native API
//!
//! ## Example
//!
//! ```rust,no_run
//! use scalo::spool::{Spool, SpoolConfig};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = SpoolConfig {
//!     path: "/tmp/my-spool".into(),
//!     compress: true,
//!     ..Default::default()
//! };
//!
//! let mut spool = Spool::open(config).await?;
//!
//! // Add items to the queue
//! spool.push(b"first message").await?;
//! spool.push(b"second message").await?;
//!
//! // Process items (FIFO order)
//! while let Some(data) = spool.pop_front().await? {
//!     println!("Processing: {:?}", data);
//! }
//! # Ok(())
//! # }
//! ```

mod config;
mod error;
#[cfg(feature = "transport")]
mod forward;
mod kept;
#[cfg(test)]
pub(crate) use kept::fault;
mod queue;

pub use config::{CorruptionPolicy, SpoolConfig};
pub use error::SpoolError;
#[cfg(feature = "transport")]
#[cfg_attr(docsrs, doc(cfg(all(feature = "spool", feature = "transport"))))]
pub use forward::{
    Gather, StoreForward, StoreForwardConfig, StoreForwardError, StoreForwardStatus,
};
pub use kept::SetAside;
pub use queue::Spool;

/// Result type for spool operations.
pub type Result<T> = std::result::Result<T, SpoolError>;
