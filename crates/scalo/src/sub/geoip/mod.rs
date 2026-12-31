// Project:   scalo
// File:      crates/scalo/src/sub/geoip/mod.rs
// Purpose:   GeoIP lookups over an MMDB database, with a bounded cache
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A lookup reader over the MMDB databases [`crate::geoip_download`] puts on
//! disk, with a cache of recent answers that never holds more than a set
//! number of addresses.
//!
//! [`GeoIpReader`] is typed by the record you decode, so a service that wants
//! the city fields and one that wants the ASN fields each define a struct and
//! read the same file:
//!
//! ```no_run
//! use scalo::geoip::GeoIpReader;
//!
//! #[derive(serde::Deserialize)]
//! struct Place {
//!     country: Option<String>,
//! }
//!
//! let reader = GeoIpReader::<Place>::open("/var/lib/geoip/city.mmdb", 4096)?;
//! let place = reader.lookup("203.0.113.9".parse()?)?;
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```
//!
//! Both open paths run the structural check [`crate::geoip_download`] runs on
//! a download (the metadata walk is depth-bounded and pointer-deduplicated)
//! before the database decoder sees the file.

use std::fmt;
use std::fs;
use std::io;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use lru::LruCache;
use parking_lot::Mutex;
use serde::de::DeserializeOwned;

use crate::mmdb::{self, MmdbError};

/// Why a database would not open or a lookup failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum GeoIpError {
    /// The file does not read as an MMDB database.
    #[error("not an MMDB database: {reason}")]
    NotMmdb {
        /// The first structural fault found.
        reason: &'static str,
    },
    /// The file could not be read.
    #[error("cannot read the database: {0}")]
    Io(#[from] io::Error),
    /// The decoder refused the database or a record, which is corrupt, or does
    /// not match the type asked for, or the address is IPv6 and the database
    /// holds IPv4 only.
    #[error("{0}")]
    Database(String),
}

impl From<MmdbError> for GeoIpError {
    fn from(error: MmdbError) -> Self {
        match error {
            MmdbError::NotMmdb { reason } => Self::NotMmdb { reason },
            MmdbError::Io(error) => Self::Io(error),
        }
    }
}

fn database(error: &maxminddb::MaxMindDbError) -> GeoIpError {
    GeoIpError::Database(error.to_string())
}

/// The bytes of the database, read into memory or mapped.
enum Source {
    Heap(Vec<u8>),
    Mapped(memmap2::Mmap),
}

impl AsRef<[u8]> for Source {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Heap(bytes) => bytes,
            Self::Mapped(map) => map,
        }
    }
}

/// Lookups over one MMDB database, decoding each record as a `T`, with a cache
/// of the last answers.
///
/// The cache keys on the address, holds the answers for addresses with no
/// record as well, and is a least-recently-used cache, so its size is the
/// `cache_entries` given at open. Errors are not cached.
pub struct GeoIpReader<T> {
    reader: maxminddb::Reader<Source>,
    cache: Option<Mutex<LruCache<IpAddr, Option<Arc<T>>>>>,
}

impl<T: DeserializeOwned> GeoIpReader<T> {
    /// Reads the database at `path` into memory, caching up to `cache_entries`
    /// addresses. `0` caches none.
    ///
    /// The file may be replaced or removed once this returns.
    ///
    /// # Errors
    ///
    /// A file that is not an MMDB database, one the decoder refuses, or one
    /// that cannot be read.
    pub fn open(path: impl AsRef<Path>, cache_entries: usize) -> Result<Self, GeoIpError> {
        let path = path.as_ref();
        mmdb::verify(path)?;
        Self::with_source(Source::Heap(fs::read(path)?), cache_entries)
    }

    /// Maps the database at `path` into memory, caching up to `cache_entries`
    /// addresses. `0` caches none. A mapped database costs no heap and shares
    /// its pages with every process that maps the same file.
    ///
    /// # Safety
    ///
    /// No process may modify or truncate the file while the reader exists, or
    /// a lookup can read past the end of the mapping. Replacing the file by
    /// renaming a new one over it, as [`crate::geoip_download`] does, is safe,
    /// because the reader keeps the old file.
    ///
    /// # Errors
    ///
    /// As [`open`](Self::open), and a mapping the OS refuses.
    #[allow(unsafe_code, reason = "a memory map has a contract the caller keeps")]
    pub unsafe fn open_mmap(
        path: impl AsRef<Path>,
        cache_entries: usize,
    ) -> Result<Self, GeoIpError> {
        let path = path.as_ref();
        mmdb::verify(path)?;
        let file = fs::File::open(path)?;
        // SAFETY: the caller keeps the contract above.
        let map = unsafe { memmap2::Mmap::map(&file) }?;
        Self::with_source(Source::Mapped(map), cache_entries)
    }

    fn with_source(source: Source, cache_entries: usize) -> Result<Self, GeoIpError> {
        Ok(Self {
            reader: maxminddb::Reader::from_source(source).map_err(|e| database(&e))?,
            cache: NonZeroUsize::new(cache_entries).map(|n| Mutex::new(LruCache::new(n))),
        })
    }

    /// The record for `ip`, or `None` when the database has none.
    ///
    /// A cached answer is shared, so equal lookups give the same `Arc`.
    ///
    /// # Errors
    ///
    /// A corrupt record, one that does not decode as a `T`, or an IPv6 address
    /// against an IPv4 database.
    pub fn lookup(&self, ip: IpAddr) -> Result<Option<Arc<T>>, GeoIpError> {
        if let Some(cache) = &self.cache
            && let Some(known) = cache.lock().get(&ip)
        {
            return Ok(known.clone());
        }
        let found = self
            .reader
            .lookup(ip)
            .and_then(|result| result.decode::<T>())
            .map_err(|e| database(&e))?
            .map(Arc::new);
        if let Some(cache) = &self.cache {
            cache.lock().put(ip, found.clone());
        }
        Ok(found)
    }

    /// The addresses the cache holds now.
    #[must_use]
    pub fn cached(&self) -> usize {
        self.cache.as_ref().map_or(0, |cache| cache.lock().len())
    }
}

impl<T> fmt::Debug for GeoIpReader<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GeoIpReader")
            .field("cache", &self.cache.is_some())
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use std::net::Ipv4Addr;

    use serde::Deserialize;

    use super::*;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Place {
        country: String,
    }

    /// A database file in a fresh directory, from `bytes`.
    fn on_disk(bytes: &[u8]) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.mmdb");
        fs::write(&path, bytes).unwrap();
        (dir, path)
    }

    fn ip(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(a, b, c, d))
    }

    /// Heap and mapped readers answer alike: a record for a 0 first bit, none
    /// for a 1, and an error for IPv6 on an IPv4 database.
    #[test]
    #[allow(
        unsafe_code,
        reason = "the test maps a file it wrote and never touches again"
    )]
    fn lookups_find_a_record_or_none() {
        let (_dir, path) = on_disk(&crate::mmdb::lookup_sample());
        let heap = GeoIpReader::<Place>::open(&path, 8).unwrap();
        // SAFETY: the test file is written once and not touched again.
        let mapped = unsafe { GeoIpReader::<Place>::open_mmap(&path, 8) }.unwrap();
        for (name, reader) in [("heap", heap), ("mapped", mapped)] {
            let found = reader.lookup(ip(10, 0, 0, 1)).unwrap();
            assert_eq!(
                found.as_deref(),
                Some(&Place {
                    country: "AU".to_string()
                }),
                "{name}"
            );
            assert!(reader.lookup(ip(200, 0, 0, 1)).unwrap().is_none(), "{name}");
            assert!(reader.lookup("::1".parse().unwrap()).is_err(), "{name}");
        }
    }

    /// The cache returns the same answer, holds none-answers, never exceeds
    /// its size, evicts the least recently used, and is off at 0.
    #[test]
    fn the_cache_is_bounded_and_least_recently_used() {
        let (_dir, path) = on_disk(&crate::mmdb::lookup_sample());
        let reader = GeoIpReader::<Place>::open(&path, 2).unwrap();
        let (a, b, c) = (ip(1, 0, 0, 1), ip(2, 0, 0, 1), ip(3, 0, 0, 1));

        let first = reader.lookup(a).unwrap().unwrap();
        assert!(Arc::ptr_eq(&first, &reader.lookup(a).unwrap().unwrap()));
        let second = reader.lookup(b).unwrap().unwrap();
        reader.lookup(a).unwrap();
        reader.lookup(c).unwrap();
        assert_eq!(reader.cached(), 2, "a third address evicts one");
        assert!(
            Arc::ptr_eq(&first, &reader.lookup(a).unwrap().unwrap()),
            "a was used last, so it stayed"
        );
        let again = reader.lookup(b).unwrap().unwrap();
        assert!(
            !Arc::ptr_eq(&second, &again) && reader.cached() == 2,
            "b was evicted and decoded again"
        );

        assert!(reader.lookup(ip(200, 0, 0, 1)).unwrap().is_none());
        assert_eq!(reader.cached(), 2);
        assert!(
            !Arc::ptr_eq(&first, &reader.lookup(a).unwrap().unwrap()),
            "a none-answer takes an entry too, here a's"
        );

        let uncached = GeoIpReader::<Place>::open(&path, 0).unwrap();
        uncached.lookup(a).unwrap();
        assert_eq!(uncached.cached(), 0);
    }

    /// Hostile files never panic. Bytes that are no database, and every cut of
    /// a database, are refused at open. Every flipped byte of a database opens
    /// or is refused, and a lookup on it answers or errs. A record pointer
    /// that leaves the data section opens and errs on lookup.
    #[test]
    fn hostile_files_are_refused_or_answered_without_a_panic() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("hostile.mmdb");
        let good = crate::mmdb::lookup_sample();
        let open = |bytes: &[u8]| {
            fs::write(&path, bytes).unwrap();
            GeoIpReader::<Place>::open(&path, 4)
        };

        let junk = [
            ("empty", Vec::new()),
            ("junk", vec![0xa5; 4096]),
            (
                "an error page",
                b"<html><body>429 Too Many Requests</body></html>".to_vec(),
            ),
            (
                "another database's tail",
                crate::mmdb::sample()[..40].to_vec(),
            ),
        ];
        for (name, bytes) in junk {
            assert!(open(&bytes).is_err(), "{name}");
        }
        for cut in 0..good.len() {
            assert!(open(&good[..cut]).is_err(), "cut at {cut}");
        }
        for at in 0..good.len() {
            let mut flipped = good.clone();
            flipped[at] ^= 0xff;
            if let Ok(reader) = open(&flipped) {
                let _ = reader.lookup(ip(10, 0, 0, 1));
                let _ = reader.lookup(ip(200, 0, 0, 1));
            }
        }

        let mut wild = good.clone();
        wild[..6].fill(0xff);
        let reader = open(&wild).unwrap();
        assert!(reader.lookup(ip(10, 0, 0, 1)).is_err());
        assert!(reader.lookup(ip(200, 0, 0, 1)).is_err());
    }

    /// A file that is no database names that.
    #[test]
    fn a_file_that_is_no_database_says_so() {
        let (_dir, path) = on_disk(b"not a database");
        let error = GeoIpReader::<Place>::open(&path, 0).unwrap_err();
        assert!(matches!(error, GeoIpError::NotMmdb { .. }), "{error:?}");
        let missing = GeoIpReader::<Place>::open(path.with_extension("none"), 0).unwrap_err();
        assert!(matches!(missing, GeoIpError::Io(_)), "{missing:?}");
    }
}
