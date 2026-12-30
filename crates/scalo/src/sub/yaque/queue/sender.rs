// Copied from yaque 0.6.6, src/queue/sender.rs: https://github.com/tokahuke/yaque
// Copyright 2020 Pedro Bittencourt Arruda. Apache License 2.0, see /NOTICE.
// Modified for scalo.

//! The sending half: appends whole entries to the newest segment.

use std::fs::{File, OpenOptions};
use std::io::{self, IoSlice, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{Options, Scan, scan, segment_filename, segments};
use crate::io::is_full;
use crate::yaque::count;
use crate::yaque::header::{EOF, Header, MAX_LEN};
use crate::yaque::state::{Persistence, QueueState};
use crate::yaque::sync::{FileGuard, Home, Shared};

/// The sending half of a queue.
pub(crate) struct Sender {
    base: PathBuf,
    segment_bytes: u64,
    file: Arc<File>,
    state: QueueState,
    /// A failed write's bytes are still in the segment past `state`.
    torn: bool,
    /// The end marker is written and the next segment isn't open yet, so
    /// nothing more goes in this one.
    ended: bool,
    shared: Arc<Shared>,
    home: Home,
    lock: FileGuard,
}

impl Sender {
    /// Opens the newest segment for appending.
    ///
    /// A torn entry at its end, left by a kill or a full disk, is cut off,
    /// and a segment already closed by its end marker is followed by a new one.
    /// From a damaged header on, the bytes go to `options.damaged_tail` first,
    /// since no entry past it can be found. Damage behind the saved read
    /// position cuts nothing off.
    pub(crate) fn open(
        base: &Path,
        options: Options,
        shared: Arc<Shared>,
        home: Home,
        lock: FileGuard,
    ) -> io::Result<Self> {
        let numbers = segments(base)?;
        let mut disk = 0;
        for &number in &numbers {
            disk += std::fs::metadata(segment_filename(base, number))?.len();
        }
        shared.add_disk(disk);
        let newest = numbers.last().copied().unwrap_or(0);
        let path = segment_filename(base, newest);
        let found = match scan_unread(base, newest, options) {
            Ok(found) => Some(found),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        let (state, file) = match found {
            Some(found) if found.sealed => {
                let state = QueueState {
                    segment: newest,
                    position: found.end,
                }
                .next_segment();
                (state, open_segment(base, state.segment)?)
            }
            found => {
                let end = found.map_or_default(|f| f.end);
                let mut file = open_segment(base, newest)?;
                let mut state = QueueState {
                    segment: newest,
                    position: end,
                };
                if let Some(found) = found.filter(|f| f.len > f.end) {
                    let keep = if found.damaged {
                        options.damaged_tail
                    } else {
                        options.failed_tail
                    };
                    let kept = keep.map(|keep| keep(&path, end));
                    if let Some(Err(e)) = &kept
                        && options.strict.is_some()
                        && is_full(e)
                    {
                        // Nothing is cut that isn't kept, and a read meets the
                        // damage in what is now a closed segment.
                        tracing::warn!(
                            segment = %path.display(),
                            offset = end,
                            error = %e,
                            "no room to copy the damaged end of the newest spool segment; left it there"
                        );
                        state = state.next_segment();
                        file = open_segment(base, state.segment)?;
                    } else if let Some(kept) = kept {
                        kept?;
                        file.set_len(end)?;
                        shared.remove_disk(found.len - end);
                    } else {
                        count("spool_torn_entries_cut_total", options.store);
                        tracing::warn!(
                            segment = %path.display(),
                            torn_bytes = found.len - found.end,
                            "cutting a torn entry off the end of the spool"
                        );
                        file.set_len(end)?;
                        shared.remove_disk(found.len - end);
                    }
                }
                (state, file)
            }
        };
        (&file).seek(SeekFrom::Start(state.position))?;
        let file = Arc::new(file);
        shared.set_open(state.segment, Arc::clone(&file));
        shared.publish(state.segment, state.position);
        Ok(Self {
            base: base.to_path_buf(),
            segment_bytes: options.segment_bytes.max(1),
            file,
            state,
            torn: false,
            ended: false,
            shared,
            home,
            lock,
        })
    }

    /// Appends one entry made of `prefix` then `body`, with one write, and
    /// publishes it to the receiver once it is whole.
    ///
    /// A write that fails is cut back off the segment, so the receiver never
    /// meets a torn entry, and the error is returned.
    ///
    /// # Errors
    ///
    /// `InvalidInput` for an entry longer than 64 MiB less one byte, or the
    /// error of the write or of starting the next segment.
    pub(crate) fn send(&mut self, prefix: &[u8], body: &[u8]) -> io::Result<()> {
        let len = prefix.len() + body.len();
        let header = Header::for_len(len).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("an entry of {len} bytes is longer than the {MAX_LEN} a spool entry holds"),
            )
        })?;
        if self.torn {
            self.cut_back()?;
        }
        if self.ended || self.state.position >= self.segment_bytes || self.shared.roll_requested() {
            self.roll()?;
        }
        self.append(&mut [
            IoSlice::new(&header.encode()),
            IoSlice::new(prefix),
            IoSlice::new(body),
        ])?;
        let written = 4 + len as u64;
        self.state.position += written;
        self.shared.add_disk(written);
        self.shared.publish(self.state.segment, self.state.position);
        Ok(())
    }

    /// What this queue's halves share, for a sync on another thread.
    pub(crate) fn shared(&self) -> Arc<Shared> {
        Arc::clone(&self.shared)
    }

    /// Whether the next send starts a segment, creating a file.
    #[cfg(feature = "tiered-sink")]
    pub(crate) fn rolls_next(&self) -> bool {
        self.torn
            || self.ended
            || self.state.position >= self.segment_bytes
            || self.shared.roll_requested()
    }

    /// The end of the last whole entry written.
    #[cfg(feature = "tiered-sink")]
    pub(crate) fn position(&self) -> QueueState {
        self.state
    }

    /// Bytes the queue's segment files hold.
    pub(crate) fn disk_bytes(&self) -> u64 {
        self.shared.disk_bytes()
    }

    /// Bytes of segment files the queue has deleted since it opened.
    pub(crate) fn freed(&self) -> u64 {
        self.shared.freed()
    }

    /// Ends the open segment when the receiver has read to its end and it
    /// holds a sixteenth of a segment or more, so the receiver can delete it
    /// and the queue stops holding the disk. `Ok(true)` when it did.
    ///
    /// # Errors
    ///
    /// The error of writing the end marker or starting the next segment.
    pub(crate) fn release_drained(&mut self, read_to: QueueState) -> io::Result<bool> {
        if read_to != self.state || self.state.position < self.segment_bytes / 16 {
            return Ok(false);
        }
        self.roll()?;
        Ok(true)
    }

    /// Ends this segment with its marker and starts the next.
    ///
    /// A start that fails is tried again before the next write, because no
    /// receiver reads past the marker. It fails while the directory isn't the
    /// queue's own: an unmounted volume leaves its mount point there, and a
    /// segment written into that is hidden once the volume is back.
    pub(crate) fn roll(&mut self) -> io::Result<()> {
        // First, so the marker can't go over another owner's entry.
        self.check_home()?;
        if self.torn {
            self.cut_back()?;
        }
        if !self.ended {
            self.append(&mut [IoSlice::new(&EOF)])?;
            self.ended = true;
            self.state.position += 4;
            self.shared.add_disk(4);
            // A drained segment then goes though the next can't be opened, as on
            // a disk with no room for another file.
            self.shared.publish(self.state.segment, self.state.position);
        }
        let next = self.state.next_segment();
        let file = Arc::new(open_segment(&self.base, next.segment)?);
        // The volume can go between the check and the open.
        self.check_home()?;
        self.shared.set_open(next.segment, Arc::clone(&file));
        self.file = file;
        self.state = next;
        self.ended = false;
        self.shared.rolled();
        self.shared.publish(next.segment, 0);
        Ok(())
    }

    /// An error unless the queue's own directory is at its path and no other
    /// open has locked it since.
    fn check_home(&self) -> io::Result<()> {
        let fault = if !self.home.in_place()? {
            "the spool's directory was replaced or its volume is gone"
        } else if self.lock.is_replaced()? {
            "another open has taken over the spool"
        } else {
            return Ok(());
        };
        Err(io::Error::other(format!(
            "{fault}: {}",
            self.base.display()
        )))
    }

    /// Writes `slices` in full at the end of the segment, or cuts the segment
    /// back to its last whole entry and returns the error.
    fn append(&mut self, slices: &mut [IoSlice<'_>]) -> io::Result<()> {
        let mut rest = slices;
        IoSlice::advance_slices(&mut rest, 0);
        while !rest.is_empty() {
            match (&*self.file).write_vectored(rest) {
                Ok(0) => return Err(self.failed(io::ErrorKind::WriteZero.into())),
                Ok(written) => IoSlice::advance_slices(&mut rest, written),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(self.failed(e)),
            }
        }
        Ok(())
    }

    /// Cuts a failed write off the segment. A cut that fails too is retried
    /// before the next write, so nothing is ever written after a torn entry.
    #[cold]
    fn failed(&mut self, error: io::Error) -> io::Error {
        self.torn = true;
        if let Err(cut) = self.cut_back() {
            tracing::warn!(error = %cut, "cannot cut a failed spool write back; retrying on the next write");
        }
        error
    }

    fn cut_back(&mut self) -> io::Result<()> {
        self.file.set_len(self.state.position)?;
        (&*self.file).seek(SeekFrom::Start(self.state.position))?;
        self.torn = false;
        Ok(())
    }
}

/// Walks the newest segment from the saved read position, because a damaged
/// header the reader is past can name a length that ends inside a later entry.
fn scan_unread(base: &Path, newest: u64, options: Options) -> io::Result<Scan> {
    let path = segment_filename(base, newest);
    let scan_from = |from| scan(&path, from, options.whole, None, options.shortest());
    let len = std::fs::metadata(&path)?.len();
    let saved = Persistence::open(base)?.1;
    let Some(saved) = saved.filter(|s| s.segment == newest && s.position <= len) else {
        return scan_from(0);
    };
    if saved.position == len {
        // From the end of the file an end marker before it isn't seen.
        let found = scan_from(0)?;
        if found.sealed {
            return Ok(found);
        }
    }
    scan_from(saved.position)
}

/// Opens segment `number` for writing, creating it, without truncating it.
/// Not append mode, which Windows opens without the rights to cut or sync. On
/// unix the owner alone reads a new one, whatever the directory allows.
fn open_segment(base: &Path, number: u64) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(segment_filename(base, number))
}

#[cfg(test)]
mod tests {
    use super::super::channel;
    use super::super::tests::options;
    use super::*;
    use crate::yaque::test_queue_dir;

    /// Bytes of a failed write that couldn't be cut back go before the end
    /// marker is written.
    #[test]
    fn torn_bytes_are_cut_before_the_end_marker() {
        let (_dir, path) = test_queue_dir();
        let (mut sender, mut receiver) = channel(&path, options(64)).unwrap();
        sender.send(b"", b"whole").unwrap();
        assert_eq!(receiver.read(1, u64::MAX, None).unwrap().entries, 1);
        receiver.commit(1, None);
        (&*sender.file).write_all(&[1, 2, 3]).unwrap();
        sender.torn = true;
        assert!(sender.release_drained(receiver.position()).unwrap());
        let ended = std::fs::read(segment_filename(&path, 0)).unwrap();
        assert_eq!(ended[4..], [&b"whole"[..], &EOF].concat());
        sender.send(b"", b"later").unwrap();
        assert_eq!(receiver.read(1, u64::MAX, None).unwrap().entries, 1);
        assert_eq!(receiver.taken()[0], b"later");
    }
}
