# Spool Durability

How a [spool](spool.md) survives a kill, a power loss, a damaged file and a full disk, and how its format upgrades. A [tiered sink](tiered-sink.md) shares the locks, quarantine, sync and full-disk handling below.

---

## Durability and recovery

- A successful `push().await` has written the record with one write, so it survives the process being killed (`crates/scalo/tests/spool_crash.rs` kills a writer with SIGKILL and reads every acknowledged record back). The receiver reads only records the sender has finished writing.
- A write that fails part way, on a full disk or an I/O error, is cut back to the last whole record before the error returns. A record a kill left torn at the end of the newest segment is cut off when the spool next opens, and a segment a kill left closed by its end marker is followed by a new one, so no record is ever written behind a torn one or a marker.
- The timed sync runs every `sync_interval_ms` (500 ms, 0 turns it off): it flushes the open segment, the directory when a segment was created since the last sync, and saves the read position. A sync with nothing written since the last flushes nothing, which spares a laptop's battery and an SSD's writes. `sync().await` syncs at once, and `sync_on_push: true` on every push, at the cost of one disk sync each. `close().await` runs a last sync whatever `sync_interval_ms` is.
- While syncs run and succeed, a power loss or a node crash loses at most about one interval of pushed records. With `sync_interval_ms: 0` nothing syncs unless the caller does, and after a failed sync (next bullet) the loss can reach back past that interval. A process kill loses none.
- A flush that fails is not tried again on the same data: Linux can report a second `fsync` clean after the first lost the pages. The sync reports the failure, every later sync reports it again until something is written, and the next write starts a new segment.

---

## Flushing and restart

How each platform flushes, and where reading resumes after a restart:

- Linux flushes segments with `fdatasync` and the directory with `fsync`. macOS's `sync_data` is `F_FULLFSYNC`. Windows flushes a segment with `FlushFileBuffers`, and the directory by `FlushFileBuffers` on a handle opened with backup semantics. Whether that directory flush keeps a new segment's entry through a power cut on Windows is not yet tested.
- On restart, reading resumes from the saved position. Records committed since it was saved come again: up to 250, or 350 ms of them.
- The position is saved through a temporary file and a rename, so a kill leaves the old position or the new one. A power loss can still leave it naming a segment that is gone or an offset past the end of one. `Spool::open` and `TieredSink::new` detect either and replay from the first segment, with a warn, so records consumed from it before the crash come again. The queue is not quarantined.
- `clear()` reads and commits every record in bounded batches.

---

## Locks after a hard kill

The sending and receiving halves each hold an operating-system lock on a file in the queue directory, `send.lock` and `recv.lock` (`flock` on Linux and macOS, `LockFileEx` on Windows). The OS drops a lock with the process that held it, so a kill -9 leaves no lock behind and a restart opens the queue at once. The files stay and are reused. On Linux and macOS the open queue locks its directory too, so deleting the lock files lets no second open in. Lock that directory with nothing else, such as a `flock` wrapper round the service, or every open fails as held. A filesystem that can't lock a directory logs a warning, and there the lock files must stay. They must stay on a network filesystem too, where the directory lock may hold on one host alone and logs nothing.

A queue another open holds, in this process or another, is refused with `SpoolError::Locked` / `TieredSinkError::SpoolLocked`, and is never quarantined. Each carries the path and the pid the lock file names, `None` where the file can't be read (Windows locks reads too). A caller that waits out an old owner, as on a reload, matches the variant and retries.

Two sinks or spools on one path in one process, or two processes sharing one volume, therefore fail at start instead of writing one queue twice. Give each its own path. A lock on a network filesystem holds only as far as that filesystem's locking does, so two pods sharing a `ReadWriteMany` volume must not share a spool path.

---

## Quarantine and damaged records

When a queue won't open, `on_corruption` decides (default `quarantine`). That's a `version/contents` whose text isn't a version, a `.q` file whose name isn't a segment number, or a newest segment the disk can't read:

- `quarantine` moves the queue's files into a new `corrupt-YYYYMMDD-HHMMSS-<nanos>-<n>/` subdirectory of the spool path and opens a fresh queue in place. The path itself is never renamed, so this works when the path is a mount point (an `emptyDir` or PVC mounted exactly at `spool_path`). Counted in `spool_quarantined_total{trigger="open_failed|damaged_header"}`, one warn with the path.
- `fail` returns the error.
- `hold` returns the error too, and keeps a record that can't be read at the front ([spool-hold.md](spool-hold.md)). It's for a `Spool` alone.

A record's 4-byte header carries parity bits. One that fails them is damaged, and no record after it can be found, so a read that meets it quarantines the queue under `quarantine` and `fail`, counted as `trigger="damaged_header"`. So does a length in the open segment that runs past the last record pushed, or an end marker before it.

A damaged header in the newest segment is met at open, where the sender looks for its end. The records before it stay. The segment from that header on is copied into a new `corrupt-*` subdirectory, synced, then cut off, counted as `trigger="damaged_header"` with one warn. The records after it are kept there for inspection, not replayed. Damage before the saved read position cuts nothing off. The position is saved every 250 records or 350 ms and at a clean stop, so after a crash the last few records read can still lie past it.

Under `quarantine` and `fail` a record that fails its CRC is dropped, counted in `spool_damaged_entries_total{store}` with one warn, and the read goes on. Under `on_corruption: fail` that pop also returns `SpoolError::Corrupted` once. At open, a newest segment's last record that fails is a torn write, cut off and counted in `spool_torn_entries_cut_total`. Under `hold` it's copied first and counted in `spool_quarantined_total` instead ([At open](spool-hold.md#at-open)).

The open returns a permission, full-disk, read-only, quota, out-of-memory or too-many-open-files error under every policy, because moving the queue aside would orphan records that are still readable. The exception is `hold` with no room to copy a damaged tail ([At open](spool-hold.md#at-open)).

The open also returns the error of an older segment it can't read. `hold` leaves that segment out of the count instead, unless the error is one of those above. Restore the disk, or move that `.q` file out of the spool path and lose its records. The read logs the gap and goes on from the next segment. Where the volume was remounted under the running process, restart the process as well. Quarantined subdirectories are kept for forensics and are not counted against `max_size_bytes`. Remove them by hand once inspected.

---

## Full disk, disk use and memory

A push the disk has no room for (`StorageFull`, a quota, or a file size limit) is cut back, writes nothing, and returns `Err(SpoolError::DiskFull)`. The caller backs off as it does at `max_size_bytes`. Pushes are then refused without touching the disk until a retry is due, the wait doubling from 100 ms to 5 s, or until a pop deletes a consumed segment. The first push that fits ends the wait. While the disk is full a spool's `spool_disk` health component is Degraded, and a tiered sink's `tiered_sink_drain` is. `spool_disk_full_refused_bytes_total` counts the refused bytes, and `spool_disk_full_wait_milliseconds_total` the time spent waiting.

Room comes back a whole segment at a time, when a pop commits the last record in a segment and its file goes. A caller that waits for room should wait longer than its reader takes to consume one segment, `segment_bytes` at the reader's rate, or it gives up while the next deletion is still coming. The tiered sink's `when_full_wait_ms` is that wait ([tiered-sink-spill.md](tiered-sink-spill.md#when-the-spool-is-full)).

A segment file goes as soon as every record in it is committed. Once the spool is empty, a segment holding a sixteenth of `segment_bytes` or more is closed and deleted, so a drained spool stops holding its disk. Nothing is preallocated. `spool_disk_bytes` reports what the segment files hold.

A push copies nothing: the record goes to the disk from the caller's bytes, or from the compressor's reused buffer. The write side holds no records. A pop reads each record into a buffer kept for the next one, up to `read_buffer_bytes`, and `pop_front_into(&mut buf)` decodes into the caller's buffer, so a loop of pops allocates nothing. With `with_memory_guard(guard)`, each record's decoded length, or its stored length for a 0.7 entry, is reserved before it is read and released once it is handed off. A refused reservation never refuses the pop itself.

---

## Format and upgrades

`version/contents` names the spool format, which follows the layout on disk, never scalo's release. Each format reads the one before it and writes only its own. That is the one place the spool keeps compatibility: an app on the edge updates itself while its sink is down, and must not strand what it spilled.

- 0.8 opens a 0.7 queue as it is. A 0.7 entry has no count bit, so it reads as one record, its decode capped at the 64 MiB a queue entry holds, so nothing a 0.7 build wrote is lost to the upgrade. The open restamps the queue in the 0.8.0 format, synced, before the queue takes an entry in the new format, so a 0.7 build refuses it as a later format rather than misread it.
- An older format opens once it holds no unread record. The open counts them from the saved position by walking the headers every format shares, then deletes the segments and `recv-metadata`, writes the 0.8 stamp and logs it at info.
- An older format still holding records is rejected with `Open` under every policy, naming how many and their bytes, and nothing moves. Drain it with the release that wrote it, or remove the directory, losing them. So is one whose header count stops at a damaged header, one in a later format, and one whose `send.lock` or `recv.lock` still names a 0.6 owner. That last refusal comes before the open takes its locks, so it changes no file.

---

## Metrics

With the `metrics` feature, a spool reports `spool_queue_depth` and `spool_quarantined_total{trigger}`, and with `store="spool"` the series the tiered sink's spill reports under `store="tiered_sink"`: `spool_bytes_in_total`, `spool_bytes_written_total`, `spool_codec_microseconds_total`, `spool_disk_bytes`, `spool_disk_full_refused_bytes_total`, `spool_disk_full_wait_milliseconds_total`, `spool_sync_seconds`, `spool_memory_reserved_bytes`, `spool_position_save_failures_total`, `spool_segment_delete_failures_total`, `spool_segments_lost_total`, `spool_torn_entries_cut_total` and `spool_damaged_entries_total`. [tiered-sink-metrics.md](tiered-sink-metrics.md) describes each.

---

## Related

- [spool.md](spool.md) -- the queue, its layout and its API
- [spool-hold.md](spool-hold.md) -- keep a record that can't be read until the caller sets it aside
- [spool-compression.md](spool-compression.md) -- the codecs
- [tiered-sink-spill.md](tiered-sink-spill.md) -- the same locks, sync and full-disk handling in the tiered sink
- [`../../crates/scalo/src/sub/spool_codec/mod.rs`](../../crates/scalo/src/sub/spool_codec/mod.rs) -- open, quarantine, sync, full disk and metrics, shared with `TieredSink`
