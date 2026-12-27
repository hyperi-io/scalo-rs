# Tiered Sink Spill

How a [tiered sink](tiered-sink.md) sizes its spill, what `when_full` does with a full spool, how it locks and syncs the files, batches records into entries and reports durable acknowledgements.

---

## Spool sizing and disk awareness

A background disk poller, a `PeriodicWorker`, watches the spool filesystem when `disk_aware` is configured. If usage crosses the threshold the `disk_available` flag flips and new spool writes return `DiskUnavailable` instead of filling the disk. It reads `statvfs` on Linux and macOS, and `GetDiskFreeSpaceExW` on Windows ([../platforms.md](../platforms.md)).

- `max_spool_items` -- record limit for the spool.
- `max_spool_bytes` -- most bytes the spool's files take on disk. Each spilled entry counts as stored: its compressed body, prefix and 4-byte header. The records a segment has delivered stay on disk until the whole segment goes, so one segment's worth of the cap is held back for them, and `segment_bytes` is lowered to a quarter of the cap when it is larger. The files then stay within the cap, give or take one record.
- `disk_aware: { max_usage_percent, poll_interval_secs }` -- the background poller. Once filesystem use crosses the threshold, `disk_available` flips false and spool writes return `DiskUnavailable`. A `poll_interval_secs` of 0 reads as 1.

On a Kubernetes emptyDir `statvfs` reads the node's disk, not the volume's `sizeLimit`, so a spool past the limit gets the pod evicted and the spool lost. The scalo-service chart sets `SCALO_WRITABLE_PATH_LIMITS` to each emptyDir writable path with a `sizeLimit`. With `max_spool_bytes` unset, `TieredSink::new` caps a spool on such a path at nine tenths of its limit. On Kubernetes, `disk_aware` with no cap at all is refused with `SpoolOpen`.

---

## When the spool is full

A spill reserves its item slot and bytes before it writes, and gives them back if the write fails or the `send` future is dropped, so a cancelled spill leaves nothing counted. A spill past `max_spool_items` or `max_spool_bytes` applies `when_full`:

| `when_full` | `send` returns |
| --- | --- |
| `block` (default) | `Ok` once room frees, else `Err(SpoolFull)`. Never drops |
| `drop_newest` | `Ok`. The record is dropped and counted |
| `dlq` | `Ok` once the DLQ confirms the record |

`block` waits up to `when_full_wait_ms` (1000 ms) for the drain to free room, then returns `Err(TieredSinkError::SpoolFull)`. `drop_newest` counts the record in `tiered_sink_dropped_total{policy="drop_newest"}`. `dlq` needs the DLQ set with `with_dlq` and counts in `tiered_sink_overflow_total{policy="dlq"}`. With no DLQ, no confirmation within `send_timeout_ms`, or a record a DLQ backend would cut or every one would refuse, it behaves as `block`.

A blocked `send` waits outside the `StrictFifo` gate and retries the whole send each time a drain pass delivers, dead-letters or drops records, so the caller is held to the drain's pace. `when_full_wait_ms: 0` returns `SpoolFull` at once.

Room under `max_spool_items` and `max_spool_bytes` comes back as each drain pass commits. Disk space comes back a whole segment at a time: a delivered record stays on disk until every record in its segment is delivered and the segment file goes. Where a full disk is the limit, set `when_full_wait_ms` above the time the drain takes to deliver one segment, `segment_bytes` at the sink's throughput plus `drain_interval_ms`. Below that, a blocked `send` returns `SpoolFull` while the drain is still working through the segment that would free the room. Smaller segments free room sooner.

On `send` and `send_batch`, a disk that fills before either cap (`StorageFull`, a quota, or a file size limit) applies `when_full` too: the spill is cut back, nothing is written, and spills are refused without touching the disk until a retry is due, the wait doubling from 100 ms to 5 s. A spill is tried again at once when the drain deletes a delivered segment, and a blocked `send` woken by that pass tries again. The first spill that fits ends the wait. On `send_acked` and `send_batch_acked` a full disk reports the piece `Errored` and returns `Err(SpoolFull)` at once, with no `when_full` and no wait.

On macOS, APFS can refuse a write with about 1 MB still free and then reclaim space itself, so a blocked `send` can succeed before the drain frees anything. Readiness is Degraded while the disk is full, `spool_disk_full_refused_bytes_total{store="tiered_sink"}` counts the refused bytes and `spool_disk_full_wait_milliseconds_total` the wait.

Crossing the `disk_aware` threshold returns `Err(TieredSinkError::DiskUnavailable)` whatever `when_full` says. The caller decides what to do with either error -- the typical pattern is to route the record to the DLQ.

---

## Locks and durability

The spill's two halves hold OS locks on their lock files, so a killed process holds nothing and `TieredSink::new` opens its spill at once, and a `spool_path` another live sink holds is refused with `SpoolLocked`: each sink needs a path of its own. A spill cache that will not open is quarantined into a `corrupt-*` subdirectory of `spool_path`, never by renaming the path.

One written in the previous spool format opens and drains as it is. An older one is cleared and stamped once drained, and refused with `SpoolOpen` while it holds records, with nothing moved ([spool-durability.md](spool-durability.md#format-and-upgrades)). A receive position a power loss left unusable is not that case: the sink replays from the first segment instead, so some consumed records come again.

A spill survives the process being killed once `send` returns. It survives a power loss or a node crash once a sync has run. The timed sync runs every `sync_interval_ms` (500 ms, 0 turns it off) on tokio's blocking pool: it flushes the open segment, the directory only when a segment was created since the last sync, and saves the read position. So while syncs run and succeed, a power loss loses at most about one interval of spilled records, and a process kill loses none. With `sync_interval_ms: 0` and `sync_on_spill: false` nothing syncs unless the caller runs `sync()`. `shutdown()` runs a last sync only while the timed sync is on, so with `sync_interval_ms: 0` call `sync().await` before it.

`TieredSink::sync().await` syncs at once, so a caller that accepts records in batches can sync once per batch, and `sync_on_spill: true` syncs inside every spilling `send`, at a disk sync per spilled record on the path that runs when the sink is down. The first sync also flushes every directory up to the root, since opening creates any that are missing. Windows flushes a directory through `FlushFileBuffers` on a handle opened with backup semantics ([spool-durability.md](spool-durability.md#flushing-and-restart)). A sync that fails returns `TieredSinkError::Spool` with the record already spilled, so a retry can deliver it twice. See [spool-durability.md](spool-durability.md#locks-after-a-hard-kill).

---

## Batched spills

Spills waiting on the spill lock, from one `send_batch` or from concurrent sends, are written together as one entry: a group commit. Its holder takes the waiting spills oldest first, up to the caps, compresses their records as one body and appends it with one write. A batch over the caps takes several entries.

The keys that cap an entry:

| Key | Default | Bound |
| --- | --- | --- |
| `spill_batch_max_records` | 500 | `drain_batch_max_records` |
| `spill_batch_max_bytes` | 256 KiB, encoded | `drain_batch_max_bytes` and 32 MiB |
| `spill_batch_linger_ms` | 0 | - |

The 32 MiB bound on `spill_batch_max_bytes` lets an entry that does not compress fit the 64 MiB a queue entry holds. `new` lowers a cap past its bound with one warn, and never refuses to start. The body frames each record by its 4-byte little-endian length, and the prefix names the record count and decoded length ([spool.md](spool.md#storage-layout)).

A round of 64 KiB encoded or more, or one starting a segment file, compresses and writes on tokio's blocking pool. Under that it runs on the calling task, where it takes microseconds. With `with_memory_guard`, a round counts its encoded and compressed bytes with the guard until the write returns.

The knobs trade CPU for disk. zstd 3 on one 200 B record saves about a tenth for six times the CPU ([spool-compression.md](spool-compression.md#why-zstd-level-3)). A batch of them compresses nearer the ratio of 16 KiB records, which the bench decides. Bigger batches cost memory per write, lose more to one failed CRC, and replay more after a kill. A linger above 0 lets more spills join an entry, and every `send` that spills waits it out.

---

## Durable acknowledgements

`send_acked(&record, piece)` and `send_batch_acked(&records, piece)` take a `PieceFinalizer` ([acknowledgements.md](acknowledgements.md)) and report it once the records are safe. One piece covers a batch, and reports once every entry it spilled into is safe. A piece per record adds a waiter per record to every sync.

What the piece reports for each outcome:

| Outcome | The piece reports |
| --- | --- |
| The sink took it on the hot path | `Delivered`, at once |
| Spilled | `Delivered` once synced or drained |
| Spilled, settled by the drain before a sync | The worst of its records |
| Shed by `when_full: drop_newest` | `Dropped` |
| Written to the DLQ by `when_full: dlq` | `Rejected` |
| Any `Err`, a failed sync or a quarantine | `Errored` |

A piece settled by the drain before a sync reports the worst of its records: `Delivered`, `Rejected` for a dead letter the DLQ holds, `Dropped` for one with no DLQ, `Errored` for an entry that failed its CRC. A spilled piece reports `Delivered` once a sync covers its entry, or the drain delivers it. `Errored` also covers a full spool or disk and a quarantine of the piece's entry.

A sync reads the end the sender published, flushes, then releases every piece at or below that end. A writer registers its entry's pieces under the same lock it writes under, so no piece the sync covered is missed. A failed flush reports its pieces `Errored` and is not tried again on the same end, and the next spill starts a new segment. A sync with nothing spilled since the last flushes nothing.

So a spilled piece waits up to `sync_interval_ms` (500 ms) plus the flush. A push source answers its sender 100 ms before its hold deadline, so the interval stays well below that. With `sync_interval_ms: 0` and `sync_on_spill: false` no sync runs on its own: an acked send reports `Errored` at once, naming both keys, and `new` warns.

An `Err` reports `Errored`, `DeadLetter` included, so screen records with `inner().dead_letter_reason` first, or the source delivers a dead letter again on every retry. `confirms_delivery()` gives `SinkConfirmation::Local`, or `None` over a sender that confirms nothing, for `.sink_confirms(..)`.

---

## Related

- [tiered-sink.md](tiered-sink.md) -- the sink, its breaker and its configuration
- [tiered-sink-drain.md](tiered-sink-drain.md) -- the drain that empties the spill
- [tiered-sink-metrics.md](tiered-sink-metrics.md) -- the spool and disk series
- [spool.md](spool.md) -- the standalone queue with the same locks, quarantine and sync
- [acknowledgements.md](acknowledgements.md) -- the pieces a source holds
