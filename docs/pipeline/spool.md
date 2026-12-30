# Spool

Disk-backed async FIFO queue. Crash-safe, persistent, with optional zstd compression and bounded size, for any pipeline that needs durable store-and-forward. `TieredSink` does not use `Spool`: it runs its own queue for disk spillover and shares the locks, quarantine, sync and full-disk handling in [spool-durability.md](spool-durability.md).

The queue started as a copy of yaque (<https://github.com/tokahuke/yaque>, Apache-2.0), at the version the root [NOTICE](../../NOTICE) names. scalo copied it in as the private module `crates/scalo/src/sub/yaque` because upstream looked abandoned: no release and no commit to its default branch since 2023-11. scalo has since replaced its locks, its wake-up and its read path, and put a codec tag, a CRC32C, the write time, a record count and a decoded length in front of every entry. The spool format is named in `version/contents`, and each format reads the one before it ([Format and upgrades](spool-durability.md#format-and-upgrades)).

For most workloads you want `TieredSink` (transport + spool + circuit breaker + drain). Reach for `Spool` directly only when you're building something `TieredSink` doesn't cover -- e.g. an out-of-band replay buffer, a checkpoint store, or a custom drainer.

Recovery, locks, quarantine and the full disk are in [spool-durability.md](spool-durability.md). Codecs are in [spool-compression.md](spool-compression.md).

---

## What it gives you

Seven properties of the queue.

| Property | Notes |
| --- | --- |
| FIFO order | Strict, a single-producer, single-consumer log |
| Persistent | Survives restarts, segment files in the queue directory |
| Crash-safe | A record is committed only once read whole |
| Async-native | `recv()` awaits when empty |
| Optional compression | zstd at level 1-22, which the builder clamps |
| Integrity | A CRC32C per record, on by default |
| Bounded | `max_items` (count) and `max_size_bytes` (bytes queued) |

The committed position is saved in `recv-metadata` every 250 records or 350 ms, and by each timed sync. An entry counts as the records it holds.

The push in the same process wakes a waiting `recv()`. There is no file watcher and no thread. Each record names its codec. A record that fails its CRC is dropped and counted, never returned. One that won't decode returns the error and stays. Under `on_corruption: hold` both stay at the front until the caller sets them aside ([spool-hold.md](spool-hold.md)).

---

## Storage layout

Directly in the configured `path`:

```text
<path>/
|-- 0.q                # segment file -- [4-byte header][21-byte prefix][body] ... [end marker]
|-- 1.q
|-- ...
|-- recv-metadata      # 16 bytes: (segment u64 BE, position u64 BE)
|-- send.lock          # OS-locked by the open spool
|-- recv.lock
`-- version/contents   # the spool format, 0.8.0
```

Each entry's 21-byte prefix:

| Bytes | Holds |
| --- | --- |
| 0 | The codec's tag and two flag bits |
| 1-4 | CRC32C, little endian |
| 5-12 | Write time, ms since the Unix epoch, little endian |
| 13-16 | The records the body holds, little endian |
| 17-20 | The body's length once decoded, little endian |

Byte 0 holds the codec's tag in the low 6 bits, bit 6 set on a 0.8 entry, and bit 7 set when the CRC is written. The CRC covers byte 0, bytes 5-20 and the body, and is zeros with `crc: false`. The record count is always 1 in a `Spool`.

A `Spool` entry's body is one record, compressed. A tiered sink's spill packs its records into one compressed body, each framed by its 4-byte little-endian length ([tiered-sink-spill.md](tiered-sink-spill.md#batched-spills)). A read reserves the decoded length with the memory guard, decodes to exactly that length, and drops an entry that decodes to any other as damaged.

A segment takes entries until it passes `segment_bytes` (16 MiB), then an end marker closes it and the next entry starts a new file. An entry is never split, so one bigger than a segment goes whole into the current one and the next entry starts a new file. The receiver position is two big-endian u64s pointing at the next record. A read is a transaction: `pop_front` and `recv` commit it, and `peek` hands the record back. A segment file is deleted once every record in it is committed.

`Spool::open` counts what is queued by walking the segments' headers from the saved position, seeking past each record rather than reading it.

---

## Bounded size

Two limits cap the queue, and `push` checks both before it writes.

| Limit | Behaviour on exceeded |
| --- | --- |
| `max_items: Some(n)` | `push` returns `Err(MaxItemsReached { max })` |
| `max_size_bytes: Some(b)` | `push` returns `Err(MaxSizeReached { max_bytes })` |

The size check adds the record a push is about to write, after compression and framing, to `queued_bytes()`: the bytes of the records queued, counted from the segment files once at open and moved by every push and take, so a push never walks the directory. A drained spool has room again even while its segment file still holds the records it consumed. Downstream pressure (DLQ, drop, throttle) is the right response when either check fires.

There's no built-in "drop oldest" mode -- the queue is append-only and removing oldest would require rewriting segment files. If you need ring-buffer semantics, build it on top by combining `pop_front` (oldest) with `push` (newest) under your own lock.

---

## When to use `TieredSink` instead

Use `TieredSink` if the answer to all of these is yes:

- The primary destination is a `TransportSender` (Kafka, gRPC, HTTP, file, pipe).
- You want automatic spillover on transport failure.
- You want a circuit breaker and background drain back to primary.

Use `Spool` directly when:

- You're not retrying against an upstream sink -- the spool **is** the destination (replay buffer, audit log, deferred-work queue).
- You need to peek or clear the queue, which `TieredSink` doesn't expose.
- You're building a custom drainer with non-standard semantics.

---

## Configuration

```yaml
spool:
  path: /var/spool/myapp/replay
  compress: true               # the default is false
  compression_level: 3          # 1-22. A level outside it fails Spool::open
  crc: true                     # the default. false writes the CRC as zeros
  on_corruption: quarantine     # quarantine | fail | hold
  max_items: 1000000
  max_size_bytes: 10737418240   # 10 GiB
  sync_on_push: false           # true syncs to disk before every push returns
  sync_interval_ms: 500         # 0 turns the timed sync off
  segment_bytes: 16777216       # 16 MiB
  read_buffer_bytes: 65536      # 64 KiB
```

Builder methods on `SpoolConfig` cover the common cases -- `SpoolConfig::new(path)`, `SpoolConfig::with_compression(path)`, `.compress(bool)`, `.compression_level(i)`, `.crc(bool)`, `.on_corruption(policy)`, `.max_items(n)`, `.max_size_bytes(b)`, `.sync_on_push(bool)`, `.sync_interval_ms(ms)`, `.segment_bytes(b)`, `.read_buffer_bytes(b)`.

---

## Usage

```rust
use scalo::spool::{Spool, SpoolConfig};

let cfg = SpoolConfig::new("/var/spool/myapp")
    .compress(true)
    .max_items(1_000_000);

let mut spool = Spool::open(cfg).await?;

spool.push(b"event-1").await?;
spool.push(b"event-2").await?;

while let Some(data) = spool.pop_front().await? {
    process(&data).await?;
}
```

`recv()` is the async-await variant -- it blocks when the queue is empty (useful for a consumer task that should idle until work arrives). `pop_front` is the try-style alternative that returns `Ok(None)` instead of blocking.

---

## API surface

The methods and types of `Spool`, with the longer notes after the table.

<details>
<summary>API surface table</summary>

| Item | Purpose |
| --- | --- |
| `Spool::open(config)` | Open or create the queue, counting items from disk |
| `Spool::create(path)` | Convenience for `open(SpoolConfig::new(path))` |
| `Spool::create_compressed(path)` | `open(SpoolConfig::with_compression(path))` |
| `push(data).await` | Append, checking `max_items` and `max_size_bytes` |
| `sync().await` | Sync every record pushed so far to disk |
| `recv().await` | Wait for next item, committing on success |
| `pop_front().await` | Non-blocking pop, `Ok(None)` if empty |
| `pop_front_into(&mut buf).await` | `pop_front` into the caller's buffer |
| `peek().await` | Read without removing (guard rollback) |
| `pop().await` | Remove front without returning value |
| `set_front_aside().await` | Move past a front record that can't be read |
| `len() / is_empty()` | Item count (tracked internally) |
| `queued_bytes()` | Bytes of the records queued |
| `file_size()` | Directory size in bytes, consumed records included |
| `clear()` | Drain every item and reset the count |
| `close().await` | Stop the timed sync after one last sync |
| `with_memory_guard(guard)` | Reserve record length before reading (`memory` feature) |
| `config() -> &SpoolConfig` | Active config |
| `SetAside` | What `set_front_aside` kept and where |
| `SpoolError` | The error type |

</details>

Under `sync_on_push`, `push` syncs after it writes and before it returns, and a failed sync leaves the record queued. `sync()` runs on tokio's blocking pool. `pop_front_into` returns `Ok(false)` if empty and allocates nothing once the buffers are warm. `with_memory_guard` reserves each record's length before reading it. `queued_bytes()` is the count `max_size_bytes` caps, and `file_size()` walks the directory.

`SpoolError` is one of `Open`, `Locked`, `Queue`, `Compression`, `Decompression`, `Io`, `MaxItemsReached`, `MaxSizeReached`, `Corrupted` or `DiskFull`.

---

## Related

- [spool-durability.md](spool-durability.md) -- recovery, locks, quarantine, full disk, format upgrades and metrics
- [spool-hold.md](spool-hold.md) -- hold a record that can't be read until the caller sets it aside
- [spool-compression.md](spool-compression.md) -- the codecs and how to choose one
- [tiered-sink.md](tiered-sink.md) -- transport, its own spill queue, circuit breaker and drain in one
- [dlq.md](dlq.md) -- where to send messages when spool is full
- [../feature-flags.md](../feature-flags.md) -- `spool` (pulls `compression`)
- [../architecture.md](../architecture.md)
- [`../../crates/scalo/src/sub/spool/mod.rs`](../../crates/scalo/src/sub/spool/mod.rs)
- [`../../crates/scalo/src/sub/spool/queue.rs`](../../crates/scalo/src/sub/spool/queue.rs) -- `Spool` over the queue, item count recovery
- [`../../crates/scalo/src/sub/spool/config.rs`](../../crates/scalo/src/sub/spool/config.rs)
- [`../../crates/scalo/src/sub/spool/error.rs`](../../crates/scalo/src/sub/spool/error.rs)
- [`../../crates/scalo/src/sub/yaque/`](../../crates/scalo/src/sub/yaque/) -- the queue, derived from yaque
- [`../../crates/scalo/src/sub/spool_codec/mod.rs`](../../crates/scalo/src/sub/spool_codec/mod.rs) -- open, quarantine, sync, full disk and metrics, shared with `TieredSink`

These sections moved, and each heading below keeps its old anchor.

### Durability and recovery

Durability and recovery moved to [spool-durability.md](spool-durability.md#durability-and-recovery).

### Locks after a hard kill

Locks after a hard kill moved to [spool-durability.md](spool-durability.md#locks-after-a-hard-kill).

### Quarantine

Quarantine moved to [spool-durability.md](spool-durability.md#quarantine-and-damaged-records).

### Damaged records

Damaged records moved to [spool-durability.md](spool-durability.md#quarantine-and-damaged-records).

### Full disk

Full disk moved to [spool-durability.md](spool-durability.md#full-disk-disk-use-and-memory).

### Disk use

Disk use moved to [spool-durability.md](spool-durability.md#full-disk-disk-use-and-memory).

### Memory

Memory moved to [spool-durability.md](spool-durability.md#full-disk-disk-use-and-memory).

### Format and upgrades

Format and upgrades moved to [spool-durability.md](spool-durability.md#format-and-upgrades).

### Compression

Compression moved to [spool-compression.md](spool-compression.md#compression).

### Why zstd level 3

Why zstd level 3 moved to [spool-compression.md](spool-compression.md#why-zstd-level-3).

### Choosing a codec

Choosing a codec moved to [spool-compression.md](spool-compression.md#choosing-a-codec).

### Metrics

The spool metrics moved to [spool-durability.md](spool-durability.md#metrics).

### Source

The source links are in the list above.
