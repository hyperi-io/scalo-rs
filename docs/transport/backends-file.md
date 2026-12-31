# File backend

The file backend reads and writes newline-delimited JSON, with rotation, a `.pos` read-position sidecar and optional acknowledgements. The other backends are compared in [backends.md](backends.md).

---

## Writing and reading

NDJSON file I/O. Each record sent is one newline-delimited line, and a `send_batch` block goes to the file in one write through `io::NdjsonWriter`. A write lands whole: a failed one is cut back off the file. When the first send opens a file whose last line has no newline, as a crash mid-write leaves it, that line is cut off before the next record, logged at warn with `cut_bytes`, and counted in `file_writer_cut_bytes_total{writer}`. So a half-written record never joins the next one.

Read side tracks a byte offset and persists it to a `.pos` sidecar file so reads survive restarts. `FileToken` has the byte offset, and `commit()` writes the highest committed offset with `io::write_durable`: a temporary file, synced and renamed over the sidecar, then the directory synced on Unix. `write_durable(path, bytes)` is public for any small file that must survive a crash whole. Only a line ending in `\n` becomes a record, so a reader racing an appender holds a half-written line until it is finished. A line over `max_line_bytes` (16 MiB, not counting its newline) is read past without being held: `recv` returns it as a dead letter carrying its first `max_line_bytes`, counts it in `transport_message_too_large_total`, and its offset commits with the block.

```yaml
transport:
  output:
    type: file
    delivery: flush
    file:
      path: "/var/log/myapp/events.ndjson"
      append: true              # false empties the file at the first send
      max_line_bytes: 16777216
      recv_timeout_ms: 100      # as a source: longest recv waits at the end for a line; 0 returns at once
      rotation: never           # never (default) | hourly | daily, by local time
      max_bytes: 104857600      # rotate before a write that would pass this; unset: an eighth of max_total_bytes, or no size rotation
      max_files: 5              # rotated files kept; unset: no count limit
      max_total_bytes: 1073741824  # every file together, at least twice max_bytes; unset: no limit
      naming: stamped           # stamped (default) | numbered: <path>.1 newest to <path>.<max_files>
      max_age_days: 30          # unset (default): no age limit
      compress_rotated: {codec: none}  # gzip or zstd compresses all but the six newest rotated files
      durable: false            # true: sync the file after each block, the folder after a create or rotation
      file_mode: "0600"         # files created, before the umask. Unix only
      dir_mode: "0700"          # folders created, before the umask. Unix only
      acknowledgements:         # as a source: absent, the highest offset released is saved
        enabled: true           # save only past released lines, in order, and follow rotation
```

---

## Rotation

Rotation renames the file to `<path>.<local YYYYMMDDTHHMMSS>`, adding `.1`, `.2` within one second, and starts a new one. Size and time rotation work together: either triggers it. A block larger than `max_bytes` still lands whole, in a file of its own. A rotation the folder refuses (a read-only folder, say) is logged at warn, the block goes into the current file, and rotation is tried again after 250 ms, doubling to 30 s. A reader of the same path follows a rotation only with acknowledgements on (below), so otherwise rotate only a file nothing reads through this transport. Each rotation is logged at info and counted in `file_writer_rotations_total{writer, trigger}`.

`naming: numbered` names rotated files by number, newest first: each rotation moves `<path>.1` onwards up one, renames the file to `<path>.1` and deletes numbers past `max_files` (`0` keeps none, unset keeps all). Numbered files carry no date and stay uncompressed, so `max_age_days` or a `compress_rotated` codec beside it fails the build. Rotated files of the other naming are left alone and don't count towards `max_total_bytes`.

`max_total_bytes` is applied at each rotation. The oldest files go until the rest fit beside a full live file, or beside the block being written where that's larger. The newest rotated file stays whatever its size. A block larger than the live file's limit can take the total over, until the rotation after the one that makes its file the newest.

The DLQ file backend (`dlq.file`) and the file output take `naming` too. Their `max_age_days` is unset by default, which means 30 days for the DLQ and 7 for the file output under `stamped`, and no age limit under `numbered`. Their `compress_rotated` defaults to gzip, so a numbered one sets `compress_rotated: {codec: none}`. The DLQ's `max_total_bytes` is 1 GiB when unset, or twice `max_bytes` where that's more. Unset with `max_bytes` and `max_files` both set, it's no limit.

---

## Durability and modes

`durable: true` makes a block that returned `Ok` survive power loss, at the cost of a disk flush per block. Without it a block is in the kernel page cache when `send` returns.

Missing folders are created with `dir_mode`, and a new file with `file_mode`. Both are private by default in this transport and the DLQ file backend. The folder above the DLQ's `path` has the umask's mode, because other services can share it. The file output leaves them unset, so the process umask decides there and an operator or shipper can read the files. A file or folder that already exists keeps its mode. On Windows the modes are ignored: a file takes its folder's ACL, so set the ACL on the folder.

---

## Behaviour

- Cancellation safety: `recv` keeps a partly read line, and any records it has not returned yet, in the transport, so a dropped call loses nothing and the next `recv` returns them. Offsets count every byte of a line read across dropped calls.
- Line bytes: passed through as read, so a line need not be UTF-8.
- `is_healthy()`: `!closed` atomic flag.
- Delivery guarantee: `Written`, so a factory-built sender needs `delivery: flush` ([custom.md](custom.md#delivery-guarantee)).
- Acknowledgements: off without a `<key>.file.acknowledgements` section, and the highest offset released is saved. On, the position moves past each released line in file order, whatever its status but `Errored`, which holds it. On Unix the sidecar adds `<dev>:<ino>`, the last rotation's time and the file's creation time, and the reader follows a rotation once the renamed file's last line is released. It then reads every file rotated since, oldest first, decompressing it if need be, before the one at the path. A restart finds a rotated file by inode or by the time in its name. Where another file has the inode by then, the creation time tells them apart, or the time in the name on a filesystem that keeps none. A file compressed before the reader saw it renamed is read again from its start after a restart, unless the file rotated before it is still there. A sidecar an older release wrote has no rotation time and can't find such a file, so the reader goes to the oldest uncompressed one. One with an offset alone opens the live file at that offset.
- Rotated files that are gone: when `max_files`, `max_age_days` or `max_total_bytes` has deleted the file being read, a file after it may be gone too. The reader WARNs, counts it in `file_reader_rotated_missing_total` and goes on with the oldest one left, so keep more files than a slow reader falls behind by.
- Damaged rotated files: when a compressed one stops decoding, `recv` returns the lines before the fault and then an error each time, until the file is repaired or removed.
- Rotated files with other names: a file renamed by another tool to `<path>.<anything>` is finished, then the reader goes to the one at the path. `stamped` and `numbered` names from any tool are read in order, but not a compressed `<path>.<n>.gz`. Stamped names are in local time. While a clock that went back up to 2 hours catches up, scalo's writer keeps the newest file's stamp and counts on from its number, so the order holds. Another tool's names can sort wrong then, and the reader can pass a file by.

---

Source: [../../crates/scalo/src/sub/transport/file.rs](../../crates/scalo/src/sub/transport/file.rs).
