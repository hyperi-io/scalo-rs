# Tiered Sink Metrics

The series a [tiered sink](tiered-sink.md) and its spill emit, and the ones to alert on.

Emitted through the `metrics` crate, and only when scalo is built with the `metrics` feature (`metrics-core` alone does not emit them). Names are bare. A `metrics.namespace` prefixes each with `{namespace}_`, see [../core-pillars/metrics.md](../core-pillars/metrics.md). `ServiceMetrics::register` describes every one of them in `/metrics/manifest`.

---

## Hot path and circuit

Four series count where records went and what the breaker is doing.

| Metric | Type | Labels | What it reports |
| --- | --- | --- | --- |
| `spool_hot_path_total` | counter | - | Records the sink took directly |
| `spool_cold_path_total` | counter | - | Records that ended on the spool path without error |
| `spool_circuit_trips_total` | counter | - | Hot-path sends that failed against the breaker |
| `spool_circuit_state` | gauge | - | Breaker state at the last `send` |

`spool_hot_path_total` counts records the sink answered `Ok` within `send_timeout_ms`. `spool_cold_path_total` includes records shed by `drop_newest` and written to the DLQ by `when_full: dlq`, since `send` returns `Ok` for both.

`spool_circuit_trips_total` counts `Backpressured` and `RetryAfter` answers and sends past `send_timeout_ms`. It is one per failed send, not per Closed-to-Open change, and drain failures are not counted.

`spool_circuit_state` is `0` closed, `1` half-open, `2` open. Half-open shows once the reset timeout has passed, before a probe goes out. An idle sink keeps its last value.

---

## Depth and disk

Eight series report how much the spool holds and how full its disk is.

| Metric | Type | Labels | What it reports |
| --- | --- | --- | --- |
| `spool_messages` | gauge | - | Records in the spool |
| `spool_bytes` | gauge | - | Bytes the spool's records take on disk |
| `spool_oldest_age_seconds` | gauge | `store` | Age of the oldest spilled record |
| `spool_disk_bytes` | gauge | `store` | Bytes the spill's segment files hold |
| `spool_disk_available_bytes` | gauge | - | Bytes free to unprivileged users on the filesystem |
| `spool_disk_total_bytes` | gauge | - | Size of the spool's filesystem |
| `spool_disk_full_refused_bytes_total` | counter | `store` | Bytes refused while the disk was full |
| `spool_disk_full_wait_milliseconds_total` | counter | `store` | Time spent waiting for the disk to have room |

`spool_messages` and `spool_bytes` are set by each spill and each drain commit. `spool_len()` and `spool_bytes()` are the live figures, and `ServiceMetrics::spool_messages` and `ServiceMetrics::spool_bytes` write the same series. `spool_bytes` counts each record as stored plus its 4-byte header.

`spool_oldest_age_seconds` is measured from the record's write time, `0` with none, and set every `drain_interval_ms`. `spool_disk_available_bytes` and `spool_disk_total_bytes` are set every `poll_interval_secs` by the disk poller, so only with `disk_aware`.

---

## Overflow and dead letters

Three series count records a full spool or the drain could not deliver.

| Metric | Type | Labels | What it reports |
| --- | --- | --- | --- |
| `tiered_sink_overflow_total` | counter | `policy` | Records a full spool did not take |
| `tiered_sink_dropped_total` | counter | `policy` | Records dropped on overflow |
| `tiered_sink_dead_letters_total` | counter | `reason`, `outcome` | Records the drain or `when_full: dlq` could not deliver |

`tiered_sink_overflow_total` counts what `drop_newest` sheds and `dlq` writes to the DLQ. `block` returns `SpoolFull` and does not count. `tiered_sink_dropped_total` counts only the `drop_newest` records, which are the ones lost.

On `tiered_sink_dead_letters_total`, `outcome` is `dlq` when the DLQ confirmed the record, `dropped` with no DLQ or one no backend can hold it. `reason` is `too_large`, `outbound_filter`, `rejected` (refused when sent) or `spool_full`.

---

## Drain

Eight series report the drain's health.

| Metric | Type | Labels | What it reports |
| --- | --- | --- | --- |
| `tiered_sink_drain_held` | gauge | - | `1` while the drain holds at an unreadable entry |
| `tiered_sink_drain_stalled` | gauge | - | `1` while the drain cannot find counted records |
| `tiered_sink_drain_read_errors_total` | counter | - | Drain passes whose read failed |
| `spool_memory_reserved_bytes` | gauge | `store` | Bytes the drain's read holds with the memory guard |
| `spool_drain_cut_short_total` | counter | `store` | Drain reads the memory guard cut short |
| `spool_position_save_failures_total` | counter | `store` | Read-position saves that failed |
| `spool_segment_delete_failures_total` | counter | `store` | Delivered segment files that could not be deleted |
| `spool_segments_lost_total` | counter | `store` | Segment files gone before their turn to be read |

`tiered_sink_drain_held` is `1` while the drain holds at a spilled entry it cannot read, else `0`. See [Changing the codec](tiered-sink-drain.md#changing-the-codec). `tiered_sink_drain_stalled` is `1` while the spool counts records the drain has not found for 50 passes, else `0`.

A run of read failures logs one warn at the first and one info at the recovery. `spool_drain_cut_short_total` counts drain reads the memory guard stopped after their first entry. A failed read-position save means a restart replays more.

---

## Spill writes and damage

Eight series cover what the spill writes, how long it takes and what it finds wrong.

| Metric | Type | Labels | What it reports |
| --- | --- | --- | --- |
| `spool_bytes_in_total` | counter | `store`, `codec` | Bytes of encoded records, before compression |
| `spool_bytes_written_total` | counter | `store`, `codec` | Bytes appended to the segment files |
| `spool_codec_microseconds_total` | counter | `store`, `codec`, `op` | Time spent compressing spills |
| `spool_sync_seconds` | histogram | `store` | Time one sync's flush took |
| `spool_torn_entries_cut_total` | counter | `store` | Torn records cut off the end on open |
| `spool_damaged_entries_total` | counter | `store` | Spilled entries dropped for a failed CRC or length check |
| `spool_dropped_without_shutdown_total` | counter | - | Sinks dropped with records spooled, no `shutdown()` |
| `spool_quarantined_total` | counter | `trigger` | Spill caches, segments and records kept in `corrupt-*` |

`spool_bytes_in_total` counts the spill's encoded records before compression, and `spool_bytes_written_total` what it appended to its segment files. `spool_sync_seconds` times one sync's flush, whether timed, explicit or `sync_on_spill`. A sync with nothing spilled since the last flushes nothing and records nothing, unless it fails.

`spool_torn_entries_cut_total` counts torn records cut off the end of the spill when it opened. `spool_dropped_without_shutdown_total` counts sinks dropped with records still spooled and no completed `shutdown().await`, and stays flat after a clean `shutdown()`.

`spool_quarantined_total` counts a spill cache moved into `corrupt-*` under `spool_path`. The `trigger` is `open_failed` when it would not open, `damaged_header` when the drain met a damaged header, or the open met one in the newest segment and moved the segment from it aside. A `Spool` under `on_corruption: hold` adds `failed_tail` and `set_aside`. See [spool-durability.md](spool-durability.md#quarantine-and-damaged-records).

---

## Alerts

These alert on the state of the spool and the sink:

- `spool_dropped_without_shutdown_total` above 0. A sink was dropped with records still spooled and no completed `shutdown().await`, so fix the caller. Spooled records stay on disk and replay on the next open, but `Drop` does not wait for a drain in flight.
- `tiered_sink_dropped_total` rising. `drop_newest` is discarding records.
- `spool_circuit_state` held at `2`. The sink is down and everything is going to the spool.
- `1 - spool_disk_available_bytes / spool_disk_total_bytes` nearing `max_usage_percent`. Spool writes then return `DiskUnavailable`.
- `spool_quarantined_total` above 0. Records were moved aside and aren't replayed. `open_failed` is a whole spill cache. `failed_tail` is the last record met at open. `damaged_header` is a whole spill cache or the end of its newest segment. `set_aside` is one record of a `Spool` under `hold`, or the rest of its segment. The warn names the `corrupt-*` path.

These alert on the drain and on damage:

- `tiered_sink_drain_held` at `1`. The spill holds an entry this build cannot read, and nothing drains until a build that reads it opens the spill.
- `spool_oldest_age_seconds` climbing. The drain is not keeping up, or the sink is down.
- `spool_segments_lost_total` above 0. A segment's file was deleted from outside, or its disk lost it, and its records went with it. One put back after the reader has passed it stays on disk, unread. After a power cut or a restart it can count a file that was read just before. One that goes while the app is stopped, and was next to be read, isn't counted. The log then says that records may be delivered again.
- `spool_damaged_entries_total` above 0. The spill's disk returned damaged bytes.
- `spool_disk_full_refused_bytes_total` rising. The spill's disk is full and records are going to `when_full`.
- `tiered_sink_drain_stalled` at `1`, or `tiered_sink_drain_read_errors_total` rising. The drain cannot read the spill.

No metric counts a `SpoolFull`, `DiskUnavailable` or `DeadLetter` error, which goes back to the caller.

---

## Related

- [tiered-sink.md](tiered-sink.md) -- the sink these series describe
- [spool-durability.md](spool-durability.md#metrics) -- the same `store`-labelled series for a standalone spool
