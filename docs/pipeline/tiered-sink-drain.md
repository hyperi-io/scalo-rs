# Tiered Sink Drain

The background drain of a [tiered sink](tiered-sink.md) takes spilled records back to the sender once the breaker admits. This page covers its rate, a drain pass, the dead letters it writes and what holds it.

---

## Drain strategies

The background drain (`drainer::drain_loop`) pulls from the spool and re-tries the primary sink at a rate controlled by `DrainStrategy`:

| Strategy | Behaviour |
| --- | --- |
| `Adaptive { initial_rate, max_rate }` (default) | Starts at 100 msg/s, speeds up on success |
| `RateLimited { msgs_per_sec }` | Fixed rate |
| `Greedy` | As fast as possible, can overwhelm a recovering sink |

`Adaptive` accelerates based on its success rate and caps at `max_rate` (10 000 msg/s). `Greedy` risks overwhelming a recovering sink.

A pass that takes records starts the next after the strategy's pause for that many records, so the strategy sets the rate. `drain_interval_ms` (100 ms) is added after a pass that found the spool empty or the sink down. A sink that answers `RetryAfter(wait)`, to the drain or to a direct send, is sent nothing from the spool for `wait`, up to 30 s. A direct send it answers `Ok`, `Reject` or `FilteredDlq` ends that wait. Shutdown cuts either wait short.

The drain task is spawned at construction. It and the disk poller both stop when the sink's shutdown `CancellationToken` is cancelled, by `shutdown()` or by drop. With the `shutdown` feature the drain task stops on the global token.

Each drain send is bounded by `send_timeout_ms`, the limit the hot path uses. A send that runs past it counts as a circuit failure. The record stays at the head of the spool, uncommitted, and is offered again on the next drain pass. The downstream may have taken the record before the timeout, so the retry can duplicate it (at-least-once).

---

## A drain pass

Each pass takes whole entries up to `drain_batch_max_records` (500) records and `drain_batch_max_bytes` (4 MiB, counted as stored after compression and framing), no more than a second's worth at the strategy's current rate, and sends their records in one `send_batch` under one `send_timeout_ms`. It counts an entry's records from its prefix before decoding it, and always takes the first entry whole. Records the sender names in `dead_letter_reason` are taken out first.

Every entry is committed only when the sink answers `Ok` and the DLQ holds the dead letters. `Backpressured`, `RetryAfter`, a timeout, or `Fatal(Config)`/`Fatal(Closed)` rolls the whole batch back, so a retry can deliver part of it twice, never lose it. Any other `Fatal`, a `Reject` and a `FilteredDlq` name no record, so the batch is kept and its records are sent one at a time, which dead-letters only the record the sink rejects.

A cursor in memory walks each entry's records and commits the entry after its last, so a kill part way replays the entry whole. An entry that fails its CRC, or decodes to a length other than its prefix names, is dropped, counted in `spool_damaged_entries_total` with one warn, and the rest of its batch is sent. One in a codec this build lacks, or that does not decompress or decode, holds the drain ([Changing the codec](#changing-the-codec)).

A pass reads on tokio's blocking pool and commits there too, since a commit can delete a segment file and save the read position. No lock is held across the send. With `with_memory_guard(guard)`, each entry's decoded length is reserved before it is read and released when the pass commits or returns its records.

A refused reservation ends the pass's read early, after its first entry and never before it, so a pressed process drains in smaller batches and still drains. A record whose 4-byte header fails its parity check leaves nothing after it to find, so the spill is quarantined and a fresh one opened. A spool that counts records its drain does not find for 50 passes in a row sets `tiered_sink_drain_stalled` and degrades readiness.

---

## Dead letters in the drain

The drain has no caller to hand a record back to. A spooled record the sender names, answers `FilteredDlq` for, or refuses with `Fatal` or `Reject` when sent on its own goes to the DLQ set with `TieredSink::with_dlq(Arc<Dlq>)`, with the cause as its reason, and its spool entry is committed only once the DLQ confirms it. A DLQ that does not confirm within `send_timeout_ms` leaves the batch spooled for the next pass.

A dead letter the only DLQ backend, Kafka or HTTP, refuses for its size (`DlqError::Refused`) is dropped and counted as `dropped`, and the rest of the batch is committed, while `when_full: dlq` blocks on such a record instead. With no DLQ such a record is dropped, logged at ERROR and counted in `tiered_sink_dead_letters_total{outcome="dropped"}`.

A `Fatal` of `TransportError::Config` or `Closed` describes the sink and not the record (a Kafka sink whose credentials are refused, say), so the record stays spooled and the circuit counts a failure until the sink is fixed.

---

## Changing the codec

Each spilled entry names the codec it was written with, so a change of `compression` applies to new records and the drain reads the ones already spilled under their own. [spool-compression.md](spool-compression.md#compression) says which codec suits which host.

An entry naming a codec this build lacks (snappy without `compression-snappy`), or one that does not decompress or decode under its own, is never dropped: the drain sends what comes before it, then holds with that entry and everything after it on disk. It logs the error once, sets `tiered_sink_drain_held` to `1`, fails readiness (the `tiered_sink_drain` health component) and `is_drain_held()` returns `true`. New records still spill behind it. Open the spill with a build that reads the codec and the drain resumes, in order. An entry that fails its CRC is damaged rather than foreign, and is dropped.

---

## Related

- [tiered-sink.md](tiered-sink.md) -- the sink, its breaker and its configuration
- [tiered-sink-spill.md](tiered-sink-spill.md) -- what the drain reads, and how it is sized and synced
- [tiered-sink-metrics.md](tiered-sink-metrics.md) -- `tiered_sink_drain_held`, `tiered_sink_drain_stalled` and the dead-letter series
- [dlq.md](dlq.md) -- the DLQ the drain writes to
- [`../../crates/scalo/src/sub/tiered_sink/drainer.rs`](../../crates/scalo/src/sub/tiered_sink/drainer.rs)
