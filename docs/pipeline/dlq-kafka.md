# DLQ Kafka Barrier

How the Kafka backend of the [DLQ](dlq.md) waits for the broker's acknowledgements, and what becomes of an entry the broker refuses or never acks.

---

## The Kafka barrier

The Kafka backend queues entries to the producer on every write and learns their fate only from the broker, so `flush()` waits for the broker's acks -- `acks=all` unless the sizing surface turns idempotence off:

- The wait runs on tokio's blocking pool, so a slow or absent broker holds no runtime worker. It lasts up to `kafka.send_timeout_ms` (default 5000 ms), plus up to 5 s to purge, and up to twice that when it sends entries again (below).
- Entries still unacknowledged after `send_timeout_ms` are purged from the producer, which fails their delivery.
- `Cascade` with a backend after Kafka: an entry whose delivery failed since the previous `flush()`, rejected by the broker or purged, goes on to that backend before the barrier flushes it. It counts as accepted once that backend takes it, and is lost only if every backend after Kafka rejects it too. The cut copy of an entry that backend holds whole ([payload cap](dlq-entry.md#payload-cap)) isn't handed on.
- `KafkaOnly`, `FanOut`, or `Cascade` with nothing after Kafka (and no HTTP backend enabled): such an entry fails the `flush()` with `Err(DlqError::Kafka(..))` and is counted in `dropped()` and `dlq_dropped_total{reason="backends_failed"}`, like a refused write.
- Kafka as the only backend running (a file backend that didn't start counts as none): when the barrier has every delivery report and every entry lost since the previous `flush()` is one the broker rejected for its size (`MSG_SIZE_TOO_LARGE`, a topic `max.message.bytes` below the producer's), the `flush()` fails with `Err(DlqError::Refused(..))` instead. It is counted the same way. An entry no larger than the producer's `batch.size` can be rejected for the batch it shared, so the barrier sends those again, each in a batch of its own. One that isn't answered in time fails as `Kafka`. So does one the broker rejects between two barriers once 16 MiB of them wait to go again. The barrier itself keeps every one.

---

## When Kafka loses entries

Three more cases follow from the barrier:

- The purge bounds the wait, but an entry in flight to a stalled broker, not a dead one, can still be written after it. So under a stalled broker the DLQ topic can hold an entry the file backend took, and `dropped()` can count one the topic holds: duplicates, never a gap.
- `Cascade`: when Kafka queues part of a batch and rejects the rest (the producer's queue is full, say), only the rest goes on to the next backend.
- `FanOut`: a Kafka loss counts only for entries no other backend took. The other backends are written first, so when one takes the batch, what Kafka gets is a copy.

Delivery failures are read at every write, at the barrier and at [shutdown](dlq-delivery.md#shutdown). Without a `flush()` an entry the broker never acks waits in the producer until librdkafka's `message.timeout.ms` (300000 ms unless set) fails it. It shows in `transport_send_errors_total{transport="kafka"}` and the producer's WARN log, then goes on to the next backend at the next write in `Cascade`, or counts in `dropped()` at the next `flush()` or shutdown otherwise.

---

## Related

- [dlq.md](dlq.md) -- the backends, modes and configuration
- [dlq-delivery.md](dlq-delivery.md) -- `flush()`, confirmed writes and shutdown
- [`../../crates/scalo/src/sub/dlq/kafka.rs`](../../crates/scalo/src/sub/dlq/kafka.rs)
