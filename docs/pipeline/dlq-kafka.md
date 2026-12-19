# DLQ Kafka Barrier

How the Kafka backend of the [DLQ](dlq.md) waits for the broker's acknowledgements, and what becomes of an entry the broker refuses or never acks.

---

## The Kafka barrier

The Kafka backend queues entries to the producer on every write and learns their fate only from the broker, so `flush()` waits for the broker's acks -- `acks=all` unless the sizing surface turns idempotence off:

- The wait runs on tokio's blocking pool, so a slow or absent broker holds no runtime worker. It lasts up to `kafka.send_timeout_ms` (default 5000 ms), plus up to 5 s to purge.
- Entries still unacknowledged after `send_timeout_ms` are purged from the producer, which fails their delivery.
- `Cascade` with a backend after Kafka: an entry whose delivery failed since the previous `flush()`, refused by the broker or purged, goes on to that backend before the barrier flushes it. It counts as accepted once that backend takes it, and is lost only if every backend after Kafka rejects it too.
- `KafkaOnly`, `FanOut`, or `Cascade` with nothing after Kafka (and no HTTP backend enabled): such an entry fails the `flush()` with `Err(DlqError::Kafka(..))` and is counted in `dropped()` and `dlq_dropped_total{reason="backends_failed"}`, like a refused write.
- Kafka as the only backend, with no file or HTTP backend enabled: when the barrier has every delivery report and every entry lost since the previous `flush()` is one the broker refused for its size (`MSG_SIZE_TOO_LARGE`, a topic `max.message.bytes` below the producer's) and larger than the producer's `batch.size`, so it travelled alone, the `flush()` fails with `Err(DlqError::Refused(..))` instead. It is counted the same way. A smaller entry can be refused for the batch it shared, so it fails as `Kafka` and a retry can land it.

---

## When Kafka loses entries

Three more cases follow from the barrier:

- The purge bounds the wait, but an entry in flight to a stalled broker, not a dead one, can still be written after it. So under a stalled broker the DLQ topic can hold an entry the file backend took, and `dropped()` can count one the topic holds: duplicates, never a gap.
- `Cascade`: when Kafka queues part of a batch and rejects the rest (an entry over the producer's `message.max.bytes`, say), only the rest goes on to the next backend.
- `FanOut`: a Kafka loss counts only for entries no other backend took. When one barrier covers both kinds and Kafka lost some, the loss is charged to the entries Kafka held alone first, so the count can overstate the loss but never understate it.

Delivery failures are read at every write, at the barrier and at [shutdown](dlq-delivery.md#shutdown). Without a `flush()` an entry the broker never acks waits in the producer until librdkafka's `message.timeout.ms` (300000 ms unless set) fails it. It shows in `transport_send_errors_total{transport="kafka"}` and the producer's WARN log, then goes on to the next backend at the next write in `Cascade`, or counts in `dropped()` at the next `flush()` or shutdown otherwise.

---

## Related

- [dlq.md](dlq.md) -- the backends, modes and configuration
- [dlq-delivery.md](dlq-delivery.md) -- `flush()`, confirmed writes and shutdown
- [`../../src/dlq/kafka.rs`](../../src/dlq/kafka.rs)
