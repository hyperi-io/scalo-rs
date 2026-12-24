# DLQ Delivery

What a send, a `flush()`, a `write_confirmed` and a shutdown of the [DLQ](dlq.md) promise a caller, and how a caller holding a source acknowledgement uses them.

---

## Queue-admission semantics

`send` / `try_send` return as soon as the entry is on the in-memory queue -- **not** when a backend has it. `flush` is the barrier that says whether the backends took everything:

```rust
dlq.send(entry).await?;     // queued (non-blocking)
dlq.flush().await?;         // every entry queued before this call is
                            // written, and no write was refused
```

`flush()` returns once the drain has written every entry queued before the call. It returns `Ok` only if every batch the drain wrote since the previous `flush()` was accepted by a backend. That covers all three write triggers: a full batch (`batch_size`), the `flush_interval_ms` tick, and the batch the barrier itself writes.

If every backend refused a batch, the next `flush()` returns `Err(DlqError::File(..))`, and so does an entry the broker never acked that every backend after Kafka refused. Entries only the Kafka backend held that the broker refused or never acked, with no backend after Kafka to take them, return `Err(DlqError::Kafka(..))`, or `Err(DlqError::Refused(..))` when Kafka is the only backend and each was refused for its size ([The Kafka barrier](dlq-kafka.md#the-kafka-barrier)).

The drain does not retry refused entries. They are counted in `dropped()` and in `dlq_dropped_total{reason="backends_failed"}`.

A refusal is reported once. The first barrier the drain processes after it returns the error, and the `flush()` after that starts clean. With concurrent callers, the other barriers return `Ok`. A `flush()` dropped before its ack, such as by a timeout around it, does not consume the error. The next `flush()` returns it.

---

## Confirmed writes

A caller that must know whether ITS entries are held, rather than whether anything written since the last barrier was refused, uses `write_confirmed(entries)`. The drain settles earlier writes with a durable flush, writes those entries as a batch of their own, flushes again, and answers that caller alone: a refusal of anyone else's write stays for the next `flush()`, and this caller's refusal goes to this caller only.

A loss reported to this caller is not counted in `dropped()`, since the caller still holds the entries. A Kafka backend that purged entries it has not heard back about yet fails the confirmed write. The pipeline's `with_dlq` writes each block's dead letters this way.

An error from `write_confirmed` does not say whether a retry can land the entries, and a caller holding a source acknowledgement needs to know. `refusal(&entry)` answers it before the write, per entry: `Some(DeadLetterReason::TooLarge { bytes, limit })` when no backend can ever hold the entry, `None` otherwise.

Only a Kafka backend has a ceiling, its producer's `message.max.bytes` less 128 bytes of framing, measured against the entry as written, where a binary or truncated payload grows by a third as base64. A file or HTTP backend beside Kafka takes what Kafka rejects, so such a DLQ rejects nothing.

`screen(entries)` runs `cap` and `refusal` over `(entry, tag)` pairs and splits them into `writable` and `refused`, each entry kept with its tag. Pass the entries from `writable` to `write_confirmed`, and settle or count each `Refused { entry, reason, tag }` your own way.

`place_confirmed(entries, give_up, abandon).await` is the loop a caller would otherwise write: it screens, writes, and retries a failing write with backoff until a backend holds the entries, `give_up` (an `Option<tokio::time::Instant>`) comes, or the `abandon` future resolves. The `Placement` it returns lists the `placed` entries, the `dropped` ones with `DropReason::TooLarge` or `Disabled`, and an `end` of `Settled`, `GaveUp`, `Abandoned` or `Closed`. A retry counts in `pipeline_retries_total{stage="dlq"}`.

---

## Refusals and a source's acknowledgement

A broker or topic ceiling below the producer's `message.max.bytes` is not seen by `refusal`: the broker rejects the entry after the write. Where Kafka is the only backend, `write_confirmed` then returns `Err(DlqError::Refused(refused))` when that is the only loss the barrier found ([The Kafka barrier](dlq-kafka.md#the-kafka-barrier)). `refused.contains(&entry)` names the caller's entries among them, given each as it was written, so passed through `cap`. A backend holds every other entry of the write. Keep the three ceilings in step all the same ([../transport/backends.md](../transport/backends.md)).

So a caller holding a source acknowledgement:

- leaves a refused entry out of the write, releases it `Dropped`, and counts it, since no retry can land it
- does the same for each of its entries a `Refused` answer names, and releases the rest `Rejected`
- holds the block and writes the rest again on any other error, since those can clear: a broker down, a timeout, a full disk
- releases `Errored` only on `DlqError::Closed`, when the drain has exited

---

## What accepted means

What "accepted" means depends on the backend:

| Backend | Accepted means |
| --- | --- |
| File | Written to the kernel page cache |
| Kafka | Acknowledged by the broker |
| HTTP | The endpoint returned a 2xx status |

A source record is acknowledged once its entry is accepted. With `file.durable: false`, the default, that is before the entry is on disk. A crash of the app loses nothing, but a power loss or a node crash loses what the kernel hadn't written back, and those records don't come again. `file.durable: true` syncs each batch to disk first. Kafka acknowledges under the producer's `acks` setting, and the barrier waits up to `kafka.send_timeout_ms` -- see [The Kafka barrier](dlq-kafka.md#the-kafka-barrier). The HTTP barrier adds no wait: the write waited for the response.

An entry refused at admission (`try_send` returning `QueueFull`) never reached the queue, so `flush()` does not cover it -- `dropped()` does.

For at-least-once handling, `flush().await` before treating a dead letter as safe, and read `Err` as "entries written since the last flush were lost". Most callers don't need to -- DLQ delivery is best-effort by design and the drain will eventually write.

`try_send` returns `Err(DlqError::QueueFull)` immediately when the in-memory queue is full (`Overflow::Drop`). The drop counter is incremented for visibility -- the caller decides whether to log, escalate, or proceed.

---

## Shutdown

The drain finishes its in-flight batch, drains the remaining queue, then exits. It starts when:

- `Dlq::shutdown().await` cancels it and joins the drain task, or
- the `CancellationToken` passed to `spawn` is cancelled, or
- all `Dlq` handles are dropped (the channel closes).

`shutdown()` is idempotent, so any clone can call it.

Before it exits the drain waits for the Kafka backend's acks the way a `flush()` does: up to `kafka.send_timeout_ms`, plus up to 5 s when it has to purge. Dropping the producer afterwards discards whatever it still holds, so first the drain hands every entry only Kafka held that the broker refused or never acked to the backend after Kafka in `Cascade`, and counts what no backend took in `dropped()` and `dlq_dropped_total{reason="backends_failed"}`. `shutdown()` returns `Ok` either way, so a caller that needs the loss as an `Err` calls `flush()` before it.

The count lands only if the drain gets to finish. Await `shutdown()`, or keep the runtime up until the drain exits: a drain dropped mid-wait counts nothing.

---

## Related

- [dlq.md](dlq.md) -- the backends, modes and API surface
- [dlq-kafka.md](dlq-kafka.md) -- the Kafka barrier
- [dlq-entry.md](dlq-entry.md) -- the entry `cap` shortens
- [acknowledgements.md](acknowledgements.md) -- the pieces a source holds
