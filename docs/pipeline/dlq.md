# DLQ

The DLQ (dead-letter queue) is the last-resort sink for messages the
primary pipeline couldn't deliver -- parse errors, validation
failures, persistent transport failure, `TieredSinkError::SpoolFull`,
poison records. Every data-plane service shares one DLQ orchestrator built
from cascade config.

The orchestrator is `Dlq` -- a clone-cheap handle wrapping a
`BackgroundSink<DlqEntry>`. Calling `send` queues the entry on an
in-memory mpsc and returns. A drain task pulled out of the runtime
loop coalesces queued entries into batches and writes to one or more
backends. Callers never block on disk, Kafka, or HTTP I/O.

---

## Three backends

| Backend | Feature | Storage |
| --------- | --------- | --------- |
| File | `dlq` (always available) | NDJSON to disk via the shared `io::NdjsonWriter`, rotated by time (`Hourly` default) or size, compressed after rotation (`compress_rotated`, gzip by default), with the modes the process umask gives unless `file_mode` and `dir_mode` set them |
| Kafka | `dlq-kafka` (needs `transport-kafka`) | Publish to a dedicated DLQ topic -- per-table (`acme.auth` -> `acme.auth.dlq`) or single common topic (`<service>.dlq` unless `common_topic` names one) |
| HTTP | `dlq-http` (needs `reqwest`) | POST batched entries as NDJSON |

After a refused write the file backend reopens its file on a later write, waiting 250 ms and doubling up to 30 s while writes keep failing. So a deleted file or a restored directory recovers without a restart. It never recreates a missing directory, because that could put the DLQ on the filesystem under an unmounted volume. While its file is missing, or another file sits at its path, it rejects writes, so none lands in a file nothing reads.

A write lands whole: one that fails is cut back off the file. Opening a DLQ file whose last line has no newline, as a crash mid-write leaves it, cuts that line off first, logs it at warn with `cut_bytes` and counts it in `file_writer_cut_bytes_total{writer="dlq"}`. Rotation, size limits, `durable` and file modes are the file transport's, see [backends.md](../transport/backends.md#file).

External rotation of the DLQ file (logrotate, say) is unsupported: the backend rotates it itself. If something renames the file and puts a new one at the path, the writes until the next reopen report lost and count in `dropped()`, although their entries are in the renamed file.

Backends are concrete variants of a `DlqBackend` enum (static
dispatch, no `Box<dyn>`, no `async-trait` macro). Adding a backend
means extending the enum in scalo -- consumers never construct backend
types directly.

### The Kafka barrier

The Kafka backend queues entries to the producer on every write and learns their fate only from the broker, so `flush()` waits for the broker's acks -- `acks=all` unless the sizing surface turns idempotence off:

- The wait runs on tokio's blocking pool, so a slow or absent broker holds no runtime worker. It lasts up to `kafka.send_timeout_ms` (default 5000 ms), plus up to 5 s to purge.
- Entries still unacknowledged after `send_timeout_ms` are purged from the producer, which fails their delivery.
- `Cascade` with a backend after Kafka: an entry whose delivery failed since the previous `flush()`, refused by the broker or purged, goes on to that backend before the barrier flushes it. It counts as accepted once that backend takes it, and is lost only if every backend after Kafka rejects it too.
- `KafkaOnly`, `FanOut`, or `Cascade` with nothing after Kafka: such an entry fails the `flush()` with `Err(DlqError::Kafka(..))` and is counted in `dropped()` and `dlq_dropped_total{reason="backends_failed"}`, like a refused write.
- Kafka as the only backend: when the barrier has every delivery report and every entry lost since the previous `flush()` is one the broker refused for its size (`MSG_SIZE_TOO_LARGE`, a topic `max.message.bytes` below the producer's) and larger than the producer's `batch.size`, so it travelled alone, the `flush()` fails with `Err(DlqError::Refused(..))` instead. It is counted the same way. A smaller entry can be refused for the batch it shared, so it fails as `Kafka` and a retry can land it.
- The purge bounds the wait, but an entry in flight to a stalled broker, not a dead one, can still be written after it. So under a stalled broker the DLQ topic can hold an entry the file backend took, and `dropped()` can count one the topic holds: duplicates, never a gap.
- `Cascade`: when Kafka queues part of a batch and rejects the rest (an entry over the producer's `message.max.bytes`, say), only the rest goes on to the next backend.
- `FanOut`: a Kafka loss counts only for entries no other backend took. When one barrier covers both kinds and Kafka lost some, the loss is charged to the entries Kafka held alone first, so the count can overstate the loss but never understate it.

Delivery failures are read at every write, at the barrier and at [shutdown](#shutdown). Without a `flush()` an entry the broker never acks waits in the producer until librdkafka's `message.timeout.ms` (300000 ms unless set) fails it. It shows in `transport_send_errors_total{transport="kafka"}` and the producer's WARN log, then goes on to the next backend at the next write in `Cascade`, or counts in `dropped()` at the next `flush()` or shutdown otherwise.

---

## Modes

| Mode | Behaviour |
| ------ | ----------- |
| `Cascade` (default) | Try backends in order (Kafka -> File -> HTTP), stop on the first that takes the entry, and an entry the broker never acks goes on to the next |
| `FanOut` | Write every batch to every enabled backend, succeed if at least one takes the whole batch |
| `FileOnly` | File backend only -- no Kafka dependency |
| `KafkaOnly` | Kafka backend only |

Cascade is the production default -- Kafka primary, file fallback. An entry falls through to the file when the producer will not queue it (a full producer queue, or an entry over its `message.max.bytes`), and when the producer queued it but the broker refused it or never acked it. So an unreachable broker loses no dead letters while the file backend takes them: they land in the file at the next `flush()` or shutdown, which purge what is unacked, or at the next write once librdkafka has failed the delivery (`message.timeout.ms`, 300 s unless set). See [The Kafka barrier](#the-kafka-barrier). FanOut is for compliance setups that need every entry mirrored to two destinations.

A backend that cannot start is left out, and the others run. On a read-only root filesystem the file backend's default `file.path` under `/var/spool` cannot be created, so a `Cascade` DLQ runs on Kafka alone, with a WARN and a count in `dlq_backend_start_failures_total{backend="file"}`. Mount a writable volume at `file.path` to keep the fallback: `DeploymentContract::with_dlq` adds it to the contract's writable paths. With no backend running the DLQ stays enabled and logs an ERROR at start. `write_confirmed` then returns `Err(DlqError::AllBackendsFailed(..))`, so a caller holding a source acknowledgement keeps it and nothing is lost, and the pipeline holds the block until a restart finds a backend. `send` and `try_send` hold no acknowledgement, so they count the entry in `dropped()` as a disabled DLQ does.

In `Cascade` an entry Kafka does not hold, refused at the write or never acked by the broker, falls through to the next backend, and an entry no backend takes is counted as dropped.

```mermaid
flowchart LR
    accTitle: L4 Detail -- DLQ cascade
    accDescr: An entry Kafka queues and the broker acks is held by Kafka. An entry Kafka refuses, or the broker refuses, expires or has purged, goes to the next backend. If that backend takes it, it is held there, otherwise it is counted in dropped.

    kafka{"Kafka queues it,<br/>broker acks?"}
    held_kafka(["Held by Kafka"])
    next{"Next backend<br/>takes it?"}
    held_next(["Held"])
    dropped(["Counted in<br/>dropped()"])

    kafka -->|yes| held_kafka
    kafka -->|no| next
    next -->|yes| held_next
    next -->|no| dropped

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef store fill:#DDF3EC,stroke:#00785A,stroke-width:1px,color:#0B3327
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    classDef error fill:#FBE3D6,stroke:#C2410C,stroke-width:1px,color:#4A1A05
    class kafka,next decision
    class held_kafka,held_next store
    class dropped error
```

*Figure 1. L4 Detail -- DLQ cascade. Green ends are held, the orange end is the loss.* Up: [Pipeline](README.md).

Each entry that falls through and lands counts once in `dlq_cascade_fallthrough_total{from, to, reason}`: `from` is the backend that gave it up, `to` the one that took it, and `reason` is `write_refused` (the backend refused the write itself), `delivery_failed` (the broker refused it) or `ack_timeout` (no ack came in time, so it expired or was purged). A rising `reason="ack_timeout"` with `to="file"` is a broker outage the file backend is covering.

---

## Queue-admission semantics

`send` / `try_send` return as soon as the entry is on the in-memory
queue -- **not** when a backend has it. `flush` is the barrier that
says whether the backends took everything:

```rust
dlq.send(entry).await?;     // queued (non-blocking)
dlq.flush().await?;         // every entry queued before this call is
                            // written, and no write was refused
```

`flush()` returns once the drain has written every entry queued before
the call. It returns `Ok` only if every batch the drain wrote since the
previous `flush()` was accepted by a backend. That covers all three
write triggers: a full batch (`batch_size`), the `flush_interval_ms`
tick, and the batch the barrier itself writes.

If every backend refused a batch, the next `flush()` returns `Err(DlqError::File(..))`, and so does an entry the broker never acked that every backend after Kafka refused. Entries only the Kafka backend held that the broker refused or never acked, with no backend after Kafka to take them, return `Err(DlqError::Kafka(..))`, or `Err(DlqError::Refused(..))` when Kafka is the only backend and each was refused for its size ([The Kafka barrier](#the-kafka-barrier)). The drain does not retry refused entries. They are counted in `dropped()` and in `dlq_dropped_total{reason="backends_failed"}`.

A refusal is reported once. The first barrier the drain processes after
it returns the error, and the `flush()` after that starts clean. With
concurrent callers, the other barriers return `Ok`.

A `flush()` dropped before its ack, such as by a timeout around it, does
not consume the error. The next `flush()` returns it.

A caller that must know whether ITS entries are held, rather than whether
anything written since the last barrier was refused, uses
`write_confirmed(entries)`. The drain settles earlier writes with a
durable flush, writes those entries as a batch of their own, flushes
again, and answers that caller alone: a refusal of anyone else's write
stays for the next `flush()`, and this caller's refusal goes to this
caller only. A loss reported to this caller is not counted in `dropped()`,
since the caller still holds the entries. A Kafka backend that purged
entries it has not heard back about yet fails the confirmed write. The
pipeline's `with_dlq` writes each block's dead letters this way.

An error from `write_confirmed` does not say whether a retry can land the entries, and a caller holding a source acknowledgement needs to know. `refusal(&entry)` answers it before the write, per entry: `Some(DeadLetterReason::TooLarge { bytes, limit })` when no backend can ever hold the entry, `None` otherwise. Only a Kafka backend has a ceiling, its producer's `message.max.bytes` less 128 bytes of framing, measured against the entry as written, where a binary or truncated payload grows by a third as base64. A file or HTTP backend beside Kafka takes what Kafka rejects, so such a DLQ rejects nothing.

`screen(entries)` runs `cap` and `refusal` over `(entry, tag)` pairs and splits them into `writable` and `refused`, each entry kept with its tag. Pass `writable` to `write_confirmed`, and settle or count each `Refused { entry, reason, tag }` your own way.

A broker or topic ceiling below the producer's `message.max.bytes` is not seen by `refusal`: the broker rejects the entry after the write. Where Kafka is the only backend, `write_confirmed` then returns `Err(DlqError::Refused(refused))` when that is the only loss the barrier found ([The Kafka barrier](#the-kafka-barrier)). `refused.contains(&entry)` names the caller's entries among them, given each as it was written, so passed through `cap`. A backend holds every other entry of the write. Keep the three ceilings in step all the same ([../transport/backends.md](../transport/backends.md)).

So a caller holding a source acknowledgement:

- leaves a refused entry out of the write, releases it `Dropped`, and counts it, since no retry can land it
- does the same for each of its entries a `Refused` answer names, and releases the rest `Rejected`
- holds the block and writes the rest again on any other error, since those can clear: a broker down, a timeout, a full disk
- releases `Errored` only on `DlqError::Closed`, when the drain has exited

What "accepted" means depends on the backend:

| Backend | Accepted means |
| --------- | ---------------- |
| File | Written to the kernel page cache, so power loss before write-back can still lose it. With `file.durable: true` each batch is synced to disk first |
| Kafka | Acknowledged by the broker, under the producer's `acks` setting. The barrier waits up to `kafka.send_timeout_ms` -- see [The Kafka barrier](#the-kafka-barrier) |
| HTTP | The endpoint returned a 2xx status. The barrier adds no wait: the write waited for the response |

An entry refused at admission (`try_send` returning `QueueFull`) never
reached the queue, so `flush()` does not cover it -- `dropped()` does.

For at-least-once handling, `flush().await` before treating a dead
letter as safe, and read `Err` as "entries written since the last flush
were lost". Most callers don't need to -- DLQ delivery is best-effort
by design and the drain will eventually write.

`try_send` returns `Err(DlqError::QueueFull)` immediately when the
in-memory queue is full (`Overflow::Drop`). The drop counter is
incremented for visibility -- the caller decides whether to log,
escalate, or proceed.

---

## Shutdown

The drain finishes its in-flight batch, drains the remaining queue,
then exits. Triggered by either:

- `CancellationToken::cancel()` passed to `spawn`, or
- All `Dlq` handles dropped (channel closes naturally).

Then `Dlq::shutdown().await` joins the drain task. Idempotent -- safe
to call from any clone.

Before it exits the drain waits for the Kafka backend's acks the way a `flush()` does: up to `kafka.send_timeout_ms`, plus up to 5 s when it has to purge. Dropping the producer afterwards discards whatever it still holds, so first the drain hands every entry only Kafka held that the broker refused or never acked to the backend after Kafka in `Cascade`, and counts what no backend took in `dropped()` and `dlq_dropped_total{reason="backends_failed"}`. `shutdown()` returns `Ok` either way, so a caller that needs the loss as an `Err` calls `flush()` before it.

The count lands only if the drain gets to finish. Await `shutdown()`, or keep the runtime up until the drain exits: a drain dropped mid-wait counts nothing.

---

## Entry format

Each entry is one JSON object, a DFE event a loader can land in a DLQ table:

```json
{
  "timestamp": 1762740000000,
  "service": "loader",
  "reason": "invalid IP address 'lambda.amazonaws.com'",
  "attempts": 0,
  "destination": "acme.aws_cloudtrail",
  "source": {"topic": "dfe.aws-cloudtrail_land", "partition": 0, "offset": 42},
  "_org_id": "acme",
  "_source": "aws-cloudtrail",
  "_json": {"_org_id": "acme", "_source": "aws-cloudtrail", "sourceIPAddress": "lambda.amazonaws.com"}
}
```

- A payload that is one whole, valid JSON object, at most 63 levels deep, goes under `_json` trimmed, with the line breaks between its tokens turned to spaces so a file line holds one entry. Its `_org_id`, `_source`, `_timestamp_received` and `_tags` are copied beside it. The entry then nests at most 64 deep, which a loader parses.
- Any other payload goes under `_raw`, byte for byte: valid UTF-8 as text, unless its JSON escapes would make it longer than base64, and binary or truncated bytes as base64 with `"_raw_encoding": "base64"`.
- A deeper object keeps its header and adds `"_raw_reason": "depth"`. A truncated object keeps the header fields read before the cut. A header value nested past 63 levels, or one that would push the payload and header past `max_payload_bytes`, is left out and named in `header_dropped`.
- `timestamp` is when the entry was made, in epoch milliseconds. `truncated`, `original_bytes`, `header_dropped`, `destination` and `source` appear only when set.

---

## Payload cap

A dead letter is often in the DLQ because it was too large, and a cut payload is written as base64, a third larger again, so a Kafka backend would refuse it the same way. So every send cuts a payload over `max_payload_bytes` (default 512 KiB, `DEFAULT_MAX_PAYLOAD_BYTES`) to that length, on every backend, and the entry has `"truncated": true` and `"original_bytes"`, the length it had. Each cut counts in `dlq_payload_truncated_total`. Set `max_payload_bytes: null` to keep every payload whole, for a file DLQ that is replayed, say.

The copied header shares the cap with the payload, whole or cut. A payload that fits keeps all its bytes and the header values take what is left, so a header copy is dropped before a payload that fits is cut. 512 KiB base64'd is 699,052 bytes, under Kafka's and librdkafka's default `message.max.bytes`, and `_raw` never takes more than the base64 of its payload, so an entry's payload and header stay within that, its other fields aside.

---

## Configuration

```yaml
dlq:
  enabled: true
  mode: cascade
  queue_capacity: 10000         # in-memory mpsc bound
  batch_size: 256                # drain coalescence
  flush_interval_ms: 100         # partial-batch flush
  max_payload_bytes: 524288      # longer payloads are cut and marked truncated; null keeps them whole
  file:
    enabled: true
    path: /var/spool/scalo/dlq   # the service name is appended as a subdirectory
    rotation: hourly             # hourly | daily | never, by local time
    max_age_days: null           # null: 30, or no limit under naming: numbered
    compress_rotated: {codec: gzip}  # none, gzip or zstd for all but the six newest rotated files
    max_bytes: null              # rotate before a batch that would pass this many bytes
    max_files: null              # rotated files kept; null: no count limit
    naming: stamped              # stamped | numbered: dlq.ndjson.1 newest, with compress_rotated none
    durable: false               # sync each batch and the folder after a rotation
    file_mode: null              # files created, before the umask; null: 0666. Unix only
    dir_mode: null               # folders created, before the umask; null: 0777. Unix only
  kafka:                         # dlq-kafka feature
    enabled: true
    routing: per_table           # per_table | common
    topic_suffix: .dlq
    common_topic: errors.dlq     # unset: <service>.dlq, the service Dlq::spawn is given
    send_timeout_ms: 5000        # ack wait for flush() and shutdown; the purge after it adds up to 5 s
  http:                          # dlq-http feature
    enabled: false
    endpoint: https://dlq.example/ingest
```

---

## API surface

| Item | Purpose |
| ------ | --------- |
| `Dlq::disabled()` | No-op handle -- `send` succeeds and nothing is written. Each routed entry is counted in `dropped()`, emitted as `dlq_dropped_total{reason="disabled"}`, and logged at ERROR (rate-limited) |
| `Dlq::spawn(config, service_name, kafka_config, shutdown)` | Build backends, spawn drain, return cloneable handle |
| `try_send(entry) -> Result<(), DlqError>` | Non-blocking queue submission, `QueueFull` on overflow |
| `send(entry).await` | Async submission that awaits queue space |
| `send_batch(entries).await` | Queue many entries (drain coalesces) |
| `flush().await` | Barrier -- wait until every entry queued before this call is written, and acked where the backend is Kafka. `Err(File)` if any batch written since the previous flush was refused by every backend, `Err(Kafka)` if Kafka lost entries only it held, `Err(Refused)` if Kafka is the only backend and refused each of those for its size (see [Queue-admission semantics](#queue-admission-semantics)) |
| `write_confirmed(entries).await` | Write these entries as a batch of their own and answer whether a backend holds them, to this caller alone. `Err(Refused(refused))` names the entries no backend will ever hold (see [Queue-admission semantics](#queue-admission-semantics)) |
| `cap(entry)` | The entry as the DLQ writes it: payload and copied header held within `max_payload_bytes`. Every send applies it, so call it only before `refusal` |
| `refusal(&entry)` | Why no backend can ever hold this entry, or `None`: the permanent refusal a held source releases `Dropped` (needs `transport`). It judges the entry it is given, so pass it through `cap` first |
| `screen(entries)` | `cap` then `refusal` over `(entry, tag)` pairs, split into `Screened { writable, refused }` with each tag kept (needs `transport`) |
| `shutdown().await` | Stop the drain and join it. The drain first waits for Kafka acks and counts what none confirmed in `dropped()` (see [Shutdown](#shutdown)) |
| `is_enabled() / mode() / pending() / dropped()` | Introspection -- `dropped()` totals queue overflow (`dlq_dropped_total{reason="overflow"}`) + disabled-DLQ sends + batches every backend refused + Kafka entries a barrier or the shutdown found lost (`dlq_dropped_total{reason="backends_failed"}` + rate-limited ERROR). A loss `write_confirmed` returns to its caller is in none of them |
| `DlqEntry::new(service, reason, payload)` + `.with_destination(...)`, `.with_source(...)`, `.with_attempts(...)`, `.truncate_to(max_bytes)` | Entry builder |
| `DlqSource::kafka(topic, partition, offset)` | Provenance for the entry |
| `DlqBackend` (enum) | `File / Kafka / Http` -- feature-gated variants |
| `DlqMode` | `Cascade / FanOut / FileOnly / KafkaOnly` |
| `DlqError` | `Io / Serialization / File / Kafka / BackendError / AllBackendsFailed / NotConfigured / QueueFull / Closed / Refused` |
| `RefusedEntries` | What `DlqError::Refused` carries: `len()`, and `contains(&entry)` for an entry as the DLQ wrote it |

`Dlq` is `Clone` -- clones share the same drain. The single-owner
shutdown handle lives inside `Arc<AsyncMutex<Option<...>>>` so any
clone can call `shutdown()`.

---

## Source

- [`../../src/dlq/mod.rs`](../../src/dlq/mod.rs)
- [`../../src/dlq/orchestrator.rs`](../../src/dlq/orchestrator.rs) -- `Dlq`, `DlqDrain`, cascade/fan-out dispatch
- [`../../src/dlq/backend.rs`](../../src/dlq/backend.rs) -- `DlqBackend` enum
- [`../../src/dlq/config.rs`](../../src/dlq/config.rs)
- [`../../src/dlq/entry.rs`](../../src/dlq/entry.rs) -- `DlqEntry`, `DlqSource`
- [`../../src/dlq/file.rs`](../../src/dlq/file.rs)
- [`../../src/dlq/kafka.rs`](../../src/dlq/kafka.rs)
- [`../../src/dlq/http.rs`](../../src/dlq/http.rs)

---

## Related

- [tiered-sink.md](tiered-sink.md) -- common upstream: its caller routes the sink's `SpoolFull`, `Sink` (fatal) and `DeadLetter` errors here, and its drain writes here with `with_dlq`
- [sink-stack.md](sink-stack.md) -- hands back the records its sender dead-letters, for the caller to write here
- [batch-engine.md](batch-engine.md) -- parse errors and pre-route DLQ outcomes flow here
- [../transport/README.md](../transport/README.md) -- Kafka backend reuses `KafkaConfig`
- [../transport/filter-engine.md](../transport/filter-engine.md) -- wire-level filter drains DLQ entries here
- [../feature-flags.md](../feature-flags.md) -- `dlq`, `dlq-kafka`, `dlq-http`
- [../auto-wiring.md](../auto-wiring.md)
- [../architecture.md](../architecture.md)
