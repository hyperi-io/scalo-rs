# DLQ

The DLQ (dead-letter queue) is the last-resort sink for messages the primary pipeline couldn't deliver -- parse errors, validation failures, persistent transport failure, `TieredSinkError::SpoolFull`, poison records. Every data-plane service shares one DLQ orchestrator built from cascade config.

The orchestrator is `Dlq` -- a clone-cheap handle over a `BackgroundSink`. Calling `send` queues the entry on an in-memory mpsc and returns. A drain task pulled out of the runtime loop coalesces queued entries into batches and writes to one or more backends. Callers never block on disk, Kafka, or HTTP I/O.

What a send promises is in [dlq-delivery.md](dlq-delivery.md). The Kafka backend's acknowledgement wait is in [dlq-kafka.md](dlq-kafka.md). The entry a backend writes is in [dlq-entry.md](dlq-entry.md).

---

## Three backends

The feature that turns each backend on, and where it stores entries.

| Backend | Feature | Storage |
| --- | --- | --- |
| File | `dlq` (always available) | NDJSON on disk, rotated and compressed |
| Kafka | `dlq-kafka` (needs `transport-kafka`) | A dedicated DLQ topic |
| HTTP | `dlq-http` (needs `reqwest`) | POST batched entries as NDJSON |

The file backend writes NDJSON to disk via the shared `io::NdjsonWriter`, rotated by time (`Hourly` default) or size, compressed after rotation (`compress_rotated`, gzip by default). The Kafka backend publishes to a dedicated DLQ topic -- per-table (`acme.auth` -> `acme.auth.dlq`) or single common topic (`<service>.dlq` unless `common_topic` names one).

A dead letter can hold the whole record, so its file and folder are private to the service's user (`0600` and `0700`). A log shipper under another user in the same group needs `file_mode: "0640"`, `dir_mode: "0750"` and a service umask that keeps the group's bits, such as `027`. A file or folder that already exists keeps its mode.

The files take 1 GiB in all by default, or twice `max_bytes` where that's more. At each rotation the oldest go first, and the live file rotates at an eighth of the limit unless `max_bytes` is set. `max_total_bytes` sets another limit, `0` turns it off, and with both `max_bytes` and `max_files` set those are the limit. `dlq_entries_deleted_total{limit}` counts each dead letter deleted with its file, by `age`, `count` or `size`, and a deletion for count or size logs a warning. A file damaged part way counts up to the damage, with a warning of its own. Alert on `size` and `count`: those went for want of room, perhaps before anyone read them. The counter needs the `metrics` feature.

After a refused write the file backend reopens its file on a later write, waiting 250 ms and doubling up to 30 s while writes keep failing. So a deleted file or a restored directory recovers without a restart. It never recreates a missing directory, because that could put the DLQ on the filesystem under an unmounted volume. While its file is missing, or another file sits at its path, it rejects writes, so none lands in a file nothing reads.

A write lands whole: one that fails is cut back off the file. Opening a DLQ file whose last line has no newline, as a crash mid-write leaves it, cuts that line off first, logs it at warn with `cut_bytes` and counts it in `file_writer_cut_bytes_total{writer="dlq"}`. Rotation, size limits, `durable` and file modes are the file transport's, see [backends-file.md](../transport/backends-file.md#rotation).

External rotation of the DLQ file (logrotate, say) is unsupported: the backend rotates it itself. If something renames the file and puts a new one at the path, writes are refused until the next reopen and land in neither file, so they report lost and count in `dropped()`.

Backends are concrete variants of a `DlqBackend` enum (static dispatch, no `Box<dyn>`, no `async-trait` macro). Adding a backend means extending the enum in scalo -- consumers never construct backend types directly.

---

## Modes

The `mode` key picks how the backends share an entry.

| Mode | Behaviour |
| --- | --- |
| `Cascade` (default) | Try backends in order, stop on the first that takes it |
| `FanOut` | Write every batch to every enabled backend |
| `FileOnly` | The file backend, no Kafka dependency |
| `KafkaOnly` | The Kafka backend |

`Cascade` tries Kafka, then File, then HTTP, and an entry the broker never acks goes on to the next. With `max_payload_bytes` unset, an entry with a payload Kafka would be given cut goes to File or HTTP first, and its start to Kafka as well ([payload cap](dlq-entry.md#payload-cap)). `FanOut` succeeds once every entry of the batch is in at least one backend. `http.enabled: true` adds the HTTP backend in every mode, so `FileOnly` and `KafkaOnly` then pass an entry their one backend refuses at the write on to HTTP, and Kafka is no longer the only backend. An entry the broker rejects later goes on to another backend in `Cascade` alone. In `KafkaOnly` it is lost and counted.

An HTTP endpoint that answers 413 to a batch gets it again in smaller requests. Where HTTP is the only backend running (a file backend that didn't start counts as none), a single entry it answers 413 to is dropped and counted, and the rest go on. `write_confirmed` names it in `Err(Refused)`, and a `flush` answers `Err(File)`. Beside another backend that entry stops the batch there, and a retry goes on from it. Beside Kafka alone, `write_confirmed` passes over one Kafka takes the start of ([payload cap](dlq-entry.md#payload-cap)). A redirect is followed when it sends the body again (307 or 308), and any other fails the batch.

Cascade is the production default -- Kafka primary, file fallback. An entry falls through to the file when the producer won't queue it (a full producer queue, or an entry `max_payload_bytes` leaves over its `message.max.bytes`), and when the producer queued it but the broker rejected it or never acked it. So an unreachable broker loses no dead letters while the file backend takes them, except one whose delivery report is still missing at shutdown, which counts as dropped. They land in the file at the next `flush()` or shutdown, which purge what is unacked, or at the next write once librdkafka has failed the delivery (`message.timeout.ms`, 300 s unless set). See [The Kafka barrier](dlq-kafka.md#the-kafka-barrier). FanOut copies each entry to every backend, but a write is confirmed once one of them has it, so it doesn't prove two copies.

In `Cascade` an entry Kafka does not hold, refused at the write or never acked by the broker, falls through to the next backend, and an entry no backend takes is counted as dropped.

```mermaid
flowchart LR
    accTitle: L4 Detail -- DLQ cascade
    accDescr: An entry Kafka queues and the broker acks is held by Kafka. An entry Kafka refuses, or the broker refuses, expires or has purged, goes to the later backends. If one takes it, it is held there, otherwise it is lost.

    kafka{"Kafka queues it,<br/>broker acks?"}
    held_kafka(["Held by Kafka"])
    next{"A later backend<br/>takes it?"}
    held_next(["Held"])
    dropped(["Lost"])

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

*Figure 1. L4 Detail -- DLQ cascade, for an entry Kafka is given whole. One it would be given cut goes to the later backend first. `send` and `flush` count a loss in `dropped()`, and `write_confirmed` returns it to its caller.* Up: [L4 Detail -- Pipeline stages](README.md).

Each entry that falls through and lands counts once in `dlq_cascade_fallthrough_total{from, to, reason}`: `from` is the backend that gave it up, `to` the one that took it, and `reason` is `write_refused` (the backend refused the write itself), `delivery_failed` (the broker refused it) or `ack_timeout` (no ack came in time, so it expired or was purged). A rising `reason="ack_timeout"` with `to="file"` is a broker outage the file backend is covering.

---

## Backends that cannot start

A backend that cannot start is left out, and the others run. On a read-only root filesystem the file backend's default `file.path` under `/var/spool` cannot be created, so a `Cascade` DLQ runs on Kafka alone, with a WARN and a count in `dlq_backend_start_failures_total{backend="file"}`. Mount a writable volume at `file.path` to keep the fallback: `DeploymentContract::with_dlq` adds it to the contract's writable paths.

When files are the only backend of the config, `Dlq::spawn` opens the file and returns `Err(DlqError::File(..))` if it can't. Fail the start on it: an app that runs without a DLQ instead drops the records this one holds.

With no backend running otherwise (no file, and no `KafkaConfig` given), the DLQ stays enabled and logs an ERROR at start. `write_confirmed` then returns `Err(DlqError::AllBackendsFailed(..))`, so a caller holding a source acknowledgement keeps it. The pipeline retries the block until its hold deadline or shutdown, then releases it `Errored`. `send` and `try_send` hold no acknowledgement, so they count the entry in `dropped()` as a disabled DLQ does.

`DlqConfig::validate()` rejects a config that can never start a backend, such as `mode: kafka_only` with HTTP off in a build without `dlq-kafka`, a lone file backend with `naming: numbered` and gzip, or a lone HTTP one on an `https://` endpoint with a client certificate and no key. Call it at the end of `load_config`, after `apply_flat_env`, so `config-check` and startup both report it:

```rust
config.dlq.validate().map_err(|e| CliError::Config(e.to_string()))?;
```

`Dlq::spawn` rejects only the lone file backend.

---

## Configuration

```yaml
dlq:
  enabled: true
  mode: cascade
  queue_capacity: 10000         # entries that wait for the drain
  max_queued_bytes: 67108864     # bytes that wait or are being written, 0 for no limit
  batch_size: 256                # drain coalescence
  flush_interval_ms: 100         # partial-batch flush
  # max_payload_bytes: 524288    # unset cuts only what Kafka is given; a number cuts everywhere, null nowhere
  file:
    enabled: true
    path: /var/spool/scalo/dlq   # the service name is appended as a subdirectory
    rotation: hourly             # hourly | daily | never, by local time
    max_age_days: null           # null: 30, or no limit under naming: numbered
    compress_rotated: {codec: gzip}  # none, gzip or zstd for all but the six newest rotated files
    max_bytes: null              # rotate before a write that would pass this many bytes
    max_files: null              # rotated files kept; null: no count limit
    max_total_bytes: null        # every file together; null: 1 GiB, or twice max_bytes where that's more, none with max_bytes and max_files set; 0: no limit
    naming: stamped              # stamped | numbered: dlq.ndjson.1 newest, with `compress_rotated: {codec: none}`
    durable: false               # sync each batch and the folder after a rotation
    file_mode: null              # files created, before the umask; null: 0600. Unix only
    dir_mode: null               # folders created, before the umask; null: 0700. Unix only
  kafka:                         # dlq-kafka feature
    enabled: true
    routing: per_table           # per_table | common
    topic_suffix: .dlq
    common_topic: errors.dlq     # unset: <service>.dlq, the service Dlq::spawn is given
    send_timeout_ms: 5000        # ack wait for flush() and shutdown; the purge after it adds up to 5 s, a resend doubles both
  http:                          # dlq-http feature
    enabled: false
    endpoint: https://dlq.example/ingest
    timeout_secs: 30             # request timeout
    tls: {}                      # client TLS for an https endpoint, see ../api/tls.md
```

An app layers flat env names over this section with `self.dlq.apply_flat_env("MY_APP_DLQ")` in its `ApplyFlatEnv` impl. Each name is the field path in capitals with underscores, so `MY_APP_DLQ_FILE_PATH` sets `file.path` and `MY_APP_DLQ_KAFKA_ROUTING` sets `kafka.routing`. An enum takes its snake-case name, and an unset or empty variable leaves the loaded value. `compress_rotated`, `file_mode`, `dir_mode` and `http.tls` stay in the cascade.

---

## API surface

The methods and types of `Dlq`, with the longer notes after the table.

<details>
<summary>API surface table</summary>

| Item | Purpose |
| --- | --- |
| `Dlq::disabled()` | No-op handle, nothing is written |
| `Dlq::spawn(config, service_name, kafka_config, shutdown)` | Build backends, spawn drain, return handle |
| `try_send(entry) -> Result<(), DlqError>` | Non-blocking queue submission |
| `send(entry).await` | Async submission that awaits queue space |
| `send_batch(entries).await` | Queue many entries (drain coalesces) |
| `flush().await` | Barrier until every queued entry is written |
| `write_confirmed(entries).await` | Write entries as a batch of their own |
| `cap(entry)` | The entry as the DLQ writes it |
| `refusal(&entry)` | Why no backend can hold this entry, or `None` |
| `screen(entries)` | `cap` then `refusal` over `(entry, tag)` pairs |
| `place_confirmed(entries, give_up, abandon).await` | `screen`, then `write_confirmed` retried until the hold ends |
| `shutdown().await` | Stop the drain and join it |
| `is_enabled() / mode() / pending() / dropped()` | Introspection |
| `DlqEntry::new(service, reason, payload)` | Entry builder |
| `DlqSource::kafka(topic, partition, offset)` | Provenance for the entry |
| `DlqBackend` (enum) | `File / Kafka / Http`, feature-gated variants |
| `DlqMode` | `Cascade / FanOut / FileOnly / KafkaOnly` |
| `DlqError` | The error type |
| `RefusedEntries` | What `DlqError::Refused` carries |

</details>

`Dlq::disabled()` makes `send` succeed. Each routed entry is counted in `dropped()`, emitted as `dlq_dropped_total{reason="disabled"}`, and logged at ERROR (rate-limited). `try_send` returns `QueueFull` on overflow.

`flush().await` waits until every entry queued before this call is written, and where the backend is Kafka acked or given up on. A report still missing after the purge isn't an error here, so use `write_confirmed` before releasing a source. It returns `Err(File)` if every backend rejected a batch written since the previous flush, or an HTTP-only DLQ's endpoint found an entry too large, `Err(Kafka)` if Kafka lost entries only it held, and `Err(Refused)` if Kafka is the only backend and rejected each of those for its size (see [Queue-admission semantics](dlq-delivery.md#queue-admission-semantics)).

`write_confirmed(entries).await` writes these entries as a batch of their own and answers whether a backend holds them, to this caller alone. `Err(Refused(refused))` names the entries no backend will ever hold (see [Confirmed writes](dlq-delivery.md#confirmed-writes)).

`cap(entry)` gives the entry as the DLQ writes it: payload and copied header held within `max_payload_bytes`. With that unset it cuts only where Kafka is the only backend. Every send applies it, so call it only before `refusal`. `refusal(&entry)` says why no backend can ever hold this entry, or `None`: the permanent refusal a held source releases `Dropped` (needs `transport`). It judges the entry it is given, so pass it through `cap` first. `screen(entries)` runs `cap` then `refusal` over `(entry, tag)` pairs, split into `Screened { writable, refused }` with each tag kept (needs `transport`).

`shutdown().await` stops the drain and joins it. The drain first waits for Kafka acks and counts what none confirmed in `dropped()` (see [Shutdown](dlq-delivery.md#shutdown)).

`dropped()` totals queue overflow (`dlq_dropped_total{reason="overflow"}`) + disabled-DLQ sends + batches every backend rejected + entries an HTTP-only DLQ's endpoint found too large + Kafka entries a barrier or the shutdown found lost (`dlq_dropped_total{reason="backends_failed"}` + rate-limited ERROR). A loss `write_confirmed` returns to its caller is in none of them.

`DlqEntry::new` takes `.with_destination(...)`, `.with_source(...)`, `.with_attempts(...)` and `.truncate_to(max_bytes)`. `DlqError` is one of `Io`, `Serialization`, `File`, `Kafka`, `BackendError`, `AllBackendsFailed`, `NotConfigured`, `NoBackend`, `QueueFull`, `Closed` or `Refused`. `RefusedEntries` has `len()`, and `contains(&entry)` for an entry as the DLQ wrote it.

`Dlq` is `Clone` -- clones share the same drain. The single-owner shutdown handle lives inside `Arc<AsyncMutex<Option<...>>>` so any clone can call `shutdown()`.

---

## Related

- [dlq-delivery.md](dlq-delivery.md) -- queue admission, flush, confirmed writes and shutdown
- [dlq-kafka.md](dlq-kafka.md) -- the Kafka backend's acknowledgement barrier
- [dlq-entry.md](dlq-entry.md) -- the entry format and the payload cap
- [tiered-sink.md](tiered-sink.md) -- common upstream: its caller routes the sink's `SpoolFull`, `Sink` (fatal) and `DeadLetter` errors here, and its drain writes here with `with_dlq`
- [sink-stack.md](sink-stack.md) -- hands back the records its sender dead-letters, for the caller to write here
- [batch-engine.md](batch-engine.md) -- parse errors and pre-route DLQ outcomes flow here
- [../transport/README.md](../transport/README.md) -- Kafka backend reuses `KafkaConfig`
- [../transport/filter-engine.md](../transport/filter-engine.md) -- wire-level filter drains DLQ entries here
- [../feature-flags.md](../feature-flags.md) -- `dlq`, `dlq-kafka`, `dlq-http`
- [../auto-wiring.md](../auto-wiring.md)
- [../architecture.md](../architecture.md)
- [`../../crates/scalo/src/sub/dlq/mod.rs`](../../crates/scalo/src/sub/dlq/mod.rs)
- [`../../crates/scalo/src/sub/dlq/orchestrator.rs`](../../crates/scalo/src/sub/dlq/orchestrator.rs) -- `Dlq`, `DlqDrain`, cascade/fan-out dispatch
- [`../../crates/scalo/src/sub/dlq/backend.rs`](../../crates/scalo/src/sub/dlq/backend.rs) -- `DlqBackend` enum
- [`../../crates/scalo/src/sub/dlq/config.rs`](../../crates/scalo/src/sub/dlq/config.rs)
- [`../../crates/scalo/src/sub/dlq/entry.rs`](../../crates/scalo/src/sub/dlq/entry.rs) -- `DlqEntry`, `DlqSource`
- [`../../crates/scalo/src/sub/dlq/file.rs`](../../crates/scalo/src/sub/dlq/file.rs)
- [`../../crates/scalo/src/sub/dlq/kafka.rs`](../../crates/scalo/src/sub/dlq/kafka.rs)
- [`../../crates/scalo/src/sub/dlq/http.rs`](../../crates/scalo/src/sub/dlq/http.rs)

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### The Kafka barrier

The Kafka barrier moved to [dlq-kafka.md](dlq-kafka.md#the-kafka-barrier).

### Queue-admission semantics

Queue-admission semantics moved to [dlq-delivery.md](dlq-delivery.md#queue-admission-semantics).

### Shutdown

Shutdown moved to [dlq-delivery.md](dlq-delivery.md#shutdown).

### Entry format

The entry format moved to [dlq-entry.md](dlq-entry.md#entry-format).

### Payload cap

The payload cap moved to [dlq-entry.md](dlq-entry.md#payload-cap).

### Source

The source links moved to [Related](#related).
