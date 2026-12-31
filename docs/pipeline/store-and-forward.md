# Store and Forward

`StoreForward` is for a relay whose link to the next hop can be down for hours. `store` returns `Ok` once its records, if any, are synced to disk. The relay sends them on in order and removes them once the far end has stored them. It needs the `spool` and `transport` features.

A [tiered sink](tiered-sink.md) is the other way round: it sends first and uses the disk when that fails.

---

## Use

```rust
use std::sync::Arc;
use scalo::spool::{StoreForward, StoreForwardConfig};

let config = StoreForwardConfig::new("/var/lib/relay/queue");
let relay = StoreForward::open(&config, Arc::new(sender)).await?;

// In the receive loop: answer upstream once this returns Ok.
relay.store(&batch.records).await?;
```

`sender` is any `TransportSender` whose `Ok` means stored: Kafka with `acks` `all` (with 1, a leader that fails can lose records), gRPC to an armed receiver with `acknowledgements.enabled` ([acknowledgements.md](acknowledgements.md)), or OTLP ([otlp.md](../transport/otlp.md)) or HTTP ([http-counted-answer.md](../transport/http-counted-answer.md)) with `stored_count` set.

A gRPC receiver without both and a plain OTLP collector can answer `Ok` with the records in memory alone, and a crash there loses them. A record that a `drop` rule in `filters_out` matches is `Ok` too, so it leaves the disk unsent, and only `stored_count` rejects such a rule. A scalo receiver also confirms a record that its own rules dropped or dead-lettered. The warning at open catches none of these. It covers only a sender whose `confirms_delivery` is `None`, which Kafka, gRPC, OTLP and HTTP with `stored_count` never answer. A sender with a `dlq` rule in `filters_out` doesn't open, because a relay has no dead-letter queue.

---

## What it does with each answer

The sender's answer for a block decides where its records go:

| The sender answers | The records |
| --- | --- |
| `Ok` | leave the disk |
| `RetryAfter` | stay and go again after the wait it names, no shorter than `retry_ms` and no longer than `max_retry_ms` (30 s by default) |
| `Backpressured`, `Fatal` | stay and go again after a wait, in half the block if the answer was slow |
| no answer in time | stay and go again in half the block |
| `Reject` or `FilteredDlq` of several | stay and go again in halves until one is left |
| `Reject` of one as too large, or its `FilteredDlq` | goes to a `corrupt-*` folder in the path, because it can never be sent |
| any other `Reject` of one | stays and holds the queue |
| nothing, because the sender can't take the record | goes to a `corrupt-*` folder too |
| nothing, because its own filter picks a record for a dead-letter queue | stays and holds the queue |

Any other `Reject` holds the queue because a wrong credential or a bad proxy can look like one. The records before a rejected one are stored first, in order. Those behind it follow once it's set aside and wait while it holds the queue. If all of them are taken in smaller blocks, the block was too large. Later blocks are kept to half the size that was too large, or to the largest that went if that's more.

After ten `RetryAfter`, `Backpressured`, `Fatal` or missing answers in a row, in any mix, a block goes again in halves. A sender that posts each record by itself stores those before a rejected one at every try, and this ends that. Once the whole block is stored, the next has its old size, unless slow answers or a size limit made it smaller.

One record that isn't answered in time gets up to 4 times `send_timeout_ms`. 16 blocks stored in a row double the block again.

An entry damaged on disk goes to a `corrupt-*` folder too, and the queue goes on with the next one. Where its length is damaged, the rest of its segment goes with it ([spool-hold.md](spool-hold.md)). A read that fails, such as on a volume that is away, holds the queue for a minute first.

Delivery is at least once. A restart sends again what the far end stored and this side hadn't removed.

---

## Readiness

With the `health` feature, the `store_forward` component follows the disk. A full disk, a failed write or a block that would pass `max_size_bytes` is an error to the caller and makes the service unready. It's checked each second until the disk and the limit have room for a full block again. A failed sync is an error too, though its records can still be sent. A disk that fails to read the front entry makes it unready until it can. A link that is down changes nothing here.

A Kafka sender has a component of its own, `transport:kafka`. An outage that starts once a broker has accepted the sender leaves it healthy. Before that it fails, so a relay restarted in an outage isn't ready. With `statistics.interval.ms` at 0 the sender can't tell and reads healthy. Refused credentials fail it too, and so does every destination topic missing. To stay in the Service through all of those, name it under [`health.report_only`](../core-pillars/health.md#report-only-components).

The `reserve` file in the path holds a full block and 64 KiB of the disk, so a record can be set aside on a full disk. It fills up again once there is room. If a record still can't be copied, the queue waits and tries again.

---

## Settings

Calls waiting for the disk hold four full blocks between them, and the next waits its turn. Every field of `StoreForwardConfig`:

| Setting | Default | |
| --- | --- | --- |
| `path` | `store-forward` | the queue's directory, on a volume that outlives the pod |
| `compress` | `true` | zstd on disk |
| `max_size_bytes` | - | stored bytes past which `store` fails, at least two blocks |
| `max_block_bytes` | 4 MiB | encoded bytes in a block, and in one `store`, at most 32 MiB |
| `send_timeout_ms` | 60000 | how long the far end has to store a block |
| `retry_ms`, `max_retry_ms` | 200, 30000 | first and longest wait before a block goes again |

A sender that does better with a few large blocks takes `StoreForward::open_gathering` in place of `open`:

```rust
use std::time::Duration;
use scalo::spool::Gather;

let gather = Gather::new(64 * 1024 * 1024, Duration::from_secs(60));
let relay = StoreForward::open_gathering(&config, Arc::new(sender), gather).await?;
```

A block goes once that many encoded bytes are synced, with the entries that fit in them. It goes sooner when that long has passed since its oldest records were synced. What the queue holds at open goes at once, and so does all of it while the disk takes no block. The bytes are from `max_block_bytes` to 64 MiB, at most half of `max_size_bytes`, and all in memory while they're sent.

---

## Metrics

With the `metrics` feature:

| Metric | |
| --- | --- |
| `store_forward_link_up` | 0 after a send or read that held the queue, 1 after the next block stored |
| `store_forward_oldest_seconds` | age of the oldest block on disk, 0 with none. It keeps rising while a block whose age is known can't be read. Otherwise it stays as it was, and after a restart it isn't there, so alert on `store_forward_link_up` as well |
| `store_forward_last_stored_timestamp_seconds` | when a block last left with `Ok`, one that a `drop` rule took included |
| `store_forward_set_aside_total{reason}` | kept aside: `refused`, `damaged` or `undecodable` |
| `spool_queue_depth` | entries on disk, one for each `store` of records and a few from disk checks |

The rest of the spool's series are in [spool-durability.md](spool-durability.md). `StoreForward::status` gives an app the same: the bytes and blocks that wait, disk checks included, the age of the oldest, when the last block left, what was kept aside and whether the link is up. Two relays in one process share these gauges, so read each one's `status()` instead. Alert on `store_forward_oldest_seconds` past the longest outage you allow for, and on any rise in `store_forward_set_aside_total`, `spool_quarantined_total` or `spool_segments_lost_total`. Only `spool_quarantined_total` counts a damaged tail cut off at open.
