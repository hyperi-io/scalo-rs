# Store and Forward

`StoreForward` is for a relay whose link to the next hop can be down for hours. It syncs each block of records to disk before its caller is answered, sends them on in order, and removes them once the far end has stored them. It needs the `spool` and `transport` features.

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

`sender` is any `TransportSender` whose `Ok` means stored: Kafka, gRPC to an armed receiver ([acknowledgements.md](acknowledgements.md)), or OTLP with `stored_count` set ([otlp.md](../transport/otlp.md)). A gRPC receiver that isn't armed and a plain OTLP collector can answer `Ok` with the records in memory alone, and a crash there loses them. A sender that confirms nothing logs a warning at open. One with a `dlq` rule in `filters_out` doesn't open, because a relay has no dead-letter queue.

---

## What it does with each answer

The sender's answer for a block decides where its records go:

| The sender answers | The records |
| --- | --- |
| `Ok` | leave the disk |
| `Backpressured`, `RetryAfter`, `Fatal` | stay, and the block goes again after a wait |
| no answer in time | stay, and go again in half the block |
| `Reject` or `FilteredDlq` of several | stay, and go again in halves until one is left |
| `Reject` of one as too large, or its `FilteredDlq` | goes to a `corrupt-*` folder in the path, because its size is all that's left |
| any other `Reject` of one | stays, and holds the queue |
| nothing, because its own filter picks a record for a dead-letter queue | stays, and holds the queue |

Any other `Reject` holds the queue because a wrong credential or a bad proxy can look like one. The records beside one that was rejected are stored as usual, once and in order. If each of them is taken on its own, the block was too large, and later ones are kept to the size that went.

One record that isn't answered in time gets up to 4 times `send_timeout_ms`. 16 blocks stored in a row double the block again.

An entry damaged on disk goes to a `corrupt-*` folder too, and the queue goes on with the next one. Where its length is damaged, the rest of its segment goes with it ([spool-hold.md](spool-hold.md)). A read that fails, such as on a volume that is away, holds the queue for a minute first.

Delivery is at least once. A restart sends again what the far end stored and this side hadn't removed.

---

## Readiness

The `store_forward` health component follows the disk. A full disk or a failed write is an error to the caller and makes the service unready, and it is checked each second until it takes writes again. A disk that fails to read the front entry makes it unready until it can. A link that is down changes nothing here, so a relay stays in its Service through an outage.

A record can still be set aside on a full disk. The `reserve` file in the path holds a full block and 64 KiB for it, and fills up again once there is room.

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

---

## Metrics

With the `metrics` feature:

| Metric | |
| --- | --- |
| `store_forward_link_up` | 0 while blocks aren't stored, or the queue can't be read |
| `store_forward_set_aside_total{reason}` | kept aside: `refused`, `damaged` or `undecodable` |
| `spool_queue_depth` | blocks on disk |

The rest of the spool's series are in [spool-durability.md](spool-durability.md). Alert on `spool_queue_depth` growing, and on any rise in `store_forward_set_aside_total` or `spool_quarantined_total`. The second alone counts a damaged tail cut off at open.
