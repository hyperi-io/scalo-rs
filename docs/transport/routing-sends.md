# Routed sends

The send forms a `RoutedSender` has beyond a plain `send`: a destination name apart from the wire key, fan-out to several destinations, and whole batches. The route table and the rest of the API are in [routing.md](routing.md).

---

## Named destinations, and the wire key

`send` uses ONE string for both the route lookup and the backend's wire destination, which fits a table keyed by topic. When the destination NAME is not the wire key -- a destination called `loader` whose Kafka topic is `orders_land`, computed per record -- pass the two separately:

```rust
sender.send_to("loader", "orders_land", payload).await;
```

On gRPC the key is the metadata routing key and the endpoint came from the route's config, so the same call works unchanged on both transports. That is what lets one match rule compile to a topic on the bus and an endpoint on the direct transport.

---

## Fan-out

A rule's destination may be a LIST. `send_fanout` delivers one payload to every named destination and is acknowledged only when every one has accepted -- this is how one record reaches two sinks without a broker in the path:

```rust
sender.send_fanout(&["loader", "archiver"], "orders_land", payload).await;
```

The first `Backpressured`/`Fatal` short-circuits and is returned, so the caller retries the whole fan-out and re-delivers to whichever destinations accepted: at-least-once, duplicates never loss -- the same contract as `send_batch`'s per-record fallback. An empty list is `Ok`.

A destination that answers `Reject` doesn't stop the others, and the answer is the first `Reject`. A later `Backpressured`, `RetryAfter` or `Fatal` is returned in its place, and the retry finds the `Reject` again.

Destinations are sent to in turn. Sending to all at once is a parked design, see [parallel-fanout.md](parallel-fanout.md).

---

## Batches

`send_batch` groups a block by the route each record's `key` resolves to and hands each group to its sender in ONE call, so a routed block keeps whatever native batch the backend has -- gRPC's single `RouteBatch` and its all-or-nothing acceptance -- instead of degrading to one `send` per record.

Order is preserved within a group, and every record is counted on its own route's metrics exactly as `send` counts it. Two things follow from grouping that the per-record default cannot give you: an unroutable record fails the whole block with nothing sent (the routing is deterministic, so a retry would re-deliver the same prefix and fail again forever), and a `Backpressured`/`Fatal` short-circuits at group granularity -- the failing destination's result is the block's result, groups after it stay unsent for the caller's retry. An empty block is `Ok`.

`send_batch_fanout` is the batch form of `send_fanout`: the whole block to every named destination, one call each. A lone record goes on past a `Reject` as a payload does. A rejected block of several records stops there, and the caller sends its records again by themselves.

`send_fanout_resumable(&dests, key_for, payload, &mut taken)` lets a retry skip the destinations that already accepted. `key_for` gives each destination its own wire key, and `taken` holds the destinations that answered `Ok`. A pass sends to every destination not taken unless one is `Fatal`, and answers with the first that applies: `Fatal`, then the longest `RetryAfter` or `Backpressured`, then one `Reject` naming every destination that refused, then `FilteredDlq`. A refusing or dead-lettering destination stays out of `taken` and answers the same on a retry, so a pass that stops early doesn't lose the refusal.

```rust
sender.send_batch(&workbatch.records).await;
sender.send_batch_fanout(&["loader", "archiver"], &workbatch.records).await;
```

---
