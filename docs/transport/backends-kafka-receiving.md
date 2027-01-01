# Receiving from Kafka

How `recv`, `commit` and acknowledgements behave on the Kafka transport. Setup is in [backends-kafka.md](backends-kafka.md) and outages are in [backends-kafka-outages.md](backends-kafka-outages.md).

---

## Receiving and committing

- Cancellation safety: `recv` polls on tokio's blocking pool, so a loop on it never holds a runtime worker. It is safe to drop at any `.await`, including its outage backoff and the wait after a repeated consumer rebuild: a poll still running when `recv` is dropped is kept, and the next `recv` returns its records, or an empty batch when the client it polled has been rebuilt since and the poll failed.
- Idle wait: with nothing queued, `recv` waits up to 50 ms for a record, then returns an empty batch.
- `close()`: stops receiving and keeps the consumer's group membership, so the final commit a service makes after closing its source lands. Dropping the transport leaves the group. A leave that takes over 10 s is logged and the client stays open until the process ends, so a stop doesn't hang on it.
- `is_healthy()`: `false` after `close()`, for a fenced static member, and from a failed consumer rebuild, or a second one within 5 minutes with no record between, until a record arrives or the rebuilt client has run 5 minutes with no fatal error. It is `false` while a broker rejects the transport's credentials or TLS setup and none has yet accepted them (see [Refused credentials](backends-kafka-outages.md#refused-credentials)), and while a topic is missing (see [Broker outages](backends-kafka-outages.md#broker-outages)). Any other broker outage or receive error does not flip it.
- `/readyz`: the `transport:kafka` health check (`health` feature, which `cli-service` pulls) is `is_healthy()` plus first contact. It is unhealthy from construction until a broker first accepts the client: a broker `UP` in the client's statistics, a delivered record or a received one. A pod whose Kafka is unreachable at start is never ready, while `is_healthy()` and `healthcheck()` report no fault, so a boot probe does not fail on a broker slow to answer. With `statistics.interval.ms: 0` on every client of the transport, nothing reports a broker `UP`, so an idle client could never be proven: the check does not wait for first contact and is `is_healthy()` throughout.
- Group protocol: `classic` unless `consumer_protocol: consumer` opts in to KIP-848, and `group_protocol()` reports the one in use. A consumer librdkafka flags fatal is rebuilt by the next `recv`, as `classic` when the broker refused KIP-848, except a fenced static member, which is not. See [../kafka-consumer.md](../kafka-consumer.md).
- `commit()`: synchronous (`CommitMode::Sync`) on tokio's blocking pool, so a broker rejection reaches the caller. `commit_weak_async()` is the fire-and-forget form.

---

## Acknowledgements

`acknowledgements.enabled` (default `true`) from `<key>.kafka.acknowledgements`, or `with_acknowledgements`. Once armed (`AckControl::arm`, which the `BatchEngine` pipeline builder calls), every offset `recv` hands out is held until released, and `commit` or `release` moves each partition only up to its lowest offset still held. An `Errored` release keeps its offsets held, so no later release commits past them: they are read again after a restart or rebalance. `transport_ack_withheld` counts them, so a partition pinned that way can alert.

Held offsets are kept per partition as ranges, and a receive that carries on from the last joins its range, so an hour of offsets at 10k records/s held on one partition costs about 500 KB. `transport_ack_held_bytes` counts a partly released range as its unreleased share of the range's bytes. A partition a rebalance revokes is its next owner's: its held offsets go, nothing of it is held or committed until an assignment gives it back, and an offset handed out before the revoke commits nothing when released, even after the partition comes back.

Each token records which assignment of its partition read it. A revoke, an assignment and a consumer rebuild each start a new one, so a release or an `Errored` from an older assignment does nothing, whichever copy is released first. Records a rebuilt-away client read are never held. Two `recv` calls at once hold their offsets in the order they polled. A token built with `KafkaToken::new` records no assignment and is taken as the current one's, so pass back the token `recv` handed out, or rebuild it with `KafkaToken::with_assignment` from the `KafkaAssignment` its `assignment()` gave.

Unarmed, `commit` commits the highest offset per partition. See [../pipeline/acknowledgements.md](../pipeline/acknowledgements.md).

---

## After a resume

This applies to a receiver with an inbound gate ([backpressure.md](../backpressure.md)). A pause makes librdkafka discard what it has fetched. So a hold within 10 s of a resume, or before the source has returned a record, waits up to 2 s while Kafka hands out 16 MiB in 4 MiB slices, or one slice when the pressure is at its limit. Each resume gets one such wait. A resume from an expired hold gets no other until the pressure falls to `resume_below`, and at the limit there is none once a slice has gone out. There is none while a [source that doesn't expire](../self-regulation.md#a-source-that-doesnt-expire) keeps the hold.

The first receive after a start or a resume stops at the record that reaches 4 MiB, and the cap doubles each time a receive fills it. The one receive an expired hold lets through keeps the caller's own limit.

Leave room above `pause_above` for one unpacked fetch from each broker that leads an assigned partition. librdkafka unpacks a compressed fetch whole, so a backlog of well-compressed records can take several times `fetch.max.bytes` before the gate sees any of it. A smaller `kafka.sizing.consumer.fetch_max_bytes` lowers that peak. librdkafka rejects a value under its `message.max.bytes` (1,000,000 by default), and Kafka returns a first batch over the setting whole.

## Revokes and partition leases

A partition a rebalance revokes is its next owner's, armed or not, and the next owner reads it again from the committed offset. `recv` never hands out a record read before a revoke of its partition in the same poll, and counts each one in `transport_revoke_discarded_total{transport="kafka",stage="receive"}`. A caller that holds records before writing them, a buffer that fills for seconds, takes each record's lease when `recv` returns it and before the next `recv`: `lease(topic, partition)`, one call per partition per batch. Right before the write, `holds(topic, partition, lease)` says whether the lease still stands.

A revoke ends it, and so does a consumer rebuild, since the new client reads every partition again too. A partition given back, as an eager rebalance does at once, is under a new lease, so the copy read before the revoke and the copy read again never match, where asking whether the consumer holds the partition would keep both. A record whose lease has ended is discarded and counted with `discarded_after_revoke(n)` (`stage="buffer"`). Unarmed, its token stays out of `commit`, which commits the highest offset it is given and so could move the commit past a record nobody wrote.

Armed, its token is released like that of any record the caller drops: an offset handed out before its partition's revoke commits nothing, and the release keeps the copy read again from stalling the partition's commit. `holds` reads the live assignment, so it covers a revoke served by a poll whose `recv` a `select!` arm dropped. The next owner reads a partition nothing has committed to yet from where `auto.offset.reset` points: the log start under `earliest`, the default.

Under `latest` it starts at the log end, so a record of such a partition, left out by `recv` or discarded by a caller, is read by nobody. `lease`, `holds`, `discarded_after_revoke` and `PartitionLease` are public API.

---

Source: [../../crates/scalo/src/sub/transport/kafka/](../../crates/scalo/src/sub/transport/kafka/).
