# Kafka lag and statistics

The lag and statistics series the Kafka transport publishes, and what each one counts. Setup is in [backends-kafka.md](backends-kafka.md). The other transport series are in [../core-pillars/transport-metrics.md](../core-pillars/transport-metrics.md).

---

## Position lag

`total_position_lag()` counts records past the consumer's read position. `total_consumer_lag` counts from the committed offset, so a commit held for delivery reads as backlog there and not here. A partition with nothing committed counts from the read position in both: the application's, else librdkafka's fetch position. Both count only the partitions the consumer holds, and measure to the log end, which librdkafka learns only from fetches.

An `AnyReceiver` returns the position lag from `position_lag()`: `Some` for a Kafka receiver, `None` for any other backend.

While it fetches nothing, because the gate paused the assignment or the local queue is at `queued.min.messages` or `queued.max.messages.kbytes`, the transport asks the broker for the end instead, once per statistics interval and no more often than once a second, so both keep rising ([../backpressure.md](../backpressure.md)). That end is the one librdkafka's own `consumer_lag` measures to, committed partition or not: the last stable offset under `read_committed`, librdkafka's default, which a transaction open upstream holds back, and the high watermark under `read_uncommitted`. The transport reads `isolation.level` from the consumer's own config, `librdkafka_overrides` included. A `StatsContext` built with `new()` counts as `read_committed`.

---

## Client statistics metrics

Each statistics callback publishes the client's `rdkafka_global_msg_cnt` and `rdkafka_global_msg_size_bytes` (its producer queue), `rdkafka_broker_rtt_avg_seconds`, `rdkafka_broker_outbuf_cnt` and `rdkafka_broker_waitresp_cnt` per `broker`, the two per-partition series below, and `rdkafka_consumer_rebalance_count` once its group has rebalanced. Every `rdkafka_` series has `client_id`, the configured `client.id`, and `client_type`, `consumer` or `producer`, both from librdkafka's statistics. A transport's consumer and producer share its `client_id` and still keep separate series, as do transports with different `client_id`s. Two transports in one process with the same `client_id` write the same series, so give each its own. Both labels hold across a consumer rebuild and a restart, where librdkafka's handle name counts every client the process creates.

---

## Lag and assignment metrics

Each statistics callback publishes `rdkafka_topic_partition_consumer_lag{client_id,client_type,topic,partition}` and `consumer_lag{group_id,topic,partition}` for every partition the consumer holds, committed or not, and sets `consumer_partitions_assigned{group_id}` to how many it holds. It publishes `rdkafka_topic_partition_committed_offset{client_id,client_type,topic,partition}` for every held partition with a commit. The per-partition series stop at 256 partitions per client: the lowest by topic name, then partition number, the same ones on every callback. A partition that a lower-numbered one displaces when the assignment grows keeps its last value until its revoke zeroes it. Each revoke and each assignment adds 1 to `consumer_rebalance_total{group_id}`, as librdkafka's own `rebalance_cnt` counts them.

`group_id` is the `group.id` the consumer joins, `librdkafka_overrides` included, and holds across a consumer rebuild and a restart. Consumers in one process in different groups each keep their own series, and a revoke zeroes only its own group's `consumer_lag`. Two transports in one process in the same group write one `consumer_partitions_assigned`, so the last write wins. A `StatsContext` built with `new()` knows no group and writes the three without `group_id`, as `ConsumerMetrics`' own setters do. A partition's lag appears once librdkafka knows its end, from the first fetch reply or, while nothing is fetched, the end asked of the broker.

A partition a rebalance revokes has its lag, `consumer_lag` and committed offset set to 0 at the revoke, and drops out of `partition_committed` and `partition_high_watermark` in `stats()`. librdkafka keeps reporting a revoked partition's last committed offset and high watermark, and the transport drops them. The transport's producer never rebalances, so it leaves `consumer_partitions_assigned` and `consumer_lag` alone.

A `StatsContext` on a consumer of your own that takes partitions by `assign()` serves no rebalance either, and keeps the commit-only rule: lag for every partition with a committed offset, position lag from the application's or committed position, offsets for every partition librdkafka reports, and no `consumer_lag`.

---

Source: [../../crates/scalo/src/sub/transport/kafka/](../../crates/scalo/src/sub/transport/kafka/).
