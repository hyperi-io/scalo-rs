# Sending to Kafka

How `send`, `send_batch`, `send_batch_each` and the producer behave on the Kafka transport. Setup is in [backends-kafka.md](backends-kafka.md) and outages are in [backends-kafka-outages.md](backends-kafka-outages.md).

---

## Sending a batch

- `send_batch()`: queues the whole block, then awaits every delivery report, so the block costs about one `linger.ms` window. Outbound filters apply per record first. `Ok` means every record was confirmed or filtered. Otherwise it is the first `Backpressured`, `Reject` or `Fatal` in record order and part of the block may be on the broker -- retry it whole (at-least-once). A record's `key` is its topic. Its `timestamp_ms` is the message timestamp, left to the producer's own time when it is unset or before the epoch, and `send` sets none.

  Its headers go on as Kafka headers, name to key and bytes to value, in order, and with `transport-trace` the active span's `traceparent` goes first and replaces a record header of that name. `send_record` carries them as `send_batch` does, and `send` has none.
- `send_batch_each()`: queues the block as `send_batch` does and answers each record from its delivery report, in record order. A record the producer refuses with `Backpressured` or `Fatal` stops further offers so every record after it takes that answer unsent. The caller sends the `Backpressured` records again and releases the `Ok` ones.
- Sink confirmation: `confirms_delivery()` is `Remote`. `dead_letter_reason` names a record whose payload and headers are over `message.max.bytes` less 128 bytes of framing, and an outbound `dlq` filter match, so the pipeline dead-letters them itself instead of taking the `FilteredDlq` answer as handled.

---

## A sender-only config

`KafkaConfig::producer_only(brokers)` sets the brokers you give and no consumer group or topics. `KafkaConfig::default()` dials `localhost:9092` under the group `scalo-consumer`, so a sender built from it can run against a broker nobody chose. `validate` refuses a config with no broker, from `brokers` or a raw `bootstrap.servers`.

---

## Message key

A record's `partition_key` (`Record::with_partition_key`, the `x-scalo-partition-key` header) is the Kafka message key on `send_record` and `send_batch`, so records with one key hash to one partition. The key header is not sent, and it takes no header slot under the caps below. A record with none is sent unkeyed, as is `send`. `Record::key` stays the destination topic, and the other transports treat the header as any other.

## Header caps

A record carries at most 64 headers and 64 KiB of header names and values each way. The first header past either cap and every one after it is left off, counted in `transport_dropped_total{reason="headers_over_cap"}` and logged once per direction. `recv` puts every Kafka header on the record's `headers`, a header with no value as empty. A received header whose key is not UTF-8 is left off and counted under `reason="header_key_not_utf8"`.

---

## Topic creation

Every producer scalo builds (the transport's, `KafkaProducer` and the Kafka DLQ's) sets `allow.auto.create.topics: false`, where librdkafka's own producer default is `true`. A send to a missing topic backpressures until the topic exists, even on a broker with `auto.create.topics.enable` on. A producer that once wrote to a topic does not bring it back after a delete, which librdkafka's metadata refresh would otherwise do, idle or not. `allow_auto_create_topics: true` gives the broker's auto-create back, and a raw `librdkafka_overrides` or `sizing.producer_librdkafka` value wins over both. Consumers and admin clients are untouched, and librdkafka's consumer default is already `false`.

---

Source: [../../crates/scalo/src/sub/transport/kafka/](../../crates/scalo/src/sub/transport/kafka/).
