# Kafka path

A Kafka stage is sized by a byte budget with a time bound, so one config serves a laptop and a large cluster without re-tuning. This page covers the three batch sizes, the sizing profiles, the librdkafka property names the code uses, how the byte budget moves and wire compression.

The sizing surface is `crates/scalo/src/sub/transport/kafka/config.rs`. Group behaviour is in [kafka-consumer.md](kafka-consumer.md), and the clients a transport builds and the raw librdkafka overrides are in [kafka-clients.md](kafka-clients.md). The governor and brake over this path are in [self-regulation.md](self-regulation.md) and [backpressure.md](backpressure.md).

## The three batch sizes

There are three batch sizes on the Kafka path, each on a different hop, and mixing them up is the usual tuning mistake.

| # | Batch | Governs | Sized by |
| --- | --- | --- | --- |
| 1 | GET, the consumer fetch | bytes the broker hands over per fetch | four fetch properties, below |
| 2 | PROCESS, the WorkBatch | data the stage holds while processing | the AIMD byte budget |
| 3 | SEND, the producer | bytes the producer gathers per MessageSet | `batch.size` and `linger.ms` |

- GET is accumulation on the broker: it waits up to `fetch.wait.max.ms` to fill `fetch.min.bytes` before it replies, within `fetch.max.bytes` and `max.partition.fetch.bytes`. Bigger GET batches mean fewer round trips and more throughput, at the cost of latency when traffic is thin.
- PROCESS is the one that self-regulates. It's the byte budget (`crates/scalo/src/sub/governor/budget.rs`) the governed driver sizes sub-blocks by ([backpressure.md](backpressure.md)). GET and SEND are static librdkafka settings.
- SEND mirrors GET on the producer: `linger.ms` is the time bound and `batch.size` the byte bound. Records only batch when queued together. `KafkaTransport::send_batch` queues the whole block before it awaits a delivery report, and a loop that awaits each `send` pays one `linger.ms` window a record.

The poll-safety cap (`max_poll_records`) is a fourth limit, by count, and no librdkafka property sets it. `KafkaTransport` reads `KafkaSizingConfig::effective_poll_cap()` when it's built and holds every `recv` and `recv_limited` to it, so a `max` or `max_chunk_size` above the cap returns the cap. A bigger batch needs `sizing.consumer.max_poll_records` raised. A receiving transport rejects a cap of 0 when it's built, because a receive always takes its first record.

## The byte budget and the time bound

The sizing defaults are generous byte ceilings with a time bound. The ceiling lets a busy topic fill large batches, and the time bound (`fetch.wait.max.ms` on GET, `linger.ms` on SEND) returns what it has when the timer fires, so a quiet topic doesn't stall. The same `profile: throughput` config that batches a PB/day firehose into 1 MiB fetches serves a trickle at low latency.

On a small or memory-tight pod the `throughput` start budget can overshoot on the first block, before the memory guard reacts. Set `self_regulation.profile` to `balanced` or `low_latency` there, as the small-pod note in [self-regulation.md](self-regulation.md) says. It's a separate key from `kafka.sizing.profile`, which sizes GET and SEND only.

The PROCESS byte budget moves one step a block, and shrinks only under memory pressure. The full description is in [self-regulation.md](self-regulation.md).

- While memory's HARD latch holds, it decreases by `md_factor`, so the stage pulls smaller blocks.
- Otherwise it increases by the profile's step up to its ceiling, so the stage pulls bigger blocks.

How busy the consumer is doesn't move it. With a backlog the gap between fetches is about as long as processing the last block, at any block size. A budget that shrank on busyness would fall to its floor and cap throughput at the sink's per-call cost. A consumer that can't keep up grows lag, and lag is the autoscaler's signal.

## The sizing profiles

`SelfRegulationProfile` sets the byte envelope and latency defaults. A knob set by name wins over the profile, the raw sizing maps win over the named knobs, and `kafka.librdkafka_overrides` wins over all of it ([kafka-clients.md](kafka-clients.md#the-raw-escape-hatch)).

```yaml
kafka:
  sizing:
    profile: throughput      # throughput (default) | balanced | low_latency
    consumer:
      fetch_min_bytes: 2097152      # 2 MiB, overrides the profile default
    producer:
      compression: {codec: lz4}     # the default is zstd at level 3
    consumer_librdkafka:
      fetch.wait.max.ms: "75"       # raw override -- wins over the knobs
    producer_librdkafka:
      linger.ms: "50"
```

The GET defaults by profile, under the librdkafka property each sets:

| Profile | `fetch.min.bytes` | `fetch.wait.max.ms` [ms] | `max.partition.fetch.bytes` | `fetch.max.bytes` |
| --- | --- | ---: | --- | --- |
| `throughput` (default) | 1 MiB | 50 | 1 MiB | 50 MiB |
| `balanced` | 256 KiB | 25 | 1 MiB | 50 MiB |
| `low_latency` | 1 byte | 5 | 1 MiB | 16 MiB |

The poll cap and SEND defaults by profile:

| Profile | poll cap | `batch.size` | `linger.ms` [ms] | `queue.buffering.max.kbytes` |
| --- | ---: | --- | ---: | --- |
| `throughput` (default) | 2000 | 128 KiB | 20 | 64 MiB |
| `balanced` | 1000 | 64 KiB | 5 | 32 MiB |
| `low_latency` | 500 | 16 KiB | 0 | 16 MiB |

Every profile produces with zstd at level 3 ([Wire compression](#wire-compression)) and sets `message.max.bytes` to 16 MiB. `message.max.bytes` is part of the record-size chain, not a tuning dial. It's the producer's own ceiling, which librdkafka defaults to 1,000,000 bytes and enforces locally, so raising the broker's alone changes nothing.

`max.partition.fetch.bytes` bounds memory, not record size. librdkafka treats it as the initial bytes a partition, and a larger record grows the fetch until the whole record arrives, so a 16 MiB record still comes through a 1 MiB fetch. It's the initial bytes a partition's fetch asks for, and an oversized batch grows it. librdkafka decompresses the reply before the app reads a record, so decompressed memory can exceed it. That memory sits outside the PROCESS byte budget, so on a compressed backlog this is the setting that bounds it.

`fetch.max.bytes` stays at or under 50 MiB, because MSK Express holds the broker's 55 MiB fetch ceiling read-only. A first batch larger than it still comes back whole.

The topic's own ceiling is set where scalo creates the topic. `KafkaAdmin::create_topics` gives every topic it creates `max.message.bytes = 16 MiB`, since a topic on the broker's default rejects the records the producer is set to send. A topic created by anything else, or one that already exists, keeps the ceiling it has. Check that topic's effective `max.message.bytes`, and raise the broker default only for topics that inherit it.

### librdkafka property names differ from Java's

librdkafka isn't the Java Kafka client, and several property names differ. The code uses the librdkafka ones. librdkafka rejects an unknown key, so a Java name fails client creation with `TransportError::Config` naming the key.

| Intent | librdkafka | Java client |
| --- | --- | --- |
| Most the broker waits to fill a fetch | `fetch.wait.max.ms` | `fetch.max.wait.ms` |
| Uniform sticky for null keys (KIP-794) | `sticky.partitioning.linger.ms` | `partitioner.ignore.keys` |
| Producer queue byte budget | `queue.buffering.max.kbytes` (KiB) | `buffer.memory` (bytes) |
| Delay before a send | `linger.ms`, or `queue.buffering.max.ms` | `linger.ms` |
| Byte ceiling a MessageSet | `batch.size` (bytes) | `batch.size` |

`partitioner.ignore.keys` doesn't exist in librdkafka. For uniform sticky null-key distribution librdkafka keeps the default `consistent_random` partitioner, with `sticky.partitioning.linger.ms` equal to the linger window, so null-key batches stick to one partition until the batch is full and then rotate. The sizing surface sets it to `linger_ms`. It never sets `partitioner`, so a value a raw map gives stands.

## Wire compression

Every profile produces with `zstd` at `compression.level` 3, which is the level librdkafka picks for zstd when none is set. The profiles differ in batching and latency, never in codec.

Change it per stage:

- Codec and level go in `kafka.sizing.producer.compression`, the `compression` key every scalo surface reads ([compression.md](compression.md)), as `{codec: zstd, level: 6}`. The codec is `none`, `gzip`, `snappy`, `lz4` or `zstd`. An unset level is the codec's default (zstd 3, gzip 6), and lz4, snappy and none set none.
- Raw, `compression.type` and `compression.level` go in `kafka.sizing.producer_librdkafka` or `kafka.librdkafka_overrides`, applied after the whole sizing surface. Both stay strings.

The level follows the codec. A raw map that names a codec and no level gets that codec's default level, or keeps the named level when it names the same codec, because librdkafka reads the level against whichever codec is set, and lz4 switches to its slow high-compression mode from 3. A level a raw map names is kept whatever the codec. `KafkaConfig::validate` rejects a named codec or level librdkafka can't run.

Every image that runs a scalo producer or consumer needs a librdkafka built with zstd. Without it the producer fails at creation on this default, and a consumer can't read the batches. The consumer decompresses whatever codec the producer used, so no consumer setting changes.
