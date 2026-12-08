# Kafka path

One idea: a byte-budget envelope with a time bound, so a single config takes a
stage from "SME on a laptop" to hyperscale without re-tuning. Covered here: the
three batch sizes, the sizing profile, the librdkafka property names the code
uses (several differ from the Java client), how the byte budget moves, wire compression,
topic auto-discovery, static membership, the raw escape hatch, the partition-limited diagnostic.

Code: `src/transport/kafka/config.rs` (sizing surface),
`src/transport/kafka/mod.rs` (transport + diagnostic). See
[self-regulation.md](self-regulation.md) and [backpressure.md](backpressure.md)
for the governor and brake over this path.

---

## The three batch sizes

THREE distinct batch sizes on the Kafka path, and conflating them is the usual
tuning mistake. Each governs a different hop.

| # | Batch | Governs | Sized by |
| --- | --- | --- | --- |
| 1 | **GET** (consumer fetch) | How many bytes the broker hands the consumer per Fetch | `fetch.min.bytes` + `fetch.wait.max.ms` + `fetch.max.bytes` + `max.partition.fetch.bytes` |
| 2 | **PROCESS** (WorkBatch) | How much in-flight data the stage holds while processing | The AIMD byte budget (`src/governor/budget.rs`) -- the self-regulation lever |
| 3 | **SEND** (producer) | How many bytes the producer accumulates per MessageSet | `batch.size` + `linger.ms` |

- GET is broker-side accumulation: the broker waits up to
  `fetch.wait.max.ms` to fill `fetch.min.bytes` before responding. Bigger
  GET batches mean fewer round-trips and higher throughput, at the cost of
  latency when traffic is thin.
- PROCESS is the only one that self-regulates. It is the byte budget the
  governed driver uses to size sub-blocks (see
  [backpressure.md](backpressure.md)). GET and SEND are static librdkafka
  knobs, and PROCESS moves with pressure.
- SEND is producer-side accumulation, mirror of GET. `linger.ms` is the
  time bound and `batch.size` the byte bound. Accumulation only happens when
  records are queued together: `KafkaTransport::send_batch` queues the whole
  block before awaiting any delivery report, whereas a loop that awaits each
  `send` pays one `linger.ms` window per record.

The poll-safety cap (`max_poll_records`) is a fourth, count-based limit. It
is NOT a librdkafka property -- there is no broker knob for it.
`KafkaTransport` reads `KafkaSizingConfig::effective_poll_cap()` when it is
built and holds every `recv` and `recv_limited` to it, so a `max` or a
`max_chunk_size` above the cap returns the cap. A batch larger than the
profile's cap needs `sizing.consumer.max_poll_records` raised. A receiving
transport refuses a cap of 0 when it is built, because a receive always takes
its first record.

---

## Byte budget + time bound = one config, SME to hyperscale

The sizing knobs default to GENEROUS ceilings with a TIME bound. The ceiling
lets a busy topic fill large, efficient batches, and the time bound
(`fetch.wait.max.ms` on GET, `linger.ms` on SEND) stops a quiet topic stalling
to fill it -- it returns whatever it has when the timer fires. The same
`profile: throughput` config that batches a PB/day firehose into 1 MiB fetches
serves a trickle at low latency, because the time bound caps the wait
either way. One config, no re-tuning as volume grows.

On a small or memory-tight pod the generous `throughput` start budget can
overshoot in the cold-start window (the first block before the governor's
memory-hard override reacts). Set a lower `self_regulation`
start budget or use the `balanced` / `low_latency` profile -- see the
small-pod guidance in [self-regulation.md](self-regulation.md).

---

## Profile + GET/SEND tuning table

`SelfRegulationProfile` (in `src/transport/kafka/config.rs`) sets opinionated
defaults for the byte envelope and latency. An explicit per-knob value wins
over the profile default, the raw sizing maps win over the named knobs, and the
transport-level `kafka.librdkafka_overrides` wins over all of it (see the full
precedence below).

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

The profile defaults, with the ACTUAL librdkafka property each maps to:

| Profile | GET `fetch.min.bytes` | GET `fetch.wait.max.ms` | GET `max.partition.fetch.bytes` | GET `fetch.max.bytes` | poll cap | SEND `batch.size` | SEND `linger.ms` | SEND codec | SEND `queue.buffering.max.kbytes` | SEND `message.max.bytes` |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `throughput` (default) | 1 MiB | 50 ms | 1 MiB | 50 MiB | 2000 | 128 KiB | 20 ms | zstd, level 3 | 64 MiB | 16 MiB |
| `balanced` | 256 KiB | 25 ms | 1 MiB | 50 MiB | 1000 | 64 KiB | 5 ms | zstd, level 3 | 32 MiB | 16 MiB |
| `low_latency` | 1 byte | 5 ms | 1 MiB | 16 MiB | 500 | 16 KiB | 0 ms | zstd, level 3 | 16 MiB | 16 MiB |

Three columns do not vary by profile: the codec, covered under [Wire compression](#wire-compression), and the two below. `message.max.bytes` is the record-size chain rather than a tuning dial: the producer's own ceiling, which librdkafka defaults to 1,000,000 bytes and enforces LOCALLY, so raising the broker alone changes nothing.

`max.partition.fetch.bytes` bounds memory, not record size. librdkafka treats it as the INITIAL bytes per partition: a larger record grows the fetch until the whole record arrives, so a 16 MiB record still comes through a 1 MiB fetch. The value sets how much compressed data one fetch reply has per partition, and librdkafka decompresses all of it before the application reads a record. That memory is outside the PROCESS byte budget, so on a compressed backlog this is the knob that bounds it.

`fetch.max.bytes` stays at or under 50 MiB: MSK Express holds the broker's 55 MiB fetch ceiling read-only, so a larger ask can never be honoured. A first batch larger than it is still returned whole.

The topic layer of that chain is set where scalo creates the topic:
`KafkaAdmin::create_topics` gives every topic it creates
`max.message.bytes = 16 MiB`, since a topic left on the broker's default
rejects the very records the producer is configured to send. A topic created
by anything else -- and an already-existing topic, which the idempotent create
leaves alone -- keeps the ceiling it has, and the broker's own
`message.max.bytes` still has to be raised to match.

### librdkafka property names -- mind the differences

librdkafka is NOT the Java Kafka client. Several property names differ, and
the code uses the librdkafka ones. librdkafka rejects an unknown key, so a Java
name fails client creation with `TransportError::Config` naming the key.

| Intent | librdkafka (used here) | NOT (Java client) |
| --- | --- | --- |
| Max broker wait to fill a fetch | `fetch.wait.max.ms` | `fetch.max.wait.ms` |
| Uniform sticky for null-key messages (KIP-794) | `sticky.partitioning.linger.ms` | `partitioner.ignore.keys` |
| Total producer queue byte budget | `queue.buffering.max.kbytes` (in KiB) | `buffer.memory` (in bytes) |
| Accumulation delay before send | `linger.ms` (alias `queue.buffering.max.ms`) | -- |
| Per-MessageSet byte ceiling | `batch.size` (bytes -- same name/unit as Java) | -- |

KIP-794 detail: `partitioner.ignore.keys` is a Java-client-only property and
does NOT exist in librdkafka. The librdkafka equivalent for uniform sticky
null-key distribution is to keep the default `consistent_random` partitioner
and set `sticky.partitioning.linger.ms` equal to the linger window, so
null-key batches stick to one partition until the batch is full, then rotate.
The sizing surface sets this to `linger_ms` automatically. It does NOT set
`partitioner`, so a value a raw map gives it stands.

---

## How the byte budget moves

The PROCESS byte budget moves one step per block and shrinks only under memory pressure (full description in [self-regulation.md](self-regulation.md) and `src/governor/budget.rs`):

- memory HARD pressure (the latch holds) -> multiplicative-decrease by `md_factor`: pull smaller blocks.
- otherwise -> additive-increase up to the profile ceiling: pull bigger blocks.

How busy the consumer is does not move it. With a backlog, the gap between fetches is about as long as processing the last block, at any block size, so a budget that shrank when the consumer is busy would fall to its floor and cap throughput at the sink's per-call cost. A consumer that cannot keep up grows lag, and lag is the autoscaler's signal.

---

## Wire compression

Every profile produces with `zstd` at `compression.level` 3. The profiles differ in batching and latency, never in codec. Level 3 is the level librdkafka picks for zstd when none is set.

Change it per stage:

- Codec and level -- `kafka.sizing.producer.compression`, the shape every scalo surface reads ([compression.md](compression.md)): `{codec: zstd, level: 6}`. Codec `none`, `gzip`, `snappy`, `lz4` or `zstd`. An unset level is the codec's default, zstd 3 or gzip 6, and lz4, snappy and none set none.
- Raw -- `compression.type` and `compression.level` in `kafka.sizing.producer_librdkafka`, or in `kafka.librdkafka_overrides`, applied after the whole sizing surface. Both stay strings.

The level follows the codec. A raw map that names a codec and no level gets that codec's default level, or keeps the named level when it names the same codec, because librdkafka reads the level against whichever codec is set, and lz4 switches to its slow high-compression mode from 3. A level a raw map names is kept whatever the codec. `KafkaConfig::validate` refuses a named codec or level librdkafka cannot run.

Every image that runs a scalo producer or consumer needs a librdkafka built with zstd. Without it the producer fails at creation on this default, and a consumer cannot read the batches. The consumer decompresses whatever codec the producer used, so no consumer setting changes.

---

## KIP / Kafka 4.0 notes

- KIP-429 (cooperative rebalancing) -- the consumer profiles set
  `partition.assignment.strategy = cooperative-sticky` to avoid
  stop-the-world rebalances. Combined with partition-pause backpressure (see
  [backpressure.md](backpressure.md)), a paused consumer stays IN the group
  rather than triggering a rebalance. It applies to the `classic` protocol
  only -- see the section below.
- KIP-794 (uniform sticky partitioner) -- handled via
  `sticky.partitioning.linger.ms` as above, since librdkafka lacks the Java
  `partitioner.ignore.keys`.
- KIP-392 (fetch from follower) -- `kafka.client_rack` (env
  `<PREFIX>_CLIENT_RACK`) sets `client.rack`, so a consumer reads from an
  in-zone replica instead of the leader. Unset by default. Wire it from the
  K8s `topology.kubernetes.io/zone` label or the EC2 availability zone.

---

## Consumer group protocol (KIP-848) -- opt-in

`kafka.consumer_protocol` picks the rebalance protocol and defaults to
`classic`. A KIP-848 member is refused with a fatal error by a group that still
holds a classic member, and librdkafka reports no join for a KIP-848 member
that holds no partitions, so the transport cannot tell a working KIP-848
consumer from a stuck one. Set `consumer_protocol: consumer` to opt in: the
group coordinator then computes the assignment and pushes it on the heartbeat,
so adding or removing a member costs no stop-the-world rebalance.

KIP-848 needs a Kafka 4.0+ broker. An opted-in consumer reaches `classic` two
ways:

- The provider gate. A provider whose brokers do not implement it at all
  (`redpanda`, `redpanda-cloud`) resolves to `classic` at construction.
- A refusal. The broker rejects the member with a FATAL error:
  `GROUP_ID_NOT_FOUND` from a group whose classic cooperative-sticky member has
  been through a rebalance, `UNKNOWN` from one whose other member has just moved
  to classic (librdkafka 2.15.1, where 2.16.0 gets `GROUP_ID_NOT_FOUND`), or `UNSUPPORTED_VERSION`, `_UNSUPPORTED_FEATURE` or
  `UNSUPPORTED_ASSIGNOR` from a broker without KIP-848. The next `recv`
  rebuilds the consumer as `classic`, with a warning naming the brokers and the
  reason, and carries on.

Nothing times a KIP-848 consumer out. `kafka.consumer_protocol_probe_ms` is
still parsed and has no effect. A transport with no consumer joins no group.

### A fatal client is rebuilt, unless it was fenced

librdkafka marks a client fatal when it can never be used again, and every poll after that fails. The next `recv` replaces it with a new client subscribed to the same topics and returns an empty batch: `classic` after a refusal above, the same protocol after any other fatal. A rebuild that follows another within 5 minutes with no record between them fails `/readyz`, and the poll after it waits a backoff (100 ms doubling to 2 s). `/readyz` comes back when a record arrives, or once the rebuilt client has run 5 minutes with no fatal error, so a quiet topic is not held down. A rebuild 5 minutes or more after the last starts a new run, as a record does. The first rebuild of a run logs a warning and the first record after it logs the recovery. `transport_consumer_rebuilds_total{protocol}` counts every one.

The new client is built on the blocking pool, and the replaced one is closed there once nothing still uses it. A rebuild while the inbound gate holds pauses the new client's first assignment as it arrives.

A fenced static member (`FENCED_INSTANCE_ID`: another consumer holds its
`group.instance.id`) is not rebuilt, because the new client would fence that
consumer back. Every `recv` returns `TransportError::Recv` and `/readyz` fails:
this instance has to stop.

`/readyz` fails from construction until a broker first accepts the client,
whether no broker answers or one rejects its credentials or TLS setup. That
covers the consumer and the producer alike: see
[Refused credentials](transport/backends.md#refused-credentials).

Any other error `recv` returns leaves `/readyz` alone. A caller that treats an
error plus an unhealthy transport as closed would otherwise stop over a topic
that is only briefly gone, as a removed source's is.

Under `consumer`, librdkafka rejects the whole client if
`partition.assignment.strategy`, `session.timeout.ms`,
`heartbeat.interval.ms` or `group.protocol.type` was set at all -- their
replacements are broker-side. The config builder therefore strips them after
every layer has run, including the raw escape hatch, so an override cannot
break client creation. `group.remote.assignor` is left unset and the broker
applies its own default, `uniform`.

---

## Internal consumer groups and broker ACLs

librdkafka will not build a consumer without a `group.id`, and a consumer asks the broker for its group's coordinator as soon as it connects, whether or not it ever subscribes. A broker that grants groups by prefix rejects that lookup for any group outside the prefix, and logs it as `GroupAuthorizationFailed`. So the consumer scalo builds for its own use takes a group id derived from the app's config, never a fixed literal:

| Client | Group id | Joins or commits |
| --- | --- | --- |
| `KafkaAdmin` offset-query consumer (behind topic auto-discovery) | `<group>-admin`, or `<client_id>-admin` when `group` is empty | Never |

An app granted `myapp-*` with `group: myapp-consumer` gets `myapp-consumer-admin`, inside the grant. With `group` and `client_id` both empty the anchor is the default client id, `scalo`.

## Which clients a transport builds

A direction the app does not use builds no client, so it opens no broker connection and runs no librdkafka threads.

| Constructor | Consumer | Producer |
| --- | --- | --- |
| `KafkaTransport::receiver` (the factory's `AnyReceiver`) | Always. An empty `group` is refused as `Config` | Never |
| `KafkaTransport::sender` (the factory's `AnySender`) | Never, whatever `group` and `topics` hold | Always |
| `KafkaTransport::new` | When `group` is set | Always |

A transport with no consumer subscribes to nothing even when `topics` is set. Its `recv` and commits return `TransportError::Config`, and `stats()` is empty. A `send` or `send_batch` on a transport with no producer is `SendResult::Fatal(TransportError::Config)`. Both refusals stop the app rather than retrying.

---

## Topic auto-discovery

With `topics` empty and `auto_discover: true`, the transport subscribes to the broker's topics that pass `topic_include`, `topic_exclude` and the suppression rules. It lists them once at construction and again every `topic_refresh_secs` (60 s by default), and the next `recv` after a change re-subscribes. A discovered topic that is deleted leaves the subscription at the next refresh, and a refresh that lists no matching topic at all unsubscribes the consumer until one appears. Each listing is a metadata fetch of up to 10 s, run on tokio's blocking pool so it never holds a runtime worker. The listing builds a `KafkaAdmin`, fetches and drops it, so no client sits unpolled between refreshes. `TopicResolver::new` builds one and drops it too, so a config librdkafka rejects fails construction rather than every refresh. A `KafkaAdmin`'s two handles never emit librdkafka statistics, whatever the profile or `librdkafka_overrides` set, because nothing polls them for it.

A broker that does not answer at construction is not fatal. The transport logs a warning with the error, builds subscribed to nothing, and the first refresh that lists the matching topics subscribes it. With `topic_refresh_secs: 0` nothing would recover, so construction fails with `TransportError::Admin`. Explicit `topics` never contact the broker at construction: librdkafka connects later.

`close()`, or dropping the transport, ends the refresh loop at once, even while a fetch is still waiting on the broker.

---

## Static membership (KIP-345) -- opt-in

`kafka.group_instance_id` (env `<PREFIX>_GROUP_INSTANCE_ID`) sets
`group.instance.id`. Default `None` -- dynamic membership. Set it to a STABLE,
UNIQUE-per-replica value (the K8s pod name from the downward API is the
canonical choice) and a member that restarts rejoins with its PRIOR partitions
WITHOUT a group-wide rebalance. That turns a rolling restart of a large
consumer fleet from dozens of stop-the-world rebalances into zero.

The value MUST be unique per replica -- two replicas sharing one
`group.instance.id` get fenced. An empty `<PREFIX>_GROUP_INSTANCE_ID` is treated as unset.

---

## The raw escape hatch

The sizing surface is opinionated but never a cage. Two raw maps let an
operator set ANY librdkafka property:

```yaml
kafka:
  sizing:
    consumer_librdkafka:
      fetch.wait.max.ms: "75"
    producer_librdkafka:
      linger.ms: "50"
```

The sizing raw maps win over the profile defaults and the named knobs.
Full resolution precedence (lowest to highest):

1. `SelfRegulationProfile` defaults
2. Named knobs (`consumer.*` / `producer.*`)
3. Sizing raw maps (`consumer_librdkafka` / `producer_librdkafka`)
4. Transport-level `kafka.librdkafka_overrides` -- re-applied LAST, wins over
   the sizing surface too (it is the broad client-config override, not part of
   the sizing surface)

When a sizing raw map touches a property the sizing governor depends on (the
fetch byte sizes, `enable.auto.commit`, the producer batch/linger/compression
keys), the code logs ONE warning per key so the operator knows the governor's
assumptions changed. librdkafka rejects an unknown key, so a misspelt one
fails client creation.

A raw key, producer or consumer, replaces the other librdkafka name for its
property from the layers below it: `fetch.message.max.bytes` for
`max.partition.fetch.bytes`, `request.required.acks` for `acks`,
`compression.codec` for `compression.type`, and the reverse. rdkafka hands its
settings to librdkafka in hash order, so leaving both names in place would let
chance pick the winner. The table is `LIBRDKAFKA_ALIASES` in
`src/transport/kafka/config.rs`. `enable.auto.commit` is not in it: set on a
client it is a global property, and `auto.commit.enable` a separate topic one.

The producer is built from a SEPARATE `ClientConfig`, not the consumer's: consumer-only keys (`group.id`, `session.timeout.ms`, fetch sizes) would make librdkafka ignore the producer sizing surface otherwise. Both producer paths, `KafkaTransport` and the standalone `KafkaProducer`, build it the same way: connection and security, the `KafkaProducer` profile's few keys, the producer sizing map, then `kafka.librdkafka_overrides`, with the alias replacement above at each layer. That builder is public as `transport::kafka::producer_client_config(&config, profile_defaults)`, for an app that owns its producer context: it passes its own profile keys as `profile_defaults`, and an operator's override still wins over them. It returns a `TransportResult`, `TransportError::Config` when a layer sets a TLS list or the OpenSSL TLS floor refuses a TLS client ([tls-kafka.md](tls-kafka.md)). The consumer is built in the same order: connection and group, the `KafkaProfile` keys, the explicit consumer fields (`enable_auto_commit`, `session_timeout_ms` and the rest), the consumer sizing map, then `kafka.librdkafka_overrides`. A field set to the profile's value changes nothing, and `enable_auto_commit: true` turns auto-commit on over both profiles' `false`. The three fetch sizes are set under `sizing.consumer` only.

---

## Partition-limited diagnostic

A Kafka consumer group cannot have more ACTIVELY-consuming members than the
topic has partitions -- extra members sit idle. So adding pods past the
partition count does nothing for throughput, and the lag keeps growing while
half the pods do nothing.

scalo DETECTS this and tells you. It does NOT fix it by mutating topology.
`KafkaTransport::check_partition_limited` (governor feature,
`src/transport/kafka/mod.rs`) reads:

- the member count scoped to THIS group (`fetch_group_list(Some(group_id))` --
  not every group on a shared cluster), defaulting to 1 on a transient read,
- the TOPIC's TOTAL partition count summed over subscribed topics (broker
  metadata, NOT this member's assigned slice),
- the current total lag,

then evaluates the pure `partition_limited(members, partitions, lag)` decision.
When limited it:

- sets the `kafka_partition_limited` gauge to `1.0` (else `0.0`),
- sets the flag the `kafka:partition_limited` health check reads, which reports `Degraded` while limited and `Healthy` once not, and
- emits ONE rate-limited warning per cooldown window (deduped so a
  persistently-limited consumer does not spam the log).

It NEVER calls `createPartitions` -- no topology mutation. This is a
metadata round-trip, run periodically (e.g. once per refresh tick via
`spawn_partition_limited_tick`), not on the recv hot path.

The warning:

```text
WARN  kafka consumer group is partition-limited: members >= partitions with
      persistent lag -- extra consumers sit idle; the topic needs more
      partitions (diagnostic only, no topology change made)
      members=8 partitions=4 lag=120000
```

Resolution is an operator / topology decision, not something scalo should
do silently:

- More partitions per pod -- raise per-pod parallelism so each consumer
  drains its assigned partitions faster (the byte budget + worker pool
  help here).
- Share groups (KIP-932, Kafka 4.0) -- let more consumers than partitions
  share a partition's records, breaking the one-member-per-partition ceiling.
- Over-partition the topic -- create the topic with more partitions than
  you expect to need, so scale-out has headroom. The cleanest fix, but a
  create-time decision.
