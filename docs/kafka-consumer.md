# Kafka consumer groups

How a scalo Kafka consumer joins, keeps and loses its group: the rebalance protocol, static membership, a client librdkafka marks fatal, the broker ACLs its internal group needs, and the partition-limited diagnostic. Batch sizing and the sizing profiles are in [kafka-path.md](kafka-path.md).

## KIP / Kafka 4.0 notes

- KIP-429 (cooperative rebalancing) -- the consumer profiles set `partition.assignment.strategy = cooperative-sticky` to avoid stop-the-world rebalances. Combined with partition-pause backpressure (see [backpressure.md](backpressure.md)), a paused consumer stays IN the group rather than triggering a rebalance. It applies to the `classic` protocol only -- see the section below.
- KIP-794 (uniform sticky partitioner) -- handled via `sticky.partitioning.linger.ms` ([kafka-path.md](kafka-path.md#librdkafka-property-names-differ-from-javas)), since librdkafka has no `partitioner.ignore.keys`.
- KIP-392 (fetch from follower) -- `kafka.client_rack` (env `<PREFIX>_CLIENT_RACK`) sets `client.rack`, which advertises the consumer's rack. A broker set up with a rack-aware replica selector can then serve it from an in-zone follower. Unset by default. Wire it from the K8s `topology.kubernetes.io/zone` label or the EC2 availability zone.

## Consumer group protocol (KIP-848) -- opt-in

`kafka.consumer_protocol` picks the rebalance protocol and defaults to `classic`. A group whose classic cooperative-sticky member has been through a rebalance refuses a KIP-848 member with a fatal error, as the e2e tests reproduce, and librdkafka reports no join for a KIP-848 member that holds no partitions. So the transport can't tell a working KIP-848 consumer from a stuck one. Set `consumer_protocol: consumer` to opt in: the group coordinator then computes the assignment and pushes it on the heartbeat, so adding or removing a member costs no stop-the-world rebalance.

KIP-848 needs a Kafka 4.0+ broker. An opted-in consumer reaches `classic` two ways:

- The provider gate. A provider whose brokers do not implement it at all (`redpanda`, `redpanda-no-tls`, `redpanda-cloud`) resolves to `classic` at construction.
- A refusal. The broker rejects the member with a FATAL error: `GROUP_ID_NOT_FOUND` from a group whose classic cooperative-sticky member has been through a rebalance, `UNKNOWN` from one whose other member has just moved to classic, or `UNSUPPORTED_VERSION`, `_UNSUPPORTED_FEATURE` or `UNSUPPORTED_ASSIGNOR` from a broker without KIP-848. The next `recv` rebuilds the consumer as `classic`, with a warning naming the brokers and the reason, and carries on.

<!-- prose-disable-next-line DOC-AGE-2 -->
The code a refused member gets depends on the librdkafka release: a group whose other member has just moved to classic answers `UNKNOWN` on librdkafka 2.15.1 and `GROUP_ID_NOT_FOUND` on 2.16.0.

Under `consumer`, librdkafka rejects the whole client if `partition.assignment.strategy`, `session.timeout.ms`, `heartbeat.interval.ms` or `group.protocol.type` was set at all because their replacements are broker-side. So the config builder strips them after every layer has run, including the raw escape hatch, so an override cannot break client creation. `group.remote.assignor` is left unset and the broker applies its own default, `uniform`.

Nothing times a KIP-848 consumer out. `kafka.consumer_protocol_probe_ms` is still parsed and has no effect. A transport with no consumer joins no group.

## A fatal client is rebuilt, unless it was fenced

librdkafka marks a client fatal when it can never be used again, and every poll after that fails. The next `recv` replaces it with a new client subscribed to the same topics and returns an empty batch: `classic` after a refusal above, the same protocol after any other fatal.

A rebuild that follows another within 5 minutes with no record between them fails `/readyz`, and the poll after it waits a backoff (100 ms doubling to 2 s). `/readyz` comes back when a record arrives, or once the rebuilt client has run 5 minutes with no fatal error, so a quiet topic is not held down. A rebuild 5 minutes or more after the last starts a new run, as a record does. The first rebuild of a run logs a warning and the first record after it logs the recovery. `transport_consumer_rebuilds_total{transport="kafka", protocol}` counts every rebuild.

The new client is built on the blocking pool, and the replaced one is closed there once nothing still uses it. A rebuild while the inbound gate holds pauses the new client's first assignment as it arrives.

A fenced static member (`FENCED_INSTANCE_ID`: another consumer holds its `group.instance.id`) is not rebuilt, because the new client would fence that consumer back. Every `recv` returns `TransportError::Recv` and `/readyz` fails: this instance has to stop.

`/readyz` fails from construction until a broker first accepts the client, whether no broker answers or one rejects its credentials or TLS setup. That covers the consumer and the producer alike: see [Refused credentials](transport/backends-kafka-outages.md#refused-credentials).

Any other error `recv` returns leaves `/readyz` alone. A caller that treats an error plus an unhealthy transport as closed would otherwise stop over a topic that is only briefly gone, as a removed source's is.

## Static membership (KIP-345) -- opt-in

`kafka.group_instance_id` (env `<PREFIX>_GROUP_INSTANCE_ID`) sets `group.instance.id`. Default `None` -- dynamic membership. Set it to a stable value, unique per replica, and a member that comes back under the same id within the session timeout rejoins with its prior partitions without a group-wide rebalance. A StatefulSet pod name keeps its id across a restart, and a Deployment pod's name changes on replacement, so its rejoin is a new member.

The value MUST be unique per replica -- two replicas sharing one `group.instance.id` get fenced. An empty `<PREFIX>_GROUP_INSTANCE_ID` is treated as unset.

## Internal consumer groups and broker ACLs

librdkafka will not build a consumer without a `group.id`, and a consumer asks the broker for its group's coordinator as soon as it connects, whether or not it ever subscribes. A broker that grants groups by prefix rejects that lookup for any group outside the prefix, and logs it as `GroupAuthorizationFailed`. So the consumer scalo builds for its own use takes a group id derived from the app's config, never a fixed literal. That's the `KafkaAdmin` offset-query consumer, which never joins or commits. Topic auto-discovery lists through a client with no group. Its group id is `<group>-admin`, or `<client_id>-admin` when `group` is empty.

An app granted `myapp-*` with `group: myapp-consumer` gets `myapp-consumer-admin`, inside the grant. With `group` and `client_id` both empty the anchor is the default client id, `scalo`.

## Partition-limited diagnostic

A Kafka consumer group cannot have more ACTIVELY-consuming members than the topic has partitions -- extra members sit idle. So adding pods past the partition count does nothing for throughput, and the lag keeps growing while half the pods do nothing.

scalo detects this when the app runs `spawn_partition_limited_tick`, and changes no topology. One check reads `members >= partitions && lag > 0` on a single observation, using this consumer's assigned lag, so it's a hint, not proof the extra members are idle. `KafkaTransport::check_partition_limited` (governor feature, `src/transport/kafka/mod.rs`) reads:

- the member count scoped to THIS group (`fetch_group_list(Some(group_id))` -- not every group on a shared cluster), defaulting to 1 on a transient read,
- the TOPIC's TOTAL partition count summed over subscribed topics (broker metadata, NOT this member's assigned slice),
- the current total lag,

then evaluates the pure `partition_limited(members, partitions, lag)` decision. When limited it:

- sets the `kafka_partition_limited` gauge to `1.0` (else `0.0`),
- sets the flag the `kafka:partition_limited` health check reads, which reports `Degraded` while limited and `Healthy` once not, and
- emits ONE rate-limited warning per cooldown window (deduped so a persistently-limited consumer does not spam the log).

It NEVER calls `createPartitions` -- no topology mutation. This is a metadata round-trip, run periodically (e.g. once per refresh tick via `spawn_partition_limited_tick`), not on the recv hot path.

The warning:

```text
WARN  kafka consumer group is partition-limited: members >= partitions with
      persistent lag -- extra consumers sit idle; the topic needs more
      partitions (diagnostic only, no topology change made)
      members=8 partitions=4 lag=120000
```

Resolution is an operator / topology decision, not something scalo should do silently:

- More partitions per pod -- raise per-pod parallelism so each consumer drains its assigned partitions faster (the byte budget + worker pool help here).
- Share groups (KIP-932, Kafka 4.0) -- let more consumers than partitions share a partition's records, breaking the one-member-per-partition ceiling.
- Over-partition the topic -- create the topic with more partitions than you expect to need, so scale-out has headroom. The cleanest fix, but a create-time decision.
