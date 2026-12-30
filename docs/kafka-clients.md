# Kafka clients and overrides

Which librdkafka clients a Kafka transport builds, how it finds topics, and how an operator sets any librdkafka property. Batch sizing is in [kafka-path.md](kafka-path.md) and group behaviour in [kafka-consumer.md](kafka-consumer.md).

## Which clients a transport builds

A direction the app does not use builds no client, so it opens no broker connection and runs no librdkafka threads.

| Constructor | Consumer | Producer |
| --- | --- | --- |
| `KafkaTransport::receiver` (the factory's `AnyReceiver`) | Always. An empty `group` is refused as `Config` | Never |
| `KafkaTransport::sender` (the factory's `AnySender`) | Never, whatever `group` and `topics` hold | Always |
| `KafkaTransport::new` | When `group` is set | Always |

A transport with no consumer subscribes to nothing even when `topics` is set. Its `recv` and commits return `TransportError::Config`, and `stats()` is empty. A `send` or `send_batch` on a transport with no producer is `SendResult::Fatal(TransportError::Config)`. Both refusals stop the app rather than retrying.

## Topic auto-discovery

With `topics` empty and `auto_discover: true`, the transport subscribes to the broker's topics that pass `topic_include`, `topic_exclude` and the suppression rules. It lists them once at construction and again every `topic_refresh_secs` (60 s by default), and the next `recv` after a change re-subscribes. A discovered topic that is deleted leaves the subscription at the next refresh, and a refresh that lists no matching topic at all unsubscribes the consumer until one appears.

Each listing is a metadata fetch of up to 10 s, run on tokio's blocking pool so it never holds a runtime worker. The listing builds an admin client, fetches and drops it, so no client sits unpolled between refreshes. That client has no consumer group: a consumer dropped while it connects to its group's coordinator logs a connection error. `TopicResolver::new` builds one and drops it too, so a config librdkafka rejects fails construction rather than every refresh. A `KafkaAdmin`'s clients never emit librdkafka statistics, whatever the profile or `librdkafka_overrides` set, because nothing polls them for it.

`topic_pins` names topics the transport always subscribes to, in the explicit list and in discovery alike. A pin skips `topic_include`, `topic_exclude` and the suppression rules, and stays subscribed while the broker has no such topic.

A broker that doesn't answer at construction isn't fatal. The transport logs a warning with the error, builds subscribed to `topic_pins` alone, and the first receive after a refresh that lists the matching topics subscribes to them. With `topic_refresh_secs: 0` nothing would recover, so construction fails with `TransportError::Admin`. Explicit `topics` never contact the broker at construction: librdkafka connects later.

`close()`, or dropping the transport, ends the refresh loop at once, even while a fetch is still waiting on the broker.

## The raw escape hatch

The sizing surface is opinionated but never a cage. Two raw maps let an operator set ANY librdkafka property:

```yaml
kafka:
  sizing:
    consumer_librdkafka:
      fetch.wait.max.ms: "75"
    producer_librdkafka:
      linger.ms: "50"
```

The sizing raw maps win over the profile defaults and the named knobs. Full resolution precedence (lowest to highest):

1. `SelfRegulationProfile` defaults
2. Named knobs (`consumer.*` / `producer.*`)
3. Sizing raw maps (`consumer_librdkafka` / `producer_librdkafka`)
4. Transport-level `kafka.librdkafka_overrides`, re-applied last over the sizing surface

The legacy, deprecated `extra_config` map sits between the named fields and `librdkafka_overrides`. That order covers sizing and the other client properties, but a few are set after it: the consumer writes the security fields, `client.id`, an explicit `client.rack` and the effective group protocol last, and strips the classic-only keys under KIP-848 ([kafka-consumer.md](kafka-consumer.md)).

When a sizing raw map touches a property the sizing governor depends on (the fetch byte sizes, `enable.auto.commit`, the producer batch/linger/compression keys), the code logs ONE warning per key so the operator knows the governor's assumptions changed. librdkafka rejects an unknown key, so a misspelt one fails client creation.

A raw key, producer or consumer, replaces the other librdkafka name for its property from the layers below it: `fetch.message.max.bytes` for `max.partition.fetch.bytes`, `request.required.acks` for `acks`, `compression.codec` for `compression.type`, and the reverse. rdkafka hands its settings to librdkafka in hash order, so leaving both names in place would let chance pick the winner. The table is `LIBRDKAFKA_ALIASES` in `crates/scalo/src/sub/transport/kafka/config.rs`. `enable.auto.commit` is not in it: set on a client it is a global property, and `auto.commit.enable` a separate topic one.

The producer is built from a SEPARATE `ClientConfig`, not the consumer's: consumer-only keys (`group.id`, `session.timeout.ms`, fetch sizes) would make librdkafka ignore the producer sizing surface otherwise. Both producer paths, `KafkaTransport` and the standalone `KafkaProducer`, build it the same way: connection and security, the `KafkaProducer` profile's few keys, the producer sizing map, then `kafka.librdkafka_overrides`, with the alias replacement above at each layer.

That builder is public as `transport::kafka::producer_client_config(&config, profile_defaults)`, for an app that owns its producer context: it passes its own profile keys as `profile_defaults`, and an operator's override still wins over them. It returns a `TransportResult`, `TransportError::Config` when a layer sets a TLS list or the OpenSSL TLS floor refuses a TLS client ([tls-kafka.md](tls-kafka.md)).

The consumer is built in the same order: connection and group, the `KafkaProfile` keys, the explicit consumer fields (`enable_auto_commit`, `session_timeout_ms` and the rest), the consumer sizing map, then `kafka.librdkafka_overrides`. A field set to the profile's value changes nothing, and `enable_auto_commit: true` turns auto-commit on over both profiles' `false`. The three fetch sizes are set under `sizing.consumer` only.

## Merging raw maps

`transport::kafka::merge_librdkafka_layers(&[low, high])` merges raw librdkafka maps the way the layers above do, for an app that holds several, such as a shared file under a per-service one. The last layer wins a key and drops the other name a lower layer used for it. It does no sizing and no compression-level settling.
