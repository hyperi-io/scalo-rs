# Backends

Seven concrete backends behind the
[transport traits](README.md). Each is gated behind its own
feature flag -- apps pull only what they ship.

| Backend | Feature flag | Native dep | Use case | Holds its source acknowledgement |
| --------- | -------------- | ------------ | ---------- | ---------- |
| Kafka | `transport-kafka` | none at runtime (static), `librdkafka-dev` for a dev build | Production default, persistence, replay | Yes |
| gRPC | `transport-grpc` | none at runtime (pure Rust, `tonic`), `protoc` to build | Inter-service mesh, low latency | Yes |
| Memory | `transport-memory` | None | Unit tests, same-process pipelines | No, none to hold |
| File | `transport-file` | None | Debugging, audit trails, replay | No |
| Pipe | `transport-pipe` | None | Unix pipeline composition | No, none to hold |
| HTTP | `transport-http` | None | Webhook delivery, REST ingest | No |
| Syslog | `transport-syslog` | None | Syslog receivers over TCP, TLS, UDP and RELP, and listeners over TCP, TLS and UDP ([syslog.md](syslog.md)) | No, none to hold |
| OTLP | `transport-otlp` | None (pure Rust, no `protoc`) | Log records to an OpenTelemetry collector, send only ([otlp.md](otlp.md)) | No, sends only |

A source that holds its acknowledgement releases it only once its records are delivered. See [../pipeline/acknowledgements.md](../pipeline/acknowledgements.md#which-sources-hold-it).

The Vector-compat shim lives behind `transport-grpc-vector-compat` --
it isn't a separate backend, it's a wire-protocol overlay on the
gRPC server.

---

## Two deployment models (Kafka vs gRPC)

The picture below applies to the Kafka and gRPC backends -- the other
five don't make a transit-network choice.

| Model | Persistence | Replay | Latency | Failure mode | Use when |
| ------- | ------------- | -------- | --------- | -------------- | ---------- |
| **Kafka-mediated** | Yes (broker disk) | Yes | ~ms | Producer keeps writing if consumer down | Default for staged pipelines, audit-trail required, consumer-failure tolerance matters |
| **Direct gRPC** | No | No | ~us | Sender fails fast if receiver down | Tight data-plane mesh, latency-sensitive, broker overhead unacceptable |

Apps pick per stage, from config alone: a binary built with both features reads from Kafka or takes a gRPC push.

---

## Kafka

`rdkafka`, linked statically in the hyperi-ci release build and against the system
`librdkafka-dev` in a dev build -- see
[../feature-flags.md](../feature-flags.md#native-dependencies) for the package matrix.
Profile-based config (`production`, `devtest`) with
`librdkafka_overrides` for fine control. Supports auto-discovery
(`auto_discover: true` with include/exclude regex), SASL/SSL,
suppression rules (`_load` masks `_land` by convention).

```yaml
transport:
  output:
    type: kafka
    kafka:
      profile: production
      brokers: ["kafka-0:9092", "kafka-1:9092"]
      group: my-app
      topics: ["events.land"]
      security_protocol: sasl_ssl
      sasl_mechanism: SCRAM-SHA-512
      sasl_username: myapp
```

The cascade does not expand `${...}` in a file, so set `sasl_password` in the environment ([../core-pillars/config.md](../core-pillars/config.md)).

### Providers

`provider` sets `security_protocol` and `sasl_mechanism` for a known platform, so neither is set by hand. The table matches scalo-py's ([providers.rs](../../src/transport/kafka/providers.rs)).

| `provider` | `security_protocol` | `sasl_mechanism` | In `contract::DEFAULT_ALLOWED` |
| --- | --- | --- | --- |
| `strimzi` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `redpanda` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `strimzi-no-tls` | `SASL_PLAINTEXT` | `SCRAM-SHA-512` | no |
| `redpanda-no-tls` | `SASL_PLAINTEXT` | `SCRAM-SHA-512` | no |
| `msk` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `redpanda-cloud` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `confluent-cloud` | `SASL_SSL` | `PLAIN` | yes |
| `plaintext` | `PLAINTEXT` | none | yes |
| `msk_iam` | `SASL_SSL` | `OAUTHBEARER` | no, and `apply_provider` refuses it |

The `-no-tls` keys are the same self-hosted brokers on a TLS-off listener. Only SCRAM has one, because its challenge-response never sends the password. A strict allow-list built on `DEFAULT_ALLOWED` refuses both, and in production the security floor below refuses `sasl_plaintext` unless `allow_insecure_transport` is set.

### Connection and security

- TLS: the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)), mapped onto librdkafka's properties. `trust: bundle` with one CA file sets `ssl.ca.location`, and several files, or `native` with files (the OS store read through `rustls-native-certs`, then the files), go into `ssl.ca.pem`. The profile sets `ssl.cipher.suites`, `ssl.curves.list` and `ssl.sigalgs.list`, a `tls.exception` widens its groups, signatures and TLS 1.2 suites, and its version floor goes through `OPENSSL_CONF` ([../tls-kafka.md](../tls-kafka.md)). A raw map that sets one of the three lists fails the load. An app running librdkafka in a child process gets the profile's properties and floor file from `librdkafka_tls_settings` and `write_openssl_floor` ([../tls-kafka.md](../tls-kafka.md#kafka-in-a-child-process-and-other-programs)). Pins, `server_name` and a classical `key_share` are refused, and `platform` is the Windows store, Windows only.
- CA trust: with TLS on (`ssl` or `sasl_ssl`) and neither `tls.ca_paths` nor a raw `ssl.ca.location` or `ssl.ca.pem` set, the consumer, producer and admin clients set `ssl.ca.location` to the bundle `SSL_CERT_FILE` names, else the directory `SSL_CERT_DIR` names, else `probe`. librdkafka's probe reads neither variable, so a private CA a deployment delivers through `SSL_CERT_FILE` is passed on, and with neither set the statically linked OpenSSL still finds the system bundle on RHEL and UBI bases as well as Debian. A blank variable counts as unset. A CA named anywhere wins.
- Security floor: every constructor that builds a client from a `KafkaConfig` applies `provider`, then runs `KafkaConfig::validate`: `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new` and its profile shorthands, `KafkaAdmin::new`, `TopicResolver::new` and the Kafka DLQ backend. In any environment it rejects an unknown `provider`, `msk_iam` (AWS IAM auth needs a SigV4-signed OAUTHBEARER token, which scalo cannot generate, so use `msk` with SCRAM), a `PLAIN` SASL mechanism unless the transport is `sasl_ssl`, and the removed `ssl_skip_verify` key (trust the broker's CA with `tls.ca_paths`). Where `APP_ENV` (else `ENVIRONMENT`, else `ENV`) is `production` or `prod`, it rejects certificate verification turned off in a raw librdkafka map or `ssl.endpoint.identification.algorithm: none`, and `plaintext` or `sasl_plaintext` without `allow_insecure_transport: true`. In production it rejects a raw map's `sasl.oauthbearer.token.endpoint.url` that is not an `https` URL (a URL with no scheme included), which would send the OAUTHBEARER client secret in cleartext. That key has no typed field. In any environment it rejects a raw map that sets `ssl.cipher.suites`, `ssl.curves.list` or `ssl.sigalgs.list`, which `tls.profile` and `tls.exception` own. Each rule judges the typed field and every value `librdkafka_overrides`, `sizing.producer_librdkafka`, `sizing.consumer_librdkafka` or `extra_config` gives `security.protocol`, `sasl.mechanism` (or `sasl.mechanisms`), `enable.ssl.certificate.verification` or `ssl.endpoint.identification.algorithm`, keys and values in any case, so no raw map takes a client below the floor. A refusal a raw map caused names the map and the key. The consumer runs the typed `security_protocol` and `sasl_mechanism` over those maps, and the producer and admin clients run the maps' values, so an override to `ssl` does not lift a typed `plaintext` either. The refusal is `TransportError::Config`. `Dlq::spawn` leaves a refused Kafka backend out with a WARN and runs the others (see [the DLQ page](../pipeline/dlq.md)). `producer_client_config` does neither step, so an app building its own client from it calls `apply_provider` and `validate` first.
- Client build errors: when librdkafka rejects a key, a value or a combination of them, such as `enable.idempotence: true` with `acks: 1`, building a client fails with `TransportError::Config`, which `is_fatal()` reports, so the app stops rather than retrying. That holds for `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new`, `KafkaAdmin::new` and the admin's group consumers. The message names the client, the key and librdkafka's reason. librdkafka quotes some refused values in that reason, so the configured value, whole and every whitespace- or comma-separated token of it, is replaced by `<redacted>`. A failure to start librdkafka's threads is `TransportError::Connection`.

### Receiving and committing

- Cancellation safety: `recv` polls on tokio's blocking pool, so a loop on it never holds a runtime worker. It is safe to drop at any `.await`, including its outage backoff and the wait after a repeated consumer rebuild: a poll still running when `recv` is dropped is kept, and the next `recv` returns its records, or an empty batch when the client it polled has been rebuilt since and the poll failed.
- Idle wait: with nothing queued, `recv` waits up to 50 ms for a record, then returns an empty batch.
- `close()`: stops receiving and keeps the consumer's group membership, so the final commit a service makes after closing its source lands. Dropping the transport leaves the group.
- `is_healthy()`: `false` after `close()`, for a fenced static member, and from a failed consumer rebuild, or a second one within 5 minutes with no record between, until a record arrives or the rebuilt client has run 5 minutes with no fatal error. It is `false` while a broker rejects the transport's credentials or TLS setup and none has yet accepted them (see [Refused credentials](#refused-credentials)), and while a topic is missing (see [Broker outages](#broker-outages)). Any other broker outage or receive error does not flip it.
- `/readyz`: the `transport:kafka` health check (`health` feature, which `cli-service` pulls) is `is_healthy()` plus first contact. It is unhealthy from construction until a broker first accepts the client: a broker `UP` in the client's statistics, a delivered record or a received one. A pod whose Kafka is unreachable at start is never ready, while `is_healthy()` and `healthcheck()` report no fault, so a boot probe does not fail on a broker slow to answer. With `statistics.interval.ms: 0` on every client of the transport, nothing reports a broker `UP`, so an idle client could never be proven: the check does not wait for first contact and is `is_healthy()` throughout.
- Group protocol: `classic` unless `consumer_protocol: consumer` opts in to KIP-848, and `group_protocol()` reports the one in use. A consumer librdkafka flags fatal is rebuilt by the next `recv`, as `classic` when the broker refused KIP-848, except a fenced static member, which is not. See [../kafka-consumer.md](../kafka-consumer.md).
- `commit()`: synchronous (`CommitMode::Sync`) on tokio's blocking pool, so a broker rejection reaches the caller. `commit_weak_async()` is the fire-and-forget form.
- Acknowledgements: `acknowledgements.enabled` (default `true`) from `<key>.kafka.acknowledgements`, or `with_acknowledgements`. Once armed (`AckControl::arm`, which the `BatchEngine` pipeline builder calls), every offset `recv` hands out is held until released, and `commit` or `release` moves each partition only up to its lowest offset still held. An `Errored` release keeps its offsets held, so no later release commits past them: they are read again after a restart or rebalance. `transport_ack_withheld` counts them, so a partition pinned that way can alert. Held offsets are kept per partition as ranges, and a receive that carries on from the last joins its range, so an hour of offsets at 10k records/s held on one partition costs about 500 KB. `transport_ack_held_bytes` counts a partly released range as its unreleased share of the range's bytes. A partition a rebalance revokes is its next owner's: its held offsets go, nothing of it is held or committed until an assignment gives it back, and an offset handed out before the revoke commits nothing when released, even after the partition comes back. Each token records which assignment of its partition read it. A revoke, an assignment and a consumer rebuild each start a new one, so a release or an `Errored` from an older assignment does nothing, whichever copy is released first. Records a rebuilt-away client read are never held. Two `recv` calls at once hold their offsets in the order they polled. A token built with `KafkaToken::new` records no assignment and is taken as the current one's, so pass back the token `recv` handed out, or rebuild it with `KafkaToken::with_assignment` from the `KafkaAssignment` its `assignment()` gave. Unarmed, `commit` commits the highest offset per partition. See [../pipeline/acknowledgements.md](../pipeline/acknowledgements.md).
- Revokes and partition leases: a partition a rebalance revokes is its next owner's, armed or not, and the next owner reads it again from the committed offset. `recv` never hands out a record read before a revoke of its partition in the same poll, and counts each one in `transport_revoke_discarded_total{transport="kafka",stage="receive"}`. A caller that holds records before writing them, a buffer that fills for seconds, takes each record's lease when `recv` returns it and before the next `recv`: `lease(topic, partition)`, one call per partition per batch. Right before the write, `holds(topic, partition, lease)` says whether the lease still stands. A revoke ends it, and so does a consumer rebuild, since the new client reads every partition again too. A partition given back, as an eager rebalance does at once, is under a new lease, so the copy read before the revoke and the copy read again never match, where asking whether the consumer holds the partition would keep both. A record whose lease has ended is discarded and counted with `discarded_after_revoke(n)` (`stage="buffer"`). Unarmed, its token stays out of `commit`, which commits the highest offset it is given and so could move the commit past a record nobody wrote. Armed, its token is released like that of any record the caller drops: an offset handed out before its partition's revoke commits nothing, and the release keeps the copy read again from stalling the partition's commit. `holds` reads the live assignment, so it covers a revoke served by a poll whose `recv` a `select!` arm dropped. The next owner reads a partition nothing has committed to yet from where `auto.offset.reset` points: the log start under `earliest`, the default. Under `latest` it starts at the log end, so a record of such a partition, left out by `recv` or discarded by a caller, is read by nobody. `lease`, `holds`, `discarded_after_revoke` and `PartitionLease` are public API.

### Sending to Kafka

- `send_batch()`: queues the whole block, then awaits every delivery
  report, so the block costs about one `linger.ms` window. Outbound filters
  apply per record first. `Ok` means every record was confirmed or filtered.
  Otherwise it is the first `Backpressured`/`Fatal` in record order and part
  of the block may be on the broker -- retry it whole (at-least-once).
  A record's `key` is its topic. Its `timestamp_ms` is the message timestamp,
  left to the producer's own time when it is unset or before the epoch, and
  `send` sets none. Its headers go on as Kafka headers, name to key and bytes
  to value, in order, and with `transport-trace` the active span's
  `traceparent` goes first and replaces a record header of that name.
  `send_record` carries them as `send_batch` does, and `send` has none.
- Header caps: a record carries at most 64 headers and 64 KiB of header names
  and values each way. The first header past either cap and every one after
  it is left off, counted in `transport_dropped_total{reason="headers_over_cap"}`
  and logged once per direction. `recv` puts every Kafka header on the
  record's `headers`, a header with no value as empty. A received header
  whose key is not UTF-8 is left off and counted under
  `reason="header_key_not_utf8"`.
- Sink confirmation: `confirms_delivery()` is `Remote`. `dead_letter_reason` names a record whose payload and headers are over `message.max.bytes` less 128 bytes of framing, and an outbound `dlq` filter match, so the pipeline dead-letters them itself instead of taking the `FilteredDlq` answer as handled.
- Topic creation: scalo's producers (the transport's, `KafkaProducer` and the Kafka DLQ's) set `allow.auto.create.topics: false`, where librdkafka's own producer default is `true`. A send to a missing topic backpressures until the topic exists, even on a broker with `auto.create.topics.enable` on. A producer that once wrote to a topic does not bring it back after a delete, which librdkafka's metadata refresh would otherwise do, idle or not. `allow_auto_create_topics: true` gives the broker's auto-create back, and a raw `librdkafka_overrides` or `sizing.producer_librdkafka` value wins over both. Consumers and admin clients are untouched, and librdkafka's consumer default is already `false`.

### Lag and statistics

- Position lag: `total_position_lag()` counts records past the consumer's read position. `total_consumer_lag` counts from the committed offset, so a commit held for delivery reads as backlog there and not here. A partition with nothing committed counts from the read position in both: the application's, else librdkafka's fetch position. Both count only the partitions the consumer holds, and measure to the log end, which librdkafka learns only from fetches. While it fetches nothing, because the gate paused the assignment or the local queue is at `queued.min.messages` or `queued.max.messages.kbytes`, the transport asks the broker for the end instead, once per statistics interval and no more often than once a second, so both keep rising ([../backpressure.md](../backpressure.md)). That end is the one librdkafka's own `consumer_lag` measures to, committed partition or not: the last stable offset under `read_committed`, librdkafka's default, which a transaction open upstream holds back, and the high watermark under `read_uncommitted`. The transport reads `isolation.level` from the consumer's own config, `librdkafka_overrides` included. A `StatsContext` built with `new()` counts as `read_committed`.
- Client statistics metrics: each statistics callback publishes the client's `rdkafka_global_msg_cnt` and `rdkafka_global_msg_size_bytes` (its producer queue), `rdkafka_broker_rtt_avg_seconds`, `rdkafka_broker_outbuf_cnt` and `rdkafka_broker_waitresp_cnt` per `broker`, the two per-partition series below, and `rdkafka_consumer_rebalance_count` once its group has rebalanced. Every `rdkafka_` series has `client_id`, the configured `client.id`, and `client_type`, `consumer` or `producer`, both from librdkafka's statistics. A transport's consumer and producer share its `client_id` and still keep separate series, as do transports with different `client_id`s. Two transports in one process with the same `client_id` write the same series, so give each its own. Both labels hold across a consumer rebuild and a restart, where librdkafka's handle name counts every client the process creates.
- Lag and assignment metrics: each statistics callback publishes `rdkafka_topic_partition_consumer_lag{client_id,client_type,topic,partition}` and `consumer_lag{group_id,topic,partition}` for every partition the consumer holds, committed or not, and sets `consumer_partitions_assigned{group_id}` to how many it holds. It publishes `rdkafka_topic_partition_committed_offset{client_id,client_type,topic,partition}` for every held partition with a commit. The per-partition series stop at 256 partitions per client: the lowest by topic name, then partition number, the same ones on every callback. A partition that a lower-numbered one displaces when the assignment grows keeps its last value until its revoke zeroes it. Each revoke and each assignment adds 1 to `consumer_rebalance_total{group_id}`, as librdkafka's own `rebalance_cnt` counts them. `group_id` is the `group.id` the consumer joins, `librdkafka_overrides` included, and holds across a consumer rebuild and a restart. Consumers in one process in different groups each keep their own series, and a revoke zeroes only its own group's `consumer_lag`. Two transports in one process in the same group write one `consumer_partitions_assigned`, so the last write wins. A `StatsContext` built with `new()` knows no group and writes the three without `group_id`, as `ConsumerMetrics`' own setters do. A partition's lag appears once librdkafka knows its end, from the first fetch reply or, while nothing is fetched, the end asked of the broker. A partition a rebalance revokes has its lag, `consumer_lag` and committed offset set to 0 at the revoke, and drops out of `partition_committed` and `partition_high_watermark` in `stats()`. librdkafka keeps reporting a revoked partition's last committed offset and high watermark, and the transport drops them. The transport's producer never rebalances, so it leaves `consumer_partitions_assigned` and `consumer_lag` alone. A `StatsContext` on a consumer of your own that takes partitions by `assign()` serves no rebalance either, and keeps the commit-only rule: lag for every partition with a committed offset, position lag from the application's or committed position, offsets for every partition librdkafka reports, and no `consumer_lag`.

### Broker outages

librdkafka reconnects and rejoins by itself, so an outage ends neither the consumer nor the producer.

| Call | Broker unavailable | Returned as an error |
| ------ | -------------------- | ---------------------- |
| `recv` | Empty batch, and the next poll waits a jittered backoff, 100 ms doubling to 2 s. A missing topic too, and while the consumer holds no partition readiness fails until one is assigned or a record arrives | ACL failure, bad config, an unlisted code: `TransportError::Recv`, readiness untouched. A librdkafka fatal error rebuilds the consumer and returns an empty batch. A fenced static member returns `TransportError::Recv` and fails readiness |
| `send` / `send_batch` | `Backpressured` once the queue stays full 5 s or a record outlives `message.timeout.ms` (default 300 s). A missing destination topic too: one warning per run, `transport_send_missing_topic_total`, and readiness fails until a send to that topic is delivered | ACL error: `Fatal`. Oversize record: `FilteredDlq`. Refused credentials or TLS setup: `Backpressured` and not ready, see below |
| `commit` | Retried with the same backoff for up to 60 s, never after `close()` | Once that runs out, or when a newer group generation owns the partitions: `TransportError::Commit`, which the `BatchEngine` driver logs and carries on from |

An auth or TLS failure is a refusal only until the credentials first work (a broker `UP`, a delivered record or a received one). After that it is a restarting broker. Neither ends the consumer. [classify.rs](../../src/transport/kafka/classify.rs) lists the transient codes, and an unlisted code is permanent and logged by name. A missing topic never ends the consumer, whatever `allow.auto.create.topics` says: a source not deployed yet, a failed topic create or a rebuilt broker all clear on their own. It logs one warning per run and counts `class="missing_topic"`. The consumer reads the topic once librdkafka's next metadata refresh lists it, every `topic.metadata.refresh.interval.ms` (5 min by default). Under KIP-848 librdkafka waits for the topic without raising an error, so readiness stays true. A permanent error met mid-drain comes back on the next `recv`, after the drained records. The next `recv` clears the transient and missing-topic errors queued while nothing polled, and any rebalance behind them, backing off once only if no record follows. A subscribed topic deleted under auto-discovery leaves the subscription at the next `topic_refresh_secs` refresh. When it was the last one, the consumer unsubscribes. The rebalance that revokes its partitions is served even while they keep raising errors, so topics found later are read. Counters: [../core-pillars/metrics.md](../core-pillars/metrics.md).

### Testing against a real broker

`transport-kafka-test-support` ([feature-flags.md](../feature-flags.md)) gives an app's integration tests the broker scalo's own suite uses, so the image is pinned once and not copied per repo. `shared_kafka(SUITE)` is the run's one PLAINTEXT broker, shared by every test process, and `kafka_spec(host_port)` is the spec for one a test holds alone (`shared_service::start_alone`), with `host_port` pinned when the test stops and starts the broker. `TlsBroker::start(&SUITE, test)` brings up Apache Kafka with TLS, mTLS, SASL_SSL, TLS 1.2-only and TLS 1.3-only listeners and generates the certificates (`broker.pki.file("ca.crt")`). Every container is named and labelled for the suite, as [`shared_service`](../../src/deployment/test_support/shared_service.rs) names them. `tests/kafka_tls.rs` is the worked example, with a refused row for each way a client can be turned away.

### Refused credentials

A bad CA, a rejected client certificate or a wrong SASL password never fails a produce call. librdkafka retries the connection and the record times out, which looks the same as an unreachable broker. The refusal arrives separately, on the client's error callback, with the code `SSL`, `Authentication`, `SaslAuthenticationFailed`, `IllegalSASLState` or `UnsupportedSASLMechanism`. A refusal never ends the service: a fixed CA bundle or certificate file, or a fix on the broker side, is picked up by the next rebuild. The SASL password is read from config once, when the transport is built, so a client-side password change needs a restart. A client no broker has yet accepted behaves like this:

- Log: one `ERROR` line when the refusal starts, naming the code and librdkafka's detail. Repeats of it are not logged. A broker accepting the client logs one `INFO` line.
- Metrics: `transport_auth_refused_total{transport="kafka"}` counts each refusal librdkafka reports, once per reconnect. `transport_refusal_rebuilds_total{transport="kafka"}` counts the rebuild rounds below.
- Readiness: `is_healthy()` and the `transport:kafka` health check report not-ready. `healthcheck()` returns `TransportError::Connection` carrying the same detail, which `is_fatal()` does not report.
- Sends: a full queue, a timeout, or a record dropped with a replaced producer comes back `Backpressured`, so the caller keeps the record and retries. The first send after a bad start waits out its `message.timeout.ms`, though the log line and readiness change come within a second or two.
- Receives: an empty batch after a backoff, counted as `transport_recv_errors_total{class="refused"}`.
- Rebuilds: librdkafka reads the CA bundle and certificate files only when it builds a client, so a fixed file reaches no client already built. A rebuild reuses the SASL password the transport was built with. While the refusal lasts, the transport replaces its producer 5 s after the refusal is seen, then on a doubling backoff up to 60 s. Each round also marks the consumer, and the next `recv` replaces it. A fixed setup is accepted within one round.
- Recovery: a refusal ends the first time a broker accepts the client (a broker `UP`, a delivered record or a received one).
- After that, one of those codes opens a run, logged once as a `WARN`: a broker restarting, which any success ends. A run that lasts `auth_refusal_grace_secs` (default 120) with no success is a rotated CA bundle, certificate or password, and the client is refused again as above: one `ERROR` line, not ready, rebuilt on the same backoff, ready again once a rebuilt client is accepted. The grace trades a restart ridden out as ready against a ready pod delivering nothing after a rotation. Raise it for brokers that take longer to restart. Nothing is lost either way, since a refused client backpressures.

A transport keeps this state per client role, one for its producer and one for its consumer, across that role's rebuilds. A broker checks credentials per connection, so a consumer still fetching on a connection it opened before a rotation does not hold off the producer's refusal, nor the other way round. Readiness needs every role the transport has to be accepted and not refused, and a role whose client has statistics off is not waited on for first contact. Only the refused role is rebuilt. A delivery, fetch, broker `UP` or refusal reported by a client the refusal watch has since replaced is ignored. A standalone `KafkaProducer` logs the refusal once and leaves its `send` unchanged.

A broker can drop the connection before the client learns why. Under TLS 1.3 a missing or untrusted client certificate (mTLS) is rejected only after the client's handshake completes, and a plaintext client on a TLS port is just disconnected. librdkafka reports both as `BrokerTransportFailure` or `AllBrokersDown`. The transport classifies on the code, never the rendered text, so these stay `Backpressured` and `is_healthy()`. No broker has accepted the client, so `/readyz` stays not-ready. The broker's own log names them.

Source: [../../src/transport/kafka/](../../src/transport/kafka/).

---

## gRPC

`tonic`, pure Rust. Each gRPC backend can be client-only
(`endpoint` set), server-only (`listen` set), or both. Default
recv-buffer 10k, max-message 16 MiB, no compression. The
[transport filter engine](filter-engine.md) is wired in the same as
every other backend.

```yaml
transport:
  output:
    type: grpc
    grpc:
      endpoint: "http://my-app:6000"
      max_message_size: 16777216
      compression: {codec: none}   # or gzip, or zstd with the compression feature. No level: tonic fixes it
```

`compression` is the codec the client sends with ([../compression.md](../compression.md)). A server reads gzip from any client, and zstd as well when the build has `compression`, whatever its own setting.

An `https://` endpoint runs TLS with the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)), or its defaults when there is none: profile, trust, CA files, `server_name` in place of the endpoint's host, client certificate and pins. A section beside an `http://` endpoint is refused. The channel runs scalo's rustls client over each stream it dials, through the proxy when one is set, and needs ALPN `h2`.

### Sending over gRPC

- Cancellation safety: `recv` reads from an internal mpsc, safe
  to drop. `send` is a single unary RPC -- drop cancels cleanly.
- Joined calls: `send_batch` joins small blocks for one endpoint into one call by default ([grpc.md](grpc.md)).
- Send deadline: `send_timeout_ms` (default 30 s, `0` for none) bounds the whole of each `send`, and of each request of a `send_batch`, DNS, connect and TLS handshake included, and a send past it is `Backpressured`. A dial whose DNS lookup, TCP connect or TLS handshake has not finished by nine tenths of the limit is abandoned, so the send that started it reports the failure and the next send dials afresh.
- Send failures: `Unavailable`, `ResourceExhausted`, `DeadlineExceeded` (`send_timeout_ms`), `Cancelled` (a server cutting the RPC at its deadline), and a connection that fails before the server answers are `Backpressured`, so an absent, restarting or overrun receiver is waited out. A failed TLS handshake (the server's certificate, name or key, or no version, suite or group in common) is `Fatal(Config)` naming the `TlsFailure`. A server turning our client certificate away under TLS 1.3 reaches the client as a closed connection, so it stays `Backpressured`. Any other status the server returns is `Fatal`. A send answered `Unavailable` with the `scalo-hold-expired` trailer, or ended by `DeadlineExceeded` or `Cancelled`, may still be delivered by the receiver, so the retry can duplicate it: it counts in `transport_redelivered_total{reason="hold_expired"|"deadline"}`.
- Dead connections: the client sends an HTTP/2 PING once a connection has read nothing for `send_timeout_ms` (30 s when it is `0`), and closes the connection when the PING goes unanswered for as long again. A receiver that stays connected but stops answering is dropped that way, and the next send dials afresh.
- Connect resolver: `GrpcTransport::builder(&config).resolver(Arc::new(routes))` dials the endpoint where a `ConnectResolver` says, under the port rule in [http.md](http.md#connect-resolver), with TLS and `:authority` on the endpoint's host. Each RPC then goes out on a connection of its own, closed once it is answered, so a changed answer takes the next call. A host the resolver has no answer for is `Backpressured`, and a `proxy` other than `none` beside a resolver fails the build.
- Message-size ceiling: `max_message_size` bounds the encoded request, measured uncompressed, as the receiver's decoder measures it. `send` returns `FilteredDlq` for a record over it without making the RPC, and for a record the receiver rejects with `OutOfRange` (its limit is lower, or compression grew the frame past it). `send_batch` sends a block over it, or over `max_batch_records` records and headers, as several `RouteBatch` requests, in order, each within both limits. Set a sender's `max_batch_records` no higher than its receiver's. A failure after the first leaves the earlier ones accepted, and the retry of the whole block sends them again. A record over the limit on its own is left out and counted in `transport_message_too_large_total`. The rest of the block is sent and the result is `FilteredDlq`, never `Ok`, and it names no record. An outbound `dlq` filter match in the block answers the same way. The record left out is DROPPED: it is counted in `pipeline_dead_letters_dropped_total{reason="too_large"}`, once the rest of the block is sent when there is a rest. To dead-letter it instead, take out every record `dead_letter_reason` names before the call, as the pipeline's `.sender(&sender)` does.

### Receiving

- TLS: `listen_tls` serves TLS on `listen` with the server section every listener reads ([../api/tls.md](../api/tls.md)): `profile`, `cert_file` or `cert_secret`, `key_file` or `key_secret`, `ca_files`, `client_auth`, `reload_interval_secs` and `handshake_timeout_ms`. The listener offers ALPN `h2`, the one protocol the client accepts. With `client_auth: required`, a client with no certificate from the CA sees a closed connection, so it is `Backpressured`. Unset, `listen` serves plaintext, which the build refuses with `APP_ENV=production` unless `allow_insecure_transport: true` opts in, for an audited case such as mesh-encrypted in-cluster traffic ([runtime-context](../runtime/runtime-context.md)). A loopback `listen` (127.0.0.0/8, `::1` or `localhost`) needs neither, because its traffic never leaves the host or pod. `listen_tls` without `listen` is refused at build.

```yaml
transport:
  input:
    type: grpc
    grpc:
      listen: 0.0.0.0:6000
      listen_tls:
        cert_file: /etc/tls/push.pem
        key_file: /etc/tls/push.key
```

- Acknowledgement: unarmed, or with acknowledgements disabled, the server answers once the records are queued for `recv`, not once the consumer reads them. Armed, it answers once they are released: see [Held responses](#held-responses). A full queue (`recv_buffer_size`) answers `ResourceExhausted`.
- Limits: the queue also holds at most `max_queued_bytes` of payload (default 64 MiB, `0` off). A push past it answers `ResourceExhausted`, or `Unavailable` for a Vector push, and a push into an empty queue is always taken. A connection may open `max_concurrent_streams` streams (64), and the server works on `max_requests_per_connection` requests at once on it (64). Each open stream can reserve up to `max_message_size` before its body arrives, so these bound a connection's memory. The server holds at most `max_connections` connections (10,000, `0` off) and closes one past it as it is accepted. A `RouteBatch` or `Push` holding more than `max_batch_records` records and headers, or metadata entries for a `Push` (1,000,000, `0` off), is refused with `ResourceExhausted` before it is decoded. A Vector `PushEvents` counts its events, log fields, map entries, list items and metric tags against the same limit, at any depth. A record of 2 bytes on the wire decodes to about 100, so this bounds a 16 MiB message at about 100 MiB decoded. Every gRPC receiver in a process decodes with the lowest value any of them sets. The server PINGs an idle connection every `http2_keepalive_interval_ms` (60 s) and closes it when the PING goes unanswered for `http2_keepalive_timeout_ms` (20 s). `request_timeout_ms` (off by default) answers `Cancelled` past it. Keep it above `max_hold_ms` on an armed receiver.
- `RouteBatch`: each record's headers, the dedup key among them, reach `recv` on its `Record`. A batch is queued whole or not at all. One with more records than `recv_buffer_size` never fits the queue, so it is held whole in a slot of its own, one batch at a time: it lands in one step, or is answered `ResourceExhausted` with nothing queued while an earlier one is still waiting. `recv` hands that batch over before the queue, so the receiver holds at most `recv_buffer_size` records plus one such batch. Each request takes one contiguous range of token sequence numbers.
- `close()`: rejects new pushes with `Unavailable`, which senders retry, and keeps every acknowledged record: `recv` returns them, then `TransportError::Closed`. Held responses are answered as their records are released, and those still held at the drain deadline (`drain_deadline`, default 20 s, kept under the pod's termination grace period) are answered `Unavailable`. Open connections finish their in-flight RPCs on their own, the listener is free when `close()` returns, and a client that never finishes its RPC does not hold it open. Dropping the transport stops the server too, and answers every held response `Unavailable` at once.
- Shutdown order: `close()`, then `recv` until `Closed`, releasing each block as it completes, then flush. A service that stops calling `recv` before it returns `Closed` loses the records still queued, whenever it closes.
- Counters: receipts count in `transport_received_*`, never in `transport_sent_total`.
- `is_healthy()`: `false` after `close()`. Sets the `transport_healthy{transport="grpc"}` gauge on every read.
- `commit()`: no-op -- gRPC has no persistence to advance. `release` answers held responses.

Source: [../../src/transport/grpc/](../../src/transport/grpc/).

### Held responses

A server armed by a caller that releases every token it takes answers a push only once its records are released: `OK` when every one was delivered, dropped by policy or dead-lettered, `Unavailable` when any was not, which senders retry. A caller that never arms it keeps the answer at enqueue, so an existing service is not stalled by a release it never makes.

- Arming: an app that releases every token it takes, through the `BatchEngine` pipeline builder or `SourceAck`, builds its server armed: `GrpcTransport::builder(..).armed(true)`, or `AnyReceiver::from_config_armed(key)` / `from_config_with_governor_armed(key, governor)`. The server is then armed before it listens, so the first push that can arrive, native or Vector-compat, is held. Arming later with `AckControl::arm`, as the pipeline does, leaves every push before that call answered at enqueue and unprotected. On an armed server `arm` changes nothing.

- Config: `acknowledgements.enabled` (default `true`) from `<key>.grpc.acknowledgements` when the factory builds the receiver, else `acknowledgements` on `GrpcTransport::builder` or `with_acknowledgements`. Disabled, the server answers at enqueue even when armed, and a release of its tokens does nothing. The limits below are set on the builder.
- Sink confirmation: as a sender, `confirms_delivery()` is `Remote`, and `dead_letter_reason` names a record over `max_message_size` on its own, measured as `send_batch` measures it, and an outbound `dlq` filter match.

- Hold budget: a held response is answered within the lesser of `max_hold` (default 25 s) and the sender's `grpc-timeout` less a margin of a tenth of it, at least 1 s and at most half. Past it the server answers `Unavailable` with the trailer `scalo-hold-expired: 1`, and the records stay held until released. tonic cuts a handler at the sender's deadline with `Cancelled`, which a sender cannot tell from a crash, so the answer goes first.
- Held-byte ceiling: held responses carry at most `max_held_bytes` of payload (default a quarter of the memory guard's limit, else 256 MiB). Past it a push is answered `ResourceExhausted` with `grpc-retry-pushback-ms: 1000`. One push is always admitted while nothing is held, so a request over the ceiling on its own still gets through. Held bytes are leased on the memory guard (`memory_guard`) from admission to answer. Admission runs governor, then ceiling, then queue.
- Pressure: a server built with a governor (`with_pressure`, or `pressure` on the builder) adds an `AckHeldSource` to the governor's latch, so held bytes near the ceiling pause Kafka intake and refuse pushes with `Unavailable` through the same gate as memory. See [../backpressure.md](../backpressure.md#held-responses).
- Tokens: each request takes one contiguous range of sequence numbers, and a token is found by its number alone, so a `GrpcToken` rebuilt from a stored `seq` releases the same record. Releasing a token twice counts once.
- Counters: `transport_ack_held` and `transport_ack_held_bytes` are gauges, and `transport_ack_latency_seconds{outcome}` runs from admission to answer. `transport_ack_released_total{outcome}` takes outcome `delivered`, `dropped`, `rejected`, `errored`, `expired`, `shutdown`, or `orphaned` for one freed after its sender went away unanswered. `transport_ack_refused_total{reason}` takes reason `ceiling`, `pressure`, `closed` or `full` (a receive queue with no room), counted while the server holds its responses.

### Hold ladder

In a chain of hops that each hold their sender's answer until the next hop has the records, every hop has to answer before its sender gives up. `transport::hold::HoldLadder` gives each hop its hold and its next-hop deadline by depth, so no hop copies its neighbour's number. It needs only the `transport` feature, so a Kafka-only build has it, and `transport::grpc` re-exports it beside `hold_budget`.

`HoldLadder::DEFAULT` has a 25 s top, the gRPC server's default `max_hold`, and a 5 s step:

| Depth | `hold` | `next_hop_deadline` |
| --- | --- | --- |
| 0 | 25 s | 20 s |
| 1 | 18 s | 15 s |
| 2 | 13.5 s | 10 s |
| 3 | 9 s | 5 s |

- Depth 0 holds for `top`. Depth `k` gives the next hop `top - step * (k + 1)` and holds for the `hold_budget` of the deadline depth `k - 1` gives. Every hop holds for less than its sender waits, and waits on the next hop for less than it holds.
- `rung(depth)` is `None` past the last depth whose next-hop deadline is above zero. `rungs()` lists every rung, for a check that a chain shrinks at each hop.
- `HoldLadder::new(top, step)` refuses a step no longer than a tenth of `top` or 1 s, whichever is longer, because a hop would then hold past its own next-hop deadline. It refuses a `top` no longer than `step` too.
- Take the depth of your role in the longest flow you serve, and use it for every flow. Behind a shorter flow the hop holds for less than its nearer sender waits, which still answers that sender in time.
- A hop that reads from Kafka holds no push, but it still takes its depth, so the hop it sends to holds for less than its next-hop deadline.
- `next_hop_deadline` is the bound for a gRPC `send_timeout_ms`, or for a producer's `message.timeout.ms` while the hop holds its sender's answer.

### `transport-grpc-vector-compat`

Wire-compat shim for `vector.Vector/PushEvents`. Only used by
a Vector-compat transform consumer so legacy Vector sinks can target a native gRPC
endpoint without recompile. Enable with `vector_compat: true` in the
gRPC config -- the server then accepts both native and Vector RPCs on
the same listener. Not a separate backend, not for any other app.

From Vector 0.61 a `vector` sink address with no scheme means `https`, so a sink pointed at a plaintext listener needs an explicit `http://` address, or its TLS handshake fails and it retries without end.

A `PushEvents` request is queued whole or not at all: every event is converted first, then room for all of them is reserved in the receive queue, waiting while it is full. A receiver closed under the request rejects it with `Unavailable` (`receiver closed`), which Vector retries, and none of its events were queued. A request with more events than `recv_buffer_size` cannot be reserved at once, so it is queued one event at a time. If the receiver closes part-way, the events queued arrive again when Vector retries the request.

A `PushEvents` goes through the same intake as a native push: refused with `Unavailable` while the pressure governor holds intake (`GrpcTransport::with_pressure`), and counted in `transport_received_events_total` and `transport_received_bytes_total` (the JSON queued for `recv`) once queued. A refusal because the receiver closed counts in `transport_refused_total`.

Armed, a `PushEvents` is held like a native push, over the same registry, ceiling and hold budget, one entry per request: `OK` once its events are released, `Unavailable`, which Vector retries, when any was not delivered or the hold ran out. Metric events are skipped rather than queued, and a request that skipped any is released no better than `Dropped`. A request larger than `recv_buffer_size` that the receiver closes part-way is answered `Unavailable`, and the events queued still release.

`VectorCompatClient` (the sending side) connects in plaintext through `connect_lazy` and `connect_lazy_within`, which refuse an `https` endpoint when built. `connect_lazy_tls(endpoint, send_timeout_ms, &ClientTlsConfig)` connects over TLS instead, with the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)): profile, trust, CA files, `server_name`, client certificate and pins. The endpoint must be `https://`, and each file is read when the client is built, so a missing file, a file that is not PEM, no trusted root or a certificate without its key fails the call and not the first RPC. The channel runs scalo's rustls client over each stream, as `GrpcTransport` does. A dial whose DNS lookup or TCP connect is unfinished at nine tenths of the gRPC transport's default `send_timeout_ms` (30 s) is abandoned, so the call that started it returns an error and the next call dials afresh. `health_check`, a short probe, gives up at the full 30 s. `send_events` has no limit once connected: a Vector source with acknowledgements on holds `PushEvents` open until its own sink has delivered, and cutting that off to retry would push the same events twice. The client sends an HTTP/2 PING once a connection has read nothing for 30 s and closes the connection when the PING goes unanswered for 30 s more, so a send to a peer that stays connected but stops answering returns an error, and the next call dials afresh. A peer that holds the RPC and still answers the PING is waited on. `VectorCompatClient::connect_lazy_within(endpoint, send_timeout_ms)` sets that limit instead of 30 s, for the dial, the health check and the PING alike (0 = none, with the PING at 30 s). A transform that holds its own source's answer sets it below that hold, so a stalled dial fails while the source can still answer its sender.

`send_events` fails with `TransportError::Send`, which does not say whether a resend can succeed. `send_events_status` fails with the gRPC status instead, and `VectorCompatClient::is_permanent_rejection(&status)` names the refusals no resend clears:

| Code | Permanent | Why |
| --- | --- | --- |
| `DataLoss` | yes | Vector's `vector` source answers it when a sink it feeds rejected the events |
| `InvalidArgument` | yes | the source cannot use the request |
| `OutOfRange` | yes | the request is over the source's message-size limit |
| `Unavailable`, `ResourceExhausted` | no | the source is down, busy or shutting down |
| `DeadlineExceeded`, `Cancelled` | no | the send ran out of time, and the source may still take it |
| any other, `Unimplemented`, `PermissionDenied`, `Unauthenticated` included | no | a configuration fault, not these events: dropping them would lose them |

A status carrying a source error is the client's own connection failing, and is never permanent. A caller holding its source releases a permanent refusal `Rejected` (dead-lettered) or `Dropped`, and holds and resends everything else. One it drops counts in `pipeline_dead_letters_dropped_total{reason="rejected"}`, the `transport::DEAD_LETTER_REJECTED` label.

Source: [../../src/transport/vector_compat/](../../src/transport/vector_compat/).

---

## Memory

`tokio::sync::mpsc` bounded channel. Same-process only -- sender and
receiver are tied to the same `MemoryTransport` instance. **Not a
deployable backend** -- for tests and in-process pipelines (e.g.
unit tests against the `BatchEngine`).
A record sent through `send_record` or `send_batch` comes back from `recv`
with its headers, the dedup key among them. `send` has none.

```yaml
transport:
  output:
    type: memory
    memory:
      buffer_size: 1000
      recv_timeout_ms: 100
```

- Cancellation safety: `recv` waits on the channel under `tokio::time::timeout`
  (`recv_timeout_ms`) -- safe to drop.
- `close()`: rejects every `send` from then on, and keeps what `send` accepted: `recv` returns it, then `TransportError::Closed`.
- `is_healthy()`: `!closed` -- atomic flag flipped by `close()`.
- `commit()`: advances an internal `AtomicU64` sequence.
- Acknowledgements: none to hold. `<key>.memory.acknowledgements` has no effect, and the factory warns once.

Source: [../../src/transport/memory/](../../src/transport/memory/).

---

## File

NDJSON file I/O. Each record sent is one newline-delimited line, and a
`send_batch` block goes to the file in one write through `io::NdjsonWriter`.
A write lands whole: a failed one is cut back off the file. When the first
send opens a file whose last line has no newline, as a crash mid-write leaves
it, that line is cut off before the next record, logged at warn with
`cut_bytes`, and counted in `file_writer_cut_bytes_total{writer}`. So a
half-written record never joins the next one.

Read side tracks a byte offset and persists it to a `.pos` sidecar
file so reads survive restarts. `FileToken` has the byte offset, and
`commit()` writes the highest committed offset to a temporary file, syncs it
and renames it over the sidecar. Only a line ending in `\n` becomes a record,
so a reader racing an appender holds a half-written line until it is finished.
A line over `max_line_bytes` (16 MiB, newline included) is read past without
being held: `recv` returns it as a dead letter carrying its first
`max_line_bytes`, counts it in `transport_message_too_large_total`, and its
offset commits with the block.

```yaml
transport:
  output:
    type: file
    delivery: flush
    file:
      path: "/var/log/myapp/events.ndjson"
      append: true              # false empties the file at the first send
      max_line_bytes: 16777216
      recv_timeout_ms: 100      # as a source: longest recv waits at the end for a line; 0 returns at once
      rotation: never           # never (default) | hourly | daily, by local time
      max_bytes: 104857600      # rotate before a write that would pass this; unset: no size rotation
      max_files: 5              # rotated files kept; unset: no count limit
      naming: stamped           # stamped (default) | numbered: <path>.1 newest to <path>.<max_files>
      max_age_days: 30          # unset (default): no age limit
      compress_rotated: {codec: none}  # gzip or zstd compresses all but the six newest rotated files
      durable: false            # true: sync the file after each block, the folder after a create or rotation
      file_mode: "0600"         # files created, before the umask. Unix only
      dir_mode: "0700"          # folders created, before the umask. Unix only
      acknowledgements:         # as a source: absent, the highest offset released is saved
        enabled: true           # save only past lines delivered, in order, and follow rotation
```

Rotation renames the file to `<path>.<local YYYYMMDDTHHMMSS>`, adding `.1`,
`.2` within one second, and starts a new one. Size and time rotation work
together: either triggers it. A block larger than `max_bytes` still lands
whole, in a file of its own. A rotation the folder refuses (a read-only folder,
say) is logged at warn, the block goes into the current file, and rotation is tried again after 250 ms, doubling to
30 s. A reader of the same path follows a rotation only with acknowledgements
on (below), so otherwise rotate only a file nothing reads through this
transport. Each rotation is logged at info and
counted in `file_writer_rotations_total{writer, trigger}`.

`naming: numbered` names rotated files by number, newest first: each rotation moves `<path>.1` onwards up one, renames the file to `<path>.1` and deletes numbers past `max_files` (`0` keeps none, unset keeps all). Numbered files carry no date and stay uncompressed, so `max_age_days` or a `compress_rotated` codec beside it fails the build. Rotated files of the other naming are left alone.

The DLQ file backend (`dlq.file`) and the file output take `naming` too. Their `max_age_days` is unset by default, which means 30 days for the DLQ and 7 for the file output under `stamped`, and no age limit under `numbered`. Their `compress_rotated` defaults to gzip, so a numbered one sets `compress_rotated: {codec: none}`.

`durable: true` makes a block that returned `Ok` survive power loss, at the
cost of a disk flush per block. Without it a block is in the kernel page
cache when `send` returns.

Missing folders are created with `dir_mode`, and a new file with
`file_mode`, both private by default in this transport. The DLQ file backend
and the file output leave them unset, so the process umask decides there and
an operator or shipper can read the files. A file or folder that already exists
keeps its mode. On Windows the modes are ignored: a file takes its folder's
ACL, so set the ACL on the folder.

- Cancellation safety: `recv` keeps a partly read line, and any
  records it has not returned yet, in the transport, so a dropped call
  loses nothing and the next `recv` returns them. Offsets count every
  byte of a line read across dropped calls.
- Line bytes: passed through as read, so a line need not be UTF-8.
- `is_healthy()`: `!closed` atomic flag.
- Delivery guarantee: `Written`, so a factory-built sender needs `delivery: flush` ([custom.md](custom.md#delivery-guarantee)).
- Acknowledgements: off without a `<key>.file.acknowledgements` section, and the highest offset released is saved. On, the position moves only past lines released delivered, in file order, so an `Errored` block holds it. On Unix the sidecar adds `<dev>:<ino>` and the reader follows a rotation once the renamed file's last line is released. A restart finds a rotated file by inode, or WARNs that its tail is lost.

Source: [../../src/transport/file.rs](../../src/transport/file.rs).

---

## Pipe

Reads from stdin, writes to stdout. Newline-delimited, one line per
message. The `destination` arg to `send()` is ignored -- there's only one
stdout. `PipeToken` is a monotonic sequence number, and `commit()` is a
no-op because stdin is forward-only.

```yaml
transport:
  output:
    type: pipe
    delivery: flush
    pipe:
      recv_timeout_ms: 100
```

- Cancellation safety: `recv` keeps a partly read line, and any
  records it has not returned yet, in the transport, so a dropped call
  or an expired `recv_timeout_ms` loses nothing and the next `recv`
  returns them.
- Line bytes: passed through as read, so a line need not be UTF-8.
- `is_healthy()`: `!closed`, and `false` when its filters failed to build.
- Delivery guarantee: `Written`, so a factory-built sender needs `delivery: flush`.
- Acknowledgements: none to hold. `<key>.pipe.acknowledgements` has no effect, and the factory warns once.

Source: [../../src/transport/pipe.rs](../../src/transport/pipe.rs).

---

## HTTP

Two halves, independent: `endpoint` enables send (POST to URL),
`listen` enables receive (embedded axum on `recv_path`, default
`/ingest`). The receive side needs the `http-server` feature
(transitively for axum). Bounded recv-buffer with backpressure.

```yaml
transport:
  output:
    type: http
    http:
      endpoint: "http://collector:8080/ingest"
      # OR for receive:
      listen: "0.0.0.0:8080"
      recv_path: "/ingest"
      recv_buffer_size: 10000       # requests queued, each with all its records
      max_body_bytes: 16777216      # one request's body, 413 above it
      max_in_flight_bytes: 67108864 # bodies read and queued at once
      body_timeout_ms: 30000        # a body slower than this fails and frees its bytes
      max_hold_ms: 25000            # longest a held response waits, then 503
      max_held_bytes: 268435456     # bodies held for their answer at once
      max_connections: 10000        # open sockets, excess closed at accept, 0 none
      header_read_timeout_ms: 30000 # time to send a request's headers, 0 none
      acknowledgements:             # absent: off, answered at enqueue
        enabled: true               # hold each answer until delivery, once armed
```

- Connections: one past `max_connections` is closed at accept and counted in `http_server_connections_closed_total{server="transport", reason="over_limit"}`. A client that hasn't sent a request's headers within `header_read_timeout_ms` is closed, so idle sockets can't pile up.
- Admission: a POST is checked before its body is read. A held governor answers 503, then the request reserves its declared `Content-Length` (or `max_body_bytes` without one) from `max_in_flight_bytes`, and answers 503 with `Retry-After: 1` when that does not fit. The bytes stay reserved while the body's records are queued and come back as `recv` takes the last one, so bodies read and queued never exceed `max_in_flight_bytes`.
- Body framing: `framing` splits each body into records, and `json` takes an array or NDJSON on one path, see [http.md](http.md#receiving-body-framing). A declared length over `max_body_bytes` is 413 at once. `max_in_flight_bytes` below `max_body_bytes` is refused at construction.
- Content-Encoding: none or `identity` queues the body as it came. `gzip` and `zstd` are decoded through [`scalo::compression`](../compression.md) before the record is queued, to at most `max_body_bytes`: past that is 413, and bytes that do not decode are 400. Decoding reserves `max_body_bytes` more from `max_in_flight_bytes` for its output, answering 503 when that does not fit, and the record then holds its decoded size. Any other coding, or a list of codings, is 415 before the body is read. Nothing refused is queued.

- Client TLS: the `tls` section ([../api/tls.md](../api/tls.md#client-trust)), with `pin_sha256` for key pins. Unset, it is `cnsa2` with `native` trust. `server_name` is refused: the endpoint's host is the name checked.
- Cancellation safety: send is `reqwest`'s async path -- drop
  cancels the in-flight request. Receive drains from an internal
  mpsc, drop-safe.
- Sending: credentials, headers, body framing, compression, failover, proxy, redirects and what each status answers are in [http.md](http.md). A refused, reset or timed-out connection, 408, 429 and every 5xx are retried. 400, 413 and 422 are `Reject`. Any other 3xx or 4xx is `Fatal(Config)`, which a tiered sink's drain keeps spooled until the sink is fixed.
- Acknowledgement: off unless a `<key>.http.acknowledgements` section is present (`HttpTransport::builder(..).acknowledgements(..)`), unlike Kafka and gRPC. On and armed (`AnyReceiver::from_config_armed`, `.armed(true)`), a POST is answered 200 only once every record of its body is delivered, dropped by policy or dead-lettered. A record released `Errored`, a hold past `max_hold_ms` (0 is refused), and a POST that would pass `max_held_bytes` get 503 with `Retry-After: 1`, and the sender resends the whole body. Held bytes feed the governor's `ack_held` source. Unarmed or off, 200 comes once the records are queued, so a crash loses what was answered. A full queue, a held inbound gate and a closed receiver answer 503 either way.
- `close()`: answers new POSTs with 503, which senders retry, and keeps every queued record: `recv` returns them, then `TransportError::Closed`. A held answer is given as its records are released, or 503 at `max_hold_ms`. Open connections finish their in-flight requests on their own, the listener is free when `close()` returns, and a client that never finishes its request does not hold it open. Dropping the transport stops the server and answers every held POST 503.
- Shutdown order: `close()`, then `recv` until `Closed`, then flush. The `BatchEngine` run loops do this at shutdown ([../pipeline/batch-engine-run-loops.md](../pipeline/batch-engine-run-loops.md#shutdown)). Flushing first loses the records still queued.
- Counters: receipts count in `transport_received_*`, never in `transport_sent_total`.
- `is_healthy()`: `!closed`. Does not probe the endpoint.

Source: [../../src/transport/http.rs](../../src/transport/http.rs).

---

## Filter wiring

Every backend reads `filters_in` and `filters_out` from its own
config section and instantiates a [`TransportFilterEngine`](filter-engine.md)
at construction. No backend-specific filter code -- the engine is the
same across all seven. A backend with no filters configured skips the
engine, and Tier-1 filters run without [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md).

---

## Related

- [README.md](README.md) -- traits, factory, enum dispatch
- [filter-engine.md](filter-engine.md) -- embedded filtering
- [routing.md](routing.md) -- per-key dispatch over multiple backends
- [../feature-flags.md](../feature-flags.md) -- feature-to-dep table
- [../integration.md](../integration.md) -- ServiceApp recipe
- [../pipeline/dlq.md](../pipeline/dlq.md) -- DLQ sink backends
