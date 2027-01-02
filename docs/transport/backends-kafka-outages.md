# Kafka outages and refused credentials

What the Kafka transport does when a broker is down or turns a client away, and how to test against a real broker. Setup is in [backends-kafka.md](backends-kafka.md).

---

## Broker outages

librdkafka reconnects and rejoins by itself, so an outage ends neither the consumer nor the producer.

For each call, what a broker outage does and what comes back as an error:

- `recv`, broker unavailable: an empty batch, and the next poll waits a jittered backoff, 100 ms doubling to 2 s. A missing topic too, and while the consumer holds no partition readiness fails until one is assigned or a record arrives.
- `recv`, returned as an error: an ACL failure, bad config or an unlisted code is `TransportError::Recv`, readiness untouched. A librdkafka fatal error rebuilds the consumer and returns an empty batch. A fenced static member returns `TransportError::Recv` and fails readiness.
- `send` / `send_batch`, broker unavailable: `Backpressured` once the queue stays full 5 s or a record outlives `message.timeout.ms` (default 300 s). A missing destination topic too: one warning per run, `transport_send_missing_topic_total`, and readiness fails until a send to that topic is delivered. `KafkaTransport::is_destination_missing(topic)` says whether one topic is in that state, and `missing_destinations()` lists them all.
- `send` / `send_batch`, returned as an error: an ACL error is `Fatal`. An oversize record is `FilteredDlq`. A record the broker refuses (`InvalidRecord`, `InvalidTimestamp`, `InvalidTopic`) is `Reject`, and a [`SinkStack`](../pipeline/sink-stack.md) resends the block record by record and dead-letters that one. Rejected credentials, a rejected TLS setup and a producer that a fatal error ended are all `Backpressured` and not ready (see below).
- `commit`, broker unavailable: retried with the same backoff for up to 60 s, never after `close()`.
- `commit`, returned as an error: once that runs out, or when a newer group generation owns the partitions, `TransportError::Commit`, which the `BatchEngine` driver logs and carries on from.

---

## Errors and missing topics

An auth or TLS failure is a refusal only until the credentials first work (a broker `UP`, a delivered record or a received one). After that it is a restarting broker, until a run of them lasts `auth_refusal_grace_secs`. Neither ends the consumer. [classify.rs](../../crates/scalo/src/sub/transport/kafka/classify.rs) lists the transient codes, and an unlisted code is permanent and logged by name. A missing topic never ends the consumer, whatever `allow.auto.create.topics` says: the consumer polls on until the topic is there. scalo doesn't create it, unless a raw librdkafka setting or a producer's `allow_auto_create_topics` turns that on. It logs one warning per run and counts `class="missing_topic"`.

The consumer reads the topic once librdkafka's next metadata refresh lists it, every `topic.metadata.refresh.interval.ms` (5 min by default). Under KIP-848 librdkafka waits for the topic without raising an error, so readiness stays true. A permanent error met mid-drain comes back on the next `recv`, after the drained records. The next `recv` clears the transient and missing-topic errors queued while nothing polled, and any rebalance behind them, backing off once only if no record follows. A subscribed topic deleted under auto-discovery leaves the subscription at the next `topic_refresh_secs` refresh. When it was the last one, the consumer unsubscribes.

The rebalance that revokes its partitions is served even while they keep raising errors, so topics found later are read. Counters: [../core-pillars/metrics.md](../core-pillars/metrics.md).

---

## Refused credentials

A bad CA, a rejected client certificate or a wrong SASL password never fails a produce call. librdkafka retries the connection and the record times out, which looks the same as an unreachable broker. The refusal arrives separately, on the client's error callback, with the code `SSL`, `Authentication`, `SaslAuthenticationFailed`, `IllegalSASLState` or `UnsupportedSASLMechanism`. A refusal never ends the service: a fixed CA bundle or certificate file, or a fix on the broker side, is picked up by the next rebuild. The SASL password is read from config once, when the transport is built, so a client-side password change needs a restart. A client no broker has yet accepted behaves like this:

- Log: one `ERROR` line when the refusal starts, naming the code and librdkafka's detail. Repeats of it are not logged. A broker accepting the client logs one `INFO` line.
- Metrics: `transport_auth_refused_total{transport="kafka"}` counts each refusal librdkafka reports, once per reconnect. `transport_refusal_rebuilds_total{transport="kafka"}` counts the rebuild rounds below.
- Readiness: `is_healthy()` and the `transport:kafka` health check report not-ready. `healthcheck()` returns `TransportError::Connection` carrying the same detail, which `is_fatal()` does not report.
- Sends: a full queue, a timeout, or a record dropped with a replaced producer comes back `Backpressured`, so the caller keeps the record and retries. The first send after a bad start waits out its `message.timeout.ms`, though the log line and readiness change come within a second or two.
- Receives: an empty batch after a backoff, counted as `transport_recv_errors_total{class="refused"}`.

---

## Rebuilds and recovery

- Rebuilds: librdkafka reads the CA bundle and certificate files only when it builds a client, so a fixed file reaches no client already built. A rebuild reuses the SASL password the transport was built with.
- Several CA files: a producer with more than one, or with one beside the native roots, reads them once when the transport starts, so a change to one needs a restart. A consumer reads them again at each rebuild.
- Rounds: while the refusal lasts, the first round runs about 5 s after the refusal is seen, then on a doubling backoff up to 60 s. Each round replaces a refused producer, or has the next `recv` replace a refused consumer.
- Recovery: a refusal ends the first time a broker accepts the client (a broker `UP`, a delivered record or a received one).
- After that, one of those codes opens a run, logged once as a `WARN`: a broker restarting, which any success ends. A run that lasts `auth_refusal_grace_secs` (default 120) with no success is a rotated CA bundle, certificate or password, and the client is refused again as above: one `ERROR` line, not ready, rebuilt on the same backoff, ready again once a rebuilt client is accepted. The grace trades a restart ridden out as ready against a ready pod delivering nothing after a rotation. Raise it for brokers that take longer to restart. Nothing is lost either way, since a refused client backpressures.

---

## A producer that a fatal error ended

An idempotent producer (the default) stops for good when it loses count with the broker (`OutOfOrderSequenceNumber`) or the broker denies it idempotent writes. librdkafka drops its queue and fails every later send. The transport answers those records `Backpressured`, so the caller keeps them, and logs one `WARN` beside librdkafka's own `ERROR` lines.

It isn't ready until the producer is rebuilt, about 5 s after the error, whether or not anything is sending. A producer that ends again within 5 minutes waits twice as long each time, up to 60 s. A record the broker stored before the error can arrive twice. `transport_producer_rebuilds_total{transport="kafka"}` counts the rebuilds. A standalone `KafkaProducer` isn't rebuilt.

The Kafka [DLQ](../pipeline/dlq.md) backend rebuilds its producer at the first write after every delivery report is in, at most every 5 s. A write before that fails on Kafka and goes to the next backend. With Kafka alone, a `send` is counted as lost and a `write_confirmed` fails.

---

## Per-role state and early disconnects

A transport keeps one refusal state for its producer and one for its consumer, across that role's rebuilds. The producer's also has the fatal error that ended it, until a new one is in place. A broker checks credentials per connection, so a consumer still fetching on a connection it opened before a rotation doesn't hold off the producer's refusal, nor the other way round. Readiness needs every role the transport has to be accepted and not refused, and a role whose client has statistics off is not waited on for first contact. Only the role that is refused or ended is rebuilt.

A delivery, fetch, broker `UP` or refusal reported by a client the refusal watch has since replaced is ignored. A standalone `KafkaProducer` logs the refusal once and leaves its `send` unchanged.

A broker can drop the connection before the client learns why. Under TLS 1.3 a missing or untrusted client certificate (mTLS) is rejected only after the client's handshake completes, and a plaintext client on a TLS port is just disconnected. librdkafka reports both as `BrokerTransportFailure` or `AllBrokersDown`. The transport classifies on the code, never the rendered text, so these stay `Backpressured` and `is_healthy()`. No broker has accepted the client, so `/readyz` stays not-ready. The broker's own log names them.

---

## Testing against a real broker

On Unix `transport-kafka-test-support` ([feature-flags.md](../feature-flags.md)) gives an app's integration tests the broker scalo's own suite uses, so the image is pinned once and not copied per repo. `shared_kafka(SUITE)` is the run's one PLAINTEXT broker, shared by every test process under nextest (`cargo test` starts one a process), and `kafka_spec(host_port)` is the spec for one a test holds alone (`shared_service::start_alone`), with `host_port` pinned when the test stops and starts the broker. `TlsBroker::start(&SUITE, test)` brings up Apache Kafka with TLS, mTLS, SASL_SSL, TLS 1.2-only and TLS 1.3-only listeners and generates the certificates (`broker.pki.file("ca.crt")`). Every container is named and labelled for the suite, as [`shared_service`](../../crates/scalo/src/sub/deployment/test_support/shared_service.rs) names them.

`crates/scalo/tests/kafka_tls.rs` is the worked example, with a row for each credential and certificate that is rejected. `crates/scalo/tests/kafka_tls_floor.rs` has the TLS version.

---

Source: [../../crates/scalo/src/sub/transport/kafka/](../../crates/scalo/src/sub/transport/kafka/).
