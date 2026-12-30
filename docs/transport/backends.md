# Backends

The concrete backends behind the [transport traits](README.md). Each is gated behind its own feature flag, so apps pull only what they ship. Kafka, gRPC, File and HTTP have pages of their own, listed [below](#the-backend-pages).

The last column says whether the backend holds its source acknowledgement. File and HTTP hold it only when their `<key>.file.acknowledgements` or `<key>.http.acknowledgements` section is present, and HTTP answers at enqueue without one.

| Backend | Feature flag | Native dep | Use case | Source ack |
| --- | --- | --- | --- | --- |
| Kafka | `transport-kafka` | see below | Production default, persistence, replay | Yes |
| gRPC | `transport-grpc` | see below | Inter-service mesh, low latency | Yes |
| Memory | `transport-memory` | - | Unit tests, same-process pipelines | No, none to hold |
| File | `transport-file` | - | Debugging, audit trails, replay | With an `acknowledgements` section |
| Pipe | `transport-pipe` | - | Unix pipeline composition | No, none to hold |
| HTTP | `transport-http` | - | Webhook delivery, REST ingest | With an `acknowledgements` section |
| Syslog | `transport-syslog` | - | Syslog send and receive | No, none to hold |
| OTLP | `transport-otlp` | - | Send OpenTelemetry logs and metrics, receive logs | Yes, with `http-server` |
| UDP | `transport-udp` | - | One way, for a network with no path back | No, none to hold |
| Signed files | `transport-signed-files` | - | One way, for a link that takes only files | Yes, always |

- Kafka needs no native dep at runtime (static), and `librdkafka-dev` for a dev build.
- gRPC needs no native dep at runtime (pure Rust, `tonic`), and `protoc` to build.
- OTLP is pure Rust and needs no `protoc`.
- Syslog sends to receivers over TCP, TLS, UDP and RELP, and listens over TCP, TLS and UDP ([syslog.md](syslog.md)).
- OTLP sends log records, and an SDK's metrics through `OtlpMetricExporter`, to an OpenTelemetry collector ([otlp.md](otlp.md)). It receives logs as a transport, and all three signals through a service the app mounts ([otlp-receiving.md](otlp-receiving.md)).
- One-way UDP confirms nothing, so its sender needs `delivery: none` ([udp.md](udp.md)).
- Signed files build on Linux and macOS. Their sender needs `delivery: flush` or `none` ([signed-files.md](signed-files.md)).

A source that holds its acknowledgement releases it only once its records are delivered. See [../pipeline/acknowledgements.md](../pipeline/acknowledgements.md#which-sources-hold-it).

The Vector-compat shim lives behind `transport-grpc-vector-compat`, a wire-protocol overlay on the gRPC server ([backends-grpc-vector-compat.md](backends-grpc-vector-compat.md)).

---

## The backend pages

- Kafka: [backends-kafka.md](backends-kafka.md) for setup, providers and the security floor, [backends-kafka-sending.md](backends-kafka-sending.md), [backends-kafka-receiving.md](backends-kafka-receiving.md), [backends-kafka-lag.md](backends-kafka-lag.md) and [backends-kafka-outages.md](backends-kafka-outages.md).
- gRPC: [backends-grpc.md](backends-grpc.md) for setup and sending, [backends-grpc-receiving.md](backends-grpc-receiving.md), [backends-grpc-holds.md](backends-grpc-holds.md) for held responses and the hold ladder, and [backends-grpc-vector-compat.md](backends-grpc-vector-compat.md).
- File: [backends-file.md](backends-file.md).
- HTTP: [backends-http.md](backends-http.md), with sending in depth in [http.md](http.md).
- Syslog: [syslog.md](syslog.md), [syslog-receiving.md](syslog-receiving.md) and [syslog-failures.md](syslog-failures.md).
- OTLP: [otlp.md](otlp.md) and [otlp-receiving.md](otlp-receiving.md).
- One-way UDP: [udp.md](udp.md).
- Signed files: [signed-files.md](signed-files.md).

Memory and Pipe are short enough to sit below.

---

## Two deployment models (Kafka vs gRPC)

The picture below applies to the Kafka and gRPC backends -- the others don't make a transit-network choice.

| Model | Persistence | Replay | Latency |
| --- | --- | --- | --- |
| Kafka-mediated | Yes (broker disk) | Yes | ~ms |
| Direct gRPC | No | No | ~us |

- Kafka-mediated: the producer keeps writing if the consumer is down. Use it as the default for staged pipelines, when an audit trail is required, and when consumer-failure tolerance matters.
- Direct gRPC: nothing holds the records between hops, so a send to a down receiver comes back `Backpressured` and the caller keeps them. Use it for a tight data-plane mesh, when latency matters, or when broker overhead is unacceptable.

Apps pick per stage, from config alone: a binary built with both features reads from Kafka or takes a gRPC push.

---

## Memory

`tokio::sync::mpsc` bounded channel. Same-process only -- sender and receiver are tied to the same `MemoryTransport` instance. **Not a deployable backend** -- for tests and in-process pipelines (e.g. unit tests against the `BatchEngine`). A record sent through `send_record` or `send_batch` comes back from `recv` with its headers, the dedup key among them. `send` has none.

```yaml
transport:
  output:
    type: memory
    memory:
      buffer_size: 1000
      recv_timeout_ms: 100
```

- Cancellation safety: `recv` waits on the channel under `tokio::time::timeout` (`recv_timeout_ms`) -- safe to drop.
- `close()`: rejects every `send` from then on, and keeps what `send` accepted: `recv` returns it, then `TransportError::Closed`.
- `is_healthy()`: `!closed` -- atomic flag flipped by `close()`.
- `commit()`: advances an internal `AtomicU64` sequence.
- Acknowledgements: none to hold. `<key>.memory.acknowledgements` has no effect, and the factory warns once.

Source: [../../crates/scalo/src/sub/transport/memory/](../../crates/scalo/src/sub/transport/memory/).

---

## Pipe

Reads from stdin, writes to stdout. Newline-delimited, one line per message. The `destination` arg to `send()` is ignored -- there's only one stdout. `PipeToken` is a monotonic sequence number, and `commit()` is a no-op because stdin is forward-only.

```yaml
transport:
  output:
    type: pipe
    delivery: flush
    pipe:
      recv_timeout_ms: 100
```

- Cancellation safety: `recv` keeps a partly read line, and any records it has not returned yet, in the transport, so a dropped call or an expired `recv_timeout_ms` loses nothing and the next `recv` returns them.
- Line bytes: passed through as read, so a line need not be UTF-8.
- `is_healthy()`: `!closed`, and `false` when its filters failed to build.
- Delivery guarantee: `Written`, so a factory-built sender needs `delivery: flush`.
- Acknowledgements: none to hold. `<key>.pipe.acknowledgements` has no effect, and the factory warns once.

Source: [../../crates/scalo/src/sub/transport/pipe.rs](../../crates/scalo/src/sub/transport/pipe.rs).

---

## Filter wiring

Every backend reads `filters_in` and `filters_out` from its own config section (for syslog, OTLP, UDP and signed files `filters_in` goes in the `listen` section) and instantiates a [`TransportFilterEngine`](filter-engine.md) at construction. No backend-specific filter code -- the engine is the same across all backends. A backend with no filters configured skips the engine, and Tier-1 filters run without [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md).

---

## Related

- [README.md](README.md) -- traits, factory, enum dispatch
- [filter-engine.md](filter-engine.md) -- embedded filtering
- [routing.md](routing.md) -- per-key dispatch over multiple backends
- [../feature-flags.md](../feature-flags.md) -- feature-to-dep table
- [../integration.md](../integration.md) -- ServiceApp recipe
- [../pipeline/dlq.md](../pipeline/dlq.md) -- DLQ sink backends

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Kafka

Kafka moved to [backends-kafka.md](backends-kafka.md).

### gRPC

gRPC moved to [backends-grpc.md](backends-grpc.md).

### File

File moved to [backends-file.md](backends-file.md).

### HTTP

HTTP moved to [backends-http.md](backends-http.md).

### Held responses

Held responses moved to [backends-grpc-holds.md](backends-grpc-holds.md#held-responses).

### Hold ladder

The hold ladder moved to [backends-grpc-holds.md](backends-grpc-holds.md#hold-ladder).

### Sending to Kafka

Sending to Kafka moved to [backends-kafka-sending.md](backends-kafka-sending.md#sending-a-batch).

### Broker outages

Broker outages moved to [backends-kafka-outages.md](backends-kafka-outages.md#broker-outages).

### Refused credentials

Refused credentials moved to [backends-kafka-outages.md](backends-kafka-outages.md#refused-credentials).

### `transport-grpc-vector-compat`

The Vector-compat shim moved to [backends-grpc-vector-compat.md](backends-grpc-vector-compat.md).

### Sending over gRPC

Sending over gRPC moved to [backends-grpc.md](backends-grpc.md#sending-over-grpc).

### Providers

Providers moved to [backends-kafka.md](backends-kafka.md#providers).

### Connection and security

Connection and security moved to [backends-kafka.md](backends-kafka.md#tls-and-ca-trust), and its security floor to [backends-kafka.md](backends-kafka.md#security-floor).

### Receiving and committing

Receiving and committing moved to [backends-kafka-receiving.md](backends-kafka-receiving.md#receiving-and-committing).

### Lag and statistics

Lag and statistics moved to [backends-kafka-lag.md](backends-kafka-lag.md).

### Testing against a real broker

Testing against a real broker moved to [backends-kafka-outages.md](backends-kafka-outages.md#testing-against-a-real-broker).

### Receiving

gRPC receiving moved to [backends-grpc-receiving.md](backends-grpc-receiving.md).
