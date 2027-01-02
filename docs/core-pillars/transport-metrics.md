# Transport throughput metrics

The transport layer counts events and bytes in both directions, and counts the outages and held acknowledgements around them. The recorder and the server are in [metrics.md](metrics.md), and the per-backend behaviour is in [../transport/backends.md](../transport/backends.md).

---

## Throughput

The transport layer counts both events and bytes in both directions. All carry the `transport` label (backend kind: `kafka` / `grpc` / `http` / `file` / `pipe` / `syslog` / `otlp` / `udp` / `signed-files`) and the memory transport counts none. A record sent through a `RoutedSender` counts once under the transport that sent it, and only once it has landed.

Bytes are payload bytes, summed `payload.len()`. HTTP counts the framed body, compressed when it sends and decompressed when it receives. OTLP counts payloads when it sends, and the whole request, decompressed, when it receives. UDP counts payloads when it sends and whole messages when it receives, so compare its records. Syslog counts the formatted message bytes. A gRPC `RouteBatch` send also labels `transport_sent_total` with `path="batch"`.

| Metric | Direction | Meaning |
| --- | --- | --- |
| `transport_sent_total` | egress | events written to the wire |
| `transport_sent_bytes_total` | egress | raw bytes written to the wire |
| `transport_received_events_total` | ingress | events read off the wire |
| `transport_received_bytes_total` | ingress | raw bytes read off the wire |
| `transport_coalesced_calls_total` | egress | gRPC `RouteBatch` calls that joined blocks |
| `transport_coalesced_blocks_total` | egress | `send_batch` blocks those calls carried |
| `transport_coalesced_records_total` | egress | records those calls carried |
| `transport_coalesced_timeouts_total` | egress | blocks answered `Backpressured` at the timeout |

The coalesced series work as follows.

- `transport_coalesced_calls_total` counts gRPC `RouteBatch` calls that joined `send_batch` blocks ([../transport/grpc.md](../transport/grpc.md)).
- `transport_coalesced_blocks_total` over the calls gives the blocks joined per call.
- `transport_coalesced_records_total` over the calls gives the records per call.
- `transport_coalesced_timeouts_total` counts `send_batch` blocks answered `Backpressured` at `send_timeout_ms` before their joined call answered. A failed call counts once in `transport_backpressured_total` or `transport_send_errors_total`, however many blocks it carried.

Kafka, file, pipe and signed files count what they receive after the inbound filter. gRPC, HTTP, OTLP, syslog and UDP count it before. The pipeline's own `records_received_total` counts decoded records. scalo's transports record these series themselves, so an app using one doesn't call the matching `ServiceMetrics::transport_*` method as well.

Graph volume with a rate query, e.g. egress bytes/sec by backend:

```promql
sum by (transport) (rate(transport_sent_bytes_total[1m]))
```

---

## Kafka outages

A source or sink that goes away is waited out rather than ending the app, and these series count what that cost. Kafka emits them all.

- `transport_recv_errors_total` (`transport`, `class`) counts receive failures. `class="transient"` were retried, `class="missing_topic"` waited for a subscribed topic to appear, `class="refused"` waited while a broker refused the client's credentials or TLS setup, and `class="permanent"` were returned.
- `transport_auth_refused_total` (`transport`) counts refusals of the client's credentials or TLS setup, one per reconnect librdkafka reports while refused: before any broker accepted them, or after a run of failures outlasted `auth_refusal_grace_secs`.
- `transport_producer_rebuilds_total` (`transport`) counts the rebuilds of a Kafka producer that a fatal error ended.
- `transport_refusal_rebuilds_total` (`transport`) counts rebuild rounds after a refusal, which read a fixed CA bundle or certificate file again. A SASL password changed in config needs a restart.
- `transport_send_missing_topic_total` (`transport`) counts sends that found the destination topic missing and returned `Backpressured`, so the caller retried them.
- `transport_consumer_rebuilds_total` (`transport`, `protocol`) counts consumers replaced after librdkafka flagged them fatal or a broker refused them, by the group protocol the new client joins with.
- `transport_revoke_discarded_total` (`transport`, `stage`) counts records a revoke kept from a write, since the partition's next owner reads them again. `stage="receive"` is for those `recv` left out, read before a revoke of their partition in the same poll. `stage="buffer"` is for those a caller discarded from its own buffer and counted with `KafkaTransport::discarded_after_revoke`.

---

## Connections and drops

These series count what a listener, a proxy or a full queue cost.

- `transport_proxy_refused_total` (`transport`) counts CONNECT requests the egress proxy rejected. Each holds the records as `Backpressured` and fails readiness until a send goes through. A sender with `stored_count` stays ready, so alert on the counter there. For HTTP and OTLP any answer from the target ends it too. gRPC, HTTP, OTLP and syslog emit it.
- `transport_connections_closed_total` (`transport`, `reason`) counts connections a listener closed. The syslog receiver emits it, and the gRPC receiver emits `over_limit` and `no_preface`.
- `http_server_connections_closed_total` (`server`, `reason`) counts HTTP connections closed at accept. `reason="over_limit"` is past the open-connection cap, `reason="not_admitted"` for an address the app's `admit` turned away, and `reason="handshakes_over_limit"` past the handshake cap of an app's own `TlsListener`. `server` is `http` for `HttpServer`, `transport` for the HTTP transport receiver, `otlp` for the OTLP one, and `metrics` for the metrics server under `start_server_with_routes`, while `start_server` counts its refusals in `metrics_server_connections_refused_total`.
- `transport_dropped_total` (`transport`, `reason`) counts what a transport dropped: datagrams, frames, record headers, header bytes or events that aren't records. The syslog receiver and sender emit it, and so does the UDP receiver ([udp.md](../transport/udp.md#what-was-lost)). Kafka emits `reason="headers_over_cap"` and `reason="header_key_not_utf8"`, and the Vector-compatible source `reason="metric_event"` and `reason="empty_event"`.

### Reasons for `transport_connections_closed_total`

- `ip_filter` for a sender its IP filter does not take and `over_limit` past its connection cap, both as accepted.
- `no_first_byte` when nothing arrived within the first-byte timeout.
- `no_preface` (gRPC) when the HTTP/2 preface did not arrive within `http2_keepalive_timeout_ms`.
- `idle` after no frame for its idle timeout.
- `frame_timeout` when a frame begun did not end in time.

### Reasons for `transport_dropped_total`

- `queue_full` for a datagram the full `recv` queue could not take, `bytes` for one past the syslog receiver's `max_queued_bytes`, and `gate` for one that arrived while the pressure governor held its intake.
- `empty` for an empty datagram.
- `ip_filter` for a datagram from a sender the IP filter does not take.
- `cut_off` for a TCP or TLS frame cut off at the end of the input.
- `header_not_printable_ascii` (syslog sender) is one count per header byte left out because RFC 5424 takes printable ASCII only.
- `kernel` for datagrams the kernel dropped on a full socket buffer before any read, from `/proc/net/udp` and `/proc/net/udp6` every 10 s on Linux.
- `headers_over_cap` (Kafka) is one count per record header left off past 64 headers or 64 KiB, sent or received.
- `header_key_not_utf8` (Kafka) is for a received header whose key is not UTF-8.
- `metric_event` and `empty_event` (gRPC) are for events of a Vector push that aren't records.

For both Kafka header drops the record itself goes on.

---

## Retries and redelivery

- `transport_commit_errors_total` (`transport`) counts source commits that failed after the block was delivered. The `BatchEngine` driver counts them and carries on.
- `pipeline_retries_total` (`stage`) counts `BatchEngine` run-loop steps retried after a transient failure, `stage` being `recv`, `sink`, or `dlq` for the pipeline's DLQ writes.
- `transport_redelivered_total` (`transport`, `reason`) counts sends retried after an outcome the receiver may still deliver, so possible duplicates. `reason="hold_expired"` is when a held response ran out of budget, `reason="deadline"` when the send's deadline passed, and `reason="reconnect"` when a RELP session dropped mid-batch. gRPC emits the first two, and syslog emits `deadline` and `reconnect`.

A rising `transport_recv_errors_total{class="transient"}` or `pipeline_retries_total` with flat throughput is an outage being ridden out.

---

## Delivery guarantee and dead letters

What a source holds until delivery, and the guarantee the pipeline gives ([../pipeline/acknowledgements.md](../pipeline/acknowledgements.md)):

- `pipeline_delivery_guarantee` (`guarantee`, `reason`, optional `listener` and `source`) is 1 for the guarantee the pipeline gives: `at_least_once`, `at_least_once_local` or `best_effort`, and why. `listener` names the listener when an app publishes one series per listener: a pipeline built with `.listener(name)`, or `EffectiveGuarantee::publish_for`. `source` names one of its sources, from `EffectiveGuarantee::publish_by_source`.
- `pipeline_dead_letters_dropped_total` (`reason`) counts dead letters dropped with nowhere to go. That is the pipeline having no DLQ or a disabled one, a gRPC `send_batch` leaving a record over its size ceiling out of a block, or an app dropping a record a downstream peer refused for good.
- `batch_engine_messages_received_total`, `_parsed_total` and `_filtered_total` (no labels) count records a `BatchEngine` took in, parsed, and dropped at a pre-route filter, counted once per chunk. The raw path parses nothing and leaves `_parsed_total` alone.
- `batch_engine_max_chunk_size` (no labels) is a gauge, the configured `batch_processing.max_chunk_size`.
- `engine_filter_dlq_discarded_total` (no labels) counts dead letters a `BatchEngine` run loop discarded under `FilterDlqPolicy::DiscardWithMetric`.

The `reason` of `pipeline_dead_letters_dropped_total` is `too_large`, `outbound_filter`, `dead_letter` (from an inbound filter or `process`) or `rejected` (`transport::DEAD_LETTER_REJECTED`). A downstream peer causes `rejected` by refusing a record for good, such as a Vector-compat source answering `DataLoss`, `InvalidArgument` or `OutOfRange`, or `ResourceExhausted` for an event's size.

### Tiered sink and spool series

- `tiered_sink_dead_letters_total` (`reason`, `outcome`) counts records a tiered sink's drain or full spool could not deliver: `outcome="dlq"` once its DLQ confirmed one, `dropped` otherwise. See [tiered-sink-metrics.md](../pipeline/tiered-sink-metrics.md).
- `tiered_sink_drain_held` (no labels) is a gauge, `1` while a tiered sink's drain holds at a spilled entry it cannot read. See [tiered-sink-drain.md](../pipeline/tiered-sink-drain.md#changing-the-codec).
- `spool_damaged_entries_total` (`store`) counts spooled records dropped because they failed their CRC. See [spool-durability.md](../pipeline/spool-durability.md#quarantine-and-damaged-records).
- `spool_oldest_age_seconds` (`store`) is a gauge, the age of the oldest record a tiered sink's spill holds, `0` with none.

---

## Size limits

- `transport_message_too_large_total` (`transport`, and `reason` for OTLP, HTTP and a `Service`) counts records over a transport's size ceiling, and received requests over a limit. A `send` of such a record answers `FilteredDlq`.
- `transport_truncated_total` (`transport`) counts messages cut to a sender's size ceiling and sent. Syslog over UDP counts a message over `max_message_bytes`.

### Too-large records by backend

- gRPC counts a record over `max_message_size` that `send` rejects before sending, or that the receiver rejects as over its `max_message_size` or `max_batch_records`, and one `send_batch` leaves out of a block for being over `max_message_size` or `max_batch_records` by itself, which answers the block `FilteredDlq` and counts in `pipeline_dead_letters_dropped_total{reason="too_large"}`.
- File counts a line over `max_line_bytes` on receive, and returns it as a dead letter.
- Kafka counts a record librdkafka rejects as over `message.max.bytes`.
- OTLP counts a request received over a limit, not a record. A `reason` label names the limit: `body_bytes`, `entries` or `in_flight_bytes`.
- Syslog counts a message over `max_message_bytes` on TCP, TLS or RELP, and the syslog receiver a TCP or TLS message over `listen.max_message_bytes`, which it skips.
- UDP counts a record that doesn't fit in one message.
- Signed files count a record whose line in the file is over `max_record_bytes` or `max_unpacked_bytes`.

---

## Held acknowledgements

- `transport_ack_held` and `transport_ack_held_bytes` (`transport`) count records whose acknowledgement is held and their bytes, a gRPC record's key and headers included. For `Tickets` it counts requests.
- `transport_ack_oldest_held_seconds` (`transport`) is the age of the oldest of them, 0 with none. File and signed-files sources know no bytes or age, so both stay 0. It rises with no traffic, so one stuck record shows beside a busy source.
- These and `transport_ack_withheld` are read at each scrape, and every `metrics.update_interval_secs` for an OTLP push. Sources with one label add up, and the oldest of them sets the age.
- `transport_ack_withheld` (`transport`) counts Kafka offsets released `Errored` and still held. Each pins its partition's commit until a restart or a revoke, so alert on it staying above 0.
- `transport_ack_released_total` (`transport`, `outcome`) counts releases, by merged status: records for Kafka, requests for gRPC, HTTP, OTLP and `Tickets`.
- `transport_ack_latency_seconds` (`transport`, `outcome`) is receipt to release.
- `transport_ack_refused_total` (`transport`, `reason`) counts requests refused before their acknowledgement was held.
- `transport_redelivered_total` counts sends retried after a held response ran out of budget. See [Retries and redelivery](#retries-and-redelivery).

Kafka emits the `transport_ack_*` series once armed. An armed gRPC, HTTP or OTLP receiver emits them with `transport="grpc"`, `transport="http"` or `transport="otlp"`, from admission to release. `transport_ack_held` counts their records, and the counters one a request. The bytes go back when the answer goes out, so a record not released by then stays in `transport_ack_held` with no bytes. Their outcomes and refusal reasons are in [backends-grpc-holds.md](../transport/backends-grpc-holds.md#tokens-and-counters). An OTLP receiver has no `pressure` reason there: a request shed under pressure counts in `transport_backpressured_total` with `reason="pressure"`. A file source with acknowledgements on has the held gauges, as `transport="file"`, and so does a signed-files one, as `transport="signed-files"`. `Tickets` emits them for an app's own listener, under the name it was given.
