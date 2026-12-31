# gRPC held responses and the hold ladder

How an armed gRPC server holds its answer until the records are released, and how a chain of hops sizes those holds. Setup is in [backends-grpc.md](backends-grpc.md) and the server's limits are in [backends-grpc-receiving.md](backends-grpc-receiving.md).

---

## Held responses

A server armed by a caller that releases every token it takes answers a push only once its records are released: `OK` when every one was delivered, dropped by policy or dead-lettered, `Unavailable` when any was not, which senders retry. A caller that never arms it keeps the answer at enqueue, so an existing service is not stalled by a release it never makes.

- Arming: an app that releases every token it takes, through the `BatchEngine` pipeline builder or `SourceAck`, builds its server armed: `GrpcTransport::builder(..).armed(true)`, or `AnyReceiver::from_config_armed(key)` / `from_config_with_governor_armed(key, governor)`. The server is then armed before it listens, so the first push that can arrive, native or Vector-compat, is held. Arming later with `AckControl::arm`, as the pipeline does, leaves every push before that call answered at enqueue and unprotected. On an armed server `arm` changes nothing. `AnyReceiver::from_transport_config_governed(&config, &governor, &options)` builds the server through the same builder from a `ReceiverOptions` (`armed`, `acknowledgements`, `memory_guard`), and the factory never arms one on its own.
- Config: `acknowledgements.enabled` (default `true`) from `<key>.grpc.acknowledgements` when the factory builds the receiver, else `acknowledgements` on `GrpcTransport::builder` or `with_acknowledgements`. Disabled, the server answers at enqueue even when armed, and a release of its tokens does nothing. The limits below are set on the builder.
- Sink confirmation: as a sender, `confirms_delivery()` is `Remote`, and `dead_letter_reason` names a record over `max_message_size` on its own, measured as `send_batch` measures it, and an outbound `dlq` filter match.

---

## Hold budget and limits

- Hold budget: a held response is answered within the lesser of `max_hold` (default 25 s) and the sender's `grpc-timeout` less a margin of a tenth of it, at least 1 s and at most half. Past it the server answers `Unavailable` with the trailer `scalo-hold-expired: 1`, and the records stay held until released. tonic cuts a handler at the sender's deadline with `Cancelled`, which a sender cannot tell from a crash, so the answer goes first.
- Held-byte ceiling: held responses carry at most `max_held_bytes` of payloads, keys and headers, with 48 bytes more for each header (default a quarter of the memory guard's limit, else 256 MiB). Past it a push is answered `ResourceExhausted` with `grpc-retry-pushback-ms: 1000`. One push is always admitted while nothing is held, so a request over the ceiling on its own still gets through. Held bytes are leased on the memory guard (`memory_guard`) from admission to answer. Admission runs governor, then ceiling, then queue.
- Pressure: a server built with a governor (`with_pressure`, or `pressure` on the builder) adds an `AckHeldSource` to the governor's latch, so held bytes near the ceiling pause Kafka intake and refuse pushes with `Unavailable` through the same gate as memory. See [../backpressure.md](../backpressure.md#held-responses).

---

## Tokens and counters

- Tokens: each request takes one contiguous range of sequence numbers, and a token is found by its number alone, so a `GrpcToken` rebuilt from a stored `seq` releases the same record. Releasing a token twice counts once.
- Counters: `transport_ack_held` and `transport_ack_held_bytes` are gauges, and `transport_ack_latency_seconds{outcome}` runs from admission to answer. `transport_ack_released_total{outcome}` takes outcome `delivered`, `dropped`, `rejected`, `errored`, `expired`, `shutdown`, or `orphaned` for one freed after its sender went away unanswered. `transport_ack_refused_total{reason}` takes reason `ceiling`, `pressure`, `closed` or `full` (a receive queue with no room), counted while the server holds its responses.

---

## Hold ladder

In a chain of hops that each hold their sender's answer until the next hop has the records, every hop has to answer before its sender gives up. `transport::hold::HoldLadder` gives each hop its hold and its next-hop deadline by depth, so no hop copies its neighbour's number. It needs only the `transport` feature, so a Kafka-only build has it, and `transport::grpc` re-exports it beside `hold_budget`.

`HoldLadder::DEFAULT` has a 25 s top, the gRPC server's default `max_hold`, and a 5 s step:

| Depth | `hold` [s] | `next_hop_deadline` [s] |
| ---: | ---: | ---: |
| 0 | 25.0 | 20.0 |
| 1 | 18.0 | 15.0 |
| 2 | 13.5 | 10.0 |
| 3 | 9.0 | 5.0 |

- Depth 0 holds for `top`. Depth `k` gives the next hop `top - step * (k + 1)` and holds for the `hold_budget` of the deadline depth `k - 1` gives. Every hop holds for less than its sender waits, and waits on the next hop for less than it holds.
- `rung(depth)` is `None` past the last depth whose next-hop deadline is above zero. `rungs()` lists every rung, for a check that a chain shrinks at each hop.
- `HoldLadder::new(top, step)` refuses a step no longer than a tenth of `top` or 1 s, whichever is longer, because a hop would then hold past its own next-hop deadline. It refuses a `top` no longer than `step` too.
- Take the depth of your role in the longest flow you serve, and use it for every flow. Behind a shorter flow the hop holds for less than its nearer sender waits, which still answers that sender in time.
- A hop that reads from Kafka holds no push, but it still takes its depth, so the hop it sends to holds for less than its next-hop deadline.
- `next_hop_deadline` is the bound for a gRPC `send_timeout_ms`, or for a producer's `message.timeout.ms` while the hop holds its sender's answer.
- With `self_regulation.hop_depth` set ([../self-regulation.md](../self-regulation.md#tune)), a governed receiver the factory builds holds for that rung's `hold`, and `SelfRegulationGovernor::next_hop_deadline()` gives the deadline, so no app computes the rung. Unset, the server holds for its default `max_hold`.

---

Source: [../../crates/scalo/src/sub/transport/grpc/](../../crates/scalo/src/sub/transport/grpc/).
