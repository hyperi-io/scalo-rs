# Routing -- the named sink set

`RoutedSender` dispatches a send to one of N backend senders held under
NAMES -- `loader`, `archiver`, `transform-orders` -- so a routing decision
picks a name and the config decides what that name is: a Kafka topic on
the bus, a gRPC endpoint on the direct transport. Sits on top of
[`AnySender`](README.md), with no new backend and no new trait.

---

## When to use it

The table says which stages route and why.

| Stage | Routed | Why |
| --- | --- | --- |
| Ingress that matches records to destinations | Yes | A match rule sends a record to any named destination, or fans it out to several |
| Source poller | Yes | Each source maps to its own destination, plus per-record routes |
| Transform with a configured sink list | Yes | One destination or several |
| Sink stage writing one store | No | One sink -- 1:1 transport |

Push the routing decision as close to ingress as possible: a stage that
sees one inbound stream and produces one outbound stream needs a name for
its sink, not a routing table.

A receiver accepts gRPC pushes from many tenants on one listen
socket, then fans messages out to per-tenant Kafka topics (durability)
while a small set of audit events go to a dedicated gRPC archiver
for low-latency capture.

`RoutedSender` looks up the destination name a send has and hands the record to that route's sender, or to the default when the name has no route.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Routed send
    accDescr: A gRPC ingress sends each record with a destination name. RoutedSender looks the name up. events.land and events.load go to Kafka topics of those names, audit.land goes to a gRPC archiver, and any other name goes to the default Kafka catch-all.

    ingress["gRPC ingress"]
    routed{"RoutedSender<br/>route for name?"}
    land[("events.land")]
    load[("events.load")]
    archiver["gRPC archiver"]
    catch_all[("Kafka<br/>catch-all")]

    ingress --> routed
    routed -->|events.land| land
    routed -->|events.load| load
    routed -->|audit.land| archiver
    routed -->|other| catch_all

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef async fill:#F6E6EF,stroke:#A8517F,stroke-width:1px,color:#3D1529
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    class routed decision
    class land,load,catch_all async
```

*Figure 1. L4 Detail -- Routed send. Cylinders are Kafka topics.* Up: [Transport](README.md).

---

## Route config

There is no `routed` transport type, so `AnySender::from_config` reads no route table. The app reads its own section into a `HashMap<String, TransportConfig>` and an optional default `TransportConfig`, and passes both to `RoutedSender::from_route_configs`:

```yaml
routing:
  default:
    type: kafka
    kafka:
      brokers: ["kafka:9092"]
  routes:
    events.land:
      type: kafka
      kafka:
        brokers: ["kafka:9092"]
    events.load:
      type: kafka
      kafka:
        brokers: ["kafka:9092"]
    audit.land:
      type: grpc
      grpc:
        endpoint: "http://archiver:6000"
```

Each route value is a full `TransportConfig` -- any backend
[backends.md](backends.md) supports is fair game. The `default` is
optional, and without it an unknown key returns `SendResult::Fatal`.

In code:

```rust
use std::collections::HashMap;
use scalo::transport::{
    AnySender, RoutedSender, TransportConfig, TransportSender,
};

// Build from config structs:
let mut routes = HashMap::new();
routes.insert("events.land".into(), kafka_cfg.clone());
routes.insert("audit.land".into(), grpc_cfg.clone());

let sender = RoutedSender::from_route_configs(routes, Some(default_cfg)).await?;

sender.send("events.land", payload).await;   // -> Kafka topic
sender.send("audit.land", payload).await;    // -> gRPC archiver
sender.send("anything-else", payload).await; // -> default
```

Construct directly from pre-built senders when the config indirection
isn't useful (tests, dynamic wiring):

```rust
let mut routes = HashMap::new();
routes.insert("a".into(), AnySender::Memory(/* ... */));
let sender = RoutedSender::new(routes, Some(default_sender));
```

### Changing the routes

`reload` takes the whole new set of route configs and returns a second `RoutedSender` with the routes it no longer uses. Swap it in where the first one is, drop the first, then close the retired routes:

```rust,ignore
let (next, retired) = sender.load().reload(routes, default).await?;
drop(sender.swap(Arc::new(next)));          // an ArcSwap<RoutedSender>
retired.close(Instant::now() + Duration::from_secs(30)).await?;
```

- A route whose config is unchanged keeps its sender, its connections and what it has in flight.
- New and changed routes are built first. If one fails, the error comes back and the old sender carries on.
- A changed route that listens or spools can't be built at the address or `spool_path` the old one still holds. Change that key too.
- A sender reloads once. After that, reload the one that replaced it.
- `close` waits for the sends still using a retired route, up to the deadline. Don't call `close` on the old sender, because the new one shares its senders.
- A sender handed to `RoutedSender::new` has no config to compare, so a reload always retires it.

---

The send forms beyond a plain `send` are in [routing-sends.md](routing-sends.md): named destinations with a separate wire key, fan-out to several destinations, and batches.

---

## Backpressure

A routed send NEVER retries and NEVER routes to a DLQ. It returns the
chosen backend's `SendResult` unchanged so the caller applies its
policy, such as holding the batch or back-pressuring its ingest. A DLQ that exists only on the bus is
not a fallback a brokerless deployment can take.

Bounded retry with backoff is [`SinkStack`](../pipeline/sink-stack.md)'s
job, and it composes on top: `RoutedSender` implements `TransportSender`,
so a stack wraps the whole set.

---

## Composition with `AnySender`

`RoutedSender` **owns** N `AnySender`s -- one per route plus the
default. Each `AnySender` is itself enum-dispatched over the
backends. So `RoutedSender::send`:

1. `HashMap::get(destination)` to find the route (or fall back to default).
2. `AnySender::send(destination, payload).await` on the chosen sender.
3. The backend's `send` runs -- Kafka, gRPC, etc.

Two layers of dispatch, both monomorphised by the compiler. The route lookup is a `HashMap<String, AnySender>::get` -- single hash + equality compare, no allocation when the key is `&str`.

`RoutedSender` itself implements `TransportSender` -- anywhere an
app expects `impl TransportSender`, a routed sender drops in. It
implements `TransportBase` too -- `close()` cascades to every route
and the default, `is_healthy()` reports `false` if any constituent
sender is unhealthy.

`RoutedSender` records no metric itself: the chosen backend counts the send in `transport_sent_total` under its `transport` label.

---

## Empty / missing routes

Behaviour when `destination` is not in `routes`:

| Config | Result |
| --- | --- |
| `default` is set | Falls through to the default sender |
| `default` is unset | `SendResult::Fatal(TransportError::Config(...))` |

Mark a default unless the calling code is OK with the fatal -- for
ingress paths this is usually wanted (unknown tenant -> catch-all
"unknown.tenant" topic for ops to triage). For audit paths the fatal
is the right default (no silent drop).

For "route exists but send fails", `RoutedSender` returns the
chosen backend's `SendResult` unchanged -- backpressure, fatal, and
filter-DLQ propagate up. Caller distinguishes by matching on the
result.

That holds for `send` and `send_to`. The block and fan-out forms (`send_batch`, `send_fanout`, `send_batch_fanout`) take a `FilteredDlq` answer from one route or destination as handled and send the rest, then return `FilteredDlq`, so the caller sees it. That answer names no record. To dead-letter those records instead, screen the block first: `dead_letter_reason` answers for the route each record's key selects, and `BatchEngine::pipeline(..).sender(&routed)` does that screening and routes the records to its DLQ. With no DLQ and no `FilterDlqPolicy::Route`, it drops and counts them. A fan-out to destinations the keys don't select isn't screened that way. `send_fanout`, and `send_batch_fanout` of one record, go on past a `Reject` too and return it. `confirms_delivery` is the weakest across every route and the default.

---

## API surface

<details>
<summary>The RoutedSender methods</summary>

| Item | Purpose |
| --- | --- |
| `RoutedSender::new(routes, default)` | Construct from pre-built `AnySender`s |
| `RoutedSender::from_route_configs(routes, default).await` | Construct from per-route `TransportConfig`s |
| `RoutedSender::send(destination, payload).await` | Dispatch by destination, fall to default if missing |
| `RoutedSender::send_to(destination, key, payload).await` | Dispatch by NAME, with the wire key supplied separately |
| `RoutedSender::send_fanout(&[dest], key, payload).await` | One payload to every named destination |
| `RoutedSender::send_fanout_resumable(..).await` | As `send_fanout`, skipping the destinations in `taken` |
| `RoutedSender::send_batch(records).await` | A block grouped by destination, one call per group |
| `RoutedSender::send_batch_fanout(&[dest], records).await` | The whole block to every named destination |
| `RoutedSender::dead_letter_reason(record)` | The screen of the route the record's key selects |
| `RoutedSender::has_dead_letter_filter()` | Whether any route or the default dead-letters by filter |
| `RoutedSender::confirms_delivery()` | The weakest confirmation across every route and the default |
| `SinkConfirmation::weakest(other)` | The weaker of two, ordered `None`, `Local`, `Remote` |
| `RoutedSender::route_keys() -> Vec<&str>` | List configured route keys |
| `RoutedSender::has_route(key) -> bool` | Check if a specific key has a route |
| `RoutedSender::has_default() -> bool` | Check if a default sender is wired |
| `RoutedSender::destination_health() -> Vec<(&str, bool)>` | Per-destination health, `"default"` included |
| `RoutedSender::is_destination_healthy(name) -> bool` | Health of the sender that resolves `name` |
| `RoutedSender::any_healthy() -> bool` | At least one sender healthy -- the readiness form |
| `RoutedSender::close().await` | Cascade close to every route + default |
| `RoutedSender::is_healthy() -> bool` | True only if every constituent sender is healthy |
| `RoutedSender::name() -> &'static str` | Returns `"routed"` |

</details>

Source: [../../src/transport/routed.rs](../../src/transport/routed.rs).

---

## Related

- [README.md](README.md) -- traits, `AnySender`, enum dispatch
- [backends.md](backends.md) -- concrete backends each route can pick
- [filter-engine.md](filter-engine.md) -- filters run per-backend, after routing
- [../architecture.md](../architecture.md) -- data-plane stage model
- [../integration.md](../integration.md) -- wiring for receiver/fetcher
- [../feature-flags.md](../feature-flags.md) -- feature flags per backend

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

<a name="config-shape"></a>The route config fields are now under [Route config](#route-config).

### Named destinations, and the wire key

Named destinations and the wire key moved to [routing-sends.md](routing-sends.md#named-destinations-and-the-wire-key).

### Fan-out

Fan-out moved to [routing-sends.md](routing-sends.md#fan-out).

### Batches

Batches moved to [routing-sends.md](routing-sends.md#batches).
