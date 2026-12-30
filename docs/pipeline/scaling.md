# Scaling

`ScalingPressure` produces a single `f64` in the range `0.0..=100.0` for an autoscaler such as KEDA to read. The value is a weighted composite over N app-specific `ScalingComponent`s, with two hard gates that override the composite when the right thing to do is unambiguous.

Lock-free updates from any thread (component values stored as `f64::to_bits()` in `AtomicU64`, all writes `Relaxed`). Pressure is a hint, not a synchronisation primitive -- KEDA polls it on its own cadence.

---

## Hard gates first, composite second

Two hard gates override the weighted composite, and are checked in a fixed order.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Scaling pressure gates
    accDescr: calculate returns 0 when scaling pressure is disabled. When enabled it returns 0 while the circuit is open, 100 when the memory ratio reaches the gate threshold, and otherwise the weighted composite capped at 100.

    enabled{"Enabled?"}
    circuit{"Circuit<br/>open?"}
    off(["0.0, off"])
    memory{"Memory at<br/>the gate?"}
    sink_down(["0.0, sink down"])
    composite(["Weighted<br/>composite"])
    scale_now(["100.0, scale now"])

    enabled -->|yes| circuit
    enabled -->|no| off
    circuit -->|no| memory
    circuit -->|yes| sink_down
    memory -->|no| composite
    memory -->|yes| scale_now

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    class enabled,circuit,memory decision
```

*Figure 1. L4 Detail -- Scaling pressure gates. Each gate overrides the composite.* Up: [L4 Detail -- Pipeline stages](README.md).

| Gate | Trigger | Output |
| --- | --- | --- |
| Circuit breaker | `set_circuit_open(true)`, or a `SinkOutage` held | `0.0` |
| Memory pressure | `memory_used / memory_limit >= memory_gate_threshold` | `100.0` |

The circuit gate fires when the downstream sink is unavailable. Adding replicas can't help -- they'd fail -- so don't scale. The memory gate fires when OOM is imminent (`memory_gate_threshold` defaults to 0.8), and bypasses the composite to call for max scale immediately.

Without hard gates, a weighted composite smears over both cases -- during a sink outage it would still call for scaling (wasteful and potentially harmful), and during a memory event it would scale gradually based on whatever other signals are weighted high. The gates make the right thing happen unambiguously.

Order: enabled -> circuit -> memory -> composite. Circuit takes precedence over memory by design.

---

## Composite scoring

```text
score_i = clamp(value_i / saturation_i, 0.0, 1.0) * weight_i * 100.0
pressure = min(sum score_i, 100.0)
```

Each component contributes `weight_i * 100` when it reaches its saturation point, scales linearly below that, and is capped at its weight (no over-contribution). A negative reading scores 0, and so does one that is not a finite number (NaN or infinity), so a bad sample never reads as full pressure. Weights should sum to about 1.0 -- the cap on the total keeps the output well-formed even if they don't.

Example composition for a loader:

| Component | Weight | Saturation | Source |
| --- | ---: | --- | --- |
| `kafka_lag` | 0.35 | 100 000 | Consumer lag from the Kafka client |
| `buffer_depth` | 0.25 | 10 000 | In-memory batch buffer depth |
| `insert_latency` | 0.15 | 5.0 s | ClickHouse insert latency p99 |
| `memory` | 0.15 | 1.0 | Memory pressure ratio (a gate) |
| `errors` | 0.10 | 100 | Recent error count |

---

## Why CPU is not in the composite

CPU is intentionally **not** weighted into the pressure value. KEDA has a native CPU trigger that reads container-level CPU from the Kubernetes metrics-server. The right wiring is two independent KEDA triggers in the `ScaledObject`:

- `scaling_pressure` gauge -> the deployment's own pressure trigger ([below](#how-keda-reads-it)) -> app-level signals
- CPU use -> CPU scaler -> container-level, via metrics-server

KEDA scales to the MAX of all triggers. Mixing CPU into the composite would double-count and obscure which signal is driving the scale.

---

## How KEDA reads it

scalo publishes the value two ways, and KEDA reads neither until the deployment adds a trigger for it:

- `/scaling/pressure` on the metrics listener answers `format!("{:.2}", pressure.calculate())` as plain text once `MetricsManager::set_scaling_pressure` has attached a pressure, which `ServiceRuntime` does, and 404 until then.
- The `scaling_pressure` gauge, `{namespace}_scaling_pressure` when `metrics.namespace` sets a prefix. With `service-metrics` on, `ServiceRuntime` writes the value `/scaling/pressure` serves into it once a second, from build until the shutdown token is cancelled, so the scrape and the OTLP push both carry it with no traffic and no app code. It reads the pressure attached to the metrics listener, so an app that attaches its own with `set_scaling_pressure` gets that value in the gauge. A service built without `ServiceRuntime`, or without `service-metrics`, calls `ServiceMetrics::scaling_pressure(pressure.calculate())` on its own tick.

An app that still writes the gauge from `runtime.scaling` writes the same number the runtime does, because both read one pressure. Two writers of one gauge on two different pressures would flap between them, which is why the runtime reads what the listener serves.

The [scalo-service](../../charts/scalo-service/README.md) chart reads neither. Its ScaledObject has a Kafka consumer-group lag trigger unless the contract or `keda.kafka.enabled` turns it off, and a CPU trigger unless `cpu_enabled` or `keda.cpu.enabled` does. See [../deployment/keda.md](../deployment/keda.md).

To scale on the composite, the deployment adds its own trigger, through the chart's `keda.extraTriggers` (appended to the derived ones) or `keda.triggers` (in their place). A deployment can read the gauge with a KEDA `metrics-api` scaler through an adapter that serves it, beside the CPU trigger:

```yaml
# ScaledObject triggers, deployment-side
triggers:
  - type: cpu
    metricType: Utilization
    metadata:
      value: "70"
  - type: metrics-api
    metricType: Value
    metadata:
      targetValue: "70"
      url: "http://<adapter>/keda/pressure?service=<app>"
      valueLocation: "value"
```

Use `metricType: Value`. `AverageValue` treats the metric as a total to share across the replicas, which a 0-100 score is not. The adapter decides what a failed lookup does, and holding the replica count is safer than scaling out on a missing value.

See [`../../crates/scalo/src/sub/metrics/mod.rs`](../../crates/scalo/src/sub/metrics/mod.rs) for the endpoint mount.

---

## App-side wiring

Apps register their components by overriding `ServiceApp::scaling_components`:

```rust
impl ServiceApp for LoaderApp {
    fn scaling_components(&self, _cfg: &Self::Config) -> Vec<ScalingComponent> {
        vec![
            ScalingComponent::new("kafka_lag",      0.35, 100_000.0),
            ScalingComponent::new("buffer_depth",   0.25, 10_000.0),
            ScalingComponent::new("insert_latency", 0.15, 5.0),
            ScalingComponent::new("memory",         0.15, 1.0),
            ScalingComponent::new("errors",         0.10, 100.0),
        ]
    }
}
```

`ServiceRuntime` constructs the `ScalingPressure`, registers the `/scaling/pressure` endpoint via `MetricsManager`, wires `worker_pool.set_scaling_pressure` so pool saturation feeds the signal once the app registers a `worker_pool_saturation` component, and with `service-metrics` keeps the `scaling_pressure` gauge current. Apps then update component values from their pipeline:

```rust
runtime.scaling.as_ref().unwrap().set_component("kafka_lag", lag as f64);
runtime.scaling.as_ref().unwrap().set_memory(used, limit);
```

The `scaling_pressure(value)` / `scaling_circuit_open(...)` / `scaling_memory_pressure(...)` helpers on `ServiceMetrics` write the companion gauges `scaling_pressure`, `scaling_circuit_open` and `scaling_memory_pressure`, prefixed when `metrics.namespace` is set, for the pressure trigger and dashboard overlay. Under `ServiceRuntime` with `service-metrics` the runtime writes `scaling_pressure`, and the circuit and memory gauges stay with the app unless it turns on the runtime feed below.

### Runtime feed

`scaling.runtime_feed` is off by default, so a service scales on what its app feeds and nothing else. With it on, `ServiceRuntime` also feeds the pressure once a second:

- The memory guard's reading goes to `set_memory`, so memory at `memory_gate_threshold` of the limit serves `100.0`. With `service-metrics` the `scaling_memory_pressure` gauge carries the same ratio.
- `feed_component(name, source)` sets a component from a closure. `feed_kafka_lag(receiver)` does it for `kafka_lag` from `AnyReceiver::position_lag`.
- `feed_sink_circuit(sink)` sets the circuit gate from a `TieredSink`, open giving `0.0`. With several sinks fed, one open circuit is enough. The `scaling_circuit_open` gauge follows.
- The batch engine reports an outage once its sink has failed for 10 s with no block delivered, or it has been tried for 60 s with none delivered. So a pipeline with no breaker serves `0.0` too. The outage ends at the first block delivered, or 60 s after the last attempt when there is nothing to send. A DLQ that fails isn't a sink outage. With `service-metrics` the `scaling_circuit_open` gauge reads 1 meanwhile.

The `feed_*` methods return `false` and start nothing while the key is off.

Memory is a gate, never a weighted share. The gate is the one meaning `set_memory` already has, it acts before an OOM-kill where a share would only lean on the composite, and a runtime that also set a weighted `memory` component would count the same bytes twice. An app that registers its own `memory` component keeps it. It then has both, and should drop the component.

Turning it on changes the KEDA signal for that service: a service near its memory limit asks for replicas, and one whose sink circuit is open asks for none.

---

## Configuration

```yaml
scaling:
  enabled: true
  memory_gate_threshold: 0.80
  runtime_feed: false
```

Base config only -- per-component weights and saturations live in the app's config struct (since they're app-specific). The default threshold of 0.80 fires the memory gate when used/limit crosses 80%.

`ScalingPressureConfig::from_cascade()` reads the `scaling` key and falls back to defaults if absent.

---

## API surface

The methods and types of the scaling module, with the longer notes after the table.

| Item | Purpose |
| --- | --- |
| `ScalingPressure::new(config, components)` | Build the calculator |
| `set_component(name, value)` | Update a component (lock-free) |
| `set_circuit_open(bool)` | Toggle the circuit-breaker gate |
| `Arc::clone(&pressure).report_outage() -> SinkOutage` | Hold the same gate shut until the value drops, for a sink with no breaker |
| `set_memory(used_bytes, limit_bytes)` | Update the memory gate inputs |
| `calculate() -> f64` | Apply gates + composite, return `0.0..=100.0` |
| `snapshot() -> PressureSnapshot` | Diagnostic view of the last inputs |
| `is_enabled() -> bool` | Reflects `config.enabled` |
| `ScalingComponent::new(name, weight, saturation)` | Component constructor |
| `ScalingPressureConfig::from_cascade()` | Load base config from `scaling` cascade key |
| `GateType::CircuitBreaker / MemoryPressure` | Which gate, if any, the inputs trip |
| `RateWindow` | Converts per-event rates into windowed pressure inputs |
| `ServiceApp::scaling_components(..)` | App registration hook (default empty) |

`ScalingPressure::new` builds the calculator with the given components and config. `set_component` with an unknown name stores nothing and logs one warning per name. `snapshot()` gives `{value, gate_active, components, memory_ratio, circuit_open}`. `GateType` is a diagnostic. The full hook signature is `ServiceApp::scaling_components(&self, &config) -> Vec<ScalingComponent>`.

---

## Related

- [worker-pool.md](worker-pool.md) -- pool saturation feeds the composite when the app registers `worker_pool_saturation`
- [tiered-sink.md](tiered-sink.md) -- the circuit-breaker source that drives the gate
- [../runtime/memory.md](../runtime/memory.md) -- the memory pressure source
- [../runtime/service-runtime.md](../runtime/service-runtime.md) -- auto-wiring entry point
- [../feature-flags.md](../feature-flags.md) -- `scaling`
- [../auto-wiring.md](../auto-wiring.md)
- [../architecture.md](../architecture.md)
- [`../../crates/scalo/src/sub/scaling/mod.rs`](../../crates/scalo/src/sub/scaling/mod.rs)
- [`../../crates/scalo/src/sub/scaling/pressure.rs`](../../crates/scalo/src/sub/scaling/pressure.rs) -- calculator, gates, atomic component storage
- [`../../crates/scalo/src/sub/scaling/config.rs`](../../crates/scalo/src/sub/scaling/config.rs)
- [`../../crates/scalo/src/sub/scaling/rate_window.rs`](../../crates/scalo/src/sub/scaling/rate_window.rs)

These sections moved, and each heading below keeps its old anchor.

### Source

The source links are in the list above.
