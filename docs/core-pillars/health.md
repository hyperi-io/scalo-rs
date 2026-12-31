# Health

Two K8s probes with two distinct semantics, both mounted by the metrics HTTP
server. Modules register a health-check callback into a global `HealthRegistry`,
and `/readyz` aggregates every registered check plus an optional caller callback to
decide 200 vs 503.

**Liveness must NEVER check downstream dependencies.** Mixing liveness with
dependency checks is the single most common cause of cascading restart loops --
when the DB goes down, restarting every replica makes recovery slower. Liveness
exists only to detect a deadlocked process.

---

## The two probes

The table lists each probe, what it means, when it fails and what Kubernetes does about it.

| Endpoint | Semantics | Fails when | K8s action |
| --- | --- | --- | --- |
| `/livez` | Liveness -- process alive | Never (always 200) | Kill + restart pod |
| `/readyz` | Readiness -- started + deps OK + app says ready | Not started, `Unhealthy` component, or callback false | Remove from Service endpoints (no traffic), don't restart |

`/readyz` fails when the runtime has not handed control to the app yet, the registry has an `Unhealthy` component, or the readiness callback returns false. While the service is parked at the [idle gate](lifecycle.md) the callback is skipped and `/readyz` answers 200 unless a component is `Unhealthy`.

The log says which one it was, once when it changes: a WARN with the `component` that turned `Unhealthy` or that the app's check fails, and an INFO when it's back. It says so too for one that was never ready. A 503 `starting` logs nothing. A name in `health.report_only` isn't logged, and the body doesn't change.

That is the whole surface. There are no aliases and no startup endpoint --
every retired path returns 404. A `startupProbe` targets `/livez`.

Bodies: `{"status":"alive"}` / `{"status":"ready"}` on 200,
`{"status":"starting"}` or `{"status":"not_ready"}` on 503.

### Why no aliases

An alias looks like kindness and behaves like a blindfold. While every spelling
answers 200, nothing can tell you which spelling a given service actually
intends -- a chart probing a name the app no longer means keeps passing, so a
half-finished migration is indistinguishable from a finished one.

Earlier versions answered `/healthz`, `/startupz` and
`/health/{live,ready,startup}`. A chart probing one spelling and an app meaning
another kept passing, so the drift stayed invisible until a service that did not
serve every alias went live with a probe that 404'd.

Hence the second half of the contract: the canonical paths return 200 and the
retired paths return **404**, and both directions are asserted in tests. The 404
is the half that does the work -- it converts a stale probe from a silent
success into an immediate, obvious failure, and it stops an alias creeping back
in later.

Readiness is the registry AND the callback set with
`mgr.set_readiness_check`. No callback counts as ready, and without the
`health` feature there is no registry half, so a bare `MetricsManager`
answers 200. `cli-service` pulls `health`, so every service built on it has
both halves. A service built by `run_app` answers 503 `starting`
until it hands control to the app, see
[service-runtime.md](../runtime/service-runtime.md#readiness-check).

Nothing in the metrics server changes readiness at shutdown. The ready flag
belongs to `HttpServer`, the separate optional listener: with `health` on it
registers that flag as the `http_server` component and clears it when its own
shutdown signal fires -- for `serve` with the `shutdown` feature, the global
token, after the pre-stop delay. An app that wants `/readyz`
to go 503 while it drains makes its callback, or a registered component,
report it. See [shutdown.md](shutdown.md).

---

## Registry

`HealthRegistry` is a global `OnceLock`. **Registration is manual** (modules call
`register` at construction), and **aggregation is automatic** (every `/readyz`
query walks all entries, no endpoint-side wiring). A check from `register` lives
for the process. `register_scoped` returns a `HealthRegistration`, and dropping it
removes the check: scalo's transports and each tiered sink's circuit breaker hold
one, so a closed and dropped component stops counting against readiness, and a
replacement is not held unready by the one it replaced.

```rust
use scalo::health::{HealthRegistry, HealthStatus};
use std::sync::atomic::{AtomicBool, Ordering};

static KAFKA_HEALTHY: AtomicBool = AtomicBool::new(true);

HealthRegistry::register("kafka_consumer", || {
    if KAFKA_HEALTHY.load(Ordering::Relaxed) { HealthStatus::Healthy }
    else { HealthStatus::Unhealthy }
});
```

The callback fires on every health request -- keep it cheap (an `AtomicBool` load
or cached value, never a syscall or network call).

Empty registry is vacuously healthy and ready -- a service with no registered
checks always returns 200. Register at least one (transport, DB, downstream API)
so the probe means something.

---

## Three states

```rust
pub enum HealthStatus { Healthy, Degraded, Unhealthy }
```

| Status | `is_healthy()` | `is_ready()` | Use for |
| --- | --- | --- | --- |
| `Healthy` | Yes | Yes | Fully operational |
| `Degraded` | No | Yes | Impaired but serving |
| `Unhealthy` | No | No | Not operational -- stop traffic |

`Degraded` fits a half-open circuit, an active fallback or elevated latency.

`is_ready()` (registry: no component `Unhealthy`) is the readiness predicate --
degraded still serves. `is_healthy()` (registry: all `Healthy`) is strict and feeds
detailed status output. Both methods live on `HealthRegistry`.

### Report-only components

A sink that holds and retries through an outage should not pull its pod out of the Service. Name it under `health.report_only` and its `Unhealthy` never fails `/readyz`. It still reads `unhealthy` in `components()` and `is_healthy()`, and `to_json()` gives `degraded` overall while it is the only failure.

```yaml
health:
  report_only: ["transport:kafka", "circuit_breaker"]
```

`ServiceRuntime` reads the section at startup. Outside it, `HealthRegistry::set_report_only(names)` sets the list.

### Per-component status

```rust
let components: Vec<(String, HealthStatus)> = HealthRegistry::components();
// [("kafka_consumer", Healthy), ("clickhouse", Degraded)]
```

With `serde_json`, `HealthRegistry::to_json()` produces the detailed-endpoint
response. Overall status is `healthy` if all components are healthy, `degraded`
if any are degraded but none unhealthy, `unhealthy` if any are unhealthy:

```json
{
  "status": "degraded",
  "components": [
    {"name": "kafka_consumer", "status": "healthy"},
    {"name": "clickhouse", "status": "degraded"}
  ]
}
```

---

## K8s manifest

> **Point the startupProbe at `/livez`.** There is no startup endpoint.
> Kubernetes suspends liveness until the startup probe passes, so one path
> gives both a generous boot budget (`failureThreshold`) and a tight liveness
> period, without the two drifting apart. This is what the scalo-service
> chart does.

```yaml
spec:
  containers:
    - name: myapp
      ports:
        - { name: metrics, containerPort: 9090 }
      startupProbe:
        httpGet: { path: /livez, port: metrics }
        failureThreshold: 30          # 30 * 2s = 1 min boot budget
        periodSeconds: 2
      livenessProbe:
        httpGet: { path: /livez, port: metrics }
        periodSeconds: 10
      readinessProbe:
        httpGet: { path: /readyz, port: metrics }
        periodSeconds: 5
```

Use the metrics port -- the metrics server hosts the probes and the scrape on
the one listener, so no separate health listener is needed. Note this is the
METRICS server, not `HttpServer`: that one is a separate optional listener and
does not serve `/metrics`.

---

## Wire-up checklist

1. Construct `MetricsManager`.
2. Modules `HealthRegistry::register()` at construction.
3. Call `mgr.set_readiness_check(|| ...)` with what "ready" means for the app
   (DB connected, Kafka subscribed, config loaded). It is ANDed with the
   registry and takes effect whether or not the server is running. Until it
   is set only the registry decides, so an app that must not take traffic
   before init sets a callback that returns false until then.
4. Start the server via `mgr.start_server` / `mgr.start_server_with_routes`.
5. On SIGTERM the shutdown handler waits the pre-stop delay, then cancels the
   global token. It does not touch readiness. See [shutdown.md](shutdown.md).

---

## API surface

The table lists the public health items and what each does.

| Item | Purpose |
| --- | --- |
| `HealthRegistry::register(name, fn)` | Add a component health-check callback |
| `HealthRegistry::register_scoped(name, fn)` | Add a check removed when its `HealthRegistration` drops |
| `HealthRegistry::is_healthy() -> bool` | All components `Healthy` |
| `HealthRegistry::is_ready() -> bool` | No components `Unhealthy` |
| `HealthRegistry::components()` | Snapshot as `Vec<(String, HealthStatus)>` |
| `HealthRegistry::to_json() -> serde_json::Value` | Detailed-endpoint response |
| `HealthStatus::{Healthy, Degraded, Unhealthy}` | Three-state enum |
| `HealthStatus::as_str()` | `"healthy"` / `"degraded"` / `"unhealthy"` |
| `MetricsManager::set_readiness_check(fn)` | Caller callback gate (ANDed with registry) |

---

## Testing

The registry is process-global. A test in a consumer crate registers a component with `HealthRegistry::register_scoped`, so it unregisters when its `HealthRegistration` drops. scalo's own unit tests call the crate-private `HealthRegistry::reset()` under a serialised lock, because test order otherwise changes the registered set. For readiness-aggregation tests, register a callback reading an `AtomicU8` and flip it between states. See [`crates/scalo/src/sub/health/registry.rs`](../../crates/scalo/src/sub/health/registry.rs).

---

## Related

- [metrics.md](metrics.md) -- `/readyz` is served by the metrics HTTP server
- [shutdown.md](shutdown.md) -- the pre-stop delay before the token is cancelled
- [../auto-wiring.md](../auto-wiring.md), [../feature-flags.md](../feature-flags.md) -- `health`
- Source: [`crates/scalo/src/sub/health/mod.rs`](../../crates/scalo/src/sub/health/mod.rs), [`crates/scalo/src/sub/health/registry.rs`](../../crates/scalo/src/sub/health/registry.rs)
