# Lifecycle -- idle until configured

A data-plane app is often deployed before it has work configured, such as a fetcher with no sources yet. Refusing to boot is the wrong answer -- the pod
crash-loops, and because config is validated before the probe surface exists,
there is no `/livez` to explain why.

The idle gate is the other answer: start, stay Ready, open nothing, and pick up
the first config that gives the service work.

---

## The split every app makes

The table shows what an app does for each kind of config.

| Config is | Behaviour |
| --- | --- |
| structurally invalid | refuse loudly, exit non-zero |
| valid but EMPTY of work | idle: start, stay Ready, wait |

Structurally invalid covers unparseable or contradictory config, such as a bad address. Empty of work means valid config with no sources or destinations.

The emptiness predicate belongs to the app, because the app is what knows what "no
work" means. The behaviour belongs to scalo, so every app idles the same way.

```rust
use scalo::lifecycle::WorkState;

fn work_state(&self, config: &Self::Config) -> WorkState {
    WorkState::idle_if(config.sources.enabled().next().is_none(), "no enabled sources")
}
```

That is the whole app-side change, and `load_config` keeps refusing a
structurally invalid config.

---

## Where the gate sits

`run_app` evaluates `work_state` AFTER `ServiceRuntime::build`, so the metrics
server, `/livez` and `/readyz` are serving before anything can park.
`run_service` is never entered while idle, so the app constructs no transports.
`on_config_loaded` runs on each config before the gate judges it, so an idle
app has logged what it accepted but will not apply.

The gate asks `work_state` once the probes are up, runs the service on `Active`, and on `Idle` parks until a config change or shutdown.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Idle gate
    accDescr: run_app loads the config and calls on_config_loaded, builds the ServiceRuntime so the probes serve, then asks work_state. Active runs the service. Idle parks until the config changes, which reloads it and asks again, or until shutdown, which exits 0.

    load["load_config,<br/>on_config_loaded"]
    build["ServiceRuntime::build<br/>probes serving"]
    state{"work_state?"}
    run["run_service"]
    park["Park on<br/>config change"]
    reload["Reload<br/>on_config_loaded"]
    exit(["Exit 0"])

    load --> build
    build --> state
    state -->|Active| run
    state -->|Idle| park
    park -->|shutdown| exit
    park -.->|config change| reload
    reload -.-> state

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    class state decision
```

*Figure 1. L4 Detail -- Idle gate. The reload loop runs when the config changes.* Up: [L4 Detail -- Service lifecycle](../runtime/service-runtime.md).

---

## What idle looks like from outside

The table shows what each surface reports when the app is idle.

| Surface | While idle |
| --- | --- |
| `/livez` | 200 |
| `/readyz` | 200 (`work_config` component is `Degraded`) |
| Log | one WARN naming the reason each time the app goes idle |
| `pipeline_idle` | 1 while idle, 0 once work arrives |
| Connections | none -- no broker, no consumer group, no listener socket |

`Degraded` counts as ready but not healthy, so `/readyz` answers 200.

Ready is deliberate: a deploy's readiness gate fails any pod that is not
`n/n Ready`, so an idle app that reported not-ready would fail the deploy it was
meant to survive.

The gate parks on [`ConfigWatch`](config-reload.md#hot-reload) -- the same file poll and
SIGHUP (Unix only) the reloader uses -- re-reads through the app's `load_config`, and
re-evaluates the predicate. A load that fails while idle is logged and the
previous config kept. Shutdown while idle exits 0 rather than starting work on
the way out.

The poll is 5 s (`lifecycle::IDLE_POLL_INTERVAL`), and `kill -HUP` makes it
immediate.

---

## API surface

The table lists the public items of the `lifecycle` feature and what each does.

| Item | Purpose |
| --- | --- |
| `ServiceApp::work_state(&config) -> WorkState` | The app's emptiness predicate, `Active` by default |
| `ServiceApp::on_config_loaded(&config)` | Once per loaded config, before the gate |
| `WorkState::{Active, Idle(reason)}` | Whether the config names work |
| `WorkState::idle_if(empty, reason)` | The form almost every predicate takes |
| `IdleGate` | Gauge + health component + state, held by `run_app` |
| `wait_for_config_change(Option<&Path>) -> GateWake` | The async park. Returns `ConfigChanged` or `ShuttingDown` |
| `lifecycle::WORK_COMPONENT` | `"work_config"` -- the registered health component |

`on_config_loaded` runs with the logger up, so startup config warnings go there. It does nothing by default.

Feature `lifecycle`, folded into `cli-service`, so no consumer needs a Cargo
edit.

---

## Related

- [health.md](health.md) -- why `Degraded` is ready and `Unhealthy` is not
- [config-reload.md](config-reload.md) -- the reloader and `ConfigWatch` the gate shares
- [metrics-manifest.md](metrics-manifest.md) -- the manifest that lists `pipeline_idle` and `pipeline_ready`
- Source: [`crates/scalo/src/sub/lifecycle/mod.rs`](../../crates/scalo/src/sub/lifecycle/mod.rs)
