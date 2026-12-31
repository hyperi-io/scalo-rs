# Runtime Context

`RuntimeContext` is the per-process metadata bundle detected once at
startup, cached in a `OnceLock`, read by every module that needs its
deployment environment. Pod name, namespace, node name, cgroup memory
limit, CPU quota -- all behind one `runtime_context()` call.

Detection happens once and everything else is a `&'static` borrow.

---

## What's detected

```rust
pub struct RuntimeContext {
    pub environment: Environment,         // K8s / Docker / Container / BareMetal
    pub pod_name: Option<String>,
    pub namespace: Option<String>,
    pub node_name: Option<String>,
    pub container_id: Option<String>,
    pub memory_limit_bytes: Option<u64>,  // None when uncapped
    pub cpu_quota_cores: Option<f64>,     // None when uncapped
}
```

The `Environment` enum is the four-way classifier -- anything that
isn't K8s, Docker, or a generic container is bare metal.

| Variant | Detected by |
| --- | --- |
| `Kubernetes` | a service account directory, or `KUBERNETES_SERVICE_HOST` |
| `Docker` | `/.dockerenv` exists |
| `Container` | a container cgroup, an overlay mount, or an env var |
| `BareMetal` | none of the above |

- `Kubernetes`: the `/var/run/secrets/kubernetes.io/serviceaccount` directory exists, or the `KUBERNETES_SERVICE_HOST` env var is set and non-empty.
- `Container`: a container cgroup in `/proc/1/cgroup` or `/proc/self/cgroup` (`/docker/`, `/kubepods` (which includes `kubepods.slice`), `/lxc/`, `/containerd/` or `docker-<64 hex>.scope`), an overlay mount at `/` in `/proc/self/mountinfo` whose options name `docker`, `containerd` or `kubelet`, or a non-empty `container`, `DOCKER_CONTAINER` or `ECS_CONTAINER_METADATA_URI` env var.

Detection priority runs highest-confidence first -- a K8s pod is
a container, but you want to know it's K8s.

Only evidence from inside the container counts. A docker host is `BareMetal`: its mountinfo lists the containers' overlay and netns mounts on non-root paths, and its own daemon cgroup (`docker.service`) names no container. Host directories such as `/cache` or `/data` count for nothing either. An env var set to an empty value counts as unset.

---

## Field detection

The fields use these sources and fallbacks:

| Field | Source |
| --- | --- |
| `environment` | `Environment::detect()` |
| `pod_name` | `POD_NAME` env, then `HOSTNAME` in a container |
| `namespace` | `POD_NAMESPACE` env, then the service account `namespace` |
| `node_name` | `NODE_NAME` env |
| `container_id` | `HOSTNAME` env when in any container |
| `memory_limit_bytes` | the lowest `memory.max` (cgroup v2) |
| `cpu_quota_cores` | the lowest `cpu.max` (cgroup v2) |

- The service account file is `/var/run/secrets/kubernetes.io/serviceaccount/namespace`.
- The two limits are the lowest from the process's own cgroup up to `/sys/fs/cgroup`, so a systemd service with `MemoryMax` or `CPUQuota`, or a slice above it, has them as a container does. `"max"` is no limit.
- `cpu_quota_cores` is `quota / period`.

On bare metal `container_id` is `None`, and so are the pod fields unless their env vars are set.

The cgroup v1 fallback for the memory limit lives in
[`memory/cgroup.rs`](../../crates/scalo/src/sub/memory/cgroup.rs) -- the
`RuntimeContext` path only reads cgroup v2. Apps that need v1
compatibility for the limit value itself go through `MemoryGuard`,
which checks v2 then v1 then total system memory.

---

## Global singleton

```rust
use scalo::env::runtime_context;

let ctx = runtime_context();   // &'static RuntimeContext
tracing::info!(
    environment = %ctx.environment,
    pod_name = ?ctx.pod_name,
    "service starting"
);
```

`runtime_context()` is the only public access path. It returns a
`&'static RuntimeContext` populated on first call via
`RuntimeContext::detect()` and cached in `RUNTIME_CONTEXT:
OnceLock<RuntimeContext>`. Subsequent calls are a single atomic
load.

Modules read pod metadata, container ID, and cgroup limits through
this -- no env-var probes scattered across the codebase, no
duplicated cgroup file reads.

---

## XDG / container-aware paths

`RuntimePaths` in [`runtime/mod.rs`](../../crates/scalo/src/sub/runtime/mod.rs) is the path
resolver -- it returns the right directory for config, secrets,
data, temp, logs, cache, and runtime files for the current
environment. In a container (K8s, Docker or Container) the paths sit under the base path, and on bare metal they follow XDG:

| Path | Container | Bare metal (XDG) |
| --- | --- | --- |
| `config_dir` | `/app/config` | `$XDG_CONFIG_HOME/<app>` |
| `secrets_dir` | `/app/secrets` | `~/.<app>/secrets` |
| `data_dir` | `/app/data` | `$XDG_DATA_HOME/<app>` |
| `temp_dir` | `/app/tmp` | `$TMPDIR/<app>` |
| `logs_dir` | `/app/logs` | `$XDG_DATA_HOME/<app>/logs` |
| `cache_dir` | `/app/cache` | `$XDG_CACHE_HOME/<app>` |
| `run_dir` | `/app/run` | `$XDG_RUNTIME_DIR/<app>` |

The container base path defaults to `/app` and is overridable via
the `CONTAINER_BASE_PATH` env var.

On bare metal the directories are named for the app. The name resolves from the `app_name` argument of `RuntimePaths::discover_for_app`, then the `APP_NAME` env var, then the program name (the file stem of `argv[0]`, underscores turned into hyphens), then `app`. `discover()` and `discover_for(env)` pass no name. A blank value counts as unset, and an `argv[0]` that is empty or starts with `-` names no program. Container paths take no name.

```rust
use scalo::runtime::RuntimePaths;

let paths = RuntimePaths::discover();
paths.ensure_dirs()?;              // mkdir -p all of them
let cfg_path = paths.config_dir.join("settings.yaml");
```

`discover_for(env)` is the entry point for tests -- feed in a specific
`Environment` and bypass detection.

---

## API surface

The main public items of `scalo::env` and `scalo::runtime`:

<details>
<summary>The scalo::env and scalo::runtime items</summary>

| Item | Purpose |
| --- | --- |
| `Environment` | Four-way enum, variants in the table above |
| `Environment::detect()` | One-shot detection, returns the variant |
| `Environment` predicates | Convenience checks, listed below |
| `RuntimeContext` | The rich metadata struct |
| `RuntimeContext::detect()` | Build a fresh context (used internally by the global) |
| `RuntimeContext` predicates | Delegate to the embedded `Environment` |
| `runtime_context()` | The pillar reader, a cached singleton |
| `get_app_env()` | Deployment environment name for cascade resolution |
| `is_production()` | True for `production` or `prod`, gates the refusals |
| `is_helm()` | Helm-deployment predicate |
| `RuntimePaths` | Resolved config / data / cache / run paths |
| `RuntimePaths::discover()` | Auto-detect environment and build paths |
| `RuntimePaths::discover_for(env)` | Paths for `env`, named for the program |
| `RuntimePaths::discover_for_app(env, app_name)` | Paths for `env`, bare-metal dirs named `app_name` |
| `RuntimePaths::ensure_dirs()` | `mkdir -p` everything |
| `RuntimePaths::all_exist()` | Whether every path exists |
| `runtime::worker_threads()` | Tokio workers: `TOKIO_WORKER_THREADS`, else CPUs, min 2 |
| `runtime::multi_thread()` | Tokio builder at that count, all drivers on |

</details>

- `runtime_context()` returns `&'static RuntimeContext`.
- `runtime::worker_threads()` and `runtime::multi_thread()` need the `tokio` feature. A count of 1, from the env or from a fractional CPU quota, becomes 2, so a blocking Kafka poll can't starve `/livez`.
- `Environment` has `is_container()`, `is_kubernetes()`, `is_docker()` and `is_bare_metal()`. `RuntimeContext` has `is_kubernetes()`, `is_container()` and `is_bare_metal()`.
- `get_app_env()`, `is_production()` and `is_helm()` are described in [app-env.md](app-env.md).

---

## Testing

`RuntimeContext::detect()` reads env vars and the filesystem -- for
tests, use the `temp-env` crate to scope env-var changes and assert
on the returned struct. Don't call `runtime_context()` in tests
that mutate env, because the global caches the first detection.

For path tests, `RuntimePaths::discover_for(Environment::Docker)`
sidesteps detection and lets you assert against a known
environment.

`std::env::set_var` is `unsafe` in edition 2024 and denied in
this crate (`#![deny(unsafe_code)]`) -- see the `temp-env` pattern in
[crates/scalo/tests/integration/env_parity.rs](../../crates/scalo/tests/integration/env_parity.rs).

---

## Related

- [service-runtime.md](service-runtime.md) -- `ServiceRuntime` stores `&'static RuntimeContext`
- [app-env.md](app-env.md) -- `get_app_env()`, `is_production()` and the production refusals
- [memory.md](memory.md) -- `MemoryGuard` reads the cgroup limit
- [../core-pillars/config.md](../core-pillars/config.md) -- `get_app_env()` drives `settings.{env}.yaml` resolution
- [../architecture.md](../architecture.md) -- pillar overview
- [../feature-flags.md](../feature-flags.md) -- `runtime` (`env` is always compiled)
- Source: [../../crates/scalo/src/sub/env/mod.rs](../../crates/scalo/src/sub/env/mod.rs),
  [../../crates/scalo/src/sub/runtime/mod.rs](../../crates/scalo/src/sub/runtime/mod.rs)

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

<a name="app-env-and-production-mode"></a>The app env and production mode section is now [App env and production mode](app-env.md).
