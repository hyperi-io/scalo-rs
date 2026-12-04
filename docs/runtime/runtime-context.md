# Runtime Context

`RuntimeContext` is the per-process metadata bundle detected once at
startup, cached in a `OnceLock`, read by every module that needs its
deployment environment. Pod name, namespace, node name, cgroup memory
limit, CPU quota -- all behind one `runtime_context()` call.

Stops modules each rolling their own env-var probes and cgroup file
reads. Detection happens once, and everything else is a `&'static` borrow.

---

## What's detected

```rust
pub struct RuntimeContext {
    pub environment: Environment,         // K8s / Docker / Container / BareMetal
    pub pod_name: Option<String>,
    pub namespace: Option<String>,
    pub node_name: Option<String>,
    pub container_id: Option<String>,
    pub memory_limit_bytes: Option<u64>,  // None when uncapped or bare metal
    pub cpu_quota_cores: Option<f64>,     // None when uncapped or bare metal
}
```

The `Environment` enum is the four-way classifier -- anything that
isn't K8s, Docker, or a generic container is bare metal.

| Variant | Detected by |
| --------- | ------------- |
| `Kubernetes` | the `/var/run/secrets/kubernetes.io/serviceaccount` directory exists, or the `KUBERNETES_SERVICE_HOST` env var is set |
| `Docker` | `/.dockerenv` exists |
| `Container` | a container cgroup in `/proc/1/cgroup` or `/proc/self/cgroup` (`/docker/`, `/kubepods` (which includes `kubepods.slice`), `/lxc/`, `/containerd/` or `docker-<64 hex>.scope`), an overlay mount at `/` in `/proc/self/mountinfo` whose options name `docker`, `containerd` or `kubelet`, or a non-empty `container`, `DOCKER_CONTAINER` or `ECS_CONTAINER_METADATA_URI` env var |
| `BareMetal` | none of the above |

Detection priority runs highest-confidence first -- a K8s pod is
a container, but you want to know it's K8s.

Only evidence from inside the container counts. A docker host is `BareMetal`: its mountinfo lists the containers' overlay and netns mounts on non-root paths, and its own daemon cgroup (`docker.service`) names no container. Host directories such as `/cache` or `/data` count for nothing either. An env var set to an empty value counts as unset.

---

## Field detection

| Field | Source |
| ------- | -------- |
| `environment` | `Environment::detect()` |
| `pod_name` | `POD_NAME` env, falling back to `HOSTNAME` in container environments |
| `namespace` | `POD_NAMESPACE` env, falling back to `/var/run/secrets/kubernetes.io/serviceaccount/namespace` |
| `node_name` | `NODE_NAME` env |
| `container_id` | `HOSTNAME` env when in any container |
| `memory_limit_bytes` | `/sys/fs/cgroup/memory.max` (cgroup v2) -- `None` if value is `"max"` |
| `cpu_quota_cores` | `/sys/fs/cgroup/cpu.max` (cgroup v2) -- parsed as `quota / period`, `None` if `"max"` |

Bare metal short-circuits container-only reads -- no cgroup probes
fire, all container-only fields stay `None`.

The cgroup v1 fallback for the memory limit lives in
[`memory/cgroup.rs`](../../src/memory/cgroup.rs) -- the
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

## App env and production mode

`get_app_env()` resolves the deployment environment name and is intentionally separate from `RuntimeContext`. It returns the first of these that holds a value, trimmed of surrounding whitespace, else `development`:

1. `APP_ENV`
2. `ENVIRONMENT`
3. `ENV`
4. the config cascade's top-level `app_env` key, once `config::setup` has run
5. `ConfigOptions::app_env`, the app's own default, once `config::setup` has run

A variable or key that is empty or only whitespace counts as unset, so `APP_ENV=""` beside `ENVIRONMENT=production` resolves to `production`. A padded value resolves to the name inside it: `" production"` and `"production\n"` are `production`.

`app_env` is for an app that cannot set the process environment, such as an agent installed on a host: `app_env: production` in `settings.yaml`, or `MYAPP_APP_ENV=production` under the `MYAPP` prefix. An app whose config file has its own schema and cannot take the key passes its default in `ConfigOptions::app_env` instead. The variables win over both, and the key over the default.

The config cascade uses the name, in the same order, to pick `settings.{env}.yaml` -- see [config.md](../core-pillars/config.md). An `app_env` key read from `defaults.yaml`, `settings.yaml`, the managed policy or a prefixed variable picks that file too. It is the `deployment.environment.name` attribute on OTel metrics (`otel-metrics`).

`is_production()` is true when that name is `production` or `prod`, in any letter case. Every other value, `staging` and `production-eu` included, is not production. It gates these refusals, each of which fails the constructor in production and passes in any other environment:

| Constructor | Refused in production |
| --- | --- |
| `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new`, `KafkaAdmin::new`, `TopicResolver::new` and the Kafka DLQ backend (`Dlq::spawn`), via `KafkaConfig::validate` | `enable.ssl.certificate.verification: "false"` or `ssl.endpoint.identification.algorithm: none`, and a `plaintext` or `sasl_plaintext` transport without `allow_insecure_transport`, whether a typed field sets it or `librdkafka_overrides` or another raw librdkafka map does. From a raw map, a `sasl.oauthbearer.token.endpoint.url` that is not `https://`, and an `ssl.cipher.suites` that names a `NULL`, `eNULL` or `COMPLEMENTOFALL` suite without a leading `!` or `-` |
| `GrpcTransport::new` and its builder | a `listen` off loopback with no `listen_tls`, without `allow_insecure_transport` |
| `OpenBaoProvider::new`, via `OpenBaoConfig::validate` | `skip_verify` |
| `SecretCache::new` (and so `SecretsManager::new`), via `CacheConfig::validate` | a disk cache with no `encryption_key` and `allow_plaintext_disk_cache` set |

Set `APP_ENV=production`, or `app_env: production`, on every production deployment. Left unset or blank, the app environment is development and every refusal above is off. scalo logs one warning per process the first time it falls back to the default with a subscriber that records `WARN`, so a default resolved before the logger starts does not use it up. `config::setup` resolves it once the cascade has loaded:

```text
WARN scalo::env: none of APP_ENV, ENVIRONMENT or ENV is set and the config has no app_env, so the app environment defaults to development and production-only safety checks are disabled -- set APP_ENV=production, or app_env: production in the config, on a production deployment app_env="development"
```

Setting any of the three variables, the `app_env` key or `ConfigOptions::app_env` to a non-blank value silences it, and an empty or whitespace-only value does not. The warning is compiled in with the `tracing` dependency, which the default features and every feature that reaches the refusals above enable.

`is_helm()` is the other helper in `env.rs` -- returns true if
`HELM_RELEASE_NAME` is set or `/etc/podinfo/labels` contains
`helm.sh/chart` / `app.kubernetes.io/managed-by="Helm"`. Used by
the deployment-contract generator to decide which Argo CD or
Helm-specific labels to emit.

---

## XDG / container-aware paths

`RuntimePaths` in [`runtime.rs`](../../src/runtime.rs) is the path
resolver -- it returns the right directory for config, secrets,
data, temp, logs, cache, and runtime files for the current
environment.

| Path | Container (K8s / Docker / Container) | Bare metal (XDG) |
| ------ | -------------------------------------- | ------------------ |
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

| Item | Purpose |
| ------ | --------- |
| `Environment` | Four-way enum: `Kubernetes`, `Docker`, `Container`, `BareMetal` |
| `Environment::detect()` | One-shot detection, returns the variant |
| `Environment::is_container()` / `is_kubernetes()` / `is_docker()` / `is_bare_metal()` | Convenience predicates |
| `RuntimeContext` | The rich metadata struct |
| `RuntimeContext::detect()` | Build a fresh context (used internally by the global) |
| `RuntimeContext::is_kubernetes()` / `is_container()` / `is_bare_metal()` | Delegate to the embedded `Environment` |
| `runtime_context() -> &'static RuntimeContext` | The pillar reader -- cached singleton |
| `get_app_env()` | Deployment environment name for cascade resolution |
| `is_production()` | True when app env resolves to `production` / `prod`. Gates the production refusals |
| `is_helm()` | Helm-deployment predicate |
| `RuntimePaths` | Resolved config / data / cache / run paths |
| `RuntimePaths::discover()` | Auto-detect environment and build paths |
| `RuntimePaths::discover_for_app(env, app_name)` | Build paths for `env`, naming the bare-metal directories `app_name` |
| `RuntimePaths::ensure_dirs()` | `mkdir -p` everything |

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
[tests/integration/env_parity.rs](../../tests/integration/env_parity.rs).

---

## Related

- [service-runtime.md](service-runtime.md) -- `ServiceRuntime` stores `&'static RuntimeContext`
- [memory.md](memory.md) -- `MemoryGuard` reads the cgroup limit
- [../core-pillars/config.md](../core-pillars/config.md) -- `get_app_env()` drives `settings.{env}.yaml` resolution
- [../architecture.md](../architecture.md) -- pillar overview
- [../feature-flags.md](../feature-flags.md) -- `runtime` (`env` is always compiled)
- Source: [../../src/env.rs](../../src/env.rs),
  [../../src/runtime.rs](../../src/runtime.rs)
