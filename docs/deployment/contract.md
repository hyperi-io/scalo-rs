# Deployment contract

`DeploymentContract` is the one struct each service fills in.
From it, scalo derives the Dockerfile, runtime-stage fragment, Compose
fragment and container manifest, and the
[scalo-service](../../charts/scalo-service/README.md) library chart renders
the Kubernetes objects from its JSON -- with no YAML templates in the app.

Fill in the 20% that's app-specific, get the 80% boilerplate for free.
`validate_dockerfile` catches contract-vs-Dockerfile drift in CI.

Hand-maintained Dockerfiles and Helm charts rot: ports added to the
binary but never the chart, healthcheck paths change, new secrets land
in code while the `Secret` template references old key names. The
contract makes the binary the source of truth -- the app declares its
surface, generation produces matching artefacts, validation guards the
boundary.

---

## Schema versioning

`DeploymentContract::schema_version` is the handshake between whatever writes a
contract and whatever reads it. Current version is **4**,
`CONTRACT_SCHEMA_VERSION`, and the field defaults to it. A reader rejects a
version it does not support: the [scalo-service](../../charts/scalo-service/README.md)
library chart renders version 4 only.

| Version | Adds |
| --- | --- |
| 1 | the first contract, with no `image_profile` or `oci_labels` |
| 2 | `ImageProfile`, `OciLabels`, `SecretGroupContract` |
| 3 | `config_schema` and `capabilities` |
| 4 | the pod needs, ports and memory, below |

Version 4, the current one, adds `writable_paths`, `termination_grace_seconds`, `resources`, `security`, `singleton`, `service_account`, `health.startup_budget_seconds`, `extra_ports[].public`, `extra_ports[].app_protocol`, `secrets[].optional`, `hot_paths`, `openssl_conf`, `memory`, `addons` and the `x-scalo-dial` keyword in `config_schema`, and lets `config_mount_path` be empty.

An app that writes `schema_version: 3` in its struct literal still emits 3, and
a version-4 reader rejects it. Write `CONTRACT_SCHEMA_VERSION` instead. Serde
reads a v3 contract into the v4 types with every new field at its default, and
a v3 reader ignores the v4 fields, because `DeploymentContract` does not set
`deny_unknown_fields`.

### The JSON Schema

`contract_json_schema()` (feature `config-schema`) derives the contract's JSON
Schema, draft 2020-12, from these types with schemars, `schema_version` pinned
and required. It is committed as
`charts/scalo-service/schema/deployment-contract.v4.schema.json`, where a chart
assembler in any language validates a contract against it. A test fails when the
committed file and the derivation differ as JSON values. Key order does not count,
so a schemars release that only reorders properties leaves it passing. Regenerate
with:

```bash
env SCALO_WRITE_CONTRACT_SCHEMA=1 cargo nextest run --all-features -E 'test(committed_contract_schema)'
```

A released version file only widens. `scripts/schema-breaking-check.sh` compares
it with the last release tag in CI and fails on a removed or renamed field, a
narrowed type or enum, a tightened bound or new pattern, a newly required field,
closed properties, a lost `anyOf` branch, or a removed dial. A change that
breaks goes into a `v5` file, beside a `CONTRACT_SCHEMA_VERSION` bump. The
comparison is `breaking_changes(old, new)`, which an app can run on its own
`config_schema` to keep its dials compatible.

---

## Producer tiers

A Rust service on scalo and a Python service on scalo-py write the same contract, and every deployment artefact derives from it.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Contract to chart
    accDescr: A Rust service on scalo and a Python service on scalo-py each write a deployment contract with generate-artefacts. The Dockerfile, container manifest and Compose fragment are generated from it, and the scalo-service chart renders the Kubernetes objects from its JSON.

    subgraph producers["Producers"]
        rust["Rust service<br/>on scalo"]
        python["Python service<br/>on scalo-py"]
    end
    contract[("Deployment<br/>contract")]
    dockerfile["Dockerfile"]
    manifest["Container<br/>manifest"]
    compose["Compose<br/>fragment"]
    chart["scalo-service<br/>chart"]

    producers --> contract
    contract --> dockerfile
    contract --> manifest
    contract --> compose
    contract --> chart

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    classDef ext fill:#EEF0F2,stroke:#6B7280,stroke-width:1px,stroke-dasharray:4 3,color:#1F2937
    classDef group fill:none,stroke:#64748B,stroke-width:1px,stroke-dasharray:2 4
    class rust,python ext
    class contract core
    class producers group
```

*Figure 1. L4 Detail -- Contract to chart. The Producers group holds the services that write the contract.* Up: [L3 Components -- scalo](../architecture.md).

| Producer | Emits |
| --- | --- |
| scalo (this crate) | Rust services, from their config struct |
| scalo-py | Python services, the same contract |

The contract is JSON-serialisable and language-neutral by design, so
cross-language consumers read `deployment-contract.json` (the serialised
form), not this crate.

---

## Building a contract

A loader's contract, as one struct literal:

<details><summary>A full contract for a Kafka to ClickHouse loader</summary>

```rust
use scalo::deployment::*;

let contract = DeploymentContract {
    app_name: "event-loader".into(),
    binary_name: "event-loader".into(),
    description: "Kafka -> ClickHouse data loader".into(),
    env_prefix: "EVENT_LOADER".into(),
    metric_prefix: "loader".into(),
    config_mount_path: "/etc/event-loader/config.yaml".into(),
    image_registry: image_registry_from_cascade()    // org registry -- required
        .unwrap_or_else(|| "registry.example.com/team".into()),
    base_image: base_image_from_cascade(),           // org base image
    entrypoint_args: vec!["--config".into(), "/etc/event-loader/config.yaml".into()],
    secrets: vec![
        SecretGroupContract::new(
            "kafka",
            vec![
                SecretEnvContract {
                    env_var: "EVENT_LOADER__KAFKA__USERNAME".into(),
                    key_name: "username".into(),
                    secret_key: "kafka-username".into(),
                },
                SecretEnvContract {
                    env_var: "EVENT_LOADER__KAFKA__PASSWORD".into(),
                    key_name: "password".into(),
                    secret_key: "kafka-password".into(),
                },
            ],
        ),
    ],
    depends_on: vec!["kafka".into(), "clickhouse".into()],
    keda: Some(KedaContract::default()),
    native_deps: NativeDepsContract::for_scalo_features(
        &["transport-kafka", "spool", "tiered-sink"],
        &base_image_from_cascade(),
    ),
    config_schema: Some(config_schema_json::<Config>()),
    capabilities: vec![
        Capability::transport("kafka")
            .description("Kafka source and sink")
            .maturity("stable"),
    ],
    writable_paths: vec![
        WritablePath::new("spool", "/var/lib/event-loader/spool").size_limit("2Gi"),
    ],
    hot_paths: vec!["routing.rules".into()],
    ..DeploymentContract::default()
};
```

</details>

Name what the app sets and end with `..DeploymentContract::default()`. Every
other field takes the default in the table below, so a field a later scalo
release adds does not break the build. `DeploymentContract::default()` alone
leaves `app_name`, `env_prefix`, `metric_prefix` and `image_registry` empty. `validate()` rejects it until `app_name` and `image_registry` are set, and the app sets the two prefixes itself.

### What validate() checks

Every generator runs `validate()` first, and the port rules are in [ports.md](ports.md#what-every-port-must-be). Beyond the ports it needs:

- each writable path to have a unique name of 1 to 50 lowercase letters, digits and inner hyphens, a unique absolute path, and a size when it is persistent
- each hot path to be a unique dotted path beside a config file ([Hot paths](ports.md#hot-paths))
- each `security.capabilities_add` entry to be an upper-case capability name such as `NET_ADMIN`
- a `singleton` to leave KEDA off
- every `x-scalo-dial` in `config_schema` to be `big` or `small`, with every `$ref` the dial search follows resolving

## Fields

Each field, its type and default. `(v3)` or `(v4)` marks the version that added it.

<details><summary>Every DeploymentContract field</summary>

| Field | Type | Default | Notes |
| --- | --- | --- | --- |
| `schema_version` | `u32` | `4` | a reader rejects an unsupported version |
| `app_name` | `String` | required | `Chart.yaml` `name`, and the image repo segment |
| `binary_name` | `String` | `""` | falls back to `app_name` through `.binary()` |
| `description` | `String` | `""` | the chart description |
| `metrics_port` | `u16` | `9090` | the metrics and health port |
| `health` | `HealthContract` | default | probe paths, below |
| `env_prefix` | `String` | required | config env prefix, nesting on `__` |
| `metric_prefix` | `String` | required | the Prometheus namespace |
| `config_mount_path` | `String` | `""` | empty means no config file (v4) |
| `image_registry` | `String` | required | the container registry base |
| `extra_ports` | `Vec<PortContract>` | `[]` | [ports](ports.md#ports) beyond metrics |
| `unbound_listen_paths` | `Vec<String>` | `[]` | listen paths [no port serves](ports.md#ports) |
| `entrypoint_args` | `Vec<String>` | `[]` | the default `CMD` args |
| `secrets` | `Vec<SecretGroupContract>` | `[]` | Kubernetes secret groups, below |
| `default_config` | `Option<Value>` | `None` | the `values.yaml` `config:` block |
| `depends_on` | `Vec<String>` | `[]` | Compose-only service deps |
| `keda` | `Option<KedaContract>` | `None` | [keda.md](keda.md) |
| `base_image` | `String` | `DEFAULT_BASE_IMAGE` | the Dockerfile's runtime base |
| `native_deps` | `NativeDepsContract` | default | [native-deps.md](native-deps.md) |
| `image_profile` | `ImageProfile` | `Production` | below |
| `oci_labels` | `OciLabels` | default | [labels](#labels) |
| `config_schema` | `Option<Value>` | `None` | the app `Config`'s JSON Schema (v3) |
| `capabilities` | `Vec<Capability>` | `[]` | the runtime-surface catalogue (v3) |
| `writable_paths` | `Vec<WritablePath>` | `[]` | [writable directories](resources.md) (v4) |
| `termination_grace_seconds` | `u32` | `45` | SIGTERM to SIGKILL (v4) |
| `resources` | `ResourcesContract` | empty | requests and limits (v4) |
| `memory` | `Option<MemoryProfile>` | `None` | [memory under load](resources.md#memory) (v4) |
| `security` | `SecurityContract` | uid 1000, read-only root | identity and capabilities (v4) |
| `singleton` | `bool` | `false` | one pod, no autoscaling (v4) |
| `service_account` | `ServiceAccount` | `Own` | `none` for no Kubernetes API calls (v4) |
| `hot_paths` | `Vec<String>` | `[]` | [config reloaded live](ports.md#hot-paths) (v4) |
| `openssl_conf` | `String` | `/tmp/scalo-openssl.cnf` | `OPENSSL_CONF` for a Kafka client (v4) |
| `addons` | `Vec<AddonBinary>` | `[]` | [add-ons](addons.md) (v4) |

</details>

The fields that need more than a line:

- `entrypoint_args` is the default `CMD` and the Compose fragment's `command`. Both follow the image's `ENTRYPOINT [binary]`, so neither names the binary.
- `config_schema` marks dials with `x-scalo-dial` (v4), as [ports.md](ports.md#dials) describes.
- `resources` left empty keeps the chart default.
- `memory` comes only from `bench-memory` through `generate-artefacts --memory-profile`, and is left out of the JSON while `None`.
- `security` defaults to uid, gid and fsGroup 1000 with a read-only root.
- `singleton` also sets a Recreate rollout.
- `openssl_conf` is `OPENSSL_CONF` in the image and the pod, the file a Kafka client writes its TLS floor into ([TLS on Kafka](../tls-kafka.md#the-floor-file)). Empty sets none, for an app with no Kafka client that runs another OpenSSL user.
- `metrics_port` defaults to `DEFAULT_METRICS_PORT`, and `image_registry` must be non-empty for `validate()`.

`unbound_listen_paths`, `capabilities`, `writable_paths`, `hot_paths` and `addons` are left out of the JSON while empty, `resources` while unset, `memory` while `None`, `service_account` while `own` and `openssl_conf` at its default. With `service_account: none` the chart creates no ServiceAccount and the pod names none ([resources.md](resources.md)).

`HealthContract` fields:

| Field | Default | Consumed by |
| --- | --- | --- |
| `liveness_path` | `/livez` | `HEALTHCHECK`, liveness and startup probes |
| `readiness_path` | `/readyz` | Helm `readinessProbe` |
| `metrics_path` | `/metrics` | Prometheus scrape annotation on the pod |
| `startup_budget_seconds` | `150` | the startup probe's wait before a restart (v4) |

`startup_budget_seconds` is at least 1. Those three paths are the whole probe surface. There are no aliases -- a
retired path returns 404, deliberately, because an alias that keeps answering
200 hides a probe still aimed at the old name.

There is no startup field and no `/startupz`: the `startupProbe` targets
`liveness_path`, since Kubernetes suspends liveness until the startup probe
passes, so one path gives both a generous boot budget and a tight liveness
period without the two drifting apart.

`config_schema` is the JSON Schema (draft 2020-12) of the app's
`Config`, derived by schemars - `None` when the app does not derive
`JsonSchema`. `capabilities` is the hand-authored catalog of runtime-data
surface schemars cannot see (service names and their knobs). Empty when
the app supplies none. Both are written out as
`config-schema.{json,yaml}` and `capability-catalog.{json,yaml}` by
`emit_config_artifacts`.

The field that bites people is `secrets`: it's `Vec<SecretGroupContract>`,
not flat. Each group bundles env vars sharing one K8s `Secret` (one
Secret per backend -- Kafka credentials, ClickHouse password, Vault
token).

- `group_name` is the chart's `secrets.<group>` values section, and the Secret defaults to `<fullname>-<group>`.
- `env_vars[].env_var` is the full env var name injected into the pod (`EVENT_LOADER__KAFKA__PASSWORD`).
- `env_vars[].key_name` is the values key `secrets.<group>.keys.<key_name>` that overrides the data key.
- `env_vars[].secret_key` is the default Kubernetes Secret data key (`kafka-password`).
- `optional` lets the app start without the group, so a missing Secret or key leaves the variable unset (v4). Build it with `SecretGroupContract::new(..).optional()`.

---

## Dev profile derivation

`ImageProfile::Development` is a one-line variant: same binary, same linking, plus network tools (`curl`, `netcat-openbsd`, `iputils-ping`) and diagnostic tools (`bash`, `strace`, `tcpdump`, `procps`, `dnsutils`, `net-tools`, `less`, `jq`).

```rust
let prod = build_contract();
let dev  = prod.with_dev_profile();   // ImageProfile::Development

generate_dockerfile(&prod, None);    // base_image + runtime libs only
generate_dockerfile(&dev, None);     // + strace, tcpdump, ...
```

The profile changes what is in the image, not its tag. The release pipeline tags images `:v<version>`, `:latest` and `:sha-<short>`, so the pull reference is `myapp:v<version>`, with the `v`. It pushes no `-dev` variant: an operator who wants the diagnostic tools in a debug pod builds the dev image from `generate_dockerfile(&dev, None)`.

---

## Labels

scalo stamps a few keys of its own beside the standard `org.opencontainers.image.*` labels. They share one reverse-DNS namespace, `oci_labels.label_namespace`, which defaults to `io.scalo` (`DEFAULT_LABEL_NAMESPACE`):

| Key | Where | Value |
| --- | --- | --- |
| `<namespace>.profile` | Dockerfile, runtime stage, container manifest | `production` or `development` |
| `<namespace>.app` | container manifest | `app_name` |
| `<namespace>.metrics_port` | container manifest | `metrics_port` |
| `<namespace>.contract.*` | Dockerfile, given a `ContractIdentity` | see below |

The identity keys are `<namespace>.contract.version`, `<namespace>.contract.source-commit` and `<namespace>.contract.image-ref`. `ContractIdentity::as_yaml_annotations` renders the same keys for a chart or `Application` built elsewhere.

An app that ships a namespace of its own keeps it by setting `label_namespace`, and every key above moves with it.

`oci_labels.vendor`, `oci_labels.licenses` and `oci_labels.copyright` are empty by default, and an empty one writes nothing: no label and no `# License` or `# Copyright` header line. Set them to name the app's publisher, licence and copyright holder. `licenses` sets the `org.opencontainers.image.licenses` label and the generated Dockerfile's `# License` line, and `copyright` its `# Copyright` line, so an app's artefacts carry only the terms the app states.

---

## Cascade-driven defaults

These read from the config cascade so ops can change them org-wide
without rebuilding each app. Wire them into the contract builder to pull
registry and base image from `settings.yaml` rather than baking them into
source.

| Function | Cascade key | Default |
| --- | --- | --- |
| `image_registry_from_cascade()` | `deployment.image_registry` | `None`, so the contract names one |
| `base_image_from_cascade()` | `deployment.base_image` | `DEFAULT_BASE_IMAGE`, Ubuntu 26.04 LTS |
| `resolve_base_distro(base_image)` | `deployment.base_distro` | derived from `base_image` |

There is no default registry: where an organisation pushes its images is not something a library can guess, and a guess sends images to someone else's.

The default base image is pinned to its multi-arch index digest, so every build
of one scalo release gets the same bytes. Renovate moves the digest.

Overriding `base_image`? Keep `glibc(runtime) >= glibc(build host)` and
stay off musl (alpine) -- see [native-deps.md](native-deps.md#glibc-keep-runtime--build).
Pin it by digest too, as anything shipped must be. Keep the tag beside the
digest (`image:tag@sha256:...`) so the release still derives, or set
`base_distro` - runtime package names are release-specific and a digest-only
reference has no codename.

---

## API surface

The public items of `scalo::deployment`, each with its job.

<details><summary>The public deployment API</summary>

| Item | Purpose |
| --- | --- |
| `DeploymentContract` | the contract struct, `Default` on every field |
| `DeploymentContract::validate()` | reject what the chart would reject |
| `DeploymentContract::with_dev_profile()` | a clone with `ImageProfile::Development` |
| `DeploymentContract::to_json()` / `to_yaml()` | serialise for CI |
| `DeploymentContract::binary()` | the binary name, else `app_name` |
| `DeploymentContract::config_filename()` / `config_dir()` | split `config_mount_path` |
| `DeploymentContract::undeclared_listeners()` | [listener coverage](ports.md#ports) |
| `assert_listeners_declared(&contract)` | the same, as a test assertion |
| `ImageProfile::{Production, Development}` | the profile enum |
| `HealthContract` | the `/livez`, `/readyz` and `/metrics` paths |
| `PortContract` | a container port beyond `metrics_port` |
| `PortCondition` | when a port's listener exists |
| `SecretGroupContract` | one Kubernetes Secret's env vars |
| `SecretEnvContract` | one env var from a Secret key |
| `OciLabels` | static OCI labels and `label_namespace` |
| `NativeDepsContract` | runtime APT packages, [native-deps.md](native-deps.md) |
| `KedaContract` | autoscaling thresholds, [keda.md](keda.md) |
| `DEFAULT_*` | the base image, label namespace and metrics port |
| `*_from_cascade()` | the registry and base image readers |
| `Capability` / `FieldSpec` | a capability entry and its fields |
| `config_schema_json::<T>()` | the app `Config`'s JSON Schema |
| `CONTRACT_SCHEMA_VERSION` | the version this crate writes and reads |
| `WritablePath`, `ResourcesContract`, `ResourceList` | [pod needs](resources.md) (v4) |
| `SecurityContract` / `ServiceAccount` | [identity](resources.md) (v4) |
| `MemoryProfile`, `BenchLoad`, `MemoryReading` | the [memory](resources.md#memory) block and its parts |
| `ServiceApp::bench_pipeline` / `cli::BenchPipeline` | the bench pipeline (`bench-memory`) |
| `contract_json_schema()` | the contract's schema (`config-schema`) |
| `contract_schema_file_name(version)` | its committed file name |
| `DIAL_KEYWORD`, `DIAL_TIERS`, `dials(config_schema)` | the dial marker, its tiers, the marked nodes |
| `breaking_changes(old, new)` | schema changes that reject old input |
| `SchemaBreak`, `SchemaBreakKind` | one such change |

</details>

`validate()` runs first in the Dockerfile, runtime-stage, Compose and manifest generators. `PortContract` is built with `tcp` or `udp`, gated with `when_*` and linked with `bound_from`. A `UDP` protocol, in any case, reaches Compose as `"514:514/udp"` and `EXPOSE` and `expose_ports` as `514/udp`, and `validate()` rejects any protocol but TCP, UDP or SCTP. `DIAL_TIERS` is `big` and `small`. `BenchLoad` is the load a bench offered, and `MemoryReading` the source a sample read. `OciLabels` holds `title`, `description`, `vendor`, `licenses` and `copyright`.

In CI, `<app> generate-artefacts --output-dir ci/`, which needs the `cli-service` and `deployment` features, emits the contract. A chart assembler turns it into the thin
chart the service ships, and `validate_dockerfile` confirms a committed
Dockerfile still matches the contract.

See [artefacts.md](artefacts.md) for what generation writes and
[../integration.md](../integration.md) for the `ServiceApp::deployment_contract`
hook that exposes the contract to the CLI. These pages sit around the contract.

- [ports.md](ports.md) and [resources.md](resources.md) -- ports, dials and hot paths, and the pod's paths, resources, security and memory
- [../../charts/scalo-service/README.md](../../charts/scalo-service/README.md) -- the library chart that renders a contract, and the thin-chart format
- [native-deps.md](native-deps.md) and [keda.md](keda.md) -- the APT packages an app adds, and the autoscaling contract
- [../auto-wiring.md](../auto-wiring.md) -- singleton pattern
- [../integration.md](../integration.md) -- `ServiceApp` trait
- [../feature-flags.md](../feature-flags.md) -- `deployment`, `cli`
- [contract.rs](../../crates/scalo/src/sub/deployment/contract.rs) -- the `DeploymentContract` source
