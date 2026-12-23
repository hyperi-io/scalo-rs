# scalo-service

A Helm library chart that renders a Kubernetes service from its deployment contract. The service's own chart is thin: the contract, one-line includes, and values. Every object comes from here.

An assembler builds the thin chart from the service's contract and the scalo-service skeleton, and the thin chart renders its manifests through the library.

```mermaid
flowchart LR
  accTitle: L4 Detail -- scalo-service thin chart
  accDescr: The app writes its deployment contract. An assembler combines it with the scalo-service skeleton and schema into a thin chart. The thin chart depends on the scalo-service library, which renders the Kubernetes manifests.
  A["app generate-<br/>artefacts"] --> C["deployment-<br/>contract.json"]
  C --> S[assembler]
  K["skeleton<br/>and schema"] --> S
  S --> T[thin chart]
  T --> L["scalo-service<br/>library"]
  L --> M["Kubernetes<br/>manifests"]
  classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 1. L4 Detail -- scalo-service thin chart.* Up: [scalo-rs architecture](../../docs/architecture.md).

The contract is the JSON `scalo::deployment::DeploymentContract` serialises, at `schema_version` 4. Its JSON Schema ships here as `schema/deployment-contract.v4.schema.json`, derived from the Rust types. scalo-py emits the same JSON, and a service in any other language writes the file by hand.

## Package layout

Each path in the library chart and what it holds.

| Path | Holds |
| --- | --- |
| `templates/_*.tpl` | The named templates, all `scalo-service.*` |
| `schema/deployment-contract.v<N>.schema.json` | The contract schema per `schema_version` |
| `skeleton/Chart.yaml` | The thin chart's `Chart.yaml`, unfilled |
| `skeleton/templates/*.yaml` | One `include` per object |
| `skeleton/values.schema.json` | The schema of the standard values |
| `lint-skip.yaml` | Scanner findings a thin chart accepts by design |
| `tests/` | Fixtures, suites and expected-fail cases |

- `schema/deployment-contract.v<N>.schema.json`: a released version only widens.
- `skeleton/Chart.yaml`: an assembler fills it in.
- `skeleton/values.schema.json`: it never declares `config`.
- `lint-skip.yaml`: keyed by scanner and check id, each entry with its reason. An assembler applies it to the thin chart only.
- `tests/`: fixture thin charts, helm-unittest suites and expected-fail cases. Not packaged.

## The thin chart

```text
my-app/
  Chart.yaml            name, version, appVersion, dependency on scalo-service
  files/contract.json   the app's deployment contract
  templates/*.yaml      copied from skeleton/templates, one include each
  values.yaml           the image digest, an empty config, dials commented out
  values.schema.json    skeleton/values.schema.json plus config.<dial> leaves
```

The library reads `files/contract.json` from the thin chart, not from itself, so one library serves every service. A thin chart holds no logic: a fix to how an object renders is a library release, and every service picks it up by bumping the dependency.

An assembler writes the files it derives (`Chart.yaml`, `values.schema.json`, `values.yaml`) with sorted keys and no timestamp, so one assembler given the same inputs writes the same bytes. Two assemblers may differ in comments and layout, never in what the chart renders.

Before rendering a thin chart, fetch the library into its `charts/` with `helm dependency build`.

## Assembling a thin chart

A release pipeline runs these steps after it builds the image. Nothing here depends on a particular tool: they reproduce a thin chart by hand or in any language.

1. Validate the contract. Pick `schema/deployment-contract.v<N>.schema.json` for the contract's `schema_version`. With no such file, this release can't render the contract. The contract must validate against it.
2. Copy the skeleton. Copy `skeleton/` to a directory named after the contract's `app_name`.
3. Write `files/contract.json`. The contract, byte for byte as the service emitted or committed it.
4. Fill in `Chart.yaml`. Set `name` to `app_name`, `version` to the service's release version, and `appVersion` to the image tag exactly as pushed, `v` included. Set `description` to the contract's when it has one. Replace `dependencies` with one entry: `name: scalo-service`, the library `version`, and the `repository` it is pulled from.
5. Find the dials. A contract with no `config_schema`, or a null one, has none. Otherwise walk it from its root, carrying a dotted path:
   - a node carrying `x-scalo-dial` is a dial at the current path, recorded once, and nothing beneath it is walked. Its value must be `big` or `small`, and every name on its path must be one or more ASCII letters, digits, `_` or `-`, because each becomes a key in `values.yaml`
   - a `$ref` is followed to its target at the same path, at most once per reference along one branch
   - each `properties` entry is walked at `<path>.<name>`, in name order
   - each `allOf`, `anyOf` and `oneOf` branch is walked at the same path

   `scalo::deployment::dials` is this walk, and the test suite checks the fixtures against it.
6. Inline each dial. Replace every local `$ref` inside a dial with its target, keys on the node beside the `$ref` winning. Keep every constraint (`minimum`, `maximum`, `enum`, `pattern`, `default`) and the `x-scalo-dial` marker.
7. Write `values.schema.json`. Start from `skeleton/values.schema.json`, the fragment. Add `properties.config` as `{"type": "object"}`, and for each dial path `a.b.c` nest `properties.a` and `properties.b` as `{"type": "object"}` objects under it and set `properties.c` to the inlined dial. When the fragment has no top-level `$schema`, set it to the `$schema` of the contract's `config_schema`. A fragment that already declares `properties.config` is an error.
8. Write `values.yaml`. `config: {}`, `image.digest` set to the digest built for the tag, and one comment line per dial, `# config.<path>: <default>  # <tier>`, so an operator sees what can be tuned without it being set.

## What the library renders

Each object the library renders, its name, and the condition that renders it.

| Object | Name | When |
| --- | --- | --- |
| Deployment | `<fullname>` | always |
| Service | `<fullname>` | always, with the `metrics` port and every open port |
| Public Service | `<fullname>-public`, `<fullname>-public-udp` | `publicService.enabled`, for `public` ports |
| ConfigMap | `<fullname>-config-<hash>` | the contract names a `config_mount_path` |
| File-set ConfigMap | `<fullname>-<set>-<hash>` | per `fileSets` entry |
| ServiceAccount | `serviceAccount.name`, else `<fullname>` | `serviceAccount.create`, else the contract |
| PersistentVolumeClaim | `<fullname>-<path name>` | per persistent writable path without `existingClaim` |
| PodDisruptionBudget | `<fullname>` | `replicaCount` or the autoscaler floor is two or more |
| ScaledObject | `<fullname>-scaler` | KEDA on |
| TriggerAuthentication | `<fullname>-trigger-auth` | KEDA on and `keda.triggerAuthentication.secretTargetRef` set |
| HorizontalPodAutoscaler | `<fullname>` | `autoscaling.enabled` with KEDA off |
| NetworkPolicy | `<fullname>` | `networkPolicy.enabled` |
| anything | as given | each `extraObjects` entry |

- ServiceAccount: it renders when `serviceAccount.create` is set. Otherwise it renders unless the contract's `service_account` is `none`.
- PodDisruptionBudget: it never renders for a singleton. It sets `unhealthyPodEvictionPolicy: AlwaysAllow`, so a pod that is not Ready never blocks a drain.

`<fullname>` is `fullnameOverride`, else the chart name. The release name is never part of it. The Deployment selector is `app.kubernetes.io/name: <fullname>` and nothing else, because a selector is immutable and any other label in it would force every Deployment to be deleted and recreated. A service that runs several instances gives each its own `fullnameOverride`.

A persistent writable path is a claim beside a Deployment that recreates its pod, not a StatefulSet: the claim keeps the name `<fullname>-<path name>` across upgrades, where a StatefulSet's claim template names claims after the set and the ordinal.

A ConfigMap's hash covers what rolls the pods: the config outside `hot_paths`, or the set's files. An old pod that restarts mid-rollout mounts its own config, and Argo CD deletes the old ConfigMap last. A sidecar includes `scalo-service.configMapName` or `scalo-service.fileSetName`.

The config file and every file set sit base64-encoded under the ConfigMap's `binaryData`, because Helm deletes the text `<no value>` from plain data. The mounted files are the plain bytes, and base64 adds a third to their size inside the ConfigMap's 1 MiB limit.

## Contract fields the library reads

Each contract field the library reads, what it renders, and what applies when the field is absent.

<details>
<summary>All contract fields, in the order the library reads them</summary>

| Field | Renders | When absent |
| --- | --- | --- |
| `app_name` | The chart name, so every object's name | required |
| `image_registry` | image registry | `image.registry` or `global.registry` must be set |
| `metrics_port`, `health.*` | metrics port, the three probes, scrape annotations | required |
| `health.startup_budget_seconds` | startup probe `failureThreshold`, at a 5 s period | 150 |
| `extra_ports[]` | ports, `appProtocol`, public load balancers | - |
| `extra_ports[].when`, `writable_paths[].when` | the port or path only while the condition holds | always |
| `config_mount_path` | the config ConfigMap and its mount | no config file |
| `entrypoint_args` | container `args` | - |
| `env_prefix` | `<env_prefix>_VERSION_CHECK__*` | required, an empty prefix gives bare `VERSION_CHECK__*` |
| `secrets[]` | a `secretKeyRef` per variable, optional as its group is | - |
| `keda` | ScaledObject bounds and triggers | KEDA off |
| `writable_paths[]` | an emptyDir or a claim per path | `/tmp` only |
| `termination_grace_seconds` | `terminationGracePeriodSeconds` | 45 |
| `memory` | `requests.memory` and `limits.memory` | `resources`, else the library default |
| `resources` | requests and limits, over `memory` and the library default | 100m / 128Mi requested, 500m / 512Mi limit |
| `security` | uid, gid, fsGroup, root filesystem, added capabilities | 1000, 1000, 1000, read-only, none |
| `singleton` | one replica, Recreate, no autoscaler, no budget | false |
| `service_account` | whether the pod gets its own ServiceAccount | `own` |
| `hot_paths` | config paths left out of the pod's `checksum/config` | every config key counts |
| `openssl_conf` | `OPENSSL_CONF` | `/tmp/scalo-openssl.cnf` |

Notes on the fields:

- `app_name`: it also sets the image repository `<registry>/<app_name>`. It must be a Kubernetes Service name: 1 to 63 lowercase letters, digits and inner hyphens, starting with a letter.
- `extra_ports[]`: the ports land on the container and the Service.
- `writable_paths[]`: `/tmp` is always added. Each emptyDir with a `size_limit` is named in `SCALO_WRITABLE_PATH_LIMITS` as `path=quantity`, so a scalo spool there stays under the limit.
- `memory`: `requests.memory` comes from `avg_bytes`, and `limits.memory` from `max_bytes` plus 25 percent. Both sit below `resources`. With no `memory`, `resources` or the library default applies.
- `service_account`: `own` is a ServiceAccount the pod runs as. `none` is no ServiceAccount, and the pod names none, so it runs as the namespace's `default` account.
- `hot_paths`: the paths are dotted, and any parent the removal empties goes too, so an edit there reaches the mounted file without rolling the pods. It is ignored under `configMount.subPath`, whose file never refreshes.
- `openssl_conf`: `OPENSSL_CONF` is the file a Kafka client writes its OpenSSL TLS floor into. `extraEnv.OPENSSL_CONF` or `integrationEnv.OPENSSL_CONF` replaces it. An empty value sets none.
- `addons[]`: not read. The Dockerfile puts them in the image, so the objects are the same with or without.

</details>

A condition reads its `path` from values. A path under `config.` reads the config the app ends up running: the contract's `default_config`, then `config`, then `configOverrides`. So a port the app opens by default is open without anyone setting it. A missing or null value never satisfies a condition.

`default_config` is never rendered into the ConfigMap. The file holds only what values set, and the app's own defaults stay authoritative.

## Values

Each standard value the thin chart accepts, its default, and what it sets.

| Key | Default | Purpose |
| --- | --- | --- |
| `fullnameOverride` | chart name | Every object's name, constrained as `app_name` is |
| `partOf` | - | `app.kubernetes.io/part-of` |
| `commonLabels`, `commonAnnotations` | `{}` | On every object |
| `podLabels`, `podAnnotations` | `{}` | On the pod template, the selector label always wins |
| `global.registry`, `image.registry` | contract `image_registry` | Image registry |
| `image.repository` | `<registry>/<app_name>` | Replaces the whole repository |
| `image.tag` | `appVersion` | Image tag |
| `image.digest` | - | `sha256:...`, appended as `tag@digest` |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy |
| `imagePullSecrets` | `[]` | Names, or `{name}` entries |
| `replicaCount` | 1 | Pods while nothing autoscales the workload |
| `resources` | contract `resources`, then `memory`, then library default | Requests and limits, where an empty string drops an entry |
| `terminationGracePeriodSeconds` | contract | Read with `hasKey`, so 0 holds |
| `strategy` | derived | Replaces the derived Recreate or surge-first strategy |
| `keda.enabled` | contract | KEDA on or off |
| `keda.minReplicaCount`, `keda.maxReplicaCount` | contract | ScaledObject bounds |
| `keda.idleReplicaCount` | contract | ScaledObject bound |
| `keda.pollingInterval`, `keda.cooldownPeriod` | contract | ScaledObject bounds |
| `keda.scaleDown.stabilizationWindowSeconds` | 300 | Seconds the HPA holds its highest recent recommendation |
| `keda.scaleDown.percent` | 25 | Most of the current pods removed in one period |
| `keda.scaleDown.periodSeconds` | 60 | Length of that period |
| `keda.cpu.enabled`, `keda.cpu.targetUtilization` | contract `cpu_enabled`, `cpu_threshold` | CPU trigger |
| `keda.kafka.enabled`, `keda.kafka.lagThreshold` | contract | Kafka lag trigger |
| `keda.kafka.activationLagThreshold` | contract | Kafka lag trigger |
| `keda.triggers` | - | Replaces every derived trigger |
| `keda.extraTriggers` | `[]` | Appended after the derived triggers |
| `keda.triggerAuthentication.secretTargetRef` | - | Renders a TriggerAuthentication the Kafka trigger references |
| `autoscaling.enabled` | off | CPU HPA while KEDA is off |
| `autoscaling.minReplicas`, `autoscaling.maxReplicas` | 1, 10 | CPU HPA bounds while KEDA is off |
| `autoscaling.targetCPUUtilizationPercentage` | 80 | CPU HPA target while KEDA is off |
| `pdb.enabled`, `pdb.minAvailable`, `pdb.maxUnavailable` | on, derived | Disruption budget |
| `podSecurityContext` | from contract `security` | Merged over, and `enabled: false` drops it |
| `containerSecurityContext` | from contract `security` | Merged over |
| `nodeSelector`, `tolerations` | - | Scheduling |
| `topologySpreadConstraints`, `priorityClassName` | - | Scheduling |
| `affinity` | a preferred pod anti-affinity, none for a singleton | Scheduling |
| `workingDir`, `args` | -, contract `entrypoint_args` | Container |
| `startupProbe`, `livenessProbe`, `readinessProbe` | derived | Merged over each probe |
| `config` | `{}` | App config file |
| `configOverrides` | `{}` | Merged over `config`, unvalidated |
| `configMount.subPath` | false | Mount the config as one file rather than its directory |
| `fileSets.<set>.mountPath` | - | Mount path of the set's files |
| `fileSets.<set>.files[{name, content}]` | - | Files mounted read-only from a ConfigMap |
| `writablePaths.<name>.enabled`, `.sizeLimit` | on, contract | Per contract path |
| `writablePaths.<name>.persistence.enabled` | contract, else `false` | The path's claim |
| `writablePaths.<name>.persistence.size` | contract, else `1Gi` | The path's claim |
| `writablePaths.<name>.persistence.accessModes` | `[ReadWriteOnce]` | The path's claim |
| `writablePaths.<name>.persistence.storageClass` | - (cluster default) | The path's claim |
| `writablePaths.<name>.persistence.existingClaim` | - | The path's claim |
| `writablePaths.<name>.persistence.annotations` | - | The path's claim |
| `secrets.<group>.enabled` | on | Per contract secret group |
| `secrets.<group>.existingSecret` | `<fullname>-<group>` | Per contract secret group, through `tpl` |
| `secrets.<group>.keys.<key_name>` | contract `secret_key` | Per contract secret group |
| `secrets.<group>.optional` | contract | Per contract secret group |
| `service.type`, `service.annotations` | `ClusterIP` | In-cluster Service |
| `publicService.enabled` | off | Load balancers for public ports |
| `publicService.type` | `LoadBalancer` | Load balancers for public ports |
| `publicService.loadBalancerIP` | - | Pins the TCP/SCTP Service address |
| `publicService.udpLoadBalancerIP` | - | Pins the UDP Service address |
| `publicService.loadBalancerClass` | - | Load balancers for public ports |
| `publicService.loadBalancerSourceRanges` | - | Load balancers for public ports |
| `publicService.externalTrafficPolicy`, `.annotations` | - | Load balancers for public ports |
| `networkPolicy.enabled`, `from`, `publicFrom` | off, the namespace, any source | Ingress policy |
| `serviceAccount.create`, `name`, `mountToken`, `annotations` | contract `service_account`, fullname, false | Service account, token unmounted unless asked |
| `extraEnv` | `{}` | Env by name, scalar or `valueFrom` object |
| `integrationEnv` | `{}` | Env a platform sets for an integration |
| `extraEnvFrom`, `extraVolumes`, `extraVolumeMounts` | `[]` | Passed through `tpl` |
| `initContainers`, `sidecars` | `[]` | Passed through `tpl` |
| `extraPorts[{name, port, protocol, appProtocol, public}]` | `[]` | Ports beside the contract's, on the container and Services |
| `extraObjects` | `[]` | Extra documents, maps or strings, through `tpl` |
| `otel.endpoint`, `otel.protocol`, `otel.serviceName` | -, `grpc`, fullname | OTLP export env |
| `telemetry.prometheus.scrape` | true | Scrape annotations |
| `versionCheck.enabled`, `versionCheck.sendInstanceId` | unset | Version-check env, each only when set |
| `versionCheck.apiUrl`, `versionCheck.instanceId` | unset | Version-check env, each only when set |
| `reload.enabled`, `reload.secrets`, `reload.configmaps` | off | Stakater Reloader annotations |

### Values schema

`skeleton/values.schema.json` types these keys. It marks `replicaCount`, `resources`, `keda`, `autoscaling`, `terminationGracePeriodSeconds` and `pdb` as big dials, and the probes, scheduling, `otel`, `versionCheck` and `reload` as small ones, with the same `x-scalo-dial` keyword app dials carry.

### Workload notes

- `commonLabels`, `commonAnnotations`: label values go through `tpl`, and the standard labels win a collision.
- `keda.scaleDown.stabilizationWindowSeconds`: the HPA holds the recommendation before it removes pods. It is read with `hasKey`, so 0 holds.
- `affinity`: the default is on `kubernetes.io/hostname` with weight 100, and applies when more than one pod can run (`replicaCount` above 1, KEDA or the HPA). A non-empty value set here replaces the default, unmerged. `{}` counts as unset.

### Config and file notes

- `config`: dials are validated and other keys pass. A key set to null is left out, so the app's default applies.
- `fileSets.<set>.files[{name, content}]`: each file mounts byte for byte (see [What the library renders](#what-the-library-renders)).

Config keys that are not dials still reach the app, through `config` or `configOverrides`, but the schema does not validate them. A stored overlay therefore never pins a key a later app release drops.

### Network and environment notes

- `publicService.loadBalancerIP` pins the TCP/SCTP Service only and `publicService.udpLoadBalancerIP` pins the UDP Service, since many clouds refuse two Services on one address.
- `serviceAccount.*`: with none created, the pod runs as `serviceAccount.name` when set, else names none.
- `extraEnv`: a scalar goes through `tpl` and an object is the entry's `valueFrom`. A name the chart derives is dropped, except `OPENSSL_CONF`, which replaces the contract's. It wins a name `integrationEnv` also sets.
- `integrationEnv`: written as `extraEnv` is. It renders after `extraEnv`, and loses a name to it or to the chart's own derived names, except `OPENSSL_CONF`.
- `telemetry.prometheus.scrape`: set it `false` wherever the app's own config turns `/metrics` off, or a collector scrapes 404 and records `up=0`.

## Compatibility

`schema_version` is the handshake. A released `schema/deployment-contract.v<N>.schema.json` only widens: a field is added, a constraint loosens. A change that would refuse a contract the released file accepted goes into `v<N+1>`, with the library reading both.

`skeleton/values.schema.json` follows the same rule, because a narrowed constraint fails every render of an overlay that already stores the old value. It may break only beside a `schema_version` bump.

`scripts/schema-breaking-check.sh` holds both rules in CI against the last release tag. It reports a removed or renamed field, a narrowed type or enum, a tightened bound or a new pattern, a newly required field, closed properties, a lost `anyOf` branch, and a removed dial. The comparison is `scalo::deployment::breaking_changes`, which a service can run on its own `config_schema`.

## Testing

```bash
charts/scalo-service/tests/run.sh
```

It installs the pinned helm, helm-unittest and kubeconform into `~/.cache/scalo-rs/chart-tools` (or `SCALO_CHART_TOOLS`), then for each thin chart under `tests/fixtures/` checks it matches the skeleton, runs `helm lint --strict` and the helm-unittest suites, and renders the defaults and each `ci/*-values.yaml` through `kubeconform -strict`. Each case under `tests/expected-fail/` swaps a contract or values into a fixture and must be refused with the message its `case` file names.

The chart is Apache-2.0, as scalo is.
