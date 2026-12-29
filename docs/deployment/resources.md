# Resources, security and memory

What the contract says about the container's filesystem, resources, security context and memory. The rest of the contract is in [contract.md](contract.md).

## Writable paths, resources and security

These v4 fields describe what the container needs from the pod. The [scalo-service](../../charts/scalo-service/README.md) library chart renders them.

```rust
writable_paths: vec![
    WritablePath::new("spool", "/var/lib/event-loader/spool")
        .size_limit("2Gi")
        .when(PortCondition::Enabled { path: "config.spool.enabled".into() }),
    WritablePath::new("state", "/var/lib/event-loader/state").persistent("5Gi"),
],
security: SecurityContract {
    capabilities_add: vec!["NET_BIND_SERVICE".into()],
    ..SecurityContract::default()
},
singleton: true,
```

`WritablePath` has these fields:

| Field | Default | Notes |
| --- | --- | --- |
| `name` | required | 1 to 50 lowercase letters, digits, inner hyphens |
| `path` | required | the absolute mount path |
| `size_limit` | `""` | a Kubernetes quantity capping an ephemeral path |
| `persistent` | `false` | a claim that outlives the pod, not an `emptyDir` |
| `size` | `"1Gi"` | the claim's requested size |
| `when` | `None` | a `PortCondition` read as for ports |

A persistent path's claim is `<fullname>-<name>`, where fullname is `fullnameOverride`, else the chart name. A path's `persistence.existingClaim` value mounts an existing claim instead, and the chart creates none. An empty `size_limit` is no cap, and a `when` of `None` is always.

`ResourcesContract` has `requests` and `limits`, each a `ResourceList` of `cpu` and `memory` quantities, and empty is unset. `SecurityContract` has:

| Field | Default | Notes |
| --- | --- | --- |
| `run_as_user`, `run_as_group`, `fs_group` | `1000` | numeric, and uid 0 runs as root |
| `read_only_root_filesystem` | `true` | writes go to `writable_paths` |
| `capabilities_add` | `[]` | upper-case Linux capability names |

`capabilities_add` names are added after every other capability is dropped.

A chart always adds a scratch `/tmp` beside the declared paths.

An app with a file DLQ builds its contract with `.with_dlq(&dlq_config)` (feature `dlq`), passing the `DlqConfig` it spawns the DLQ with. That adds a `dlq` path at `file.path` whenever the DLQ writes files, so the file backend starts on the read-only root filesystem. A `kafka_only` DLQ, a DLQ or file backend that is off, or a directory under a declared path adds nothing.

`service_account: ServiceAccount::None` (`"none"` in the JSON) is for an app with no Kubernetes client and no use for a token. The scalo-service chart then creates no ServiceAccount and leaves `serviceAccountName` off the pod, so it runs as the namespace's `default` account with the token still unmounted. Values can still set `serviceAccount.create` either way, or `serviceAccount.name` to run as an account the operator supplies.

## Memory

`memory` is what the service held under the standard load, measured on the release binary by `bench-memory` (feature `bench-memory`). Nothing else writes it. `generate-artefacts` takes it only from a profile file and rejects a contract that sets it in code.

```bash
my-app bench-memory --output ci/memory-profile.json
my-app generate-artefacts --output-dir ci/ --memory-profile ci/memory-profile.json
```

`bench-memory` loads the config and builds the runtime as `run` does, then hands `ServiceApp::bench_pipeline` an in-memory source and sink. Producers offer JSON records to the source, a drain discards what reaches the sink, and after the warm-up the figure the memory guard reads in a container is sampled at the end of each interval. An app with no `bench_pipeline` exits non-zero and writes nothing.

| Flag | Default | Recorded as |
| --- | --- | --- |
| `--records-per-second` | `5000` | `load.records_per_second`, split evenly across the sources |
| `--record-bytes` | `1024` | `load.record_bytes`, 16 bytes to 16 MiB |
| `--sources` | `1` | `load.sources`, the producers feeding the source at once |
| `--warmup-seconds` | `30` | `warmup_seconds` |
| `--window-seconds` | `120` | `window_seconds` |
| `--sample-interval-ms` | `1000` | `samples`, the window over the interval |
| `--output` | `memory-profile.json` | the file written |

The profile's fields:

- `min_bytes`, `avg_bytes` and `max_bytes` are the lowest, mean and highest sample. `validate()` needs them above 0 and rising in that order.
- `load` is the `records_per_second`, `record_bytes` and `sources` the run offered.
- `warmup_seconds`, `window_seconds` and `samples` say how the window was taken.
- `sustained_records_per_second` is the records a second the pipeline took from the source over the window. A run more than 10 percent below `load.records_per_second` fails and writes no profile.
- `process_rss_bytes` is the bench process's own highest resident size over the window, to compare with `max_bytes` when `reading` is a cgroup.
- `reading` is `cgroup-v2` or `cgroup-v1` (the working set of every process in the cgroup), `proc-status` (this process's `VmRSS`), `working-set` on Windows or `task-info` on macOS.

Run the bench in the app's own image to read `cgroup-v2`, the figure kubelet evicts on. In a CI runner's container the cgroup covers the runner too.

The scalo-service chart sets `requests.memory` from `avg_bytes` and `limits.memory` from `max_bytes` plus 25 percent, above its library default and below the contract's `resources` and the deployment's `resources` values, so either of those still wins.

The 25 percent is a constant in `_resources.tpl`, because a bench window samples the peak and never bounds it. A request from `resources` or values that ends up above the limit raises the limit to the request, because Kubernetes rejects a pod that requests more than it may use.

A contract with no `memory` block keeps the library default of 128Mi requested and 512Mi limited. The generated compose fragment defaults its memory limit to the same `max_bytes` plus 25 percent (`MemoryProfile::limit_bytes`) and keeps `1G` without a profile. Helm reads the figures as floats, so the chart passes them through `int64` before `toString`, or `104857600` renders as `1.048576e+08`.

A plain byte count is a Kubernetes memory quantity, so no unit is added.
