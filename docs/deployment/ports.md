# Ports, dials and hot paths

The contract's ports, the dials a deployment can turn, and the hot paths a config marks. The rest of the contract is in [contract.md](contract.md).

## Ports

A port can say when its listener exists, and which listen address it serves.

```rust
extra_ports: vec![
    PortContract::tcp("http", 8080).bound_from("http.listen").public(),
    PortContract::tcp("push", 6000)
        .when_one_of("config.source.transport", ["direct", "grpc"])
        .bound_from("source.grpc.listen")
        .app_protocol("kubernetes.io/h2c"),
    PortContract::udp("netflow", 2055)
        .when_enabled("config.flow.enabled")
        .bound_from("flow.bind_address"),
],
```

`public()` (v4) marks a port clients outside the cluster connect to. The scalo-service chart puts such ports on a load balancer when the deployment asks for one. `app_protocol` (v4) is written to the Service port's `appProtocol`, so a proxy in front of a plain-text gRPC port speaks HTTP/2 to it.

## `when`: ports that only sometimes listen

A service with two transports binds its push listener on one of them only. Without a gate the port lands in every artefact anyway, so the Service publishes a port that rejects connections.

| Condition | Builder | Holds when |
| --- | --- | --- |
| `Enabled { path }` | `.when_enabled(path)` | the value is truthy to Helm |
| `Equals { path, value }` | `.when_equals(path, value)` | the value, as a string, equals `value` |
| `OneOf { path, values }` | `.when_one_of(path, values)` | the value, as a string, is one of `values` |

Truthy means anything but `false`, `null`, `0`, or an empty string, list or map. `OneOf` suits a setting with an alias. `path` is a dotted `.Values` path, the same convention as the KEDA trigger's, so app config sits under `config.` -- `config.source.transport`. The scalo-service chart reads it against the config the app ends up running: the contract's `default_config`, then `config`, then `configOverrides`. A missing or null key reads as off, never as a render error, and a `one_of` with no values never holds.

Gate `equals` and `one_of` on a string or boolean setting. Both compare the chart's `toString` of the value, and Helm reads a large number in `values.yaml` as a float, so `1000000` in the config prints as `1e+06` and never matches. A numeric gate compares unreliably.

Each artefact treats a gated port differently:

- The scalo-service `Deployment` and `Service` render it only while the condition holds, so only when the listener is on.
- The Dockerfile and runtime stage leave it out of `EXPOSE` and list it in a comment under it, with its condition.
- `container-manifest.json` leaves it out of `expose_ports` and lists it under `conditional_ports`, a key present only when a port is gated.
- The Compose fragment publishes it when the condition holds for `default_config`, and otherwise writes a commented-out line to uncomment. With no other port published, uncomment the `# ports:` line above it too.
- `unresolved_values_paths()` reports a gate whose path is absent from `default_config`. Null is off, not missing.

A port without `when` is always on: in every `EXPOSE`, `expose_ports` and published compose port, and in the chart without a condition. A UDP or SCTP port says so everywhere -- `514/udp` or `3868/sctp` on `EXPOSE`, in `expose_ports` and on the compose port, since a bare number means TCP -- and the chart writes every protocol upper case (`tcp` renders `TCP`), because Kubernetes takes no other spelling.

The Compose fragment lists `metrics_port` under `expose`, so other services in the Compose network reach it and the host doesn't. It serves metrics and probes with no authentication. To open it from the host, add `ports: ["127.0.0.1:9090:9090"]` in an override file.

## What every port must be

`DeploymentContract::validate()` runs first in the Dockerfile, runtime-stage, Compose and container-manifest generators and in `generate-artefacts`, which return `DeploymentError::InvalidContract`, or exit non-zero, and write nothing when it fails. `emit_config_artifacts` doesn't validate, so a direct caller runs `validate()` first. It needs, for each extra port:

- a name Kubernetes takes -- 1 to 15 lowercase letters, digits and single inner hyphens, with at least one letter (`syslog-udp`, not `Syslog_UDP`)
- a port from 1 to 65535, as `metrics_port` must be too
- a protocol of TCP, UDP or SCTP, in any case
- no control character in a `when` path or value, in `bound_from`, or in `app_protocol`

The checks beyond the ports are in [contract.md](contract.md#what-validate-checks).

The Dockerfile and runtime-stage generators print a gated port's name and condition on one comment line, and the Compose generator its condition, with any control character escaped, so a newline in a contract value cannot start a Dockerfile instruction or a YAML key. Run `validate()` in a test to catch the contract itself.

### `bound_from` -- listeners that no port declares

The other direction. `bound_from` names the `default_config` listen address a port serves, as a dotted path relative to `default_config` (`grpc.listen`, not `config.grpc.listen`). `DeploymentContract::undeclared_listeners()` walks `default_config` for listen addresses -- a key named `listen`, `bind_address` or ending `_bind_address` holding a string or null, plus `metrics.address` -- and reports:

- a listen address no port claims
- a `host:port` whose port differs from the port claiming it (`metrics.address` is claimed by `metrics_port`). A null or host-only value is not compared
- a `bound_from` that names nothing in `default_config`

Several ports can claim one address -- three UDP flow ports on one host-only `bind_address` is clean. A client that only sends still has a bind address. List it in `unbound_listen_paths` to waive it. Put the check in a test:

```rust
#[test]
fn every_listener_has_a_port() {
    scalo::deployment::assert_listeners_declared(&deployment_contract());
}
```

`generate-artefacts` runs the same check first and writes nothing while it has a finding.

`bound_from` and `unbound_listen_paths` change listener validation and the contract JSON, and no byte of the Dockerfile, Compose or Kubernetes output.

## Dials

A dial is a config setting an operator tunes per deployment. Mark it in the app's `Config` with the `x-scalo-dial` JSON Schema keyword (`DIAL_KEYWORD`), set to `big` (most deployments tune it) or `small` (a few do). Constraints stay plain JSON Schema:

```rust
#[derive(schemars::JsonSchema)]
struct Buffer {
    /// Rows held before a flush.
    #[schemars(extend("x-scalo-dial" = "big"), range(min = 1, max = 10_000_000))]
    flush_rows: u64,
}
```

`dials(config_schema)` returns the marked nodes by dotted path, one a path, so a nested or conflicting marker at the same path isn't returned twice, with local `$ref`s inlined. A chart assembler copies exactly those nodes into the chart's `values.schema.json` under `config`, so an operator gets a typed, bounded value for each dial and every other config key passes through unvalidated. Narrowing a dial's constraint is a breaking change, because a value an operator stored then fails every later render. Removing a dial drops its validation, so the value passes through unchecked.

## Hot paths

`hot_paths` names the config sections an app reloads from its mounted config file while it runs, such as a rule set behind a [`ConfigReloader`](../core-pillars/config-reload.md#hot-reload) ([../pipeline/rules.md](../pipeline/rules.md#hot-reload)). The scalo-service chart hashes the config into the pod's `checksum/config` annotation to roll the pods on a change, and leaves these paths out of that hash. An edit under a hot path then reaches the running pods through the ConfigMap the kubelet refreshes, and an edit anywhere else still rolls them.

```rust
hot_paths: vec!["rules".into(), "routing.source_rules".into()],
```

| Rule | Why |
| --- | --- |
| Each path is dotted, each segment letters, digits, `_` or `-` | The chart splits it on `.` to walk the values |
| Unique | Listed once |
| Needs `config_mount_path` | No config file, nothing to reload |

A parent the removal leaves empty is dropped from the hash too, so adding the first entry under a hot path rolls nothing. The ConfigMap itself keeps every key. With `configMount.subPath` the kubelet never refreshes the file, so the chart hashes every path and an edit rolls the pods. `validate()` rejects a path that breaks the rules above.
