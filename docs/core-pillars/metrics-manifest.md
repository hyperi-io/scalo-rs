# The metrics manifest

The manifest is the JSON catalogue of every metric a service registers, served at `/metrics/manifest`. The recorder, the server and the setup are in [metrics.md](metrics.md).

---

## Registry and endpoint

The registry tracks: name, type, description, unit, label keys, group, bucket
spec, use cases, dashboard hint, app version, git commit, registration timestamp.

`GET /metrics/manifest` returns the full catalogue:

```json
{
  "schema_version": 1,
  "app": "my-app",
  "namespace": "",
  "version": "x.y.z",
  "commit": "<git-sha>",
  "registered_at": "<rfc3339-timestamp>",
  "metrics": [
    {
      "name": "transport_sent_total",
      "type": "counter",
      "description": "Messages successfully sent to transport",
      "unit": "",
      "labels": ["transport", "path"],
      "group": "platform"
    }
  ]
}
```

`app` is the service name. `namespace` is the `metrics.namespace` prefix every
name has, empty (bare names) by default. A name is listed once, and the first
descriptor stands: the runtime describes its own metrics before the app does, so
an app describing a platform metric again cannot strip its labels, group, use
cases or dashboard hint. `registered_at` is when the running service's registry
was created.

The manifest holds the series scalo writes as well as the app's. `MetricsManager`
describes the process, container, TLS, governor, secrets, HTTP client, Kafka,
syslog, DLQ, worker pool and other library series when it is built, each under
the feature of the code that writes it, so a build lists what it can serve.
`src/metrics/catalogue.rs` has the entries. A test reads the source and fails on
a series scalo writes that no manifest describes, and on a described one nothing
writes.

Two CLI subcommands produce the same JSON without running the service, reading
`metrics.namespace` from the same config cascade the service loads.
`metrics-manifest` prints it to stdout, `generate-artefacts` writes
`metrics-manifest.json` into its output directory, and the two are
byte-identical. Neither stamps a time: `registered_at` is empty, so two runs
over the same build and config give the same bytes. `version` and `commit`
change with the build, and anything read from the cascade changes with the
config and environment the command runs under, so a dev box and CI can differ:

```bash
my-app metrics-manifest > docs/metrics-manifest.json
my-app generate-artefacts --output-dir docs/
```

Add metadata after registration:

```rust
// Bare names: the registry adds the namespace, and a prefixed name matches nothing.
mgr.set_use_cases("send_latency_seconds",
    &["SLO p99 < 500ms", "Page on sustained > 1s"]);
mgr.set_dashboard_hint("send_latency_seconds", "heatmap");
mgr.set_build_info(env!("CARGO_PKG_VERSION"), env!("GIT_COMMIT"));
```

`ServiceMetrics::register(&mgr)` describes the canonical data-plane metric set --
transport, pipeline, records, scaling, spool, security -- in one call so every
consumer service exports the same metrics with matching labels. The service runtime
and both manifest subcommands describe it for you, with app info (feature
`service-metrics`) and the worker pool and batch engine sets when those features are
compiled in, so a service's `register_metrics` override describes only its own.

`ServiceMetrics::register` describes the tiered sink's series when `tiered-sink` is compiled in, and the standalone spool's when `spool` is. The tiered sink's are listed in [../pipeline/tiered-sink-metrics.md](../pipeline/tiered-sink-metrics.md).

---

## Count each thing once

A name with no labels is one series, whichever handle writes it, so two call sites
for one event double the count:

- `records_received_total` is counted by `ServiceMetrics::records_received`, once per record, and not by `AppMetrics::record_received` or an `increment` on `AppMetrics::records_received`. That field is the same series, for an app that sets the total with `absolute`.
- `transport_*` for a scalo transport is counted by the transport itself, under its own `transport` label, and not by the matching `ServiceMetrics::transport_*` method.
- `transport_*` for a sink or source scalo does not provide is counted by the `ServiceMetrics::transport_*` methods.
- `transport_sent_*` for a record a `RoutedSender` sends is counted by the transport it routes to, once the record has landed, and not by the `RoutedSender`, which adds no series.
- `info` is counted by the first `AppMetrics::new` on a `MetricsManager`, which in a service is the runtime's, and not by a later `AppMetrics::new`, which leaves it alone.

A counter emitted both with and without labels is two series under one name, and a
`sum()` across labels adds them. Emit it one way.
