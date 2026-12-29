# Filter engine config

Two cascade keys gate filter behaviour, and operators have to set both because they apply at different layers. The tiers themselves are in [filter-engine.md](filter-engine.md).

## `<backend>.filters_{in,out}` -- the rules themselves

Per-transport rule lists, carried on each backend's config struct (`KafkaConfig`, `GrpcConfig`, `MemoryConfig`, `FileTransportConfig`, `PipeTransportConfig`, `HttpTransportConfig`, `SyslogConfig`, `OtlpConfig`, `UdpConfig`, `SignedFilesConfig`). Each rule has an `expression` (CEL text) and an `action` (`drop`, the default, or `dlq`). Rules apply at the named transport, in the named direction. For syslog, OTLP, UDP and signed files `filters_in` goes in the `listen` section, and anywhere else it does nothing. The others sit in the backend section under whatever cascade key the app reads -- here, a receiver built by `AnyReceiver::from_config("transport.input")`:

```yaml
transport:
  input:
    type: kafka
    kafka:
      brokers: ["kafka:9092"]
      topics: ["events"]
      filters_in:
        - expression: 'has(_internal)'
          action: drop
        - expression: 'status == "poison"'
          action: dlq
        - expression: 'severity > 3 && source != "internal"'
          action: dlq
      filters_out:
        - expression: 'has(debug)'
          action: drop
```

## `transport.filter_tiers.*` -- the tier gates

Top-level gate controlling which tiers any transport is allowed to compile. Defaults to all Tier 2/3 gates closed -- first-time deployments get Tier 1 only.

```yaml
transport:
  filter_tiers:
    allow_cel_filters_in: false       # Tier 2 (compiled CEL) inbound
    allow_cel_filters_out: false      # Tier 2 outbound
    allow_complex_filters_in: false   # Tier 3 (regex/iteration/time) inbound
    allow_complex_filters_out: false  # Tier 3 outbound
```

If a configured filter rule classifies above the allowed tier, the transport's constructor returns `TransportError::Config(...)` and the transport fails to start. **Fail-loud, not fail-silently** -- a misconfigured drop/dlq rule never runs as an empty filter engine that lets every message through. `PipeTransport::new` rejects traffic instead -- see [Where it's embedded](filter-engine-api.md#where-its-embedded).

`transport.filter_tiers.budget` bounds Tier 2/3 cost: `max_ast_nodes` (default 200) and `max_iteration_depth` (default 2) are checked at startup, and `max_payload_bytes` (default 1 MiB) at evaluation. A payload over `max_payload_bytes` skips the CEL rule and counts in `transport_filter_cel_payload_skip_total` (with the `metrics` feature). A payload the rule can't evaluate (a field missing, a type mismatch, a result that isn't a bool) counts in `transport_filter_cel_eval_errors_total`. A screened record counts each once, at the send, or at the screen when a `dlq` rule takes it out.

`transport.filter_tiers.cel_on_error` sets what a skipped or unevaluable payload does, in every tier. `pass`, the default, lets it through as if the rule didn't match. `match` takes the rule's action, so an allow-list written as a negated drop, such as `!(severity == "high")` with `action: drop`, never passes a record it couldn't judge, MsgPack included, and a `dlq` rule dead-letters it.

## `expression.*` -- the app-wide CEL function profile

The top-level `expression` section sets which CEL functions are usable in the app's own expressions (transforms, validators):

```yaml
expression:
  allow_regex: false        # regex matches() function
  allow_iteration: false    # filter/map/all/exists/exists_one/existsOne
  allow_time: false         # time-related functions
```

Transport filters meet it in two ways:

- Tier 2 compiles under this profile.
- Tier 3 compiles with regex, iteration and time all unlocked, so these three flags do not apply to it. The tier gate is the only switch a Tier 3 filter needs.

The profile's function allowlist applies to both tiers.

## The tier gate decides

A filter rule like `'tag.matches("^prod-")'` classifies as Tier 3 and compiles when `transport.filter_tiers.allow_complex_filters_in` is `true`, whatever `expression.allow_regex` says. Setting `expression.allow_regex: false` does not stop regex transport filters -- close the Tier 3 gate for that.

## Reload semantics

The tier-gate config (`transport.filter_tiers.*`) is read **at transport construction time** via `TransportFilterTierConfig::from_cascade()`. A `ConfigReloader` update to those keys does **not** propagate to an already-running transport -- the old gates remain in effect until the transport is reconstructed.

This is intentional: a misconfigured reload that flips a gate would otherwise tear down a working transport mid-stream. Operators wanting the new gate config to take effect should restart the service (or, in K8s, roll the pod). Rule lists load the same way, so a rule change needs a restart too.

A first-time deployment should start with all gates off -- only Tier 1 filters work. Flip a gate on once Tier 2 or Tier 3 is needed and the operator has reviewed the cost (Tier 3 has no CPU bound, see [Known limitations](filter-engine.md#known-limitations)).
