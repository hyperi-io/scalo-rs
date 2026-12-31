# Filter Engine

The transport filter engine drops or DLQs messages on the way in or
the way out of every transport -- Kafka, gRPC, Memory, File, Pipe,
HTTP -- before they reach app code. It's embedded in every
backend, a no-op check when no rules are configured, and tiered so the
common case (field-presence or equality on a top-level field) runs
without invoking the [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) engine at all. The config keys are in [filter-config.md](filter-config.md), and the Rust API and per-backend wiring are in [filter-engine-api.md](filter-engine-api.md).

---

## Why the engine exists

Operators want to:

- Drop noise at the wire (debug events, internal heartbeats) so it
  doesn't burn budget downstream.
- Quarantine poison messages to a DLQ for review without bringing
  down the pipeline.
- Express filters in operator-language (CEL) rather than scattering
  if-statements through transport code.
- Pay nothing for the engine when no filters are configured.

The three-tier design makes that last point work: the fast tier runs
without CEL, and tier classification happens at config-load -- startup
fails fast if a rule lands in a tier the operator hasn't allowed.

---

## Three tiers

Each rule is classified once at config load, and the two CEL tiers start only when their config gate allows them.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Filter tiers
    accDescr: At config load each filter rule is classified. An expression grippo lowers runs in tier 1 over the raw bytes. One it refuses runs in tier 2 as compiled CEL, behind the allow_cel_filters gate. One with a regex, iteration or time call is tier 3, behind the allow_complex_filters gate, and runs lowered when grippo lowers its regex, else as complex CEL.

    classify{"Classify<br/>the rule"}
    tier_1["Tier 1<br/>grippo-lowered"]
    tier_2["Tier 2<br/>compiled CEL"]
    tier_3["Tier 3<br/>complex CEL"]
    gate_2["allow_cel<br/>_filters gate"]
    gate_3["allow_complex<br/>_filters gate"]

    classify -->|lowers| tier_1
    classify -->|refused| tier_2
    classify -->|restricted call| tier_3
    tier_2 -.-> gate_2
    tier_3 -.-> gate_3

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef decision fill:#FCF1D6,stroke:#9A6700,stroke-width:1px,color:#3D2A00
    class classify decision
```

*Figure 1. L4 Detail -- Filter tiers. Each tier's arrow to a gate is the gate that tier needs, under `transport.filter_tiers`.* Up: [Transport](README.md).

| Tier | Runs as | Config gate |
| --- | --- | --- |
| Tier 1 | grippo's lowered program | Always on |
| Tier 2 | Compiled CEL | `allow_cel_filters_in` / `_out` |
| Tier 3 | Complex CEL | `allow_complex_filters_in` / `_out` |

The gates sit under `transport.filter_tiers`, and the tier-3 gate implies tier 2.

- Tier 1 is whatever grippo lowers: `has()`, `==`, `!=`, `<` and the other comparisons against a literal, `startsWith`, `endsWith`, `contains`, `in`, `size()` and `int()` of a field against a literal, and `&&` / `||` / `!` trees of them, on dotted paths such as `a.b`.
- Tier 2 is what grippo refuses: a comparison between two fields, arithmetic such as `size(a) + 1 > 3`, a ternary.
- Tier 3 is `matches()` (regex), `exists()`, `filter()`, `map()`, `all()`, `exists_one()` (or `existsOne()`), `timestamp()` and `duration()`.

`crates/scalo-bench/benches/filter_benchmark.rs` times tiers 1 and 3. It has no tier-2 case, because grippo lowers its compound comparison to tier 1.

Tier 1 runs grippo's lowered program over the raw JSON bytes, with no CEL interpreter. Its answer is cel's: `!=` on a missing field is an error, which `cel_on_error` decides, `has(name)` on a root field reads as presence, and `has(a.b)` with `a` absent reads false.

Tier 2 compiles the CEL expression once at startup, then evaluates against fields extracted via SIMD.

Tier 3 enables CEL's regex / iteration / time profile (which adds expensive operations and DoS surface -- hence the separate gate). A Tier 3 rule grippo lowers with its regex, a `matches()` alone, runs lowered.

Tier 2 and Tier 3 need the `expression` Cargo feature. Without it, a rule that classifies above Tier 1 fails at startup.

---

## Classification (no AST walking)

`classify()` asks grippo to lower the expression, with no regex. One it lowers is tier 1. Otherwise a scan for restricted function names decides: a match means tier 3, else tier 2.

The scan reads literals, comments and backtick-quoted names with the same lexer as the expression profile, so a restricted call it finds is one the profile rejects, and a name inside a literal or comment is neither a call nor a field.

Only an expression grippo lowers whole runs outside the CEL engine. grippo names the first form it refuses, and that expression drops to tier 2 or 3, where the CEL interpreter validates it.

See [crates/scalo/src/sub/transport/filter/classify.rs](../../crates/scalo/src/sub/transport/filter/classify.rs).

---

## Semantics

- First-match wins. Filters are evaluated in declared order, and the
  first match returns its action and stops the loop. No match -> message
  passes.
- `drop` action silently discards. Every match, `drop` or `dlq`, counts
  in the `transport_filtered_total` counter, labelled `direction` and `action`.
  A record a sender's `dead_letter_reason` screens and the send then filters
  counts once: the screen counts only the `dlq` match it takes out. Its
  filters are still evaluated twice when the sender has a `dlq` rule, once by
  the screen and once by the send, a known cost of screening.
- Every rule run against a record counts in
  `transport_filter_evaluations_total`, labelled `direction` and `tier`
  (`1`, `2`, `3`). A record counts each rule up to its first match, and a
  screened record counts its rules twice, as above. A MsgPack record runs no
  rules and counts none.
- `dlq` action produces a `FilteredDlqEntry` returned **inline** in
  `recv()`'s `WorkBatch.dlq_entries` (alongside the passing
  `WorkBatch.records`) -- the transport does **not** route to a DLQ
  directly. The caller routes `batch.dlq_entries` to the DLQ of its
  choice, and a hand-rolled loop that ignores them loses them. (When the `BatchEngine` run
  loops own the receive, a `FilterDlqPolicy` governs this -- `Reject` by
  default, or `Route`/`DiscardWithMetric`.) The commit token of a dropped
  or DLQ'd record stays in `WorkBatch.commit_tokens`, so the block commit
  moves the source past it.
- Inbound and outbound are independent. Each transport has
  `filters_in` and `filters_out`, evaluated separately.
- Startup fails fast on rules above the allowed tier, on invalid
  CEL syntax, on empty expressions, and on Tier 2/3 rules over the AST
  budget (`transport.filter_tiers.budget`). A pipe built directly with
  `PipeTransport::new` starts but rejects traffic -- see
  [Where it's embedded](filter-engine-api.md#where-its-embedded).

---

## MsgPack and binary payloads

The engine targets JSON. When `apply_*` sees a payload that looks
like MsgPack (heuristic detection of MsgPack signature bytes), it
short-circuits to `Pass`, unless `cel_on_error` is `match`: the first rule's action is taken instead. The first bypass in each direction logs a
warning, and every bypass counts in
`transport_filter_msgpack_bypass_total{direction}` (with the `metrics`
feature).

This is a deliberate choice -- running filters written for JSON against
binary payloads would either falsely match or always reject. The engine
has no MsgPack evaluator, so a pipeline that needs to filter MsgPack
converts it to JSON upstream.

---

## Known limitations

- String comparison is not constant-time. A timing attack on a high-entropy field value is possible, at low risk.
- Expressions are logged as written. Each rule's text is logged at INFO at startup, so treat expressions as non-secret.
- MsgPack payloads pass unfiltered. A one-shot warning per direction and `transport_filter_msgpack_bypass_total` make the bypass visible. Under `cel_on_error: match` the first rule takes its action on them.
- Tier 2/3 CEL has no time budget. `transport.filter_tiers.budget` caps AST size and iteration depth at startup and payload size at evaluation. `program.execute(&ctx)` runs with no time cap, so a costly filter within those caps can hold the ingest thread. A time cap needs support in the upstream `cel` crate.

A pipeline that mixes JSON and MsgPack should read the MsgPack item.

---

## Related

- [filter-config.md](filter-config.md) -- rule lists, tier gates, the budget, reload
- [filter-engine-api.md](filter-engine-api.md) -- the Rust API, where each backend embeds it, tests and benchmarks
- [transport/README.md](README.md) -- trait architecture, factory, `AnySender`
- [transport/backends.md](backends.md) -- per-backend wiring
- [pipeline/dlq.md](../pipeline/dlq.md) -- DLQ sink backends
- [core-pillars/config.md](../core-pillars/config.md) -- cascade
- [feature-flags.md](../feature-flags.md) -- `transport`, `expression`

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Config

The config sections moved to [filter-config.md](filter-config.md).

### `<backend>.filters_{in,out}` -- the rules themselves

The rules moved to [filter-config.md](filter-config.md#backendfilters_inout----the-rules-themselves).

### `transport.filter_tiers.*` -- the tier gates

The tier gates moved to [filter-config.md](filter-config.md#transportfilter_tiers----the-tier-gates).

### `expression.*` -- the app-wide CEL function profile

The CEL function profile moved to [filter-config.md](filter-config.md#expression----the-app-wide-cel-function-profile).

### The tier gate decides

The tier gate decides moved to [filter-config.md](filter-config.md#the-tier-gate-decides).

### Reload semantics

Reload semantics moved to [filter-config.md](filter-config.md#reload-semantics).

### API surface

The API surface moved to [filter-engine-api.md](filter-engine-api.md#api-surface).

### Where it's embedded

Where it's embedded moved to [filter-engine-api.md](filter-engine-api.md#where-its-embedded).

### Tests and benchmarks

Tests and benchmarks moved to [filter-engine-api.md](filter-engine-api.md#tests-and-benchmarks).
