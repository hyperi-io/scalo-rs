# Filter engine API

The Rust surface of the transport filter engine, the backends that embed it and how it's tested. How the tiers work is in [filter-engine.md](filter-engine.md).

---

## API surface

```rust
use scalo::transport::filter::{
    TransportFilterEngine, FilterDisposition,
    FilteredBatch, FilteredDlqEntry,
    FilterAction, FilterDirection, FilterRule, FilterTier,
};

// Built once per transport from config:
let engine = TransportFilterEngine::new(
    &filters_in,
    &filters_out,
    &tier_config,
)?;

// On the hot path:
match engine.apply_inbound(&payload) {
    FilterDisposition::Pass => process(payload),
    FilterDisposition::Drop => continue,
    FilterDisposition::Dlq  => continue,   // a transport's recv() returns it in WorkBatch.dlq_entries
}

// DLQ entries come back inline from recv() -- route them per batch:
let batch = transport.recv(max).await?;
for entry in batch.dlq_entries {
    dlq_sender.send(entry).await?;
}

// A sender's answer for one payload: None sends it, Some(SendResult::Ok)
// for a `drop` match, Some(SendResult::FilteredDlq) for a `dlq` match:
if let Some(settled) = engine.outbound_one(&payload) {
    return settled;
}

// A block: the records to send, borrowed, and the answer once they are sent:
let (to_send, handled) = engine.partition_outbound(&records, |r| &r.payload);

// Cheap fast-paths:
if !engine.has_inbound_filters() {
    /* short-circuit, skip evaluation */
}
```

`has_inbound_filters` and `has_outbound_filters` are marked `#[inline]` so the no-filter branch becomes a single check on the hot path.

`FilteredBatch::passthrough` constructs a batch when filters are off, so transport code doesn't fork for the empty case.

---

## Where it's embedded

Every transport backend builds the engine at construction time from its own config section's `filters_in` / `filters_out` plus the `transport.filter_tiers` gates, read through `TransportFilterTierConfig::from_cascade()`:

- Kafka: [src/transport/kafka/mod.rs](../../src/transport/kafka/mod.rs)
- gRPC: [src/transport/grpc/mod.rs](../../src/transport/grpc/mod.rs)
- Memory: [src/transport/memory/mod.rs](../../src/transport/memory/mod.rs)
- File: [src/transport/file.rs](../../src/transport/file.rs)
- Pipe: [src/transport/pipe.rs](../../src/transport/pipe.rs)
- HTTP: [src/transport/http.rs](../../src/transport/http.rs)
- Syslog: [src/transport/syslog/mod.rs](../../src/transport/syslog/mod.rs)
- OTLP: [src/transport/otlp/](../../src/transport/otlp/)
- UDP: [src/transport/udp/](../../src/transport/udp/)
- Signed files: [src/transport/signed_files/](../../src/transport/signed_files/)

`PipeTransport::new` returns the transport rather than a `Result`, so a rule that fails to compile cannot fail its constructor. The pipe starts unhealthy instead: `send` returns `SendResult::Fatal` and `recv` returns `TransportError::Config`, both carrying the compile error, until it is rebuilt with valid rules. `AnySender` and `AnyReceiver` fail construction on the same rule, as for every other backend.

The engine is a no-op when both filter vectors are empty -- there's no per-message overhead beyond the inlined `has_*_filters` check.

---

## Tests and benchmarks

- Unit tests in every file of the module (budget, classify, compiled, config, metrics, mod).
- Integration tests in `tests/transport_filter.rs` -- round-trip, adversarial inputs, Unicode, 100-rule lists, MsgPack heuristic.
- Benchmarks: `benches/filter_benchmark.rs` -- criterion groups covering the no-filter baseline, tier-1 `has`, `==`, `startsWith` and a dotted path, first-match-at-N, tier-2 compound, tier-3 regex.
