# Strmatch

`scalo::strmatch` is grippo's `strmatch`, re-exported under the `strmatch` feature. You write a regex, and it runs on the cheapest engine that gives the same answer: a byte op, `memmem`, one `aho-corasick` scan, or the regex engine only when nothing cheaper fits.

The tiers, the classifier, the `min_tier` quality gate, sets, case folding and signatures are documented with the crate: [docs.rs/grippo](https://docs.rs/grippo) and grippo's [docs/strmatch.md](https://github.com/hyperi-io/grippo-rs/blob/main/docs/strmatch.md).

```rust
use scalo::strmatch::{MatcherTier, OnBelowMin, StrMatcher};

let m = StrMatcher::builder()
    .min_tier(MatcherTier::LiteralSet)
    .on_below_min(OnBelowMin::Reject)
    .build(pattern)?; // fails at config load if the pattern lands on Regex
```

---

## What scalo wires

| scalo feature | grippo feature | Effect |
| --- | --- | --- |
| `strmatch` | `strmatch` | `scalo::strmatch` |
| `logger` | `tracing` | the regex fall-through WARN, one per distinct pattern for the first 10, under target `grippo::strmatch` |
| `metrics` | `metrics` | `strmatch_regex_fallback_total`, counted whatever the log level |

Without `logger` the fall-through logs nothing, and without `metrics` it counts nothing. `MatcherTier` has seven variants, of which strmatch uses `Byte`, `Literal`, `LiteralSet` and `Regex`, so `StrMatcherSet::tier_counts` returns seven counts indexed by `MatcherTier::index`.

---

## In scalo

- [rules.md](rules.md) -- the `regex` test compiles through `StrMatcher::new`
- [parse.md](parse.md) -- grippo's parse driver, which runs strmatch signatures to pick a parser
- [`../../benches/strmatch.rs`](../../benches/strmatch.rs) -- the tier budgets measured through scalo's re-export
- [../feature-flags.md](../feature-flags.md) -- `strmatch`
