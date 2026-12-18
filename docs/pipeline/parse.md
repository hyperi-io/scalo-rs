# Parse

`scalo::parse` (feature `parse`) is grippo's layered parse driver, re-exported, with its config read from the cascade and its parsers looked up in a scalo registry. One record can pass through several parsers, syslog carrying CEF or an envelope carrying JSON, each reading the body the last one handed on, with no copy.

The `Parser` trait, the chain's hops, framing and the `parse_*` counters are documented with the crate: [docs.rs/grippo](https://docs.rs/grippo) and grippo's [docs/parse.md](https://github.com/hyperi-io/grippo-rs/blob/main/docs/parse.md). grippo's `tracing` follows scalo's `logger` feature, its `metrics` follows `metrics`, and its `schemars` follows `config-schema`, so an app config holding a `ParseConfig` reflects.

## Cascade keys

`scalo::parse::from_cascade()` reads the `parse` section, and is `None` when it is absent, since a config must name its chain. A source with a section of its own reads it with `scalo::cascade::section::<Option<ParseConfig>>("transport.syslog.parse")`.

```yaml
parse:
  chain: syslog > auto    # required: hops outermost first, a string or a list
  fallback: raw           # raw, reject, or a parser name
  max_depth: 4            # most parsers one record may nest through
  max_invocations: 256    # most parser calls one record may take
  settings:               # settings per parser, keyed by its name
    kv: { separator: "|" }
```

A list hop is a table: `{ format: [cef, leef], prefix: "event." }` or `{ field: msg, format: "grok:fw", fallback: raw }`.

Each key, its default, and the env var that sets it under the prefix `MYAPP`:

| Key | Default | Env |
| --- | --- | --- |
| `chain` | required | `MYAPP__PARSE__CHAIN='syslog > auto'` |
| `fallback` | `raw` | `MYAPP__PARSE__FALLBACK=reject` |
| `max_depth` | `4` | `MYAPP__PARSE__MAX_DEPTH=7` |
| `max_invocations` | `256` | `MYAPP__PARSE__MAX_INVOCATIONS=64` |
| `framing` | - | grippo's docs |
| `settings` | - | `MYAPP__PARSE__SETTINGS='{kv = {separator = ","}}'` |

An env list or table is one variable holding the whole value, so a long one belongs in a mounted config file. An unknown key is refused.

## Parsers by name

`scalo::parse::PARSERS` is a `Registry<ParserConstructor>`, and `ParsePlan::compile(&config, &PARSERS)` takes it as its `Resolve`. A constructor sits under a format. It takes the full name config gave and that parser's settings, and returns a parser of that name.

```rust
use std::sync::Arc;
use scalo::parse::{PARSERS, Parser, ResolveError};

PARSERS.register(
    "kv",
    Arc::new(|name: &str, settings: Option<&serde_json::Value>| -> Result<Arc<dyn Parser>, ResolveError> {
        build_kv(name, settings)
    }),
)?;
```

- A name is `format` or `format:instance`, such as `kv:firewall`. Both reach the `kv` constructor, which tells them apart by the name it gets. An instance name has no `.`, because it prefixes field paths.
- `auto`, `each`, `field`, `raw` and `reject` are chain keywords, so the registry refuses them as formats.
- A name that breaks the rule is `ResolveError::BadName` and an unregistered format `Unknown`. A bare format must build a parser of that name, and an instance one of that format, or it's `Settings`.
- `auto` and `auto*` choose among the formats whose constructor builds with no settings. One that needs settings is never a candidate.
- With `parse-stock`, `scalo::parse::register_stock()` registers grippo's stock formats: cef, cri, gelf, kv, leef, ndjson, syslog, syslog_nopri and xml, plus csv, dissect, grok and the text decoders where their `grippo-*` features are on. Each resolves through grippo's `Formats::stock()`, and all but cef, cri, gelf and leef take settings.
- `syslog` refuses `pri_optional` in its settings. Name `syslog_nopri`, or `syslog_nopri:<instance>`, for a PRI that may be missing.

The matcher behind every parser's signature is in [strmatch.md](strmatch.md), and the cascade layers and env spelling are in [../core-pillars/config.md](../core-pillars/config.md).
