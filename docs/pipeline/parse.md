# Parse

`scalo::parse` (feature `parse`) is grippo's layered parse driver, re-exported, with its config read from the cascade and its parsers looked up in a scalo registry. One record can pass through several parsers, syslog carrying CEF or an envelope carrying JSON, each reading the body the last one handed on, with no copy.

The `Parser` trait, the driver's layer order, identify and the `parse_*` counters are documented with the crate: [docs.rs/grippo](https://docs.rs/grippo) and grippo's [docs/parse.md](https://github.com/hyperi-io/grippo-rs/blob/main/docs/parse.md). grippo's `tracing` follows scalo's `logger` feature, its `metrics` follows `metrics`, and its `schemars` follows `config-schema`, so an app config holding a `ParseConfig` reflects.

## Cascade keys

`scalo::parse::from_cascade()` reads the `parse` section, and an absent one is the defaults. A source with a section of its own reads it with `scalo::cascade::section::<ParseConfig>("transport.syslog.parse")`, or with `FromCascade::from_cascade_key` when `transport` is on.

```yaml
parse:
  format: auto            # auto, a parser name, or a list tried in order
  max_depth: 4            # most span layers one record may nest
  layers:                 # pin span layers by depth, in place of `format`
    - { format: syslog, prefix: "syslog." }
    - { format: auto }
  fields:                 # field layers, run in order after the span layers
    - { field: message, format: kv }
  fallback: raw           # raw, reject, or a parser name
  identify: false         # true for the defaults, or { enabled, share, window, negative_cache_secs }
  kv: { separator: "|" }  # settings for a parser, keyed by its name
```

| Key | Default | Env, with prefix `MYAPP` |
| --- | --- | --- |
| `format` | `auto` | `MYAPP__PARSE__FORMAT=syslog` |
| `max_depth` | `4` | `MYAPP__PARSE__MAX_DEPTH=7` |
| `layers` | none | `MYAPP__PARSE__LAYERS='[{format = "syslog", prefix = "sys."}]'` |
| `fields` | none | `MYAPP__PARSE__FIELDS='[{field = "message", format = "kv"}]'` |
| `fallback` | `raw` | `MYAPP__PARSE__FALLBACK=reject` |
| `identify` | off | `MYAPP__PARSE__IDENTIFY=true` |
| `<parser name>` | none | `MYAPP__PARSE__KV='{separator = ","}'` |

An env list or table is one variable holding the whole value, so a long one belongs in a mounted config file. `ParsePlan::compile` refuses `format` and `layers` set together, more pinned layers than `max_depth`, and settings keyed by a parser the layer doesn't name.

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

- A name is `format` or `format:instance`, such as `kv:firewall`. Both reach the `kv` constructor, which tells them apart by the name it gets.
- `auto`, `raw` and `reject` are config keywords, so the registry refuses them as formats.
- A name that breaks the rule is `ResolveError::BadName`, an unregistered format `Unknown`, and a parser built under another name than the one asked for `Settings`.
- `format: auto` and identify choose among the formats whose constructor builds with no settings. One that needs settings is never a candidate.

[strmatch.md](strmatch.md) covers the matcher behind every parser's signature, and [../core-pillars/config.md](../core-pillars/config.md) the cascade layers and env spelling.
