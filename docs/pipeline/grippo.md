# grippo

`scalo::grippo` is the whole [grippo](https://docs.rs/grippo) crate, always re-exported. An app reaches grippo through its scalo pin, so the two versions always match and the app carries one dependency line.

Each `grippo-<name>` feature turns on grippo's feature of that name:

| scalo feature | grippo feature | Adds |
| --- | --- | --- |
| `grippo-json` | `json` | `grippo::json`: many field paths read from raw JSON in one pass (`Paths`, `Slots`, `LiteralIndex`), top-level keys found, stripped and set on raw bytes, and the nesting-depth check |
| `grippo-json-compare-number` | `json-compare-number` | `json::Compare::Number`: a literal row compared as a number. Pulls `serde_json` |
| `grippo-record` | `record` | `grippo::record`: a record read by field path. With `parse`, `Fields::write_json` writes parsed fields as one JSON object |
| `grippo-expr` | `expr` | `grippo::expr::Program`: a CEL filter lowered to native tests |
| `grippo-field` | `field` | `grippo::field`: the grok field scanners and their checks, with no parser |
| `grippo-time` | `time` | `grippo::time`: timestamp text in Java and strftime formats |
| `grippo-time-tz` | `time-tz` | named time zones for `time` |
| `grippo-convert` | `convert` | field text to an integer, float, boolean or IP address |
| `grippo-uri` | `uri` | URI references split and percent-decoded |
| `grippo-domain` | `domain` | registered domain by the public suffix list |
| `grippo-ua` | `ua` | user agent, OS and device from a rule table |
| `grippo-xml` | `xml` | XML documents to records |
| `grippo-glob` | `glob` | `grippo::strmatch::{GlobMatcher, GlobBuilder}`: shell globs |
| `grippo-grok` | `grok` | grok patterns |
| `grippo-backtracking` | `backtracking` | lookaround and backreferences in `strmatch` and grok, on a backtracking engine |
| `grippo-format-syslog` | `format-syslog` | the syslog parser and its facility and severity tables |
| `grippo-format-kv` | `format-kv` | the key=value parser |
| `grippo-format-csv` | `format-csv` | the CSV parser |
| `grippo-format-w3c` | `format-w3c` | the W3C extended log parser |
| `grippo-format-dissect` | `format-dissect` | the dissect parser |
| `grippo-format-prometheus` | `format-prometheus` | the Prometheus text exposition parser |
| `grippo-format-http` | `format-http` | the HTTP request and response parser |
| `grippo-windows` | `windows` | a Windows command line split into arguments as the C runtime and PowerShell read it |
| `grippo-decode-text` | `decode-text` | `grippo::decode` and `grippo::charset::Transcoder`: UTF-16 and the WHATWG code pages read to UTF-8, and a stream in one of them decoded before it is split |
| `grippo-framing` | `framing` | `grippo::framing`: records split from a byte stream (LF, octet-counted, NUL for GELF, JSON values, a streaming JSON array), each cut record held up to a cap |
| `grippo-tokio` | `tokio` | `grippo::framing::tokio`: a tokio-util codec and async forms of the framing I/O helpers |
| `grippo-scrub` | `scrub` | `grippo::scrub::Scrubber`: secret, field and text masking |
| `grippo-scrub-json` | `scrub-json` | `Scrubber::scrub_value_with` over a JSON value |

```toml
scalo = { version = "2.14", features = ["grippo-json", "grippo-time"] }
```

```rust
use scalo::grippo::json::Paths;
```

`scalo::strmatch` and `scalo::parse` stay where they are, with scalo's own wiring (`from_cascade()`, `PARSERS`). Other scalo features turn on grippo features for their own use, and `scalo::grippo` exposes those too, but only the features above are promised. A grippo feature not listed here is added the same way when an app needs it.
