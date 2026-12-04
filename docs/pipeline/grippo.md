# grippo

`scalo::grippo` is the whole [grippo](https://docs.rs/grippo) crate, re-exported under the `grippo` feature. An app reaches grippo through its scalo pin, so the two versions always match and the app carries one dependency line.

Each `grippo-<name>` feature turns on grippo's feature of that name and the re-export with it:

| scalo feature | grippo feature | Adds |
| --- | --- | --- |
| `grippo-json-paths` | `json-paths` | `grippo::json::{Paths, Slots, LiteralIndex}`: many field paths read from raw JSON in one pass |
| `grippo-json-keys` | `json-keys` | top-level keys found, stripped and set on raw JSON bytes |
| `grippo-record` | `record` | `grippo::record`: a record read by field path |
| `grippo-expr` | `expr` | `grippo::expr::Program`: a CEL filter lowered to native tests |
| `grippo-time` | `time` | `grippo::time`: timestamp text in Java and strftime formats |
| `grippo-time-tz` | `time-tz` | named time zones for `time` |
| `grippo-convert` | `convert` | field text to an integer, float, boolean or IP address |
| `grippo-uri` | `uri` | URI references split and percent-decoded |
| `grippo-domain` | `domain` | registered domain by the public suffix list |
| `grippo-ua` | `ua` | user agent, OS and device from a rule table |
| `grippo-xml` | `xml` | XML documents to records |
| `grippo-parse-grok` | `parse-grok` | grok patterns |
| `grippo-strmatch-backtracking` | `strmatch-backtracking` | lookaround and backreferences in `strmatch`, on a backtracking engine |
| `grippo-parse-backtracking` | `parse-backtracking` | the same for grok and dissect patterns |
| `grippo-parse-syslog` | `parse-syslog` | the syslog parser and its facility and severity tables |
| `grippo-parse-kv` | `parse-kv` | the key=value parser |
| `grippo-parse-csv` | `parse-csv` | the CSV parser |
| `grippo-framing` | `framing` | `grippo::parse::StreamFramer`: records split from a byte stream (LF, octet-counted, NUL for GELF, JSON values, a streaming JSON array), each cut record held up to a cap |
| `grippo-scrub` | `scrub` | `grippo::scrub::Scrubber`: secret, field and text masking |
| `grippo-scrub-json` | `scrub-json` | `Scrubber::scrub_value` over a JSON value |
| `grippo-decode-text` | `decode-text` | `grippo::charset::Transcoder`: UTF-16 and the WHATWG code pages read to UTF-8, and a stream in one of them decoded before it is split |

```toml
scalo = { version = "2.14", features = ["grippo-json-paths", "grippo-time"] }
```

```rust
use scalo::grippo::json::Paths;
```

`scalo::strmatch` and `scalo::parse` stay where they are, with scalo's own wiring (`from_cascade()`, `PARSERS`). Other scalo features turn on grippo features for their own use, and `scalo::grippo` exposes those too, but only the features above are promised. A grippo feature not listed here is added the same way when an app needs it.
