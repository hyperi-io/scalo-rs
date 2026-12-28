# grippo

`scalo::grippo` is the whole [grippo](https://docs.rs/grippo) crate, always re-exported. An app reaches grippo through its scalo pin, so the two versions always match and the app carries one dependency line.

Each `grippo-<name>` feature turns on grippo's feature of that name, and the table has the detail of the longer ones after it.

<details>
<summary>grippo features and what each adds</summary>

| scalo feature | grippo feature | Adds |
| --- | --- | --- |
| `grippo-json` | `json` | `grippo::json`, field paths read in one pass |
| `grippo-json-compare-number` | `json-compare-number` | `json::Compare::Number`, a literal compared as a number |
| `grippo-record` | `record` | `grippo::record`, a record read by field path |
| `grippo-expr` | `expr` | `grippo::expr::Program`, a CEL filter |
| `grippo-field` | `field` | `grippo::field`, the grok field scanners and their checks |
| `grippo-time` | `time` | `grippo::time`, timestamp text in Java and strftime formats |
| `grippo-time-tz` | `time-tz` | named time zones for `time` |
| `grippo-convert` | `convert` | field text to an integer, float, boolean or IP address |
| `grippo-uri` | `uri` | URI references split and percent-decoded |
| `grippo-domain` | `domain` | registered domain by the public suffix list |
| `grippo-ua` | `ua` | user agent, OS and device from a rule table |
| `grippo-xml` | `xml` | XML documents to records |
| `grippo-glob` | `glob` | `grippo::strmatch::{GlobMatcher, GlobBuilder}`: shell globs |
| `grippo-grok` | `grok` | grok patterns |
| `grippo-html` | `html` | `grippo::html::strip_html`, the text of an HTML fragment |
| `grippo-regex` | `regex` | `grippo::regex`, the `regex` crate's API over `strmatch` |
| `grippo-backtracking` | `backtracking` | lookaround and backreferences, on a backtracking engine |
| `grippo-format-syslog` | `format-syslog` | the syslog parser and its facility and severity tables |
| `grippo-format-kv` | `format-kv` | the key=value parser |
| `grippo-format-csv` | `format-csv` | the CSV parser |
| `grippo-format-w3c` | `format-w3c` | the W3C extended log parser |
| `grippo-format-dissect` | `format-dissect` | the dissect parser |
| `grippo-format-prometheus` | `format-prometheus` | the Prometheus text exposition parser |
| `grippo-format-http` | `format-http` | the HTTP request and response parser |
| `grippo-format-cef` | `format-cef` | the CEF parser |
| `grippo-format-xml` | `format-xml` | the XML parser |
| `grippo-format-leef` | `format-leef` | the LEEF parser |
| `grippo-format-ndjson` | `format-ndjson` | the NDJSON parser |
| `grippo-format-gelf` | `format-gelf` | the GELF parser, built on the NDJSON one |
| `grippo-format-msgpack` | `format-msgpack` | the MessagePack parser |
| `grippo-format-otlp` | `format-otlp` | the OTLP parser, built on the protobuf one |
| `grippo-windows` | `windows` | a Windows command line split into arguments |
| `grippo-decode-text` | `decode-text` | `grippo::decode` and `grippo::charset::Transcoder` |
| `grippo-decode-gzip` | `decode-gzip` | a decoding hop that inflates gzip |
| `grippo-decode-zlib` | `decode-zlib` | a decoding hop that inflates zlib |
| `grippo-framing` | `framing` | `grippo::framing`, records split from a byte stream |
| `grippo-tokio` | `tokio` | `grippo::framing::tokio`, a tokio-util codec |
| `grippo-scrub` | `scrub` | `grippo::scrub::Scrubber`: secret, field and text masking |
| `grippo-scrub-json` | `scrub-json` | `Scrubber::scrub_value_with` over a JSON value |

</details>

`grippo::json` reads many field paths from raw JSON in one pass (`Paths`, `Slots`, `LiteralIndex`), finds, strips and sets top-level keys on raw bytes, and has the nesting-depth check. `json::Compare::Number` compares a literal row as a number, and pulls `serde_json`. With `parse`, `Fields::write_json` in `grippo::record` writes parsed fields as one JSON object. `grippo::field` has the grok field scanners and their checks, with no parser. `grippo::expr::Program` is a CEL filter lowered to native tests.

`backtracking` adds lookaround and backreferences to `strmatch` and grok. `windows` splits a Windows command line into arguments as the C runtime and PowerShell read it. `decode-text` reads UTF-16 and the WHATWG code pages to UTF-8, and decodes a stream in one of them before it is split.

`grippo::framing` splits records from a byte stream (LF, octet-counted, NUL for GELF, JSON values, a streaming JSON array), each cut record held up to a cap. `grippo::framing::tokio` is a tokio-util codec and async forms of the framing I/O helpers.

```toml
scalo = { version = "2.14", features = ["grippo-json", "grippo-time"] }
```

```rust
use scalo::grippo::json::Paths;
```

`scalo::strmatch` and `scalo::parse` stay where they are, with scalo's own wiring (`from_cascade()`, `PARSERS`). Other scalo features turn on grippo features for their own use, and `scalo::grippo` exposes those too, but only the features above are promised. A grippo feature not listed here is added the same way when an app needs it.
