# Logging

`logger::setup_default()` installs a `tracing-subscriber` once at startup. Every module then uses `tracing::info!` / `error!` / `#[instrument]` with no handle passing. Output is line-delimited JSON or human-readable text, both with RFC 3339 UTC timestamps. With no format set, an OTEL endpoint gives JSON, a CI runner gives text, a terminal gives text, and anything else (containers, pipes) gets JSON. Text is coloured only on a terminal unless `LOG_COLOR`, `NO_COLOR` or `logger.color` says otherwise. See [Format and colour](#format-and-colour).

The subscriber wraps stderr in a `MaskingWriter` that redacts sensitive field
values at the write boundary -- both `password=secret123` and
`"password":"secret123"` come out `[CREDENTIAL_FIELD_REDACTED]`. Masking is on by default, and [masking.md](masking.md) has its rules. Disable
it explicitly if you must. JSON lines are enriched with `service` /
`version` (from `SERVICE_NAME` / `SERVICE_VERSION` or `ServiceApp`) and K8s context
(`pod_name`, `namespace`, `node_name`) from
[`env::runtime_context`](../../crates/scalo/src/sub/env/mod.rs). Those K8s fields are absent on bare
metal. They are set on the line's bytes after its own members, which keep their order and spelling, and so does every value masking leaves alone.

scalo-py prints the same JSON line: tracing's level names, the message in `fields.message`, then `target`, the source, the spans and the fields above. Control chars are escaped as JSON does it (`\n`, `\t`, `\u0001`), and C1 controls and U+2028/U+2029 as `\uXXXX`, so no reader splits a line on them, and other text stays raw UTF-8. Both are tested against [`crates/scalo/tests/fixtures/json_log_line_parity.json`](../../crates/scalo/tests/fixtures/json_log_line_parity.json).

---

## Setup

```rust
use scalo::logger;
logger::setup_default()?;                       // env-driven -- what scalo::init calls

// or explicit
use scalo::logger::{setup, LoggerOptions, LogFormat};
setup(LoggerOptions {
    level: tracing::Level::DEBUG,
    format: LogFormat::Json,
    enable_masking: true,
    ..Default::default()
})?;
```

`setup_default()` reads:

| Var | Effect |
| --- | --- |
| `LOG_LEVEL` | The level, any case. Blank is unset |
| `RUST_LOG` | `EnvFilter` directives layered over the level |
| `LOG_FORMAT` | `json`, `text` or `auto` (default) |
| `LOG_COLOR` | Text-mode colour. Outranks `NO_COLOR` and `logger.color` |
| `NO_COLOR` | Disable ANSI colour, even on a TTY |
| `LOG_THROTTLE_ENABLED` | Global `tracing-throttle` token bucket (default off) |
| `LOG_THROTTLE_BURST` | Burst capacity, at least 1 (default 50, with a warning for a value it can't use) |
| `LOG_THROTTLE_RATE` | Recovery tokens/sec (default 1.0) |
| `LOG_SCRUB_HASH_KEY` | The key `logger.hash_redaction` hashes with |
| `SERVICE_NAME` / `SERVICE_VERSION` | Injected into JSON lines |

Each variable works as follows.

- `LOG_LEVEL` takes `trace`, `debug`, `info`, `warn` or `warning`, `error`, `critical` or `fatal`, any case. An unknown name stops a `CommonArgs` service at start, and `setup_default()` returns `LoggerError::InvalidLevel` for one in `LOG_LEVEL` or `logger.level`. Unset, the level comes from `RUST_LOG`, then `logger.level`, then `info`.
- `RUST_LOG` directives suit per-module filters (`hyper=warn,my_app=debug`). It is read as the level when `LOG_LEVEL` is unset and it names a bare level.
- `LOG_FORMAT` unset, blank, `auto` or unrecognised defers to `logger.format`, then to the derived default.
- `LOG_COLOR` set to `true`, `1` or `yes` (any case) is on, and any other value is off.
- `NO_COLOR` applies when `LOG_COLOR` is unset.
- `LOG_SCRUB_HASH_KEY` is 16 bytes or more. Unset or empty, a random key per process. See [Hashed tokens](masking.md#hashed-tokens).

When config is loaded, `setup_default()` reads `logger.level` and `logger.format` from the cascade, and `setup()` reads `logger.color` and the rest of `LoggerSettings`.

`logger::level_handle()` returns the handle on the running level once either has run, so a config reload or an admin endpoint can change it without a restart. `set` takes the names `LOG_LEVEL` takes and refuses anything else with the level unchanged. The `rdkafka=warn` floor and the `RUST_LOG` directives read at setup stay layered over it.

```rust
if let Some(level) = scalo::logger::level_handle() {
    level.set("debug")?;               // level.current() is now Level::DEBUG
}
```

`logger::setup_with_layers(opts, layers)` is `setup(opts)` with extra `tracing-subscriber` layers. The level, the `rdkafka=warn` floor and `RUST_LOG` filter only the printed output and the span export, so an extra layer sees every event at every level and `level_handle()` never changes it. Throttling and masking stay on the printed output: wrap an extra layer's writer in `MaskingWriter::new` to redact.

```rust
let warnings = event_log_layer.with_filter(LevelFilter::WARN);
scalo::logger::setup_with_layers(LoggerOptions::default(), vec![warnings.boxed()])?;
```

Give each layer its own filter, as above. An unfiltered one makes every `tracing` call in the process build its event. With any extra layer, each call up to the most verbose level a layer wants runs every filter, because a cached callsite verdict drops the next event after an `enabled!` query ([tokio-rs/tracing#2519](https://github.com/tokio-rs/tracing/issues/2519)). `setup(opts)` keeps one level filter on the whole subscriber, which that bug can't reach.

---

## Writer and queue

One writer thread writes every line to stderr. A logging thread formats and masks its line, hands it to a queue and carries on, so a stalled stderr pipe never blocks it. Buffered log writes are on by default: the writer thread writes every line queued since its last write in one go, at most `logger.buffer.max_records` (128) lines or `logger.buffer.max_bytes` (65,536) bytes and never splitting a line. Nothing waits on a timer, so a quiet service writes each line as it comes. When stderr is a pipe, each write is cut at a line end to at most 4,096 bytes, which a pipe takes whole. `logger.buffer.enabled: false` writes each line on its own.

The queue holds `logger.queue_max_lines` (16,384) lines and `logger.queue_max_bytes` (8 MiB). With a fifth of it or less free, TRACE, DEBUG and INFO lines are dropped. WARN and ERROR wait up to 10 ms for room, then drop. A `security` event or one with an `audit` field is always queued. Drops are counted in `log_lines_dropped_total{level}` with `metrics` on, and failed writes in `log_write_errors_total`. The writer thread writes a WARN line with the drops per level at most every 10 seconds, straight to stderr so a full queue can't drop it.

At process exit on Unix the logger has 2 seconds to empty the queue and write the drops since the last report. A log reader that has stalled can lose both. Windows has no such hook. Call `logger::flush()` before exiting there. A process that ends by `abort`, `_exit` or a fatal signal skips that wait, so call `logger::flush()` first there.

## Panics

From `setup` on, a panic is one ERROR line in the log's own format with the target `panic`. It has the message, masked as any line is, the thread, the file and the line, and a backtrace when `RUST_BACKTRACE` or `RUST_LIB_BACKTRACE` asks for one (the second wins). Rust's plain text doesn't show beside it. In text logs a backtrace, or a message with line breaks, takes several lines.

- The line goes to the queue directly, so `RUST_LOG`, the throttle and the extra layers don't see it.
- It waits up to 10 ms for room in a full queue, as any ERROR line does, and is then dropped and counted.
- One that ends the process also waits up to 2 seconds for the queue to empty: any with `panic = "abort"`, one that can't unwind, and one of the main thread on Windows. A panic that can't unwind can be two ERROR lines, and Rust adds one plain line as it aborts.
- A panic while a log line is masked or queued is one plain line on stderr that says where.
- It takes the place of the panic hook set before it, which no longer runs. Set a hook of your own after `setup` and call the one `std::panic::take_hook` returns.

## Long lines

A line longer than `logger.max_line_bytes` (16,000, 0 for no limit) is cut before the scrub reads it, and again after it if the masks made it longer. That bounds what one line costs to scrub. Raising the limit raises that cost. It also fits container runtimes, which split a line past 16 KiB. JSON text, in `message` or any other field, reads `<elided>` when the cut before the scrub would land in it. So does a `value` whose `name` was.

- A JSON line stays whole JSON, and `"truncated":true` ends `fields`. The longest strings in `fields` and `span` are cut first, each at 128 bytes or later. At most 16 strings of a JSON line are cut. Any other that would be is `<elided>`.
- When that isn't enough, `spans` becomes `[]`. Then values become `<elided>`, the largest first and the last logged first on a tie. Then whole fields go, the span's before the event's and the last logged first. The message is the last to go, unless it's JSON text or the digits rule below takes it.
- A text line loses its colour and ends `truncated=true`.
- The scrub reads the text twice, with and without 4,096 characters past the cut. What both agree on is kept, back to the last space. One with no space left is `<elided>`. A private key whose end is past the cut goes from its first line. If the masks make the line too long again, it's cut a second time at any character.
- When a key that says what the object is, such as `type`, `kind` or `method`, was cut, `<elided>` or dropped, the numbers beside it that may be a card's read `<elided>`: 8 or more digits with one space or dash between two at most, or 13 or more with up to 3 characters of spacing. The rest of the text stays, an IPv4 address too. JSON text, or a number, with 6 or more digits goes whole.

---

## Format and colour

These rules match scalo-py's logger.

The format is the first selector that names `json` or `text` (`pretty` and `human` are aliases of `text`):

1. `--log-format` on a [`CommonArgs`](../../crates/scalo/src/sub/cli/args.rs) CLI
2. `LOG_FORMAT`
3. `logger.format` in config

`auto` and blank defer to the next selector. An unrecognised value fails `CommonArgs::to_logger_options` with an invalid-argument error, and defers in `setup_default()`. With nothing concrete set, the format is derived, first match wins:

1. `OTEL_EXPORTER_OTLP_ENDPOINT` set and not blank: JSON
2. A CI runner (`CI`, `GITHUB_ACTIONS`, `GITLAB_CI`, `CIRCLECI` or `TRAVIS` equal to `true`, or `JENKINS_URL` present): text
3. stderr is a terminal: text
4. Anything else: JSON

`LogFormat::Auto` resolves by the same derivation. `setup(opts)` takes `opts.format` as given and reads neither `LOG_FORMAT` nor `logger.format`: an explicit `Json` or `Text` is used as is, and `Auto` goes straight to the derivation.

Colour applies to text output only, and JSON is never coloured. First match wins:

1. `LOG_COLOR`: `true`, `1` or `yes` in any case is on, any other value (empty included) is off
2. `NO_COLOR` present, with any value: off
3. `logger.color` in config: a bool, a number (non-zero is on), or the strings `LOG_COLOR` accepts
4. Whether stderr is a terminal

So text piped to a file or another process has no ANSI escapes unless one of the first three turns colour on.

---

## Flood-control helpers

Per-call-site rate limiting on lock-free atomics in
[`logger/helpers.rs`](../../crates/scalo/src/sub/logger/helpers.rs).

```rust
use std::sync::atomic::{AtomicBool, AtomicU64};
use scalo::logger::{log_state_change, log_sampled, log_debounced};

// 1. Sustained conditions -- log only on the transition
static PRESSURE_HIGH: AtomicBool = AtomicBool::new(false);
if log_state_change(&PRESSURE_HIGH, current > threshold) {
    tracing::warn!(current, threshold, "memory pressure crossed threshold");
}

// 2. Hot-path errors -- log first + every Nth
static SEND_ERRORS: AtomicU64 = AtomicU64::new(0);
if log_sampled(&SEND_ERRORS, 1000) { tracing::error!("kafka send failed"); }

// 3. Tight poll loops -- log at most once per N ms
static LAST_WARN: AtomicU64 = AtomicU64::new(0);
if log_debounced(&LAST_WARN, 5_000) { tracing::warn!("udp recv backlog"); }
```

Pair sampled / debounced calls with a metric counter -- the helper gates
emission, the metric has the count.

When you log text a sender controls, cut it to a short prefix and gate the call with `log_debounced`.

For service-wide dedup of identical events (different sites, same signature), set
`LOG_THROTTLE_ENABLED=1`. The `tracing-throttle` layer dedups by event signature
with a token bucket, and high-cardinality fields (`request_id`, `trace_id`,
`span_id`) are excluded from the signature by default so per-request lines don't
collapse into one.

---

## API surface

The table lists the public items of the logger module, with the detail behind the long ones after it.

<details>
<summary>Logger API table</summary>

| Item | Purpose |
| --- | --- |
| `logger::setup_default()` | Env-driven install, which `scalo::init` calls |
| `logger::setup(opts)` | Explicit install |
| `logger::setup_with_layers(opts, layers)` | `setup` with extra layers. See [Setup](#setup) |
| `LoggerOptions` | The options `setup` takes |
| `LogFormat::{Json, Text, Auto}` | Format. `Auto` resolves on `setup` |
| `logger::flush()` | Wait up to 2 seconds for queued lines to reach stderr |
| `logger::level_handle()` | The handle on the running level, if any |
| `LoggerSettings` | `logger` config key, from `from_cascade()` |
| `ThrottleConfig` | The throttle options |
| `logger::default_sensitive_fields() -> Vec<String>` | Baseline mask list, extend don't replace |
| `logger::is_credential_name(name, parent)` | Whether a field name holds a credential |
| `logger::mask_url_userinfo(text, mask, keep_user)` | Mask every URL password in a string |
| `logger::url_passwords(text)` | Every non-empty URL password masked |
| `logger::mask_sensitive_string(input, patterns)` | Ad-hoc redaction outside the logger |
| `MaskingLayer` / `MaskingWriter<W>` | Detector and the writer wrapper `setup` installs |
| `log_state_change(&AtomicBool, new) -> bool` | Transition gate |
| `log_sampled(&AtomicU64, every_n) -> bool` | Nth-occurrence gate |
| `log_debounced(&AtomicU64, period_ms) -> bool` | Time-window gate |
| `SecurityEvent` / `SecurityOutcome` | Audit-log event types |

</details>

### Setup and settings

- `setup_with_layers` takes extra `Box<dyn Layer<Registry> + Send + Sync>` layers, each seeing every level.
- `LoggerOptions` holds `level`, `format`, `add_source`, `enable_masking`, `sensitive_fields`, `span_events`, `throttle`, `service_name` and `service_version`.
- `logger::flush()` runs by itself at exit on Unix and after a panic that ends the process.
- `logger::level_handle() -> Option<LevelHandle>` gives `set(level)` and `current()` on the running level of the printed output and the span export.
- `LoggerSettings` holds `level`, `format`, `color`, `hash_redaction`, `scrub`, `buffer`, `queue_max_lines`, `queue_max_bytes` and `max_line_bytes` under the `logger` config key, read by `LoggerSettings::from_cascade()`.
- `ThrottleConfig` holds `enabled`, `burst`, `rate`, `max_signatures` and `excluded_fields`.

### Masking and events

- `logger::is_credential_name(name, parent) -> bool` judges by the default list, and `parent` qualifies a bare `key` or `value`.
- `logger::mask_url_userinfo(text, mask, keep_user) -> Cow<str>` masks with `keep_user: false` taking the whole `user:password`. `logger::url_passwords(text) -> Vec<&str>` returns what it masks, in order.
- `logger::mask_sensitive_string(input, patterns) -> String` masks by the text rules in [masking.md](masking.md) and the fields in `patterns`.
- `SecurityEvent` and `SecurityOutcome` are in [`logger/security.rs`](../../crates/scalo/src/sub/logger/security.rs).

---

## Testing

The subscriber installs globally, once per process. Tests needing a fresh logger should not call `setup_default` -- capture a `tracing` `MakeWriter`, or skip logger init (the macros are no-ops with no subscriber). For env-var mutation use `temp-env` -- `std::env::set_var` is `unsafe` in edition 2024 and this crate denies unsafe code (`#![deny(unsafe_code)]`).

---

## Related

- [masking.md](masking.md) -- the masking rules
- [config.md](config.md) -- `SensitiveString` value-level redaction
- [metrics.md](metrics.md) -- the sampled log and metric counter pair
- [tracing.md](tracing.md) -- the spans and `#[instrument]` that feed OTel
- [../auto-wiring.md](../auto-wiring.md) -- the singleton install pattern
- [../feature-flags.md](../feature-flags.md) -- the `logger` feature
- Source: [`crates/scalo/src/sub/logger/mod.rs`](../../crates/scalo/src/sub/logger/mod.rs), [`crates/scalo/src/sub/logger/helpers.rs`](../../crates/scalo/src/sub/logger/helpers.rs), [`crates/scalo/src/sub/logger/masking.rs`](../../crates/scalo/src/sub/logger/masking.rs) and grippo's [`scrub`](https://docs.rs/grippo/latest/grippo/scrub/) module
