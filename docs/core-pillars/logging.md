# Logging

`logger::setup_default()` installs a `tracing-subscriber` once at startup. Every module then uses `tracing::info!` / `error!` / `#[instrument]` with no handle passing. Output is line-delimited JSON or human-readable text, both with RFC 3339 UTC timestamps. With no format set, an OTEL endpoint gives JSON, a CI runner gives text, a terminal gives text, and anything else (containers, pipes) gets JSON. Text is coloured only on a terminal unless `LOG_COLOR`, `NO_COLOR` or `logger.color` says otherwise. See [Format and colour](#format-and-colour).

The subscriber wraps stderr in a `MaskingWriter` that redacts sensitive field
values at the write boundary -- both `password=secret123` and
`"password":"secret123"` come out `[CREDENTIAL_FIELD_REDACTED]`. Masking is on by default. Disable
it explicitly if you must. JSON lines are enriched with `service` /
`version` (from `SERVICE_NAME` / `SERVICE_VERSION` or `ServiceApp`) and K8s context
(`pod_name`, `namespace`, `node_name`) from
[`env::runtime_context`](../../src/env.rs). Those K8s fields are absent on bare
metal. They are set on the line's bytes after its own members, which keep their order and spelling, and so does every value masking leaves alone.

scalo-py prints the same JSON line: tracing's level names, the message in `fields.message`, then `target`, the source, the spans and the fields above. Control chars, C1 controls and U+2028/U+2029 are written as `\uXXXX` escapes, so no reader splits a line on them, and other text stays raw UTF-8. Both are tested against [`tests/fixtures/json_log_line_parity.json`](../../tests/fixtures/json_log_line_parity.json).

One writer thread writes every line to stderr. A logging thread formats and masks its line, hands it to a queue and carries on, so a stalled stderr pipe never blocks it. Buffered log writes are on by default: the writer thread writes every line queued since its last write in one go, at most `logger.buffer.max_records` (128) lines or `logger.buffer.max_bytes` (65,536) bytes and never splitting a line. Nothing waits on a timer, so a quiet service writes each line as it comes. When stderr is a pipe, each write is cut at a line end to at most 4,096 bytes, which a pipe takes whole. `logger.buffer.enabled: false` writes each line on its own.

The queue holds `logger.queue_max_lines` (16,384) lines and `logger.queue_max_bytes` (8 MiB). With a fifth of it or less free, TRACE, DEBUG and INFO lines are dropped. WARN and ERROR wait up to 10 ms for room, then drop. A `security` event or one with an `audit` field is always queued. Drops are counted in `log_lines_dropped_total{level}` with `metrics` on, and failed writes in `log_write_errors_total`. The writer thread writes a WARN line with the drops per level at most every 10 seconds, straight to stderr so a full queue can't drop it.

A line longer than `logger.max_line_bytes` (16,000, 0 for no limit) is cut, because container runtimes split a line past 16 KiB. A JSON line keeps its framing: the end of `fields.message` goes and `"truncated":true` follows it. A text line loses its colour and ends `truncated=true`.

At process exit the logger waits up to 2 seconds for the queue to empty, then writes the drops since the last report. Before a panic message it waits the same 2 seconds. A process that ends by `abort`, `_exit` or a fatal signal skips that wait, so call `logger::flush()` first there.

---

## Setup

```rust
use scalo::logger;
logger::setup_default()?;                       // env-driven -- what ServiceApp calls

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
| `LOG_LEVEL` | The level: `trace`, `debug`, `info`, `warn` or `warning`, `error`, `critical` or `fatal`, any case. Blank is unset. A `CommonArgs` service rejects an unknown name at start, and `setup_default()` reads it as `info` |
| `RUST_LOG` | `EnvFilter` directives layered over the level, for per-module filters (`hyper=warn,my_app=debug`). Read as the level when `LOG_LEVEL` is unset and it names a bare level |
| `LOG_FORMAT` | `json` / `text` / `auto` (default). Unset, blank, `auto` or unrecognised defers to `logger.format`, then to the derived default |
| `LOG_COLOR` | Text-mode colour: `true` / `1` / `yes` (any case) is on, any other value off. Outranks `NO_COLOR` and `logger.color` |
| `NO_COLOR` | Disable ANSI colour, even on a TTY, when `LOG_COLOR` is unset |
| `LOG_THROTTLE_ENABLED` | Global `tracing-throttle` token bucket (default off) |
| `LOG_THROTTLE_BURST` | Burst capacity (default 50) |
| `LOG_THROTTLE_RATE` | Recovery tokens/sec (default 1.0) |
| `LOG_SCRUB_HASH_KEY` | The key `logger.hash_redaction` hashes with, 16 bytes or more. Unset or empty, a random key per process. See [Hashed tokens](#hashed-tokens) |
| `SERVICE_NAME` / `SERVICE_VERSION` | Injected into JSON lines |

When config is loaded, `setup_default()` reads `logger.format` and `setup()` reads `logger.color` from the cascade.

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

## Format and colour

These rules match scalo-py's logger.

The format is the first selector that names `json` or `text` (`pretty` and `human` are aliases of `text`):

1. `--log-format` on a [`CommonArgs`](../../src/cli/args.rs) CLI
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

## Sensitive-field masking

Applied at the write boundary, so it is the catch-all regardless of how a value reaches a log line. One rule decides whether a name holds a credential, `logger::is_credential_name`, grippo's `scrub::field` rule: a name does when its last words spell one of the `default_sensitive_fields()`, case-insensitively. The name is read word by word, so separators and camelCase do not hide a field: `db_password`, `x-api-key`, `api.key` and `secretAccessKey` all match. A term of six letters or more also ends a last word part-way, as in `PGPASSWORD`. A term earlier in the name does not count, so `token_count`, `tokenizer`, `mapping`, `author`, `bypass` and `session_count` stay in clear. Letters in any script count, case-folded, and a lookalike letter reads as the one it imitates, so `ПАРОЛЬ` matches `пароль` and `pаssword`, with a Cyrillic `а`, matches `password`. A field with no letter or digit can match no name: `setup` refuses it with `LoggerError::SensitiveField`, and `MaskingLayer` and `mask_sensitive_string` skip it with one warning.

The default list covers passwords, tokens, API keys, secrets, keys a qualifying word makes a credential (`signing_key`, `tls_key`, `ssh_key` and the rest, where `routing_key` is not one), auth and session values, certificates, connection strings, and personal data (`ssn`, `tfn`, `medicare`, `credit_card`, `card_number`, `cvv`, `pin`, `email`, `phone`). scalo-py's logger uses the same list and the same rule, and both are checked against one corpus, `tests/fixtures/credential_masking_parity.json`.

JSON mode walks the object tree, and a key naming a credential masks its whole value at any depth. A bare `key` or `value` is judged with its parent's name, so `"tls": {"key": ...}` and `"accepted_headers": [{"values": [...]}]` mask while `"partitioner": {"key": ...}` does not. Inside an array, a two-item array whose first item names a credential, the form a header list takes, masks its second item. A two-item array directly under a key is a list. Every string, the message included, is then masked by gitleaks' secret rules and as text, as below.

Extend rather than replace:

```rust
let mut fields = logger::default_sensitive_fields();
fields.push("employee_ref".into());
setup(LoggerOptions { sensitive_fields: fields, ..Default::default() })?;
```

For a value with no recognisable name or shape, use `SensitiveString` from
[config](config.md) -- it serialises as `***REDACTED***` regardless of caller.

---

## Masking text

Text-mode lines, and every string in a JSON line, are masked for:

- the password in `scheme://user:password@host`, up to the last `@` a host follows, so one holding `@`, `/`, `?` or `#` goes whole. Nothing tells such a password from an `@` later in the path or query, so `https://u:p@host/x?to=ops@example.com` is masked through to `example.com`. `logger::mask_url_userinfo(text, mask, keep_user)` applies the same rule to any string, and `logger::url_passwords(text)` returns every non-empty password it masks, in order, read by the same scanner.
- the token after the word `bearer`.
- signed URL parameters. See [Signed URL parameters](#signed-url-parameters).
- the scheme and credentials after an authorization key, or after any credential key whose value opens with an authentication scheme. See [Authorization and schemes](#authorization-and-schemes).
- the value after `key: value` and `key=value` whose key names a credential. A quoted value runs to its closing quote, past escaped quotes. One that no unescaped quote closes, such as `"abc\"`, runs to its next quote instead, so honouring escapes never masks less than ignoring them. One with no closing quote at all is masked to the end of its line, or, for a double-quoted value after `:`, which may cross lines, to the end of the text short of a line break that ends it. A `Name(...)` value such as `Some("...")` goes whole: the name is letters, digits and `_`, parentheses nest, and a quoted string inside may hold `)`, span lines, and close at its next quote when no unescaped one follows. One that does not close within 4096 bytes is masked to the end of the text, short of a line break that ends it. An unquoted value runs on across digit groups, so `TFN: 123 456 782` goes whole. For `key::value` and Rust paths, see [Double-colon keys](#double-colon-keys).

All of it writes `[CREDENTIAL_FIELD_REDACTED]` in place. A coloured text line holding a credential is written without its colour, since its escapes split `name=value` apart.

| Input | Output |
| --- | --- |
| `password=secret123` | `password=[CREDENTIAL_FIELD_REDACTED]` |
| `{"clientSecret": "secret123"}` | `{"clientSecret": "[CREDENTIAL_FIELD_REDACTED]"}` |
| `x-api-key: secret123` | `x-api-key: [CREDENTIAL_FIELD_REDACTED]` |
| `Authorization: SSWS secret123` | `Authorization: [CREDENTIAL_FIELD_REDACTED]` |
| `postgres://svc:p@ss/w@db/app` | `postgres://svc:[CREDENTIAL_FIELD_REDACTED]@db/app` |
| `token_count=5` | unchanged |
| `partition_key=order_id` | unchanged |

Beyond URL passwords and bearer tokens, masking reads names, not values. grippo's bundled secret rules (gitleaks' set and grippo's own) also run over every string, and a secret one finds becomes that rule's token, such as `[AWS_ACCESS_TOKEN_REDACTED]`. Personal data is masked by value, as scalo-py's logger does: an email address becomes `[EMAIL_REDACTED]`, and cards, IBANs and phones under `logger-phone` (it needs `protoc`) take their own tokens. A percent-encoded address (`sentinel.user%40example.com` in a URL) or an opaque provider user id such as Okta's `00u1sentinel2abc3` is not read as one, and stays unless the name carrying it holds a field.

---

## Hashed tokens

With `logger.hash_redaction: true` a secret or personal value becomes `[<RULE>_<32 hex>]`, the first 16 bytes of HMAC-SHA384 over it, so one address logs as one `[EMAIL_...]` token a search can follow. The key is `LOG_SCRUB_HASH_KEY` (16 bytes or more, else `setup` fails with `LoggerError::HashKey`), or a random key per process when unset. Share the key with scalo-py and both hash alike. A value masked for its field name keeps `[CREDENTIAL_FIELD_REDACTED]`.

---

`logger.scrub` adds to what masking checks. Every option is off or empty by default, and one that names nothing fails `setup` with `LoggerError::Scrub`.

| Key | Does |
| --- | --- |
| `pii.regions` | Masks national ids for these regions. `au` masks the ABN, ACN, Medicare and TFN, each confirmed by its check digit and a keyword before it, as in `TFN 123 456 782` |
| `secrets.config_file` | A gitleaks-format TOML whose rules run beside the bundled ones |
| `allow` | Allowlists in gitleaks' shape (`regexes`, `stopwords`, `regexTarget`, `condition`) that spare a find of any check |
| `allow_rules` | The same, each with `rules` naming the rule ids it spares |
| `allow_marker` | `honour` lets a `gitleaks:allow` in a line spare it from the secret rules. `ignore` by default, since whoever writes part of a line can write the marker |
| `observe_rules` | Rule ids whose finds are counted and left in place |
| `except_fields` | JSON field paths left in clear, exact or everything below a `.*`, such as `fields.request_digest` |
| `log_fp` | Log values left alone by default to check like any other, such as `epoch_ms`, or `all` |
| `skip_log_fp` | Log values to leave alone, such as `digit_columns`, the one checked by default |

The keys and their shapes are scalo-py's, so one `logger.scrub` block serves both.

With `metrics` on, each masked value adds to `log_redactions_total`, labelled by the rule that found it.

```yaml
logger:
  scrub:
    pii:
      regions: [au]
    except_fields: [fields.request_digest]
```

## Authorization and schemes

After a key holding `authorization`, such as `Proxy-Authorization` or `HTTP_AUTHORIZATION`, an unquoted value is the scheme and the credentials after it, masked together. The credentials are comma-separated items, so a `Digest username="u", response="r"` list goes whole. An item runs to white space, `,`, `}` or `"`, takes a quoted string after `=` whole, and never crosses a line, so `Authorization: Basic abc status=401` keeps `status=401`. After `=` an item ends at `&`, which separates form fields there, so `Authorization: SharedAccessSignature sr=x&sig=y` masks whole while `authorization=Basic abc&page=2` keeps `&page=2`. A key such as `authorization_url` loses its next item too.

After any other credential key, a value whose first word is an authentication scheme is read the same way, so `x-api-key: Token abc` and `header_value=Basic abc` mask whole. The schemes are the IANA registry's (`Basic`, `Bearer`, `Concealed`, `Digest`, `DPoP`, `GNAP`, `HOBA`, `Mutual`, `Negotiate`, `OAuth`, `PrivateToken`, `SCRAM-SHA-1`, `SCRAM-SHA-256`, `vapid`) and `ApiKey`, `AWS4-HMAC-SHA256`, `NTLM`, `SharedAccessSignature`, `SharedKey`, `SharedKeyLite`, `Splunk`, `SSWS` and `Token`, in any case. Any other first word keeps the word after it, so `password: abc later` keeps `later`, while `auth=basic user=bob` loses `user=bob`.

---

## Double-colon keys

A key may be joined to its value by `::`, so `password::abc` becomes `password::[CREDENTIAL_FIELD_REDACTED]`. A key after `::` ends a path, such as the log target `app::auth:`, and is never read as a key. In text, a path whose first segment names a credential loses the rest: `aws_sdk_secretsmanager::client` becomes `aws_sdk_secretsmanager::[CREDENTIAL_FIELD_REDACTED]`. A JSON line's root `target` is never masked, since it is the module path tracing writes and holds no user data.

A Hiera-style key such as `profile::db::password: x` is left in clear, while scalo-py masks it, because in text it reads exactly like a log target and scalo-rs cannot tell the two apart.

---

## Signed URL parameters

The value of `sig`, `X-Amz-Signature`, `X-Amz-Security-Token` and `X-Goog-Signature`, named in any case right after `?` or `&` and followed by `=`, is masked up to the next `&`, white space, quote or the end of the text. So an Azure SAS URL keeps everything but its `sig=`, and S3 and GCS presigned URLs lose their signatures. A name that only holds `sig`, such as `signal=`, `design=` or `?signature_type=`, is left alone.

---

## Flood-control helpers

Per-call-site rate limiting on lock-free atomics in
[`logger/helpers.rs`](../../src/logger/helpers.rs).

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

For service-wide dedup of identical events (different sites, same signature), set
`LOG_THROTTLE_ENABLED=1`. The `tracing-throttle` layer dedups by event signature
with a token bucket, and high-cardinality fields (`request_id`, `trace_id`,
`span_id`) are excluded from the signature by default so per-request lines don't
collapse into one.

---

## API surface

| Item | Purpose |
| --- | --- |
| `logger::setup_default()` | Env-driven install -- `ServiceApp` calls this |
| `logger::setup(opts)` | Explicit install |
| `logger::setup_with_layers(opts, layers)` | `setup` with extra `Box<dyn Layer<Registry> + Send + Sync>` layers, each seeing every level. See [Setup](#setup) |
| `LoggerOptions` | `level`, `format`, `add_source`, `enable_masking`, `sensitive_fields`, `span_events`, `throttle`, `service_name`, `service_version` |
| `LogFormat::{Json, Text, Auto}` | Format. `Auto` resolves on `setup` |
| `logger::flush()` | Wait up to 1 second for queued lines to reach stderr. Runs at exit and on panic by itself |
| `logger::level_handle() -> Option<LevelHandle>` | `set(level)` and `current()` on the running level of the printed output and the span export |
| `LoggerSettings` | `level`, `format`, `color` under the `logger` config key, read by `LoggerSettings::from_cascade()` |
| `ThrottleConfig` | `enabled`, `burst`, `rate`, `max_signatures`, `excluded_fields` |
| `logger::default_sensitive_fields() -> Vec<String>` | Baseline mask list -- extend, don't replace |
| `logger::is_credential_name(name, parent) -> bool` | Whether a field name holds a credential, by the default list. `parent` qualifies a bare `key` or `value` |
| `logger::mask_url_userinfo(text, mask, keep_user) -> Cow<str>` | Mask every URL password in a string. `keep_user: false` masks the whole `user:password` |
| `logger::url_passwords(text) -> Vec<&str>` | Every non-empty URL password `mask_url_userinfo` masks, in order |
| `logger::mask_sensitive_string(input, patterns) -> String` | Ad-hoc redaction outside the logger, by the text rules above and the fields in `patterns` |
| `MaskingLayer` / `MaskingWriter<W>` | Detector + the writer wrapper `setup` installs |
| `log_state_change(&AtomicBool, new) -> bool` | Transition gate |
| `log_sampled(&AtomicU64, every_n) -> bool` | Nth-occurrence gate |
| `log_debounced(&AtomicU64, period_ms) -> bool` | Time-window gate |
| `SecurityEvent` / `SecurityOutcome` | Audit-log event types in [`logger/security.rs`](../../src/logger/security.rs) |

---

## Testing

The subscriber installs globally, once per process. Tests needing a fresh logger
should not call `setup_default` -- capture a `tracing` `MakeWriter`, or skip
logger init (the macros are no-ops with no subscriber). For env-var mutation use
`temp-env` -- `std::env::set_var` is `unsafe` in edition 2024 and this crate
denies unsafe code (`#![deny(unsafe_code)]`).

---

## Related

- [config.md](config.md) -- `SensitiveString` for value-level redaction
- [metrics.md](metrics.md) -- sampled log + metric counter is the standard pair
- [tracing.md](tracing.md) -- spans and `#[instrument]` feed OTel
- [../auto-wiring.md](../auto-wiring.md) -- singleton install pattern
- [../feature-flags.md](../feature-flags.md) -- `logger`
- Source: [`src/logger/mod.rs`](../../src/logger/mod.rs), [`src/logger/helpers.rs`](../../src/logger/helpers.rs), [`src/logger/masking.rs`](../../src/logger/masking.rs), grippo's [`scrub`](https://docs.rs/grippo/latest/grippo/scrub/) module
