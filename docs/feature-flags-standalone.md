# Standalone features

The features that stand on their own, outside the tiers and the families. The tiers and defaults are in [feature-flags.md](feature-flags.md) and the families are in [feature-flags-families.md](feature-flags-families.md).

## Config and compression

Most apps never name `yaml`, because `config` pulls it.

- `yaml` -- `scalo::yaml`: parse and emit YAML with scalo's rules, budgets, located errors and unknown-key reports -- pulls `serde-saphyr` (safe Rust, no libyaml), `serde_ignored` and `serde_json`. On with `config`, `directory-config` and `deployment`. See [core-pillars/config.md](core-pillars/config.md#yaml-parsing-rules).
- `compression` -- The zstd, LZ4 and gzip engines behind `scalo::compression` (`Compressor`, `CompressorPool`, `Encoder`, `Decoder`) and tonic's gzip and zstd -- pulls `zstd`, `lz4_flex` and `flate2`. The config types are compiled without it. `spool`, `tiered-sink`, `io` and `transport-http` pull it. `transport-grpc` and `transport-otlp` turn on tonic's gzip alone, `transport-otlp` adds `flate2` and `geoip-download` takes `flate2`. None of them compiles LZ4 or zstd. gRPC zstd needs `compression`. See [compression.md](compression.md).
- `compression-snappy` -- Above + the snappy engine (`snap`), which the tiered sink's `snappy` codec needs. Kafka's snappy is librdkafka's and needs neither.

## Matching and parsing

These features build on grippo. `parse` and `parse-stock` follow `strmatch`.

- `strmatch` -- `scalo::strmatch`, grippo's matcher for regex patterns, re-exported: each pattern runs on the cheapest correct engine (byte op, `memmem`, `aho-corasick`, then the regex engine). Pulls `grippo` with its `strmatch` feature, which brings `regex-syntax`, `regex-automata`, `aho-corasick` and `memchr`. Its fall-through WARN needs `logger`, which turns on grippo's `tracing`. Its counter needs `metrics`. See [pipeline/strmatch.md](pipeline/strmatch.md).
- `parse` -- Above + `scalo::parse`, grippo's layered parse driver re-exported, with `from_cascade()` for the `parse` key and `PARSERS`, a registry of parser constructors that `ParsePlan::compile` resolves names through. Pulls grippo's `parse` feature and `serde_json`. No stock format parser comes with it: `parse-stock` adds them. `config-schema` turns on grippo's `schemars`, which builds grippo's parse config types whenever `strmatch` is on. See [pipeline/parse.md](pipeline/parse.md).
- `parse-stock` -- Above + grippo's `formats-common` parsers (cef, cri, gelf, kv, leef, ndjson, syslog, syslog_nopri, xml), which `parse::register_stock()` puts in `PARSERS`. All but cef, cri, gelf and leef build from settings.
- `rules` -- Ordered first-match rules that set target fields: native tests or [CEL](https://github.com/cel-expr/cel-spec/blob/master/doc/langdef.md) Fast conditions, literal / copy / lookup values, a per-call clamp, hit counters. Pulls `expression` (CEL) and `strmatch` (the `regex` test). It reads JSON bytes through grippo's `json` scan with the `parse_guard` depth check. The numeric `equals` comes from grippo's `json-compare-number`. With `config-reload` it adds the reload helper. See [pipeline/rules.md](pipeline/rules.md).
- `logger-phone` -- `logger` + phone numbers masked by value in log lines, through grippo's `scrub-phone`. Its `rlibphonenumber` crate needs `protoc` at build time. So it is not in `logger` or `full`.
- `grippo-<name>` -- grippo's feature of that name, on `scalo::grippo` (the whole grippo crate, always re-exported so an app reaches grippo through its scalo pin): `json`, `json-compare-number`, `record`, `expr`, `field`, `time`, `time-tz`, `convert`, `uri`, `domain`, `ua`, `xml`, `glob`, `grok`, `html`, `framing`, `backtracking`, `format-syslog`, `format-kv`, `format-csv`, `format-w3c`, `format-dissect`, `format-prometheus`, `format-http`, `format-cef`, `format-xml`, `format-leef`, `format-ndjson`, `format-gelf`, `format-msgpack`, `format-otlp`, `decode-text`, `decode-gzip`, `decode-zlib`, `tokio`, `windows`, `scrub`, `scrub-json`. The modules each adds are in [pipeline/grippo.md](pipeline/grippo.md).

## Network and credentials

`geoip-download` and `auth` each pull `http`, which pulls `tls`.

- `geoip-download` -- MMDB database provisioning -- pulls `http` (the shared `HttpClient`), `flate2` and `tar` for the provider archive formats, `jiff` for the month in a DB-IP file name and reqwest's `query` feature. Files onto disk only, reading them is `geoip`. Each download is capped by `auto_download.max_database_bytes` and read as an MMDB before it replaces the local copy. See [api/geoip-download.md](api/geoip-download.md).
- `geoip` -- Lookups over an MMDB database with a bounded cache of recent answers -- pulls `maxminddb`, `memmap2`, `lru` and `parking_lot`. Needs no network, so it does not pull `http`. See [api/geoip.md](api/geoip.md).
- `auth` -- Credential acquisition and placement. It pulls `http` (an exchange is an `HttpClient` call, a placement its signing hook), `arc-swap` for the held credential and reqwest's `form` and `query` encoders. No signing scheme and no crypto dependency. See [api/auth.md](api/auth.md).
- `tls` -- `scalo::tls`. Client TLS is `ClientTls`, built by `build_client_tls`, with a profile, a `native`, `platform` or `bundle` trust choice, CA files, a mutual-TLS identity and key pins. Server TLS is `ServerTls`, whose certificate reloads from a file or secret, with a handshake helper for any listener. Both read the profiles in [tls-profiles.md](tls-profiles.md). The config sections are in `scalo::tls_config`, which `http-server` and `transport-kafka-config` build without rustls. Built with an explicit aws-lc-rs provider -- pulls `rustls` (aws-lc-rs provider only), `rustls-native-certs`, `rustls-platform-verifier`, `rustls-pki-types`, `tokio-rustls`, `x509-parser`, `arc-swap` and `tokio`. A `*_secret` source needs `secrets` too. With `http-server` it adds `TlsListener` and TLS on `HttpServer`. See [api/tls.md](api/tls.md). Installs no process default. `install_default_provider()` is for an app's `main`, see [runtime/service-runtime.md](runtime/service-runtime.md#tls-servers-install-the-rustls-crypto-provider-in-main).

## Paths and file output

- `runtime` -- `scalo::runtime::RuntimePaths`: the config, secrets, data, temp, logs, cache and run directories for a container or bare metal. Pulls `dirs`. See [runtime/runtime-context.md](runtime/runtime-context.md#xdg--container-aware-paths).
- `output-file` -- `scalo::output::FileOutput`: NDJSON events written to a local file, for testing and bare-metal runs where Kafka isn't available. Pulls `io`, `serde_json` and `tracing`.
