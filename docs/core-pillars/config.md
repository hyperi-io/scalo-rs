# Config

Call `config::setup` once at startup, and every module then reads one typed view of
the whole cascade through the same API. A `ServiceApp` doesn't call it:
`run_app` sets the cascade up from `env_prefix()` and the file `--config`
names, else the one `{PREFIX}_CONFIG` names, before `load_config`, for every
command but `version` and `tls`. `load_config` is given that file's path.

The cascade is **7 layers** -- one typed view assembled from CLI args, env vars,
`.env`, the YAML files, and hard-coded defaults.

---

## Cascade order (highest priority first)

The table lists the layers, highest priority first.

| # | Source | Notes |
| --- | --- | --- |
| 1 | CLI args | `Config::merge_cli(args)` after `Config::new` |
| 2 | Environment variables | `ConfigOptions::env_prefix`, `__` nests |
| 3 | `.env` file | Loaded into env vars, same precedence as layer 2 |
| - | Managed policy | Opt-in, see [managed-config.md](managed-config.md) |
| 4 | `settings.{env}.yaml` | `{env}` is the app environment name |
| 5 | `settings.yaml` | Team defaults, committed |
| 6 | `defaults.yaml` | Fallback baseline |
| 7 | Hard-coded defaults | `log_level=info`, `log_format=auto` |

Each layer works as follows.

- Environment variables take the prefix from `ConfigOptions::env_prefix` and a double underscore for nesting (`MY_APP__KAFKA__BROKERS`). An empty prefix reads no env var and logs a warning, so `PATH`, `HOME` and the rest never reach config. A value is parsed: `8080` is a number, `true` a bool, `[a, b]` a list. A field that refuses the parsed value gets the text as set, trimmed, so `0123` reaches a `String` field as `0123` and a `u16` as 123. Every value loses its surrounding whitespace, and one in double quotes is read as a JSON string, its quotes and escapes removed. A secret that must keep either belongs in a file or a secret reference, not a bare env var.
  - An env var set to the empty string is skipped, so the layers beneath it decide the key. `ConfigOptions::env_empty_as_set` lists the full var names (`MY_APP__KAFKA__PASSWORD`) whose empty value sets the key to `""`, and `env_empty_as_unset: false` does that for every var, as scalo-py's `get_config` options of the same names do. The flat lookups (`flat_env_string` and the rest) read the global cascade's two options. A caller with no `setup` passes the options to `load_typed_with` or `flat_env::load_config_with`.
- The `.env` file is `./.env`, plus `~/.env` beneath it with `load_home_dotenv`, loaded by `dotenvy` into env vars. Parent directories are not searched. It isn't read at all when a file is named: `--config`, or a path given to `load_typed` or `flat_env::load_config`.
- The managed policy is Group Policy on Windows and MDM managed preferences on macOS. It applies when `ConfigOptions::managed` or `load_typed_managed` names the store.
- `{env}` in `settings.{env}.yaml` comes from `APP_ENV`, `ENVIRONMENT` or `ENV`, else the `app_env` key the other layers give, else `ConfigOptions::app_env` (default `development`).

Each YAML layer reads every location below that holds the file and merges them in this order, so a later location overrides an earlier one. Within one location `.yaml` beats `.yml`.

```text
./<name>.yaml                         ./<name>.yml
./config/<name>.yaml                  ./config/<name>.yml
/config/<name>.yaml                   /config/<name>.yml
~/.config/<app_name>/<name>.yaml      ~/.config/<app_name>/<name>.yml
<config_paths dir>/<name>.yaml        <config_paths dir>/<name>.yml
```

The first four locations are the standard ones. `ConfigOptions::search_standard_paths` (default true) turns them all off so only `config_paths` is read. `CommonArgs::to_config_options`, `config::load_typed` and `flat_env::load_config` turn it off when a file is named, and `.env` goes with it. The named file is then the whole config. Nothing in the working directory, `/config/` or a user's home reaches a service that names it.

A privileged service that must never read those names its file and nothing sets the global cascade up before it does. The first cascade set up wins. One built earlier with the search on keeps reading the standard locations. `run_app` sets it up first from `--config` or `{PREFIX}_CONFIG`. The flag wins when both are set.

A `ConfigOptions::config_paths` entry that is a directory is searched like the locations above. An entry that is a file, which is what `--config` passes, joins the `settings` layer only and merges after every other `settings.yaml`, so it outranks those and `defaults.yaml`. `settings.{env}.yaml` and env vars still outrank it. An entry that does not exist, or a file that cannot be read or parsed, fails `config::setup` with `ConfigError::LoadError`, so `--config` with a typo stops the service at start.

`<app_name>` resolves from `ConfigOptions::app_name`, then `APP_NAME`, with no other fallback. No name -> the home-config path is skipped. With `search_standard_paths` off it is never searched.

---

## YAML parsing rules

Every YAML file the cascade reads, every file `load_typed` reads, and every table the directory store reads goes through `scalo::yaml` (feature `yaml`, on with `config`). The rules are the same everywhere.

### Text, nulls and empty files

- `yes`, `no`, `on` and `off` read as text. Only `true` and `false` are booleans.
- An empty, comment-only or `~` file reads as `None` for an `Option`, else what the type reads from `{}`: a `#[serde(default)]` struct takes its defaults.
- `key:` or `key: ~` into a `String` field is an error at that line. `Option<String>` reads it as `None` and `SensitiveString` as empty. `#[serde(deserialize_with = "scalo::yaml::de::null_as_empty")]` opts a `String` field in.
- `key:` or `key: ~` into a list, map or struct field is an error at that line. Write `[]` or `{}`, or make the field an `Option`.

### Keys, anchors and numbers

- A key repeated in one mapping is an error.
- `<<: *anchor` is merged into the mapping.
- `.inf` and `.nan` in the cascade or an untyped value are an error. A typed `f64` field reads them.
- `0123` and `1_000` in the cascade or an untyped value read as the numbers `123` and `1000`, which a `String` field read through the cascade rejects. A file parsed straight into a struct keeps the text in a `String` field. Quote values that must stay text.
- More than one document (`---`) is an error.

### Limits, lints and env typing

A config file may be up to 16 MiB, 100,000 nodes and 32 levels deep. An error names the file, line and column and quotes nothing, so it is safe to log. `YamlError::render_snippet` shows the failing line to a person at a terminal. It masks the value, or the whole line, unless the line is a plain `key: value` with no secret-looking key on it or above it, and no bracket or quote is left open above it.

`scalo::yaml::from_str_reporting` returns the keys the target type did not take and lints: indentation that is not a multiple of two, and plain leading-zero or `_`-separated numbers.

An env var's text is typed by its own rule, shared with scalo-py: `true`, `false`, integers, dotted decimals, `[a, b]` lists and `{a=b}` tables are typed, and `True`, `yes`, `1e3`, `0x1F`, `inf` and dates stay text. [env_typing_parity.json](../../crates/scalo/tests/fixtures/env_typing_parity.json) is the full table, and both suites run it.

---

## Usage

### Setup + ad-hoc reads

```rust
use scalo::config::{self, ConfigOptions};

config::setup(ConfigOptions { env_prefix: "MY_APP".into(), ..Default::default() })?;

let cfg = config::get();
let brokers = cfg.get_string_list("kafka.brokers").unwrap();
let timeout = cfg.get_duration("kafka.session_timeout").unwrap_or(Duration::from_secs(30));
```

`get_string` / `get_int` / `get_float` / `get_bool` / `get_duration` / `get_string_list` cover
the primitive lookups.

### Typed deserialisation (dominant pattern)

```rust
let cfg: LoaderConfig = config::get().unmarshal()?;          // whole cascade
let kafka: KafkaConfig = config::get().unmarshal_key("kafka")?;  // one section
```

### An app's whole config

`config::load_typed(path, prefix)` is the loader a `ServiceApp::load_config` calls. With `--config <file>` it parses that file into the app's struct and logs every key the struct does not take: a misspelt nested key at WARN, a top-level key at INFO, since it may be a runtime section. With no file it reads the cascade. Either way it then merges `{PREFIX}_` env vars with `__` nesting (empty values count as unset), applies the flat spellings through `ApplyFlatEnv`, and runs `Normalize`. It sets up the global cascade with the file as its settings layer and no standard locations, so runtime sections (`metrics`, `version_check`) resolve from the same file and nothing else on disk.

```rust
fn load_config(&self, path: Option<&str>) -> Result<LoaderConfig, CliError> {
    scalo::config::load_typed(path, self.env_prefix()).map_err(CliError::from)
}
```

`config::load_typed_strict(path, prefix)` takes the path as `&str`, so an app calls it when it was given a file. It fails on a key nothing reads instead of logging it. At the top level that is one no field takes and `cascade::runtime_keys()` doesn't list. A type with a top-level `#[serde(flatten)]` field takes every top-level key, so only a nested one fails. The error names the nearest section where one is close. An app that reads a section of its own later names it in `load_typed_strict_with`.

An app whose own defaults differ from its types' returns them from `Normalize::defaults()`. The file or the cascade is laid over them key by key, then env. A list in the file replaces the app's, and so does an enum with fields or a section inside a `#[serde(flatten)]` field. A map adds to it. A `#[serde(skip_serializing)]` field gets no default this way. A file must still load into the type by itself, so a required field it leaves out fails whatever `defaults()` holds.

`config::load_typed_cascade(path, prefix, managed)` does the same and returns `Loaded<T>`, with the `config` and the `cascade` by value, instead of setting up the global one. `load_typed` and `load_typed_managed` build their cascade the same way.

Each form reads the named file once, and the text it read is both `T` and the cascade's settings layer. An app that reads and checks the file itself, its owner or mode say, passes that text to `config::load_typed_managed_text(text, file_label, prefix, managed)`, so a file swapped after the check is never loaded. `file_label` names the file in errors and log lines.

The config type derives `Serialize` as well as `Deserialize`, because the env merge round-trips it. A `#[serde(skip)]` field comes back at its default, so set it after the call.

`run_app` loads the config before it sets up logging, because the logger reads its settings from that config. So the lines `load_typed` and the env readers would log are held until a subscriber exists, and `logger::setup` emits them. An app holds its own with `config::warn_or_hold(message)`. An app that installs its own subscriber calls `config::log_deferred()` after doing so.

### Registered sections

`unmarshal_key_registered::<T>(key)` deserialises a section AND auto-registers it
in the global section registry, so the `/config` endpoint can dump it with no
per-section wiring.

```rust
let kafka: KafkaConfig = config::get().unmarshal_key_registered::<KafkaConfig>("kafka")?;
```

Modules with sensible defaults expose a `from_cascade` constructor wrapping this call: `TransportFilterTierConfig::from_cascade()?` reads `transport.filter_tiers`. The transport configs (`HttpTransportConfig`, `FileTransportConfig`, `PipeTransportConfig`, `GrpcConfig`, `OtlpConfig`, `SyslogConfig`, `SyslogListenConfig`, `AcknowledgementsConfig`) and `SinkStackConfig` read through `transport::FromCascade`: an absent section takes the defaults, and a present one that doesn't parse is `TransportError::Config` naming its key.

Most other modules' `from_cascade()` read through `scalo::cascade::section` the same way and return a `CascadeError`. The worker pool and batch engine return a `ConfigError`, `HttpClient` an `HttpClientError`, and `VersionCheckConfig` no error (a key it can't read falls to the defaults). `run_app` won't start, `config-check` included, when a section its runtime reads doesn't parse (`check_runtime_sections`).

---

## Sensitive fields

Masking runs at the serialisation boundary. Three concentric defences:

1. `#[serde(skip_serializing)]` on secret fields -- explicit but easy to forget.
2. Name-based redaction -- the registry dump masks a field whose last words spell a credential term: grippo's list plus `key`, `cert`, `dsn`, `private`, `encryption` and `auth_code`. So `api_key` is masked, and `private_ip` and `tls_cert_path` stay in clear. The logger, and the config dump `config-check` prints, judge a name by `logger::is_credential_name` (see [masking.md](masking.md#sensitive-field-masking)).
3. `SensitiveString` newtype -- always serialises as `"***REDACTED***"`, prints
   the same in `Debug` / `Display`. Only `.expose()` reveals the value, and call
   sites are grep-able for review.

Use `SensitiveString` for anything crossing a serialisation boundary:

```rust
#[derive(Deserialize)]
struct KafkaConfig {
    pub brokers: Vec<String>,
    pub username: Option<SensitiveString>,
    pub password: Option<SensitiveString>,
}

let creds = format!("{}:{}",
    cfg.kafka.username.as_ref().unwrap().expose(),
    cfg.kafka.password.as_ref().unwrap().expose());
```

See [sensitive.rs](../../crates/scalo/src/sub/config/sensitive.rs).

---

## Flat-env bridge (Kubernetes)

K8s `ConfigMap` / `env:` blocks emit flat env vars (`MY_APP_KAFKA_BROKERS=...`),
but Figment's nested convention is double-underscore (`MY_APP__KAFKA__BROKERS`).
Without bridging, K8s overrides silently fail to apply.

`ApplyFlatEnv` is implemented on the config struct, and names each flat variable
it reads:

```rust
use scalo::config::flat_env::{ApplyFlatEnv, flat_env_list};

impl ApplyFlatEnv for LoaderConfig {
    fn apply_flat_env(&mut self, prefix: &str) {
        if let Some(brokers) = flat_env_list(prefix, "KAFKA_BROKERS") {
            self.kafka.brokers = brokers;
        }
    }
}

let mut cfg: LoaderConfig = config::get().unmarshal()?;
cfg.apply_flat_env("MY_APP");
```

This reads `MY_APP_KAFKA_BROKERS` into `kafka.brokers`, so apps accept both
flat (K8s) and nested (double-underscore) forms. `config::load_typed` and
`flat_env::load_config` call it for you. See [flat_env.rs](../../crates/scalo/src/sub/config/flat_env.rs).

The sections scalo reads for itself (`metrics`, `memory`, `version_check` and the rest of the registry) have no flat bridge beyond the names their code reads, so `MY_APP_METRICS_ADDRESS` sets nothing. Once the service runtime has started, `flat_env::warn_single_underscore_env(prefix)` logs a WARN for each prefixed env var with one underscore after a registered section, unless a flat lookup read that name or it nests under a longer section. A `ServiceApp` gets it from `start_service`.

---

## Hot-reload

Hot reload and `ConfigReloader` are in [config-reload.md](config-reload.md#hot-reload).

---

## `/config` admin endpoint

The `/config` endpoint is in [config-reload.md](config-reload.md#config-admin-endpoint).

---

## API surface

The table lists the public calls of the config module, grouped by use.

<details>
<summary>Config API table</summary>

| Item | Purpose |
| --- | --- |
| `config::setup(opts)` | One-shot init into the global `OnceLock` |
| `config::get() -> &Config` | Reader, panics if not initialised |
| `config::try_get() -> Option<&Config>` | Reader, `None` if not initialised |
| `Config::new(opts)` | Build without installing globally |
| `Config::merge_cli(args)` | Append CLI args as the top layer |
| `Config::get_*(key)` | Typed primitive lookups |
| `Config::unmarshal::<T>()` | Deserialise the whole cascade into `T` |
| `Config::unmarshal_key::<T>(key)` | Deserialise one section |
| `Config::unmarshal_key_registered::<T>(key)` | Same, plus registers the section |
| `config::load_typed(path, prefix)` | An app's config struct, loaded in one call |
| `config::load_typed_strict(path, prefix)` | The same for a named file, failing on a key nothing reads |
| `config::load_typed_cascade(path, prefix, managed)` | The same, returning `Loaded<T>` |
| `config::log_deferred()` | Log what `load_typed` noted early |
| `config::warn_or_hold(message)` | A WARN from `load_config`, held until logging starts |
| `config::flat_env::ApplyFlatEnv` | K8s flat-env bridge trait |
| `config::flat_env::load_config(path, prefix)` | Cascade with `path` as the settings layer |
| `yaml::from_str` / `from_path` / `to_value` | Parse YAML by the rules above |
| `yaml::from_str_reporting` | Parse and report unknown keys and lints |
| `yaml::to_string` | Emit YAML by the rules above |
| `config::registry::on_change(key, cb)` | Subscribe to reloads of a section |
| `config::registry::update(key, &value)` | Re-register a section and notify |
| `config::registry::sections() -> Vec<...>` | Dump the registry (powers `/config`) |
| `scalo::SensitiveString` | Redacted on serialise, `.expose()` to read |
| `ConfigReloader::new(...).start() -> JoinHandle<()>` | Hot-reload driver, builder-style |
| `ConfigReloader::with_sources(sources)` | Poll more files beside the config file |
| `SharedConfig<T>::get()` / `read()` | Reader for the reloader's current value |
| `SharedConfig<T>::snapshot()` | The version and a clone of the config |

</details>

- `Config::get_*` covers `String`, `i64`, `f64`, `bool`, `Duration` and `Vec<String>`.
- `load_typed` reads the named file or the cascade, then nested env, flat env and `Normalize`. `load_typed_cascade` returns the struct and its cascade as `Loaded<T>` without setting up the global, and `flat_env::load_config` also finishes with flat env and `Normalize`.
- `log_deferred` logs what `load_typed` noted before a subscriber existed, and `logger::setup` calls it.
- `ConfigReloader::with_sources`, `ConfigWatch::with_sources` and `set_sources` poll more files or directories (`WatchSource`) beside the config file. `with_note` on either takes them as a `WatchNote` found them.
- `SharedConfig` reads sit behind a `parking_lot` read lock, and `snapshot()` takes the version and the clone under one lock, so the pair never straddles a reload.

---

## Testing

Build a `Config` directly in a test to avoid touching the global:

```rust
let cfg = Config::new(ConfigOptions {
    env_prefix: "TEST".into(),
    config_paths: vec!["tests/fixtures/config".into()],
    search_standard_paths: false,
    load_dotenv: false,
    ..Default::default()
})?;
```

For tests mutating env vars, use the `temp-env` crate -- `std::env::set_var` is `unsafe` in edition 2024 and this crate denies unsafe code (`#![deny(unsafe_code)]`). The global cascade keeps the environment of the first test in a process to set it up, so under plain `cargo test` a later test reads an earlier one's variables. A test of an app's loader calls `load_typed_cascade` and reads its sections from the returned `cascade`, which holds only the environment it was built in.

## Related

- [config-reload.md](config-reload.md) -- the reloader and the `/config` endpoint
- [managed-config.md](managed-config.md) -- the managed policy layer
- [masking.md](masking.md#sensitive-field-masking) -- sensitive-field masking in logs
- [auto-wiring.md](../auto-wiring.md) -- config in the singleton model
- [integration.md](../integration.md) -- the `ServiceApp::load_config` recipe
- [feature-flags.md](../feature-flags.md) -- the `config` and `config-reload` features
- Source: [`crates/scalo/src/sub/config/mod.rs`](../../crates/scalo/src/sub/config/mod.rs), [`crates/scalo/src/sub/config/registry.rs`](../../crates/scalo/src/sub/config/registry.rs) and [`crates/scalo/src/sub/config/reloader.rs`](../../crates/scalo/src/sub/config/reloader.rs)
