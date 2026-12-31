# Secrets

`SecretsManager` is the runtime-side reader for secrets the app needs at
runtime -- passwords, API tokens, TLS keys. Backends include a file
provider that's always available, OpenBao/Vault, and AWS Secrets
Manager. The manager caches values with a TTL and broadcasts a rotation
event when a fetch from the backend finds that a source's version has changed.

Where `SensitiveString` (`scalo::SensitiveString`) covers values that arrive
through the config cascade, `SecretsManager` covers values that need
out-of-band fetching -- typically because they're rotated independently
of deploys.

---

## Backends

The `secrets` feature alone gives the file backend. OpenBao and AWS Secrets Manager each have a feature of their own.

| Backend | Feature | Backed by | Use when |
| --- | --- | --- | --- |
| File | `secrets` | Plain files on disk | Local dev, K8s `Secret` volume mounts |
| OpenBao / Vault | `secrets-vault` | `vaultrs` | Centralised secret store, rotation enabled |
| AWS Secrets Manager | `secrets-aws` | `aws-sdk-secretsmanager` | AWS-native deployments |
| `secrets-all` | - | Vault + AWS | When you need both |

The backing crates are [`vaultrs`](https://crates.io/crates/vaultrs) and [`aws-sdk-secretsmanager`](https://crates.io/crates/aws-sdk-secretsmanager).

---

## Usage

```rust
use scalo::secrets::{SecretsConfig, SecretsManager};

let mgr = SecretsManager::new(SecretsConfig::from_cascade()?)?;

let pwd = mgr.get("db_password").await?;
let key = mgr.get_file("/var/secrets/tls/tls.key").await?;

let creds = format!("{}:{}", username, pwd.as_str()?);
```

`get()` takes a source name from `secrets.sources` and reads it from the backend that entry names (see [Config](#config)). `get_file()` reads from a local path -- useful for K8s `Secret` volume mounts that come through as files.

---

## Credential specs

`resolve()` / `resolve_optional()` turn a short spec string into a
plaintext value, so config knobs and data-plane services share one
syntax instead of each hand-rolling its own env/vault lookup:

| Spec | Resolves to |
| --- | --- |
| `vault:<mount>/<path>:<key>` | OpenBao lookup via `SecretsManager` (needs `secrets-vault`) |
| `vault:<name>:<key>` | the same lookup on the default `secret` mount |
| `bao:<mount>/<path>:<key>`, `openbao:<mount>/<path>:<key>` | the same lookup, spelled as the OpenBao tooling spells it |
| `file:path` | the contents of a local file, read fresh every time |
| `aws:secret_id`, `aws:secret_id:key` | AWS Secrets Manager lookup (needs `secrets-aws`) |
| `env:VAR` | the environment variable `VAR` (hard error if unset) |
| anything else | the literal string |

In a `vault:<mount>/<path>:<key>` spec the first segment is the KV mount. The KV v2 `data` segment is optional. `vault:<name>:<key>` suits a path with no mount segment. A `file:` spec is read fresh every time so a rotated mount is seen. A zero-byte file is refused. An `aws:` spec can name one key out of a JSON secret. An ARN is refused because it has colons of its own. Use the secret name or an `aws` source in `secrets.sources`. An empty key (`aws:name:`) is refused too.

Every `aws:` lookup in a process shares one AWS client for each region and endpoint pair, so the SDK config loads once rather than once per spec. Every `vault:` lookup against one OpenBao connection shares one logged-in client. A rotated `~/.vault-token` is read by the next lookup and gets a client of its own, and an AppRole or Kubernetes token that expires is replaced by a fresh login. Neither caches the value it reads.

```rust
use scalo::secrets::resolve;

// "env:KAFKA_PASSWORD" -> the env value; "s3kr3t" -> "s3kr3t" verbatim
let password = resolve(spec).await?;
```

`resolve_optional(Option<&str>)` returns `None` for `None` or an empty string, otherwise resolves the inner spec. Failures surface as `CredentialError` -- missing env var, unreadable file, vault or AWS lookup failure, malformed spec, or a spec naming a provider whose feature is off.

`resolve` passes any spec it can't read through as a literal, so `Vault:kv/db:pw` reaches a driver as a password. Call `check_spec(spec)` at config load to catch that first: it rejects a malformed spec, a provider this build lacks, and a prefix wrong only in case or leading space, without reading any provider. Its messages never quote more than the prefix. `is_reference(spec)` says whether a spec names a provider rather than carrying the value.

`resolve_reference(spec)` is the strict `resolve`: a spec that isn't a reference is an error where `resolve` would return it as the value, then `check_spec` runs, then `resolve`. Its not-a-reference error never repeats the spec, since an unprefixed spec is usually the secret pasted into the field. The future is boxed.

---

<a name="config-shape"></a>

## Config

`SecretsConfig::from_cascade()` reads the `secrets` key. Every block is optional, and every `cache` value below is its default except `directory`.

```yaml
secrets:
  cache:
    enabled: true
    ttl_secs: 3600
    stale_grace_secs: 86400
    directory: /var/cache/myapp/secrets
    allow_plaintext_disk_cache: false
  openbao:                    # needs the secrets-vault feature
    address: https://openbao.example.com:8200
    auth:
      method: kubernetes      # token | approle | kubernetes
      role: myapp
    ca_cert: /etc/ssl/openbao-ca.pem
  aws:                        # needs the secrets-aws feature
    region: ap-southeast-2
  sources:
    db_password:
      provider: openbao
      path: secret/data/myapp/db
      key: password
    tls_key:
      provider: file
      path: /var/secrets/tls/tls.key
    api_token:
      provider: aws
      secret_id: myapp/api
      key: token
```

Each entry under `sources` is a name `get()` takes, routed to one backend:

| `provider` | Fields | Feature |
| --- | --- | --- |
| `file` | `path` | `secrets` |
| `openbao` (or `open_bao`) | `path`, `key` | `secrets-vault` |
| `aws` | `secret_id`, optional `key` | `secrets-aws` |

For `openbao`, `path` is `<mount>/<path>` with the KV v2 `data` segment optional. For `aws`, the optional `key` picks one key out of a JSON secret. A source whose backend's feature is off fails with `SecretsError::ProviderNotConfigured`.

`encryption_key` is the only `cache` field that defaults to unset.

| Field | Default | Effect |
| --- | --- | --- |
| `enabled` | `true` | `false` turns the cache off |
| `ttl_secs` | `3600` | Seconds a value is served without a backend call |
| `stale_grace_secs` | `86400` | Seconds past the TTL `get()` serves on a backend failure |
| `directory` | `<platform cache dir>/scalo/secrets` | Disk tier directory, created when the manager is built |
| `encryption_key` | unset | Encrypts the disk tier with AES-256-GCM |
| `allow_plaintext_disk_cache` | `false` | Writes the disk tier unencrypted without a key |
| `dir_mode` | `0o700` | Unix mode forced on `directory`. `null` skips the chmod |
| `file_mode` | `0o600` | Unix mode for cache files. `null` skips the chmod |
| `refresh_interval_secs` | `1800` | Seconds between `spawn_refresh()` runs, `0` is off |
| `refresh_jitter_secs` | `300` | Up to this many seconds added to each of those waits |

The platform cache directory is `~/.cache` on Linux. With no `encryption_key` the disk tier is skipped and the cache is memory-only. `allow_plaintext_disk_cache` writes it unencrypted instead, which production rejects. [Turning caching off](secrets-runtime.md#turning-caching-off) covers `enabled: false`.

The `openbao` block's options, its `auth.method` fields, the TLS rules for an `https://` address and the `aws` block are in [secrets-backends.md](secrets-backends.md).

---

## Caching, rotation and health

<a name="caching"></a><a name="turning-caching-off"></a><a name="rotation-events"></a><a name="health-checks"></a>[secrets-runtime.md](secrets-runtime.md) covers caching, turning caching off, rotation events and health checks.

---

## API surface

`.get()`, `.get_file()`, `.refresh_all()`, `.health_check()`, `resolve()`, `resolve_optional()` and `resolve_reference()` are async. The rest are plain calls.

<details>
<summary>Methods, functions and types</summary>

| Item | Purpose |
| --- | --- |
| `SecretsManager::new(config)` | Build a manager with configured backends |
| `SecretsConfig::from_cascade()` | Build config from the global cascade |
| `.get(name) -> SecretValue` | Fetch a secret by name through routed backend |
| `.get_file(path) -> SecretValue` | Read a secret from a local file |
| `.refresh_all()` | Re-fetch every configured source |
| `.spawn_refresh(shutdown) -> Option<JoinHandle<()>>` | Run `refresh_all()` on a timer until `shutdown` fires |
| `.clear_cache()` | Drop the cache without re-fetching |
| `.cache_stats() -> CacheStats` | Memory and disk entries, hits, misses, stale hits |
| `.subscribe_rotations() -> broadcast::Receiver<RotationEvent>` | Subscribe to rotation notifications |
| `.health_check() -> HashMap<String, bool>` | Per-backend up/down status |
| `SecretProvider` trait | The interface the built-in backends implement |
| `SecretValue::as_str() -> SecretsResult<&str>` | Reveal the raw value as UTF-8 (grep-able call site) |
| `SecretValue::as_bytes() -> &[u8]` | Reveal the raw value as bytes |
| `resolve(spec) -> String` | Resolve a credential spec |
| `resolve_optional(Option<spec>) -> Option<String>` | As `resolve`, but `None`/empty in -> `None` out |
| `check_spec(spec) -> Result<(), CredentialError>` | Load-time check of a spec, no provider call |
| `is_reference(spec) -> bool` | Whether a spec names a provider, near misses included |
| `resolve_reference(spec) -> Result<String>` | Strict `resolve`: a non-reference is an error |
| `CredentialError` | Failure modes for `resolve` / `resolve_optional` |
| `SecretsError::is_authoritative()` | True when the backend said the secret is gone or refused |

</details>

- `.refresh_all()` reports a rotated version, as any `get()` that reaches the backend does.
- `.spawn_refresh(shutdown)` runs `refresh_all()` every `refresh_interval_secs` plus jitter.
- Only the built-in backends implement `SecretProvider`. `SecretsManager` takes no custom one.
- `resolve(spec)` takes a `vault:<mount>/<path>:<key>`, `bao:`, `openbao:`, `file:`, `aws:`, `env:` or literal credential spec.
- `check_spec(spec)` checks a spec's format, prefix spelling and provider feature.

`SecretsError::is_authoritative()` is covered under [Caching](secrets-runtime.md#caching).

---

## Related

- [secrets-backends.md](secrets-backends.md) -- OpenBao and AWS options, auth methods, TLS and environment
- [secrets-runtime.md](secrets-runtime.md) -- caching, rotation events and health checks
- [../core-pillars/config.md](../core-pillars/config.md) -- `SensitiveString` for config-time secrets
- [../core-pillars/health.md](../core-pillars/health.md) -- wiring backend health into `/readyz`
- [../auto-wiring.md](../auto-wiring.md) -- singleton model
- [../feature-flags.md](../feature-flags.md) -- `secrets`, `secrets-vault`, `secrets-aws`, `secrets-all`
- Source: [../../crates/scalo/src/sub/secrets/](../../crates/scalo/src/sub/secrets/)
