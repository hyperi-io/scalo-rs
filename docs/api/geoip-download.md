# GeoIP database provisioning

`geoip_download` gets MMDB files onto disk. It resolves which databases
a service wants, checks whether the local copies are still fresh, and
downloads replacements when they are not. Reading them is
[`geoip`](geoip.md), a separate feature, so a service that only provisions
files for a sidecar or a VRL enrichment table pulls no reader.

Feature: `geoip-download`. Off by default.

```toml
[dependencies.scalo]
version = "2"
features = ["geoip-download"]
```

---

## Non-fatal by contract

`ensure_databases` returns `Ok` with `None` paths when a download fails.
It never stops a service from starting. GeoIP going missing degrades
enrichment, and it is not a startup fault, and treating it as one turns a
third-party outage into an outage of yours.

The fallback ladder, per database:

1. Local file inside `max_age_days` -- used as is, no request.
2. Otherwise download. A database that passes the checks below replaces the local file.
3. On failure, the stale local file if there is one (logged at `warn`).
4. Otherwise `None`.

Each download is held to `auto_download.max_database_bytes` (default 512 MiB) twice: the transferred body, and the database decompressed from it. A transfer past it is abandoned, so a decompression bomb cannot fill the disk.

A download that receives no bytes for 30 s fails with `Stalled`, and one still running after `auto_download.download_timeout_secs` (600 s by default, `0` for no limit), a retry included, fails with `TimedOut`. The next `ensure_databases` call tries again. scalo schedules none, so an app that wants fresh databases calls it on a timer.

The database is then read as an MMDB before it replaces the local copy: the metadata marker in its last 128 KiB, `binary_format_major_version` 2, a `record_size` of 24, 28 or 32, an `ip_version` of 4 or 6, a `database_type`, and a search tree that fits in front of the metadata. That rejects an error page served with a 200, a truncated transfer and a file in another format. A refused file is deleted and the local copy kept.

Neither check proves the bytes are the provider's, and no checksum is compared. DB-IP publishes an MD5 and a SHA-1 of the decompressed file on its download page only, with no SHA-256. TLS to the provider is the authenticity check.

---

## Usage

```rust
use scalo::geoip_download::{GeoIpConfig, ensure_databases};

let paths = ensure_databases(&GeoIpConfig::from_cascade()?).await?;

if let Some(city) = paths.city {
    // hand the path to your reader
}
```

`from_cascade()` reads the `geoip` config section. Pass an explicit
`GeoIpConfig` when the app owns the values itself.

---

## Providers

`-` means none. `custom` downloads nothing. Its Auth and Format are `-`.

| Provider (`provider:`) | Auth | City | ASN | Format |
| --- | --- | --- | --- | --- |
| `db_ip_lite` (default) | - | yes | yes | gzip |
| `max_mind_geo_lite2` | account id + licence key | yes | yes | tar.gz |
| `ip_locate` | - | no | yes | raw |
| `ip_info_lite` | token | yes | no | raw |
| `sapics` | - | no | yes | raw |
| `custom` | - | explicit path | explicit path | - |

`ip_locate` is IPLocate.io's IP to ASN database, under CC BY-SA 4.0. `sapics` is DB-IP Lite ASN as sapics/ip-location-db republishes it, under CC BY 4.0.

Set `city_db_path` or `asn_db_path` and the provider is bypassed
entirely: those paths are returned verbatim and nothing is downloaded or
checked. That is the escape hatch for an operator who mounts the
databases themselves.

---

<a name="config-shape"></a>

## Config

```yaml
geoip:
  enabled: true
  provider: db_ip_lite
  city_db_path: null
  asn_db_path: null
  auto_download:
    enabled: true
    data_dir: /var/lib/geoip
    max_age_days: 30
    max_database_bytes: 536870912
    download_timeout_secs: 600
    maxmind_account_id: null
    maxmind_license_key: null
    ipinfo_token: null
```

The three credentials are `SensitiveString`: redacted in `Debug`, in
`Serialize`, and in the emitted JSON schema. Supply them through the
secrets layer rather than as literals in a config file.

`data_dir` defaults to `/var/lib/geoip`, which sits on a read-only root in most images. An app whose writable volume is elsewhere calls `AutoDownloadConfig::set_default_data_dir("/var/lib/app/geoip")` once at startup, before the config loads. That value is then what `AutoDownloadConfig::default()` returns and what a `geoip` section reads when it omits `data_dir`, so the app needs no overlay of its own. A `data_dir` key in the config still wins. A second call returns its directory in `Err` and changes nothing.

`enabled: false` makes `ensure_databases` a no-op, so an app can wire the
call unconditionally and let config decide.

---

## API surface

`ensure_databases` is the entry point. The other rows are the types it takes and returns.

| Item | Purpose |
| --- | --- |
| `ensure_databases(&GeoIpConfig) -> Result<DatabasePaths, GeoIpDownloadError>` | Resolve and, if needed, download |
| `DatabasePaths { city, asn }` | `Option<PathBuf>` each |
| `GeoIpConfig` / `GeoIpConfig::from_cascade()` | Provisioning config |
| `AutoDownloadConfig` / `AutoDownloadConfig::set_default_data_dir(dir)` | Download and credential settings, and the app's default `data_dir` |
| `GeoIpProvider` | Provider enum |
| `GeoIpDownloadError` | Error type, absorbed by `ensure_databases` |

---

## What it reuses

- `HttpClient` (`http` feature) for the transfer, including its
  retry/backoff and request metrics. There is no second HTTP stack.
- `SensitiveString` for the credentials.
- The config cascade for `from_cascade()`.

It adds `flate2` and `tar` for the two archive formats the providers publish in, `jiff` for the month in a DB-IP file name and reqwest's `query` feature.

Bodies stream to a sibling temp file rather than into memory -- a city
MMDB runs to hundreds of megabytes and a memory-capped pod cannot hold
the compressed and decompressed copies at once. Decompression and tar
extraction run on `spawn_blocking`. The final move into place is a
same-directory rename, so a reader never sees a half-written database. Give each process a data directory of its own, because two that refresh one database at the same time share its temp files.

---

## Migrating from a local copy

The mapping from an app's own `geoip_download` module to scalo's is in [geoip-download-migrating.md](geoip-download-migrating.md).

---

## Related

- [http-client.md](http-client.md) -- the client this rides on
- [secrets.md](secrets.md) -- where the credentials should come from
- [../feature-flags.md](../feature-flags.md) -- `geoip-download`
- Source: [../../crates/scalo/src/sub/geoip_download/](../../crates/scalo/src/sub/geoip_download/)
