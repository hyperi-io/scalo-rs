# Migrating a GeoIP download module

An app that carried its own `geoip_download` moves to scalo's by the mapping below. For the module itself, see [geoip-download.md](geoip-download.md).

| App-side | scalo |
| --- | --- |
| `GeoIpConfig.enabled` | same field, now honoured, defaults to `true` |
| `GeoIpConfig.cache_capacity` | stays in the app |
| `city_db_path`, `asn_db_path` | `Option<PathBuf>`, was `Option<String>` (same YAML) |
| `auto_download.data_dir` | `PathBuf`, was `String` (same YAML) |
| `auto_download.maxmind_account_id`, `_license_key` | `Option<SensitiveString>`, was `Option<String>` |
| `auto_download.ipinfo_token` | unchanged (`Option<SensitiveString>`) |
| default `data_dir` | `/var/lib/geoip` |
| `GeoIpDownloadError::Http(reqwest::Error)` | `Http(HttpError)`, plus `UnexpectedStatus` |
| `GeoIpDownloadError::NoDatabases(String)` | `NoDatabases { provider, kind }` |
| tar member missing, as `Io(NotFound)` | `ArchiveMemberMissing { member }` |

`enabled` is now honoured by `ensure_databases`. `cache_capacity` stays in the app because it is a lookup-cache size, not a provisioning input. Set `data_dir` explicitly if the old default matters. In `Http(HttpError)`, `HttpError` is `scalo::http_client::HttpError`. The credential fields' `.as_deref()` becomes `.map(SensitiveString::expose)`.

An app keeping its own `enabled` and `cache_capacity` nests the scalo type:

```rust
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GeoIpConfig {
    pub cache_capacity: usize,
    #[serde(flatten)]
    pub databases: scalo::geoip_download::GeoIpConfig,
}
```

The YAML is unchanged, and call sites become `ensure_databases(&config.geoip.databases)`.
