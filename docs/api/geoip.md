# GeoIP lookups

`geoip::GeoIpReader<T>` answers what is known about an address from an MMDB database, and keeps recent answers so a hot address costs one hash lookup. It reads the files [`geoip_download`](geoip-download.md) puts on disk, and any other MMDB file.

Feature: `geoip`. Off by default, and it pulls no network code.

```toml
[dependencies.scalo]
version = "2"
features = ["geoip"]
```

---

## Usage

The reader is typed by the record you want. A service that needs the city fields and one that needs the ASN fields each define a struct and read the same file.

```rust
use scalo::geoip::GeoIpReader;

#[derive(serde::Deserialize)]
struct Place {
    country: Option<String>,
}

let reader = GeoIpReader::<Place>::open("/var/lib/geoip/city.mmdb", 4096)?;
let place = reader.lookup("203.0.113.9".parse()?)?; // Option<Arc<Place>>
```

`lookup` returns `None` when the database has no record for the address. It takes `&self`, so one reader is shared across threads behind an `Arc`.

---

## Heap or mapped

- `open` reads the file into memory. The file can be replaced or deleted afterwards.
- `open_mmap` maps it. A mapped database costs no heap, and every process that maps the same file shares its pages. It is `unsafe` because the OS lets another process truncate a mapped file, and a lookup then reads past the end. Renaming a new file over the old one, which is how `geoip_download` replaces a database, is safe.

---

## The cache

The second argument to `open` is the most addresses the cache holds. `0` turns it off. When it is full, the address looked up longest ago goes first, so memory is bounded however many distinct addresses arrive.

- The key is the address. Addresses with no record are cached too, so a scan of unlisted addresses does not decode the tree each time.
- A cached answer is an `Arc<T>`, so equal lookups share one value.
- Errors are not cached.
- `cached()` reports how many addresses the cache holds now.

---

## Hostile files

Both open paths run the structural check `geoip_download` runs on a download before the database decoder sees the file: the metadata marker in the last 128 KiB, a depth-bounded and pointer-deduplicated walk of the metadata map, and a search tree that fits in front of it. An error page, a truncated file or a file in another format fails at open with `GeoIpError::NotMmdb`. The decoder then applies its own limits on record depth and pointer chains, so a record that points outside the data section returns `GeoIpError::Database` on lookup and never panics.

An IPv6 address against an IPv4-only database is a `Database` error, not `None`.
