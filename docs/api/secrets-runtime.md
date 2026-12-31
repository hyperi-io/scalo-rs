# Secrets runtime: caching, rotation and health

How `SecretsManager` caches a value, refreshes it, reports a rotation and answers a health check. For the backends, credential specs and config, see [secrets.md](secrets.md).

---

## Caching

`get()` serves a cached value until `ttl_secs` passes, then goes back to the backend. If the backend fails, `get()` serves the expired value for up to `stale_grace_secs` more before returning the error, unless the failure is authoritative, which drops the cached value. The disk tier is written only with an `encryption_key`, or with `allow_plaintext_disk_cache` outside production. Without either the cache is memory-only.

`SecretsManager` reads and writes the disk tier on tokio's blocking pool with no cache lock held. A slow cache volume stalls only the lookup waiting on it.

An entry is keyed on the source's name and a digest of what it reads and the login that reads it, so two OpenBao logins sharing a cache directory never read each other's entries. An AppRole secret id isn't part of it, so a rotated one still finds its entry.

An AWS login is told apart by `AWS_ROLE_ARN`, `AWS_PROFILE` or a long-lived `AKIA` key id. Two apps on temporary keys or an instance role with none of those set share entries, so give each its own `secrets.cache.directory`. That is the file's absolute path, the OpenBao address, namespace, path and key, or the AWS region, endpoint, secret id and key. Two apps sharing a cache directory with a same-named source that points elsewhere never read each other's entry.

`SecretsError::is_authoritative()` is true for `NotFound`, `Forbidden` and `PendingDeletion`: the backend said the secret is gone or access is denied. No cached copy is served. For OpenBao that means a 404, or a 403 to a token that can read its own lookup. A 403 to a token that can't is a bad token: AppRole and Kubernetes log in again and read once more, which counts the same way. If the login fails, the value is served stale. For AWS it means `ResourceNotFoundException`, `AccessDeniedException` or `InvalidRequestException` for a secret scheduled for deletion. scalo-py shares the table, [`secrets_stale_parity.json`](../../crates/scalo/tests/fixtures/secrets_stale_parity.json).

---

## Refreshing

`refresh_all()` re-fetches every source in `secrets.sources` from its backend, fresh entries included. It replaces the cached values. The next `get()` returns them. A source that fails is named in the returned `SecretsError::RefreshFailed` and keeps its cached value, unless the failure is authoritative, which drops it. The other sources still refresh. Unlike `get()`, `refresh_all()` never answers a failed source from the stale cache.

Paths read with `get_file()` aren't refreshed. Fetches of one source run one at a time across `get()` and `refresh_all()`. The cache ends on the value read last. A `get()` that waited returns what the fetch before it cached. `clear_cache()` drops the cache without re-fetching.

`spawn_refresh(shutdown)` runs `refresh_all()` in the background until the `CancellationToken` fires. Each wait is `refresh_interval_secs` and up to `refresh_jitter_secs` more, drawn afresh every time so replicas don't refresh in step. The first refresh comes after one wait. A failed source is logged and the next refresh runs on schedule. It starts nothing and returns `None` when the interval is `0`, caching is off, or `sources` is empty. `mgr` is an `Arc<SecretsManager>`. The handle it returns ends once the token fires.

```rust
let stats = mgr.cache_stats();    // memory and disk entries, hits, misses, stale hits
mgr.clear_cache();                // e.g. after a known rotation
mgr.refresh_all().await?;         // re-fetch every configured source
let refresher = mgr.spawn_refresh(shutdown.clone()); // ... and keep doing it on a timer
```

---

## Turning caching off

`cache.enabled: false` turns off both tiers. Nothing is held in memory, nothing is written to disk and no cache directory is created. With it off:

- every `get()` and `get_file()` reads from the backend
- a backend failure is returned to the caller, never answered from a stale value
- `get()` and `refresh_all()` send no rotation events, because there is no previous version to compare against

The TTL, grace period, directory, encryption and file-mode settings have no effect when it is off.

---

## Rotation events

A `RotationEvent` is sent whenever a fetch from the backend returns a version that differs from the one the cache last held for that source, expired or not. `refresh_all()` fetches every source. `get()` fetches on a cache miss or an expired entry. Both report a rotation, once. A fresh cache hit never reaches the backend and reports nothing. The event has both versions.

Only backends that report a version can rotate: OpenBao (the KV v2 version number) and AWS Secrets Manager (the version id). A file source reports none. With caching off there is no previous version. Neither produces an event.

```rust
use tokio::sync::broadcast::error::RecvError;

let mut rx = mgr.subscribe_rotations();
loop {
    match rx.recv().await {
        Ok(event) => {
            tracing::info!(name = %event.name, version = %event.new_version, "secret rotated");
            // tear down and rebuild any client that uses the old value
        }
        // The channel holds 16 events, so a slow subscriber skips the oldest.
        Err(RecvError::Lagged(_)) => continue,
        Err(RecvError::Closed) => break,
    }
}
```

Use this for client builders that hold a credential (Kafka client, database pool) -- react to rotation by rebuilding the client.

---

## Health checks

`health_check()` calls into each enabled backend and returns a map of backend name to up/down status. A `HealthRegistry` check is synchronous and must be cheap. Poll the backends from a task and let the check read the last answer. `/readyz` then reflects backend availability:

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use scalo::{HealthRegistry, HealthStatus};

let backends_up = Arc::new(AtomicBool::new(true));
let poller = (Arc::clone(&mgr), Arc::clone(&backends_up));
tokio::spawn(async move {
    let (mgr, backends_up) = poller;
    let mut tick = tokio::time::interval(Duration::from_secs(30));
    loop {
        tick.tick().await;
        let up = mgr.health_check().await.values().all(|&ok| ok);
        backends_up.store(up, Ordering::Relaxed);
    }
});
HealthRegistry::register("secrets", move || {
    if backends_up.load(Ordering::Relaxed) {
        HealthStatus::Healthy
    } else {
        HealthStatus::Unhealthy
    }
});
```

`mgr` is an `Arc<SecretsManager>`. The same code is a compiled example on `SecretsManager::health_check`.

---

## Related

- [secrets.md](secrets.md) -- backends, credential specs, config and the API surface
- [../core-pillars/health.md](../core-pillars/health.md) -- wiring backend health into `/readyz`
- Source: [../../crates/scalo/src/sub/secrets/](../../crates/scalo/src/sub/secrets/)
