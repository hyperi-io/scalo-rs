# Config hot reload and the /config endpoint

`ConfigReloader` rebuilds a typed config when its file changes, and `GET /config` shows the effective values of every registered section. The cascade itself is in [config.md](config.md).

---

## Hot-reload

`ConfigReloader<T>` watches the config file (and/or SIGHUP, Unix only / periodic timer),
rebuilds the typed view on change, and publishes it through `SharedConfig<T>`.
The reloader is built with a reload closure and a validate closure, then started:

```rust
let reloader = ConfigReloader::new(reloader_config, shared.clone(), reload_fn, validate_fn)
    .with_registry_update("kafka");   // fire registry::update("kafka", &config) after reload
let _handle = reloader.start();        // -> JoinHandle<()>; spawns the watch task

// Reader path, behind a parking_lot read lock:
let current = shared.get();            // clone; or shared.read() for a guard
```

Reloads are at least `debounce` (500 ms) apart. A trigger inside that window reloads once it ends, so a file edited just after a reload is still applied.

The poll reloads on any change to the file's resolved target, device, inode, length or mtime, so a k8s ConfigMap swap to an older file reloads too. A reload that fails keeps the last good config live and retries the same change, first after twice the poll interval, doubling to a minute, until one succeeds.

`with_sources(sources)` polls more files beside the config file, such as a directory of rules it points at. `WatchSource::dir(path, &["yaml", "yml"])` lists the directory again on every poll, and `WatchSource::File(path)` names one file. An edit made after the call and before `start` is reloaded. An app that reads the files before it builds the reloader calls `WatchNote::take(sources)` before the read and passes it to `with_note` in place of `with_sources`, so an edit made in between is reloaded too. A source file added, edited or removed reloads, where a missing config file keeps the last good config. A service driving `ConfigWatch` itself gives it the note with `with_note`, primes with `prime_from_load`, which reads the files of its `with_sources`, and after a reload that moves the sources it calls `set_sources` and then `prime`.

`with_registry_update(key)` makes the reloader call `registry::update(key, &config)` after a successful reload, firing any `registry::on_change(key, cb)` subscribers. The config type needs `Serialize` and `Default`:

```rust
config::registry::on_change("kafka", |new_section| {
    tracing::info!("kafka config changed, reconnecting");
});
```

`with_change_hook(hook)` calls `hook(&changed, &config)` after a reload that changed a top-level section, where `changed` lists the sections' names, sorted. It compares the old and new config as serialised JSON, so a reload that changed nothing calls no hook. The config type needs `Serialize`.

See [reloader.rs](../../crates/scalo/src/sub/config/reloader.rs) and [shared.rs](../../crates/scalo/src/sub/config/shared.rs).
`scalo::rules::reloader` builds one for a rule set in a section of the config file ([../pipeline/rules.md](../pipeline/rules.md#hot-reload)), and the contract's `hot_paths` keeps an edit there from rolling the pods ([../deployment/ports.md#hot-paths](../deployment/ports.md#hot-paths)).

---

## `/config` admin endpoint

Set `enable_config_endpoint = true` in `HttpServerConfig` to mount `GET /config` on the app's `HttpServer`. It returns JSON with every registered section, its effective values and its defaults. Secrets are redacted by name and by `SensitiveString`'s `Serialize` impl. The metrics server does not serve it and `ServiceRuntime` starts no `HttpServer`.

Opt-in, **off by default** -- it would otherwise expose config on a port reachable
inside the cluster. See [http_server/config.rs](../../crates/scalo/src/sub/http_server/config.rs).
