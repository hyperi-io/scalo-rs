# Subsystem APIs

The parts a service reaches for when it needs them, rather than getting for free. Each is behind its own feature flag and none is wired automatically.

If you are looking for config, logging, metrics, tracing, health or shutdown, those are auto-wired and live in [../core-pillars/README.md](../core-pillars/README.md).

| Doc | Covers |
| --- | --- |
| [secrets.md](secrets.md) | OpenBao / Vault, AWS Secrets Manager, file backend |
| [secrets-runtime.md](secrets-runtime.md) | secret caching, refresh, rotation events, health checks |
| [secrets-backends.md](secrets-backends.md) | OpenBao and AWS options, auth methods, TLS, environment |
| [http-server.md](http-server.md) | the optional axum listener, and what it doesn't serve |
| [services.md](services.md) | an app's own HTTP and gRPC services on that listener |
| [tls.md](tls.md) | client and server TLS, certificate reload, handshake helper |
| [http-client.md](http-client.md) | `reqwest` plus retry, backoff and the signing hook |
| [auth.md](auth.md) | token exchanges, metadata servers, credential placement |
| [auth-renewal.md](auth-renewal.md) | credential renewal, single-flight, failure handling |
| [wasm.md](wasm.md) | WebAssembly plugins: limits, signed loading, reload, metrics |
| [directory-config.md](directory-config.md) | YAML directory store, optional git backing |
| [concurrency.md](concurrency.md) | `BackgroundSink`, `PeriodicWorker`, `ActorHandle` |
| [geoip-download.md](geoip-download.md) | GeoIP MMDB provisioning -- files onto disk |
| [geoip.md](geoip.md) | GeoIP lookups over an MMDB, with a bounded cache |
| [geoip-download-migrating.md](geoip-download-migrating.md) | moving an app's own GeoIP download module to scalo's |

> **Note:** [http-server.md](http-server.md) is worth reading before you point a probe or a scrape at a port. The `http-server` listener and the metrics listener are different servers and do not serve the same paths.
