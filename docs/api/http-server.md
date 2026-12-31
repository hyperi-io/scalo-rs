# HTTP server

`HttpServer` is an axum-backed server for apps that want their own HTTP
listener with the health paths attached. It is an OPTIONAL extra, not the
observability port.

Read this first, because the distinction has bitten people. There are TWO
servers and they are not interchangeable:

| | Metrics server | `HttpServer` |
| --- | --- | --- |
| Started by | `ServiceRuntime` automatically (`metrics` feature) | the app, explicitly |
| Default bind | `--metrics-addr`, `0.0.0.0:9090` | `0.0.0.0:8080` |
| Implementation | hand-rolled over tokio, no axum | axum |
| Serves `/metrics` | yes | no |
| Serves `/metrics/manifest` | yes | no |

**The observability port -- the one the deployment contract advertises and
Prometheus scrapes -- is the METRICS server, not this one.** `ServiceRuntime`
never constructs `HttpServer`. An app that stands up only `HttpServer` on the
contract's `metrics_port` will answer the health probes and 404 the scrape.

The server respects the same `CancellationToken` as the rest of the runtime so
SIGTERM, or a console close or system shutdown on Windows, drains in-flight requests before exit.

---

## Mounted endpoints

What `build_router` mounts:

| Path | Wired by | What it returns |
| --- | --- | --- |
| `/livez` | on by default (`enable_health_endpoints`) | 200 while the process is alive |
| `/readyz` | same | 200 when ready and every check passes, else 503 |
| `/health/detailed` | `health` + `serde_json` | per-check JSON breakdown |
| `/config` | opt-in via `enable_config_endpoint` | JSON of every config section, secrets redacted |

`/livez` runs no dependency checks. A dependency being down never restarts the app. `/readyz` is ready when `ready_flag` is true and every registered check passes. `/config` dumps every registered config section as JSON, with secrets redacted.

NOT mounted here, whatever the feature set: `/metrics`, `/metrics/manifest`,
`/scaling/pressure`, `/memory/pressure`. Those belong to the metrics server --
see [../core-pillars/metrics.md](../core-pillars/metrics.md).

`HttpServerConfig::enable_metrics_endpoint` parses and does nothing until removal at GA. `enable_http2: false` serves HTTP/1 only.

---

## Usage

`ServiceRuntime` never builds an `HttpServer`, so an app that wants one
constructs and serves it itself:

```rust
use scalo::http_server::{HttpServer, HttpServerConfig};
use axum::{Router, routing::get};

let server = HttpServer::new(HttpServerConfig::default());
let app = Router::new()
    .route("/whoami", get(|| async { "my-app" }));

server.serve_with_shutdown(app, shutdown.cancelled_owned()).await?;
```

The probe and (opt-in) `/config` routes are merged onto your
router internally by `serve` / `serve_with_shutdown` / `serve_with_handle`
-- you only supply your own extra routes.

---

## Services

A `Service` is a set of routes with a name, for HTTP and gRPC alike: tonic's services turn into an axum router. It needs a transport feature that listens (`transport-http`, `transport-otlp` or `transport-grpc`). Serve one with `HttpServer::service`, or get it as a router from `mount` for a server of your own.

```rust
use scalo::http_server::{HttpServer, Refusal, Router, Service, State, Whole, post};

struct Hook { signature: SignedRequest }

impl Service for Hook {
    fn name(&self) -> &'static str { "hook" }
    fn routes(self: Arc<Self>) -> Router {
        Router::new().route("/hook", post(take)).with_state(self)
    }
}

async fn take(State(hook): State<Arc<Hook>>, whole: Whole) -> Result<(), Refusal> {
    hook.check(&whole.head.headers, &whole.body)?; // the bytes as they were sent
    let whole = whole.plain().await?;              // decompressed
    // ...
}

HttpServer::new(config).service(hook).service(grpc).serve(app).await?;
```

Everything else has a default to override:

| Method | What it says | Default |
| --- | --- | --- |
| `limits` | body size and time, request time, requests at once, memory budget, pressure governor | 10 MiB, 30 s, none, 10,000, 256 MiB, none |
| `sign_in` | who is calling, before the body is read. What it puts in the extensions reaches the handler | anyone |
| `caller` | the address logged with a rejected credential | the peer's |
| `refuse` | what a `Refusal` looks like to the sender | a gRPC status to a gRPC call, else an HTTP status and text |

A request runs through requests at once, `sign_in`, pressure and then the body. A handler that returns a `Refusal` gets the same form. `transport_backpressured_total` and `transport_message_too_large_total` count refusals under the service's name.

The limits on a body hold where the handler takes a `Whole`. A tonic service reads its own, so set `max_decoding_message_size` on it. The server's `max_body_bytes`, `request_timeout_ms` and cap on requests at once are for the plain router alone.

## Ready flag

The ready flag is an `Arc<AtomicBool>`, true from construction, that the server hands out via `ready_flag()`. Shutdown clears it, stops accepting and drains the open requests.

Kubernetes takes a terminating pod out of the endpoints, but requests still arrive for a few seconds. `run_app` and `install_signal_handler` keep serving through a [pre-stop delay](../core-pillars/shutdown.md) before they cancel the token, and `/readyz` keeps its answer. An app that passes its own shutdown future waits before it resolves.

```rust
let flag = server.ready_flag();
flag.store(false, Ordering::Release); // not ready until init completes
// ... init ...
flag.store(true, Ordering::Release);
```

### Graceful shutdown

`serve_with_shutdown` takes a `Future<Output = ()> + Send + 'static`, such as `shutdown_token.cancelled_owned()`. Once it resolves, the server drains open requests for up to `shutdown_timeout_ms`, then returns.

For test wiring or programmatic shutdown, `serve_with_handle` returns a `ShutdownHandle` you can call `.shutdown()` on plus a `ServerFuture` you await for the drain.

---

## TLS

With the `tls` feature the server terminates TLS itself. Its `tls` section is the `ServerTlsConfig` every server reads ([tls.md](tls.md)): profile, certificate and key from files or secrets, client CAs and client auth. It offers ALPN `h2` and `http/1.1` and re-reads its sources every `reload_interval_secs`, so a rotated certificate is served from the next handshake with no restart. A bad new certificate keeps the old one in service.

```yaml
http_server:
  bind_address: 0.0.0.0:8443
  tls:
    profile: cnsa2
    cert_file: /etc/tls/tls.crt
    key_file: /etc/tls/tls.key
```

For one certificate shared with other listeners, load a `ServerTls` and pass it in, with no `tls` section:

```rust
let tls = ServerTls::load_with(&shared_tls, ServerTlsOptions::http()).await?;
HttpServer::new(config.http_server).with_tls(tls).serve(app).await?;
```

`validate()` runs before anything binds, so the server never serves cleartext while its config asks for TLS. It rejects a `tls` section in a build without the `tls` feature, and the section together with `with_tls`. [tls.md](tls.md) covers sources, reload and the handshake metrics.

---

<a name="config-shape"></a>

## Config

```yaml
http_server:
  bind_address: "0.0.0.0:8080"
  request_timeout_ms: 30000
  max_connections: 10000          # in-flight requests, excess requests queue
  max_open_connections: 10000     # open sockets, excess closed at accept, 0 none
  header_read_timeout_ms: 30000   # HTTP/1: time to finish a request's headers. 0 none, and no idle limit
  keep_alive_timeout_ms: 75000    # time to sit with no request, or with a client that reads nothing
  max_body_bytes: 16777216        # 413 past this, 0 turns the cap off
  enable_health_endpoints: true
  enable_config_endpoint: false   # opt-in -- exposes redacted /config
  shutdown_timeout_ms: 30000
```

`max_body_bytes` applies to every route, so a handler that takes the body through a custom extractor or streams it is capped too. A declared `Content-Length` over the limit is answered 413 before the handler runs. A `tls` section turns on TLS, see [TLS](#tls).

A connection over `max_open_connections` is closed at accept and counted in `http_server_connections_closed_total{server, reason="over_limit"}`. A connection in its TLS handshake counts towards the limit. A drain past `shutdown_timeout_ms` cuts the connections left. An HTTP/1 client has `header_read_timeout_ms` to finish a request's headers from their first byte, and can take up to twice that. A connection with no request open closes after `keep_alive_timeout_ms`, and so does one whose client has stopped reading its answer. Keep it longer than the idle time of a load balancer in front (60 s on most), or the balancer can send a request as the server closes. A longer `header_read_timeout_ms` takes its place.

`.connections(..)` changes what the config has no key for:

```rust
use scalo::http_server::HttpServer;

let server = HttpServer::bind("0.0.0.0:8080").connections(|c| {
    c.nodelay = false;
    // Asked before any TLS handshake.
    c.admit(|address| address.ip().is_loopback());
});
```

A connection `admit` turns away counts `reason="not_admitted"`. With client certificates on, each request's extensions have the client's as an `Arc<PeerCertificate>` ([tls.md](tls.md)).

---

## API surface

The three `serve` methods differ in what stops the server: a signal, a future or a handle.

| Item | Purpose |
| --- | --- |
| `HttpServer::new(config)` | Build from explicit config |
| `HttpServer::bind(addr)` | Build with just a bind address |
| `.with_tls(ServerTls)` | Terminate TLS with a loaded `ServerTls` (`tls` feature) |
| `.connections(change)` | Change the `Connections` the config gives |
| `.serve(app)` | Run until SIGTERM or Ctrl-C, merging probe and config routes |
| `.serve_with_shutdown(app, shutdown)` | Run until the shutdown future resolves |
| `.serve_with_handle(app)` | Returns (`ShutdownHandle`, `ServerFuture`) |
| `.set_ready(bool)` | Toggle the ready flag |
| `.is_ready() -> bool` | Read the ready flag |
| `.ready_flag() -> Arc<AtomicBool>` | Hand out the flag for external coordination |
| `ShutdownHandle::shutdown()` | Trigger graceful shutdown from outside |

`.serve(app)` also stops on a console close or system shutdown on Windows.

## Checking a caller's credential

`scalo::http_server::inbound` checks the credential an inbound request carries, in constant time. `BearerTokens::verify` takes the `Authorization` value. `SignedRequest::verify` takes the signature header, the timestamp header, the method, the path as received and the body, for an HMAC-SHA256 over `<timestamp>.<METHOD> <path>.<body>`, and `pre_check` runs its header and timestamp checks before the body is read. Both return a `Rejection` labelled as `auth_failures_total{reason}`, and `record_rejection` counts one and logs the `auth.failure` event, the first of each reason in 10 s.

`require_signature` runs the `SignedRequest` checks as axum middleware, for a route that takes signed POSTs. It reads the body once and hands the verified bytes to the handler:

```rust
let intake = SignedIntake::new(SignedRequest::new(secret, Duration::from_secs(300)), "hook");
let app = Router::new()
    .route("/hook", post(hook))
    .layer(axum::middleware::from_fn_with_state(intake, require_signature));
```

The headers are `X-Signature` and `X-Timestamp` unless `SignedIntake::headers` names others. A request it turns down is a 401. A body over `SignedIntake::max_body_bytes` is a 413. Unset, the limit is that of a `DefaultBodyLimit` outside the middleware, else 2 MiB. The server's own `max_body_bytes` applies as well, so the lower one decides.

A signed request can be sent again until its timestamp is too old, so check the sender's own request id where a repeat does harm. The query and the other headers aren't signed, so the handler can't trust them. Use it on a fixed path. On one with a capture, someone who holds a signed request can move bytes between the end of the path and the start of the body.

The HTTP transport's `recv_auth` uses the same checks, see [../transport/backends-http.md](../transport/backends-http.md#receive-credentials-and-path-captures).

---

## Related

- [../core-pillars/health.md](../core-pillars/health.md) -- health probes semantics
- [../core-pillars/metrics.md](../core-pillars/metrics.md) -- `/metrics`
- [../core-pillars/metrics-manifest.md](../core-pillars/metrics-manifest.md) -- `/metrics/manifest`
- [../core-pillars/config-reload.md](../core-pillars/config-reload.md) -- `/config` endpoint
- [../core-pillars/shutdown.md](../core-pillars/shutdown.md) -- pre-stop, K8s drain flow
- [tls.md](tls.md) -- server TLS, certificate reload, the shared handshake helper
- [../runtime/service-runtime.md](../runtime/service-runtime.md) -- automatic wiring
- [../pipeline/scaling.md](../pipeline/scaling.md) -- `/scaling/pressure` endpoint

Source: [../../crates/scalo/src/sub/http_server/](../../crates/scalo/src/sub/http_server/)
