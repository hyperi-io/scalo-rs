# Services

A `Service` is a set of routes with a name, for HTTP and gRPC alike: tonic's services turn into an axum router. It needs `transport-http`, `transport-otlp` or `transport-grpc`. Serve one with `HttpServer::service`, or get it as a router from `mount` for a server of your own.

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
    let header = |name| whole.head.headers.get(name).and_then(|v| v.to_str().ok());
    // The bytes as they were sent.
    hook.signature.verify(header("x-signature"), header("x-timestamp"), "POST", "/hook", &whole.body)?;
    let whole = whole.plain().await?; // decompressed
    // Take whole.body, and hold whole.in_flight for as long as it's in memory.
    Ok(())
}

HttpServer::new(config).service(hook).service(grpc).serve(app).await?;
```

Everything else has a default to override:

| Method | What it says | Default |
| --- | --- | --- |
| `limits` | the `ServiceLimits` below | its own defaults |
| `sign_in` | who is calling, before the body is read | anyone |
| `caller` | the address logged with a rejected credential | the peer's |
| `refuse` | what a `Refusal` looks like to the sender | a gRPC status or an HTTP one |

What `sign_in` puts in the extensions reaches the handler. `ServiceLimits` holds the body's size (10 MiB) and time (30 s), the request's time (none), requests at once (10,000), the memory budget (256 MiB) and a pressure governor (none).

A request runs through requests at once, `sign_in`, pressure and then the body. A handler that returns a `Refusal` gets the same form. `transport_backpressured_total` and `transport_message_too_large_total` count refusals under the service's name.

The limits on a body hold where the handler takes a `Whole`. A tonic service reads its own, so set `max_decoding_message_size` on it. The server's `max_body_bytes`, `request_timeout_ms` and cap on requests at once are for the plain router alone.

## Records over gRPC

`RecordService::native` takes records from a `GrpcTransport` sender, and `RecordService::vector` from Vector's own `vector` sink (`transport-grpc-vector-compat`). An app writes one `RecordHandler` for both:

```rust
impl RecordHandler for Store {
    async fn take(&self, request: RecordRequest) -> Result<(), Refusal> {
        self.write(request.records).await.map_err(|_| Refusal::busy("not stored: send it again"))
    }
}

let store = Arc::new(Store::new());
HttpServer::new(config)
    .service(RecordService::native(Arc::clone(&store)))
    .service(RecordService::vector(store))
    .serve(app).await?;
```

What a sender does with each `Refusal`:

| `Refusal` | A `GrpcTransport` sender | Vector |
| --- | --- | --- |
| `busy` | sends it again, after `after` where it resends a batch | sends it again |
| `too_large` | halves a batch, and gives up a lone record as too large | drops the events |
| `invalid` | gives the records up | drops the events |
| `unauthenticated` | holds them | sends it again |

A message is 16 MiB at most and has 30 s to arrive, until `with_limits` says otherwise. tonic reads the message, so `budget` counts it from when it is whole. What it takes decoded, about three times its size and more where it is many small records, is reserved first: with no room the sender is told to try again. One the budget could never hold is `OUT_OF_RANGE`, or `RESOURCE_EXHAUSTED` to Vector, which then keeps the events and sends them again. Move `request.in_flight` out to keep the records counted after the answer. `with_max_entries` limits the records, headers and other list entries of a message (1,000,000). A `RecordService` lets anyone in. To sign senders in, wrap it: write `sign_in` and pass `name`, `limits`, `refuse` and `routes` on. One generic wrapper does for both protocols.

## Connections

`HttpServer::connections` changes how the server takes and closes connections:

| Field | Default | What it does |
| --- | --- | --- |
| `max_open` | `max_open_connections` | connections open at once, 0 for no limit |
| `headers` | `header_read_timeout_ms` | the time a client has for a request's headers |
| `idle` | `keep_alive_timeout_ms` | the time a connection stays open with no request |
| `http1` | on | serve HTTP/1 |
| `http2` | `enable_http2` | serve HTTP/2 |
| `max_streams` | 200 | requests open at once on an HTTP/2 connection |
| `max_requests` | no limit | requests answered at once on a connection |
| `ping` | never | how often an HTTP/2 client is asked if it is there |
| `ping_timeout` | 20 s | the time it has to answer |
| `nodelay` | on | `TCP_NODELAY` |

`Connections::admit` takes a function that turns a client's address away before any TLS handshake.

## Related

- [http-server.md](http-server.md) -- the server: probes, TLS, shutdown and config
- [../transport/backends-grpc-receiving.md](../transport/backends-grpc-receiving.md) -- the gRPC transport's own receiver
- [../transport/otlp-receiving.md](../transport/otlp-receiving.md) -- OTLP as a service

Source: [../../crates/scalo/src/sub/http_server/service.rs](../../crates/scalo/src/sub/http_server/service.rs)
