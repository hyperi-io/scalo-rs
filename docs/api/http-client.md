# HTTP client

`HttpClient` is the wrapping `reqwest::Client` you should use for every outbound HTTP call from a service. It retries every request through `backon`'s retry loop on the `scalo::backoff` schedule, owns a connection pool, emits the request metrics, and reads its config from the cascade.

Use this rather than rolling a `reqwest::Client` per call site -- the
retry policy, the `Retry-After` handling and the metrics all come with
it.

---

## Usage

```rust
use scalo::http_client::HttpClient;

let client = HttpClient::from_cascade()?;

let resp = client.get("https://api.example/v1/things").await?;
let body: ThingList = resp.json().await?;

// JSON helpers handle serialise + content-type:
let created: Thing = client.post_json("https://api.example/v1/things", &payload).await?.json().await?;
```

`from_cascade()` reads the `http_client.*` config section and is the
canonical way to build the client. Pass an explicit `HttpClientConfig`
only when you need a per-call-site variant (a longer timeout for a large
transfer, say).

---

## What the retry loop gives you

- Retry on the transient set only: 408, 429, 500, 502, 503, 504, plus connect and timeout failures. Any other 4xx returns immediately. The first wait is `min_retry_interval_ms`, doubled on each retry with +/-20% jitter, and no wait passes `max_retry_interval_ms`.
- Idempotent methods only by default. GET, HEAD, PUT, DELETE and
  OPTIONS are replayable, and POST and PATCH need
  `retry_non_idempotent: true`, which is for endpoints that dedupe. A
  request the signer could not sign never left, so a transient signing
  failure is retried whatever the method.
- `Retry-After` honoured in preference to the exponential schedule,
  capped at `max_retry_interval_ms`. The cap matters: a throttled
  downstream can legally advertise hours, and taking that whole parks
  the request inside the retry loop. It paces the attempts `max_retries`
  grants and never adds one, so a downstream answering 429 plus
  the header on every attempt still ends the loop.
- The last response returned once retries are exhausted, even a 5xx,
  so the caller can read the status and body rather than getting a
  transport error.
- Request metrics per method: `http_client_requests_total`,
  `http_client_duration_seconds`, `http_client_retries_total`. A request
  counts as `status="success"` only when the final answer is a 2xx, so a 5xx
  returned once the retries are spent counts as `status="error"`.
- No request URL on an error. reqwest keeps a copy of the URL and
  renders it, and a credential placed in the query is inside that URL,
  so the loop drops it from every error it returns.

---

## Signing a request

`RequestSigner` is the hook that puts a credential on a request. It runs
on the built `reqwest::Request` -- after the body and query are final,
before the request is sent -- and it runs again on every attempt.

That ordering is the point. A signature that covers the body or the
query can only be computed once they are final, and a per-request nonce,
a timestamp or a token that expired between attempts has to be
regenerated rather than replayed.

```rust
use reqwest::header::HeaderValue;
use scalo::http_client::{RequestSigner, SignError};

struct StampSigner;

impl RequestSigner for StampSigner {
    async fn sign(&self, request: &mut reqwest::Request) -> Result<(), SignError> {
        let stamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| SignError::with_cause("clock is before the epoch", e))?;
        let value = HeaderValue::from_str(&stamp.as_secs().to_string())
            .map_err(|e| SignError::with_cause("stamp is not a header value", e))?;
        request.headers_mut().insert("x-stamp", value);
        Ok(())
    }
}

let resp = client.get_signed("https://api.example/v1/things", &StampSigner).await?;
```

Signers are passed per call and taken by generic, not stored on the
client: `async fn` in a trait is not object safe, so there is no `dyn`
form, and the client is shared by every call site in a service. A list
of placements is a tuple -- `(A, B)`, `(A, B, C)` and `(A, B, C, D)` are
signers themselves, applied left to right.

The unsigned methods are the same loop with `Unsigned` in place of a
signer, so there is one retry path and not two.

For the credential itself -- a token exchange, a metadata server, a
static key, and where to put it -- see [auth.md](auth.md). A placement
from there reports an acquisition failure as `SignError::Auth` with the
`AuthError` whole, so the status of a refusal is there to match on. A
signing scheme with its own crypto dependencies (SigV4, a request HMAC)
belongs in the consumer as one more implementation of this trait, and
reports through `SignError::Failed` -- `retryable()` when another
attempt could get past it.

---

<a name="config-shape"></a>

## Config

```yaml
http_client:
  timeout_secs: 30
  connect_timeout_secs: 10
  read_timeout_secs: 15
  max_retries: 3
  min_retry_interval_ms: 100
  max_retry_interval_ms: 30000
  retry_non_idempotent: false
  user_agent: "my-app/1.0"
  origins: ["https://api.example.com"]
  tls:
    profile: cnsa2
```

`max_retries: 0` disables retries. `user_agent` unset leaves reqwest's
own default.

`read_timeout_secs` ends a response whose next bytes take longer than that to arrive, and each read resets it. Unset, only `timeout_secs` bounds a stalled body.

`tls` is the client section every scalo TLS client reads ([tls.md](tls.md), [../tls-profiles.md](../tls-profiles.md)), minus `server_name`: the URL's host is the name checked. The client builds it when created, so `trust: bundle` needs its CA files by then. With `trust: native`, no root store and no `ca_paths` the client still builds, and every `https` server is untrusted. On Linux `trust: platform` fails the build there.

The client takes the machine's proxy from `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY` and `NO_PROXY` as reqwest does, except that a loopback address (`127.0.0.0/8`, `::1` or `localhost`) is always reached directly, never through a proxy.

`origins` lists the scheme, host and port the client reaches, written as URLs. A request or redirect to any other origin fails with `HttpError::Origin` before it connects. A `tls.exception` needs `origins`, so the widened handshake reaches only those hosts, and the build fails without them. Empty means any origin. `.client()` skips the request check, but its redirects still stop at `origins`.

Redirects are not in the config: they are a property of what the client
is for, so they are set where it is built.
`HttpClient::with_redirect_policy(config, policy)` takes any
`reqwest::redirect::Policy`, and `new(config)` is that with reqwest's
default. reqwest strips `Authorization` on a cross-origin hop but can forward
the body, the query and any custom header across it, so a client whose
calls are signed with a provider's own header -- or with a query
parameter -- should refuse the hop (`Policy::none()`) or allow only the
same origin. The token exchanges in [auth.md](auth.md) build themselves
such a client, and a client that only downloads keeps the default.

---

## API surface

Every request method but `.client()` keeps the retry loop and the request metrics.

| Item | Purpose |
| --- | --- |
| `HttpClient::new(config)` | Build from explicit config |
| `HttpClient::with_redirect_policy(config, policy)` | Build from explicit config and a redirect policy |
| `HttpClient::from_cascade()` | Build from the `http_client` config section |
| `.get(url)` | GET request |
| `.get_with(url, f)` | GET with the builder decorated by `f` |
| `.get_signed(url, signer)` | GET, signed on each attempt |
| `.send_signed(method, url, body, f, signer)` | Any method, raw body, signed per attempt |
| `.send_signed_with(method, url, body, f, signer, opts)` | `send_signed` with the hooks of a `SendOptions` |
| `.post_json(url, &body)` | POST with JSON body and content-type |
| `.put_json(url, &body)` | PUT with JSON body |
| `.delete(url)` | DELETE request |
| `.client() -> &reqwest::Client` | The underlying `reqwest::Client` |
| `.config() -> &HttpClientConfig` | Read back the effective config |
| `require_secure_url(url, allow_insecure)` | Refuse a plaintext URL off loopback, with an opt-in |

`with_redirect_policy` takes any `reqwest::redirect::Policy`. `.get_with` decorates the builder with `f` (headers, query) and keeps retry and metrics, unlike `.client()`. `.get_signed` has `signer` put the credential on each attempt. `.send_signed` takes any method and a raw body, decorates it with `f` and signs per attempt. Its retries follow the method. `.client()` serves requests the helpers don't cover, with no retry and no metrics.

`SendOptions` holds the hooks of `.send_signed_with`, each off by default, and `.send_signed` is the call with none. `.observe` is called after each attempt sent, with its number, time, and status and headers or error. `.classify` is called with the status, headers and first `body_limit` bytes (16 KiB) of every non-2xx answer, and answers `Retry`, `Stop` or `Default`: `Retry` follows the same backoff, `Retry-After`, replay rule and `max_retries` as any retry, and an answer it lets through carries only that much body. `.ignore_statuses` lists statuses returned at once, never retried or classified, and counted as a success in `http_client_requests_total`. A rate limit is awaited before the call, and a header's metric is set in the observer.

`require_secure_url` accepts `https`, or `http` on `localhost`, 127.0.0.0/8 (as IPv6 too) or `::1`, and returns `InsecureEndpoint` for anything else. With `allow_insecure` it takes any URL that parses. The error never holds the URL, so a credential in the query stays out of the log.

---

## When to use which

`HttpClient` covers every row except a webhook receiver and gRPC.

| Need | Use |
| --- | --- |
| Outbound HTTP from a service | `HttpClient` -- always |
| A credential on the request | `.get_signed` / `.send_signed` |
| A signature over the body or query | A `RequestSigner` |
| Streaming download | `.get(...)`, then `response.chunk()` in a loop |
| A whole body from a peer you don't trust | `.get(...)`, then `read_capped(response, limit)` |
| Webhook receiver | Different concern: [HTTP-SERVER](http-server.md) |
| gRPC | Different concern: [backends](../transport/backends.md) |

The credential's placement comes from [auth.md](auth.md). A `RequestSigner`'s hook runs after the request is built. A streaming download's body streams. The retry still applies to the request. `scalo::response_body::read_capped` refuses a body that declares or reads past `limit` bytes.

---

## Related

- [auth.md](auth.md) -- credential acquisition and the placements that sign with it
- [http-server.md](http-server.md) -- sibling for inbound HTTP
- [../core-pillars/metrics.md](../core-pillars/metrics.md) -- the request metrics
- [../feature-flags.md](../feature-flags.md) -- `http`
- Source: [../../crates/scalo/src/sub/http_client/](../../crates/scalo/src/sub/http_client/)
