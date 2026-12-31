# Credentials: acquisition and placement

`auth` gets a credential and puts it on a request. It is the shared half
of provider authentication -- the caching, the renewal, the single-flight
gate, the token-response reading, and putting the credential in a header,
a query parameter or basic auth. It has no signing scheme and no
crypto dependency.

Feature: `auth`. Off by default. Pulls `http`, because an exchange is an
`HttpClient` call and a placement is its signing hook.

```toml
[dependencies.scalo]
version = "<version>"
features = ["auth"]
```

---

## The two halves

An exchange gets the credential and a placement puts it on the request, with `Cached` between them, and neither half knows about the other.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Credential acquisition and placement
    accDescr: An exchange obtains a credential once over one protocol. Cached holds and renews it under a single-flight lock. A placement puts the held credential on each request attempt, and the HttpClient retry loop sends it.

    exchange["Exchange"]
    cached["Cached"]
    placement["Placement"]
    client["HttpClient<br/>retry loop"]

    exchange -->|credential| cached
    cached -->|credential| placement
    placement --> client

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef core fill:#DCEBF7,stroke:#0072B2,stroke-width:2px,color:#0B2A3F
    class cached core
```

*Figure 1. L4 Detail -- Credential acquisition and placement. Cached holds, renews and single-flights the credential.* Up: [Other subsystems](README.md).

**Acquisition.** An `Exchange` obtains one credential, once, over one
protocol. It holds no state and does no caching. `Cached` wraps any
exchange and owns all of that.

**Placement.** A placement is a
[`RequestSigner`](http-client.md#signing-a-request) over a credential
source. It runs per attempt on the built request, so the credential on a
retry is the current one.

```rust
use std::sync::Arc;

use scalo::auth::{Cached, ClientCredentials, HeaderPlacement};
use scalo::http_client::HttpClient;
use scalo::sensitive::SensitiveString;

let http = Arc::new(HttpClient::from_cascade()?);
let source = Arc::new(Cached::new(
    ClientCredentials::new(
        &http,
        "https://idp.example/oauth2/token",
        "client-42",
        SensitiveString::new("resolved-by-the-consumer"),
    )?
    .with_scope("events:read"),
));

let resp = http
    .get_signed(
        "https://api.example/v1/events",
        &HeaderPlacement::bearer(Arc::clone(&source)),
    )
    .await?;
```

Share one `Arc<Cached<_>>` across every call site that wants the same
credential. A hit is an atomic load and a pointer clone: no lock, no
allocation and it never parks. [auth-renewal.md](auth-renewal.md) covers how `Cached` renews a credential and shares a failure.

---

## Exchanges

Every value an exchange holds arrives rendered. Templating, secret
resolution and per-deployment substitution happen in the consumer before
the exchange is built.

| Exchange | Protocol |
| --- | --- |
| `Static` | No I/O, a key held for the life of the process |
| `ClientCredentials` | OAuth2 client credentials (RFC 6749 s4.4) |
| `TokenPost` | A form POST of exactly the fields handed to it |
| `MetadataServer` | A GET, optionally behind a header |

`Static` holds a key the consumer resolved. `ClientCredentials` is a form POST of `grant_type`, `client_id`, `client_secret` and an optional `scope`. `TokenPost` is the generic form. `MetadataServer` can sit behind a header such as `Metadata-Flavor: Google`.

`TokenPost` has three constructors. `TokenPost::new` takes a form rendered once
and posts it unchanged on every exchange, renewals included, so it is for
a form that is safe to resend: a session login, a client secret.
`TokenPost::minted` takes a closure that renders the form for every
exchange, and it is the RFC 7523 path: a signed client assertion has
a single-use `jti` and a short `exp`, so each renewal needs a freshly
minted one. The consumer mints and signs it in the closure, so no JWT
library and no key parsing enters scalo.

The closure returns a future, awaited inside the exchange's
deadline, so a signer that calls a KMS or fetches its key over the
network holds no runtime thread while it waits:

```rust
use std::sync::Arc;

use scalo::auth::{AuthError, Cached, TokenPost};

let signer = Arc::new(kms_signer);
let source = Cached::new(TokenPost::minted(
    &http,
    "https://idp.example/oauth2/token",
    move || {
        let signer = Arc::clone(&signer);
        async move {
            let assertion = signer.sign_assertion().await.map_err(|_| {
                AuthError::Unavailable {
                    reason: "client assertion could not be signed".into(),
                }
            })?;
            Ok(vec![
                ("grant_type".into(), "client_credentials".into()),
                (
                    "client_assertion_type".into(),
                    "urn:ietf:params:oauth:client-assertion-type:jwt-bearer".into(),
                ),
                ("client_assertion".into(), assertion),
            ])
        }
    },
)?);
```

A signer with nothing to await wraps its result instead:

```rust
let source = Cached::new(TokenPost::minted(&http, token_url, move || {
    std::future::ready(render_assertion_form())
})?);
```

A render that cannot mint returns an `AuthError`, usually `Unavailable`,
and the exchange hands it back without posting anything. Fields added
with `with_form_field` ride along on both, ahead of the minted
ones.

## The client an exchange uses

The `HttpClient` handed to an exchange is the settings it takes, not the
client it calls on: it builds a second client from them, with two deliberate
differences.

- Redirects refused. reqwest resends the form and any custom header
  across a cross-origin hop, so a token endpoint that answers 307 would
  otherwise repost the client secret to whatever host it names.
- The POST retried only where it is safe to resend. `ClientCredentials` ALWAYS retries its POST, whatever the shared client's `retry_non_idempotent` says: a client-secret POST mints a new credential, so replaying it duplicates nothing. `TokenPost::new` retries only when the shared client's `retry_non_idempotent` is on, because a retry resends the form it posted. `TokenPost::minted` NEVER retries inside one exchange, whatever the flag says: a single-use assertion (an RFC 7523 `jti`) is refused on a second sight. A transient failure is left to the next acquisition instead, which mints a fresh assertion.

Everything else -- timeouts, schedule, user agent -- is the caller's.

A token endpoint must be `https`, or `http` on a loopback address for a
test fixture: `ClientCredentials::new`, `TokenPost::new` and `TokenPost::minted` reject
anything else rather than post a client secret in the clear. `MetadataServer` is
exempt, because every cloud serves its metadata over plaintext on a
link-local address. `TokenPost::minted_to` renders the URL with the form and applies the same rule on every exchange. `require_secure_endpoint`, `endpoint_name`, `exchange_deadline` and `scalo::tls::origins::Origins` are public for an exchange built outside this module.

## Reading a token response

`TokenReading` is the response contract, shared by all three:

- `access_token` is required, and anything else is a malformed response,
  named as such rather than cached as an empty credential.
- `expires_in` is read whether the provider sent it as a number or as a
  numeric string. Both are in the wild.
- A response with no `expires_in` is taken to last an hour
  (`TokenReading::with_expires_in_fallback` changes it) rather than
  renewing on every call.
- The renewal point is the lifetime less a 60 s margin
  (`TokenReading::with_renew_margin` changes it). A request
  signed now is not signed with a credential that expires in flight.
  Never less than half the lifetime, though: a margin at or over the
  lifetime would make every request its own serialised exchange.
- The lifetime is clamped to a month. A wire value near `u64::MAX`
  overflows the arithmetic outright, and a remote value that panics the
  process under the renewal lock is a remote kill.
- Named top-level fields ride along in `Credential::extra` -- a Salesforce
  `instance_url`, a provider's `resource` -- and nothing else does.
  The fields that are themselves credentials (`access_token`,
  `refresh_token`, `id_token`, `client_secret`) are refused: `extra` is
  read and rendered by consumers, and a second copy is a second leak.

---

## Placements

Each placement reads the held credential from a source and puts it on every attempt of a request.

| Placement | Puts the credential |
| --- | --- |
| `HeaderPlacement::bearer(source)` | `Authorization: Bearer <secret>` |
| `HeaderPlacement::new(name, prefix, source)` | `<name>: <prefix><secret>` |
| `QueryPlacement::new(name, source)` | `?<name>=<secret>` |
| `BasicPlacement::new(username, source)` | HTTP basic auth, credential as the password |

A header placement's prefix is empty for the providers wanting a bare key. A query placement appends the credential to the built URL, encoded. The URL a caller holds never has it.

A header placement marks its value sensitive, so the `http` crate's
`Debug` renders it as `Sensitive` wherever a request is formatted. A
query placement puts the credential on the request URL, which reqwest
keeps a copy of and renders on a transport error -- the retry loop
therefore strips that URL out of every error it returns.

Both follow a redirect: reqwest strips `Authorization` across a
cross-origin hop and strips neither a custom header nor the query. Sign
with a client built through `HttpClient::with_redirect_policy` and a
policy that rejects the hop, or allows only the same origin.

A consumer that reads the exchange and placements out of config rather than writing them
holds `AnyCredentialSource` and a `Vec<Placement<_>>`: one variant per
exchange and per placement, dispatched by a match, so a registry keyed by
provider name needs no vtable and no boxed future.

### Two headers, one exchange

A provider wanting two headers is two placements over one source. A
tuple is itself a signer, so this needs no new type and no `dyn`:

```rust
use reqwest::header::HeaderName;

let signer = (
    HeaderPlacement::new(HeaderName::from_static("dd-api-key"), "", Arc::clone(&source)),
    HeaderPlacement::new(HeaderName::from_static("dd-application-key"), "", Arc::clone(&source)),
);
let resp = http.get_signed(url, &signer).await?;
```

Both headers land on one request and cost one exchange.

---

## Renewal and failures

<a name="renewal-and-single-flight"></a><a name="when-the-exchange-fails"></a>[Renewal and single-flight](auth-renewal.md#renewal-and-single-flight) covers how `Cached` renews a credential. [When the exchange fails](auth-renewal.md#when-the-exchange-fails) covers how a failure is shared and which `AuthError` variants are transient.

---

## What stays with the consumer

- Templating and secret resolution. An exchange takes rendered
  values. Where they came from -- config, a vault, an env var -- is the
  consumer's business.
- Signing schemes. SigV4 and a request HMAC pull crypto crates in for
  the one consumer that needs them, so they stay there as further
  implementations of `RequestSigner` rather than as a dependency for
  every consumer that does not.
- The Kafka `OAUTHBEARER` token refresh callback. A credential source
  is the right input to it, but the callback itself belongs to the
  transport, not here.

---

## Related

- [auth-renewal.md](auth-renewal.md) -- renewal, single-flight and failures
- [http-client.md](http-client.md) -- the retry loop and the `RequestSigner` hook
- [secrets.md](secrets.md) -- where a resolved secret comes from
- [../feature-flags.md](../feature-flags.md) -- `auth`
- Source: [../../crates/scalo/src/sub/auth/](../../crates/scalo/src/sub/auth/)
