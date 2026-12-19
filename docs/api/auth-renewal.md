# Credential renewal and failures

`Cached` renews a credential once for every caller and shares a failure the same way. This page covers that policy for [auth.md](auth.md).

## Renewal and single-flight

`Cached::credential()` is the whole policy:

1. Load the held credential. Not yet due -- return it. One atomic load, a pointer clone, no allocation, no park.
2. Otherwise take the renewal lock, and **re-check**: another task may have renewed while this one waited.
3. Otherwise exchange once, store the new credential whole, return it.

The lock is taken only on a miss, and it is the async mutex because the wait it guards is the exchange itself. A cold source hit by a hundred callers at once mints once.

The held credential is an `ArcSwapOption`: read-mostly state swapped whole, so a read takes no lock.

## When the exchange fails

A failure is shared the same way a credential is. The caller that ran the acquisition and every caller that waited on it report the same failure. A refusal is then held for the failure backoff (a second by default, `with_failure_backoff` to change it), so a credential the endpoint has just rejected is not posted again by every caller in turn. A transient failure is not held -- an endpoint that was unreachable, out of time, or answered 408, 429 or 5xx -- so the next caller tries again, because that is what a retry is for.

One acquisition is bounded by the exchange's timeout, so an endpoint that accepts the connection and then says nothing cannot park each caller in turn for the full timeout.

A placement hands the failure to the retry loop whole, as `SignError::Auth`, so a caller matching on `HttpError::Sign` can read the status of a refusal off it. A transient failure has the loop re-sign and try again, whatever the method: a request the signer could not sign never left. Any other refusal is final: it will be the same refusal next attempt.

Each `AuthError` variant is below, with whether the failure is transient.

| `AuthError` | Meaning | Transient |
| --- | --- | --- |
| `Unreachable` | The endpoint could not be reached, or the transport failed | yes |
| `TimedOut` | The acquisition missed the exchange's deadline | yes |
| `Shared` | The acquisition this caller waited on failed | as the failure it reports |
| `Refused` | The endpoint answered with a non-2xx status | 408, 429 and 5xx yes, any other status no |
| `Malformed` | A 2xx answer that is not a credential | no |
| `Endpoint` | The token URL can't be used (not https or loopback) | no |
| `Client` | The exchange's HTTP client could not be built | no |
| `Unavailable` | The consumer could not supply the credential | no |

`Shared` carries whether the failure it reports was transient. `Unavailable` covers a secret spec that did not resolve.

`invalidate()` drops the held credential for the consumer that learns from a 401 that the provider revoked it early.

An error names the endpoint as scheme, host and path -- never its query or userinfo -- and a refusal holds the status plus the `error` and `error_description` fields of a JSON body, never the body itself. A token endpoint that echoes the form it was posted would otherwise put the client secret in the error text, and an error text is the one thing every consumer logs. A `Debug` render of an exchange names its endpoint the same way and nothing it will post.

---

## Related

- [auth.md](auth.md) -- exchanges, placements and the response contract
- [http-client.md](http-client.md) -- the retry loop and the `RequestSigner` hook
- Source: [../../src/auth/](../../src/auth/)
