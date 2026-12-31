# Credential renewal and failures

`Cached` shares one credential renewal, or its failure, among concurrent callers. This page covers that policy for [auth.md](auth.md).

## Renewal and single-flight

`Cached::credential()` is the whole policy:

1. Load the held credential. Not yet due -- return it. One atomic load, a pointer clone, no allocation, no park.
2. Otherwise take the renewal lock and **re-check**: another task may have renewed while this one waited.
3. Otherwise exchange once, store the new credential whole, return it.

The lock is taken only on a miss. It is the async mutex because the wait it guards is the exchange. A cold source hit by a hundred callers at once mints once.

The held credential is an `ArcSwapOption`: read-mostly state swapped whole. A read takes no lock.

## When the exchange fails

A failure is shared the same way a credential is. The caller that ran the acquisition gets the original error. Every caller that waited on it gets `AuthError::Shared` with the same message and transient flag.

A failure that another attempt can't get past is then held for the failure backoff (a second by default, `with_failure_backoff` to change it). A caller inside that window gets `AuthError::Shared` without another exchange. A credential the endpoint just rejected isn't posted again by every caller in turn. A transient failure isn't held: an endpoint that was unreachable, out of time or answered 408, 429 or 5xx. The next caller tries again, because that is what a retry is for.

One acquisition is bounded by the exchange's timeout. The HTTP exchanges use their client's `timeout_secs` over every attempt it may make. They add `max_retry_interval_ms` for each retry. Any other `Exchange` gets 30 s unless it sets `timeout()`. A hung endpoint fails once and the waiters share that failure. It can't park each caller in turn for the full timeout.

A placement returns an acquisition failure whole, as `SignError::Auth`. The caller that ran a refused exchange can read the status off `AuthError::Refused`. Waiters and callers inside the backoff get `AuthError::Shared`, which holds the message and the transient flag but no status.

A transient failure has the retry loop re-sign and try again, whatever the method, because a request the signer could not sign never left. Any other refusal is final: it will be the same refusal next attempt.

Each `AuthError` variant is below, with whether the failure is transient.

| `AuthError` | Meaning | Transient |
| --- | --- | --- |
| `Unreachable` | The endpoint could not be reached, or the transport failed | yes |
| `TimedOut` | The acquisition missed the exchange's deadline | yes |
| `Shared` | A failure another caller's acquisition already reported | as the failure it reports |
| `Refused` | The endpoint answered with a non-2xx status | 408, 429 and 5xx yes, any other status no |
| `Malformed` | A 2xx answer that is not a credential | no |
| `Endpoint` | The token URL doesn't parse, or is neither `https` nor `http` on loopback | no |
| `Client` | The exchange's HTTP client could not be built | no |
| `Unavailable` | The consumer could not supply the credential | no |

`Shared` has the transient flag of the failure it reports. `Unavailable` covers a secret spec that didn't resolve.

`invalidate()` drops the held credential for the consumer that learns from a 401 that the provider revoked it early.

An error names the endpoint as scheme, host and path, never its query or userinfo. A refusal holds the status and the `error` and `error_description` fields of a JSON body, never the body. A token endpoint that echoes the form it was posted would otherwise put the client secret in the error text. Every consumer logs an error text. A `Debug` render of an exchange names its endpoint the same way and nothing it will post.

---

## Related

- [auth.md](auth.md) -- exchanges, placements and the response contract
- [http-client.md](http-client.md) -- the retry loop and the `RequestSigner` hook
- Source: [../../crates/scalo/src/sub/auth/](../../crates/scalo/src/sub/auth/)
