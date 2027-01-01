# HTTP -- sending and body framing

The HTTP sender POSTs records to `endpoint`, and to `failover` endpoints in order when it can't. Every key is opt-in. The defaults post one record per request as `application/octet-stream`, refuse redirects and use no proxy. The receive side splits bodies by the same `framing` ([below](#receiving-body-framing)). Its other keys, and the shared ones, are in [backends-http.md](backends-http.md).

```yaml
transport:
  output:
    type: http
    http:
      endpoint: "https://intake.example/v1/ingest"
      failover:
        - url: "https://intake-dr.example/v1/ingest"
          auth: { type: bearer, token: "${DR_TOKEN}" }   # unset uses `auth` below
      auth: { type: basic, username: svc, password: "${INTAKE_PASSWORD}" }
      headers: { X-Tenant: acme }
      user_agent: "my-app/1.4"
      framing: { type: json_wrapped, key: events }        # default single
      compression: {codec: gzip}                          # gzip or zstd, default none
      success_status: [200, 201, 204]                     # default any 2xx
      proxy: system                                       # none (default), system or a URL
      follow_redirects: false                             # default false
      max_retry_after_ms: 60000
      send_timeout_ms: 30000
```

## Credentials and headers

- `auth` is `none`, `basic` (`username`, `password`), `bearer` (`token`) or `api_key` (`header`, `key`). A `failover` entry with its own `auth` sends that one instead.
- `user:password@` in an endpoint URL is basic auth, and an endpoint with both that and `auth` is refused at build.
- `headers` go on every request. Their values are secrets, like passwords and tokens: they serialise as `***REDACTED***`, are marked sensitive on the request, and never appear in `Debug`, an error or a log. A header the sender sets itself (`Content-Type`, `Content-Encoding`, the `auth` header) wins over one of the same name here. Env vars can't name a header with a `-` in it, so set `headers` in a file.
- `header_files` names a header, the file its value is in and text to put before it, such as `Authorization: {path: /run/secrets/token, prefix: "Bearer "}`. A send reads the files again every `reload_interval_secs` (30), and when an endpoint answers 401 or 403. The records then go with the new value at the next send. While any of the files can't be read, every header keeps its last value, logged once for each reason. `HttpTransport::builder(&config).header_reader(read)` reads them with the app's own function, for a file that holds more than the token. A name in `header_files` can't be in `headers` or `auth` too, or be one the sender sets itself.
- `user_agent` unset sends no `User-Agent`.
- Logs, errors and `Debug` show each URL without its user name, password and query.

<a name="request-body"></a>

## Request URL and body

A record's key goes below the endpoint's path, split at each `/`. Tabs and line breaks in it are dropped, its other characters are escaped and `.` and `..` segments are left out, so a key can't reach another path or add a query.

`framing` is any [framing](framing.md) by name: `ndjson`, `json_array`, `json_wrapped` (records under `key`), `json_concat`, `single`, or one an app registered with `register_framing`. The body's `Content-Type` is the framing's. A block becomes one body per run of records with the same key, posted to `{endpoint}/{key}`. `single` posts each record as its own request.

An app's own framing is a `Framing` registered by name at startup, then named in config. The [framing guide](framing.md) has a worked example, and this one posts records as a JSON-lines array under a `data` key that also carries a count:

```rust
use std::sync::Arc;
use scalo::framing::{Framing, register_framing};

#[derive(Debug)]
struct Counted;

impl Framing for Counted {
    fn content_type(&self) -> &'static str {
        "application/json"
    }
    fn appends(&self) -> bool {
        false
    }
    fn encode(&self, records: &[&[u8]], out: &mut Vec<u8>) -> usize {
        out.extend_from_slice(format!("{{\"count\":{},\"data\":[", records.len()).as_bytes());
        for (i, record) in records.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(record);
        }
        out.extend_from_slice(b"]}");
        records.len()
    }
}

register_framing("counted", Arc::new(Counted))?;
// transport.output.http.framing: { type: counted }
```

`compression` compresses each body and sends the codec as `Content-Encoding`: `gzip` (level 6 unless `level` is set) or `zstd` (level 3). The receiver must decode it, as scalo's own HTTP receive side does ([backends-http.md](backends-http.md#receive-limits)). LZ4 and snappy have no HTTP content coding, so they are refused at build. See [../compression.md](../compression.md).

## Receiving: body framing

On the receive side `framing` splits each body into records. `single`, the default, queues the body as one record. Each record is a slice of the body as sent, never parsed and written back, so an integer wider than `u64` arrives intact. A body's records are queued together or not at all. Each record of a body that was split holds the memory of its queued message in `max_in_flight_bytes` too.

- `json_array`: one record per element, when every element parses. An array nested deeper than 65, one holding an element that doesn't parse or anything after its `]`, and a body that is not an array stay one record, for the consumer's parser to refuse. `[]` is answered 200 and queues nothing.
- `ndjson`: one record per non-blank line, trimmed, when there are two or more and the first is a whole JSON value. A pretty-printed object, a first line that is not JSON or nests deeper than 64, and a single line stay one record. A later bad line is a record of its own.
- `json`: receive only, for a path that takes both formats. A body splits as `json_array`, and one that doesn't splits as `ndjson`, so lines that are each an array split too. A sender built with it is refused.
- Any other framing, an app's own included: the records it decodes. A body it can't decode, or that holds an oversize or malformed item, stays one record.

A body of more than 100000 records is 413, with a text body naming the cap, and nothing of it is queued, so its sender retries it smaller. A scalo sender reads that 413 as `MessageTooLarge`.

## Answers, failover and the deadline

Each status maps to an answer, and the answer tells the caller what to do with its records.

| Status | Answer | The caller |
| --- | --- | --- |
| one in `success_status`, or any 2xx when it is empty | `Ok` | releases the records |
| 400, 413, 422 | `Reject` (413 as `MessageTooLarge`) | dead-letters them, never resends |
| 408, 429, 5xx, a 2xx not in `success_status` | `RetryAfter(wait)` from `Retry-After`, else `Backpressured` | sends them again |
| any other 3xx or 4xx | `Fatal(Config)` | keeps them until the endpoint or its credential is fixed |

- A refused, reset or timed-out connection is `Backpressured`. A request that can't be built is `Reject`.
- A failed TLS handshake (an untrusted or misnamed certificate, a key off `tls.pin_sha256`, a client certificate the endpoint turns away, no version, suite or group in common) is not retried. When no other endpoint takes the body or is worth a retry, the answer is `Fatal(Config)` naming the `TlsFailure`.
- `Retry-After` is taken in seconds or as an HTTP date, capped at `max_retry_after_ms`. A past date waits nothing. A `max_retry_after_ms` of 0 leaves the caller's own schedule in charge.
- A listed 202 counts as stored. Left out of the list, it is sent again, because accepted isn't stored. When no endpoint stores a body, `link_fault()` answers `ProxyRefused` if the proxy rejected a tunnel, else why the first endpoint that turned it down did, such as `StatusNotStored(202)`, or `Misconfigured` for a `Fatal(Config)` status or a failed TLS handshake. A busy endpoint sets no fault. The log names the fault, again when it or its status changes, and a stored send clears it. `is_healthy()` leaves it out, because a service fed by push gets nothing to send once it isn't ready.

`stored_count` makes an endpoint say how many records it stored, and takes no other answer as `Ok`. A 400, a 422 and each status that is `Fatal(Config)` above, unless `success_status` lists it, then hold the records to be sent again ([http-counted-answer.md](http-counted-answer.md)).

Each body goes to `endpoint`, then each `failover` endpoint in order, starting from `endpoint` on every send. The first `Ok` or `Reject` is the answer. When every endpoint fails, a busy or unreachable one anywhere makes the answer a retry, with the longest `Retry-After` any gave, and otherwise it is `Fatal(Config)` naming each endpoint and its status. The endpoints are one destination, so a receiver that drops repeats by record id sees the same ids from each.

`send_batch_by(records, deadline)` answers by `deadline`. Each request's timeout is an equal share of the time left between the endpoints still to try, so a hung first endpoint leaves the next one its turn. `send` and `send_batch` give each body `send_timeout_ms` of its own instead. A deadline that passes is `Backpressured`: the records may have arrived, and are sent again.

## Proxy, redirects and logs

- `proxy: none`, the default, connects directly whatever `HTTP_PROXY` says. `system` takes `HTTPS_PROXY`, `HTTP_PROXY`, `ALL_PROXY` and `NO_PROXY` from the environment, then fills what they leave unset from the machine WinHTTP proxy on Windows (`netsh winhttp set proxy`) or the System Settings proxies on macOS. With `system`, a loopback target (`127.0.0.0/8`, `::1` or `localhost`) is always dialled directly. A URL sends every request through that proxy, and `user:password@` in it is basic proxy auth, never logged.
- Only an `http://` proxy is taken. An https endpoint goes through a CONNECT tunnel. A CONNECT the proxy refuses is `Backpressured`, so the batch is held and sent again: the proxy's policy is the operator's to fix and the records are fine, and many proxies allow CONNECT to port 443 only. Each refusal adds to `transport_proxy_refused_total`, the first of a run is logged with the proxy's status and the endpoint's port, and `is_healthy()` and the `transport:http` health check report not-ready until that endpoint answers one or a send is stored. The gRPC transport takes the same `proxy` key.
- Redirects are rejected: a 3xx is `Fatal(Config)`, and the `Location` is never requested. `follow_redirects: true` follows up to 5 redirects, 307 and 308 alone because they send the body again, within the endpoint's own scheme, host and port, so a credential never goes to a host the config didn't name. A 301, 302 or 303 is `Fatal(Config)`, because following it would drop the body. A 3xx that isn't followed counts as delivered when `success_status` lists it, though the endpoint stored nothing, so list none.

- `info` once at build: the endpoints, the `auth` kind, the header names, framing, compression, proxy kind and redirect setting.
- `warn` per endpoint that fails a body, except an unlisted 2xx, which only counts in `transport_backpressured_total`.
- `error` when no endpoint takes a body for a reason a retry won't fix, `debug` per body delivered, `trace` per record framed.
- `transport_sent_total` counts records, `transport_sent_bytes_total` bytes on the wire, `transport_backpressured_total` and `transport_send_errors_total` endpoint answers, and `transport_send_duration_seconds` each request.

## Connect resolver

`HttpTransport::builder(&config).resolver(Arc::new(routes)).start()` takes a `ConnectResolver`, asked at every connect where to dial an endpoint's host in place of DNS. It's code, not config, because the address is the app's runtime state. TLS still sends and checks the endpoint's host name, and `Host` names it.

- An endpoint that names a port other than its scheme's default is dialled at that port, otherwise at the answer's port, or the scheme's default when that is 0. An IP address host is dialled as written.
- A host the resolver has no answer for fails that endpoint, and the batch is sent again.
- The sender keeps no idle connection, so a changed answer takes the next request, at the cost of a TCP and TLS handshake each.
- A `proxy` other than `none` fails the build, since the proxy looks the name up itself.

The gRPC and syslog transports' builders take the same resolver ([backends-grpc.md](backends-grpc.md#connect-resolver), [syslog-failures.md](syslog-failures.md#connect-resolver)).

Source: [../../crates/scalo/src/sub/transport/http/send.rs](../../crates/scalo/src/sub/transport/http/send.rs), [../../crates/scalo/src/sub/transport/http/split.rs](../../crates/scalo/src/sub/transport/http/split.rs), [../../crates/scalo/src/sub/transport/resolver.rs](../../crates/scalo/src/sub/transport/resolver.rs).

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

<a name="body-shape"></a>The request body section is now [Request URL and body](#request-url-and-body).
