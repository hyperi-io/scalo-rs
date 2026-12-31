# HTTP -- a counted answer

A proxy can answer 200 by itself, and an endpoint can answer it before it has stored anything. With `stored_count` a bare 200 confirms nothing: the answer has to name the number of records stored, in one of two headers the setting names.

```yaml
transport:
  output:
    type: http
    http:
      endpoint: http://127.0.0.1:8080/ingest
      stored_count: { sent_header: x-records-sent, stored_header: x-records-stored }
  input:
    type: http
    http:
      listen: "127.0.0.1:8080"
      stored_count: { sent_header: x-records-sent, stored_header: x-records-stored }
      acknowledgements: { enabled: true }
```

A keyed record is posted to `/ingest/<key>`, so give the receiver `recv_path: "/ingest/{*key}"` and `recv_key_param: key` for those. That path answers 404 to a record with no key, and a 404 is held, so don't send both kinds to one receiver.

The two names must differ, neither may end in `-bin`, and both sides need the same two.

## The sender

Each request says how many records its body has in `sent_header`. Only a success with the same number in `stored_header` is `Ok`. A 202 isn't one unless `success_status` lists it, because a gateway can answer it before anything is stored. With it set:

- Any other answer but a 413 leaves the body to the next `failover` endpoint, and then holds the records. That covers a missing or different number, a 400 or 422, and a credential turned down.
- A 413 is `MessageTooLarge`, whatever `success_status` lists, so [`StoreForward`](../pipeline/store-and-forward.md) and the other callers that halve a block still do.
- `link_fault()` is `Unconfirmed` after a missing or different number and `Refused` after a 400 or 422, until a body is confirmed. A 202, a bad credential, a failed TLS handshake and a proxy's refusal are faults too ([http.md](http.md)). A busy endpoint (429, 5xx) sets none. One that turns a body down for good holds everything behind it, so alert on the fault and on how long records have waited.
- An outbound `drop` filter fails the build, because it answers `Ok` for a record that is never sent. So does a name that `headers`, `header_files`, `auth` or the protocol sets.

## The receiver

A request with `sent_header` is answered with the number of its records in `stored_header` once every one is released as delivered, dropped by a filter or dead-lettered. It doesn't start without `acknowledgements.enabled`, which HTTP has off by default. An app that builds the receiver itself also arms it, or no count is sent and the sender repeats its records for ever. Such an app answers with `release`, because `commit` does nothing over HTTP.

Give both sides the same `framing`: `single`, the default, or `ndjson`. The receiver starts with no other, because `lf` or `json_array` can read a record with a line break or a bracket in it as other records and still count them right.

A body that reads as another number of records than `sent_header` says is a 413 and none of it is stored. That happens to several records as `ndjson` whose first line isn't JSON or that have an empty line among them. A caller that halves a block on a 413 then sends those records by themselves.

By itself a record under `ndjson` is stored as it was sent, line breaks and all, with a newline after it. In a body of several, the blanks around each record are cut off, so send text that needs them as `single`. An empty record is a 413 by itself too, and so is one of blanks under `ndjson`. `StoreForward` sets those aside.

## Related

- [http.md](http.md) -- the sender's other settings and its status answers
- [otlp.md](otlp.md#a-counted-answer) -- the same setting on OTLP

Source: [../../crates/scalo/src/sub/transport/stored_count.rs](../../crates/scalo/src/sub/transport/stored_count.rs), [../../crates/scalo/src/sub/transport/http/send.rs](../../crates/scalo/src/sub/transport/http/send.rs).
