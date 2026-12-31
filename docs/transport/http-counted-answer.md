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

The two names must differ, neither may end in `-bin`, and both sides need the same two.

## The sender

Each request says how many records its body has in `sent_header`. Only a success with the same number in `stored_header` is `Ok`. A 202 isn't one unless `success_status` lists it, because a gateway can answer it before anything is stored. With it set:

- Any other answer leaves the body to the next `failover` endpoint, and then holds the records. That covers a missing or different number, a 400 or 422, and a credential turned down.
- A 413 is `MessageTooLarge`, whatever `success_status` lists, so [`StoreForward`](../pipeline/store-and-forward.md) and the other callers that halve a block still do.
- `link_fault()` is `Unconfirmed` or `Refused` until a body is confirmed, or one of the faults a sender without a count has. An endpoint that turns one body down for good holds everything behind it, so alert on it.
- An outbound `drop` filter fails the build, because it answers `Ok` for a record that is never sent. So does a name that `headers`, `header_files`, `auth` or the protocol sets.

## The receiver

A request with `sent_header` is answered with the number of its records in `stored_header` once every one is released as delivered, dropped by a filter or dead-lettered. It doesn't start without `acknowledgements.enabled`, which HTTP has off by default. An app that builds the receiver itself also arms it, or no count is sent and the sender repeats its records for ever. Such an app answers with `release`, because `commit` does nothing over HTTP.

Give both sides the same `framing`. A body that reads as another number of records than `sent_header` says is a 413 and none of it is stored. That happens to several records as `ndjson` whose first line isn't JSON or that have an empty line among them, and to a `json_array` with a bad element. A caller that halves a block on a 413 then sends those records by themselves.

By itself a record that isn't JSON is stored as the framing sent it: with a newline after it under `ndjson`, in brackets under `json_array`. An empty one is a 413 by itself too. So is one of blanks under `ndjson` or `json_array`, and one the framing reads as several, such as two lines of JSON. `StoreForward` sets those aside. Under `ndjson` a pretty-printed object is one record.

## Related

- [http.md](http.md) -- the sender's other settings and its status answers
- [otlp.md](otlp.md#a-counted-answer) -- the same setting on OTLP

Source: [../../crates/scalo/src/sub/transport/stored_count.rs](../../crates/scalo/src/sub/transport/stored_count.rs), [../../crates/scalo/src/sub/transport/http/send.rs](../../crates/scalo/src/sub/transport/http/send.rs).
