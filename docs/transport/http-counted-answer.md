# HTTP -- a counted answer

A proxy can answer 200 by itself, and an endpoint can answer it before it has stored anything. `stored_count` names two headers that close both gaps, on the sender and on the receiver.

```yaml
transport:
  output:
    http:
      stored_count: { sent_header: x-records-sent, stored_header: x-records-stored }
```

## The sender

Each request says how many records its body has in `sent_header`. Only a success with the same number in `stored_header` is `Ok`. With it set:

- Any other answer leaves the body to the next `failover` endpoint, and then holds the records. That covers a missing or different number, a 400 or 422, and a credential turned down.
- A 413 is `MessageTooLarge` as before, so [`StoreForward`](../pipeline/store-and-forward.md) and the other callers that halve a block still do.
- `link_fault()` is `Unconfirmed`, `Refused` or `Misconfigured` until a body is confirmed. An endpoint that turns one body down for good holds everything behind it, so alert on it.
- An outbound `drop` filter fails the build, because it answers `Ok` for a record that is never sent. So does a name that `headers`, `header_files`, `auth` or the protocol sets.

## The receiver

A request with `sent_header` is answered with the number of its records in `stored_header` once every one is released as delivered, dropped by a filter or dead-lettered. The receiver has to be armed with `acknowledgements` on. One that isn't sends no count, because its records are only in memory, and such a sender then sends them again for ever.

Give both sides the same `framing`. A body that reads as another number of records than `sent_header` says is a 413 and none of it is stored. That happens to an `ndjson` body whose first line isn't JSON, or that has an empty record in it. A caller that halves a block on a 413 then sends those records by themselves.

## Related

- [http.md](http.md) -- the sender's other settings and its status answers
- [otlp.md](otlp.md#a-counted-answer) -- the same setting on OTLP

Source: [../../src/transport/stored_count.rs](../../src/transport/stored_count.rs), [../../src/transport/http/send.rs](../../src/transport/http/send.rs).
