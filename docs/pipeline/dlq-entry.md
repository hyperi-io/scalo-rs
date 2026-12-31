# DLQ Entry

The JSON object the [DLQ](dlq.md) writes for each dead letter, and the cap on its payload.

---

## Entry format

Each entry is one JSON object, a DFE event a loader can land in a DLQ table:

```json
{
  "timestamp": 1762740000000,
  "service": "loader",
  "reason": "invalid IP address 'lambda.amazonaws.com'",
  "attempts": 0,
  "destination": "acme.aws_cloudtrail",
  "source": {"topic": "dfe.aws-cloudtrail_land", "partition": 0, "offset": 42},
  "_org_id": "acme",
  "_source": "aws-cloudtrail",
  "_json": {"_org_id": "acme", "_source": "aws-cloudtrail", "sourceIPAddress": "lambda.amazonaws.com"}
}
```

- A payload that is one whole, valid JSON object, at most 63 levels deep, goes under `_json` trimmed, with the line breaks between its tokens turned to spaces so a file line holds one entry. Its `_org_id`, `_source`, `_timestamp_received` and `_tags` are copied beside it. The entry then nests at most 64 deep, which a loader parses.
- Any other payload goes under `_raw`, byte for byte: valid UTF-8 as text, unless its JSON escapes would make it longer than base64, and binary or truncated bytes as base64 with `"_raw_encoding": "base64"`.
- A deeper object keeps its header and adds `"_raw_reason": "depth"`. A truncated object keeps the header fields read before the cut. A header value nested past 63 levels, or one that would push the payload and header past the [payload cap](#payload-cap), is left out and named in `header_dropped`.
- `timestamp` is when the entry was made, in epoch milliseconds. `truncated`, `original_bytes`, `header_dropped`, `destination` and `source` appear only when set.

---

## Payload cap

A file and an HTTP backend keep every payload whole. Kafka takes no entry over its `message.max.bytes`, and a dead letter is often in the DLQ because it was too large. Kafka is given at most 512 KiB of a payload (`DEFAULT_MAX_PAYLOAD_BYTES`). Where the entry would still be over the producer's ceiling, it is given 5/8 of that ceiling, still at most 512 KiB, with the copied headers inside it. A number in `max_payload_bytes` replaces both rules on every backend (below).

| Backends | Kept |
| --- | --- |
| Kafka alone | The cut entry |
| Kafka with a file or HTTP backend, in any mode | The whole entry in the other backend, and the cut one in Kafka if the broker takes it |

In a cascade the whole entry goes to the next backend first. Once that holds it, a cut one the broker never acks is no loss and isn't handed on. When no other backend takes the entry, the cut one in Kafka is all that is kept. The write succeeds with a WARN if Kafka takes it, and fails if not.

`write_confirmed` fails instead while no other backend can take the whole entry, before it gives Kafka any of the batch, so a caller holds its source and tries again. It keeps the cut entry alone in one case: HTTP is the only other backend and answers 413 to that entry by itself. A backend that didn't start is no other backend: Kafka alone cuts the entry and answers `Ok`, so alert on `dlq_backend_start_failures_total`.

A number in `max_payload_bytes` cuts a longer payload to that length on every backend instead, and `null` cuts none. A cut entry has `"truncated": true` and `"original_bytes"`, its length before the cut. Each cut counts in `dlq_payload_truncated_total`, so an entry cut again for a retry counts again.

The copied header shares the limit with the payload, whole or cut. A payload that fits keeps all its bytes and the header values take what is left, so a header copy is dropped before a payload that fits is cut. 512 KiB base64'd is 699,052 bytes, under Kafka's and librdkafka's default `message.max.bytes`, and `_raw` never takes more than the base64 of its payload, so an entry's payload and header stay within that, its other fields aside.

---

## Related

- [dlq.md](dlq.md) -- the backends and the `max_payload_bytes` key
- [dlq-delivery.md](dlq-delivery.md) -- `cap`, `refusal` and `screen`
- [`../../crates/scalo/src/sub/dlq/entry.rs`](../../crates/scalo/src/sub/dlq/entry.rs) -- `DlqEntry`, `DlqSource`
