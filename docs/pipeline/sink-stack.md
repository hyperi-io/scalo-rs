# Sink-stack (outbound control stack)

`sink-stack` wraps any `TransportSender` so every outbound sink gets timeout, concurrency limiting, load-shedding, rate-limiting and retry/backoff for free, without each sink re-deriving them. It is opt-in (`sink-stack` feature) and every knob defaults to behaviour-preserving values, so wrapping a sender with the default config changes nothing until you turn a control on.

The controls are not independent: their **order** decides what a timeout covers, and it differs between the two concurrency modes.

## Layer order

Composed with tower's `ServiceBuilder`, outer to inner: under the static cap the timeout wraps the concurrency gate, and under ARC the adaptive limiter wraps the timeout.

```mermaid
flowchart TB
    accTitle: L4 Detail -- Sink stack layer order
    accDescr: Under the static concurrency cap an attempt passes load-shed when it is on, rate-limit, timeout and the concurrency limit before the sender. Under adaptive request concurrency it passes load-shed when on, rate-limit, the adaptive AIMD limiter and the timeout before the sender.

    subgraph fixed["Static concurrency cap, default"]
        direction LR
        f_shed["load-shed"] --> f_rate["rate-limit"] --> f_timeout["timeout"] --> f_limit["concurrency<br/>limit"] --> f_sender["sender"]
    end
    subgraph arc["Adaptive request concurrency, opt-in"]
        direction LR
        a_shed["load-shed"] --> a_rate["rate-limit"] --> a_aimd["adaptive<br/>AIMD"] --> a_timeout["timeout"] --> a_sender["sender"]
    end
    fixed ~~~ arc

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
    classDef group fill:none,stroke:#64748B,stroke-width:1px,stroke-dasharray:2 4
    class fixed,arc group
```

*Figure 1. L4 Detail -- Sink stack layer order. Load-shed is there only with `load_shed: true`, and the bytes leave at the sender.* Up: [L4 Detail -- Pipeline stages](README.md).

The difference that bites: under the static cap the **timeout wraps the concurrency gate** (a request waiting for a slot can still time out). Under ARC the **adaptive limiter wraps the timeout**, so a timed-out or backpressured attempt shrinks the limit, and a success while the limit is 80% or more in use grows it. A `Fatal`, `DeadLetter` or `Rejected` answer counts as a success, because it isn't overload. The limiter reads loss only, never round-trip time.

ARC's `min_limit` floors at 1, so a failing sink can never deadlock the limiter at zero. It is the OUTBOUND limiter only, kept distinct from the inbound worker-pool AIMD so the two never double-regulate. When saturated the limiter backpressures and never drops: a request waiting for a slot parks on a tokio semaphore, so it costs no CPU. The limiter always reports ready and waits in the call, so `load_shed` never trips on it. Use the static `max_concurrency` with `load_shed: true` where a sustained overload should fail fast.

## Retry and the circuit breaker live outside the stack

Retry/backoff wraps the whole composed service as the OUTERMOST control (`backon`'s retry loop on the `scalo::backoff::Backoff` schedule that `SinkStackConfig::backoff()` returns), so each retry re-enters at `load-shed` and every attempt is independently timeout-bounded. Circuit-breaking is deliberately NOT a layer here: the `TieredSink` wraps its sink in a breaker of its own, and a second one would double-regulate.

```mermaid
flowchart LR
    accTitle: L4 Detail -- Retry and the breaker around a sender
    accDescr: Retry and backoff wrap the stack layers, which wrap the transport sender. A TieredSink wraps a sender with its own circuit breaker and is not a stack layer.

    retry["Retry and<br/>backoff"]
    layers["Stack layers"]
    tiered["TieredSink<br/>with breaker"]
    sender["TransportSender"]

    retry --> layers
    layers --> sender
    tiered --> sender
    retry ~~~ tiered

    classDef default fill:#F8FAFC,stroke:#64748B,stroke-width:1px,color:#0F172A
```

*Figure 2. L4 Detail -- Retry and the breaker around a sender. The tiered sink is a separate wrapper, not a layer of the stack.* Up: [L4 Detail -- Pipeline stages](README.md).

## Delivery guarantee (at-least-once preserved)

- Rate-limit and concurrency-limit only DELAY admission. They never drop.
- Retry re-sends the WHOLE batch on a transient failure. Records are held behind an `Arc`, so a retry is a refcount bump, not a copy.
- A fatal error stops immediately -- no point retrying a permanent failure.
- A `Fatal` answer the sender's `needs_refresh` names, such as an expired credential or a dropped connection, is not final yet. The stack calls the sender's `refresh` and sends the block again once, with the usual retries. A second such answer, or a `refresh` that fails, comes back as `Fatal` with its cause. A sender that keeps the defaults never asks, so its `Fatal` stops at once. Blocks that fail together each call `refresh`.
- A `RetryAfter(wait)` is retried after `wait` in place of the schedule's own, capped at `max_backoff_ms`. It adds no attempt, and once `max_retries` is spent it comes back to the caller.
- A `Reject` is never retried. A rejected record joins the dead letters as `DeadLetterReason::Rejected`, and a rejected batch is sent again one record at a time, as a `FilteredDlq` one is.
- The call returns a `SinkOutcome`: the `SendResult` for the records sent, and `dead_letters`, the records the sender would or did dead-letter. The caller writes the dead letters to its DLQ and fires its commit tokens only on `SendResult::Ok`. Retries may re-deliver records a failed attempt sent -- a prefix for the per-record default, any subset for Kafka's pipelined override (at-least-once: duplicates, never loss).
- Records the sender names in `dead_letter_reason` are taken out before the send. A send it answers `FilteredDlq` names no record, so the stack sends that batch's records again one at a time, and each one refused joins the dead letters as `DeadLetterReason::Rejected`. The resend repeats the records already sent. A `FilteredDlq` is never retried as a whole and never counts as sent.
- In a `BatchEngine` pipeline, the sink hands the dead letters back through `pieces.refusals()`, and the loop writes them to the DLQ before it releases the source ([acknowledgements.md](acknowledgements.md#pieces-and-release)).

## Configuration

Loaded from the cascade under `sink_stack` (`SinkStackConfig::from_cascade`), or an explicit key via `FromCascade::from_cascade_key`. An absent section takes the defaults, and one that does not parse is `TransportError::Config` naming its key. Defaults preserve behaviour: no concurrency cap, ARC off, queue-don't-shed.

The keys, their defaults and what each does:

| Key | Default | Meaning |
| --- | --- | --- |
| `max_concurrency` | `0` | Static in-flight cap, `0` = uncapped |
| `adaptive` | unset | Enables ARC (AIMD limiter), replacing the static gate |
| `attempt_timeout_ms` | `30000` | Per-attempt timeout |
| `load_shed` | `false` | Shed (fail-fast) instead of queueing |
| `max_retries` | `3` | Retry attempts on transient failure |
| `min_backoff_ms` | `100` | First retry wait, doubled on each retry, +/-20% jitter |
| `max_backoff_ms` | `30000` | Ceiling no wait passes, a `RetryAfter` included |
| `rate_limit` | off | Token-bucket admission rate (see `RateLimitConfig`) |
| `salvage` | `per_record` | `bisect` resends halves, not single records |

`salvage: bisect` finds one refused record in a block of 8 in 6 sends after the block's own where `per_record` takes 8, and costs more when most records are refused. It reports through the same dead letters and results as `per_record`.

A call rate below 1 per second, such as one call every 2 s, has no `rps` value. `rate_limit.interval_ms` (or `RateLimitConfig::per_interval(interval)`) admits one call per interval, and wins over `rps` and `burst`. `RateLimiter::spaced(interval, label)` is the same with an owned label. Both use a burst of 1 and no jitter.

`max_concurrency` is ignored when `adaptive` is set. `load_shed` applies when the inner service is not ready, which the static gate is when full and the adaptive limiter never is.

ARC sub-knobs (`adaptive`): `initial_limit` (`10`), `min_limit` (`1`), `max_limit` (`100`), `increase_by` (`1`), `decrease_factor` (`0.5`).

See [tiered-sink.md](tiered-sink.md) for the breaker and spool delivery path that sits around the sender, and [../self-regulation.md](../self-regulation.md) for the inbound side that the outbound ARC is kept separate from.
