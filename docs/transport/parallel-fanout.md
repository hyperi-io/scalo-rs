# Parallel fan-out

Parallel fan-out sends a batch to all its destinations at once. It's parked and not built, because most deploys pick one transport, so a route has one destination and nothing to overlap. The rest of the delivery path is in [delivery-path.md](delivery-path.md), and the W ids used here are defined in [its table](delivery-path.md#loads-and-the-rule).

---

## What it does

Sending at once helps where one batch goes to 2 or more destinations: a dual write to Kafka and gRPC, or a bulk request whose records route differently. In turn the waits add up. At once the caller waits only for the slowest.

Collecting the send futures with `join_all` copies each one whole. A send future is 8,736 bytes, about 17 KB a batch at 2 destinations, and perf put about 70% of the extra CPU in that memmove. Pinning each future where it sits cut the memmove excess by about 78%, and the CPU excess of a one-destination send through the futures path from +38% to +21%. `auto` sends one destination inline, which is why the table below shows +0.6% there.

---

## Results

The pinned build, tier 2, 10 runs a cell, judged by the spread. Each line sets the inline send against auto, in rec/s, p99 ms and CPU us per record. The 2-destination lines are the W1 load and the Mixed lines are W3.

- 1 destination, closed: 22118 against 23017 rec/s, 22.25 against 22.25 ms, 6.78 against 6.83 us (+0.6%, inside the spread).
- 2 destinations, closed: 15069 against 23126 rec/s (+53.5%), 47.59 against 28.58 ms (-40%), 121 against 162 us.
- Mixed, closed: 103696 against 99020 rec/s (-4.5%, inside the spread), 63.63 against 60.51 ms, 47.1 against 50.0 us.
- 2 destinations, half load: 7457 against 7496 rec/s, 43.93 against 23.16 ms (-47%), 139 against 178 us (+28%).
- Mixed, half load: 48821 against 48977 rec/s, 43.06 against 29.15 ms (-32%), 21.7 against 27.0 us (+24%).

No cost at one destination. A p99 cut at 2 or 3. No throughput loss outside the spread. The price is 24-34% more CPU per record on 2-destination loads.

One gap. The by-value build lost 6% on W3 and W5 closed by the paired interval, and the pinned build hasn't been re-run on W5, W6 or with that interval.

---

## Design

- `fanout: auto` is the only key, with `sequential` for an operator who has seen a loss. There's no `parallel` value, since `auto` already sends at once.
- One destination takes the inline path, untouched. Two or more start every send together, each future pinned in place, and merge the answers by the existing rules: the first `Backpressured` or `Fatal` wins, and `FilteredDlq` doesn't stop the others.
- No thread, queue, buffer, background task or lock. The mode is read once at build.
- No load switch. The full-load loss on mixed traffic is inside the spread.

At-least-once holds. A retry after a partial failure re-sends to destinations that already took the batch, so there are more duplicates than with the inline send, which stops at the first failed destination. Per-destination order and Kafka per-key order don't change.

---

## When it comes back

It comes back for a deploy that routes one batch to 2 or more destinations and has p99 to gain. That touches `send_batch_fanout` and `send_fanout` in `crates/scalo/src/sub/transport/routed.rs` and adds `fanout` to the config schema. Then the bench re-runs with the paired interval on W1, W3, W5 and W6, closed and at half load.
