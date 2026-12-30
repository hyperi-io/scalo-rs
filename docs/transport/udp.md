# One-way UDP

`transport-udp` sends records over a network with no path back, such as a data diode, and receives them on the other side. Nothing is ever confirmed. Where the receiver can answer, use Kafka, gRPC or OTLP.

```yaml
transport:
  output:
    type: udp
    delivery: none            # required: no record is confirmed
    udp:
      address: 192.0.2.10:7400
      sender: site-a          # default the host name
  input:
    type: udp
    udp:
      listen:
        address: 0.0.0.0:7400
        ip_filter: {mode: allowlist, cidrs: [192.0.2.0/24]}
```

---

## Guarantees

- `Ok` from a send means the kernel has the message's data packets. Its repair packets go later, so call `close` before the process ends.
- A message arrives whole or not at all, and messages arrive in no fixed order.
- A message survives 5% of its packets lost at random together with one gap of `burst_packets`. The chance that it doesn't is under 1 in 5,000 on the default settings.
- A receiver never returns one message twice while it knows the sender. A restarted receiver knows none. A record its caller sent again is a new message.
- Nothing is signed or encrypted. `ip_filter` is the only check on who sends. The sender name is whatever the packet says. Use it on a network where every host is trusted.

Losing packets is normal on UDP, so watch the [metrics](#what-was-lost).

---

## Sending

Each `send_batch` packs its records into messages of up to `max_message_bytes`. A message is cut into data packets, and repair packets follow in two halves, `repair_delay_ms` apart. The receiver rebuilds a message from any of its packets, once it has as many as there were data packets.

On the defaults a message has at least 5 repair packets, so one short record alone takes 6 packets, and the 775 data packets of a full 1 MiB have 258. Send many records in each `send_batch`.

| `udp` key | Default | What it does |
| --- | --- | --- |
| `address` | required | the receiver, `host:port` |
| `sender` | the host name | the name records arrive under, up to 255 bytes |
| `datagram_bytes` | 1400 | largest datagram, 576 to 8972 |
| `max_message_bytes` | 1048576 | most bytes in one message, up to 64 MiB |
| `rate_bytes_per_sec` | 12500000 | the rate, repair packets and 86 bytes of headers a packet included |
| `repair_percent` | 20 | repair packets for each 100 data packets, 0 to 100 |
| `burst_packets` | 100 | the longest gap in the link, in packets sent at the full rate |
| `repair_delay_ms` | 30 | the least time before each half of the repair packets, up to 30000 |
| `heartbeat_ms` | 1000 | how often it tells the receiver what it has sent |
| `filters_out` | - | outbound filters |

- The address is looked up again after a send fails.
- Set `datagram_bytes` for the smallest hop on the path. One too large for the sender's own interface is a `Fatal` config error. One too large for a later hop is lost, and the send is still `Ok`.
- Repair packets come to `repair_percent` of a message's data packets, and as many more as it has data packets, up to `burst_packets`, and 3. A message has 65,536 packets at most, which is about 63 MiB on the defaults.
- Set `rate_bytes_per_sec` under what the slowest hop takes. Above that, packets are lost. Set it high enough to send a block within the caller's deadline too: a block given up part way goes again from the start, so some of it can arrive twice.
- At a low rate the repair delay grows to twice the time `burst_packets` take. The receiver's `message_idle_ms` must be over 5 times that, because the repair packets of many short messages wait for each other. A sender whose delay reaches 600 ms warns when it's built, as the default covers no more. A delay over 30 seconds is a config error.
- Repair packets that can't be sent are dropped with a warning and counted in `transport_send_errors_total`. A failure costs one message's, and the third in a row costs every waiting message's but still counts once. The warning's `messages` says how many.
- Any other failure of the socket is `Backpressured`, counted in `transport_backpressured_total`. A send after `close` is `Fatal`, and neither counter has it.
- A record that doesn't fit in one message is dead-lettered (`FilteredDlq`).
- `close` says how much was sent, waits to send the repair packets, then says it three times more. Straight after a send it takes twice the repair delay (over 4 seconds at 140,000 bytes a second) and 150 ms more. Without `close` the receiver can't tell how many messages were lost at the end.

---

## Receiving

Each record arrives as it was sent, key, headers and timestamp included, with its sender's name in a `sender` header. A `sender` header it already had is replaced. There is nothing to commit.

| `udp.listen` key | Default | What it does |
| --- | --- | --- |
| `address` | required | `ip:port` |
| `ip_filter` | `disabled` | which addresses packets are taken from |
| `recv_buffer_bytes` | 8388608 | the socket's receive buffer |
| `batch_size` | 64 | datagrams read in one wake, 1 to 1024, 64 KiB of buffer each |
| `max_message_bytes` | 1048576 | largest message taken, at least the senders' |
| `max_in_flight_bytes` | 268435456 | bytes held for all senders |
| `max_session_bytes` | 33554432 | the same for one sender |
| `max_sessions` | 2000 | senders at once |
| `message_idle_ms` | 3000 | a message with no new packet for this long is given up |
| `message_max_ms` | 30000 | and this long after its first |
| `session_idle_ms` | 60000 | a sender with no packet for this long is over |
| `decoders` | 2 | large messages read or repaired at once |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record, 0 for no wait |
| `filters_in` | - | inbound filters |

- `ip_filter` works as it does for [syslog](syslog-receiving.md#who-gets-in).
- A message holds its bytes from its first packet until `recv` has its records. It is charged at least 1 KiB, so the byte limits bound how many there are. Small records take about 230 bytes each once read. A message whose records don't fit in `max_session_bytes` is lost and counted `refused`. Keep it several times `max_message_bytes`.
- A repair works in memory outside those limits, up to about 5 times the message for each of `decoders`.
- `close` keeps every whole message for `recv` and counts the part ones `incomplete`.
- A receiver built with a pressure governor rejects new messages while the governor holds. Those are lost, so size the receiver for the peak.
- Linux grants a receive buffer up to `net.core.rmem_max` and the receiver warns when it gets less.

---

## What was lost

Every message has a number and says how many records came before it, so the receiver counts what never came:

- `udp_messages_total{outcome}`: messages `received`, `repaired` (made with repair packets), `incomplete`, `lost`, `refused` (no room, or intake held) or `corrupt`.
- `udp_records_lost_total`: records in messages that didn't arrive. After a receiver restart, that has what the old process took from a sender still at message 64 or below.
- `transport_dropped_total{transport="udp",reason}`: packets, by `kernel`, `ip_filter`, `version`, `crc`, `malformed`, `too_large`, `mismatch`, `repeat`, `late` or `sessions_full`.
- `udp_sessions`: senders now.
- `udp_sessions_ended_total{tail}`: senders that ended, `known` when a heartbeat had covered every message seen and `unknown` when more may have been sent.
- `udp_sessions_joined_late_total`: senders past message 64 when first heard. What they sent before that counts nowhere.

What they mean:

- A rising `repaired` with no `lost` is the repair at work. `lost` or `incomplete` means the link loses more than the settings cover, the rate is too high, or `message_idle_ms` is too short for the sender's repair delay.
- `kernel` drops mean the receiver's host is too slow or its buffer too small.
- `late` counts the repair packets of a message that was already whole, so most of it is normal.
- A sender the receiver never heard counts nowhere. Alert on `udp_sessions`.
- Records in a message the socket failed on part way count as lost once and arrive when they are sent again. A message that has begun goes out whole after its caller ran out of time, so its records can arrive twice. One that hasn't begun isn't sent.
