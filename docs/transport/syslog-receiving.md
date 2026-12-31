# Syslog receiving

`SyslogReceiver` listens on TCP, TLS and UDP and never answers the sender, so its guarantee is `written`, or `fire_and_forget` with UDP. Sending is in [syslog.md](syslog.md).

---

## The listeners

`SyslogReceiver` hands each message over as one record, its bytes as they came. The PRI and header are the app's to parse. `type: syslog` builds it when the `syslog` section has a `listen` section:

```yaml
transport:
  input:
    type: syslog
    syslog:
      listen:
        tcp_address: 0.0.0.0:514
        udp_address: 0.0.0.0:514
        tls_address: 0.0.0.0:6514
        carriage_returns: keep
        tls:
          cert_file: /etc/tls/syslog.pem
          key_file: /etc/tls/syslog.key
```

A TCP or TLS connection carries octet-counted frames and LF lines mixed, read by the `octet_counting` framing ([framing.md](framing.md)). `carriage_returns: keep` leaves the CR before an LF in the record, as receivers that pass the raw line on do. The default `strip` drops it. A message over `max_message_bytes` is skipped by its count, or up to its `\n`, counted in `transport_message_too_large_total`, and the connection carries on. A counted frame cut short by the close counts in `transport_dropped_total{reason="cut_off"}`. Each record is a slice of the buffer it was read into, so taking one copies nothing. UDP takes one datagram as one record, whatever its size, and an empty datagram as none, counted in `transport_dropped_total{reason="empty"}`.

Records wait in a queue of `recv_buffer_size` for `recv`. A full queue stops the TCP and TLS reads, so the sender's writes back up. A datagram the full queue cannot take is dropped and counted in `transport_dropped_total{reason="queue_full"}`. No protocol here answers the sender, so the guarantee is `written`, or `fire_and_forget` with a UDP listener, and `commit` does nothing. `close` stops the listeners and closes every connection, and `recv` hands over what is queued, then `Closed`.

`max_queued_bytes` bounds the queue in payload bytes as well: past it the TCP and TLS reads stop, and a datagram is dropped with `reason="bytes"`. A receiver built with a pressure governor, as `from_transport_config_with_governor` does, also stops the TCP and TLS reads while the governor holds intake, and drops each datagram with `reason="gate"`.

A connection closes after `idle_timeout_ms` with no frame, and when a frame begun has not ended `frame_timeout_ms` after its first byte, so a sender trickling an oversize frame loses its connection. The frame clock runs only while the socket is awaited, never while a full queue or a held governor holds the reader. Both closes count in `transport_connections_closed_total` with `reason` `idle` or `frame_timeout`.

With the `health` feature each listener registers `transport:syslog:tcp`, `transport:syslog:tls` or `transport:syslog:udp`, healthy while its task runs. A listener whose task ends, by a panic or an abort, reads unhealthy there and makes `transport:syslog` and `is_healthy()` false, so `/readyz` fails.

---

## Listen config

`transport.syslog.listen`, or the `listen` section of a `syslog` section. Every key goes through the cascade, YAML and environment alike.

<details>
<summary>The listen keys</summary>

| Key | Default | Meaning |
| --- | --- | --- |
| `tcp_address`, `udp_address` | unset | `ip:port` to listen on. Unset, no listener |
| `tls_address` | unset | `ip:port` for TLS (RFC 5425), with `tls` |
| `tls` | - | server TLS, see the first note below |
| `max_message_bytes` | 65536 | largest TCP or TLS message |
| `max_frame_bytes` | 262144 | largest octet count trusted, see below |
| `carriage_returns` | `strip` | `keep` or `strip` the `\r`s of an LF line |
| `tcp_keepalive_secs` | 60 | keepalive timing, 0 is off |
| `idle_timeout_ms` | 600000 | close a connection with no frame for this long |
| `frame_timeout_ms` | 30000 | close a connection whose frame stalls |
| `first_byte_timeout_ms` | 30000 | close a connection that sends nothing |
| `max_connections` | 10000 | connections held open, see below |
| `tcp_recv_buffer_bytes` | unset | `SO_RCVBUF` of each TCP and TLS connection, see below |
| `ip_filter` | `disabled` | which senders are taken, see below |
| `udp_recv_buffer_bytes` | 8388608 | `SO_RCVBUF` |
| `udp_batch_size` | 64 | receive buffers read per wake, 1 to 1024 |
| `recv_buffer_size` | 10000 | records queued for `recv` |
| `max_queued_bytes` | 0 | payload bytes queued for `recv`, 0 is off |
| `recv_timeout_ms` | 100 | how long `recv` waits for a first record |
| `filters_in` | - | inbound filters on each record |

</details>

The keys that need more than a cell:

- `tls` is server TLS: `profile`, `cert_file` or `cert_secret`, `key_file` or `key_secret`, `ca_files`, `client_auth`, `reload_interval_secs`, `handshake_timeout_ms` ([../api/tls.md](../api/tls.md)).
- `max_frame_bytes` is the largest octet count trusted. A larger count is read as an LF line. It is at least `max_message_bytes`.
- `carriage_returns: keep` leaves the `\r`s before an LF line's `\n` in the record, and a line of one `\r` is a record.
- `tcp_keepalive_secs` sends keepalive probes after this long quiet, then every this long.
- `max_queued_bytes` is the payload bytes the queue holds beside `recv_buffer_size`. An empty queue takes one message whatever its size, so a message over the bound still lands. 0 leaves only the record count.
- `filters_in` are inbound filters on each record ([filter-engine.md](filter-engine.md)).

The timeouts and limits:

- `idle_timeout_ms` closes a connection with no frame for this long. 0 keeps it.
- `frame_timeout_ms` closes a connection whose frame has not ended this long after its first byte. 0 waits for ever.
- `first_byte_timeout_ms` closes a connection that sends nothing this long after it is accepted. 0 waits for ever.
- `max_connections` is the connections the TCP listener holds open, and the TLS listener the same again. 0 holds no limit.
- `ip_filter` is a `mode` (`disabled`, `allowlist`, `denylist`) and `cidrs`, the senders TCP, TLS and UDP take traffic from.
- `tcp_recv_buffer_bytes` is the receive buffer of each TCP and TLS connection. Unset, it's 128 KiB with a pressure governor attached and the kernel's own sizing without one. 0 always leaves it to the kernel. See [Receive buffer](listener-buffers.md).
- `udp_recv_buffer_bytes` is `SO_RCVBUF`. A smaller grant is logged: raise `net.core.rmem_max`.

The build rejects a config with:

- no address, or one that isn't `ip:port`
- `tls_address` without `tls`, or the other way round
- a zero `max_message_bytes` or `recv_buffer_size`
- a `udp_batch_size` outside 1 to 1024
- an `ip_filter` entry that isn't a CIDR, an address or a range name
- a prefix length on an IPv4-mapped address (`::ffff:10.0.0.0/104`)
- an `allowlist` with no `cidrs`

Each listener binds before any serves, so a failed bind leaves none.

---

## Who gets in

The receiver is often the edge facing senders it does not control, so each listener checks a connection before it reads a byte of it:

- `ip_filter` takes senders by CIDR, bare address or range name (`private`, `loopback`, `public` and the rest grippo's `IpSet` lists), IPv4 and IPv6. `mode: allowlist` takes only those in `cidrs`, `denylist` all but those, and `disabled`, the default, everyone. A dual-stack listener sees an IPv4 sender as `::ffff:a.b.c.d` and checks it as `a.b.c.d`. A refused TCP or TLS connection is closed as it is accepted, before the TLS handshake, and counted with `reason="ip_filter"`. A refused datagram is dropped and counted in `transport_dropped_total{reason="ip_filter"}`. Refusals log at most once per 5 s per listener.
- `max_connections` caps the connections the TCP listener holds open, and the TLS listener the same again. One past it is closed as it is accepted, `reason="over_limit"`. There is no per-sender cap.
- `first_byte_timeout_ms` closes a connection that sends nothing that long after it is accepted, `reason="no_first_byte"`, so a sender cannot hold a place under the cap by opening connections and going quiet. On TLS the handshake then has `tls.handshake_timeout_ms`.

---

## UDP throughput and loss

Each wake reads every datagram ready, up to `udp_batch_size`, with `recvmmsg` on Linux and a read per datagram elsewhere. Each is copied once into a shared block that its record is a slice of. Equal datagrams from one sender that the kernel joined by receive offload are split back into their datagrams.

A datagram the kernel drops because the socket's receive buffer is full is lost before any read sees it. On Linux the receiver reads the socket's own count from `/proc/net/udp` and `/proc/net/udp6` every 10 s into `transport_dropped_total{reason="kernel"}`. A rising count wants a larger `udp_recv_buffer_bytes`, a larger `net.core.rmem_max`, or a faster `recv`. Elsewhere nothing reads it.

`crates/scalo/tests/syslog_udp_rate.rs` measures the datagrams a second `recv` hands over on loopback, ignored by default:

```sh
cargo nextest run -p scalo --release --features transport-syslog --run-ignored only --no-capture -E 'test(syslog_udp_rate)'
```

To compare listeners, run the same flood against each. `syslog_udp_sender <host:port>` sends 200-byte datagrams from 4 threads for 5 s and prints what it sent. `syslog_udp_listener <ip:port>` runs scalo's listener and prints the datagrams it received. For another listener, read its received counter and the socket's `drops` column in `/proc/net/udp`. Pin the sender and the listener to separate CPU sets with `taskset -c`.

```sh
cargo build -p scalo --release --features transport-syslog --example syslog_udp_sender --example syslog_udp_listener
```
