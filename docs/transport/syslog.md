# Syslog

The `transport-syslog` feature sends records to a syslog receiver as `type: syslog`. Each record's payload is the message body, after an RFC 5424 or RFC 3164 header. A `listen` section receives syslog as well: see [syslog-receiving.md](syslog-receiving.md). How the sender holds its connection and what each failure answers is in [syslog-failures.md](syslog-failures.md).

| `protocol` | Wire | Guarantee | `delivery` it needs |
| --- | --- | --- | --- |
| `tcp` (default) | octet counting or LF lines, RFC 6587 | `written` | `flush` |
| `tls` | the same inside TLS, RFC 5425 | `written` | `flush` |
| `udp` | one message per datagram, RFC 5426 | `fire_and_forget` | `none` |
| `relp` | RELP, each message answered, TLS when `tls` is set | `acknowledged` | `ack` (default) |

The factory refuses a sender below the config's `delivery` key, so a TCP output says `delivery: flush` and a UDP one `delivery: none`. See [custom.md](custom.md#delivery-guarantee).

```yaml
transport:
  output:
    type: syslog
    delivery: flush
    syslog:
      address: logs.example.net:6514
      protocol: tls
      facility: local0
      app_name: billing
      tls:
        trust: bundle
        ca_paths: [/etc/tls/ca.pem]
        client_cert_path: /etc/tls/client.pem
        client_key_path: /etc/tls/client.key
```

An agent forwarding records from many hosts sets HOSTNAME and MSGID per record from headers it puts on each record, with PROCID nil:

```yaml
    syslog:
      address: logs.example.net:6514
      protocol: tls
      app_name: agent
      proc_id: "-"
      hostname_header: host.name    # record header holding the source host
      msg_id_header: source.kind    # record header holding the source kind
```

---

## Messages

RFC 5424, the default:

```text
<134>1 2026-10-11T22:14:15.003000Z web01 billing 4242 login - {"user":"ann"}
```

RFC 3164:

```text
<134>Oct 11 22:14:15 web01 billing[4242]: {"user":"ann"}
```

How the header is built:

- PRI is `facility * 8 + severity`, from config for every message.
- The time is the record's `time_unix_nano` header, else its timestamp, else the send time. RFC 5424 writes it in UTC to the microsecond, RFC 3164 in the host's zone to the second. The header is decimal nanoseconds since the epoch, the same one the OTLP sender reads ([otlp.md](otlp.md)), and is floored to the microsecond, never rounded. A header that is not digits in a `u64` is ignored. A record's timestamp is in milliseconds, so without the header the last three digits are `000`. The header name is `TIME_UNIX_NANO_HEADER` in `scalo::transport`.
- HOSTNAME, APP-NAME and PROCID come from config. Unset, they are the machine's host name, the executable's name and the process id. RFC 3164 keeps letters, digits, `-`, `_` and `.` in the tag, up to 32.
- MSGID is the record's key, else `msg_id`, else `-`. `send(destination, payload)` uses the destination.
- `hostname_header` and `msg_id_header` take HOSTNAME and MSGID from each record instead: the value of the record header they name. A record without that header gets `-`, never the configured value or the machine's host name. RFC 3164 has no MSGID, so it reads `hostname_header` only.

The fields and the payload:

- Every header field keeps its printable ASCII, no spaces, cut to the RFC 5424 maximum: 255 for HOSTNAME, 48 for APP-NAME, 128 for PROCID, 32 for MSGID. A field that leaves nothing is `-`.
- STRUCTURED-DATA is `structured_data` from config, the same on every message, with `"`, `\` and `]` escaped in values.
- One trailing `\n` or `\r\n` is taken off the payload. An empty payload sends the header alone.
- With `passthrough: true`, a payload that already starts with a `<PRI>` (1 to 3 digits, at most 191) is sent as it is. Anything else gets a header.

---

## Framing and size

TCP and TLS frame each message with `scalo::framing` ([framing.md](framing.md)):

- `octet_counting`, the default: `<length> <message>`. A message may hold any byte.
- `lf`: the message then `\n`. A `\n` inside the message is sent as `#012`, the octal escape receivers commonly print, so it cannot end the frame early.

`max_message_bytes` bounds a message, header included. Unset, it is 2048 for UDP and 8192 otherwise, and it must be at least 480. UDP cuts a longer message at that size, never inside a UTF-8 character, sends it, and counts it in `transport_truncated_total`. Every other protocol leaves it out of the send, counts it in `transport_message_too_large_total`, sends the rest and answers `FilteredDlq`. `dead_letter_reason` names it as `TooLarge`, so a caller that screens the block first routes it to its DLQ.

---

## Config

`transport.syslog`, or the `syslog` section of a transport config. Every key goes through the cascade, YAML and environment alike.

<details>
<summary>The sender keys</summary>

| Key | Default | Meaning |
| --- | --- | --- |
| `address` | required | `host:port` or `[v6]:port`, resolved on each connect |
| `protocol` | `tcp` | `tcp`, `tls`, `udp` or `relp` |
| `framing` | `octet_counting` | `octet_counting` or `lf`, for `tcp` and `tls` |
| `format` | `rfc5424` | `rfc5424` or `rfc3164` |
| `passthrough` | `false` | send a payload starting with a `<PRI>` as it is |
| `facility` | `user` | a syslog facility, listed below |
| `severity` | `info` | `emerg` down to `debug`, listed below |
| `hostname` | host name | HOSTNAME |
| `hostname_header` | - | record header whose value is HOSTNAME |
| `app_name` | executable name | APP-NAME, the RFC 3164 tag |
| `proc_id` | process id | PROCID |
| `msg_id` | `-` | MSGID for a record with no key |
| `msg_id_header` | - | record header whose value is MSGID |
| `structured_data` | - | SD-ID to its parameters, RFC 5424 only |
| `max_message_bytes` | 2048 UDP, 8192 otherwise | see above |
| `connect_timeout_ms` | 5000 | TCP connect, TLS handshake and RELP open |
| `send_timeout_ms` | 30000 | one send with no deadline of its own |
| `relp_window` | 128 | RELP messages in flight |
| `proxy` | `none` | `none`, `system` or an `http://` proxy URL |
| `tls.profile` | `cnsa2` | `cnsa2` or `cnsa2-strict` |
| `tls.exception` | - | a TLS exception widening `cnsa2` |
| `tls.trust` | `native` | `native`, `platform` or `bundle` |
| `tls.ca_paths` | - | CA PEM files, one path or a list |
| `tls.client_cert_path`, `tls.client_key_path` | - | client certificate for mutual TLS |
| `tls.pin_sha256` | - | SHA-256 pins on the receiver's public key |
| `tls.server_name` | host of `address` | the name checked against the receiver's certificate |
| `tls.key_share` | `profile` | `classical` or the profile's own key share |
| `filters_out` | - | outbound filters on each payload |
| `listen` | - | the listeners, see the notes |

</details>

Notes on the keys:

- `address` is resolved on each connect, or by the [connect resolver](syslog-failures.md#connect-resolver).
- `facility` is `kern`, `user`, `mail`, `daemon`, `auth`, `syslog`, `lpr`, `news`, `uucp`, `cron`, `authpriv`, `ftp`, `ntp`, `audit`, `alert`, `clock`, `local0` to `local7`.
- `severity` is `emerg`, `alert`, `crit`, `err`, `warning`, `notice`, `info` or `debug`.
- `hostname_header` and `msg_id_header` give `-` when a record lacks the header, and `msg_id_header` takes the place of the key.
- `proxy` applies to `tcp`, `tls` and `relp`, as an HTTP CONNECT tunnel with TLS inside it ([http.md](http.md#proxy-redirects-and-logs)).
- `tls.profile` is `cnsa2` or `cnsa2-strict` ([../tls-profiles.md](../tls-profiles.md)), and `tls.exception` widens `cnsa2` ([../tls-profiles.md](../tls-profiles.md#exceptions)).
- `tls.trust` is `native`, `platform` or `bundle` ([../api/tls.md](../api/tls.md)).
- `tls.client_cert_path` and `tls.client_key_path` are given both or neither, and `tls.pin_sha256` is checked after the chain ([key pins](../api/tls.md#client-trust)).

`tls.key_share: classical` sends a classical key share first, for a receiver behind a middlebox that drops the larger one. `filters_out` are outbound filters on each payload ([filter-engine.md](filter-engine.md)), and `listen` is the receiving side, in [syslog-receiving.md](syslog-receiving.md).

A `tls` section with `protocol: tcp` or `udp` is refused at build, and so are a `proxy` other than `none` with `udp` or beside a resolver, an address with no port, a `max_message_bytes` under 480 or, for UDP, over 65507, a `relp_window` of 0, and an empty `hostname_header` or `msg_id_header`.

---

## Metrics

These all carry `transport="syslog"`: `transport_sent_total` (messages), `transport_sent_bytes_total` (message bytes before framing), `transport_send_errors_total`, `transport_backpressured_total`, `transport_send_duration_seconds`, `transport_message_too_large_total`, `transport_truncated_total`, and `transport_redelivered_total` with `reason` `reconnect` (a RELP resend in the call) or `deadline`.

---

## Moved sections

These sections moved to the pages named below, and each heading keeps its old anchor.

### Connections and results

Connections and results moved to [syslog-failures.md](syslog-failures.md#connections-and-results).

### Connect resolver

The connect resolver moved to [syslog-failures.md](syslog-failures.md#connect-resolver).

### Receiving

Receiving moved to [syslog-receiving.md](syslog-receiving.md).

### Who gets in

Who gets in moved to [syslog-receiving.md](syslog-receiving.md#who-gets-in).

### UDP throughput and loss

UDP throughput and loss moved to [syslog-receiving.md](syslog-receiving.md#udp-throughput-and-loss).
