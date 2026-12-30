# Syslog connections and failures

How the syslog sender holds its connection, what each failure answers, how RELP differs and how to point the connection at a resolved address. The message format and config keys are in [syslog.md](syslog.md).

---

## Connections and results

One connection is held and reused, behind a lock, so concurrent sends go one after another. It opens on the first send or `healthcheck`, which a factory boot probe runs.

Sending and connecting:

- Batch written and flushed (`tcp`, `tls`), sent (`udp`), or every message answered `200` (`relp`): `Ok`, or `FilteredDlq` when a record was left out.
- Receiver closed the connection while it was idle: reconnect before the batch, no loss.
- Connect refused or timed out, DNS failed, or the connect resolver has no answer: `Backpressured`.
- The connect resolver's answer changed since the last batch: the old connection ended, a new one dialled before the batch.
- Write broke off mid-batch, or the deadline passed: `Backpressured`, the connection dropped, never `Ok`.
- Sender closed: `Fatal(Closed)`.

TLS, proxy and RELP:

- TLS refused the receiver's certificate or ours, or found no version, suite or group in common: `Fatal(Config)`, naming the `TlsFailure`.
- The proxy refused CONNECT: `Backpressured`. The proxy's status and the receiver's port are logged once per run, and `is_healthy()` and the `transport:syslog` health check are false until a send goes through. Many proxies allow CONNECT to port 443 only.
- RELP session lost mid-batch: reconnect once in the same call and send only the unanswered messages, then `Backpressured` if that fails too.
- RELP answer other than `200` for a message: `Backpressured`, the session kept.
- RELP receiver refuses the session, or offers no `syslog` command: `Fatal(Config)`.

A send dropped at its deadline takes its connection with it, so a later batch never follows half a frame. A send with no deadline of its own is bounded by `send_timeout_ms`.

TCP and TLS have no answer. A receiver that takes the bytes and fails before handling them loses them, and so does one that closes between the idle check and the write. Use `relp` where that loss matters.

---

## RELP

RELP has no answer that means a message can never be taken: a receiver answers `500` for a full queue as well as a bad message. So a `500` is a retry of the whole block, and the messages answered `200` arrive twice. A receiver that refuses one message every time holds the block until the caller's retry limit gives up on it.

The client opens a session with `relp_version=0` and `commands=syslog`, then sends each message as a `syslog` command with its own transaction number. Up to `relp_window` (default 128) go out before an answer is awaited. `close` sends the `close` command and waits a second for the answer. A `serverclose` from the receiver ends the session, and the next batch opens another.

There is no maintained Rust RELP crate. The client is in `crates/scalo/src/sub/transport/syslog/relp.rs`.

---

## Connect resolver

`SyslogTransport::builder(&config).resolver(Arc::new(routes)).build()` takes a `ConnectResolver`, asked before every batch where to dial the address's host in place of DNS. It's code, not config, because the address is the app's runtime state. The rules match the HTTP and gRPC transports ([http.md](http.md#connect-resolver)):

- The address always names its port, so the dial goes to the answer's IP at that port. An IP address host is dialled as written.
- TLS still sends and checks the address's host name, or `tls.server_name`.
- A host the resolver has no answer for is `Backpressured`, and ends the kept connection.
- The connection is kept while the answer holds. When the answer changes, the next batch ends the old connection (a RELP session with `close`) and dials the new address. UDP binds a socket to the new address.
- A `proxy` other than `none` fails the build, since the proxy looks the name up itself.

Source: [../../crates/scalo/src/sub/transport/syslog/stream.rs](../../crates/scalo/src/sub/transport/syslog/stream.rs), [../../crates/scalo/src/sub/transport/resolver.rs](../../crates/scalo/src/sub/transport/resolver.rs).
