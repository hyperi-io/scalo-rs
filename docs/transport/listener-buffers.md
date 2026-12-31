# Receive buffer

`tcp_recv_buffer_bytes` sets the receive buffer (`SO_RCVBUF`) of each TCP connection the gRPC, HTTP, OTLP and syslog receivers accept. Unset, it's 128 KiB when a guard is attached: a pressure governor, or on gRPC a memory guard.

| `tcp_recv_buffer_bytes` | With a guard | Without |
| --- | --- | --- |
| unset | 128 KiB | the kernel's sizing |
| 0 | the kernel's sizing | the kernel's sizing |
| a size | that size | that size |

- The kernel's sizing grows a busy connection's buffer by default, on Linux up to the last value of `net.ipv4.tcp_rmem`.
- A set size doesn't grow, so one connection carries at most about one buffer per round trip. 128 KiB over a 50 ms round trip is about 2.6 MB/s. Raise it or open more connections for a distant sender.
- Linux reports double the size asked for and caps the size at `net.core.rmem_max`. A smaller grant is logged at WARN.

---

## A listener of your own

`transport::bind_tcp` binds a `tokio::net::TcpListener` the same way, for an app that serves its own.

```rust,ignore
use scalo::transport::{GUARDED_RECV_BUFFER_BYTES, bind_tcp};

let listener = bind_tcp(addr, Some(GUARDED_RECV_BUFFER_BYTES)).await?;
```

`None` or `Some(0)` calls `TcpListener::bind`. A set size binds with the same options: `SO_REUSEADDR` everywhere but Windows and a backlog of 128.

---

Source: [../../crates/scalo/src/sub/transport/listener.rs](../../crates/scalo/src/sub/transport/listener.rs).
