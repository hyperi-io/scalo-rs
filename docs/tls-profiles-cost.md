<!-- doc-age: history -->

# TLS profile costs

What the `cnsa2` and `cnsa2-strict` [TLS profiles](tls-profiles.md), and each key-exchange group, certificate chain and cipher suite, cost in CPU and bytes on the wire, measured with `crates/scalo-bench/benches/tls_profiles.rs`.

## Method

Measured on a 12th Gen Intel i7-1255U (12 threads, with AES-NI, VAES, SHA-NI and AVX2) on 5 Dec 2026. The host was idle, with the load average at zero. The run was pinned to performance core CPU 2 with `taskset -c 2`. rustls 0.23.48 on the aws-lc-rs provider (0.23.49 sends a second key share, so counts more), release build of `crates/scalo-bench/benches/tls_profiles.rs` (`cargo bench -p scalo-bench --bench tls_profiles --all-features`). Each handshake is full TLS 1.3, resumption off, on a two-certificate chain, with client and server in one thread over memory. The times are elapsed times, which on an idle pinned core is about CPU time. Server and client are medians of 2,000 handshakes timed per side. Both ends is criterion's median.

## Profiles

`cnsa2` and `cnsa2-strict` as shipped, in microseconds:

| Profile | Exchange and chain | Server CPU [us] | Client CPU [us] | Both ends [us] |
| --- | --- | ---: | ---: | ---: |
| `cnsa2` | ML-KEM-1024, ECDSA P-384 | 137 | 453 | 595 |
| `cnsa2-strict` | ML-KEM-1024, ML-DSA-87 | 242 | 264 | 529 |

On the wire a `cnsa2` handshake is 4,510 bytes and a `cnsa2-strict` one is 23,094.

## Key exchange

Key exchange, on an ECDSA P-384 chain and AES-256-GCM, the groups beyond `cnsa2`'s being what a `groups` exception adds:

| Group | Server CPU [us] | Both ends [us] | Wire bytes |
| --- | ---: | ---: | ---: |
| X25519MLKEM768 | 135 | 535 | 3,728 |
| SecP256r1MLKEM768 | 155 | 632 | 3,795 |
| ML-KEM-1024 | 140 | 595 | 4,527 |
| X25519 | 142 | 580 | 1,455 |
| P-256 | 166 | 634 | 1,521 |
| P-384 | 293 | 875 | 1,586 |

## Certificate chain

Certificate chain, on X25519MLKEM768 and AES-256-GCM:

| Chain | Server CPU [us] | Both ends [us] | Bytes |
| --- | ---: | ---: | ---: |
| ECDSA P-256 | 106 | 320 | 3,573 |
| ECDSA P-384 | 162 | 663 | 3,730 |
| ML-DSA-87 | 270 | 571 | 22,318 |

## Bulk data

Bulk, 1 MiB in 16 KiB records, sealed and opened in one thread:

| Suite | Throughput |
| --- | --- |
| AES-128-GCM | 2.13 GiB/s |
| AES-256-GCM | 1.90 GiB/s |
| ChaCha20-Poly1305 | 0.87 GiB/s |

## Reading the numbers

- 1,000 new connections a second cost the server 0.14 of a core on `cnsa2` and 0.24 on `cnsa2-strict`.
- On an ECDSA chain the client does about three quarters of the work. It verifies two signatures where the server makes one.
- ML-DSA-87 signing is the server's dearest step, 270 us against 162 us for P-384. `cnsa2-strict` is the fastest profile over both ends, the dearest for the server. It sends 23 KB a handshake.
- ML-KEM costs the server next to nothing: 135 us on X25519MLKEM768 against 142 us on X25519. ML-KEM-1024 adds 3 KB on the wire.
- The P-384 key-exchange fallback doubles the server's cost over the hybrids, 293 us against 135-155 us.
- AES-256-GCM is 11% slower than AES-128-GCM. One core seals and opens about 2 GB/s.
