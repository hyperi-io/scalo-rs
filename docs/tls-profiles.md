# TLS profiles

scalo has one default TLS profile, `cnsa2`, and every TLS client and server it builds uses it unless the config names `cnsa2-strict`, or `public-web` on a client. A peer that can't do `cnsa2` gets a TLS exception on that one connection, in config or code. The exception needs a reason, which is logged at start, and each handshake on it is labelled with its name.

| Profile | What it is | Exceptions |
| --- | --- | --- |
| `cnsa2` (default) | ML-KEM-1024 key exchange preferred, then the SecP384r1MLKEM1024 hybrid, then classical P-384. Accepts ECDSA P-384 or ML-DSA-87 certificates. TLS 1.3, AES-256-GCM. | Can be widened by a reasoned exception |
| `cnsa2-strict` | The IETF CNSA 2.0 TLS profile (draft-becker-cnsa2-tls-profile-07): ML-KEM-1024 only, ML-DSA-87 certificates only | None |
| `public-web` | Clients only, for reaching any public site: `cnsa2` first, then TLS 1.2, AES-128-GCM, X25519 and P-256, and the RSA and ECDSA chains public CAs issue. A server or Kafka connection naming it fails at load | Can be widened by a reasoned exception |

`cnsa2` is CNSA 2.0 post-quantum key exchange with a classical fallback, and it accepts P-384 certificates. Never describe a `cnsa2` connection as CNSA 2.0 compliant. Only `cnsa2-strict` is the CNSA 2.0 TLS profile, for hops where both ends hold ML-DSA-87 certificates.

Clients inside other libraries keep those libraries' TLS: Vault through `vaultrs` and AWS Secrets Manager through the AWS SDK. The connection keys (trust, CA files, client certificate, pins) are in [api/tls.md](api/tls.md).

## The profiles

| | `cnsa2` (default) | `cnsa2-strict` | `public-web` (clients only) |
| --- | --- | --- | --- |
| Versions | TLS 1.3 | TLS 1.3 | TLS 1.3, TLS 1.2 |
| Cipher suites | `TLS_AES_256_GCM_SHA384` | `TLS_AES_256_GCM_SHA384` | `TLS_AES_256_GCM_SHA384`, `TLS_AES_128_GCM_SHA256`, then ECDHE-ECDSA and ECDHE-RSA with AES-256-GCM and AES-128-GCM |
| Groups, in order | `MLKEM1024`, `SecP384r1MLKEM1024`, `secp384r1` | `MLKEM1024` | `cnsa2`'s, then `X25519MLKEM768`, `x25519`, `secp256r1` |
| Signatures verified | `ecdsa_secp384r1_sha384`, `mldsa87` | `mldsa87` | `cnsa2`'s, then `public_pki` |
| Exceptions | yes | none: setting one fails the load | yes |

Each profile is a row of lists in one table, by IANA name, and an exception's names are appended to them. `<app> tls names` prints each profile's lists and every name an exception can use. `tests/fixtures/crypto_profiles_parity.json` holds the same lists for scalo-py.

`ecdsa_secp384r1_sha384` is held to a P-384 key: a P-256 or P-521 certificate signed with SHA-384 doesn't verify on `cnsa2`.

`public-web` replaces the exception a client used to need for a public site. It still sends ML-KEM-1024 first, so a site with X25519MLKEM768 or classical groups costs one more round trip. Its client handshakes count in `tls_client_handshakes_total` under `exception="public-web"` when no exception is set. A server, a listener's `tls:` section and a Kafka connection reject it at load.

rustls has no SecP384r1MLKEM1024, so scalo builds it from rustls's own P-384 and ML-KEM-1024 groups as RFC 10024 lays it out: codepoint 0x11ED, the P-384 share before the ML-KEM-1024 key or ciphertext, and the ECDHE secret before the ML-KEM secret. `src/tls/hybrid.rs` holds it, and `src/tls/openssl_interop_tests.rs` agrees it with OpenSSL 3.5 in both directions. `cnsa2` lists ML-KEM-1024 first, because CNSA 2.0 prefers it and `cnsa2` connections are mostly scalo to scalo.

Go peers, from pkg.go.dev `crypto/tls` [16]:

- Go 1.26 has `SecP384r1MLKEM1024` (4589) and no ML-KEM-1024 alone, so it agrees the hybrid with `cnsa2`.
- Go 1.27 adds `MLKEM1024` (514), so it can agree ML-KEM-1024.
- `cnsa2-strict` needs Go 1.27 or later, which also adds the `MLDSA87` signature scheme (0x0906) for ML-DSA-87 certificates.

A client sends a key share for its first group. A server takes the first group in the client's list that it has, and asks for that share in one more round trip when the client didn't send it. Two `cnsa2` ends agree ML-KEM-1024 on TLS 1.3 and AES-256-GCM. `cnsa2-strict` agrees only with a peer that has ML-KEM-1024 and an ML-DSA-87 chain, and refuses a P-384 server. `src/tls/matrix_tests.rs` runs each pair, and each exception axis, through the one builder on each side.

## Exceptions

An exception widens `cnsa2` for one connection or listener. It only adds names after the profile's own and never removes one, so the connection still offers ML-KEM-1024 first. An HTTP client reaches only the hosts it names, `endpoint` and `failover` on the HTTP transport and `origins` on an `HttpClient` ([api/http-client.md](api/http-client.md#config-shape)), so a redirect elsewhere fails rather than take the widened handshake.

| Key | Takes | Example |
| --- | --- | --- |
| `name` | required: letters, digits, `.`, `_` and `-`, at most 63, and not `none` or a profile name, in any case | `old-billing-api` |
| `reason` | required: why this peer can't do `cnsa2` | `vendor appliance, TLS 1.2 only` |
| `extends` | published configurations, below | `mozilla-intermediate` |
| `versions` | TLS versions, or the preset `tls12` | `tls12` |
| `ciphers` | cipher suites | `TLS_AES_128_GCM_SHA256` |
| `groups` | key-exchange groups | `x25519`, `secp256r1` |
| `signatures` | signature schemes, or the preset `public_pki` | `public_pki`, `rsa_pss_rsae_sha256` |

A name matches the IANA name, the rustls name or the code point (`0x1301`), with case ignored and `-` matching `_`. The accepted names are the ones the build's rustls provider has, and the SecP384r1MLKEM1024 hybrid. Each axis takes one name, a comma-separated list or a YAML list.

Two presets:

- `versions: tls12` adds TLS 1.2 and the suites `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384` and `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384`, unless `ciphers` names a TLS 1.2 suite of its own.
- `signatures: public_pki` adds `ecdsa_secp256r1_sha256`, `ecdsa_secp521r1_sha512`, and RSA-PSS and RSA PKCS#1 with SHA-256, SHA-384 or SHA-512: what a public CA chain is signed with. It leaves `ecdsa_secp384r1_sha384` as `cnsa2` has it, held to a P-384 key, so a P-256 or P-521 CA signing with SHA-384 still fails.

An added ECDSA scheme verifies on the curve it names or a larger one: `ecdsa_secp256r1_sha256` on P-256, P-384 and P-521 keys, `ecdsa_secp521r1_sha512` on P-521 only. An RSA scheme verifies on any RSA key.

There is no group preset. A peer with only X25519 or P-256 is named by its group.

`extends` adds a published configuration in one name. Each entry adds every item the profile lacks and the TLS stack has, in the entry's order, before the exception's own names:

| Entry | Source | Adds to `cnsa2` |
| --- | --- | --- |
| `mozilla-modern` | Mozilla's modern configuration, TLSRef server-side TLS guidelines 6.0 | `TLS_AES_128_GCM_SHA256`, `TLS_CHACHA20_POLY1305_SHA256`, `X25519MLKEM768`, `x25519`, `secp256r1`, `ecdsa_secp256r1_sha256` |
| `mozilla-intermediate` | Mozilla's intermediate configuration, the same file | modern's, then TLS 1.2, the six ECDHE AES-GCM and ChaCha20 suites, and RSA-PSS and RSA PKCS#1 with SHA-256, SHA-384 or SHA-512 |
| `iana-recommended` | every row IANA marks Recommended in the TLS cipher suite, group and signature scheme registries, and TLS 1.2 | intermediate's items, and `ecdsa_secp521r1_sha512` and `ed25519` |

`iana-recommended` names items rustls lacks, which it drops: `TLS_AES_128_CCM_SHA256`, the four ECDHE-PSK suites, `x448`, `ed448` and the three `rsa_pss_pss` schemes. `src/crypto/tlsref/guidelines-6.0.json` is the TLSRef file as published (MPL-2.0), and `tests/fixtures/crypto_profiles_parity.json` holds each entry's items for scalo-py. `<app> tls names` prints what each entry adds on this build.

The load fails, naming the value, for an unknown name, a name already in the profile, an unknown `extends` entry or one that adds nothing, an exception that widens nothing, a missing name or reason, an unknown axis, a TLS 1.2 suite without TLS 1.2, and any exception on `cnsa2-strict`. A Kafka connection takes fewer axes ([tls-kafka.md](tls-kafka.md#exceptions-on-kafka)).

In YAML, on a client's `tls` section or a listener's:

```yaml
transport:
  http:
    endpoint: https://billing.example/api
    tls:
      profile: cnsa2
      exception:
        name: billing-public-ca
        reason: the billing API sits behind a public CA on RSA-2048
        signatures: public_pki
```

From the environment, with the app's prefix:

```bash
APP__TRANSPORT__HTTP__TLS__EXCEPTION__NAME=old-billing-api
APP__TRANSPORT__HTTP__TLS__EXCEPTION__REASON="vendor appliance, TLS 1.2 only"
APP__TRANSPORT__HTTP__TLS__EXCEPTION__VERSIONS=tls12
APP__TRANSPORT__HTTP__TLS__EXCEPTION__GROUPS="[x25519, secp256r1]"
```

In code, through the same builder the config reads:

```rust
use scalo::tls::{ClientTls, TlsException};

let exception = TlsException::new("billing-public-ca", "the billing API has a public CA chain")
    .signatures(["public_pki"]);
let tls = ClientTls::pinned("/etc/tls/ca.pem").with_exception(exception);
```

Each exception logs one warning for each connection or listener that names it, with the connection, its name, its reason and the four resolved lists. A server counts its handshakes in `tls_handshakes_total{exception}` and a client in `tls_client_handshakes_total{protocol, exception}`, each with the exception's name, or `none` on a connection without one. A client counts a full handshake once the server's signature verifies, so a resumed session isn't counted.

## Who can connect

From published sources, each checked on 4 Dec 2026 unless the row gives another date.

| Profile | Can't connect without an exception | Connects, classical | Connects, post-quantum |
| --- | --- | --- | --- |
| `cnsa2` | public CA chains on RSA or P-256 (`signatures: public_pki`). Envoy on its default curves, X25519 and P-256 [13] (`groups`). TLS 1.2-only peers (`versions: tls12`): Schannel on Windows 10 and Server 2016/2019 [1], RHEL 7 (OpenSSL 1.0.2) [3], browsers before Chrome 70, Firefox 63, Edge 79 and Safari 14, and IE 11 [2], registry.npmjs.org (probed) | P-384 peers with no ML-KEM: OpenSSL before 3.5, RHEL 8 (1.1.1k) [3], Ubuntu 22.04 (3.0.2) and 24.04 (3.0.13) [4], Debian 12 (3.0.20) [5] | Go 1.26, which offers SecP384r1MLKEM1024 by default [14], and Go 1.27+ on ML-KEM-1024 [16]. OpenSSL 3.5 offering SecP384r1MLKEM1024. Envoy's `CNSA1_202603` and `CNSA2_202603` policies, on ML-KEM-1024 [13]. JDK 27 once SecP384r1MLKEM1024 is enabled [11] |
| `cnsa2-strict` | any peer without an ML-DSA-87 chain, P-384 peers included, and it takes no exception. Go before 1.27 [16]. Envoy's `CNSA2_202603`, which signs with ECDSA P-384 or RSA [13]. cert-manager issues ML-DSA keys only behind an alpha feature gate in v1.22.0-alpha.0 [15] | none | scalo on either profile holding an ML-DSA-87 chain. Go 1.27+ [16] |
| `public-web` | sites with only ChaCha20 or CBC suites, TLS 1.1 or older, or SHA-1, DSA or Ed25519 chains | public sites on TLS 1.2 or TLS 1.3 with X25519, P-256 or P-384 and an RSA or ECDSA chain | sites offering X25519MLKEM768, and the `cnsa2` post-quantum peers |

Peers that agree X25519MLKEM768 by default (Chrome and Edge 131+ [7], iOS, iPadOS and macOS 26 [8], Go 1.24+ [9], OpenSSL 3.5+ on RHEL 10.1+, Ubuntu 26.04 and Debian 13 [10], JDK 27 [11], ClickHouse 25.11+ [12]) reach `cnsa2` on P-384 when they have it, and on ML-KEM-1024 or the hybrid where they offer one. ClickHouse ignores its `ecdhCurve` setting from 25.5 and takes any group in OpenSSL's default list [12].

1. <https://learn.microsoft.com/en-us/windows/win32/secauthn/protocols-in-tls-ssl--schannel-ssp-> (updated 20 Mar 2025)
2. <https://caniuse.com/tls1-3>
3. <https://repology.org/project/openssl/versions>
4. Launchpad openssl source packages for jammy and noble
5. <https://sources.debian.org/src/openssl/> (bookworm)
6. <https://techcommunity.microsoft.com/blog/post-quantum-crypto-tech-blog/asp-net-kestrel-and-schannel-ga-with-tls-1-3-post-quantum-cryptography/4536649> (14 Jul 2026)
7. <https://github.com/PQCA/wg-readiness-tracking/blob/main/web-browsers.md>
8. <https://support.apple.com/en-me/122756> (18 Jun 2026)
9. <https://go.dev/doc/go1.24>
10. <https://access.redhat.com/articles/7119430>, Launchpad openssl for resolute, sources.debian.org for trixie
11. <https://javapro.io/2026/11/10/java-27s-post-quantum-tls-handshake-how-jep-527-brings-hybrid-key-exchange-to-jsse/> (10 Nov 2026)
12. <https://github.com/ClickHouse/ClickHouse/issues/136771> (2 Dec 2026)
13. <https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/transport_sockets/tls/v3/common.proto.html> (1.41.0-dev)
14. <https://go.dev/doc/go1.26> (Feb 2026)
15. cert-manager tag v1.22.0-alpha.0, `internal/controller/feature/features.go` (24 Nov 2026)
16. <https://pkg.go.dev/crypto/tls@go1.27.4> lists `MLKEM1024` and `MLDSA87`, and <https://pkg.go.dev/crypto/tls@go1.26.0> lists neither

## What it costs

Measured on desktop-ubuntu, a 12th Gen Intel i7-1255U with 12 threads, AES-NI, VAES, SHA-NI and AVX2, idle (load 0.00), on 5 Dec 2026, pinned to performance core CPU 2 with `taskset -c 2`. rustls 0.23.48 on the aws-lc-rs provider, release build of `benches/tls_profiles.rs` (`cargo bench --bench tls_profiles --all-features`). Each handshake is full TLS 1.3, resumption off, on a two-certificate chain, with client and server in one thread over memory, so time is CPU time. Server and client CPU are medians of 2,000 handshakes timed per side. Both ends is criterion's median.

Each profile as shipped:

| Profile | Key exchange and chain | Server CPU | Client CPU | Both ends | Bytes on the wire |
| --- | --- | --- | --- | --- | --- |
| `cnsa2` | ML-KEM-1024, ECDSA P-384 | 137 us | 453 us | 595 us | 4,510 |
| `cnsa2-strict` | ML-KEM-1024, ML-DSA-87 | 242 us | 264 us | 529 us | 23,094 |

Key exchange, on an ECDSA P-384 chain and AES-256-GCM, the groups beyond `cnsa2`'s being what a `groups` exception adds:

| Group | Server CPU | Both ends | Bytes on the wire |
| --- | --- | --- | --- |
| X25519MLKEM768 | 135 us | 535 us | 3,728 |
| SecP256r1MLKEM768 | 155 us | 632 us | 3,795 |
| ML-KEM-1024 | 140 us | 595 us | 4,527 |
| X25519 | 142 us | 580 us | 1,455 |
| P-256 | 166 us | 634 us | 1,521 |
| P-384 | 293 us | 875 us | 1,586 |

Certificate chain, on X25519MLKEM768 and AES-256-GCM:

| Chain | Server CPU | Both ends | Bytes |
| --- | --- | --- | --- |
| ECDSA P-256 | 106 us | 320 us | 3,573 |
| ECDSA P-384 | 162 us | 663 us | 3,730 |
| ML-DSA-87 | 270 us | 571 us | 22,318 |

Bulk, 1 MiB in 16 KiB records, sealed and opened in one thread:

| Suite | Throughput |
| --- | --- |
| AES-128-GCM | 2.13 GiB/s |
| AES-256-GCM | 1.90 GiB/s |
| ChaCha20-Poly1305 | 0.87 GiB/s |

- 1,000 new connections a second cost the server 0.14 of a core on `cnsa2` and 0.24 on `cnsa2-strict`.
- On an ECDSA chain the client does about three quarters of the work. It verifies two signatures where the server makes one.
- ML-DSA-87 signing is the server's dearest step, 270 us against 162 us for P-384. `cnsa2-strict` is the fastest profile over both ends, the dearest for the server, and sends 23 KB a handshake.
- ML-KEM costs the server next to nothing: 135 us on X25519MLKEM768 against 142 us on X25519. ML-KEM-1024 adds 3 KB on the wire.
- The P-384 key-exchange fallback doubles the server's cost over the hybrids, 293 us against 135-155 us.
- AES-256-GCM is 11% slower than AES-128-GCM, and one core seals and opens about 2 GB/s.

## TLS 1.2 and the key share

A TLS 1.2 handshake logs a warning at most once an hour for each side and profile, and `tls_tls12_handshakes_total{role, profile}` counts every one, on clients and servers. Only a `versions: tls12` exception allows one. A client that meets a TLS 1.2-only peer without it fails with:

```text
the peer has no TLS 1.3, which profile cnsa2 needs: add `versions: tls12` in this connection's TLS exception
```

A hybrid key share is 1.2 to 1.7 KB, which some middleboxes drop. A client behind one sets `key_share: classical` in its `tls` section: it sends its profile's first classical group and lists the post-quantum ones, so a server that prefers them still gets them, one round trip later. It reorders the profile's own groups only, and an exception's groups stay after them.

`tls_handshakes_total{key_exchange}` reads `mlkem1024` for ML-KEM-1024 alone, `post_quantum` for the hybrids and ML-KEM-768, and `classical` for the rest.

## FIPS

FIPS 140-3 is a build mode, not a profile. AWS-LC 4 is FIPS 140-3 validated (CMVP #5596 static and #5595 dynamic, 19 Nov 2026) at version 4.0.0 only, and aws-lc-fips-sys 0.14.x builds 4.2.0, so no current scalo build is the validated module. `profile: fips` fails at config load, naming the reason, and never falls back to another profile.

Kafka runs the profile on librdkafka's OpenSSL, through three lists and an `OPENSSL_CONF` floor file, and takes an exception's groups, signatures and TLS 1.2 suites. [tls-kafka.md](tls-kafka.md) has the rules, the managed Kafka services and the settings for librdkafka in a child process.

## Retired names

`standard`, `strong`, `commercial`, `prod`, `devtest` and `highsec` fail the load:

```text
TLS profile `standard` is retired: name cnsa2, and give a peer that can't do cnsa2 a TLS exception on its connection
```

Any other unknown name fails naming `cnsa2, cnsa2-strict or public-web`, and `fips` names the missing build. The `tls.profiles` section takes no `allow_tls12: true`: a peer with only TLS 1.2 gets `versions: tls12` in its connection's exception. [migrations/2.14.73.md](migrations/2.14.73.md) maps each retired name to its exception.

## Failures

A failed handshake reads as one of these, from the alert or error rustls raised, through reqwest, tonic and a raw stream alike (`scalo::tls::TlsFailure`):

| Failure | Message |
| --- | --- |
| `VersionMismatch` | the peer has no TLS 1.3, which profile `<name>` needs: add `versions: tls12` in this connection's TLS exception |
| `NoSharedParameters` | the peer shares no `<cipher suite, key-exchange group or signature scheme>` with profile `<name>`: add the peer's `<item>` to `<axis>` in this connection's TLS exception |
| `BrokerNeedsTls13` | the broker has no TLS 1.3, which profile `<name>` needs: give the broker TLS 1.3, or set tls.exception `versions: tls12` with OPENSSL_CONF naming an OpenSSL config of your own |
| `UntrustedChain` | the peer's certificate does not chain to a trusted CA |
| `NameMismatch` | the peer's certificate does not name the host it was reached at |
| `Expired` | the peer's certificate has expired, or ours has, as the peer reported |
| `NotYetValid` | the peer's certificate is not valid yet |
| `PinMismatch` | the peer's public key matches no configured pin_sha256 |
| `ClientCertRejected` | the peer refused our client certificate, or wanted one and got none |

A client sees only the alert a server sent, so where the server refused, `NoSharedParameters` names every axis that could let it through. On `cnsa2-strict` the message says to name `cnsa2` first, because `cnsa2-strict` takes no exception.
