# TLS profiles

Every TLS client and server scalo builds names a profile, and the profile sets the protocol versions, cipher suites, key-exchange groups and signature schemes. A connection never builds its own cipher or curve list. There are three profiles, and `standard` is the default. Clients inside other libraries keep those libraries' TLS: Vault through `vaultrs` and AWS Secrets Manager through the AWS SDK.

```yaml
transport:
  otlp:
    endpoint: https://collector.example:4317
    tls:
      profile: standard      # standard | cnsa2 | cnsa2-strict
```

Settings that belong to a profile, not a connection, sit once in the cascade and apply to every connection that names it:

```yaml
tls:
  profiles:
    standard:
      allow_tls12: true
```

`cnsa2` refuses `allow_tls12`, and `cnsa2-strict` takes no settings: a `cnsa2-strict` key under `tls.profiles` fails the load.

An app sets the defaults for a profile the section leaves out with `TlsProfiles::set_app_default`, once and before any TLS config is built. A site's `tls.profiles` still wins for each profile it sets, and a profile it leaves out keeps the app's setting. A second call returns `AppDefaultError::AlreadySet`.

The connection keys themselves (trust, CA files, client certificate, pins) are in [api/tls.md](api/tls.md).

## The profiles

| | `standard` (default) | `cnsa2` | `cnsa2-strict` |
| --- | --- | --- | --- |
| TLS | 1.3. 1.2 only with `allow_tls12` | 1.3 only | 1.3 only |
| TLS 1.3 suites | AES-256-GCM | AES-256-GCM | AES-256-GCM |
| TLS 1.2 suites | ECDHE-ECDSA and ECDHE-RSA with AES-256-GCM | none | none |
| Groups, in order | X25519MLKEM768, SecP256r1MLKEM768, ML-KEM-1024, P-384, P-256 | ML-KEM-1024, SecP384r1MLKEM1024, P-384 | ML-KEM-1024 |
| Signatures verified | ECDSA P-256, P-384, P-521, RSA-PSS and RSA PKCS#1 (2048 to 8192 bits), ML-DSA-44, -65, -87 | ECDSA P-384 with SHA-384, ML-DSA-87 | ML-DSA-87 |
| Default `allow_tls12` | false | refused | no setting |
| A refused handshake names | none | `standard` | `cnsa2` |

rustls has no SecP384r1MLKEM1024, so scalo builds it from rustls's own P-384 and ML-KEM-1024 groups as RFC 10024 lays it out: codepoint 0x11ED, the P-384 share before the ML-KEM-1024 key or ciphertext, and the ECDHE secret before the ML-KEM secret. `src/tls/hybrid.rs` holds it, and `src/tls/openssl_interop_tests.rs` agrees it with OpenSSL 3.5 in both directions. `cnsa2` lists ML-KEM-1024 first, because CNSA 2.0 prefers it and `cnsa2` connections are mostly scalo to scalo. The hybrid is there for Go 1.26, which offers it by default and has no ML-KEM-1024 alone, and for OpenSSL 3.5 peers set to it.

A client sends a key share for its first group. A server takes the first group in the client's list that it has, and asks for that share in one more round trip when the client didn't send it:

| client \ server | `standard` | `cnsa2` |
| --- | --- | --- |
| `standard` | X25519MLKEM768 | ML-KEM-1024 |
| `cnsa2` | ML-KEM-1024 | ML-KEM-1024 |

Every pair agrees TLS 1.3 and AES-256-GCM. `cnsa2-strict` has no classical group or signature, so it agrees only with a peer that has ML-KEM-1024 and an ML-DSA-87 certificate chain. Against a `cnsa2-strict` server on such a chain, every profile's client agrees ML-KEM-1024, and a `cnsa2-strict` client refuses a P-384 server. `src/tls/matrix_tests.rs` runs both tables through the one builder on each side.

No profile goes below TLS 1.2 or offers a CBC, ChaCha20, AES-128 or RSA key-exchange suite. A peer that needs one gets a named error, and a TLS-terminating proxy in front of it is the fix.

## Retired names

| Name | Loads as |
| --- | --- |
| `strong`, `commercial`, `prod`, `devtest` | `standard` |
| `highsec` | `cnsa2` |

Each loads with one warning per process naming what it loads as. A `strong` or `commercial` entry under `tls.profiles` sets `standard`, with the same warning, and a `standard` entry wins over both. Serialised config and the logs print the new name. Any other name fails the load, and `fips` names the missing build. `commercial` had TLS 1.2 on: a peer that needs it now needs `tls.profiles.standard.allow_tls12: true`.

## Why `standard`

Decided on 4 Dec 2026, after NSA advisory PP-26-4956 of 2 Dec 2026, which asks that products use only the approved profile and leave no non-PQC defaults in place. The default became `standard`: TLS 1.3 and AES-256-GCM only, post-quantum key exchange first, and a classical fallback that `tls_handshakes_total{key_exchange="classical"}` counts. Every algorithm in it is FIPS-approvable, so it is the same profile in every build.

The classical fallback stays because most peers today have no ML-KEM. TLS 1.2 is off by default because what it costs depends on the whole set of peers a deployment talks to, not on one link. Turn it on for the profile when a peer needs it, and every connection on that profile can then fall back. With it on, `standard` still offers only its own AES-256-GCM suites and classical groups.

`cnsa2` is the CNSA 2.0 shape for peers that hold P-384 certificates. `cnsa2-strict` is the CNSA 2.0 TLS 1.3 profile: TLS_AES_256_GCM_SHA384, pure ML-KEM-1024 and ML-DSA-87, with no classical fallback.

## Who can connect

From published sources, each checked on 4 Dec 2026 unless the row gives another date.

| Profile | Can't connect | Connects, classical | Connects, post-quantum |
| --- | --- | --- | --- |
| `standard` | TLS 1.2-only peers until `allow_tls12` is set: Schannel on Windows 10 and Server 2016/2019 [1], RHEL 7 (OpenSSL 1.0.2) [3], browsers before Chrome 70, Firefox 63, Edge 79 and Safari 14, and IE 11 [2], registry.npmjs.org (probed) | OpenSSL before 3.5: RHEL 8 (1.1.1k) [3], Ubuntu 22.04 (3.0.2) and 24.04 (3.0.13) [4], Debian 12 (3.0.20) [5]. Schannel unless `Enable-TlsEccCurve` is run, on Windows 11 and Server 2025 only [6] | Chrome and Edge 131+ [7], iOS, iPadOS and macOS 26 [8], Go 1.24+ [9], OpenSSL 3.5+: RHEL 10.1+, Ubuntu 26.04, Debian 13 [10]. JDK 27, X25519MLKEM768 by default [11]. ClickHouse 25.11+ [12] |
| `cnsa2` | peers with no P-384 or ML-DSA-87 certificate. Envoy on its default curves, X25519 and P-256 [13]. TLS 1.2-only peers | P-384 peers with no ML-KEM | Go 1.26+, which offers SecP384r1MLKEM1024 by default [14]. OpenSSL 3.5 offering SecP384r1MLKEM1024. Envoy's `CNSA1_202603` and `CNSA2_202603` policies, on ML-KEM-1024 [13]. JDK 27 once SecP384r1MLKEM1024 is enabled [11] |
| `cnsa2-strict` | any peer without an ML-DSA-87 chain, P-384 peers included. Envoy's `CNSA2_202603`, which signs with ECDSA P-384 or RSA [13]. cert-manager issues ML-DSA keys only behind an alpha feature gate in v1.22.0-alpha.0 [15] | none | scalo on any profile holding an ML-DSA-87 chain |

ClickHouse ignores its `ecdhCurve` setting from 25.5 and takes any group in OpenSSL's default list, and from 25.11 it agrees X25519MLKEM768 with a client that offers it [12].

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

## What it costs

Measured on desktop-ubuntu, a 12th Gen Intel i7-1255U with 12 threads, AES-NI, VAES, SHA-NI and AVX2, idle (load 0.00), on 5 Dec 2026, pinned to performance core CPU 2 with `taskset -c 2`. rustls 0.23.48 on the aws-lc-rs provider, release build of `benches/tls_profiles.rs` (`cargo bench --bench tls_profiles --all-features`). Each handshake is full TLS 1.3, resumption off, on a two-certificate chain, with client and server in one thread over memory, so time is CPU time. Server and client CPU are medians of 2,000 handshakes timed per side. Both ends is criterion's median.

Each profile as shipped:

| Profile | Key exchange and chain | Server CPU | Client CPU | Both ends | Bytes on the wire |
| --- | --- | --- | --- | --- | --- |
| `standard` | X25519MLKEM768, ECDSA P-384 | 162 us | 473 us | 638 us | 3,733 |
| `cnsa2` | ML-KEM-1024, ECDSA P-384 | 137 us | 453 us | 595 us | 4,510 |
| `cnsa2-strict` | ML-KEM-1024, ML-DSA-87 | 242 us | 264 us | 529 us | 23,094 |

Key exchange, on an ECDSA P-384 chain and AES-256-GCM:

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

- 1,000 new connections a second cost the server 0.16 of a core on `standard`, 0.14 on `cnsa2` and 0.24 on `cnsa2-strict`.
- On an ECDSA chain the client does about three quarters of the work. It verifies two signatures where the server makes one.
- ML-DSA-87 signing is the server's dearest step, 270 us against 162 us for P-384. `cnsa2-strict` is the fastest profile end to end, the dearest for the server, and sends 23 KB a handshake.
- ML-KEM costs the server next to nothing: 135 us on X25519MLKEM768 against 142 us on X25519. ML-KEM-1024 adds 3 KB on the wire.
- The P-384 key-exchange fallback doubles the server's cost over the hybrids, 293 us against 135-155 us.
- AES-256-GCM is 11% slower than AES-128-GCM, and one core seals and opens about 2 GB/s.

## TLS 1.2 and the key share

Every TLS 1.2 handshake logs a warning and counts `tls_tls12_handshakes_total{role, profile}`, on clients and servers, Kafka's excepted (below). A client that meets a TLS 1.2-only peer on a profile without `allow_tls12` fails with:

```text
peer supports only TLS 1.2: enable allow_tls12 on profile standard
```

There is no per-connection version setting. A connection chooses a profile by name, and the profile decides.

A hybrid key share is 1.2 to 1.7 KB, which some middleboxes drop. A client behind one sets `key_share: classical` in its `tls` section: it sends its profile's first classical group and lists the post-quantum ones, so a server that prefers them still gets them, one round trip later.

`tls_handshakes_total{key_exchange}` reads `mlkem1024` for ML-KEM-1024 alone, `post_quantum` for the hybrids and ML-KEM-768, and `classical` for the rest.

## FIPS and Kafka

FIPS 140-3 is a build mode, not a profile. AWS-LC 4 is FIPS 140-3 validated (CMVP #5596 static and #5595 dynamic, 19 Nov 2026) at version 4.0.0 only, and aws-lc-fips-sys 0.14.x builds 4.2.0, so no current scalo build is the validated module. `profile: fips` fails at config load, naming the reason, and never falls back to another profile.

librdkafka owns its TLS stack on OpenSSL, so for Kafka the profile becomes OpenSSL's lists, and `ssl.cipher.suites` gets the TLS 1.2 suites on every profile. `cnsa2` and `cnsa2-strict` set `ssl.curves.list` to the groups and `ssl.sigalgs.list` to the signature schemes below. `standard` sets neither and takes OpenSSL's defaults, which lead with X25519MLKEM768 on OpenSSL 3.5 and stay classical before it, so `standard` runs on an OpenSSL before 3.5 too. A raw `librdkafka_overrides` key wins over all of these.

`cnsa2` and `cnsa2-strict` on Kafka need librdkafka built on OpenSSL 3.5 or later, because they name ML-KEM groups and ML-DSA signatures. On an older OpenSSL the Kafka client fails to build with an error naming OpenSSL 3.5, and never falls back to classical groups. A release build links OpenSSL 3.5 statically ([native-deps.md](deployment/native-deps.md)), so this hits only a dev build on the system librdkafka.

| | `standard` | `cnsa2` | `cnsa2-strict` |
| --- | --- | --- | --- |
| Set on Kafka | no | yes | yes |
| Groups | `X25519MLKEM768:SecP256r1MLKEM768:MLKEM1024:secp384r1:prime256v1` | `MLKEM1024:SecP384r1MLKEM1024:secp384r1` | `MLKEM1024` |
| Signature algorithms | `ecdsa_secp384r1_sha384`, `ecdsa_secp256r1_sha256`, `ecdsa_secp521r1_sha512`, `rsa_pss_rsae_sha512/384/256`, `rsa_pkcs1_sha512/384/256`, `mldsa44`, `mldsa65`, `mldsa87` | `ecdsa_secp384r1_sha384:mldsa87` | `mldsa87` |

librdkafka has no setting for a version floor, and `ssl.cipher.suites` reaches TLS 1.2 only, so both go through OpenSSL's own config. Before the first Kafka TLS client, scalo writes `MinProtocol` (TLSv1.3, or TLSv1.2 with `allow_tls12`) and the TLS 1.3 `Ciphersuites` into the file `OPENSSL_CONF` names, when that file is missing or one scalo wrote. For `cnsa2` and `cnsa2-strict` the file also gets `Groups` and `SignatureAlgorithms`. OpenSSL reads it once, at its first TLS context, so every Kafka client in a process takes the first one's, and a later client with a different profile or `allow_tls12` warns. A later client needing a higher `MinProtocol` (`allow_tls12` off against a file that allows TLS 1.2) or other TLS 1.3 `Ciphersuites` fails with `TransportError::Config` naming both. Groups and signature algorithms don't count: the cnsa2 profiles set theirs on each client, so a `cnsa2` client runs after a `standard` one. A `standard` client sets neither, so after a `cnsa2` one it takes the file's `Groups` and can miss a broker that offers X25519 alone: run one Kafka profile per process. An operator's own file is left alone. `tests/fixtures/crypto_profiles_parity.json` holds each profile's lists, which of them Kafka sets, and the file byte for byte.

The file sets OpenSSL's system default, so it reaches every OpenSSL user in the process, and any child process that inherits `OPENSSL_CONF`, not Kafka alone. Images from scalo's Dockerfile generator and pods from the `scalo-service` chart set `OPENSSL_CONF` to the deployment contract's `openssl_conf`, `/tmp/scalo-openssl.cnf` by default. OpenSSL ignores a file that doesn't exist, but it then skips the distro's own `openssl.cnf`, so an app with no Kafka client that runs another OpenSSL user, a child process say, sets `openssl_conf` empty. The chart leaves it to `extraEnv.OPENSSL_CONF` when that is set. Anywhere else, set it to a writable path in the deployment, or call `scalo::transport::kafka::set_openssl_conf()` first thing in `main`, before the runtime starts.

With it unset, the first Kafka TLS client warns and names what OpenSSL takes beyond the profile: TLS 1.2 on the profile's TLS 1.2 suites unless `allow_tls12` is set, and OpenSSL's own TLS 1.3 suites (`TLS_AES_256_GCM_SHA384`, `TLS_CHACHA20_POLY1305_SHA256`, `TLS_AES_128_GCM_SHA256`) where every profile allows only the first. With it unset, or naming an operator's file, a later client needing a higher floor only warns. Where scalo owns the file but can't write it, every Kafka TLS client fails with `TransportError::Config` naming the path and the OS error. librdkafka does not report the version a broker agrees, so Kafka's TLS 1.2 handshakes are not counted: a Kafka profile with `allow_tls12` logs one warning at start instead.

## Kafka in a child process

An app that runs librdkafka in a child process scalo never builds gives the child what scalo's own Kafka clients get. All three are in `scalo::transport::kafka` and need only `transport-kafka-config`:

```rust
use scalo::crypto::CryptoProfile;
use scalo::transport::kafka::{allow_tls12, librdkafka_tls_settings, write_openssl_floor};

let profile = CryptoProfile::Cnsa2;
let tls12 = allow_tls12(profile)?; // the tls.profiles cascade, as scalo's clients read it
let properties = librdkafka_tls_settings(profile, tls12); // ssl.cipher.suites, and the cnsa2 lists
let floor = write_openssl_floor(profile, tls12, None)?; // set OPENSSL_CONF to this in the child
```

The properties are the ones scalo's clients set, and the file is byte for byte the floor file they write. With a path, `write_openssl_floor` rewrites that path in one rename and leaves a file scalo didn't write alone. With `None` it creates a new file in the temp directory and never writes through one that exists. scalo removes neither, so the app removes the file once the child exits. The file sets OpenSSL's system default, so it reaches every OpenSSL user in the child.

## A profile in OpenSSL's names

A tool that configures OpenSSL for another program, such as the librdkafka settings of a Vector sink, maps a profile name through `CryptoProfile::openssl_lists(allow_tls12)` rather than copying the lists. It is in `scalo::crypto`, re-exported at `scalo::tls`, and needs no `tls` feature:

```rust
use scalo::crypto::CryptoProfile;

let lists = CryptoProfile::Cnsa2.openssl_lists(false);
assert_eq!(lists.min_protocol, "TLSv1.3");
assert_eq!(lists.tls13_ciphersuites, "TLS_AES_256_GCM_SHA384");
assert_eq!(lists.tls12_ciphers, ""); // TLS 1.2 is off
assert_eq!(lists.groups, "MLKEM1024:SecP384r1MLKEM1024:secp384r1");
assert_eq!(lists.sigalgs, "ecdsa_secp384r1_sha384:mldsa87");
```

`"cnsa2".parse::<CryptoProfile>()` reads a profile name from config, a retired one included. `apply_groups_and_sigalgs` is false for `standard`, whose groups and signature algorithms scalo's Kafka clients leave to OpenSSL. `OpenSslLists` names the same algorithms in the same order as scalo's own TLS, so a peer configured from it agrees what a scalo end would. Kafka, the floor file and `tests/fixtures/crypto_profiles_parity.json` all read it.

## Failures

A failed handshake reads as one of these, from the alert or error rustls raised, through reqwest, tonic and a raw stream alike (`scalo::tls::TlsFailure`):

| Failure | Message |
| --- | --- |
| `VersionMismatch` | peer supports only TLS 1.2: enable allow_tls12 on profile `<name>` |
| `NoSharedParameters` | the peer refused every suite and group profile `<name>` offers: try profile `<next>` |
| `UntrustedChain` | the peer's certificate does not chain to a trusted CA |
| `NameMismatch` | the peer's certificate does not name the host it was reached at |
| `Expired` | the peer's certificate has expired, or ours has, as the peer reported |
| `NotYetValid` | the peer's certificate is not valid yet |
| `PinMismatch` | the peer's public key matches no configured pin_sha256 |
| `ClientCertRejected` | the peer refused our client certificate, or wanted one and got none |

A client never sees the server's offer, only the alert it sent, so `NoSharedParameters` names the next profile to try rather than what the server holds. `standard` has no next profile.
