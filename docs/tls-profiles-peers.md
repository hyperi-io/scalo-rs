<!-- doc-age: history -->

# TLS peer compatibility

Which peers connect to each TLS profile ([tls-profiles.md](tls-profiles.md)) without an exception, on classical key exchange or post-quantum. From published sources, each checked on 4 Dec 2026 unless the source gives another date.

## cnsa2 peers

Can't connect without an exception:

- Public CA chains on RSA or P-256 (`signatures: public_pki`).
- Envoy on its default curves, X25519 and P-256 [12] (`groups`).
- TLS 1.2-only peers (`versions: tls12`): Schannel on Windows 10 and Server 2016/2019 [1], RHEL 7 (OpenSSL 1.0.2) [3], IE 11 and browsers before Chrome 70, Firefox 63, Edge 79 and Safari 14 [2], registry.npmjs.org (probed).

Connects on classical key exchange:

- P-384 peers with no ML-KEM: OpenSSL before 3.5, RHEL 8 (1.1.1k) [3], Ubuntu 22.04 (3.0.2) and 24.04 (3.0.13) [4], Debian 12 (3.0.20) [5].

Connects post-quantum:

- Go 1.26, which offers SecP384r1MLKEM1024 by default [13].
- Go 1.27+, on ML-KEM-1024 [15].
- OpenSSL 3.5 offering SecP384r1MLKEM1024.
- Envoy's `CNSA1_202603` and `CNSA2_202603` policies, on ML-KEM-1024 [12].
- JDK 27 once SecP384r1MLKEM1024 is enabled [10].

## cnsa2-strict peers

`cnsa2-strict` takes no exception. Can't connect:

- Any peer without an ML-DSA-87 chain, P-384 peers included.
- Go before 1.27 [15].
- Envoy's `CNSA2_202603`, which signs with ECDSA P-384 or RSA [12].
- cert-manager, which issues ML-DSA keys only behind an alpha feature gate in v1.22.0-alpha.0 [14].

No peer connects on classical key exchange. Connects post-quantum:

- scalo on either profile holding an ML-DSA-87 chain.
- Go 1.27+ [15].

## public-web peers

`public-web` is for clients. Can't connect without an exception:

- Sites with only ChaCha20 or CBC suites, TLS 1.1 or older, or SHA-1, DSA or Ed25519 chains.

Connects on classical key exchange:

- Public sites on TLS 1.2 or TLS 1.3 with X25519, P-256 or P-384 and an RSA or ECDSA chain.

Connects post-quantum:

- Sites offering X25519MLKEM768 and the `cnsa2` post-quantum peers.

## Go peers

From the pkg.go.dev `crypto/tls` pages [15]:

- Go 1.26 has `SecP384r1MLKEM1024` (4589) and no ML-KEM-1024 alone. So it agrees the hybrid with `cnsa2`.
- Go 1.27 adds `MLKEM1024` (514). So it can agree ML-KEM-1024.
- `cnsa2-strict` needs Go 1.27 or later, which also adds the `MLDSA87` signature scheme (0x0906) for ML-DSA-87 certificates.

## Default groups

These peers agree X25519MLKEM768 by default:

- Chrome and Edge 131+ [6]
- iOS, iPadOS and macOS 26 [7]
- Go 1.24+ [8]
- OpenSSL 3.5+ on RHEL 10.1+, Ubuntu 26.04 and Debian 13 [9]
- JDK 27 [10]
- ClickHouse 25.11+ [11]

They reach `cnsa2` on P-384 when they have it and on ML-KEM-1024 or the hybrid where they offer one. ClickHouse ignores its `ecdhCurve` setting from 25.5 and takes any group in OpenSSL's default list [11].

## Sources

Sources 1 to 7:

- [1] <https://learn.microsoft.com/en-us/windows/win32/secauthn/protocols-in-tls-ssl--schannel-ssp-> (updated 20 Mar 2025)
- [2] <https://caniuse.com/tls1-3>
- [3] <https://repology.org/project/openssl/versions>
- [4] Launchpad openssl source packages for jammy and noble
- [5] <https://sources.debian.org/src/openssl/> (bookworm)
- [6] <https://github.com/PQCA/wg-readiness-tracking/blob/main/web-browsers.md>
- [7] <https://support.apple.com/en-me/122756> (18 Jun 2026)

Sources 8 to 15:

- [8] <https://go.dev/doc/go1.24>
- [9] <https://access.redhat.com/articles/7119430>, Launchpad openssl for resolute, sources.debian.org for trixie
- [10] <https://javapro.io/2026/11/10/java-27s-post-quantum-tls-handshake-how-jep-527-brings-hybrid-key-exchange-to-jsse/> (10 Nov 2026)
- [11] <https://github.com/ClickHouse/ClickHouse/issues/136771> (2 Dec 2026)
- [12] <https://www.envoyproxy.io/docs/envoy/latest/api-v3/extensions/transport_sockets/tls/v3/common.proto.html> (1.41.0-dev)
- [13] <https://go.dev/doc/go1.26> (Feb 2026)
- [14] cert-manager tag v1.22.0-alpha.0, `internal/controller/feature/features.go` (24 Nov 2026)
- [15] <https://pkg.go.dev/crypto/tls@go1.27.4> lists `MLKEM1024` and `MLDSA87`. <https://pkg.go.dev/crypto/tls@go1.26.0> lists neither
