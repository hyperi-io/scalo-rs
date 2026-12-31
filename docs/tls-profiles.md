# TLS profiles

scalo has one default TLS profile, `cnsa2`. Every TLS client and server it builds uses it unless the config names `cnsa2-strict`, or `public-web` on a client. A peer that can't do `cnsa2` gets a TLS exception ([tls-exceptions.md](tls-exceptions.md)) on that one connection, in config or code. The exception needs a reason, which is logged at start. Each handshake on it is labelled with its name.

| Profile | What it is | Exceptions |
| --- | --- | --- |
| `cnsa2` (default) | ML-KEM-1024 first, classical P-384 fallback | Reasoned exception |
| `cnsa2-strict` | The IETF CNSA 2.0 TLS profile | - |
| `public-web` | Clients only, for any public site | Reasoned exception |

- `cnsa2` prefers ML-KEM-1024 key exchange, then the SecP384r1MLKEM1024 hybrid, then classical P-384. It accepts ECDSA P-384 or ML-DSA-87 certificates, on TLS 1.3 with AES-256-GCM.
- `cnsa2-strict` is the IETF CNSA 2.0 TLS profile (draft-becker-cnsa2-tls-profile): ML-KEM-1024 only, ML-DSA-87 certificates only.
- `public-web` is for clients only, for reaching any public site: `cnsa2` first, then TLS 1.2, AES-128-GCM, X25519, P-256 and the RSA and ECDSA chains public CAs issue. A server or Kafka connection naming it fails at load.

`cnsa2` is CNSA 2.0 post-quantum key exchange with a classical fallback, and it accepts P-384 certificates. Never describe a `cnsa2` connection as CNSA 2.0 compliant. Only `cnsa2-strict` is the CNSA 2.0 TLS profile, for hops where both ends hold ML-DSA-87 certificates.

AWS Secrets Manager keeps the AWS SDK's TLS. An `https://` Vault address with `skip_verify` off runs on the profile like every other scalo client. An `http://` address or `skip_verify` keeps vaultrs's own client ([api/secrets-backends.md](api/secrets-backends.md#openbao-tls)). The connection keys (trust, CA files, client certificate, pins) are in [api/tls.md](api/tls.md). Which peers connect is in [tls-profiles-peers.md](tls-profiles-peers.md) and what each profile costs is in [tls-profiles-cost.md](tls-profiles-cost.md).

## The profiles

Per profile, as shipped:

| | `cnsa2` (default) | `cnsa2-strict` | `public-web` (clients only) |
| --- | --- | --- | --- |
| Versions | TLS 1.3 | TLS 1.3 | TLS 1.3, TLS 1.2 |
| Cipher suites | `TLS_AES_256_GCM_SHA384` | `TLS_AES_256_GCM_SHA384` | two TLS 1.3 suites, then four TLS 1.2 ECDHE suites |
| Groups, in order | `MLKEM1024`, `SecP384r1MLKEM1024`, `secp384r1` | `MLKEM1024` | `cnsa2`'s, then `X25519MLKEM768`, `x25519`, `secp256r1` |
| Signatures verified | `ecdsa_secp384r1_sha384`, `mldsa87` | `mldsa87` | `cnsa2`'s, then `public_pki` |
| Exceptions | yes | none: setting one fails the load | yes |

`public-web`'s TLS 1.3 suites are `TLS_AES_256_GCM_SHA384` and `TLS_AES_128_GCM_SHA256`. Its TLS 1.2 suites are ECDHE-ECDSA and ECDHE-RSA with AES-256-GCM and AES-128-GCM.

Each profile is a row of lists in one table, by IANA name, and an exception's names are appended to them. `<app> tls names` prints each profile's lists and every name an exception can use. `crates/scalo/tests/fixtures/crypto_profiles_parity.json` holds the same lists for scalo-py.

`ecdsa_secp384r1_sha384` is held to a P-384 key: a P-256 or P-521 certificate signed with SHA-384 doesn't verify on `cnsa2`.

`public-web` replaces the exception a client used to need for a public site. It still sends ML-KEM-1024 first, so a site with X25519MLKEM768 or classical groups costs one more round trip. Its client handshakes count in `tls_client_handshakes_total` under `exception="public-web"` when no exception is set. A server, a listener's `tls:` section and a Kafka connection reject it at load.

SecP384r1MLKEM1024 is rustls's own, laid out as RFC 10024 says: codepoint 0x11ED, the P-384 share before the ML-KEM-1024 key or ciphertext, and the ECDHE secret before the ML-KEM secret. `crates/scalo/src/sub/tls/openssl_interop_tests.rs` agrees it with OpenSSL 3.5 in both directions. `cnsa2` lists ML-KEM-1024 first, because CNSA 2.0 prefers it and `cnsa2` connections are mostly scalo to scalo.

The Go releases that agree each group are in [tls-profiles-peers.md](tls-profiles-peers.md#go-peers).

A client sends a key share for its first post-quantum group and one for its first classical group, or for the group it last agreed with that server. A server takes the group rustls ranks highest of those both have, and asks for its share in one more round trip when the client didn't send it. Two `cnsa2` ends agree ML-KEM-1024 on TLS 1.3 and AES-256-GCM. `cnsa2-strict` agrees only with a peer that has ML-KEM-1024, and its client only with a server on an ML-DSA-87 chain. Its server asks for no client certificate until `client_auth` does. `crates/scalo/src/sub/tls/matrix_tests.rs` runs each pair through scalo's builder on both sides, and each exception axis against a peer that needs it.

## TLS 1.2 and the key share

A TLS 1.2 handshake logs a warning at most once an hour for each side and profile, and `tls_tls12_handshakes_total{role, profile}` counts every one, on clients and servers. `public-web` allows one, and the other profiles only under an exception that adds TLS 1.2, such as `versions: tls12`. A client that meets a TLS 1.2-only peer without it fails with:

```text
the peer has no TLS 1.3, which profile cnsa2 needs: add `versions: tls12` in this connection's TLS exception
```

A hybrid key share is 1.2 to 1.7 KB, which some middleboxes drop. A client behind one sets `key_share: classical` in its `tls` section: it sends its profile's first classical group and lists the post-quantum ones, so a server that prefers them still gets them, one round trip later. It reorders the profile's own groups only, and an exception's groups stay after them.

`tls_handshakes_total{key_exchange}` reads `mlkem1024` for ML-KEM-1024 alone, `post_quantum` for the hybrids and ML-KEM-768, and `classical` for the rest.

## FIPS

FIPS 140-3 is a build mode, not a profile, and scalo has no FIPS build. AWS-LC's 4.x FIPS module holds CMVP #5596 (static) and #5595 (dynamic), and AWS's [FIPS.md](https://github.com/aws/aws-lc/blob/main/crypto/fipsmodule/FIPS.md) says those cover later releases on the 4.x branch. `profile: fips` fails at config load and names the reason. It never falls back to another profile.

Kafka runs the profile on librdkafka's OpenSSL, through three lists and an `OPENSSL_CONF` floor file. It takes an exception's groups, signatures and TLS 1.2 suites. The rules, the managed Kafka services and the settings for librdkafka in a child process are in [tls-kafka.md](tls-kafka.md).

## Retired names

`standard`, `strong`, `commercial`, `prod`, `devtest` and `highsec` fail the load:

```text
TLS profile `standard` is retired: name cnsa2, and give a peer that can't do cnsa2 a TLS exception on its connection
```

Any other unknown name fails naming `cnsa2, cnsa2-strict or public-web`, and `fips` names the missing build. The `tls.profiles` section takes no `allow_tls12: true`: a peer with only TLS 1.2 gets `versions: tls12` in its connection's exception. [migrations/2.14.73.md](migrations/2.14.73.md) maps each retired name to its exception.

## Failures

A failed handshake reads as one of these, from the alert or error rustls raised, through reqwest, tonic and a raw stream alike (`scalo::tls::TlsFailure`):

Version and parameter failures:

- `VersionMismatch`: the peer has no TLS 1.3, which profile `<name>` needs: add `versions: tls12` in this connection's TLS exception
- `NoSharedParameters`: the peer shares no `<cipher suite, key-exchange group or signature scheme>` with profile `<name>`: add the peer's `<item>` to `<axis>` in this connection's TLS exception
- `BrokerNeedsTls13`: the broker has no TLS 1.3, which profile `<name>` needs: give the broker TLS 1.3, or set tls.exception `versions: tls12` with OPENSSL_CONF naming an OpenSSL config of your own

Certificate failures:

- `UntrustedChain`: the peer's certificate does not chain to a trusted CA
- `NameMismatch`: the peer's certificate does not name the host it was reached at
- `Expired`: the peer's certificate has expired, or ours has, as the peer reported
- `NotYetValid`: the peer's certificate is not valid yet
- `PinMismatch`: the peer's public key matches no configured pin_sha256
- `ClientCertRejected`: the peer refused our client certificate, or wanted one and got none

A client sees only the alert a server sent, so where the server refused, `NoSharedParameters` names every axis that could let it through. On `cnsa2-strict` the message says to name `cnsa2` first, because `cnsa2-strict` takes no exception.

## Moved sections

<a name="exceptions"></a>

Exceptions are in [tls-exceptions.md](tls-exceptions.md).

<a name="who-can-connect"></a>

Which peers connect to each profile is in [tls-profiles-peers.md](tls-profiles-peers.md).

<a name="what-it-costs"></a>

What each profile costs in CPU and bytes is in [tls-profiles-cost.md](tls-profiles-cost.md).
