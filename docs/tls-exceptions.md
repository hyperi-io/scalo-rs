# TLS exceptions

An exception widens a TLS profile for one connection or listener, for a peer that can't do `cnsa2`. The profiles themselves are in [tls-profiles.md](tls-profiles.md).

## Keys

An exception only adds names after the profile's own and never removes one. So the connection still offers ML-KEM-1024 first. An HTTP client reaches only the hosts it names: `endpoint` and `failover` on the HTTP transport and `origins` on an `HttpClient` ([api/http-client.md](api/http-client.md)). A redirect elsewhere fails rather than take the widened handshake.

Per key, what it takes and an example:

| Key | Takes | Example |
| --- | --- | --- |
| `name` | required, at most 63 characters | `old-billing-api` |
| `reason` | required: why this peer can't do `cnsa2` | `legacy firewall, TLS 1.2 only` |
| `extends` | published configurations, below | `mozilla-intermediate` |
| `versions` | TLS versions, or the preset `tls12` | `tls12` |
| `ciphers` | cipher suites | `TLS_AES_128_GCM_SHA256` |
| `groups` | key-exchange groups | `x25519`, `secp256r1` |
| `signatures` | signature schemes, or the preset `public_pki` | `public_pki`, `rsa_pss_rsae_sha256` |

A `name` takes letters, digits, `.`, `_` and `-` and is never `none`, a profile name or a built-in exception's name, in any case.

A name on an axis matches the IANA name, the rustls name or the code point (`0x1301`), with case ignored and `-` matching `_`. The accepted names are the ones the build's rustls provider has and the SecP384r1MLKEM1024 hybrid. Each axis takes one name, a comma-separated list or a YAML list.

## Presets

`versions` and `signatures` each take one preset:

- `versions: tls12` adds TLS 1.2 and the suites `TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384` and `TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384`, unless `ciphers` names a TLS 1.2 suite of its own.
- `signatures: public_pki` adds `ecdsa_secp256r1_sha256`, `ecdsa_secp521r1_sha512` and RSA-PSS and RSA PKCS#1 with SHA-256, SHA-384 or SHA-512: what a public CA chain is signed with. It leaves `ecdsa_secp384r1_sha384` as `cnsa2` has it, held to a P-384 key so a P-256 or P-521 CA signing with SHA-384 still fails.

An added ECDSA scheme verifies on the curve it names or a larger one: `ecdsa_secp256r1_sha256` on P-256, P-384 and P-521 keys, `ecdsa_secp521r1_sha512` on P-521 only. An RSA scheme verifies on any RSA key.

There is no group preset. A peer with only X25519 or P-256 is named by its group.

## Built-in exceptions

`public-rest` is an exception written as its name alone: `exception: public-rest`, with no `name` or `reason`. It adds `signatures: public_pki` and `groups: x25519` to `cnsa2`, for a client calling a public REST API whose server takes X25519 on a public CA chain. It widens `cnsa2`, so give it to the connections that call such an API and no others. Its handshakes are labelled `public-rest`, and an exception spelt out can't take that name unless its name, reason and axes match the built-in's.

The load fails for a name that isn't built in, for a built-in's name in another case or in a list, on `cnsa2-strict`, and on a profile that has an item it adds. `public-web` has `x25519`, so `public-rest` there fails naming it. `<app> tls names` prints what each built-in adds.

## Published configurations

`extends` adds a published configuration in one name. Each entry adds every item the profile lacks and the TLS stack has, in the entry's order, before the exception's own names. On `cnsa2` the three entries add:

- `mozilla-modern` is Mozilla's modern configuration, from the TLSRef server-side TLS guidelines 6.0. It adds `TLS_AES_128_GCM_SHA256`, `TLS_CHACHA20_POLY1305_SHA256`, `X25519MLKEM768`, `x25519`, `secp256r1` and `ecdsa_secp256r1_sha256`.
- `mozilla-intermediate` is Mozilla's intermediate configuration, from the same file. It adds modern's items, then TLS 1.2, the six ECDHE AES-GCM and ChaCha20 suites and RSA-PSS and RSA PKCS#1 with SHA-256, SHA-384 or SHA-512.
- `iana-recommended` is every row IANA marks Recommended in the TLS cipher suite, group and signature scheme registries and TLS 1.2. It adds intermediate's items and `ecdsa_secp521r1_sha512` and `ed25519`.

`iana-recommended` names items rustls lacks, which it drops: `TLS_AES_128_CCM_SHA256`, the four ECDHE-PSK suites, `x448`, `ed448` and the three `rsa_pss_pss` schemes. `crates/scalo/src/sub/crypto/tlsref/guidelines-6.0.json` is the TLSRef file as published (MPL-2.0) and `crates/scalo/tests/fixtures/crypto_profiles_parity.json` holds each entry's items for scalo-py. `<app> tls names` prints what each entry adds on this build.

## Setting one

The load fails, naming the value, for:

- an unknown name, or a name already in the profile
- a built-in exception's name that isn't an exact match, or an exception spelt out under one
- an unknown `extends` entry, or one that adds nothing
- an exception that widens nothing
- a missing name or reason
- an unknown axis
- a TLS 1.2 suite without TLS 1.2
- any exception on `cnsa2-strict`

A Kafka connection takes fewer axes ([tls-kafka.md](tls-kafka.md#exceptions-on-kafka)).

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

A built-in is its name alone:

```yaml
transport:
  http:
    endpoint: https://api.example/v1
    tls:
      exception: public-rest
```

From the environment, with the app's prefix:

```bash
APP__TRANSPORT__HTTP__TLS__EXCEPTION__NAME=old-billing-api
APP__TRANSPORT__HTTP__TLS__EXCEPTION__REASON="legacy firewall, TLS 1.2 only"
APP__TRANSPORT__HTTP__TLS__EXCEPTION__VERSIONS=tls12
APP__TRANSPORT__HTTP__TLS__EXCEPTION__GROUPS="[x25519, secp256r1]"
```

A built-in is one variable, and a file's `exception` map is replaced by it: `APP__TRANSPORT__HTTP__TLS__EXCEPTION=public-rest`.

In code, through the same builder the config reads:

```rust
use scalo::tls::{ClientTls, TlsException};

let exception = TlsException::new("billing-public-ca", "the billing API has a public CA chain")
    .signatures(["public_pki"]);
let tls = ClientTls::pinned("/etc/tls/ca.pem").with_exception(exception);
```

A built-in comes from `TlsException::built_in("public-rest")?`.

## Logging and counts

Each exception logs one warning for each connection or listener that names it, with the connection, its name, its reason and the four resolved lists. A server counts its handshakes in `tls_handshakes_total{exception}` and a client in `tls_client_handshakes_total{protocol, exception}`, each with the exception's name, or `none` on a connection without one. A client counts a full handshake once the server's signature verifies. A resumed session isn't counted.
