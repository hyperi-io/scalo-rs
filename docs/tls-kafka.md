# TLS on Kafka

librdkafka owns its TLS stack on OpenSSL, so a Kafka connection runs its TLS profile ([tls-profiles.md](tls-profiles.md)) as three OpenSSL lists on each client and one OpenSSL config file for the whole process. librdkafka sets nothing else per client, so a Kafka exception widens fewer axes than a rustls one.

| librdkafka property | Takes |
| --- | --- |
| `ssl.curves.list` | the profile's groups, then the exception's |
| `ssl.sigalgs.list` | the profile's signature schemes, then the exception's |
| `ssl.cipher.suites` | TLS 1.2 suites: the exception's, or the two ECDHE AES-256-GCM suites, which the TLS 1.3 floor leaves unused |

scalo sets all three once every other layer has run, from the effective `security.protocol`, so an override that turns TLS on or off decides whether they are set. A raw librdkafka map or a producer profile default that sets one of them fails the load, naming the key and the exception axis that widens it instead. `KafkaConfig::validate` names the map too:

```text
kafka: librdkafka_overrides key 'ssl.curves.list'='X25519' sets a TLS list scalo derives from tls.profile: widen the profile with tls.exception `groups` instead
```

Both profiles on Kafka need librdkafka built on OpenSSL 3.5 or later, because they name ML-KEM groups and ML-DSA signatures. On an older OpenSSL the Kafka client fails to build with an error naming OpenSSL 3.5, and never falls back to classical groups. A release build links OpenSSL 3.5 statically ([native-deps.md](deployment/native-deps.md)), so this hits only a dev build on the system librdkafka.

## The floor file

librdkafka has no setting for a version floor or TLS 1.3 suites, so both go through the OpenSSL config file `OPENSSL_CONF` names. OpenSSL reads it once, when anything in the process first starts OpenSSL (a SASL client's HMAC, or libgit2 loading config), and skips a file missing then for good. `config::setup` writes it before loading config and `set_openssl_conf()` when it sets the variable, so calling one of them first in `main` is how the floor is sure to take effect. Otherwise the first Kafka client writes it, which takes effect only if nothing in the process started OpenSSL before that client.

scalo writes `MinProtocol = TLSv1.3`, the TLS 1.3 `Ciphersuites`, and the default profile's `Groups` and `SignatureAlgorithms`, when the file is missing or one scalo wrote. Each client's own lists replace the file's groups and signatures. `tests/fixtures/crypto_profiles_parity.json` holds the file byte for byte.

Any other file is the operator's and left alone, when this process's user or root owns the file, any link to it and the directories both sit in. No one else may write the file, or the directories unless they're sticky. Otherwise `config::setup` and every Kafka client fail, naming the path, owner and mode, since OpenSSL config can load provider modules.

The file sets OpenSSL's system default, so it reaches every OpenSSL user in the process and any child that inherits `OPENSSL_CONF`. Images from scalo's Dockerfile generator and pods from the `scalo-service` chart set `OPENSSL_CONF` to the deployment contract's `openssl_conf` (`/tmp/scalo-openssl.cnf` by default), or the chart's `extraEnv.OPENSSL_CONF`. Even with the file missing OpenSSL skips the distro's `openssl.cnf`, so an app with no Kafka client that runs another OpenSSL user sets `openssl_conf` empty. Anywhere else, set it to a writable path, or call `scalo::transport::kafka::set_openssl_conf()` first thing in `main`.

Each Kafka TLS client is admitted on the file and on whether its exception enables TLS 1.2:

| `OPENSSL_CONF` | No TLS 1.2 exception | `versions: tls12` |
| --- | --- | --- |
| unset, or set but empty | fails the load, naming `OPENSSL_CONF` and `set_openssl_conf` | fails the load, naming the TLS 1.3 suites OpenSSL would add, `TLS_CHACHA20_POLY1305_SHA256` and `TLS_AES_128_GCM_SHA256` |
| missing, or a file scalo wrote | loads once the self-test shows the floor took, which it does when `config::setup` or `set_openssl_conf()` ran first in `main` | fails the load, naming an operator's file as the way through |
| an operator's file, owned by this user or root and closed to others | loads when the self-test shows the file holds TLS 1.3 alone | loads, logged at info when the file lets TLS 1.2 through, at warn when it doesn't |
| a file scalo can't read, owns and can't write, or another user's | fails the load, naming the path and why | the same |

Under a file, scalo's or an operator's, the first Kafka TLS client runs a self-test. A librdkafka client connects to a loopback port, and scalo reads the TLS versions and TLS 1.3 suites in its ClientHello, which bound what any broker can agree. A TLS 1.3 suite outside the profile fails every client, naming the suites. TLS 1.2 fails a client with no `versions: tls12` exception. A self-test that reads no ClientHello within 5 s fails every client. The offer is logged at info once a process.

The gauge `kafka_tls_floor{state}` is 1 on the floor's state, `written`, `operator`, `unset` or `failed`, so a process running with the floor off shows on a dashboard.

A TLS 1.2 broker needs `openssl_conf` or `extraEnv.OPENSSL_CONF` pointed at an OpenSSL config of your own, mounted into the pod. That config sets the TLS 1.3 suites for every Kafka client in the process, and every Kafka client in it needs `versions: tls12`:

```ini
openssl_conf = site
[site]
ssl_conf = site_ssl
[site_ssl]
system_default = site_tls
[site_tls]
MinProtocol = TLSv1.2
Ciphersuites = TLS_AES_256_GCM_SHA384
```

A broker with only TLS 1.2 under the floor fails with `TlsFailure::BrokerNeedsTls13`:

```text
the broker has no TLS 1.3, which profile cnsa2 needs: give the broker TLS 1.3, or set tls.exception `versions: tls12` with OPENSSL_CONF naming an OpenSSL config of your own
```

## Exceptions on Kafka

A Kafka connection takes `tls.exception` with the names, presets and load errors of [tls-profiles.md](tls-profiles.md#exceptions), and these limits:

| Axis | On Kafka |
| --- | --- |
| `extends` | fails the load, since every entry adds a TLS 1.3 suite to `cnsa2`: name the entry's TLS 1.2 suites, groups and signatures instead |
| `versions` | `tls12`, only under an operator's file at `OPENSSL_CONF` |
| `ciphers` | TLS 1.2 suites by IANA name, as on rustls (`TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256`), which scalo maps to OpenSSL's names. They replace the two default suites. A TLS 1.3 suite fails the load, because only the floor file sets those |
| `groups` | appended to `ssl.curves.list` |
| `signatures` | appended to `ssl.sigalgs.list`, `public_pki` included |

A TLS 1.2 suite with no OpenSSL name fails the load. Once the floor is in place, each distinct set of widened lists is tried once a process on a librdkafka client that is built and dropped without connecting, so a name this OpenSSL lacks fails the load with OpenSSL's own error and the list it was in. An exception needs scalo's `tls` feature, and fails the load without it.

The exception logs one warning per connection, named `kafka <brokers>`, with its reason and the four lists. scalo doesn't see librdkafka's handshakes, so Kafka connections add nothing to `tls_handshakes_total` or `tls_client_handshakes_total`.

Under TLS 1.2, OpenSSL's `ecdsa_secp384r1_sha384` doesn't bind the curve, so a TLS 1.2 handshake on an exception takes a P-256 or P-521 key signed with SHA-384, which `cnsa2` on TLS 1.3 refuses.

```yaml
transport:
  output:
    type: kafka
    kafka:
      brokers: ["b-1.cluster.kafka.us-east-1.amazonaws.com:9094"]
      security_protocol: ssl
      tls:
        profile: cnsa2
        exception:
          name: msk-public-ca
          reason: the brokers serve an Amazon RSA chain
          signatures: public_pki
```

## Managed Kafka

The recommended setup on Amazon MSK is `cnsa2` with `signatures: public_pki`, as above, and the cluster on a TLS 1.3 policy. `public_pki` widens signatures only. `cnsa2`'s groups are ML-KEM-1024, its secp384r1 hybrid and secp384r1, so Redpanda Cloud, which offers secp384r1, agrees a group.

MSK and Confluent Cloud don't name their groups. A broker on X25519 or P-256 alone also needs `groups: [x25519]` or `groups: [secp256r1]` in the exception. Without it the broker ends the handshake with alert 40, handshake failure, and the error doesn't say whether the groups or the signatures failed.

| Service | TLS 1.3 | Certificate | Groups | Exception |
| --- | --- | --- | --- | --- |
| Amazon MSK [1] [2] | Provisioned clusters on Kafka 3.6 or later, with `tls.security.policy` set to `MSK-TLSv1.3-2026` (TLS 1.2 and 1.3) or `MSK-TLSv1.3-Only-2026`. The default, `MSK-TLS1.2-Default-2026`, is TLS 1.2 only, and Serverless has no policy. Suites `TLS_AES_128_GCM_SHA256` and `TLS_AES_256_GCM_SHA384` | public ACM, RSA | not named | `public_pki` |
| Confluent Cloud [3] | `TLS_AES_256_GCM_SHA384`, except Dedicated clusters created before 30 Apr 2026, which are TLS 1.2 only | Let's Encrypt, RSA | no ML-KEM | `public_pki` |
| Redpanda Cloud [4] | `TLS_AES_256_GCM_SHA384` | Let's Encrypt, RSA | `secp384r1`, no ML-KEM | `public_pki` |

An MSK cluster moves one policy at a time, so a default cluster goes to `MSK-TLSv1.3-2026` before `MSK-TLSv1.3-Only-2026`.

A cluster that stays TLS 1.2 only is the fallback, not the setup: `versions: tls12` beside `public_pki`, under an operator's OpenSSL config as above. That config holds every Kafka client in the process.

1. <https://docs.aws.amazon.com/msk/latest/developerguide/msk-tls-security-policies.html>
2. <https://docs.aws.amazon.com/msk/latest/developerguide/msk-encryption.html>
3. <https://docs.confluent.io/cloud/current/security/encrypt/tls.html>
4. <https://docs.redpanda.com/redpanda-cloud/security/cloud-encryption/>

`tests/kafka_tls_floor.rs` runs the floor rows against Apache Kafka in Docker, with a TLS 1.3 listener on an RSA-2048 chain and the two MSK suites.

## Kafka in a child process, and other programs

An app that runs librdkafka in a child process scalo never builds gives the child what scalo's own Kafka clients get on the same profile and exception. Both are in `scalo::transport::kafka` and need only `transport-kafka-config`:

```rust
use scalo::crypto::CryptoProfile;
use scalo::transport::kafka::{librdkafka_tls_settings, write_openssl_floor};

let profile = CryptoProfile::Cnsa2;
let properties = librdkafka_tls_settings(profile, None)?; // ssl.cipher.suites, ssl.curves.list, ssl.sigalgs.list
let floor = write_openssl_floor(profile, None)?; // set OPENSSL_CONF to this in the child
```

Pass the connection's `tls.exception` in place of `None` for its widened lists. An exception that enables TLS 1.2 runs the child on an OpenSSL config of your own in place of the floor file. The file is byte for byte the floor file they write. With a path, `write_openssl_floor` rewrites that path in one rename, and leaves alone a file scalo didn't write or can't read. With `None` it creates a new file in the temp directory and never writes through one that exists. scalo removes neither, so the app removes the file once the child exits.

A tool that configures OpenSSL for another program, such as the librdkafka settings of a Vector sink, maps a profile name through `CryptoProfile::openssl_lists()` rather than copying the lists. It is in `scalo::crypto`, re-exported at `scalo::tls`, and needs no `tls` feature:

```rust
use scalo::crypto::CryptoProfile;

let lists = CryptoProfile::Cnsa2.openssl_lists();
assert_eq!(lists.min_protocol, "TLSv1.3");
assert_eq!(lists.tls13_ciphersuites, "TLS_AES_256_GCM_SHA384");
assert_eq!(lists.tls12_ciphers, "");
assert_eq!(lists.groups, "MLKEM1024:SecP384r1MLKEM1024:secp384r1");
assert_eq!(lists.sigalgs, "ecdsa_secp384r1_sha384:mldsa87");
```

`"cnsa2".parse::<CryptoProfile>()` reads a profile name from config. `OpenSslLists` names the same algorithms in the same order as scalo's own TLS, so a peer configured from it agrees what a scalo end would.
