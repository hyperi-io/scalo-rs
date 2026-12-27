# TLS

The `tls` feature covers both ends of a TLS connection. Every client reads one config section, `ClientTlsConfig`, and builds through `build_client_tls`. Every server reads `ServerTlsConfig` and builds a `ServerTls`, a certificate that reloads without a restart, with one handshake helper for every kind of listener. Both sections name a profile: [tls-profiles.md](../tls-profiles.md) says what each profile offers and connects to.

## Client trust

```yaml
tls:
  profile: cnsa2             # cnsa2 | cnsa2-strict | public-web (clients)
  exception:                 # widens cnsa2 for this connection, see tls-profiles.md
    name: billing-public-ca
    reason: the billing API has a public CA chain
    signatures: public_pki
  trust: native              # native | platform | bundle
  ca_paths: [/etc/tls/ca.pem]
  client_cert_path: /etc/tls/client.pem
  client_key_path: /etc/tls/client.key
  pin_sha256: ["47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="]
  server_name: logs.example.net
  key_share: profile         # profile | classical
```

The HTTP, gRPC, OTLP (both protocols), syslog, Vector-compat and Kafka transports all take this section under `tls`, and so do the OTLP metric and span exporters, under `metrics.otel.tls` and `otel_tracing.tls`. A CA list takes a single path in place of the list. An unknown key fails the load, so the old one-file `ca_path` is refused by name.

The `trust` key sets which roots a server certificate may chain to.

| `trust` | Trusts | CA files |
| --- | --- | --- |
| `native` (default) | the OS root store | trusted beside the OS store |
| `platform` | the OS verifier | trusted beside the OS store |
| `bundle` | the CA files and roots given in memory, and no others | required, unless roots are given in memory |

`native` reads the OS root store through `rustls-native-certs` and rustls checks the chain. `platform` hands the chain to the OS verifier through `rustls-platform-verifier`, which applies Windows and macOS policy and revocation.

```rust
use scalo::tls::{ClientTls, TrustChoice, build_client_tls};

let pinned = ClientTls::pinned("/etc/tls/ca.pem")
    .with_identity("/etc/tls/client.pem", "/etc/tls/client.key");
let os = ClientTls::new(TrustChoice::Platform);
let config = build_client_tls(&pinned)?;
```

An app that holds its roots in memory passes them to `ClientTls::with_roots`, as trust anchors: `webpki_roots::TLS_SERVER_ROOTS.iter().cloned()`, or the `roots` of a rustls `RootCertStore`. `bundle` trusts them alone or beside its CA files. `native` trusts them beside the OS store. `platform` takes none and the build fails. The config keeps the profile, which rustls's own `ClientConfig::builder()` leaves out. Public roots such as `webpki_roots` need the `public-web` profile or an exception for the peer, because most public chains aren't P-384.

`ClientTlsConfig::client_tls()` maps a section onto `ClientTls`, its exception included, and `ClientTls::with_exception` sets one in code. The exception is checked when the config is built, and a rejected one fails the build with `TlsError::Exception`. The identity is a PEM certificate chain and its key, and both paths may name one file holding the pair. Every file is read when the config is built, so the build fails when a file is missing, holds no certificate or key, or the key doesn't match the certificate. So does `bundle` with no CA file and no roots.

At info the build logs the connection, the profile, the exception's name, the trust choice, the numbers of CA files, in-memory roots and key pins, and whether mutual TLS is on. Each file read is logged at debug and a native root that could not be read at warn. Paths are logged, never key material.

## Pins and server name

`pin_sha256` pins the server's public key under any trust choice: the chain must still verify, then the leaf's key must match one pin. A certificate re-issued on the same key keeps working, and a re-keyed one is refused and logged at warn with its pin, so list both across a rotation. A pin is the SHA-256 of the SubjectPublicKeyInfo in base64 or 64 hex digits. Other text fails the load with `TlsError::InvalidPin`.

```bash
openssl x509 -in server.pem -pubkey -noout | openssl pkey -pubin -outform der \
  | openssl dgst -sha256 -binary | base64
```

`server_name` is the name the certificate is checked against and sent as SNI, in place of the endpoint's host. gRPC, OTLP over gRPC, Vector compat and syslog take it, and so do the exporters under `grpc`. HTTP and OTLP over HTTP check the endpoint's host, and refuse it. Kafka refuses pins, `server_name` and a classical `key_share`, takes `platform` on Windows only, and maps the rest onto librdkafka's properties ([tls-kafka.md](../tls-kafka.md)).

## gRPC and the HTTPS connector

The gRPC transports and the gRPC exporters run this config over each stream they dial. So gRPC takes every trust choice, pins and the profile like the rest. The channel asks for ALPN `h2` and refuses a server that does not agree to it. scalo enables none of tonic's own TLS features.

`HttpsConnector::new(&ClientTls, ConnectorOptions)` is a hyper-util connector that dials, then runs this config, for a `hyper_util::client::legacy::Client`. It speaks HTTP/1.1, refuses `http://`, and checks the URI's host, or `server_name` when set. `ConnectorOptions` sets the connect timeout (10 s, dial and handshake together), TCP keepalive, ALPN `http/1.1` for a gateway that requires it (`alpn_http1`, off by default, h2 is never offered), and with `transport-proxy` a `ProxyDialer`. The OTLP HTTP exporters use it.

## Client identity from bytes

An app that reads and checks the identity files itself sets `client_identity_pem` to `ClientIdentityPem::new(cert_pem, key_pem)` in place of the two paths, so no second read picks up a swapped file. `ClientTls::with_identity_pem` does the same in code. Paths and bytes both set is refused.

The key's buffer is wiped when its last copy drops, `Debug` prints `***REDACTED***`, and config neither reads nor writes the field. Kafka hands the bytes to librdkafka as `ssl.certificate.pem` and `ssl.key.pem`, and librdkafka's copy of the key is not wiped.

## Failures

A path field that holds PEM text or a line break fails the config load. Set in code, it fails the build with `TlsError::SecretRead` (`TransportError::Config` from the Kafka client), which names the field. Neither shows the value, and no error quotes what a key or certificate file holds. `TlsError::EmptyTrustStore` names `SSL_CERT_FILE` or `SSL_CERT_DIR` when one is set, because either replaces the OS root store.

`TlsFailure::find` takes an error chain, reqwest's and tonic's included, and the profile with its settings, and says why the handshake failed: `VersionMismatch`, `NoSharedParameters`, `UntrustedChain`, `NameMismatch`, `Expired`, `NotYetValid`, `PinMismatch` or `ClientCertRejected`. Each message states the cause, and `NoSharedParameters` names the exception axis to widen. None repeats what the peer sent, so an app can log it as it is. `find` returns `None` when no TLS error is in the chain, and for a TLS error it doesn't name, where a transport reports the text of rustls. `BrokerNeedsTls13` comes from the Kafka client alone.

## Server certificate

On the server side, `ServerTls` reads a certificate, its key and an optional client CA, and builds a rustls `ServerConfig` on the section's profile. The certificate and key each come from a file or a secret spec, never both, and the client CA from `ca_files` or `ca_secret`:

```yaml
tls:
  profile: cnsa2
  exception:                          # optional, as on a client
    name: old-agents
    reason: the fleet's agents have only TLS 1.2
    versions: tls12
  cert_file: /etc/tls/tls.crt         # or cert_secret: vault:kv/app/tls:cert
  key_file: /etc/tls/tls.key          # or key_secret
  ca_files: /etc/tls/ca.crt           # or a list, or ca_secret; read only with client_auth
  client_auth: none                   # none | optional | required
  reload_interval_secs: 30            # 0 turns reload off
  handshake_timeout_ms: 10000
```

A secret spec is anything `scalo::secrets::resolve` reads (`vault:`, `file:`, `aws:`, `env:`), so a `*_secret` field needs the `secrets` feature as well. Without it the load fails with `TlsError::SecretsUnsupported`.

```rust
use scalo::tls::{ServerTls, ServerTlsConfig, ServerTlsOptions};

let tls = ServerTls::load_with(&config.tls, ServerTlsOptions::http()).await?;
```

`load` uses the default options, with no ALPN. `ServerTlsOptions::http()` offers `h2` then `http/1.1`.

Startup rejects, and nothing binds, when:

- the certificate or key has no source, or one has both a file and a secret
- `client_auth` is `optional` or `required` with no CA, or the CA is set by both `ca_files` and `ca_secret`
- a file cannot be read, a PEM holds no certificate or key, or the key does not match the certificate

A CA set with `client_auth: none` checks nothing. It is logged and not read.

---

## Reload

The certificate in service sits in a `CertResolver`, the rustls `ResolvesServerCert` that every handshake asks. A reload swaps it in place, so every listener built from the same `ServerTls` serves the new certificate from its next handshake. Open connections keep the certificate they started with.

A task re-reads the sources every `reload_interval_secs`. Polling catches a Kubernetes Secret volume's symlink swap and a rotated OpenBao field the same way. The task holds the `ServerTls` weakly and stops once the last clone is dropped.

| Change | Result |
| --- | --- |
| certificate and key replaced | new certificate from the next handshake |
| client CA replaced | new config, used by the next `accept` |
| unreadable file, bad PEM, key that does not match | the certificate in service stays, one warning |
| nothing changed | nothing |

A certificate written before its key fails the key match for one poll and lands on the next. The failure is logged once and again only when it changes, with a `tls.event` security event. Every outcome is counted on `tls_certificate_reloads_total{result}`.

`ServerTls::reload()` runs the same reload on demand, for a caller with its own trigger such as a secrets rotation event. It returns `Reloaded { certificate, client_ca }`.

An app that picks its client CAs itself passes them with `ServerTls::set_client_ca(mode, cas)`. The next handshake checks clients against them. From then on the config's CA isn't read, so a CA file that goes missing holds up no certificate renewal. An empty list with `optional` or `required` is an error and changes nothing. A listener set up with `client_auth: none` admits every client until the first call, so make it before the listener accepts.

### Expiry

`tls_certificate_expiry_timestamp_seconds{listener, certificate}` is the Unix time the first of a listener's certificates expires. `certificate` is `server` for the chain served and `client_ca` for the client CAs. A renewal moves the same series, so an alert needs no certificate name:

```promql
tls_certificate_expiry_timestamp_seconds - time() < 14 * 86400
```

From 30 days before the expiry, one warning a day names the certificate's subject and the first 8 hex digits of its SHA-256. A client CA past its expiry still verifies clients, because rustls doesn't check a trust anchor's dates.

---

## Accepting connections

`ServerTls::accept(io, peer)` runs the server handshake on any `AsyncRead + AsyncWrite` stream, bounded by `handshake_timeout_ms`. A TCP listener that is not HTTP calls it per connection:

```rust
let (stream, peer) = listener.accept().await?;
let tls = tls.clone();
tokio::spawn(async move {
    let Ok(stream) = tls.accept(stream, Some(peer)).await else {
        return; // counted and logged by accept
    };
    // read frames from `stream`
});
```

| Metric | Labels |
| --- | --- |
| `tls_handshakes_total` | `protocol`, `key_exchange`, `exception` |
| `tls_client_handshakes_total` | `protocol`, `exception` |
| `tls_handshake_failures_total` | `reason` |
| `tls_certificate_reloads_total` | `result` |
| `tls_certificate_expiry_timestamp_seconds` | `listener`, `certificate` |
| `tls_tls12_handshakes_total` | `role`, `profile` |
| `kafka_tls_floor` | `state` |

The label values:

- `protocol` is `1.2` or `1.3`.
- `key_exchange` is `mlkem1024` for ML-KEM-1024 alone, `post_quantum` for the hybrids and ML-KEM-768, or `classical`.
- `exception` is the exception's name, or `none`. On `tls_client_handshakes_total` it is `public-web` on that profile without one.
- `tls_client_handshakes_total` counts a full client handshake once the server's signature verifies. A resumed session isn't counted.
- `reason` is `error` or `timeout`. `result` is `success` or `failure`.
- `role` is `client` or `server`.
- `kafka_tls_floor` is 1 on the `state` of the OpenSSL floor file Kafka clients run on (`written`, `operator`, `unset` or `failed`), see [tls-kafka.md](../tls-kafka.md#admission-and-self-test).

A failed handshake logs at debug. For each listener, at most one of each kind in 10 s also emits a `tls.event` security event with that peer's address. The kinds are a timeout, an offer with nothing in common, a refused client certificate and anything else. `tls_handshake_failures_total` counts them all. The event needs the `logger` feature and the counter `metrics-core`. A TLS 1.2 handshake, on either side, logs at warn once an hour for each side and profile, and `tls_tls12_handshakes_total` counts every one.

A client that offers nothing the listener accepts logs at warn, with its address, the reason and the cipher suites, groups and signature schemes it offered (the first 32 of each). Each address logs once an hour, and at most 256 addresses an hour for each listener.

For axum, `scalo::http_server::TlsListener` wraps a `TcpListener` and a `ServerTls`, runs each handshake in its own task, and hands axum the finished streams. `HttpServer` uses it, see [http-server.md](http-server.md#tls).

`ServerTls::acceptor()` returns a `tokio_rustls::TlsAcceptor` on the config in service, for a caller driving its own handshake. Take one per connection, because a client CA change replaces the config.
