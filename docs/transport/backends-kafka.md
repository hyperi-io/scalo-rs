# Kafka backend

The Kafka backend's setup, providers, TLS and security floor. Sending, receiving, lag metrics and outage behaviour have their own pages: [sending](backends-kafka-sending.md), [receiving](backends-kafka-receiving.md), [lag and statistics](backends-kafka-lag.md) and [outages and refused credentials](backends-kafka-outages.md). The other backends are compared in [backends.md](backends.md).

---

## Setup

`rdkafka`, linked statically in the hyperi-ci release build and against the system `librdkafka-dev` in a dev build -- see [../feature-flags.md](../feature-flags.md#native-dependencies) for the package matrix. Profile-based config (`production`, `devtest`) with `librdkafka_overrides` for fine control. Supports auto-discovery (`auto_discover: true` with include/exclude regex), SASL/SSL, suppression rules (`_load` masks `_land` by convention).

```yaml
transport:
  output:
    type: kafka
    kafka:
      profile: production
      brokers: ["kafka-0:9092", "kafka-1:9092"]
      group: my-app
      topics: ["events.land"]
      security_protocol: sasl_ssl
      sasl_mechanism: SCRAM-SHA-512
      sasl_username: myapp
```

The cascade does not expand `${...}` in a file, so set `sasl_password` in the environment ([../core-pillars/config.md](../core-pillars/config.md)).

An app that holds a `KafkaConfig` layers the flat env names over the cascade with `self.kafka.apply_flat_env("MY_APP_KAFKA")` in its `ApplyFlatEnv` impl. That reads `MY_APP_KAFKA_BOOTSTRAP_SERVERS`, `MY_APP_KAFKA_SASL_MECHANISM` and the rest of `KafkaConfig::env_var_docs("MY_APP_KAFKA")`. An unset or empty variable leaves the loaded value, and the standard `KAFKA_*` name is the fallback. `KafkaConfig::from_env(prefix)` is the same names on a default config.

---

## Providers

`provider` sets `security_protocol` and `sasl_mechanism` for a known platform, so neither is set by hand. The table matches scalo-py's ([providers.rs](../../crates/scalo/src/sub/transport/kafka/providers.rs)).

| `provider` | `security_protocol` | `sasl_mechanism` | In `contract::DEFAULT_ALLOWED` |
| --- | --- | --- | --- |
| `strimzi` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `redpanda` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `strimzi-no-tls` | `SASL_PLAINTEXT` | `SCRAM-SHA-512` | no |
| `redpanda-no-tls` | `SASL_PLAINTEXT` | `SCRAM-SHA-512` | no |
| `msk` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `redpanda-cloud` | `SASL_SSL` | `SCRAM-SHA-512` | yes |
| `confluent-cloud` | `SASL_SSL` | `PLAIN` | yes |
| `plaintext` | `PLAINTEXT` | - | yes |
| `msk_iam` | `SASL_SSL` | `OAUTHBEARER` | no, and `apply_provider` refuses it |

The `-no-tls` keys are the same self-hosted brokers on a TLS-off listener. Only SCRAM has one, because its challenge-response never sends the password. A strict allow-list built on `DEFAULT_ALLOWED` refuses both, and in production the security floor below refuses `sasl_plaintext` unless `allow_insecure_transport` is set.

---

## TLS and CA trust

- TLS: the `tls` section every transport reads ([../api/tls.md](../api/tls.md#client-trust)), mapped onto librdkafka's properties. `trust: bundle` with one CA file sets `ssl.ca.location`, and several files, or `native` with files (the OS store read through `rustls-native-certs`, then the files), go into `ssl.ca.pem`. The profile sets `ssl.cipher.suites`, `ssl.curves.list` and `ssl.sigalgs.list`, a `tls.exception` widens its groups, signatures and TLS 1.2 suites, and its version floor goes through `OPENSSL_CONF` ([../tls-kafka.md](../tls-kafka.md)). A raw map that sets one of the three lists fails the load. An app running librdkafka in a child process gets the profile's properties and floor file from `librdkafka_tls_settings` and `write_openssl_floor` ([../tls-kafka.md](../tls-kafka.md#kafka-in-a-child-process-and-other-programs)).

  Pins, `server_name` and a classical `key_share` are refused, and `platform` is the Windows store, Windows only.
- CA trust: with TLS on (`ssl` or `sasl_ssl`) and neither `tls.ca_paths` nor a raw `ssl.ca.location` or `ssl.ca.pem` set, the consumer, producer and admin clients set `ssl.ca.location` to the bundle `SSL_CERT_FILE` names, else the directory `SSL_CERT_DIR` names, else `probe`. librdkafka's probe reads neither variable, so a private CA a deployment delivers through `SSL_CERT_FILE` is passed on, and with neither set the statically linked OpenSSL still finds the system bundle on RHEL and UBI bases as well as Debian. A blank variable counts as unset. A CA named anywhere wins.

---

## Security floor

Every constructor that builds a client from a `KafkaConfig` applies `provider`, then runs `KafkaConfig::validate`: `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new` and its profile shorthands, `KafkaAdmin::new`, `TopicResolver::new` and the Kafka DLQ backend. In any environment it rejects an unknown `provider`, `msk_iam` (AWS IAM auth needs a SigV4-signed OAUTHBEARER token, which scalo cannot generate, so use `msk` with SCRAM), a `PLAIN` or `OAUTHBEARER` SASL mechanism unless the transport is `sasl_ssl`, any other mechanism on a protocol that is not `sasl_*`, and the removed `ssl_skip_verify` key (trust the broker's CA with `tls.ca_paths`).

Where `APP_ENV` (else `ENVIRONMENT`, else `ENV`) is `production` or `prod`, it rejects certificate verification turned off in a raw librdkafka map or `ssl.endpoint.identification.algorithm: none`, and `plaintext` or `sasl_plaintext` without `allow_insecure_transport: true`. In production it rejects a raw map's `sasl.oauthbearer.token.endpoint.url` that is not an `https` URL (a URL with no scheme included), which would send the OAUTHBEARER client secret in cleartext. That key has no typed field. In any environment it rejects a raw map that sets `ssl.cipher.suites`, `ssl.curves.list` or `ssl.sigalgs.list`, which `tls.profile` and `tls.exception` own.

Each rule judges the typed field and every value `librdkafka_overrides`, `sizing.producer_librdkafka`, `sizing.consumer_librdkafka` or `extra_config` gives `security.protocol`, `sasl.mechanism` (or `sasl.mechanisms`), `enable.ssl.certificate.verification` or `ssl.endpoint.identification.algorithm`, keys and values in any case, so no raw map takes a client below the floor. A refusal a raw map caused names the map and the key. The consumer runs the typed `security_protocol` and `sasl_mechanism` over those maps, and the producer and admin clients run the maps' values, so an override to `ssl` does not lift a typed `plaintext` either. The refusal is `TransportError::Config`.

`Dlq::spawn` leaves a refused Kafka backend out with a WARN and runs the others (see [the DLQ page](../pipeline/dlq.md)). `producer_client_config` does neither step, so an app building its own client from it calls `apply_provider` and `validate` first.

---

## Client build errors

When librdkafka rejects a key, a value or a combination of them, such as `enable.idempotence: true` with `acks: 1`, building a client fails with `TransportError::Config`, which `is_fatal()` reports, so the app stops rather than retrying. That holds for `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new`, `KafkaAdmin::new` and the admin's group consumers. The message names the client, the key and librdkafka's reason. librdkafka quotes some refused values in that reason, so the configured value, whole and every whitespace- or comma-separated token of it, is replaced by `<redacted>`. A failure to start librdkafka's threads is `TransportError::Connection`.

---

Source: [../../crates/scalo/src/sub/transport/kafka/](../../crates/scalo/src/sub/transport/kafka/).
