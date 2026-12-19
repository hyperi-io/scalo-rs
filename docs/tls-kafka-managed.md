# Managed Kafka TLS

How the `cnsa2` profile meets Amazon MSK, Confluent Cloud and Redpanda Cloud. The profile, the floor file and the exceptions are in [tls-kafka.md](tls-kafka.md).

The recommended setup on Amazon MSK is `cnsa2` with `signatures: public_pki`, as in the [example in tls-kafka.md](tls-kafka.md#exceptions-on-kafka), and the cluster on a TLS 1.3 policy. `public_pki` widens signatures only. `cnsa2`'s groups are ML-KEM-1024, its secp384r1 hybrid and secp384r1, so Redpanda Cloud, which offers secp384r1, agrees a group.

MSK and Confluent Cloud don't name their groups. A broker on X25519 or P-256 alone also needs `groups: [x25519]` or `groups: [secp256r1]` in the exception. Without it the broker ends the handshake with alert 40, handshake failure, and the error doesn't say whether the groups or the signatures failed.

The table lists what each service offers and the exception it needs.

| Service | TLS 1.3 | Certificate | Groups | Exception |
| --- | --- | --- | --- | --- |
| Amazon MSK [1] [2] | By policy, provisioned only | public ACM, RSA | not named | `public_pki` |
| Confluent Cloud [3] | `TLS_AES_256_GCM_SHA384` | Let's Encrypt, RSA | no ML-KEM | `public_pki` |
| Redpanda Cloud [4] | `TLS_AES_256_GCM_SHA384` | Let's Encrypt, RSA | `secp384r1`, no ML-KEM | `public_pki` |

- Amazon MSK offers TLS 1.3 on provisioned clusters on Kafka 3.6 or later, with `tls.security.policy` set to `MSK-TLSv1.3-2026` (TLS 1.2 and 1.3) or `MSK-TLSv1.3-Only-2026`. The default, `MSK-TLS1.2-Default-2026`, is TLS 1.2 only, and Serverless has no policy. The suites are `TLS_AES_128_GCM_SHA256` and `TLS_AES_256_GCM_SHA384`.
- Confluent Cloud is TLS 1.3 except on Dedicated clusters created before 30 Apr 2026, which are TLS 1.2 only.

An MSK cluster moves one policy at a time, so a default cluster goes to `MSK-TLSv1.3-2026` before `MSK-TLSv1.3-Only-2026`.

A cluster that stays TLS 1.2 only is the fallback, not the setup: `versions: tls12` beside `public_pki`, under an operator's OpenSSL config as in [the floor file's admission rules](tls-kafka.md#admission-and-self-test). That config holds every Kafka client in the process.

1. <https://docs.aws.amazon.com/msk/latest/developerguide/msk-tls-security-policies.html>
2. <https://docs.aws.amazon.com/msk/latest/developerguide/msk-encryption.html>
3. <https://docs.confluent.io/cloud/current/security/encrypt/tls.html>
4. <https://docs.redpanda.com/redpanda-cloud/security/cloud-encryption/>
