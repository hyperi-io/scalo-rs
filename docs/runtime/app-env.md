# App env and production mode

`get_app_env()` resolves the deployment environment name, and `is_production()` turns it into the switch for the production refusals. Both are separate from `RuntimeContext` ([runtime-context.md](runtime-context.md)).

## Resolution

`get_app_env()` returns the first of these that holds a value, trimmed of surrounding whitespace, else `development`:

1. `APP_ENV`
2. `ENVIRONMENT`
3. `ENV`
4. the config cascade's top-level `app_env` key, once `config::setup` has run
5. `ConfigOptions::app_env`, the app's own default, once `config::setup` has run

A variable or key that is empty or only whitespace counts as unset, so `APP_ENV=""` beside `ENVIRONMENT=production` resolves to `production`. A padded value resolves to the name inside it: `" production"` and `"production\n"` are `production`.

`app_env` is for an app that cannot set the process environment, such as an agent installed on a host: `app_env: production` in `settings.yaml`, or `MYAPP_APP_ENV=production` under the `MYAPP` prefix. An app whose config file has its own schema and cannot take the key passes its default in `ConfigOptions::app_env` instead. The variables win over both, and the key over the default.

The config cascade uses the name, in the same order, to pick `settings.{env}.yaml` -- see [config.md](../core-pillars/config.md). An `app_env` key read from `defaults.yaml`, `settings.yaml`, the managed policy or a prefixed variable picks that file too. It is the `deployment.environment.name` attribute on OTel metrics (`otel-metrics`).

## Production refusals

`is_production()` is true when that name is `production` or `prod`, in any letter case. Every other value, `staging` and `production-eu` included, is not production. It gates these refusals, each of which fails the constructor in production and passes in any other environment:

- `KafkaTransport::new`, `receiver` and `sender`, `KafkaProducer::new`, `KafkaAdmin::new`, `TopicResolver::new` and the Kafka DLQ backend (`Dlq::spawn`) refuse, via `KafkaConfig::validate`, `enable.ssl.certificate.verification: "false"` or `ssl.endpoint.identification.algorithm: none`, and a `plaintext` or `sasl_plaintext` transport without `allow_insecure_transport`, whether a typed field sets it or `librdkafka_overrides` or another raw librdkafka map does. From a raw map, a `sasl.oauthbearer.token.endpoint.url` that is not `https://` is refused, and `ssl.cipher.suites`, `ssl.curves.list` or `ssl.sigalgs.list` is refused in any environment.
- `GrpcTransport::new` and its builder refuse a `listen` off loopback with no `listen_tls`, without `allow_insecure_transport`.
- `OpenBaoProvider::new`, via `OpenBaoConfig::validate`, refuses `skip_verify`.
- `SecretCache::new` (and so `SecretsManager::new`), via `CacheConfig::validate`, refuses a disk cache with no `encryption_key` and `allow_plaintext_disk_cache` set.

## The default warning

Set `APP_ENV=production`, or `app_env: production`, on every production deployment. Left unset or blank, the app environment is development and every refusal above is off. scalo logs one warning per process the first time it falls back to the default with a subscriber that records `WARN`, so a default resolved before the logger starts does not use it up. `config::setup` resolves it once the cascade has loaded:

```text
WARN scalo::env: none of APP_ENV, ENVIRONMENT or ENV is set and the config has no app_env, so the app environment defaults to development and production-only safety checks are disabled -- set APP_ENV=production, or app_env: production in the config, on a production deployment app_env="development"
```

Setting any of the three variables, the `app_env` key or `ConfigOptions::app_env` to a non-blank value silences it, and an empty or whitespace-only value does not. The warning is compiled in with the `tracing` dependency, which the default features and every feature that reaches the refusals above enable.

## Helm detection

`is_helm()` is the other helper in `env.rs`. It returns true if `HELM_RELEASE_NAME` is set or `/etc/podinfo/labels` contains `helm.sh/chart` / `app.kubernetes.io/managed-by="Helm"`. The deployment-contract generator uses it to decide which Argo CD or Helm-specific labels to emit.

Source: [../../src/env.rs](../../src/env.rs).
