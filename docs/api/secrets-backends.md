# Secrets backends

The options of the two backends that take more than a path: OpenBao and AWS Secrets Manager. For the rest of the config, see [secrets.md](secrets.md).

## OpenBao

The `openbao` block under `secrets` takes `address` and `auth`. The rest is optional:

- `namespace`
- `ca_cert`, a PEM CA file
- `skip_verify`, default `false` and rejected in production
- `tls`, the section every scalo client reads
- `timeout_secs`, the seconds one request may take, a login included

`timeout_secs` defaults to 60 and `0` sets no limit. A server that never answers fails the lookup rather than hanging startup. `auth.method` picks the fields that go with it:

| `method` | Fields |
| --- | --- |
| `token` | `token` |
| `approle` (or `app_role`) | `role_id`, `secret_id`, `mount` (default `approle`) |
| `kubernetes` | `role`, `token_path`, `mount` |

The `kubernetes` method's `token_path` defaults to the pod's service account token. Its `mount` defaults to `kubernetes`.

## OpenBao TLS

An `https://` address connects on the `tls` section's profile, `cnsa2` by default, like every other scalo client. `skip_verify` and an `http://` address keep vaultrs's own client, off the profile. A `tls` section beside either one, or a `server_name`, fails the build.

An OpenBao on a P-256 or RSA chain needs an [exception](../tls-exceptions.md) naming its signature. Under an exception a redirect to another origin is refused, an HA standby's redirect to the active node included. Point the address at the active node.

```yaml
openbao:
  address: https://openbao.example.com:8200
  tls:
    exception:
      name: k3s
      reason: the cluster CA signs P-256
      signatures: [ecdsa_secp256r1_sha256]
```

`ca_cert`, else `VAULT_CACERT` and `VAULT_CAPATH`, adds CA files to `tls.ca_paths`. `VAULT_CLIENT_CERT` and `VAULT_CLIENT_KEY` set the client certificate when `tls` names none.

## OpenBao environment

`OpenBaoConfig::from_env()` builds the connection from the variables below. A `vault:` credential spec falls back to it when `secrets.openbao` is unset. It needs `VAULT_ADDR` and one auth method. The first set wins: a token (`VAULT_TOKEN`, else the token file), then AppRole, then Kubernetes. Every variable but `VAULT_TOKEN_FILE` also reads its `OPENBAO_*` and `BAO_*` names as deprecated fallbacks.

| Variable | Sets |
| --- | --- |
| `VAULT_ADDR` | `address` |
| `VAULT_TOKEN` | the token for `token` auth |
| `VAULT_TOKEN_FILE` | the token file, `~/.vault-token` when unset |
| `VAULT_ROLE_ID`, `VAULT_SECRET_ID` | `approle` auth, mount `approle` |
| `VAULT_K8S_ROLE` | `kubernetes` auth, default token path and mount |
| `VAULT_NAMESPACE` | `namespace` |
| `VAULT_CACERT` | `ca_cert` |
| `VAULT_SKIP_VERIFY` | `skip_verify` |
| `VAULT_CLIENT_TIMEOUT` | `timeout_secs`, a trailing `s` is accepted |

## AWS Secrets Manager

`aws` takes `region` and `endpoint_url`, both optional. An unset region is left to the AWS SDK's own resolution chain. The AWS SDK keeps its own TLS.

---

## Related

- [secrets.md](secrets.md) -- backends, credential specs and config
- [secrets-runtime.md](secrets-runtime.md) -- caching, rotation events and health checks
- [../tls-profiles.md](../tls-profiles.md) -- the `cnsa2` profile and its exceptions
- Source: [../../crates/scalo/src/sub/secrets/](../../crates/scalo/src/sub/secrets/)
