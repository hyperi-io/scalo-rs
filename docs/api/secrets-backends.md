# OpenBao options

The `openbao` block under `secrets` takes the options below. For the rest of the config, see [secrets.md](secrets.md).

`openbao` takes `address`, `auth`, and optionally `namespace`, `ca_cert` (a PEM CA file), `skip_verify` (default `false`, rejected under a production profile), `tls` and `timeout_secs`, the seconds one request may take, a login included (default 60, `0` for none, and `VAULT_CLIENT_TIMEOUT` where the config comes from the `VAULT_*` environment), so a server that never answers fails the lookup rather than hanging startup. `auth.method` picks the fields that go with it:

| `method` | Fields |
| --- | --- |
| `token` | `token` |
| `approle` (or `app_role`) | `role_id`, `secret_id`, `mount` (default `approle`) |
| `kubernetes` | `role`, `token_path`, `mount` |

The `kubernetes` method's `token_path` defaults to the pod's service account token, and its `mount` defaults to `kubernetes`.

---

## Related

- [secrets.md](secrets.md) -- backends, credential specs, config and the TLS options of an OpenBao address
- [secrets-runtime.md](secrets-runtime.md) -- caching, rotation events and health checks
- Source: [../../src/secrets/](../../src/secrets/)
