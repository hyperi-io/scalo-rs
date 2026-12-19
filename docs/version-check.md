# Version check

Non-blocking startup probe that asks a configured releases endpoint
whether a newer version of the service is available, and logs the result.
Spawned as a tokio task, fire-and-forget -- never blocks startup, never
panics, never affects exit code. Feature flag: `version-check`.

The check is OPT-OUT: wiring it into a binary is the opt-in, so `enabled`
defaults true -- and it stays inert until an `api_url` is supplied, so
nothing is ever sent unless the binary (or config) names an endpoint. An
explicit `version_check.enabled: false` in any config layer is the
opt-out and always wins. Don't want a check at all? Don't compile the
feature in.

## Quick start

`ServiceApp` binaries get the check for free from `ServiceRuntime::build`,
and the app supplies only its endpoint via the trait hook:

```rust
fn version_check_defaults(&self) -> scalo::version_check::VersionCheckConfig {
    scalo::version_check::VersionCheckConfig {
        api_url: "https://releases.example.com/api/v1/check".into(),
        ..Default::default()
    }
}
```

Outside the runtime, call it directly:

```rust
use scalo::version_check::{VersionCheck, VersionCheckConfig};

let config = VersionCheckConfig::from_cascade_or(
    "my-service",
    env!("CARGO_PKG_VERSION"),
    VersionCheckConfig {
        api_url: "https://releases.example.com/api/v1/check".into(),
        ..Default::default()
    },
);
VersionCheck::new(config).check_on_startup();
```

## Configuration

All settings live under the `version_check` cascade key. The env form
nests with a double underscore through the app's prefix, e.g.
`MY_APP_VERSION_CHECK__ENABLED=false`.

```yaml
version_check:
  enabled: true
  api_url: "https://releases.example.com/api/v1/check"
  timeout: 5
  send_instance_id: true   # false = no identifier in the payload
  instance_id: ""          # explicit override of the derived id
```

| Setting | Library default | Purpose |
| --- | --- | --- |
| `enabled` | `true` | The kill switch |
| `api_url` | empty | The endpoint |
| `timeout` | `5` | HTTP timeout in seconds |
| `send_instance_id` | `true` | `false` strips the instance id from the payload |
| `instance_id` | empty | Explicit id, sent verbatim |
| `tls` | `cnsa2`, OS roots | Client TLS for an `https://` `api_url` |

- An explicit `enabled: false` wins over any app default.
- `api_url` has no baked-in default. The binary supplies its own, and without one the check is inert.
- `instance_id` overrides the derived one.
- `tls` is the section every client takes ([api/tls.md](api/tls.md)). A releases endpoint on a public CA chain needs `exception: { name: ..., reason: ..., signatures: public_pki }`. `server_name` is refused, because the endpoint's host is the name checked.

A boolean reads `true`/`false`, `1`/`0` and `yes`/`no`/`on`/`off` in any case, `timeout` takes `5` or `"5s"`, and a number for a text key is read as its text. A value that is still unreadable, a `tls` section included, is warned about and falls to the default, and the other keys still apply, so `<PREFIX>_VERSION_CHECK__ENABLED=0` holds beside a bad `timeout`.

`from_cascade_or` overlays the cascade on the caller's defaults: a key
the cascade sets wins, an unset key falls to the given default. Plain
`from_cascade` is the same overlay on this type's own defaults.

## Payload

POST body, matching scalo-py field for field:

```json
{
  "product": "my-app",
  "current_version": "1.8.0",
  "os": "linux",
  "arch": "x86_64",
  "instance_id": "4f9f9577-e391-5835-8236-3e88e902b11b"
}
```

`deployment` is never sent: the payload struct has no such field, so
free-form deployment strings cannot leak. `instance_id` is derived from
what the app runs on -- first hit wins: explicit config id, Kubernetes
(UUIDv5 over the serviceaccount cluster CA + namespace), `/etc/machine-id`
app-scoped outside containers (Linux only), a UUID persisted in the user's config directory,
then an ephemeral UUID. The UUIDv5 namespace is shared with scalo-py, so both
chassis derive the same id on the same platform, and the derived forms are
one-way -- nothing about the host is recoverable.

The Kubernetes rung needs both `ca.crt` and `namespace` under `/var/run/secrets/kubernetes.io/serviceaccount`. A pod with its service-account token off has neither unless its chart projects them, and the id falls through to the later rungs. The [scalo-service](../charts/scalo-service/README.md) chart leaves the token unmounted unless `serviceAccount.mountToken` is on, and projects both files read-only in its place: `ca.crt` from the `kube-root-ca.crt` ConfigMap Kubernetes publishes into every namespace, and `namespace` from the Downward API. Those are the sources of Kubernetes' own token volume, minus the token, so the id matches the one a token-mounting pod derives.

## Failure handling

Everything inside the spawned check -- DNS failure, timeout, HTTP error,
malformed JSON -- is caught and logged once at WARN as
`version check failed (non-fatal)`. Air-gapped sites set
`version_check.enabled: false`. Without it the cost is one WARN line and
one connect timeout per boot, nothing more.
