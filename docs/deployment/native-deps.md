# Native Deps

A release build links every C library the Kafka transport and the spool use -- librdkafka, OpenSSL, zlib, zstd -- statically, so the image installs none of them. libgit2 (`directory-config-git`) is the one runtime package left.

`NativeDepsContract` is the bookkeeping. The Dockerfile generator reads
it and emits the right `apt-get` block, with no per-app hand-coding.

rdkafka-sys runs with `dynamic-linking`, which finds librdkafka through pkg-config. The release build points pkg-config at a static-only prefix that hyperi-ci builds once per library release (hyperi-io/hyperi-ci#742): `librdkafka.a` with SSL and zstd, OpenSSL on its LTS line (pinned in hyperi-ci's `versions.yaml`), zstd and zlib, each with its `.pc` file. The build sets:

| Variable | Value |
| --- | --- |
| `PKG_CONFIG_PATH` | the prefix's `lib/pkgconfig` |
| `RDKAFKA_STATIC` | `1`, so pkg-config emits the static link line |
| `OPENSSL_STATIC` | `1` |
| `OPENSSL_DIR` | the prefix |

The static librdkafka has no libcurl and no libsasl2, so `sasl.oauthbearer.method: oidc` and GSSAPI are unavailable. SCRAM and PLAIN over TLS need neither.

That OpenSSL is built with `--openssldir=/etc/ssl`, so it reads CA certificates from `/etc/ssl/cert.pem` and `/etc/ssl/certs`. Every generated image installs `ca-certificates`, which fills `/etc/ssl/certs`.

A local dev build with none of those set links the system `librdkafka-dev` dynamically.

macOS has no prefix. There rdkafka-sys runs with `cmake-build` instead, building librdkafka (SSL, zstd, zlib), OpenSSL and zstd from source and linking them statically, so the build host needs `cmake` and the binary needs no Homebrew librdkafka. zlib is the system `libz`. The two features never meet on one target: `Cargo.toml` declares `rdkafka` once per target. That holds only under Cargo resolver 2 or later in the consuming workspace, which edition 2021 and 2024 packages get by default. A virtual workspace must set `resolver = "2"` or `"3"` itself, or resolver 1 merges the macOS features into the Linux build.

librdkafka, OpenSSL, `rdkafka` and `rdkafka-sys` take each release with no 7-day cooldown: they are mature, very widely used libraries, and staying current outweighs the delay. The versions are still pinned with checksums.

---

## Auto-detection from features

The usual path is `for_scalo_features()`. Pass the same feature flags
the app enables on scalo, get back the runtime packages and
any custom APT repos:

```rust
use scalo::deployment::NativeDepsContract;

let deps = NativeDepsContract::for_scalo_features(
    &["transport-kafka", "spool", "secrets", "directory-config-git"],
    "debian:trixie-slim",
);
// deps.apt_repos    = []
// deps.apt_packages = ["libgit2-1.9"]
```

`NativeDepsContract::COMPILED_FEATURES` is the list of compiled scalo features that need a runtime package, read from the crate's own `cfg!(feature = ...)`. Pass it instead of a hand-kept list: `for_scalo_features(NativeDepsContract::COMPILED_FEATURES, base)`. Cargo unifies features, so it names what the linked binary has. Run from the app's own code (`generate-artefacts` is one). A build tool outside the app reads `Cargo.toml` with `from_cargo_toml()`.

Runtime package names are release-specific, so the mapping needs to know
which distro release the base image is. `for_features()` takes that release
as a `BaseDistro` directly, and `for_scalo_features()` resolves it, in order:

1. `deployment.base_distro` in the config cascade, if set and recognised.
2. The env var `DEPLOYMENT__BASE_DISTRO` - the same key's ENV-layer spelling.
3. The base image tag, if it positively names a release.
4. Otherwise the default (`resolute`), recorded in
   `unresolved_base_image` so the generated Dockerfile has a warning.

Step 2 sets the release where no config file does. `generate-artefacts` loads
the app's config before it builds the contract, so the YAML key and the env var
both work there.

An unrecognised value at step 1 or 2 is treated as unset and falls through, so a
typo cannot pin the release to something nobody asked for, and cannot suppress a
correctly-spelled value in the layer below it.

If an explicit release CONTRADICTS a base image that names its own - say
`base_distro: noble` against `base_image: debian:trixie-slim` - the explicit
value still wins, because config beats a string. But the result is a Dockerfile
whose `FROM` and whose package names are for different releases, which is
almost never intended, so the generator stamps a second warning naming both.
Fix one of the two rather than shipping it.

Tag derivation strips any digest, ignores a registry port, and tests each
hyphen-separated component - so `debian:trixie-slim`, `rust:1-trixie` and
`ubuntu:24.04` all resolve. A codename wins wherever it appears, and a bare version <!-- prose-disable-line DOC-AGE-3 -->
number counts only on the `debian` and `ubuntu` images themselves, because
`postgres:13-bookworm` is postgres 13 on bookworm, not Debian 13. A
digest-pinned or rolling tag (`ghcr.io/org/base@sha256:...`, `:stable`), or a
version tag on some other image (`ghcr.io/org/base:13`), names no release and
reaches step 4. The default base, `ubuntu:26.04@sha256:...`, keeps its
tag beside the digest, so it resolves at step 3. Pinning a digest is what the
container standard asks for, so with a digest-only reference state the release
alongside it:

```yaml
deployment:
  base_image: ghcr.io/org/base@sha256:...
  base_distro: trixie      # resolute|trixie|bookworm|noble|jammy|focal
```

```bash
# Equivalent, with no config file.
DEPLOYMENT__BASE_DISTRO=trixie <app> generate-artefacts --output-dir ci-artefacts
```

What the release decides:

| Release | libgit2 |
| --- | --- |
| `resolute` (default) | `libgit2-1.9` |
| `trixie` | `libgit2-1.9` |
| `bookworm` | `libgit2-1.5` |
| `noble` | `libgit2-1.7` |
| `jammy` | `libgit2-1.1` |
| `focal` | `libgit2-28` |

---

## Feature -> package map

The runtime packages each feature needs in the image:

| Feature | Runtime packages |
| --- | --- |
| `directory-config-git` | libgit2, from the release table above |
| Kafka, spool, HTTP, secrets and OTel features | - |
| pure-Rust features | - |

The Kafka, spool, HTTP, secrets and OTel features (`transport-kafka`, `dlq-kafka*`, `spool`, `tiered-sink`, `http`, `secrets*`, `otel*`) link their C libraries statically or use none, and pure-Rust ones such as `cli`, `logger`, `deployment` and `metrics` need nothing. Only librdkafka brings OpenSSL: `cargo tree --all-features -i openssl-sys` finds no other path.

`NativeDepsContract::default()` is empty too. A contract that doesn't populate `native_deps` gives a production Dockerfile with `ca-certificates` alone.

---

## Custom APT repos

An app that needs a third-party package adds an `AptRepoContract` to `apt_repos`. An empty `codename` takes the release resolved above, and a set one is used as written, for a repository whose suites do not follow the distro's:

```rust
let mut deps = NativeDepsContract::for_scalo_features(&["directory-config-git"], "debian:trixie-slim");
deps.apt_repos.push(AptRepoContract {
    key_url: "https://apt.example.com/archive.key".into(),
    keyring: "/usr/share/keyrings/example.gpg".into(),
    url: "https://apt.example.com/deb".into(),
    codename: String::new(),
    key_fingerprint: "0123456789ABCDEF0123456789ABCDEF01234567".into(),
    packages: vec!["example-runtime".into()],
    install_env: Default::default(),
});
```

A repo's `install_env` sets environment for the `apt-get install` of that repo's packages only, as a prefix on that one command and never as an image `ENV`. A package that refuses to install until a licence is accepted takes `install_env: {"ACCEPT_EULA": "Y"}`, and the generator gives that repo its own install line, `&& ACCEPT_EULA='Y' apt-get install -y --no-install-recommends <packages>`.

The build puts the pinned key alone in the keyring, whatever else the file holds, and fails unless that keyring's one primary key is the pinned one, so a compromised mirror can't substitute or add its own. `key_fingerprint` is the primary key's, in uppercase hex with no spaces. An empty value skips the check and trusts every key in the file. A rotated key fails the build, here or when APT checks the repository's signature: re-derive the fingerprint rather than dropping the check. Pinning makes trust-on-first-use a one-time event. It doesn't prove the key was legitimate to begin with.

The key is fetched in a stage of its own, on trixie:

```dockerfile
# The APT repositories' signing keys. curl and gnupg stay in this stage.
FROM debian:trixie-slim AS apt-keys
# Apt versions are unpinned because Debian drops superseded ones, so the digest-pinned base is what fixes the release.
# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates curl gnupg \
    && mkdir -p /usr/share/keyrings \
    && curl -fsSL https://apt.example.com/archive.key -o /tmp/repo-key.asc \
    && GNUPGHOME="$(mktemp -d)" && export GNUPGHOME \
    && gpg --batch --import /tmp/repo-key.asc \
    && gpg --batch --output /usr/share/keyrings/example.gpg --export 0123456789ABCDEF0123456789ABCDEF01234567 \
    && gpg --show-keys --with-colons /usr/share/keyrings/example.gpg > /tmp/repo-key.info \
    && test "$(awk -F: '/^(pub|sub):/ { kind = $1 } /^fpr:/ && kind == "pub" { print $10 }' /tmp/repo-key.info)" = "0123456789ABCDEF0123456789ABCDEF01234567" \
    && rm -rf /var/lib/apt/lists/*
```

And in the runtime stage:

```dockerfile
COPY --from=apt-keys /usr/share/keyrings/example.gpg /usr/share/keyrings/example.gpg
# Runtime shared libraries for dynamically-linked Rust crates.
# Apt versions are unpinned because Debian drops superseded ones, so the digest-pinned base is what fixes the release.
# hadolint ignore=DL3008
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && echo "deb [signed-by=/usr/share/keyrings/example.gpg] \
       https://apt.example.com/deb trixie main" \
       > /etc/apt/sources.list.d/example.list \
    && apt-get update && apt-get install -y --no-install-recommends \
       example-runtime libgit2-1.9 \
    && rm -rf /var/lib/apt/lists/*
```

Fetching a key puts neither `curl` nor `gnupg` in the runtime image. List one the app calls in `apt_packages`. A development image has `curl`.

Each repo's `keyring` is an absolute path ending in `.gpg`, in a folder the build makes when it isn't there. Each part of the path takes letters, digits, `.`, `_` and `-`, and can't start with a dot. The file name is the repo's own, because its sources list is named after it.

Package versions are deliberately not pinned, and the `# hadolint ignore=DL3008`
pragma says so to the linter. Debian's archive drops a superseded version, so a
pinned one breaks the build within weeks. What makes the install reproducible is
the digest-pinned base image, which fixes the release.

When the release could not be derived, the same block is preceded by a
`# WARNING:` comment naming the base image and the release assumed, so a
wrong guess shows up in the artefact rather than as "Unable to locate
package" in a build log.

---

## Build host vs runtime host

What each host needs installed:

| Where | Needs |
| --- | --- |
| release build, a CI runner | the static prefix, plus `libgit2-dev` |
| local dev build | `librdkafka-dev` and `libgit2-dev` |
| runtime host, the image | libgit2 for the release, nothing else |

`libgit2-dev` and the runtime libgit2 are for `directory-config-git` only, and on the default `resolute` the runtime package is `libgit2-1.9`.

`NativeDepsContract` describes the **runtime** side only -- what ships
in the image. hyperi-ci handles build-host packages separately by
sniffing `Cargo.lock` for `-sys` crates and installing matching `-dev`
packages on the runner.

### glibc: keep runtime >= build

scalo links glibc dynamically, so the rule is **glibc(runtime image)
>= glibc(build host)**. A binary built against a newer glibc fails at
startup on an older one (`version 'GLIBC_x.yz' not found`). The default `base_image` is [`DEFAULT_BASE_IMAGE`](../../src/deployment/registry.rs), pinned by digest, and its glibc is newer than the Debian trixie CI builders', so a binary built there runs on the default.

That mapping is not taken on trust. `tier_a_dockerfile_with_native_deps_builds`
(`tests/e2e/contract_artefacts.rs`) generates a Dockerfile for the default base
with the kafka, spool, secrets and git features plus a signed third-party repo,
BUILDS it, and then asserts inside the image that the repo's package and
`libgit2.so` are present. A package search would not prove this either way -
Debian's package pages do not surface `Provides:`, so a package that resolves
perfectly well can look absent. Only a build settles it.

If you OVERRIDE `deployment.base_image`, keep its glibc >= the build
host's (Debian trixie, glibc 2.41):

| Runtime image | Safe |
| --- | --- |
| `ubuntu:26.04@sha256:...` (default) | yes -- newer glibc |
| `debian:trixie-slim` | yes -- same release |
| a newer Debian or Ubuntu release | yes -- newer glibc |
| an older Debian or Ubuntu | no -- older glibc, so build on that base too |
| distroless `cc-debian*` | no -- see below |

Distroless is not a glibc problem: `cc-debian13` is trixie, so the glibc
matches. It has no apt, so the contract cannot install a package into it, and
the generator only builds `apt-get` images.

musl images (alpine) are **not supported**: the native deps above
(rdkafka, libgit2, openssl, `aws-lc-sys`) link glibc.

---

## Reading from `Cargo.toml`

`from_cargo_toml()` parses the `scalo` features array from the
app's `Cargo.toml` and runs the same mapping -- for tooling that won't
hard-code the feature list:

```rust
let deps = NativeDepsContract::from_cargo_toml(
    Path::new("Cargo.toml"),
    &base_image_from_cascade(),
);
```

Single-line and multi-line `features = [...]` forms are both
recognised. Returns empty (`is_empty() == true`) on parse failure or
when the dependency is absent -- no panic, no surprise build break.

---

## Validation

No `validate_native_deps()` -- the generator is the source of truth.
To catch drift between an app's features and its installed packages,
run `generate-artefacts` in CI and diff the produced `Dockerfile.runtime`
against the committed copy. See [artefacts.md](artefacts.md) for the
drift-detection pattern.

---

## API surface

The public native-deps items, each with its job.

| Item | Purpose |
| --- | --- |
| `NativeDepsContract` | the contract, below |
| `NativeDepsContract::for_features(&[..], BaseDistro)` | Build for a stated release, nothing inferred |
| `NativeDepsContract::for_scalo_features(&[..], base)` | Build from feature names, resolving the release |
| `NativeDepsContract::COMPILED_FEATURES` | The compiled scalo features that need a runtime package |
| `NativeDepsContract::from_cargo_toml(path, base)` | Parse features out of `Cargo.toml` |
| `NativeDepsContract::is_empty()` | True if no packages to install |
| `BaseDistro` | The distro release the package names target |
| `base_distro_from_cascade()` / `resolve_base_distro(base)` | Cascade reader / full resolution |
| `DEFAULT_BASE_DISTRO` | the release when nothing answers, `resolute` |
| `AptRepoContract` | one custom APT repo, below |

`NativeDepsContract` holds `apt_repos`, `apt_packages`, `distro`, `unresolved_base_image` and `contradicted_base_image`. `AptRepoContract` holds `key_url`, `keyring`, `url`, `codename`, `key_fingerprint`, `packages` and `install_env`.

---

## Related

- [contract.md](contract.md) -- `native_deps` field on the contract
- [artefacts.md](artefacts.md) -- the generated APT block in `Dockerfile.runtime`
- [../feature-flags.md](../feature-flags.md) -- which features pull which deps
- Source: [../../src/deployment/native_deps.rs](../../src/deployment/native_deps.rs)
