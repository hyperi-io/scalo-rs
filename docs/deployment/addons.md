# Add-on binaries

A contract can name binaries the image downloads at build time and installs beside the app's, such as a sidecar executable the app launches. Each is pinned to a SHA-256 per architecture, and the Dockerfile refuses a file that doesn't match. The rest of the contract is in [contract.md](contract.md).

```rust
addons: vec![AddonBinary {
    name: "tool".into(),
    version: "1.2.3".into(),
    url_template: "https://dl.example.com/{version}/tool-{machine}.tar.gz".into(),
    sha256: [
        ("amd64".into(), "<64 hex digits>".into()),
        ("arm64".into(), "<64 hex digits>".into()),
    ]
    .into(),
    binary_path: "tool-1.2.3/bin/tool".into(),
    licence_paths: vec!["tool-1.2.3/LICENSE".into()],
}],
```

## Fields

An `AddonBinary` has these fields:

| Field | Default | Notes |
| --- | --- | --- |
| `name` | required | File name under `/usr/local/bin`, unique |
| `version` | empty | What `{version}` stands for in the URL |
| `url_template` | required | `https://`, with `{arch}`, `{machine}`, `{version}` |
| `sha256` | required | 64 lowercase hex digits per architecture (`amd64`, `arm64`) |
| `binary_path` | empty | Binary inside a gzip tarball, else the download is it |
| `licence_paths` | `[]` | Tarball files, kept under `/usr/share/licenses/<name>/` |

## What the build does

`{arch}` is `amd64` or `arm64`, and `{machine}` is `x86_64` or `aarch64`.

- Each add-on gets a stage per architecture that runs `ADD --checksum=sha256:<digest> <url>`, so BuildKit fails the build on a mismatch.
- An architecture with no digest gets a stage that fails the build. Nothing is fetched unchecked.
- The image takes only the installed binary and licences, so it holds no download tool.
- `generate_dockerfile` and `generate_runtime_stage` put the stages ahead of the image's own stage.
- `ADD --checksum` needs BuildKit (Dockerfile syntax 1.6 or later). A builder without it rejects the flag.
- The digest proves the file is the one you pinned. It doesn't prove the publisher's build is sound, so pin what you reviewed.

## What `validate()` refuses

An add-on with no `sha256`, a digest that isn't 64 lowercase hex digits, an architecture other than `amd64` or `arm64`, a URL that isn't `https://` or has a placeholder in its host, a space, quote, `$` or backtick in the URL, a `{` that isn't a known placeholder, `{version}` with no `version`, a path with `..`, an absolute path or odd characters, licences with no `binary_path`, and a `name` shared with the app's binary or another add-on. The error names `addons[<name>].<field>`.

## Chart and schema

The scalo-service chart reads none of it, so a contract renders the same Kubernetes objects with or without add-ons. `addons` is left out of the JSON while empty, and the v4 schema gains it as an optional key, so every contract that validated still does.
