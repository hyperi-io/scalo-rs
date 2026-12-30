// Project:   scalo
// File:      crates/scalo/src/sub/secrets/resolve.rs
// Purpose:   Credential spec resolution (env, file, vault, aws, literal) over the secrets module
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Credential specification resolution.
//!
//! Resolves credential specs in these formats:
//! - `vault:mount/path:key` -- fetch from OpenBao via [`super::SecretsManager`]
//!   (requires the `secrets-vault` feature). The KV v2 `data` segment is
//!   optional
//! - `bao:mount/path:key` / `openbao:mount/path:key` -- the same lookup under
//!   the names the OpenBao tooling uses
//! - `file:path` -- read a local file, typically a mounted Kubernetes Secret
//! - `aws:secret_id` or `aws:secret_id:key` -- fetch from AWS Secrets Manager
//!   (requires the `secrets-aws` feature)
//! - `env:VAR_NAME`   -- read from the environment. Hard error if unset
//! - any other string -- used as a literal value
//!
//! Folded in from the former `credential` module so data-plane services
//! (fetcher credentials, etc.) share one spec syntax via `scalo::secrets`.

use thiserror::Error;

/// Errors that can arise resolving a credential spec.
#[derive(Debug, Error)]
pub enum CredentialError {
    /// An `env:` spec referenced a variable that is not set.
    #[error("environment variable '{name}' is not set")]
    MissingEnvVar {
        /// Name of the missing environment variable.
        name: String,
    },

    /// A `vault:` lookup failed.
    #[error("vault resolution failed: {0}")]
    Vault(String),

    /// A `file:` read failed.
    #[error("file credential '{path}' could not be read: {message}")]
    File {
        /// Path the spec named.
        path: String,
        /// What the file provider reported.
        message: String,
    },

    /// An `aws:` lookup failed.
    #[error("aws resolution failed: {0}")]
    Aws(String),

    /// The spec was malformed.
    #[error("invalid credential spec: {0}")]
    BadSpec(String),

    /// A `vault:` spec was used without the `secrets-vault` feature.
    #[error("vault: spec requires the `secrets-vault` feature to be enabled")]
    VaultUnsupported,

    /// An `aws:` spec was used without the `secrets-aws` feature.
    #[error("aws: spec requires the `secrets-aws` feature to be enabled")]
    AwsUnsupported,
}

/// Resolve a credential spec to its plaintext value.
///
/// - `vault:mount/path:key`, `bao:mount/path:key` and `openbao:mount/path:key`
///   resolve via OpenBao (needs `secrets-vault`)
/// - `file:path` reads a local file
/// - `aws:secret_id` or `aws:secret_id:key` resolves via AWS Secrets Manager
///   (needs `secrets-aws`)
/// - `env:VAR` reads the environment
/// - anything else is returned as a literal
///
/// # Errors
/// Returns [`CredentialError`] if an `env:` variable is unset, a `file:` path
/// cannot be read, a `vault:` or `aws:` lookup fails, the spec is malformed, or
/// the spec names a provider whose feature is not enabled.
pub async fn resolve(spec: &str) -> Result<String, CredentialError> {
    match parse(spec)? {
        Spec::Vault { path, key } => resolve_vault(spec, path, key).await,
        Spec::File(path) => resolve_file(spec, path).await,
        Spec::Aws { secret_id, key } => resolve_aws(spec, secret_id, key).await,
        Spec::Env(var_name) => resolve_env(var_name),
        Spec::Literal => Ok(spec.to_string()),
    }
}

/// Resolve `spec` as a reference only: the strict form of [`resolve`], for a
/// field that must never hold the credential itself.
///
/// A spec that [`is_reference`] doesn't accept is an error, where [`resolve`]
/// returns it as the value. Then [`check_spec`] rejects a malformed spec, and
/// [`resolve`] reads the provider. No error repeats the spec when it names no
/// provider, because that text is most often the secret pasted into the field.
///
/// The future is boxed: the AWS provider's future nests deep enough that
/// holding it inline overflows rustc's layout depth inside a caller's async
/// block.
///
/// # Errors
/// [`CredentialError::BadSpec`] when `spec` names no provider or is malformed,
/// and any error of [`resolve`] when the lookup fails.
pub fn resolve_reference(
    spec: &str,
) -> std::pin::Pin<Box<dyn Future<Output = Result<String, CredentialError>> + Send + '_>> {
    Box::pin(async move {
        if !is_reference(spec) {
            return Err(CredentialError::BadSpec(format!(
                "not a 'provider:path[:key]' reference -- use one of {}. The value is not \
                 repeated here because a spec naming no provider is usually the secret itself",
                PREFIXES.join(", ")
            )));
        }
        check_spec(spec)?;
        resolve(spec).await
    })
}

/// The provider prefixes [`resolve`] matches, each exactly as written.
const PREFIXES: [&str; 6] = crate::sensitive::REFERENCE_PREFIXES;

/// A credential spec split by provider.
enum Spec<'a> {
    Vault {
        path: &'a str,
        key: &'a str,
    },
    File(&'a str),
    Aws {
        secret_id: &'a str,
        key: Option<&'a str>,
    },
    Env(&'a str),
    Literal,
}

/// Split `spec` the way [`resolve`] reads it.
fn parse(spec: &str) -> Result<Spec<'_>, CredentialError> {
    let pasted = PREFIXES.into_iter().find(|prefix| {
        let rest = spec.strip_prefix(prefix).and_then(|s| s.strip_prefix(':'));
        rest.is_some_and(|rest| crate::sensitive::is_pasted_text(rest.as_bytes()))
    });
    if let Some(prefix) = pasted {
        return Err(CredentialError::BadSpec(format!(
            "a {prefix}: spec says where the secret is, and this one holds PEM text or a line \
             break. The value is not repeated here"
        )));
    }
    Ok(match spec.split_once(':') {
        Some(("vault" | "bao" | "openbao", rest)) => {
            let (path, key) = parse_vault_spec(rest)?;
            Spec::Vault { path, key }
        }
        Some(("file", path)) => Spec::File(parse_file_spec(path)?),
        Some(("aws", rest)) => {
            let (secret_id, key) = parse_aws_spec(rest)?;
            Spec::Aws { secret_id, key }
        }
        Some(("env", var_name)) => Spec::Env(var_name),
        _ => Spec::Literal,
    })
}

/// Whether `spec` names a provider, so its text is a reference and never the
/// credential itself. A near miss such as `Vault:` or ` env:` counts.
#[must_use]
pub fn is_reference(spec: &str) -> bool {
    near_miss(spec).is_some() || !matches!(parse(spec), Ok(Spec::Literal))
}

/// The provider prefix `spec` was meant to carry but [`resolve`] will not
/// match, because of its case or leading whitespace.
fn near_miss(spec: &str) -> Option<&'static str> {
    let (head, _) = spec.trim_start().split_once(':')?;
    PREFIXES.into_iter().find(|prefix| {
        head.eq_ignore_ascii_case(prefix) && !spec.starts_with(&format!("{prefix}:"))
    })
}

/// Check `spec` at config load, without reading any provider.
///
/// [`resolve`] passes a spec it cannot read through as a literal, so a typo
/// reaches a driver as a password and fails there. This rejects the shapes
/// `resolve` would reject, a provider this build lacks the feature for, and a
/// prefix that is right but for its case or leading whitespace. A literal
/// passes. No message quotes more of the spec than its prefix.
///
/// # Errors
/// [`CredentialError::BadSpec`] for a malformed spec or a near-miss prefix,
/// [`CredentialError::VaultUnsupported`] or
/// [`CredentialError::AwsUnsupported`] when the feature is not compiled in.
pub fn check_spec(spec: &str) -> Result<(), CredentialError> {
    if let Some(prefix) = near_miss(spec) {
        return Err(CredentialError::BadSpec(format!(
            "a `{prefix}:` spec is matched exactly -- write it in lower case with no \
             leading space"
        )));
    }
    match parse(spec).map_err(|_| shape_error(spec))? {
        Spec::Vault { .. } if !cfg!(feature = "secrets-vault") => {
            Err(CredentialError::VaultUnsupported)
        }
        Spec::Aws { .. } if !cfg!(feature = "secrets-aws") => Err(CredentialError::AwsUnsupported),
        _ => Ok(()),
    }
}

/// The parse error for `spec` with its path and key left out.
fn shape_error(spec: &str) -> CredentialError {
    let expected = match spec.split_once(':').map(|(prefix, _)| prefix) {
        Some("aws") => "aws:secret_id or aws:secret_id:key, not an ARN",
        Some("file") => "file:path",
        Some(prefix @ ("vault" | "bao" | "openbao")) => {
            return CredentialError::BadSpec(format!(
                "a {prefix}: spec is {prefix}:mount/path:key and this one is missing a part"
            ));
        }
        _ => "a known shape",
    };
    CredentialError::BadSpec(format!("expected {expected}"))
}

/// Split the path and key out of a `vault:` spec.
///
/// Shape is checked before any provider work so a malformed spec reads the same
/// whether or not the `secrets-vault` feature is compiled in.
fn parse_vault_spec(rest: &str) -> Result<(&str, &str), CredentialError> {
    match rest.split_once(':') {
        Some((path, key)) if !path.is_empty() && !key.is_empty() => Ok((path, key)),
        _ => Err(CredentialError::BadSpec(format!(
            "invalid vault spec '{rest}', expected 'mount/path:key' with both parts present"
        ))),
    }
}

/// Check the path of a `file:` spec.
fn parse_file_spec(path: &str) -> Result<&str, CredentialError> {
    if path.is_empty() {
        return Err(CredentialError::BadSpec(
            "invalid file spec, expected 'file:path'".to_string(),
        ));
    }
    Ok(path)
}

/// Split the secret id and the optional JSON key out of an `aws:` spec.
///
/// An ARN is refused rather than split: it carries colons of its own, so the
/// `aws:secret_id[:key]` shape cannot say where the id ends.
fn parse_aws_spec(rest: &str) -> Result<(&str, Option<&str>), CredentialError> {
    if rest.starts_with("arn:") {
        return Err(CredentialError::BadSpec(format!(
            "aws spec '{rest}' names an ARN, which this shape cannot express because an \
             ARN contains colons -- use the secret name, or declare an `aws` source in \
             `secrets.sources` to look one up by ARN"
        )));
    }
    let (secret_id, key) = match rest.split_once(':') {
        Some((id, key)) => (id, Some(key)),
        None => (rest, None),
    };
    if secret_id.is_empty() {
        return Err(CredentialError::BadSpec(
            "invalid aws spec, expected 'aws:secret_id' or 'aws:secret_id:key'".to_string(),
        ));
    }
    if key == Some("") {
        return Err(CredentialError::BadSpec(format!(
            "invalid aws spec '{rest}', the key after the last ':' is empty -- drop the \
             trailing ':' for the whole secret, or name the JSON key"
        )));
    }
    Ok((secret_id, key))
}

/// The source name a one-off lookup registers its spec under.
///
/// [`super::SecretCache`] keys on the source name and binds the disk tier's
/// AEAD to it, and that disk tier is shared by every scalo process running as
/// this user, so a name fixed per provider would serve one spec's secret to the
/// next spec that asks.
fn one_off_source_name(spec: &str) -> String {
    format!("credential-spec:{spec}")
}

/// Turn the cache off for a one-off lookup.
///
/// A `file:` manager is discarded after the single read, and a shared `vault:` or
/// `aws:` manager reads through its provider each time, so a secret rotated at
/// the source is never served from a cached copy.
fn without_cache(config: &mut super::SecretsConfig) {
    config.cache = super::CacheConfig {
        enabled: false,
        ..super::CacheConfig::default()
    };
}

/// Resolve an optional credential spec -- returns `None` for `None`/empty.
///
/// # Errors
/// Returns [`CredentialError`] if a non-empty inner spec fails to resolve
/// (see [`resolve`]).
pub async fn resolve_optional(spec: Option<&str>) -> Result<Option<String>, CredentialError> {
    match spec {
        Some("") | None => Ok(None),
        Some(s) => Ok(Some(resolve(s).await?)),
    }
}

fn resolve_env(var_name: &str) -> Result<String, CredentialError> {
    crate::env::var(var_name).ok_or_else(|| CredentialError::MissingEnvVar {
        name: var_name.to_string(),
    })
}

/// The `SecretsConfig` a one-off `file:` read runs against.
///
/// Nothing is cached: a mounted Kubernetes Secret is rewritten in place when it
/// rotates, so a cached copy would keep serving the retired value.
fn file_lookup_config() -> super::SecretsConfig {
    let mut config = super::SecretsConfig::default();
    without_cache(&mut config);
    config
}

/// Read a `file:` credential straight from disk.
async fn resolve_file(spec: &str, path: &str) -> Result<String, CredentialError> {
    use super::{SecretSource, SecretsManager};

    let failed = |message: String| CredentialError::File {
        path: path.to_string(),
        message,
    };

    let name = one_off_source_name(spec);
    let mut config = file_lookup_config();
    config.sources.insert(
        name.clone(),
        SecretSource::File {
            path: path.to_string(),
        },
    );

    let secrets = SecretsManager::new(config)
        .map_err(|e| failed(format!("failed to initialise secrets manager: {e}")))?;
    let value = secrets
        .get(&name)
        .await
        .map_err(|e| failed(e.to_string()))?;
    if value.as_bytes().is_empty() {
        return Err(failed(
            "file is empty, which is a mount or rotation failure rather than a credential"
                .to_string(),
        ));
    }
    let text = value
        .as_str()
        .map_err(|e| failed(format!("file secret not valid UTF-8: {e}")))?;
    tracing::debug!(path = path, "resolved file credential");
    // A Windows editor saves a leading byte-order mark, which no credential holds.
    Ok(text.trim_prefix('\u{feff}').to_string())
}

/// The `SecretsConfig` a one-off `vault:` lookup runs against, with an OpenBao
/// connection resolved from the `secrets` config section or the environment.
///
/// Resolving it is the whole point. `SecretsConfig::default()` leaves `openbao`
/// as `None`, `SecretsManager::new` then builds no vault provider, and every
/// lookup is refused with `provider not configured: openbao` before an address
/// or token is read -- so `VAULT_ADDR` could not influence it and no `vault:`
/// spec ever resolved.
#[cfg(all(feature = "secrets-vault", feature = "config"))]
fn secrets_config_for_lookup() -> Result<super::SecretsConfig, CredentialError> {
    let mut config =
        super::SecretsConfig::from_cascade().map_err(|e| CredentialError::Vault(e.to_string()))?;
    if config.openbao.is_none() {
        config.openbao = super::OpenBaoConfig::from_env();
    }
    if config.openbao.is_none() {
        return Err(CredentialError::Vault(
            "no OpenBao connection configured. Set VAULT_ADDR plus one of \
             VAULT_TOKEN, a token in VAULT_TOKEN_FILE or ~/.vault-token, \
             VAULT_ROLE_ID + VAULT_SECRET_ID or VAULT_K8S_ROLE \
             (OPENBAO_* and BAO_* are accepted as legacy fallbacks), or declare \
             a `secrets.openbao` section in the config"
                .to_string(),
        ));
    }
    // A one-off lookup builds only its own provider: `AwsProvider::new` blocks
    // on the runtime, which panics on the task a `vault:` lookup runs on.
    #[cfg(feature = "secrets-aws")]
    {
        config.aws = None;
    }
    without_cache(&mut config);
    Ok(config)
}

/// Without the `config` feature there is nothing to read the OpenBao address
/// from, so say that rather than failing later as an unconfigured provider.
#[cfg(all(feature = "secrets-vault", not(feature = "config")))]
fn secrets_config_for_lookup() -> Result<super::SecretsConfig, CredentialError> {
    Err(CredentialError::Vault(
        "vault: specs need the `config` feature enabled to read the OpenBao \
         connection from the environment or the config cascade"
            .to_string(),
    ))
}

/// The shared manager that every one-off `vault:` lookup against one OpenBao
/// connection uses, so its provider logs in once and later lookups reuse the
/// client.
///
/// The key is a digest of the whole resolved connection, credential included,
/// so a token file rewritten while the process runs resolves to a new key and
/// a new manager rather than the old token.
#[cfg(feature = "secrets-vault")]
async fn shared_vault_manager(
    config: super::SecretsConfig,
) -> Result<std::sync::Arc<super::SecretsManager>, CredentialError> {
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};

    use super::{SecretsConfig, SecretsManager};

    static MANAGERS: OnceLock<tokio::sync::Mutex<HashMap<[u8; 32], Arc<SecretsManager>>>> =
        OnceLock::new();

    let Some(openbao) = config.openbao else {
        unreachable!("invariant: secrets_config_for_lookup always sets the openbao section")
    };
    let key = connection_digest(&openbao);

    // Held across the build, so concurrent first lookups build the manager once.
    let mut managers = MANAGERS
        .get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
        .lock()
        .await;
    if let Some(manager) = managers.get(&key) {
        return Ok(Arc::clone(manager));
    }

    let mut build = SecretsConfig {
        openbao: Some(openbao),
        ..SecretsConfig::default()
    };
    without_cache(&mut build);
    let manager = Arc::new(SecretsManager::new(build).map_err(|e| {
        CredentialError::Vault(format!("failed to initialise secrets manager: {e}"))
    })?);
    managers.insert(key, Arc::clone(&manager));
    Ok(manager)
}

/// SHA-256 over every field of an OpenBao connection, each one NUL-terminated.
#[cfg(feature = "secrets-vault")]
fn connection_digest(openbao: &super::OpenBaoConfig) -> [u8; 32] {
    use sha2::{Digest, Sha256};

    use super::OpenBaoAuth;

    let mut hasher = Sha256::new();
    let mut field = |value: &str| {
        hasher.update(value.as_bytes());
        hasher.update(b"\0");
    };
    field(&openbao.address);
    field(openbao.namespace.as_deref().unwrap_or(""));
    field(openbao.ca_cert.as_deref().unwrap_or(""));
    field(if openbao.skip_verify { "1" } else { "0" });
    field(&openbao.timeout_secs.to_string());
    match &openbao.auth {
        OpenBaoAuth::Token { token } => {
            field("token");
            field(token.expose());
        }
        OpenBaoAuth::AppRole {
            role_id,
            secret_id,
            mount,
        } => {
            field("approle");
            field(role_id);
            field(secret_id.expose());
            field(mount);
        }
        OpenBaoAuth::Kubernetes {
            role,
            token_path,
            mount,
        } => {
            field("kubernetes");
            field(role);
            field(token_path);
            field(mount);
        }
    }
    hasher.finalize().into()
}

#[cfg(feature = "secrets-vault")]
async fn resolve_vault(spec: &str, path: &str, key: &str) -> Result<String, CredentialError> {
    use super::SecretSource;

    let name = one_off_source_name(spec);
    let secrets = shared_vault_manager(secrets_config_for_lookup()?).await?;
    let value = secrets
        .get_one_off(
            &name,
            &SecretSource::OpenBao {
                path: path.to_string(),
                key: key.to_string(),
            },
        )
        .await
        .map_err(|e| CredentialError::Vault(format!("lookup failed for {path}:{key}: {e}")))?;
    let text = value
        .as_str()
        .map_err(|e| CredentialError::Vault(format!("vault secret not valid UTF-8: {e}")))?;
    tracing::debug!(path = path, key = key, "resolved vault credential");
    Ok(text.to_string())
}

#[cfg(not(feature = "secrets-vault"))]
async fn resolve_vault(_spec: &str, _path: &str, _key: &str) -> Result<String, CredentialError> {
    Err(CredentialError::VaultUnsupported)
}

/// The `SecretsConfig` a one-off `aws:` lookup runs against.
///
/// `SecretsManager::new` builds the AWS provider only when `aws` is set, so an
/// absent section is filled from the standard `AWS_*` variables rather than
/// left to fail later as an unconfigured provider.
#[cfg(feature = "secrets-aws")]
fn secrets_config_for_aws_lookup() -> Result<super::SecretsConfig, CredentialError> {
    let mut config =
        super::SecretsConfig::from_cascade().map_err(|e| CredentialError::Aws(e.to_string()))?;
    if config.aws.is_none() {
        #[cfg(feature = "config")]
        {
            config.aws = Some(super::AwsConfig::from_env());
        }
        #[cfg(not(feature = "config"))]
        {
            config.aws = Some(super::AwsConfig::default());
        }
    }
    #[cfg(feature = "secrets-vault")]
    {
        config.openbao = None;
    }
    without_cache(&mut config);
    Ok(config)
}

/// The shared manager that every one-off `aws:` lookup in the process uses.
///
/// Building a manager loads the SDK config, the expensive part of an `aws:`
/// lookup, so each region and endpoint pair builds one manager and later
/// lookups reuse it. `AwsProvider::new` reads nothing else from the config,
/// and the SDK refreshes the credentials it found itself, so the pair is the
/// whole key.
#[cfg(feature = "secrets-aws")]
async fn shared_aws_manager(
    config: super::SecretsConfig,
) -> Result<std::sync::Arc<super::SecretsManager>, CredentialError> {
    use std::collections::HashMap;
    use std::sync::{Arc, OnceLock};

    use super::{SecretsConfig, SecretsManager};

    type Managers =
        tokio::sync::Mutex<HashMap<(Option<String>, Option<String>), Arc<SecretsManager>>>;
    static MANAGERS: OnceLock<Managers> = OnceLock::new();

    let Some(aws) = config.aws else {
        unreachable!("invariant: secrets_config_for_aws_lookup always sets the aws section")
    };
    let key = (aws.region.clone(), aws.endpoint_url.clone());

    // Held across the build, so concurrent first lookups build the manager once.
    let mut managers = MANAGERS
        .get_or_init(|| tokio::sync::Mutex::new(HashMap::new()))
        .lock()
        .await;
    if let Some(manager) = managers.get(&key) {
        return Ok(Arc::clone(manager));
    }

    let mut build = SecretsConfig {
        aws: Some(aws),
        ..SecretsConfig::default()
    };
    without_cache(&mut build);
    // `AwsProvider::new` loads the SDK config with `Handle::block_on`, which
    // panics on a thread that is driving tasks (`src/sub/secrets/aws.rs`).
    let manager = tokio::task::spawn_blocking(move || SecretsManager::new(build))
        .await
        .map_err(|e| CredentialError::Aws(format!("secrets manager task failed: {e}")))?
        .map_err(|e| CredentialError::Aws(format!("failed to initialise secrets manager: {e}")))?;
    let manager = Arc::new(manager);
    managers.insert(key, Arc::clone(&manager));
    Ok(manager)
}

#[cfg(feature = "secrets-aws")]
async fn resolve_aws(
    spec: &str,
    secret_id: &str,
    key: Option<&str>,
) -> Result<String, CredentialError> {
    use super::SecretSource;

    let name = one_off_source_name(spec);
    let secrets = shared_aws_manager(secrets_config_for_aws_lookup()?).await?;
    let value = secrets
        .get_one_off(
            &name,
            &SecretSource::Aws {
                secret_id: secret_id.to_string(),
                key: key.map(str::to_string),
            },
        )
        .await
        .map_err(|e| CredentialError::Aws(format!("lookup failed for {secret_id}: {e}")))?;
    let text = value
        .as_str()
        .map_err(|e| CredentialError::Aws(format!("aws secret not valid UTF-8: {e}")))?;
    tracing::debug!(secret_id = secret_id, "resolved aws credential");
    Ok(text.to_string())
}

#[cfg(not(feature = "secrets-aws"))]
async fn resolve_aws(
    _spec: &str,
    _secret_id: &str,
    _key: Option<&str>,
) -> Result<String, CredentialError> {
    Err(CredentialError::AwsUnsupported)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn resolve_literal() {
        let v = resolve("my-secret-value").await.unwrap();
        assert_eq!(v, "my-secret-value");
    }

    #[test]
    fn resolve_env_set() {
        temp_env::with_var("SCALO_TEST_CRED", Some("value-123"), || {
            assert_eq!(resolve_env("SCALO_TEST_CRED").unwrap(), "value-123");
        });
    }

    #[test]
    fn resolve_env_missing() {
        temp_env::with_var("SCALO_NONEXISTENT_XYZ", None::<&str>, || {
            let err = resolve_env("SCALO_NONEXISTENT_XYZ").unwrap_err();
            match err {
                CredentialError::MissingEnvVar { name } => {
                    assert_eq!(name, "SCALO_NONEXISTENT_XYZ");
                }
                other => panic!("expected MissingEnvVar, got {other:?}"),
            }
        });
    }

    /// `check_spec` agrees with `resolve` on shape, flags near-miss prefixes
    /// and missing features, never echoes a path or key, and passes literals.
    #[test]
    fn check_spec_cases() {
        let vault_ok = cfg!(feature = "secrets-vault");
        let aws_ok = cfg!(feature = "secrets-aws");
        // (spec, ok, is_reference)
        let cases: &[(&str, bool, bool)] = &[
            ("hunter2", true, false),
            ("", true, false),
            ("postgres://u:p@h/db", true, false),
            ("env:DB_PASSWORD", true, true),
            ("file:/run/secrets/db", true, true),
            ("vault:kv/data/db:password", vault_ok, true),
            ("openbao:kv/db:password", vault_ok, true),
            ("aws:db-secret:password", aws_ok, true),
            ("vault:kv/data/db", false, true),
            ("bao:kv/db:", false, true),
            ("file:", false, true),
            ("aws:arn:aws:secretsmanager:x", false, true),
            ("Vault:kv/db:password", false, true),
            (" env:DB_PASSWORD", false, true),
            ("FILE:/run/secrets/db", false, true),
        ];
        for (spec, ok, reference) in cases {
            let checked = check_spec(spec);
            assert_eq!(checked.is_ok(), *ok, "{spec:?}: {checked:?}");
            assert_eq!(is_reference(spec), *reference, "{spec:?}");
            if let Err(err) = checked {
                let text = err.to_string();
                for secret_part in [
                    "kv/",
                    "db-secret",
                    "password",
                    "/run/secrets",
                    "DB_PASSWORD",
                ] {
                    assert!(!text.contains(secret_part), "{spec:?} leaked: {text}");
                }
            }
        }
    }

    /// A strict resolve returns a reference's value and refuses anything else,
    /// with no error that repeats a spec naming no provider or its parts.
    #[tokio::test]
    async fn resolve_reference_refuses_what_resolve_would_use_as_a_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "mounted-secret").unwrap();
        let file_spec = format!("file:{}", path.display());

        // (name, spec, the value it resolves to, or None when it is refused)
        let cases: [(&str, &str, Option<&str>); 11] = [
            ("a file reference", &file_spec, Some("mounted-secret")),
            ("a literal", "eyJhbGciOiJIUzI1NiJ9.pasted-token", None),
            (
                "a connection string",
                "postgres://user:pw-12345@host/db",
                None,
            ),
            ("an empty spec", "", None),
            ("an unknown provider", "gcp:projects/p/secrets/s", None),
            ("a near miss in case", "FILE:/run/secrets/pw-12345", None),
            ("a near miss with leading space", " env:PW_12345", None),
            ("a vault spec with no key", "vault:kv/pw-12345", None),
            ("an empty file path", "file:", None),
            (
                "a key after file:",
                "file:-----BEGIN KEY-----pw-12345",
                None,
            ),
            ("a line break after env:", "env:PW_12345\n", None),
        ];
        for (name, spec, want) in cases {
            let got = resolve_reference(spec).await;
            match (want, got) {
                (Some(want), Ok(value)) => assert_eq!(value, want, "{name}"),
                (None, Err(err)) => {
                    let text = err.to_string();
                    for part in ["pasted-token", "pw-12345", "projects/p", "eyJ"] {
                        assert!(!text.contains(part), "{name}: leaked {part:?} in {text}");
                    }
                }
                (want, got) => panic!("{name}: wanted {want:?}, got {got:?}"),
            }
        }

        let no_provider = resolve_reference("hunter2").await.unwrap_err();
        std::assert_matches!(no_provider, CredentialError::BadSpec(ref m) if m.contains("vault, bao, openbao, file, aws, env"));
        let missing = resolve_reference("env:SCALO_REFERENCE_UNSET_XYZ").await;
        std::assert_matches!(missing, Err(CredentialError::MissingEnvVar { .. }));
    }

    #[tokio::test]
    async fn resolve_optional_none_returns_none() {
        assert!(resolve_optional(None).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn resolve_optional_empty_returns_none() {
        assert!(resolve_optional(Some("")).await.unwrap().is_none());
    }

    #[tokio::test]
    #[cfg(not(feature = "secrets-vault"))]
    async fn vault_without_feature_returns_clear_error() {
        let err = resolve("vault:secret/x:k").await.unwrap_err();
        std::assert_matches!(err, CredentialError::VaultUnsupported);
    }

    /// A `vault:` spec with no address configured must say which variables to
    /// set. `provider not configured: openbao` would read as a scalo build
    /// problem rather than "you have not told me where OpenBao is".
    #[tokio::test]
    #[cfg(all(feature = "secrets-vault", feature = "config"))]
    async fn vault_without_an_address_names_the_variables_to_set() {
        let err = temp_env::async_with_vars(
            [
                ("VAULT_ADDR", None::<&str>),
                ("OPENBAO_ADDR", None),
                ("BAO_ADDR", None),
            ],
            async { resolve("vault:secret/x:k").await.unwrap_err().to_string() },
        )
        .await;

        assert!(
            !err.contains("provider not configured"),
            "the unconfigured-provider dead end is back: {err}"
        );
        assert!(
            err.contains("VAULT_ADDR"),
            "the error must name VAULT_ADDR: {err}"
        );
    }

    /// A `vault:` lookup builds the OpenBao provider alone, so a cascaded
    /// `secrets.aws` section, whose provider blocks on the runtime, cannot
    /// panic the task the lookup runs on.
    #[tokio::test]
    #[cfg(all(feature = "secrets-vault", feature = "secrets-aws", feature = "config"))]
    async fn a_vault_lookup_ignores_a_cascaded_aws_section() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("settings.yaml"),
            "secrets:\n  aws:\n    region: us-east-1\n",
        )
        .unwrap();
        crate::config::setup(crate::config::ConfigOptions {
            config_paths: vec![dir.path().to_path_buf()],
            ..crate::config::ConfigOptions::default()
        })
        .unwrap();

        // Nothing listens on the discard port, so the lookup fails fast.
        let err = temp_env::async_with_vars(
            [
                ("VAULT_ADDR", Some("http://127.0.0.1:9")),
                ("VAULT_TOKEN", Some("probe")),
            ],
            async { resolve("vault:kv/x:k").await.unwrap_err() },
        )
        .await;
        std::assert_matches!(err, CredentialError::Vault(_), "{err:?}");
    }

    /// The file's contents, without a leading byte-order mark.
    #[tokio::test]
    async fn file_spec_reads_the_file_contents() {
        for written in ["mounted-secret", "\u{feff}mounted-secret"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("token");
            std::fs::write(&path, written).unwrap();

            let spec = format!("file:{}", path.display());
            assert_eq!(
                resolve(&spec).await.unwrap(),
                "mounted-secret",
                "{written:?}"
            );
        }
    }

    /// A mounted Kubernetes Secret is rewritten in place when it rotates, so the
    /// one-off read must not cache. The config here is the one a `file:` spec
    /// runs against, given a live directory and the plaintext opt-in, so both
    /// cache tiers would answer the second read if `enabled` ever flipped to
    /// true and the rotated value would be missed.
    #[tokio::test]
    async fn file_lookups_do_not_cache_a_rotated_value() {
        use super::super::{SecretSource, SecretsManager};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("token");
        std::fs::write(&path, "before-rotation").unwrap();

        let name = one_off_source_name("file:token");
        let mut config = file_lookup_config();
        config.cache.directory = Some(dir.path().join("cache"));
        config.cache.allow_plaintext_disk_cache = true;
        config.sources.insert(
            name.clone(),
            SecretSource::File {
                path: path.display().to_string(),
            },
        );
        let secrets = SecretsManager::new(config).unwrap();

        let before = secrets.get(&name).await.unwrap();
        assert_eq!(before.as_str().unwrap(), "before-rotation");

        std::fs::write(&path, "after-rotation").unwrap();
        let after = secrets.get(&name).await.unwrap();
        assert_eq!(
            after.as_str().unwrap(),
            "after-rotation",
            "a rotated mount must not be answered from cache"
        );
    }

    /// The disk cache tier is shared by every scalo process running as this
    /// user and is keyed on the source name, so two one-off lookups must not
    /// register under the same name or the second spec reads the first spec's
    /// secret. `SecretSource::File` stands in for the providers that need a
    /// server.
    #[tokio::test]
    async fn one_off_lookups_do_not_share_a_cache_entry() {
        use super::super::CacheConfig;

        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("first");
        let second = dir.path().join("second");
        std::fs::write(&first, "first-secret").unwrap();
        std::fs::write(&second, "second-secret").unwrap();

        let cache = CacheConfig {
            enabled: true,
            directory: Some(dir.path().join("cache")),
            encryption_key: Some(crate::SensitiveString::from("cache-encryption-key")),
            ..CacheConfig::default()
        };

        assert_eq!(
            read_through_shared_cache(&cache, "file:first", &first).await,
            "first-secret"
        );
        assert_eq!(
            read_through_shared_cache(&cache, "file:second", &second).await,
            "second-secret",
            "the second spec must read its own secret, not the first spec's cached one"
        );
    }

    /// One spec's read through a fresh manager over a shared cache directory,
    /// as two scalo processes resolving two specs would see it.
    async fn read_through_shared_cache(
        cache: &super::super::CacheConfig,
        spec: &str,
        path: &std::path::Path,
    ) -> String {
        use super::super::{SecretSource, SecretsConfig, SecretsManager};

        let name = one_off_source_name(spec);
        let config = SecretsConfig {
            cache: cache.clone(),
            sources: [(
                name.clone(),
                SecretSource::File {
                    path: path.display().to_string(),
                },
            )]
            .into_iter()
            .collect(),
            ..SecretsConfig::default()
        };
        let secrets = SecretsManager::new(config).unwrap();
        let value = secrets.get(&name).await.unwrap();
        value.as_str().unwrap().to_string()
    }

    /// A zero-byte secret file is a mount or rotation failure, and resolving it
    /// to an empty password hands the failure to whatever authenticates next.
    #[tokio::test]
    async fn file_spec_refuses_a_zero_byte_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty-token");
        std::fs::write(&path, "").unwrap();

        let err = resolve(&format!("file:{}", path.display()))
            .await
            .unwrap_err()
            .to_string();

        assert!(
            err.contains(&path.display().to_string()),
            "the refusal must name the path: {err}"
        );
    }

    /// An empty path is a malformed spec whatever the feature set, and reaching
    /// the filesystem with it would only produce a confusing read error.
    #[tokio::test]
    async fn file_spec_with_no_path_is_refused() {
        let err = resolve("file:").await.unwrap_err();
        std::assert_matches!(
            err,
            CredentialError::BadSpec(_),
            "expected BadSpec, got {err:?}"
        );
    }

    /// Spec shape is checked before provider dispatch, so an empty secret id is
    /// refused under every feature set rather than reported as a missing
    /// feature.
    #[tokio::test]
    async fn aws_spec_with_no_secret_id_is_refused() {
        let err = resolve("aws:").await.unwrap_err();
        std::assert_matches!(
            err,
            CredentialError::BadSpec(_),
            "expected BadSpec, got {err:?}"
        );
    }

    /// An `aws:` ARN cannot be split into id and key, so refuse it and name the
    /// way around it rather than looking up the leading fragment.
    #[tokio::test]
    async fn aws_spec_refuses_an_arn() {
        let err = resolve("aws:arn:aws:secretsmanager:ap-southeast-2:1:secret:x")
            .await
            .unwrap_err()
            .to_string();

        assert!(err.contains("ARN"), "the refusal must name the ARN: {err}");
        assert!(
            err.contains("secrets.sources"),
            "the refusal must name the way around it: {err}"
        );
    }

    /// A trailing ':' with nothing after it is a typo, not a request for the
    /// whole secret, so refuse it by name rather than look up an empty JSON key.
    #[tokio::test]
    async fn aws_spec_with_an_empty_key_is_refused() {
        let err = resolve("aws:name:").await.unwrap_err();
        std::assert_matches!(
            err,
            CredentialError::BadSpec(_),
            "expected BadSpec, got {err:?}"
        );
        assert!(
            err.to_string().contains("'name:'"),
            "the refusal must name the spec: {err}"
        );
        assert_eq!(parse_aws_spec("name").unwrap(), ("name", None));
        assert_eq!(parse_aws_spec("name:key").unwrap(), ("name", Some("key")));
    }

    /// A `vault:` spec with no key cannot be served, so refuse it before the
    /// round trip rather than reading the whole secret and finding no key.
    #[tokio::test]
    async fn vault_spec_with_no_key_is_refused() {
        for spec in ["vault:secret/x:", "vault:secret/x"] {
            let err = resolve(spec).await.unwrap_err();
            std::assert_matches!(
                err,
                CredentialError::BadSpec(_),
                "{spec} must be refused as malformed, got {err:?}"
            );
        }
    }

    /// A one-off vault lookup throws its manager away after the read, so a
    /// cache entry can only be read back by a different spec or a different
    /// process.
    #[test]
    #[cfg(all(feature = "secrets-vault", feature = "config"))]
    fn vault_lookup_config_turns_the_cache_off() {
        let config = temp_env::with_vars(
            [
                ("VAULT_ADDR", Some("http://127.0.0.1:1")),
                ("VAULT_TOKEN", Some("not-a-real-token")),
            ],
            || secrets_config_for_lookup().unwrap(),
        );

        assert!(
            !config.cache.enabled,
            "a one-off vault lookup must not cache"
        );
    }

    /// As for vault: nothing reads the entry back except another spec or
    /// another process.
    #[test]
    #[cfg(feature = "secrets-aws")]
    fn aws_lookup_config_turns_the_cache_off() {
        assert!(
            !secrets_config_for_aws_lookup().unwrap().cache.enabled,
            "a one-off aws lookup must not cache"
        );
    }

    /// With no region in the environment the lookup must leave it unset, so the
    /// SDK chain (profile, IMDS) answers instead of a pinned default.
    #[test]
    #[cfg(feature = "secrets-aws")]
    fn aws_lookup_leaves_an_unset_region_to_the_sdk() {
        let region = temp_env::with_vars(
            [
                ("AWS_REGION", None::<&str>),
                ("AWS_DEFAULT_REGION", None),
                ("AWS_ENDPOINT_URL", None),
            ],
            || secrets_config_for_aws_lookup().unwrap().aws.unwrap().region,
        );

        assert!(
            region.is_none(),
            "an unset region must stay unset, got {region:?}"
        );
    }

    #[tokio::test]
    async fn file_spec_for_a_missing_path_names_the_path() {
        let err = resolve("file:/nonexistent/scalo-credential-spec")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("/nonexistent/scalo-credential-spec"),
            "the error must name the path it could not read: {err}"
        );
    }

    /// `bao:` and `openbao:` are spellings of the same provider, so a spec must
    /// fail identically whichever one a deployment writes.
    #[tokio::test]
    #[cfg(all(feature = "secrets-vault", feature = "config"))]
    async fn bao_and_openbao_resolve_as_vault_does() {
        let errors = temp_env::async_with_vars(
            [
                ("VAULT_ADDR", None::<&str>),
                ("OPENBAO_ADDR", None),
                ("BAO_ADDR", None),
            ],
            async {
                let mut out = Vec::new();
                for spec in ["vault:secret/x:k", "bao:secret/x:k", "openbao:secret/x:k"] {
                    out.push(resolve(spec).await.unwrap_err().to_string());
                }
                out
            },
        )
        .await;

        assert_eq!(errors[0], errors[1], "bao: must fail as vault: does");
        assert_eq!(errors[0], errors[2], "openbao: must fail as vault: does");
    }

    #[tokio::test]
    #[cfg(not(feature = "secrets-vault"))]
    async fn bao_aliases_share_the_vault_feature_refusal() {
        for spec in ["bao:secret/x:k", "openbao:secret/x:k"] {
            let err = resolve(spec).await.unwrap_err();
            std::assert_matches!(
                err,
                CredentialError::VaultUnsupported,
                "{spec} must be refused as vault: is, got {err:?}"
            );
        }
    }

    #[tokio::test]
    #[cfg(not(feature = "secrets-aws"))]
    async fn aws_without_the_feature_names_the_feature() {
        let err = resolve("aws:prod/auth/tokens:bearer")
            .await
            .unwrap_err()
            .to_string();

        assert!(
            err.contains("secrets-aws"),
            "the refusal must name the feature to enable: {err}"
        );
    }

    /// With the feature on, an `aws:` spec must reach the SDK -- the point being
    /// that the provider was constructed at all. A refused connection to a closed
    /// port is the expected outcome.
    #[tokio::test]
    #[cfg(all(feature = "secrets-aws", feature = "config"))]
    async fn aws_spec_attempts_the_lookup() {
        let err = temp_env::async_with_vars(
            [
                ("AWS_ENDPOINT_URL", Some("http://127.0.0.1:1")),
                ("AWS_DEFAULT_REGION", Some("ap-southeast-2")),
                ("AWS_ACCESS_KEY_ID", Some("not-a-real-key")),
                ("AWS_SECRET_ACCESS_KEY", Some("not-a-real-secret")),
            ],
            async {
                resolve("aws:prod/auth/tokens:bearer")
                    .await
                    .unwrap_err()
                    .to_string()
            },
        )
        .await;

        assert!(
            !err.contains("provider not configured"),
            "an AWS region was configured, so the provider must have been built: {err}"
        );
        assert!(
            err.contains("lookup failed"),
            "expected a failed lookup against the unreachable endpoint: {err}"
        );
    }

    /// Several one-off `aws:` lookups in one process build one AWS provider,
    /// and each still reaches the SDK for its own spec.
    #[tokio::test]
    #[cfg(all(feature = "secrets-aws", feature = "config"))]
    async fn aws_lookups_share_one_provider_client() {
        use super::super::aws::CONSTRUCTIONS;

        // A unique endpoint keeps the count to this test when tests share a process.
        const ENDPOINT: &str = "http://127.0.0.1:9/one-provider-per-process";
        let specs = ["aws:prod/a:bearer", "aws:prod/b:bearer", "aws:prod/c"];

        let errors = temp_env::async_with_vars(
            [
                ("AWS_ENDPOINT_URL", Some(ENDPOINT)),
                ("AWS_DEFAULT_REGION", Some("ap-southeast-2")),
                ("AWS_ACCESS_KEY_ID", Some("not-a-real-key")),
                ("AWS_SECRET_ACCESS_KEY", Some("not-a-real-secret")),
            ],
            async {
                let mut errors = Vec::new();
                for spec in specs {
                    errors.push(resolve(spec).await.unwrap_err().to_string());
                }
                errors
            },
        )
        .await;

        for error in &errors {
            assert!(error.contains("lookup failed"), "{error}");
        }
        let builds = CONSTRUCTIONS
            .lock()
            .iter()
            .filter(|endpoint| endpoint.as_deref() == Some(ENDPOINT))
            .count();
        assert_eq!(builds, 1, "three aws specs must build one provider");
    }

    /// Several one-off `vault:` lookups against one connection build one Vault
    /// client, and a changed token builds another rather than reusing the old.
    #[tokio::test]
    #[cfg(all(feature = "secrets-vault", feature = "config"))]
    async fn vault_lookups_share_one_client_per_connection() {
        use super::super::vault::CLIENT_BUILDS;

        // A closed port of its own keeps the count to this test when tests share
        // a process, and refuses every read.
        let port = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let address = format!("http://127.0.0.1:{port}");
        let home = tempfile::tempdir().unwrap();
        let lookups = |token: &'static str, specs: &'static [&'static str]| {
            temp_env::async_with_vars(
                [
                    ("VAULT_ADDR", Some(address.clone())),
                    ("VAULT_TOKEN", Some(token.to_string())),
                    ("OPENBAO_TOKEN", None),
                    ("BAO_TOKEN", None),
                    ("OPENBAO_ROOT_TOKEN", None),
                    ("VAULT_ROLE_ID", None),
                    ("VAULT_SECRET_ID", None),
                    ("VAULT_K8S_ROLE", None),
                    ("VAULT_TOKEN_FILE", None),
                    ("HOME", home.path().to_str().map(str::to_string)),
                ],
                async move {
                    for spec in specs {
                        let error = resolve(spec).await.unwrap_err().to_string();
                        assert!(error.contains("lookup failed"), "{error}");
                    }
                },
            )
        };
        let builds = || {
            CLIENT_BUILDS
                .lock()
                .iter()
                .filter(|a| **a == address)
                .count()
        };

        lookups("first", &["vault:kv/a:k", "vault:kv/b:k", "vault:kv/c:k"]).await;
        assert_eq!(builds(), 1, "three vault specs must build one client");

        lookups("second", &["vault:kv/a:k"]).await;
        assert_eq!(builds(), 2, "a changed token must build its own client");
    }

    /// One manager serves several one-off specs, and each spec reads its own
    /// file, so a value never follows the spec that read it last.
    #[tokio::test]
    async fn one_manager_resolves_each_one_off_spec_to_its_own_value() {
        use super::super::{SecretSource, SecretsManager};

        let dir = tempfile::tempdir().unwrap();
        let manager = SecretsManager::new(file_lookup_config()).unwrap();
        for (file, value) in [
            ("alpha", "value-a"),
            ("beta", "value-b"),
            ("gamma", "value-c"),
        ] {
            let path = dir.path().join(file);
            std::fs::write(&path, value).unwrap();
            let spec = format!("file:{}", path.display());
            let source = SecretSource::File {
                path: path.display().to_string(),
            };
            let got = manager
                .get_one_off(&one_off_source_name(&spec), &source)
                .await
                .unwrap();
            assert_eq!(got.as_str().unwrap(), value);
        }
    }

    /// An unrecognised prefix stays a literal: passwords contain colons, and the
    /// resolver must not claim a vocabulary it cannot read.
    #[tokio::test]
    async fn an_unknown_prefix_stays_a_literal() {
        assert_eq!(
            resolve("gcp:projects/p/secrets/s").await.unwrap(),
            "gcp:projects/p/secrets/s"
        );
        assert_eq!(resolve("p4ss:w0rd").await.unwrap(), "p4ss:w0rd");
    }

    /// With an address set, the lookup must reach the network -- the point being
    /// that provider construction happened at all. A refused connection to a
    /// closed port is the expected outcome.
    #[tokio::test]
    #[cfg(all(feature = "secrets-vault", feature = "config"))]
    async fn vault_with_an_address_attempts_the_lookup() {
        let err = temp_env::async_with_vars(
            [
                // Port 1 on loopback: reserved, never listening.
                ("VAULT_ADDR", Some("http://127.0.0.1:1")),
                ("VAULT_TOKEN", Some("not-a-real-token")),
            ],
            async { resolve("vault:secret/x:k").await.unwrap_err().to_string() },
        )
        .await;

        assert!(
            !err.contains("provider not configured"),
            "an address was configured, so the provider must have been built: {err}"
        );
        assert!(
            err.contains("lookup failed"),
            "expected a failed lookup against the unreachable address: {err}"
        );
    }
}
