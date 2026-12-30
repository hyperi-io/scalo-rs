// Project:   scalo
// File:      crates/scalo/src/sub/secrets/vault.rs
// Purpose:   OpenBao/Vault secret provider
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! OpenBao/Vault secret provider using vaultrs.
//!
//! Supports multiple authentication methods:
//! - Token authentication
//! - AppRole authentication
//! - Kubernetes authentication

use serde::{Deserialize, Serialize};
use tracing::debug;
use vaultrs::api::kv2::requests::ReadSecretRequest;
use vaultrs::client::{Client, VaultClient, VaultClientSettings, VaultClientSettingsBuilder};

use super::error::{SecretsError, SecretsResult};
use super::provider::SecretProvider;
use super::types::{SecretMetadata, SecretValue};
use crate::sensitive::SensitiveString;
use crate::tls::ClientTlsConfig;

/// Largest token or service account JWT file read.
const MAX_TOKEN_FILE_BYTES: usize = 1024 * 1024;

/// OpenBao/Vault connection configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenBaoConfig {
    /// Vault address (e.g., `https://vault.example.com:8200`).
    pub address: String,

    /// Authentication method.
    pub auth: OpenBaoAuth,

    /// Namespace (for Vault Enterprise).
    #[serde(default)]
    pub namespace: Option<String>,

    /// A CA PEM file trusted beside `tls.ca_paths`.
    #[serde(default, deserialize_with = "crate::tls_config::one_path")]
    pub ca_cert: Option<String>,

    /// Skip TLS verification: dev only, refused in production and beside a
    /// `tls` section.
    #[serde(default)]
    pub skip_verify: bool,

    /// TLS for an `https://` address: the profile, an exception, trust, CA
    /// files, a client certificate and pins. Under an exception, redirects
    /// stay on `address`'s origin.
    #[serde(default)]
    pub tls: ClientTlsConfig,

    /// Seconds one request to OpenBao may take, a login included, so a server
    /// that accepts and never answers fails the lookup rather than hanging it.
    /// `0` sets no limit. Default 60, the Vault CLI's.
    #[serde(default = "default_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_timeout_secs() -> u64 {
    60
}

/// OpenBao/Vault authentication method.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "method", rename_all = "snake_case")]
pub enum OpenBaoAuth {
    /// Token authentication.
    Token {
        /// Vault token. Redacted in `Debug`/serialised output; `.expose()`
        /// only at the auth call site.
        token: SensitiveString,
    },

    /// AppRole authentication. Written `approle`, Vault's own name, and read
    /// from `app_role` too.
    #[serde(rename = "approle", alias = "app_role")]
    AppRole {
        /// Role ID. An identifier (like a username), not a credential.
        role_id: String,
        /// Secret ID. The AppRole credential -- redacted in
        /// `Debug`/serialised output. `.expose()` only at the auth call site.
        secret_id: SensitiveString,
        /// Mount path (default: "approle").
        #[serde(default = "default_approle_mount")]
        mount: String,
    },

    /// Kubernetes authentication.
    Kubernetes {
        /// Role name.
        role: String,
        /// Path to service account token.
        #[serde(default = "default_k8s_token_path")]
        token_path: String,
        /// Mount path (default: "kubernetes").
        #[serde(default = "default_k8s_mount")]
        mount: String,
    },
}

fn default_approle_mount() -> String {
    "approle".to_string()
}

fn default_k8s_token_path() -> String {
    "/var/run/secrets/kubernetes.io/serviceaccount/token".to_string()
}

fn default_k8s_mount() -> String {
    "kubernetes".to_string()
}

/// `value` without the white space around it, such as the newline a mounted
/// file ends in.
///
/// vaultrs panics on a value a header can't hold, so that is refused here. The
/// error names the setting and never the value.
fn header_text<'v>(setting: &str, value: &'v str) -> SecretsResult<&'v str> {
    let value = value.trim();
    match reqwest::header::HeaderValue::from_str(value) {
        Ok(_) => Ok(value),
        Err(_) => Err(SecretsError::ConfigError(format!(
            "vault {setting} has a character an HTTP header can't hold"
        ))),
    }
}

/// The token the `vault` and `bao` CLIs fall back to when `VAULT_TOKEN` is
/// unset: the file `VAULT_TOKEN_FILE` names, else `~/.vault-token`, trimmed.
#[cfg(feature = "config")]
fn token_from_file() -> Option<String> {
    let path = std::env::var_os("VAULT_TOKEN_FILE")
        .filter(|p| !p.is_empty())
        .map(std::path::PathBuf::from)
        .or_else(|| dirs::home_dir().map(|home| home.join(".vault-token")))?;
    let bytes = crate::capped_read::read(&path, MAX_TOKEN_FILE_BYTES).ok()??;
    let text = String::from_utf8(bytes).ok()?;
    let token = text.trim();
    if token.is_empty() {
        return None;
    }
    debug!(path = %path.display(), "Using the OpenBao token from the token file");
    Some(token.to_string())
}

impl OpenBaoConfig {
    /// Load configuration from environment variables.
    ///
    /// Uses standard `VAULT_*` environment variables with `OPENBAO_*` and `BAO_*`
    /// as legacy fallbacks (with deprecation warnings).
    ///
    /// ## Environment Variables
    ///
    /// - `VAULT_ADDR` - Vault/OpenBao server address
    /// - `VAULT_TOKEN` - Authentication token (for token auth)
    /// - `VAULT_TOKEN_FILE` - File holding the token, `~/.vault-token` when unset
    /// - `VAULT_ROLE_ID` + `VAULT_SECRET_ID` - AppRole authentication
    /// - `VAULT_K8S_ROLE` - Kubernetes authentication role
    /// - `VAULT_NAMESPACE` - Vault namespace (Enterprise)
    /// - `VAULT_CACERT` - Path to CA certificate
    /// - `VAULT_SKIP_VERIFY` - Skip TLS verification
    /// - `VAULT_CLIENT_TIMEOUT` - Seconds one request may take (default 60, `0` none)
    ///
    /// ## Authentication Priority
    ///
    /// 1. If `VAULT_TOKEN` is set, or else the token file holds a token, uses
    ///    token authentication
    /// 2. If `VAULT_ROLE_ID` and `VAULT_SECRET_ID` are set, uses AppRole
    /// 3. If `VAULT_K8S_ROLE` is set, uses Kubernetes authentication
    /// 4. Otherwise, returns an error
    ///
    /// # Errors
    ///
    /// Returns `None` if `VAULT_ADDR` is not set or no authentication method
    /// can be determined.
    #[cfg(feature = "config")]
    #[must_use]
    pub fn from_env() -> Option<Self> {
        use crate::config::env_compat::vault;

        let address = vault::addr().get()?;

        // Determine authentication method
        let auth = if let Some(token) = vault::token().get().or_else(token_from_file) {
            OpenBaoAuth::Token {
                token: token.into(),
            }
        } else if let (Some(role_id), Some(secret_id)) = (
            vault::approle_role_id().get(),
            vault::approle_secret_id().get(),
        ) {
            OpenBaoAuth::AppRole {
                role_id,
                secret_id: secret_id.into(),
                mount: default_approle_mount(),
            }
        } else {
            // Kubernetes is the last method we try, so no role here means no
            // authentication method is configured at all -- nothing to build.
            // `?` returns None from `from_env`, not just from this block.
            let role = vault::k8s_role().get()?;
            OpenBaoAuth::Kubernetes {
                role,
                token_path: default_k8s_token_path(),
                mount: default_k8s_mount(),
            }
        };

        Some(Self {
            address,
            auth,
            namespace: vault::namespace().get(),
            ca_cert: vault::ca_cert().get(),
            skip_verify: vault::skip_verify().get_bool().unwrap_or(false),
            timeout_secs: vault::client_timeout()
                .get()
                .and_then(|v| v.trim().trim_end_matches('s').parse().ok())
                .unwrap_or_else(default_timeout_secs),
            tls: ClientTlsConfig::default(),
        })
    }

    /// Create a configuration for token authentication.
    #[must_use]
    pub fn with_token(address: &str, token: &str) -> Self {
        Self {
            address: address.to_string(),
            auth: OpenBaoAuth::Token {
                token: token.into(),
            },
            namespace: None,
            ca_cert: None,
            skip_verify: false,
            timeout_secs: default_timeout_secs(),
            tls: ClientTlsConfig::default(),
        }
    }

    /// Create a configuration for AppRole authentication.
    #[must_use]
    pub fn with_approle(address: &str, role_id: &str, secret_id: &str) -> Self {
        Self {
            address: address.to_string(),
            auth: OpenBaoAuth::AppRole {
                role_id: role_id.to_string(),
                secret_id: secret_id.into(),
                mount: default_approle_mount(),
            },
            namespace: None,
            ca_cert: None,
            skip_verify: false,
            timeout_secs: default_timeout_secs(),
            tls: ClientTlsConfig::default(),
        }
    }

    /// Set the namespace (for Vault Enterprise).
    #[must_use]
    pub fn with_namespace(mut self, namespace: &str) -> Self {
        self.namespace = Some(namespace.to_string());
        self
    }

    /// Set the CA certificate path.
    #[must_use]
    pub fn with_ca_cert(mut self, path: &str) -> Self {
        self.ca_cert = Some(path.to_string());
        self
    }

    /// Enable TLS skip verification (dev/test only -- rejected in production
    /// by [`validate`](Self::validate)).
    #[must_use]
    pub fn with_skip_verify(mut self) -> Self {
        self.skip_verify = true;
        self
    }

    /// Validate the Vault config against the deployment profile.
    ///
    /// `skip_verify` disables TLS certificate verification, which exposes the
    /// connection to MITM. It is permitted only in dev/test. Under a
    /// production profile this returns an error. Call at startup with
    /// [`crate::env::is_production`].
    ///
    /// Private-CA trust via `ca_cert` or `tls.ca_paths` is the supported path.
    ///
    /// # Errors
    ///
    /// Returns `Err` when `is_production` and `skip_verify` is set, when a
    /// `tls` section sits beside `skip_verify` or an `http://` address, and
    /// when it sets `server_name`.
    pub fn validate(&self, is_production: bool) -> Result<(), String> {
        if is_production && self.skip_verify {
            return Err(
                "vault: skip_verify (TLS verification disabled) is not permitted in \
                 production -- configure ca_cert for private-CA trust instead"
                    .to_string(),
            );
        }
        if self.tls != ClientTlsConfig::default() {
            if self.skip_verify {
                return Err("vault: skip_verify and a tls section don't mix".to_string());
            }
            if !crate::tls::is_https(&self.address) {
                return Err("vault: a tls section needs an https:// address".to_string());
            }
        }
        if self.tls.server_name.is_some() {
            return Err(
                "vault: tls.server_name is not taken: the address's host is the name checked"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// The address of each Vault client `OpenBaoProvider` builds, so a test can
/// count them.
#[cfg(test)]
pub(crate) static CLIENT_BUILDS: parking_lot::Mutex<Vec<String>> =
    parking_lot::Mutex::new(Vec::new());

/// OpenBao/Vault secret provider.
pub struct OpenBaoProvider {
    config: OpenBaoConfig,
    /// The authenticated client every read reuses, built at the first read.
    client: tokio::sync::Mutex<Option<std::sync::Arc<VaultClient>>>,
}

impl OpenBaoProvider {
    /// Create a new OpenBao provider.
    ///
    /// # Errors
    ///
    /// Returns an error if client initialization fails.
    pub fn new(config: &OpenBaoConfig) -> SecretsResult<Self> {
        // Enforce the production guardrail at the construction boundary -- a
        // shared library cannot rely on every app remembering to call
        // validate() at startup.
        config
            .validate(crate::env::is_production())
            .map_err(SecretsError::ConfigError)?;
        Ok(Self {
            config: config.clone(),
            client: tokio::sync::Mutex::new(None),
        })
    }

    /// The authenticated client, built and logged in at the first call.
    ///
    /// The lock is held across the build, so concurrent first reads log in once.
    async fn get_client(&self) -> SecretsResult<std::sync::Arc<VaultClient>> {
        let mut cached = self.client.lock().await;
        if let Some(client) = cached.as_ref() {
            return Ok(std::sync::Arc::clone(client));
        }
        let client = std::sync::Arc::new(self.create_client().await?);
        *cached = Some(std::sync::Arc::clone(&client));
        Ok(client)
    }

    /// Drop `failed` from the cache so the next read logs in again. A client
    /// another read has already rebuilt stays.
    async fn forget_client(&self, failed: &std::sync::Arc<VaultClient>) {
        let mut cached = self.client.lock().await;
        if cached
            .as_ref()
            .is_some_and(|client| std::sync::Arc::ptr_eq(client, failed))
        {
            *cached = None;
        }
    }

    /// Whether a refused read is worth a fresh login: a token from an AppRole
    /// or Kubernetes login expires, a configured token is the same next time.
    fn relogin_can_help(&self) -> bool {
        !matches!(self.config.auth, OpenBaoAuth::Token { .. })
    }

    /// Create and authenticate a new Vault client.
    async fn create_client(&self) -> SecretsResult<VaultClient> {
        #[cfg(test)]
        {
            CLIENT_BUILDS.lock().push(self.config.address.clone());
        }
        let mut settings = VaultClientSettingsBuilder::default();
        settings.address(&self.config.address);

        if let Some(ref ns) = self.config.namespace {
            let ns = header_text("namespace", ns)?;
            settings.namespace((!ns.is_empty()).then(|| ns.to_owned()));
        }

        self.check_tls_paths()?;
        if let Some(ref ca) = self.config.ca_cert {
            settings.ca_certs(vec![ca.clone()]);
        }
        settings.verify(!self.config.skip_verify);
        if self.config.timeout_secs > 0 {
            settings.timeout(Some(std::time::Duration::from_secs(
                self.config.timeout_secs,
            )));
        }

        let settings = settings.build().map_err(|e| {
            SecretsError::ConfigError(format!("failed to build Vault client settings: {e}"))
        })?;
        // vaultrs's own client stays only for http:// and the dev-only skip_verify.
        let profiled = (crate::tls::is_https(&self.config.address) && !self.config.skip_verify)
            .then(|| self.profile_client(&settings))
            .transpose()?;

        let mut client = VaultClient::new(settings).map_err(|e| {
            SecretsError::ProviderError(format!("failed to create Vault client: {e}"))
        })?;
        if let Some(http) = profiled {
            client.http.http = http;
        }

        // Authenticate based on method
        match &self.config.auth {
            OpenBaoAuth::Token { token } => {
                client.set_token(header_text("token", token.expose())?);
            }
            OpenBaoAuth::AppRole {
                role_id,
                secret_id,
                mount,
            } => {
                self.auth_approle(
                    &mut client,
                    role_id.trim(),
                    secret_id.expose().trim(),
                    mount,
                )
                .await?;
            }
            OpenBaoAuth::Kubernetes {
                role,
                token_path,
                mount,
            } => {
                self.auth_kubernetes(&mut client, role, token_path, mount)
                    .await?;
            }
        }

        Ok(client)
    }

    /// Refuse a CA or client identity path that holds PEM text, before vaultrs
    /// reads it: vaultrs logs a path it can't open.
    fn check_tls_paths(&self) -> SecretsResult<()> {
        let variable = |name| (name, std::env::var_os(name));
        let mut paths = vec![variable("VAULT_CLIENT_CERT"), variable("VAULT_CLIENT_KEY")];
        // vaultrs reads the CA variables only with no `ca_cert`.
        match &self.config.ca_cert {
            Some(ca) => paths.push(("ca_cert", Some(ca.into()))),
            None => paths.extend([variable("VAULT_CACERT"), variable("VAULT_CAPATH")]),
        }
        for (name, value) in paths {
            if value.is_some_and(|v| crate::tls_config::is_pasted_text(v.as_ref())) {
                return Err(SecretsError::ConfigError(format!(
                    "vault TLS: {name}: {}",
                    crate::tls_config::NOT_A_PATH
                )));
            }
        }
        Ok(())
    }

    /// The HTTP client for an `https://` address, on the `tls` section's
    /// profile and exception. It trusts the CA files vaultrs resolved
    /// (`ca_cert`, else `VAULT_CACERT` and `VAULT_CAPATH`) and presents
    /// `VAULT_CLIENT_CERT` and `VAULT_CLIENT_KEY` when the section names no
    /// client certificate, as vaultrs's own client does.
    fn profile_client(&self, settings: &VaultClientSettings) -> SecretsResult<reqwest::Client> {
        let refused =
            |e: &dyn std::fmt::Display| SecretsError::ConfigError(format!("vault TLS: {e}"));
        let mut section = self.config.tls.clone();
        section
            .ca_paths
            .extend(settings.ca_certs.iter().map(std::path::PathBuf::from));
        if section.client_cert_path.is_none() && section.client_identity_pem.is_none() {
            let var = |name| std::env::var_os(name).filter(|v| !v.is_empty());
            if let (Some(cert), Some(key)) = (var("VAULT_CLIENT_CERT"), var("VAULT_CLIENT_KEY")) {
                section.client_cert_path = Some(cert.into());
                section.client_key_path = Some(key.into());
            }
        }
        let tls = section
            .client_tls()
            .and_then(|tls| {
                crate::tls::build_client_tls(&tls.with_connection(&self.config.address))
            })
            .map_err(|e| refused(&e))?;
        let mut builder = reqwest::Client::builder().use_preconfigured_tls((*tls).clone());
        if let Some(timeout) = settings.timeout {
            builder = builder.timeout(timeout);
        }
        // The exception widens the handshake to this address, and no other a redirect names.
        if self.config.tls.exception.is_some() {
            let origins = crate::tls::origins::Origins::parse([self.config.address.as_str()])
                .map_err(|e| refused(&e))?;
            builder = builder.redirect(origins.redirects(reqwest::redirect::Policy::default()));
        }
        builder
            .build()
            .map_err(|e| SecretsError::ProviderError(format!("failed to create Vault client: {e}")))
    }

    /// Authenticate using AppRole.
    async fn auth_approle(
        &self,
        client: &mut VaultClient,
        role_id: &str,
        secret_id: &str,
        mount: &str,
    ) -> SecretsResult<()> {
        let auth_info = vaultrs::auth::approle::login(client, mount, role_id, secret_id)
            .await
            .map_err(|e| SecretsError::AuthError(format!("AppRole login failed: {e}")))?;

        client.set_token(header_text("login token", &auth_info.client_token)?);
        debug!("AppRole authentication successful");
        Ok(())
    }

    /// Authenticate using Kubernetes service account.
    async fn auth_kubernetes(
        &self,
        client: &mut VaultClient,
        role: &str,
        token_path: &str,
        mount: &str,
    ) -> SecretsResult<()> {
        let path = std::path::Path::new(token_path);
        let jwt = crate::capped_read::read_async(path, MAX_TOKEN_FILE_BYTES)
            .await
            .and_then(|read| {
                read.ok_or_else(|| crate::capped_read::too_large(path, MAX_TOKEN_FILE_BYTES))
            })
            .and_then(|bytes| {
                String::from_utf8(bytes)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
            })
            .map_err(|e| {
                SecretsError::AuthError(format!(
                    "failed to read K8s service account token from {token_path}: {e}"
                ))
            })?;

        let auth_info = vaultrs::auth::kubernetes::login(client, mount, role, jwt.trim())
            .await
            .map_err(|e| SecretsError::AuthError(format!("Kubernetes login failed: {e}")))?;

        client.set_token(header_text("login token", &auth_info.client_token)?);
        debug!("Kubernetes authentication successful");
        Ok(())
    }

    /// Get a secret from Vault KV v2.
    ///
    /// The returned metadata carries the KV version the value was read at.
    ///
    /// # Errors
    ///
    /// Returns an error if the secret cannot be fetched.
    pub async fn get(&self, path: &str, key: &str) -> SecretsResult<SecretValue> {
        // "<mount>/<path>", with an optional KV v2 "data" segment after the
        // mount. A path with no "/" reads from the "secret" mount.
        let (mount, secret_path) = Self::parse_path(path)?;

        let client = self.get_client().await?;
        let response = match Self::read(&client, &mount, &secret_path, path).await {
            Err(SecretsError::AuthError(_)) if self.relogin_can_help() => {
                self.forget_client(&client).await;
                let client = self.get_client().await?;
                Self::read(&client, &mount, &secret_path, path).await?
            }
            result => result?,
        };
        let secret: std::collections::HashMap<String, String> =
            serde_json::from_value(response.data).map_err(|e| {
                SecretsError::ProviderError(format!("failed to read secret {path}: {e}"))
            })?;

        // Extract the requested key
        let value = secret.get(key).ok_or_else(|| {
            SecretsError::NotFound(format!("key '{key}' not found in secret '{path}'"))
        })?;

        let metadata = SecretMetadata {
            version: Some(response.metadata.version.to_string()),
            source_path: Some(path.to_string()),
            provider: Some("openbao".into()),
        };

        Ok(SecretValue::with_metadata(
            value.as_bytes().to_vec(),
            metadata,
        ))
    }

    /// One KV v2 read, which returns the data and its version metadata together.
    async fn read(
        client: &VaultClient,
        mount: &str,
        secret_path: &str,
        path: &str,
    ) -> SecretsResult<vaultrs::api::kv2::responses::ReadSecretResponse> {
        let endpoint = ReadSecretRequest::builder()
            .mount(mount)
            .path(secret_path)
            .build()
            .map_err(|e| SecretsError::ConfigError(format!("invalid vault path '{path}': {e}")))?;
        let error = match vaultrs::api::exec_with_result(client, endpoint).await {
            Ok(response) => return Ok(response),
            Err(error) => error,
        };
        let status = api_status(&error);
        // A 403 is a policy denial only if the token can still read itself.
        let lookup_self = if status == Some(403) {
            match vaultrs::token::lookup_self(client).await {
                Ok(_) => Some(200),
                Err(lookup) => api_status(&lookup),
            }
        } else {
            None
        };
        Err(openbao_read_error(status, lookup_self, path, &error))
    }

    /// Parse a Vault path into its mount and the secret path under that mount.
    ///
    /// The first segment is the mount. A `data` segment after it is the KV v2
    /// API prefix the read request adds itself, not part of the secret path:
    /// - "secret/data/myapp/tls" -> ("secret", "myapp/tls")
    /// - "kv/myapp/tls" -> ("kv", "myapp/tls")
    /// - "myapp" -> ("secret", "myapp"), the only path with no mount to read
    ///
    /// # Errors
    ///
    /// Returns [`SecretsError::ConfigError`] when either half is empty -- a
    /// leading slash names no mount and a trailing slash names no secret, and
    /// both otherwise reach OpenBao as a request that can only 404.
    fn parse_path(path: &str) -> SecretsResult<(String, String)> {
        let (mount, secret_path) = match path.split_once('/') {
            Some((mount, rest)) => (mount, rest.trim_prefix("data/")),
            None => ("secret", path),
        };
        if mount.is_empty() || secret_path.is_empty() {
            return Err(SecretsError::ConfigError(format!(
                "invalid vault path '{path}', expected '<mount>/<path>' with both parts \
                 present (a leading or trailing '/' names an empty one)"
            )));
        }
        Ok((mount.to_string(), secret_path.to_string()))
    }
}

/// The HTTP status OpenBao answered with, or `None` when no answer came back.
fn api_status(error: &vaultrs::error::ClientError) -> Option<u16> {
    match error {
        vaultrs::error::ClientError::APIError { code, .. } => Some(*code),
        _ => None,
    }
}

/// What a failed read means. `status` is the read's HTTP status and
/// `lookup_self` the token lookup's after a 403. A 404, or a 403 to a token
/// that can read itself, is authoritative. A 401, or a 403 the lookup can't
/// pass, is a bad token. Anything else is a provider failure.
pub(crate) fn openbao_read_error(
    status: Option<u16>,
    lookup_self: Option<u16>,
    path: &str,
    detail: &dyn std::fmt::Display,
) -> SecretsError {
    match (status, lookup_self) {
        (Some(404), _) => SecretsError::NotFound(format!("secret '{path}' not found")),
        (Some(403), Some(200)) => {
            SecretsError::Forbidden(format!("token policy denies secret '{path}'"))
        }
        (Some(401 | 403), _) => SecretsError::AuthError("Vault token expired or invalid".into()),
        _ => SecretsError::ProviderError(format!("failed to read secret {path}: {detail}")),
    }
}

impl SecretProvider for OpenBaoProvider {
    async fn get(&self, path: &str, key: Option<&str>) -> SecretsResult<SecretValue> {
        let key = key.ok_or_else(|| {
            SecretsError::ConfigError("key is required for OpenBao secrets".into())
        })?;
        self.get(path, key).await
    }

    async fn health_check(&self) -> SecretsResult<()> {
        let client = self.get_client().await?;

        // Check sys/health endpoint
        vaultrs::sys::health(&*client)
            .await
            .map_err(|e| SecretsError::ProviderError(format!("Vault health check failed: {e}")))?;

        Ok(())
    }

    fn name(&self) -> &'static str {
        "openbao"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// PEM text in the CA or client identity settings is refused by its name
    /// before vaultrs opens it as a path. A `ca_cert` pasted into the config
    /// fails as it loads.
    #[tokio::test]
    async fn pasted_key_text_is_refused_by_name() {
        const PASTED: &str = "-----BEGIN PRIVATE KEY-----c2VjcmV0";
        const VARIABLES: [&str; 4] = [
            "VAULT_CACERT",
            "VAULT_CAPATH",
            "VAULT_CLIENT_CERT",
            "VAULT_CLIENT_KEY",
        ];
        let loaded = serde_json::json!({
            "address": "https://127.0.0.1:9",
            "auth": { "method": "token", "token": "t" },
            "ca_cert": PASTED,
        });
        let error = serde_json::from_value::<OpenBaoConfig>(loaded).unwrap_err();
        assert!(!error.to_string().contains("c2VjcmV0"), "{error}");
        for name in VARIABLES.into_iter().chain(["ca_cert"]) {
            let mut config = OpenBaoConfig::with_token("https://127.0.0.1:9", "token");
            config.ca_cert = (name == "ca_cert").then(|| PASTED.to_string());
            let variables = VARIABLES.map(|v| (v, (v == name).then_some(PASTED)));
            let provider = OpenBaoProvider::new(&config).unwrap();
            let error = temp_env::async_with_vars(variables, provider.create_client())
                .await
                .err()
                .expect(name)
                .to_string();
            assert!(error.contains(name), "{error}");
            assert!(!error.contains("c2VjcmV0"), "{error}");
        }
    }

    /// Each OpenBao row of the shared table forgets or serves stale as scalo-py does.
    #[test]
    fn read_errors_follow_the_shared_stale_table() {
        let table: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/secrets_stale_parity.json"
        ))
        .expect("table parses");
        let rows = table["openbao"].as_array().expect("openbao rows");
        assert_ne!(rows.len(), 0, "the table has rows");
        let status =
            |value: &serde_json::Value| value.as_u64().and_then(|code| u16::try_from(code).ok());
        for row in rows {
            let error =
                openbao_read_error(status(&row["read"]), status(&row["lookup_self"]), "p", &"e");
            let forget = row["outcome"] == "forget";
            assert_eq!(error.is_authoritative(), forget, "{row}: {error}");
        }
    }

    /// White space around a configured token or namespace is dropped, and a
    /// value no header can hold is refused without being printed.
    #[tokio::test]
    async fn a_token_or_namespace_no_header_can_hold_is_refused() {
        for (written, sent) in [
            ("xyz", Some("xyz")),
            ("xyz\n", Some("xyz")),
            (" xyz\r\n", Some("xyz")),
            ("", Some("")),
            ("xy\nz", None),
            ("xy\0z", None),
        ] {
            let token = OpenBaoConfig::with_token("http://127.0.0.1:1", written);
            let namespace =
                OpenBaoConfig::with_token("http://127.0.0.1:1", "t").with_namespace(written);
            for (setting, config) in [("token", token), ("namespace", namespace)] {
                let client = OpenBaoProvider::new(&config).unwrap().create_client().await;
                match (client, sent) {
                    (Ok(client), Some(sent)) => {
                        let got = match setting {
                            "token" => client.settings.token.clone(),
                            _ => client.settings.namespace.clone().unwrap_or_default(),
                        };
                        assert_eq!(got, sent, "{setting} {written:?}");
                    }
                    (Err(SecretsError::ConfigError(e)), None) => {
                        assert!(e.contains(setting) && !e.contains("xy"), "{e}");
                    }
                    (client, _) => panic!("{setting} {written:?}: built {}", client.is_ok()),
                }
            }
        }
    }

    /// A server that takes the connection and never answers fails the lookup
    /// within `timeout_secs`, rather than hanging the service's startup.
    #[tokio::test]
    async fn a_server_that_never_answers_fails_the_lookup_in_time() {
        // Bound but never accepted from: the kernel completes the handshake
        // and nothing ever replies.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config =
            OpenBaoConfig::with_token(&format!("http://{}", silent.local_addr().unwrap()), "t");
        config.timeout_secs = 1;
        let provider = OpenBaoProvider::new(&config).unwrap();

        let got = tokio::time::timeout(
            std::time::Duration::from_secs(20),
            provider.get("kv/x", "k"),
        )
        .await;
        std::assert_matches!(got, Ok(Err(_)), "the lookup hung or succeeded");
    }

    /// A fake OpenBao: an AppRole login that issues `token-<n>` and counts
    /// itself, a KV v2 read that answers 403 to any token but the newest, and
    /// a token lookup that accepts only `policy-denied`.
    async fn fake_openbao() -> (String, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use axum::Json;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::{get, post};
        use serde_json::{Value, json};

        let logins = Arc::new(AtomicUsize::new(0));
        let login_count = Arc::clone(&logins);
        let read_count = Arc::clone(&logins);
        let app = axum::Router::new()
            .route(
                "/v1/auth/approle/login",
                post(move |login: String| {
                    let n = login_count.fetch_add(1, Ordering::SeqCst) + 1;
                    let token = if login.contains("bad-token-role") {
                        "tok\nen".to_string()
                    } else {
                        format!("token-{n}")
                    };
                    async move {
                        Json(json!({
                            "request_id": "", "lease_id": "", "lease_duration": 0,
                            "renewable": false, "data": null, "wrap_info": null,
                            "warnings": null,
                            "auth": {
                                "client_token": token, "accessor": "",
                                "policies": [], "token_policies": [], "metadata": null,
                                "lease_duration": 60, "renewable": false, "entity_id": "",
                                "token_type": "service", "orphan": true
                            }
                        }))
                    }
                }),
            )
            .route(
                "/v1/kv/data/app",
                get(move |headers: HeaderMap| {
                    let newest = format!("token-{}", read_count.load(Ordering::SeqCst));
                    async move {
                        let token = headers.get("X-Vault-Token").and_then(|v| v.to_str().ok());
                        if token != Some(newest.as_str()) {
                            let denied = json!({"errors": ["permission denied"]});
                            return (StatusCode::FORBIDDEN, Json(denied));
                        }
                        let body: Value = json!({
                            "request_id": "", "lease_id": "", "lease_duration": 0,
                            "renewable": false, "wrap_info": null, "warnings": null,
                            "auth": null,
                            "data": {
                                "data": {"password": "hunter2"},
                                "metadata": {
                                    "created_time": "", "deletion_time": "",
                                    "custom_metadata": null, "destroyed": false, "version": 3
                                }
                            }
                        });
                        (StatusCode::OK, Json(body))
                    }
                }),
            )
            .route(
                "/v1/auth/token/lookup-self",
                get(|headers: HeaderMap| async move {
                    let token = headers.get("X-Vault-Token").and_then(|v| v.to_str().ok());
                    if token != Some("policy-denied") {
                        let denied = json!({"errors": ["permission denied"]});
                        return (StatusCode::FORBIDDEN, Json(denied));
                    }
                    let body: Value = json!({
                        "request_id": "", "lease_id": "", "lease_duration": 0,
                        "renewable": false, "wrap_info": null, "warnings": null, "auth": null,
                        "data": {
                            "accessor": "", "creation_time": 0, "creation_ttl": 0,
                            "display_name": "", "entity_id": "", "expire_time": null,
                            "explicit_max_ttl": 0, "id": "policy-denied",
                            "identity_policies": null, "issue_time": null, "meta": null,
                            "num_uses": 0, "orphan": true, "path": "", "policies": [],
                            "renewable": false, "role": null, "ttl": 0
                        }
                    });
                    (StatusCode::OK, Json(body))
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (address, logins)
    }

    /// Reads reuse one logged-in client, and a read refused once its token is
    /// superseded logs in again and succeeds.
    #[tokio::test]
    async fn reads_reuse_one_login_and_log_in_again_when_refused() {
        use std::sync::atomic::Ordering;

        let (address, logins) = fake_openbao().await;
        let provider =
            OpenBaoProvider::new(&OpenBaoConfig::with_approle(&address, "role", "secret")).unwrap();

        for _ in 0..3 {
            let value = provider.get("kv/app", "password").await.unwrap();
            assert_eq!(value.as_str().unwrap(), "hunter2");
        }
        assert_eq!(logins.load(Ordering::SeqCst), 1, "three reads, one login");

        // Another login supersedes the provider's token, so its next read is refused.
        logins.fetch_add(1, Ordering::SeqCst);
        let value = provider.get("kv/app", "password").await.unwrap();
        assert_eq!(value.as_str().unwrap(), "hunter2");
        assert_eq!(
            logins.load(Ordering::SeqCst),
            3,
            "the refused read logged in again"
        );

        let builds = CLIENT_BUILDS
            .lock()
            .iter()
            .filter(|a| **a == address)
            .count();
        assert_eq!(builds, 2, "one client per login");
    }

    /// A configured token is the same on a second try, so a refused read
    /// fails without building another client.
    #[tokio::test]
    async fn a_refused_configured_token_is_not_retried() {
        let (address, _) = fake_openbao().await;
        let provider = OpenBaoProvider::new(&OpenBaoConfig::with_token(&address, "stale")).unwrap();

        let err = provider.get("kv/app", "password").await.unwrap_err();
        std::assert_matches!(err, SecretsError::AuthError(_), "{err}");
        let builds = CLIENT_BUILDS
            .lock()
            .iter()
            .filter(|a| **a == address)
            .count();
        assert_eq!(builds, 1);
    }

    /// A login token no header can hold is an error, not a panic.
    #[tokio::test]
    async fn a_login_token_no_header_can_hold_is_refused() {
        let (address, _) = fake_openbao().await;
        let config = OpenBaoConfig::with_approle(&address, "bad-token-role", "secret");
        let provider = OpenBaoProvider::new(&config).unwrap();
        let err = provider.get("kv/app", "password").await.unwrap_err();
        std::assert_matches!(err, SecretsError::ConfigError(_), "{err}");
        assert!(!err.to_string().contains("tok\n"), "{err}");
    }

    /// A 403 to a token that can still read itself is the path's policy.
    #[tokio::test]
    async fn a_403_to_a_live_token_is_a_policy_denial() {
        let (address, _) = fake_openbao().await;
        let provider =
            OpenBaoProvider::new(&OpenBaoConfig::with_token(&address, "policy-denied")).unwrap();

        let err = provider.get("kv/app", "password").await.unwrap_err();
        std::assert_matches!(err, SecretsError::Forbidden(_), "{err}");
    }

    /// The token `from_env` resolved, with every other source of one cleared and
    /// `HOME` pointed at `home`.
    #[cfg(feature = "config")]
    fn token_from_env(
        env_token: Option<&str>,
        file_var: Option<&str>,
        home: &std::path::Path,
    ) -> Option<String> {
        temp_env::with_vars(
            [
                ("VAULT_ADDR", Some("http://127.0.0.1:1")),
                ("VAULT_TOKEN", env_token),
                ("OPENBAO_TOKEN", None),
                ("BAO_TOKEN", None),
                ("OPENBAO_ROOT_TOKEN", None),
                ("VAULT_ROLE_ID", None),
                ("VAULT_SECRET_ID", None),
                ("VAULT_K8S_ROLE", None),
                ("VAULT_TOKEN_FILE", file_var),
                ("HOME", home.to_str()),
            ],
            || match OpenBaoConfig::from_env()?.auth {
                OpenBaoAuth::Token { token } => Some(token.expose().to_string()),
                _ => None,
            },
        )
    }

    /// With `VAULT_TOKEN` unset the token comes from `VAULT_TOKEN_FILE`, else
    /// `~/.vault-token`, trimmed, and the environment variable always wins.
    #[test]
    #[cfg(feature = "config")]
    fn the_token_file_is_read_when_vault_token_is_unset() {
        let home = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let named = other.path().join("token");
        std::fs::write(&named, "from-named-file").unwrap();
        let named = named.to_str().unwrap();
        let missing = other.path().join("absent");
        let missing = missing.to_str().unwrap();

        let write_home =
            |body: &str| std::fs::write(home.path().join(".vault-token"), body).unwrap();
        let cases: [(&str, Option<&str>, Option<&str>, Option<&str>, Option<&str>); 6] = [
            (
                "env wins over the file",
                Some("from-env"),
                None,
                Some("from-home\n"),
                Some("from-env"),
            ),
            (
                "home file, trimmed",
                None,
                None,
                Some("from-home\n"),
                Some("from-home"),
            ),
            (
                "VAULT_TOKEN_FILE beats home",
                None,
                Some(named),
                Some("from-home"),
                Some("from-named-file"),
            ),
            ("empty file", None, None, Some("  \n"), None),
            ("no file", None, None, None, None),
            (
                "VAULT_TOKEN_FILE names a missing file",
                None,
                Some(missing),
                Some("from-home"),
                None,
            ),
        ];
        for (label, env_token, file_var, home_body, expected) in cases {
            let _ = std::fs::remove_file(home.path().join(".vault-token"));
            if let Some(body) = home_body {
                write_home(body);
            }
            assert_eq!(
                token_from_env(env_token, file_var, home.path()).as_deref(),
                expected,
                "{label}"
            );
        }
    }

    #[test]
    fn test_parse_path_with_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("secret/data/myapp/tls").unwrap();
        assert_eq!(mount, "secret");
        assert_eq!(path, "myapp/tls");
    }

    #[test]
    fn test_parse_path_custom_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("kv/data/myapp/creds").unwrap();
        assert_eq!(mount, "kv");
        assert_eq!(path, "myapp/creds");
    }

    /// A path with no `/` carries no mount segment, so it falls back to the
    /// `secret` mount.
    #[test]
    fn parse_path_falls_back_to_the_secret_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("myapp").unwrap();
        assert_eq!(mount, "secret");
        assert_eq!(path, "myapp");
    }

    /// The first segment is the mount whether or not `data` follows it, so
    /// `secret/tls` is the `tls` secret on the `secret` mount rather than
    /// `secret/tls` under a doubled mount.
    #[test]
    fn parse_path_reads_the_first_segment_as_the_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("secret/tls").unwrap();
        assert_eq!(mount, "secret");
        assert_eq!(path, "tls");
    }

    #[test]
    fn parse_path_keeps_a_multi_segment_path_under_its_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("kv/app-test/runzero").unwrap();
        assert_eq!(mount, "kv");
        assert_eq!(path, "app-test/runzero");
    }

    /// Only a whole `data` segment is the KV v2 prefix, so a path segment that
    /// merely starts with those bytes stays part of the secret path.
    #[test]
    fn parse_path_keeps_a_segment_that_only_starts_with_data() {
        let (mount, path) = OpenBaoProvider::parse_path("kv/data-lake/x").unwrap();
        assert_eq!(mount, "kv");
        assert_eq!(path, "data-lake/x");
    }

    /// `data` in the mount position is a mount named `data`, not the KV v2
    /// prefix, which only ever follows a mount.
    #[test]
    fn parse_path_reads_a_leading_data_segment_as_the_mount() {
        let (mount, path) = OpenBaoProvider::parse_path("data/foo/bar").unwrap();
        assert_eq!(mount, "data");
        assert_eq!(path, "foo/bar");
    }

    /// A leading slash names an empty mount, which OpenBao can only answer with
    /// a 404, so say what is wrong with the path instead.
    #[test]
    fn parse_path_refuses_a_leading_slash() {
        let err = OpenBaoProvider::parse_path("/myapp/tls").unwrap_err();
        assert!(
            err.to_string().contains("/myapp/tls"),
            "the refusal must name the path: {err}"
        );
    }

    /// A trailing slash names an empty secret path, same 404 for the same
    /// reason.
    #[test]
    fn parse_path_refuses_a_trailing_slash() {
        let err = OpenBaoProvider::parse_path("kv/").unwrap_err();
        assert!(
            err.to_string().contains("kv/"),
            "the refusal must name the path: {err}"
        );
    }

    #[test]
    fn test_openbao_auth_token_serialization() {
        let auth = OpenBaoAuth::Token {
            token: "test-token".into(),
        };
        let json = serde_json::to_string(&auth).unwrap();
        assert!(json.contains("\"method\":\"token\""));
    }

    #[test]
    fn test_openbao_auth_approle_serialization() {
        let auth = OpenBaoAuth::AppRole {
            role_id: "role123".into(),
            secret_id: "secret456".into(),
            mount: "approle".into(),
        };
        let json = serde_json::to_string(&auth).unwrap();
        assert!(json.contains("\"method\":\"approle\""));
        assert!(json.contains("role_id"));
        for method in ["approle", "app_role"] {
            let text = format!(r#"{{"method":"{method}","role_id":"r","secret_id":"s"}}"#);
            let read: OpenBaoAuth = serde_json::from_str(&text).unwrap();
            std::assert_matches!(read, OpenBaoAuth::AppRole { .. }, "{method}");
        }
    }

    #[test]
    fn test_openbao_auth_redacts_secrets() {
        // Token + secret_id values must never appear in Debug or serialised
        // output -- they are SensitiveString. role_id (an identifier) may.
        let token_auth = OpenBaoAuth::Token {
            token: "super-secret-token".into(),
        };
        let dbg = format!("{token_auth:?}");
        let json = serde_json::to_string(&token_auth).unwrap();
        assert!(!dbg.contains("super-secret-token"), "token leaked in Debug");
        assert!(!json.contains("super-secret-token"), "token leaked in JSON");

        let approle = OpenBaoAuth::AppRole {
            role_id: "role-abc".into(),
            secret_id: "super-secret-id".into(),
            mount: "approle".into(),
        };
        let dbg = format!("{approle:?}");
        let json = serde_json::to_string(&approle).unwrap();
        assert!(
            !dbg.contains("super-secret-id"),
            "secret_id leaked in Debug"
        );
        assert!(
            !json.contains("super-secret-id"),
            "secret_id leaked in JSON"
        );
        // role_id is a non-secret identifier and is allowed through.
        assert!(json.contains("role-abc"));
    }

    #[test]
    fn validate_rejects_skip_verify_in_production() {
        let insecure = OpenBaoConfig::with_token("https://vault:8200", "t").with_skip_verify();
        assert!(insecure.skip_verify);
        assert!(insecure.validate(false).is_ok(), "dev allows skip_verify");
        assert!(
            insecure.validate(true).is_err(),
            "production must reject skip_verify"
        );

        let secure = OpenBaoConfig::with_token("https://vault:8200", "t");
        assert!(!secure.skip_verify);
        assert!(secure.validate(true).is_ok());
    }

    #[test]
    fn test_openbao_config_serialization() {
        let config = OpenBaoConfig {
            address: "https://vault.example.com:8200".into(),
            auth: OpenBaoAuth::Token {
                token: "test".into(),
            },
            namespace: Some("myorg".into()),
            ca_cert: None,
            skip_verify: false,
            timeout_secs: 60,
            tls: ClientTlsConfig::default(),
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("vault.example.com"));
    }

    /// A `tls` section is refused where it can't take effect.
    #[test]
    fn validate_refuses_a_tls_section_it_cannot_honour() {
        let pinned = ClientTlsConfig {
            ca_paths: vec!["/etc/tls/ca.pem".into()],
            ..ClientTlsConfig::default()
        };
        let named = ClientTlsConfig {
            server_name: Some("other.example".to_string()),
            ..ClientTlsConfig::default()
        };
        let cases = [
            ("https://vault:8200", false, pinned.clone(), None),
            ("http://vault:8200", false, ClientTlsConfig::default(), None),
            ("http://vault:8200", false, pinned.clone(), Some("https://")),
            ("https://vault:8200", true, pinned, Some("skip_verify")),
            ("https://vault:8200", false, named, Some("server_name")),
        ];
        for (address, skip_verify, tls, refused) in cases {
            let config = OpenBaoConfig {
                skip_verify,
                tls,
                ..OpenBaoConfig::with_token(address, "t")
            };
            match (config.validate(false), refused) {
                (Ok(()), None) => {}
                (Err(e), Some(word)) => assert!(e.contains(word), "{address}: {e}"),
                (got, want) => {
                    panic!("{address} skip_verify={skip_verify}: {got:?}, want {want:?}")
                }
            }
        }
    }

    /// The client runs the profile: an OpenBao on a P-256 chain is refused
    /// under cnsa2 and read once the `tls` section's exception names P-256.
    #[tokio::test]
    async fn the_tls_exception_reaches_an_openbao_on_a_p256_chain() {
        use crate::tls::test_pki::{TestCa, https_server};
        use crate::tls::{TlsException, TrustChoice};

        const KV: &str = r#"{"request_id":"","lease_id":"","lease_duration":0,
            "renewable":false,"wrap_info":null,"warnings":null,"auth":null,
            "data":{"data":{"password":"hunter2"},"metadata":{"created_time":"",
            "deletion_time":"","custom_metadata":null,"destroyed":false,"version":1}}}"#;
        let ca = TestCa::p256("openbao ca");
        let dir = tempfile::tempdir().unwrap();
        let ca_file = dir.path().join("ca.pem");
        tokio::fs::write(&ca_file, ca.pem()).await.unwrap();
        let addr = https_server(&ca.server("openbao"), &[&rustls::version::TLS13], KV).await;
        let read = |exception| {
            let config = OpenBaoConfig {
                tls: ClientTlsConfig {
                    exception,
                    trust: TrustChoice::Bundle,
                    ca_paths: vec![ca_file.clone()],
                    ..ClientTlsConfig::default()
                },
                ..OpenBaoConfig::with_token(&format!("https://localhost:{}", addr.port()), "t")
            };
            async move {
                OpenBaoProvider::new(&config)
                    .unwrap()
                    .get("kv/app", "password")
                    .await
            }
        };

        assert!(read(None).await.is_err(), "cnsa2 reached a P-256 chain");
        let p256 = TlsException::new("k3s", "the cluster CA signs P-256")
            .signatures(["ecdsa_secp256r1_sha256"]);
        let value = read(Some(p256)).await.unwrap();
        assert_eq!(value.as_str().unwrap(), "hunter2");
    }
}
