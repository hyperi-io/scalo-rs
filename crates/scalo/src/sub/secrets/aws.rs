// Project:   scalo
// File:      crates/scalo/src/sub/secrets/aws.rs
// Purpose:   AWS Secrets Manager provider
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! AWS Secrets Manager provider.
//!
//! Uses the AWS SDK with automatic credential chain detection.

use aws_config::BehaviorVersion;
use aws_sdk_secretsmanager::Client;
use serde::{Deserialize, Serialize};
use tracing::debug;

use super::error::{SecretsError, SecretsResult};
use super::provider::SecretProvider;
use super::types::{SecretMetadata, SecretValue};

/// The endpoint of each `AwsProvider::new` call, so a test can count constructions.
#[cfg(test)]
pub(crate) static CONSTRUCTIONS: parking_lot::Mutex<Vec<Option<String>>> =
    parking_lot::Mutex::new(Vec::new());

/// AWS Secrets Manager configuration.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct AwsConfig {
    /// AWS region. `None` leaves the region to the SDK's own resolution chain
    /// (`AWS_REGION`, the active profile, IMDS on an instance).
    pub region: Option<String>,

    /// Custom endpoint URL (for LocalStack or other custom endpoints).
    pub endpoint_url: Option<String>,
}

impl AwsConfig {
    /// Load configuration from environment variables.
    ///
    /// Uses standard `AWS_*` environment variables:
    /// - `AWS_DEFAULT_REGION` (legacy: `AWS_REGION`)
    /// - `AWS_ENDPOINT_URL` (for LocalStack or custom endpoints)
    ///
    /// An unset region stays unset so the SDK chain resolves it.
    ///
    /// Note: AWS credentials (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
    /// are automatically loaded by the AWS SDK credential chain.
    #[cfg(feature = "config")]
    #[must_use]
    pub fn from_env() -> Self {
        use crate::config::env_compat::aws;

        Self {
            region: aws::region().get(),
            endpoint_url: aws::endpoint_url().get(),
        }
    }

    /// Create a configuration for a specific region.
    #[must_use]
    pub fn with_region(region: &str) -> Self {
        Self {
            region: Some(region.to_string()),
            endpoint_url: None,
        }
    }

    /// Create a configuration for LocalStack.
    ///
    /// The region is named explicitly: LocalStack has no IMDS for the SDK
    /// chain to fall back on.
    #[must_use]
    pub fn for_localstack(endpoint: &str) -> Self {
        Self {
            region: Some("us-east-1".to_string()),
            endpoint_url: Some(endpoint.to_string()),
        }
    }

    /// Set a custom endpoint URL.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: &str) -> Self {
        self.endpoint_url = Some(endpoint.to_string());
        self
    }
}

/// AWS Secrets Manager provider.
pub struct AwsProvider {
    client: Client,
}

impl AwsProvider {
    /// Create a new AWS Secrets Manager provider.
    ///
    /// Uses the default AWS credential chain:
    /// 1. Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
    /// 2. Shared credentials file (`~/.aws/credentials`)
    /// 3. IAM instance profile (EC2, ECS, Lambda)
    ///
    /// # Errors
    ///
    /// Returns an error if the AWS client cannot be initialized.
    pub fn new(config: &AwsConfig) -> SecretsResult<Self> {
        #[cfg(test)]
        {
            CONSTRUCTIONS.lock().push(config.endpoint_url.clone());
        }
        // The AWS config is loaded by blocking on the current runtime.
        let rt = tokio::runtime::Handle::try_current()
            .map_err(|e| SecretsError::ConfigError(format!("tokio runtime required: {e}")))?;

        let client = rt.block_on(async { Self::create_client(config).await })?;

        Ok(Self { client })
    }

    /// Create the AWS client asynchronously.
    ///
    /// A region is set only when one is configured, so an unset region falls
    /// through to the SDK chain rather than being pinned to a default.
    async fn create_client(config: &AwsConfig) -> SecretsResult<Client> {
        let mut loader = aws_config::defaults(BehaviorVersion::latest());

        if let Some(ref region) = config.region {
            loader = loader.region(aws_config::Region::new(region.clone()));
        }
        if let Some(ref endpoint) = config.endpoint_url {
            loader = loader.endpoint_url(endpoint);
        }

        let aws_config = loader.load().await;
        Ok(Client::new(&aws_config))
    }

    /// Get a secret from AWS Secrets Manager.
    ///
    /// # Arguments
    ///
    /// * `secret_id` - Secret name or ARN
    /// * `key` - Optional key to extract from JSON secret
    ///
    /// # Errors
    ///
    /// Returns an error if the secret cannot be fetched.
    pub async fn get(&self, secret_id: &str, key: Option<&str>) -> SecretsResult<SecretValue> {
        let response = self
            .client
            .get_secret_value()
            .secret_id(secret_id)
            .send()
            .await
            .map_err(|e| {
                use aws_sdk_secretsmanager::error::ProvideErrorMetadata as _;
                aws_read_error(e.code(), e.message(), secret_id, &e)
            })?;

        // Get the secret string (most common) or binary
        let secret_data = if let Some(secret_string) = response.secret_string() {
            if let Some(key) = key {
                key_from_json(secret_id, secret_string, key)?
            } else {
                secret_string.as_bytes().to_vec()
            }
        } else if let Some(secret_binary) = response.secret_binary() {
            secret_binary.as_ref().to_vec()
        } else {
            return Err(SecretsError::InvalidData(
                "secret has no string or binary data".into(),
            ));
        };

        let metadata = SecretMetadata {
            version: response.version_id().map(String::from),
            source_path: response.arn().map(String::from),
            provider: Some("aws".into()),
        };

        debug!(
            secret_id = %secret_id,
            version = ?metadata.version,
            "Secret fetched from AWS Secrets Manager"
        );

        Ok(SecretValue::with_metadata(secret_data, metadata))
    }
}

/// What a failed `GetSecretValue` means, from the service's error code and
/// message. Not found, access denied and a secret scheduled for deletion are
/// authoritative. "marked deleted" is the moto and LocalStack wording. An expired session token, throttling, a service fault or no
/// answer at all is a provider failure.
pub(crate) fn aws_read_error(
    code: Option<&str>,
    message: Option<&str>,
    secret_id: &str,
    detail: &dyn std::fmt::Display,
) -> SecretsError {
    let message = message.unwrap_or_default().to_ascii_lowercase();
    match code {
        Some("ResourceNotFoundException") => {
            SecretsError::NotFound(format!("secret not found: {secret_id}"))
        }
        Some("AccessDeniedException") => {
            SecretsError::Forbidden(format!("access denied to secret: {secret_id}"))
        }
        Some("InvalidRequestException")
            if message.contains("marked for deletion")
                || message.contains("scheduled for deletion")
                || message.contains("marked deleted") =>
        {
            SecretsError::PendingDeletion(format!("secret {secret_id} is scheduled for deletion"))
        }
        _ => SecretsError::ProviderError(format!("failed to get secret {secret_id}: {detail}")),
    }
}

impl SecretProvider for AwsProvider {
    async fn get(&self, path: &str, key: Option<&str>) -> SecretsResult<SecretValue> {
        self.get(path, key).await
    }

    async fn health_check(&self) -> SecretsResult<()> {
        // List secrets with max 1 result to verify connectivity
        self.client
            .list_secrets()
            .max_results(1)
            .send()
            .await
            .map_err(|e| SecretsError::ProviderError(format!("AWS health check failed: {e}")))?;

        Ok(())
    }

    fn name(&self) -> &'static str {
        "aws"
    }
}

/// The value at `key` in a JSON-object secret: a string's text, any other
/// value as JSON.
fn key_from_json(secret_id: &str, secret: &str, key: &str) -> SecretsResult<Vec<u8>> {
    let json: serde_json::Value = serde_json::from_str(secret).map_err(|e| {
        SecretsError::InvalidData(format!(
            "secret '{secret_id}' is not JSON, cannot extract key '{key}': {e}"
        ))
    })?;
    let Some(object) = json.as_object() else {
        return Err(SecretsError::InvalidData(format!(
            "secret '{secret_id}' is not a JSON object, cannot extract key '{key}'"
        )));
    };
    let value = object.get(key).ok_or_else(|| {
        SecretsError::NotFound(format!("key '{key}' not found in secret '{secret_id}'"))
    })?;
    match value {
        serde_json::Value::String(s) => Ok(s.as_bytes().to_vec()),
        _ => serde_json::to_vec(value)
            .map_err(|e| SecretsError::InvalidData(format!("failed to serialize value: {e}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An unset region is the SDK's job to resolve, so the default must not
    /// pin one.
    #[test]
    fn a_key_is_read_from_a_json_object_secret_only() {
        let deep = format!("{}{}", "[".repeat(10_000), "]".repeat(10_000));
        let cases: [(&str, &str, Result<&[u8], &str>); 7] = [
            ("text", r#"{"k":"v"}"#, Ok(b"v")),
            ("number", r#"{"k":42}"#, Ok(b"42")),
            ("object", r#"{"k":{"a":1}}"#, Ok(br#"{"a":1}"#)),
            ("absent", r#"{"j":"v"}"#, Err("not found")),
            ("array", r#"["k"]"#, Err("not a JSON object")),
            ("string", r#""k""#, Err("not a JSON object")),
            ("deep", &deep, Err("is not JSON")),
        ];
        for (name, secret, want) in cases {
            match (key_from_json("s", secret, "k"), want) {
                (Ok(got), Ok(want)) => assert_eq!(got, want, "{name}"),
                (Err(e), Err(want)) => assert!(e.to_string().contains(want), "{name}: {e}"),
                (got, want) => panic!("{name}: {got:?}, wanted {want:?}"),
            }
        }
    }

    #[test]
    fn test_aws_config_default() {
        let config = AwsConfig::default();
        assert!(
            config.region.is_none(),
            "the default must leave the region to the SDK chain, got {:?}",
            config.region
        );
        assert!(config.endpoint_url.is_none());
    }

    #[test]
    fn test_aws_config_serialization() {
        let config = AwsConfig {
            region: Some("eu-west-1".into()),
            endpoint_url: Some("http://localhost:4566".into()),
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("eu-west-1"));
        assert!(json.contains("localhost:4566"));
    }

    /// Each AWS row of the shared table forgets or serves stale as scalo-py does.
    #[test]
    fn read_errors_follow_the_shared_stale_table() {
        let table: serde_json::Value = serde_json::from_str(include_str!(
            "../../../tests/fixtures/secrets_stale_parity.json"
        ))
        .expect("table parses");
        let rows = table["aws"].as_array().expect("aws rows");
        assert_ne!(rows.len(), 0, "the table has rows");
        for row in rows {
            let error = aws_read_error(row["code"].as_str(), row["message"].as_str(), "s", &"e");
            let forget = row["outcome"] == "forget";
            assert_eq!(error.is_authoritative(), forget, "{row}: {error}");
        }
    }

    // Integration tests would require LocalStack or real AWS credentials
    // They should be in tests/integration/
}
