// Project:   scalo
// File:      crates/scalo/src/sub/secrets/error.rs
// Purpose:   Secrets error types
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Error types for the secrets module.

use thiserror::Error;

/// Secrets module errors.
#[derive(Debug, Error)]
pub enum SecretsError {
    /// Secret not found.
    #[error("secret not found: {0}")]
    NotFound(String),

    /// The provider refuses this secret to a credential it accepts.
    #[error("access denied: {0}")]
    Forbidden(String),

    /// The secret is scheduled for deletion.
    #[error("secret pending deletion: {0}")]
    PendingDeletion(String),

    /// Provider not configured.
    #[error("provider not configured: {0}")]
    ProviderNotConfigured(String),

    /// Provider communication error.
    #[error("provider error: {0}")]
    ProviderError(String),

    /// Authentication failed.
    #[error("authentication failed: {0}")]
    AuthError(String),

    /// I/O error.
    #[error("I/O error: {0}")]
    IoError(#[from] std::io::Error),

    /// Cache error.
    #[error("cache error: {0}")]
    CacheError(String),

    /// Invalid secret data.
    #[error("invalid data: {0}")]
    InvalidData(String),

    /// Refresh failed.
    #[error("refresh failed: {0}")]
    RefreshFailed(String),

    /// Configuration error.
    #[error("configuration error: {0}")]
    ConfigError(String),
}

impl SecretsError {
    /// Whether the provider has said the secret is gone or refused, so no
    /// cached copy may stand in for it.
    #[must_use]
    pub fn is_authoritative(&self) -> bool {
        matches!(
            self,
            Self::NotFound(_) | Self::Forbidden(_) | Self::PendingDeletion(_)
        )
    }
}

/// Result type for secrets operations.
pub type SecretsResult<T> = Result<T, SecretsError>;

impl From<crate::cascade::CascadeError> for SecretsError {
    fn from(e: crate::cascade::CascadeError) -> Self {
        Self::ConfigError(e.to_string())
    }
}
