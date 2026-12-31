// Project:   scalo
// File:      crates/scalo/src/sub/transport/error.rs
// Purpose:   Transport error types
// Language:  Rust
//
// License:   Apache-2.0
// Copyright: (c) 2026 HYPERI PTY LIMITED

use thiserror::Error;

/// Result type for transport operations.
pub type TransportResult<T> = Result<T, TransportError>;

/// `size` as a receive queue's capacity.
///
/// # Errors
///
/// [`TransportError::Config`] naming `field` when it is 0, or more than a tokio
/// channel holds.
#[cfg(any(
    feature = "transport-grpc",
    feature = "transport-memory",
    feature = "transport-udp",
    all(
        any(feature = "transport-http", feature = "transport-otlp"),
        feature = "http-server"
    )
))]
pub(crate) fn queue_capacity(field: &str, size: usize) -> TransportResult<usize> {
    if size == 0 {
        return Err(TransportError::Config(format!("{field} must be above 0")));
    }
    let most = tokio::sync::Semaphore::MAX_PERMITS;
    if size > most {
        return Err(TransportError::Config(format!(
            "{field} {size} is over {most}"
        )));
    }
    Ok(size)
}

/// Errors that can occur during transport operations.
#[derive(Debug, Clone, Error)]
pub enum TransportError {
    /// Configuration error (missing or invalid config).
    #[error("transport config error: {0}")]
    Config(String),

    /// Connection error (network, auth, etc.).
    #[error("transport connection error: {0}")]
    Connection(String),

    /// Send operation failed.
    #[error("transport send error: {0}")]
    Send(String),

    /// A record exceeded the message-size ceiling and was refused.
    ///
    /// Distinct from [`Send`](Self::Send) because it is PERMANENT: the same
    /// bytes can never be accepted, so a retry only repeats the loss. The
    /// record belongs in a dead-letter queue. Kafka raises this locally
    /// (librdkafka's `message.max.bytes`) before the broker is consulted, as
    /// well as from the broker's own topic `max.message.bytes`.
    #[error(
        "transport message too large: {bytes} bytes exceeds the message-size ceiling: {detail}"
    )]
    MessageTooLarge {
        /// Payload size that was refused, in bytes.
        bytes: usize,
        /// The underlying client/broker error text.
        detail: String,
    },

    /// Receive operation failed.
    #[error("transport receive error: {0}")]
    Recv(String),

    /// Commit/acknowledge operation failed.
    #[error("transport commit error: {0}")]
    Commit(String),

    /// Transport is closed or shutting down.
    #[error("transport closed")]
    Closed,

    /// Timeout waiting for operation.
    #[error("transport operation timed out")]
    Timeout,

    /// Backpressure -- transport cannot accept more messages.
    #[error("transport backpressure")]
    Backpressure,

    /// Internal transport error.
    #[error("transport internal error: {0}")]
    Internal(String),

    /// Admin operation error (topic/partition management).
    #[error("transport admin error: {0}")]
    Admin(String),
}

impl From<crate::cascade::CascadeError> for TransportError {
    fn from(e: crate::cascade::CascadeError) -> Self {
        Self::Config(e.to_string())
    }
}

impl TransportError {
    /// Returns true if this error is recoverable (retry may succeed).
    #[must_use]
    pub fn is_recoverable(&self) -> bool {
        matches!(self, Self::Timeout | Self::Backpressure)
    }

    /// Returns true if this error indicates the transport is unusable.
    #[must_use]
    pub fn is_fatal(&self) -> bool {
        matches!(self, Self::Closed | Self::Config(_))
    }

    /// Returns true if the same payload can never succeed.
    ///
    /// The transport is healthy and the next record may well go through -- it
    /// is THIS record that is poison, so it belongs in a dead-letter queue
    /// rather than a retry loop.
    #[must_use]
    pub fn is_undeliverable(&self) -> bool {
        matches!(self, Self::MessageTooLarge { .. })
    }
}

#[cfg(all(
    test,
    feature = "transport-grpc",
    feature = "transport-memory",
    feature = "transport-http",
    feature = "http-server"
))]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_receiver_with_no_queue_is_a_config_error() {
        let grpc = crate::transport::GrpcTransport::new(&crate::transport::GrpcConfig {
            listen: Some("127.0.0.1:0".into()),
            recv_buffer_size: 0,
            ..Default::default()
        })
        .await
        .map(drop);
        let http = crate::transport::HttpTransport::new(&crate::transport::HttpTransportConfig {
            listen: Some("127.0.0.1:0".into()),
            recv_buffer_size: 0,
            ..Default::default()
        })
        .await
        .map(drop);
        let memory = crate::transport::MemoryTransport::new(&crate::transport::MemoryConfig {
            buffer_size: 0,
            ..Default::default()
        })
        .map(drop);
        for (made, field) in [
            (grpc, "recv_buffer_size"),
            (http, "recv_buffer_size"),
            (memory, "buffer_size"),
        ] {
            std::assert_matches!(&made, Err(TransportError::Config(why)) if why.starts_with(field), "{made:?}");
        }
    }
}
