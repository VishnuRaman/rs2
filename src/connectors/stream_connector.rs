//! Core traits for stream connectors

use crate::RS2Stream;
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Common configuration options for connector implementations.
///
/// RS2 does not interpret these itself — they are here for connector authors to
/// embed in their own `Config` type and honour. `KafkaConnector` carries its own
/// equivalents on [`crate::connectors::kafka_connector::KafkaConfig`] instead,
/// so nothing in RS2 reads this struct.
///
/// `examples/connector_custom.rs` is the reference implementation: it honours
/// every field here, so the contract is demonstrated rather than only asserted.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommonConfig {
    /// Batch size for processing
    pub batch_size: usize,
    /// Timeout for operations in milliseconds
    pub timeout_ms: u64,
    /// Number of retry attempts
    pub retry_attempts: usize,
    /// Enable compression
    pub compression: bool,
}

impl Default for CommonConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            timeout_ms: 30000,
            retry_attempts: 3,
            compression: false,
        }
    }
}

/// Main trait for stream connectors
#[async_trait]
pub trait StreamConnector<T>: Send + Sync
where
    T: Send + 'static,
{
    /// Configuration type for this connector
    type Config: Send + Sync;

    /// Error type for this connector
    type Error: std::error::Error + Send + Sync + 'static;

    /// Metadata type returned by operations
    type Metadata: Send + Sync;

    /// Create a source stream from the connector
    async fn from_source(&self, config: Self::Config) -> Result<RS2Stream<T>, Self::Error>;

    /// Send a stream to the connector as a sink
    async fn to_sink(
        &self,
        stream: RS2Stream<T>,
        config: Self::Config,
    ) -> Result<Self::Metadata, Self::Error>;

    /// Check whether the connector can reach its backing system.
    ///
    /// An unreachable backend is a *result*, not an error: return
    /// `Ok(HealthStatus::unhealthy(..))` for it, and reserve `Err` for failures
    /// that prevent the check from running at all (bad configuration, a client
    /// that cannot be constructed).
    ///
    /// This returned a bare `bool` before, which threw away the reason — the
    /// one thing an operator needs when a connector reports itself down.
    async fn health_check(&self) -> Result<HealthStatus, Self::Error>;

    /// Get connector metadata
    async fn metadata(&self) -> Result<Self::Metadata, Self::Error>;

    /// Get connector name
    fn name(&self) -> &'static str;

    /// Get connector version
    fn version(&self) -> &'static str;
}

/// Trait for bidirectional connectors (can both produce and consume)
#[async_trait]
pub trait BidirectionalConnector<T>: StreamConnector<T>
where
    T: Send + 'static,
{
    /// Create a bidirectional stream (source and sink combined)
    async fn bidirectional(
        &self,
        input_config: Self::Config,
        output_config: Self::Config,
    ) -> Result<
        (
            RS2Stream<T>,
            Box<dyn Fn(RS2Stream<T>) -> Result<(), Self::Error> + Send + Sync>,
        ),
        Self::Error,
    >;
}

/// The outcome of [`StreamConnector::health_check`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthStatus {
    /// Whether the backing system answered.
    pub healthy: bool,
    /// Why, when `healthy` is false. Empty on success.
    pub message: String,
    /// How long the check itself took.
    ///
    /// This was `last_check`, typed as a `Duration` — a name that reads as a
    /// timestamp on a type that cannot hold one. Nothing ever set it.
    pub latency: Duration,
}

impl HealthStatus {
    /// The backend answered.
    pub fn healthy(latency: Duration) -> Self {
        Self {
            healthy: true,
            message: String::new(),
            latency,
        }
    }

    /// The backend did not answer, for the stated reason.
    pub fn unhealthy(message: impl Into<String>, latency: Duration) -> Self {
        Self {
            healthy: false,
            message: message.into(),
            latency,
        }
    }
}
