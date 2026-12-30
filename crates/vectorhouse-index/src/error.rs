//! Typed errors for `vectorhouse-index`.

use thiserror::Error;

/// Errors produced by vector indexing, filtering, persistence, and Delta-Sync operations.
#[derive(Debug, Error)]
pub enum IndexError {
    /// Vector contained invalid floating-point values (NaN or infinity) or was empty.
    #[error("invalid vector: {0}")]
    InvalidVector(String),

    /// Vector dimension did not match the index dimension.
    #[error("dimension mismatch: expected {expected}, got {actual}")]
    DimensionMismatch {
        /// Expected vector dimension.
        expected: usize,
        /// Actual vector dimension provided.
        actual: usize,
    },

    /// Metadata filter string or JSON expression could not be parsed or evaluated.
    #[error("invalid filter: {0}")]
    InvalidFilter(String),

    /// Requested primary key does not exist in the index.
    #[error("document not found: {0}")]
    DocumentNotFound(String),

    /// Input row or query parameter failed validation.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// Configuration parameter failed validation.
    #[error("invalid config: {0}")]
    InvalidConfig(String),

    /// Delta table read or watermark synchronization failed.
    #[error("delta sync error: {0}")]
    DeltaSync(String),

    /// Disk persistence error.
    #[error("storage error: {0}")]
    Storage(#[from] std::io::Error),

    /// JSON serialization or deserialization error.
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}
