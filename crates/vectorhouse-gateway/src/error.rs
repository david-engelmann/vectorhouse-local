//! Typed errors for `vectorhouse-gateway`.

use thiserror::Error;

/// Errors produced by Mosaic AI Gateway serving endpoints, rate limiting, and optional Ollama pass-through.
#[derive(Debug, Error)]
pub enum GatewayError {
    /// Requested serving endpoint does not exist.
    #[error("serving endpoint not found: {0}")]
    EndpointNotFound(String),

    /// Request payload did not match embeddings or chat completions schema.
    #[error("invalid invocation payload: {0}")]
    InvalidPayload(String),

    /// Per-endpoint rate limit exceeded.
    #[error("rate limit exceeded for endpoint `{endpoint}`")]
    RateLimited {
        /// Endpoint name.
        endpoint: String,
        /// Suggested retry wait time in seconds.
        retry_after_secs: u64,
    },

    /// Optional upstream Ollama request failed.
    #[error("upstream ollama error: {0}")]
    Upstream(String),

    /// Audit scrubber initialization or serialization error.
    #[error("audit error: {0}")]
    Audit(String),
}
