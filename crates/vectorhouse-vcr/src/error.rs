//! Typed errors for `vectorhouse-vcr`.

use thiserror::Error;

/// Errors produced by VCR recording, scrubbing, leak scanning, and conformance replay.
#[derive(Debug, Error)]
pub enum VcrError {
    /// Failed compiling internal secret-scrubbing regex pattern.
    #[error("regex error: {0}")]
    Regex(#[from] regex::Error),

    /// HTTP request failure during recording or replay.
    #[error("http error: {0}")]
    Http(#[from] reqwest::Error),

    /// Filesystem I/O failure.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    /// JSON serialization or deserialization failure.
    #[error("json error: {0}")]
    Json(#[from] serde_json::Error),

    /// URL parsing failure.
    #[error("invalid url: {0}")]
    Url(#[from] url::ParseError),

    /// One or more secret-shaped strings were detected in scrubbed content.
    #[error("secret leak audit failed with {0} finding(s)")]
    LeakDetected(usize),

    /// Strict structural diff failed during conformance replay.
    #[error("strict diff failed with {0} mismatch(es)")]
    StrictDiffFailed(usize),

    /// Invalid fixture directory or cassette input.
    #[error("invalid cassette: {0}")]
    InvalidCassette(String),
}
