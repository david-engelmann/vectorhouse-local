//! Cassette data model for recorded HTTP interactions.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Recorded HTTP request metadata (already scrubbed).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrRequest {
    /// HTTP method (`GET`, `POST`, `DELETE`, ...).
    pub method: String,
    /// Path and optional scrubbed query string (never includes live workspace host).
    pub path: String,
    /// Scrubbed request headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Optional scrubbed JSON body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
}

/// Recorded HTTP response metadata (already scrubbed).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrResponse {
    /// HTTP status code.
    pub status: u16,
    /// Scrubbed response headers.
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Optional scrubbed JSON body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<Value>,
    /// Optional scrubbed raw text body when response was non-JSON.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_body: Option<String>,
}

/// Single request/response exchange in a VCR cassette.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrInteraction {
    /// Human-readable interaction name.
    pub name: String,
    /// Scrubbed HTTP request.
    pub request: VcrRequest,
    /// Scrubbed HTTP response.
    pub response: VcrResponse,
    /// Optional note explaining probe context (e.g. trial workspace capability).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Top-level VCR cassette file serialized as JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VcrCassette {
    /// Cassette schema version.
    pub version: u32,
    /// UTC timestamp (RFC 3339) when captured.
    pub captured_at: String,
    /// Source label (always redacted, never a real workspace hostname).
    pub source: String,
    /// Recorded interactions.
    pub interactions: Vec<VcrInteraction>,
}
