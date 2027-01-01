//! Typed API errors mapped to Databricks-compatible HTTP status codes and JSON error bodies.

use axum::http::{header, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use serde::Serialize;
use serde_json::{json, Value};
use thiserror::Error;
use uuid::Uuid;
use vectorhouse_gateway::GatewayError;
use vectorhouse_index::IndexError;

/// JSON error envelope matching Databricks REST API error shapes.
#[derive(Debug, Serialize)]
pub struct DatabricksErrorBody {
    /// Machine-readable Databricks error code (`401` integer for unauthenticated requests,
    /// or string codes such as `NOT_FOUND`, `RESOURCE_DOES_NOT_EXIST`, `PERMISSION_DENIED`).
    pub error_code: Value,
    /// Human-readable error message.
    pub message: String,
    /// Unique error identifier for correlation.
    pub error_id: String,
    /// Request identifier echoed in `x-request-id`.
    pub request_id: String,
    /// Structured RPC error details matching live Databricks responses.
    pub details: Vec<Value>,
}

/// Typed error returned by HTTP handlers in `vectorhouse-api`.
#[derive(Debug, Error)]
pub enum ApiError {
    /// Missing, invalid, or expired bearer token or client credentials (`401`).
    #[error("{0}")]
    Unauthenticated(String),

    /// Authenticated principal lacks required Unity Catalog privilege (`403`).
    #[error("{0}")]
    PermissionDenied(String),

    /// Vector Search endpoint not found (`404` / `NOT_FOUND`).
    #[error("{0}")]
    EndpointNotFound(String),

    /// Index or serving endpoint not found (`404` / `RESOURCE_DOES_NOT_EXIST`).
    #[error("{0}")]
    NotFound(String),

    /// Endpoint or index already exists (`400` / `RESOURCE_ALREADY_EXISTS`).
    #[error("{0}")]
    AlreadyExists(String),

    /// Request parameter or JSON body failed validation (`400`).
    #[error("{0}")]
    InvalidParameter(String),

    /// Per-endpoint rate limit exceeded (`429`).
    #[error("rate limit exceeded: {message}")]
    RateLimited {
        /// Human-readable message.
        message: String,
        /// Suggested retry wait time in seconds.
        retry_after_secs: u64,
    },

    /// Internal storage, serialization, or upstream error (`500`).
    #[error("{0}")]
    Internal(String),

    /// Service temporarily unavailable (injected fault or draining state, `503`).
    #[error("{0}")]
    ServiceUnavailable(String),
}

impl ApiError {
    /// Maps this error to `(HTTP status, Databricks error_code, optional Retry-After)`.
    pub fn wire_parts(&self) -> (StatusCode, Value, Option<u64>) {
        match self {
            ApiError::Unauthenticated(_) => (StatusCode::UNAUTHORIZED, json!(401), None),
            ApiError::PermissionDenied(_) => {
                (StatusCode::FORBIDDEN, json!("PERMISSION_DENIED"), None)
            }
            ApiError::EndpointNotFound(_) => (StatusCode::NOT_FOUND, json!("NOT_FOUND"), None),
            ApiError::NotFound(_) => (
                StatusCode::NOT_FOUND,
                json!("RESOURCE_DOES_NOT_EXIST"),
                None,
            ),
            ApiError::AlreadyExists(_) => (
                StatusCode::BAD_REQUEST,
                json!("RESOURCE_ALREADY_EXISTS"),
                None,
            ),
            ApiError::InvalidParameter(_) => (
                StatusCode::BAD_REQUEST,
                json!("INVALID_PARAMETER_VALUE"),
                None,
            ),
            ApiError::RateLimited {
                retry_after_secs, ..
            } => (
                StatusCode::TOO_MANY_REQUESTS,
                json!("REQUEST_LIMIT_EXCEEDED"),
                Some(*retry_after_secs),
            ),
            ApiError::Internal(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                json!("INTERNAL_ERROR"),
                None,
            ),
            ApiError::ServiceUnavailable(_) => (
                StatusCode::SERVICE_UNAVAILABLE,
                json!("SERVICE_UNAVAILABLE"),
                None,
            ),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let is_unauth = matches!(self, ApiError::Unauthenticated(_));
        let (status, error_code, retry_after) = self.wire_parts();
        let req_id = Uuid::new_v4().to_string();
        let err_id = Uuid::new_v4().to_string();
        let body = DatabricksErrorBody {
            error_code,
            message: self.to_string(),
            error_id: err_id,
            request_id: req_id.clone(),
            details: vec![json!({
                "@type": "type.googleapis.com/google.rpc.RequestInfo",
                "request_id": req_id,
                "serving_data": ""
            })],
        };
        let mut resp = (status, axum::Json(body)).into_response();
        if is_unauth {
            resp.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                HeaderValue::from_static("Bearer realm=\"DatabricksRealm\""),
            );
        }
        if let Ok(hv) = HeaderValue::from_str(&req_id) {
            resp.headers_mut().insert("x-request-id", hv);
        }
        if let Some(secs) = retry_after {
            if let Ok(hv) = HeaderValue::from_str(&secs.to_string()) {
                resp.headers_mut().insert(header::RETRY_AFTER, hv);
            }
        }
        resp
    }
}

impl From<IndexError> for ApiError {
    fn from(err: IndexError) -> Self {
        match err {
            IndexError::InvalidVector(m)
            | IndexError::InvalidFilter(m)
            | IndexError::InvalidInput(m)
            | IndexError::InvalidConfig(m) => ApiError::InvalidParameter(m),
            IndexError::DimensionMismatch { expected, actual } => ApiError::InvalidParameter(
                format!("dimension mismatch: expected {expected}, got {actual}"),
            ),
            IndexError::DocumentNotFound(m) => ApiError::NotFound(m),
            IndexError::DeltaSync(m) => {
                ApiError::InvalidParameter(format!("delta sync failed: {m}"))
            }
            IndexError::Storage(e) => ApiError::Internal(format!("storage error: {e}")),
            IndexError::Serialization(e) => ApiError::Internal(format!("serialization error: {e}")),
        }
    }
}

impl From<GatewayError> for ApiError {
    fn from(err: GatewayError) -> Self {
        match err {
            GatewayError::EndpointNotFound(name) => {
                ApiError::NotFound(format!("serving endpoint `{name}` not found"))
            }
            GatewayError::InvalidPayload(msg) => ApiError::InvalidParameter(msg),
            GatewayError::RateLimited {
                endpoint,
                retry_after_secs,
            } => ApiError::RateLimited {
                message: format!("rate limit exceeded for serving endpoint `{endpoint}`"),
                retry_after_secs,
            },
            GatewayError::Upstream(msg) => ApiError::Internal(msg),
            GatewayError::Audit(msg) => ApiError::Internal(msg),
        }
    }
}
