//! Axum HTTP router implementing Databricks Vector Search, Mosaic AI Gateway, OAuth 2.0, and observability endpoints.

use std::sync::atomic::Ordering;

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::auth::TokenRequestForm;
use crate::error::ApiError;
use crate::fault::FaultMode;
use crate::rbac::Privilege;
use crate::state::{AppState, CreateIndexRequest, QueryIndexRequest};

/// Builds the complete `vectorhouse-local` Axum router.
pub fn build_router(state: AppState) -> Router {
    let max_bytes = state.config.max_request_bytes;
    Router::new()
        // Embedded Web Console UI
        .route("/", get(console_ui))
        // Observability
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        // Local admin audit & runtime fault injection
        .route("/api/2.0/vectorhouse/audit", get(gateway_audit))
        .route("/api/2.0/vectorhouse/fault", get(get_fault).post(set_fault))
        // Local OAuth 2.0 token issuer
        .route("/oidc/v1/token", post(issue_token))
        // Vector Search endpoints
        .route(
            "/api/2.0/vector-search/endpoints",
            get(list_endpoints).post(create_endpoint),
        )
        .route(
            "/api/2.0/vector-search/endpoints/{name}",
            get(get_endpoint).delete(delete_endpoint),
        )
        // Vector Search indexes
        .route(
            "/api/2.0/vector-search/indexes",
            get(list_indexes).post(create_index),
        )
        .route(
            "/api/2.0/vector-search/indexes/{index_name}",
            get(get_index).delete(delete_index),
        )
        .route(
            "/api/2.0/vector-search/indexes/{index_name}/query",
            post(query_index),
        )
        .route(
            "/api/2.0/vector-search/indexes/{index_name}/upsert-data",
            post(upsert_data),
        )
        .route(
            "/api/2.0/vector-search/indexes/{index_name}/delete-data",
            post(delete_data),
        )
        .route(
            "/api/2.0/vector-search/indexes/{index_name}/sync",
            post(sync_index),
        )
        // Mosaic AI Gateway / Serving Endpoints (with /api/2.0 alias)
        .route("/serving-endpoints", get(list_serving_endpoints))
        .route("/api/2.0/serving-endpoints", get(list_serving_endpoints))
        .route("/serving-endpoints/{name}", get(get_serving_endpoint))
        .route(
            "/api/2.0/serving-endpoints/{name}",
            get(get_serving_endpoint),
        )
        .route(
            "/serving-endpoints/{name}/invocations",
            post(invoke_serving_endpoint),
        )
        .route(
            "/api/2.0/serving-endpoints/{name}/invocations",
            post(invoke_serving_endpoint),
        )
        .layer(DefaultBodyLimit::max(max_bytes))
        .with_state(state)
}

async fn console_ui() -> impl IntoResponse {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/html; charset=utf-8")],
        include_str!("console.html"),
    )
}

async fn gateway_audit(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "serving_endpoint",
        "*",
        Privilege::Manage,
    )?;
    let entries = state.gateway.audit_snapshot().await;
    Ok((StatusCode::OK, Json(json!({ "entries": entries }))))
}

async fn get_fault(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        "*",
        Privilege::Manage,
    )?;
    let mode = state.fault.get().await;
    Ok((StatusCode::OK, Json(mode)))
}

async fn set_fault(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mode): Json<FaultMode>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        "*",
        Privilege::Manage,
    )?;
    state.fault.set(mode.clone()).await;
    Ok((StatusCode::OK, Json(mode)))
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

async fn readyz(State(state): State<AppState>) -> impl IntoResponse {
    if state.is_ready() {
        (StatusCode::OK, Json(json!({ "status": "ready" })))
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "status": "draining" })),
        )
    }
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    let (eps, idxs, rows) = state.counts().await;
    let body = state.metrics.render(eps, idxs, rows);
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

async fn issue_token(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Result<impl IntoResponse, ApiError> {
    state.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
    let form: TokenRequestForm = if headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.contains("application/json"))
    {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::InvalidParameter(format!("invalid JSON token request: {e}")))?
    } else {
        serde_urlencoded::from_bytes(&body)
            .map_err(|e| ApiError::InvalidParameter(format!("invalid form token request: {e}")))?
    };
    match state.auth.issue_token(&headers, &form) {
        Ok(tok) => Ok((StatusCode::OK, Json(tok))),
        Err(err) => {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            state
                .metrics
                .auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
            Err(err)
        }
    }
}

fn auth_check(state: &AppState, headers: &HeaderMap) -> Result<crate::rbac::Principal, ApiError> {
    state.metrics.requests_total.fetch_add(1, Ordering::Relaxed);
    state.auth.authenticate(headers).inspect_err(|_| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        state
            .metrics
            .auth_failures_total
            .fetch_add(1, Ordering::Relaxed);
    })
}

fn rbac_check(
    state: &AppState,
    principal: &crate::rbac::Principal,
    securable_type: &str,
    securable_name: &str,
    required: Privilege,
) -> Result<(), ApiError> {
    principal
        .require(securable_type, securable_name, required)
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            state
                .metrics
                .auth_failures_total
                .fetch_add(1, Ordering::Relaxed);
        })
}

#[derive(Debug, Deserialize)]
struct CreateEndpointBody {
    name: String,
    #[serde(default)]
    endpoint_type: String,
}

async fn create_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<CreateEndpointBody>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        &body.name,
        Privilege::Manage,
    )?;
    state.fault.apply().await?;
    let ep = state
        .create_endpoint(body.name, body.endpoint_type, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(ep)))
}

async fn list_endpoints(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        "*",
        Privilege::UseEndpoint,
    )?;
    state.fault.apply().await?;
    let endpoints = state.list_endpoints().await;
    Ok((StatusCode::OK, Json(json!({ "endpoints": endpoints }))))
}

async fn get_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        &name,
        Privilege::UseEndpoint,
    )?;
    let ep = state.get_endpoint(&name).await.inspect_err(|_| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
    })?;
    Ok((StatusCode::OK, Json(ep)))
}

async fn delete_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_endpoint",
        &name,
        Privilege::Manage,
    )?;
    state.delete_endpoint(&name).await.inspect_err(|_| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
    })?;
    Ok((StatusCode::OK, Json(json!({}))))
}

#[derive(Debug, Default, Deserialize)]
struct ListIndexesQuery {
    endpoint_name: Option<String>,
}

async fn create_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<CreateIndexRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &req.name,
        Privilege::CreateIndex,
    )?;
    let meta = state
        .create_index(req, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(meta)))
}

async fn list_indexes(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ListIndexesQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        "*",
        Privilege::Select,
    )?;
    let indexes = state.list_indexes(query.endpoint_name.as_deref()).await;
    Ok((StatusCode::OK, Json(json!({ "vector_indexes": indexes }))))
}

async fn get_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Select,
    )?;
    let meta = state.get_index(&index_name).await.inspect_err(|_| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
    })?;
    Ok((StatusCode::OK, Json(meta)))
}

async fn delete_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Manage,
    )?;
    state.delete_index(&index_name).await.inspect_err(|_| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
    })?;
    Ok((StatusCode::OK, Json(json!({}))))
}

async fn query_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
    Json(req): Json<QueryIndexRequest>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Select,
    )?;
    state.fault.apply().await?;
    let res = state
        .query_index(&index_name, req, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(res)))
}

#[derive(Debug, Deserialize)]
struct UpsertDataBody {
    inputs_json: String,
}

async fn upsert_data(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
    Json(body): Json<UpsertDataBody>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Modify,
    )?;
    state.fault.apply().await?;
    let res = state
        .upsert_data(&index_name, &body.inputs_json, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(res)))
}

#[derive(Debug, Deserialize)]
struct DeleteDataBody {
    primary_keys: Vec<String>,
}

async fn delete_data(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
    Json(body): Json<DeleteDataBody>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Modify,
    )?;
    let res = state
        .delete_data(&index_name, &body.primary_keys, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(res)))
}

#[derive(Debug, Default, Deserialize)]
struct SyncQuery {
    #[serde(default)]
    force: bool,
}

async fn sync_index(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(index_name): Path<String>,
    Query(query): Query<SyncQuery>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "vector_search_index",
        &index_name,
        Privilege::Modify,
    )?;
    state.fault.apply().await?;
    let res = state
        .sync_index(&index_name, query.force, &principal.subject)
        .await
        .inspect_err(|_| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        })?;
    Ok((StatusCode::OK, Json(res)))
}

async fn list_serving_endpoints(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "serving_endpoint",
        "*",
        Privilege::UseEndpoint,
    )?;
    let endpoints = state.gateway.list_endpoints();
    Ok((StatusCode::OK, Json(json!({ "endpoints": endpoints }))))
}

async fn get_serving_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "serving_endpoint",
        &name,
        Privilege::UseEndpoint,
    )?;
    let ep = state.gateway.get_endpoint(&name).ok_or_else(|| {
        state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
        ApiError::NotFound(format!("Serving endpoint `{name}` not found."))
    })?;
    Ok((StatusCode::OK, Json(ep)))
}

async fn invoke_serving_endpoint(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Json(payload): Json<Value>,
) -> Result<impl IntoResponse, ApiError> {
    let principal = auth_check(&state, &headers)?;
    rbac_check(
        &state,
        &principal,
        "serving_endpoint",
        &name,
        Privilege::UseEndpoint,
    )?;
    state.fault.apply().await?;
    state
        .metrics
        .gateway_invocations_total
        .fetch_add(1, Ordering::Relaxed);
    let resp = state
        .gateway
        .invoke(&name, &principal.subject, &payload)
        .await
        .map_err(|e| {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            ApiError::from(e)
        })?;
    Ok((StatusCode::OK, Json(resp)))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    proptest! {
        #[test]
        fn query_request_decoder_never_panics_on_arbitrary_input(s in "\\PC{0,256}") {
            let _ = serde_json::from_str::<QueryIndexRequest>(&s);
        }
    }
}
