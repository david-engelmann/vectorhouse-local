//! Persistent daemon state coordinating endpoints, indexes, Delta-Sync, gateway, auth, and metrics.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use tokio::sync::{mpsc, RwLock};
use uuid::Uuid;
use vectorhouse_gateway::ServingGateway;
use vectorhouse_index::{
    peek_delta_version, read_delta_incremental, read_delta_table, DeltaIncrementalRead,
    DeltaSyncWatermark, HnswConfig, IndexConfig, QueryType, SearchRequest, SearchResponse,
    SparseVector, VectorIndex,
};

use crate::auth::AuthService;
use crate::config::VectorhouseConfig;
use crate::error::ApiError;
use crate::fault::{FaultController, FaultMode};
use crate::metrics::MetricsRegistry;

/// Vector Search endpoint status object matching Databricks REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointStatus {
    /// Endpoint state (`"ONLINE"`).
    pub state: String,
    /// Optional status message.
    pub message: String,
}

/// Vector Search endpoint record matching Databricks REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorSearchEndpoint {
    /// Unique endpoint identifier.
    pub id: String,
    /// Endpoint name.
    pub name: String,
    /// Creator subject.
    pub creator: String,
    /// Creation timestamp in ms since UNIX epoch.
    pub creation_timestamp: i64,
    /// Last updated timestamp in ms since UNIX epoch.
    pub last_updated_timestamp: i64,
    /// Endpoint type (`"STANDARD"` or `"STORAGE_OPTIMIZED"`).
    pub endpoint_type: String,
    /// Number of indexes attached to this endpoint.
    pub num_indexes: usize,
    /// Endpoint health status.
    pub endpoint_status: EndpointStatus,
}

/// Embedding source column specification matching Databricks Vector Search API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingSourceColumn {
    /// Source text column name.
    pub name: String,
    /// Serving endpoint name used to embed text automatically.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_model_endpoint_name: Option<String>,
}

/// Embedding vector column specification matching Databricks Vector Search API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EmbeddingVectorColumn {
    /// Vector column name.
    pub name: String,
    /// Expected embedding vector dimension.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_dimension: Option<usize>,
}

/// Direct-access index specification matching Databricks REST API.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DirectAccessIndexSpec {
    /// Optional source text columns for managed embeddings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub embedding_source_columns: Vec<EmbeddingSourceColumn>,
    /// Optional precomputed embedding vector columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub embedding_vector_columns: Vec<EmbeddingVectorColumn>,
    /// Optional schema encoded as a JSON string.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_json: Option<String>,
}

/// Delta-Sync index specification matching Databricks REST API.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeltaSyncIndexSpec {
    /// Source Delta table name (resolved via `[delta_tables]` or treated directly as path/URI).
    pub source_table: String,
    /// Optional source text columns for managed embeddings.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub embedding_source_columns: Vec<EmbeddingSourceColumn>,
    /// Optional precomputed embedding vector columns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub embedding_vector_columns: Vec<EmbeddingVectorColumn>,
    /// Pipeline mode (`"TRIGGERED"` or `"CONTINUOUS"`).
    #[serde(default = "default_pipeline_type")]
    pub pipeline_type: String,
    /// Optional writeback table name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_writeback_table: Option<String>,
}

fn default_pipeline_type() -> String {
    "TRIGGERED".to_string()
}

/// Vector index runtime status object matching Databricks REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorIndexStatus {
    /// Whether the index is ready for queries.
    pub ready: bool,
    /// Human-readable status message.
    pub message: String,
    /// Detailed lifecycle state (`"ONLINE_NO_PENDING_UPDATE"`).
    pub detailed_state: String,
    /// Number of indexed rows.
    pub indexed_row_count: usize,
    /// Optional URL/summary placeholder.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_url: Option<String>,
}

/// Vector Search index metadata record matching Databricks REST API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorSearchIndexInfo {
    /// Full index name (`catalog.schema.index`).
    pub name: String,
    /// Attached Vector Search endpoint name.
    pub endpoint_name: String,
    /// Primary key column name.
    pub primary_key: String,
    /// `"DIRECT_ACCESS"` or `"DELTA_SYNC"`.
    pub index_type: String,
    /// Creator subject.
    pub creator: String,
    /// Optional `DIRECT_ACCESS` spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub direct_access_index_spec: Option<DirectAccessIndexSpec>,
    /// Optional `DELTA_SYNC` spec.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delta_sync_index_spec: Option<DeltaSyncIndexSpec>,
    /// Current runtime status.
    pub status: VectorIndexStatus,
    /// Last Delta-Sync watermark (local metadata extension).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync_watermark: Option<DeltaSyncWatermark>,
}

/// Request body for `POST /api/2.0/vector-search/indexes`.
#[derive(Debug, Clone, Deserialize)]
pub struct CreateIndexRequest {
    /// Full index name (`catalog.schema.index`).
    pub name: String,
    /// Attached endpoint name.
    pub endpoint_name: String,
    /// Primary key column name.
    pub primary_key: String,
    /// `"DIRECT_ACCESS"` or `"DELTA_SYNC"`.
    pub index_type: String,
    /// Spec required when `index_type == "DIRECT_ACCESS"`.
    #[serde(default)]
    pub direct_access_index_spec: Option<DirectAccessIndexSpec>,
    /// Spec required when `index_type == "DELTA_SYNC"`.
    #[serde(default)]
    pub delta_sync_index_spec: Option<DeltaSyncIndexSpec>,
}

/// Request body for `POST /api/2.0/vector-search/indexes/{index_name}/query`.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct QueryIndexRequest {
    /// Columns to project in `result.data_array`.
    #[serde(default)]
    pub columns: Vec<String>,
    /// Optional raw query text (embedded via the index's serving endpoint or default local embedder).
    #[serde(default)]
    pub query_text: Option<String>,
    /// Optional dense query vector.
    #[serde(default)]
    pub query_vector: Option<Vec<f32>>,
    /// `"ANN"` (default) or `"HYBRID"`.
    #[serde(default)]
    pub query_type: Option<String>,
    /// Maximum number of results (1..=1000, default 10).
    #[serde(default)]
    pub num_results: Option<usize>,
    /// Optional Databricks `filters_json` string.
    #[serde(default)]
    pub filters_json: Option<String>,
    /// Optional SQL-like `filter_string`.
    #[serde(default)]
    pub filter_string: Option<String>,
    /// Optional minimum score threshold.
    #[serde(default)]
    pub score_threshold: Option<f32>,
    /// Optional debug level (`>= 1` includes `debug_info`).
    #[serde(default)]
    pub debug_level: Option<u32>,
    /// Optional sparse query vector (`{"indices":[...],"values":[...]}` or term-weight map).
    #[serde(default)]
    pub query_vector_sparse: Option<Value>,
    /// Optional column names passed to the deterministic cross-column reranker.
    #[serde(default)]
    pub columns_to_rerank: Option<Vec<String>>,
}

/// Internal persisted metadata envelope (`state.json`).
#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedCatalog {
    endpoints: BTreeMap<String, VectorSearchEndpoint>,
    indexes: BTreeMap<String, VectorSearchIndexInfo>,
}

struct CatalogState {
    endpoints: BTreeMap<String, VectorSearchEndpoint>,
    index_meta: BTreeMap<String, VectorSearchIndexInfo>,
    indexes: HashMap<String, VectorIndex>,
}

/// Event emitted on the bounded operational audit channel.
#[derive(Debug, Clone)]
pub struct OperationalEvent {
    /// Event kind (e.g. `query`, `upsert`, `delete`, `sync`).
    pub kind: String,
    /// Target resource name.
    pub resource: String,
    /// Principal subject.
    pub principal: String,
}

/// Shared application state wired into the Axum router.
#[derive(Clone)]
pub struct AppState {
    /// Daemon configuration.
    pub config: Arc<VectorhouseConfig>,
    /// OAuth 2.0 + bearer authentication service.
    pub auth: Arc<AuthService>,
    /// Mosaic AI Gateway service.
    pub gateway: Arc<ServingGateway>,
    /// Prometheus metrics registry.
    pub metrics: Arc<MetricsRegistry>,
    /// Runtime fault injection controller.
    pub fault: FaultController,
    catalog: Arc<RwLock<CatalogState>>,
    event_tx: mpsc::Sender<OperationalEvent>,
    ready: Arc<std::sync::atomic::AtomicBool>,
}

impl AppState {
    /// Loads persisted state from `config.data_dir` and initializes all subsystems.
    pub fn open(config: VectorhouseConfig) -> Result<Self, ApiError> {
        let data_dir = &config.data_dir;
        fs::create_dir_all(data_dir.join("indexes"))
            .map_err(|e| ApiError::Internal(format!("failed creating data dir: {e}")))?;

        let auth = Arc::new(AuthService::new(&config.auth));
        let gateway = Arc::new(ServingGateway::new(config.gateway.clone())?);
        let metrics = Arc::new(MetricsRegistry::default());

        let (endpoints, index_meta, indexes) = load_persisted(data_dir)?;
        let (event_tx, mut event_rx) =
            mpsc::channel::<OperationalEvent>(config.audit_queue_size.max(16));

        tokio::spawn(async move {
            while let Some(ev) = event_rx.recv().await {
                tracing::debug!(
                    event = %ev.kind,
                    resource = %ev.resource,
                    principal = %ev.principal,
                    "vectorhouse operation"
                );
            }
        });

        Ok(Self {
            config: Arc::new(config),
            auth,
            gateway,
            metrics,
            fault: FaultController::new(FaultMode::None),
            catalog: Arc::new(RwLock::new(CatalogState {
                endpoints,
                index_meta,
                indexes,
            })),
            event_tx,
            ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        })
    }

    /// Returns whether the daemon is ready to accept traffic.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Relaxed)
    }

    /// Marks the daemon as draining prior to shutdown and persists metadata + indexes atomically.
    pub async fn shutdown(&self) -> Result<(), ApiError> {
        self.ready.store(false, Ordering::Relaxed);
        self.persist_snapshot().await
    }

    /// Returns `(endpoint_count, index_count, total_rows)` for observability endpoints.
    pub async fn counts(&self) -> (usize, usize, usize) {
        let guard = self.catalog.read().await;
        let rows = guard.indexes.values().map(VectorIndex::len).sum();
        (guard.endpoints.len(), guard.index_meta.len(), rows)
    }

    /// Creates a Vector Search endpoint.
    pub async fn create_endpoint(
        &self,
        name: String,
        endpoint_type: String,
        creator: &str,
    ) -> Result<VectorSearchEndpoint, ApiError> {
        validate_resource_name(&name, "endpoint")?;
        let ep_type = match endpoint_type.as_str() {
            "" | "STANDARD" => "STANDARD",
            "STORAGE_OPTIMIZED" => "STORAGE_OPTIMIZED",
            other => {
                return Err(ApiError::InvalidParameter(format!(
                    "unsupported endpoint_type `{other}`; expected STANDARD or STORAGE_OPTIMIZED"
                )));
            }
        };
        let now = Utc::now().timestamp_millis();
        let ep = VectorSearchEndpoint {
            id: Uuid::new_v4().to_string(),
            name: name.clone(),
            creator: creator.to_string(),
            creation_timestamp: now,
            last_updated_timestamp: now,
            endpoint_type: ep_type.to_string(),
            num_indexes: 0,
            endpoint_status: EndpointStatus {
                state: "ONLINE".to_string(),
                message: "Vector search endpoint is online.".to_string(),
            },
        };

        {
            let mut guard = self.catalog.write().await;
            if guard.endpoints.contains_key(&name) {
                return Err(ApiError::AlreadyExists(format!(
                    "Vector search endpoint `{name}` already exists."
                )));
            }
            guard.endpoints.insert(name, ep.clone());
        }
        self.persist_catalog_only().await?;
        Ok(ep)
    }

    /// Lists all Vector Search endpoints.
    pub async fn list_endpoints(&self) -> Vec<VectorSearchEndpoint> {
        let guard = self.catalog.read().await;
        guard
            .endpoints
            .values()
            .map(|ep| {
                let mut cloned = ep.clone();
                cloned.num_indexes = guard
                    .index_meta
                    .values()
                    .filter(|idx| idx.endpoint_name == ep.name)
                    .count();
                cloned
            })
            .collect()
    }

    /// Gets a Vector Search endpoint by name.
    pub async fn get_endpoint(&self, name: &str) -> Result<VectorSearchEndpoint, ApiError> {
        let guard = self.catalog.read().await;
        let ep = guard.endpoints.get(name).ok_or_else(|| {
            ApiError::EndpointNotFound(format!("AI Search endpoint {name} not found."))
        })?;
        let mut cloned = ep.clone();
        cloned.num_indexes = guard
            .index_meta
            .values()
            .filter(|idx| idx.endpoint_name == ep.name)
            .count();
        Ok(cloned)
    }

    /// Deletes a Vector Search endpoint if no indexes are attached.
    pub async fn delete_endpoint(&self, name: &str) -> Result<(), ApiError> {
        {
            let mut guard = self.catalog.write().await;
            if !guard.endpoints.contains_key(name) {
                return Err(ApiError::EndpointNotFound(format!(
                    "AI Search endpoint {name} not found."
                )));
            }
            let attached = guard
                .index_meta
                .values()
                .any(|idx| idx.endpoint_name == name);
            if attached {
                return Err(ApiError::InvalidParameter(format!(
                    "Cannot delete endpoint `{name}` while indexes are still attached."
                )));
            }
            guard.endpoints.remove(name);
        }
        self.persist_catalog_only().await
    }

    /// Creates a `DIRECT_ACCESS` or `DELTA_SYNC` Vector Search index.
    pub async fn create_index(
        &self,
        req: CreateIndexRequest,
        creator: &str,
    ) -> Result<VectorSearchIndexInfo, ApiError> {
        validate_resource_name(&req.name, "index")?;
        if req.primary_key.trim().is_empty() {
            return Err(ApiError::InvalidParameter(
                "primary_key cannot be empty".into(),
            ));
        }

        let index_type = req.index_type.to_ascii_uppercase();
        let (vector_col, text_col, dimension, direct_spec, delta_spec) = match index_type.as_str() {
            "DIRECT_ACCESS" => {
                let spec = req.direct_access_index_spec.ok_or_else(|| {
                    ApiError::InvalidParameter(
                        "direct_access_index_spec is required for DIRECT_ACCESS index".into(),
                    )
                })?;
                if let Some(schema_json) = &spec.schema_json {
                    let parsed: Value = serde_json::from_str(schema_json).map_err(|e| {
                        ApiError::InvalidParameter(format!("invalid schema_json: {e}"))
                    })?;
                    if !parsed.is_object() {
                        return Err(ApiError::InvalidParameter(
                            "schema_json must encode a JSON object".into(),
                        ));
                    }
                }
                let (vc, tc, dim) = resolve_embedding_layout(
                    &spec.embedding_source_columns,
                    &spec.embedding_vector_columns,
                    &self.gateway,
                    self.config.default_embedding_dim,
                );
                (vc, tc, dim, Some(spec), None)
            }
            "DELTA_SYNC" => {
                let spec = req.delta_sync_index_spec.ok_or_else(|| {
                    ApiError::InvalidParameter(
                        "delta_sync_index_spec is required for DELTA_SYNC index".into(),
                    )
                })?;
                if spec.source_table.trim().is_empty() {
                    return Err(ApiError::InvalidParameter(
                        "delta_sync_index_spec.source_table cannot be empty".into(),
                    ));
                }
                let (vc, tc, dim) = resolve_embedding_layout(
                    &spec.embedding_source_columns,
                    &spec.embedding_vector_columns,
                    &self.gateway,
                    self.config.default_embedding_dim,
                );
                (vc, tc, dim, None, Some(spec))
            }
            other => {
                return Err(ApiError::InvalidParameter(format!(
                    "unsupported index_type `{other}`; expected DIRECT_ACCESS or DELTA_SYNC"
                )));
            }
        };

        let engine_index = VectorIndex::new(IndexConfig {
            name: req.name.clone(),
            primary_key: req.primary_key.clone(),
            vector_column: vector_col,
            text_column: text_col,
            dimension,
            metric: self.config.default_metric,
            engine: self.config.default_engine,
            hnsw: HnswConfig::default(),
        })?;

        let meta = VectorSearchIndexInfo {
            name: req.name.clone(),
            endpoint_name: req.endpoint_name.clone(),
            primary_key: req.primary_key,
            index_type,
            creator: creator.to_string(),
            direct_access_index_spec: direct_spec,
            delta_sync_index_spec: delta_spec,
            status: VectorIndexStatus {
                ready: true,
                message: "Index is online.".to_string(),
                detailed_state: "ONLINE_NO_PENDING_UPDATE".to_string(),
                indexed_row_count: 0,
                index_url: Some(format!(
                    "http://{}/api/2.0/vector-search/indexes/{}",
                    self.config.bind, req.name
                )),
            },
            last_sync_watermark: None,
        };

        {
            let mut guard = self.catalog.write().await;
            if !guard.endpoints.contains_key(&req.endpoint_name) {
                return Err(ApiError::EndpointNotFound(format!(
                    "AI Search endpoint {} not found.",
                    req.endpoint_name
                )));
            }
            if guard.index_meta.contains_key(&req.name) {
                return Err(ApiError::AlreadyExists(format!(
                    "Vector search index `{}` already exists.",
                    req.name
                )));
            }
            engine_index.save_to_path(&index_file_path(&self.config.data_dir, &req.name))?;
            guard.indexes.insert(req.name.clone(), engine_index);
            guard.index_meta.insert(req.name.clone(), meta.clone());
        }
        self.persist_catalog_only().await?;
        Ok(meta)
    }

    /// Lists indexes, optionally filtered by `endpoint_name`.
    pub async fn list_indexes(&self, endpoint_name: Option<&str>) -> Vec<VectorSearchIndexInfo> {
        let guard = self.catalog.read().await;
        guard
            .index_meta
            .values()
            .filter(|m| endpoint_name.is_none_or(|ep| m.endpoint_name == ep))
            .cloned()
            .collect()
    }

    /// Gets metadata for a single index.
    pub async fn get_index(&self, name: &str) -> Result<VectorSearchIndexInfo, ApiError> {
        let guard = self.catalog.read().await;
        guard
            .index_meta
            .get(name)
            .cloned()
            .ok_or_else(|| ApiError::NotFound(format!("Vector search index `{name}` not found.")))
    }

    /// Deletes an index and removes its snapshot file.
    pub async fn delete_index(&self, name: &str) -> Result<(), ApiError> {
        {
            let mut guard = self.catalog.write().await;
            if guard.index_meta.remove(name).is_none() {
                return Err(ApiError::NotFound(format!(
                    "Vector search index `{name}` not found."
                )));
            }
            guard.indexes.remove(name);
        }
        let path = index_file_path(&self.config.data_dir, name);
        if path.exists() {
            let _ = fs::remove_file(path);
        }
        self.persist_catalog_only().await
    }

    /// Upserts rows into a `DIRECT_ACCESS` index, auto-embedding source text columns if vectors are absent.
    pub async fn upsert_data(
        &self,
        name: &str,
        inputs_json: &str,
        principal: &str,
    ) -> Result<Value, ApiError> {
        let parsed: Value = serde_json::from_str(inputs_json)
            .map_err(|e| ApiError::InvalidParameter(format!("invalid inputs_json: {e}")))?;
        let arr = parsed.as_array().ok_or_else(|| {
            ApiError::InvalidParameter("inputs_json must encode a JSON array".into())
        })?;
        let mut rows = Vec::with_capacity(arr.len());
        for item in arr {
            let obj = item.as_object().ok_or_else(|| {
                ApiError::InvalidParameter("each row in inputs_json must be an object".into())
            })?;
            rows.push(obj.clone());
        }

        let (embed_col, embed_ep, vec_col, dim) = {
            let guard = self.catalog.read().await;
            let meta = guard.index_meta.get(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            if meta.index_type != "DIRECT_ACCESS" {
                return Err(ApiError::InvalidParameter(format!(
                    "upsert-data is only supported for DIRECT_ACCESS indexes (index `{name}` is {})",
                    meta.index_type
                )));
            }
            let engine = guard
                .indexes
                .get(name)
                .ok_or_else(|| ApiError::Internal("index metadata missing engine state".into()))?;
            let (ec, ee) = meta
                .direct_access_index_spec
                .as_ref()
                .and_then(|s| s.embedding_source_columns.first())
                .map(|c| {
                    (
                        Some(c.name.clone()),
                        c.embedding_model_endpoint_name.clone(),
                    )
                })
                .unwrap_or((None, None));
            (
                ec,
                ee,
                engine.config().vector_column.clone(),
                engine.config().dimension,
            )
        };

        self.maybe_embed_rows(
            &mut rows,
            embed_col.as_deref(),
            embed_ep.as_deref(),
            &vec_col,
            dim,
        )
        .await?;

        let result = {
            let mut guard = self.catalog.write().await;
            let engine = guard.indexes.get_mut(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            let res = engine.upsert_rows(rows)?;
            let new_count = engine.len();
            engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
            if let Some(meta) = guard.index_meta.get_mut(name) {
                meta.status.indexed_row_count = new_count;
                meta.status.detailed_state = "ONLINE_NO_PENDING_UPDATE".to_string();
            }
            res
        };
        self.persist_catalog_only().await?;
        self.metrics.upserts_total.fetch_add(1, Ordering::Relaxed);
        let _ = self.event_tx.try_send(OperationalEvent {
            kind: "upsert".into(),
            resource: name.into(),
            principal: principal.into(),
        });

        let status = if result.failed_primary_keys.is_empty() {
            "SUCCESS"
        } else if result.success_row_count > 0 {
            "PARTIAL_SUCCESS"
        } else {
            "FAILURE"
        };
        Ok(json!({
            "status": status,
            "result": {
                "success_row_count": result.success_row_count,
                "failed_primary_keys": result.failed_primary_keys,
            }
        }))
    }

    /// Deletes primary keys from a `DIRECT_ACCESS` index.
    pub async fn delete_data(
        &self,
        name: &str,
        primary_keys: &[String],
        principal: &str,
    ) -> Result<Value, ApiError> {
        let result = {
            let mut guard = self.catalog.write().await;
            let meta = guard.index_meta.get(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            if meta.index_type != "DIRECT_ACCESS" {
                return Err(ApiError::InvalidParameter(format!(
                    "delete-data is only supported for DIRECT_ACCESS indexes (index `{name}` is {})",
                    meta.index_type
                )));
            }
            let engine = guard
                .indexes
                .get_mut(name)
                .ok_or_else(|| ApiError::Internal("index metadata missing engine state".into()))?;
            let res = engine.delete_keys(primary_keys);
            let new_count = engine.len();
            engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
            if let Some(meta) = guard.index_meta.get_mut(name) {
                meta.status.indexed_row_count = new_count;
            }
            res
        };
        self.persist_catalog_only().await?;
        self.metrics.deletes_total.fetch_add(1, Ordering::Relaxed);
        let _ = self.event_tx.try_send(OperationalEvent {
            kind: "delete".into(),
            resource: name.into(),
            principal: principal.into(),
        });

        Ok(json!({
            "status": "SUCCESS",
            "result": {
                "success_row_count": result.success_row_count,
                "failed_primary_keys": result.failed_primary_keys,
            }
        }))
    }

    /// Triggers a real `delta-rs` read and watermark sync for a `DELTA_SYNC` index.
    pub async fn sync_index(
        &self,
        name: &str,
        force: bool,
        principal: &str,
    ) -> Result<Value, ApiError> {
        let (source_table, last_wm, embed_col, embed_ep, vec_col, dim) = {
            let guard = self.catalog.read().await;
            let meta = guard.index_meta.get(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            if meta.index_type != "DELTA_SYNC" {
                return Err(ApiError::InvalidParameter(format!(
                    "sync is only supported for DELTA_SYNC indexes (index `{name}` is {})",
                    meta.index_type
                )));
            }
            let spec = meta.delta_sync_index_spec.as_ref().ok_or_else(|| {
                ApiError::Internal("missing delta_sync_index_spec on DELTA_SYNC index".into())
            })?;
            let engine = guard
                .indexes
                .get(name)
                .ok_or_else(|| ApiError::Internal("index metadata missing engine state".into()))?;
            let (ec, ee) = spec
                .embedding_source_columns
                .first()
                .map(|c| {
                    (
                        Some(c.name.clone()),
                        c.embedding_model_endpoint_name.clone(),
                    )
                })
                .unwrap_or((None, None));
            (
                spec.source_table.clone(),
                meta.last_sync_watermark.clone(),
                ec,
                ee,
                engine.config().vector_column.clone(),
                engine.config().dimension,
            )
        };

        let table_uri = self
            .config
            .delta_tables
            .get(&source_table)
            .cloned()
            .unwrap_or_else(|| source_table.clone());

        let current_version =
            peek_delta_version(&table_uri, &self.config.delta_storage_options).await?;
        if !force {
            if let Some(wm) = &last_wm {
                if wm.version == current_version {
                    return Ok(json!({
                        "status": "NO_OP",
                        "delta_version": current_version,
                        "indexed_row_count": wm.row_count,
                    }));
                }
            }
        }

        let (watermark, sync_mode, upsert_res, row_count) = if !force {
            if let Some(wm) = &last_wm {
                match read_delta_incremental(
                    &table_uri,
                    &self.config.delta_storage_options,
                    wm.version,
                )
                .await?
                {
                    DeltaIncrementalRead::Incremental {
                        table_uri: resolved_uri,
                        version,
                        mut upserts,
                        delete_rows,
                        used_cdf,
                    } => {
                        self.maybe_embed_rows(
                            &mut upserts,
                            embed_col.as_deref(),
                            embed_ep.as_deref(),
                            &vec_col,
                            dim,
                        )
                        .await?;
                        let mut guard = self.catalog.write().await;
                        let engine = guard.indexes.get_mut(name).ok_or_else(|| {
                            ApiError::NotFound(format!("Vector search index `{name}` not found."))
                        })?;
                        let pk_col = engine.config().primary_key.clone();
                        let del_pks: Vec<String> = delete_rows
                            .iter()
                            .filter_map(|r| match r.get(&pk_col) {
                                Some(Value::String(s)) if !s.is_empty() => Some(s.clone()),
                                Some(Value::Number(n)) => Some(n.to_string()),
                                Some(Value::Bool(b)) => Some(b.to_string()),
                                _ => None,
                            })
                            .collect();
                        if !del_pks.is_empty() {
                            engine.delete_keys(&del_pks);
                        }
                        let res = engine.upsert_rows(upserts)?;
                        let count = engine.len();
                        let new_wm = DeltaSyncWatermark {
                            table_uri: resolved_uri,
                            version,
                            last_synced_at_ms: Utc::now().timestamp_millis(),
                            row_count: count,
                        };
                        engine.set_watermark(new_wm.clone());
                        engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
                        let mode_label = if used_cdf {
                            "INCREMENTAL_CDF"
                        } else {
                            "INCREMENTAL_APPEND"
                        };
                        if let Some(meta) = guard.index_meta.get_mut(name) {
                            meta.status.indexed_row_count = count;
                            meta.status.detailed_state = "ONLINE_NO_PENDING_UPDATE".to_string();
                            meta.status.message = format!(
                                "Synced Delta version {} ({} rows, {mode_label}).",
                                new_wm.version, count
                            );
                            meta.last_sync_watermark = Some(new_wm.clone());
                        }
                        (new_wm, mode_label, res, count)
                    }
                    DeltaIncrementalRead::FullRefresh(mut delta_read) => {
                        self.maybe_embed_rows(
                            &mut delta_read.rows,
                            embed_col.as_deref(),
                            embed_ep.as_deref(),
                            &vec_col,
                            dim,
                        )
                        .await?;
                        let new_wm = DeltaSyncWatermark {
                            table_uri: delta_read.table_uri,
                            version: delta_read.version,
                            last_synced_at_ms: Utc::now().timestamp_millis(),
                            row_count: delta_read.rows.len(),
                        };
                        let mut guard = self.catalog.write().await;
                        let engine = guard.indexes.get_mut(name).ok_or_else(|| {
                            ApiError::NotFound(format!("Vector search index `{name}` not found."))
                        })?;
                        let res = engine.replace_all(delta_read.rows, new_wm.clone())?;
                        let count = engine.len();
                        engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
                        if let Some(meta) = guard.index_meta.get_mut(name) {
                            meta.status.indexed_row_count = count;
                            meta.status.detailed_state = "ONLINE_NO_PENDING_UPDATE".to_string();
                            meta.status.message = format!(
                                "Synced Delta version {} ({} rows, FULL_REFRESH).",
                                new_wm.version, count
                            );
                            meta.last_sync_watermark = Some(new_wm.clone());
                        }
                        (new_wm, "FULL_REFRESH", res, count)
                    }
                }
            } else {
                let mut delta_read =
                    read_delta_table(&table_uri, &self.config.delta_storage_options).await?;
                self.maybe_embed_rows(
                    &mut delta_read.rows,
                    embed_col.as_deref(),
                    embed_ep.as_deref(),
                    &vec_col,
                    dim,
                )
                .await?;
                let new_wm = DeltaSyncWatermark {
                    table_uri: delta_read.table_uri,
                    version: delta_read.version,
                    last_synced_at_ms: Utc::now().timestamp_millis(),
                    row_count: delta_read.rows.len(),
                };
                let mut guard = self.catalog.write().await;
                let engine = guard.indexes.get_mut(name).ok_or_else(|| {
                    ApiError::NotFound(format!("Vector search index `{name}` not found."))
                })?;
                let res = engine.replace_all(delta_read.rows, new_wm.clone())?;
                let count = engine.len();
                engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
                if let Some(meta) = guard.index_meta.get_mut(name) {
                    meta.status.indexed_row_count = count;
                    meta.status.detailed_state = "ONLINE_NO_PENDING_UPDATE".to_string();
                    meta.status.message = format!(
                        "Synced Delta version {} ({} rows, FULL_REFRESH).",
                        new_wm.version, count
                    );
                    meta.last_sync_watermark = Some(new_wm.clone());
                }
                (new_wm, "FULL_REFRESH", res, count)
            }
        } else {
            let mut delta_read =
                read_delta_table(&table_uri, &self.config.delta_storage_options).await?;
            self.maybe_embed_rows(
                &mut delta_read.rows,
                embed_col.as_deref(),
                embed_ep.as_deref(),
                &vec_col,
                dim,
            )
            .await?;
            let new_wm = DeltaSyncWatermark {
                table_uri: delta_read.table_uri,
                version: delta_read.version,
                last_synced_at_ms: Utc::now().timestamp_millis(),
                row_count: delta_read.rows.len(),
            };
            let mut guard = self.catalog.write().await;
            let engine = guard.indexes.get_mut(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            let res = engine.replace_all(delta_read.rows, new_wm.clone())?;
            let count = engine.len();
            engine.save_to_path(&index_file_path(&self.config.data_dir, name))?;
            if let Some(meta) = guard.index_meta.get_mut(name) {
                meta.status.indexed_row_count = count;
                meta.status.detailed_state = "ONLINE_NO_PENDING_UPDATE".to_string();
                meta.status.message = format!(
                    "Synced Delta version {} ({} rows, FULL_REFRESH).",
                    new_wm.version, count
                );
                meta.last_sync_watermark = Some(new_wm.clone());
            }
            (new_wm, "FULL_REFRESH", res, count)
        };
        self.persist_catalog_only().await?;
        self.metrics.syncs_total.fetch_add(1, Ordering::Relaxed);
        let _ = self.event_tx.try_send(OperationalEvent {
            kind: "sync".into(),
            resource: name.into(),
            principal: principal.into(),
        });

        Ok(json!({
            "status": "SYNCED",
            "sync_mode": sync_mode,
            "delta_version": watermark.version,
            "indexed_row_count": row_count,
            "success_row_count": upsert_res.success_row_count,
            "failed_primary_keys": upsert_res.failed_primary_keys,
        }))
    }

    /// Executes an `ANN` or `HYBRID` query against `name`.
    pub async fn query_index(
        &self,
        name: &str,
        req: QueryIndexRequest,
        principal: &str,
    ) -> Result<Value, ApiError> {
        let query_type = match req
            .query_type
            .as_deref()
            .unwrap_or("ANN")
            .to_ascii_uppercase()
            .as_str()
        {
            "ANN" | "" => QueryType::Ann,
            "HYBRID" => QueryType::Hybrid,
            other => {
                return Err(ApiError::InvalidParameter(format!(
                    "unsupported query_type `{other}`; expected ANN or HYBRID"
                )));
            }
        };

        let (embed_ep, dim) = {
            let guard = self.catalog.read().await;
            let meta = guard.index_meta.get(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            let engine = guard
                .indexes
                .get(name)
                .ok_or_else(|| ApiError::Internal("index metadata missing engine state".into()))?;
            let ep = meta
                .direct_access_index_spec
                .as_ref()
                .and_then(|s| s.embedding_source_columns.first())
                .or_else(|| {
                    meta.delta_sync_index_spec
                        .as_ref()
                        .and_then(|s| s.embedding_source_columns.first())
                })
                .and_then(|c| c.embedding_model_endpoint_name.clone());
            (ep, engine.config().dimension)
        };

        let sparse_vector = match &req.query_vector_sparse {
            Some(v) => Some(SparseVector::from_json(v).ok_or_else(|| {
                ApiError::InvalidParameter(
                    "invalid query_vector_sparse; expected {\"indices\":[...],\"values\":[...]} or term-weight map"
                        .into(),
                )
            })?),
            None => None,
        };

        let query_vector = match (req.query_vector, req.query_text.as_deref(), &sparse_vector) {
            (Some(vec), _, _) => vec,
            (None, Some(text), _) => {
                let model = embed_ep.as_deref().unwrap_or("vectorhouse-embed-128");
                self.gateway.embed_single(model, text, Some(dim)).await?
            }
            (None, None, Some(_)) => Vec::new(),
            (None, None, None) => {
                return Err(ApiError::InvalidParameter(
                    "query requires `query_text`, `query_vector`, or `query_vector_sparse`".into(),
                ));
            }
        };

        let search_req = SearchRequest {
            query_vector,
            query_text: req.query_text,
            query_type,
            num_results: req.num_results.unwrap_or(10),
            columns: req.columns,
            filters_json: req.filters_json,
            filter_string: req.filter_string,
            score_threshold: req.score_threshold,
            query_vector_sparse: sparse_vector,
            columns_to_rerank: req.columns_to_rerank,
        };

        let response: SearchResponse = {
            let guard = self.catalog.read().await;
            let engine = guard.indexes.get(name).ok_or_else(|| {
                ApiError::NotFound(format!("Vector search index `{name}` not found."))
            })?;
            engine.search(&search_req)?
        };

        self.metrics.queries_total.fetch_add(1, Ordering::Relaxed);
        let _ = self.event_tx.try_send(OperationalEvent {
            kind: "query".into(),
            resource: name.into(),
            principal: principal.into(),
        });

        let manifest_cols: Vec<Value> = response
            .columns
            .iter()
            .map(|c| json!({ "name": c }))
            .collect();
        let data_array: Vec<Value> = response
            .hits
            .into_iter()
            .map(|h| Value::Array(h.values))
            .collect();

        let mut payload = json!({
            "manifest": {
                "column_count": manifest_cols.len(),
                "columns": manifest_cols,
            },
            "result": {
                "row_count": data_array.len(),
                "data_array": data_array,
            }
        });
        if req.debug_level.unwrap_or(0) >= 1 {
            if let Some(obj) = payload.as_object_mut() {
                obj.insert(
                    "debug_info".to_string(),
                    json!({
                        "response_time": response.response_time_ms,
                        "ann_time": response.ann_time_ms,
                        "hybrid_time": response.hybrid_time_ms,
                        "rerank_time": response.rerank_time_ms,
                    }),
                );
            }
        }
        Ok(payload)
    }

    async fn maybe_embed_rows(
        &self,
        rows: &mut [Map<String, Value>],
        embed_col: Option<&str>,
        embed_ep: Option<&str>,
        vec_col: &str,
        dim: usize,
    ) -> Result<(), ApiError> {
        let Some(text_col) = embed_col else {
            return Ok(());
        };
        let model = embed_ep.unwrap_or("vectorhouse-embed-128");
        for row in rows.iter_mut() {
            if row.get(vec_col).is_some_and(|v| !v.is_null()) {
                continue;
            }
            let Some(Value::String(text)) = row.get(text_col) else {
                continue;
            };
            let vec = self.gateway.embed_single(model, text, Some(dim)).await?;
            let arr = vec
                .into_iter()
                .map(|f| {
                    serde_json::Number::from_f64(f64::from(f))
                        .map(Value::Number)
                        .unwrap_or(Value::Null)
                })
                .collect();
            row.insert(vec_col.to_string(), Value::Array(arr));
        }
        Ok(())
    }

    async fn persist_catalog_only(&self) -> Result<(), ApiError> {
        let guard = self.catalog.read().await;
        let persisted = PersistedCatalog {
            endpoints: guard.endpoints.clone(),
            indexes: guard.index_meta.clone(),
        };
        save_catalog_atomic(&self.config.data_dir, &persisted)
    }

    async fn persist_snapshot(&self) -> Result<(), ApiError> {
        let guard = self.catalog.read().await;
        for (name, index) in &guard.indexes {
            index.save_to_path(&index_file_path(&self.config.data_dir, name))?;
        }
        let persisted = PersistedCatalog {
            endpoints: guard.endpoints.clone(),
            indexes: guard.index_meta.clone(),
        };
        save_catalog_atomic(&self.config.data_dir, &persisted)
    }
}

fn resolve_embedding_layout(
    source_cols: &[EmbeddingSourceColumn],
    vector_cols: &[EmbeddingVectorColumn],
    gateway: &ServingGateway,
    default_dim: usize,
) -> (String, Option<String>, usize) {
    let text_col = source_cols.first().map(|c| c.name.clone());
    let vec_col = vector_cols
        .first()
        .map(|c| c.name.clone())
        .unwrap_or_else(|| "__embedding".to_string());
    let dim = vector_cols
        .first()
        .and_then(|c| c.embedding_dimension)
        .or_else(|| {
            source_cols
                .first()
                .and_then(|c| c.embedding_model_endpoint_name.as_deref())
                .and_then(|ep| gateway.embedding_dimension(ep))
        })
        .unwrap_or(default_dim);
    (vec_col, text_col, dim)
}

fn validate_resource_name(name: &str, kind: &str) -> Result<(), ApiError> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 255 {
        return Err(ApiError::InvalidParameter(format!(
            "invalid {kind} name length"
        )));
    }
    if trimmed.contains('/') || trimmed.contains('\\') || trimmed.contains("..") {
        return Err(ApiError::InvalidParameter(format!(
            "invalid characters in {kind} name `{name}`"
        )));
    }
    Ok(())
}

fn index_file_path(data_dir: &Path, index_name: &str) -> PathBuf {
    let mut hasher = Sha256::new();
    hasher.update(index_name.as_bytes());
    let digest = hex::encode(hasher.finalize());
    data_dir.join("indexes").join(format!("{digest}.json"))
}

fn save_catalog_atomic(data_dir: &Path, catalog: &PersistedCatalog) -> Result<(), ApiError> {
    fs::create_dir_all(data_dir)
        .map_err(|e| ApiError::Internal(format!("failed creating data dir: {e}")))?;
    let target = data_dir.join("state.json");
    let tmp = data_dir.join(format!(".state.json.tmp.{}", std::process::id()));
    let encoded = serde_json::to_vec_pretty(catalog)
        .map_err(|e| ApiError::Internal(format!("failed serializing state: {e}")))?;
    {
        let mut f = fs::File::create(&tmp)
            .map_err(|e| ApiError::Internal(format!("failed creating temp state file: {e}")))?;
        f.write_all(&encoded)
            .and_then(|()| f.sync_all())
            .map_err(|e| ApiError::Internal(format!("failed writing temp state file: {e}")))?;
    }
    fs::rename(&tmp, &target)
        .map_err(|e| ApiError::Internal(format!("failed committing state file: {e}")))?;
    Ok(())
}

#[allow(clippy::type_complexity)]
fn load_persisted(
    data_dir: &Path,
) -> Result<
    (
        BTreeMap<String, VectorSearchEndpoint>,
        BTreeMap<String, VectorSearchIndexInfo>,
        HashMap<String, VectorIndex>,
    ),
    ApiError,
> {
    let state_path = data_dir.join("state.json");
    if !state_path.exists() {
        return Ok((BTreeMap::new(), BTreeMap::new(), HashMap::new()));
    }
    let bytes = fs::read(&state_path)
        .map_err(|e| ApiError::Internal(format!("failed reading state.json: {e}")))?;
    let persisted: PersistedCatalog = serde_json::from_slice(&bytes)
        .map_err(|e| ApiError::Internal(format!("corrupt state.json: {e}")))?;

    let mut indexes = HashMap::new();
    for (name, meta) in &persisted.indexes {
        let path = index_file_path(data_dir, name);
        let idx = if path.exists() {
            VectorIndex::load_from_path(&path)?
        } else {
            let (vc, tc, dim) = if let Some(spec) = &meta.direct_access_index_spec {
                (
                    spec.embedding_vector_columns
                        .first()
                        .map(|c| c.name.clone())
                        .unwrap_or_else(|| "__embedding".to_string()),
                    spec.embedding_source_columns
                        .first()
                        .map(|c| c.name.clone()),
                    spec.embedding_vector_columns
                        .first()
                        .and_then(|c| c.embedding_dimension)
                        .unwrap_or(128),
                )
            } else if let Some(spec) = &meta.delta_sync_index_spec {
                (
                    spec.embedding_vector_columns
                        .first()
                        .map(|c| c.name.clone())
                        .unwrap_or_else(|| "__embedding".to_string()),
                    spec.embedding_source_columns
                        .first()
                        .map(|c| c.name.clone()),
                    spec.embedding_vector_columns
                        .first()
                        .and_then(|c| c.embedding_dimension)
                        .unwrap_or(128),
                )
            } else {
                ("__embedding".to_string(), None, 128)
            };
            VectorIndex::new(IndexConfig {
                name: meta.name.clone(),
                primary_key: meta.primary_key.clone(),
                vector_column: vc,
                text_column: tc,
                dimension: dim,
                metric: vectorhouse_index::DistanceMetric::Cosine,
                engine: vectorhouse_index::SearchEngine::Hnsw,
                hnsw: HnswConfig::default(),
            })?
        };
        indexes.insert(name.clone(), idx);
    }

    Ok((persisted.endpoints, persisted.indexes, indexes))
}
