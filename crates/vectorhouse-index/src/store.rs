//! Persistent vector index combining exact / HNSW ANN search, BM25 hybrid RRF, metadata filters, and Delta-Sync watermarks.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::bm25::{rerank_candidates, rrf_fuse, Bm25Index, SparseVector};
use crate::delta_sync::DeltaSyncWatermark;
use crate::error::IndexError;
use crate::filter::FilterExpr;
use crate::hnsw::{HnswConfig, HnswIndex};
use crate::metric::{similarity_score, validate_vector, DistanceMetric};

const FORMAT_VERSION: u32 = 1;
const DEFAULT_RRF_K: f32 = 60.0;

/// ANN search backend selection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SearchEngine {
    /// Deterministic pure-Rust HNSW graph with filtered-recall fallback.
    #[default]
    Hnsw,
    /// Brute-force exact vector scan over active documents.
    Exact,
}

/// Query mode matching Databricks Vector Search `query_type`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum QueryType {
    /// Approximate nearest neighbor vector search.
    #[default]
    Ann,
    /// Hybrid BM25 + vector search fused with Reciprocal Rank Fusion (RRF).
    Hybrid,
}

/// Index creation/configuration specification.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexConfig {
    /// Full three-level index name (`catalog.schema.index`).
    pub name: String,
    /// Primary key column name.
    pub primary_key: String,
    /// Vector embedding column name.
    pub vector_column: String,
    /// Optional text column name used for BM25 hybrid search and auto-embedding.
    pub text_column: Option<String>,
    /// Fixed embedding dimension.
    pub dimension: usize,
    /// Distance / similarity metric.
    pub metric: DistanceMetric,
    /// Search engine backend (`hnsw` or `exact`).
    pub engine: SearchEngine,
    /// HNSW hyperparameters.
    pub hnsw: HnswConfig,
}

impl IndexConfig {
    /// Validates index configuration invariants.
    pub fn validate(&self) -> Result<(), IndexError> {
        if self.name.trim().is_empty() {
            return Err(IndexError::InvalidConfig(
                "index name cannot be empty".into(),
            ));
        }
        if self.primary_key.trim().is_empty() {
            return Err(IndexError::InvalidConfig(
                "primary_key cannot be empty".into(),
            ));
        }
        if self.vector_column.trim().is_empty() {
            return Err(IndexError::InvalidConfig(
                "vector_column cannot be empty".into(),
            ));
        }
        if self.dimension == 0 {
            return Err(IndexError::InvalidConfig("dimension must be > 0".into()));
        }
        Ok(())
    }
}

/// Query request accepted by [`VectorIndex::search`].
#[derive(Debug, Clone)]
pub struct SearchRequest {
    /// Dense query vector (already embedded if the caller supplied `query_text`).
    pub query_vector: Vec<f32>,
    /// Optional raw text query for `HYBRID` BM25 search.
    pub query_text: Option<String>,
    /// `ANN` or `HYBRID`.
    pub query_type: QueryType,
    /// Maximum results to return.
    pub num_results: usize,
    /// Projected columns to include in each output row (`score` is appended automatically).
    pub columns: Vec<String>,
    /// Optional Databricks `filters_json` string.
    pub filters_json: Option<String>,
    /// Optional SQL-like `filter_string`.
    pub filter_string: Option<String>,
    /// Optional minimum similarity score threshold.
    pub score_threshold: Option<f32>,
    /// Optional sparse query vector for lexical/hybrid scoring (`query_vector_sparse`).
    pub query_vector_sparse: Option<SparseVector>,
    /// Optional columns passed to the deterministic cross-column reranker (`columns_to_rerank`).
    pub columns_to_rerank: Option<Vec<String>>,
}

/// Single search hit containing projected column values and score.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchHit {
    /// Primary key of the matched document.
    pub primary_key: String,
    /// Projected column values aligned with `SearchResponse::columns`.
    pub values: Vec<Value>,
    /// Similarity or RRF score (higher is better).
    pub score: f32,
}

/// Search execution result and lightweight latency metrics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SearchResponse {
    /// Column names included in each hit (`score` appended last).
    pub columns: Vec<String>,
    /// Ranked hits.
    pub hits: Vec<SearchHit>,
    /// Total search wall time in milliseconds.
    pub response_time_ms: f64,
    /// Vector ANN time in milliseconds.
    pub ann_time_ms: f64,
    /// Hybrid BM25/RRF time in milliseconds (0.0 for pure ANN).
    pub hybrid_time_ms: f64,
    /// Cross-column reranker time in milliseconds (0.0 when unused).
    pub rerank_time_ms: f64,
}

/// Outcome of an upsert batch.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UpsertResult {
    /// Number of rows successfully inserted or updated.
    pub success_row_count: usize,
    /// Primary keys that failed validation or insertion.
    pub failed_primary_keys: Vec<String>,
}

/// Outcome of a delete batch.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DeleteResult {
    /// Number of primary keys successfully deleted.
    pub success_row_count: usize,
    /// Primary keys that did not exist.
    pub failed_primary_keys: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct StoredDocument {
    internal_id: u64,
    primary_key: String,
    vector: Vec<f32>,
    row: Map<String, Value>,
}

/// Persistent in-memory vector index with atomic disk snapshotting.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorIndex {
    format_version: u32,
    config: IndexConfig,
    next_internal_id: u64,
    docs_by_pk: HashMap<String, StoredDocument>,
    pk_by_internal_id: HashMap<u64, String>,
    hnsw: HnswIndex,
    bm25: Bm25Index,
    watermark: Option<DeltaSyncWatermark>,
}

impl VectorIndex {
    /// Creates an empty vector index after validating configuration.
    pub fn new(config: IndexConfig) -> Result<Self, IndexError> {
        config.validate()?;
        let hnsw = HnswIndex::new(config.metric, config.hnsw);
        Ok(Self {
            format_version: FORMAT_VERSION,
            config,
            next_internal_id: 1,
            docs_by_pk: HashMap::new(),
            pk_by_internal_id: HashMap::new(),
            hnsw,
            bm25: Bm25Index::new(),
            watermark: None,
        })
    }

    /// Returns the index configuration.
    pub fn config(&self) -> &IndexConfig {
        &self.config
    }

    /// Returns the number of live indexed documents.
    pub fn len(&self) -> usize {
        self.docs_by_pk.len()
    }

    /// Returns true if the index contains no documents.
    pub fn is_empty(&self) -> bool {
        self.docs_by_pk.is_empty()
    }

    /// Returns the last Delta-Sync watermark, if any.
    pub fn watermark(&self) -> Option<&DeltaSyncWatermark> {
        self.watermark.as_ref()
    }

    /// Sets the Delta-Sync watermark after a successful sync.
    pub fn set_watermark(&mut self, watermark: DeltaSyncWatermark) {
        self.watermark = Some(watermark);
    }

    /// Inserts or replaces a batch of JSON row objects.
    ///
    /// Each row must contain `config.primary_key` and a numeric array in `config.vector_column`.
    pub fn upsert_rows(
        &mut self,
        rows: Vec<Map<String, Value>>,
    ) -> Result<UpsertResult, IndexError> {
        let mut result = UpsertResult::default();
        for mut row in rows {
            let pk = match row.get(&self.config.primary_key) {
                Some(Value::String(s)) if !s.is_empty() => s.clone(),
                Some(Value::Number(n)) => n.to_string(),
                Some(Value::Bool(b)) => b.to_string(),
                _ => {
                    result.failed_primary_keys.push(String::new());
                    continue;
                }
            };

            let vec = match extract_vector(row.get(&self.config.vector_column)) {
                Ok(v) => v,
                Err(_) => {
                    result.failed_primary_keys.push(pk);
                    continue;
                }
            };
            if validate_vector(&vec, Some(self.config.dimension)).is_err() {
                result.failed_primary_keys.push(pk);
                continue;
            }

            // Ensure primary key column is stored canonically in row.
            row.entry(self.config.primary_key.clone())
                .or_insert_with(|| Value::String(pk.clone()));

            // Tombstone old internal ID if replacing an existing document.
            if let Some(prev) = self.docs_by_pk.remove(&pk) {
                self.pk_by_internal_id.remove(&prev.internal_id);
                self.hnsw.mark_deleted(prev.internal_id);
                self.bm25.remove(prev.internal_id);
            }

            let internal_id = self.next_internal_id;
            self.next_internal_id = self.next_internal_id.saturating_add(1);

            if let Some(text_col) = &self.config.text_column {
                if let Some(Value::String(text)) = row.get(text_col) {
                    self.bm25.insert(internal_id, text);
                }
            }
            self.hnsw.insert(internal_id, vec.clone());
            self.pk_by_internal_id.insert(internal_id, pk.clone());
            self.docs_by_pk.insert(
                pk.clone(),
                StoredDocument {
                    internal_id,
                    primary_key: pk,
                    vector: vec,
                    row,
                },
            );
            result.success_row_count += 1;
        }
        Ok(result)
    }

    /// Replaces the entire index contents atomically (used during full Delta-Sync refreshes).
    pub fn replace_all(
        &mut self,
        rows: Vec<Map<String, Value>>,
        watermark: DeltaSyncWatermark,
    ) -> Result<UpsertResult, IndexError> {
        let mut fresh = Self::new(self.config.clone())?;
        let res = fresh.upsert_rows(rows)?;
        fresh.set_watermark(watermark);
        *self = fresh;
        Ok(res)
    }

    /// Deletes documents by primary key.
    pub fn delete_keys(&mut self, keys: &[String]) -> DeleteResult {
        let mut result = DeleteResult::default();
        for key in keys {
            if let Some(prev) = self.docs_by_pk.remove(key) {
                self.pk_by_internal_id.remove(&prev.internal_id);
                self.hnsw.mark_deleted(prev.internal_id);
                self.bm25.remove(prev.internal_id);
                result.success_row_count += 1;
            } else {
                result.failed_primary_keys.push(key.clone());
            }
        }
        result
    }

    /// Executes an `ANN`, `HYBRID`, or sparse-vector similarity query with optional filters,
    /// score threshold, and cross-column reranking.
    pub fn search(&self, req: &SearchRequest) -> Result<SearchResponse, IndexError> {
        let started = Instant::now();
        let has_dense = !req.query_vector.is_empty();
        if has_dense {
            validate_vector(&req.query_vector, Some(self.config.dimension))?;
        } else if req.query_vector_sparse.is_none() {
            return Err(IndexError::InvalidVector(
                "query requires non-empty query_vector or query_vector_sparse".into(),
            ));
        }

        let filter =
            FilterExpr::parse_combined(req.filters_json.as_deref(), req.filter_string.as_deref())?;

        let num_results = req.num_results.clamp(1, 1000);
        let has_rerank = req
            .columns_to_rerank
            .as_ref()
            .is_some_and(|cols| !cols.is_empty())
            && req
                .query_text
                .as_deref()
                .is_some_and(|t| !t.trim().is_empty());
        let candidate_k = match (
            req.query_type,
            has_rerank || req.query_vector_sparse.is_some(),
        ) {
            (QueryType::Ann, false) => num_results,
            _ => (num_results * 3).max(20),
        };

        let ann_start = Instant::now();
        let predicate = |internal_id: u64| -> bool {
            let Some(pk) = self.pk_by_internal_id.get(&internal_id) else {
                return false;
            };
            let Some(doc) = self.docs_by_pk.get(pk) else {
                return false;
            };
            filter.as_ref().is_none_or(|f| f.matches(&doc.row))
        };

        let vec_hits = if has_dense {
            match self.config.engine {
                SearchEngine::Hnsw => self.hnsw.search(&req.query_vector, candidate_k, predicate),
                SearchEngine::Exact => {
                    self.exact_search(&req.query_vector, candidate_k, filter.as_ref())
                }
            }
        } else {
            Vec::new()
        };
        let ann_time_ms = ann_start.elapsed().as_secs_f64() * 1000.0;

        let sparse_hits = match &req.query_vector_sparse {
            Some(q_sparse) => self.sparse_search(q_sparse, candidate_k, filter.as_ref()),
            None => Vec::new(),
        };

        let (mut ranked, hybrid_time_ms) = match (req.query_type, !sparse_hits.is_empty()) {
            (QueryType::Ann, false) => (vec_hits, 0.0),
            (QueryType::Ann, true) => {
                let h_start = Instant::now();
                let fused = if vec_hits.is_empty() {
                    sparse_hits
                } else {
                    rrf_fuse(&vec_hits, &sparse_hits, DEFAULT_RRF_K, candidate_k)
                };
                (fused, h_start.elapsed().as_secs_f64() * 1000.0)
            }
            (QueryType::Hybrid, _) => {
                let h_start = Instant::now();
                let lex_hits = match req.query_text.as_deref().filter(|s| !s.trim().is_empty()) {
                    Some(q) => self.bm25.search(q, candidate_k, predicate),
                    None => Vec::new(),
                };
                let mut fused = if lex_hits.is_empty() {
                    vec_hits
                } else if vec_hits.is_empty() {
                    lex_hits
                } else {
                    rrf_fuse(&vec_hits, &lex_hits, DEFAULT_RRF_K, candidate_k)
                };
                if !sparse_hits.is_empty() {
                    fused = if fused.is_empty() {
                        sparse_hits
                    } else {
                        rrf_fuse(&fused, &sparse_hits, DEFAULT_RRF_K, candidate_k)
                    };
                }
                (fused, h_start.elapsed().as_secs_f64() * 1000.0)
            }
        };

        let rerank_time_ms = if has_rerank {
            let r_start = Instant::now();
            if let (Some(cols), Some(qt)) = (&req.columns_to_rerank, req.query_text.as_deref()) {
                let cands: Vec<(u64, &Map<String, Value>, f32)> = ranked
                    .iter()
                    .filter_map(|&(id, score)| {
                        let pk = self.pk_by_internal_id.get(&id)?;
                        let doc = self.docs_by_pk.get(pk)?;
                        Some((id, &doc.row, score))
                    })
                    .collect();
                ranked = rerank_candidates(qt, cols, &cands, num_results);
            }
            r_start.elapsed().as_secs_f64() * 1000.0
        } else {
            ranked.truncate(num_results);
            0.0
        };

        let mut columns = if req.columns.is_empty() {
            let mut defaults = vec![self.config.primary_key.clone()];
            if let Some(text_col) = &self.config.text_column {
                if text_col != &self.config.primary_key {
                    defaults.push(text_col.clone());
                }
            }
            defaults
        } else {
            req.columns.clone()
        };
        if !columns.iter().any(|c| c == "score") {
            columns.push("score".to_string());
        }

        let mut hits = Vec::new();
        for (internal_id, score) in ranked {
            if let Some(thresh) = req.score_threshold {
                if score < thresh {
                    continue;
                }
            }
            let Some(pk) = self.pk_by_internal_id.get(&internal_id) else {
                continue;
            };
            let Some(doc) = self.docs_by_pk.get(pk) else {
                continue;
            };
            let values = columns
                .iter()
                .map(|col| {
                    if col == "score" {
                        serde_json::Number::from_f64(f64::from(score))
                            .map(Value::Number)
                            .unwrap_or(Value::Null)
                    } else {
                        doc.row.get(col).cloned().unwrap_or(Value::Null)
                    }
                })
                .collect();
            hits.push(SearchHit {
                primary_key: pk.clone(),
                values,
                score,
            });
            if hits.len() >= num_results {
                break;
            }
        }

        Ok(SearchResponse {
            columns,
            hits,
            response_time_ms: started.elapsed().as_secs_f64() * 1000.0,
            ann_time_ms,
            hybrid_time_ms,
            rerank_time_ms,
        })
    }

    /// Atomically saves the index snapshot to disk via write-sync-rename.
    pub fn save_to_path(&self, path: &Path) -> Result<(), IndexError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let encoded = serde_json::to_vec(self)?;
        let tmp_name = format!(
            ".{}.tmp.{}",
            path.file_name().and_then(|n| n.to_str()).unwrap_or("index"),
            std::process::id()
        );
        let tmp_path = path.with_file_name(tmp_name);
        {
            use std::io::Write;
            let mut file = fs::File::create(&tmp_path)?;
            file.write_all(&encoded)?;
            file.sync_all()?;
        }
        fs::rename(&tmp_path, path)?;
        Ok(())
    }

    /// Loads an index snapshot from disk and validates its format version.
    pub fn load_from_path(path: &Path) -> Result<Self, IndexError> {
        let bytes = fs::read(path)?;
        let index: Self = serde_json::from_slice(&bytes)?;
        if index.format_version != FORMAT_VERSION {
            return Err(IndexError::InvalidConfig(format!(
                "unsupported index snapshot version {} (expected {FORMAT_VERSION})",
                index.format_version
            )));
        }
        index.config.validate()?;
        Ok(index)
    }

    fn exact_search(
        &self,
        query: &[f32],
        limit: usize,
        filter: Option<&FilterExpr>,
    ) -> Vec<(u64, f32)> {
        let mut hits: Vec<(u64, f32)> = self
            .docs_by_pk
            .values()
            .filter(|doc| filter.is_none_or(|f| f.matches(&doc.row)))
            .map(|doc| {
                (
                    doc.internal_id,
                    similarity_score(self.config.metric, query, &doc.vector),
                )
            })
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        hits.truncate(limit);
        hits
    }

    fn sparse_search(
        &self,
        query_sparse: &SparseVector,
        limit: usize,
        filter: Option<&FilterExpr>,
    ) -> Vec<(u64, f32)> {
        let mut hits: Vec<(u64, f32)> = self
            .docs_by_pk
            .values()
            .filter(|doc| filter.is_none_or(|f| f.matches(&doc.row)))
            .filter_map(|doc| {
                let doc_sparse = doc
                    .row
                    .get("sparse_vector")
                    .and_then(SparseVector::from_json)
                    .or_else(|| {
                        self.config
                            .text_column
                            .as_ref()
                            .and_then(|tc| doc.row.get(tc))
                            .and_then(Value::as_str)
                            .map(SparseVector::from_text)
                    })?;
                let score = query_sparse.dot(&doc_sparse);
                (score > 0.0).then_some((doc.internal_id, score))
            })
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        hits.truncate(limit);
        hits
    }
}

fn extract_vector(val: Option<&Value>) -> Result<Vec<f32>, IndexError> {
    let arr = val
        .and_then(Value::as_array)
        .ok_or_else(|| IndexError::InvalidVector("missing vector array column".into()))?;
    let mut out = Vec::with_capacity(arr.len());
    for elem in arr {
        let f = elem
            .as_f64()
            .ok_or_else(|| IndexError::InvalidVector("vector element must be numeric".into()))?;
        out.push(f as f32);
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use serde_json::json;

    use super::*;

    fn row(id: &str, text: &str, category: &str, vec: Vec<f32>) -> Map<String, Value> {
        json!({
            "id": id,
            "text": text,
            "category": category,
            "embedding": vec
        })
        .as_object()
        .unwrap()
        .clone()
    }

    #[test]
    fn upsert_query_hybrid_filter_delete_and_persist() {
        let cfg = IndexConfig {
            name: "main.rag.docs_idx".into(),
            primary_key: "id".into(),
            vector_column: "embedding".into(),
            text_column: Some("text".into()),
            dimension: 3,
            metric: DistanceMetric::Cosine,
            engine: SearchEngine::Hnsw,
            hnsw: HnswConfig::default(),
        };
        let mut idx = VectorIndex::new(cfg).unwrap();
        let up = idx
            .upsert_rows(vec![
                row("1", "delta lake acid sync", "storage", vec![1.0, 0.0, 0.0]),
                row("2", "vector search hnsw", "search", vec![0.9, 0.1, 0.0]),
                row("3", "oauth rbac security", "auth", vec![0.0, 1.0, 0.0]),
            ])
            .unwrap();
        assert_eq!(up.success_row_count, 3);
        assert!(up.failed_primary_keys.is_empty());

        let ann = idx
            .search(&SearchRequest {
                query_vector: vec![1.0, 0.0, 0.0],
                query_text: None,
                query_type: QueryType::Ann,
                num_results: 2,
                columns: vec!["id".into(), "category".into()],
                filters_json: None,
                filter_string: Some("category != 'storage'".into()),
                score_threshold: None,
                query_vector_sparse: None,
                columns_to_rerank: None,
            })
            .unwrap();
        assert_eq!(ann.hits[0].primary_key, "2");
        assert_eq!(ann.columns, vec!["id", "category", "score"]);

        let hyb = idx
            .search(&SearchRequest {
                query_vector: vec![0.9, 0.1, 0.0],
                query_text: Some("delta acid".into()),
                query_type: QueryType::Hybrid,
                num_results: 2,
                columns: vec!["id".into(), "text".into()],
                filters_json: None,
                filter_string: None,
                score_threshold: None,
                query_vector_sparse: None,
                columns_to_rerank: None,
            })
            .unwrap();
        assert_eq!(hyb.hits.len(), 2);

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("docs_idx.json");
        idx.save_to_path(&path).unwrap();
        let reloaded = VectorIndex::load_from_path(&path).unwrap();
        assert_eq!(reloaded.len(), 3);

        let del = idx.delete_keys(&["1".into(), "missing".into()]);
        assert_eq!(del.success_row_count, 1);
        assert_eq!(del.failed_primary_keys, vec!["missing"]);
        assert_eq!(idx.len(), 2);
    }

    #[test]
    fn sparse_vector_and_reranker_promote_matching_candidates() {
        let cfg = IndexConfig {
            name: "main.rag.rerank_idx".into(),
            primary_key: "id".into(),
            vector_column: "embedding".into(),
            text_column: Some("text".into()),
            dimension: 2,
            metric: DistanceMetric::Cosine,
            engine: SearchEngine::Exact,
            hnsw: HnswConfig::default(),
        };
        let mut idx = VectorIndex::new(cfg).unwrap();
        idx.upsert_rows(vec![
            json!({
                "id": "r1",
                "title": "general overview",
                "text": "generic cloud guide",
                "embedding": [1.0, 0.0],
                "sparse_vector": {"indices": [1, 2], "values": [0.1, 0.1]}
            })
            .as_object()
            .unwrap()
            .clone(),
            json!({
                "id": "r2",
                "title": "delta cdf sync",
                "text": "guide about delta cdf sync watermarks",
                "embedding": [0.8, 0.6],
                "sparse_vector": {"indices": [1, 2], "values": [1.0, 0.8]}
            })
            .as_object()
            .unwrap()
            .clone(),
        ])
        .unwrap();

        let reranked = idx
            .search(&SearchRequest {
                query_vector: vec![1.0, 0.0],
                query_text: Some("delta cdf sync".into()),
                query_type: QueryType::Ann,
                num_results: 2,
                columns: vec!["id".into(), "title".into()],
                filters_json: None,
                filter_string: None,
                score_threshold: None,
                query_vector_sparse: None,
                columns_to_rerank: Some(vec!["title".into(), "text".into()]),
            })
            .unwrap();
        assert_eq!(reranked.hits[0].primary_key, "r2");

        let sparse_only = idx
            .search(&SearchRequest {
                query_vector: vec![],
                query_text: None,
                query_type: QueryType::Ann,
                num_results: 1,
                columns: vec!["id".into()],
                filters_json: None,
                filter_string: None,
                score_threshold: None,
                query_vector_sparse: Some(SparseVector {
                    indices: vec![1, 2],
                    values: vec![1.0, 1.0],
                }),
                columns_to_rerank: None,
            })
            .unwrap();
        assert_eq!(sparse_only.hits[0].primary_key, "r2");
    }
}
