//! Pure Rust ANN vector index, metadata filter engine, hybrid BM25+RRF scorer, and Delta-Sync reader.

pub mod bm25;
pub mod delta_sync;
pub mod error;
pub mod filter;
pub mod hnsw;
pub mod metric;
pub mod store;

pub use bm25::{rerank_candidates, rrf_fuse, Bm25Index, SparseVector};
pub use delta_sync::{
    peek_delta_version, read_delta_incremental, read_delta_table, resolve_table_url,
    DeltaIncrementalRead, DeltaSyncWatermark, DeltaTableRead,
};
pub use error::IndexError;
pub use filter::{ComparisonOp, FilterExpr, FilterValue};
pub use hnsw::{HnswConfig, HnswIndex};
pub use metric::{distance, normalize_l2, similarity_score, validate_vector, DistanceMetric};
pub use store::{
    DeleteResult, IndexConfig, QueryType, SearchEngine, SearchHit, SearchRequest, SearchResponse,
    UpsertResult, VectorIndex,
};
