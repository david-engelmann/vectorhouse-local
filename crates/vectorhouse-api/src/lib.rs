//! Wire-compatible local Databricks Vector Search and Mosaic AI Gateway REST API.

pub mod auth;
pub mod config;
pub mod error;
pub mod metrics;
pub mod rbac;
pub mod routes;
pub mod state;
pub mod testkit;

pub use auth::{AuthService, TokenRequestForm, TokenResponse};
pub use config::{AuthConfig, AuthMode, PrincipalConfig, VectorhouseConfig};
pub use error::{ApiError, DatabricksErrorBody};
pub use metrics::MetricsRegistry;
pub use rbac::{Principal, Privilege, SecurableGrant};
pub use routes::build_router;
pub use state::{
    AppState, CreateIndexRequest, DeltaSyncIndexSpec, DirectAccessIndexSpec, EmbeddingSourceColumn,
    EmbeddingVectorColumn, EndpointStatus, QueryIndexRequest, VectorIndexStatus,
    VectorSearchEndpoint, VectorSearchIndexInfo,
};
pub use testkit::{VectorhouseTestServer, VectorhouseTestServerBuilder};
