//! TOML configuration types and sample generator for `vectorhoused`.

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use vectorhouse_gateway::GatewayConfig;
use vectorhouse_index::{DistanceMetric, SearchEngine};

use crate::error::ApiError;
use crate::rbac::{Privilege, SecurableGrant};
use crate::tls::TlsConfig;

/// Authentication enforcement mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    /// Require valid local OAuth JWT or configured static local bearer token and enforce UC RBAC.
    #[default]
    Enforced,
    /// Allow unauthenticated requests as a local admin principal (explicit opt-in only).
    DevOpen,
}

/// Configured synthetic local OAuth 2.0 principal and its Unity Catalog grants.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrincipalConfig {
    /// OAuth `client_id` accepted by `POST /oidc/v1/token`.
    pub client_id: String,
    /// Environment variable holding the local `client_secret` (preferred).
    #[serde(default)]
    pub client_secret_env: Option<String>,
    /// Optional inline local dev credential for offline tests only (never use real secrets).
    #[serde(default)]
    pub client_secret: Option<String>,
    /// Optional static local bearer token for simple offline smoke tests (never use real secrets).
    #[serde(default)]
    pub static_bearer_token: Option<String>,
    /// Principal subject recorded in JWTs and audit logs.
    pub subject: String,
    /// Optional role labels.
    #[serde(default)]
    pub roles: Vec<String>,
    /// Unity Catalog privilege grants evaluated before touching index state.
    #[serde(default)]
    pub grants: Vec<SecurableGrant>,
}

/// Authentication and RBAC settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Enforcement mode (`enforced` by default).
    #[serde(default)]
    pub mode: AuthMode,
    /// OAuth token lifetime in seconds.
    #[serde(default = "default_token_ttl")]
    pub token_ttl_secs: u64,
    /// Optional environment variable holding the HS256 signing key.
    /// If absent, a fresh CSPRNG key is generated on startup.
    #[serde(default)]
    pub signing_key_env: Option<String>,
    /// Synthetic local principals.
    #[serde(default = "default_principals")]
    pub principals: Vec<PrincipalConfig>,
}

fn default_token_ttl() -> u64 {
    3600
}

/// Default local synthetic principals (`local-admin` and read-only `local-reader`).
pub fn default_principals() -> Vec<PrincipalConfig> {
    vec![
        PrincipalConfig {
            client_id: "local-admin".to_string(),
            client_secret_env: Some("VECTORHOUSE_ADMIN_SECRET".to_string()),
            client_secret: Some("local-dev-admin".to_string()),
            static_bearer_token: None,
            subject: "local-admin".to_string(),
            roles: vec!["admin".to_string()],
            grants: vec![SecurableGrant {
                securable_type: "*".to_string(),
                securable_name: "*".to_string(),
                privileges: vec![Privilege::AllPrivileges],
            }],
        },
        PrincipalConfig {
            client_id: "local-reader".to_string(),
            client_secret_env: Some("VECTORHOUSE_READER_SECRET".to_string()),
            client_secret: Some("local-dev-reader".to_string()),
            static_bearer_token: None,
            subject: "local-reader".to_string(),
            roles: vec!["reader".to_string()],
            grants: vec![
                SecurableGrant {
                    securable_type: "vector_search_index".to_string(),
                    securable_name: "*".to_string(),
                    privileges: vec![Privilege::Select],
                },
                SecurableGrant {
                    securable_type: "vector_search_endpoint".to_string(),
                    securable_name: "*".to_string(),
                    privileges: vec![Privilege::UseEndpoint],
                },
                SecurableGrant {
                    securable_type: "serving_endpoint".to_string(),
                    securable_name: "*".to_string(),
                    privileges: vec![Privilege::UseEndpoint],
                },
            ],
        },
    ]
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            mode: AuthMode::Enforced,
            token_ttl_secs: default_token_ttl(),
            signing_key_env: None,
            principals: default_principals(),
        }
    }
}

/// Top-level daemon configuration loaded from `vectorhouse.toml`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VectorhouseConfig {
    /// TCP bind address (default `127.0.0.1:8084`).
    #[serde(default = "default_bind")]
    pub bind: String,
    /// Persistent local state directory.
    #[serde(default = "default_data_dir")]
    pub data_dir: PathBuf,
    /// Default ANN search engine (`hnsw` or `exact`).
    #[serde(default)]
    pub default_engine: SearchEngine,
    /// Default similarity metric (`cosine`, `dot_product`, or `l2`).
    #[serde(default)]
    pub default_metric: DistanceMetric,
    /// Default embedding dimension when neither spec nor model endpoint specifies one.
    #[serde(default = "default_embedding_dim")]
    pub default_embedding_dim: usize,
    /// Maximum HTTP request body size in bytes.
    #[serde(default = "default_max_request_bytes")]
    pub max_request_bytes: usize,
    /// Bounded audit channel queue size.
    #[serde(default = "default_audit_queue_size")]
    pub audit_queue_size: usize,
    /// Authentication & UC RBAC configuration.
    #[serde(default)]
    pub auth: AuthConfig,
    /// Mosaic AI Gateway configuration.
    #[serde(default)]
    pub gateway: GatewayConfig,
    /// Optional mapping from Unity Catalog table name (`catalog.schema.table`) to Delta table URI/path.
    #[serde(default)]
    pub delta_tables: HashMap<String, String>,
    /// Optional `object_store` storage options passed to `delta-rs` when syncing remote Delta tables.
    #[serde(default)]
    pub delta_storage_options: HashMap<String, String>,
    /// Native TLS / mTLS listener configuration.
    #[serde(default)]
    pub tls: TlsConfig,
}

fn default_bind() -> String {
    "127.0.0.1:8084".to_string()
}
fn default_data_dir() -> PathBuf {
    PathBuf::from(".vectorhouse-data")
}
fn default_embedding_dim() -> usize {
    128
}
fn default_max_request_bytes() -> usize {
    16 * 1024 * 1024
}
fn default_audit_queue_size() -> usize {
    1024
}

impl Default for VectorhouseConfig {
    fn default() -> Self {
        Self {
            bind: default_bind(),
            data_dir: default_data_dir(),
            default_engine: SearchEngine::Hnsw,
            default_metric: DistanceMetric::Cosine,
            default_embedding_dim: default_embedding_dim(),
            max_request_bytes: default_max_request_bytes(),
            audit_queue_size: default_audit_queue_size(),
            auth: AuthConfig::default(),
            gateway: GatewayConfig::default(),
            delta_tables: HashMap::new(),
            delta_storage_options: HashMap::new(),
            tls: TlsConfig::default(),
        }
    }
}

impl VectorhouseConfig {
    /// Loads configuration from a TOML file path.
    pub fn load(path: &Path) -> Result<Self, ApiError> {
        let raw = fs::read_to_string(path).map_err(|e| {
            ApiError::Internal(format!("failed reading config `{}`: {e}", path.display()))
        })?;
        toml::from_str(&raw).map_err(|e| {
            ApiError::InvalidParameter(format!("invalid config `{}`: {e}", path.display()))
        })
    }

    /// Generates a well-commented default `vectorhouse.toml` template with zero real secrets.
    pub fn sample_toml() -> String {
        r#"# vectorhouse-local (vectorhoused) configuration
# Synthetic local credentials only — never place real Databricks tokens here.

bind = "127.0.0.1:8084"
data_dir = ".vectorhouse-data"
default_engine = "hnsw"
default_metric = "cosine"
default_embedding_dim = 128
max_request_bytes = 16777216
audit_queue_size = 1024

[auth]
mode = "enforced"
token_ttl_secs = 3600

[[auth.principals]]
client_id = "local-admin"
client_secret_env = "VECTORHOUSE_ADMIN_SECRET"
client_secret = "local-dev-admin"
subject = "local-admin"
roles = ["admin"]
[[auth.principals.grants]]
securable_type = "*"
securable_name = "*"
privileges = ["ALL_PRIVILEGES"]

[[auth.principals]]
client_id = "local-reader"
client_secret_env = "VECTORHOUSE_READER_SECRET"
client_secret = "local-dev-reader"
subject = "local-reader"
roles = ["reader"]
[[auth.principals.grants]]
securable_type = "vector_search_index"
securable_name = "*"
privileges = ["SELECT"]
[[auth.principals.grants]]
securable_type = "vector_search_endpoint"
securable_name = "*"
privileges = ["USE_ENDPOINT"]
[[auth.principals.grants]]
securable_type = "serving_endpoint"
securable_name = "*"
privileges = ["USE_ENDPOINT"]

[gateway]
# Uncomment to opt into local Ollama pass-through:
# ollama_url = "http://127.0.0.1:11434"
rate_limit_rps = 0
rate_limit_burst = 64
audit_capacity = 512

[[gateway.endpoints]]
name = "vectorhouse-embed-128"
task = "llm/v1/embeddings"
embedding_dimension = 128

[[gateway.endpoints]]
name = "databricks-bge-large-en"
task = "llm/v1/embeddings"
embedding_dimension = 1024

[[gateway.endpoints]]
name = "vectorhouse-chat-mock"
task = "llm/v1/chat"
embedding_dimension = 128

[delta_tables]
# Map Unity Catalog table names to local Delta table directories or object-store URIs:
# "main.rag.documents" = "./data/documents_delta"
"#
        .to_string()
    }
}
