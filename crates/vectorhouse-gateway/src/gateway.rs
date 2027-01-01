//! Mosaic AI Gateway serving-endpoints registry and invocation router.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Instant;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::audit::{AuditEntry, AuditLog};
use crate::chat::{mock_chat_completion, ChatRequest, UsageStats};
use crate::embeddings::{embed_text, estimate_tokens};
use crate::error::GatewayError;
use crate::ollama::OllamaClient;
use crate::rate_limit::RateLimiter;

/// Serving task exposed by a local Mosaic AI Gateway endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum EndpointTask {
    /// Embeddings endpoint (`llm/v1/embeddings`).
    #[serde(rename = "llm/v1/embeddings")]
    Embeddings,
    /// Chat completions endpoint (`llm/v1/chat`).
    #[serde(rename = "llm/v1/chat")]
    Chat,
}

/// Configuration for a single local serving endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServingEndpointSpec {
    /// Endpoint name (matches `/serving-endpoints/{name}/invocations`).
    pub name: String,
    /// Task type (`llm/v1/embeddings` or `llm/v1/chat`).
    pub task: EndpointTask,
    /// Output embedding dimension (used for embeddings endpoints).
    #[serde(default = "default_dim")]
    pub embedding_dimension: usize,
    /// Optional Ollama model name when `ollama_url` is configured.
    #[serde(default)]
    pub ollama_model: Option<String>,
}

fn default_dim() -> usize {
    128
}

/// Model capability flags reported on a serving endpoint.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServingEndpointCapabilities {
    /// Whether Anthropic-style reasoning parameters are supported.
    pub anthropic_reasoning: bool,
    /// Whether audio input translation is supported.
    pub audio_input_translation: bool,
    /// Whether function/tool calling is supported.
    pub function_calling: bool,
    /// Whether image inputs are supported.
    pub image_input: bool,
    /// Whether image outputs are supported.
    pub image_output: bool,
    /// Whether long-context windows are supported.
    pub long_context: bool,
    /// Whether OpenAI-style reasoning parameters are supported.
    pub openai_reasoning: bool,
    /// Whether priority processing is supported.
    pub priority_processing: bool,
    /// Whether video input translation is supported.
    pub video_input_translation: bool,
}

/// Foundation model metadata embedded inside a served entity definition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServedFoundationModel {
    /// Whether AI Gateway v2 is supported.
    pub ai_gateway_v2_supported: bool,
    /// Supported API route types.
    pub api_types: Vec<String>,
    /// Human-readable model description.
    pub description: String,
    /// Display name for the foundation model.
    pub display_name: String,
    /// Documentation URL.
    pub docs: String,
    /// Input token pricing string.
    pub input_price: String,
    /// Whether the model is deprecated.
    pub is_deprecated: bool,
    /// Model family class identifier.
    pub model_class: String,
    /// Fully qualified Unity Catalog model identifier.
    pub name: String,
    /// Output token pricing string.
    pub price: String,
    /// Pricing unit label.
    pub price_unit: String,
    /// Pricing model label.
    pub pricing_model: String,
}

/// Served entity descriptor matching live Databricks `GET /api/2.0/serving-endpoints`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServedEntityInfo {
    /// Fully qualified entity name.
    pub entity_name: String,
    /// Foundation model metadata.
    pub foundation_model: ServedFoundationModel,
    /// Served entity name.
    pub name: String,
    /// Served entity type (e.g. `"FOUNDATION_MODEL"`).
    #[serde(rename = "type")]
    pub entity_type: String,
}

/// Serving endpoint config block containing served entities.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServingEndpointConfig {
    /// Served entities attached to this endpoint.
    pub served_entities: Vec<ServedEntityInfo>,
}

/// Public endpoint metadata returned by `GET /serving-endpoints`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServingEndpointInfo {
    /// Model capability flags.
    pub capabilities: ServingEndpointCapabilities,
    /// Endpoint configuration including served entities.
    pub config: ServingEndpointConfig,
    /// Serving endpoint name.
    pub name: String,
    /// Task type string.
    pub task: EndpointTask,
    /// Endpoint type (`FOUNDATION_MODEL_API`).
    pub endpoint_type: String,
    /// Creation timestamp (ms since UNIX epoch).
    pub creation_timestamp: i64,
    /// Last updated timestamp (ms since UNIX epoch).
    pub last_updated_timestamp: i64,
    /// Caller permission level (`"CAN_MANAGE"`).
    pub permission_level: String,
    /// Ready state structure matching Databricks Serving Endpoints API.
    pub state: ServingEndpointState,
    /// Output dimension for embedding endpoints.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub embedding_dimension: Option<usize>,
}

/// Endpoint readiness state object.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ServingEndpointState {
    /// Readiness string (`"READY"`).
    pub ready: String,
    /// Config update state (`"NOT_UPDATING"`).
    pub config_update: String,
}

/// Gateway configuration block.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GatewayConfig {
    /// Optional Ollama HTTP base URL (e.g. `http://127.0.0.1:11434`). Disabled when `None`.
    #[serde(default)]
    pub ollama_url: Option<String>,
    /// Per-endpoint steady rate limit in requests per second (`0` disables rate limiting).
    #[serde(default = "default_rps")]
    pub rate_limit_rps: u32,
    /// Per-endpoint burst capacity.
    #[serde(default = "default_burst")]
    pub rate_limit_burst: u32,
    /// Maximum scrubbed audit entries retained in memory.
    #[serde(default = "default_audit_capacity")]
    pub audit_capacity: usize,
    /// Optional JSONL audit output file path.
    #[serde(default)]
    pub audit_log_path: Option<PathBuf>,
    /// Configured serving endpoints.
    #[serde(default = "default_endpoints")]
    pub endpoints: Vec<ServingEndpointSpec>,
}

fn default_rps() -> u32 {
    0
}
fn default_burst() -> u32 {
    64
}
fn default_audit_capacity() -> usize {
    512
}

/// Default local serving endpoints mirroring common Databricks foundation model endpoints.
pub fn default_endpoints() -> Vec<ServingEndpointSpec> {
    vec![
        ServingEndpointSpec {
            name: "vectorhouse-embed-128".to_string(),
            task: EndpointTask::Embeddings,
            embedding_dimension: 128,
            ollama_model: None,
        },
        ServingEndpointSpec {
            name: "databricks-bge-large-en".to_string(),
            task: EndpointTask::Embeddings,
            embedding_dimension: 1024,
            ollama_model: None,
        },
        ServingEndpointSpec {
            name: "databricks-gte-large-en".to_string(),
            task: EndpointTask::Embeddings,
            embedding_dimension: 1024,
            ollama_model: None,
        },
        ServingEndpointSpec {
            name: "vectorhouse-chat-mock".to_string(),
            task: EndpointTask::Chat,
            embedding_dimension: 128,
            ollama_model: None,
        },
        ServingEndpointSpec {
            name: "databricks-meta-llama-3-3-70b-instruct".to_string(),
            task: EndpointTask::Chat,
            embedding_dimension: 128,
            ollama_model: None,
        },
    ]
}

impl Default for GatewayConfig {
    fn default() -> Self {
        Self {
            ollama_url: None,
            rate_limit_rps: default_rps(),
            rate_limit_burst: default_burst(),
            audit_capacity: default_audit_capacity(),
            audit_log_path: None,
            endpoints: default_endpoints(),
        }
    }
}

/// Local Mosaic AI Gateway handling embeddings, chat completions, optional Ollama pass-through,
/// per-endpoint rate limiting, and scrubbed payload auditing.
pub struct ServingGateway {
    endpoints: BTreeMap<String, ServingEndpointSpec>,
    ollama: Option<OllamaClient>,
    limiter: RateLimiter,
    audit: AuditLog,
    created_ms: i64,
}

impl ServingGateway {
    /// Initializes a gateway from `config`.
    pub fn new(config: GatewayConfig) -> Result<Self, GatewayError> {
        let ollama = match config.ollama_url.filter(|u| !u.trim().is_empty()) {
            Some(url) => Some(OllamaClient::new(url)?),
            None => None,
        };
        let mut endpoints = BTreeMap::new();
        for spec in config.endpoints {
            endpoints.insert(spec.name.clone(), spec);
        }
        Ok(Self {
            endpoints,
            ollama,
            limiter: RateLimiter::new(config.rate_limit_rps, config.rate_limit_burst),
            audit: AuditLog::new(config.audit_capacity, config.audit_log_path)?,
            created_ms: Utc::now().timestamp_millis(),
        })
    }

    /// Lists all configured serving endpoints.
    pub fn list_endpoints(&self) -> Vec<ServingEndpointInfo> {
        self.endpoints
            .values()
            .map(|spec| self.to_info(spec))
            .collect()
    }

    /// Looks up metadata for a single serving endpoint.
    pub fn get_endpoint(&self, name: &str) -> Option<ServingEndpointInfo> {
        self.endpoints.get(name).map(|spec| self.to_info(spec))
    }

    /// Returns the embedding dimension configured for `endpoint_name`, if registered as an embeddings endpoint.
    pub fn embedding_dimension(&self, endpoint_name: &str) -> Option<usize> {
        self.endpoints
            .get(endpoint_name)
            .filter(|s| s.task == EndpointTask::Embeddings)
            .map(|s| s.embedding_dimension)
    }

    /// Generates an embedding vector directly (used by Vector Search auto-embedding on query/upsert/sync).
    pub async fn embed_single(
        &self,
        endpoint_name: &str,
        text: &str,
        dim_override: Option<usize>,
    ) -> Result<Vec<f32>, GatewayError> {
        let spec = self.endpoints.get(endpoint_name);
        let dim = dim_override
            .or_else(|| spec.map(|s| s.embedding_dimension))
            .unwrap_or(128);
        if let (Some(client), Some(model)) =
            (&self.ollama, spec.and_then(|s| s.ollama_model.as_deref()))
        {
            let mut vecs = client.embed(model, &[text.to_string()]).await?;
            if let Some(first) = vecs.pop() {
                return Ok(first);
            }
        }
        Ok(embed_text(text, endpoint_name, dim))
    }

    /// Handles `POST /serving-endpoints/{name}/invocations` with rate limiting and scrubbed audit logging.
    pub async fn invoke(
        &self,
        name: &str,
        principal: &str,
        payload: &Value,
    ) -> Result<Value, GatewayError> {
        let started = Instant::now();
        let spec = self
            .endpoints
            .get(name)
            .ok_or_else(|| GatewayError::EndpointNotFound(name.to_string()))?;

        if let Err(retry_after_secs) = self.limiter.check(name).await {
            let err_body =
                json!({"error_code": "REQUEST_LIMIT_EXCEEDED", "message": "rate limit exceeded"});
            self.audit
                .record(
                    name,
                    principal,
                    429,
                    started.elapsed().as_secs_f64() * 1000.0,
                    payload,
                    &err_body,
                )
                .await;
            return Err(GatewayError::RateLimited {
                endpoint: name.to_string(),
                retry_after_secs,
            });
        }

        let response = match spec.task {
            EndpointTask::Embeddings => self.handle_embeddings(spec, payload).await?,
            EndpointTask::Chat => self.handle_chat(spec, payload).await?,
        };

        self.audit
            .record(
                name,
                principal,
                200,
                started.elapsed().as_secs_f64() * 1000.0,
                payload,
                &response,
            )
            .await;

        Ok(response)
    }

    /// Returns a snapshot of recent scrubbed audit records.
    pub async fn audit_snapshot(&self) -> Vec<AuditEntry> {
        self.audit.snapshot().await
    }

    fn to_info(&self, spec: &ServingEndpointSpec) -> ServingEndpointInfo {
        let is_chat = spec.task == EndpointTask::Chat;
        let api_types = if is_chat {
            vec!["mlflow/v1/chat/completions".to_string()]
        } else {
            vec!["mlflow/v1/embeddings".to_string()]
        };
        let entity_name = format!("system.ai.{}", spec.name);
        ServingEndpointInfo {
            capabilities: ServingEndpointCapabilities {
                function_calling: is_chat,
                ..ServingEndpointCapabilities::default()
            },
            config: ServingEndpointConfig {
                served_entities: vec![ServedEntityInfo {
                    entity_name: entity_name.clone(),
                    foundation_model: ServedFoundationModel {
                        ai_gateway_v2_supported: true,
                        api_types,
                        description: format!("Local offline serving endpoint for {}.", spec.name),
                        display_name: spec.name.clone(),
                        docs: "https://david-engelmann.github.io/vectorhouse-local/".to_string(),
                        input_price: "0".to_string(),
                        is_deprecated: false,
                        model_class: "local".to_string(),
                        name: entity_name,
                        price: "0".to_string(),
                        price_unit: "DBUs per 1M tokens".to_string(),
                        pricing_model: "Local-offline".to_string(),
                    },
                    name: spec.name.clone(),
                    entity_type: "FOUNDATION_MODEL".to_string(),
                }],
            },
            name: spec.name.clone(),
            task: spec.task,
            endpoint_type: "FOUNDATION_MODEL_API".to_string(),
            creation_timestamp: self.created_ms,
            last_updated_timestamp: self.created_ms,
            permission_level: "CAN_MANAGE".to_string(),
            state: ServingEndpointState {
                ready: "READY".to_string(),
                config_update: "NOT_UPDATING".to_string(),
            },
            embedding_dimension: (spec.task == EndpointTask::Embeddings)
                .then_some(spec.embedding_dimension),
        }
    }

    async fn handle_embeddings(
        &self,
        spec: &ServingEndpointSpec,
        payload: &Value,
    ) -> Result<Value, GatewayError> {
        let inputs: Vec<String> = match payload.get("input") {
            Some(Value::String(s)) => vec![s.clone()],
            Some(Value::Array(arr)) => arr
                .iter()
                .map(|v| {
                    v.as_str().map(ToString::to_string).ok_or_else(|| {
                        GatewayError::InvalidPayload("`input` elements must be strings".into())
                    })
                })
                .collect::<Result<Vec<_>, _>>()?,
            _ => {
                return Err(GatewayError::InvalidPayload(
                    "embeddings request requires string or string-array `input` field".into(),
                ));
            }
        };
        if inputs.is_empty() {
            return Err(GatewayError::InvalidPayload(
                "`input` cannot be empty".into(),
            ));
        }

        let dim = payload
            .get("dimensions")
            .and_then(Value::as_u64)
            .map(|d| d as usize)
            .unwrap_or(spec.embedding_dimension)
            .clamp(1, 8192);

        let vectors =
            if let (Some(client), Some(model)) = (&self.ollama, spec.ollama_model.as_deref()) {
                client.embed(model, &inputs).await?
            } else {
                inputs
                    .iter()
                    .map(|text| embed_text(text, &spec.name, dim))
                    .collect()
            };

        let prompt_tokens: usize = inputs.iter().map(|s| estimate_tokens(s)).sum();
        let data: Vec<Value> = vectors
            .into_iter()
            .enumerate()
            .map(|(index, embedding)| {
                json!({
                    "object": "embedding",
                    "index": index,
                    "embedding": embedding,
                })
            })
            .collect();

        Ok(json!({
            "object": "list",
            "data": data,
            "model": spec.name,
            "usage": UsageStats {
                prompt_tokens,
                completion_tokens: None,
                total_tokens: prompt_tokens,
            }
        }))
    }

    async fn handle_chat(
        &self,
        spec: &ServingEndpointSpec,
        payload: &Value,
    ) -> Result<Value, GatewayError> {
        let req: ChatRequest = serde_json::from_value(payload.clone()).map_err(|e| {
            GatewayError::InvalidPayload(format!("invalid chat completions payload: {e}"))
        })?;
        if req.messages.is_empty() {
            return Err(GatewayError::InvalidPayload(
                "`messages` cannot be empty".into(),
            ));
        }
        let resp = if let (Some(client), Some(model)) = (&self.ollama, spec.ollama_model.as_deref())
        {
            client.chat(&spec.name, model, &req).await?
        } else {
            mock_chat_completion(&spec.name, &req)
        };
        serde_json::to_value(resp).map_err(|e| GatewayError::Audit(e.to_string()))
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn gateway_serves_embeddings_chat_and_rate_limits() {
        let cfg = GatewayConfig {
            rate_limit_rps: 10,
            rate_limit_burst: 3,
            ..GatewayConfig::default()
        };
        let gw = ServingGateway::new(cfg).unwrap();

        let emb = gw
            .invoke(
                "vectorhouse-embed-128",
                "svc-local",
                &json!({"input": ["hello world", "vector search"]}),
            )
            .await
            .unwrap();
        assert_eq!(emb["object"], "list");
        assert_eq!(emb["data"].as_array().unwrap().len(), 2);
        assert_eq!(emb["data"][0]["embedding"].as_array().unwrap().len(), 128);

        let chat = gw
            .invoke(
                "vectorhouse-chat-mock",
                "svc-local",
                &json!({"messages": [{"role": "user", "content": "Explain HNSW"}]}),
            )
            .await
            .unwrap();
        assert_eq!(chat["object"], "chat.completion");
        assert!(chat["choices"][0]["message"]["content"]
            .as_str()
            .unwrap()
            .contains("vectorhouse-mock"));

        assert!(gw
            .invoke("missing-ep", "svc-local", &json!({}))
            .await
            .is_err());
        assert_eq!(gw.audit_snapshot().await.len(), 2);
    }
}
