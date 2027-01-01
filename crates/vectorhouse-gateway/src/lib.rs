//! Local Mosaic AI Gateway serving-endpoints handler with deterministic offline embeddings,
//! mock chat completions, optional Ollama pass-through, rate limiting, and scrubbed payload audit logs.

pub mod audit;
pub mod chat;
pub mod embeddings;
pub mod error;
pub mod gateway;
pub mod ollama;
pub mod rate_limit;

pub use audit::{AuditEntry, AuditLog};
pub use chat::{
    mock_chat_completion, ChatChoice, ChatMessage, ChatRequest, ChatResponse, UsageStats,
};
pub use embeddings::{embed_text, estimate_tokens};
pub use error::GatewayError;
pub use gateway::{
    default_endpoints, EndpointTask, GatewayConfig, ServedEntityInfo, ServedFoundationModel,
    ServingEndpointCapabilities, ServingEndpointConfig, ServingEndpointInfo, ServingEndpointSpec,
    ServingEndpointState, ServingGateway,
};
pub use ollama::OllamaClient;
pub use rate_limit::RateLimiter;
