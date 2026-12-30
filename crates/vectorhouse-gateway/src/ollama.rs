//! Optional Ollama HTTP pass-through client (disabled by default in offline mode).

use chrono::Utc;
use reqwest::Client;
use serde::{Deserialize, Serialize};

use crate::chat::{ChatChoice, ChatMessage, ChatRequest, ChatResponse, UsageStats};
use crate::error::GatewayError;

/// Client forwarding embedding/chat invocations to a local Ollama daemon when explicitly enabled.
#[derive(Debug, Clone)]
pub struct OllamaClient {
    base_url: String,
    http: Client,
}

#[derive(Serialize)]
struct OllamaEmbedRequest<'a> {
    model: &'a str,
    input: &'a [String],
}

#[derive(Deserialize)]
struct OllamaEmbedResponse {
    embeddings: Vec<Vec<f32>>,
}

#[derive(Serialize)]
struct OllamaChatRequest<'a> {
    model: &'a str,
    messages: &'a [ChatMessage],
    stream: bool,
}

#[derive(Deserialize)]
struct OllamaChatResponse {
    message: ChatMessage,
}

impl OllamaClient {
    /// Creates an Ollama pass-through client pointing at `base_url` (e.g. `http://127.0.0.1:11434`).
    pub fn new(base_url: String) -> Result<Self, GatewayError> {
        let http = Client::builder()
            .build()
            .map_err(|e| GatewayError::Upstream(format!("failed creating HTTP client: {e}")))?;
        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            http,
        })
    }

    /// Invokes Ollama `/api/embed`.
    pub async fn embed(
        &self,
        model: &str,
        inputs: &[String],
    ) -> Result<Vec<Vec<f32>>, GatewayError> {
        let url = format!("{}/api/embed", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(&OllamaEmbedRequest {
                model,
                input: inputs,
            })
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(format!("ollama embed failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(GatewayError::Upstream(format!(
                "ollama embed returned HTTP {}",
                resp.status()
            )));
        }
        let parsed: OllamaEmbedResponse = resp
            .json()
            .await
            .map_err(|e| GatewayError::Upstream(format!("invalid ollama embed JSON: {e}")))?;
        Ok(parsed.embeddings)
    }

    /// Invokes Ollama `/api/chat` (non-streaming).
    pub async fn chat(
        &self,
        endpoint: &str,
        model: &str,
        req: &ChatRequest,
    ) -> Result<ChatResponse, GatewayError> {
        let url = format!("{}/api/chat", self.base_url);
        let resp = self
            .http
            .post(&url)
            .json(&OllamaChatRequest {
                model,
                messages: &req.messages,
                stream: false,
            })
            .send()
            .await
            .map_err(|e| GatewayError::Upstream(format!("ollama chat failed: {e}")))?;
        if !resp.status().is_success() {
            return Err(GatewayError::Upstream(format!(
                "ollama chat returned HTTP {}",
                resp.status()
            )));
        }
        let parsed: OllamaChatResponse = resp
            .json()
            .await
            .map_err(|e| GatewayError::Upstream(format!("invalid ollama chat JSON: {e}")))?;
        Ok(ChatResponse {
            id: format!("chatcmpl-ollama-{}", uuid::Uuid::new_v4()),
            object: "chat.completion".to_string(),
            created: Utc::now().timestamp(),
            model: endpoint.to_string(),
            choices: vec![ChatChoice {
                index: 0,
                message: parsed.message,
                finish_reason: "stop".to_string(),
            }],
            usage: UsageStats {
                prompt_tokens: 0,
                completion_tokens: Some(0),
                total_tokens: 0,
            },
        })
    }
}
