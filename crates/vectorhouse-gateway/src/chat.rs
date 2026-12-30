//! Deterministic offline mock chat completions matching OpenAI / Mosaic AI Gateway response shapes.

use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::embeddings::estimate_tokens;

/// Single chat message matching OpenAI / Mosaic AI Gateway schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    /// Role (`system`, `user`, `assistant`).
    pub role: String,
    /// Message text content.
    pub content: String,
}

/// Request payload for chat completions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatRequest {
    /// Conversation history.
    pub messages: Vec<ChatMessage>,
    /// Optional model override.
    #[serde(default)]
    pub model: Option<String>,
    /// Optional max tokens.
    #[serde(default)]
    pub max_tokens: Option<usize>,
    /// Optional sampling temperature.
    #[serde(default)]
    pub temperature: Option<f32>,
}

/// Choice item returned in a chat completion response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatChoice {
    /// Choice index.
    pub index: usize,
    /// Generated assistant message.
    pub message: ChatMessage,
    /// Stop reason (`stop` or `length`).
    pub finish_reason: String,
}

/// Token usage counts returned in serving responses.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageStats {
    /// Estimated prompt tokens.
    pub prompt_tokens: usize,
    /// Estimated completion tokens.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub completion_tokens: Option<usize>,
    /// Total estimated tokens.
    pub total_tokens: usize,
}

/// Chat completion response matching OpenAI / Mosaic AI Gateway schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatResponse {
    /// Deterministic completion ID.
    pub id: String,
    /// Always `"chat.completion"`.
    pub object: String,
    /// UNIX epoch timestamp in seconds.
    pub created: i64,
    /// Serving endpoint / model name.
    pub model: String,
    /// Generated choices.
    pub choices: Vec<ChatChoice>,
    /// Token usage summary.
    pub usage: UsageStats,
}

/// Produces a deterministic offline mock completion for `req`.
pub fn mock_chat_completion(endpoint: &str, req: &ChatRequest) -> ChatResponse {
    let prompt_text: String = req
        .messages
        .iter()
        .map(|m| format!("{}: {}", m.role, m.content))
        .collect::<Vec<_>>()
        .join("\n");
    let last_user = req
        .messages
        .iter()
        .rev()
        .find(|m| m.role == "user")
        .map(|m| m.content.as_str())
        .unwrap_or("");

    let mut hasher = Sha256::new();
    hasher.update(endpoint.as_bytes());
    hasher.update(b"\n");
    hasher.update(prompt_text.as_bytes());
    let digest = hasher.finalize();
    let short_id = digest[..6]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();

    let snippet: String = last_user.chars().take(120).collect();
    let mut reply =
        format!("[vectorhouse-mock:{endpoint}] Deterministic offline response for: {snippet}");
    let mut finish_reason = "stop".to_string();
    if let Some(max_tok) = req.max_tokens {
        let words: Vec<&str> = reply.split_whitespace().collect();
        if words.len() > max_tok && max_tok > 0 {
            reply = words[..max_tok].join(" ");
            finish_reason = "length".to_string();
        }
    }

    let prompt_tokens = estimate_tokens(&prompt_text);
    let completion_tokens = estimate_tokens(&reply);

    ChatResponse {
        id: format!("chatcmpl-{short_id}"),
        object: "chat.completion".to_string(),
        created: Utc::now().timestamp(),
        model: req.model.clone().unwrap_or_else(|| endpoint.to_string()),
        choices: vec![ChatChoice {
            index: 0,
            message: ChatMessage {
                role: "assistant".to_string(),
                content: reply,
            },
            finish_reason,
        }],
        usage: UsageStats {
            prompt_tokens,
            completion_tokens: Some(completion_tokens),
            total_tokens: prompt_tokens + completion_tokens,
        },
    }
}
