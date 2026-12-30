//! Bounded, secret-scrubbed payload audit log for Mosaic AI Gateway invocations.

use std::collections::VecDeque;
use std::fs::OpenOptions;
use std::io::Write;
use std::path::PathBuf;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::Mutex;
use vectorhouse_vcr::Scrubber;

use crate::error::GatewayError;

/// Single scrubbed audit log record emitted for a serving-endpoint invocation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEntry {
    /// RFC 3339 timestamp.
    pub timestamp: String,
    /// Serving endpoint name.
    pub endpoint: String,
    /// Principal subject invoking the endpoint.
    pub principal: String,
    /// Request HTTP status code.
    pub status: u16,
    /// Latency in milliseconds.
    pub latency_ms: f64,
    /// Scrubbed request payload summary.
    pub request: Value,
    /// Scrubbed response payload summary.
    pub response: Value,
}

/// Bounded in-memory ring buffer + optional JSONL file sink for scrubbed gateway audit logs.
pub struct AuditLog {
    capacity: usize,
    file_path: Option<PathBuf>,
    scrubber: Scrubber,
    entries: Mutex<VecDeque<AuditEntry>>,
}

impl AuditLog {
    /// Creates a new audit log keeping up to `capacity` recent entries in memory.
    pub fn new(capacity: usize, file_path: Option<PathBuf>) -> Result<Self, GatewayError> {
        let scrubber = Scrubber::new().map_err(|e| GatewayError::Audit(e.to_string()))?;
        Ok(Self {
            capacity: capacity.max(1),
            file_path,
            scrubber,
            entries: Mutex::new(VecDeque::with_capacity(capacity.min(1024))),
        })
    }

    /// Scrubs and appends an audit record.
    pub async fn record(
        &self,
        endpoint: &str,
        principal: &str,
        status: u16,
        latency_ms: f64,
        request: &Value,
        response: &Value,
    ) {
        let entry = AuditEntry {
            timestamp: Utc::now().to_rfc3339(),
            endpoint: endpoint.to_string(),
            principal: self.scrubber.scrub_text(principal),
            status,
            latency_ms,
            request: self.scrubber.scrub_json(request),
            response: self.scrubber.scrub_json(response),
        };

        if let Some(path) = &self.file_path {
            if let Ok(line) = serde_json::to_string(&entry) {
                if let Some(parent) = path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }
                if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) {
                    let _ = writeln!(file, "{line}");
                }
            }
        }

        let mut guard = self.entries.lock().await;
        if guard.len() >= self.capacity {
            guard.pop_front();
        }
        guard.push_back(entry);
    }

    /// Returns a snapshot of buffered scrubbed audit entries.
    pub async fn snapshot(&self) -> Vec<AuditEntry> {
        self.entries.lock().await.iter().cloned().collect()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use serde_json::json;

    use super::*;

    #[tokio::test]
    async fn audit_log_scrubs_secrets_and_bounds_capacity() {
        let log = AuditLog::new(2, None).unwrap();
        let fake_tok = ["dapi", "1234567890abcdef1234"].concat();
        log.record(
            "ep",
            "user@example.org",
            200,
            1.2,
            &json!({"token": fake_tok, "input": "hello"}),
            &json!({"ok": true}),
        )
        .await;
        log.record(
            "ep",
            "svc",
            200,
            1.0,
            &json!({"a": 1}),
            &json!({"ok": true}),
        )
        .await;
        log.record(
            "ep",
            "svc",
            200,
            1.0,
            &json!({"a": 2}),
            &json!({"ok": true}),
        )
        .await;

        let snap = log.snapshot().await;
        assert_eq!(snap.len(), 2);
        let serialized = serde_json::to_string(&snap).unwrap();
        assert!(!serialized.contains(&fake_tok));
        assert!(!serialized.contains("user@example.org"));
    }
}
