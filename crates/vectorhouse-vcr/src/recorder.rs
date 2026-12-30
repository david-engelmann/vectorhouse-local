//! Token-scrubbing HTTP VCR recorder.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use chrono::Utc;
use reqwest::Client;
use serde_json::Value;

use crate::cassette::{VcrCassette, VcrInteraction, VcrRequest, VcrResponse};
use crate::error::VcrError;
use crate::scrubber::Scrubber;

/// Probe specification passed to [`VcrRecorder::capture_probes`].
#[derive(Debug, Clone)]
pub struct ProbeSpec {
    /// Friendly name for the interaction.
    pub name: String,
    /// HTTP method (`GET`, `POST`, `DELETE`).
    pub method: String,
    /// Request path + optional query string relative to the base endpoint.
    pub path: String,
    /// Optional JSON request body.
    pub body: Option<Value>,
    /// Optional human-readable note stored in the cassette.
    pub note: Option<String>,
}

/// Captures live or local HTTP responses, scrubs secrets, and runs a mandatory leak check before saving.
pub struct VcrRecorder {
    client: Client,
    scrubber: Scrubber,
}

impl VcrRecorder {
    /// Constructs a new recorder with a compiled [`Scrubber`].
    pub fn new() -> Result<Self, VcrError> {
        Ok(Self {
            client: Client::builder().build()?,
            scrubber: Scrubber::new()?,
        })
    }

    /// Executes probes against `base_url` with an optional bearer token and writes a scrubbed cassette JSON file.
    pub async fn capture_probes(
        &self,
        base_url: &str,
        bearer_token: Option<&str>,
        probes: &[ProbeSpec],
        out_path: &Path,
        source_label: &str,
    ) -> Result<VcrCassette, VcrError> {
        let base = base_url.trim_end_matches('/');
        let mut interactions = Vec::with_capacity(probes.len());

        for probe in probes {
            let full_url = format!("{base}{}", probe.path);
            let method = reqwest::Method::from_bytes(probe.method.as_bytes()).map_err(|_| {
                VcrError::InvalidCassette(format!("invalid HTTP method {}", probe.method))
            })?;

            let mut req_builder = self.client.request(method, &full_url);
            let mut raw_req_headers = BTreeMap::new();
            if let Some(tok) = bearer_token {
                req_builder = req_builder.bearer_auth(tok);
                raw_req_headers.insert("authorization".to_string(), format!("Bearer {tok}"));
            }
            if let Some(body) = &probe.body {
                req_builder = req_builder.json(body);
                raw_req_headers.insert("content-type".to_string(), "application/json".to_string());
            }

            let resp = req_builder.send().await?;
            let status = resp.status().as_u16();
            let mut raw_resp_headers = BTreeMap::new();
            for (k, v) in resp.headers() {
                if let Ok(val_str) = v.to_str() {
                    raw_resp_headers.insert(k.as_str().to_ascii_lowercase(), val_str.to_string());
                }
            }
            let text = resp.text().await?;
            let (body, text_body) = match serde_json::from_str::<Value>(&text) {
                Ok(json_val) => (Some(self.scrubber.scrub_json(&json_val)), None),
                Err(_) if !text.is_empty() => (None, Some(self.scrubber.scrub_text(&text))),
                Err(_) => (None, None),
            };

            let scrubbed_path = self.scrubber.scrub_text(&probe.path);
            interactions.push(VcrInteraction {
                name: probe.name.clone(),
                request: VcrRequest {
                    method: probe.method.to_ascii_uppercase(),
                    path: scrubbed_path,
                    headers: self.scrubber.scrub_headers(&raw_req_headers),
                    body: probe.body.as_ref().map(|b| self.scrubber.scrub_json(b)),
                },
                response: VcrResponse {
                    status,
                    headers: self.scrubber.scrub_headers(&raw_resp_headers),
                    body,
                    text_body,
                },
                note: probe.note.as_deref().map(|n| self.scrubber.scrub_text(n)),
            });
        }

        let cassette = VcrCassette {
            version: 1,
            captured_at: Utc::now().to_rfc3339(),
            source: self.scrubber.scrub_text(source_label),
            interactions,
        };

        let encoded = serde_json::to_string_pretty(&cassette)?;
        let findings = self.scrubber.scan_text(&encoded, out_path.to_str());
        if !findings.is_empty() {
            return Err(VcrError::LeakDetected(findings.len()));
        }

        if let Some(parent) = out_path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(out_path, encoded)?;
        Ok(cassette)
    }
}
