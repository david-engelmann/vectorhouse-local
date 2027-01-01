//! Offline VCR leak auditor and `--strict-diff` conformance replayer.

use std::fs;
use std::path::Path;

use reqwest::Client;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::cassette::VcrCassette;
use crate::error::VcrError;
use crate::scrubber::{LeakFinding, Scrubber};

/// Single mismatch reported by `--strict-diff` conformance replay.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DiffMismatch {
    /// Cassette file path.
    pub cassette: String,
    /// Interaction name.
    pub interaction: String,
    /// Human-readable description of the schema/status mismatch.
    pub detail: String,
}

/// Summary of auditing and optionally replaying a VCR fixture directory.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReplayReport {
    /// Total cassette files inspected.
    pub cassettes_checked: usize,
    /// Total HTTP interactions inspected.
    pub interactions_checked: usize,
    /// Any secret-leak findings discovered.
    pub leak_findings: Vec<LeakFinding>,
    /// Any strict-diff conformance mismatches discovered.
    pub diff_mismatches: Vec<DiffMismatch>,
}

/// Audits committed cassettes and optionally replays them against a target server.
pub struct VcrReplayer {
    scrubber: Scrubber,
    client: Client,
}

impl VcrReplayer {
    /// Constructs a new replayer with a compiled [`Scrubber`].
    pub fn new() -> Result<Self, VcrError> {
        Ok(Self {
            scrubber: Scrubber::new()?,
            client: Client::builder().build()?,
        })
    }

    /// Scans all cassettes in `fixtures_dir` for leaks and optionally replays them against `target_url`.
    pub async fn run(
        &self,
        fixtures_dir: &Path,
        target_url: Option<&str>,
        bearer_token: Option<&str>,
        strict_diff: bool,
    ) -> Result<ReplayReport, VcrError> {
        let mut report = ReplayReport::default();
        if !fixtures_dir.exists() {
            return Err(VcrError::InvalidCassette(format!(
                "fixtures directory does not exist: {}",
                fixtures_dir.display()
            )));
        }

        let mut files = Vec::new();
        collect_json_files(fixtures_dir, &mut files)?;
        files.sort();

        for path in files {
            let raw = fs::read_to_string(&path)?;
            let path_str = path.display().to_string();
            let leaks = self.scrubber.scan_text(&raw, Some(&path_str));
            report.leak_findings.extend(leaks);

            let cassette: VcrCassette = serde_json::from_str(&raw)?;
            report.cassettes_checked += 1;
            report.interactions_checked += cassette.interactions.len();

            if let Some(target) = target_url {
                let base = target.trim_end_matches('/');
                for interaction in &cassette.interactions {
                    let url = format!("{base}{}", interaction.request.path);
                    let method = reqwest::Method::from_bytes(interaction.request.method.as_bytes())
                        .map_err(|_| {
                            VcrError::InvalidCassette(format!(
                                "invalid HTTP method `{}` in {path_str}",
                                interaction.request.method
                            ))
                        })?;
                    let mut req = self.client.request(method, &url);
                    // Only attach bearer token when the cassette expected an authenticated request.
                    let had_auth = interaction
                        .request
                        .headers
                        .keys()
                        .any(|k| k.eq_ignore_ascii_case("authorization"));
                    if had_auth {
                        if let Some(tok) = bearer_token {
                            req = req.bearer_auth(tok);
                        }
                    }
                    if let Some(body) = &interaction.request.body {
                        req = req.json(body);
                    }
                    let resp = req.send().await?;
                    let actual_status = resp.status().as_u16();
                    let actual_text = resp.text().await?;
                    let actual_json = serde_json::from_str::<Value>(&actual_text).ok();

                    if strict_diff {
                        if actual_status != interaction.response.status {
                            report.diff_mismatches.push(DiffMismatch {
                                cassette: path_str.clone(),
                                interaction: interaction.name.clone(),
                                detail: format!(
                                    "status mismatch: expected {}, got {actual_status}",
                                    interaction.response.status
                                ),
                            });
                        }
                        if let Some(expected_body) = &interaction.response.body {
                            match &actual_json {
                                Some(actual_body) => {
                                    let mut diffs = Vec::new();
                                    compare_json_shape("$", expected_body, actual_body, &mut diffs);
                                    for detail in diffs {
                                        report.diff_mismatches.push(DiffMismatch {
                                            cassette: path_str.clone(),
                                            interaction: interaction.name.clone(),
                                            detail,
                                        });
                                    }
                                }
                                None => {
                                    report.diff_mismatches.push(DiffMismatch {
                                        cassette: path_str.clone(),
                                        interaction: interaction.name.clone(),
                                        detail: "expected JSON response body, got non-JSON".into(),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        if !report.leak_findings.is_empty() {
            return Err(VcrError::LeakDetected(report.leak_findings.len()));
        }
        if strict_diff && !report.diff_mismatches.is_empty() {
            return Err(VcrError::StrictDiffFailed(report.diff_mismatches.len()));
        }
        Ok(report)
    }
}

/// Recursively verifies that `actual` preserves the JSON types and required keys of `expected`.
///
/// For `error_code`, exact JSON equality (string or integer) is enforced so error shapes stay wire-compatible.
pub fn compare_json_shape(path: &str, expected: &Value, actual: &Value, diffs: &mut Vec<String>) {
    match (expected, actual) {
        (Value::Object(exp), Value::Object(act)) => {
            for (k, ev) in exp {
                let child = format!("{path}.{k}");
                match act.get(k) {
                    Some(av) => {
                        if k == "error_code" && ev != av {
                            diffs.push(format!(
                                "{child}: error_code mismatch (expected {ev}, got {av})"
                            ));
                        } else {
                            compare_json_shape(&child, ev, av, diffs);
                        }
                    }
                    None => diffs.push(format!("{child}: missing required key")),
                }
            }
        }
        (Value::Array(exp), Value::Array(act)) => {
            if let (Some(e0), Some(a0)) = (exp.first(), act.first()) {
                compare_json_shape(&format!("{path}[0]"), e0, a0, diffs);
            }
        }
        (Value::Null, _) | (_, Value::Null) => {
            // Allow nullable fields when comparing across optional metadata.
        }
        (Value::Bool(_), Value::Bool(_))
        | (Value::Number(_), Value::Number(_))
        | (Value::String(_), Value::String(_)) => {}
        (e, a) => diffs.push(format!(
            "{path}: JSON type mismatch (expected {}, got {})",
            json_type_name(e),
            json_type_name(a)
        )),
    }
}

fn json_type_name(val: &Value) -> &'static str {
    match val {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn collect_json_files(dir: &Path, out: &mut Vec<std::path::PathBuf>) -> Result<(), VcrError> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            collect_json_files(&path, out)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("json") {
            out.push(path);
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn strict_diff_detects_missing_key_and_error_code_mismatch() {
        let mut diffs = Vec::new();
        compare_json_shape(
            "$",
            &json!({"error_code": "RESOURCE_DOES_NOT_EXIST", "message": "not found"}),
            &json!({"error_code": "PERMISSION_DENIED"}),
            &mut diffs,
        );
        assert_eq!(diffs.len(), 2);

        let mut int_diffs = Vec::new();
        compare_json_shape(
            "$",
            &json!({"error_code": 401}),
            &json!({"error_code": "UNAUTHENTICATED"}),
            &mut int_diffs,
        );
        assert_eq!(int_diffs.len(), 1);
    }

    #[tokio::test]
    async fn replayer_rejects_leaking_fixture() {
        let dir = tempfile::tempdir().unwrap();
        let fake_tok = ["dapi", "99998888777766665555"].concat();
        let cassette = json!({
            "version": 1,
            "captured_at": "2026-01-01T00:00:00Z",
            "source": "unit-test",
            "interactions": [{
                "name": "leak",
                "request": { "method": "GET", "path": "/api/2.0/vector-search/endpoints" },
                "response": { "status": 401, "text_body": fake_tok }
            }]
        });
        fs::write(
            dir.path().join("bad.json"),
            serde_json::to_string(&cassette).unwrap(),
        )
        .unwrap();
        let replayer = VcrReplayer::new().unwrap();
        assert!(matches!(
            replayer.run(dir.path(), None, None, false).await,
            Err(VcrError::LeakDetected(_))
        ));
    }
}
