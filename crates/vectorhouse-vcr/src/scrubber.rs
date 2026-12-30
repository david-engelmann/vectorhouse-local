//! Secret scrubber and leak scanner for HTTP cassettes, audit logs, and CI checks.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::error::VcrError;

/// Placeholder used when redacting secret tokens.
pub const REDACTED_TOKEN: &str = "[REDACTED_TOKEN]";
/// Placeholder used when redacting JWTs.
pub const REDACTED_JWT: &str = "[REDACTED_JWT]";
/// Placeholder used when redacting AWS access keys or secret keys.
pub const REDACTED_AWS_KEY: &str = "[REDACTED_AWS_KEY]";
/// Placeholder used when redacting signed URL query parameters.
pub const REDACTED_SIG: &str = "[REDACTED_SIGNATURE]";
/// Placeholder used when redacting email addresses.
pub const REDACTED_EMAIL: &str = "[REDACTED_EMAIL]";
/// Placeholder used when redacting Databricks workspace hosts.
pub const REDACTED_HOST: &str = "https://[REDACTED_WORKSPACE]";
/// Placeholder used when redacting bare Databricks workspace hostnames.
pub const REDACTED_HOST_BARE: &str = "[REDACTED_WORKSPACE]";

const SENSITIVE_HEADERS: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-databricks-org-id",
    "x-databricks-token",
    "x-amz-security-token",
];

const SENSITIVE_JSON_KEYS: &[&str] = &[
    "access_token",
    "refresh_token",
    "id_token",
    "client_secret",
    "password",
    "secret",
    "token",
    "api_key",
    "aws_secret_access_key",
    "aws_session_token",
    "signature",
];

/// Single secret-shaped string match reported by [`Scrubber::scan_text`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeakFinding {
    /// Human-readable rule name.
    pub rule: String,
    /// Optional source file path.
    pub location: Option<String>,
    /// Short redacted prefix of the match (never contains the full secret).
    pub preview: String,
}

struct CompiledRule {
    regex: Regex,
    replacement: &'static str,
}

/// Compiled secret scrubber and leak auditor.
///
/// Built explicitly via [`Scrubber::new`] so regex compilation errors are surfaced as typed errors
/// instead of panicking.
pub struct Scrubber {
    scrub_rules: Vec<CompiledRule>,
    scan_rules: Vec<(&'static str, Regex)>,
}

impl Scrubber {
    /// Compiles all scrubbing and leak-scanning regex patterns.
    pub fn new() -> Result<Self, VcrError> {
        let scrub_defs: &[(&'static str, &str, &'static str)] = &[
            (
                "bearer_jwt",
                r"(?i)Bearer\s+eyJ[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}",
                "Bearer [REDACTED_JWT]",
            ),
            (
                "bearer_token",
                r"(?i)Bearer\s+(?!\[REDACTED)[A-Za-z0-9\-_.~+/=]{16,}",
                "Bearer [REDACTED_TOKEN]",
            ),
            (
                "raw_jwt",
                r"eyJ[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}",
                REDACTED_JWT,
            ),
            (
                "databricks_dapi_token",
                r"\bdapi[A-Za-z0-9]{12,}\b",
                REDACTED_TOKEN,
            ),
            (
                "databricks_dose_token",
                r"\bdose[A-Za-z0-9]{12,}\b",
                REDACTED_TOKEN,
            ),
            (
                "databricks_dkea_token",
                r"\bdkea[A-Za-z0-9]{12,}\b",
                REDACTED_TOKEN,
            ),
            (
                "aws_access_key",
                r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b",
                REDACTED_AWS_KEY,
            ),
            (
                "aws_secret_kv",
                r#"(?i)(aws_secret_access_key["']?\s*[:=]\s*["']?)([A-Za-z0-9/+=]{24,})"#,
                "$1[REDACTED_AWS_KEY]",
            ),
            (
                "signed_url_param",
                r"(?i)((?:X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|AWSAccessKeyId|Signature|sig)=)([^&\s\x22\x27>]+)",
                "$1[REDACTED_SIGNATURE]",
            ),
            (
                "sas_url_param",
                r"(?i)([?&](?:se|sv|sp|sr)=)([^&\s\x22\x27>]+)",
                "$1[REDACTED_SIGNATURE]",
            ),
            (
                "databricks_workspace_url",
                r"https?://[a-zA-Z0-9-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)",
                REDACTED_HOST,
            ),
            (
                "databricks_workspace_bare",
                r"\b[a-zA-Z0-9-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)\b",
                REDACTED_HOST_BARE,
            ),
            (
                "email_address",
                r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b",
                REDACTED_EMAIL,
            ),
        ];

        // Note: Rust's `regex` crate does not support negative lookahead `(?!...)`, so we handle
        // `Bearer <token>` explicitly without lookahead in `scrub_text`.
        let mut scrub_rules = Vec::with_capacity(scrub_defs.len());
        for &(name, pattern, replacement) in scrub_defs {
            if name == "bearer_token" {
                continue;
            }
            scrub_rules.push(CompiledRule {
                regex: Regex::new(pattern)?,
                replacement,
            });
        }

        let scan_defs: &[(&'static str, &str)] = &[
            ("databricks_dapi_token", r"\bdapi[A-Za-z0-9]{12,}\b"),
            ("databricks_dose_token", r"\bdose[A-Za-z0-9]{12,}\b"),
            ("databricks_dkea_token", r"\bdkea[A-Za-z0-9]{12,}\b"),
            (
                "raw_jwt",
                r"eyJ[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}\.[A-Za-z0-9\-_=]{8,}",
            ),
            ("aws_access_key", r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
            (
                "databricks_workspace_host",
                r"[a-zA-Z0-9-]+\.(?:cloud\.databricks\.com|azuredatabricks\.net|gcp\.databricks\.com)",
            ),
            (
                "email_address",
                r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b",
            ),
            (
                "signed_url_param",
                r"(?i)(?:X-Amz-Signature|X-Amz-Credential|X-Amz-Security-Token|AWSAccessKeyId|Signature|sig)=(?!\[REDACTED)",
            ),
        ];

        let mut scan_rules = Vec::with_capacity(scan_defs.len());
        for &(name, pattern) in scan_defs {
            if name == "signed_url_param" {
                // Handled directly below without lookahead.
                continue;
            }
            scan_rules.push((name, Regex::new(pattern)?));
        }

        Ok(Self {
            scrub_rules,
            scan_rules,
        })
    }

    /// Redacts tokens, JWTs, AWS keys, signed URLs, emails, and Databricks workspace hosts from text.
    ///
    /// This operation is idempotent: calling `scrub_text(&scrub_text(s))` returns the same string.
    pub fn scrub_text(&self, input: &str) -> String {
        let mut out = input.to_string();
        for rule in &self.scrub_rules {
            out = rule.regex.replace_all(&out, rule.replacement).into_owned();
        }
        out = scrub_bearer_tokens(&out);
        out
    }

    /// Scrubs sensitive HTTP headers and redacts values for all remaining headers.
    pub fn scrub_headers(&self, headers: &BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        for (k, v) in headers {
            let lower = k.to_ascii_lowercase();
            let scrubbed_val = if SENSITIVE_HEADERS.contains(&lower.as_str()) {
                if lower == "authorization" || lower == "proxy-authorization" {
                    if v.to_ascii_lowercase().starts_with("bearer ") {
                        "Bearer [REDACTED_TOKEN]".to_string()
                    } else if v.to_ascii_lowercase().starts_with("basic ") {
                        "Basic [REDACTED_TOKEN]".to_string()
                    } else {
                        REDACTED_TOKEN.to_string()
                    }
                } else {
                    REDACTED_TOKEN.to_string()
                }
            } else {
                self.scrub_text(v)
            };
            out.insert(k.clone(), scrubbed_val);
        }
        out
    }

    /// Recursively scrubs sensitive JSON object fields and string values.
    pub fn scrub_json(&self, value: &Value) -> Value {
        match value {
            Value::String(s) => Value::String(self.scrub_text(s)),
            Value::Array(items) => Value::Array(items.iter().map(|v| self.scrub_json(v)).collect()),
            Value::Object(map) => {
                let mut out = Map::with_capacity(map.len());
                for (k, v) in map {
                    let lower = k.to_ascii_lowercase();
                    if SENSITIVE_JSON_KEYS.contains(&lower.as_str()) {
                        out.insert(k.clone(), Value::String(REDACTED_TOKEN.to_string()));
                    } else if lower == "creator" || lower == "owner" || lower == "email" {
                        if let Value::String(s) = v {
                            if s.contains('@') {
                                out.insert(k.clone(), Value::String(REDACTED_EMAIL.to_string()));
                                continue;
                            }
                        }
                        out.insert(k.clone(), self.scrub_json(v));
                    } else {
                        out.insert(k.clone(), self.scrub_json(v));
                    }
                }
                Value::Object(out)
            }
            other => other.clone(),
        }
    }

    /// Scans text for secret-shaped strings and returns redacted findings.
    pub fn scan_text(&self, text: &str, location: Option<&str>) -> Vec<LeakFinding> {
        let mut findings = Vec::new();
        for (rule_name, regex) in &self.scan_rules {
            for m in regex.find_iter(text) {
                let matched = m.as_str();
                if matched.contains("[REDACTED") {
                    continue;
                }
                let prefix_len = matched.len().min(6);
                let preview = format!("{}...[{} chars]", &matched[..prefix_len], matched.len());
                findings.push(LeakFinding {
                    rule: (*rule_name).to_string(),
                    location: location.map(ToString::to_string),
                    preview,
                });
            }
        }
        // Check unredacted signed URL parameters explicitly (without regex lookahead).
        for key in [
            "X-Amz-Signature=",
            "X-Amz-Credential=",
            "X-Amz-Security-Token=",
            "AWSAccessKeyId=",
            "Signature=",
            "sig=",
        ] {
            let lower = text.to_ascii_lowercase();
            let key_lower = key.to_ascii_lowercase();
            let mut offset = 0usize;
            while let Some(pos) = lower[offset..].find(&key_lower) {
                let val_start = offset + pos + key_lower.len();
                let rest = &text[val_start..];
                let val_end = rest
                    .find(|c: char| {
                        c == '&' || c.is_whitespace() || c == '"' || c == '\'' || c == '>'
                    })
                    .unwrap_or(rest.len());
                let val = &rest[..val_end];
                if !val.is_empty() && !val.starts_with("[REDACTED") {
                    findings.push(LeakFinding {
                        rule: "signed_url_param".to_string(),
                        location: location.map(ToString::to_string),
                        preview: format!("{key}[REDACTED_PREVIEW len={}]", val.len()),
                    });
                }
                offset = val_start + val_end;
            }
        }
        findings
    }

    /// Recursively scans all `.json` fixture files in `dir` for secret-shaped strings.
    pub fn scan_fixture_dir(&self, dir: &Path) -> Result<Vec<LeakFinding>, VcrError> {
        let mut findings = Vec::new();
        if !dir.exists() {
            return Ok(findings);
        }
        visit_json_files(dir, &mut |path| {
            let text = fs::read_to_string(path)?;
            let loc = path.display().to_string();
            findings.extend(self.scan_text(&text, Some(&loc)));
            Ok(())
        })?;
        Ok(findings)
    }
}

fn scrub_bearer_tokens(input: &str) -> String {
    let lower = input.to_ascii_lowercase();
    let needle = "bearer ";
    let mut out = String::with_capacity(input.len());
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find(needle) {
        let start = cursor + rel;
        out.push_str(&input[cursor..start + needle.len()]);
        let tok_start = start + needle.len();
        let rest = &input[tok_start..];
        let tok_end = rest
            .find(|c: char| {
                c.is_whitespace() || c == '"' || c == '\'' || c == ',' || c == ';' || c == '}'
            })
            .unwrap_or(rest.len());
        let token = &rest[..tok_end];
        if token.starts_with("[REDACTED") {
            out.push_str(token);
        } else if token.len() >= 12 {
            out.push_str(REDACTED_TOKEN);
        } else {
            out.push_str(token);
        }
        cursor = tok_start + tok_end;
    }
    out.push_str(&input[cursor..]);
    out
}

fn visit_json_files<F>(dir: &Path, cb: &mut F) -> Result<(), VcrError>
where
    F: FnMut(&Path) -> Result<(), VcrError>,
{
    let mut entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.path());
    for entry in entries {
        let path = entry.path();
        if path.is_dir() {
            visit_json_files(&path, cb)?;
        } else if path.extension().and_then(|e| e.to_str()) == Some("json") {
            cb(&path)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use proptest::prelude::*;
    use serde_json::json;

    use super::*;

    #[test]
    fn scrubs_and_detects_all_planted_secret_shapes() {
        let scrubber = Scrubber::new().unwrap();
        let fake_dapi = ["dapi", "0123456789abcdef0123456789"].concat();
        let fake_dose = ["dose", "fedcba9876543210fedcba9876"].concat();
        let fake_jwt = [
            "eyJhbGciOiJIUzI1NiJ9",
            "eyJzdWIiOiJ0ZXN0LXVzZXIifQ",
            "signaturePart123456",
        ]
        .join(".");
        let fake_aws = ["AKIA", "IOSFODNN7EXAMPLE"].concat();
        let fake_host = ["https://dbc-fake0000-0000", "cloud.databricks.com"].join(".");
        let fake_email = ["analyst", "example.org"].join("@");
        let fake_signed =
            "https://storage.local/obj.parquet?X-Amz-Signature=deadbeef123456&se=2099-01-01&sig=abcd1234";

        let raw = format!(
            "token={fake_dapi} alt={fake_dose} auth=Bearer {fake_jwt} aws={fake_aws} host={fake_host} user={fake_email} url={fake_signed}"
        );
        // Confirm scanner catches raw secrets.
        let pre_findings = scrubber.scan_text(&raw, Some("memory"));
        assert!(
            pre_findings.len() >= 6,
            "expected >=6 findings, got {pre_findings:?}"
        );

        let scrubbed = scrubber.scrub_text(&raw);
        assert!(!scrubbed.contains(&fake_dapi));
        assert!(!scrubbed.contains(&fake_dose));
        assert!(!scrubbed.contains(&fake_jwt));
        assert!(!scrubbed.contains(&fake_aws));
        assert!(!scrubbed.contains("cloud.databricks.com"));
        assert!(!scrubbed.contains(&fake_email));
        assert!(!scrubbed.contains("deadbeef123456"));
        assert!(!scrubbed.contains("abcd1234"));
        assert!(scrubber.scan_text(&scrubbed, Some("memory")).is_empty());

        // Idempotency.
        assert_eq!(scrubber.scrub_text(&scrubbed), scrubbed);

        // JSON field scrubbing.
        let dirty_json = json!({
            "access_token": "synthetic-value-12345",
            "creator": fake_email,
            "nested": { "client_secret": "not-real-secret-value" }
        });
        let clean_json = scrubber.scrub_json(&dirty_json);
        assert_eq!(clean_json["access_token"], REDACTED_TOKEN);
        assert_eq!(clean_json["creator"], REDACTED_EMAIL);
        assert_eq!(clean_json["nested"]["client_secret"], REDACTED_TOKEN);
    }

    proptest! {
        #[test]
        fn scrubber_is_idempotent_and_never_panics(input in "\\PC{0,256}") {
            static SCRUBBER: std::sync::OnceLock<Scrubber> = std::sync::OnceLock::new();
            let scrubber = SCRUBBER.get_or_init(|| Scrubber::new().unwrap());
            let once = scrubber.scrub_text(&input);
            let twice = scrubber.scrub_text(&once);
            prop_assert_eq!(once, twice);
        }
    }
}
