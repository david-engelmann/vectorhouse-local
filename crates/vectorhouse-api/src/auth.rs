//! Local OAuth 2.0 `POST /oidc/v1/token` issuer and bearer token verifier.

use std::collections::HashMap;

use axum::http::HeaderMap;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use chrono::Utc;
use jsonwebtoken::{decode, encode, Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::config::{AuthConfig, AuthMode, PrincipalConfig};
use crate::error::ApiError;
use crate::rbac::Principal;

const JWT_ISSUER: &str = "vectorhouse-local";
const JWT_AUDIENCE: &str = "vectorhouse-local-api";

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Claims {
    sub: String,
    client_id: String,
    iss: String,
    aud: String,
    iat: usize,
    exp: usize,
    roles: Vec<String>,
}

/// OAuth token response matching Databricks `/oidc/v1/token`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TokenResponse {
    /// Local HS256 JWT bearer token.
    pub access_token: String,
    /// Always `"Bearer"`.
    pub token_type: String,
    /// Lifetime in seconds.
    pub expires_in: u64,
    /// Granted scope string.
    pub scope: String,
}

/// Form parameters accepted by `POST /oidc/v1/token`.
#[derive(Debug, Default, Deserialize)]
pub struct TokenRequestForm {
    /// Must be `"client_credentials"`.
    pub grant_type: Option<String>,
    /// Optional `client_id` when not sent via HTTP Basic auth.
    pub client_id: Option<String>,
    /// Optional `client_secret` when not sent via HTTP Basic auth.
    pub client_secret: Option<String>,
    /// Optional requested scope.
    pub scope: Option<String>,
}

/// Manages local synthetic principal authentication, JWT issuance, and bearer verification.
pub struct AuthService {
    mode: AuthMode,
    token_ttl_secs: u64,
    encoding_key: EncodingKey,
    decoding_key: DecodingKey,
    principals_by_id: HashMap<String, ResolvedPrincipal>,
    static_tokens: HashMap<String, Principal>,
}

struct ResolvedPrincipal {
    secret_hash: Option<[u8; 32]>,
    principal: Principal,
}

impl AuthService {
    /// Initializes an `AuthService` from configuration, generating an ephemeral CSPRNG signing key
    /// when `signing_key_env` is unset.
    pub fn new(config: &AuthConfig) -> Self {
        let key_bytes: Vec<u8> = config
            .signing_key_env
            .as_deref()
            .and_then(|env| std::env::var(env).ok())
            .filter(|v| !v.is_empty())
            .map(|v| {
                let mut h = Sha256::new();
                h.update(v.as_bytes());
                h.finalize().to_vec()
            })
            .unwrap_or_else(|| {
                let mut bytes = Vec::with_capacity(32);
                bytes.extend_from_slice(Uuid::new_v4().as_bytes());
                bytes.extend_from_slice(Uuid::new_v4().as_bytes());
                bytes
            });

        let mut principals_by_id = HashMap::new();
        let mut static_tokens = HashMap::new();
        for p in &config.principals {
            let principal = to_principal(p);
            let secret = resolve_secret(p);
            let secret_hash = secret.map(|s| hash_bytes(s.as_bytes()));
            principals_by_id.insert(
                p.client_id.clone(),
                ResolvedPrincipal {
                    secret_hash,
                    principal: principal.clone(),
                },
            );
            if let Some(tok) = p.static_bearer_token.as_deref().filter(|t| !t.is_empty()) {
                static_tokens.insert(tok.to_string(), principal);
            }
        }

        Self {
            mode: config.mode,
            token_ttl_secs: config.token_ttl_secs.max(60),
            encoding_key: EncodingKey::from_secret(&key_bytes),
            decoding_key: DecodingKey::from_secret(&key_bytes),
            principals_by_id,
            static_tokens,
        }
    }

    /// Returns the configured authentication mode.
    pub fn mode(&self) -> AuthMode {
        self.mode
    }

    /// Exchanges OAuth `client_credentials` (via HTTP Basic header or form fields) for a local JWT.
    pub fn issue_token(
        &self,
        headers: &HeaderMap,
        form: &TokenRequestForm,
    ) -> Result<TokenResponse, ApiError> {
        let grant_type = form.grant_type.as_deref().unwrap_or("");
        if grant_type != "client_credentials" {
            return Err(ApiError::InvalidParameter(
                "unsupported grant_type; expected `client_credentials`".into(),
            ));
        }

        let (client_id, client_secret) = match parse_basic_auth(headers) {
            Some(pair) => pair,
            None => (
                form.client_id
                    .clone()
                    .ok_or_else(|| ApiError::Unauthenticated("missing client_id".into()))?,
                form.client_secret
                    .clone()
                    .ok_or_else(|| ApiError::Unauthenticated("missing client_secret".into()))?,
            ),
        };

        let resolved = self
            .principals_by_id
            .get(&client_id)
            .ok_or_else(|| ApiError::Unauthenticated("invalid client credentials".into()))?;
        let expected_hash = resolved.secret_hash.ok_or_else(|| {
            ApiError::Unauthenticated("principal has no configured secret".into())
        })?;
        let provided_hash = hash_bytes(client_secret.as_bytes());
        if !constant_time_eq(&expected_hash, &provided_hash) {
            return Err(ApiError::Unauthenticated(
                "invalid client credentials".into(),
            ));
        }

        let now = Utc::now().timestamp().max(0) as usize;
        let exp = now.saturating_add(self.token_ttl_secs as usize);
        let claims = Claims {
            sub: resolved.principal.subject.clone(),
            client_id: resolved.principal.client_id.clone(),
            iss: JWT_ISSUER.to_string(),
            aud: JWT_AUDIENCE.to_string(),
            iat: now,
            exp,
            roles: resolved.principal.roles.clone(),
        };
        let token = encode(&Header::new(Algorithm::HS256), &claims, &self.encoding_key)
            .map_err(|e| ApiError::Internal(format!("failed signing token: {e}")))?;

        Ok(TokenResponse {
            access_token: token,
            token_type: "Bearer".to_string(),
            expires_in: self.token_ttl_secs,
            scope: form.scope.clone().unwrap_or_else(|| "all-apis".to_string()),
        })
    }

    /// Directly mints a signed local bearer JWT for a configured `client_id` without checking a secret.
    ///
    /// Intended for in-process test harnesses such as [`crate::testkit::VectorhouseTestServer`].
    pub fn mint_for_client(&self, client_id: &str) -> Result<TokenResponse, ApiError> {
        let resolved = self
            .principals_by_id
            .get(client_id)
            .ok_or_else(|| ApiError::NotFound(format!("unknown principal `{client_id}`")))?;

        let now = Utc::now().timestamp().max(0) as usize;
        let exp = now.saturating_add(self.token_ttl_secs as usize);
        let claims = Claims {
            sub: resolved.principal.subject.clone(),
            client_id: resolved.principal.client_id.clone(),
            iss: JWT_ISSUER.to_string(),
            aud: JWT_AUDIENCE.to_string(),
            iat: now,
            exp,
            roles: resolved.principal.roles.clone(),
        };
        let token = encode(&Header::new(Algorithm::HS256), &claims, &self.encoding_key)
            .map_err(|e| ApiError::Internal(format!("failed signing token: {e}")))?;

        Ok(TokenResponse {
            access_token: token,
            token_type: "Bearer".to_string(),
            expires_in: self.token_ttl_secs,
            scope: "all-apis".to_string(),
        })
    }

    /// Authenticates an incoming HTTP request using `Authorization: Bearer <token>`.
    pub fn authenticate(&self, headers: &HeaderMap) -> Result<Principal, ApiError> {
        let auth_header = headers
            .get(axum::http::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok());

        let Some(raw) = auth_header else {
            if self.mode == AuthMode::DevOpen {
                return Ok(Principal::dev_open_admin());
            }
            return Err(ApiError::Unauthenticated(
                "Missing Authorization header.".into(),
            ));
        };

        let token = raw
            .strip_prefix("Bearer ")
            .or_else(|| raw.strip_prefix("bearer "))
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .ok_or_else(|| {
                ApiError::Unauthenticated(
                    "Invalid Authorization header format; expected Bearer token.".into(),
                )
            })?;

        if let Some(principal) = self.static_tokens.get(token) {
            return Ok(principal.clone());
        }

        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&[JWT_ISSUER]);
        validation.set_audience(&[JWT_AUDIENCE]);
        let decoded = decode::<Claims>(token, &self.decoding_key, &validation)
            .map_err(|_| ApiError::Unauthenticated("Invalid or expired bearer token.".into()))?;

        let resolved = self
            .principals_by_id
            .get(&decoded.claims.client_id)
            .ok_or_else(|| ApiError::Unauthenticated("Unknown principal in token.".into()))?;
        Ok(resolved.principal.clone())
    }
}

fn to_principal(cfg: &PrincipalConfig) -> Principal {
    Principal {
        subject: cfg.subject.clone(),
        client_id: cfg.client_id.clone(),
        roles: cfg.roles.clone(),
        grants: cfg.grants.clone(),
    }
}

fn resolve_secret(cfg: &PrincipalConfig) -> Option<String> {
    if let Some(env_name) = &cfg.client_secret_env {
        if let Ok(val) = std::env::var(env_name) {
            if !val.is_empty() {
                return Some(val);
            }
        }
    }
    cfg.client_secret.clone().filter(|s| !s.is_empty())
}

fn parse_basic_auth(headers: &HeaderMap) -> Option<(String, String)> {
    let raw = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())?;
    let encoded = raw
        .strip_prefix("Basic ")
        .or_else(|| raw.strip_prefix("basic "))?
        .trim();
    let decoded = BASE64_STD.decode(encoded).ok()?;
    let text = String::from_utf8(decoded).ok()?;
    let (id, secret) = text.split_once(':')?;
    Some((id.to_string(), secret.to_string()))
}

fn hash_bytes(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    let digest = h.finalize();
    let mut out = [0_u8; 32];
    out.copy_from_slice(&digest);
    out
}

fn constant_time_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0_u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}
