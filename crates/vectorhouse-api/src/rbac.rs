//! Unity Catalog RBAC principal model and privilege evaluator.

use serde::{Deserialize, Serialize};

use crate::error::ApiError;

/// Privilege checked before queries, mutations, or serving-endpoint invocations touch state.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum Privilege {
    /// Grants all privileges on the matching securable.
    AllPrivileges,
    /// Read/query access to a vector index or serving endpoint.
    Select,
    /// Upsert/delete/sync access on a vector index.
    Modify,
    /// Create new vector indexes on an endpoint.
    CreateIndex,
    /// Use a vector search endpoint or serving endpoint.
    UseEndpoint,
    /// Create, update, delete, or manage endpoints and indexes.
    Manage,
}

/// Single Unity Catalog grant entry bound to a local principal.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SecurableGrant {
    /// Securable kind (`*`, `vector_search_endpoint`, `vector_search_index`, or `serving_endpoint`).
    pub securable_type: String,
    /// Securable name or prefix wildcard (`*`, `catalog.*`, `catalog.schema.*`, exact name).
    pub securable_name: String,
    /// Granted privileges.
    pub privileges: Vec<Privilege>,
}

/// Authenticated principal extracted from a local OAuth JWT or explicit dev-open mode.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Principal {
    /// Principal subject identifier.
    pub subject: String,
    /// OAuth client ID (if issued via `/oidc/v1/token`).
    pub client_id: String,
    /// Role labels.
    pub roles: Vec<String>,
    /// Unity Catalog grants enforced for this principal.
    pub grants: Vec<SecurableGrant>,
}

impl Principal {
    /// Returns true if this principal holds `required` on `(securable_type, securable_name)`.
    pub fn has_privilege(
        &self,
        securable_type: &str,
        securable_name: &str,
        required: Privilege,
    ) -> bool {
        self.grants.iter().any(|grant| {
            let type_ok = grant.securable_type == "*"
                || grant.securable_type.eq_ignore_ascii_case(securable_type);
            if !type_ok {
                return false;
            }
            if !wildcard_match(&grant.securable_name, securable_name) {
                return false;
            }
            grant
                .privileges
                .iter()
                .any(|&p| p == Privilege::AllPrivileges || p == Privilege::Manage || p == required)
        })
    }

    /// Enforces `required` privilege, returning Databricks `403 PERMISSION_DENIED` on failure.
    pub fn require(
        &self,
        securable_type: &str,
        securable_name: &str,
        required: Privilege,
    ) -> Result<(), ApiError> {
        if self.has_privilege(securable_type, securable_name, required) {
            Ok(())
        } else {
            Err(ApiError::PermissionDenied(format!(
                "Principal '{}' does not have {:?} privilege on {} '{}'.",
                self.subject, required, securable_type, securable_name
            )))
        }
    }

    /// Returns a synthetic admin principal used only when `auth.mode = "dev_open"` is explicitly set.
    pub fn dev_open_admin() -> Self {
        Self {
            subject: "dev-open-local".to_string(),
            client_id: "dev-open".to_string(),
            roles: vec!["admin".to_string()],
            grants: vec![SecurableGrant {
                securable_type: "*".to_string(),
                securable_name: "*".to_string(),
                privileges: vec![Privilege::AllPrivileges],
            }],
        }
    }
}

fn wildcard_match(pattern: &str, target: &str) -> bool {
    if pattern == "*" {
        return true;
    }
    if let Some(prefix) = pattern.strip_suffix('*') {
        return target.starts_with(prefix);
    }
    pattern == target
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn enforces_wildcard_and_exact_grants() {
        let p = Principal {
            subject: "svc".into(),
            client_id: "svc".into(),
            roles: vec![],
            grants: vec![SecurableGrant {
                securable_type: "vector_search_index".into(),
                securable_name: "main.rag.*".into(),
                privileges: vec![Privilege::Select],
            }],
        };
        assert!(p
            .require("vector_search_index", "main.rag.docs", Privilege::Select)
            .is_ok());
        assert!(matches!(
            p.require("vector_search_index", "main.rag.docs", Privilege::Modify),
            Err(ApiError::PermissionDenied(_))
        ));
        assert!(matches!(
            p.require("vector_search_index", "other.rag.docs", Privilege::Select),
            Err(ApiError::PermissionDenied(_))
        ));
    }
}
