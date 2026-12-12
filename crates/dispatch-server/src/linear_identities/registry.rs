//! Per-agent Linear `actor=app` OAuth identity model, addressable-agent eligibility guard,
//! mention-handle normalization, and high-level registry service.

use std::collections::BTreeSet;
use std::sync::Arc;

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId};
use serde::{Deserialize, Serialize};

use super::LinearIdentityError;
use super::store::LinearIdentityStore;

const MAX_MENTION_HANDLE_LEN: usize = 64;

/// Classification distinguishing persistent addressable organizational agents from internal
/// reviewer-only seats.
///
/// Only [`AgentSeatKind::AddressableOrgAgent`] seats are permitted to register a native Linear
/// `actor=app` OAuth identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentSeatKind {
    /// Persistent organizational agent addressable in Linear (`@mention`, `delegate`, `AgentSession`).
    AddressableOrgAgent,
    /// Internal automated reviewer seat (e.g., PR gate reviewer); never registers a Linear app.
    InternalReviewerSeat,
}

/// Explicit eligibility guard enforcing the addressable-agent-only invariant for Linear OAuth apps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentIdentityEligibility {
    seat_kind: AgentSeatKind,
}

impl AgentIdentityEligibility {
    pub const fn new(seat_kind: AgentSeatKind) -> Self {
        Self { seat_kind }
    }

    pub const fn addressable() -> Self {
        Self {
            seat_kind: AgentSeatKind::AddressableOrgAgent,
        }
    }

    pub const fn internal_reviewer() -> Self {
        Self {
            seat_kind: AgentSeatKind::InternalReviewerSeat,
        }
    }

    pub const fn seat_kind(&self) -> AgentSeatKind {
        self.seat_kind
    }

    pub const fn is_addressable(&self) -> bool {
        matches!(self.seat_kind, AgentSeatKind::AddressableOrgAgent)
    }

    /// Fails closed with [`LinearIdentityError::InternalReviewerSeatNotAllowed`] if this seat is
    /// not an addressable organizational agent.
    pub fn ensure_eligible(&self, agent_id: &AgentId) -> Result<(), LinearIdentityError> {
        match self.seat_kind {
            AgentSeatKind::AddressableOrgAgent => Ok(()),
            AgentSeatKind::InternalReviewerSeat => {
                Err(LinearIdentityError::InternalReviewerSeatNotAllowed {
                    agent_id: agent_id.clone(),
                })
            }
        }
    }
}

impl From<AgentSeatKind> for AgentIdentityEligibility {
    fn from(seat_kind: AgentSeatKind) -> Self {
        Self::new(seat_kind)
    }
}

/// Normalizes and validates an agent `@mention` handle into lowercase form without a leading `@`.
pub fn normalize_mention_handle(raw: &str) -> Result<String, LinearIdentityError> {
    if raw.bytes().any(|b| b.is_ascii_control() || !b.is_ascii()) {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: "mention handle must contain only printable ASCII characters".to_string(),
        });
    }
    let trimmed = raw.trim();
    let stripped = trimmed.strip_prefix('@').unwrap_or(trimmed);
    let normalized = stripped.to_ascii_lowercase();

    if normalized.is_empty() {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: "mention handle must not be empty".to_string(),
        });
    }
    if normalized.len() > MAX_MENTION_HANDLE_LEN {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: format!("mention handle exceeds maximum length of {MAX_MENTION_HANDLE_LEN}"),
        });
    }
    let bytes = normalized.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: "mention handle must start with an ASCII letter or digit".to_string(),
        });
    }
    if normalized.ends_with('.') || normalized.contains("..") {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: "mention handle must not end with '.' or contain '..'".to_string(),
        });
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(LinearIdentityError::InvalidMentionHandle {
            reason: "mention handle may only contain ASCII letters, digits, '.', '_', or '-'"
                .to_string(),
        });
    }
    Ok(normalized)
}

fn validate_non_empty_id(field: &'static str, raw: &str) -> Result<String, LinearIdentityError> {
    if raw.bytes().any(|b| b.is_ascii_control()) {
        return Err(LinearIdentityError::InvalidField {
            field,
            reason: "must not contain control characters".to_string(),
        });
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(LinearIdentityError::InvalidField {
            field,
            reason: "must not be empty".to_string(),
        });
    }
    Ok(trimmed.to_string())
}

fn normalize_scopes(scopes: Vec<String>) -> Result<Vec<String>, LinearIdentityError> {
    let mut normalized = BTreeSet::new();
    for raw in scopes {
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err(LinearIdentityError::InvalidField {
                field: "oauth_scopes",
                reason: "scope must not contain control characters".to_string(),
            });
        }
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "oauth_scopes",
                reason: "scope must not be empty".to_string(),
            });
        }
        normalized.insert(trimmed.to_string());
    }
    Ok(normalized.into_iter().collect())
}

/// Non-secret persisted registration binding a persistent addressable organizational agent to its
/// native Linear `actor=app` OAuth application identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearAgentIdentity {
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub linear_app_id: String,
    pub linear_actor_id: String,
    pub oauth_client_id: String,
    /// Normalized lowercase handle without a leading `@`.
    pub mention_handle: String,
    pub oauth_scopes: Vec<String>,
    pub enabled: bool,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Validated input for registering or updating an addressable agent's Linear OAuth identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RegisterLinearAgentIdentityRequest {
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub eligibility: AgentIdentityEligibility,
    pub linear_app_id: String,
    pub linear_actor_id: String,
    pub oauth_client_id: String,
    pub mention_handle: String,
    pub oauth_scopes: Vec<String>,
    pub enabled: bool,
}

impl RegisterLinearAgentIdentityRequest {
    /// Validates eligibility and fields, returning a normalized [`LinearAgentIdentity`].
    pub fn into_identity(
        self,
        now: DateTime<Utc>,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        self.eligibility.ensure_eligible(&self.agent_id)?;
        let linear_app_id = validate_non_empty_id("linear_app_id", &self.linear_app_id)?;
        let linear_actor_id = validate_non_empty_id("linear_actor_id", &self.linear_actor_id)?;
        let oauth_client_id = validate_non_empty_id("oauth_client_id", &self.oauth_client_id)?;
        let mention_handle = normalize_mention_handle(&self.mention_handle)?;
        let oauth_scopes = normalize_scopes(self.oauth_scopes)?;

        Ok(LinearAgentIdentity {
            org_id: self.org_id,
            agent_id: self.agent_id,
            linear_app_id,
            linear_actor_id,
            oauth_client_id,
            mention_handle,
            oauth_scopes,
            enabled: self.enabled,
            created_at: now,
            updated_at: now,
        })
    }
}

/// High-level registry service managing per-agent Linear `actor=app` OAuth identity records.
#[derive(Clone)]
pub struct LinearIdentityRegistry {
    store: Arc<dyn LinearIdentityStore>,
}

impl LinearIdentityRegistry {
    pub fn new(store: Arc<dyn LinearIdentityStore>) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Arc<dyn LinearIdentityStore> {
        &self.store
    }

    /// Registers or updates a Linear OAuth identity after enforcing addressable-agent eligibility
    /// and normalizing fields.
    pub async fn register(
        &self,
        request: RegisterLinearAgentIdentityRequest,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        let identity = request.into_identity(Utc::now())?;
        self.store.upsert_identity(&identity).await
    }

    pub async fn get_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        self.store.get_by_agent(org_id, agent_id).await
    }

    /// Resolves an enabled identity for `agent_id`, returning typed not-found/disabled errors.
    pub async fn require_enabled_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        let Some(identity) = self.store.get_by_agent(org_id, agent_id).await? else {
            return Err(LinearIdentityError::IdentityNotFound {
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
            });
        };
        if !identity.enabled {
            return Err(LinearIdentityError::IdentityDisabled {
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
            });
        }
        Ok(identity)
    }

    pub async fn get_by_actor(
        &self,
        org_id: &OrgId,
        linear_actor_id: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let trimmed = linear_actor_id.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        self.store.get_by_actor(org_id, trimmed).await
    }

    pub async fn get_by_mention_handle(
        &self,
        org_id: &OrgId,
        raw_handle: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        let Ok(normalized) = normalize_mention_handle(raw_handle) else {
            return Ok(None);
        };
        self.store.get_by_mention_handle(org_id, &normalized).await
    }

    pub async fn list_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearAgentIdentity>, LinearIdentityError> {
        self.store.list_for_org(org_id).await
    }

    pub async fn set_enabled(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        enabled: bool,
    ) -> Result<bool, LinearIdentityError> {
        self.store.set_enabled(org_id, agent_id, enabled).await
    }

    pub async fn delete_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError> {
        self.store.delete_by_agent(org_id, agent_id).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_mention_handle_lowercases_and_strips_leading_at() {
        assert_eq!(
            normalize_mention_handle("@Planner-01").unwrap(),
            "planner-01"
        );
        assert_eq!(
            normalize_mention_handle("  QA.Bot_2  ").unwrap(),
            "qa.bot_2"
        );
        assert!(normalize_mention_handle("").is_err());
        assert!(normalize_mention_handle("@").is_err());
        assert!(normalize_mention_handle("@@double").is_err());
        assert!(normalize_mention_handle("bad handle").is_err());
        assert!(normalize_mention_handle("bad..dot").is_err());
        assert!(normalize_mention_handle("trailing.").is_err());
        assert!(normalize_mention_handle("-leading-dash").is_err());
    }

    #[test]
    fn internal_reviewer_seat_is_rejected_fail_closed() {
        let req = RegisterLinearAgentIdentityRequest {
            org_id: OrgId::new("org_demo").unwrap(),
            agent_id: AgentId::new("reviewer_seat_1").unwrap(),
            eligibility: AgentIdentityEligibility::internal_reviewer(),
            linear_app_id: "app_1".into(),
            linear_actor_id: "actor_1".into(),
            oauth_client_id: "client_1".into(),
            mention_handle: "@reviewer".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        };
        let err = req.into_identity(Utc::now()).unwrap_err();
        assert!(matches!(
            err,
            LinearIdentityError::InternalReviewerSeatNotAllowed { .. }
        ));
    }
}
