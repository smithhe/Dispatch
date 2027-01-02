//! Persistent agent roster, teams, worker token rotation, and roster request DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, CredentialId, HostId, OrgId, ProductId, RuntimeKind,
    TeamId,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::hosts::{AgentHarnessAuthStatus, HostConnectionStatus, HostKind};

use super::common::{
    ActiveExecutionSummary, AgentPresenceState, LiveActivitySummary, OwnerAgentStatus,
};
use super::inbox::InboxCardItem;

/// Non-secret metadata for an agent's worker bearer token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentWorkerTokenMetadata {
    pub token_id: CredentialId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub label: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub revoked_at: Option<DateTime<Utc>>,
    pub active: bool,
}

/// Team summary returned by `GET /api/v1/agents` and `PATCH /api/v1/teams/{team_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerTeamItem {
    pub id: TeamId,
    pub org_id: OrgId,
    pub name: String,
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub lead_agent_id: Option<AgentId>,
    pub agent_count: u64,
}

/// Detailed persistent agent roster entry returned by `GET /api/v1/agents` and `PATCH /api/v1/agents/{agent_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerAgentDetail {
    pub id: AgentId,
    pub org_id: OrgId,
    pub team_id: TeamId,
    pub team_name: String,
    pub name: String,
    pub role: String,
    pub runtime: RuntimeKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub host_id: Option<HostId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub host_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub host_kind: Option<HostKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub host_status: Option<HostConnectionStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub harness_auth_status: Option<AgentHarnessAuthStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub harness_account_hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub reports_to: Option<AgentId>,
    pub direct_report_ids: Vec<AgentId>,
    pub status: OwnerAgentStatus,
    #[serde(default)]
    pub chat_autonomy_mode: ChatAutonomyMode,
    pub presence: AgentPresenceState,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub profile: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_execution: Option<ActiveExecutionSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_activity: Option<LiveActivitySummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub credential_grants: Vec<CredentialId>,
    pub execution_permissions: Vec<ActionType>,
    pub tokens: Vec<AgentWorkerTokenMetadata>,
}

/// Response returned by `GET /api/v1/agents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentsTeamsResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub teams: Vec<OwnerTeamItem>,
    pub agents: Vec<OwnerAgentDetail>,
}

/// Request body for `PATCH /api/v1/agents/{agent_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateAgentConfigRequest {
    /// Optional updated agent display name.
    #[serde(default)]
    pub name: Option<String>,
    /// Optional updated agent role label.
    #[serde(default)]
    pub role: Option<String>,
    /// Optional updated team assignment within the same organization.
    #[serde(default)]
    pub team_id: Option<TeamId>,
    /// Updated execution runtime (`codex`, `cursor_cloud`, or `antigravity`).
    #[serde(default)]
    pub runtime_kind: Option<RuntimeKind>,
    /// Optional host binding identifier.
    #[serde(default)]
    pub host_id: Option<HostId>,
    /// Set `true` to remove the agent's host binding.
    #[serde(default)]
    pub clear_host_id: bool,
    /// Optional updated direct reporting manager within the same organization.
    #[serde(default)]
    pub reports_to: Option<AgentId>,
    /// Set `true` to clear the agent's direct reporting manager.
    #[serde(default)]
    pub clear_reports_to: bool,
    /// Updated roster availability status (`active`, `paused`, or `disabled`).
    #[serde(default)]
    pub availability: Option<OwnerAgentStatus>,
    /// Optional model identifier metadata.
    #[serde(default)]
    pub model: Option<String>,
    /// Set `true` to clear the agent's configured model metadata.
    #[serde(default)]
    pub clear_model: bool,
    /// Optional profile metadata.
    #[serde(default)]
    pub profile: Option<String>,
    /// Set `true` to clear the agent's configured profile metadata.
    #[serde(default)]
    pub clear_profile: bool,
    /// Optional updated per-agent hire-time chat autonomy ceiling.
    #[serde(default)]
    pub chat_autonomy_mode: Option<ChatAutonomyMode>,
}

/// Request body for `POST /api/v1/agents`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateAgentRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub team_id: TeamId,
    pub name: String,
    pub role: String,
    pub runtime_kind: RuntimeKind,
    #[serde(default)]
    pub host_id: Option<HostId>,
    #[serde(default)]
    pub reports_to: Option<AgentId>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub profile: Option<String>,
    /// Per-agent hire-time chat autonomy ceiling (defaults to `approval_required`).
    #[serde(default)]
    pub chat_autonomy_mode: ChatAutonomyMode,
}

/// Request body for `POST /api/v1/agents/{agent_id}/tokens/rotate`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct RotateAgentTokenRequest {
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    #[schema(minimum = 1)]
    pub ttl_secs: Option<i64>,
}

/// One-time response returned by `POST /api/v1/agents/{agent_id}/tokens/rotate`.
///
/// The raw `bearer_token` is returned once with `Cache-Control: no-store` and never stored or logged.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RotateAgentTokenResponse {
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub revoked_count: u64,
    pub token_id: CredentialId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub label: Option<String>,
    pub bearer_token: String,
    pub token_type: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl std::fmt::Debug for RotateAgentTokenResponse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RotateAgentTokenResponse")
            .field("org_id", &self.org_id)
            .field("agent_id", &self.agent_id)
            .field("revoked_count", &self.revoked_count)
            .field("token_id", &self.token_id)
            .field("label", &self.label)
            .field("bearer_token", &"[REDACTED]")
            .field("token_type", &self.token_type)
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Roster change action submitted via `POST /api/v1/agents/roster-requests`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RosterChangeAction {
    Hire,
    Promote,
    Reassign,
    Retire,
}

/// Request body for `POST /api/v1/agents/roster-requests`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateRosterRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    pub action: RosterChangeAction,
    #[serde(default)]
    pub target_agent_id: Option<AgentId>,
    #[serde(default)]
    pub proposed_name: Option<String>,
    #[serde(default)]
    pub proposed_role: Option<String>,
    #[serde(default)]
    pub target_team_id: Option<TeamId>,
    #[serde(default)]
    pub proposed_runtime: Option<RuntimeKind>,
    #[serde(default)]
    pub proposed_chat_autonomy_mode: Option<ChatAutonomyMode>,
    pub justification: String,
}

/// Response returned by `POST /api/v1/agents/roster-requests`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CreateRosterRequestResponse {
    pub decision_card: InboxCardItem,
}
