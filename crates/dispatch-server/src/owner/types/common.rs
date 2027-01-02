//! Shared query parameters, lifecycle status enums, and live execution/activity summaries.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, AgentStatus, ChatSessionId, ExecutionId, ExecutionOutcome, ProjectId, RoomId,
    RuntimeKind, StopScope, TicketId, TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::db::ProjectStatus;

/// Optional organization scope query parameter accepted by owner workspace endpoints.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OrgScopeQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
}

/// Query parameters for `POST /api/v1/providers/{runtime_kind}/auth/cancel`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct CancelProviderAuthQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Optional auth session ID guard; when supplied and mismatched, cancellation is a safe no-op.
    #[param(value_type = Option<String>)]
    pub session_id: Option<String>,
}

/// Project lifecycle status exposed in owner workspace API payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OwnerProjectStatus {
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl From<ProjectStatus> for OwnerProjectStatus {
    fn from(value: ProjectStatus) -> Self {
        match value {
            ProjectStatus::Active => Self::Active,
            ProjectStatus::Paused => Self::Paused,
            ProjectStatus::Completed => Self::Completed,
            ProjectStatus::Cancelled => Self::Cancelled,
        }
    }
}

/// Agent roster lifecycle status exposed in owner workspace API payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OwnerAgentStatus {
    Active,
    Paused,
    Disabled,
}

impl From<AgentStatus> for OwnerAgentStatus {
    fn from(value: AgentStatus) -> Self {
        match value {
            AgentStatus::Active => Self::Active,
            AgentStatus::Paused => Self::Paused,
            AgentStatus::Disabled => Self::Disabled,
        }
    }
}

impl From<OwnerAgentStatus> for AgentStatus {
    fn from(value: OwnerAgentStatus) -> Self {
        match value {
            OwnerAgentStatus::Active => Self::Active,
            OwnerAgentStatus::Paused => Self::Paused,
            OwnerAgentStatus::Disabled => Self::Disabled,
        }
    }
}

/// Live presence state derived for an agent in Agent Pulse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentPresenceState {
    Busy,
    Idle,
    Offline,
}

/// Ticket count for a single canonical workflow stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StageCount {
    pub stage: TicketStage,
    pub count: u64,
}

/// Active or held execution summary surfaced in Agent Pulse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ActiveExecutionSummary {
    pub execution_id: ExecutionId,
    pub ticket_id: TicketId,
    pub ticket_title: String,
    pub project_id: ProjectId,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub runtime: RuntimeKind,
    pub outcome: ExecutionOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub stop_requested: Option<StopScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub hold_reason: Option<String>,
    pub started_at: DateTime<Utc>,
}

/// Category of live agent activity across Tickets, `/chat`, and `/comms` rooms.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LiveActivityKind {
    Ticket,
    Chat,
    Comms,
}

/// Unified live activity entry surfaced across Tickets, `/chat` turns, and `/comms` room turns.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LiveActivitySummary {
    pub id: String,
    pub kind: LiveActivityKind,
    pub title: String,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub runtime: RuntimeKind,
    pub status: String,
    pub started_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_id: Option<TicketId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<RoomId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub hold_reason: Option<String>,
}
