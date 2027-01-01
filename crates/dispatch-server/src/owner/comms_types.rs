//! Strongly typed request, response, and SSE stream DTOs for structured agent-to-agent
//! communication rooms (`/api/v1/comms/*` and `/api/v1/worker/comms/*`).

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ChatSessionId, CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus,
    CommsTurnStatus, DecisionCardId, OrgId, ProductId, ProjectId, RoomId, RoomMessageId,
    RoomTurnId, TeamId, TicketId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::ToSchema;

use super::types::{AgentQuestionItem, OwnerAgentStatus};

/// Compact participant summary included in room lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsParticipantSummary {
    pub agent_id: AgentId,
    pub agent_name: String,
    pub agent_role: String,
    pub team_id: TeamId,
    pub team_name: String,
    pub is_team_lead: bool,
    pub status: OwnerAgentStatus,
}

/// Detailed participant entry including invite provenance (`invited_by`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsParticipantItem {
    pub room_id: RoomId,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub agent_role: String,
    pub team_id: TeamId,
    pub team_name: String,
    pub is_team_lead: bool,
    pub status: OwnerAgentStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub invited_by_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub invited_by_agent_name: Option<String>,
    pub invited_by_owner: bool,
    pub joined_at: DateTime<Utc>,
}

/// Summary of a multi-agent communication room returned by `GET /api/v1/comms/rooms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsRoomSummary {
    pub id: RoomId,
    pub org_id: OrgId,
    pub title: String,
    pub topic: String,
    pub kind: CommsRoomKind,
    pub status: CommsRoomStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub pause_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub created_by_agent_id: Option<AgentId>,
    pub created_by_owner: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub parent_chat_session_id: Option<ChatSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_id: Option<ProductId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_id: Option<TicketId>,
    pub turn_count: i32,
    pub turn_limit: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub escalation_card_id: Option<DecisionCardId>,
    pub participants: Vec<CommsParticipantSummary>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub latest_message_preview: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub latest_message_sender: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub latest_message_at: Option<DateTime<Utc>>,
    pub message_count: u64,
    pub active_turn_count: u64,
    #[serde(default)]
    pub pending_question_count: u32,
    /// Number of unresolved mid-turn approval requests currently waiting for owner action in this room.
    #[serde(default)]
    pub pending_approval_count: u32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub closed_at: Option<DateTime<Utc>>,
}

/// Response returned by `GET /api/v1/comms/rooms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsRoomListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub rooms: Vec<CommsRoomSummary>,
}

/// Persisted message inside a multi-agent communication room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsMessageItem {
    pub id: RoomMessageId,
    pub room_id: RoomId,
    pub seq: i64,
    pub sender_kind: CommsMessageSenderKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub sender_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub sender_name: Option<String>,
    pub content: String,
    #[serde(default)]
    pub mentioned_agent_ids: Vec<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub tool_summary_json: Option<Value>,
    pub created_at: DateTime<Utc>,
}

/// Persisted `@mention`-triggered turn inside a multi-agent communication room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsTurnItem {
    pub id: RoomTurnId,
    pub room_id: RoomId,
    pub target_agent_id: AgentId,
    pub target_agent_name: String,
    pub triggered_by_message_id: RoomMessageId,
    pub status: CommsTurnStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Persisted live event item in `agent_comms_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsEventItem {
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<RoomTurnId>,
    pub event_type: String,
    pub payload_json: Value,
    pub created_at: DateTime<Utc>,
}

/// Full room detail returned by `GET /api/v1/comms/rooms/{room_id}` and `POST /api/v1/comms/rooms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsRoomDetailResponse {
    pub room: CommsRoomSummary,
    pub participants: Vec<CommsParticipantItem>,
    pub messages: Vec<CommsMessageItem>,
    pub turns: Vec<CommsTurnItem>,
    pub events: Vec<CommsEventItem>,
    #[serde(default)]
    pub questions: Vec<AgentQuestionItem>,
}

/// Request payload for owner `POST /api/v1/comms/rooms`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateCommsRoomRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub title: String,
    #[serde(default)]
    pub topic: Option<String>,
    pub participant_agent_ids: Vec<AgentId>,
    #[serde(default)]
    pub initial_message: Option<String>,
    #[serde(default)]
    pub mentioned_agent_ids: Vec<AgentId>,
    #[serde(default)]
    pub parent_chat_session_id: Option<ChatSessionId>,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub ticket_id: Option<TicketId>,
    #[serde(default)]
    #[schema(minimum = 1, maximum = 200)]
    pub turn_limit: Option<i32>,
}

/// Request payload for posting a message to a room (owner or worker).
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PostCommsMessageRequest {
    pub content: String,
    #[serde(default)]
    pub mentioned_agent_ids: Vec<AgentId>,
}

/// Response returned when posting a message into a room.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostCommsMessageResponse {
    pub room: CommsRoomSummary,
    pub message: CommsMessageItem,
    pub enqueued_turns: Vec<CommsTurnItem>,
    pub auto_paused: bool,
}

/// Request payload for `POST /api/v1/comms/rooms/{room_id}/pause`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PauseCommsRoomRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Request payload for `POST /api/v1/comms/rooms/{room_id}/participants` and worker invite.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct InviteCommsParticipantRequest {
    pub agent_id: AgentId,
}

/// Request payload for `POST /api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResolveCommsApprovalRequest {
    pub approve: bool,
    #[serde(default)]
    pub note: Option<String>,
}

/// Response returned by `POST /api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResolveCommsApprovalResponse {
    pub room_id: RoomId,
    pub decision_card_id: DecisionCardId,
    pub approved: bool,
    pub resolution: String,
}

/// Response returned by room lifecycle actions (`pause`, `continue`, `close`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsRoomActionResponse {
    pub room: CommsRoomSummary,
    pub interrupted_active_turn: bool,
    pub cancelled_queued_turns: u64,
}

/// Live SSE event payload broadcast on `GET /api/v1/comms/events/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CommsStreamEvent {
    pub org_id: OrgId,
    pub room_id: RoomId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub seq: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<RoomTurnId>,
    pub event_type: String,
    pub payload_json: Value,
    pub created_at: DateTime<Utc>,
}

// ---------------------------------------------------------------------------
// Worker Comms DTOs (`/api/v1/worker/comms/*`)
// ---------------------------------------------------------------------------

/// Contact entry returned by `GET /api/v1/worker/comms/reachable-agents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerReachableAgentItem {
    pub agent_id: AgentId,
    pub name: String,
    pub role: String,
    pub team_id: TeamId,
    pub team_name: String,
    pub is_team_lead: bool,
    pub relationship: String,
}

/// Response returned by `GET /api/v1/worker/comms/reachable-agents`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerReachableAgentsResponse {
    pub requester_agent_id: AgentId,
    pub requester_team_id: TeamId,
    pub is_team_lead: bool,
    pub is_executive: bool,
    pub can_open_cross_team_room: bool,
    pub contacts: Vec<WorkerReachableAgentItem>,
}

/// Request payload for `POST /api/v1/worker/comms/rooms`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerOpenCommsRoomRequest {
    pub title: String,
    #[serde(default)]
    pub topic: Option<String>,
    pub participant_agent_ids: Vec<AgentId>,
    pub initial_message: String,
    #[serde(default)]
    pub mentioned_agent_ids: Vec<AgentId>,
    #[serde(default)]
    pub parent_chat_session_id: Option<ChatSessionId>,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub ticket_id: Option<TicketId>,
}

/// Response returned by `POST /api/v1/worker/comms/rooms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerOpenCommsRoomResponse {
    pub room: CommsRoomSummary,
    pub participants: Vec<CommsParticipantItem>,
    pub initial_message: CommsMessageItem,
    pub enqueued_turns: Vec<CommsTurnItem>,
    pub parent_chat_linked: bool,
}

/// Request payload for `POST /api/v1/worker/comms/rooms/{room_id}/escalate`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerEscalateCommsRoomRequest {
    pub reason: String,
    #[serde(default)]
    pub question: Option<String>,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(default)]
    pub recommended_option: Option<String>,
}

/// Response returned by `POST /api/v1/worker/comms/rooms/{room_id}/escalate`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerEscalateCommsRoomResponse {
    pub room: CommsRoomSummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub escalation_card_id: Option<DecisionCardId>,
}

/// Request payload for `POST /api/v1/worker/comms/rooms/{room_id}/close`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerCloseCommsRoomRequest {
    #[serde(default)]
    pub summary: Option<String>,
}

/// Request payload for `PATCH /api/v1/teams/{team_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateTeamRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub lead_agent_id: Option<AgentId>,
    #[serde(default)]
    pub clear_lead_agent_id: bool,
}
