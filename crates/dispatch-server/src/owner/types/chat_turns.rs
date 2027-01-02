//! Live harness-backed chat turn execution, approvals, events, checkpoints, and stream DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ChatMessageId, ChatSessionId, ChatTurnId, ChatTurnMode, ChatTurnStatus, DecisionCardId, OrgId,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::{IntoParams, ToSchema};

use crate::runtime::HarnessProviderDescriptor;

use super::chat_sessions::{AgentChatMessageItem, AgentChatSessionSummary};

/// Response returned by `GET /api/v1/chat/providers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatProvidersResponse {
    pub providers: Vec<HarnessProviderDescriptor>,
}

/// Single durable chat turn returned by `/api/v1/chat/sessions/{session_id}/turns*`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentChatTurnItem {
    pub id: ChatTurnId,
    pub session_id: ChatSessionId,
    pub turn_seq: i64,
    pub mode: ChatTurnMode,
    pub status: ChatTurnStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub owner_message_id: Option<ChatMessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub agent_message_id: Option<ChatMessageId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub checkpoint_ref: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub error_summary: Option<String>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub started_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Query parameters for `GET /api/v1/chat/sessions/{session_id}/turns`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ChatTurnListQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Optional page size (clamped to `1..=200`). When omitted alongside `before_turn_seq`, returns full history.
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<usize>,
    /// Optional reverse-cursor turn sequence (`turn_seq < before_turn_seq`, must be `> 0`).
    #[param(minimum = 1)]
    pub before_turn_seq: Option<i64>,
}

/// Response returned by `GET /api/v1/chat/sessions/{session_id}/turns`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatTurnListResponse {
    pub session_id: ChatSessionId,
    pub turns: Vec<AgentChatTurnItem>,
    /// `true` when older turns exist prior to `oldest_turn_seq`.
    #[serde(default)]
    pub has_more: bool,
    /// Sequence number of the earliest turn included in `turns`, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub oldest_turn_seq: Option<i64>,
}

/// Request body for `POST /api/v1/chat/sessions/{session_id}/turns`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateChatTurnRequest {
    pub content: String,
    #[serde(default)]
    pub mode: ChatTurnMode,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/turns` (`202 Accepted`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct CreateChatTurnResponse {
    pub session: AgentChatSessionSummary,
    pub turn: AgentChatTurnItem,
    pub owner_message: AgentChatMessageItem,
}

/// Optional request body for `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct InterruptChatTurnRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Request payload for `POST /api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResolveChatApprovalRequest {
    pub approve: bool,
    #[serde(default)]
    pub note: Option<String>,
    #[serde(default)]
    pub org_id: Option<String>,
}

/// Response payload for `POST /api/v1/chat/sessions/{session_id}/approvals/{decision_card_id}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResolveChatApprovalResponse {
    pub session_id: ChatSessionId,
    pub decision_card_id: DecisionCardId,
    pub approved: bool,
    pub resolution: String,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/interrupt`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InterruptChatTurnResponse {
    pub turn: AgentChatTurnItem,
    pub interrupt_requested: bool,
}

/// Request body for `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SteerChatTurnRequest {
    pub content: String,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/turns/{turn_id}/steer`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SteerChatTurnResponse {
    pub session: AgentChatSessionSummary,
    pub target_turn_id: ChatTurnId,
    pub steer_turn: AgentChatTurnItem,
    pub owner_message: AgentChatMessageItem,
    pub delivered: bool,
}

/// Query parameters for `GET /api/v1/chat/sessions/{session_id}/events`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ChatEventsListQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Return only events with strictly greater sequence (`seq > since_seq`, default `0`).
    #[param(minimum = 0)]
    pub since_seq: Option<i64>,
    /// When `true`, omit historical `delta_text` events belonging to terminal turns while retaining
    /// `delta_text` events for any currently active (`queued` / `running`) turn and preserving true `latest_seq`.
    #[serde(default)]
    pub exclude_deltas: Option<bool>,
}

/// Query parameters for SSE stream and WebSocket stream endpoints.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ChatEventsQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Return only events with strictly greater sequence (`seq > since_seq`, default `0`).
    #[param(minimum = 0)]
    pub since_seq: Option<i64>,
}

/// Single ordered event persisted in `agent_chat_events` and streamed over SSE / WebSocket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentChatEventItem {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub seq: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<ChatTurnId>,
    pub event_type: String,
    pub payload: Value,
    pub created_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/chat/sessions/{session_id}/events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatEventsListResponse {
    pub session_id: ChatSessionId,
    pub events: Vec<AgentChatEventItem>,
    pub latest_seq: i64,
}

/// Request body for `POST /api/v1/chat/sessions/{session_id}/read`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct MarkChatSessionReadRequest {
    /// Optional explicit sequence cursor; defaults to the session's latest event sequence.
    #[serde(default)]
    #[schema(minimum = 0)]
    pub read_seq: Option<i64>,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/read`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct MarkChatSessionReadResponse {
    pub session: AgentChatSessionSummary,
}

/// Bounded, secret-redacted unified diff for a turn checkpoint returned by
/// `GET /api/v1/chat/sessions/{session_id}/turns/{turn_id}/diff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatTurnDiffResponse {
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub checkpoint_ref: String,
    pub base_ref: String,
    pub stat: String,
    pub unified_diff: String,
    pub truncated: bool,
    pub redaction_applied: bool,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/checkpoints/{turn_id}/rollback`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RollbackChatCheckpointResponse {
    pub session: AgentChatSessionSummary,
    pub turn_id: ChatTurnId,
    pub checkpoint_ref: String,
    pub restored_commit_sha: String,
    pub audit_event_seq: i64,
}

/// Org-level chat thread status / attention / unread update emitted over `GET /api/v1/chat/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OrgChatStreamEvent {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub kind: String,
    pub needs_attention: bool,
    /// Number of unresolved pending approval/decision cards linked to this chat session.
    #[serde(default)]
    pub pending_approval_count: u32,
    /// Number of unresolved pending inline questions linked to this chat session.
    #[serde(default)]
    pub pending_question_count: u32,
    pub last_read_seq: i64,
    pub latest_event_seq: i64,
    #[serde(default)]
    pub unread_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub snoozed_until: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<ChatTurnId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_status: Option<ChatTurnStatus>,
    /// All currently active (`running` and `queued`) turn identifiers for this session
    /// (populated on `session_snapshot` hydration).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_turn_ids: Vec<ChatTurnId>,
    pub timestamp: DateTime<Utc>,
}
