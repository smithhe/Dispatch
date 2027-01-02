//! Interactive agent chat session metadata, transcript, skills, and sub-agent DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ChatAutonomyMode, ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind,
    ChatSessionId, ChatSessionStatus, OrgId, ProductId, ProjectId, RuntimeKind, TicketId,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use super::ai::WorkspaceAiChatStatus;
use super::common::OwnerAgentStatus;
use super::questions::AgentQuestionItem;

/// Query filters for `GET /api/v1/chat/sessions`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ChatSessionListQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Filter chat sessions attached to a specific roster agent.
    #[param(value_type = Option<String>)]
    pub agent_id: Option<String>,
    /// Filter chat sessions by entity scope kind (`workspace`, `product`, `project`, or `ticket`).
    pub scope_kind: Option<ChatScopeKind>,
    /// Filter chat sessions attached to a specific product.
    #[param(value_type = Option<String>)]
    pub product_id: Option<String>,
    /// Filter chat sessions attached to a specific project.
    #[param(value_type = Option<String>)]
    pub project_id: Option<String>,
    /// Filter chat sessions attached to a specific ticket.
    #[param(value_type = Option<String>)]
    pub ticket_id: Option<String>,
    /// When `true`, include archived sessions alongside active sessions (default `false`).
    pub include_archived: Option<bool>,
}

/// Summary metadata for a persistent interactive agent chat session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentChatSessionSummary {
    pub id: ChatSessionId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub agent_name: String,
    pub agent_role: String,
    pub agent_runtime_kind: RuntimeKind,
    pub agent_status: OwnerAgentStatus,
    #[serde(default)]
    pub agent_chat_autonomy_mode: ChatAutonomyMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub autonomy_override: Option<ChatAutonomyMode>,
    #[serde(default)]
    pub effective_autonomy_mode: ChatAutonomyMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub agent_model: Option<String>,
    pub scope_kind: ChatScopeKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_id: Option<ProductId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_id: Option<TicketId>,
    pub title: String,
    pub pinned: bool,
    pub status: ChatSessionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub snoozed_until: Option<DateTime<Utc>>,
    #[serde(default)]
    pub last_read_seq: i64,
    #[serde(default)]
    pub latest_event_seq: i64,
    #[serde(default)]
    pub unread_count: u64,
    #[serde(default)]
    pub needs_attention: bool,
    /// Number of unresolved pending approval/decision cards linked to this chat session.
    #[serde(default)]
    pub pending_approval_count: u32,
    /// Number of unresolved pending inline questions linked to this chat session.
    #[serde(default)]
    pub pending_question_count: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub base_ref: Option<String>,
    #[serde(default)]
    pub worktree_active: bool,
    pub message_count: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_message_preview: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub last_message_at: DateTime<Utc>,
}

/// Single persisted message turn within an interactive agent chat session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentChatMessageItem {
    pub id: ChatMessageId,
    pub session_id: ChatSessionId,
    pub seq: i64,
    pub role: ChatMessageRole,
    pub content: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    pub status: ChatMessageStatus,
    pub created_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/chat/sessions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatSessionListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub sessions: Vec<AgentChatSessionSummary>,
}

/// Request body for `POST /api/v1/chat/sessions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateChatSessionRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub agent_id: AgentId,
    #[serde(default)]
    pub scope_kind: ChatScopeKind,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub ticket_id: Option<TicketId>,
    /// Optional human-readable title; auto-generated from agent and scope when omitted.
    #[serde(default)]
    pub title: Option<String>,
    /// Pin this session to the top of its scope list (default `false`).
    #[serde(default)]
    pub pinned: Option<bool>,
    /// Optional opt-in `<owner>/<repo>` binding to provision an isolated worktree & checkpoints.
    #[serde(default)]
    pub repository: Option<String>,
    /// Optional Git base ref for the opt-in worktree (defaults to `main`/`HEAD` when omitted).
    #[serde(default)]
    pub base_ref: Option<String>,
    /// Optional monotonic step-down autonomy override (must not exceed the agent's hired mode).
    #[serde(default)]
    pub autonomy_override: Option<ChatAutonomyMode>,
}

/// Query parameters for `GET /api/v1/chat/sessions/{session_id}`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ChatSessionDetailQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Optional page size (clamped to `1..=200`). When omitted alongside `before_seq`, returns full history.
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<usize>,
    /// Optional reverse-cursor message sequence (`seq < before_seq`, must be `> 0`).
    #[param(minimum = 1)]
    pub before_seq: Option<i64>,
}

/// Query parameters for `GET /api/v1/chat/skills`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ChatSkillsQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Optional chat session identifier used to prioritize skills inside the session's worktree.
    #[param(value_type = Option<String>)]
    pub session_id: Option<String>,
}

/// Current context-window token telemetry for a chat session.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct ChatContextUsage {
    pub used_tokens: u64,
    pub max_tokens: u64,
    pub percent_used: f32,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub compacted_at: Option<DateTime<Utc>>,
}

/// Execution status of a sub-agent delegated within a chat session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChatSubAgentStatus {
    Running,
    Completed,
    Failed,
}

/// Sub-agent activity entry folded from `sub_agent_updated` chat events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatSubAgentItem {
    pub id: String,
    pub role: String,
    pub status: ChatSubAgentStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub summary: Option<String>,
    pub started_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub completed_at: Option<DateTime<Utc>>,
}

/// Built-in slash command descriptor returned by `GET /api/v1/chat/skills`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatSlashCommandSummary {
    pub name: String,
    pub description: String,
}

/// Source category for a discovered `SKILL.md` skill entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ChatSkillSource {
    Configured,
    Workspace,
    User,
}

/// Secret-free skill descriptor discovered from `SKILL.md` frontmatter.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatSkillSummary {
    pub name: String,
    pub description: String,
    pub source: ChatSkillSource,
}

/// Response returned by `GET /api/v1/chat/skills`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ChatSkillsCatalogResponse {
    pub commands: Vec<ChatSlashCommandSummary>,
    pub skills: Vec<ChatSkillSummary>,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/compact`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct CompactChatSessionResponse {
    pub session: AgentChatSessionSummary,
    pub context_usage: ChatContextUsage,
}

/// Session metadata paired with its ordered message transcript returned by
/// `POST /api/v1/chat/sessions` and `GET /api/v1/chat/sessions/{session_id}`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct AgentChatSessionDetailResponse {
    pub session: AgentChatSessionSummary,
    pub messages: Vec<AgentChatMessageItem>,
    /// `true` when older messages exist prior to `oldest_seq`.
    #[serde(default)]
    pub has_more: bool,
    /// Sequence number of the earliest message included in `messages`, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub oldest_seq: Option<i64>,
    /// Optional context-window token telemetry folded from session events.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub context_usage: Option<ChatContextUsage>,
    /// Sub-agent activity entries folded from session events.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sub_agents: Vec<ChatSubAgentItem>,
    /// Inline agent questions asked in this session (or bridged from child comms rooms).
    #[serde(default)]
    pub questions: Vec<AgentQuestionItem>,
}

/// Request body for `PATCH /api/v1/chat/sessions/{session_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateChatSessionRequest {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub pinned: Option<bool>,
    #[serde(default)]
    pub status: Option<ChatSessionStatus>,
    /// Optional snooze-until timestamp.
    #[serde(default)]
    pub snoozed_until: Option<DateTime<Utc>>,
    /// Set `true` to clear an existing `snoozed_until` timestamp.
    #[serde(default)]
    pub clear_snoozed_until: bool,
    /// Optional attention flag update.
    #[serde(default)]
    pub needs_attention: Option<bool>,
    /// Optional monotonic step-down autonomy override (never escalates above agent mode).
    #[serde(default)]
    pub autonomy_override: Option<ChatAutonomyMode>,
    /// Set `true` to clear a session-level `autonomy_override`.
    #[serde(default)]
    pub clear_autonomy_override: bool,
}

/// Request body for `POST /api/v1/chat/sessions/{session_id}/messages`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PostChatMessageRequest {
    pub content: String,
}

/// Response returned by `POST /api/v1/chat/sessions/{session_id}/messages`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PostChatMessageResponse {
    pub session: AgentChatSessionSummary,
    pub owner_message: AgentChatMessageItem,
    pub agent_message: AgentChatMessageItem,
    pub assistant_status: WorkspaceAiChatStatus,
}
