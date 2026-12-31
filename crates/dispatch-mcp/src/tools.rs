//! Strict JSON-Schema tool input types for all 15 `dispatch-mcp` MCP tools.
//!
//! Every struct uses `#[serde(deny_unknown_fields)]`, which causes `schemars` 1.x to emit
//! `"additionalProperties": false` and rejects unexpected arguments at deserialization time.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Input parameters for `dispatch_status` (no arguments accepted).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StatusParams {}

/// Input parameters for `dispatch_get_task_context`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetTaskContextParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
}

/// Input parameters for `dispatch_report_progress`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReportProgressParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Human-readable progress note to record with the heartbeat.
    pub note: String,
    /// Non-negative elapsed active execution seconds since the previous progress report.
    pub elapsed_secs_delta: i64,
    /// Optional active execution run identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
    /// Optional completion percentage in `0..=100`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub percent_complete: Option<u8>,
    /// Optional client-supplied idempotency key to deduplicate retried heartbeats without
    /// double-counting `elapsed_secs_delta`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<String>,
}

/// Input parameters for `dispatch_ask_question`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskQuestionParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Clarification question presented to the operator in the Decision Inbox.
    pub question: String,
    /// Optional concise title for the Decision Inbox card.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Optional list of suggested options.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    /// Optional active execution run identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
}

/// Input parameters for `dispatch_consult_agent`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConsultAgentParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Target addressable agent identifier within the caller's organization roster.
    pub target_agent_id: String,
    /// Concise subject for the consultation request.
    pub topic: String,
    /// Detailed context and question for the target agent.
    pub prompt: String,
    /// Optional list of action types required for delegated consultation authorization checks.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub required_actions: Vec<String>,
}

/// Target environment object used when narrowing a child ticket's policy scope.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolTargetEnvironment {
    /// Canonical lowercase environment name (e.g. `development`, `staging`, `production`).
    pub name: String,
    /// Operational tier: `development`, `staging`, or `production`.
    pub tier: String,
}

/// Narrowed policy scope optionally supplied when creating a child ticket.
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ToolPolicyScope {
    /// Allowed repositories formatted as `<owner>/<repo>`.
    #[serde(default)]
    pub repositories: Vec<String>,
    /// Allowed target environments with explicit operational tiers.
    #[serde(default)]
    pub environments: Vec<ToolTargetEnvironment>,
    /// Allowed canonical action names (e.g. `read_repo`, `push_code`, `open_pull_request`).
    #[serde(default)]
    pub actions: Vec<String>,
}

/// Input parameters for `dispatch_create_child_ticket`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateChildTicketParams {
    /// Parent ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Concise title for the child ticket.
    pub title: String,
    /// Detailed description for the child ticket.
    #[serde(default)]
    pub description: String,
    /// Ticket kind: `code` (default) or `non_code`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Optional agent identifier to assign the child ticket to (validated against org roster).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assigned_agent_id: Option<String>,
    /// Optional narrowed policy scope (must be a subset of the parent ticket/project scope).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<ToolPolicyScope>,
}

/// Input parameters for `dispatch_upload_artifact`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UploadArtifactParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Artifact retention category: `evidence` or `verbose_log`.
    pub category: String,
    /// Safe filename segment without path separators (e.g. `test-results.txt`).
    pub file_name: String,
    /// MIME content type (e.g. `text/plain`, `application/json`, `image/png`).
    pub content_type: String,
    /// Artifact body content (UTF-8 text or base64-encoded bytes when `encoding` is `base64`).
    pub body: String,
    /// Payload encoding: `utf8` (default) or `base64`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub encoding: Option<String>,
    /// Optional human-readable label recorded in artifact metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    /// Optional active execution run identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<String>,
}

/// Input parameters for `dispatch_report_pr`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReportPrParams {
    /// Ticket identifier assigned to the authenticated worker agent.
    pub ticket_id: String,
    /// Canonical repository identifier formatted as `<owner>/<repo>`.
    pub repository: String,
    /// Positive pull request number.
    pub pr_number: i64,
    /// Full 40-char (SHA-1) or 64-char (SHA-256) hexadecimal head commit SHA.
    pub head_sha: String,
    /// Target base branch name (e.g. `main`).
    pub base_branch: String,
    /// HTTPS pull request URL matching the declared repository and PR number.
    pub pr_url: String,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/progress`.
#[derive(Debug, Serialize)]
pub(crate) struct ProgressBody<'a> {
    pub note: &'a str,
    pub elapsed_secs_delta: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub percent_complete: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idempotency_key: Option<&'a str>,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/questions`.
#[derive(Debug, Serialize)]
pub(crate) struct AskQuestionBody<'a> {
    pub question: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub options: &'a Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<&'a str>,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/consultations`.
#[derive(Debug, Serialize)]
pub(crate) struct ConsultAgentBody<'a> {
    pub target_agent_id: &'a str,
    pub topic: &'a str,
    pub prompt: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub required_actions: &'a Vec<String>,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/child-tickets`.
#[derive(Debug, Serialize)]
pub(crate) struct CreateChildTicketBody<'a> {
    pub title: &'a str,
    pub description: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assigned_agent_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scope: Option<&'a ToolPolicyScope>,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/artifacts`.
#[derive(Debug, Serialize)]
pub(crate) struct UploadArtifactBody<'a> {
    pub category: &'a str,
    pub file_name: &'a str,
    pub content_type: &'a str,
    pub body: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub encoding: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub execution_id: Option<&'a str>,
}

/// Request payload serialized to `POST /api/v1/worker/tasks/{ticket_id}/pull-requests`.
#[derive(Debug, Serialize)]
pub(crate) struct ReportPrBody<'a> {
    pub repository: &'a str,
    pub pr_number: i64,
    pub head_sha: &'a str,
    pub base_branch: &'a str,
    pub pr_url: &'a str,
}

// ---------------------------------------------------------------------------
// Structured Agent-to-Agent Communication Room MCP Tools
// ---------------------------------------------------------------------------

/// Input parameters for `list_reachable_agents` (no arguments accepted).
#[derive(Debug, Clone, Default, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListReachableAgentsParams {}

/// Input parameters for `open_agent_room`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OpenAgentRoomParams {
    /// Concise room title describing the coordination goal.
    pub title: String,
    /// Optional detailed topic or context for the room.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
    /// Active participant agent IDs to include in the room (must be authorized under the org topology).
    pub participant_agent_ids: Vec<String>,
    /// Initial message opening the discussion.
    pub initial_message: String,
    /// Optional list of up to 3 participant agent IDs to `@mention` for immediate async reply turns.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentioned_agent_ids: Vec<String>,
    /// Optional parent `/chat` session ID to link with a jump chip (defaults to `DISPATCH_CHAT_SESSION_ID` when unset).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_chat_session_id: Option<String>,
    /// Optional product ID for context and escalation card routing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product_id: Option<String>,
    /// Optional project ID for context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_id: Option<String>,
    /// Optional ticket ID for context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ticket_id: Option<String>,
}

/// Input parameters for `post_room_message`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostRoomMessageParams {
    /// Communication room identifier (`room_*`).
    pub room_id: String,
    /// Message content to append to the room transcript.
    pub content: String,
    /// Optional list of up to 3 participant agent IDs to `@mention` for async follow-up turns.
    /// Omit when wrapping up so the room does not loop.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mentioned_agent_ids: Vec<String>,
}

/// Input parameters for `invite_to_room`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InviteToRoomParams {
    /// Communication room identifier (`room_*`).
    pub room_id: String,
    /// Active agent ID from the inviter's own team or reporting subtree to invite.
    pub agent_id: String,
}

/// Input parameters for `escalate_to_owner`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct EscalateToOwnerParams {
    /// Communication room identifier (`room_*`).
    pub room_id: String,
    /// Clear explanation of why human owner input is required.
    pub reason: String,
    /// Optional explicit decision question displayed in the Decision Inbox card.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub question: Option<String>,
    /// Optional suggested answer options (up to 8).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<String>,
    /// Optional recommended option matching one of `options`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recommended_option: Option<String>,
}

/// Input parameters for `close_agent_room`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CloseAgentRoomParams {
    /// Communication room identifier (`room_*`).
    pub room_id: String,
    /// Optional final closing summary message appended before closing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
}

/// Request payload serialized to `POST /api/v1/worker/comms/rooms`.
#[derive(Debug, Serialize)]
pub(crate) struct OpenAgentRoomBody<'a> {
    pub title: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<&'a str>,
    pub participant_agent_ids: &'a [String],
    pub initial_message: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mentioned_agent_ids: &'a Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub parent_chat_session_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub product_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub project_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ticket_id: Option<&'a str>,
}

/// Request payload serialized to `POST /api/v1/worker/comms/rooms/{room_id}/messages`.
#[derive(Debug, Serialize)]
pub(crate) struct PostRoomMessageBody<'a> {
    pub content: &'a str,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub mentioned_agent_ids: &'a Vec<String>,
}

/// Request payload serialized to `POST /api/v1/worker/comms/rooms/{room_id}/invite`.
#[derive(Debug, Serialize)]
pub(crate) struct InviteToRoomBody<'a> {
    pub agent_id: &'a str,
}

/// Request payload serialized to `POST /api/v1/worker/comms/rooms/{room_id}/escalate`.
#[derive(Debug, Serialize)]
pub(crate) struct EscalateToOwnerBody<'a> {
    pub reason: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub question: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub options: &'a Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommended_option: Option<&'a str>,
}

/// Request payload serialized to `POST /api/v1/worker/comms/rooms/{room_id}/close`.
#[derive(Debug, Serialize)]
pub(crate) struct CloseAgentRoomBody<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<&'a str>,
}

// ---------------------------------------------------------------------------
// Inline Agent Question MCP Tool (`ask_question`)
// ---------------------------------------------------------------------------

fn default_allow_custom_true() -> bool {
    true
}

/// Selectable option for an inline `ask_question` prompt.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskQuestionOptionInput {
    /// Optional stable option identifier (auto-assigned if omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Short human-readable option label.
    pub label: String,
    /// Optional clarifying description for this option.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Marks this option as the agent's recommended choice.
    #[serde(default)]
    pub recommended: bool,
}

/// Single prompt item for inline `ask_question`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AskQuestionPromptInput {
    /// Optional stable prompt identifier (auto-assigned if omitted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// Optional concise section heading displayed above the prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub header: Option<String>,
    /// Question text presented to the owner.
    pub prompt: String,
    /// Allow the owner to select multiple options when true.
    #[serde(default)]
    pub multi_select: bool,
    /// Allow the owner to enter a custom free-text response (default true).
    #[serde(default = "default_allow_custom_true")]
    pub allow_custom: bool,
    /// Optional list of up to 8 suggested answer options.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<AskQuestionOptionInput>,
}

/// Input parameters for inline `ask_question`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InlineAskQuestionParams {
    /// Concise summary title for this question group.
    pub title: String,
    /// Optional brief background context explaining why the decision is needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Between 1 and 6 structured questions for the owner.
    pub questions: Vec<AskQuestionPromptInput>,
    /// Optional comms room identifier (auto-filled from DISPATCH_COMMS_ROOM_ID in room-scoped mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub room_id: Option<String>,
    /// Optional chat session identifier (auto-filled from DISPATCH_CHAT_SESSION_ID in chat mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub chat_session_id: Option<String>,
}

/// Request payload serialized to `POST /api/v1/worker/questions`.
#[derive(Debug, Serialize)]
pub(crate) struct InlineAskQuestionBody<'a> {
    pub title: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<&'a str>,
    pub questions: &'a [AskQuestionPromptInput],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub room_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_session_id: Option<&'a str>,
}
