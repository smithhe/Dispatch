//! Decision Inbox list, card detail, follow-up, and resolution DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ChatSessionId, DecisionCardId, ExecutionId, OrgId, ProductId, ProjectId, Sha256Digest,
    TargetEnvironment, TerminalOutcome, TicketId, TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

/// Status filter accepted by `GET /api/v1/inbox`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InboxStatusFilter {
    #[default]
    Pending,
    Resolved,
    All,
}

/// Lifecycle status of an individual Decision Inbox card.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InboxCardStatus {
    Pending,
    Resolved,
}

/// Canonical Decision Inbox card categories exposed by the owner API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OwnerDecisionCardKind {
    ClarificationQuestion,
    PlanActionApproval,
    InfraExactPlanApproval,
    EscalationHoldResolution,
}

/// Explicit human owner action accepted by `POST /api/v1/inbox/{card_id}/resolve`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InboxResolutionAction {
    Accept,
    ChooseAlternative,
    RequestChanges,
    AskQuestion,
}

/// Query filters for `GET /api/v1/inbox`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct InboxListQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Filter by card status (`pending`, `resolved`, or `all`; defaults to `pending`).
    pub status: Option<InboxStatusFilter>,
    /// Filter by decision card kind.
    pub kind: Option<OwnerDecisionCardKind>,
    /// Filter by product identifier.
    #[param(value_type = Option<String>)]
    pub product_id: Option<String>,
    /// Filter by project identifier.
    #[param(value_type = Option<String>)]
    pub project_id: Option<String>,
}

/// Secret-free evidence or artifact reference rendered on a Decision Inbox card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InboxEvidenceItem {
    pub label: String,
    pub kind: String,
    pub reference: String,
}

/// Recorded follow-up question added by the owner while keeping a Decision Card pending.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InboxFollowUpQuestion {
    pub asked_by: String,
    pub question: String,
    pub asked_at: DateTime<Utc>,
}

/// Recorded human resolution summary for a resolved Decision Inbox card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InboxResolutionSummary {
    pub action: InboxResolutionAction,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub selected_option: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub resolved_by: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Human-action-only Decision Inbox card with structured decision context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InboxCardItem {
    pub id: DecisionCardId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_id: Option<TicketId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_stage: Option<TicketStage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub requested_by: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub requested_by_name: Option<String>,
    pub title: String,
    pub kind: OwnerDecisionCardKind,
    pub status: InboxCardStatus,
    pub why_you: String,
    pub recommendation: String,
    pub evidence: Vec<InboxEvidenceItem>,
    pub impact: String,
    pub after_your_answer: String,
    pub options: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub target_environment: Option<TargetEnvironment>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub repository: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub plan_sha256: Option<Sha256Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub execution_id: Option<ExecutionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<dispatch_core::RoomId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub source_kind: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub question_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub deep_link_url: Option<String>,
    pub is_unknown_outcome_hold: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub follow_up_questions: Vec<InboxFollowUpQuestion>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub resolution: Option<InboxResolutionSummary>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Response returned by `GET /api/v1/inbox`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct InboxListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub cards: Vec<InboxCardItem>,
    pub pending_count: u64,
    pub resolved_count: u64,
    pub total: u64,
}

/// Request body for `POST /api/v1/inbox/{card_id}/resolve`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct ResolveInboxCardRequest {
    pub action: InboxResolutionAction,
    /// Required when `action == choose_alternative`; must match one of the card's `options`.
    #[serde(default)]
    pub selected_option: Option<String>,
    /// Required when `action` is `request_changes` or `ask_question`; optional otherwise.
    #[serde(default)]
    pub note: Option<String>,
    /// Optional explicit confirmed terminal outcome when reconciling an unknown-outcome hold card.
    #[serde(default)]
    pub terminal_outcome: Option<TerminalOutcome>,
}

/// Response returned by `POST /api/v1/inbox/{card_id}/resolve`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResolveInboxCardResponse {
    pub card: InboxCardItem,
    pub answered_questions: u64,
    pub ticket_unblocked: bool,
    /// Present for comms-room escalation cards: `true` when the resolution was delivered to the
    /// linked comms room (or cleanly skipped because the room was already closed or moved on to
    /// a newer escalation), or `false` if a transient backend error prevented delivery after
    /// bounded retries. Omitted when the card is not linked to a comms room or the resolution is
    /// superseded/expired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_delivered: Option<bool>,
}
