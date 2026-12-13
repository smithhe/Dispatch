//! Request, query, and response schemas for authenticated owner workspace HTTP endpoints.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, AgentStatus, BlockerState, DecisionCardId, ExecutionGuardrails, ExecutionId,
    ExecutionOutcome, GitCommitSha, GoalGuardrailStatus, GoalGuardrails, GoalId, GoalUsage, OrgId,
    ProjectId, RuntimeKind, StopScope, TicketId, TicketKind, TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::db::{BoardLayoutMode, GoalStatus, PendingQuestionStatus, SavedViewFilters};

/// Optional organization scope query parameter accepted by owner workspace endpoints.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OrgScopeQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
}

/// Query filters for `GET /api/v1/tickets`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct TicketListQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Filter tickets belonging to a specific project.
    #[param(value_type = Option<String>)]
    pub project_id: Option<String>,
    /// Filter tickets belonging to a specific goal.
    #[param(value_type = Option<String>)]
    pub goal_id: Option<String>,
    /// Filter tickets currently in a canonical workflow stage.
    pub stage: Option<TicketStage>,
    /// Filter tickets assigned to a specific agent.
    #[param(value_type = Option<String>)]
    pub agent_id: Option<String>,
    /// Filter tickets by kind (`code` or `non_code`).
    pub kind: Option<TicketKind>,
    /// Restrict results to tickets in the `blocked` stage.
    pub blocked_only: Option<bool>,
    /// Case-insensitive substring query matching ticket ID, title, description, or blocker details.
    pub q: Option<String>,
}

/// Query parameters for `GET /api/v1/search`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct WorkspaceSearchQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Non-empty search text matched across tickets, goals, projects, and agents.
    pub q: Option<String>,
    /// Optional maximum number of matches returned per entity category (1..=50, default 20).
    #[param(minimum = 1, maximum = 50)]
    pub limit: Option<usize>,
}

/// Goal lifecycle status exposed in owner workspace API payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OwnerGoalStatus {
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl From<GoalStatus> for OwnerGoalStatus {
    fn from(value: GoalStatus) -> Self {
        match value {
            GoalStatus::Active => Self::Active,
            GoalStatus::Paused => Self::Paused,
            GoalStatus::Completed => Self::Completed,
            GoalStatus::Cancelled => Self::Cancelled,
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

/// Live presence state derived for an agent in Agent Pulse.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentPresenceState {
    Busy,
    Idle,
    Offline,
}

/// Pending question status exposed in ticket detail payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum OwnerQuestionStatus {
    Pending,
    Answered,
    Dismissed,
    Expired,
}

impl From<PendingQuestionStatus> for OwnerQuestionStatus {
    fn from(value: PendingQuestionStatus) -> Self {
        match value {
            PendingQuestionStatus::Pending => Self::Pending,
            PendingQuestionStatus::Answered => Self::Answered,
            PendingQuestionStatus::Dismissed => Self::Dismissed,
            PendingQuestionStatus::Expired => Self::Expired,
        }
    }
}

/// Ticket count for a single canonical workflow stage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StageCount {
    pub stage: TicketStage,
    pub count: u64,
}

/// Severity level for Dashboard Attention Required items.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttentionSeverity {
    High,
    Medium,
}

/// Category of item surfaced in Dashboard Attention Required.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AttentionItemKind {
    BlockedTicket,
    PendingDecision,
    PendingQuestion,
    ExecutionHold,
    StopControl,
}

/// Individual attention item surfaced in `GET /api/v1/dashboard`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AttentionItem {
    pub id: String,
    pub kind: AttentionItemKind,
    pub severity: AttentionSeverity,
    pub title: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_id: Option<ProjectId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub goal_id: Option<GoalId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub ticket_id: Option<TicketId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub decision_card_id: Option<DecisionCardId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub created_at: Option<DateTime<Utc>>,
}

/// Summary counts and top actionable items for the Dashboard Attention Required panel.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DashboardAttentionSummary {
    pub total_attention_count: u64,
    pub blocked_tickets: u64,
    pub pending_decisions: u64,
    pub pending_questions: u64,
    pub active_holds: u64,
    pub stopped_tickets: u64,
    pub stopped_goals: u64,
    pub items: Vec<AttentionItem>,
}

/// Per-runtime distribution across Dispatch's three first-class execution runtimes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RuntimePulseSummary {
    pub runtime: RuntimeKind,
    pub total: u64,
    pub online: u64,
    pub busy: u64,
    pub idle: u64,
    pub offline: u64,
}

/// Active or held execution summary surfaced in Agent Pulse.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ActiveExecutionSummary {
    pub execution_id: ExecutionId,
    pub ticket_id: TicketId,
    pub ticket_title: String,
    pub goal_id: GoalId,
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

/// Agent presence summary across the organization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentPulseSummary {
    pub total_agents: u64,
    pub online: u64,
    pub busy: u64,
    pub idle: u64,
    pub offline: u64,
    pub by_runtime: Vec<RuntimePulseSummary>,
    pub active_executions: Vec<ActiveExecutionSummary>,
}

/// Active goal summary paired with guardrail ceilings and ticket completion progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DashboardGoalSummary {
    pub id: GoalId,
    pub project_id: ProjectId,
    pub title: String,
    pub description: String,
    pub status: OwnerGoalStatus,
    pub usage: GoalUsage,
    pub guardrails: GoalGuardrails,
    pub guardrail_status: GoalGuardrailStatus,
    pub total_tickets: u64,
    pub done_tickets: u64,
    pub blocked_tickets: u64,
    pub in_progress_tickets: u64,
    pub stopped: bool,
    pub updated_at: DateTime<Utc>,
}

/// Project summary exposed for workspace navigation and filter selectors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProjectSummary {
    pub project_id: ProjectId,
    pub allowed_repositories: Vec<String>,
    pub execution_guardrails: ExecutionGuardrails,
    pub goal_guardrails: GoalGuardrails,
    pub goal_count: u64,
    pub ticket_count: u64,
}

/// Agent summary exposed for Agent Pulse and board filter selectors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerAgentSummary {
    pub id: AgentId,
    pub name: String,
    pub role: String,
    pub runtime: RuntimeKind,
    pub status: OwnerAgentStatus,
    pub presence: AgentPresenceState,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_ticket_id: Option<TicketId>,
}

/// Response returned by `GET /api/v1/dashboard`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DashboardResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_name: Option<String>,
    pub attention: DashboardAttentionSummary,
    pub agent_pulse: AgentPulseSummary,
    pub active_goals: Vec<DashboardGoalSummary>,
    pub stage_counts: Vec<StageCount>,
    pub projects: Vec<OwnerProjectSummary>,
    pub agents: Vec<OwnerAgentSummary>,
}

/// Ticket card summary returned by list, create, update, and detail endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerTicketSummary {
    pub id: TicketId,
    pub org_id: OrgId,
    pub project_id: ProjectId,
    pub goal_id: GoalId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub goal_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub parent_ticket_id: Option<TicketId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_runtime: Option<RuntimeKind>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub linear_issue_id: Option<String>,
    pub title: String,
    pub description: String,
    pub kind: TicketKind,
    pub stage: TicketStage,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub blocker: Option<BlockerState>,
    pub stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_execution_outcome: Option<ExecutionOutcome>,
    pub pending_question_count: u64,
    pub child_ticket_count: u64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/tickets`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub tickets: Vec<OwnerTicketSummary>,
    pub stage_counts: Vec<StageCount>,
    pub total: u64,
}

/// Request body for `POST /api/v1/tickets` (`+ Quick Add`).
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateTicketRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub project_id: ProjectId,
    pub goal_id: GoalId,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub kind: Option<TicketKind>,
    /// Initial workflow stage (`backlog` or `ready`; defaults to `backlog`).
    #[serde(default)]
    pub stage: Option<TicketStage>,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(default)]
    pub parent_ticket_id: Option<TicketId>,
}

/// Blocker details supplied when moving a ticket into `Blocked` or updating an active blocker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct BlockerInput {
    pub reason: String,
    pub owner: String,
    pub next_action: String,
}

/// Request body for `PATCH /api/v1/tickets/{ticket_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateTicketRequest {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    /// Set `true` to unassign the currently assigned agent.
    #[serde(default)]
    pub clear_assigned_agent: bool,
    #[serde(default)]
    pub stage: Option<TicketStage>,
    #[serde(default)]
    pub blocker: Option<BlockerInput>,
    #[serde(default)]
    pub verified: Option<bool>,
    #[serde(default)]
    pub pr_merged: Option<bool>,
}

/// Request body for `POST /api/v1/tickets/{ticket_id}/stage`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct TransitionTicketStageRequest {
    /// Target stage. When omitted on a `Blocked` ticket, restores its recorded `prior_stage`.
    #[serde(default)]
    pub target_stage: Option<TicketStage>,
    /// Required non-empty blocker metadata when `target_stage` is `blocked`.
    #[serde(default)]
    pub blocker: Option<BlockerInput>,
    /// Verification confirmation required when transitioning to `done`.
    #[serde(default)]
    pub verified: Option<bool>,
    /// Pull request merge confirmation required when transitioning a `code` ticket to `done`.
    #[serde(default)]
    pub pr_merged: Option<bool>,
}

/// Request body for `POST /api/v1/tickets/{ticket_id}/stop`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct StopTicketRequest {
    /// Reason recorded on the durable `StopControl` entry.
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response returned by `POST /api/v1/tickets/{ticket_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StopTicketResponse {
    pub ticket_id: TicketId,
    pub scope: StopScope,
    pub reason: String,
    pub affected_executions: u64,
    pub stopped_at: DateTime<Utc>,
}

/// Execution run entry displayed in `GET /api/v1/tickets/{ticket_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketExecutionItem {
    pub execution_id: ExecutionId,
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
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub reconciliation_note: Option<String>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub finished_at: Option<DateTime<Utc>>,
}

/// Clarification question displayed in `GET /api/v1/tickets/{ticket_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketPendingQuestionItem {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub decision_card_id: Option<DecisionCardId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub asked_by: Option<AgentId>,
    pub question: String,
    pub options: Vec<String>,
    pub status: OwnerQuestionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answered_by: Option<String>,
    pub created_at: DateTime<Utc>,
}

/// Evaluated status of a pull-request review gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ReviewGateStatusKind {
    Approved,
    ChangesRequested,
    PendingApprovals,
}

/// Pull request review gate summary displayed in `GET /api/v1/tickets/{ticket_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketReviewGateItem {
    pub repository: String,
    pub pr_number: i64,
    pub author: String,
    pub head_sha: GitCommitSha,
    pub head_generation: i64,
    pub required_approvals: i32,
    pub current_approvals: u64,
    pub block_on_request_changes: bool,
    pub status: ReviewGateStatusKind,
}

/// Active stop control affecting a ticket (either directly, via an ancestor ticket, or via its goal).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TicketStopControlItem {
    pub scope: StopScope,
    pub target_id: String,
    pub reason: String,
}

/// Full ticket detail response returned by `GET /api/v1/tickets/{ticket_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerTicketDetailResponse {
    pub ticket: OwnerTicketSummary,
    pub executions: Vec<TicketExecutionItem>,
    pub pending_questions: Vec<TicketPendingQuestionItem>,
    pub review_gates: Vec<TicketReviewGateItem>,
    pub stop_controls: Vec<TicketStopControlItem>,
    pub child_tickets: Vec<OwnerTicketSummary>,
}

/// Ticket match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchTicketHit {
    pub id: TicketId,
    pub project_id: ProjectId,
    pub goal_id: GoalId,
    pub title: String,
    pub stage: TicketStage,
    pub kind: TicketKind,
}

/// Goal match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchGoalHit {
    pub id: GoalId,
    pub project_id: ProjectId,
    pub title: String,
    pub status: OwnerGoalStatus,
}

/// Project match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchProjectHit {
    pub project_id: ProjectId,
    pub allowed_repositories: Vec<String>,
}

/// Agent match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchAgentHit {
    pub id: AgentId,
    pub name: String,
    pub role: String,
    pub runtime: RuntimeKind,
    pub status: OwnerAgentStatus,
}

/// Response returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceSearchResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub query: String,
    pub tickets: Vec<SearchTicketHit>,
    pub goals: Vec<SearchGoalHit>,
    pub projects: Vec<SearchProjectHit>,
    pub agents: Vec<SearchAgentHit>,
}

/// Persisted board saved view exposed via `/api/v1/saved-views`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewItem {
    pub id: String,
    pub org_id: OrgId,
    pub name: String,
    pub layout: BoardLayoutMode,
    pub filters: SavedViewFilters,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/saved-views`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SavedViewListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub views: Vec<SavedViewItem>,
}

/// Request body for `POST /api/v1/saved-views`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateSavedViewRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub name: String,
    #[serde(default)]
    pub layout: BoardLayoutMode,
    #[serde(default)]
    pub filters: SavedViewFilters,
}

/// Response returned by `DELETE /api/v1/saved-views/{view_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DeleteSavedViewResponse {
    pub view_id: String,
    pub deleted: bool,
}
