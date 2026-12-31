//! Request, query, and response schemas for authenticated owner workspace HTTP endpoints.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, AgentId, AgentStatus, BlockerState, ChatAutonomyMode, ChatMessageId,
    ChatMessageRole, ChatMessageStatus, ChatScopeKind, ChatSessionId, ChatSessionStatus,
    ChatTurnId, ChatTurnMode, ChatTurnStatus, CredentialId, DecisionCardId, ExecutionGuardrails,
    ExecutionId, ExecutionOutcome, GitCommitSha, HostId, ObjectStoreBackend, OrgId, ProductId,
    ProductStatus, ProjectGuardrailStatus, ProjectGuardrails, ProjectId, ProjectUsage, RoomId,
    RuntimeKind, Sha256Digest, StopScope, TargetEnvironment, TeamId, TerminalOutcome, TicketId,
    TicketKind, TicketStage,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use utoipa::{IntoParams, ToSchema};

use crate::db::{BoardLayoutMode, PendingQuestionStatus, ProjectStatus, SavedViewFilters};
use crate::hosts::{AgentHarnessAuthStatus, HostConnectionStatus, HostKind};
use crate::runtime::HarnessProviderDescriptor;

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

/// Query filters for `GET /api/v1/tickets`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct TicketListQuery {
    /// Optional organization identifier. Defaults to the primary organization when omitted.
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    /// Filter tickets belonging to a specific product.
    #[param(value_type = Option<String>)]
    pub product_id: Option<String>,
    /// Filter tickets belonging to a specific project.
    #[param(value_type = Option<String>)]
    pub project_id: Option<String>,
    /// Filter tickets currently in a canonical workflow stage.
    pub stage: Option<TicketStage>,
    /// Filter tickets assigned to a specific agent.
    #[param(value_type = Option<String>)]
    pub agent_id: Option<String>,
    /// Filter tickets by kind (`code` or `non_code`).
    pub kind: Option<TicketKind>,
    /// Restrict results to tickets in the `blocked` stage.
    pub blocked_only: Option<bool>,
    /// Include tickets belonging to completed or cancelled projects.
    /// Defaults to `false` unless an explicit `project_id` filter is provided.
    pub include_completed: Option<bool>,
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
    /// Non-empty search text matched across tickets, projects, products, and agents.
    pub q: Option<String>,
    /// Optional maximum number of matches returned per entity category (1..=50, default 20).
    #[param(minimum = 1, maximum = 50)]
    pub limit: Option<usize>,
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
    pub stopped_projects: u64,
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
    #[serde(default)]
    pub active_activities: Vec<LiveActivitySummary>,
}

/// Active project summary paired with guardrail ceilings and ticket completion progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DashboardProjectSummary {
    pub id: ProjectId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub title: String,
    pub description: String,
    pub status: OwnerProjectStatus,
    pub usage: ProjectUsage,
    pub guardrails: ProjectGuardrails,
    pub guardrail_status: ProjectGuardrailStatus,
    pub total_tickets: u64,
    pub done_tickets: u64,
    pub blocked_tickets: u64,
    pub in_progress_tickets: u64,
    pub stopped: bool,
    pub updated_at: DateTime<Utc>,
}

/// Product summary exposed for workspace navigation and filter selectors.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProductSummary {
    pub product_id: ProductId,
    pub name: String,
    pub slug: String,
    pub description: String,
    pub status: ProductStatus,
    pub allowed_repositories: Vec<String>,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    pub project_count: u64,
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
    #[serde(default)]
    pub chat_autonomy_mode: ChatAutonomyMode,
    pub presence: AgentPresenceState,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_ticket_id: Option<TicketId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_activity_kind: Option<LiveActivityKind>,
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
    pub active_projects: Vec<DashboardProjectSummary>,
    pub stage_counts: Vec<StageCount>,
    pub products: Vec<OwnerProductSummary>,
    pub agents: Vec<OwnerAgentSummary>,
}

/// Ticket card summary returned by list, create, update, and detail endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerTicketSummary {
    pub id: TicketId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub project_id: ProjectId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_title: Option<String>,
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
    pub product_id: ProductId,
    pub project_id: ProjectId,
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

/// Response returned by `DELETE /api/v1/tickets/{ticket_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResumeTicketResponse {
    pub ticket_id: TicketId,
    pub resumed: bool,
    pub resumed_at: DateTime<Utc>,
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

/// Active stop control affecting a ticket (either directly, via an ancestor ticket, or via its project).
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
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub project_id: ProjectId,
    pub title: String,
    pub stage: TicketStage,
    pub kind: TicketKind,
}

/// Project match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchProjectHit {
    pub id: ProjectId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub title: String,
    pub status: OwnerProjectStatus,
}

/// Product match returned by `GET /api/v1/search`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SearchProductHit {
    pub product_id: ProductId,
    pub name: String,
    pub slug: String,
    pub status: ProductStatus,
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
    pub projects: Vec<SearchProjectHit>,
    pub products: Vec<SearchProductHit>,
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

// ---------------------------------------------------------------------------
// Decision Inbox (`/api/v1/inbox/*`)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Agents & Teams (`/api/v1/agents*`)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Projects & Schedules (`/api/v1/projects*`, `/api/v1/routines*`)
// ---------------------------------------------------------------------------

/// Query filters for `GET /api/v1/projects`.
#[derive(Debug, Default, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ProjectListQuery {
    #[param(value_type = Option<String>)]
    pub org_id: Option<String>,
    #[param(value_type = Option<String>)]
    pub product_id: Option<String>,
    pub status: Option<OwnerProjectStatus>,
}

/// Effective policy scope summary rendered on Projects and Products.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PolicyScopeSummary {
    pub allowed_repositories: Vec<String>,
    pub allowed_environments: Vec<TargetEnvironment>,
    pub allowed_actions: Vec<ActionType>,
    pub inherited_from_product: bool,
}

/// Project detail entry returned by `GET /api/v1/projects` and `POST /api/v1/projects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProjectDetail {
    pub id: ProjectId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub product_name: Option<String>,
    pub title: String,
    pub description: String,
    pub status: OwnerProjectStatus,
    pub scope: PolicyScopeSummary,
    pub usage: ProjectUsage,
    pub guardrails: ProjectGuardrails,
    pub guardrail_status: ProjectGuardrailStatus,
    pub total_tickets: u64,
    pub done_tickets: u64,
    pub blocked_tickets: u64,
    pub in_progress_tickets: u64,
    pub stopped: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub stop_reason: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/projects`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProjectListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub projects: Vec<OwnerProjectDetail>,
}

/// Request body for `POST /api/v1/projects`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateProjectRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub product_id: ProductId,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
    /// Optional repository subset narrowing the product's `allowed_repositories`.
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Optional environment subset narrowing the product's `allowed_environments`.
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    /// Optional action subset narrowing the product's `allowed_actions`.
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    /// Optional guardrail ceiling (must not exceed the product's configured project guardrails).
    #[serde(default)]
    pub guardrails: Option<ProjectGuardrails>,
}

/// Request body for `POST /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct StopProjectRequest {
    #[serde(default)]
    pub reason: Option<String>,
}

/// Response returned by `POST /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StopProjectResponse {
    pub project_id: ProjectId,
    pub scope: StopScope,
    pub reason: String,
    pub affected_executions: u64,
    pub stopped_at: DateTime<Utc>,
}

/// Response returned by `DELETE /api/v1/projects/{project_id}/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ResumeProjectResponse {
    pub project_id: ProjectId,
    pub resumed: bool,
    pub resumed_at: DateTime<Utc>,
}

/// Recurring schedule routine entry returned by `/api/v1/routines*`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerRoutineItem {
    pub id: String,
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
    pub assigned_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_name: Option<String>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    pub enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub last_run_at: Option<DateTime<Utc>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub next_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Response returned by `GET /api/v1/routines`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct RoutineListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub routines: Vec<OwnerRoutineItem>,
}

/// Request body for `POST /api/v1/routines`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct CreateRoutineRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub product_id: ProductId,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    #[serde(default)]
    pub enabled: Option<bool>,
}

/// Request body for `PATCH /api/v1/routines/{routine_id}`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct UpdateRoutineRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub schedule_cron: Option<String>,
    #[serde(default)]
    pub prompt_template: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub clear_project_id: bool,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(default)]
    pub clear_assigned_agent_id: bool,
}

// ---------------------------------------------------------------------------
// Products & Settings (`/api/v1/products*`, `/api/v1/settings*`)
// ---------------------------------------------------------------------------

/// First-class Product summary with identity, work rollups, and attached safety policy returned
/// by `GET /api/v1/products`, `POST /api/v1/products`, `PATCH /api/v1/products/{product_id}`, and
/// `PATCH /api/v1/products/{product_id}/policy`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerProductDetail {
    pub product_id: ProductId,
    pub org_id: OrgId,
    pub name: String,
    pub slug: String,
    pub description: String,
    pub status: ProductStatus,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub allowed_repositories: Vec<String>,
    /// Subset of `allowed_repositories` with explicit opt-in auto-merge enabled.
    pub auto_merge_repositories: Vec<String>,
    pub allowed_environments: Vec<TargetEnvironment>,
    pub allowed_actions: Vec<ActionType>,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    pub project_count: u64,
    pub active_project_count: u64,
    pub ticket_count: u64,
    pub in_progress_tickets: u64,
    pub blocked_tickets: u64,
    pub done_tickets: u64,
    pub routine_count: u64,
}

/// Response returned by `GET /api/v1/products`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProductListResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    pub products: Vec<OwnerProductDetail>,
}

/// Request body for `POST /api/v1/products`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateProductRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub name: String,
    /// Optional editable lowercase slug; auto-derived from `name` when omitted.
    #[serde(default)]
    pub slug: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    /// Optional initial lifecycle status (defaults to `active`).
    #[serde(default)]
    pub status: Option<ProductStatus>,
    /// Optional initial allowed repositories (defaults to empty).
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Optional per-repository auto-merge opt-in list (must be a subset of `allowed_repositories`).
    #[serde(default)]
    pub auto_merge_repositories: Option<Vec<String>>,
    /// Optional initial allowed target environments (defaults to empty).
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    /// Optional initial allowed actions (defaults to empty).
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    /// Optional execution guardrail ceilings (defaults to server defaults).
    #[serde(default)]
    pub execution_guardrails: Option<ExecutionGuardrails>,
    /// Optional project guardrail ceilings (defaults to server defaults).
    #[serde(default)]
    pub project_guardrails: Option<ProjectGuardrails>,
}

/// Request body for `PATCH /api/v1/products/{product_id}` updating Product identity and status.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateProductRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub status: Option<ProductStatus>,
}

/// Request body for `PATCH /api/v1/products/{product_id}/policy`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateProductPolicyRequest {
    #[serde(default)]
    pub allowed_repositories: Option<Vec<String>>,
    /// Generic per-repository auto-merge opt-in list (must be a subset of `allowed_repositories`).
    #[serde(default)]
    pub auto_merge_repositories: Option<Vec<String>>,
    #[serde(default)]
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    #[serde(default)]
    pub allowed_actions: Option<Vec<ActionType>>,
    #[serde(default)]
    pub execution_guardrails: Option<ExecutionGuardrails>,
    #[serde(default)]
    pub project_guardrails: Option<ProjectGuardrails>,
}

/// Secret-free OIDC authentication status summary returned by `GET /api/v1/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OidcSettingsSummary {
    pub configured: bool,
    pub issuer_configured: bool,
    pub desktop_redirect_configured: bool,
    pub allowed_web_origins: Vec<String>,
}

/// Default execution & project guardrails plus artifact retention summary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct GuardrailDefaultsSummary {
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    pub object_store_backend: ObjectStoreBackend,
    pub log_retention_days: u32,
}

/// Secret-free status summary for the central human-facing writing pipeline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WritingPipelineStatusSummary {
    pub enabled: bool,
    pub configured: bool,
    pub stages: Vec<String>,
    pub fallback_tag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub degraded_reason: Option<String>,
}

/// Single canonical-stage to Linear workflow-state mapping entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct LinearStageMappingEntry {
    pub stage: TicketStage,
    pub linear_state_id: String,
    pub linear_state_name: String,
    pub linear_state_type: String,
}

/// Per-Linear-team 6-stage status mapping bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TeamLinearMappingsItem {
    pub team_id: TeamId,
    pub team_name: String,
    pub team_key: String,
    pub mappings: Vec<LinearStageMappingEntry>,
}

/// Response returned by `GET /api/v1/settings`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct OwnerSettingsResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_id: Option<OrgId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub org_name: Option<String>,
    pub oidc: OidcSettingsSummary,
    pub guardrail_defaults: GuardrailDefaultsSummary,
    pub writing_pipeline: WritingPipelineStatusSummary,
    pub linear_team_mappings: Vec<TeamLinearMappingsItem>,
}

/// Request body for `PATCH /api/v1/settings/linear-mappings/{team_id}`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct UpdateLinearMappingsRequest {
    pub mappings: Vec<LinearStageMappingEntry>,
}

// ---------------------------------------------------------------------------
// Workspace AI Assistant (`/api/v1/ai/chat`)
// ---------------------------------------------------------------------------

/// Role of a prior conversation message supplied to `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AiChatRole {
    User,
    Assistant,
}

/// Single conversation history turn passed to `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceAiHistoryTurn {
    pub role: AiChatRole,
    pub content: String,
}

/// Optional workspace context hint grounding `POST /api/v1/ai/chat` within the owner's `org_id`.
#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
pub struct WorkspaceAiContextHint {
    #[serde(default)]
    pub route: Option<String>,
    #[serde(default)]
    pub ticket_id: Option<TicketId>,
    #[serde(default)]
    pub project_id: Option<ProjectId>,
    #[serde(default)]
    pub product_id: Option<ProductId>,
    #[serde(default)]
    pub decision_card_id: Option<DecisionCardId>,
}

/// Request body for `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
pub struct WorkspaceAiChatRequest {
    #[serde(default)]
    pub org_id: Option<OrgId>,
    pub message: String,
    #[serde(default)]
    pub context: Option<WorkspaceAiContextHint>,
    #[serde(default)]
    pub history: Vec<WorkspaceAiHistoryTurn>,
}

/// Honest outcome status returned by `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAiChatStatus {
    Answered,
    Unconfigured,
    Unavailable,
}

/// Secret-free response returned by `POST /api/v1/ai/chat`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkspaceAiChatResponse {
    pub status: WorkspaceAiChatStatus,
    pub reply: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub model: Option<String>,
    pub grounded_entities: Vec<String>,
    pub redaction_applied: bool,
}

// ---------------------------------------------------------------------------
// Interactive Agent Chat Sessions (`/api/v1/chat/sessions*`)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Live Harness-Backed Chat Turn Runtime (`/api/v1/chat/*`)
// ---------------------------------------------------------------------------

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

// ---------------------------------------------------------------------------
// Inline Agent Questions (`ask_question`) DTOs
// ---------------------------------------------------------------------------

fn default_allow_custom_true() -> bool {
    true
}

/// Selectable choice presented inside an inline [`AgentQuestionPrompt`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionOption {
    pub id: String,
    pub label: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub description: Option<String>,
    #[serde(default)]
    pub recommended: bool,
}

/// Single structured prompt inside an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionPrompt {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub header: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default = "default_allow_custom_true")]
    pub allow_custom: bool,
    #[serde(default)]
    pub options: Vec<AgentQuestionOption>,
}

/// Owner answer corresponding to a single [`AgentQuestionPrompt`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AgentQuestionAnswer {
    pub question_id: String,
    #[serde(default)]
    pub selected_option_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub custom_text: Option<String>,
}

/// Lifecycle state of an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentQuestionStatus {
    Pending,
    Answered,
    Dismissed,
}

impl AgentQuestionStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Answered => "answered",
            Self::Dismissed => "dismissed",
        }
    }
}

impl std::fmt::Display for AgentQuestionStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for AgentQuestionStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "pending" => Ok(Self::Pending),
            "answered" => Ok(Self::Answered),
            "dismissed" => Ok(Self::Dismissed),
            other => Err(format!("invalid agent question status: {other}")),
        }
    }
}

/// Origin surface of an inline [`AgentQuestionItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum AgentQuestionSourceKind {
    Chat,
    Comms,
}

impl AgentQuestionSourceKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Chat => "chat",
            Self::Comms => "comms",
        }
    }
}

impl std::fmt::Display for AgentQuestionSourceKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for AgentQuestionSourceKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "chat" => Ok(Self::Chat),
            "comms" => Ok(Self::Comms),
            other => Err(format!("invalid agent question source kind: {other}")),
        }
    }
}

/// Persisted inline agent question surfaced in `/chat`, `/comms`, and `/inbox` triage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct AgentQuestionItem {
    pub id: String,
    pub org_id: OrgId,
    pub source_kind: AgentQuestionSourceKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<dispatch_core::RoomId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub turn_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub escalation_card_id: Option<DecisionCardId>,
    pub asked_by_agent_id: AgentId,
    pub asked_by_agent_name: String,
    pub title: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub context: Option<String>,
    pub questions: Vec<AgentQuestionPrompt>,
    pub status: AgentQuestionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answers: Option<Vec<AgentQuestionAnswer>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answer_note: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub answered_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Option input supplied by a worker calling `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerAgentQuestionOptionInput {
    #[serde(default)]
    pub id: Option<String>,
    pub label: String,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub recommended: bool,
}

/// Prompt input supplied by a worker calling `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerAgentQuestionPromptInput {
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub header: Option<String>,
    pub prompt: String,
    #[serde(default)]
    pub multi_select: bool,
    #[serde(default = "default_allow_custom_true")]
    pub allow_custom: bool,
    #[serde(default)]
    pub options: Vec<WorkerAgentQuestionOptionInput>,
}

/// Request payload for `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerCreateAgentQuestionRequest {
    pub title: String,
    #[serde(default)]
    pub context: Option<String>,
    pub questions: Vec<WorkerAgentQuestionPromptInput>,
    #[serde(default)]
    pub room_id: Option<dispatch_core::RoomId>,
    #[serde(default)]
    pub chat_session_id: Option<ChatSessionId>,
}

/// Immediate non-blocking yield response returned by `POST /api/v1/worker/questions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerCreateAgentQuestionResponse {
    pub question_id: String,
    pub status: String,
    pub source_kind: AgentQuestionSourceKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub chat_session_id: Option<ChatSessionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub comms_room_id: Option<dispatch_core::RoomId>,
    pub instruction: String,
}

/// Request payload for `POST /api/v1/questions/{question_id}/answer`.
#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct AnswerAgentQuestionRequest {
    pub answers: Vec<AgentQuestionAnswer>,
    #[serde(default)]
    pub note: Option<String>,
}
