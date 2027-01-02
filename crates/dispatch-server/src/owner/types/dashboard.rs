//! Dashboard attention, agent pulse, active project rollup, and summary DTOs.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ChatAutonomyMode, DecisionCardId, ExecutionGuardrails, OrgId, ProductId,
    ProductStatus, ProjectGuardrailStatus, ProjectGuardrails, ProjectId, ProjectUsage, RuntimeKind,
    TicketId,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::common::{
    ActiveExecutionSummary, AgentPresenceState, LiveActivityKind, LiveActivitySummary,
    OwnerAgentStatus, OwnerProjectStatus, StageCount,
};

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
