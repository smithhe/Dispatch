//! Strongly typed request and response DTOs for `/api/v1/worker/*` endpoints.

use chrono::{DateTime, Utc};
use dispatch_core::{
    ActionType, AgentId, BlockerState, DecisionCardId, ExecutionGuardrails, ExecutionId,
    ExecutionOutcome, GitCommitSha, OrgId, PolicyScope, ProductId, ProjectGuardrailStatus,
    ProjectGuardrails, ProjectId, ProjectScope, ProjectUsage, RepoIdentifier, StopScope,
    SubtaskScope, TicketId, TicketKind, TicketStage,
};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::db::{PendingQuestionRecord, PendingQuestionStatus, ProjectStatus, TicketRecord};
use crate::storage::{ArtifactKind, ArtifactRetentionClass};

/// OpenAPI-friendly mirror of [`ProjectStatus`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerProjectStatus {
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl From<ProjectStatus> for WorkerProjectStatus {
    fn from(value: ProjectStatus) -> Self {
        match value {
            ProjectStatus::Active => Self::Active,
            ProjectStatus::Paused => Self::Paused,
            ProjectStatus::Completed => Self::Completed,
            ProjectStatus::Cancelled => Self::Cancelled,
        }
    }
}

/// OpenAPI-friendly mirror of [`PendingQuestionStatus`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerPendingQuestionStatus {
    Pending,
    Answered,
    Dismissed,
    Expired,
}

impl From<PendingQuestionStatus> for WorkerPendingQuestionStatus {
    fn from(value: PendingQuestionStatus) -> Self {
        match value {
            PendingQuestionStatus::Pending => Self::Pending,
            PendingQuestionStatus::Answered => Self::Answered,
            PendingQuestionStatus::Dismissed => Self::Dismissed,
            PendingQuestionStatus::Expired => Self::Expired,
        }
    }
}

/// Active stop control directive applying to a project, ticket, or ancestor ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerStopDirective {
    pub scope: StopScope,
    pub target_id: String,
    pub reason: String,
}

/// Current stop, hold, and guardrail checkpoint directives observed by a worker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerDirectives {
    /// True when the worker must stop immediately due to a stop control, hold, or hard ceiling.
    pub should_stop: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub stop_scope: Option<StopScope>,
    #[serde(default)]
    pub stop_controls: Vec<WorkerStopDirective>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub hold_reason: Option<String>,
    pub soft_checkpoint_reached: bool,
    pub hard_ceiling_reached: bool,
    pub project_guardrail_status: ProjectGuardrailStatus,
}

/// Summary of ticket metadata and workflow state returned to authorized workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerTicketSummary {
    pub id: TicketId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: ProjectId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub parent_ticket_id: Option<TicketId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub assigned_agent_id: Option<AgentId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub linear_issue_id: Option<String>,
    pub title: String,
    pub description: String,
    pub kind: TicketKind,
    pub stage: TicketStage,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub prior_stage: Option<TicketStage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub blocker: Option<BlockerState>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<&TicketRecord> for WorkerTicketSummary {
    fn from(ticket: &TicketRecord) -> Self {
        let blocker = ticket.workflow.blocker().cloned();
        let prior_stage = blocker.as_ref().map(|b| b.prior_stage);
        Self {
            id: ticket.id.clone(),
            org_id: ticket.org_id.clone(),
            product_id: ticket.product_id.clone(),
            project_id: ticket.project_id.clone(),
            parent_ticket_id: ticket.parent_ticket_id.clone(),
            assigned_agent_id: ticket.assigned_agent_id.clone(),
            linear_issue_id: ticket.linear_issue_id.clone(),
            title: ticket.title.clone(),
            description: ticket.description.clone(),
            kind: ticket.workflow.kind(),
            stage: ticket.workflow.stage(),
            prior_stage,
            blocker,
            created_at: ticket.created_at,
            updated_at: ticket.updated_at,
        }
    }
}

/// Summary of the parent project returned in worker task context.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerProjectSummary {
    pub id: ProjectId,
    pub title: String,
    pub description: String,
    pub status: WorkerProjectStatus,
    pub usage: ProjectUsage,
}

/// Pending clarification question bound to a ticket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerPendingQuestionSummary {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub decision_card_id: Option<DecisionCardId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub asked_by: Option<AgentId>,
    pub question: String,
    #[serde(default)]
    pub options: Vec<String>,
    pub status: WorkerPendingQuestionStatus,
    pub created_at: DateTime<Utc>,
}

impl From<&PendingQuestionRecord> for WorkerPendingQuestionSummary {
    fn from(record: &PendingQuestionRecord) -> Self {
        Self {
            id: record.id.clone(),
            decision_card_id: record.decision_card_id.clone(),
            asked_by: record.asked_by.clone(),
            question: record.question.clone(),
            options: record.options.clone(),
            status: record.status.into(),
            created_at: record.created_at,
        }
    }
}

/// Response returned by `GET /api/v1/worker/tasks/{ticket_id}/context`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerTaskContextResponse {
    pub ticket: WorkerTicketSummary,
    pub project: WorkerProjectSummary,
    pub effective_scope: PolicyScope,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub subtask_scope: Option<SubtaskScope>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub project_scope: Option<ProjectScope>,
    pub execution_guardrails: ExecutionGuardrails,
    pub project_guardrails: ProjectGuardrails,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_execution_id: Option<ExecutionId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub active_execution_outcome: Option<ExecutionOutcome>,
    pub directives: WorkerDirectives,
    #[serde(default)]
    pub pending_questions: Vec<WorkerPendingQuestionSummary>,
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/progress`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerProgressRequest {
    /// Human-readable progress note recorded with the heartbeat.
    pub note: String,
    /// Non-negative elapsed active execution seconds since the previous report.
    #[schema(minimum = 0, maximum = 86400)]
    pub elapsed_secs_delta: i64,
    /// Optional active execution run identifier to bind the heartbeat against.
    #[serde(default)]
    pub execution_id: Option<ExecutionId>,
    /// Optional completion percentage estimate in `0..=100`.
    #[serde(default)]
    #[schema(minimum = 0, maximum = 100)]
    pub percent_complete: Option<u8>,
    /// Optional client-supplied idempotency key to deduplicate retried heartbeats without
    /// double-counting `elapsed_secs_delta`.
    #[serde(default)]
    #[schema(min_length = 1, max_length = 128)]
    pub idempotency_key: Option<String>,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/progress`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerProgressResponse {
    pub ticket_id: TicketId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub execution_id: Option<ExecutionId>,
    pub recorded_at: DateTime<Utc>,
    pub project_usage: ProjectUsage,
    pub directives: WorkerDirectives,
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/questions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerAskQuestionRequest {
    /// Clarification question presented in the Decision Inbox.
    pub question: String,
    /// Optional concise title for the Decision Inbox card.
    #[serde(default)]
    pub title: Option<String>,
    /// Optional suggested answer choices.
    #[serde(default)]
    pub options: Vec<String>,
    /// Optional execution run identifier to associate with the question.
    #[serde(default)]
    pub execution_id: Option<ExecutionId>,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/questions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerAskQuestionResponse {
    pub question_id: String,
    pub decision_card_id: DecisionCardId,
    pub ticket_id: TicketId,
    pub status: WorkerPendingQuestionStatus,
    pub created_at: DateTime<Utc>,
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/consultations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerConsultAgentRequest {
    /// Target addressable agent within the caller's organization roster.
    pub target_agent_id: AgentId,
    /// Short subject describing the consultation request.
    pub topic: String,
    /// Detailed context and question for the target agent.
    pub prompt: String,
    /// Optional actions required for delegated consultation authorization checks.
    #[serde(default)]
    pub required_actions: Vec<ActionType>,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/consultations`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerConsultAgentResponse {
    pub consultation_id: String,
    pub decision_card_id: DecisionCardId,
    pub ticket_id: TicketId,
    pub requester_agent_id: AgentId,
    pub target_agent_id: AgentId,
    pub target_agent_name: String,
    pub target_agent_role: String,
    pub topic: String,
    pub status: WorkerPendingQuestionStatus,
    pub created_at: DateTime<Utc>,
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/child-tickets`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerCreateChildTicketRequest {
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub kind: TicketKind,
    #[serde(default)]
    pub assigned_agent_id: Option<AgentId>,
    /// Optional narrowed policy scope; inherits parent effective scope when omitted.
    #[serde(default)]
    pub scope: Option<PolicyScope>,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/child-tickets`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerCreateChildTicketResponse {
    pub ticket: WorkerTicketSummary,
    pub effective_scope: PolicyScope,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub subtask_scope: Option<SubtaskScope>,
}

/// Artifact retention category accepted from workers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerArtifactCategory {
    /// Indefinite evidence bundle (`evidence/...` prefix).
    Evidence,
    /// Bounded-retention verbose execution log (`logs/...` prefix).
    VerboseLog,
}

impl WorkerArtifactCategory {
    pub const fn to_artifact_kind(self) -> ArtifactKind {
        match self {
            Self::Evidence => ArtifactKind::FinalEvidence,
            Self::VerboseLog => ArtifactKind::VerboseToolLog,
        }
    }
}

/// Encoding of `WorkerUploadArtifactRequest::body`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerArtifactEncoding {
    /// Raw UTF-8 text passed through the mandatory secret redactor.
    #[default]
    Utf8,
    /// Standard base64-encoded payload (required for binary raster image evidence).
    Base64,
}

/// OpenAPI-friendly mirror of [`ArtifactRetentionClass`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerArtifactRetentionClass {
    IndefiniteEvidence,
    VerboseLog,
}

impl From<ArtifactRetentionClass> for WorkerArtifactRetentionClass {
    fn from(value: ArtifactRetentionClass) -> Self {
        match value {
            ArtifactRetentionClass::IndefiniteEvidence => Self::IndefiniteEvidence,
            ArtifactRetentionClass::VerboseLog => Self::VerboseLog,
        }
    }
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/artifacts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerUploadArtifactRequest {
    pub category: WorkerArtifactCategory,
    pub file_name: String,
    pub content_type: String,
    pub body: String,
    #[serde(default)]
    pub encoding: WorkerArtifactEncoding,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub execution_id: Option<ExecutionId>,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/artifacts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerUploadArtifactResponse {
    pub artifact_id: String,
    pub ticket_id: TicketId,
    pub kind: String,
    pub retention_class: WorkerArtifactRetentionClass,
    pub object_key: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub sha256: dispatch_core::Sha256Digest,
    pub redaction_count: usize,
    #[serde(default)]
    pub redacted_categories: Vec<String>,
    pub created_at: DateTime<Utc>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub expires_at: Option<DateTime<Utc>>,
}

/// Request payload for `POST /api/v1/worker/tasks/{ticket_id}/pull-requests`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct WorkerReportPullRequestRequest {
    pub repository: RepoIdentifier,
    #[schema(minimum = 1)]
    pub pr_number: i64,
    pub head_sha: GitCommitSha,
    pub base_branch: String,
    pub pr_url: String,
}

/// Review gate evaluation status returned after creating or advancing a PR gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum WorkerReviewGateStatus {
    ReadyToMerge,
    Blocked,
}

/// Response returned by `POST /api/v1/worker/tasks/{ticket_id}/pull-requests`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct WorkerReportPullRequestResponse {
    pub ticket_id: TicketId,
    pub repository: RepoIdentifier,
    pub pr_number: i64,
    pub pr_url: String,
    pub base_branch: String,
    pub head_sha: GitCommitSha,
    pub head_generation: i64,
    pub created: bool,
    pub head_advanced: bool,
    pub gate_status: WorkerReviewGateStatus,
    #[serde(default)]
    pub block_reasons: Vec<String>,
    pub required_approvals: i32,
    pub active_approvals: usize,
}
