//! Persistence boundary for worker API endpoints.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    Agent, AgentId, DecisionCard, ExecutionId, ExecutionRecord, GitCommitSha, GoalGuardrails,
    GoalId, GoalScope, GoalUsage, OrgId, OrgRoster, ProjectId, ProjectPolicy, PullRequestRef,
    ReviewGate, SubtaskScope, TicketId,
};

use crate::db::{
    ArtifactReference, GoalRecord, PendingQuestionRecord, PersistedStopControls, TicketRecord,
};

use super::WorkerError;

/// Active execution run plus its start timestamp for guardrail elapsed-time evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveExecutionSnapshot {
    pub record: ExecutionRecord,
    pub started_at: DateTime<Utc>,
    pub reported_elapsed_secs: i64,
}

/// Recorded worker progress heartbeat entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerProgressEntry {
    pub ticket_id: TicketId,
    pub execution_id: Option<ExecutionId>,
    pub agent_id: AgentId,
    pub note: String,
    pub elapsed_secs_delta: i64,
    pub percent_complete: Option<u8>,
    pub idempotency_key: Option<String>,
    pub recorded_at: DateTime<Utc>,
}

/// Existing review gate lookup paired with its optional bound ticket identifier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredReviewGate {
    pub gate: ReviewGate,
    pub ticket_id: Option<TicketId>,
}

/// Async storage abstraction used by [`super::WorkerService`], with both in-memory and
/// PostgreSQL/SQLx implementations.
#[async_trait]
pub trait WorkerBackend: Send + Sync {
    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, WorkerError>;

    async fn load_org_roster(&self, org_id: &OrgId) -> Result<OrgRoster, WorkerError>;

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, WorkerError>;

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, WorkerError>;

    async fn get_goal_guardrails(
        &self,
        _org_id: &OrgId,
        _goal_id: &GoalId,
    ) -> Result<Option<GoalGuardrails>, WorkerError> {
        Ok(None)
    }

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, WorkerError>;

    async fn get_goal_scope(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalScope>, WorkerError>;

    async fn get_subtask_scope(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, WorkerError>;

    async fn get_active_execution_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<ActiveExecutionSnapshot>, WorkerError>;

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, WorkerError>;

    async fn list_pending_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, WorkerError>;

    async fn record_progress(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
        entry: WorkerProgressEntry,
    ) -> Result<GoalUsage, WorkerError>;

    async fn create_decision_card_and_question(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError>;

    async fn create_child_ticket(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError>;

    async fn create_artifact_reference(
        &self,
        artifact: &ArtifactReference,
    ) -> Result<(), WorkerError>;

    async fn get_review_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<StoredReviewGate>, WorkerError>;

    async fn create_review_gate(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError>;

    async fn advance_review_gate_head(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError>;
}
