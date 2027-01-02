//! [`WorkerBackend`] trait implementation for [`PostgresWorkerBackend`].

use async_trait::async_trait;
use dispatch_core::{
    Agent, AgentId, DecisionCard, GitCommitSha, OrgId, OrgRoster, ProductId, ProductPolicy,
    ProjectGuardrails, ProjectId, ProjectScope, ProjectUsage, PullRequestRef, ReviewGate,
    SubtaskScope, TicketId,
};

use crate::db::{
    ArtifactReference, PendingQuestionRecord, PersistedStopControls, ProjectRecord, TicketRecord,
};
use crate::worker::{
    ActiveExecutionSnapshot, StoredReviewGate, WorkerBackend, WorkerError, WorkerProgressEntry,
};

use super::backend::PostgresWorkerBackend;
use super::errors::map_db_error;

#[async_trait]
impl WorkerBackend for PostgresWorkerBackend {
    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, WorkerError> {
        self.repos
            .roster()
            .get_agent(org_id, agent_id)
            .await
            .map_err(map_db_error)
    }

    async fn load_org_roster(&self, org_id: &OrgId) -> Result<OrgRoster, WorkerError> {
        self.repos
            .roster()
            .load_org_roster(org_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, WorkerError> {
        self.repos
            .work()
            .get_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, WorkerError> {
        self.repos
            .work()
            .get_project(org_id, project_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_project_guardrails(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectGuardrails>, WorkerError> {
        self.get_project_guardrails_inner(org_id, project_id).await
    }

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, WorkerError> {
        self.repos
            .policy()
            .get_product_policy(org_id, product_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_project_scope(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectScope>, WorkerError> {
        self.repos
            .policy()
            .get_project_scope(org_id, project_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_subtask_scope(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, WorkerError> {
        self.repos
            .policy()
            .get_subtask_scope(org_id, ticket_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_active_execution_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<ActiveExecutionSnapshot>, WorkerError> {
        self.get_active_execution_for_ticket_inner(org_id, ticket_id)
            .await
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, WorkerError> {
        self.repos
            .work()
            .list_stop_controls(org_id)
            .await
            .map_err(map_db_error)
    }

    async fn list_pending_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, WorkerError> {
        let all = self
            .repos
            .decisions()
            .list_pending_questions(org_id)
            .await
            .map_err(map_db_error)?;
        Ok(all
            .into_iter()
            .filter(|q| q.ticket_id.as_ref() == Some(ticket_id))
            .collect())
    }

    async fn record_progress(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        entry: WorkerProgressEntry,
    ) -> Result<ProjectUsage, WorkerError> {
        self.record_progress_inner(org_id, project_id, entry).await
    }

    async fn create_decision_card_and_question(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError> {
        self.create_decision_card_and_question_inner(card, question)
            .await
    }

    async fn create_child_ticket(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError> {
        self.create_child_ticket_inner(
            ticket,
            parent_subtask_scope_to_materialize,
            child_subtask_scope,
        )
        .await
    }

    async fn create_artifact_reference(
        &self,
        artifact: &ArtifactReference,
    ) -> Result<(), WorkerError> {
        self.repos
            .artifacts()
            .create(artifact)
            .await
            .map_err(map_db_error)
    }

    async fn get_review_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<StoredReviewGate>, WorkerError> {
        self.get_review_gate_inner(org_id, pr).await
    }

    async fn create_review_gate(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError> {
        self.create_review_gate_inner(org_id, ticket_id, gate).await
    }

    async fn advance_review_gate_head(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError> {
        self.advance_review_gate_head_inner(org_id, ticket_id, pr, new_head_sha)
            .await
    }
}
