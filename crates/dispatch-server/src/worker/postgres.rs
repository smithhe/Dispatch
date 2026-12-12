//! PostgreSQL-backed [`WorkerBackend`] wired to existing SQLx repositories.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    Agent, AgentId, DecisionCard, ExecutionId, GitCommitSha, GoalId, GoalScope, GoalUsage, OrgId,
    OrgRoster, ProjectId, ProjectPolicy, PullRequestRef, ReviewGate, SubtaskScope, TicketId,
};
use sqlx::Row;

use crate::db::{
    ArtifactReference, DbError, GoalRecord, PendingQuestionRecord, PersistedStopControls,
    Repositories, TicketRecord,
};

use super::WorkerError;
use super::backend::{
    ActiveExecutionSnapshot, StoredReviewGate, WorkerBackend, WorkerProgressEntry,
};

/// PostgreSQL [`WorkerBackend`] delegating persistence to [`Repositories`].
#[derive(Debug, Clone)]
pub struct PostgresWorkerBackend {
    repos: Repositories,
}

impl PostgresWorkerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self { repos }
    }
}

fn map_db_error(err: DbError) -> WorkerError {
    match err {
        DbError::NotFound { .. } => WorkerError::NotFound,
        DbError::Conflict(_) | DbError::ActiveExecutionConflict { .. } => {
            WorkerError::Conflict("operation conflicted with current persisted state")
        }
        DbError::Policy(_) => {
            WorkerError::ScopeViolation("operation violates effective policy scope")
        }
        DbError::Roster(_) => {
            WorkerError::DelegationRejected("roster boundary or delegation check failed")
        }
        DbError::Execution(_) => {
            WorkerError::TicketStopped("execution is stopped or cannot proceed")
        }
        DbError::Guardrail(_) | DbError::Decision(_) | DbError::Id(_) | DbError::Digest(_) => {
            WorkerError::BadRequest("invalid worker domain input")
        }
        DbError::ReviewGate(_) | DbError::Workflow(_) => {
            WorkerError::Conflict("workflow or review gate invariant violation")
        }
        DbError::Sqlx(_)
        | DbError::Migrate(_)
        | DbError::Retryable(_)
        | DbError::InvalidData(_)
        | DbError::Json(_) => WorkerError::Internal,
    }
}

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

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, WorkerError> {
        self.repos
            .work()
            .get_goal(org_id, goal_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, WorkerError> {
        self.repos
            .policy()
            .get_project_policy(org_id, project_id)
            .await
            .map_err(map_db_error)
    }

    async fn get_goal_scope(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalScope>, WorkerError> {
        self.repos
            .policy()
            .get_goal_scope(org_id, goal_id)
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
        let runs = self
            .repos
            .work()
            .list_execution_runs_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_error)?;
        let Some(active) = runs
            .into_iter()
            .find(|run| run.outcome().holds_ownership_lock())
        else {
            return Ok(None);
        };

        let row = sqlx::query(
            r#"
            SELECT started_at
            FROM execution_runs
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(active.execution_id().as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let started_at: DateTime<Utc> = match row {
            Some(r) => r
                .try_get("started_at")
                .map_err(|err| map_db_error(DbError::from(err)))?,
            None => Utc::now(),
        };

        Ok(Some(ActiveExecutionSnapshot {
            record: active,
            started_at,
            reported_elapsed_secs: 0,
        }))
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
        goal_id: &GoalId,
        entry: WorkerProgressEntry,
    ) -> Result<GoalUsage, WorkerError> {
        if let Some(ref execution_id) = entry.execution_id {
            sqlx::query(
                r#"
                UPDATE execution_runs
                SET updated_at = $3
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(execution_id.as_str())
            .bind(entry.recorded_at)
            .execute(self.repos.pool())
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        }

        let usage = self
            .repos
            .work()
            .record_goal_usage_delta(
                org_id,
                goal_id,
                GoalUsage {
                    active_secs: entry.elapsed_secs_delta,
                    attempts: 0,
                    review_rounds: 0,
                },
            )
            .await
            .map_err(map_db_error)?
            .ok_or(WorkerError::NotFound)?;

        Ok(usage)
    }

    async fn create_decision_card_and_question(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError> {
        let decisions = self.repos.decisions();
        decisions
            .create_decision_card(card)
            .await
            .map_err(map_db_error)?;
        decisions
            .create_pending_question(question)
            .await
            .map_err(map_db_error)?;
        Ok(())
    }

    async fn create_child_ticket(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError> {
        self.repos
            .work()
            .create_ticket(ticket)
            .await
            .map_err(map_db_error)?;
        if let Some(parent_scope) = parent_subtask_scope_to_materialize {
            self.repos
                .policy()
                .upsert_subtask_scope(parent_scope)
                .await
                .map_err(map_db_error)?;
        }
        if let Some(child_scope) = child_subtask_scope {
            self.repos
                .policy()
                .upsert_subtask_scope(child_scope)
                .await
                .map_err(map_db_error)?;
        }
        Ok(())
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
        // Check global PR ownership first so cross-org collisions fail closed with Conflict.
        let owner_row = sqlx::query(
            r#"
            SELECT org_id, ticket_id
            FROM review_gates
            WHERE repository = $1 AND pr_number = $2
            "#,
        )
        .bind(pr.repository().as_str())
        .bind(pr.number())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let Some(owner_row) = owner_row else {
            return Ok(None);
        };

        let stored_org = OrgId::new(
            owner_row
                .try_get::<String, _>("org_id")
                .map_err(|err| map_db_error(DbError::from(err)))?,
        )
        .map_err(|_| WorkerError::Internal)?;
        if &stored_org != org_id {
            return Err(WorkerError::Conflict(
                "pull request is already registered in another organization",
            ));
        }
        let ticket_id = owner_row
            .try_get::<Option<String>, _>("ticket_id")
            .map_err(|err| map_db_error(DbError::from(err)))?
            .map(TicketId::new)
            .transpose()
            .map_err(|_| WorkerError::Internal)?;

        let Some(gate) = self
            .repos
            .review_gates()
            .get_gate(org_id, pr)
            .await
            .map_err(map_db_error)?
        else {
            return Ok(None);
        };

        Ok(Some(StoredReviewGate { gate, ticket_id }))
    }

    async fn create_review_gate(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError> {
        self.repos
            .review_gates()
            .create_gate(org_id, Some(ticket_id), gate)
            .await
            .map_err(map_db_error)
    }

    async fn advance_review_gate_head(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError> {
        self.repos
            .review_gates()
            .advance_head(org_id, pr, new_head_sha)
            .await
            .map_err(map_db_error)
    }
}

/// Ensures `execution_id` belongs to `(org_id, ticket_id)` before referencing it.
#[allow(dead_code)]
pub(crate) fn matches_active_execution(
    requested: Option<&ExecutionId>,
    active: Option<&ActiveExecutionSnapshot>,
) -> bool {
    match (requested, active) {
        (None, _) => true,
        (Some(req), Some(snap)) => snap.record.execution_id() == req,
        (Some(_), None) => false,
    }
}
