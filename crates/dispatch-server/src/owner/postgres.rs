//! PostgreSQL/SQLx [`OwnerBackend`] implementation backed by [`crate::db::Repositories`].

use async_trait::async_trait;
use dispatch_core::{
    Agent, AgentId, DecisionCard, GoalId, OrgId, Organization, ProjectId, ProjectPolicy,
    ReviewGate, StopControl, TicketId, WorkflowError,
};

use crate::db::review::load_gates_for_ticket_in_tx;
use crate::db::work::{insert_ticket_in_tx, map_ticket_row, split_blocker};
use crate::db::{
    DbError, ExecutionRunRecord, GoalRecord, PendingQuestionRecord, PersistedStopControls,
    Repositories, SavedViewRecord, TicketRecord, map_write_error,
};
use sqlx::Row;

use super::OwnerError;
use super::backend::{OwnerBackend, TicketMutation, resolve_locked_workflow};

/// PostgreSQL-backed [`OwnerBackend`] wired into `AppState::with_postgres`.
#[derive(Debug, Clone)]
pub struct PostgresOwnerBackend {
    repos: Repositories,
}

impl PostgresOwnerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self { repos }
    }
}

fn map_db_err(err: DbError) -> OwnerError {
    match err {
        DbError::NotFound { entity, .. } => match entity {
            "organization" => OwnerError::NotFound("organization not found"),
            "goal" => OwnerError::NotFound("goal not found"),
            "ticket" => OwnerError::NotFound("ticket not found"),
            _ => OwnerError::NotFound("resource not found"),
        },
        DbError::Conflict(_) => OwnerError::Conflict("database constraint conflict"),
        DbError::Retryable(_) => OwnerError::Conflict("transient database conflict, please retry"),
        DbError::Workflow(wf_err) => match wf_err {
            WorkflowError::IncompleteBlockerMetadata
            | WorkflowError::BlockedRequiresMetadata
            | WorkflowError::UnexpectedBlockerMetadata => {
                OwnerError::BadRequest("invalid blocker metadata for stage transition")
            }
            WorkflowError::InvalidTransition { .. }
            | WorkflowError::AlreadyBlocked
            | WorkflowError::CannotBlockDone
            | WorkflowError::NotBlocked
            | WorkflowError::MustUnblockFirst
            | WorkflowError::InvalidPriorStage
            | WorkflowError::CompletionRequirementsUnmet
            | WorkflowError::InvalidCompletionStage { .. }
            | WorkflowError::UseCompleteForDone
            | WorkflowError::CodeTicketRequiresPrMerge
            | WorkflowError::NonCodeTicketCannotUseReviewGate
            | WorkflowError::PullRequestMismatch { .. }
            | WorkflowError::ReviewGate(_) => {
                OwnerError::Conflict("ticket workflow transition rejected")
            }
        },
        DbError::Id(_) => OwnerError::BadRequest("invalid resource identifier"),
        other => {
            tracing::error!(error = %other, "postgres owner backend error");
            OwnerError::Internal
        }
    }
}

#[async_trait]
impl OwnerBackend for PostgresOwnerBackend {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError> {
        self.repos
            .roster()
            .list_organizations()
            .await
            .map_err(map_db_err)
    }

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError> {
        self.repos
            .roster()
            .get_organization(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError> {
        self.repos
            .roster()
            .list_agents_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError> {
        self.repos
            .roster()
            .get_agent(org_id, agent_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_project_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectPolicy>, OwnerError> {
        self.repos
            .policy()
            .list_project_policies_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_goals_for_org(&self, org_id: &OrgId) -> Result<Vec<GoalRecord>, OwnerError> {
        self.repos
            .work()
            .list_goals_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, OwnerError> {
        self.repos
            .work()
            .get_goal(org_id, goal_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_tickets_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .get_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_child_tickets(org_id, parent_ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock the target goal row `FOR SHARE` inside the same transaction as the ticket
        // insert so concurrent goal completion/cancellation cannot race with ticket creation.
        let goal_row = sqlx::query(
            r#"
            SELECT project_id, status
            FROM goals
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(ticket.org_id.as_str())
        .bind(ticket.goal_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(goal_row) = goal_row else {
            return Err(OwnerError::NotFound("goal not found in organization"));
        };
        let goal_project_id: String = goal_row
            .try_get("project_id")
            .map_err(|e| map_db_err(e.into()))?;
        if goal_project_id != ticket.project_id.as_str() {
            return Err(OwnerError::BadRequest(
                "goal does not belong to the specified project",
            ));
        }
        let goal_status: String = goal_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if matches!(goal_status.as_str(), "completed" | "cancelled") {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled goal",
            ));
        }

        insert_ticket_in_tx(&mut tx, ticket)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        mutation: &TicketMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // 1. Lock the ticket row exclusively so concurrent stage/metadata updates serialize.
        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, goal_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let existing = map_ticket_row(&existing_row).map_err(map_db_err)?;

        // 2. Validate assignee inside the same transaction if assigning an agent.
        if let Some(Some(ref agent_id)) = mutation.assign_agent {
            let agent_exists = sqlx::query(
                r#"
                SELECT 1
                FROM agents
                WHERE org_id = $1 AND id = $2
                FOR SHARE
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        // 3. When transitioning into `Done`, lock all linked `review_gates` `FOR UPDATE` in
        // deterministic `(repository, pr_number)` order inside this exact same transaction so
        // concurrent head advances, dismissals, or `changes_requested` reviews cannot race.
        let linked_gates = if mutation.workflow.targets_done() {
            load_gates_for_ticket_in_tx(&mut tx, org_id, ticket_id, true)
                .await
                .map_err(map_db_err)?
        } else {
            Vec::new()
        };

        let next_workflow =
            resolve_locked_workflow(&existing.workflow, &mutation.workflow, &linked_gates)?;

        let next_title = mutation.title.as_deref().unwrap_or(&existing.title);
        let next_description = mutation
            .description
            .as_deref()
            .unwrap_or(&existing.description);
        let next_agent: Option<&str> = match &mutation.assign_agent {
            Some(Some(id)) => Some(id.as_str()),
            Some(None) => None,
            None => existing.assigned_agent_id.as_ref().map(AgentId::as_str),
        };
        let (b_reason, b_owner, b_next, b_prior) = split_blocker(next_workflow.blocker());

        sqlx::query(
            r#"
            UPDATE tickets
            SET
                title = $3,
                description = $4,
                assigned_agent_id = $5,
                stage = $6,
                blocker_reason = $7,
                blocker_owner = $8,
                blocker_next_action = $9,
                blocker_prior_stage = $10,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(next_title)
        .bind(next_description)
        .bind(next_agent)
        .bind(next_workflow.stage().as_str())
        .bind(b_reason)
        .bind(b_owner)
        .bind(b_next)
        .bind(b_prior)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_active_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_active_execution_run_records_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_execution_run_records_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, OwnerError> {
        self.repos
            .work()
            .list_stop_controls(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        self.repos
            .work()
            .set_ticket_stop(org_id, ticket_id, control)
            .await
            .map_err(map_db_err)
    }

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_decision_cards(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_questions(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_questions_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError> {
        self.repos
            .review_gates()
            .list_gates_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError> {
        self.repos
            .saved_views()
            .list_saved_views_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError> {
        self.repos
            .saved_views()
            .create_saved_view(view)
            .await
            .map_err(map_db_err)
    }

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError> {
        self.repos
            .saved_views()
            .delete_saved_view(org_id, view_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, OwnerError> {
        self.repos
            .policy()
            .get_project_policy(org_id, project_id)
            .await
            .map_err(map_db_err)
    }
}
