//! PostgreSQL/SQLx [`OwnerBackend`] implementation backed by [`crate::db::Repositories`].

use async_trait::async_trait;
use dispatch_core::{
    Agent, AgentId, DecisionCard, GoalId, OrgId, Organization, ProjectId, ProjectPolicy,
    ReviewGate, StopControl, TicketId, TicketWorkflow, WorkflowError,
};

use crate::db::{
    DbError, ExecutionRunRecord, GoalRecord, PendingQuestionRecord, PersistedStopControls,
    Repositories, SavedViewRecord, TicketRecord,
};

use super::OwnerError;
use super::backend::OwnerBackend;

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
        self.repos
            .work()
            .create_ticket(ticket)
            .await
            .map_err(map_db_err)
    }

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, OwnerError> {
        self.repos
            .work()
            .update_ticket_metadata(org_id, ticket_id, title, description)
            .await
            .map_err(map_db_err)
    }

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, OwnerError> {
        self.repos
            .work()
            .assign_ticket_agent(org_id, ticket_id, agent_id)
            .await
            .map_err(map_db_err)
    }

    async fn update_ticket_blocker(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        reason: &str,
        owner: &str,
        next_action: &str,
    ) -> Result<bool, OwnerError> {
        self.repos
            .work()
            .update_ticket_blocker(org_id, ticket_id, reason, owner, next_action)
            .await
            .map_err(map_db_err)
    }

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, OwnerError> {
        self.repos
            .work()
            .apply_ticket_workflow_steps(org_id, ticket_id, steps)
            .await
            .map_err(map_db_err)
    }

    async fn list_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_execution_run_records_for_org(org_id)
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
