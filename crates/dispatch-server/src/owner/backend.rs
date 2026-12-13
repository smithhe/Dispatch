//! Persistence boundary for owner workspace HTTP endpoints.

use async_trait::async_trait;
use dispatch_core::{
    Agent, AgentId, DecisionCard, GoalId, OrgId, Organization, ProjectId, ProjectPolicy,
    ReviewGate, StopControl, TicketId, TicketWorkflow,
};

use crate::db::{
    ExecutionRunRecord, GoalRecord, PendingQuestionRecord, PersistedStopControls, SavedViewRecord,
    TicketRecord,
};

use super::OwnerError;

/// Async persistence abstraction backing [`super::OwnerService`], with both in-memory and
/// PostgreSQL/SQLx implementations.
#[async_trait]
pub trait OwnerBackend: Send + Sync {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError>;

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError>;

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError>;

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError>;

    async fn list_project_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectPolicy>, OwnerError>;

    async fn list_goals_for_org(&self, org_id: &OrgId) -> Result<Vec<GoalRecord>, OwnerError>;

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, OwnerError>;

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError>;

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError>;

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError>;

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError>;

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, OwnerError>;

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, OwnerError>;

    async fn update_ticket_blocker(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        reason: &str,
        owner: &str,
        next_action: &str,
    ) -> Result<bool, OwnerError>;

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, OwnerError>;

    async fn list_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError>;

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError>;

    async fn list_stop_controls(&self, org_id: &OrgId)
    -> Result<PersistedStopControls, OwnerError>;

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError>;

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError>;

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError>;

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError>;

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError>;

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError>;

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError>;

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError>;

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, OwnerError>;
}
