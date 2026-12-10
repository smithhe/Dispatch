//! Persistence abstraction (`SyncStore`) and PostgreSQL (`WorkRepository` +
//! `LinearStatusMappingRepository`) production implementation.

use async_trait::async_trait;
use dispatch_core::{AgentId, OrgId, StopControl, TeamId, TicketId, TicketStage, TicketWorkflow};

use crate::db::{
    DbError, LinearStatusMappingRepository, LinearTeamStatusMapping, TicketRecord, WorkRepository,
};

/// Persistence boundary for [`super::LinearSyncEngine`], decoupling bidirectional sync
/// orchestration from PostgreSQL so tests can run deterministically in memory.
#[async_trait]
pub trait SyncStore: Send + Sync {
    async fn replace_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError>;

    async fn upsert_mapping(&self, mapping: &LinearTeamStatusMapping) -> Result<(), DbError>;

    async fn list_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Vec<LinearTeamStatusMapping>, DbError>;

    async fn find_mapping_by_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        stage: TicketStage,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError>;

    async fn find_mapping_by_linear_state(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        linear_state_id: &str,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError>;

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, DbError>;

    async fn get_ticket_by_linear_issue_id(
        &self,
        org_id: &OrgId,
        linear_issue_id: &str,
    ) -> Result<Option<TicketRecord>, DbError>;

    async fn update_ticket_workflow(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        workflow: &TicketWorkflow,
    ) -> Result<bool, DbError>;

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, DbError>;

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, DbError>;

    async fn has_active_execution(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError>;

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, DbError>;
}

/// Production [`SyncStore`] backed by PostgreSQL repositories.
#[derive(Debug, Clone)]
pub struct PostgresSyncStore {
    work: WorkRepository,
    mappings: LinearStatusMappingRepository,
}

impl PostgresSyncStore {
    pub fn new(work: WorkRepository, mappings: LinearStatusMappingRepository) -> Self {
        Self { work, mappings }
    }

    pub fn work(&self) -> &WorkRepository {
        &self.work
    }

    pub fn mappings(&self) -> &LinearStatusMappingRepository {
        &self.mappings
    }
}

#[async_trait]
impl SyncStore for PostgresSyncStore {
    async fn replace_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        self.mappings
            .replace_team_mappings(org_id, team_id, mappings)
            .await
    }

    async fn upsert_mapping(&self, mapping: &LinearTeamStatusMapping) -> Result<(), DbError> {
        self.mappings.upsert_mapping(mapping).await
    }

    async fn list_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Vec<LinearTeamStatusMapping>, DbError> {
        self.mappings.list_for_team(org_id, team_id).await
    }

    async fn find_mapping_by_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        stage: TicketStage,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        self.mappings.find_by_stage(org_id, team_id, stage).await
    }

    async fn find_mapping_by_linear_state(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        linear_state_id: &str,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        self.mappings
            .find_by_linear_state(org_id, team_id, linear_state_id)
            .await
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, DbError> {
        self.work.get_ticket(org_id, ticket_id).await
    }

    async fn get_ticket_by_linear_issue_id(
        &self,
        org_id: &OrgId,
        linear_issue_id: &str,
    ) -> Result<Option<TicketRecord>, DbError> {
        self.work
            .get_ticket_by_linear_issue_id(org_id, linear_issue_id)
            .await
    }

    async fn update_ticket_workflow(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        workflow: &TicketWorkflow,
    ) -> Result<bool, DbError> {
        self.work
            .update_ticket_workflow(org_id, ticket_id, workflow)
            .await
    }

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, DbError> {
        self.work
            .update_ticket_metadata(org_id, ticket_id, title, description)
            .await
    }

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, DbError> {
        self.work
            .assign_ticket_agent(org_id, ticket_id, agent_id)
            .await
    }

    async fn has_active_execution(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError> {
        let runs = self
            .work
            .list_execution_runs_for_ticket(org_id, ticket_id)
            .await?;
        Ok(runs.iter().any(|run| run.outcome().holds_ownership_lock()))
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, DbError> {
        self.work.set_ticket_stop(org_id, ticket_id, control).await
    }
}
