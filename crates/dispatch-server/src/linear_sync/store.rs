//! Persistence abstraction (`SyncStore`) and PostgreSQL (`WorkRepository` +
//! `LinearStatusMappingRepository` + durable Linear sync state tables) implementation.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId, StopControl, TeamId, TicketId, TicketStage, TicketWorkflow};
use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::db::{
    DbError, LinearStatusMappingRepository, LinearTeamStatusMapping, TicketRecord, WorkRepository,
    map_write_error, ticket_stage_from_str,
};

use super::outage::BufferedOutboundMutation;

const ISSUE_WATERMARK_SCOPE_KEY: &str = "issues";

/// Durable mapping between an enrolled Dispatch `(org_id, team_id)` and its Linear team ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TeamBindingRecord {
    pub org_id: OrgId,
    pub team_id: TeamId,
    pub linear_team_id: String,
}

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

    async fn save_team_binding(&self, binding: &TeamBindingRecord) -> Result<(), DbError>;

    /// Atomically replaces all status mappings for `(binding.org_id, binding.team_id)` AND saves
    /// the team's Linear binding in a single transaction so a `UNIQUE (linear_team_id)` conflict
    /// rolls back both cleanly.
    async fn save_team_enrollment(
        &self,
        binding: &TeamBindingRecord,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError>;

    async fn list_team_bindings(&self) -> Result<Vec<TeamBindingRecord>, DbError>;

    async fn save_issue_watermark(&self, watermark: DateTime<Utc>) -> Result<(), DbError>;

    async fn load_issue_watermark(&self) -> Result<Option<DateTime<Utc>>, DbError>;

    async fn upsert_outage_mutation(
        &self,
        mutation: &BufferedOutboundMutation,
    ) -> Result<(), DbError>;

    async fn delete_outage_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), DbError>;

    async fn list_outage_mutations(&self) -> Result<Vec<BufferedOutboundMutation>, DbError>;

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

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError>;

    /// Atomically validates/updates the ticket workflow AND upserts the durable outage outbox
    /// entry inside a single database transaction so a crash or write failure can never leave
    /// a transitioned ticket missing its outbox mutation.
    async fn apply_ticket_workflow_steps_with_outbox(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: &BufferedOutboundMutation,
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

/// Production [`SyncStore`] backed by PostgreSQL repositories and durable sync state tables.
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

    async fn save_team_binding(&self, binding: &TeamBindingRecord) -> Result<(), DbError> {
        upsert_team_binding_on(self.work.pool(), binding).await
    }

    async fn save_team_enrollment(
        &self,
        binding: &TeamBindingRecord,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        let mut tx = self.work.pool().begin().await?;
        LinearStatusMappingRepository::replace_team_mappings_in_tx(
            &mut tx,
            &binding.org_id,
            &binding.team_id,
            mappings,
        )
        .await?;
        upsert_team_binding_on(&mut *tx, binding).await?;
        tx.commit().await?;
        Ok(())
    }

    async fn list_team_bindings(&self) -> Result<Vec<TeamBindingRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, team_id, linear_team_id
            FROM linear_team_bindings
            ORDER BY org_id ASC, team_id ASC
            "#,
        )
        .fetch_all(self.work.pool())
        .await?;

        let mut bindings = Vec::with_capacity(rows.len());
        for row in rows {
            bindings.push(TeamBindingRecord {
                org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
                team_id: TeamId::new(row.try_get::<String, _>("team_id")?)?,
                linear_team_id: row.try_get("linear_team_id")?,
            });
        }
        Ok(bindings)
    }

    async fn save_issue_watermark(&self, watermark: DateTime<Utc>) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO linear_sync_watermarks (scope_key, last_issue_updated_at)
            VALUES ($1, $2)
            ON CONFLICT (scope_key) DO UPDATE SET
                last_issue_updated_at = GREATEST(
                    linear_sync_watermarks.last_issue_updated_at,
                    EXCLUDED.last_issue_updated_at
                ),
                updated_at = NOW()
            "#,
        )
        .bind(ISSUE_WATERMARK_SCOPE_KEY)
        .bind(watermark)
        .execute(self.work.pool())
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    async fn load_issue_watermark(&self) -> Result<Option<DateTime<Utc>>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT last_issue_updated_at
            FROM linear_sync_watermarks
            WHERE scope_key = $1
            "#,
        )
        .bind(ISSUE_WATERMARK_SCOPE_KEY)
        .fetch_optional(self.work.pool())
        .await?;

        row.map(|r| r.try_get::<DateTime<Utc>, _>("last_issue_updated_at"))
            .transpose()
            .map_err(DbError::from)
    }

    async fn upsert_outage_mutation(
        &self,
        mutation: &BufferedOutboundMutation,
    ) -> Result<(), DbError> {
        upsert_outage_mutation_on(self.work.pool(), mutation).await
    }

    async fn delete_outage_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), DbError> {
        sqlx::query(
            r#"
            DELETE FROM linear_sync_outbox
            WHERE org_id = $1 AND ticket_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .execute(self.work.pool())
        .await?;
        Ok(())
    }

    async fn list_outage_mutations(&self) -> Result<Vec<BufferedOutboundMutation>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                org_id,
                team_id,
                ticket_id,
                linear_issue_id,
                target_stage,
                target_linear_state_id,
                expected_prior_stage,
                had_active_execution,
                enqueued_at,
                coalesced_count
            FROM linear_sync_outbox
            ORDER BY seq ASC
            "#,
        )
        .fetch_all(self.work.pool())
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let prior_raw: Option<String> = row.try_get("expected_prior_stage")?;
            let coalesced_raw: i32 = row.try_get("coalesced_count")?;
            out.push(BufferedOutboundMutation {
                org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
                team_id: TeamId::new(row.try_get::<String, _>("team_id")?)?,
                ticket_id: TicketId::new(row.try_get::<String, _>("ticket_id")?)?,
                linear_issue_id: row.try_get("linear_issue_id")?,
                target_stage: ticket_stage_from_str(&row.try_get::<String, _>("target_stage")?)?,
                target_linear_state_id: row.try_get("target_linear_state_id")?,
                expected_prior_stage: prior_raw
                    .as_deref()
                    .map(ticket_stage_from_str)
                    .transpose()?,
                had_active_execution: row.try_get("had_active_execution")?,
                enqueued_at: row.try_get("enqueued_at")?,
                coalesced_count: u32::try_from(coalesced_raw).unwrap_or(0),
            });
        }
        Ok(out)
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

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        self.work
            .apply_ticket_workflow_steps(org_id, ticket_id, steps)
            .await
    }

    async fn apply_ticket_workflow_steps_with_outbox(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: &BufferedOutboundMutation,
    ) -> Result<bool, DbError> {
        let mut tx = self.work.pool().begin().await?;
        let applied =
            WorkRepository::apply_ticket_workflow_steps_in_tx(&mut tx, org_id, ticket_id, steps)
                .await?;
        if !applied {
            return Ok(false);
        }
        upsert_outage_mutation_on(&mut *tx, mutation).await?;
        tx.commit().await?;
        Ok(true)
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
        self.work
            .has_active_execution_in_subtree(org_id, ticket_id)
            .await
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

async fn upsert_team_binding_on<'e, E>(
    executor: E,
    binding: &TeamBindingRecord,
) -> Result<(), DbError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO linear_team_bindings (org_id, team_id, linear_team_id)
        VALUES ($1, $2, $3)
        ON CONFLICT (org_id, team_id) DO UPDATE SET
            linear_team_id = EXCLUDED.linear_team_id,
            updated_at = NOW()
        "#,
    )
    .bind(binding.org_id.as_str())
    .bind(binding.team_id.as_str())
    .bind(&binding.linear_team_id)
    .execute(executor)
    .await
    .map_err(map_write_error)?;
    Ok(())
}

async fn upsert_outage_mutation_on<'e, E>(
    executor: E,
    mutation: &BufferedOutboundMutation,
) -> Result<(), DbError>
where
    E: sqlx::Executor<'e, Database = sqlx::Postgres>,
{
    let coalesced = i32::try_from(mutation.coalesced_count).unwrap_or(i32::MAX);
    sqlx::query(
        r#"
        INSERT INTO linear_sync_outbox (
            org_id,
            team_id,
            ticket_id,
            linear_issue_id,
            target_stage,
            target_linear_state_id,
            expected_prior_stage,
            had_active_execution,
            enqueued_at,
            coalesced_count
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
        ON CONFLICT (org_id, ticket_id) DO UPDATE SET
            team_id = EXCLUDED.team_id,
            linear_issue_id = EXCLUDED.linear_issue_id,
            target_stage = EXCLUDED.target_stage,
            target_linear_state_id = EXCLUDED.target_linear_state_id,
            expected_prior_stage = COALESCE(
                linear_sync_outbox.expected_prior_stage,
                EXCLUDED.expected_prior_stage
            ),
            had_active_execution = linear_sync_outbox.had_active_execution
                OR EXCLUDED.had_active_execution,
            enqueued_at = EXCLUDED.enqueued_at,
            coalesced_count = GREATEST(
                linear_sync_outbox.coalesced_count + 1,
                EXCLUDED.coalesced_count
            )
        "#,
    )
    .bind(mutation.org_id.as_str())
    .bind(mutation.team_id.as_str())
    .bind(mutation.ticket_id.as_str())
    .bind(&mutation.linear_issue_id)
    .bind(mutation.target_stage.as_str())
    .bind(&mutation.target_linear_state_id)
    .bind(mutation.expected_prior_stage.map(TicketStage::as_str))
    .bind(mutation.had_active_execution)
    .bind(mutation.enqueued_at)
    .bind(coalesced)
    .execute(executor)
    .await
    .map_err(map_write_error)?;
    Ok(())
}
