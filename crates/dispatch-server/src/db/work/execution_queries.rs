//! Execution run read queries, subtree activity checks, and row mapping.

use dispatch_core::{AgentId, ExecutionId, ExecutionRecord, HostId, OrgId, ProjectId, TicketId};
use sqlx::Row;

use crate::db::{DbError, execution_outcome_from_str, stop_scope_from_str};

use super::types::{ExecutionRunRecord, WorkRepository};

impl WorkRepository {
    pub async fn get_execution_run(
        &self,
        org_id: &OrgId,
        execution_id: &ExecutionId,
    ) -> Result<Option<ExecutionRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(execution_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_execution_row).transpose()
    }

    pub async fn list_active_execution_runs(&self) -> Result<Vec<ExecutionRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            WHERE outcome IN ('running', 'cancelling', 'unknown_hold')
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_execution_row).collect()
    }

    pub async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            WHERE org_id = $1 AND ticket_id = $2
            ORDER BY started_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_execution_row).collect()
    }

    pub async fn list_active_execution_run_records_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note,
                started_at, updated_at, finished_at
            FROM execution_runs
            WHERE org_id = $1
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            ORDER BY started_at DESC, id DESC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_execution_run_record_row).collect()
    }

    pub async fn list_execution_run_records_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note,
                started_at, updated_at, finished_at
            FROM execution_runs
            WHERE org_id = $1 AND ticket_id = $2
            ORDER BY started_at DESC, id DESC
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_execution_run_record_row).collect()
    }

    /// Returns `true` when any active or held execution (`running`, `cancelling`, or
    /// `unknown_hold`) exists on `ticket_id`, any durable descendant ticket under
    /// `tickets.parent_ticket_id`, or any run recording `ticket_id` in `ancestor_ticket_ids`.
    pub async fn has_active_execution_in_subtree(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError> {
        let row = sqlx::query(
            r#"
            WITH RECURSIVE subtree(id, project_id) AS (
                SELECT id, project_id
                FROM tickets
                WHERE org_id = $1 AND id = $2
                UNION
                SELECT t.id, t.project_id
                FROM tickets t
                INNER JOIN subtree s ON t.parent_ticket_id = s.id AND t.project_id = s.project_id
                WHERE t.org_id = $1
            )
            SELECT EXISTS (
                SELECT 1
                FROM execution_runs er
                WHERE er.org_id = $1
                  AND er.outcome IN ('running', 'cancelling', 'unknown_hold')
                  AND (
                      er.ticket_id IN (SELECT id FROM subtree)
                      OR $2 = ANY(er.ancestor_ticket_ids)
                  )
            ) AS has_active
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_one(&self.pool)
        .await?;

        Ok(row.try_get::<bool, _>("has_active")?)
    }
}

pub(super) fn map_execution_row(row: &sqlx::postgres::PgRow) -> Result<ExecutionRecord, DbError> {
    let ancestor_raw: Vec<String> = row.try_get("ancestor_ticket_ids")?;
    let mut ancestors = Vec::with_capacity(ancestor_raw.len());
    for raw in ancestor_raw {
        ancestors.push(TicketId::new(raw)?);
    }

    let outcome = execution_outcome_from_str(&row.try_get::<String, _>("outcome")?)?;
    let stop_requested = row
        .try_get::<Option<String>, _>("stop_requested")?
        .map(|s| stop_scope_from_str(&s))
        .transpose()?;

    Ok(ExecutionRecord::from_persisted(
        ExecutionId::new(row.try_get::<String, _>("id")?)?,
        OrgId::new(row.try_get::<String, _>("org_id")?)?,
        ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        TicketId::new(row.try_get::<String, _>("ticket_id")?)?,
        ancestors,
        AgentId::new(row.try_get::<String, _>("agent_id")?)?,
        row.try_get::<Option<String>, _>("host_id")?
            .map(HostId::new)
            .transpose()?,
        outcome,
        stop_requested,
        row.try_get("hold_reason")?,
        row.try_get("reconciliation_note")?,
    )?)
}

fn map_execution_run_record_row(
    row: &sqlx::postgres::PgRow,
) -> Result<ExecutionRunRecord, DbError> {
    Ok(ExecutionRunRecord {
        record: map_execution_row(row)?,
        started_at: row.try_get("started_at")?,
        updated_at: row.try_get("updated_at")?,
        finished_at: row.try_get("finished_at")?,
    })
}
