//! Read queries for project guardrails and active execution snapshots.

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ExecutionId, ExecutionRecord, HostId, OrgId, ProjectGuardrails, ProjectId, TicketId,
};
use sqlx::Row;

use crate::db::{DbError, execution_outcome_from_str, stop_scope_from_str};
use crate::worker::{ActiveExecutionSnapshot, WorkerError};

use super::backend::PostgresWorkerBackend;
use super::errors::map_db_error;

impl PostgresWorkerBackend {
    pub(super) async fn get_project_guardrails_inner(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectGuardrails>, WorkerError> {
        let row = sqlx::query(
            r#"
            SELECT max_active_secs, max_attempts, max_review_rounds
            FROM projects
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_error(e.into()))?;

        let Some(row) = row else {
            return Ok(None);
        };
        let max_active: Option<i64> = row
            .try_get("max_active_secs")
            .map_err(|e| map_db_error(e.into()))?;
        let max_attempts: Option<i32> = row
            .try_get("max_attempts")
            .map_err(|e| map_db_error(e.into()))?;
        let max_review_rounds: Option<i32> = row
            .try_get("max_review_rounds")
            .map_err(|e| map_db_error(e.into()))?;
        match (max_active, max_attempts, max_review_rounds) {
            (Some(active), Some(attempts), Some(reviews)) => {
                ProjectGuardrails::new(active, attempts, reviews)
                    .map(Some)
                    .map_err(|e| map_db_error(DbError::from(e)))
            }
            _ => Ok(None),
        }
    }

    pub(super) async fn get_active_execution_for_ticket_inner(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<ActiveExecutionSnapshot>, WorkerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason,
                reconciliation_note, started_at
            FROM execution_runs
            WHERE org_id = $1
              AND ticket_id = $2
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            ORDER BY started_at ASC, id ASC
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let Some(row) = row else {
            return Ok(None);
        };

        let record = map_active_execution_row(&row).map_err(map_db_error)?;
        let started_at: DateTime<Utc> = row
            .try_get("started_at")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        let reported_elapsed_secs = self
            .reported_elapsed
            .read()
            .await
            .get(org_id, record.execution_id());

        Ok(Some(ActiveExecutionSnapshot {
            record,
            started_at,
            reported_elapsed_secs,
        }))
    }
}

fn map_active_execution_row(row: &sqlx::postgres::PgRow) -> Result<ExecutionRecord, DbError> {
    let ancestor_strings: Vec<String> = row.try_get("ancestor_ticket_ids")?;
    let mut ancestors = Vec::with_capacity(ancestor_strings.len());
    for raw in ancestor_strings {
        ancestors.push(TicketId::new(raw)?);
    }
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
        execution_outcome_from_str(&row.try_get::<String, _>("outcome")?)?,
        stop_requested,
        row.try_get("hold_reason")?,
        row.try_get("reconciliation_note")?,
    )?)
}
