//! Routine CRUD, enablement toggles, run timestamps, and row mapping.

use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, OrgId, ProductId, ProjectId};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::types::{RoutineRecord, WorkRepository};

impl WorkRepository {
    pub async fn create_routine(&self, routine: &RoutineRecord) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO routines (
                id,
                org_id,
                product_id,
                project_id,
                assigned_agent_id,
                name,
                schedule_cron,
                prompt_template,
                enabled,
                last_run_at,
                next_run_at,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            "#,
        )
        .bind(&routine.id)
        .bind(routine.org_id.as_str())
        .bind(routine.product_id.as_str())
        .bind(routine.project_id.as_ref().map(ProjectId::as_str))
        .bind(routine.assigned_agent_id.as_ref().map(AgentId::as_str))
        .bind(&routine.name)
        .bind(&routine.schedule_cron)
        .bind(&routine.prompt_template)
        .bind(routine.enabled)
        .bind(routine.last_run_at)
        .bind(routine.next_run_at)
        .bind(routine.created_at)
        .bind(routine.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, assigned_agent_id, name,
                schedule_cron, prompt_template, enabled, last_run_at, next_run_at,
                created_at, updated_at
            FROM routines
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_routine_row).transpose()
    }

    pub async fn list_routines_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RoutineRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, assigned_agent_id, name,
                schedule_cron, prompt_template, enabled, last_run_at, next_run_at,
                created_at, updated_at
            FROM routines
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_routine_row).collect()
    }

    pub async fn set_routine_enabled(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        enabled: bool,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            UPDATE routines
            SET enabled = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .bind(enabled)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn record_routine_run(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        last_run_at: DateTime<Utc>,
        next_run_at: Option<DateTime<Utc>>,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            UPDATE routines
            SET last_run_at = $3, next_run_at = $4, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .bind(last_run_at)
        .bind(next_run_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }
}

fn map_routine_row(row: &sqlx::postgres::PgRow) -> Result<RoutineRecord, DbError> {
    Ok(RoutineRecord {
        id: row.try_get("id")?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        project_id: row
            .try_get::<Option<String>, _>("project_id")?
            .map(ProjectId::new)
            .transpose()?,
        assigned_agent_id: row
            .try_get::<Option<String>, _>("assigned_agent_id")?
            .map(AgentId::new)
            .transpose()?,
        name: row.try_get("name")?,
        schedule_cron: row.try_get("schedule_cron")?,
        prompt_template: row.try_get("prompt_template")?,
        enabled: row.try_get("enabled")?,
        last_run_at: row.try_get("last_run_at")?,
        next_run_at: row.try_get("next_run_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
