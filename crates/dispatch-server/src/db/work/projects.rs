//! Project CRUD, status transitions, atomic usage deltas, and row mapping.

use dispatch_core::{GuardrailError, OrgId, ProductId, ProjectId, ProjectUsage};
use sqlx::Row;

use crate::db::{DbError, map_write_error};

use super::types::{ProjectRecord, ProjectStatus, WorkRepository};

impl WorkRepository {
    pub async fn create_project(&self, project: &ProjectRecord) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO projects (
                id,
                org_id,
                product_id,
                title,
                description,
                status,
                active_secs,
                attempts,
                review_rounds,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
            "#,
        )
        .bind(project.id.as_str())
        .bind(project.org_id.as_str())
        .bind(project.product_id.as_str())
        .bind(&project.title)
        .bind(&project.description)
        .bind(project.status.as_str())
        .bind(project.usage.active_secs)
        .bind(project.usage.attempts)
        .bind(project.usage.review_rounds)
        .bind(project.created_at)
        .bind(project.updated_at)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(())
    }

    pub async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, title, description, status,
                active_secs, attempts, review_rounds, created_at, updated_at
            FROM projects
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_project_row).transpose()
    }

    pub async fn list_projects_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, title, description, status,
                active_secs, attempts, review_rounds, created_at, updated_at
            FROM projects
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_project_row).collect()
    }

    pub async fn update_project_status(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        status: ProjectStatus,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            UPDATE projects
            SET status = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .bind(status.as_str())
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }

    /// Atomically adds non-negative cumulative usage deltas to a project so concurrent completions
    /// cannot overwrite or regress guardrail usage counters.
    pub async fn record_project_usage_delta(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        delta: ProjectUsage,
    ) -> Result<Option<ProjectUsage>, DbError> {
        if delta.active_secs < 0 || delta.attempts < 0 || delta.review_rounds < 0 {
            return Err(GuardrailError::NegativeMeasurement.into());
        }
        let row = sqlx::query(
            r#"
            UPDATE projects
            SET
                active_secs = active_secs + $3,
                attempts = attempts + $4,
                review_rounds = review_rounds + $5,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            RETURNING active_secs, attempts, review_rounds
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .bind(delta.active_secs)
        .bind(delta.attempts)
        .bind(delta.review_rounds)
        .fetch_optional(&self.pool)
        .await
        .map_err(map_write_error)?;

        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(ProjectUsage {
            active_secs: row.try_get("active_secs")?,
            attempts: row.try_get("attempts")?,
            review_rounds: row.try_get("review_rounds")?,
        }))
    }
}

fn map_project_row(row: &sqlx::postgres::PgRow) -> Result<ProjectRecord, DbError> {
    Ok(ProjectRecord {
        id: ProjectId::new(row.try_get::<String, _>("id")?)?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        title: row.try_get("title")?,
        description: row.try_get("description")?,
        status: ProjectStatus::parse(&row.try_get::<String, _>("status")?)?,
        usage: ProjectUsage {
            active_secs: row.try_get("active_secs")?,
            attempts: row.try_get("attempts")?,
            review_rounds: row.try_get("review_rounds")?,
        },
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}
