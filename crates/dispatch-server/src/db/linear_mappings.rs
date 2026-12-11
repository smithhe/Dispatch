//! Per-team Linear workflow state mapping repository.

use dispatch_core::{OrgId, TeamId, TicketStage};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};

use super::{DbError, map_write_error, ticket_stage_from_str};

/// Maps a canonical Dispatch [`TicketStage`] to a team's Linear workflow state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearTeamStatusMapping {
    pub org_id: OrgId,
    pub team_id: TeamId,
    pub stage: TicketStage,
    pub linear_state_id: String,
    pub linear_state_name: String,
    pub linear_state_type: String,
}

#[derive(Debug, Clone)]
pub struct LinearStatusMappingRepository {
    pool: PgPool,
}

impl LinearStatusMappingRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn upsert_mapping(&self, mapping: &LinearTeamStatusMapping) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        // Lock parent `teams` row `FOR SHARE` first so `upsert_mapping` obeys the same top-down
        // lock order (`teams` -> `linear_team_status_mappings`) as `replace_team_mappings`.
        let team_exists = sqlx::query(
            r#"
            SELECT id
            FROM teams
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(mapping.org_id.as_str())
        .bind(mapping.team_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if team_exists.is_none() {
            return Err(DbError::NotFound {
                entity: "team",
                id: mapping.team_id.to_string(),
            });
        }

        let res = sqlx::query(
            r#"
            INSERT INTO linear_team_status_mappings (
                org_id,
                team_id,
                stage,
                linear_state_id,
                linear_state_name,
                linear_state_type
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (team_id, stage) DO UPDATE SET
                linear_state_id = EXCLUDED.linear_state_id,
                linear_state_name = EXCLUDED.linear_state_name,
                linear_state_type = EXCLUDED.linear_state_type,
                updated_at = NOW()
            WHERE linear_team_status_mappings.org_id = EXCLUDED.org_id
            "#,
        )
        .bind(mapping.org_id.as_str())
        .bind(mapping.team_id.as_str())
        .bind(mapping.stage.as_str())
        .bind(&mapping.linear_state_id)
        .bind(&mapping.linear_state_name)
        .bind(&mapping.linear_state_type)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        if res.rows_affected() == 0 {
            return Err(DbError::Conflict(format!(
                "status mapping for team `{}` org mismatch",
                mapping.team_id
            )));
        }

        tx.commit().await?;
        Ok(())
    }

    /// Atomically replaces all status mappings for `(org_id, team_id)` in a single transaction.
    pub async fn replace_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;
        Self::replace_team_mappings_in_tx(&mut tx, org_id, team_id, mappings).await?;
        tx.commit().await?;
        Ok(())
    }

    pub(crate) async fn replace_team_mappings_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        for mapping in mappings {
            if &mapping.org_id != org_id || &mapping.team_id != team_id {
                return Err(DbError::Conflict(format!(
                    "mapping team/org mismatch for team `{team_id}`"
                )));
            }
        }

        // Lock parent team row `FOR UPDATE` so concurrent replacements serialize cleanly instead
        // of interleaving DELETE + INSERT under `READ COMMITTED`.
        let team_exists = sqlx::query(
            r#"
            SELECT id
            FROM teams
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;
        if team_exists.is_none() {
            return Err(DbError::NotFound {
                entity: "team",
                id: team_id.to_string(),
            });
        }

        sqlx::query(
            r#"
            DELETE FROM linear_team_status_mappings
            WHERE org_id = $1 AND team_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .execute(&mut **tx)
        .await?;

        for mapping in mappings {
            sqlx::query(
                r#"
                INSERT INTO linear_team_status_mappings (
                    org_id,
                    team_id,
                    stage,
                    linear_state_id,
                    linear_state_name,
                    linear_state_type
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                "#,
            )
            .bind(mapping.org_id.as_str())
            .bind(mapping.team_id.as_str())
            .bind(mapping.stage.as_str())
            .bind(&mapping.linear_state_id)
            .bind(&mapping.linear_state_name)
            .bind(&mapping.linear_state_type)
            .execute(&mut **tx)
            .await
            .map_err(map_write_error)?;
        }

        Ok(())
    }

    pub async fn list_for_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Vec<LinearTeamStatusMapping>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, team_id, stage, linear_state_id, linear_state_name, linear_state_type
            FROM linear_team_status_mappings
            WHERE org_id = $1 AND team_id = $2
            ORDER BY stage ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_status_row).collect()
    }

    pub async fn find_by_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        stage: TicketStage,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT org_id, team_id, stage, linear_state_id, linear_state_name, linear_state_type
            FROM linear_team_status_mappings
            WHERE org_id = $1 AND team_id = $2 AND stage = $3
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .bind(stage.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_status_row).transpose()
    }

    pub async fn find_by_linear_state(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        linear_state_id: &str,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT org_id, team_id, stage, linear_state_id, linear_state_name, linear_state_type
            FROM linear_team_status_mappings
            WHERE org_id = $1 AND team_id = $2 AND linear_state_id = $3
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .bind(linear_state_id)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_status_row).transpose()
    }
}

fn map_status_row(row: &sqlx::postgres::PgRow) -> Result<LinearTeamStatusMapping, DbError> {
    Ok(LinearTeamStatusMapping {
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        team_id: TeamId::new(row.try_get::<String, _>("team_id")?)?,
        stage: ticket_stage_from_str(&row.try_get::<String, _>("stage")?)?,
        linear_state_id: row.try_get("linear_state_id")?,
        linear_state_name: row.try_get("linear_state_name")?,
        linear_state_type: row.try_get("linear_state_type")?,
    })
}
