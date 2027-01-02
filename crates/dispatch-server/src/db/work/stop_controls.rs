//! Project and ticket stop controls, active-run propagation, and row parsing.

use dispatch_core::{ExecutionError, OrgId, ProjectId, StopControl, StopScope, TicketId};
use sqlx::Row;

use crate::db::{DbError, map_write_error, stop_scope_from_str};

use super::types::{PersistedStopControls, WorkRepository};

impl WorkRepository {
    /// Atomically persists a `Stop Project` control and propagates it to all active executions under
    /// `(org_id, project_id)` (`Running -> Cancelling` with `stop_requested = 'project'`, and upgrading
    /// `Cancelling`/`UnknownHold` `stop_requested` monotonically to `'project'`).
    ///
    /// Returns the number of active execution rows affected.
    pub async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, DbError> {
        if control.scope() != StopScope::Project {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Project,
                actual: control.scope(),
            }
            .into());
        }

        let mut tx = self.pool.begin().await?;

        let project_row = sqlx::query(
            r#"
            SELECT id
            FROM projects
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        if project_row.is_none() {
            return Err(DbError::NotFound {
                entity: "project",
                id: project_id.to_string(),
            });
        }

        let res = sqlx::query(
            r#"
            INSERT INTO stop_controls (org_id, scope, project_id, reason)
            VALUES ($1, 'project', $2, $3)
            ON CONFLICT (project_id) WHERE scope = 'project' DO UPDATE SET
                reason = EXCLUDED.reason,
                updated_at = NOW()
            WHERE stop_controls.org_id = EXCLUDED.org_id
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .bind(control.reason())
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        if res.rows_affected() == 0 {
            return Err(DbError::Conflict(format!(
                "project stop control `{project_id}` org mismatch"
            )));
        }

        let propagated = sqlx::query(
            r#"
            UPDATE execution_runs
            SET
                outcome = CASE WHEN outcome = 'running' THEN 'cancelling' ELSE outcome END,
                stop_requested = 'project',
                updated_at = NOW()
            WHERE org_id = $1
              AND project_id = $2
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(propagated.rows_affected())
    }

    pub async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'project' AND project_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Atomically persists a `Stop Ticket` control and propagates it to all active executions on
    /// `ticket_id` and its durable descendant subtree (`tickets.parent_ticket_id`), transitioning
    /// `Running -> Cancelling` with `stop_requested = 'ticket'` while never downgrading an
    /// existing `'project'` stop scope.
    ///
    /// Returns the number of active execution rows affected.
    pub async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, DbError> {
        if control.scope() != StopScope::Ticket {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Ticket,
                actual: control.scope(),
            }
            .into());
        }

        let mut tx = self.pool.begin().await?;

        // Lock parent project `FOR NO KEY UPDATE` first to serialize against concurrent
        // `insert_execution_run` (`FOR SHARE` on `projects`) before taking the recursive subtree
        // snapshot, preventing both stale-subtree stop-bypass races and ticket lock-order deadlocks.
        let project_row = sqlx::query(
            r#"
            SELECT project_id
            FROM tickets
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(project_row) = project_row else {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: ticket_id.to_string(),
            });
        };
        let project_id: String = project_row.try_get("project_id")?;

        let project_locked = sqlx::query(
            r#"
            SELECT id
            FROM projects
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(&project_id)
        .fetch_optional(&mut *tx)
        .await?;
        if project_locked.is_none() {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: ticket_id.to_string(),
            });
        }

        // Lock the target ticket and all durable descendants in deterministic ID order so no
        // concurrent `insert_execution_run` can slip in underneath the stop.
        let subtree_rows = sqlx::query(
            r#"
            WITH RECURSIVE subtree(id) AS (
                SELECT id
                FROM tickets
                WHERE org_id = $1 AND project_id = $3 AND id = $2
                UNION
                SELECT t.id
                FROM tickets t
                INNER JOIN subtree s ON t.parent_ticket_id = s.id
                WHERE t.org_id = $1 AND t.project_id = $3
            )
            SELECT t.id
            FROM tickets t
            INNER JOIN subtree s ON t.id = s.id
            WHERE t.org_id = $1 AND t.project_id = $3
            ORDER BY t.id ASC
            FOR NO KEY UPDATE OF t
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(&project_id)
        .fetch_all(&mut *tx)
        .await?;

        if subtree_rows.is_empty() {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: ticket_id.to_string(),
            });
        }

        let mut subtree_ids = Vec::with_capacity(subtree_rows.len());
        for row in subtree_rows {
            subtree_ids.push(row.try_get::<String, _>("id")?);
        }

        let res = sqlx::query(
            r#"
            INSERT INTO stop_controls (org_id, scope, ticket_id, reason)
            VALUES ($1, 'ticket', $2, $3)
            ON CONFLICT (ticket_id) WHERE scope = 'ticket' DO UPDATE SET
                reason = EXCLUDED.reason,
                updated_at = NOW()
            WHERE stop_controls.org_id = EXCLUDED.org_id
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(control.reason())
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        if res.rows_affected() == 0 {
            return Err(DbError::Conflict(format!(
                "ticket stop control `{ticket_id}` org mismatch"
            )));
        }

        let propagated = sqlx::query(
            r#"
            UPDATE execution_runs
            SET
                outcome = CASE WHEN outcome = 'running' THEN 'cancelling' ELSE outcome END,
                stop_requested = COALESCE(stop_requested, 'ticket'),
                updated_at = NOW()
            WHERE org_id = $1
              AND project_id = $4
              AND (ticket_id = ANY($2) OR $3 = ANY(ancestor_ticket_ids))
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            "#,
        )
        .bind(org_id.as_str())
        .bind(&subtree_ids)
        .bind(ticket_id.as_str())
        .bind(&project_id)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(propagated.rows_affected())
    }

    pub async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'ticket' AND ticket_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT scope, project_id, ticket_id, reason
            FROM stop_controls
            WHERE org_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        parse_stop_control_rows(&rows)
    }
}

pub(super) fn parse_stop_control_rows(
    rows: &[sqlx::postgres::PgRow],
) -> Result<PersistedStopControls, DbError> {
    let mut controls = PersistedStopControls::default();
    for row in rows {
        let scope = stop_scope_from_str(&row.try_get::<String, _>("scope")?)?;
        let reason: String = row.try_get("reason")?;
        let control = StopControl::new(scope, reason)?;
        match scope {
            StopScope::Project => {
                let project_id =
                    row.try_get::<Option<String>, _>("project_id")?
                        .ok_or_else(|| {
                            DbError::InvalidData(
                                "project stop control missing project_id".to_string(),
                            )
                        })?;
                controls
                    .projects
                    .push((ProjectId::new(project_id)?, control));
            }
            StopScope::Ticket => {
                let ticket_id =
                    row.try_get::<Option<String>, _>("ticket_id")?
                        .ok_or_else(|| {
                            DbError::InvalidData(
                                "ticket stop control missing ticket_id".to_string(),
                            )
                        })?;
                controls.tickets.push((TicketId::new(ticket_id)?, control));
            }
        }
    }
    Ok(controls)
}
