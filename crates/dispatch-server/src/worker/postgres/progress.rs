//! Atomic progress heartbeat persistence and completed-execution cache pruning.

use std::collections::HashSet;

use dispatch_core::{ExecutionId, OrgId, ProjectId, ProjectUsage};
use sqlx::Row;

use crate::db::{DbError, map_write_error};
use crate::worker::{WorkerError, WorkerProgressEntry};

use super::backend::PostgresWorkerBackend;
use super::elapsed_cache::REPORTED_ELAPSED_PRUNE_THRESHOLD;
use super::errors::map_db_error;

impl PostgresWorkerBackend {
    /// Sweeps any cached `reported_elapsed` entries whose executions are no longer active in
    /// PostgreSQL (`outcome NOT IN ('running', 'cancelling', 'unknown_hold')`). Live executions
    /// are never evicted.
    pub async fn prune_completed_reported_elapsed(&self) -> Result<usize, WorkerError> {
        let candidates: Vec<(OrgId, ExecutionId)> = {
            let guard = self.reported_elapsed.read().await;
            guard.entries.keys().cloned().collect()
        };
        self.prune_completed_reported_elapsed_keys(candidates).await
    }

    async fn prune_completed_reported_elapsed_keys(
        &self,
        candidates: Vec<(OrgId, ExecutionId)>,
    ) -> Result<usize, WorkerError> {
        if candidates.is_empty() {
            return Ok(0);
        }
        let ids: Vec<String> = candidates
            .iter()
            .map(|(_, exec_id)| exec_id.as_str().to_string())
            .collect();
        let rows = sqlx::query(
            r#"
            SELECT org_id, id
            FROM execution_runs
            WHERE id = ANY($1)
              AND outcome IN ('running', 'cancelling', 'unknown_hold')
            "#,
        )
        .bind(&ids)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;

        let mut active_keys = HashSet::with_capacity(rows.len());
        for row in rows {
            let org = OrgId::new(
                row.try_get::<String, _>("org_id")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
            )
            .map_err(|_| WorkerError::Internal)?;
            let exec = ExecutionId::new(
                row.try_get::<String, _>("id")
                    .map_err(|err| map_db_error(DbError::from(err)))?,
            )
            .map_err(|_| WorkerError::Internal)?;
            active_keys.insert((org, exec));
        }

        let checked_keys: HashSet<(OrgId, ExecutionId)> = candidates.into_iter().collect();
        let mut guard = self.reported_elapsed.write().await;
        Ok(guard.prune_inactive(
            &checked_keys,
            &active_keys,
            REPORTED_ELAPSED_PRUNE_THRESHOLD,
        ))
    }

    pub(super) async fn record_progress_inner(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        entry: WorkerProgressEntry,
    ) -> Result<ProjectUsage, WorkerError> {
        let idempotency_guard = if let Some(ref idempotency_key) = entry.idempotency_key {
            match self
                .progress_idempotency
                .acquire_or_wait(org_id, &entry.ticket_id, idempotency_key)
                .await
            {
                Ok(guard) => Some(guard),
                Err(_committed_usage) => {
                    // Leader has already committed; load fresh post-commit `ProjectUsage` so we
                    // never return stale pre-commit `active_secs` or miss subsequent increments.
                    let row = sqlx::query(
                        r#"
                        SELECT active_secs, attempts, review_rounds
                        FROM projects
                        WHERE org_id = $1 AND id = $2
                        "#,
                    )
                    .bind(org_id.as_str())
                    .bind(project_id.as_str())
                    .fetch_optional(self.repos.pool())
                    .await
                    .map_err(|err| map_db_error(DbError::from(err)))?
                    .ok_or(WorkerError::NotFound)?;

                    return Ok(ProjectUsage {
                        active_secs: row
                            .try_get("active_secs")
                            .map_err(|err| map_db_error(DbError::from(err)))?,
                        attempts: row
                            .try_get("attempts")
                            .map_err(|err| map_db_error(DbError::from(err)))?,
                        review_rounds: row
                            .try_get("review_rounds")
                            .map_err(|err| map_db_error(DbError::from(err)))?,
                    });
                }
            }
        } else {
            None
        };

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        // Lock and update `projects` BEFORE `execution_runs` to match the global
        // `projects -> tickets -> execution_runs` lock hierarchy in `WorkRepository`
        // (`set_project_stop` / `set_ticket_stop`) and prevent AB-BA deadlocks (`40P01`).
        let row = sqlx::query(
            r#"
            UPDATE projects
            SET
                active_secs = active_secs + $3,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            RETURNING active_secs, attempts, review_rounds
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .bind(entry.elapsed_secs_delta)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?
        .ok_or(WorkerError::NotFound)?;

        let usage = ProjectUsage {
            active_secs: row
                .try_get("active_secs")
                .map_err(|err| map_db_error(DbError::from(err)))?,
            attempts: row
                .try_get("attempts")
                .map_err(|err| map_db_error(DbError::from(err)))?,
            review_rounds: row
                .try_get("review_rounds")
                .map_err(|err| map_db_error(DbError::from(err)))?,
        };

        let mut execution_still_active = false;
        if let Some(ref execution_id) = entry.execution_id {
            let outcome_row = sqlx::query(
                r#"
                UPDATE execution_runs
                SET updated_at = $3
                WHERE org_id = $1 AND id = $2
                RETURNING outcome
                "#,
            )
            .bind(org_id.as_str())
            .bind(execution_id.as_str())
            .bind(entry.recorded_at)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;
            if let Some(row) = outcome_row {
                let outcome: String = row
                    .try_get("outcome")
                    .map_err(|err| map_db_error(DbError::from(err)))?;
                execution_still_active =
                    matches!(outcome.as_str(), "running" | "cancelling" | "unknown_hold");
            }
        }

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        // Transition `InFlight -> Committed` and wake any waiting duplicates strictly AFTER
        // PostgreSQL commit succeeds. If any earlier step returned `Err` or this future was
        // cancelled/dropped mid-await, `IdempotencyGuard::drop` releases `InFlight` synchronously.
        if let Some(guard) = idempotency_guard {
            guard.commit(usage);
        }

        let prune_candidates = if let Some(ref execution_id) = entry.execution_id {
            let mut guard = self.reported_elapsed.write().await;
            if !execution_still_active {
                guard.remove(org_id, execution_id);
                None
            } else if entry.elapsed_secs_delta > 0 {
                guard.record_delta(
                    org_id.clone(),
                    execution_id.clone(),
                    entry.elapsed_secs_delta,
                    REPORTED_ELAPSED_PRUNE_THRESHOLD,
                )
            } else {
                None
            }
        } else {
            None
        };

        if let Some(candidates) = prune_candidates
            && let Err(err) = self.prune_completed_reported_elapsed_keys(candidates).await
        {
            tracing::warn!(
                error = ?err,
                "failed to sweep completed executions from reported_elapsed cache"
            );
        }

        tracing::info!(
            org_id = %org_id,
            ticket_id = %entry.ticket_id,
            execution_id = ?entry.execution_id,
            agent_id = %entry.agent_id,
            elapsed_secs_delta = entry.elapsed_secs_delta,
            percent_complete = ?entry.percent_complete,
            note_len = entry.note.len(),
            "worker progress heartbeat recorded"
        );

        Ok(usage)
    }
}
