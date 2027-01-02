//! Execution run creation, transactional state updates, and transition validation.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentStatus, ExecutionError, ExecutionOutcome, ExecutionRecord, HostId, StopScope, TicketId,
};
use sqlx::Row;

use crate::db::{
    DbError, agent_status_from_str, execution_outcome_to_str, map_write_error,
    runtime_kind_from_str, stop_scope_from_str, stop_scope_to_str,
};

use super::execution_queries::map_execution_row;
use super::types::WorkRepository;

impl WorkRepository {
    /// Inserts a new [`ExecutionRecord`] inside a transaction under deterministic top-down locks
    /// (`products` -> `projects` -> `tickets` -> `agents`), verifying:
    /// - The parent product is not `archived` when inserting a `Running` execution.
    /// - `ancestor_ticket_ids` exactly matches the authoritative `tickets.parent_ticket_id` chain.
    /// - `agents.runtime_kind` validity, exact `host_id == agents.host_id` on active inserts,
    ///   and `agents.status == 'active'` for `Running` inserts.
    /// - No active project or ticket/ancestor `stop_controls` block a `Running` insert.
    /// - PostgreSQL partial unique indexes fail closed with [`DbError::ActiveExecutionConflict`] if
    ///   the agent or ticket already holds an active execution.
    pub async fn insert_execution_run(&self, record: &ExecutionRecord) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;

        // 1. Discover parent product_id without locking so we can lock top-down
        //    (`products` -> `projects` -> `tickets` -> `agents`) without deadlocking against
        //    product archiving (`products FOR UPDATE` -> `projects FOR NO KEY UPDATE`).
        let project_lookup = sqlx::query(
            r#"
            SELECT product_id
            FROM projects
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(record.project_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(project_lookup) = project_lookup else {
            return Err(DbError::Conflict(format!(
                "project `{}` does not exist under org `{}`",
                record.project_id(),
                record.org_id()
            )));
        };
        let product_id: String = project_lookup.try_get("product_id")?;

        // 2. Lock parent product `FOR SHARE` first and refuse starting `Running` runs under an
        //    archived product.
        let product_row = sqlx::query(
            r#"
            SELECT status
            FROM products
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(&product_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(product_row) = product_row else {
            return Err(DbError::Conflict(format!(
                "product `{product_id}` does not exist under org `{}`",
                record.org_id()
            )));
        };
        let product_status: String = product_row.try_get("status")?;
        if record.outcome() == ExecutionOutcome::Running && product_status == "archived" {
            return Err(DbError::Conflict(format!(
                "cannot start execution under archived product `{product_id}`"
            )));
        }

        // 3. Lock project (`FOR SHARE`) and re-verify `product_id` so concurrent
        //    `set_project_stop` (`FOR NO KEY UPDATE`) and product archiving serialize cleanly.
        let project_row = sqlx::query(
            r#"
            SELECT product_id
            FROM projects
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(record.project_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(project_row) = project_row else {
            return Err(DbError::Conflict(format!(
                "project `{}` does not exist under org `{}`",
                record.project_id(),
                record.org_id()
            )));
        };
        let locked_product_id: String = project_row.try_get("product_id")?;
        if locked_product_id != product_id {
            return Err(DbError::Conflict(format!(
                "project `{}` product binding changed concurrently",
                record.project_id()
            )));
        }

        // Walk and lock (`FOR SHARE`) the authoritative ticket ancestry chain in `tickets` so
        // persisted `ancestor_ticket_ids` matches durable hierarchy and serializes against
        // `set_ticket_stop` (`FOR NO KEY UPDATE`).
        let mut authoritative_ancestors: Vec<TicketId> = Vec::new();
        let mut visited: BTreeSet<TicketId> = BTreeSet::new();
        let mut cursor = Some(record.ticket_id().clone());
        while let Some(current_id) = cursor {
            if !visited.insert(current_id.clone()) {
                return Err(ExecutionError::TicketParentCycle {
                    ticket_id: record.ticket_id().clone(),
                    ancestor_ticket_id: current_id,
                }
                .into());
            }
            let row = sqlx::query(
                r#"
                SELECT parent_ticket_id
                FROM tickets
                WHERE id = $1 AND org_id = $2 AND project_id = $3
                FOR SHARE
                "#,
            )
            .bind(current_id.as_str())
            .bind(record.org_id().as_str())
            .bind(record.project_id().as_str())
            .fetch_optional(&mut *tx)
            .await?;

            let Some(row) = row else {
                return Err(DbError::Conflict(format!(
                    "ticket `{current_id}` does not exist under org `{}` and project `{}`",
                    record.org_id(),
                    record.project_id()
                )));
            };
            let parent = row
                .try_get::<Option<String>, _>("parent_ticket_id")?
                .map(TicketId::new)
                .transpose()?;
            if let Some(ref parent_id) = parent {
                authoritative_ancestors.push(parent_id.clone());
            }
            cursor = parent;
        }

        if authoritative_ancestors.as_slice() != record.ancestor_ticket_ids() {
            return Err(DbError::Conflict(format!(
                "execution `{}` ancestor_ticket_ids {:?} do not match persisted ticket hierarchy {:?}",
                record.execution_id(),
                record.ancestor_ticket_ids(),
                authoritative_ancestors
            )));
        }

        // Lock agent (`FOR SHARE`) to validate runtime kind, exact host binding on
        // active runs, and active status on `Running` inserts.
        let agent_row = sqlx::query(
            r#"
            SELECT runtime_kind, host_id, status
            FROM agents
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(record.agent_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;
        let Some(agent_row) = agent_row else {
            return Err(DbError::Conflict(format!(
                "agent `{}` does not exist under org `{}`",
                record.agent_id(),
                record.org_id()
            )));
        };

        let _runtime = runtime_kind_from_str(&agent_row.try_get::<String, _>("runtime_kind")?)?;
        let agent_host = agent_row
            .try_get::<Option<String>, _>("host_id")?
            .map(HostId::new)
            .transpose()?;
        let agent_status = agent_status_from_str(&agent_row.try_get::<String, _>("status")?)?;

        if record.outcome().holds_ownership_lock() && record.host_id() != agent_host.as_ref() {
            return Err(ExecutionError::AgentHostMismatch {
                agent_id: record.agent_id().clone(),
                expected_host_id: agent_host,
                actual_host_id: record.host_id().cloned(),
            }
            .into());
        }
        if record.outcome() == ExecutionOutcome::Running {
            if agent_status != AgentStatus::Active {
                return Err(ExecutionError::AgentNotActive {
                    agent_id: record.agent_id().clone(),
                    status: agent_status,
                }
                .into());
            }

            let mut chain_ids: Vec<String> = Vec::with_capacity(authoritative_ancestors.len() + 1);
            chain_ids.push(record.ticket_id().as_str().to_string());
            chain_ids.extend(
                authoritative_ancestors
                    .iter()
                    .map(|id| id.as_str().to_string()),
            );

            let stop_row = sqlx::query(
                r#"
                SELECT scope, ticket_id
                FROM stop_controls
                WHERE org_id = $1
                  AND (
                      (scope = 'project' AND project_id = $2)
                      OR (scope = 'ticket' AND ticket_id = ANY($3))
                  )
                ORDER BY CASE WHEN scope = 'project' THEN 0 ELSE 1 END, id ASC
                LIMIT 1
                "#,
            )
            .bind(record.org_id().as_str())
            .bind(record.project_id().as_str())
            .bind(&chain_ids)
            .fetch_optional(&mut *tx)
            .await?;

            if let Some(stop_row) = stop_row {
                let scope = stop_scope_from_str(&stop_row.try_get::<String, _>("scope")?)?;
                return match scope {
                    StopScope::Project => {
                        Err(ExecutionError::ProjectStopped(record.project_id().clone()).into())
                    }
                    StopScope::Ticket => {
                        let stopped_ticket = stop_row
                            .try_get::<Option<String>, _>("ticket_id")?
                            .map(TicketId::new)
                            .transpose()?
                            .unwrap_or_else(|| record.ticket_id().clone());
                        Err(ExecutionError::TicketStopped(stopped_ticket).into())
                    }
                };
            }
        }

        let ancestors: Vec<String> = record
            .ancestor_ticket_ids()
            .iter()
            .map(|id| id.as_str().to_string())
            .collect();
        let finished_at: Option<DateTime<Utc>> = record.outcome().is_terminal().then(Utc::now);

        sqlx::query(
            r#"
            INSERT INTO execution_runs (
                id,
                org_id,
                project_id,
                ticket_id,
                ancestor_ticket_ids,
                agent_id,
                host_id,
                outcome,
                stop_requested,
                hold_reason,
                reconciliation_note,
                finished_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(record.execution_id().as_str())
        .bind(record.org_id().as_str())
        .bind(record.project_id().as_str())
        .bind(record.ticket_id().as_str())
        .bind(&ancestors)
        .bind(record.agent_id().as_str())
        .bind(record.host_id().map(HostId::as_str))
        .bind(execution_outcome_to_str(record.outcome()))
        .bind(record.stop_requested().map(stop_scope_to_str))
        .bind(record.hold_reason())
        .bind(record.reconciliation_note())
        .bind(finished_at)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(())
    }

    /// Persists an updated [`ExecutionRecord`] transition (e.g. `Running -> Cancelling`,
    /// `UnknownHold`, or confirmed terminal completion/reconciliation).
    ///
    /// Locks the existing row `FOR UPDATE` inside a transaction (scoped by `org_id`) and validates
    /// immutable identity binding and legal [`dispatch_core::ExecutionOutcome`] state transitions:
    /// - Rejects transitions out of terminal outcomes (`Completed`, `Failed`, `Cancelled`).
    /// - Rejects regression from `Cancelling` or `UnknownHold` back to earlier states.
    /// - Requires explicit reconciliation (`reconciliation_note` + preserved `hold_reason`) when
    ///   transitioning out of `UnknownHold` to a terminal outcome.
    /// - Enforces monotonic `stop_requested` (`None -> Some(Ticket/Project)`, `Ticket -> Project`).
    pub async fn update_execution_run(&self, record: &ExecutionRecord) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;

        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(record.execution_id().as_str())
        .fetch_optional(&mut *tx)
        .await?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let existing = map_execution_row(&existing_row)?;

        if existing.project_id() != record.project_id()
            || existing.ticket_id() != record.ticket_id()
            || existing.agent_id() != record.agent_id()
            || existing.host_id() != record.host_id()
            || existing.ancestor_ticket_ids() != record.ancestor_ticket_ids()
        {
            return Err(DbError::Conflict(format!(
                "execution `{}` identity columns do not match persisted row",
                record.execution_id()
            )));
        }

        validate_execution_transition(&existing, record)?;

        let finished_at: Option<DateTime<Utc>> = record.outcome().is_terminal().then(Utc::now);
        sqlx::query(
            r#"
            UPDATE execution_runs
            SET
                outcome = $3,
                stop_requested = $4,
                hold_reason = $5,
                reconciliation_note = $6,
                finished_at = $7,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(record.org_id().as_str())
        .bind(record.execution_id().as_str())
        .bind(execution_outcome_to_str(record.outcome()))
        .bind(record.stop_requested().map(stop_scope_to_str))
        .bind(record.hold_reason())
        .bind(record.reconciliation_note())
        .bind(finished_at)
        .execute(&mut *tx)
        .await
        .map_err(map_write_error)?;

        tx.commit().await?;
        Ok(true)
    }
}

fn stop_scope_monotonic(existing: Option<StopScope>, next: Option<StopScope>) -> bool {
    matches!(
        (existing, next),
        (None, _)
            | (
                Some(StopScope::Ticket),
                Some(StopScope::Ticket | StopScope::Project)
            )
            | (Some(StopScope::Project), Some(StopScope::Project))
    )
}

fn validate_execution_transition(
    existing: &ExecutionRecord,
    next: &ExecutionRecord,
) -> Result<(), DbError> {
    use dispatch_core::ExecutionOutcome::{
        Cancelled, Cancelling, Completed, Failed, Running, UnknownHold,
    };

    if existing.outcome().is_terminal() {
        return Err(ExecutionError::InvalidTransition {
            execution_id: existing.execution_id().clone(),
            from: existing.outcome(),
            to: next.outcome(),
        }
        .into());
    }

    match (existing.outcome(), next.outcome()) {
        (Running, Cancelling | UnknownHold) => {}
        (Running | Cancelling, Completed | Failed | Cancelled) => {
            if next.hold_reason().is_some() || next.reconciliation_note().is_some() {
                return Err(ExecutionError::InconsistentHoldReconciliation.into());
            }
        }
        (Cancelling, Cancelling | UnknownHold) => {}
        (UnknownHold, UnknownHold) => {
            if existing.hold_reason() != next.hold_reason() {
                return Err(DbError::Conflict(format!(
                    "execution `{}` hold_reason cannot be overwritten in UnknownHold",
                    existing.execution_id()
                )));
            }
        }
        (UnknownHold, Completed | Failed | Cancelled) => {
            if next.reconciliation_note().is_none() {
                return Err(ExecutionError::RequiresExplicitReconciliation(
                    existing.execution_id().clone(),
                )
                .into());
            }
            if existing.hold_reason() != next.hold_reason() {
                return Err(DbError::Conflict(format!(
                    "execution `{}` reconciliation must preserve persisted hold_reason",
                    existing.execution_id()
                )));
            }
        }
        (from, to) => {
            return Err(ExecutionError::InvalidTransition {
                execution_id: existing.execution_id().clone(),
                from,
                to,
            }
            .into());
        }
    }

    if !stop_scope_monotonic(existing.stop_requested(), next.stop_requested()) {
        return Err(DbError::Conflict(format!(
            "execution `{}` stop_requested cannot be cleared or downgraded",
            existing.execution_id()
        )));
    }

    Ok(())
}
