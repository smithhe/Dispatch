//! Startup lock rehydration from a repeatable-read PostgreSQL snapshot.

use dispatch_core::execution::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
use dispatch_core::{AgentId, ExecutionLocks, HostId, OrgId, ProjectId, TicketId};
use sqlx::Row;

use crate::db::{DbError, runtime_kind_from_str};

use super::execution_queries::map_execution_row;
use super::stop_controls::parse_stop_control_rows;
use super::types::WorkRepository;

impl WorkRepository {
    /// Rehydrates [`ExecutionLocks`] from a single `REPEATABLE READ READ ONLY` PostgreSQL
    /// snapshot of agents, projects, tickets, active (or all) execution runs, and durable stop
    /// controls.
    pub async fn rehydrate_execution_locks(
        &self,
        include_terminal_history: bool,
    ) -> Result<ExecutionLocks, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            .execute(&mut *tx)
            .await?;

        let agent_rows = sqlx::query(
            r#"
            SELECT id, org_id, runtime_kind, host_id
            FROM agents
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut agents = Vec::with_capacity(agent_rows.len());
        for row in agent_rows {
            agents.push(PersistedAgentBinding {
                agent_id: AgentId::new(row.try_get::<String, _>("id")?)?,
                org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
                runtime: runtime_kind_from_str(&row.try_get::<String, _>("runtime_kind")?)?,
                host_id: row
                    .try_get::<Option<String>, _>("host_id")?
                    .map(HostId::new)
                    .transpose()?,
            });
        }

        let project_rows = sqlx::query("SELECT id, org_id FROM projects ORDER BY id ASC")
            .fetch_all(&mut *tx)
            .await?;
        let mut project_orgs = Vec::with_capacity(project_rows.len());
        for row in project_rows {
            project_orgs.push((
                ProjectId::new(row.try_get::<String, _>("id")?)?,
                OrgId::new(row.try_get::<String, _>("org_id")?)?,
            ));
        }

        let ticket_rows = sqlx::query(
            r#"
            SELECT id, org_id, project_id, parent_ticket_id
            FROM tickets
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;
        let mut tickets = Vec::with_capacity(ticket_rows.len());
        for row in ticket_rows {
            tickets.push(PersistedTicketBinding {
                ticket_id: TicketId::new(row.try_get::<String, _>("id")?)?,
                org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
                project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
                parent_ticket_id: row
                    .try_get::<Option<String>, _>("parent_ticket_id")?
                    .map(TicketId::new)
                    .transpose()?,
            });
        }

        let exec_sql = if include_terminal_history {
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            ORDER BY started_at ASC, id ASC
            "#
        } else {
            r#"
            SELECT
                id, org_id, project_id, ticket_id, ancestor_ticket_ids,
                agent_id, host_id, outcome, stop_requested, hold_reason, reconciliation_note
            FROM execution_runs
            WHERE outcome IN ('running', 'cancelling', 'unknown_hold')
            ORDER BY started_at ASC, id ASC
            "#
        };
        let exec_rows = sqlx::query(exec_sql).fetch_all(&mut *tx).await?;
        let mut executions = Vec::with_capacity(exec_rows.len());
        for row in &exec_rows {
            executions.push(map_execution_row(row)?);
        }

        let stop_rows = sqlx::query(
            r#"
            SELECT scope, project_id, ticket_id, reason
            FROM stop_controls
            ORDER BY id ASC
            "#,
        )
        .fetch_all(&mut *tx)
        .await?;
        let stop_controls = parse_stop_control_rows(&stop_rows)?;

        tx.commit().await?;

        Ok(ExecutionLocks::from_persisted(PersistedExecutionState {
            agents,
            project_orgs,
            tickets,
            executions,
            stopped_projects: stop_controls.projects,
            stopped_tickets: stop_controls.tickets,
        })?)
    }
}
