//! Projects, routines, tickets, execution runs, stop controls, and startup lock rehydration.

use std::collections::BTreeSet;

use chrono::{DateTime, Utc};
use dispatch_core::execution::{
    PersistedAgentBinding, PersistedExecutionState, PersistedTicketBinding,
};
use dispatch_core::{
    AgentId, AgentStatus, BlockerState, ExecutionError, ExecutionId, ExecutionLocks,
    ExecutionOutcome, ExecutionRecord, GuardrailError, HostId, OrgId, ProductId, ProjectId,
    ProjectUsage, StopControl, StopScope, TicketId, TicketKind, TicketStage, TicketWorkflow,
    WorkflowError,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, Row};

use super::{
    DbError, agent_status_from_str, execution_outcome_from_str, execution_outcome_to_str,
    map_write_error, runtime_kind_from_str, stop_scope_from_str, stop_scope_to_str,
    ticket_kind_from_str, ticket_kind_to_str, ticket_stage_from_str,
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProjectStatus {
    #[default]
    Active,
    Paused,
    Completed,
    Cancelled,
}

impl ProjectStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Cancelled => "cancelled",
        }
    }

    pub fn parse(raw: &str) -> Result<Self, DbError> {
        match raw {
            "active" => Ok(Self::Active),
            "paused" => Ok(Self::Paused),
            "completed" => Ok(Self::Completed),
            "cancelled" => Ok(Self::Cancelled),
            other => Err(DbError::InvalidData(format!(
                "unknown project status `{other}`"
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProjectRecord {
    pub id: ProjectId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub title: String,
    pub description: String,
    pub status: ProjectStatus,
    pub usage: ProjectUsage,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoutineRecord {
    pub id: String,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: Option<ProjectId>,
    pub assigned_agent_id: Option<AgentId>,
    pub name: String,
    pub schedule_cron: String,
    pub prompt_template: String,
    pub enabled: bool,
    pub last_run_at: Option<DateTime<Utc>>,
    pub next_run_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TicketRecord {
    pub id: TicketId,
    pub org_id: OrgId,
    pub product_id: ProductId,
    pub project_id: ProjectId,
    pub parent_ticket_id: Option<TicketId>,
    pub assigned_agent_id: Option<AgentId>,
    pub linear_issue_id: Option<String>,
    pub title: String,
    pub description: String,
    pub workflow: TicketWorkflow,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PersistedStopControls {
    pub projects: Vec<(ProjectId, StopControl)>,
    pub tickets: Vec<(TicketId, StopControl)>,
}

/// Persisted execution run paired with its durable timestamps for workspace views.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionRunRecord {
    pub record: ExecutionRecord,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finished_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone)]
pub struct WorkRepository {
    pool: PgPool,
}

impl WorkRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
    }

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

    pub async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;
        insert_ticket_in_tx(&mut tx, ticket).await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_ticket_row).transpose()
    }

    pub async fn get_ticket_by_linear_issue_id(
        &self,
        org_id: &OrgId,
        linear_issue_id: &str,
    ) -> Result<Option<TicketRecord>, DbError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND linear_issue_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(linear_issue_id)
        .fetch_optional(&self.pool)
        .await?;

        row.as_ref().map(map_ticket_row).transpose()
    }

    pub async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, DbError> {
        if let Some(title) = title
            && title.trim().is_empty()
        {
            return Err(DbError::Conflict(
                "ticket title must not be empty".to_string(),
            ));
        }
        let res = sqlx::query(
            r#"
            UPDATE tickets
            SET
                title = COALESCE($3, title),
                description = COALESCE($4, description),
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(title)
        .bind(description)
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1
            ORDER BY updated_at DESC, created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_ticket_row).collect()
    }

    pub async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND parent_ticket_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(parent_ticket_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_ticket_row).collect()
    }

    pub async fn list_tickets_for_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Vec<TicketRecord>, DbError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND project_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .fetch_all(&self.pool)
        .await?;

        rows.iter().map(map_ticket_row).collect()
    }

    /// Transitions a ticket's workflow stage inside a `FOR UPDATE` transaction, keeping `kind`
    /// immutable and rejecting exits from `Done`, unblocking to a mismatched stage, or illegal
    /// stage jumps (such as `Backlog -> Done`).
    pub async fn update_ticket_workflow(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        workflow: &TicketWorkflow,
    ) -> Result<bool, DbError> {
        self.apply_ticket_workflow_steps(org_id, ticket_id, std::slice::from_ref(workflow))
            .await
    }

    /// Atomically validates and applies a sequence of [`TicketWorkflow`] transitions inside a
    /// single `FOR UPDATE` transaction so multi-stage moves never commit observable intermediate
    /// stages or leave a ticket partially transitioned on failure.
    pub async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;
        let applied =
            Self::apply_ticket_workflow_steps_in_tx(&mut tx, org_id, ticket_id, steps).await?;
        if applied {
            tx.commit().await?;
        }
        Ok(applied)
    }

    /// Validates and updates a ticket's workflow inside a caller-managed PostgreSQL transaction so
    /// related durability records (such as durable outbox rows) can commit atomically with the
    /// workflow change.
    pub(crate) async fn apply_ticket_workflow_steps_in_tx(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut **tx)
        .await?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let Some(final_workflow) = steps.last() else {
            return Ok(true);
        };

        let mut cursor = map_ticket_row(&existing_row)?.workflow;
        let initial_stage = cursor.stage();
        for step in steps {
            validate_ticket_workflow_transition(ticket_id, &cursor, step)?;
            cursor = step.clone();
        }
        let stayed_blocked = initial_stage == TicketStage::Blocked
            && steps
                .iter()
                .all(|step| step.stage() == TicketStage::Blocked);

        let (b_reason, b_owner, b_next, b_prior) = split_blocker(final_workflow.blocker());
        sqlx::query(
            r#"
            UPDATE tickets
            SET
                stage = $3,
                blocker_reason = $4,
                blocker_owner = $5,
                blocker_next_action = $6,
                blocker_prior_stage = $7,
                decision_rejection_hold = CASE WHEN $8 THEN decision_rejection_hold ELSE FALSE END,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(final_workflow.stage().as_str())
        .bind(b_reason)
        .bind(b_owner)
        .bind(b_next)
        .bind(b_prior)
        .bind(stayed_blocked)
        .execute(&mut **tx)
        .await
        .map_err(map_write_error)?;

        Ok(true)
    }

    pub async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, DbError> {
        let res = sqlx::query(
            r#"
            UPDATE tickets
            SET assigned_agent_id = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(agent_id.map(AgentId::as_str))
        .execute(&self.pool)
        .await
        .map_err(map_write_error)?;
        Ok(res.rows_affected() > 0)
    }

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

fn validate_ticket_workflow_transition(
    ticket_id: &TicketId,
    existing: &TicketWorkflow,
    next: &TicketWorkflow,
) -> Result<(), DbError> {
    if existing.kind() != next.kind() {
        return Err(DbError::Conflict(format!(
            "ticket `{ticket_id}` kind is immutable"
        )));
    }
    if existing == next {
        return Ok(());
    }
    if existing.stage() == TicketStage::Done {
        return Err(WorkflowError::InvalidTransition {
            from: TicketStage::Done,
            to: next.stage(),
        }
        .into());
    }
    if existing.stage() == TicketStage::Blocked {
        let prior = existing
            .blocker()
            .map(|b| b.prior_stage)
            .ok_or(WorkflowError::NotBlocked)?;
        if next.stage() == TicketStage::Blocked {
            return Err(WorkflowError::AlreadyBlocked.into());
        }
        if next.stage() != prior {
            return Err(WorkflowError::MustUnblockFirst.into());
        }
        return Ok(());
    }
    if next.stage() == TicketStage::Blocked {
        let blocker = next
            .blocker()
            .ok_or(WorkflowError::BlockedRequiresMetadata)?;
        if blocker.prior_stage != existing.stage() {
            return Err(WorkflowError::InvalidPriorStage.into());
        }
        return Ok(());
    }
    if next.stage() == TicketStage::Done {
        let valid_stage = match existing.kind() {
            TicketKind::Code => existing.stage() == TicketStage::InReview,
            TicketKind::NonCode => {
                matches!(
                    existing.stage(),
                    TicketStage::InProgress | TicketStage::InReview
                )
            }
        };
        if !valid_stage {
            return Err(WorkflowError::InvalidCompletionStage {
                stage: existing.stage(),
                kind: existing.kind(),
            }
            .into());
        }
        return Ok(());
    }

    let mut candidate = existing.clone();
    candidate.transition_to(next.stage())?;
    Ok(())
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

pub(crate) fn split_blocker(
    blocker: Option<&BlockerState>,
) -> (Option<&str>, Option<&str>, Option<&str>, Option<&str>) {
    match blocker {
        Some(b) => (
            Some(b.reason.as_str()),
            Some(b.owner.as_str()),
            Some(b.next_action.as_str()),
            Some(b.prior_stage.as_str()),
        ),
        None => (None, None, None, None),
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

pub(crate) fn map_ticket_row(row: &sqlx::postgres::PgRow) -> Result<TicketRecord, DbError> {
    let kind = ticket_kind_from_str(&row.try_get::<String, _>("kind")?)?;
    let stage = ticket_stage_from_str(&row.try_get::<String, _>("stage")?)?;
    let b_reason: Option<String> = row.try_get("blocker_reason")?;
    let b_owner: Option<String> = row.try_get("blocker_owner")?;
    let b_next: Option<String> = row.try_get("blocker_next_action")?;
    let b_prior: Option<String> = row.try_get("blocker_prior_stage")?;

    let blocker = match (b_reason, b_owner, b_next, b_prior) {
        (Some(reason), Some(owner), Some(next_action), Some(prior_raw)) => Some(BlockerState {
            reason,
            owner,
            next_action,
            prior_stage: ticket_stage_from_str(&prior_raw)?,
        }),
        (None, None, None, None) => None,
        _ => {
            return Err(DbError::InvalidData(
                "partially populated blocker columns on ticket row".to_string(),
            ));
        }
    };

    let workflow = TicketWorkflow::restore(stage, kind, blocker)?;

    Ok(TicketRecord {
        id: TicketId::new(row.try_get::<String, _>("id")?)?,
        org_id: OrgId::new(row.try_get::<String, _>("org_id")?)?,
        product_id: ProductId::new(row.try_get::<String, _>("product_id")?)?,
        project_id: ProjectId::new(row.try_get::<String, _>("project_id")?)?,
        parent_ticket_id: row
            .try_get::<Option<String>, _>("parent_ticket_id")?
            .map(TicketId::new)
            .transpose()?,
        assigned_agent_id: row
            .try_get::<Option<String>, _>("assigned_agent_id")?
            .map(AgentId::new)
            .transpose()?,
        linear_issue_id: row.try_get("linear_issue_id")?,
        title: row.try_get("title")?,
        description: row.try_get("description")?,
        workflow,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

pub(crate) async fn insert_ticket_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    ticket: &TicketRecord,
) -> Result<(), DbError> {
    let (b_reason, b_owner, b_next, b_prior) = split_blocker(ticket.workflow.blocker());

    sqlx::query(
        r#"
        INSERT INTO tickets (
            id,
            org_id,
            product_id,
            project_id,
            parent_ticket_id,
            assigned_agent_id,
            linear_issue_id,
            title,
            description,
            kind,
            stage,
            blocker_reason,
            blocker_owner,
            blocker_next_action,
            blocker_prior_stage,
            created_at,
            updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)
        "#,
    )
    .bind(ticket.id.as_str())
    .bind(ticket.org_id.as_str())
    .bind(ticket.product_id.as_str())
    .bind(ticket.project_id.as_str())
    .bind(ticket.parent_ticket_id.as_ref().map(TicketId::as_str))
    .bind(ticket.assigned_agent_id.as_ref().map(AgentId::as_str))
    .bind(ticket.linear_issue_id.as_deref())
    .bind(&ticket.title)
    .bind(&ticket.description)
    .bind(ticket_kind_to_str(ticket.workflow.kind()))
    .bind(ticket.workflow.stage().as_str())
    .bind(b_reason)
    .bind(b_owner)
    .bind(b_next)
    .bind(b_prior)
    .bind(ticket.created_at)
    .bind(ticket.updated_at)
    .execute(&mut **tx)
    .await
    .map_err(map_write_error)?;
    Ok(())
}

fn map_execution_row(row: &sqlx::postgres::PgRow) -> Result<ExecutionRecord, DbError> {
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

fn parse_stop_control_rows(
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
