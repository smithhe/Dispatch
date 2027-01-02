//! Ticket persistence, queries, transactional workflow transitions, and row mapping.

use dispatch_core::{
    AgentId, BlockerState, OrgId, ProductId, ProjectId, TicketId, TicketKind, TicketStage,
    TicketWorkflow, WorkflowError,
};
use sqlx::Row;

use crate::db::{
    DbError, map_write_error, ticket_kind_from_str, ticket_kind_to_str, ticket_stage_from_str,
};

use super::types::{TicketRecord, WorkRepository};

impl WorkRepository {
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
