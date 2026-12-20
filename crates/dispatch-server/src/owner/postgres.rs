//! PostgreSQL/SQLx [`OwnerBackend`] implementation backed by [`crate::db::Repositories`].

use std::collections::HashMap;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    Agent, AgentId, AgentStatus, ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind,
    ChatSessionId, ChatSessionStatus, DecisionCard, DecisionCardId, DecisionCardKind, HostId,
    OrgId, Organization, Product, ProductId, ProductPolicy, ProductStatus, ProjectGuardrails,
    ProjectId, ProjectScope, ReviewGate, StopControl, Team, TeamId, TicketId, TicketStage,
    WorkflowError, validate_chat_message_content, validate_chat_scope_binding,
    validate_chat_session_title,
};
use serde_json::{Value, json};

use crate::db::review::load_gates_for_ticket_in_tx;
use crate::db::work::{insert_ticket_in_tx, map_ticket_row, split_blocker};
use crate::db::{
    ArtifactReference, DbError, ExecutionRunRecord, LinearTeamStatusMapping, PendingQuestionRecord,
    PersistedStopControls, ProductRecord, ProjectRecord, Repositories, RoutineRecord,
    SavedViewRecord, TicketRecord, agent_status_from_str, agent_status_to_str, map_write_error,
    runtime_kind_to_str,
};
use sqlx::Row;

use super::OwnerError;
use super::backend::{
    AgentChatMessageRecord, AgentChatSessionRecord, AgentConfigMutation, AgentMetadata,
    AppendChatMessageInput, ChatSessionMutation, DecisionCardRecord, DecisionCardResolutionPlan,
    NewChatSessionInput, OwnerBackend, ProductMutation, ProductPolicyMutation,
    ResolveDecisionCardInput, ResolveDecisionCardOutcome, RoutineMutation, TicketMutation,
    format_chat_message_preview, merge_locked_product_policy, resolve_locked_decision_card,
    resolve_locked_workflow,
};

/// PostgreSQL-backed [`OwnerBackend`] wired into `AppState::with_postgres`.
#[derive(Debug, Clone)]
pub struct PostgresOwnerBackend {
    repos: Repositories,
}

impl PostgresOwnerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self { repos }
    }
}

fn map_db_err(err: DbError) -> OwnerError {
    match err {
        DbError::NotFound { entity, .. } => match entity {
            "organization" => OwnerError::NotFound("organization not found"),
            "team" => OwnerError::NotFound("team not found"),
            "product" | "product_policy" => OwnerError::NotFound("product not found"),
            "project" => OwnerError::NotFound("project not found"),
            "ticket" => OwnerError::NotFound("ticket not found"),
            _ => OwnerError::NotFound("resource not found"),
        },
        DbError::Policy(_) => OwnerError::Conflict("policy scope constraint rejected"),
        DbError::Product(_) => OwnerError::BadRequest("invalid product attributes"),
        DbError::Chat(_) => OwnerError::BadRequest("invalid chat session or message attributes"),
        DbError::Conflict(msg) => {
            if msg.contains("idx_products_org_lower_slug") {
                OwnerError::Conflict("a product with this slug already exists in the organization")
            } else {
                OwnerError::Conflict("database constraint conflict")
            }
        }
        DbError::Retryable(_) => OwnerError::Conflict("transient database conflict, please retry"),
        DbError::Workflow(wf_err) => match wf_err {
            WorkflowError::IncompleteBlockerMetadata
            | WorkflowError::BlockedRequiresMetadata
            | WorkflowError::UnexpectedBlockerMetadata => {
                OwnerError::BadRequest("invalid blocker metadata for stage transition")
            }
            WorkflowError::InvalidTransition { .. }
            | WorkflowError::AlreadyBlocked
            | WorkflowError::CannotBlockDone
            | WorkflowError::NotBlocked
            | WorkflowError::MustUnblockFirst
            | WorkflowError::InvalidPriorStage
            | WorkflowError::CompletionRequirementsUnmet
            | WorkflowError::InvalidCompletionStage { .. }
            | WorkflowError::UseCompleteForDone
            | WorkflowError::CodeTicketRequiresPrMerge
            | WorkflowError::NonCodeTicketCannotUseReviewGate
            | WorkflowError::PullRequestMismatch { .. }
            | WorkflowError::ReviewGate(_) => {
                OwnerError::Conflict("ticket workflow transition rejected")
            }
        },
        DbError::Id(_) => OwnerError::BadRequest("invalid resource identifier"),
        other => {
            tracing::error!(error = %other, "postgres owner backend error");
            OwnerError::Internal
        }
    }
}

#[async_trait]
impl OwnerBackend for PostgresOwnerBackend {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError> {
        self.repos
            .roster()
            .list_organizations()
            .await
            .map_err(map_db_err)
    }

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError> {
        self.repos
            .roster()
            .get_organization(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError> {
        self.repos
            .roster()
            .list_agents_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError> {
        self.repos
            .roster()
            .get_agent(org_id, agent_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_products_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductRecord>, OwnerError> {
        self.repos
            .policy()
            .list_products_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        self.repos
            .policy()
            .get_product(org_id, product_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_product_with_policy(
        &self,
        product: &Product,
        policy: &ProductPolicy,
        auto_merge_repos: &[String],
    ) -> Result<ProductRecord, OwnerError> {
        self.repos
            .policy()
            .create_product_with_policy(product, policy, auto_merge_repos)
            .await
            .map_err(map_db_err)
    }

    async fn mutate_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductMutation,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock product row exclusively first (top-down order: products -> projects -> execution_runs).
        let Some(existing) =
            crate::db::policy::lock_product_for_update_in_tx(&mut tx, org_id, product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Ok(None);
        };

        if mutation.status == Some(ProductStatus::Archived) {
            // Lock all child projects in deterministic order BEFORE checking execution_runs so
            // concurrent `insert_execution_run` (`products FOR SHARE` -> `projects FOR SHARE`)
            // strictly serializes with archiving.
            sqlx::query(
                r#"
                SELECT id
                FROM projects
                WHERE org_id = $1 AND product_id = $2
                ORDER BY id ASC
                FOR NO KEY UPDATE
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;

            let active_exec = sqlx::query(
                r#"
                SELECT er.id
                FROM execution_runs er
                INNER JOIN projects p
                    ON p.org_id = er.org_id AND p.id = er.project_id
                WHERE p.org_id = $1
                  AND p.product_id = $2
                  AND er.outcome IN ('running', 'cancelling', 'unknown_hold')
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if active_exec.is_some() {
                return Err(OwnerError::Conflict(
                    "cannot archive product while projects or tickets have active or held executions",
                ));
            }
        }

        let mut next_product = existing.product;
        if let Some(ref name) = mutation.name {
            next_product
                .set_name(name.clone())
                .map_err(|_| OwnerError::BadRequest("invalid product name"))?;
        }
        if let Some(ref description) = mutation.description {
            next_product
                .set_description(description.clone())
                .map_err(|_| OwnerError::BadRequest("invalid product description"))?;
        }
        if let Some(status) = mutation.status {
            next_product.set_status(status);
        }

        let updated = crate::db::policy::update_product_in_tx(&mut tx, &next_product)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some(updated))
    }

    async fn list_product_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductPolicy>, OwnerError> {
        self.repos
            .policy()
            .list_product_policies_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_projects_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectRecord>, OwnerError> {
        self.repos
            .work()
            .list_projects_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, OwnerError> {
        self.repos
            .work()
            .get_project(org_id, project_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_tickets_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .get_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_child_tickets(org_id, parent_ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> projects -> tickets) so
        // concurrent archiving cannot race with ticket creation.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &ticket.org_id,
            &ticket.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create tickets under an archived product",
            ));
        }

        // Lock the target project row `FOR SHARE` inside the same transaction as the ticket
        // insert so concurrent project completion/cancellation cannot race with ticket creation.
        let project_row = sqlx::query(
            r#"
            SELECT product_id, status
            FROM projects
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(ticket.org_id.as_str())
        .bind(ticket.project_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(project_row) = project_row else {
            return Err(OwnerError::NotFound("project not found in organization"));
        };
        let project_product_id: String = project_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if project_product_id != ticket.product_id.as_str() {
            return Err(OwnerError::BadRequest(
                "project does not belong to the specified product",
            ));
        }
        let project_status: String = project_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if matches!(project_status.as_str(), "completed" | "cancelled") {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled project",
            ));
        }

        insert_ticket_in_tx(&mut tx, ticket)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        mutation: &TicketMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // 0. Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        //    to preserve top-down lock order (`products` -> `tickets`) and reject mutations on
        //    archived products.
        let product_lookup = sqlx::query(
            r#"
            SELECT product_id
            FROM tickets
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_lookup) = product_lookup else {
            return Ok(false);
        };
        let lookup_product_id = ProductId::new(
            product_lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot modify tickets under an archived product",
            ));
        }

        // 1. Lock the ticket row exclusively so concurrent stage/metadata updates serialize.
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
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let existing = map_ticket_row(&existing_row).map_err(map_db_err)?;
        if existing.product_id != lookup_product_id {
            return Err(OwnerError::Conflict(
                "ticket product binding changed concurrently",
            ));
        }

        // 2. Validate assignee inside the same transaction if assigning an agent.
        if let Some(Some(ref agent_id)) = mutation.assign_agent {
            let agent_exists = sqlx::query(
                r#"
                SELECT 1
                FROM agents
                WHERE org_id = $1 AND id = $2
                FOR SHARE
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        // 3. When transitioning into `Done`, lock all linked `review_gates` `FOR UPDATE` in
        // deterministic `(repository, pr_number)` order inside this exact same transaction so
        // concurrent head advances, dismissals, or `changes_requested` reviews cannot race.
        let linked_gates = if mutation.workflow.targets_done() {
            load_gates_for_ticket_in_tx(&mut tx, org_id, ticket_id, true)
                .await
                .map_err(map_db_err)?
        } else {
            Vec::new()
        };

        let next_workflow =
            resolve_locked_workflow(&existing.workflow, &mutation.workflow, &linked_gates)?;

        let next_title = mutation.title.as_deref().unwrap_or(&existing.title);
        let next_description = mutation
            .description
            .as_deref()
            .unwrap_or(&existing.description);
        let next_agent: Option<&str> = match &mutation.assign_agent {
            Some(Some(id)) => Some(id.as_str()),
            Some(None) => None,
            None => existing.assigned_agent_id.as_ref().map(AgentId::as_str),
        };
        let (b_reason, b_owner, b_next, b_prior) = split_blocker(next_workflow.blocker());

        sqlx::query(
            r#"
            UPDATE tickets
            SET
                title = $3,
                description = $4,
                assigned_agent_id = $5,
                stage = $6,
                blocker_reason = $7,
                blocker_owner = $8,
                blocker_next_action = $9,
                blocker_prior_stage = $10,
                decision_rejection_hold = CASE WHEN stage = 'blocked' AND $6 = 'blocked' THEN decision_rejection_hold ELSE FALSE END,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(next_title)
        .bind(next_description)
        .bind(next_agent)
        .bind(next_workflow.stage().as_str())
        .bind(b_reason)
        .bind(b_owner)
        .bind(b_next)
        .bind(b_prior)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_active_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_active_execution_run_records_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_execution_run_records_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, OwnerError> {
        self.repos
            .work()
            .list_stop_controls(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        self.repos
            .work()
            .set_ticket_stop(org_id, ticket_id, control)
            .await
            .map_err(map_db_err)
    }

    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let lookup = sqlx::query("SELECT product_id FROM tickets WHERE org_id = $1 AND id = $2")
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        let lookup_product_id = ProductId::new(
            lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> tickets -> stop_controls).
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot resume tickets under an archived product",
            ));
        }

        let locked_ticket =
            sqlx::query("SELECT product_id FROM tickets WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(org_id.as_str())
                .bind(ticket_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(locked_ticket) = locked_ticket else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        let locked_product_id: String = locked_ticket
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "ticket product binding changed concurrently",
            ));
        }

        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'ticket' AND ticket_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_decision_cards(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_questions(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_questions_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError> {
        self.repos
            .review_gates()
            .list_gates_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError> {
        self.repos
            .saved_views()
            .list_saved_views_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError> {
        self.repos
            .saved_views()
            .create_saved_view(view)
            .await
            .map_err(map_db_err)
    }

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError> {
        self.repos
            .saved_views()
            .delete_saved_view(org_id, view_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, OwnerError> {
        self.repos
            .policy()
            .get_product_policy(org_id, product_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_teams_for_org(&self, org_id: &OrgId) -> Result<Vec<Team>, OwnerError> {
        self.repos
            .roster()
            .list_teams_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_agent_metadata_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<AgentId, AgentMetadata>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, model, profile, updated_at
            FROM agents
            WHERE org_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let id = AgentId::new(
                row.try_get::<String, _>("id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            out.insert(
                id,
                AgentMetadata {
                    model: row.try_get("model").map_err(|e| map_db_err(e.into()))?,
                    profile: row.try_get("profile").map_err(|e| map_db_err(e.into()))?,
                    updated_at: row
                        .try_get("updated_at")
                        .map_err(|e| map_db_err(e.into()))?,
                },
            );
        }
        Ok(out)
    }

    async fn mutate_agent_config(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        mutation: &AgentConfigMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            r#"
            SELECT name, role, runtime_kind, host_id, status, model, profile
            FROM agents
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(false);
        };

        let current_name: String = existing.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let current_role: String = existing.try_get("role").map_err(|e| map_db_err(e.into()))?;
        let current_runtime: String = existing
            .try_get("runtime_kind")
            .map_err(|e| map_db_err(e.into()))?;
        let current_host: Option<String> = existing
            .try_get("host_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let current_model: Option<String> = existing
            .try_get("model")
            .map_err(|e| map_db_err(e.into()))?;
        let current_profile: Option<String> = existing
            .try_get("profile")
            .map_err(|e| map_db_err(e.into()))?;

        let next_runtime_str = mutation
            .runtime_kind
            .map(runtime_kind_to_str)
            .unwrap_or(current_runtime.as_str());
        let next_host: Option<&str> = match &mutation.host_id {
            Some(opt) => opt.as_ref().map(HostId::as_str),
            None => current_host.as_deref(),
        };
        let host_changes = next_host != current_host.as_deref();
        let runtime_changes = next_runtime_str != current_runtime.as_str();

        if host_changes || runtime_changes {
            let has_active_run = sqlx::query(
                r#"
                SELECT 1
                FROM execution_runs
                WHERE org_id = $1
                  AND agent_id = $2
                  AND outcome IN ('running', 'cancelling', 'unknown_hold')
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if has_active_run.is_some() {
                return Err(OwnerError::Conflict(
                    "cannot change runtime or host binding while agent holds an active execution",
                ));
            }
        }

        let next_name: &str = mutation.name.as_deref().unwrap_or(current_name.as_str());
        let next_role: &str = mutation.role.as_deref().unwrap_or(current_role.as_str());
        let next_status_str = mutation
            .status
            .map(agent_status_to_str)
            .unwrap_or(current_status.as_str());
        let next_model: Option<&str> = match &mutation.model {
            Some(opt) => opt.as_deref(),
            None => current_model.as_deref(),
        };
        let next_profile: Option<&str> = match &mutation.profile {
            Some(opt) => opt.as_deref(),
            None => current_profile.as_deref(),
        };

        sqlx::query(
            r#"
            UPDATE agents
            SET
                name = $3,
                role = $4,
                runtime_kind = $5,
                host_id = $6,
                status = $7,
                model = $8,
                profile = $9,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(next_name)
        .bind(next_role)
        .bind(next_runtime_str)
        .bind(next_host)
        .bind(next_status_str)
        .bind(next_model)
        .bind(next_profile)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_decision_cards_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_decision_card_record_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_decision_card_record(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
    ) -> Result<Option<DecisionCardRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(card_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_decision_card_record_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn create_decision_card_with_metadata(
        &self,
        card: &DecisionCard,
        inbox_metadata: &Value,
    ) -> Result<(), OwnerError> {
        let payload = serde_json::to_value(card.kind()).map_err(|_| OwnerError::Internal)?;
        let resolution = card
            .resolution()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| OwnerError::Internal)?;
        let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Acquire `products FOR SHARE` first (strict top-down lock order) and reject inserting
        // decision cards under an archived product so concurrent archiving cannot race.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            card.org_id(),
            card.product_id(),
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create decision cards under an archived product",
            ));
        }

        sqlx::query(
            r#"
            INSERT INTO decision_cards (
                id,
                org_id,
                product_id,
                project_id,
                ticket_id,
                requested_by,
                title,
                card_kind,
                payload,
                resolution,
                resolved_at,
                inbox_metadata
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(card.id().as_str())
        .bind(card.org_id().as_str())
        .bind(card.product_id().as_str())
        .bind(card.project_id().map(ProjectId::as_str))
        .bind(card.ticket_id().map(TicketId::as_str))
        .bind(card.requested_by().map(AgentId::as_str))
        .bind(card.title())
        .bind(card_kind_str(card.kind()))
        .bind(sqlx::types::Json(payload))
        .bind(resolution.map(sqlx::types::Json))
        .bind(resolved_at)
        .bind(sqlx::types::Json(inbox_metadata))
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn resolve_decision_card_atomic(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
        input: &ResolveDecisionCardInput,
    ) -> Result<ResolveDecisionCardOutcome, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(card_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing_row) = existing_row else {
            return Err(OwnerError::NotFound("decision card not found"));
        };
        let existing = map_decision_card_record_row(&existing_row).map_err(map_db_err)?;

        let now = Utc::now();
        let plan =
            resolve_locked_decision_card(&existing.card, &existing.inbox_metadata, input, now)?;

        let (updated_card, updated_meta, answer_text, should_unblock, hold_reconciliation) =
            match plan {
                DecisionCardResolutionPlan::FollowUpPending {
                    card,
                    inbox_metadata,
                } => {
                    let update_res = sqlx::query(
                        r#"
                        UPDATE decision_cards
                        SET
                            inbox_metadata = $3,
                            updated_at = NOW()
                        WHERE org_id = $1
                          AND id = $2
                          AND resolution IS NULL
                        "#,
                    )
                    .bind(org_id.as_str())
                    .bind(card_id.as_str())
                    .bind(sqlx::types::Json(&inbox_metadata))
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(map_write_error(e)))?;

                    if update_res.rows_affected() == 0 {
                        return Err(OwnerError::Conflict("decision card is already resolved"));
                    }

                    tx.commit().await.map_err(|e| map_db_err(e.into()))?;
                    return Ok(ResolveDecisionCardOutcome {
                        record: DecisionCardRecord {
                            card,
                            inbox_metadata,
                            created_at: existing.created_at,
                            resolved_at: None,
                        },
                        answered_questions: 0,
                        ticket_unblocked: false,
                    });
                }
                DecisionCardResolutionPlan::Resolved {
                    card,
                    inbox_metadata,
                    answer_text,
                    should_unblock,
                    hold_reconciliation,
                } => (
                    card,
                    inbox_metadata,
                    answer_text,
                    should_unblock,
                    hold_reconciliation,
                ),
            };

        // Preserve global top-down lock order (`tickets` -> `execution_runs`) before locking or
        // updating `execution_runs` so concurrent `set_ticket_stop` transactions cannot deadlock
        // (40P01). Use `FOR NO KEY UPDATE` to allow concurrent foreign-key checks.
        let locked_ticket_row = if let Some(ticket_id) = updated_card.ticket_id() {
            sqlx::query(
                r#"
                SELECT
                    id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                    linear_issue_id, title, description, kind, stage,
                    blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                    decision_rejection_hold, created_at, updated_at
                FROM tickets
                WHERE org_id = $1 AND id = $2
                FOR NO KEY UPDATE
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?
        } else {
            None
        };

        // Reconcile linked unknown-outcome hold execution run atomically inside this transaction
        // so `idx_execution_runs_active_agent` and `idx_execution_runs_active_ticket` are released
        // before the card leaves the pending inbox.
        if let Some(ref target) = hold_reconciliation {
            let target_outcome_str = super::backend::terminal_outcome_str(target.terminal_outcome);
            if let Some(ref exec_id) = target.execution_id {
                let run_row = sqlx::query(
                    r#"
                    SELECT outcome
                    FROM execution_runs
                    WHERE org_id = $1 AND id = $2
                    FOR UPDATE
                    "#,
                )
                .bind(org_id.as_str())
                .bind(exec_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;

                let Some(run_row) = run_row else {
                    return Err(OwnerError::Conflict(
                        "linked unknown-outcome hold execution not found",
                    ));
                };
                let current_outcome: String = run_row
                    .try_get("outcome")
                    .map_err(|e| map_db_err(e.into()))?;
                if current_outcome == "unknown_hold" {
                    sqlx::query(
                        r#"
                        UPDATE execution_runs
                        SET
                            outcome = $3,
                            reconciliation_note = $4,
                            finished_at = $5,
                            updated_at = $5
                        WHERE org_id = $1
                          AND id = $2
                          AND outcome = 'unknown_hold'
                        "#,
                    )
                    .bind(org_id.as_str())
                    .bind(exec_id.as_str())
                    .bind(target_outcome_str)
                    .bind(&target.note)
                    .bind(now)
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(map_write_error(e)))?;
                } else if current_outcome != target_outcome_str {
                    return Err(OwnerError::Conflict(
                        "linked execution is not in unknown_hold and cannot be reconciled",
                    ));
                }
            } else if let Some(ticket_id) = updated_card.ticket_id() {
                sqlx::query(
                    r#"
                    UPDATE execution_runs
                    SET
                        outcome = $3,
                        reconciliation_note = $4,
                        finished_at = $5,
                        updated_at = $5
                    WHERE org_id = $1
                      AND ticket_id = $2
                      AND outcome = 'unknown_hold'
                    "#,
                )
                .bind(org_id.as_str())
                .bind(ticket_id.as_str())
                .bind(target_outcome_str)
                .bind(&target.note)
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
            }
        }

        let resolution_json =
            serde_json::to_value(updated_card.resolution().ok_or(OwnerError::Internal)?)
                .map_err(|_| OwnerError::Internal)?;

        let update_res = sqlx::query(
            r#"
            UPDATE decision_cards
            SET
                resolution = $3,
                resolved_at = $4,
                inbox_metadata = $5,
                updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND resolution IS NULL
            "#,
        )
        .bind(org_id.as_str())
        .bind(card_id.as_str())
        .bind(sqlx::types::Json(resolution_json))
        .bind(now)
        .bind(sqlx::types::Json(&updated_meta))
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if update_res.rows_affected() == 0 {
            return Err(OwnerError::Conflict("decision card is already resolved"));
        }

        // Atomically answer any linked pending clarification questions.
        let q_res = sqlx::query(
            r#"
            UPDATE pending_questions
            SET
                status = 'answered',
                answer = $3,
                answered_by = $4,
                answered_at = $5,
                updated_at = NOW()
            WHERE org_id = $1
              AND decision_card_id = $2
              AND status = 'pending'
              AND (asked_by IS NULL OR lower(asked_by) <> lower($4))
            "#,
        )
        .bind(org_id.as_str())
        .bind(card_id.as_str())
        .bind(&answer_text)
        .bind(&input.operator_id)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        let answered_questions = q_res.rows_affected();

        // Atomically unblock linked ticket if it is in `blocked` stage and owner approved /
        // selected an alternative with no remaining pending questions or unresolved decision cards.
        let mut ticket_unblocked = false;
        if let Some(ticket_id) = updated_card.ticket_id()
            && let Some(ticket_row) = locked_ticket_row
        {
            let mut ticket = map_ticket_row(&ticket_row).map_err(map_db_err)?;
            let decision_rejection_hold: bool = ticket_row
                .try_get("decision_rejection_hold")
                .map_err(|e| map_db_err(e.into()))?;
            let remaining_pending = sqlx::query(
                r#"
                SELECT 1
                FROM pending_questions
                WHERE org_id = $1 AND ticket_id = $2 AND status = 'pending'
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?
            .is_some();

            let remaining_pending_cards = sqlx::query(
                r#"
                SELECT 1
                FROM decision_cards
                WHERE org_id = $1 AND ticket_id = $2 AND resolution IS NULL
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?
            .is_some();

            if should_unblock
                && !remaining_pending
                && !remaining_pending_cards
                && !decision_rejection_hold
                && ticket.workflow.stage() == TicketStage::Blocked
                && ticket.workflow.unblock().is_ok()
            {
                let (b_reason, b_owner, b_next, b_prior) = split_blocker(ticket.workflow.blocker());
                sqlx::query(
                    r#"
                    UPDATE tickets
                    SET
                        stage = $3,
                        blocker_reason = $4,
                        blocker_owner = $5,
                        blocker_next_action = $6,
                        blocker_prior_stage = $7,
                        decision_rejection_hold = FALSE,
                        updated_at = NOW()
                    WHERE org_id = $1 AND id = $2
                    "#,
                )
                .bind(org_id.as_str())
                .bind(ticket_id.as_str())
                .bind(ticket.workflow.stage().as_str())
                .bind(b_reason)
                .bind(b_owner)
                .bind(b_next)
                .bind(b_prior)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
                ticket_unblocked = true;
            } else {
                let next_rejection_hold = ticket.workflow.stage() == TicketStage::Blocked
                    && (decision_rejection_hold || !should_unblock);
                sqlx::query(
                    r#"
                    UPDATE tickets
                    SET
                        decision_rejection_hold = $3,
                        updated_at = NOW()
                    WHERE org_id = $1 AND id = $2
                    "#,
                )
                .bind(org_id.as_str())
                .bind(ticket_id.as_str())
                .bind(next_rejection_hold)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
            }
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;

        Ok(ResolveDecisionCardOutcome {
            record: DecisionCardRecord {
                card: updated_card,
                inbox_metadata: updated_meta,
                created_at: existing.created_at,
                resolved_at: Some(now),
            },
            answered_questions,
            ticket_unblocked,
        })
    }

    async fn list_artifacts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ArtifactReference>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let meta: sqlx::types::Json<Value> =
                row.try_get("metadata").map_err(|e| map_db_err(e.into()))?;
            out.push(ArtifactReference {
                id: row.try_get("id").map_err(|e| map_db_err(e.into()))?,
                org_id: OrgId::new(
                    row.try_get::<String, _>("org_id")
                        .map_err(|e| map_db_err(e.into()))?,
                )
                .map_err(|e| map_db_err(e.into()))?,
                product_id: row
                    .try_get::<Option<String>, _>("product_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(ProductId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                project_id: row
                    .try_get::<Option<String>, _>("project_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(ProjectId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                ticket_id: row
                    .try_get::<Option<String>, _>("ticket_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(TicketId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                execution_id: row
                    .try_get::<Option<String>, _>("execution_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(dispatch_core::ExecutionId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                kind: row.try_get("kind").map_err(|e| map_db_err(e.into()))?,
                object_key: row
                    .try_get("object_key")
                    .map_err(|e| map_db_err(e.into()))?,
                content_type: row
                    .try_get("content_type")
                    .map_err(|e| map_db_err(e.into()))?,
                size_bytes: row
                    .try_get("size_bytes")
                    .map_err(|e| map_db_err(e.into()))?,
                sha256: dispatch_core::Sha256Digest::parse(
                    row.try_get::<String, _>("sha256")
                        .map_err(|e| map_db_err(e.into()))?,
                )
                .map_err(|e| map_db_err(e.into()))?,
                metadata: meta.0,
                created_at: row
                    .try_get("created_at")
                    .map_err(|e| map_db_err(e.into()))?,
                expires_at: row
                    .try_get("expires_at")
                    .map_err(|e| map_db_err(e.into()))?,
            });
        }
        Ok(out)
    }

    async fn list_project_scopes_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectScope>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT project_id
            FROM project_scopes
            WHERE org_id = $1
            ORDER BY project_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        let policy_repo = self.repos.policy();
        for row in rows {
            let project_id = ProjectId::new(
                row.try_get::<String, _>("project_id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            if let Some(scope) = policy_repo
                .get_project_scope(org_id, &project_id)
                .await
                .map_err(map_db_err)?
            {
                out.insert(project_id, scope);
            }
        }
        Ok(out)
    }

    async fn list_project_guardrails_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectGuardrails>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, max_active_secs, max_attempts, max_review_rounds
            FROM projects
            WHERE org_id = $1
              AND max_active_secs IS NOT NULL
              AND max_attempts IS NOT NULL
              AND max_review_rounds IS NOT NULL
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let project_id = ProjectId::new(
                row.try_get::<String, _>("id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            let max_active_secs: i64 = row
                .try_get("max_active_secs")
                .map_err(|e| map_db_err(e.into()))?;
            let max_attempts: i32 = row
                .try_get("max_attempts")
                .map_err(|e| map_db_err(e.into()))?;
            let max_review_rounds: i32 = row
                .try_get("max_review_rounds")
                .map_err(|e| map_db_err(e.into()))?;
            let guardrails =
                ProjectGuardrails::new(max_active_secs, max_attempts, max_review_rounds)
                    .map_err(|e| map_db_err(DbError::from(e)))?;
            out.insert(project_id, guardrails);
        }
        Ok(out)
    }

    async fn create_project_with_scope(
        &self,
        project: &ProjectRecord,
        scope: Option<&ProjectScope>,
        guardrails: Option<ProjectGuardrails>,
    ) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `projects` -> `project_scopes`) so
        // concurrent product archiving or policy narrowing cannot race with project creation.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &project.org_id,
            &project.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create projects under an archived product",
            ));
        }

        let Some(policy) = crate::db::policy::get_product_policy_in_tx(
            &mut tx,
            Some(&project.org_id),
            &project.product_id,
            true,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if let Some(project_scope) = scope {
            project_scope
                .validate_against_product(&policy)
                .map_err(|_| OwnerError::BadRequest("project scope cannot widen product policy"))?;
        }
        if let Some(g) = guardrails
            && (g.max_active_secs() > policy.project_guardrails.max_active_secs()
                || g.max_attempts() > policy.project_guardrails.max_attempts()
                || g.max_review_rounds() > policy.project_guardrails.max_review_rounds())
        {
            return Err(OwnerError::BadRequest(
                "project guardrails cannot exceed the parent product's guardrail ceilings",
            ));
        }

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
                max_active_secs,
                max_attempts,
                max_review_rounds,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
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
        .bind(guardrails.map(|g| g.max_active_secs()))
        .bind(guardrails.map(|g| g.max_attempts()))
        .bind(guardrails.map(|g| g.max_review_rounds()))
        .bind(project.created_at)
        .bind(project.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if let Some(project_scope) = scope {
            crate::db::policy::upsert_project_scope_in_tx(&mut tx, project_scope)
                .await
                .map_err(map_db_err)?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        self.repos
            .work()
            .set_project_stop(org_id, project_id, control)
            .await
            .map_err(map_db_err)
    }

    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let lookup = sqlx::query("SELECT product_id FROM projects WHERE org_id = $1 AND id = $2")
            .bind(org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("project not found"));
        };
        let lookup_product_id = ProductId::new(
            lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> projects -> stop_controls).
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot resume projects under an archived product",
            ));
        }

        let locked_project =
            sqlx::query("SELECT product_id FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(org_id.as_str())
                .bind(project_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(locked_project) = locked_project else {
            return Err(OwnerError::NotFound("project not found"));
        };
        let locked_product_id: String = locked_project
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "project product binding changed concurrently",
            ));
        }

        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'project' AND project_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_routines_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RoutineRecord>, OwnerError> {
        self.repos
            .work()
            .list_routines_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, OwnerError> {
        self.repos
            .work()
            .get_routine(org_id, routine_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_routine(&self, routine: &RoutineRecord) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `projects` -> `routines`).
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &routine.org_id,
            &routine.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create routines under an archived product",
            ));
        }

        let product_exists = sqlx::query(
            "SELECT 1 FROM product_policies WHERE org_id = $1 AND product_id = $2 FOR SHARE",
        )
        .bind(routine.org_id.as_str())
        .bind(routine.product_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if product_exists.is_none() {
            return Err(OwnerError::NotFound("product not found in organization"));
        }

        if let Some(ref project_id) = routine.project_id {
            let project_row = sqlx::query(
                "SELECT product_id, status FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(routine.org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let project_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if project_product_id != routine.product_id.as_str() {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the specified product",
                ));
            }
            let project_status: String = project_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if matches!(project_status.as_str(), "completed" | "cancelled") {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }

        if let Some(ref agent_id) = routine.assigned_agent_id {
            let agent_exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(routine.org_id.as_str())
                    .bind(agent_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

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
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        mutation: &RoutineMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        // to preserve top-down lock order (`products` -> `routines`) and reject updates while
        // the product is archived.
        let product_lookup =
            sqlx::query("SELECT product_id FROM routines WHERE org_id = $1 AND id = $2")
                .bind(org_id.as_str())
                .bind(routine_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(product_lookup) = product_lookup else {
            return Ok(false);
        };
        let lookup_product_id = ProductId::new(
            product_lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() && !mutation.is_defensive_pause_only() {
            return Err(OwnerError::Conflict(
                "cannot modify routines under an archived product",
            ));
        }

        let existing = sqlx::query(
            r#"
            SELECT product_id, project_id, assigned_agent_id, name, schedule_cron, prompt_template, enabled
            FROM routines
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(false);
        };

        let product_id: String = existing
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "routine product binding changed concurrently",
            ));
        }
        let current_project_id: Option<String> = existing
            .try_get("project_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_agent_id: Option<String> = existing
            .try_get("assigned_agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_name: String = existing.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let current_cron: String = existing
            .try_get("schedule_cron")
            .map_err(|e| map_db_err(e.into()))?;
        let current_prompt: String = existing
            .try_get("prompt_template")
            .map_err(|e| map_db_err(e.into()))?;
        let current_enabled: bool = existing
            .try_get("enabled")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(Some(ref project_id)) = mutation.project_id {
            let project_row = sqlx::query(
                "SELECT product_id, status FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let project_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if project_product_id != product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the routine's product",
                ));
            }
            let project_status: String = project_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if matches!(project_status.as_str(), "completed" | "cancelled") {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }
        if let Some(Some(ref agent_id)) = mutation.assigned_agent_id {
            let agent_exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(org_id.as_str())
                    .bind(agent_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        let next_project: Option<&str> = match &mutation.project_id {
            Some(opt) => opt.as_ref().map(ProjectId::as_str),
            None => current_project_id.as_deref(),
        };
        let next_agent: Option<&str> = match &mutation.assigned_agent_id {
            Some(opt) => opt.as_ref().map(AgentId::as_str),
            None => current_agent_id.as_deref(),
        };
        let next_name = mutation.name.as_deref().unwrap_or(current_name.as_str());
        let next_cron = mutation
            .schedule_cron
            .as_deref()
            .unwrap_or(current_cron.as_str());
        let next_prompt = mutation
            .prompt_template
            .as_deref()
            .unwrap_or(current_prompt.as_str());
        let next_enabled = mutation.enabled.unwrap_or(current_enabled);

        sqlx::query(
            r#"
            UPDATE routines
            SET
                project_id = $3,
                assigned_agent_id = $4,
                name = $5,
                schedule_cron = $6,
                prompt_template = $7,
                enabled = $8,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .bind(next_project)
        .bind(next_agent)
        .bind(next_name)
        .bind(next_cron)
        .bind(next_prompt)
        .bind(next_enabled)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_product_auto_merge_repos(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProductId, Vec<String>>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT product_id, auto_merge_repositories
            FROM product_policies
            WHERE org_id = $1
            ORDER BY product_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let product_id = ProductId::new(
                row.try_get::<String, _>("product_id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            let repos: Vec<String> = row
                .try_get("auto_merge_repositories")
                .map_err(|e| map_db_err(e.into()))?;
            out.insert(product_id, repos);
        }
        Ok(out)
    }

    async fn mutate_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductPolicyMutation,
    ) -> Result<Option<(ProductPolicy, Vec<String>)>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `project_scopes`) and reject policy
        // mutations while the product is archived.
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Ok(None);
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot update policy of an archived product",
            ));
        }

        let Some((existing, existing_auto_merge)) =
            crate::db::policy::get_product_policy_with_auto_merge_for_update_in_tx(
                &mut tx, org_id, product_id,
            )
            .await
            .map_err(map_db_err)?
        else {
            return Ok(None);
        };

        let (updated_policy, next_auto_merge) =
            merge_locked_product_policy(existing, existing_auto_merge, mutation)?;

        crate::db::policy::upsert_product_policy_with_auto_merge_in_tx(
            &mut tx,
            &updated_policy,
            Some(&next_auto_merge),
        )
        .await
        .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some((updated_policy, next_auto_merge)))
    }

    async fn list_linear_mappings_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearTeamStatusMapping>, OwnerError> {
        let teams = self
            .repos
            .roster()
            .list_teams_for_org(org_id)
            .await
            .map_err(map_db_err)?;
        let repo = self.repos.linear_status_mappings();
        let mut out = Vec::new();
        for team in &teams {
            let mappings = repo
                .list_for_team(org_id, team.id())
                .await
                .map_err(map_db_err)?;
            out.extend(mappings);
        }
        Ok(out)
    }

    async fn replace_linear_mappings_for_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), OwnerError> {
        self.repos
            .linear_status_mappings()
            .replace_team_mappings(org_id, team_id, mappings)
            .await
            .map_err(map_db_err)
    }

    async fn list_chat_sessions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentChatSessionRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                s.id,
                s.org_id,
                s.agent_id,
                s.scope_kind,
                s.product_id,
                s.project_id,
                s.ticket_id,
                s.title,
                s.pinned,
                s.status,
                s.created_at,
                s.updated_at,
                s.last_message_at,
                COALESCE(stats.message_count, 0) AS message_count,
                last_msg.content AS last_message_content
            FROM agent_chat_sessions s
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS message_count
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
            ) stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.content
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
                ORDER BY m.seq DESC
                LIMIT 1
            ) last_msg ON TRUE
            WHERE s.org_id = $1
            ORDER BY s.pinned DESC, s.last_message_at DESC, s.id DESC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_session_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                s.id,
                s.org_id,
                s.agent_id,
                s.scope_kind,
                s.product_id,
                s.project_id,
                s.ticket_id,
                s.title,
                s.pinned,
                s.status,
                s.created_at,
                s.updated_at,
                s.last_message_at,
                COALESCE(stats.message_count, 0) AS message_count,
                last_msg.content AS last_message_content
            FROM agent_chat_sessions s
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS message_count
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
            ) stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.content
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
                ORDER BY m.seq DESC
                LIMIT 1
            ) last_msg ON TRUE
            WHERE s.org_id = $1 AND s.id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_chat_session_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn list_chat_messages_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatMessageRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, session_id, seq, role, content, model, status, created_at
            FROM agent_chat_messages
            WHERE org_id = $1 AND session_id = $2
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_message_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn create_chat_session(
        &self,
        input: &NewChatSessionInput,
    ) -> Result<AgentChatSessionRecord, OwnerError> {
        validate_chat_scope_binding(
            input.scope_kind,
            input.product_id.as_ref(),
            input.project_id.as_ref(),
            input.ticket_id.as_ref(),
        )
        .map_err(|_| OwnerError::BadRequest("invalid chat session scope binding"))?;
        let title = validate_chat_session_title(&input.title)
            .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?;

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Strict top-down lock order: `products` -> `projects` -> `tickets` -> `agents`.
        if let Some(ref product_id) = input.product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, &input.org_id, product_id)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot create chat session under an archived product",
                ));
            }
        }

        if let Some(ref project_id) = input.project_id {
            let project_row = sqlx::query(
                "SELECT product_id FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(input.org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let proj_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if input.product_id.as_ref().map(ProductId::as_str) != Some(proj_product_id.as_str()) {
                return Err(OwnerError::Conflict(
                    "project does not belong to the specified product",
                ));
            }
        }

        if let Some(ref ticket_id) = input.ticket_id {
            let ticket_row = sqlx::query(
                "SELECT product_id, project_id FROM tickets WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(input.org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(ticket_row) = ticket_row else {
                return Err(OwnerError::NotFound("ticket not found in organization"));
            };
            let tkt_product_id: String = ticket_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            let tkt_project_id: String = ticket_row
                .try_get("project_id")
                .map_err(|e| map_db_err(e.into()))?;
            if input.product_id.as_ref().map(ProductId::as_str) != Some(tkt_product_id.as_str())
                || input.project_id.as_ref().map(ProjectId::as_str) != Some(tkt_project_id.as_str())
            {
                return Err(OwnerError::Conflict(
                    "ticket does not belong to the specified product and project",
                ));
            }
        }

        // Validate target agent exists in org_id and is not disabled.
        let agent_row =
            sqlx::query("SELECT status FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(input.org_id.as_str())
                .bind(input.agent_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(agent_row) = agent_row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        let agent_status_raw: String = agent_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_status = agent_status_from_str(&agent_status_raw).map_err(map_db_err)?;
        if agent_status == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot create chat session with a disabled agent",
            ));
        }

        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO agent_chat_sessions (
                id,
                org_id,
                agent_id,
                scope_kind,
                product_id,
                project_id,
                ticket_id,
                title,
                pinned,
                status,
                created_at,
                updated_at,
                last_message_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active', $10, $10, $10)
            "#,
        )
        .bind(input.id.as_str())
        .bind(input.org_id.as_str())
        .bind(input.agent_id.as_str())
        .bind(input.scope_kind.as_str())
        .bind(input.product_id.as_ref().map(ProductId::as_str))
        .bind(input.project_id.as_ref().map(ProjectId::as_str))
        .bind(input.ticket_id.as_ref().map(TicketId::as_str))
        .bind(&title)
        .bind(input.pinned)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;

        Ok(AgentChatSessionRecord {
            id: input.id.clone(),
            org_id: input.org_id.clone(),
            agent_id: input.agent_id.clone(),
            scope_kind: input.scope_kind,
            product_id: input.product_id.clone(),
            project_id: input.project_id.clone(),
            ticket_id: input.ticket_id.clone(),
            title,
            pinned: input.pinned,
            status: ChatSessionStatus::Active,
            message_count: 0,
            last_message_preview: None,
            created_at: now,
            updated_at: now,
            last_message_at: now,
        })
    }

    async fn mutate_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        mutation: &ChatSessionMutation,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let next_title_input = match mutation.title.as_deref() {
            Some(raw) => Some(
                validate_chat_session_title(raw)
                    .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?,
            ),
            None => None,
        };

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        // to preserve top-down lock order (`products` -> `agent_chat_sessions`).
        let lookup =
            sqlx::query("SELECT product_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2")
                .bind(org_id.as_str())
                .bind(session_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Ok(None);
        };
        let lookup_product_id: Option<ProductId> = lookup
            .try_get::<Option<String>, _>("product_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(ProductId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref pid) = lookup_product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, pid)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() && !mutation.is_defensive_archive_only() {
                return Err(OwnerError::Conflict(
                    "cannot modify chat sessions under an archived product except to archive them",
                ));
            }
        }

        let existing = sqlx::query(
            r#"
            SELECT product_id, title, pinned, status
            FROM agent_chat_sessions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing) = existing else {
            return Ok(None);
        };

        let locked_product_id: Option<String> = existing
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id.as_deref() != lookup_product_id.as_ref().map(ProductId::as_str) {
            return Err(OwnerError::Conflict(
                "chat session product binding changed concurrently",
            ));
        }

        let current_title: String = existing
            .try_get("title")
            .map_err(|e| map_db_err(e.into()))?;
        let current_pinned: bool = existing
            .try_get("pinned")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status_raw: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status: ChatSessionStatus =
            current_status_raw
                .parse()
                .map_err(|e: dispatch_core::ChatError| {
                    map_db_err(DbError::InvalidData(e.to_string()))
                })?;

        let final_title = next_title_input.unwrap_or(current_title);
        let final_pinned = mutation.pinned.unwrap_or(current_pinned);
        let final_status = mutation.status.unwrap_or(current_status);
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET title = $3,
                pinned = $4,
                status = $5,
                updated_at = $6
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(&final_title)
        .bind(final_pinned)
        .bind(final_status.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated = fetch_chat_session_in_tx(&mut tx, org_id, session_id)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(updated)
    }

    async fn append_owner_chat_message(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        // to preserve strict top-down lock order (`products` -> `agent_chat_sessions` -> `agents`).
        let lookup =
            sqlx::query("SELECT product_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2")
                .bind(input.org_id.as_str())
                .bind(input.session_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let lookup_product_id: Option<ProductId> = lookup
            .try_get::<Option<String>, _>("product_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(ProductId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref pid) = lookup_product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, &input.org_id, pid)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot post messages to a chat session under an archived product",
                ));
            }
        }

        let session_row = sqlx::query(
            r#"
            SELECT agent_id, product_id, status
            FROM agent_chat_sessions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(session_row) = session_row else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let locked_product_id: Option<String> = session_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id.as_deref() != lookup_product_id.as_ref().map(ProductId::as_str) {
            return Err(OwnerError::Conflict(
                "chat session product binding changed concurrently",
            ));
        }

        let status_raw: String = session_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let status: ChatSessionStatus =
            status_raw.parse().map_err(|e: dispatch_core::ChatError| {
                map_db_err(DbError::InvalidData(e.to_string()))
            })?;
        if status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot post messages to an archived chat session",
            ));
        }

        let agent_id_raw: String = session_row
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_row =
            sqlx::query("SELECT status FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(input.org_id.as_str())
                .bind(&agent_id_raw)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(agent_row) = agent_row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        let agent_status_raw: String = agent_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_status = agent_status_from_str(&agent_status_raw).map_err(map_db_err)?;
        if agent_status == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot post messages to a disabled agent",
            ));
        }

        let (updated_session, message) =
            insert_chat_message_in_locked_tx(&mut tx, input, &content).await?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok((updated_session, message))
    }

    async fn append_agent_chat_reply(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock the session row exclusively to serialize sequence allocation.
        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        let (updated_session, message) =
            insert_chat_message_in_locked_tx(&mut tx, input, &content).await?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok((updated_session, message))
    }
}

async fn insert_chat_message_in_locked_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    input: &AppendChatMessageInput,
    validated_content: &str,
) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
    let seq_row = sqlx::query(
        r#"
        SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
        FROM agent_chat_messages
        WHERE org_id = $1 AND session_id = $2
        "#,
    )
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| map_db_err(e.into()))?;
    let next_seq: i64 = seq_row
        .try_get("next_seq")
        .map_err(|e| map_db_err(e.into()))?;

    let normalized_model = input
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let now = Utc::now();
    sqlx::query(
        r#"
        INSERT INTO agent_chat_messages (
            id,
            org_id,
            session_id,
            seq,
            role,
            content,
            model,
            status,
            created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        "#,
    )
    .bind(input.id.as_str())
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .bind(next_seq)
    .bind(input.role.as_str())
    .bind(validated_content)
    .bind(normalized_model.as_deref())
    .bind(input.status.as_str())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    sqlx::query(
        r#"
        UPDATE agent_chat_sessions
        SET last_message_at = GREATEST(last_message_at, $3),
            updated_at = $3
        WHERE org_id = $1 AND id = $2
        "#,
    )
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    let updated_session = fetch_chat_session_in_tx(tx, &input.org_id, &input.session_id)
        .await
        .map_err(map_db_err)?
        .ok_or(OwnerError::NotFound("chat session not found"))?;

    let msg = AgentChatMessageRecord {
        id: input.id.clone(),
        org_id: input.org_id.clone(),
        session_id: input.session_id.clone(),
        seq: next_seq,
        role: input.role,
        content: validated_content.to_string(),
        model: normalized_model,
        status: input.status,
        created_at: now,
    };
    Ok((updated_session, msg))
}

async fn fetch_chat_session_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    session_id: &ChatSessionId,
) -> Result<Option<AgentChatSessionRecord>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT
            s.id,
            s.org_id,
            s.agent_id,
            s.scope_kind,
            s.product_id,
            s.project_id,
            s.ticket_id,
            s.title,
            s.pinned,
            s.status,
            s.created_at,
            s.updated_at,
            s.last_message_at,
            COALESCE(stats.message_count, 0) AS message_count,
            last_msg.content AS last_message_content
        FROM agent_chat_sessions s
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::BIGINT AS message_count
            FROM agent_chat_messages m
            WHERE m.org_id = s.org_id AND m.session_id = s.id
        ) stats ON TRUE
        LEFT JOIN LATERAL (
            SELECT m.content
            FROM agent_chat_messages m
            WHERE m.org_id = s.org_id AND m.session_id = s.id
            ORDER BY m.seq DESC
            LIMIT 1
        ) last_msg ON TRUE
        WHERE s.org_id = $1 AND s.id = $2
        "#,
    )
    .bind(org_id.as_str())
    .bind(session_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;

    row.as_ref().map(map_chat_session_row).transpose()
}

fn map_chat_session_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatSessionRecord, DbError> {
    let id = ChatSessionId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let agent_id = AgentId::new(row.try_get::<String, _>("agent_id")?)?;
    let scope_kind: ChatScopeKind = row
        .try_get::<String, _>("scope_kind")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let product_id = row
        .try_get::<Option<String>, _>("product_id")?
        .map(ProductId::new)
        .transpose()?;
    let project_id = row
        .try_get::<Option<String>, _>("project_id")?
        .map(ProjectId::new)
        .transpose()?;
    let ticket_id = row
        .try_get::<Option<String>, _>("ticket_id")?
        .map(TicketId::new)
        .transpose()?;
    let title: String = row.try_get("title")?;
    let pinned: bool = row.try_get("pinned")?;
    let status: ChatSessionStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let message_count_raw: i64 = row.try_get("message_count")?;
    let message_count = u64::try_from(message_count_raw.max(0)).unwrap_or(0);
    let last_message_content: Option<String> = row.try_get("last_message_content")?;
    let last_message_preview = last_message_content
        .as_deref()
        .and_then(format_chat_message_preview);
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let last_message_at: DateTime<Utc> = row.try_get("last_message_at")?;

    Ok(AgentChatSessionRecord {
        id,
        org_id,
        agent_id,
        scope_kind,
        product_id,
        project_id,
        ticket_id,
        title,
        pinned,
        status,
        message_count,
        last_message_preview,
        created_at,
        updated_at,
        last_message_at,
    })
}

fn map_chat_message_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatMessageRecord, DbError> {
    let id = ChatMessageId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let session_id = ChatSessionId::new(row.try_get::<String, _>("session_id")?)?;
    let seq: i64 = row.try_get("seq")?;
    let role: ChatMessageRole = row
        .try_get::<String, _>("role")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let content: String = row.try_get("content")?;
    let model: Option<String> = row.try_get("model")?;
    let status: ChatMessageStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;

    Ok(AgentChatMessageRecord {
        id,
        org_id,
        session_id,
        seq,
        role,
        content,
        model,
        status,
        created_at,
    })
}

const fn card_kind_str(kind: &DecisionCardKind) -> &'static str {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => "clarification_question",
        DecisionCardKind::PlanActionApproval { .. } => "plan_action_approval",
        DecisionCardKind::InfraExactPlanApproval { .. } => "infra_exact_plan_approval",
        DecisionCardKind::EscalationHoldResolution { .. } => "escalation_hold_resolution",
    }
}

fn map_decision_card_record_row(
    row: &sqlx::postgres::PgRow,
) -> Result<DecisionCardRecord, DbError> {
    let id: String = row.try_get("id")?;
    let org_id: String = row.try_get("org_id")?;
    let product_id: String = row.try_get("product_id")?;
    let project_id: Option<String> = row.try_get("project_id")?;
    let ticket_id: Option<String> = row.try_get("ticket_id")?;
    let requested_by: Option<String> = row.try_get("requested_by")?;
    let title: String = row.try_get("title")?;
    let payload: sqlx::types::Json<Value> = row.try_get("payload")?;
    let resolution: Option<sqlx::types::Json<Value>> = row.try_get("resolution")?;
    let inbox_metadata: sqlx::types::Json<Value> = row.try_get("inbox_metadata")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let resolved_at: Option<DateTime<Utc>> = row.try_get("resolved_at")?;

    let value = json!({
        "id": id,
        "org_id": org_id,
        "product_id": product_id,
        "project_id": project_id,
        "ticket_id": ticket_id,
        "requested_by": requested_by,
        "title": title,
        "kind": payload.0,
        "resolution": resolution.map(|r| r.0),
    });
    let card: DecisionCard = serde_json::from_value(value)?;
    Ok(DecisionCardRecord {
        card,
        inbox_metadata: inbox_metadata.0,
        created_at,
        resolved_at,
    })
}
