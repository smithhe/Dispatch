//! Transactional child ticket creation and subtask scope materialization.

use dispatch_core::{AgentId, SubtaskScope, TicketId};
use sqlx::Row;

use crate::db::{DbError, TicketRecord, map_write_error, ticket_kind_to_str};
use crate::worker::WorkerError;

use super::backend::PostgresWorkerBackend;
use super::errors::map_db_error;
use super::policy_scopes::{
    encode_actions, encode_repos, insert_subtask_scope_environments,
    lock_and_load_project_policy_scope, lock_and_load_subtask_policy_scope,
};

impl PostgresWorkerBackend {
    pub(super) async fn create_child_ticket_inner(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;

        // Unconditionally lock the parent product `FOR SHARE` first (strict top-down order:
        // `products` -> `product_policies` -> `project_scopes` -> parent `subtask_scopes` ->
        // `tickets`) and reject child-ticket creation under an archived product even when no
        // explicit narrowed subtask scopes are materialized.
        let product_row = sqlx::query(
            r#"
            SELECT status
            FROM products
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(ticket.org_id.as_str())
        .bind(ticket.product_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|err| map_db_error(DbError::from(err)))?;
        let Some(product_row) = product_row else {
            return Err(WorkerError::ScopeViolation(
                "product does not exist for child ticket",
            ));
        };
        let product_status: String = product_row
            .try_get("status")
            .map_err(|err| map_db_error(DbError::from(err)))?;
        if product_status == "archived" {
            return Err(WorkerError::ScopeViolation(
                "cannot create child tickets under an archived product",
            ));
        }

        // Lock policy hierarchy strictly top-down (`product_policies` -> `project_scopes` ->
        // parent `subtask_scopes`) and reload authoritative scopes so concurrent narrowing cannot
        // race with parent materialization or child scope creation.
        let authoritative_project_scope =
            if parent_subtask_scope_to_materialize.is_some() || child_subtask_scope.is_some() {
                let prod_exists = sqlx::query(
                    r#"
                SELECT product_id
                FROM product_policies
                WHERE org_id = $1 AND product_id = $2
                FOR SHARE
                "#,
                )
                .bind(ticket.org_id.as_str())
                .bind(ticket.product_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| map_db_error(DbError::from(err)))?;
                if prod_exists.is_none() {
                    return Err(WorkerError::ScopeViolation(
                        "product policy does not exist for child ticket",
                    ));
                }

                let project_scope = lock_and_load_project_policy_scope(
                    &mut tx,
                    &ticket.org_id,
                    &ticket.product_id,
                    &ticket.project_id,
                )
                .await?;

                if let Some(parent_scope) = parent_subtask_scope_to_materialize {
                    parent_scope
                        .scope()
                        .validate_narrowing(&project_scope)
                        .map_err(|_| {
                            WorkerError::ScopeViolation(
                                "parent subtask scope widens beyond authoritative project scope",
                            )
                        })?;
                }
                if let Some(child_scope) = child_subtask_scope {
                    child_scope
                        .scope()
                        .validate_narrowing(&project_scope)
                        .map_err(|_| {
                            WorkerError::ScopeViolation(
                                "child ticket scope widens beyond authoritative project scope",
                            )
                        })?;
                }
                Some(project_scope)
            } else {
                None
            };

        // Insert child ticket inside the same transaction as its scope rows.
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
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, NULL, NULL, NULL, NULL, $12, $13)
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
        .bind(ticket.created_at)
        .bind(ticket.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|err| map_db_error(map_write_error(err)))?;

        // Materialize parent top-level `subtask_scopes` row with `ON CONFLICT DO NOTHING` so a
        // concurrently inserted narrower parent scope is NEVER overwritten.
        if let Some(parent_scope) = parent_subtask_scope_to_materialize {
            let parent_ancestors: Vec<String> = parent_scope
                .ancestor_ticket_ids()
                .iter()
                .map(|id| id.as_str().to_string())
                .collect();
            let parent_repos = encode_repos(parent_scope.scope());
            let parent_actions = encode_actions(parent_scope.scope());

            let inserted = sqlx::query(
                r#"
                INSERT INTO subtask_scopes (
                    ticket_id,
                    org_id,
                    product_id,
                    project_id,
                    parent_ticket_id,
                    ancestor_ticket_ids,
                    allowed_repositories,
                    allowed_actions
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (ticket_id) DO NOTHING
                RETURNING ticket_id
                "#,
            )
            .bind(parent_scope.ticket_id().as_str())
            .bind(parent_scope.org_id().as_str())
            .bind(parent_scope.product_id().as_str())
            .bind(parent_scope.project_id().as_str())
            .bind(parent_scope.parent_ticket_id().map(TicketId::as_str))
            .bind(&parent_ancestors)
            .bind(&parent_repos)
            .bind(&parent_actions)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;

            if inserted.is_some() {
                insert_subtask_scope_environments(
                    &mut tx,
                    parent_scope.ticket_id(),
                    parent_scope.scope(),
                )
                .await?;
            }
        }

        if let Some(child_scope) = child_subtask_scope {
            let parent_id = child_scope
                .parent_ticket_id()
                .ok_or(WorkerError::Internal)?;
            let authoritative_parent_scope =
                lock_and_load_subtask_policy_scope(&mut tx, &ticket.org_id, parent_id).await?;
            if let Some(ref project_scope) = authoritative_project_scope {
                authoritative_parent_scope
                    .validate_narrowing(project_scope)
                    .map_err(|_| {
                        WorkerError::ScopeViolation(
                            "authoritative parent subtask scope widens beyond project scope",
                        )
                    })?;
            }
            child_scope
                .scope()
                .validate_narrowing(&authoritative_parent_scope)
                .map_err(|_| {
                    WorkerError::ScopeViolation(
                        "child ticket scope widens beyond authoritative parent subtask scope",
                    )
                })?;

            let child_ancestors: Vec<String> = child_scope
                .ancestor_ticket_ids()
                .iter()
                .map(|id| id.as_str().to_string())
                .collect();
            let child_repos = encode_repos(child_scope.scope());
            let child_actions = encode_actions(child_scope.scope());

            sqlx::query(
                r#"
                INSERT INTO subtask_scopes (
                    ticket_id,
                    org_id,
                    product_id,
                    project_id,
                    parent_ticket_id,
                    ancestor_ticket_ids,
                    allowed_repositories,
                    allowed_actions
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                "#,
            )
            .bind(child_scope.ticket_id().as_str())
            .bind(child_scope.org_id().as_str())
            .bind(child_scope.product_id().as_str())
            .bind(child_scope.project_id().as_str())
            .bind(child_scope.parent_ticket_id().map(TicketId::as_str))
            .bind(&child_ancestors)
            .bind(&child_repos)
            .bind(&child_actions)
            .execute(&mut *tx)
            .await
            .map_err(|err| map_db_error(map_write_error(err)))?;

            insert_subtask_scope_environments(
                &mut tx,
                child_scope.ticket_id(),
                child_scope.scope(),
            )
            .await?;
        }

        tx.commit()
            .await
            .map_err(|err| map_db_error(DbError::from(err)))?;
        Ok(())
    }
}
